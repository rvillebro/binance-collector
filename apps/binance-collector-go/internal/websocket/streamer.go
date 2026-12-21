package websocket

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

const (
	DefaultBaseURL         = "wss://data-stream.binance.vision"
	DefaultRefreshInterval = 23 * time.Hour
	// DefaultReadTimeout is how long a connection may go without any frame
	// (data or ping) before it is treated as dead. Binance pings every 20 s on
	// spot and every 3 min on futures; this covers both with margin.
	DefaultReadTimeout = 5 * time.Minute

	pongWriteTimeout = 10 * time.Second
)

// Message represents a message from the Binance WebSocket stream.
type Message struct {
	Stream string          `json:"stream"`
	Data   json.RawMessage `json:"data"`
}

// Streamer manages WebSocket connections to Binance data streams.
type Streamer struct {
	streams          []string
	baseURL          string
	refreshInterval  time.Duration
	handshakeTimeout time.Duration
	readTimeout      time.Duration

	msgChan  chan Message
	stopCh   chan struct{}
	stopOnce sync.Once

	mu               sync.RWMutex
	lastStreamData   map[string]json.RawMessage
	streamDuplicates map[string]bool
	lastMessageTime  map[string]time.Time
	duplicateChan    chan struct{}
	droppedMessages  atomic.Int64
	lastDroppedLog   atomic.Int64
}

// NewStreamer creates a new Streamer. Zero durations select the defaults.
// readTimeout bounds how long a connection may stay silent (no data and no
// pings) before it is closed and redialled.
func NewStreamer(streams []string, baseURL string, refreshInterval, handshakeTimeout, readTimeout time.Duration) *Streamer {
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	if refreshInterval == 0 {
		refreshInterval = DefaultRefreshInterval
	}
	if handshakeTimeout == 0 {
		handshakeTimeout = 45 * time.Second
	}
	if readTimeout == 0 {
		readTimeout = DefaultReadTimeout
	}

	return &Streamer{
		streams:          streams,
		baseURL:          baseURL,
		refreshInterval:  refreshInterval,
		handshakeTimeout: handshakeTimeout,
		readTimeout:      readTimeout,
		msgChan:          make(chan Message, 1000),
		stopCh:           make(chan struct{}),
		lastStreamData:   make(map[string]json.RawMessage, len(streams)),
		streamDuplicates: make(map[string]bool, len(streams)),
		lastMessageTime:  make(map[string]time.Time, len(streams)),
	}
}

// Messages returns a channel that receives messages from the stream.
func (s *Streamer) Messages() <-chan Message {
	return s.msgChan
}

// Run starts the streamer and handles reconnection logic. It returns ctx.Err()
// when ctx is cancelled, nil after Stop, and an error straight away if the
// base URL cannot be used.
func (s *Streamer) Run(ctx context.Context) error {
	defer close(s.msgChan)

	// Check the URL up front: a connection goroutine that fails on it would
	// otherwise log once and leave the streamer idle until the next refresh.
	if _, err := s.streamURL(); err != nil {
		return err
	}

	// Start the initial connection
	connCtx, connCancel := context.WithCancel(ctx)
	wg := &sync.WaitGroup{}
	wg.Add(1)

	go func() {
		defer wg.Done()
		if err := s.handleConnection(connCtx); err != nil && err != context.Canceled && ctx.Err() == nil {
			log.Printf("WebSocket connection error: %v", err)
		}
	}()

	for {
		// Wait for refresh interval or context cancellation
		select {
		case <-ctx.Done():
			connCancel()
			wg.Wait()
			return ctx.Err()
		case <-s.stopCh:
			connCancel()
			wg.Wait()
			return nil
		case <-time.After(s.refreshInterval):
			log.Println("Performing periodic WebSocket reconnection")
			newCtx, newCancel, newWg, err := s.seamlessReconnect(ctx, connCancel, wg)
			if err != nil {
				// Only log and fallback if the error is NOT a context cancellation
				if err != context.Canceled {
					log.Printf("Seamless reconnection failed: %v", err)
					// Fallback to simple restart
					connCancel()
					wg.Wait()

					// Restart connection
					connCtx, connCancel = context.WithCancel(ctx)
					wg = &sync.WaitGroup{}
					wg.Add(1)
					go func() {
						defer wg.Done()
						if err := s.handleConnection(connCtx); err != nil && err != context.Canceled && ctx.Err() == nil {
							log.Printf("WebSocket connection error: %v", err)
						}
					}()
				} else {
					// Main context was canceled during reconnection, just cleanup and return
					connCancel()
					wg.Wait()
					return ctx.Err()
				}
			} else {
				// Successfully transitioned to new connection
				connCtx, connCancel, wg = newCtx, newCancel, newWg
			}
		}
	}
}

// streamURL builds the combined-stream URL from the base URL.
func (s *Streamer) streamURL() (*url.URL, error) {
	u, err := url.Parse(s.baseURL)
	if err != nil {
		return nil, fmt.Errorf("invalid base URL %q: %w", s.baseURL, err)
	}
	u.Path = "/stream"
	u.RawQuery = "streams=" + strings.Join(s.streams, "/")
	return u, nil
}

func (s *Streamer) handleConnection(ctx context.Context) error {
	u, err := s.streamURL()
	if err != nil {
		return err
	}

	backoff := 1 * time.Second
	maxBackoff := 5 * time.Minute

	for {
		dialer := &websocket.Dialer{
			HandshakeTimeout: s.handshakeTimeout,
		}
		conn, _, err := dialer.DialContext(ctx, u.String(), nil)
		if err != nil {
			log.Printf("Dial failed for %s: %v, retrying in %v", u.String(), err, backoff)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
				backoff *= 2
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
				continue
			}
		}
		// Reset backoff on successful connection
		backoff = 1 * time.Second

		err = s.serveConn(ctx, conn)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		log.Printf("WebSocket connection closed for %s (%v), retrying in %v", u.String(), err, backoff)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

// serveConn reads messages from conn until the connection fails, goes silent
// for longer than readTimeout, or ctx is cancelled. It closes conn and returns
// only after its reader goroutine has exited, so no message from this
// connection can reach msgChan once it has returned.
func (s *Streamer) serveConn(ctx context.Context, conn *websocket.Conn) error {
	defer func() { _ = conn.Close() }()

	extendDeadline := func() error {
		return conn.SetReadDeadline(time.Now().Add(s.readTimeout))
	}

	// Pings count as liveness, so a quiet stream on a healthy connection is
	// not mistaken for a dead one. Mirrors gorilla's default handler otherwise.
	conn.SetPingHandler(func(appData string) error {
		_ = extendDeadline()
		err := conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(pongWriteTimeout))
		if err == websocket.ErrCloseSent {
			return nil
		}
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			return nil
		}
		return err
	})

	readErr := make(chan error, 1)
	go func() {
		for {
			if err := extendDeadline(); err != nil {
				readErr <- err
				return
			}
			_, message, err := conn.ReadMessage()
			if err != nil {
				readErr <- err
				return
			}

			var msg Message
			if err := json.Unmarshal(message, &msg); err != nil {
				log.Printf("Failed to unmarshal WS message: %v", err)
				continue
			}

			s.processMessage(msg)
		}
	}()

	select {
	case err := <-readErr:
		return err
	case <-ctx.Done():
		_ = conn.Close() // unblocks ReadMessage
		<-readErr
		return ctx.Err()
	}
}

func (s *Streamer) processMessage(msg Message) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Check for duplicates
	lastData, exists := s.lastStreamData[msg.Stream]
	if exists && bytes.Equal(lastData, msg.Data) {
		s.streamDuplicates[msg.Stream] = true

		if s.duplicateChan != nil {
			allDuplicated := true
			for _, stream := range s.streams {
				if !s.streamDuplicates[stream] {
					allDuplicated = false
					break
				}
			}
			if allDuplicated {
				close(s.duplicateChan)
				s.duplicateChan = nil
			}
		}
		// If we are in reconnection phase, we'd check if all streams are duplicated
		return
	}

	s.lastStreamData[msg.Stream] = msg.Data
	s.lastMessageTime[msg.Stream] = time.Now()
	s.streamDuplicates[msg.Stream] = false

	select {
	case s.msgChan <- msg:
	default:
		dropped := s.droppedMessages.Add(1)
		if dropped%100 == 1 {
			now := time.Now().Unix()
			last := s.lastDroppedLog.Load()
			if now-last >= 10 { // Max once per 10 seconds
				if s.lastDroppedLog.CompareAndSwap(last, now) {
					log.Printf("Message channel full, dropped %d messages total (latest from %s)", dropped, msg.Stream)
				}
			}
		}
	}
}

func (s *Streamer) seamlessReconnect(ctx context.Context, oldCancel context.CancelFunc, oldWg *sync.WaitGroup) (context.Context, context.CancelFunc, *sync.WaitGroup, error) {
	// 1. Reset duplicate tracking
	s.mu.Lock()
	for _, stream := range s.streams {
		s.streamDuplicates[stream] = false
	}

	// 2. Start new connection
	newCtx, newCancel := context.WithCancel(ctx)
	duplicateChan := make(chan struct{})
	s.duplicateChan = duplicateChan
	s.mu.Unlock()

	newWg := &sync.WaitGroup{}
	newWg.Add(1)
	go func() {
		defer newWg.Done()
		if err := s.handleConnection(newCtx); err != nil {
			// Only log if the error is NOT a context cancellation and the main context is not done
			if err != context.Canceled && ctx.Err() == nil {
				log.Printf("New WebSocket connection error during reconnect: %v", err)
			}
		}
	}()

	// 3. Wait for all streams to receive a duplicate message
	select {
	case <-time.After(10 * time.Second):
		s.mu.Lock()
		s.duplicateChan = nil
		s.mu.Unlock()
		log.Println("Timed out waiting for duplicate messages, forcing reconnection")
	case <-duplicateChan:
		log.Println("All streams duplicated, switching to new connection")
	case <-ctx.Done():
		// Wait for the new connection too: Run closes msgChan once we return.
		newCancel()
		newWg.Wait()
		return nil, nil, nil, ctx.Err()
	}

	// 4. Cancel old connection and wait for its cleanup
	oldCancel()
	oldWg.Wait()

	return newCtx, newCancel, newWg, nil
}

// Stop stops the streamer.
func (s *Streamer) Stop() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
	})
}

// DroppedMessages returns the number of messages dropped due to a full channel.
func (s *Streamer) DroppedMessages() int64 {
	return s.droppedMessages.Load()
}

// LastMessageTimes returns a map of stream names to their last message times.
func (s *Streamer) LastMessageTimes() map[string]time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()

	times := make(map[string]time.Time)
	for k, v := range s.lastMessageTime {
		times[k] = v
	}
	return times
}
