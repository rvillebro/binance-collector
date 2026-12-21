package websocket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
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

	// defaultSwitchWait is how long a seamless reconnect waits for both
	// connections to overlap on every stream before it switches anyway
	// (provided the new connection is up).
	defaultSwitchWait = 10 * time.Second

	// recentWindow is how many recent payloads per stream are remembered for
	// duplicate detection. It bounds how far one connection may run behind the
	// other during a reconnect and still have its copies recognised.
	recentWindow = 1024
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

	switchWait time.Duration

	mu              sync.RWMutex
	hashSeed        maphash.Seed
	recent          map[string]*recentPayloads // per stream, for duplicate detection
	overlapped      map[string]bool            // per stream: saw a duplicate since the reconnect began
	lastMessageTime map[string]time.Time
	duplicateChan   chan struct{} // closed once every stream has overlapped; nil outside a reconnect
	droppedMessages atomic.Int64
	lastDroppedLog  atomic.Int64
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
		switchWait:       defaultSwitchWait,
		msgChan:          make(chan Message, 1000),
		stopCh:           make(chan struct{}),
		hashSeed:         maphash.MakeSeed(),
		recent:           make(map[string]*recentPayloads, len(streams)),
		overlapped:       make(map[string]bool, len(streams)),
		lastMessageTime:  make(map[string]time.Time, len(streams)),
	}
}

// recentPayloads remembers the hashes of the last recentWindow payloads of one
// stream: a ring for eviction order and a set for lookup.
type recentPayloads struct {
	ring []uint64
	next int
	set  map[uint64]struct{}
}

func newRecentPayloads() *recentPayloads {
	return &recentPayloads{
		ring: make([]uint64, 0, recentWindow),
		set:  make(map[uint64]struct{}, recentWindow),
	}
}

// seenOrAdd reports whether h is among the remembered hashes, adding it if not.
func (r *recentPayloads) seenOrAdd(h uint64) bool {
	if _, ok := r.set[h]; ok {
		return true
	}
	if len(r.ring) < recentWindow {
		r.ring = append(r.ring, h)
	} else {
		delete(r.set, r.ring[r.next])
		r.ring[r.next] = h
		r.next = (r.next + 1) % recentWindow
	}
	r.set[h] = struct{}{}
	return false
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
		if err := s.handleConnection(connCtx, nil); err != nil && err != context.Canceled && ctx.Err() == nil {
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
						if err := s.handleConnection(connCtx, nil); err != nil && err != context.Canceled && ctx.Err() == nil {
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

// handleConnection dials and serves the stream, redialling with backoff until
// ctx is cancelled. If connected is not nil, it is closed after the first
// successful dial.
func (s *Streamer) handleConnection(ctx context.Context, connected chan<- struct{}) error {
	u, err := s.streamURL()
	if err != nil {
		return err
	}
	var connectedOnce sync.Once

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
		if connected != nil {
			connectedOnce.Do(func() { close(connected) })
		}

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

	// Drop a payload already seen on this stream recently. During a reconnect
	// both connections deliver the same messages, possibly with one running
	// behind the other, so compare against a window, not just the last one.
	recent := s.recent[msg.Stream]
	if recent == nil {
		recent = newRecentPayloads()
		s.recent[msg.Stream] = recent
	}
	if recent.seenOrAdd(maphash.Bytes(s.hashSeed, msg.Data)) {
		if s.duplicateChan != nil && !s.overlapped[msg.Stream] {
			s.overlapped[msg.Stream] = true
			if s.allOverlappedLocked() {
				close(s.duplicateChan)
				s.duplicateChan = nil
			}
		}
		return
	}

	s.lastMessageTime[msg.Stream] = time.Now()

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

// allOverlappedLocked reports whether every stream has seen a duplicate since
// the reconnect began. The caller holds s.mu.
func (s *Streamer) allOverlappedLocked() bool {
	for _, stream := range s.streams {
		if !s.overlapped[stream] {
			return false
		}
	}
	return true
}

// seamlessReconnect starts a second connection and retires the old one once
// the new one can take over without a gap: when both connections have
// delivered the same message on every stream, or, after switchWait, as soon as
// the new connection is up (a quiet stream may never show an overlap). The old
// connection is never cancelled before the new one has connected.
func (s *Streamer) seamlessReconnect(ctx context.Context, oldCancel context.CancelFunc, oldWg *sync.WaitGroup) (context.Context, context.CancelFunc, *sync.WaitGroup, error) {
	// 1. Reset overlap tracking
	s.mu.Lock()
	clear(s.overlapped)

	// 2. Start new connection
	newCtx, newCancel := context.WithCancel(ctx)
	duplicateChan := make(chan struct{})
	s.duplicateChan = duplicateChan
	s.mu.Unlock()

	connected := make(chan struct{})
	newWg := &sync.WaitGroup{}
	newWg.Add(1)
	go func() {
		defer newWg.Done()
		if err := s.handleConnection(newCtx, connected); err != nil {
			// Only log if the error is NOT a context cancellation and the main context is not done
			if err != context.Canceled && ctx.Err() == nil {
				log.Printf("New WebSocket connection error during reconnect: %v", err)
			}
		}
	}()

	stopWaiting := func() {
		s.mu.Lock()
		s.duplicateChan = nil
		s.mu.Unlock()
	}

	// 3. Wait for every stream to overlap, or for the switch window to pass
	//    with the new connection up. Until then the old connection keeps serving.
	switchWindow := time.NewTimer(s.switchWait)
	defer switchWindow.Stop()
	var waitConnected <-chan struct{} // set once the window has passed
	for {
		select {
		case <-duplicateChan:
			log.Println("All streams duplicated, switching to new connection")
		case <-switchWindow.C:
			waitConnected = connected
			select {
			case <-connected:
			default:
				log.Println("New WebSocket connection not up yet, keeping the old one until it connects")
			}
			continue
		case <-waitConnected:
			stopWaiting()
			log.Println("No overlap on every stream within the switch window; new connection is up, switching to it")
		case <-ctx.Done():
			// Wait for the new connection too: Run closes msgChan once we return.
			stopWaiting()
			newCancel()
			newWg.Wait()
			return nil, nil, nil, ctx.Err()
		}
		break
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
