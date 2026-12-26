package collector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"sync"
	"time"

	"github.com/rvillebro/binance-collector/apps/binance-collector-go/internal/config"
	"github.com/rvillebro/binance-collector/apps/binance-collector-go/internal/filehandler"
	"github.com/rvillebro/binance-collector/apps/binance-collector-go/internal/notifier"
	"github.com/rvillebro/binance-collector/apps/binance-collector-go/internal/websocket"
)

// streamFlushInterval bounds what a crash loses. On @depth streams 10 s adds about 1% to total
// file size; flushing every message adds about 10%.
const streamFlushInterval = 10 * time.Second

// StreamCollector implements the Collector interface for WebSocket streams.
type StreamCollector struct {
	cfg           *config.StreamCollectorConfig
	handlers      map[string]*filehandler.DatetimeFileHandler
	notifier      *notifier.Notifier
	streamer      *websocket.Streamer
	staleTimeouts map[string]float64

	mu        sync.Mutex
	stats     Stats
	lastWrite map[string]time.Time // keyed by stream; time of last successful write
	preparing bool                 // files are being checked, so nothing is written yet
}

// NewStreamCollector creates a new StreamCollector.
func NewStreamCollector(cfg *config.StreamCollectorConfig, outDir string) (*StreamCollector, error) {
	n, err := notifier.NewNotifier()
	if err != nil {
		return nil, fmt.Errorf("failed to create notifier: %w", err)
	}

	handlers := make(map[string]*filehandler.DatetimeFileHandler, len(cfg.Streams))
	staleTimeouts := make(map[string]float64, len(cfg.Streams))
	streams := make([]string, 0, len(cfg.Streams))

	for _, s := range cfg.Streams {
		pattern := filepath.Join(outDir, s.FilePattern)
		h, err := filehandler.NewDatetimeFileHandler(s.Name, pattern, s.DTFormat, s.DTTimezone, streamFlushInterval)
		if err != nil {
			return nil, fmt.Errorf("failed to create file handler for %s: %w", s.Name, err)
		}
		handlers[s.Stream] = h
		staleTimeouts[s.Stream] = s.StaleTimeout
		streams = append(streams, s.Stream)
	}

	handshakeTimeout := time.Duration(cfg.Timeout * float64(time.Second))
	refreshInterval := time.Duration(cfg.RefreshInterval * float64(time.Second))
	readTimeout := time.Duration(cfg.ReadTimeout * float64(time.Second))
	streamer := websocket.NewStreamer(streams, cfg.BaseURL, refreshInterval, handshakeTimeout, readTimeout)

	return &StreamCollector{
		cfg:           cfg,
		handlers:      handlers,
		notifier:      n,
		streamer:      streamer,
		staleTimeouts: staleTimeouts,
		stats:         Stats{StartTime: time.Now()},
		lastWrite:     make(map[string]time.Time, len(cfg.Streams)),
	}, nil
}

// Run starts the stream collector. It returns nil once ctx is cancelled and the
// buffered messages are written. If the streamer stops for any other reason, Run
// returns an error, so the process exits non-zero and systemd's Restart= can act.
func (c *StreamCollector) Run(ctx context.Context) error {
	defer c.closeHandlers()

	if c.notifier.Enabled() {
		_ = c.notifier.Ready()
	}

	var (
		wg        sync.WaitGroup
		streamErr error
	)

	if interval, ok := watchdogInterval(); ok {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.runWatchdog(ctx, interval)
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		err := c.streamer.Run(ctx)
		if ctx.Err() != nil {
			return // shutting down
		}
		if err == nil {
			err = errors.New("streamer stopped without a shutdown request")
		}
		log.Printf("Streamer error: %v", err)
		streamErr = err // read only after wg.Wait
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		c.receive(c.streamer.Messages())
	}()

	wg.Wait()
	return streamErr
}

// receive prepares the files and then writes messages until msgs is closed. Repairing a
// file after a crash can take longer than the streamer's channel can buffer, so messages
// that arrive meanwhile are kept in memory.
func (c *StreamCollector) receive(msgs <-chan websocket.Message) {
	c.setPreparing(true)
	ready := make(chan struct{})
	go func() {
		defer close(ready)
		now := time.Now()
		for stream, h := range c.handlers {
			if err := h.Prepare(now); err != nil {
				log.Printf("Failed to prepare file for %s, will retry on write: %v", stream, err)
			}
		}
	}()

	for _, msg := range bufferUntil(ready, msgs) {
		c.writeMessage(msg)
	}
	c.setPreparing(false)
	c.processMessages(msgs)
}

// bufferUntil collects messages until ready is closed, even if msgs is closed first.
func bufferUntil(ready <-chan struct{}, msgs <-chan websocket.Message) []websocket.Message {
	var pending []websocket.Message
	for {
		select {
		case <-ready:
			return pending
		case msg, ok := <-msgs:
			if !ok {
				<-ready
				return pending
			}
			pending = append(pending, msg)
		}
	}
}

func (c *StreamCollector) setPreparing(preparing bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.preparing = preparing
}

// processMessages writes messages until msgs is closed. It deliberately does
// not watch the context: the streamer closes the channel once its connections
// have stopped, so reading to the end writes out everything still buffered at
// shutdown.
func (c *StreamCollector) processMessages(msgs <-chan websocket.Message) {
	for msg := range msgs {
		c.writeMessage(msg)
	}
}

func (c *StreamCollector) writeMessage(msg websocket.Message) {
	type eventTime struct {
		E json.Number `json:"E"`
	}

	handler, exists := c.handlers[msg.Stream]
	if !exists {
		log.Printf("No handler for stream %s", msg.Stream)
		return
	}

	var evt eventTime
	_ = json.Unmarshal(msg.Data, &evt)

	eventTimeMs, _ := evt.E.Int64()
	if eventTimeMs == 0 {
		eventTimeMs = time.Now().UnixMilli()
	}
	ts := time.UnixMilli(eventTimeMs).UTC()

	data := append([]byte(nil), msg.Data...)
	data = append(data, '\n')

	if _, err := handler.Write(ts, data); err != nil {
		log.Printf("Failed to write data for %s: %v", msg.Stream, err)
		return
	}

	c.mu.Lock()
	c.stats.ProcessedCount++
	c.lastWrite[msg.Stream] = time.Now()
	c.mu.Unlock()
}

// runWatchdog sends watchdog heartbeats and health failures. READY=1 is sent by Run.
func (c *StreamCollector) runWatchdog(ctx context.Context, interval time.Duration) {
	if !c.notifier.Enabled() {
		return
	}
	_ = c.notifier.Notify()

	ticker := time.NewTicker(interval / 2)
	defer ticker.Stop()

	gracePeriod := 30 * time.Second
	startTime := time.Now()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if time.Since(startTime) > gracePeriod {
				c.checkHealth()
			}
			_ = c.notifier.Notify()
		}
	}
}

// checkHealth reports a watchdog failure for any stream that has not been
// written to disk within its stale_timeout. It uses write times rather than
// receive times so that a stream whose writes are failing counts as unhealthy.
// While the files are being prepared nothing is written, so nothing is checked.
func (c *StreamCollector) checkHealth() {
	c.mu.Lock()
	if c.preparing {
		c.mu.Unlock()
		return
	}
	lastTimes := make(map[string]time.Time, len(c.lastWrite))
	for k, v := range c.lastWrite {
		lastTimes[k] = v
	}
	c.mu.Unlock()
	now := time.Now()

	for _, s := range c.cfg.Streams {
		lastTime, exists := lastTimes[s.Stream]
		if !exists {
			log.Printf("Stream %s never wrote data", s.Stream)
			_ = c.notifier.NotifyError(fmt.Sprintf("Stream %s never initialized", s.Stream))
			continue
		}
		staleness := now.Sub(lastTime)
		threshold := time.Duration(c.staleTimeouts[s.Stream] * float64(time.Second))
		if staleness > threshold {
			log.Printf("Stream %s stale: %v (threshold: %v)", s.Stream, staleness, threshold)
			_ = c.notifier.NotifyError(fmt.Sprintf("Stream %s stale: %v", s.Stream, staleness))
		}
	}
}

// Stats returns the current collector statistics.
func (c *StreamCollector) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()

	s := c.stats
	s.BytesWritten = 0
	for _, h := range c.handlers {
		s.BytesWritten += h.TotalBytesWritten()
	}
	s.DroppedMessages = c.streamer.DroppedMessages()
	return s
}

func (c *StreamCollector) closeHandlers() {
	for _, h := range c.handlers {
		_ = h.Close()
	}
	if c.notifier != nil {
		_ = c.notifier.Close()
	}
}
