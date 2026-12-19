package collector

import (
	"context"
	"encoding/json"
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

// StreamCollector implements the Collector interface for WebSocket streams.
type StreamCollector struct {
	cfg           *config.StreamCollectorConfig
	handlers      map[string]*filehandler.DatetimeFileHandler
	notifier      *notifier.Notifier
	streamer      *websocket.Streamer
	staleTimeouts map[string]float64

	mu    sync.Mutex
	stats Stats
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
		h, err := filehandler.NewDatetimeFileHandler(s.Name, pattern, s.DTFormat, s.DTTimezone)
		if err != nil {
			return nil, fmt.Errorf("failed to create file handler for %s: %w", s.Name, err)
		}
		handlers[s.Stream] = h
		staleTimeouts[s.Stream] = s.StaleTimeout
		streams = append(streams, s.Stream)
	}

	handshakeTimeout := time.Duration(cfg.Timeout * float64(time.Second))
	refreshInterval := time.Duration(cfg.RefreshInterval * float64(time.Second))
	streamer := websocket.NewStreamer(streams, cfg.BaseURL, refreshInterval, handshakeTimeout)

	return &StreamCollector{
		cfg:           cfg,
		handlers:      handlers,
		notifier:      n,
		streamer:      streamer,
		staleTimeouts: staleTimeouts,
		stats:         Stats{StartTime: time.Now()},
	}, nil
}

// Run starts the stream collector.
func (c *StreamCollector) Run(ctx context.Context) error {
	defer c.closeHandlers()

	var wg sync.WaitGroup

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
		if err := c.streamer.Run(ctx); err != nil && err != context.Canceled {
			log.Printf("Streamer error: %v", err)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		c.processMessages(ctx)
	}()

	wg.Wait()
	return nil
}

func (c *StreamCollector) processMessages(ctx context.Context) {
	type eventTime struct {
		E json.Number `json:"E"`
	}

	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-c.streamer.Messages():
			if !ok {
				return
			}
			handler, exists := c.handlers[msg.Stream]
			if !exists {
				log.Printf("No handler for stream %s", msg.Stream)
				continue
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
			}

			c.mu.Lock()
			c.stats.ProcessedCount++
			c.mu.Unlock()
		}
	}
}

func (c *StreamCollector) runWatchdog(ctx context.Context, interval time.Duration) {
	if !c.notifier.Enabled() {
		return
	}
	_ = c.notifier.Ready()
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

func (c *StreamCollector) checkHealth() {
	lastTimes := c.streamer.LastMessageTimes()
	now := time.Now()

	for _, s := range c.cfg.Streams {
		lastTime, exists := lastTimes[s.Stream]
		if !exists {
			log.Printf("Stream %s never received data", s.Stream)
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
