package collector

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rvillebro/binance-collector/apps/binance-collector-go/internal/config"
	wsPkg "github.com/rvillebro/binance-collector/apps/binance-collector-go/internal/websocket"
)

func TestStreamCollector(t *testing.T) {
	tmpDir := t.TempDir()

	upgrader := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()

		data := `{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":1738189200000,"s":"BTCUSDT"}}`
		if err := c.WriteMessage(websocket.TextMessage, []byte(data)); err != nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	cfg := &config.StreamCollectorConfig{
		BaseURL:                wsURL,
		RefreshInterval:        3600,
		Timeout:                30,
		ConnectionLimit:        10,
		ConnectionLimitPerHost: 5,
		Streams: []config.StreamConfig{
			{
				Name:         "aggTrade",
				Stream:       "btcusdt@aggTrade",
				StaleTimeout: 10.0,
				FilePattern:  "{name}/{dt}.jsonl.gz",
				DTFormat:     "2006-01-02",
				DTTimezone:   "UTC",
			},
		},
	}

	c, err := NewStreamCollector(cfg, tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}

	// Override streamer with test server URL
	c.streamer = wsPkg.NewStreamer([]string{"btcusdt@aggTrade"}, wsURL, 1*time.Hour, 45*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- c.Run(ctx)
	}()

	deadline := time.After(1 * time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	var processed bool
loop:
	for {
		select {
		case <-deadline:
			break loop
		case <-ticker.C:
			if c.Stats().ProcessedCount > 0 {
				processed = true
				break loop
			}
		}
	}

	if !processed {
		t.Error("expected at least one processed message")
	}

	cancel()
	if err := <-errCh; err != nil && err != context.Canceled && err != context.DeadlineExceeded {
		t.Errorf("Run failed: %v", err)
	}
}

func TestStreamCollector_PerStreamStaleTimeout(t *testing.T) {
	tmpDir := t.TempDir()

	cfg := &config.StreamCollectorConfig{
		BaseURL:                "ws://localhost:0",
		RefreshInterval:        3600,
		Timeout:                30,
		ConnectionLimit:        10,
		ConnectionLimitPerHost: 5,
		Streams: []config.StreamConfig{
			{
				Name:         "fast",
				Stream:       "btcusdt@aggTrade",
				StaleTimeout: 5.0,
				FilePattern:  "{name}/{dt}.jsonl.gz",
				DTFormat:     "2006-01-02",
				DTTimezone:   "UTC",
			},
			{
				Name:         "slow",
				Stream:       "ethusdt@aggTrade",
				StaleTimeout: 60.0,
				FilePattern:  "{name}/{dt}.jsonl.gz",
				DTFormat:     "2006-01-02",
				DTTimezone:   "UTC",
			},
		},
	}

	c, err := NewStreamCollector(cfg, tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}

	if c.staleTimeouts["btcusdt@aggTrade"] != 5.0 {
		t.Errorf("expected staleTimeout 5.0 for btcusdt@aggTrade, got %v", c.staleTimeouts["btcusdt@aggTrade"])
	}
	if c.staleTimeouts["ethusdt@aggTrade"] != 60.0 {
		t.Errorf("expected staleTimeout 60.0 for ethusdt@aggTrade, got %v", c.staleTimeouts["ethusdt@aggTrade"])
	}
}
