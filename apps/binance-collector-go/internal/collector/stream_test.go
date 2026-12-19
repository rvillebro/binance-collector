package collector

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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
	c.streamer = wsPkg.NewStreamer([]string{"btcusdt@aggTrade"}, wsURL, 1*time.Hour, 45*time.Second, time.Minute)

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

func testStreamConfig(names ...string) *config.StreamCollectorConfig {
	cfg := &config.StreamCollectorConfig{
		BaseURL:         "ws://localhost:0",
		RefreshInterval: 3600,
		Timeout:         30,
		ReadTimeout:     300,
	}
	for _, n := range names {
		cfg.Streams = append(cfg.Streams, config.StreamConfig{
			Name:         n,
			Stream:       n + "@aggTrade",
			StaleTimeout: 10,
			FilePattern:  "{name}/{dt}.jsonl.gz",
			DTFormat:     "2006-01-02",
			DTTimezone:   "UTC",
		})
	}
	return cfg
}

func countGzipLines(t *testing.T, path string) int {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	gr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	n := 0
	sc := bufio.NewScanner(gr)
	for sc.Scan() {
		n++
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scan %s: %v", path, err)
	}
	return n
}

// Messages already buffered when shutdown starts must still be written:
// processMessages runs until the streamer closes its channel.
func TestStreamCollector_ProcessMessagesDrainsChannel(t *testing.T) {
	tmpDir := t.TempDir()
	c, err := NewStreamCollector(testStreamConfig("btcusdt"), tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}

	const n = 50
	ch := make(chan wsPkg.Message, n)
	for i := 0; i < n; i++ {
		ch <- wsPkg.Message{
			Stream: "btcusdt@aggTrade",
			Data:   json.RawMessage(fmt.Sprintf(`{"E":1738189200000,"a":%d}`, i)),
		}
	}
	close(ch)

	c.processMessages(ch)
	c.closeHandlers()

	if got := c.Stats().ProcessedCount; got != n {
		t.Errorf("ProcessedCount = %d, want %d", got, n)
	}
	path := filepath.Join(tmpDir, "btcusdt", "2025-01-29.jsonl.gz")
	if got := countGzipLines(t, path); got != n {
		t.Errorf("lines written = %d, want %d", got, n)
	}
}

// The watchdog must judge stream health by successful writes, not by received
// messages: a stream whose writes fail is unhealthy even if data arrives.
func TestStreamCollector_HealthReflectsWriteFailures(t *testing.T) {
	tmpDir := t.TempDir()

	sock := filepath.Join(tmpDir, "notify.sock")
	conn, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: sock, Net: "unixgram"})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = conn.Close() }()
	t.Setenv("NOTIFY_SOCKET", sock)

	outDir := filepath.Join(tmpDir, "out")
	c, err := NewStreamCollector(testStreamConfig("good", "bad"), outDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}
	defer c.closeHandlers()

	// A regular file where the "bad" stream's directory should be makes
	// every write for that stream fail.
	if err := os.MkdirAll(outDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outDir, "bad"), nil, 0644); err != nil {
		t.Fatal(err)
	}

	ch := make(chan wsPkg.Message, 2)
	ch <- wsPkg.Message{Stream: "good@aggTrade", Data: json.RawMessage(`{"E":1738189200000}`)}
	ch <- wsPkg.Message{Stream: "bad@aggTrade", Data: json.RawMessage(`{"E":1738189200000}`)}
	close(ch)
	c.processMessages(ch)

	if got := c.Stats().ProcessedCount; got != 1 {
		t.Errorf("ProcessedCount = %d, want 1 (failed writes must not count)", got)
	}

	c.checkHealth()

	var msgs []string
	buf := make([]byte, 1024)
	for {
		_ = conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		n, err := conn.Read(buf)
		if err != nil {
			break
		}
		msgs = append(msgs, string(buf[:n]))
	}
	all := strings.Join(msgs, "")
	if !strings.Contains(all, "bad@aggTrade") || !strings.Contains(all, "WATCHDOG=trigger") {
		t.Errorf("expected watchdog trigger for bad@aggTrade, got %q", all)
	}
	if strings.Contains(all, "good@aggTrade") {
		t.Errorf("did not expect good@aggTrade to be reported unhealthy, got %q", all)
	}
}
