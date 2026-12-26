package collector

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	wsPkg "github.com/rvillebro/binance-collector/apps/binance-collector-go/internal/websocket"
)

// leaveUnfinished writes one line the way a killed collector leaves it.
func leaveUnfinished(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	zw := gzip.NewWriter(f)
	if _, err := zw.Write([]byte("{\"run\":1}\n")); err != nil {
		t.Fatal(err)
	}
	if err := zw.Flush(); err != nil {
		t.Fatal(err)
	}
}

func TestRestCollector_RepairsFileAfterCrash(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"run":2}`))
	}))
	defer srv.Close()

	tmpDir := t.TempDir()
	cfg := makeRestConfig(srv.URL, tmpDir)
	cfg.Endpoints[0].DTFormat = "today" // contains no reference-time fields
	path := filepath.Join(tmpDir, "test", "today.jsonl.gz")
	leaveUnfinished(t, path)

	c, err := NewRestCollector(cfg, tmpDir)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		for c.Stats().ProcessedCount == 0 && ctx.Err() == nil {
			time.Sleep(5 * time.Millisecond)
		}
		cancel()
	}()
	if err := c.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if got := countGzipLines(t, path); got != 2 {
		t.Errorf("lines = %d, want 2", got)
	}
}

func TestStreamCollector_RepairsFileAfterCrash(t *testing.T) {
	tmpDir := t.TempDir()
	cfg := testStreamConfig("btcusdt")
	cfg.Streams[0].DTFormat = "today"
	path := filepath.Join(tmpDir, "btcusdt", "today.jsonl.gz")
	leaveUnfinished(t, path)

	c, err := NewStreamCollector(cfg, tmpDir)
	if err != nil {
		t.Fatal(err)
	}
	msgs := make(chan wsPkg.Message, 1)
	msgs <- wsPkg.Message{Stream: "btcusdt@aggTrade", Data: json.RawMessage(`{"E":1738189200000}`)}
	close(msgs)
	c.receive(msgs)
	c.closeHandlers()

	if got := countGzipLines(t, path); got != 2 {
		t.Errorf("lines = %d, want 2", got)
	}
	if c.preparing {
		t.Error("health checks are still suspended")
	}
}

// A repair may outlast the streamer's 1000-message channel; nothing may be lost or reordered.
func TestBufferUntil_KeepsEverythingThatArrivesMeanwhile(t *testing.T) {
	const n = 5000
	ready := make(chan struct{})
	msgs := make(chan wsPkg.Message) // unbuffered: a send only succeeds if it is being read
	go func() {
		for i := range n {
			msgs <- wsPkg.Message{Stream: fmt.Sprint(i)}
		}
		close(msgs)
		close(ready)
	}()

	got := bufferUntil(ready, msgs)
	if len(got) != n {
		t.Fatalf("got %d messages, want %d", len(got), n)
	}
	for i, msg := range got {
		if msg.Stream != fmt.Sprint(i) {
			t.Fatalf("message %d is %s", i, msg.Stream)
		}
	}
}

func TestStreamCollector_NoHealthCheckWhilePreparing(t *testing.T) {
	conn := listenNotify(t)
	c, err := NewStreamCollector(testStreamConfig("btcusdt"), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer c.closeHandlers()

	c.setPreparing(true)
	c.checkHealth()
	_ = conn.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	buf := make([]byte, 256)
	if n, err := conn.Read(buf); err == nil {
		t.Errorf("unexpected notification while preparing: %q", buf[:n])
	}

	c.setPreparing(false)
	c.checkHealth()
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := conn.Read(buf); err != nil {
		t.Errorf("expected a failure once preparing is over: %v", err)
	}
}

// Streams buffer for up to streamFlushInterval; REST responses must be on disk at once.
func TestCollectors_FlushIntervals(t *testing.T) {
	now := time.Now()
	line := []byte("{\"some\":\"data\"}\n")
	rest, err := NewRestCollector(makeRestConfig("http://localhost", ""), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer rest.closeHandlers()
	stream, err := NewStreamCollector(testStreamConfig("btcusdt"), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer stream.closeHandlers()

	for name, tc := range map[string]struct {
		handler interface {
			Write(time.Time, []byte) (int, error)
			TotalBytesWritten() int64
		}
		reachesDisk bool
	}{
		"rest":   {rest.handlers["test"], true},
		"stream": {stream.handlers["btcusdt@aggTrade"], false},
	} {
		if _, err := tc.handler.Write(now, line); err != nil { // always flushed
			t.Fatal(err)
		}
		before := tc.handler.TotalBytesWritten()
		if _, err := tc.handler.Write(now, line); err != nil {
			t.Fatal(err)
		}
		if got := tc.handler.TotalBytesWritten() > before; got != tc.reachesDisk {
			t.Errorf("%s: second write reached disk = %v, want %v", name, got, tc.reachesDisk)
		}
	}
}
