package collector

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rvillebro/binance-collector/apps/binance-collector-go/internal/config"
)

// pollOnce runs one doPoll against a server built from handler.
func pollOnce(t *testing.T, handler http.HandlerFunc, maxRetries int) ([]byte, error) {
	t.Helper()
	server := httptest.NewServer(handler)
	defer server.Close()

	tmpDir := t.TempDir()
	cfg := makeRestConfig(server.URL, tmpDir)
	cfg.MaxRetries = maxRetries
	cfg.ExponentialBase = 1 // 1 s backoff keeps retry tests short
	c, err := NewRestCollector(cfg, tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}
	defer c.closeHandlers()
	return c.doPoll(context.Background(), cfg.Endpoints[0])
}

func TestDoPoll_BrokenBodyReadIsRetried(t *testing.T) {
	var calls atomic.Int32
	data, err := pollOnce(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			// Promise a longer body than is sent, then drop the connection.
			w.Header().Set("Content-Length", "100")
			_, _ = w.Write([]byte(`{"price":`))
			conn, _, _ := w.(http.Hijacker).Hijack()
			_ = conn.Close()
			return
		}
		_, _ = fmt.Fprintln(w, `{"price":"1"}`)
	}, 1)

	if err != nil {
		t.Fatalf("expected the broken read to be retried, got error %v", err)
	}
	if string(data) != "{\"price\":\"1\"}\n" {
		t.Errorf("unexpected data %q", data)
	}
	if calls.Load() != 2 {
		t.Errorf("expected 2 calls, got %d", calls.Load())
	}
}

func TestDoPoll_InvalidJSONIsRetried(t *testing.T) {
	var calls atomic.Int32
	data, err := pollOnce(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			_, _ = fmt.Fprint(w, `<html>gateway hiccup</html>`)
			return
		}
		_, _ = fmt.Fprint(w, `[]`)
	}, 1)

	if err != nil || string(data) != "[]\n" {
		t.Errorf("expected retried valid body \"[]\\n\", got %q, %v", data, err)
	}
}

func TestDoPoll_OversizedBodyIsDropped(t *testing.T) {
	var calls atomic.Int32
	data, err := pollOnce(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = fmt.Fprintf(w, `"%s"`, strings.Repeat("x", maxResponseBytes))
	}, 2)

	if err != nil || data != nil {
		t.Errorf("expected (nil, nil) for an oversized body, got %d bytes, %v", len(data), err)
	}
	if calls.Load() != 1 {
		t.Errorf("expected no retry for an oversized body, got %d calls", calls.Load())
	}
}

func TestParseRetryAfter(t *testing.T) {
	cases := map[string]float64{
		"":                              defaultRetryAfter,
		"5":                             5,
		"1.5":                           1.5,
		"-3":                            0,
		"100000":                        maxRetryAfter,
		"NaN":                           defaultRetryAfter,
		"Wed, 21 Oct 2026 07:28:00 GMT": defaultRetryAfter,
	}
	for header, want := range cases {
		if got := parseRetryAfter(header); got != want {
			t.Errorf("parseRetryAfter(%q) = %v, want %v", header, got, want)
		}
	}
}

func TestRestCollector_StaleThresholdCoversTimedOutRetries(t *testing.T) {
	tmpDir := t.TempDir()
	cfg := makeRestConfig("http://localhost:0", tmpDir)
	cfg.Timeout = 30
	cfg.MaxRetries = 3
	cfg.Endpoints[0].PollingInterval = 5
	c, err := NewRestCollector(cfg, tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}
	// Four attempts that each time out after 30 s, plus backoff: 127 s.
	if got := staleThreshold(true, cfg.Endpoints[0], c.maxPollDuration); got < 127*time.Second {
		t.Errorf("threshold %v does not cover a 127 s poll", got)
	}
}

func TestRestCollector_RunFailsWhenAnEndpointStops(t *testing.T) {
	tmpDir := t.TempDir()
	cfg := makeRestConfig("http://bad host", tmpDir) // requests cannot be built
	slow := cfg.Endpoints[0]
	slow.Name = "slow"
	slow.StartDelay = 3600
	cfg.Endpoints = append(cfg.Endpoints, slow)
	c, err := NewRestCollector(cfg, tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}

	errCh := make(chan error, 1)
	go func() { errCh <- c.Run(context.Background()) }()

	select {
	case err := <-errCh:
		if err == nil || !strings.Contains(err.Error(), "endpoint test") {
			t.Errorf("expected an error naming endpoint test, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after an endpoint failed")
	}
}

func TestRestCollector_RunReturnsNilOnShutdown(t *testing.T) {
	tmpDir := t.TempDir()
	cfg := makeRestConfig("http://localhost:0", tmpDir)
	cfg.Endpoints[0].StartDelay = 3600
	c, err := NewRestCollector(cfg, tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- c.Run(ctx) }()
	time.Sleep(50 * time.Millisecond)
	cancel()

	if err := <-errCh; err != nil {
		t.Errorf("expected nil on shutdown, got %v", err)
	}
}

func TestStreamCollector_RunFailsOnUnusableBaseURL(t *testing.T) {
	tmpDir := t.TempDir()
	cfg := &config.StreamCollectorConfig{
		BaseURL:         "ws://bad host",
		RefreshInterval: 3600,
		Timeout:         1,
		ReadTimeout:     1,
		Streams: []config.StreamConfig{{
			Name: "btc", Stream: "btcusdt@aggTrade", StaleTimeout: 10,
			FilePattern: "{name}/{dt}.jsonl.gz", DTFormat: "2006-01-02", DTTimezone: "UTC",
		}},
	}
	c, err := NewStreamCollector(cfg, tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}

	errCh := make(chan error, 1)
	go func() { errCh <- c.Run(context.Background()) }()

	select {
	case err := <-errCh:
		if err == nil || !strings.Contains(err.Error(), "invalid base URL") {
			t.Errorf("expected an invalid base URL error, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return for an unusable base URL")
	}
}

// listenNotify sets NOTIFY_SOCKET to a fresh socket and leaves WATCHDOG_USEC unset,
// as for a Type=notify unit without WatchdogSec=.
func listenNotify(t *testing.T) *net.UnixConn {
	t.Helper()
	path := filepath.Join(t.TempDir(), "notify.sock")
	conn, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: path, Net: "unixgram"})
	if err != nil {
		t.Fatalf("failed to listen on notify socket: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	t.Setenv("NOTIFY_SOCKET", path)
	t.Setenv("WATCHDOG_USEC", "")
	return conn
}

func TestRestCollector_ReadyWithoutWatchdog(t *testing.T) {
	notify := listenNotify(t)
	tmpDir := t.TempDir()
	cfg := makeRestConfig("http://localhost:0", tmpDir)
	cfg.Endpoints[0].StartDelay = 3600
	c, err := NewRestCollector(cfg, tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = c.Run(ctx) }()

	_ = notify.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 256)
	n, err := notify.Read(buf)
	if err != nil {
		t.Fatalf("no notification received: %v", err)
	}
	if got := string(buf[:n]); got != "READY=1\n" {
		t.Errorf("expected READY=1, got %q", got)
	}
}
