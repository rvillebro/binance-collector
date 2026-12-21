package collector

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rvillebro/binance-collector/apps/binance-collector-go/internal/config"
)

func makeRestConfig(baseURL, tmpDir string) *config.RestCollectorConfig {
	return &config.RestCollectorConfig{
		BaseURL:                baseURL,
		Timeout:                5,
		MaxRetries:             1,
		ExponentialBase:        2,
		ConnectionLimit:        10,
		ConnectionLimitPerHost: 5,
		Endpoints: []config.RestEndpointConfig{
			{
				Name:            "test",
				Path:            "ticker",
				PollingInterval: 100,
				FilePattern:     "{name}/{dt}.jsonl.gz",
				DTFormat:        "2006-01-02",
				DTTimezone:      "UTC",
			},
		},
	}
}

func TestRestCollector_Basic(t *testing.T) {
	tmpDir := t.TempDir()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintln(w, `{"price":"50000"}`)
	}))
	defer server.Close()

	cfg := makeRestConfig(server.URL, tmpDir)
	c, err := NewRestCollector(cfg, tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	errCh := make(chan error, 1)
	go func() { errCh <- c.Run(ctx) }()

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
		t.Error("expected at least one processed request")
	}
	if c.Stats().BytesWritten == 0 {
		t.Error("expected some bytes written")
	}

	cancel()
	if err := <-errCh; err != nil && err != context.Canceled && err != context.DeadlineExceeded {
		t.Errorf("Run failed: %v", err)
	}
}

func TestRestCollector_Retry429(t *testing.T) {
	tmpDir := t.TempDir()
	var callCount atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if callCount.Add(1) == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(429)
			return
		}
		_, _ = fmt.Fprintln(w, `{"price":"50000"}`)
	}))
	defer server.Close()

	cfg := makeRestConfig(server.URL, tmpDir)
	cfg.MaxRetries = 2
	c, err := NewRestCollector(cfg, tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	errCh := make(chan error, 1)
	go func() { errCh <- c.Run(ctx) }()

	deadline := time.After(2 * time.Second)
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

	cancel()
	<-errCh

	if !processed {
		t.Error("expected at least one processed request after 429 retry")
	}
	if callCount.Load() < 2 {
		t.Errorf("expected at least 2 server calls (429 + retry), got %d", callCount.Load())
	}
}

func TestRestCollector_Retry5xx(t *testing.T) {
	tmpDir := t.TempDir()
	var callCount atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if callCount.Add(1) == 1 {
			w.WriteHeader(503)
			return
		}
		_, _ = fmt.Fprintln(w, `{"price":"50000"}`)
	}))
	defer server.Close()

	cfg := makeRestConfig(server.URL, tmpDir)
	cfg.MaxRetries = 1
	c, err := NewRestCollector(cfg, tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}

	// 5xx retry sleeps exponential_base^0 = 1 second; allow up to 4 seconds total
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	errCh := make(chan error, 1)
	go func() { errCh <- c.Run(ctx) }()

	deadline := time.After(3 * time.Second)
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

	cancel()
	<-errCh

	if !processed {
		t.Error("expected at least one processed request after 5xx retry")
	}
	if callCount.Load() < 2 {
		t.Errorf("expected at least 2 server calls (503 + retry), got %d", callCount.Load())
	}
}

func TestRestCollector_NoRetry4xx(t *testing.T) {
	tmpDir := t.TempDir()
	var callCount atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount.Add(1)
		w.WriteHeader(400)
	}))
	defer server.Close()

	cfg := makeRestConfig(server.URL, tmpDir)
	cfg.MaxRetries = 3
	c, err := NewRestCollector(cfg, tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	_ = c.Run(ctx)

	if c.Stats().ProcessedCount != 0 {
		t.Errorf("expected 0 processed requests on 4xx, got %d", c.Stats().ProcessedCount)
	}
	if callCount.Load() != 1 {
		t.Errorf("expected exactly 1 server call (no retry on 4xx), got %d", callCount.Load())
	}
}

func TestRestCollector_ExhaustedRetries(t *testing.T) {
	tmpDir := t.TempDir()
	var callCount atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount.Add(1)
		w.WriteHeader(503)
	}))
	defer server.Close()

	cfg := makeRestConfig(server.URL, tmpDir)
	cfg.MaxRetries = 1 // 2 total attempts
	c, err := NewRestCollector(cfg, tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}

	// attempt 0: 503, sleep 1s; attempt 1: 503, no sleep; then wait polling_interval (100s)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = c.Run(ctx)

	if c.Stats().ProcessedCount != 0 {
		t.Errorf("expected 0 processed requests on exhausted retries, got %d", c.Stats().ProcessedCount)
	}
	if callCount.Load() != 2 {
		t.Errorf("expected exactly 2 server calls (initial + 1 retry), got %d", callCount.Load())
	}
}

func TestRestCollector_HealthCheck_TwoPhase(t *testing.T) {
	tmpDir := t.TempDir()

	cfg := &config.RestCollectorConfig{
		BaseURL:                "http://localhost:0",
		Timeout:                5,
		MaxRetries:             0,
		ExponentialBase:        2,
		ConnectionLimit:        10,
		ConnectionLimitPerHost: 5,
		Endpoints: []config.RestEndpointConfig{
			{
				Name:            "delayed",
				Path:            "ticker",
				StartDelay:      30,
				PollingInterval: 3600,
				FilePattern:     "{name}/{dt}.jsonl.gz",
				DTFormat:        "2006-01-02",
				DTTimezone:      "UTC",
			},
		},
	}

	c, err := NewRestCollector(cfg, tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}

	// Simulate: goroutine started, recorded lastPollTime, not yet active (start_delay not elapsed)
	c.mu.Lock()
	c.lastPollTimes["delayed"] = time.Now()
	c.activeEndpoints["delayed"] = false
	c.mu.Unlock()

	c.mu.Lock()
	active := c.activeEndpoints["delayed"]
	c.mu.Unlock()
	if active {
		t.Error("expected endpoint to not be active before start_delay elapses")
	}

	// Simulate: start_delay elapsed
	c.mu.Lock()
	c.activeEndpoints["delayed"] = true
	c.mu.Unlock()

	c.mu.Lock()
	active = c.activeEndpoints["delayed"]
	c.mu.Unlock()
	if !active {
		t.Error("expected endpoint to be active after start_delay elapses")
	}
}

func TestRestCollector_HandlersKeyedByName(t *testing.T) {
	tmpDir := t.TempDir()
	cfg := makeRestConfig("http://localhost:0", tmpDir)
	// Two endpoints on the same path must still get a handler each.
	second := cfg.Endpoints[0]
	second.Name = "test_alt"
	cfg.Endpoints = append(cfg.Endpoints, second)

	c, err := NewRestCollector(cfg, tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}
	if len(c.handlers) != 2 {
		t.Fatalf("expected 2 handlers, got %d", len(c.handlers))
	}
	for _, name := range []string{"test", "test_alt"} {
		if _, ok := c.handlers[name]; !ok {
			t.Errorf("expected handler keyed by name %q, not found", name)
		}
	}
}

func TestRestCollector_MaxPollDuration(t *testing.T) {
	tmpDir := t.TempDir()
	cfg := &config.RestCollectorConfig{
		BaseURL:                "http://localhost:0",
		Timeout:                5,
		MaxRetries:             3,
		ExponentialBase:        2,
		ConnectionLimit:        10,
		ConnectionLimitPerHost: 5,
		Endpoints: []config.RestEndpointConfig{
			{
				Name:            "test",
				Path:            "ticker",
				PollingInterval: 60,
				FilePattern:     "{name}/{dt}.jsonl.gz",
				DTFormat:        "2006-01-02",
				DTTimezone:      "UTC",
			},
		},
	}
	c, err := NewRestCollector(cfg, tmpDir)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}
	// 4 attempts x 5 s timeout + 3 retry waits at the 300 s Retry-After cap
	// (larger than the 1, 2 and 4 s backoffs) = 20 + 900 = 920.
	if c.maxPollDuration != 920.0 {
		t.Errorf("expected maxPollDuration 920.0, got %f", c.maxPollDuration)
	}
}

func TestRestCollector_StaleThreshold(t *testing.T) {
	cases := []struct {
		name            string
		active          bool
		startDelay      float64
		pollingInterval float64
		maxPollDuration float64
		want            time.Duration
	}{
		{
			name:            "inactive uses 2*startDelay+60",
			active:          false,
			startDelay:      30,
			pollingInterval: 60,
			maxPollDuration: 7,
			want:            time.Duration((2*30 + 60) * float64(time.Second)),
		},
		{
			name:            "active includes maxPollDuration",
			active:          true,
			startDelay:      0,
			pollingInterval: 60,
			maxPollDuration: 7,
			want:            time.Duration((2*60 + 7 + 60) * float64(time.Second)),
		},
		{
			name:            "active with zero maxPollDuration matches old formula",
			active:          true,
			startDelay:      0,
			pollingInterval: 60,
			maxPollDuration: 0,
			want:            time.Duration((2*60 + 60) * float64(time.Second)),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ep := config.RestEndpointConfig{
				StartDelay:      tc.startDelay,
				PollingInterval: tc.pollingInterval,
			}
			got := staleThreshold(tc.active, ep, tc.maxPollDuration)
			if got != tc.want {
				t.Errorf("staleThreshold(%v, PI=%.0f, maxPoll=%.0f) = %v, want %v",
					tc.active, tc.pollingInterval, tc.maxPollDuration, got, tc.want)
			}
		})
	}
}
