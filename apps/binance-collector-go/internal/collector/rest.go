package collector

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/rvillebro/binance-collector/apps/binance-collector-go/internal/config"
	"github.com/rvillebro/binance-collector/apps/binance-collector-go/internal/filehandler"
	"github.com/rvillebro/binance-collector/apps/binance-collector-go/internal/notifier"
)

// RestCollector implements the Collector interface for REST polling.
type RestCollector struct {
	cfg      *config.RestCollectorConfig
	handlers map[string]*filehandler.DatetimeFileHandler // keyed by ep.Path
	notifier *notifier.Notifier
	client   *http.Client

	maxPollDuration float64 // sum of exponential backoff delays across all retry attempts

	mu              sync.Mutex
	lastPollTimes   map[string]time.Time // keyed by ep.Name
	activeEndpoints map[string]bool      // keyed by ep.Name
	stats           Stats
}

// NewRestCollector creates a new RestCollector.
func NewRestCollector(cfg *config.RestCollectorConfig, outDir string) (*RestCollector, error) {
	n, err := notifier.NewNotifier()
	if err != nil {
		return nil, fmt.Errorf("failed to create notifier: %w", err)
	}

	handlers := make(map[string]*filehandler.DatetimeFileHandler, len(cfg.Endpoints))
	for _, ep := range cfg.Endpoints {
		pattern := filepath.Join(outDir, ep.FilePattern)
		h, err := filehandler.NewDatetimeFileHandler(ep.Name, pattern, ep.DTFormat, ep.DTTimezone)
		if err != nil {
			return nil, fmt.Errorf("failed to create file handler for %s: %w", ep.Name, err)
		}
		handlers[ep.Path] = h
	}

	var maxPollDuration float64
	for i := 0; i < cfg.MaxRetries; i++ {
		maxPollDuration += math.Pow(float64(cfg.ExponentialBase), float64(i))
	}

	timeout := time.Duration(cfg.Timeout * float64(time.Second))

	return &RestCollector{
		cfg:             cfg,
		handlers:        handlers,
		notifier:        n,
		client: &http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12},
				MaxIdleConns:        cfg.ConnectionLimit,
				MaxIdleConnsPerHost: cfg.ConnectionLimitPerHost,
				MaxConnsPerHost:     cfg.ConnectionLimit,
				IdleConnTimeout:     90 * time.Second,
			},
		},
		maxPollDuration: maxPollDuration,
		lastPollTimes:   make(map[string]time.Time, len(cfg.Endpoints)),
		activeEndpoints: make(map[string]bool, len(cfg.Endpoints)),
		stats:           Stats{StartTime: time.Now()},
	}, nil
}

// Run starts the REST collector.
func (c *RestCollector) Run(ctx context.Context) error {
	defer c.closeHandlers()

	var wg sync.WaitGroup

	if interval, ok := watchdogInterval(); ok {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.runWatchdog(ctx, interval)
		}()
	}

	for _, ep := range c.cfg.Endpoints {
		wg.Add(1)
		go func(ep config.RestEndpointConfig) {
			defer wg.Done()
			if err := c.pollEndpoint(ctx, ep); err != nil && err != context.Canceled {
				log.Printf("Error polling endpoint %s: %v", ep.Name, err)
			}
		}(ep)
	}

	wg.Wait()
	return nil
}

func (c *RestCollector) pollEndpoint(ctx context.Context, ep config.RestEndpointConfig) error {
	// Record start time for health check (before start_delay, matching Python)
	c.mu.Lock()
	c.lastPollTimes[ep.Name] = time.Now()
	c.mu.Unlock()

	if ep.StartDelay > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(ep.StartDelay * float64(time.Second))):
		}
	}

	// Mark active after start_delay elapses (matching Python _active_endpoints)
	c.mu.Lock()
	c.activeEndpoints[ep.Name] = true
	c.mu.Unlock()

	handler := c.handlers[ep.Path]
	ticker := time.NewTicker(time.Duration(ep.PollingInterval * float64(time.Second)))
	defer ticker.Stop()

	for {
		data, err := c.doPoll(ctx, ep)
		if err != nil {
			return err
		}
		if data != nil {
			now := time.Now()
			if _, err := handler.Write(now, data); err != nil {
				log.Printf("Failed to write data for %s: %v", ep.Name, err)
			} else {
				c.mu.Lock()
				c.lastPollTimes[ep.Name] = now
				c.stats.ProcessedCount++
				c.mu.Unlock()
			}
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// doPoll makes an HTTP GET request with retry logic matching Python's _poll_endpoint.
// Returns (data, nil) on success, (nil, nil) on non-retryable failure, (nil, err) on ctx cancel.
func (c *RestCollector) doPoll(ctx context.Context, ep config.RestEndpointConfig) ([]byte, error) {
	url := fmt.Sprintf("%s/%s", c.cfg.BaseURL, ep.Path)

	for attempt := 0; attempt <= c.cfg.MaxRetries; attempt++ {
		req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
		if err != nil {
			return nil, fmt.Errorf("creating request for %s: %w", ep.Name, err)
		}
		req.Header.Set("User-Agent", "Binance-Collector/1.0 (Go)")

		var delay float64

		resp, err := c.client.Do(req)
		if err != nil {
			delay = math.Pow(float64(c.cfg.ExponentialBase), float64(attempt))
			log.Printf("Connection error for endpoint %s (attempt %d/%d): %v",
				ep.Name, attempt+1, c.cfg.MaxRetries+1, err)
		} else {
			switch {
			case resp.StatusCode >= 200 && resp.StatusCode < 300:
				data, readErr := io.ReadAll(io.LimitReader(resp.Body, 10*1024*1024))
				_ = resp.Body.Close()
				if readErr != nil {
					return nil, fmt.Errorf("reading response for %s: %w", ep.Name, readErr)
				}
				if len(data) > 0 && data[len(data)-1] != '\n' {
					data = append(data, '\n')
				}
				return data, nil

			case resp.StatusCode == 429:
				_ = resp.Body.Close()
				retryAfterStr := resp.Header.Get("Retry-After")
				retryAfter, err := strconv.Atoi(retryAfterStr)
				if err != nil || retryAfterStr == "" {
					retryAfter = 60
				}
				delay = float64(retryAfter)
				log.Printf("Rate limited for endpoint %s, waiting %.0fs", ep.Name, delay)

			case resp.StatusCode >= 500 && resp.StatusCode < 600:
				_ = resp.Body.Close()
				delay = math.Pow(float64(c.cfg.ExponentialBase), float64(attempt))
				log.Printf("Server error %d for endpoint %s (attempt %d/%d)",
					resp.StatusCode, ep.Name, attempt+1, c.cfg.MaxRetries+1)

			default:
				_ = resp.Body.Close()
				log.Printf("REST request failed with status %d for endpoint %s", resp.StatusCode, ep.Name)
				return nil, nil // client error — no retry
			}
		}

		if attempt < c.cfg.MaxRetries {
			log.Printf("Retrying endpoint %s after %.1fs", ep.Name, delay)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(delay * float64(time.Second))):
			}
		}
	}

	return nil, nil // retries exhausted
}

func (c *RestCollector) runWatchdog(ctx context.Context, interval time.Duration) {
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

func (c *RestCollector) checkHealth() {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	for _, ep := range c.cfg.Endpoints {
		lastTime, exists := c.lastPollTimes[ep.Name]
		if !exists {
			log.Printf("Endpoint %s never started", ep.Name)
			_ = c.notifier.NotifyError(fmt.Sprintf("Endpoint %s never initialized", ep.Name))
			continue
		}

		staleness := now.Sub(lastTime)
		threshold := staleThreshold(c.activeEndpoints[ep.Name], ep, c.maxPollDuration)

		if staleness > threshold {
			log.Printf("Endpoint %s stale: %v (threshold: %v)", ep.Name, staleness, threshold)
			_ = c.notifier.NotifyError(fmt.Sprintf("Endpoint %s stale: %v", ep.Name, staleness))
		}
	}
}

// Stats returns the current collector statistics.
func (c *RestCollector) Stats() Stats {
	c.mu.Lock()
	handlers := make([]*filehandler.DatetimeFileHandler, 0, len(c.handlers))
	for _, h := range c.handlers {
		handlers = append(handlers, h)
	}
	s := c.stats
	c.mu.Unlock()

	s.BytesWritten = 0
	for _, h := range handlers {
		s.BytesWritten += h.TotalBytesWritten()
	}
	return s
}

// staleThreshold returns the staleness duration after which an endpoint is
// considered unhealthy. Before start_delay elapses (active=false) the window
// is 2×start_delay+60s; once active it grows to 2×polling_interval+maxPollDuration+60s
// to accommodate worst-case retry backoff.
func staleThreshold(active bool, ep config.RestEndpointConfig, maxPollDuration float64) time.Duration {
	var secs float64
	if !active {
		secs = 2*ep.StartDelay + 60
	} else {
		secs = 2*ep.PollingInterval + maxPollDuration + 60
	}
	return time.Duration(secs * float64(time.Second))
}

func (c *RestCollector) closeHandlers() {
	for _, h := range c.handlers {
		_ = h.Close()
	}
	if c.notifier != nil {
		_ = c.notifier.Close()
	}
}
