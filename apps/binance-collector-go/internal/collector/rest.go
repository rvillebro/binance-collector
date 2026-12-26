package collector

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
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

const (
	// maxResponseBytes bounds one REST response; a larger body is dropped, not cut off.
	maxResponseBytes = 10 * 1024 * 1024
	// defaultRetryAfter is the wait after a 429 without a usable Retry-After header.
	defaultRetryAfter = 60.0
	// maxRetryAfter caps a Retry-After wait so the health check can bound how long one poll may take.
	maxRetryAfter = 300.0
	// restFlushInterval flushes every response: polls are infrequent, so it costs almost nothing.
	restFlushInterval = 0
)

// errResponseTooLarge marks a 2xx body over maxResponseBytes; retrying would not help.
var errResponseTooLarge = errors.New("response body too large")

// RestCollector implements the Collector interface for REST polling.
type RestCollector struct {
	cfg      *config.RestCollectorConfig
	handlers map[string]*filehandler.DatetimeFileHandler // keyed by ep.Name
	notifier *notifier.Notifier
	client   *http.Client

	maxPollDuration float64 // worst-case seconds for one doPoll call; see worstCasePollDuration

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
		h, err := filehandler.NewDatetimeFileHandler(ep.Name, pattern, ep.DTFormat, ep.DTTimezone, restFlushInterval)
		if err != nil {
			return nil, fmt.Errorf("failed to create file handler for %s: %w", ep.Name, err)
		}
		handlers[ep.Name] = h
	}

	timeout := time.Duration(cfg.Timeout * float64(time.Second))

	return &RestCollector{
		cfg:      cfg,
		handlers: handlers,
		notifier: n,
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
		maxPollDuration: worstCasePollDuration(cfg),
		lastPollTimes:   make(map[string]time.Time, len(cfg.Endpoints)),
		activeEndpoints: make(map[string]bool, len(cfg.Endpoints)),
		stats:           Stats{StartTime: time.Now()},
	}, nil
}

// worstCasePollDuration is the longest one doPoll call can take in seconds: every
// attempt times out, and every retry waits its longest (the larger of the exponential
// backoff and the capped Retry-After).
func worstCasePollDuration(cfg *config.RestCollectorConfig) float64 {
	total := float64(cfg.MaxRetries+1) * cfg.Timeout
	for i := 0; i < cfg.MaxRetries; i++ {
		total += math.Max(math.Pow(float64(cfg.ExponentialBase), float64(i)), maxRetryAfter)
	}
	return total
}

// Run starts the REST collector. It returns nil once ctx is cancelled. If an endpoint
// stops for any other reason, Run cancels the others and returns that endpoint's error,
// so the process exits non-zero and systemd's Restart= can act.
func (c *RestCollector) Run(parent context.Context) error {
	defer c.closeHandlers()

	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	if c.notifier.Enabled() {
		_ = c.notifier.Ready()
	}

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)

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
			err := c.pollEndpoint(ctx, ep)
			if parent.Err() != nil {
				return // shutting down
			}
			if err == nil || errors.Is(err, context.Canceled) {
				// Cancelled by another endpoint's failure, which is reported instead.
				if ctx.Err() != nil {
					return
				}
				err = fmt.Errorf("polling stopped unexpectedly")
			}
			errOnce.Do(func() {
				firstErr = fmt.Errorf("endpoint %s: %w", ep.Name, err)
				log.Printf("Error polling endpoint %s, stopping all endpoints: %v", ep.Name, err)
				cancel()
			})
		}(ep)
	}

	wg.Wait()
	return firstErr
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

	handler := c.handlers[ep.Name]
	if err := handler.Prepare(time.Now()); err != nil {
		log.Printf("Failed to prepare file for %s, will retry on write: %v", ep.Name, err)
	}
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
// Returns (data, nil) on success, (nil, nil) on a failed poll (retries exhausted or a
// non-retryable response), and (nil, err) on ctx cancel or a request that cannot be built.
// A connection error, a failed body read, a 5xx, a 429 or a 2xx body that is not valid
// JSON is retried.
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
				data, readErr := readJSONBody(resp.Body)
				_ = resp.Body.Close()
				if errors.Is(readErr, errResponseTooLarge) {
					log.Printf("Dropping response for endpoint %s: %v", ep.Name, readErr)
					return nil, nil // the same request would be too large again
				}
				if readErr == nil {
					return data, nil
				}
				delay = math.Pow(float64(c.cfg.ExponentialBase), float64(attempt))
				log.Printf("Bad response body for endpoint %s (attempt %d/%d): %v",
					ep.Name, attempt+1, c.cfg.MaxRetries+1, readErr)

			case resp.StatusCode == 429:
				_ = resp.Body.Close()
				delay = parseRetryAfter(resp.Header.Get("Retry-After"))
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

// readJSONBody reads a 2xx body, newline-terminated for JSONL. It fails with
// errResponseTooLarge past maxResponseBytes, and with another error if the read
// breaks off or the body is not valid JSON.
func readJSONBody(body io.Reader) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(body, maxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("reading body: %w", err)
	}
	if len(data) > maxResponseBytes {
		return nil, fmt.Errorf("%w: over %d bytes", errResponseTooLarge, maxResponseBytes)
	}
	if !json.Valid(data) {
		return nil, fmt.Errorf("body is not valid JSON (%d bytes)", len(data))
	}
	if data[len(data)-1] != '\n' {
		data = append(data, '\n')
	}
	return data, nil
}

// parseRetryAfter returns the seconds to wait from a Retry-After header: defaultRetryAfter
// if it is absent or not a number of seconds (e.g. an HTTP-date), capped at maxRetryAfter.
func parseRetryAfter(header string) float64 {
	secs, err := strconv.ParseFloat(header, 64)
	if err != nil || math.IsNaN(secs) {
		return defaultRetryAfter
	}
	return math.Min(math.Max(secs, 0), maxRetryAfter)
}

// runWatchdog sends watchdog heartbeats and health failures. READY=1 is sent by Run.
func (c *RestCollector) runWatchdog(ctx context.Context, interval time.Duration) {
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
// to accommodate a worst-case poll (timeouts and retry waits).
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
