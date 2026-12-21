package config

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"
)

// StreamConfig defines the configuration for a single WebSocket stream.
type StreamConfig struct {
	Name         string  `json:"name"`
	Stream       string  `json:"stream"`
	StaleTimeout float64 `json:"stale_timeout"`
	FilePattern  string  `json:"file_pattern"`
	DTFormat     string  `json:"dt_format"`
	DTTimezone   string  `json:"dt_timezone"`
}

// StreamCollectorConfig defines the overall configuration for the WebSocket collector.
type StreamCollectorConfig struct {
	BaseURL                string         `json:"base_url"`
	RefreshInterval        float64        `json:"refresh_interval"` // seconds
	Timeout                float64        `json:"timeout"`          // seconds
	ReadTimeout            float64        `json:"read_timeout"`     // seconds without any frame before reconnecting
	ConnectionLimit        int            `json:"connection_limit"`
	ConnectionLimitPerHost int            `json:"connection_limit_per_host"`
	Streams                []StreamConfig `json:"streams"`
}

// RestEndpointConfig defines the configuration for a single REST endpoint.
type RestEndpointConfig struct {
	Name            string  `json:"name"`
	Path            string  `json:"path"`
	StartDelay      float64 `json:"start_delay"`
	PollingInterval float64 `json:"polling_interval"` // seconds
	FilePattern     string  `json:"file_pattern"`
	DTFormat        string  `json:"dt_format"`
	DTTimezone      string  `json:"dt_timezone"`
}

// RestCollectorConfig defines the overall configuration for the REST collector.
type RestCollectorConfig struct {
	BaseURL                string               `json:"base_url"`
	Timeout                float64              `json:"timeout"` // seconds
	MaxRetries             int                  `json:"max_retries"`
	ExponentialBase        int                  `json:"exponential_base"`
	ConnectionLimit        int                  `json:"connection_limit"`
	ConnectionLimitPerHost int                  `json:"connection_limit_per_host"`
	Endpoints              []RestEndpointConfig `json:"endpoints"`
}

// Default values.
const (
	DefaultStreamBaseURL                = "wss://data-stream.binance.vision"
	DefaultStreamRefreshInterval        = 82800.0 // 23 hours
	DefaultStreamTimeout                = 30.0
	DefaultStreamReadTimeout            = 300.0 // 5 minutes; covers Binance's 20 s (spot) and 3 min (futures) pings
	DefaultStreamConnectionLimit        = 100
	DefaultStreamConnectionLimitPerHost = 30
	DefaultStreamStaleTimeout           = 10.0
	DefaultStreamFilePattern            = "{name}/{dt}.jsonl.gz"
	DefaultStreamDTFormat               = "2006-01-02"
	DefaultStreamDTTimezone             = "UTC"

	DefaultRestBaseURL                = "https://api.binance.com"
	DefaultRestTimeout                = 30.0
	DefaultRestMaxRetries             = 3
	DefaultRestExponentialBase        = 2
	DefaultRestConnectionLimit        = 100
	DefaultRestConnectionLimitPerHost = 30
	DefaultRestPollingInterval        = 3600.0
	DefaultRestFilePattern            = "{name}/{dt}.jsonl.gz"
	DefaultRestDTFormat               = "2006-01-02"
	DefaultRestDTTimezone             = "UTC"
)

// UnmarshalJSON decodes a stream entry on top of the defaults, so a field that is
// left out takes its default while an explicit value, including 0, is kept.
func (s *StreamConfig) UnmarshalJSON(data []byte) error {
	type plain StreamConfig
	p := plain{
		StaleTimeout: DefaultStreamStaleTimeout,
		FilePattern:  DefaultStreamFilePattern,
		DTFormat:     DefaultStreamDTFormat,
		DTTimezone:   DefaultStreamDTTimezone,
	}
	if err := json.Unmarshal(data, &p); err != nil {
		return err
	}
	*s = StreamConfig(p)
	return nil
}

// UnmarshalJSON decodes an endpoint entry on top of the defaults, so a field that
// is left out takes its default while an explicit value, including 0, is kept.
func (e *RestEndpointConfig) UnmarshalJSON(data []byte) error {
	type plain RestEndpointConfig
	p := plain{
		PollingInterval: DefaultRestPollingInterval,
		FilePattern:     DefaultRestFilePattern,
		DTFormat:        DefaultRestDTFormat,
		DTTimezone:      DefaultRestDTTimezone,
	}
	if err := json.Unmarshal(data, &p); err != nil {
		return err
	}
	*e = RestEndpointConfig(p)
	return nil
}

// LoadStreamConfig loads and validates the stream collector configuration from a JSON file.
// Fields left out of the file take their defaults; explicit values are validated as given.
func LoadStreamConfig(path string) (*StreamCollectorConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	cfg := StreamCollectorConfig{
		BaseURL:                DefaultStreamBaseURL,
		RefreshInterval:        DefaultStreamRefreshInterval,
		Timeout:                DefaultStreamTimeout,
		ReadTimeout:            DefaultStreamReadTimeout,
		ConnectionLimit:        DefaultStreamConnectionLimit,
		ConnectionLimitPerHost: DefaultStreamConnectionLimitPerHost,
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	if err := checkURL("base_url", cfg.BaseURL, "ws", "wss"); err != nil {
		return nil, err
	}
	for _, check := range []error{
		checkDuration("refresh_interval", cfg.RefreshInterval),
		checkDuration("timeout", cfg.Timeout),
		checkDuration("read_timeout", cfg.ReadTimeout),
		checkPositive("connection_limit", cfg.ConnectionLimit),
		checkPositive("connection_limit_per_host", cfg.ConnectionLimitPerHost),
	} {
		if check != nil {
			return nil, check
		}
	}
	if len(cfg.Streams) == 0 {
		return nil, fmt.Errorf("no streams configured")
	}

	names := make(map[string]bool, len(cfg.Streams))
	keys := make(map[string]bool, len(cfg.Streams))
	for i := range cfg.Streams {
		s := &cfg.Streams[i]
		if s.Name == "" || s.Stream == "" {
			return nil, fmt.Errorf("stream at index %d missing name or stream path", i)
		}
		if names[s.Name] {
			return nil, fmt.Errorf("duplicate stream name %q", s.Name)
		}
		names[s.Name] = true
		if keys[s.Stream] {
			return nil, fmt.Errorf("duplicate stream %q", s.Stream)
		}
		keys[s.Stream] = true
		if err := checkDuration(fmt.Sprintf("stale_timeout of stream %q", s.Name), s.StaleTimeout); err != nil {
			return nil, err
		}
		if s.FilePattern == "" {
			s.FilePattern = DefaultStreamFilePattern
		}
		if s.DTFormat == "" {
			s.DTFormat = DefaultStreamDTFormat
		}
		if s.DTTimezone == "" {
			s.DTTimezone = DefaultStreamDTTimezone
		}
		if _, err := time.LoadLocation(s.DTTimezone); err != nil {
			return nil, fmt.Errorf("invalid timezone %q for stream %q: %w", s.DTTimezone, s.Name, err)
		}
	}

	return &cfg, nil
}

// LoadRestConfig loads and validates the REST collector configuration from a JSON file.
// Fields left out of the file take their defaults; explicit values are validated as given,
// so "max_retries": 0 turns retries off.
func LoadRestConfig(path string) (*RestCollectorConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	cfg := RestCollectorConfig{
		BaseURL:                DefaultRestBaseURL,
		Timeout:                DefaultRestTimeout,
		MaxRetries:             DefaultRestMaxRetries,
		ExponentialBase:        DefaultRestExponentialBase,
		ConnectionLimit:        DefaultRestConnectionLimit,
		ConnectionLimitPerHost: DefaultRestConnectionLimitPerHost,
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	if err := checkURL("base_url", cfg.BaseURL, "http", "https"); err != nil {
		return nil, err
	}
	for _, check := range []error{
		checkDuration("timeout", cfg.Timeout),
		checkNonNegative("max_retries", cfg.MaxRetries),
		checkPositive("exponential_base", cfg.ExponentialBase),
		checkPositive("connection_limit", cfg.ConnectionLimit),
		checkPositive("connection_limit_per_host", cfg.ConnectionLimitPerHost),
	} {
		if check != nil {
			return nil, check
		}
	}
	if len(cfg.Endpoints) == 0 {
		return nil, fmt.Errorf("no endpoints configured")
	}

	names := make(map[string]bool, len(cfg.Endpoints))
	for i := range cfg.Endpoints {
		e := &cfg.Endpoints[i]
		if e.Name == "" || e.Path == "" {
			return nil, fmt.Errorf("endpoint at index %d missing name or path", i)
		}
		if names[e.Name] {
			return nil, fmt.Errorf("duplicate endpoint name %q", e.Name)
		}
		names[e.Name] = true
		if err := checkDuration(fmt.Sprintf("polling_interval of endpoint %q", e.Name), e.PollingInterval); err != nil {
			return nil, err
		}
		if e.StartDelay < 0 {
			return nil, fmt.Errorf("start_delay of endpoint %q must not be negative, got %v", e.Name, e.StartDelay)
		}
		if e.FilePattern == "" {
			e.FilePattern = DefaultRestFilePattern
		}
		if e.DTFormat == "" {
			e.DTFormat = DefaultRestDTFormat
		}
		if e.DTTimezone == "" {
			e.DTTimezone = DefaultRestDTTimezone
		}
		if _, err := time.LoadLocation(e.DTTimezone); err != nil {
			return nil, fmt.Errorf("invalid timezone %q for endpoint %q: %w", e.DTTimezone, e.Name, err)
		}
	}

	return &cfg, nil
}

// checkDuration rejects a seconds value that does not make a positive time.Duration.
// Tiny values count as invalid too: time.NewTicker panics on a zero duration.
func checkDuration(field string, seconds float64) error {
	if time.Duration(seconds*float64(time.Second)) <= 0 {
		return fmt.Errorf("%s must be a positive number of seconds, got %v", field, seconds)
	}
	return nil
}

func checkPositive(field string, v int) error {
	if v <= 0 {
		return fmt.Errorf("%s must be positive, got %d", field, v)
	}
	return nil
}

func checkNonNegative(field string, v int) error {
	if v < 0 {
		return fmt.Errorf("%s must not be negative, got %d", field, v)
	}
	return nil
}

// checkURL rejects a URL that does not parse or lacks one of the given schemes or a host.
func checkURL(field, raw string, schemes ...string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%s is not a valid URL: %w", field, err)
	}
	if !slices.Contains(schemes, u.Scheme) || u.Host == "" {
		return fmt.Errorf("%s must be a %s URL with a host, got %q", field, strings.Join(schemes, " or "), raw)
	}
	return nil
}
