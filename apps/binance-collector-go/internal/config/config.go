package config

import (
	"encoding/json"
	"fmt"
	"os"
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

// LoadStreamConfig loads and validates the stream collector configuration from a JSON file.
func LoadStreamConfig(path string) (*StreamCollectorConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	var cfg StreamCollectorConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultStreamBaseURL
	}
	if cfg.RefreshInterval == 0 {
		cfg.RefreshInterval = DefaultStreamRefreshInterval
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = DefaultStreamTimeout
	}
	if cfg.ReadTimeout == 0 {
		cfg.ReadTimeout = DefaultStreamReadTimeout
	}
	if cfg.ReadTimeout < 0 {
		return nil, fmt.Errorf("read_timeout must be positive, got %v", cfg.ReadTimeout)
	}
	if cfg.ConnectionLimit == 0 {
		cfg.ConnectionLimit = DefaultStreamConnectionLimit
	}
	if cfg.ConnectionLimitPerHost == 0 {
		cfg.ConnectionLimitPerHost = DefaultStreamConnectionLimitPerHost
	}
	if len(cfg.Streams) == 0 {
		return nil, fmt.Errorf("no streams configured")
	}

	for i := range cfg.Streams {
		s := &cfg.Streams[i]
		if s.Name == "" || s.Stream == "" {
			return nil, fmt.Errorf("stream at index %d missing name or stream path", i)
		}
		if s.StaleTimeout == 0 {
			s.StaleTimeout = DefaultStreamStaleTimeout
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
func LoadRestConfig(path string) (*RestCollectorConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	var cfg RestCollectorConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultRestBaseURL
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = DefaultRestTimeout
	}
	if cfg.MaxRetries == 0 {
		cfg.MaxRetries = DefaultRestMaxRetries
	}
	if cfg.ExponentialBase == 0 {
		cfg.ExponentialBase = DefaultRestExponentialBase
	}
	if cfg.ConnectionLimit == 0 {
		cfg.ConnectionLimit = DefaultRestConnectionLimit
	}
	if cfg.ConnectionLimitPerHost == 0 {
		cfg.ConnectionLimitPerHost = DefaultRestConnectionLimitPerHost
	}
	if len(cfg.Endpoints) == 0 {
		return nil, fmt.Errorf("no endpoints configured")
	}

	for i := range cfg.Endpoints {
		e := &cfg.Endpoints[i]
		if e.Name == "" || e.Path == "" {
			return nil, fmt.Errorf("endpoint at index %d missing name or path", i)
		}
		if e.PollingInterval == 0 {
			e.PollingInterval = DefaultRestPollingInterval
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
