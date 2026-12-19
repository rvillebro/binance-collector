package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadStreamConfig_Defaults(t *testing.T) {
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "stream_config.json")

	content := `{
		"streams": [
			{
				"name": "aggTrade",
				"stream": "btcusdt@aggTrade"
			}
		]
	}`
	if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
		t.Fatalf("failed to write test config: %v", err)
	}

	cfg, err := LoadStreamConfig(configPath)
	if err != nil {
		t.Fatalf("LoadStreamConfig failed: %v", err)
	}

	if cfg.BaseURL != DefaultStreamBaseURL {
		t.Errorf("expected BaseURL %q, got %q", DefaultStreamBaseURL, cfg.BaseURL)
	}
	if cfg.RefreshInterval != DefaultStreamRefreshInterval {
		t.Errorf("expected RefreshInterval %v, got %v", DefaultStreamRefreshInterval, cfg.RefreshInterval)
	}
	if cfg.Timeout != DefaultStreamTimeout {
		t.Errorf("expected Timeout %v, got %v", DefaultStreamTimeout, cfg.Timeout)
	}
	if cfg.ReadTimeout != DefaultStreamReadTimeout {
		t.Errorf("expected ReadTimeout %v, got %v", DefaultStreamReadTimeout, cfg.ReadTimeout)
	}
	if cfg.ConnectionLimit != DefaultStreamConnectionLimit {
		t.Errorf("expected ConnectionLimit %d, got %d", DefaultStreamConnectionLimit, cfg.ConnectionLimit)
	}
	if cfg.ConnectionLimitPerHost != DefaultStreamConnectionLimitPerHost {
		t.Errorf("expected ConnectionLimitPerHost %d, got %d", DefaultStreamConnectionLimitPerHost, cfg.ConnectionLimitPerHost)
	}
	if len(cfg.Streams) != 1 {
		t.Fatalf("expected 1 stream, got %d", len(cfg.Streams))
	}
	s := cfg.Streams[0]
	if s.StaleTimeout != DefaultStreamStaleTimeout {
		t.Errorf("expected StaleTimeout %v, got %v", DefaultStreamStaleTimeout, s.StaleTimeout)
	}
	if s.FilePattern != DefaultStreamFilePattern {
		t.Errorf("expected FilePattern %q, got %q", DefaultStreamFilePattern, s.FilePattern)
	}
	if s.DTFormat != DefaultStreamDTFormat {
		t.Errorf("expected DTFormat %q, got %q", DefaultStreamDTFormat, s.DTFormat)
	}
	if s.DTTimezone != DefaultStreamDTTimezone {
		t.Errorf("expected DTTimezone %q, got %q", DefaultStreamDTTimezone, s.DTTimezone)
	}
}

func TestLoadStreamConfig_Explicit(t *testing.T) {
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "stream_config.json")

	content := `{
		"base_url": "wss://custom.example.com",
		"refresh_interval": 3600,
		"timeout": 15,
		"connection_limit": 50,
		"connection_limit_per_host": 10,
		"streams": [
			{
				"name": "aggTrade",
				"stream": "btcusdt@aggTrade",
				"stale_timeout": 5.0,
				"dt_timezone": "America/New_York"
			}
		]
	}`
	if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
		t.Fatalf("failed to write test config: %v", err)
	}

	cfg, err := LoadStreamConfig(configPath)
	if err != nil {
		t.Fatalf("LoadStreamConfig failed: %v", err)
	}

	if cfg.BaseURL != "wss://custom.example.com" {
		t.Errorf("unexpected BaseURL: %q", cfg.BaseURL)
	}
	if cfg.RefreshInterval != 3600 {
		t.Errorf("expected RefreshInterval 3600, got %v", cfg.RefreshInterval)
	}
	if cfg.Timeout != 15 {
		t.Errorf("expected Timeout 15, got %v", cfg.Timeout)
	}
	if cfg.ConnectionLimit != 50 {
		t.Errorf("expected ConnectionLimit 50, got %d", cfg.ConnectionLimit)
	}
	s := cfg.Streams[0]
	if s.StaleTimeout != 5.0 {
		t.Errorf("expected StaleTimeout 5.0, got %v", s.StaleTimeout)
	}
	if s.DTTimezone != "America/New_York" {
		t.Errorf("expected DTTimezone America/New_York, got %q", s.DTTimezone)
	}
}

func TestLoadRestConfig_Defaults(t *testing.T) {
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "rest_config.json")

	content := `{
		"endpoints": [
			{
				"name": "ticker",
				"path": "api/v3/ticker/24hr"
			}
		]
	}`
	if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
		t.Fatalf("failed to write test config: %v", err)
	}

	cfg, err := LoadRestConfig(configPath)
	if err != nil {
		t.Fatalf("LoadRestConfig failed: %v", err)
	}

	if cfg.BaseURL != DefaultRestBaseURL {
		t.Errorf("expected BaseURL %q, got %q", DefaultRestBaseURL, cfg.BaseURL)
	}
	if cfg.Timeout != DefaultRestTimeout {
		t.Errorf("expected Timeout %v, got %v", DefaultRestTimeout, cfg.Timeout)
	}
	if cfg.MaxRetries != DefaultRestMaxRetries {
		t.Errorf("expected MaxRetries %d, got %d", DefaultRestMaxRetries, cfg.MaxRetries)
	}
	if cfg.ExponentialBase != DefaultRestExponentialBase {
		t.Errorf("expected ExponentialBase %d, got %d", DefaultRestExponentialBase, cfg.ExponentialBase)
	}
	if cfg.ConnectionLimit != DefaultRestConnectionLimit {
		t.Errorf("expected ConnectionLimit %d, got %d", DefaultRestConnectionLimit, cfg.ConnectionLimit)
	}
	if cfg.ConnectionLimitPerHost != DefaultRestConnectionLimitPerHost {
		t.Errorf("expected ConnectionLimitPerHost %d, got %d", DefaultRestConnectionLimitPerHost, cfg.ConnectionLimitPerHost)
	}
	if len(cfg.Endpoints) != 1 {
		t.Fatalf("expected 1 endpoint, got %d", len(cfg.Endpoints))
	}
	e := cfg.Endpoints[0]
	if e.PollingInterval != DefaultRestPollingInterval {
		t.Errorf("expected PollingInterval %v, got %v", DefaultRestPollingInterval, e.PollingInterval)
	}
	if e.FilePattern != DefaultRestFilePattern {
		t.Errorf("expected FilePattern %q, got %q", DefaultRestFilePattern, e.FilePattern)
	}
}

func TestLoadRestConfig_Explicit(t *testing.T) {
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "rest_config.json")

	content := `{
		"base_url": "https://custom.api.example.com",
		"timeout": 10,
		"max_retries": 5,
		"exponential_base": 3,
		"connection_limit": 200,
		"connection_limit_per_host": 20,
		"endpoints": [
			{
				"name": "ticker",
				"path": "ticker",
				"start_delay": 2.5,
				"polling_interval": 60
			}
		]
	}`
	if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
		t.Fatalf("failed to write test config: %v", err)
	}

	cfg, err := LoadRestConfig(configPath)
	if err != nil {
		t.Fatalf("LoadRestConfig failed: %v", err)
	}

	if cfg.BaseURL != "https://custom.api.example.com" {
		t.Errorf("unexpected BaseURL: %q", cfg.BaseURL)
	}
	if cfg.MaxRetries != 5 {
		t.Errorf("expected MaxRetries 5, got %d", cfg.MaxRetries)
	}
	if cfg.ExponentialBase != 3 {
		t.Errorf("expected ExponentialBase 3, got %d", cfg.ExponentialBase)
	}
	e := cfg.Endpoints[0]
	if e.StartDelay != 2.5 {
		t.Errorf("expected StartDelay 2.5, got %v", e.StartDelay)
	}
	if e.PollingInterval != 60 {
		t.Errorf("expected PollingInterval 60, got %v", e.PollingInterval)
	}
}

func TestLoadConfig_Invalid(t *testing.T) {
	tmpDir := t.TempDir()

	t.Run("non-existent file", func(t *testing.T) {
		_, err := LoadStreamConfig(filepath.Join(tmpDir, "missing.json"))
		if err == nil {
			t.Error("expected error for missing file, got nil")
		}
	})

	t.Run("invalid json", func(t *testing.T) {
		path := filepath.Join(tmpDir, "invalid.json")
		_ = os.WriteFile(path, []byte(`{invalid`), 0644)
		_, err := LoadStreamConfig(path)
		if err == nil {
			t.Error("expected error for invalid json, got nil")
		}
	})

	t.Run("no streams", func(t *testing.T) {
		path := filepath.Join(tmpDir, "no_streams.json")
		_ = os.WriteFile(path, []byte(`{"streams": []}`), 0644)
		_, err := LoadStreamConfig(path)
		if err == nil {
			t.Error("expected error for empty streams, got nil")
		}
	})

	t.Run("stream missing name", func(t *testing.T) {
		path := filepath.Join(tmpDir, "missing_name.json")
		_ = os.WriteFile(path, []byte(`{"streams": [{"stream": "btcusdt@aggTrade"}]}`), 0644)
		_, err := LoadStreamConfig(path)
		if err == nil {
			t.Error("expected error for missing stream name, got nil")
		}
	})

	t.Run("negative read_timeout", func(t *testing.T) {
		path := filepath.Join(tmpDir, "negative_read_timeout.json")
		_ = os.WriteFile(path, []byte(`{"read_timeout": -1, "streams": [{"name": "t", "stream": "s"}]}`), 0644)
		_, err := LoadStreamConfig(path)
		if err == nil {
			t.Error("expected error for negative read_timeout, got nil")
		}
	})

	t.Run("invalid timezone", func(t *testing.T) {
		path := filepath.Join(tmpDir, "invalid_tz.json")
		_ = os.WriteFile(path, []byte(`{"streams": [{"name": "t", "stream": "s", "dt_timezone": "Invalid/Zone"}]}`), 0644)
		_, err := LoadStreamConfig(path)
		if err == nil {
			t.Error("expected error for invalid timezone, got nil")
		}
	})

	t.Run("no endpoints", func(t *testing.T) {
		path := filepath.Join(tmpDir, "no_endpoints.json")
		_ = os.WriteFile(path, []byte(`{"endpoints": []}`), 0644)
		_, err := LoadRestConfig(path)
		if err == nil {
			t.Error("expected error for empty endpoints, got nil")
		}
	})
}
