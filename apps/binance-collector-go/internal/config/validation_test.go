package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatalf("failed to write test config: %v", err)
	}
	return path
}

func TestLoadRestConfig_ExplicitZeroMaxRetriesIsKept(t *testing.T) {
	cfg, err := LoadRestConfig(writeConfig(t, `{"max_retries": 0, "endpoints": [{"name": "a", "path": "p"}]}`))
	if err != nil {
		t.Fatalf("LoadRestConfig failed: %v", err)
	}
	if cfg.MaxRetries != 0 {
		t.Errorf("expected MaxRetries 0, got %d", cfg.MaxRetries)
	}
	if cfg.Endpoints[0].PollingInterval != DefaultRestPollingInterval {
		t.Errorf("expected omitted polling_interval to default, got %v", cfg.Endpoints[0].PollingInterval)
	}
}

func TestLoadRestConfig_Rejects(t *testing.T) {
	cases := map[string]struct {
		json    string
		wantErr string
	}{
		"negative polling_interval": {`{"endpoints": [{"name": "a", "path": "p", "polling_interval": -1}]}`, "polling_interval"},
		"zero polling_interval":     {`{"endpoints": [{"name": "a", "path": "p", "polling_interval": 0}]}`, "polling_interval"},
		"tiny polling_interval":     {`{"endpoints": [{"name": "a", "path": "p", "polling_interval": 1e-10}]}`, "polling_interval"},
		"negative start_delay":      {`{"endpoints": [{"name": "a", "path": "p", "start_delay": -5}]}`, "start_delay"},
		"zero timeout":              {`{"timeout": 0, "endpoints": [{"name": "a", "path": "p"}]}`, "timeout"},
		"negative max_retries":      {`{"max_retries": -1, "endpoints": [{"name": "a", "path": "p"}]}`, "max_retries"},
		"zero exponential_base":     {`{"exponential_base": 0, "endpoints": [{"name": "a", "path": "p"}]}`, "exponential_base"},
		"websocket base_url":        {`{"base_url": "wss://x", "endpoints": [{"name": "a", "path": "p"}]}`, "base_url"},
		"duplicate name": {
			`{"endpoints": [{"name": "a", "path": "p"}, {"name": "a", "path": "q"}]}`, `duplicate endpoint name "a"`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := LoadRestConfig(writeConfig(t, tc.json))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("expected error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestLoadRestConfig_SharedPathIsAllowed(t *testing.T) {
	_, err := LoadRestConfig(writeConfig(t, `{"endpoints": [{"name": "a", "path": "p"}, {"name": "b", "path": "p"}]}`))
	if err != nil {
		t.Errorf("expected endpoints with distinct names to share a path, got %v", err)
	}
}

func TestLoadStreamConfig_Rejects(t *testing.T) {
	cases := map[string]struct {
		json    string
		wantErr string
	}{
		"negative stale_timeout":    {`{"streams": [{"name": "a", "stream": "s", "stale_timeout": -1}]}`, "stale_timeout"},
		"negative refresh_interval": {`{"refresh_interval": -1, "streams": [{"name": "a", "stream": "s"}]}`, "refresh_interval"},
		"zero read_timeout":         {`{"read_timeout": 0, "streams": [{"name": "a", "stream": "s"}]}`, "read_timeout"},
		"unparsable base_url":       {`{"base_url": "ws://bad host", "streams": [{"name": "a", "stream": "s"}]}`, "base_url"},
		"http base_url":             {`{"base_url": "https://x", "streams": [{"name": "a", "stream": "s"}]}`, "base_url"},
		"duplicate name": {
			`{"streams": [{"name": "a", "stream": "s"}, {"name": "a", "stream": "t"}]}`, `duplicate stream name "a"`,
		},
		"duplicate stream": {
			`{"streams": [{"name": "a", "stream": "s"}, {"name": "b", "stream": "s"}]}`, `duplicate stream "s"`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := LoadStreamConfig(writeConfig(t, tc.json))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("expected error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}
