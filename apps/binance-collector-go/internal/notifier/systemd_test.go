package notifier

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestNotifier(t *testing.T) {
	tmpDir := t.TempDir()
	socketPath := filepath.Join(tmpDir, "notify.sock")

	// Create a unixgram socket listener
	addr, err := net.ResolveUnixAddr("unixgram", socketPath)
	if err != nil {
		t.Fatalf("failed to resolve unix addr: %v", err)
	}

	conn, err := net.ListenUnixgram("unixgram", addr)
	if err != nil {
		t.Fatalf("failed to listen on unixgram socket: %v", err)
	}
	defer func() {
		_ = conn.Close()
	}()

	// Set NOTIFY_SOCKET for the test
	_ = os.Setenv("NOTIFY_SOCKET", socketPath)
	defer func() {
		_ = os.Unsetenv("NOTIFY_SOCKET")
	}()

	n, err := NewNotifier()
	if err != nil {
		t.Fatalf("failed to create notifier: %v", err)
	}
	defer func() {
		_ = n.Close()
	}()

	if !n.Enabled() {
		t.Error("expected notifier to be enabled")
	}

	testCases := []struct {
		fn       func() error
		expected string
	}{
		{n.Ready, "READY=1\n"},
		{func() error { return n.Status("testing") }, "STATUS=testing\n"},
		{n.Notify, "WATCHDOG=1\n"},
		{func() error { return n.NotifyError("error") }, "WATCHDOG=trigger\n"},
	}

	buf := make([]byte, 1024)
	for _, tc := range testCases {
		if err := tc.fn(); err != nil {
			t.Errorf("function failed: %v", err)
		}

		size, _, err := conn.ReadFrom(buf)
		if err != nil {
			t.Fatalf("failed to read from socket: %v", err)
		}

		got := string(buf[:size])
		// For NotifyError, it might send STATUS first, so we might need to read twice.
		// In our implementation, we send them sequentially.
		if got != tc.expected && got != "STATUS=error\n" {
			t.Errorf("got %q, want %q", got, tc.expected)
		}
		if got == "STATUS=error\n" {
			// Read the next one
			size, _, err = conn.ReadFrom(buf)
			if err != nil {
				t.Fatalf("failed to read second msg from socket: %v", err)
			}
			got = string(buf[:size])
			if got != tc.expected {
				t.Errorf("got %q, want %q", got, tc.expected)
			}
		}
	}
}

func TestNotifier_Disabled(t *testing.T) {
	_ = os.Unsetenv("NOTIFY_SOCKET")
	n, err := NewNotifier()
	if err != nil {
		t.Fatalf("failed to create notifier: %v", err)
	}
	if n.Enabled() {
		t.Error("expected notifier to be disabled")
	}
	if err := n.Notify(); err != nil {
		t.Errorf("expected no error when disabled, got %v", err)
	}
}

func TestNotifier_ConcurrentSend(t *testing.T) {
	tmpDir := t.TempDir()
	socketPath := filepath.Join(tmpDir, "notify_concurrent.sock")

	addr, err := net.ResolveUnixAddr("unixgram", socketPath)
	if err != nil {
		t.Fatalf("failed to resolve unix addr: %v", err)
	}

	conn, err := net.ListenUnixgram("unixgram", addr)
	if err != nil {
		t.Fatalf("failed to listen on unixgram socket: %v", err)
	}
	defer func() {
		_ = conn.Close()
	}()

	_ = os.Setenv("NOTIFY_SOCKET", socketPath)
	defer func() {
		_ = os.Unsetenv("NOTIFY_SOCKET")
	}()

	n, err := NewNotifier()
	if err != nil {
		t.Fatalf("failed to create notifier: %v", err)
	}
	defer func() {
		_ = n.Close()
	}()

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_ = n.Ready()
			_ = n.Status(fmt.Sprintf("status-%d", idx))
			_ = n.Notify()
			_ = n.NotifyError(fmt.Sprintf("error-%d", idx))
		}(i)
	}

	// Drain the socket to prevent hanging
	go func() {
		buf := make([]byte, 1024)
		for {
			_, _, err := conn.ReadFrom(buf)
			if err != nil {
				return
			}
		}
	}()

	wg.Wait()
}
