package filehandler

import (
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestDatetimeFileHandler(t *testing.T) {
	tmpDir := t.TempDir()
	pattern := filepath.Join(tmpDir, "{name}/{dt}.jsonl.gz")

	// Use Go's time format for testing
	handler, err := NewDatetimeFileHandler("test", pattern, "2006-01-02", "UTC", 0)
	if err != nil {
		t.Fatalf("failed to create handler: %v", err)
	}
	defer func() {
		_ = handler.Close()
	}()

	t1 := time.Date(2025, 1, 29, 12, 0, 0, 0, time.UTC)
	data1 := []byte(`{"event": "1"}` + "\n")

	if _, err := handler.Write(t1, data1); err != nil {
		t.Errorf("failed to write data1: %v", err)
	}

	t2 := time.Date(2025, 1, 30, 12, 0, 0, 0, time.UTC)
	data2 := []byte(`{"event": "2"}` + "\n")

	if _, err := handler.Write(t2, data2); err != nil {
		t.Errorf("failed to write data2: %v", err)
	}

	// Close handler to flush gzip writers
	if err := handler.Close(); err != nil {
		t.Fatalf("failed to close handler: %v", err)
	}

	// Verify files
	f1 := filepath.Join(tmpDir, "test", "2025-01-29.jsonl.gz")
	f2 := filepath.Join(tmpDir, "test", "2025-01-30.jsonl.gz")

	verifyFile(t, f1, data1)
	verifyFile(t, f2, data2)

	if handler.TotalBytesWritten() <= 0 {
		t.Errorf("expected TotalBytesWritten > 0, got %d", handler.TotalBytesWritten())
	}
}

func TestDatetimeFileHandler_ConcurrentWrites(t *testing.T) {
	tmpDir := t.TempDir()
	pattern := filepath.Join(tmpDir, "{name}/{dt}.jsonl.gz")
	h, err := NewDatetimeFileHandler("test", pattern, "2006-01-02", "UTC", 0)
	if err != nil {
		t.Fatalf("failed to create handler: %v", err)
	}
	defer func() {
		_ = h.Close()
	}()

	var wg sync.WaitGroup
	now := time.Now()

	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			data := fmt.Sprintf(`{"n":%d}`, n)
			_, _ = h.Write(now, []byte(data+"\n"))
		}(i)
	}
	wg.Wait()

	if h.TotalBytesWritten() == 0 {
		t.Error("expected bytes written")
	}
}

func verifyFile(t *testing.T, path string, expected []byte) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("failed to open file %s: %v", path, err)
	}
	defer func() {
		_ = f.Close()
	}()

	gr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("failed to create gzip reader for %s: %v", path, err)
	}
	defer func() {
		_ = gr.Close()
	}()

	content, err := io.ReadAll(gr)
	if err != nil {
		t.Fatalf("failed to read content from %s: %v", path, err)
	}

	if string(content) != string(expected) {
		t.Errorf("unexpected content in %s: got %q, want %q", path, string(content), string(expected))
	}
}

// A failed rotation (e.g. the new file cannot be opened) must not leave the
// handler stuck: once the cause is gone, writes must succeed again, and the
// byte counter must not double-count the previous file.
func TestDatetimeFileHandler_RecoversAfterOpenFailure(t *testing.T) {
	tmpDir := t.TempDir()
	pattern := filepath.Join(tmpDir, "{name}/{dt}.jsonl.gz")
	h, err := NewDatetimeFileHandler("test", pattern, "2006-01-02", "UTC", 0)
	if err != nil {
		t.Fatalf("failed to create handler: %v", err)
	}
	defer func() { _ = h.Close() }()

	day1 := time.Date(2025, 1, 29, 12, 0, 0, 0, time.UTC)
	day2 := day1.Add(24 * time.Hour)
	f1 := filepath.Join(tmpDir, "test", "2025-01-29.jsonl.gz")
	f2 := filepath.Join(tmpDir, "test", "2025-01-30.jsonl.gz")

	if _, err := h.Write(day1, []byte("a\n")); err != nil {
		t.Fatalf("write day1: %v", err)
	}

	// Block the day2 path with a directory so OpenFile fails.
	if err := os.Mkdir(f2, 0755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if _, err := h.Write(day2, []byte("lost\n")); err == nil {
		t.Fatal("expected write to blocked path to fail")
	}
	if _, err := h.Write(day2, []byte("lost\n")); err == nil {
		t.Fatal("expected second write to blocked path to fail")
	}

	// Clear the cause: the handler must recover.
	if err := os.Remove(f2); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if _, err := h.Write(day2, []byte("b\n")); err != nil {
		t.Fatalf("write after recovery: %v", err)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	verifyFile(t, f1, []byte("a\n"))
	verifyFile(t, f2, []byte("b\n"))

	var onDisk int64
	for _, p := range []string{f1, f2} {
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat %s: %v", p, err)
		}
		onDisk += fi.Size()
	}
	if got := h.TotalBytesWritten(); got != onDisk {
		t.Errorf("TotalBytesWritten = %d, want %d (bytes on disk)", got, onDisk)
	}
}
