package filehandler

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// onDisk returns what a reader gets from a file that is still open, as after a crash.
func onDisk(t *testing.T, path string) string {
	t.Helper()
	var got bytes.Buffer
	if err := decompress(path, &got); err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	return got.String()
}

func TestWrite_FlushesAtMostOncePerInterval(t *testing.T) {
	dir := t.TempDir()
	h := newTestHandler(t, dir)
	defer func() { _ = h.Close() }()
	h.flushInterval = 10 * time.Second
	clock := time.Now()
	h.now = func() time.Time { return clock }
	path := filepath.Join(dir, "2025-01-29.gz")

	for _, step := range []struct {
		wait       time.Duration
		data, want string
	}{
		{0, "1\n", "1\n"}, // the first write to a file always flushes
		{9 * time.Second, "2\n", "1\n"},
		{time.Second, "3\n", "1\n2\n3\n"},
		{time.Second, "4\n", "1\n2\n3\n"},
	} {
		clock = clock.Add(step.wait)
		if _, err := h.Write(testDay, []byte(step.data)); err != nil {
			t.Fatal(err)
		}
		if got := onDisk(t, path); got != step.want {
			t.Fatalf("after %q: on disk %q, want %q", step.data, got, step.want)
		}
	}

	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	verifyFile(t, path, []byte("1\n2\n3\n4\n"))
}

// nearlyFull accepts a few more bytes and then fails, like a disk with a little space left.
type nearlyFull struct {
	file *os.File
	left int
}

func (w *nearlyFull) Write(p []byte) (int, error) {
	if len(p) > w.left {
		return 0, syscall.ENOSPC
	}
	w.left -= len(p)
	return w.file.Write(p)
}

func (w *nearlyFull) Close() error { return w.file.Close() }

// Stream health is judged by successful writes, so while the disk keeps failing no write
// may succeed just because it was buffered.
func TestWrite_PersistentFailureFailsEveryWrite(t *testing.T) {
	h := newTestHandler(t, t.TempDir())
	defer func() { _ = h.Close() }()
	h.flushInterval = time.Hour
	if _, err := h.Write(testDay, []byte("ok\n")); err != nil { // starts the flush interval
		t.Fatal(err)
	}
	for i := range 3 {
		if err := h.updateHandle(h.getFilepath(testDay)); err != nil {
			t.Fatal(err)
		}
		h.currentTracker.w = &nearlyFull{file: h.currentFile, left: 10} // room for the gzip header only
		if _, err := h.Write(testDay, []byte("lost\n")); err == nil {
			t.Fatalf("write %d succeeded on a failing file", i)
		}
	}
}
