package filehandler

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// tracker wraps an io.Writer and tracks the number of bytes written.
type tracker struct {
	w            io.WriteCloser
	bytesWritten atomic.Int64
}

func (t *tracker) Write(p []byte) (n int, err error) {
	n, err = t.w.Write(p)
	t.bytesWritten.Add(int64(n))
	return n, err
}

func (t *tracker) Close() error {
	return t.w.Close()
}

// DatetimeFileHandler handles writing data to gzip-compressed files with datetime-based rotation.
type DatetimeFileHandler struct {
	name            string
	filepathPattern string
	dtFormat        string
	location        *time.Location
	flushInterval   time.Duration
	now             func() time.Time // replaced in tests

	mu              sync.Mutex
	currentFile     *os.File
	gzipWriter      *gzip.Writer
	currentTracker  *tracker
	currentFilepath string
	lastFlush       time.Time // of the current file; zero until its first flush

	totalBytesWritten int64

	// appendable holds the paths known to end with a finished gzip member: checked, or
	// written by this handler. Any other file is checked and repaired before it is opened.
	appendable map[string]bool
}

// NewDatetimeFileHandler creates a new DatetimeFileHandler.
//
// A write also flushes to the operating system if flushInterval has passed since the last
// flush (0 flushes every write), so a killed process loses little data. Each flush makes
// the file slightly larger. There is no timer: data written since the last flush waits for
// the next write or for Close.
func NewDatetimeFileHandler(name, pattern, dtFormat, timezone string, flushInterval time.Duration) (*DatetimeFileHandler, error) {
	if strings.ContainsAny(name, `/\`) {
		return nil, fmt.Errorf("name cannot contain path separators: %q", name)
	}

	loc, err := time.LoadLocation(timezone)
	if err != nil {
		return nil, fmt.Errorf("failed to load location %q: %w", timezone, err)
	}

	return &DatetimeFileHandler{
		name:            name,
		filepathPattern: pattern,
		dtFormat:        dtFormat,
		location:        loc,
		flushInterval:   flushInterval,
		now:             time.Now,
		appendable:      make(map[string]bool),
	}, nil
}

// Prepare repairs the file for dt if a crash left it unfinished. Write does this too, but
// it reads the whole file, so call Prepare first where a slow Write would hurt. It must
// not run concurrently with Write.
func (h *DatetimeFileHandler) Prepare(dt time.Time) error {
	path := h.getFilepath(dt)
	// Repair without the lock, so TotalBytesWritten does not block meanwhile.
	if err := repairUnfinishedGzip(path); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.appendable[path] = true
	return nil
}

func (h *DatetimeFileHandler) getFilepath(dt time.Time) string {
	dtStr := dt.In(h.location).Format(h.dtFormat)
	path := strings.ReplaceAll(h.filepathPattern, "{name}", h.name)
	path = strings.ReplaceAll(path, "{dt}", dtStr)
	return path
}

// closeCurrent closes the current gzip writer and file and resets the handler
// to "no file open", even if closing fails. Resetting unconditionally matters:
// a half-closed writer left in place would make every later write fail.
func (h *DatetimeFileHandler) closeCurrent() error {
	var errs []error
	if h.gzipWriter != nil {
		if err := h.gzipWriter.Close(); err != nil {
			errs = append(errs, fmt.Errorf("gzip close: %w", err))
			delete(h.appendable, h.currentFilepath) // its last member is unfinished
		}
		h.gzipWriter = nil
	}
	if h.currentTracker != nil {
		h.totalBytesWritten += h.currentTracker.bytesWritten.Load()
		h.currentTracker = nil
	}
	if h.currentFile != nil {
		if err := h.currentFile.Close(); err != nil {
			errs = append(errs, fmt.Errorf("file close: %w", err))
		}
		h.currentFile = nil
	}
	h.currentFilepath = ""
	h.lastFlush = time.Time{}
	return errors.Join(errs...)
}

// updateHandle switches to path. A failure to close the previous file is
// logged rather than returned: the new data can still be written, and failing
// the write would lose it too. If opening path fails the handler is left with
// no file open, so the next Write retries the open.
func (h *DatetimeFileHandler) updateHandle(path string) error {
	if err := h.closeCurrent(); err != nil {
		log.Printf("File handler %s: closing previous file: %v", h.name, err)
	}

	if !h.appendable[path] {
		if err := repairUnfinishedGzip(path); err != nil {
			return fmt.Errorf("failed to repair file: %w", err)
		}
		h.appendable[path] = true
	}

	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return fmt.Errorf("failed to create directory: %w", err)
	}

	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("failed to open file: %w", err)
	}

	h.currentFile = f
	h.currentTracker = &tracker{w: f}
	h.gzipWriter = gzip.NewWriter(h.currentTracker)
	h.currentFilepath = path

	return nil
}

// Write writes data to the current file, rotating if necessary. The data is on disk once
// it has been flushed; see NewDatetimeFileHandler.
//
// gzip.Writer errors are sticky, so after a failed write or flush the current
// file is closed and the next Write reopens it, repairing it first and starting a
// new gzip member.
func (h *DatetimeFileHandler) Write(dt time.Time, data []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	path := h.getFilepath(dt)
	if path != h.currentFilepath {
		if err := h.updateHandle(path); err != nil {
			return 0, err
		}
	}

	n, err := h.gzipWriter.Write(data)
	if err != nil {
		_ = h.closeCurrent()
		return n, fmt.Errorf("failed to write to gzip writer: %w", err)
	}

	// The first write to an opened file always flushes. A write that is only buffered can't
	// fail, so without this a full disk would look healthy between the failing flushes.
	if now := h.now(); h.lastFlush.IsZero() || now.Sub(h.lastFlush) >= h.flushInterval {
		if err := h.gzipWriter.Flush(); err != nil {
			_ = h.closeCurrent()
			return n, fmt.Errorf("failed to flush gzip writer: %w", err)
		}
		h.lastFlush = now
	}

	return n, nil
}

// Close closes the current file and gzip writer.
func (h *DatetimeFileHandler) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()

	if err := h.closeCurrent(); err != nil {
		return fmt.Errorf("errors closing handler: %w", err)
	}
	return nil
}

// TotalBytesWritten returns the total number of compressed bytes written to disk.
func (h *DatetimeFileHandler) TotalBytesWritten() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()

	current := int64(0)
	if h.currentTracker != nil {
		current = h.currentTracker.bytesWritten.Load()
	}
	return h.totalBytesWritten + current
}
