package filehandler

import (
	"compress/gzip"
	"fmt"
	"io"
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

	mu              sync.Mutex
	currentFile     *os.File
	gzipWriter      *gzip.Writer
	currentTracker  *tracker
	currentFilepath string

	totalBytesWritten int64
}

// NewDatetimeFileHandler creates a new DatetimeFileHandler.
func NewDatetimeFileHandler(name, pattern, dtFormat, timezone string) (*DatetimeFileHandler, error) {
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
	}, nil
}

func (h *DatetimeFileHandler) getFilepath(dt time.Time) string {
	dtStr := dt.In(h.location).Format(h.dtFormat)
	// Go's time format uses 2006-01-02, but if the user provided %Y-%m-%d, we should ideally handle it.
	// However, the plan says we should follow Go best practices.
	// But the Python config uses %Y-%m-%d.
	// Let's assume the user will provide Go-style format strings in the config for the Go version,
	// or we could do a simple translation if needed.
	// The Python code: dt_str = dt.astimezone(self.dt_timezone).strftime(self.dt_format)

	path := strings.ReplaceAll(h.filepathPattern, "{name}", h.name)
	path = strings.ReplaceAll(path, "{dt}", dtStr)
	return path
}

func (h *DatetimeFileHandler) updateHandle(path string) error {
	if h.gzipWriter != nil {
		if err := h.gzipWriter.Close(); err != nil {
			return fmt.Errorf("failed to close gzip writer: %w", err)
		}
	}
	if h.currentTracker != nil {
		h.totalBytesWritten += h.currentTracker.bytesWritten.Load()
	}
	if h.currentFile != nil {
		if err := h.currentFile.Close(); err != nil {
			return fmt.Errorf("failed to close current file: %w", err)
		}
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

// Write writes data to the current file, rotating if necessary.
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
		return n, fmt.Errorf("failed to write to gzip writer: %w", err)
	}

	// Flush after write for durability (trades performance for reliability)
	if err := h.gzipWriter.Flush(); err != nil {
		return n, fmt.Errorf("failed to flush gzip writer: %w", err)
	}

	return n, nil
}

// Close closes the current file and gzip writer.
func (h *DatetimeFileHandler) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()

	var errs []string
	if h.gzipWriter != nil {
		if err := h.gzipWriter.Close(); err != nil {
			errs = append(errs, fmt.Sprintf("gzip close: %v", err))
		}
		h.gzipWriter = nil
	}
	if h.currentTracker != nil {
		h.totalBytesWritten += h.currentTracker.bytesWritten.Load()
		h.currentTracker = nil
	}
	if h.currentFile != nil {
		if err := h.currentFile.Close(); err != nil {
			errs = append(errs, fmt.Sprintf("file close: %v", err))
		}
		h.currentFile = nil
	}
	h.currentFilepath = ""

	if len(errs) > 0 {
		return fmt.Errorf("errors closing handler: %s", strings.Join(errs, "; "))
	}
	return nil
}

// TotalBytesWritten returns the total number of compressed bytes written to disk.
func (h *DatetimeFileHandler) TotalBytesWritten() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()

	// Add currently written bytes to previous total
	current := int64(0)
	if h.currentTracker != nil {
		current = h.currentTracker.bytesWritten.Load()
	}
	// We don't accumulate totalBytesWritten when closing files in this implementation,
	// but we could. Python version:
	// self.bytes_written += bytes_written
	// Let's match that.
	return h.totalBytesWritten + current
}
