package collector

import (
	"context"
	"os"
	"strconv"
	"time"
)

// Stats provides runtime statistics for a collector.
type Stats struct {
	ProcessedCount  int64
	BytesWritten    int64
	DroppedMessages int64
	StartTime       time.Time
}

// Collector defines the contract for data collectors.
type Collector interface {
	// Run starts the collector. It blocks until the context is cancelled
	// or an unrecoverable error occurs.
	Run(ctx context.Context) error

	// Stats returns the current collector statistics.
	Stats() Stats
}

// watchdogInterval returns the systemd watchdog interval from WATCHDOG_USEC.
// Returns (0, false) if the watchdog is not configured or the value is invalid.
func watchdogInterval() (time.Duration, bool) {
	usecStr := os.Getenv("WATCHDOG_USEC")
	if usecStr == "" {
		return 0, false
	}
	usec, err := strconv.ParseInt(usecStr, 10, 64)
	if err != nil || usec <= 0 {
		return 0, false
	}
	return time.Duration(usec) * time.Microsecond, true
}
