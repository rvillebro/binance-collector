package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/rvillebro/binance-collector/apps/binance-collector-go/internal/collector"
	"github.com/rvillebro/binance-collector/apps/binance-collector-go/internal/config"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	command := os.Args[1]
	args := os.Args[2:]

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM, syscall.SIGABRT)
	defer signal.Stop(sigCh)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		select {
		case sig := <-sigCh:
			log.Printf("Received %s (%d), shutting down gracefully", sig, int(sig.(syscall.Signal))) // syscall.Signal assertion is safe: SIGINT/SIGTERM/SIGABRT all implement it on Linux
			cancel()
		case <-ctx.Done():
		}
	}()

	switch command {
	case "rest":
		runRest(ctx, args)
	case "stream":
		runStream(ctx, args)
	case "version":
		fmt.Println("binance-collector v0.1.0")
	default:
		fmt.Printf("Unknown command: %s\n", command)
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println("Usage: binance-collector <command> [args]")
	fmt.Println("\nCommands:")
	fmt.Println("  rest    Start REST data collection")
	fmt.Println("  stream  Start WebSocket stream data collection")
	fmt.Println("  version Show version info")
}

func defaultOutDir() string {
	dir, err := os.Getwd()
	if err != nil {
		return "."
	}
	return dir
}

func runRest(ctx context.Context, args []string) {
	fs := flag.NewFlagSet("rest", flag.ExitOnError)
	configPath := fs.String("config", "rest_config.json", "Path to REST configuration file")
	outDir := fs.String("out-dir", defaultOutDir(), "Directory to save collected data")
	if err := fs.Parse(args); err != nil {
		log.Fatalf("Failed to parse flags: %v", err)
	}

	cfg, err := config.LoadRestConfig(*configPath)
	if err != nil {
		log.Printf("Failed to load config: %v", err)
		os.Exit(1)
	}

	c, err := collector.NewRestCollector(cfg, *outDir)
	if err != nil {
		log.Printf("Failed to create collector: %v", err)
		os.Exit(1)
	}

	log.Printf("Starting REST collector with %d endpoints", len(cfg.Endpoints))
	runCollector(ctx, c)
	log.Println("REST collector stopped gracefully")
	printFinalStats(c)
}

func runStream(ctx context.Context, args []string) {
	fs := flag.NewFlagSet("stream", flag.ExitOnError)
	configPath := fs.String("config", "stream_config.json", "Path to stream configuration file")
	outDir := fs.String("out-dir", defaultOutDir(), "Directory to save collected data")
	if err := fs.Parse(args); err != nil {
		log.Fatalf("Failed to parse flags: %v", err)
	}

	cfg, err := config.LoadStreamConfig(*configPath)
	if err != nil {
		log.Printf("Failed to load config: %v", err)
		os.Exit(1)
	}

	c, err := collector.NewStreamCollector(cfg, *outDir)
	if err != nil {
		log.Printf("Failed to create collector: %v", err)
		os.Exit(1)
	}

	log.Printf("Starting stream collector with %d streams", len(cfg.Streams))
	runCollector(ctx, c)
	log.Println("Stream collector stopped gracefully")
	printFinalStats(c)
}

// runCollector runs c with a stats reporter beside it. A collector failure exits
// the process with code 1, so systemd's Restart= can act.
func runCollector(ctx context.Context, c collector.Collector) {
	ctx, stop := context.WithCancel(ctx)
	defer stop()

	var wg sync.WaitGroup
	startStatsReporter(ctx, c, &wg)

	err := c.Run(ctx)
	stop() // end the stats reporter even if Run returned without a shutdown request
	wg.Wait()
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("Collector failed: %v", err)
	}
}

func startStatsReporter(ctx context.Context, c collector.Collector, wg *sync.WaitGroup) {
	ticker := time.NewTicker(1 * time.Minute)
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				log.Println(formatStats("Stats", c.Stats()))
			}
		}
	}()
}

func printFinalStats(c collector.Collector) {
	log.Println(formatStats("Final Stats", c.Stats()))
}

func formatStats(prefix string, stats collector.Stats) string {
	uptime := time.Since(stats.StartTime).Round(time.Second)
	msg := fmt.Sprintf("%s: processed=%d, size=%s, uptime=%v",
		prefix, stats.ProcessedCount, humanizeBytes(stats.BytesWritten), uptime)
	if stats.DroppedMessages > 0 {
		msg += fmt.Sprintf(", dropped=%d", stats.DroppedMessages)
	}
	return msg
}

func humanizeBytes(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(b)/float64(div), "KMGTPE"[exp])
}
