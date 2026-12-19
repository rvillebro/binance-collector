# Binance Collector (Go)

High-performance, low-resource Go data collection service for Binance WebSocket streams and REST endpoints.

## Commands

```bash
nix develop --command make build    # Build → ./bin/binance-collector
nix develop --command make test     # Tests with -race
nix develop --command make format   # go fmt
nix develop --command make lint     # golangci-lint
nix develop --command make bench    # Benchmarks
nix develop --command make clean    # Remove bin/
```

## Architecture

**Entry point:** `cmd/binance-collector/main.go` — signal handling, graceful shutdown via context cancellation.

**Internal packages:**

| Package | Responsibility |
|---------|---------------|
| `internal/collector` | `Collector` interface; `StreamCollector` (WebSocket) and `RestCollector` (polling) |
| `internal/websocket` | `Streamer` — connection management, 23-hour refresh, duplicate detection |
| `internal/filehandler` | Gzip-compressed JSONL writing with `{name}`/`{dt}` path rotation |
| `internal/notifier` | Systemd sd_notify: `READY=1`, `STATUS`, `WATCHDOG=1` |
| `internal/config` | JSON config parsing with default values |

## Key Patterns

- **Dead-connection detection**: each connection has a read deadline (`read_timeout`, default 300 s) that is extended by every data frame and every server ping; a half-open connection is closed and redialled.
- **23-hour reconnection cycle**: Avoids Binance's 24-hour limit. A warm secondary connection is started, duplicate detection via `MessageCache` ensures zero message loss during the switchover.
- **Watchdog**: Streams signal unhealthy if no data is successfully *written* within their per-stream `stale_timeout` (default 10 s), so failing writes are caught, not just a silent socket; REST endpoints signal unhealthy if poll misses its `2x polling_interval + 60 s` window (or `2x start_delay + 60 s` before the start_delay elapses).
- **Concurrency**: Use mutexes or channels for all shared state. Avoid allocations in the hot message-processing path.
- **Error handling**: Wrap errors with context using `fmt.Errorf("...: %w", err)`. Call `notifier.NotifyError` on critical failures.
- **File format**: Always Gzip-compressed JSONL — do not change without a migration plan.
- **dt_format**: Uses Go reference-time format (e.g. `2006-01-02`) not Python strftime (`%Y-%m-%d`). This is the only intentional config incompatibility with the Python collector (`apps/binance-collector`).
- **out_dir**: Not in the JSON config — passed as `--out-dir` CLI flag (defaults to current working directory).

## Constraints

- Keep all logic in `internal/` to prevent external imports.
- Config changes must update struct tags and validation in `internal/config/config.go`.
- Add `httptest`-based unit tests for any new network-touching code.
