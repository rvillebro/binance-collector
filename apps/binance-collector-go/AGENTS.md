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
| `internal/websocket` | `Streamer` — connection management, 23-hour handover, duplicate detection |
| `internal/filehandler` | Gzip-compressed JSONL writing with `{name}`/`{dt}` path rotation |
| `internal/notifier` | Systemd sd_notify: `READY=1`, `STATUS`, `WATCHDOG=1` |
| `internal/config` | JSON config parsing: defaults for omitted fields, range/URL/uniqueness validation |

## Key Patterns

- **Dead-connection detection**: each connection has a read deadline (`read_timeout`, default 300 s) that is extended by every data frame and every server ping; a half-open connection is closed and redialled.
- **23-hour handover**: Avoids Binance's 24-hour limit. A second connection is started while the old one keeps serving. The old one is retired once both have delivered the same message on every stream, or once the 10 s switch window has passed *and* the new connection is up; it is never closed before the new one has connected. Duplicates are dropped by comparing each payload with a hash window of the stream's last 1024 payloads (`recentWindow`), so a connection running behind the other is still deduplicated. Why: [ADR-0002](../../docs/adr/0002-overlap-connections-during-handover.md).
- **Watchdog**: Streams signal unhealthy if no data is successfully *written* within their per-stream `stale_timeout` (default 10 s), so failing writes are caught, not just a silent socket; REST endpoints signal unhealthy if poll misses its `2x polling_interval + worst-case poll + 60 s` window (or `2x start_delay + 60 s` before the start_delay elapses). The worst-case poll is every attempt timing out plus the longest retry waits; `Retry-After` is capped at 300 s for this. `READY=1` is sent when `Run` starts, whether or not the watchdog is configured.
- **Concurrency**: Use mutexes or channels for all shared state. Avoid allocations in the hot message-processing path.
- **Error handling**: Wrap errors with context using `fmt.Errorf("...: %w", err)`. Call `notifier.NotifyError` on critical failures.
- **Failures fail the process**: `Run` returns nil only after ctx is cancelled. If an endpoint or the streamer stops for any other reason, `Run` returns an error (REST cancels the other endpoints first) and `main` exits 1, so systemd's `Restart=` can act. Retry transient REST failures (connection errors, broken body reads, invalid JSON, 5xx, 429) inside `doPoll` instead of returning them. Why: [ADR-0001](../../docs/adr/0001-fail-the-process-when-collection-breaks.md).
- **Flushing**: `DatetimeFileHandler` flushes on write, at most once per `flushInterval`: every response for REST, every 10 s for streams. The first write after opening a file always flushes, so a failing disk makes every write fail and the health check notices. Why: [ADR-0003](../../docs/adr/0003-flush-streams-every-10-seconds.md).
- **Crash repair**: Before first appending to an existing file, `DatetimeFileHandler` finishes a gzip member left open by a crash or a failed write, keeping every complete line; otherwise standard readers could not read the file. Files corrupt in other ways are renamed to `*.corrupt`. The check reads the whole file, so collectors call `Prepare` before their first write; the stream collector holds messages in memory meanwhile and skips its health check. Only one process may write to an output directory. Why: [ADR-0004](../../docs/adr/0004-repair-unfinished-files-before-appending.md).
- **File format**: Always Gzip-compressed JSONL — do not change without a migration plan.
- **dt_format**: Uses Go reference-time format (e.g. `2006-01-02`) not Python strftime (`%Y-%m-%d`). This is the only intentional config incompatibility with the Python collector (`apps/binance-collector`).
- **out_dir**: Not in the JSON config — passed as `--out-dir` CLI flag (defaults to current working directory).

## Constraints

- Keep all logic in `internal/` to prevent external imports.
- Config changes must update struct tags and validation in `internal/config/config.go`. Defaults are filled in before decoding (top-level struct literal, `UnmarshalJSON` for streams and endpoints), so an explicit `0` is never replaced by a default.
- Add `httptest`-based unit tests for any new network-touching code.
