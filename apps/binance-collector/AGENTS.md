# Binance Collector

Async Python data collection service for Binance. Designed for long-running service stability.

## Architecture

**CLI entry point:** `binance-collector` command via `src/binance_collector/cli.py` (Typer).

```
binance-collector stream <config_path>
binance-collector rest <config_path>
```

**Source layout:**

| Module | Responsibility |
|--------|---------------|
| `cli.py` | Typer CLI; each command loads its config, builds its collector and a `RunProfile`, then calls `run()` |
| `runner.py` | `run()` — the service lifecycle shared by every collector: signals, health checks, systemd watchdog and status, banner and end summary |
| `logging_setup.py` | Rich logging on a terminal, plain text under systemd; covers the `binance_core` and `sd_notify` loggers too |
| `config.py` | Pydantic config models (`StreamCollectorConfig`, `RestCollectorConfig`) |
| `file_handlers.py` | `DatetimeFileHandler` — Gzip JSONL with `{name}/{dt}.jsonl.gz` rotation |
| `collector/base.py` | `BaseCollector` — the interface `run()` drives (`collect`, `stop`, `stopping`, `health_check`, `items_processed`, `total_bytes_written`) plus shared file handling |
| `collector/stream.py` | `StreamCollector` — WebSocket real-time data |
| `collector/rest.py` | `RestCollector` — periodic REST polling |

## Key Patterns

- **23-hour handover**: Avoids Binance's 24-hour WebSocket limit (implemented in `binance-core`). Why: [ADR-0002](../../docs/adr/0002-overlap-connections-during-handover.md).
- **Event time for rotation**: Streams use the `E` (event time) field, or the receive time without one; REST uses poll time.
- **Health checks**: `run()` calls `health_check()` every 10 s, and stops an unhealthy collector and fails. Each stream must be written to within its `stale_timeout`; REST must successfully poll within `2x interval + worst-case poll + 60 s`, where the worst-case poll is every attempt timing out plus the retry waits, and time spent paused doesn't count. The systemd watchdog only catches a hung process. Use the `sd-notify` package for all systemd communication.
- **Graceful shutdown**: `run()` turns SIGINT/SIGTERM/SIGABRT into `collector.stop()`; collectors only need to make `stop()` end `collect()`, including any retry wait. Stream messages already received are still written. A second signal cancels `collect()` (the run fails with exit 1); after that, signals get their default handling.
- **Failures fail the process**: `collect()` skips bad individual messages but raises on anything unrecoverable (REST: one failed endpoint cancels the rest). Transient REST failures (connection errors, timeouts, invalid JSON, 5xx) are retried inside `_poll_endpoint`. `run()` re-raises and the CLI exits 1, so systemd's `Restart=` restarts the service. Never swallow an exception in `collect()`, and re-raise `asyncio.CancelledError` after cleanup. Why: [ADR-0001](../../docs/adr/0001-fail-the-process-when-collection-breaks.md).
- **Rate limits**: Binance limits and bans apply to the IP address, so a 429 or 418 pauses every endpoint for the full `Retry-After` (`_pause`). They resume `RESUME_SPACING` apart, because polling everything at once could go over the limit again.
- **Config**: Models reject unknown fields. Put a new check in `config.py`, so a bad config fails at startup.
- **Flushing**: `DatetimeFileHandler` flushes on write, at most once per `flush_interval`: every response for REST, every 10 s for streams (`FLUSH_INTERVAL` in each collector). Why: [ADR-0003](../../docs/adr/0003-flush-streams-every-10-seconds.md).
- **New file per run**: `DatetimeFileHandler` only writes to files it created. If the file for a date exists, it creates the next part (`{dt}_002.jsonl.gz`). Never append to a file from an earlier run: a crash may have left it unfinished. After a failed write the file is abandoned and the error raised, so the process fails. Why: [ADR-0006](../../docs/adr/0006-start-a-new-file-instead-of-repairing.md).
- **File format**: Always JSONL + Gzip. Do not change the naming convention without a migration plan for existing data.

## Constraints

- Never use `time.sleep` or blocking I/O inside collector loops — use `asyncio.sleep`.
- Use `async with` for resource management (sessions, collectors).
- Add new runtime dependencies to this package's `pyproject.toml` and run `uv sync --all-packages` from the root. Dev tools belong in the root `dev` group, not here.
- Do not modify `collector/base.py` without verifying both `StreamCollector` and `RestCollector` still work correctly.
- All new CLI commands go in `cli.py` using Typer. Do not write a run loop in a command: describe the collector with a `RunProfile` and hand it to `runner.run()`, so lifecycle fixes land in one place.
