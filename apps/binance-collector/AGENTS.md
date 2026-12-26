# Binance Collector (Python)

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
| `runner.py` | `run()` — the service lifecycle shared by every collector: signals, systemd watchdog and status, banner and end summary |
| `logging_setup.py` | Rich logging on a terminal, plain text under systemd; covers the `binance_core` and `sd_notify` loggers too |
| `config.py` | Pydantic config models (`StreamCollectorConfig`, `RestCollectorConfig`) |
| `file_handlers.py` | `DatetimeFileHandler` — Gzip JSONL with `{name}/{dt}.jsonl.gz` rotation |
| `gzip_repair.py` | `repair_unfinished_gzip()` — makes a file left unfinished by a crash safe to append to |
| `collector/base.py` | `BaseCollector` — the interface `run()` drives (`collect`, `stop`, `health_check`, `items_processed`, `total_bytes_written`) plus shared file handling |
| `collector/stream.py` | `StreamCollector` — WebSocket real-time data |
| `collector/rest.py` | `RestCollector` — periodic REST polling |

## Key Patterns

- **23-hour handover**: Avoids Binance's 24-hour WebSocket limit (implemented in `binance-core`). Why: [ADR-0002](../../docs/adr/0002-overlap-connections-during-handover.md).
- **Event time for rotation**: Streams use the `E` (event time) field; REST uses poll time.
- **Systemd watchdog**: Streams must receive data within their per-stream `stale_timeout` (default 10 s); REST must successfully poll within `2x interval + worst-case poll + 60 s`, where the worst-case poll is every attempt timing out plus the longest retry waits (`Retry-After` is capped at 300 s for this). Use the `sd-notify` package for all systemd communication.
- **Graceful shutdown**: `run()` turns SIGINT/SIGTERM/SIGABRT into `collector.stop()`; collectors only need to make `stop()` end `collect()`, including any retry wait. A second signal cancels `collect()` (the run fails with exit 1); after that, signals get their default handling.
- **Failures fail the process**: `collect()` skips bad individual messages but raises on anything unrecoverable (REST: one failed endpoint cancels the rest). Transient REST failures (connection errors, timeouts, invalid JSON, 5xx, 429) are retried inside `_poll_endpoint`. `run()` re-raises and the CLI exits 1, so systemd's `Restart=` restarts the service. Never swallow an exception in `collect()`, and re-raise `asyncio.CancelledError` after cleanup. Why: [ADR-0001](../../docs/adr/0001-fail-the-process-when-collection-breaks.md).
- **Flushing**: `DatetimeFileHandler` flushes on write, at most once per `flush_interval`: every response for REST, every 10 s for streams (`FLUSH_INTERVAL` in each collector). Why: [ADR-0003](../../docs/adr/0003-flush-streams-every-10-seconds.md).
- **Crash repair**: Before first appending to an existing file, `DatetimeFileHandler` finishes a gzip member that a crash left open, keeping every complete line; otherwise standard readers could not read the file. Files corrupt in other ways are renamed to `*.corrupt`. Collectors call `prepare()` in a thread before their first write, because the check reads the whole file. Only one process may write to an output directory. Why: [ADR-0004](../../docs/adr/0004-repair-unfinished-files-before-appending.md).
- **File format**: Always JSONL + Gzip. Do not change the naming convention without a migration plan for existing data.

## Constraints

- Never use `time.sleep` or blocking I/O inside collector loops — use `asyncio.sleep`.
- Use `async with` for resource management (sessions, collectors).
- Add new runtime dependencies to this package's `pyproject.toml` and run `uv sync --all-packages` from the root. Dev tools belong in the root `dev` group, not here.
- Do not modify `collector/base.py` without verifying both `StreamCollector` and `RestCollector` still work correctly.
- All new CLI commands go in `cli.py` using Typer. Do not write a run loop in a command: describe the collector with a `RunProfile` and hand it to `runner.run()`, so lifecycle fixes land in one place.
