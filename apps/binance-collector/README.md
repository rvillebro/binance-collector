# Binance Data Collector

A high-performance Python service for collecting market data from the Binance API as it is published. It does not backfill history. This service is built with `asyncio` and `aiohttp` for efficient I/O and features a rich terminal interface.

## Features

-   **Dual Collection Modes**: Supports both real-time WebSocket streams and periodic REST API polling.
-   **Robust Streaming**: Automatically manages WebSocket connections using `binance-core`, including a handover to a new connection every 23 hours, before Binance's 24-hour limit.
-   **Efficient Storage**: Saves data in gzip-compressed JSONL files, organized by stream/endpoint and date.
-   **Graceful Shutdown**: Properly handles termination signals (SIGINT, SIGTERM) to ensure all data is flushed and connections are closed cleanly. A second signal forces the shutdown if the clean one hangs.
-   **Health Monitoring**: Stops with an error when a stream or endpoint goes too long without new data, so systemd can restart it. Supports the systemd watchdog.
-   **Modern UI**: Rich terminal interface with live status and end-of-run statistics.

## CLI Usage

The collector provides two primary entry points via the `binance-collector` command:

### WebSocket Stream Collection

```bash
uv run binance-collector stream configs/stream_config.json
```

### REST API Polling

```bash
uv run binance-collector rest configs/rest_config.json
```

## Configuration Format

Example configs live in [`configs/`](./configs).

### Stream Config (`stream_config.json`)

```json
{
    "refresh_interval": 82800,
    "streams": [
        {
            "name": "btcusdt_aggTrade",
            "stream": "btcusdt@aggTrade"
        },
        {
            "name": "ethusdt_depth",
            "stream": "ethusdt@depth@100ms",
            "file_pattern": "orderbook/{name}/{dt}.jsonl.gz"
        }
    ]
}
```

Pass the output directory via `--out-dir` (defaults to the current working directory).

A config is checked at startup, and the collector exits with code 1 if anything is wrong. It must list at least one stream (or endpoint, for REST). Every `name` must be unique, and so must every `stream`. Unknown fields are rejected, so a typo can't silently fall back to a default.

A stream message goes in the file for its event time (`E`). Messages without one, such as those of `ethusdt@depth20@100ms`, go in the file for the time they were received.

### REST Config (`rest_config.json`)

```json
{
    "timeout": 30,
    "endpoints": [
        {
            "name": "btcusdt_ticker_price",
            "path": "api/v3/ticker/price?symbol=BTCUSDT",
            "polling_interval": 60
        },
        {
            "name": "btcusdt_klines_1m",
            "path": "api/v3/klines?symbol=BTCUSDT&interval=1m&limit=1",
            "polling_interval": 60,
            "file_pattern": "klines/{name}/{dt}.jsonl.gz"
        }
    ]
}
```

### Rate limits

When Binance answers with a 429 (too many requests) or 418 (banned), every endpoint pauses for as long as Binance asks. Then they resume 5 s apart. A pause doesn't count as stale, so the collector isn't restarted.

### Config fields

Stream config:

| Field | Default | Meaning |
|---|---|---|
| `base_url` | `wss://data-stream.binance.vision` | WebSocket server |
| `refresh_interval` | `82800` (23 h) | Seconds between handovers to a new connection; keep it under Binance's 24-hour limit |
| `timeout` | `30` | Timeout in seconds for the HTTP session that opens the WebSocket |
| `streams` | required | The streams to collect |

Each stream:

| Field | Default | Meaning |
|---|---|---|
| `name` | required | Unique name, used in the file path. No `/`, `\`, `{` or `}` |
| `stream` | required | Binance stream, such as `btcusdt@aggTrade` |
| `stale_timeout` | `60` | Seconds without new data before the collector stops with exit code 1. Raise it for quiet streams |
| `file_pattern` | `{name}/{dt}.jsonl.gz` | File path under the output directory. Must contain `{name}` |
| `dt_format` | `%Y-%m-%d` | Date format for `{dt}`; a new file starts when the formatted date changes |
| `dt_timezone` | `UTC` | Time zone for `{dt}` |

REST config:

| Field | Default | Meaning |
|---|---|---|
| `base_url` | `https://api.binance.com` | REST server |
| `timeout` | `30` | Seconds allowed per request |
| `max_retries` | `3` | Retries after a failed request |
| `exponential_base` | `2` | Retry *n* (from 0) waits this number to the power *n*, in seconds |
| `endpoints` | required | The endpoints to poll |

Each endpoint:

| Field | Default | Meaning |
|---|---|---|
| `name` | required | Unique name, used in the file path. No `/`, `\`, `{` or `}` |
| `path` | required | Path and query, such as `api/v3/ticker/24hr?symbol=BTCUSDT` |
| `polling_interval` | `3600` | Seconds between polls |
| `start_delay` | `0` | Seconds to wait before the first poll, to spread requests out |
| `file_pattern` | `{name}/{dt}.jsonl.gz` | File path under the output directory. Must contain `{name}` |
| `dt_format` | `%Y-%m-%d` | Date format for `{dt}`; a new file starts when the formatted date changes |
| `dt_timezone` | `UTC` | Time zone for `{dt}` |

## Data Organization

Data is saved with the following directory structure by default:
`{out_dir}/{name}/{YYYY-MM-DD}.jsonl.gz`

The `{name}` matches the `name` field in the configuration objects.

If the file for a date already exists, for example after a restart, the collector starts a new part next to it: `2026-12-26_002.jsonl.gz`, then `2026-12-26_003.jsonl.gz`, and so on. Read `2026-12-26*.jsonl.gz` to get the whole day.

## Running as a service

- **Use one output directory per process.** Two collectors sharing one won't overwrite each other, but their data ends up mixed in parts of the same day.
- **After a crash**, about the last 10 s of stream data may be missing, or more on a quiet stream. The file being written stays unfinished: its data is readable, but gzip tools report an unexpected end of file, and the last line may be cut off.
- **If a stream or endpoint gets no new data for too long**, the collector stops with exit code 1. For streams, `stale_timeout` sets the limit. For REST it is twice the polling interval plus time for retries.
- **If a write fails**, for example because the disk is full, the collector stops with exit code 1.
- **Exit code 1** means collection stopped for a reason other than a shutdown signal. Set `Restart=on-failure` in the systemd unit to restart it, and `RestartSec=10` or so: during a long outage it restarts again and again.
- **`WatchdogSec=`** is optional. It lets systemd restart a collector that hangs.
