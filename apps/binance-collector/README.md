# Binance Data Collector (Python)

A high-performance Python service for collecting real-time and historical data from the Binance API. This service is built with `asyncio` and `aiohttp` for efficient I/O and features a rich terminal interface.

## Features

-   **Dual Collection Modes**: Supports both real-time WebSocket streams and periodic REST API polling.
-   **Robust Streaming**: Automatically manages WebSocket connections using `binance-core`, including a handover to a new connection every 23 hours, before Binance's 24-hour limit.
-   **Efficient Storage**: Saves data in gzip-compressed JSONL files, organized by stream/endpoint and date.
-   **Graceful Shutdown**: Properly handles termination signals (SIGINT, SIGTERM) to ensure all data is flushed and connections are closed cleanly. A second signal forces the shutdown if the clean one hangs.
-   **Health Monitoring**: Integrated systemd watchdog support and health checks for both stream and REST collectors.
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

A config must list at least one stream (or endpoint, for REST). Every `name` must be unique, and so must every `stream`: a config that breaks either rule is rejected at startup.

Stream messages without an `E` (event time) field are skipped with a warning. Spot partial-depth streams such as `ethusdt@depth20@100ms` have no `E`, so nothing is written for them ([#7](https://github.com/rvillebro/binance-collector/issues/7), A1).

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

## Data Organization

Data is saved with the following directory structure by default:
`{out_dir}/{name}/{YYYY-MM-DD}.jsonl.gz`

The `{name}` matches the `name` field in the configuration objects.
