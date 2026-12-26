# binance-collector-go

A high-performance Go implementation of the Binance data collector. This service provides concurrent, low-latency data collection from Binance REST and WebSocket APIs, designed for maximum reliability and throughput.

## Features

- **High-Performance REST Polling**: Concurrent collection from multiple REST endpoints with configurable intervals.
- **Robust WebSocket Streaming**: Real-time data collection with automatic reconnects and a handover to a new connection every 23 hours.
- **Optimized Storage**: Writes data to gzip-compressed JSONL files with automatic rotation.
- **Systemd Integration**: Built-in support for systemd watchdog and status notifications.
- **Graceful Shutdown**: Proper signal handling to ensure data integrity during shutdown.
- **Resource Efficient**: Significantly lower CPU and memory footprint compared to the Python implementation.

## Getting Started

### Prerequisites

- Go 1.23+
- Nix (optional, for development environment)

### Building

```bash
make build
```

The binary will be located at `./bin/binance-collector`.

### Running

#### REST Collection

```bash
./bin/binance-collector rest --config rest_config.json --out-dir ./data
```

#### Stream Collection

```bash
./bin/binance-collector stream --config stream_config.json --out-dir ./data
```

The `--out-dir` flag specifies where to write collected data (defaults to the current working directory).

## Configuration

The application uses JSON configuration files. Note: `dt_format` uses Go reference-time format (e.g. `2006-01-02`), not Python strftime format (`%Y-%m-%d`).

### REST Config Example

```json
{
  "endpoints": [
    {
      "name": "ticker",
      "path": "api/v3/ticker/24hr?symbol=BTCUSDT",
      "polling_interval": 60
    }
  ]
}
```

### Stream Config Example

```json
{
  "refresh_interval": 82800,
  "streams": [
    {
      "name": "aggTrade",
      "stream": "btcusdt@aggTrade"
    }
  ]
}
```

### Config fields

Stream config:

| Field | Default | Meaning |
|---|---|---|
| `base_url` | `wss://data-stream.binance.vision` | WebSocket server |
| `refresh_interval` | `82800` (23 h) | Seconds between handovers to a new connection; keep it under Binance's 24-hour limit |
| `timeout` | `30` | Seconds allowed for the WebSocket handshake |
| `read_timeout` | `300` | Seconds a connection may go without any frame, data or ping, before it is treated as dead and redialled. Binance pings every 20 s on spot and every 3 min on futures |
| `connection_limit`, `connection_limit_per_host` | `100`, `30` | Accepted but not used for streams |
| `streams` | required | The streams to collect |

Each stream:

| Field | Default | Meaning |
|---|---|---|
| `name` | required | Unique name, used in the file path |
| `stream` | required | Binance stream, such as `btcusdt@aggTrade` |
| `stale_timeout` | `10` | Seconds without new data before the stream counts as unhealthy. Only used with the systemd watchdog; raise it for quiet streams |
| `file_pattern` | `{name}/{dt}.jsonl.gz` | File path under the output directory |
| `dt_format` | `2006-01-02` | Date format for `{dt}`; a new file starts when the formatted date changes |
| `dt_timezone` | `UTC` | Time zone for `{dt}` |

REST config:

| Field | Default | Meaning |
|---|---|---|
| `base_url` | `https://api.binance.com` | REST server |
| `timeout` | `30` | Seconds allowed per request |
| `max_retries` | `3` | Retries after a failed request |
| `exponential_base` | `2` | Retry *n* (from 0) waits this number to the power *n*, in seconds. After a 429, `Retry-After` is used instead |
| `connection_limit` | `100` | Most connections open at once per host |
| `connection_limit_per_host` | `30` | Most idle connections kept per host |
| `endpoints` | required | The endpoints to poll |

Each endpoint:

| Field | Default | Meaning |
|---|---|---|
| `name` | required | Unique name, used in the file path |
| `path` | required | Path and query, such as `api/v3/ticker/24hr?symbol=BTCUSDT` |
| `polling_interval` | `3600` | Seconds between polls |
| `start_delay` | `0` | Seconds to wait before the first poll, to spread requests out |
| `file_pattern` | `{name}/{dt}.jsonl.gz` | File path under the output directory |
| `dt_format` | `2006-01-02` | Date format for `{dt}`; a new file starts when the formatted date changes |
| `dt_timezone` | `UTC` | Time zone for `{dt}` |

A field left out of the config takes its default; a field that is set is used as given, so `"max_retries": 0` turns retries off. Durations and limits must be positive (`start_delay` and `max_retries` may be 0), `base_url` must be a `ws`/`wss` URL for streams and `http`/`https` for REST, and every `name` (and every `stream`) must be unique. A config that breaks a rule is rejected at startup.

## Data Organization

By default, data is saved to `{out_dir}/{name}/{YYYY-MM-DD}.jsonl.gz`, where `{name}` is the `name` from the config.

## Running as a service

- **One process per output directory.** Two processes writing to the same directory can destroy each other's data.
- **After a crash**, about the last 10 s of stream data may be missing, or more on a quiet stream. If the restarted collector writes to the same file again, it repairs the file first. Otherwise, for example after a restart the next day, the file stays unfinished: its data is readable, but gzip tools report an unexpected end of file.
- **`*.corrupt` files** are files too damaged to repair. They are renamed so nothing is thrown away, and collection continues in a new file. Data in them may still be recoverable by hand.
- **Exit code 1** means collection stopped for a reason other than a shutdown signal. Set `Restart=on-failure` in the systemd unit to restart it.

## Development

Run tests, formatting, and linting via the Makefile (`make test`, `make format`, `make lint`) — see the AGENTS.md in this directory.
