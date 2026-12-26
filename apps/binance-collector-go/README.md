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

`read_timeout` (seconds, default 300) is how long a connection may go without any frame, data or ping, before it is treated as dead and redialled. Binance pings every 20 s on spot and every 3 min on futures.

A field left out of the config takes its default; a field that is set is used as given, so `"max_retries": 0` turns retries off. Durations and limits must be positive (`start_delay` and `max_retries` may be 0), `base_url` must be a `ws`/`wss` URL for streams and `http`/`https` for REST, and every `name` (and every `stream`) must be unique. A config that breaks a rule is rejected at startup.

If collection stops for any reason other than a shutdown signal, the process exits with code 1 so systemd's `Restart=` can restart it.

## Development

Run tests, formatting, and linting via the Makefile (`make test`, `make format`, `make lint`) — see the AGENTS.md in this directory.
