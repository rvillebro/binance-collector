# Binance Core

A shared Python library providing core utilities and abstractions for interacting with the Binance API. This package is designed to be lightweight, robust, and reusable by both Python services in this repository.

## Purpose

`binance-core` serves as the foundational package for all Binance-related services. It centralizes common logic such as WebSocket connection management, authentication, and shared data models, ensuring consistency and reducing code duplication.

## Key Features

-   **`BinanceWebsocketStreamer`**: A high-level, asynchronous WebSocket client designed for long-term, zero-loss data collection.
    -   **Multi-Stream Support**: Subscribe to multiple Binance streams over a single connection.
    -   **Automatic Reconnection**: Implements a "warm-up" reconnection strategy to maintain connections beyond the Binance 24-hour limit.
    -   **Duplicate Detection**: Ensures no data loss or duplication during connection handovers.
    -   **Health Tracking**: Provides methods to monitor the staleness of individual streams.
    -   **Async Iteration**: Supports the `async for` pattern for intuitive message processing.

## Usage Example

### WebSocket Streaming

```python
import asyncio
import aiohttp
from binance_core import BinanceWebsocketStreamer


async def main():
    async with aiohttp.ClientSession() as session:
        streams = ["btcusdt@aggTrade", "ethusdt@aggTrade"]
        async with BinanceWebsocketStreamer(session, streams) as streamer:
            async for message in streamer:
                print(f"Received message: {message}")


if __name__ == "__main__":
    asyncio.run(main())
```

## API Reference

### `BinanceWebsocketStreamer`

#### `__init__(self, session, streams, ws_base_url=WS_BASE_URL, ws_refresh_interval=REFRESH_INTERVAL)`
-   `session`: An active `aiohttp.ClientSession`.
-   `streams`: A list of Binance stream names (e.g., `["btcusdt@aggTrade"]`).
-   `ws_base_url`: (Optional) The base URL for Binance WebSockets.
-   `ws_refresh_interval`: (Optional) How often to proactively reconnect in seconds (default: 23 hours).

#### `get_time_since_last_update(self) -> dict[str, float | None]`
Returns a dictionary mapping each stream name to the time (in seconds) since the last message was received.

#### `async start(self)`
Starts the internal message processing and WebSocket handling loops.

#### `stop(self)`
Signals the streamer to shut down gracefully.

## Connection Management

Binance WebSocket connections are limited to 24 hours. `BinanceWebsocketStreamer` handles this by:
1.  Starting a new WebSocket connection before the 24-hour limit.
2.  Waiting for duplicate messages to be received on both old and new connections (to ensure no data loss).
3.  Gracefully closing the old connection.
