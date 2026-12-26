# Binance Core

A small Python library for streaming Binance market data over WebSocket. The Python collector (`apps/binance-collector`) uses it.

## Key Features

-   **`BinanceWebsocketStreamer`**: A high-level, asynchronous WebSocket client designed for long-running data collection.
    -   **Multi-Stream Support**: Subscribe to multiple Binance streams over a single connection.
    -   **Handover**: Moves to a new connection every 23 hours, before Binance's 24-hour limit, and reconnects if a connection is lost.
    -   **Duplicate Detection**: Drops a message identical to the last one on its stream. During a handover, copies from a connection running behind the other can still get through.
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

#### `__init__(self, session, streams, ws_base_url=WS_BASE_URL, ws_refresh_interval=WS_REFRESH_INTERVAL)`
-   `session`: An active `aiohttp.ClientSession`.
-   `streams`: A list of Binance stream names (e.g., `["btcusdt@aggTrade"]`).
-   `ws_base_url`: (Optional) The base URL for Binance WebSockets.
-   `ws_refresh_interval`: (Optional) Seconds between handovers (default: 23 hours).

#### `get_time_since_last_update(self) -> dict[str, float | None]`
Returns a dictionary mapping each stream name to the time (in seconds) since the last message was received.

#### `async start(self)`
Starts the internal message processing and WebSocket handling loops.

#### `stop(self)`
Signals the streamer to shut down gracefully.

## Connection Management

Binance WebSocket connections are limited to 24 hours. `BinanceWebsocketStreamer` handles this by:
1.  Starting a new WebSocket connection before the 24-hour limit, while the old one keeps serving.
2.  Waiting until both connections have delivered the same message on every stream. If that takes over 60 s, the new connection is dropped and the handover starts again.
3.  Gracefully closing the old connection.
