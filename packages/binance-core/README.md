# Binance Core

A small Python library for streaming Binance market data over WebSocket. The Python collector (`apps/binance-collector`) uses it.

## Key Features

-   **`BinanceWebsocketStreamer`**: A high-level, asynchronous WebSocket client designed for long-running data collection.
    -   **Multi-Stream Support**: Subscribe to multiple Binance streams over a single connection.
    -   **Handover**: Moves to a new connection every 23 hours, before Binance's 24-hour limit, and reconnects if a connection is lost.
    -   **Duplicate Detection**: Drops copies of recent messages, including those from a connection running behind the other during a handover.
    -   **Dead Connection Detection**: Pings the server when no data arrives, and reconnects if it doesn't answer.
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
-   `ws_base_url`: (Optional) The base URL for Binance WebSockets. A path is kept, as in `wss://fstream.binance.com/market`.
-   `ws_refresh_interval`: (Optional) Seconds between handovers (default: 23 hours).

#### `async start(self)`
Streams until `stop()` is called. The context manager calls it for you.

#### `stop(self)`
Stops streaming. Iteration ends once the messages already received have been read.
