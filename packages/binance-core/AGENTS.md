# binance-core

Shared Python library providing low-level Binance WebSocket streaming. Used by the Python collector (`apps/binance-collector`); the Go collector has its own implementation — treat its public API as stable.

## Architecture

Single key class: **`BinanceWebsocketStreamer`** in `src/binance_core/websocket.py`.

**Handover (every 23 hours, before Binance's 24-hour limit):**
1. Start a new connection while the old one keeps serving.
2. Wait up to 60 s for an overlap on every stream. If none comes, drop the new connection and try again.
3. Switch to the new connection; close the old one.

Duplicates are dropped by comparing each message with the last one on its stream (`_last_stream_data`). If one connection runs behind the other, its copies get through. [#7](https://github.com/rvillebro/binance-collector/issues/7) (A3–A6) lists the known gaps against the Go streamer.

**Async patterns:**
- Strictly `asyncio`-based; use `aiohttp` for all networking.
- Use `asyncio.Queue` to pass data between internal tasks.

## Constraints

- **Minimal dependencies**: Only `aiohttp`. Do not add runtime packages; dev tools come from the root `dev` group.
- **Stable public API**: Breaking changes to `BinanceWebsocketStreamer`'s public interface affect all consumers. Be conservative.
- **No business logic**: This is a communication layer only. No trading strategy or data-format logic belongs here.
- Always assume network connections will fail — all network operations need retry logic and timeouts.
