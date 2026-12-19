# binance-core

Shared Python library providing low-level Binance WebSocket streaming. Used by the Python collector (`apps/binance-collector-py`); the Go collector has its own implementation — treat its public API as stable.

## Architecture

Single key class: **`BinanceWebsocketStreamer`** in `src/binance_core/websocket.py`.

**Reconnection strategy (23-hour cycle):**
1. Start a secondary ("warm-up") connection before the 24-hour Binance limit.
2. Wait until both connections receive the same message.
3. Switch to the new connection; close the old one.
4. Use `MessageCache` to detect and drop duplicates during the transition — ensures zero message loss.

**Async patterns:**
- Strictly `asyncio`-based; use `aiohttp` for all networking.
- Use `asyncio.Queue` to pass data between internal tasks.

## Constraints

- **Minimal dependencies**: Only `aiohttp`. Do not add runtime packages; dev tools come from the root `dev` group.
- **Stable public API**: Breaking changes to `BinanceWebsocketStreamer`'s public interface affect all consumers. Be conservative.
- **No business logic**: This is a communication layer only. No trading strategy or data-format logic belongs here.
- Always assume network connections will fail — all network operations need retry logic and timeouts.
