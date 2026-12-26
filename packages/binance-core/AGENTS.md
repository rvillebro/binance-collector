# binance-core

Shared Python library providing low-level Binance WebSocket streaming. Used by the collector (`apps/binance-collector`); treat its public API as stable.

## Architecture

Single key class: **`BinanceWebsocketStreamer`** in `src/binance_core/websocket.py`.

**Connection:** `_stay_connected()` is one connection that redials until cancelled: at once if it had been stable, otherwise with backoff. A ping every 30 s without data (`HEARTBEAT`) finds connections that broke silently.

**Handover (every 23 hours, before Binance's 24-hour limit):** `_run()` starts a second `_stay_connected()` task and cancels the old one after an overlap on every stream, or after 10 s once the new one is connected. Why: [ADR-0002](../../docs/adr/0002-overlap-connections-during-handover.md).

**Duplicates:** `_identity()` decides what makes two messages the same. Don't compare the text of messages that have IDs: `E` can differ between Binance's servers. Messages without IDs must be compared by full text, or repeated klines would count as duplicates and the stream would look stale.

**Failures:** anything other than a network error fails the streamer, and iteration ends. So does a consumer `MAX_QUEUE` messages behind.

**Tests:** run against `FakeBinance`, a local WebSocket server, not mocks.

## Constraints

- **Minimal dependencies**: Only `aiohttp`. Do not add runtime packages; dev tools come from the root `dev` group.
- **Stable public API**: Breaking changes to `BinanceWebsocketStreamer`'s public interface affect all consumers. Be conservative.
- **No business logic**: This is a communication layer only. No trading strategy or data-format logic belongs here.
- Always assume network connections will fail — all network operations need retry logic and timeouts.
