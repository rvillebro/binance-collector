# Overlap two connections during a handover

Binance closes every WebSocket connection after 24 hours, and stream messages missed meanwhile can't be fetched again. So every 23 hours we open a second connection while the first keeps serving, and drop the duplicates, instead of simply reconnecting and accepting a gap. The old connection is retired once both have delivered the same message on every stream, or after 10 s if the new one is up; it is never closed before the new one has connected.

## Consequences

- Duplicate detection must cope with one connection running behind the other, so it compares against a window of recent payloads (1024 per stream), not just the last one.
- The Go collector works this way since #6. The Python one doesn't yet: it compares only the last payload and drops the new connection if there is no overlap within 60 s. See #7 (A3, A4).
