# sd-notify

Pure Python library implementing the systemd sd_notify protocol. Zero external dependencies.

## Architecture

Single module: `src/sd_notify/systemd.py`

Provides systemd notification signals:
- `READY=1` — service is up and ready. sent by `AsyncWatchdog.start()`, with or without a watchdog interval
- `STATUS=<message>` — human-readable status update
- `WATCHDOG=1` — watchdog heartbeat
- `WATCHDOG=trigger` — force a watchdog failure; never sent by `AsyncWatchdog`

## Constraints

- **No external dependencies.** Keep this package pure Python.
- **Never raise or block** when a notification can't be sent: losing contact with systemd must not stop the service.
- **Stable API**: The collector (`apps/binance-collector`) depends on this. Public interface changes require updating all consumers.
