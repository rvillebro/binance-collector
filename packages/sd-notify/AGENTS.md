# sd-notify

Pure Python library implementing the systemd sd_notify protocol. Zero external dependencies.

## Architecture

Single module: `src/sd_notify/systemd.py`

Provides systemd notification signals:
- `READY=1` — service is up and ready. `AsyncWatchdog` sends it only when `WATCHDOG_USEC` is set; otherwise call `SystemdManager.notify_ready()` yourself
- `STATUS=<message>` — human-readable status update
- `WATCHDOG=1` — watchdog heartbeat
- `WATCHDOG=trigger` — force a watchdog failure; sent when the health check fails

## Constraints

- **No external dependencies.** Keep this package pure Python.
- **Stable API**: The Python collector (`apps/binance-collector`) depends on this; the Go collector has its own notifier. Public interface changes require updating all consumers.
