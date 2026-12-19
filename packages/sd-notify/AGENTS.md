# sd-notify

Pure Python library implementing the systemd sd_notify protocol. Zero external dependencies.

## Architecture

Single module: `src/sd_notify/systemd.py`

Provides systemd notification signals:
- `READY=1` — service is up and ready
- `STATUS=<message>` — human-readable status update
- `WATCHDOG=1` — watchdog heartbeat

## Constraints

- **No external dependencies.** Keep this package pure Python.
- **Stable API**: The Python collector (`apps/binance-collector-py`) depends on this; the Go collector has its own notifier. Public interface changes require updating all consumers.
