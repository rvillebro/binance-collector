# sd-notify

Pure-Python implementation of the systemd [sd_notify](https://www.freedesktop.org/software/systemd/man/latest/sd_notify.html) protocol, with an asyncio watchdog. No external dependencies.

## Usage

```python
from sd_notify import AsyncWatchdog, SystemdManager

systemd = SystemdManager()  # no-op when NOTIFY_SOCKET is unset
systemd.notify_status("5 endpoints | 2h | 1,234 requests")

watchdog = AsyncWatchdog(systemd, health_check=lambda: True)
await watchdog.start()  # sends READY=1 and pings at WATCHDOG_USEC / 2
...
await watchdog.stop()
```

- `SystemdManager` sends `READY=1`, `STATUS=...`, `WATCHDOG=1` and `WATCHDOG=trigger` over `NOTIFY_SOCKET`.
- `AsyncWatchdog` does nothing unless systemd sets `WATCHDOG_USEC`. After a 30 s grace period it calls `health_check` before each ping, and triggers the watchdog when the check returns `False`.
