# sd-notify

Pure-Python implementation of the systemd [sd_notify](https://www.freedesktop.org/software/systemd/man/latest/sd_notify.html) protocol, with an asyncio watchdog. No external dependencies.

## Usage

```python
from sd_notify import AsyncWatchdog, SystemdManager

systemd = SystemdManager()  # no-op when NOTIFY_SOCKET is unset
systemd.notify_status("5 endpoints | 2h | 1,234 requests")

watchdog = AsyncWatchdog(systemd)
await watchdog.start()  # sends READY=1 and pings at WATCHDOG_USEC / 2
...
await watchdog.stop()
```

- `SystemdManager` sends `READY=1`, `STATUS=...`, `WATCHDOG=1` and `WATCHDOG=trigger` over `NOTIFY_SOCKET`.
- A failed notification is logged, never raised.
- `AsyncWatchdog` sends `READY=1`, and pings if systemd sets `WATCHDOG_USEC`. It pings for as long as the event loop runs, so systemd restarts a process that hangs. It doesn't check whether your service does its job.
