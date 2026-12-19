"""Systemd integration: sd_notify protocol and async watchdog."""

import asyncio
import logging
import os
import socket
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress
from typing import Any

logger = logging.getLogger(__name__)


async def _wait_with_timeout(fut: Awaitable[Any], timeout: float) -> bool:
    try:
        await asyncio.wait_for(fut, timeout=timeout)
        return True
    except TimeoutError:
        pass
    return False


class SystemdManager:
    """Low-level sd_notify protocol client.

    Sends notification messages to systemd via the ``NOTIFY_SOCKET`` Unix
    socket.  All methods are no-ops when the socket is not available (i.e.
    the process is not supervised by systemd).

    Usage::

        systemd = SystemdManager()
        systemd.notify_ready()
        systemd.notify_status("5 endpoints | 2h | 1,234 requests")
        systemd.notify_watchdog()
    """

    def __init__(self, *, sock: socket.socket | None = None, addr: str | None = None) -> None:
        self._socket = sock or socket.socket(family=socket.AF_UNIX, type=socket.SOCK_DGRAM)
        self._addr = addr or os.getenv("NOTIFY_SOCKET")

    def enabled(self) -> bool:
        """Return True if the systemd notification socket is available."""
        return bool(self._addr)

    def _send(self, msg: str) -> None:
        if self._addr:
            self._socket.sendto(msg.encode(), self._addr)

    def notify_ready(self) -> None:
        """Send ``READY=1`` — service is up and ready to handle requests."""
        self._send("READY=1\n")

    def notify_status(self, msg: str) -> None:
        """Send ``STATUS=<msg>`` — update the human-readable status line."""
        self._send(f"STATUS={msg}\n")

    def notify_watchdog(self) -> None:
        """Send ``WATCHDOG=1`` — heartbeat ping to reset the watchdog timer."""
        self._send("WATCHDOG=1\n")

    def notify_watchdog_trigger(self) -> None:
        """Send ``WATCHDOG=trigger`` — force a watchdog failure immediately."""
        self._send("WATCHDOG=trigger\n")


class AsyncWatchdog:
    """Asyncio-based systemd watchdog.

    Reads ``WATCHDOG_USEC`` from the environment, sends ``READY=1`` once on
    startup, then pings systemd at half the watchdog interval.  After a 30 s
    grace period it starts calling *health_check*; if it returns ``False`` the
    watchdog is triggered immediately.

    Usage::

        watchdog = AsyncWatchdog(systemd, collector.health_check)
        await watchdog.start()
        ...
        await watchdog.stop()
    """

    def __init__(self, notifier: SystemdManager, health_check: Callable[[], bool]) -> None:
        self._notifier = notifier
        self._health_check = health_check
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        """Read ``WATCHDOG_USEC`` and start the watchdog task.

        Sends ``READY=1`` before starting the ping loop.  Does nothing when
        ``WATCHDOG_USEC`` is absent or invalid.
        """
        watchdog_env = os.getenv("WATCHDOG_USEC")
        if watchdog_env:
            try:
                watchdog_usec = int(watchdog_env)
                self._notifier.notify_ready()
                self._task = asyncio.create_task(self._run(watchdog_usec))
            except ValueError:
                logger.warning("Invalid WATCHDOG_USEC value '%s', disabling watchdog", watchdog_env)

    async def stop(self) -> None:
        """Signal the watchdog to stop and cancel its task."""
        self._stop_event.set()
        if self._task and not self._task.done():
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _run(self, watchdog_usec: int) -> None:
        if not self._notifier.enabled():
            logger.debug("Watchdog requested but notifier socket is not set")
            return

        interval = max(1.0, watchdog_usec / 2_000_000)
        grace_end = time.monotonic() + 30.0

        logger.info("Watchdog started: interval=%.1fs, grace=30s", interval)
        self._notifier.notify_watchdog()

        while True:
            if await _wait_with_timeout(self._stop_event.wait(), timeout=interval):
                break

            if time.monotonic() > grace_end and not self._health_check():
                logger.error("Health check failed, notifying systemd")
                self._notifier.notify_watchdog_trigger()

            self._notifier.notify_watchdog()
