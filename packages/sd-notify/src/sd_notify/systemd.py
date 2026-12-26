"""Systemd integration: sd_notify protocol and async watchdog."""

import asyncio
import logging
import os
import socket
from collections.abc import Awaitable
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
        self._socket.setblocking(False)  # a busy systemd must not hold up the event loop
        self._addr = addr or os.getenv("NOTIFY_SOCKET")
        self._failing = False

    def enabled(self) -> bool:
        """Return True if the systemd notification socket is available."""
        return bool(self._addr)

    def _send(self, msg: str) -> None:
        """Send *msg* if supervised. A failure is logged, once until it works again, but never raised."""
        if not self._addr:
            return
        # A leading "@" stands for the null byte of an abstract socket.
        addr = "\0" + self._addr[1:] if self._addr.startswith("@") else self._addr
        try:
            self._socket.sendto(msg.encode(), addr)
            self._failing = False
        except OSError as e:
            if not self._failing:
                logger.warning("Could not notify systemd: %s", e)
            self._failing = True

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

    Sends ``READY=1`` once on startup. If systemd set ``WATCHDOG_USEC``, it then
    pings at half that interval for as long as the event loop runs, so systemd
    restarts a process that hangs. Checking whether the service does its job is up
    to the service.

    Usage::

        watchdog = AsyncWatchdog(systemd)
        await watchdog.start()
        ...
        await watchdog.stop()
    """

    def __init__(self, notifier: SystemdManager) -> None:
        self._notifier = notifier
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        """Send ``READY=1``, then start pinging if ``WATCHDOG_USEC`` holds a valid interval."""
        self._notifier.notify_ready()
        watchdog_env = os.getenv("WATCHDOG_USEC")
        if not watchdog_env:
            return
        if not watchdog_env.isdecimal() or int(watchdog_env) == 0:
            logger.warning("Invalid WATCHDOG_USEC value '%s', disabling watchdog", watchdog_env)
            return
        self._task = asyncio.create_task(self._run(int(watchdog_env)))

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

        logger.info("Watchdog started: interval=%.1fs", interval)
        self._notifier.notify_watchdog()

        while True:
            if await _wait_with_timeout(self._stop_event.wait(), timeout=interval):
                break

            self._notifier.notify_watchdog()
