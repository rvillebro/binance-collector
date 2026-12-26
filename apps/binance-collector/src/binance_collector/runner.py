"""Drive any collector as a long-running service.

:func:`run` owns the whole service lifecycle shared by every collector: signal
handling, health checks, the systemd watchdog, the live status line, and the startup banner and
end summary. A CLI command only loads its config, builds its collector and
describes it with a :class:`RunProfile`.
"""

import asyncio
import logging
import pathlib
import signal
import time
from collections.abc import Callable, Coroutine, Generator, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from rich.console import Console
from rich.markup import escape
from sd_notify import AsyncWatchdog, SystemdManager

from binance_collector.collector.base import BaseCollector

__all__ = ["RunProfile", "format_bytes", "format_elapsed_time", "run"]

logger = logging.getLogger(__name__)

_SHUTDOWN_SIGNALS = (signal.SIGINT, signal.SIGABRT, signal.SIGTERM)
_RULE = "━" * 68

_HEALTH_CHECK_INTERVAL = 10.0
# How long an unhealthy collector gets to write what it has and close its files.
_UNHEALTHY_STOP_TIMEOUT = 30.0


@dataclass(frozen=True)
class RunProfile:
    """How a run of one collector is described to the person watching it.

    Attributes
    ----------
    title
        Banner heading, e.g. ``"Starting REST API Polling"``.
    starting_status
        Status line shown before the first update.
    activity
        First segment of every status update, e.g. ``"Polling 2 endpoints"``.
    startup_log
        Log line naming what is collected, for non-interactive runs.
    items_heading
        Banner label for the item list, e.g. ``"Endpoints"``.
    item_lines
        One banner line per endpoint or stream; Rich markup allowed, so escape
        names taken from the config with ``rich.markup.escape``.
    noun
        Plural word for ``collector.items_processed``, e.g. ``"requests"``.
    rate_label
        Unit for the average rate, e.g. ``"req/sec"``.
    extra_banner_lines
        Collector-specific banner lines shown after the output directory.
    """

    title: str
    starting_status: str
    activity: str
    startup_log: str
    items_heading: str
    item_lines: Sequence[str]
    noun: str
    rate_label: str
    extra_banner_lines: Sequence[str] = ()


async def run(
    collector: BaseCollector,
    profile: RunProfile,
    out_dir: pathlib.Path,
    console: Console | None,
) -> None:
    """Run *collector* until it finishes or a shutdown signal stops it.

    Pass a :class:`Console` when attached to a terminal for a banner, a live
    status spinner and an end summary; pass ``None`` under systemd, where status
    goes to systemd and the summary to the log.

    The first shutdown signal asks the collector to stop. A second one cancels
    the collection outright, and any later one gets the default signal handling
    (Ctrl+C raises KeyboardInterrupt, SIGTERM kills the process).

    The collector's health is checked every 10 s. If it is unhealthy, it is stopped and
    RuntimeError is raised, so the process fails and systemd can restart it.

    If ``collector.collect()`` raises, the watchdog is still stopped and the
    exception propagates to the caller. A forced shutdown raises RuntimeError.
    """
    systemd = SystemdManager()
    watchdog = AsyncWatchdog(systemd)

    start = time.monotonic()
    unhealthy = False
    collection_task = asyncio.create_task(collector.collect())
    with _shutdown_on_signals(collector.stop, force=collection_task.cancel):
        await watchdog.start()
        try:
            logger.info("%s", profile.startup_log)
            logger.info("Output directory: %s", out_dir)
            if console:
                console.print(_banner(profile, out_dir))

            status_ctx = console.status(profile.starting_status) if console else _SystemdStatus(systemd)
            next_health_check = start + _HEALTH_CHECK_INTERVAL
            with status_ctx as status:
                while not collection_task.done():
                    if time.monotonic() >= next_health_check:
                        next_health_check = time.monotonic() + _HEALTH_CHECK_INTERVAL
                        if not collector.stopping and not collector.health_check():
                            unhealthy = True
                            await _stop_within(collector, collection_task, _UNHEALTHY_STOP_TIMEOUT)
                            break
                    status.update(_status_line(profile, collector, time.monotonic() - start))
                    await asyncio.wait([collection_task], timeout=1)
        finally:
            await watchdog.stop()

    if unhealthy:
        if not collection_task.cancelled():
            collection_task.result()  # a failure while stopping says more than being unhealthy
        raise RuntimeError("Collection is unhealthy: no new data for too long, see the errors above")
    if collection_task.cancelled():
        raise RuntimeError("Collection was cancelled by a forced shutdown")
    collection_task.result()  # re-raise a collector failure; a failed run gets no summary

    if console:
        console.print(_end_summary(profile, collector, time.monotonic() - start))
    else:
        logger.info(
            "Collection complete: %d %s, %s written",
            collector.items_processed,
            profile.noun,
            format_bytes(collector.total_bytes_written),
        )


async def _stop_within(collector: BaseCollector, collection_task: asyncio.Task[None], timeout: float) -> None:
    """Stop the collector, cancelling the collection if that takes longer than *timeout* seconds."""
    logger.error("Collection is unhealthy, stopping")
    await collector.stop()
    await asyncio.wait([collection_task], timeout=timeout)
    if not collection_task.done():
        logger.error("Collection did not stop within %.0f s, cancelling it", timeout)
        collection_task.cancel()
        await asyncio.wait([collection_task])


class _SystemdStatus(AbstractContextManager["_SystemdStatus"]):
    """Stands in for ``rich.status.Status`` under systemd: updates become STATUS= notifications."""

    def __init__(self, notifier: SystemdManager) -> None:
        self._notifier = notifier

    def update(self, status: str) -> None:
        self._notifier.notify_status(status)

    def __exit__(self, *_: object) -> None:
        return None


@contextmanager
def _shutdown_on_signals(
    stop: Callable[[], Coroutine[Any, Any, Any]],
    force: Callable[[], Any],
) -> Generator[None]:
    """While active, SIGINT/SIGABRT/SIGTERM stop the run in steps instead of killing the process.

    The first signal schedules *stop*. The second calls *force* and gives the signals back
    their default handling, so a third one reaches the process even if *force* hangs.
    """
    loop = asyncio.get_running_loop()
    stopping: set[asyncio.Task[Any]] = set()  # keep a reference so the task is not garbage-collected
    signals_seen = 0

    def remove_handlers() -> None:
        for sig in _SHUTDOWN_SIGNALS:
            loop.remove_signal_handler(sig)

    def handle(sig: signal.Signals) -> None:
        nonlocal signals_seen
        signals_seen += 1
        if signals_seen == 1:
            logger.info("Received %s (%d) signal, shutting down gracefully", sig.name, sig.value)
            task = loop.create_task(stop())
            stopping.add(task)
            task.add_done_callback(stopping.discard)
        else:
            logger.warning("Received %s (%d) signal again, forcing shutdown", sig.name, sig.value)
            remove_handlers()
            force()

    for sig in _SHUTDOWN_SIGNALS:
        loop.add_signal_handler(sig, handle, sig)
    try:
        yield
    finally:
        remove_handlers()


def _status_line(profile: RunProfile, collector: BaseCollector, elapsed: float) -> str:
    return " | ".join(
        [
            profile.activity,
            format_elapsed_time(elapsed),
            f"{collector.items_processed:,} {profile.noun}",
            f"{format_bytes(collector.total_bytes_written)} written",
        ]
    )


def _banner(profile: RunProfile, out_dir: pathlib.Path) -> str:
    items = "\n".join(f"   • {line}" for line in profile.item_lines)
    extra = "".join(f"{line}\n" for line in profile.extra_banner_lines)
    return f"""
🚀 [bold cyan]{profile.title}[/bold cyan]
{_RULE}

📊 [bold]{profile.items_heading}:[/bold] {len(profile.item_lines)} items
{items}

📁 [bold]Output:[/bold] {escape(str(out_dir))}
   Config: [yellow]via JSON config file[/yellow]
{extra}
🕐 [bold]Started at:[/bold] {_now()}
"""


def _end_summary(profile: RunProfile, collector: BaseCollector, duration: float) -> str:
    rate = collector.items_processed / duration if duration > 0 else 0.0
    return f"""
🏁 [bold green]Collection Complete[/bold green]
{_RULE}

📊 [bold]Summary:[/bold]
   • {profile.noun.capitalize()} processed: {collector.items_processed:,}
   • Total data written: {format_bytes(collector.total_bytes_written)}
   • Duration: {format_elapsed_time(duration)}
   • Avg rate: {rate:.2f} {profile.rate_label}

🕐 [bold]Ended at:[/bold] {_now()}
"""


def _now() -> str:
    return datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")


def format_bytes(bytes_count: int) -> str:
    """Format a byte count for humans, e.g. ``"1.5 MB"``."""
    f_bytes = float(bytes_count)
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if f_bytes < 1024.0:
            return f"{f_bytes:.1f} {unit}"
        f_bytes /= 1024.0
    return f"{f_bytes:.1f} PB"


def format_elapsed_time(elapsed_seconds: float) -> str:
    """Format a duration for humans, e.g. ``"1d 2h 30m 45s"``."""
    if elapsed_seconds <= 0:
        return "0s"

    mins, secs = divmod(elapsed_seconds, 60)
    hours, mins = divmod(mins, 60)
    days, hours = divmod(hours, 24)

    time_str = ""
    if days > 0:
        time_str += f"{days:.0f}d "
    if hours > 0:
        time_str += f"{hours:.0f}h "
    if mins > 0:
        time_str += f"{mins:.0f}m "
    time_str += f"{secs:.0f}s"

    return time_str
