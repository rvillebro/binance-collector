"""Utility functions for the binance_collector package."""

import asyncio
import logging
import signal
import sys
import time
from collections.abc import Awaitable, Callable, Coroutine
from datetime import datetime
from typing import Any

from rich.console import Console
from rich.logging import RichHandler
from sd_notify import SystemdManager

logger = logging.getLogger(__name__)

_STATUS_LOG_INTERVAL = 60  # seconds between periodic journald log lines


class SystemdStatus:
    """Drop-in for ``rich.status.Status`` when running under systemd (non-TTY).

    Thin wrapper around :class:`SystemdManager` that forwards status updates to
    systemd's STATUS notifications.
    """

    def __init__(self, notifier: SystemdManager) -> None:
        self._notifier = notifier

    def update(self, msg: str) -> None:
        self._notifier.notify_status(msg)

    def __enter__(self) -> "SystemdStatus":
        return self

    def __exit__(self, *_: object) -> None:
        pass


class _RichFormatter(logging.Formatter):
    """Custom formatter that adds level colors for Rich console output."""

    LEVEL_COLORS = {
        "DEBUG": "blue",
        "INFO": "green",
        "WARNING": "yellow",
        "ERROR": "red",
        "CRITICAL": "bold red",
    }

    def format(self, record: logging.LogRecord) -> str:
        record.levelname_color = self.LEVEL_COLORS.get(record.levelname, "white")
        return super().format(record)


_rich_formatter = _RichFormatter(
    fmt=r"[dim]%(asctime)s[/] [%(levelname_color)s]%(levelname)s[/] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

_plain_formatter = logging.Formatter(
    fmt="%(asctime)s %(levelname)s %(name)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)


def format_bytes(bytes_count: int) -> str:
    """Format bytes in human-readable format."""
    f_bytes = float(bytes_count)
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if f_bytes < 1024.0:
            return f"{f_bytes:.1f} {unit}"
        f_bytes /= 1024.0
    return f"{f_bytes:.1f} PB"


def format_elapsed_time(elapsed_seconds: float) -> str:
    """Format elapsed time in human-readable format (e.g., '1d 2h 30m 45s')."""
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


async def wait_with_timeout(fut: Awaitable[Any], timeout: float) -> bool:
    """
    Helper function for waiting on a future or coroutine with a timeout.
    Returns True if the future completed within the timeout, False if it timed out.
    """
    try:
        await asyncio.wait_for(fut, timeout=timeout)
        return True
    except TimeoutError:
        pass
    return False


def setup_logging(console: Console | None) -> None:
    """Configure logging for CLI applications.

    Pass a :class:`Console` instance when running interactively (TTY) to get
    Rich-formatted output, or ``None`` for plain-text logging to stderr (e.g.
    under systemd).
    """

    if console is not None:
        handler: logging.Handler = RichHandler(
            console=console,
            markup=True,
            rich_tracebacks=True,
            show_time=False,
            show_level=False,
            show_path=False,
        )
        handler.setFormatter(_rich_formatter)
    else:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(_plain_formatter)

    handler.setLevel(logging.DEBUG)
    root_logger = logging.getLogger("binance_collector")
    root_logger.setLevel(logging.DEBUG)
    root_logger.addHandler(handler)


def datetime_now(fmt: str = "%Y-%m-%d %H:%M:%S %Z") -> str:
    """Get current datetime as a formatted string with timezone info."""
    now = datetime.now().astimezone()
    return now.strftime(fmt)


def register_signal_handlers(
    stop_func: Callable[[], Coroutine[Any, Any, Any]],
) -> None:
    """Register common signal handlers for graceful shutdown."""

    def signal_handler(sig: signal.Signals) -> None:
        logger.info("Received %s (%d) signal, shutting down gracefully", sig.name, sig.value)
        asyncio.create_task(stop_func())

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGABRT, signal.SIGTERM):
        loop.add_signal_handler(sig, signal_handler, sig)


def print_end_message(
    console: Console,
    start_time_monotonic: float,
    items_processed_count: int,
    total_bytes_written: int,
    items_label: str = "Items",
    rate_label: str = "req/sec",
) -> None:
    """Print a Rich shutdown summary. Only call this when a console is available."""
    duration_seconds = time.monotonic() - start_time_monotonic
    duration_str = format_elapsed_time(duration_seconds)
    avg_rate = items_processed_count / duration_seconds if duration_seconds > 0 else 0.0
    bytes_written_str = format_bytes(total_bytes_written)

    console.print(f"""
🏁 [bold green]Collection Complete[/bold green]
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

📊 [bold]Summary:[/bold]
   • {items_label} processed: {items_processed_count:,}
   • Total data written: {bytes_written_str}
   • Duration: {duration_str}
   • Avg rate: {avg_rate:.2f} {rate_label}

🕐 [bold]Ended at:[/bold] {datetime_now()}
""")
