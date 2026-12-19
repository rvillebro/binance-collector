"""Logging for the ``binance_collector`` package: Rich on a terminal, plain text otherwise."""

import logging
import sys

from rich.console import Console
from rich.logging import RichHandler

__all__ = ["setup_logging"]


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
