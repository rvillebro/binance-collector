"""Logging for the collector and its libraries: Rich on a terminal, plain text otherwise."""

import logging
import sys

from rich.console import Console
from rich.logging import RichHandler
from rich.markup import escape

__all__ = ["setup_logging"]

# Loggers that get our handler: the app itself and the workspace libraries it runs on.
_LOGGER_NAMES = ("binance_collector", "binance_core", "sd_notify")
_HANDLER_NAME = "binance_collector"


class _RichFormatter(logging.Formatter):
    """Custom formatter that adds level colors for Rich console output."""

    LEVEL_COLORS = {
        "DEBUG": "blue",
        "INFO": "green",
        "WARNING": "yellow",
        "ERROR": "red",
        "CRITICAL": "bold red",
    }

    def formatMessage(self, record: logging.LogRecord) -> str:  # noqa: N802 (logging API name)
        # Escape the message so text such as "[/x]" in a name or payload is shown, not parsed
        # as markup. RichHandler calls formatMessage directly for records with a traceback,
        # so this is the one place that covers both paths. Work on a copy: other handlers
        # see the same record.
        record = logging.makeLogRecord(record.__dict__)
        record.message = escape(record.message)
        record.levelname_color = self.LEVEL_COLORS.get(record.levelname, "white")
        return super().formatMessage(record)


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

    Covers the ``binance_collector``, ``binance_core`` and ``sd_notify`` loggers.
    Calling it again replaces the handler it added before instead of adding another.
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
    handler.set_name(_HANDLER_NAME)
    for name in _LOGGER_NAMES:
        package_logger = logging.getLogger(name)
        package_logger.setLevel(logging.DEBUG)
        for old in [h for h in package_logger.handlers if h.get_name() == _HANDLER_NAME]:
            package_logger.removeHandler(old)
        package_logger.addHandler(handler)
