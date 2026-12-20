import io
import logging
from collections.abc import Iterator

import pytest
from binance_collector.logging_setup import setup_logging
from rich.console import Console

LOGGER_NAMES = ("binance_collector", "binance_core", "sd_notify")


@pytest.fixture(autouse=True)
def restore_loggers() -> Iterator[None]:
    saved = {name: (logging.getLogger(name).handlers[:], logging.getLogger(name).level) for name in LOGGER_NAMES}
    yield
    for name, (handlers, level) in saved.items():
        logger = logging.getLogger(name)
        logger.handlers[:] = handlers
        logger.setLevel(level)


def _console() -> Console:
    return Console(file=io.StringIO(), width=200, color_system=None, force_terminal=False)


def test_library_loggers_get_the_handler() -> None:
    console = _console()
    setup_logging(console)

    logging.getLogger("binance_core.websocket").info("periodic reconnection")
    logging.getLogger("sd_notify.systemd").info("watchdog started")

    assert isinstance(console.file, io.StringIO)
    output = console.file.getvalue()
    assert "periodic reconnection" in output
    assert "watchdog started" in output


def test_calling_setup_twice_does_not_duplicate_lines() -> None:
    console = _console()
    setup_logging(console)
    setup_logging(console)

    logging.getLogger("binance_collector.test").info("only once")

    assert isinstance(console.file, io.StringIO)
    assert console.file.getvalue().count("only once") == 1


def test_markup_in_messages_is_shown_literally() -> None:
    console = _console()
    setup_logging(console)
    logger = logging.getLogger("binance_collector.test")

    logger.info("endpoint %s", "depth[/v3]")
    try:
        raise ValueError("boom")
    except ValueError:
        logger.exception("stream %s failed", "btc[/x]")

    assert isinstance(console.file, io.StringIO)
    output = console.file.getvalue()
    assert "endpoint depth[/v3]" in output
    assert "stream btc[/x] failed" in output
