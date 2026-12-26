import asyncio
import dataclasses
import io
import logging
import os
import pathlib
import signal
import socket
import tempfile
from collections.abc import Iterator

import pytest
from binance_collector import runner
from binance_collector.collector.base import BaseCollector
from binance_collector.runner import RunProfile, format_bytes, format_elapsed_time, run
from rich.console import Console
from rich.markup import escape

PROFILE = RunProfile(
    title="Starting Fake Collection",
    starting_status="Starting fake collection...",
    activity="Faking 2 things",
    startup_log="Collecting 2 things: a, b",
    items_heading="Things",
    item_lines=["[cyan]a[/cyan]", "[cyan]b[/cyan]"],
    noun="widgets",
    rate_label="w/sec",
    extra_banner_lines=["Extra line"],
)


class FakeCollector(BaseCollector):
    """Writes nothing; processes *items* then either returns or waits to be stopped."""

    def __init__(
        self,
        out_dir: pathlib.Path,
        *,
        items: int = 3,
        until_stopped: bool = False,
        fail_with: Exception | None = None,
    ) -> None:
        super().__init__(out_dir=out_dir)
        self._items = items
        self._until_stopped = until_stopped
        self._fail_with = fail_with
        self.collect_started = asyncio.Event()
        self.stop_calls = 0

    def health_check(self) -> bool:
        return True

    async def collect(self) -> None:
        self.collect_started.set()
        self.items_processed = self._items
        if self._until_stopped:
            await self._stop_event.wait()
        if self._fail_with is not None:
            raise self._fail_with

    async def stop(self) -> None:
        self.stop_calls += 1
        self._stop_event.set()


@pytest.fixture
def notify_socket(monkeypatch: pytest.MonkeyPatch) -> Iterator[socket.socket]:
    """A real sd_notify socket: the runner talks to it as it would to systemd."""
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "notify.sock")
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        sock.bind(path)
        sock.setblocking(False)
        monkeypatch.setenv("NOTIFY_SOCKET", path)
        monkeypatch.setenv("WATCHDOG_USEC", "60000000")
        yield sock
        sock.close()


def _received(sock: socket.socket) -> list[str]:
    messages = []
    while True:
        try:
            messages.append(sock.recv(4096).decode().strip())
        except BlockingIOError:
            return messages


def _recording_console() -> Console:
    return Console(file=io.StringIO(), width=200, color_system=None, force_terminal=False)


async def test_run_returns_when_collect_finishes(tmp_path: pathlib.Path) -> None:
    collector = FakeCollector(tmp_path)

    await asyncio.wait_for(run(collector, PROFILE, tmp_path, console=None), timeout=5)

    assert collector.collect_started.is_set()
    assert collector.stop_calls == 0


async def test_shutdown_signal_stops_the_collector(tmp_path: pathlib.Path) -> None:
    collector = FakeCollector(tmp_path, until_stopped=True)
    running = asyncio.create_task(run(collector, PROFILE, tmp_path, console=None))
    await asyncio.wait_for(collector.collect_started.wait(), timeout=5)

    signal.raise_signal(signal.SIGTERM)
    await asyncio.wait_for(running, timeout=5)

    assert collector.stop_calls == 1


async def test_signal_handlers_are_removed_after_the_run(tmp_path: pathlib.Path) -> None:
    await run(FakeCollector(tmp_path), PROFILE, tmp_path, console=None)

    assert asyncio.get_running_loop().remove_signal_handler(signal.SIGTERM) is False


async def test_systemd_hears_ready_status_and_watchdog(tmp_path: pathlib.Path, notify_socket: socket.socket) -> None:
    await run(FakeCollector(tmp_path, items=1234), PROFILE, tmp_path, console=None)

    messages = _received(notify_socket)
    assert "READY=1" in messages
    assert "WATCHDOG=1" in messages
    statuses = [m for m in messages if m.startswith("STATUS=")]
    assert statuses
    assert statuses[-1].startswith("STATUS=Faking 2 things | ")
    assert " widgets | " in statuses[-1]
    assert statuses[-1].endswith(" written")


async def test_watchdog_is_stopped_when_the_run_ends(tmp_path: pathlib.Path, notify_socket: socket.socket) -> None:
    await run(FakeCollector(tmp_path), PROFILE, tmp_path, console=None)

    others = asyncio.all_tasks() - {asyncio.current_task()}
    assert not others


async def test_console_shows_banner_and_summary_from_profile(tmp_path: pathlib.Path) -> None:
    console = _recording_console()

    await run(FakeCollector(tmp_path, items=1234), PROFILE, tmp_path, console=console)

    assert isinstance(console.file, io.StringIO)
    out = console.file.getvalue()
    assert "🚀 Starting Fake Collection" in out
    assert "📊 Things: 2 items\n   • a\n   • b\n" in out
    assert f"📁 Output: {tmp_path}\n   Config: via JSON config file\nExtra line\n\n🕐 Started at:" in out
    assert "🏁 Collection Complete" in out
    assert "• Widgets processed: 1,234" in out
    assert " w/sec" in out


async def test_without_console_the_summary_is_logged(tmp_path: pathlib.Path, caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.INFO, logger="binance_collector"):
        await run(FakeCollector(tmp_path, items=7), PROFILE, tmp_path, console=None)

    assert "Collecting 2 things: a, b" in caplog.messages
    assert f"Output directory: {tmp_path}" in caplog.messages
    assert "Collection complete: 7 widgets, 0.0 B written" in caplog.messages


async def test_a_failed_collector_fails_the_run(tmp_path: pathlib.Path, notify_socket: socket.socket) -> None:
    console = _recording_console()

    with pytest.raises(RuntimeError, match="boom"):
        await run(FakeCollector(tmp_path, fail_with=RuntimeError("boom")), PROFILE, tmp_path, console=console)

    assert isinstance(console.file, io.StringIO)
    assert "Collection Complete" not in console.file.getvalue()
    assert not asyncio.all_tasks() - {asyncio.current_task()}, "watchdog left running"
    assert asyncio.get_running_loop().remove_signal_handler(signal.SIGTERM) is False


@pytest.mark.parametrize(
    ("count", "expected"),
    [(0, "0.0 B"), (1023, "1023.0 B"), (1536, "1.5 KB"), (5 * 1024**3, "5.0 GB")],
)
def test_format_bytes(count: int, expected: str) -> None:
    assert format_bytes(count) == expected


@pytest.mark.parametrize(
    ("seconds", "expected"),
    [(0, "0s"), (45, "45s"), (3 * 3600 + 5, "3h 5s"), (86400 + 2 * 3600 + 30 * 60 + 45, "1d 2h 30m 45s")],
)
def test_format_elapsed_time(seconds: float, expected: str) -> None:
    assert format_elapsed_time(seconds) == expected


class StubbornCollector(FakeCollector):
    """Hears stop() but never finishes on its own, like a collector stuck in shutdown."""

    def __init__(self, out_dir: pathlib.Path) -> None:
        super().__init__(out_dir)
        self.cancelled = False

    async def collect(self) -> None:
        self.collect_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancelled = True
            raise


async def test_second_signal_forces_shutdown(tmp_path: pathlib.Path) -> None:
    collector = StubbornCollector(tmp_path)
    running = asyncio.create_task(run(collector, PROFILE, tmp_path, console=None))
    await asyncio.wait_for(collector.collect_started.wait(), timeout=5)

    signal.raise_signal(signal.SIGTERM)
    await asyncio.sleep(0.05)
    assert not running.done()  # the first signal only asks the collector to stop
    assert collector.stop_calls == 1

    signal.raise_signal(signal.SIGTERM)
    with pytest.raises(RuntimeError, match="forced shutdown"):
        await asyncio.wait_for(running, timeout=5)
    assert collector.cancelled


async def test_names_with_markup_are_shown_literally(tmp_path: pathlib.Path) -> None:
    console = _recording_console()
    profile = dataclasses.replace(PROFILE, item_lines=["[cyan]" + escape("depth[/v3]") + "[/cyan]"])

    await run(FakeCollector(tmp_path / "out[/x]"), profile, tmp_path / "out[/x]", console=console)

    assert isinstance(console.file, io.StringIO)
    output = console.file.getvalue()
    assert "depth[/v3]" in output
    assert "out[/x]" in output


class StaleCollector(FakeCollector):
    """Runs until stopped, but reports itself unhealthy."""

    def __init__(self, out_dir: pathlib.Path) -> None:
        super().__init__(out_dir, until_stopped=True)
        self.health_checks = 0

    def health_check(self) -> bool:
        self.health_checks += 1
        return False


class TestHealth:
    @pytest.fixture(autouse=True)
    def _check_often(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(runner, "_HEALTH_CHECK_INTERVAL", 0.0)

    async def test_an_unhealthy_collector_is_stopped_and_fails_the_run(self, tmp_path: pathlib.Path) -> None:
        collector = StaleCollector(tmp_path)
        with pytest.raises(RuntimeError, match="unhealthy"):
            await asyncio.wait_for(run(collector, PROFILE, tmp_path, console=None), timeout=5)
        assert collector.stop_calls == 1

    async def test_one_that_does_not_stop_is_cancelled(
        self, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(runner, "_UNHEALTHY_STOP_TIMEOUT", 0.05)
        collector = StubbornCollector(tmp_path)
        monkeypatch.setattr(collector, "health_check", lambda: False)
        with pytest.raises(RuntimeError, match="unhealthy"):
            await asyncio.wait_for(run(collector, PROFILE, tmp_path, console=None), timeout=5)
        assert collector.cancelled

    async def test_a_stopping_collector_is_not_checked(self, tmp_path: pathlib.Path) -> None:
        collector = StaleCollector(tmp_path)
        await collector.stop()
        await asyncio.wait_for(run(collector, PROFILE, tmp_path, console=None), timeout=5)
        assert collector.health_checks == 0
