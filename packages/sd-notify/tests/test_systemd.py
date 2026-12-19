from collections.abc import Callable
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sd_notify import AsyncWatchdog, SystemdManager


class TestSystemdManager:
    @pytest.fixture
    def systemd(self) -> SystemdManager:
        return SystemdManager()

    def test_enabled_without_socket(self, systemd: SystemdManager) -> None:
        assert not systemd.enabled()

    def test_enabled_with_socket(self) -> None:
        systemd = SystemdManager(addr="/run/systemd/notify")
        assert systemd.enabled()

    def test_notify_methods_no_op_without_addr(self, systemd: SystemdManager) -> None:
        # Should not raise even when no socket is configured
        systemd.notify_ready()
        systemd.notify_status("running")
        systemd.notify_watchdog()
        systemd.notify_watchdog_trigger()

    def test_notify_sends_correct_messages(self) -> None:
        mock_sock = MagicMock()
        systemd = SystemdManager(sock=mock_sock, addr="/run/systemd/notify")

        systemd.notify_ready()
        mock_sock.sendto.assert_called_with(b"READY=1\n", "/run/systemd/notify")

        systemd.notify_status("hello")
        mock_sock.sendto.assert_called_with(b"STATUS=hello\n", "/run/systemd/notify")

        systemd.notify_watchdog()
        mock_sock.sendto.assert_called_with(b"WATCHDOG=1\n", "/run/systemd/notify")

        systemd.notify_watchdog_trigger()
        mock_sock.sendto.assert_called_with(b"WATCHDOG=trigger\n", "/run/systemd/notify")


class TestAsyncWatchdog:
    @pytest.fixture
    def notifier(self) -> SystemdManager:
        return SystemdManager()

    @pytest.fixture
    def health_check(self) -> Callable[[], bool]:
        return lambda: True

    @pytest.mark.asyncio
    async def test_start_no_env(self, notifier: SystemdManager, health_check: Callable[[], bool]) -> None:
        watchdog = AsyncWatchdog(notifier, health_check)
        with patch("os.getenv", return_value=None):
            await watchdog.start()
        assert watchdog._task is None

    @pytest.mark.asyncio
    async def test_start_invalid_env(self, notifier: SystemdManager, health_check: Callable[[], bool]) -> None:
        watchdog = AsyncWatchdog(notifier, health_check)
        with patch("os.getenv", return_value="not_a_number"):
            await watchdog.start()
        assert watchdog._task is None

    @pytest.mark.asyncio
    async def test_start_creates_task(self, notifier: SystemdManager, health_check: Callable[[], bool]) -> None:
        watchdog = AsyncWatchdog(notifier, health_check)
        with (
            patch("os.getenv", return_value="10000000"),
            patch.object(watchdog, "_run", return_value=AsyncMock()),
        ):
            await watchdog.start()
            assert watchdog._task is not None
            assert not watchdog._task.done()
            watchdog._task.cancel()

    @pytest.mark.asyncio
    async def test_stop_cancels_task(self, notifier: SystemdManager, health_check: Callable[[], bool]) -> None:
        watchdog = AsyncWatchdog(notifier, health_check)
        with (
            patch("os.getenv", return_value="10000000"),
            patch.object(watchdog, "_run", return_value=AsyncMock()),
        ):
            await watchdog.start()
            assert watchdog._task is not None

            await watchdog.stop()
            assert watchdog._task is None
            assert watchdog._stop_event.is_set()

    @pytest.mark.asyncio
    async def test_stop_idempotent(self, notifier: SystemdManager, health_check: Callable[[], bool]) -> None:
        watchdog = AsyncWatchdog(notifier, health_check)
        await watchdog.stop()
        await watchdog.stop()
        assert watchdog._stop_event.is_set()

    @pytest.mark.asyncio
    async def test_start_sends_ready(self, health_check: Callable[[], bool]) -> None:
        mock_sock = MagicMock()
        notifier = SystemdManager(sock=mock_sock, addr="/run/systemd/notify")
        watchdog = AsyncWatchdog(notifier, health_check)
        with (
            patch("os.getenv", return_value="10000000"),
            patch.object(watchdog, "_run", return_value=AsyncMock()),
        ):
            await watchdog.start()
            mock_sock.sendto.assert_any_call(b"READY=1\n", "/run/systemd/notify")
            assert watchdog._task is not None
            watchdog._task.cancel()
