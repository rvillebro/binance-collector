import asyncio
from unittest.mock import AsyncMock, MagicMock, call, patch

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

    async def test_start_no_env(self, notifier: SystemdManager) -> None:
        watchdog = AsyncWatchdog(notifier)
        with patch("os.getenv", return_value=None):
            await watchdog.start()
        assert watchdog._task is None

    async def test_start_invalid_env(self, notifier: SystemdManager) -> None:
        watchdog = AsyncWatchdog(notifier)
        with patch("os.getenv", return_value="not_a_number"):
            await watchdog.start()
        assert watchdog._task is None

    async def test_start_creates_task(self, notifier: SystemdManager) -> None:
        watchdog = AsyncWatchdog(notifier)
        with (
            patch("os.getenv", return_value="10000000"),
            patch.object(watchdog, "_run", return_value=AsyncMock()),
        ):
            await watchdog.start()
            assert watchdog._task is not None
            assert not watchdog._task.done()
            watchdog._task.cancel()

    async def test_stop_cancels_task(self, notifier: SystemdManager) -> None:
        watchdog = AsyncWatchdog(notifier)
        with (
            patch("os.getenv", return_value="10000000"),
            patch.object(watchdog, "_run", return_value=AsyncMock()),
        ):
            await watchdog.start()
            assert watchdog._task is not None

            await watchdog.stop()
            assert watchdog._task is None
            assert watchdog._stop_event.is_set()

    async def test_stop_idempotent(self, notifier: SystemdManager) -> None:
        watchdog = AsyncWatchdog(notifier)
        await watchdog.stop()
        await watchdog.stop()
        assert watchdog._stop_event.is_set()

    async def test_start_sends_ready(self) -> None:
        mock_sock = MagicMock()
        notifier = SystemdManager(sock=mock_sock, addr="/run/systemd/notify")
        watchdog = AsyncWatchdog(notifier)
        with (
            patch("os.getenv", return_value="10000000"),
            patch.object(watchdog, "_run", return_value=AsyncMock()),
        ):
            await watchdog.start()
            mock_sock.sendto.assert_any_call(b"READY=1\n", "/run/systemd/notify")
            assert watchdog._task is not None
            watchdog._task.cancel()

    async def test_pings_until_stopped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("WATCHDOG_USEC", "2000000")
        mock_sock = MagicMock()
        watchdog = AsyncWatchdog(SystemdManager(sock=mock_sock, addr="/run/systemd/notify"))
        await watchdog.start()
        await asyncio.sleep(1.1)
        await watchdog.stop()
        assert mock_sock.sendto.call_args_list[1:] == [call(b"WATCHDOG=1\n", "/run/systemd/notify")] * 2
