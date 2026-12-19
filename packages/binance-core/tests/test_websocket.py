import asyncio
from collections.abc import Callable
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest
from binance_core.websocket import BinanceWebsocketStreamer


class TestBinanceWebsocketStreamerUnit:
    def test_streamer_initialization(self, mock_session: MagicMock) -> None:
        """Test proper initialization of the streamer."""
        streams = ["btcusdt@aggTrade", "ethusdt@aggTrade"]
        streamer = BinanceWebsocketStreamer(session=mock_session, streams=streams)

        assert streamer.streams == streams
        assert streamer.ws_refresh_interval == 23 * 60 * 60
        assert not streamer._stop_event.is_set()

    def test_streamer_stop(self, mock_session: MagicMock) -> None:
        """Test the stop method sets the stop event."""
        streams = ["btcusdt@aggTrade"]
        streamer = BinanceWebsocketStreamer(session=mock_session, streams=streams)

        streamer.stop()
        assert streamer._stop_event.is_set()

    def test_get_time_since_last_update(self, mock_session: MagicMock) -> None:
        """Test tracking of message times."""
        streams = ["btcusdt@aggTrade"]
        streamer = BinanceWebsocketStreamer(session=mock_session, streams=streams)

        times = streamer.get_time_since_last_update()
        assert "btcusdt@aggTrade" in times
        assert times["btcusdt@aggTrade"] is None

    @pytest.mark.asyncio
    async def test_websocket_url_generation(self, mock_session: MagicMock) -> None:
        """Test that the combined stream URL is correctly constructed."""
        streams = ["btcusdt@aggTrade", "ethusdt@aggTrade"]
        streamer = BinanceWebsocketStreamer(session=mock_session, streams=streams)

        mock_ws = AsyncMock()
        mock_session.ws_connect.return_value = mock_ws

        # We need to mock the async iterator of the websocket
        mock_ws.__aiter__.return_value = []

        with patch.object(streamer, "_raw_queue", new=AsyncMock()):
            # We just want to check if the URL is correct
            task = asyncio.create_task(streamer._websocket_handler("test-task"))
            await asyncio.sleep(0.1)
            task.cancel()

            expected_url = f"{streamer.ws_base_url}/stream?streams=btcusdt@aggTrade/ethusdt@aggTrade"
            mock_session.ws_connect.assert_called_once_with(expected_url)

    @pytest.mark.asyncio
    async def test_ws_handler_restarts_on_connection_close(
        self, mock_session: MagicMock, mock_ws_response: AsyncMock
    ) -> None:
        """Mock the WebSocket iterator ending abruptly (server closes connection)."""
        streams = ["btcusdt@aggTrade"]
        # Set ws_refresh_interval high to avoid periodic reconnection during test
        streamer = BinanceWebsocketStreamer(session=mock_session, streams=streams, ws_refresh_interval=1000)

        # First connection ends immediately
        mock_ws_response.__aiter__.return_value = []

        # Start streamer in a task
        start_task = asyncio.create_task(streamer.start())

        try:
            # Give it a moment to start and detect the first connection closed
            await asyncio.sleep(0.2)

            # Verify ws_connect was called at least twice (initial + restart)
            assert mock_session.ws_connect.call_count >= 2
        finally:
            streamer.stop()
            await asyncio.wait_for(start_task, timeout=2.0)

    @pytest.mark.asyncio
    async def test_ws_handler_restarts_on_exception(self, mock_session: MagicMock, mock_ws_response: AsyncMock) -> None:
        """Mock ws.__aiter__ raising an exception."""
        streams = ["btcusdt@aggTrade"]
        # Set ws_refresh_interval high to avoid periodic reconnection during test
        streamer = BinanceWebsocketStreamer(session=mock_session, streams=streams, ws_refresh_interval=1000)

        # Mock exception on iteration
        mock_ws_response.__aiter__.side_effect = aiohttp.ClientError("Connection reset")

        start_task = asyncio.create_task(streamer.start())
        try:
            await asyncio.sleep(0.2)
            assert mock_session.ws_connect.call_count >= 2
        finally:
            streamer.stop()
            await asyncio.wait_for(start_task, timeout=2.0)

    @pytest.mark.asyncio
    async def test_no_message_loss_during_restart(
        self,
        mock_session: MagicMock,
        mock_ws_response: AsyncMock,
        message_factory: Callable[[str, dict[str, Any]], MagicMock],
    ) -> None:
        """Simulate messages arriving, connection closing, then restart."""
        streams = ["btcusdt@aggTrade"]
        # Set ws_refresh_interval high to avoid periodic reconnection during test
        streamer = BinanceWebsocketStreamer(session=mock_session, streams=streams, ws_refresh_interval=1000)

        msg1 = message_factory("btcusdt@aggTrade", {"id": 1})
        msg2 = message_factory("btcusdt@aggTrade", {"id": 2})

        # First connection yields one message then ends
        mock_ws_response.__aiter__.return_value = [msg1]

        start_task = asyncio.create_task(streamer.start())

        # Wait for msg1 to be processed
        try:
            received1 = await asyncio.wait_for(streamer.__anext__(), timeout=2.0)
            assert received1["data"]["id"] == 1

            # Now the first WS task should have finished and restarted
            # Update mock for second connection
            mock_ws_response.__aiter__.return_value = [msg2]

            # Wait for msg2 from the restarted connection
            received2 = await asyncio.wait_for(streamer.__anext__(), timeout=2.0)
            assert received2["data"]["id"] == 2
        finally:
            streamer.stop()
            await asyncio.wait_for(start_task, timeout=2.0)

    @pytest.mark.asyncio
    async def test_successful_reconnection_on_duplicate(
        self,
        mock_session: MagicMock,
        mock_ws_response: AsyncMock,
        message_factory: Callable[[str, dict[str, Any]], MagicMock],
    ) -> None:
        """Mock both connections receiving the same message."""
        streams = ["btcusdt@aggTrade"]
        # Short refresh interval to trigger reconnection quickly
        streamer = BinanceWebsocketStreamer(session=mock_session, streams=streams, ws_refresh_interval=0.5)

        msg = message_factory("btcusdt@aggTrade", {"id": 100})

        # Mock the websocket to yield the same message indefinitely
        # We need a custom async iterator to simulate live behavior
        class AsyncIter:
            def __init__(self, items: list[Any]) -> None:
                self.items = items

            def __aiter__(self) -> "AsyncIter":
                return self

            async def __anext__(self) -> Any:
                if not self.items:
                    await asyncio.sleep(0.5)
                    raise StopAsyncIteration
                return self.items.pop(0)

        # Initial connection
        mock_ws_response.__aiter__.side_effect = [
            AsyncIter([msg, msg]),  # First connection receives msg twice (one is duplicate)
            AsyncIter([msg, msg]),  # Second connection (warm-up) receives same msg
            AsyncIter([]),  # Third connection if needed
        ]

        start_task = asyncio.create_task(streamer.start())

        try:
            # Wait for reconnection to happen
            # Reconnection is triggered by ws_refresh_interval=0.5
            # We need to wait enough for the duplicate event to be set and handle_reconnection to complete
            for _ in range(10):
                if mock_session.ws_connect.call_count >= 2:
                    break
                await asyncio.sleep(0.2)

            assert mock_session.ws_connect.call_count >= 2
        finally:
            streamer.stop()
            # Don't use wait_for here as it might be patched globally if we're not careful
            # but here we only patched it in test_reconnection_timeout_cancels_new_task
            await asyncio.wait_for(start_task, timeout=2.0)

    @pytest.mark.asyncio
    async def test_reconnection_timeout_cancels_new_task(
        self, mock_session: MagicMock, mock_ws_response: AsyncMock
    ) -> None:
        """Mock new connection not receiving duplicates within timeout."""
        streams = ["btcusdt@aggTrade"]
        streamer = BinanceWebsocketStreamer(session=mock_session, streams=streams, ws_refresh_interval=0.5)

        # Mock _handle_reconnection timeout by never setting _duplicate_event
        # We can patch asyncio.wait_for to raise TimeoutError immediately for the reconnection
        with patch("asyncio.wait_for", side_effect=[asyncio.TimeoutError, asyncio.CancelledError, None, None, None]):
            start_task = asyncio.create_task(streamer.start())
            await asyncio.sleep(0.3)
            # Should have tried to reconnect and timed out
            streamer.stop()
            await start_task

    @pytest.mark.asyncio
    async def test_message_processor_restarts_on_failure(
        self, mock_session: MagicMock, mock_ws_response: AsyncMock
    ) -> None:
        """Mock _message_processor raising an exception."""
        streams = ["btcusdt@aggTrade"]
        streamer = BinanceWebsocketStreamer(session=mock_session, streams=streams)

        # Patch _message_processor to fail once
        original_processor = streamer._message_processor
        call_count = 0

        async def failing_processor(name: str) -> None:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise Exception("Processor failure")
            await original_processor(name)

        with patch.object(streamer, "_message_processor", side_effect=failing_processor):
            start_task = asyncio.create_task(streamer.start())
            try:
                await asyncio.sleep(0.2)
                assert call_count >= 2
            finally:
                streamer.stop()
                await asyncio.wait_for(start_task, timeout=2.0)

    @pytest.mark.asyncio
    async def test_duplicate_message_filtered(
        self,
        mock_session: MagicMock,
        mock_ws_response: AsyncMock,
        message_factory: Callable[[str, dict[str, Any]], MagicMock],
    ) -> None:
        """Send the same message twice. Verify only one reaches _iterator_queue."""
        streams = ["btcusdt@aggTrade"]
        streamer = BinanceWebsocketStreamer(session=mock_session, streams=streams)

        msg = message_factory("btcusdt@aggTrade", {"id": 1})

        mock_ws_response.__aiter__.return_value = [msg, msg]

        start_task = asyncio.create_task(streamer.start())

        try:
            # Should only get one message
            received = await asyncio.wait_for(streamer.__anext__(), timeout=2.0)
            assert received["data"]["id"] == 1

            # Second message should be filtered, so __anext__ should block if we try again
            # or we can check the queue size
            await asyncio.sleep(0.1)
            assert streamer._iterator_queue.empty()
        finally:
            streamer.stop()
            await asyncio.wait_for(start_task, timeout=2.0)
