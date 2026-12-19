import asyncio
import pathlib
import shutil
import tempfile
from collections.abc import Generator
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest
from binance_collector.collector.rest import RestCollector
from binance_collector.collector.stream import StreamCollector
from binance_collector.config import RestEndpointConfig, StreamConfig


class TestRestCollector:
    @pytest.fixture
    def temp_dir(self) -> Generator[str]:
        tmp = tempfile.mkdtemp()
        yield tmp
        shutil.rmtree(tmp)

    async def test_rest_collector_initialization(self, temp_dir: str) -> None:
        endpoints = [RestEndpointConfig(name="ticker", path="ticker/price", polling_interval=1)]
        collector = RestCollector(endpoints=endpoints, out_dir=pathlib.Path(temp_dir), base_url="https://test.api.com")

        assert len(collector.endpoints) == 1
        assert collector.out_dir == pathlib.Path(temp_dir)
        assert collector.base_url == "https://test.api.com"
        assert "ticker/price" in collector.file_handlers

    async def test_poll_endpoint_url(self, temp_dir: str) -> None:
        endpoints = [RestEndpointConfig(name="ticker", path="ticker/price", polling_interval=1)]
        collector = RestCollector(endpoints=endpoints, out_dir=pathlib.Path(temp_dir), base_url="https://test.api.com")

        assert collector.base_url == "https://test.api.com"

        mock_response = AsyncMock()
        mock_response.status = 200
        mock_response.json.return_value = {"price": "100"}

        mock_session = MagicMock(spec=aiohttp.ClientSession)
        mock_session.get.return_value.__aenter__.return_value = mock_response

        with patch.object(RestCollector, "session", new=mock_session):
            await collector._poll_endpoint(collector.endpoints[0])
            mock_session.get.assert_called_once_with("https://test.api.com/ticker/price")

    async def test_poll_endpoint_success(self, temp_dir: str) -> None:
        endpoints = [RestEndpointConfig(name="ticker", path="ticker/price", polling_interval=1)]
        collector = RestCollector(endpoints=endpoints, out_dir=pathlib.Path(temp_dir))

        mock_response = AsyncMock()
        mock_response.status = 200
        mock_response.json.return_value = {
            "symbol": "BTCUSDT",
            "price": "50000",
        }

        mock_session = MagicMock(spec=aiohttp.ClientSession)
        mock_session.get.return_value.__aenter__.return_value = mock_response

        with patch.object(RestCollector, "session", new=mock_session):
            result = await collector._poll_endpoint(collector.endpoints[0])
            assert result == {"symbol": "BTCUSDT", "price": "50000"}


class TestStreamCollector:
    @pytest.fixture
    def temp_dir(self) -> Generator[str]:
        tmp = tempfile.mkdtemp()
        yield tmp
        shutil.rmtree(tmp)

    async def test_stream_collector_initialization(self, temp_dir: str) -> None:
        streams = [StreamConfig(name="btc", stream="btcusdt@aggTrade")]
        collector = StreamCollector(
            streams=streams,
            refresh_interval=3600,
            out_dir=temp_dir,
            base_url="wss://test.stream.com",
        )

        assert len(collector.streams) == 1
        assert collector.out_dir == pathlib.Path(temp_dir)
        assert collector.base_url == "wss://test.stream.com"
        assert "btcusdt@aggTrade" in collector.file_handlers

    async def test_stream_collector_stop(self, temp_dir: str) -> None:
        streams = [StreamConfig(name="btc", stream="btcusdt@aggTrade")]
        collector = StreamCollector(streams=streams, refresh_interval=3600, out_dir=temp_dir)

        # Initialize streamer and session
        _ = collector.session
        _ = collector.streamer

        await collector.stop()
        assert collector._stop_event.is_set()
        assert collector._streamer is not None
        assert collector._streamer._stop_event.is_set()
        # Session stays open — cleanup happens in collect()'s finally block, not in stop()
        assert collector._session is not None
        assert not collector._session.closed


class TestRestCollectorFailure:
    async def test_failing_endpoint_raises_and_cancels_the_others(self, tmp_path: pathlib.Path) -> None:
        endpoints = [
            RestEndpointConfig(name="fast", path="fast", polling_interval=0.01),
            RestEndpointConfig(name="slow", path="slow", polling_interval=3600),
        ]
        collector = RestCollector(endpoints=endpoints, out_dir=tmp_path)
        collector.file_handlers["fast"].write = MagicMock(side_effect=OSError("disk full"))

        with (
            patch.object(collector, "_poll_endpoint", AsyncMock(return_value={"ok": True})),
            patch.object(collector, "_close_handlers", wraps=collector._close_handlers) as close_handlers,
            pytest.raises(OSError, match="disk full"),
        ):
            await asyncio.wait_for(collector.collect(), timeout=5)

        close_handlers.assert_called_once()

    async def test_stop_ends_collect_without_error(self, tmp_path: pathlib.Path) -> None:
        endpoints = [RestEndpointConfig(name="ticker", path="ticker", polling_interval=3600)]
        collector = RestCollector(endpoints=endpoints, out_dir=tmp_path)

        with patch.object(collector, "_poll_endpoint", AsyncMock(return_value=None)):
            collecting = asyncio.create_task(collector.collect())
            await asyncio.sleep(0.05)
            await collector.stop()
            await asyncio.wait_for(collecting, timeout=5)


class _FailingStreamer:
    """Connects, then loses the connection for good on the first read."""

    async def __aenter__(self) -> "_FailingStreamer":
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    def __aiter__(self) -> "_FailingStreamer":
        return self

    async def __anext__(self) -> dict[str, object]:
        raise ConnectionError("websocket gone")

    def stop(self) -> None:
        return None


class TestStreamCollectorFailure:
    async def test_streamer_failure_is_raised(self, tmp_path: pathlib.Path) -> None:
        streams = [StreamConfig(name="btc", stream="btcusdt@aggTrade")]
        collector = StreamCollector(streams=streams, out_dir=tmp_path)

        with (
            patch.object(StreamCollector, "streamer", new=_FailingStreamer()),
            pytest.raises(ConnectionError, match="websocket gone"),
        ):
            await collector.collect()
