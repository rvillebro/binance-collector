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

    @pytest.mark.asyncio
    async def test_rest_collector_initialization(self, temp_dir: str) -> None:
        endpoints = [RestEndpointConfig(name="ticker", path="ticker/price", polling_interval=1)]
        collector = RestCollector(endpoints=endpoints, out_dir=pathlib.Path(temp_dir), base_url="https://test.api.com")

        assert len(collector.endpoints) == 1
        assert collector.out_dir == pathlib.Path(temp_dir)
        assert collector.base_url == "https://test.api.com"
        assert "ticker/price" in collector.file_handlers

    @pytest.mark.asyncio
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

    @pytest.mark.asyncio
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

    @pytest.mark.asyncio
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

    @pytest.mark.asyncio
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
