import asyncio
import gzip
import json
import pathlib
import shutil
import tempfile
import time
from collections.abc import Generator
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest
from binance_collector.collector.rest import DEFAULT_RETRY_AFTER, MAX_RETRY_AFTER, RestCollector, parse_retry_after
from binance_collector.collector.stream import StreamCollector
from binance_collector.config import RestCollectorConfig, RestEndpointConfig, StreamCollectorConfig, StreamConfig
from pydantic import ValidationError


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
        assert "ticker" in collector.file_handlers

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


class _EndingStreamer(_FailingStreamer):
    """Ends iteration quietly, as BinanceWebsocketStreamer does when its main loop dies."""

    async def __anext__(self) -> dict[str, object]:
        raise StopAsyncIteration


class TestStreamCollectorUnexpectedEnd:
    async def test_stream_ending_without_stop_is_a_failure(self, tmp_path: pathlib.Path) -> None:
        streams = [StreamConfig(name="btc", stream="btcusdt@aggTrade")]
        collector = StreamCollector(streams=streams, out_dir=tmp_path)

        with (
            patch.object(StreamCollector, "streamer", new=_EndingStreamer()),
            pytest.raises(RuntimeError, match="without a stop request"),
        ):
            await collector.collect()

    async def test_stream_ending_after_stop_is_clean(self, tmp_path: pathlib.Path) -> None:
        streams = [StreamConfig(name="btc", stream="btcusdt@aggTrade")]
        collector = StreamCollector(streams=streams, out_dir=tmp_path)

        with patch.object(StreamCollector, "streamer", new=_EndingStreamer()):
            await collector.stop()
            await collector.collect()


def _mock_session(*responses: AsyncMock) -> MagicMock:
    session = MagicMock(spec=aiohttp.ClientSession)
    session.get.return_value.__aenter__.side_effect = list(responses)
    return session


def _response(status: int, json: object = None, headers: dict[str, str] | None = None) -> AsyncMock:
    response = AsyncMock()
    response.status = status
    response.reason = "reason"
    response.headers = headers or {}
    if isinstance(json, Exception):
        response.json.side_effect = json
    else:
        response.json.return_value = json
    return response


class TestRestPolling:
    async def test_empty_list_response_is_returned_and_written(self, tmp_path: pathlib.Path) -> None:
        endpoints = [RestEndpointConfig(name="trades", path="aggTrades", polling_interval=3600)]
        collector = RestCollector(endpoints=endpoints, out_dir=tmp_path)

        with patch.object(RestCollector, "session", new=_mock_session(_response(200, []))):
            assert await collector._poll_endpoint(endpoints[0]) == []

        with patch.object(collector, "_poll_endpoint", AsyncMock(return_value=[])):
            collecting = asyncio.create_task(collector.collect())
            await asyncio.sleep(0.05)
            await collector.stop()
            await asyncio.wait_for(collecting, timeout=5)

        assert collector.items_processed == 1

    async def test_invalid_json_body_is_retried(self, tmp_path: pathlib.Path) -> None:
        endpoints = [RestEndpointConfig(name="ticker", path="ticker", polling_interval=3600)]
        collector = RestCollector(endpoints=endpoints, out_dir=tmp_path, max_retries=1)
        bad = _response(200, json=json.JSONDecodeError("cut off", "{", 1))
        session = _mock_session(bad, _response(200, {"ok": True}))

        with (
            patch.object(RestCollector, "session", new=session),
            patch.object(collector, "_wait_unless_stopped", AsyncMock(return_value=False)),
        ):
            assert await collector._poll_endpoint(endpoints[0]) == {"ok": True}

    async def test_http_date_retry_after_falls_back_to_default(self, tmp_path: pathlib.Path) -> None:
        endpoints = [RestEndpointConfig(name="ticker", path="ticker", polling_interval=3600)]
        collector = RestCollector(endpoints=endpoints, out_dir=tmp_path, max_retries=1)
        limited = _response(429, headers={"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"})
        session = _mock_session(limited, _response(200, {"ok": True}))

        with (
            patch.object(RestCollector, "session", new=session),
            patch.object(collector, "_wait_unless_stopped", AsyncMock(return_value=False)) as wait,
        ):
            assert await collector._poll_endpoint(endpoints[0]) == {"ok": True}
        wait.assert_awaited_once_with(DEFAULT_RETRY_AFTER)

    @pytest.mark.parametrize(
        ("value", "expected"),
        [(None, DEFAULT_RETRY_AFTER), ("5", 5.0), ("-3", 0.0), ("soon", DEFAULT_RETRY_AFTER)],
    )
    def test_parse_retry_after(self, value: str | None, expected: float) -> None:
        assert parse_retry_after(value) == expected

    async def test_endpoints_sharing_a_path_write_to_their_own_files(self, tmp_path: pathlib.Path) -> None:
        endpoints = [
            RestEndpointConfig(name="depth_a", path="depth?symbol=BTCUSDT"),
            RestEndpointConfig(name="depth_b", path="depth?symbol=BTCUSDT"),
        ]
        collector = RestCollector(endpoints=endpoints, out_dir=tmp_path)

        async def poll(endpoint: RestEndpointConfig) -> dict[str, str]:
            if collector.items_processed == 1:  # the other endpoint has written; this is the last poll
                await collector.stop()
            return {"polled_by": endpoint.name}

        with patch.object(collector, "_poll_endpoint", side_effect=poll):
            await asyncio.wait_for(collector.collect(), timeout=5)

        for name in ("depth_a", "depth_b"):
            (file,) = (tmp_path / name).iterdir()
            with gzip.open(file, "rt") as f:
                assert [json.loads(line) for line in f] == [{"polled_by": name}]

    def test_flush_intervals(self, tmp_path: pathlib.Path) -> None:
        rest = RestCollector(endpoints=[RestEndpointConfig(name="a", path="a")], out_dir=tmp_path)
        stream = StreamCollector(streams=[StreamConfig(name="b", stream="b")], out_dir=tmp_path)

        assert rest.file_handlers["a"].flush_interval == 0
        assert stream.file_handlers["b"].flush_interval == 10


class TestEmptyAndDuplicateConfig:
    def test_collectors_reject_empty_lists(self, tmp_path: pathlib.Path) -> None:
        with pytest.raises(ValueError, match="at least one endpoint"):
            RestCollector(endpoints=[], out_dir=tmp_path)
        with pytest.raises(ValueError, match="at least one stream"):
            StreamCollector(streams=[], out_dir=tmp_path)

    def test_configs_reject_empty_lists(self) -> None:
        with pytest.raises(ValidationError):
            RestCollectorConfig(endpoints=[])
        with pytest.raises(ValidationError):
            StreamCollectorConfig(streams=[])

    def test_duplicate_endpoint_names_are_rejected(self) -> None:
        with pytest.raises(ValidationError, match="duplicate endpoint name: ticker"):
            RestCollectorConfig(
                endpoints=[
                    RestEndpointConfig(name="ticker", path="a"),
                    RestEndpointConfig(name="ticker", path="b"),
                ]
            )

    def test_duplicate_stream_names_and_streams_are_rejected(self) -> None:
        with pytest.raises(ValidationError, match="duplicate stream name: btc"):
            StreamCollectorConfig(streams=[StreamConfig(name="btc", stream="a"), StreamConfig(name="btc", stream="b")])
        with pytest.raises(ValidationError, match="duplicate stream: a"):
            StreamCollectorConfig(streams=[StreamConfig(name="x", stream="a"), StreamConfig(name="y", stream="a")])


class TestRestRetryLimits:
    def test_health_threshold_covers_timed_out_retries(self, tmp_path: pathlib.Path) -> None:
        endpoints = [RestEndpointConfig(name="ticker", path="ticker", polling_interval=5)]
        collector = RestCollector(endpoints=endpoints, out_dir=tmp_path, timeout=30, max_retries=3)
        # Four attempts that each time out after 30 s, plus backoff: 127 s since the last success.
        collector._active_endpoints["ticker"] = True
        collector._last_poll_times["ticker"] = time.monotonic() - 127

        assert collector.health_check()

    def test_retry_after_is_capped(self) -> None:
        assert parse_retry_after("100000") == MAX_RETRY_AFTER

    async def test_stop_ends_a_retry_wait(self, tmp_path: pathlib.Path) -> None:
        endpoints = [RestEndpointConfig(name="ticker", path="ticker", polling_interval=3600)]
        collector = RestCollector(endpoints=endpoints, out_dir=tmp_path, max_retries=3)
        session = _mock_session(_response(429, headers={"Retry-After": "60"}))

        with patch.object(RestCollector, "session", new=session):
            polling = asyncio.create_task(collector._poll_endpoint(endpoints[0]))
            await asyncio.sleep(0.05)
            await collector.stop()
            assert await asyncio.wait_for(polling, timeout=5) is None
        assert session.get.call_count == 1


class _HangingStreamer(_FailingStreamer):
    async def __anext__(self) -> dict[str, object]:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")


class TestCancellation:
    async def test_cancelled_rest_collect_reports_cancelled(self, tmp_path: pathlib.Path) -> None:
        endpoints = [RestEndpointConfig(name="ticker", path="ticker", polling_interval=3600)]
        collector = RestCollector(endpoints=endpoints, out_dir=tmp_path)

        with patch.object(collector, "_poll_endpoint", AsyncMock(return_value=None)):
            collecting = asyncio.create_task(collector.collect())
            await asyncio.sleep(0.05)
            collecting.cancel()
            with pytest.raises(asyncio.CancelledError):
                await collecting
        assert collecting.cancelled()

    async def test_cancelled_stream_collect_reports_cancelled(self, tmp_path: pathlib.Path) -> None:
        streams = [StreamConfig(name="btc", stream="btcusdt@aggTrade")]
        collector = StreamCollector(streams=streams, out_dir=tmp_path)

        with patch.object(StreamCollector, "streamer", new=_HangingStreamer()):
            collecting = asyncio.create_task(collector.collect())
            await asyncio.sleep(0.05)
            collecting.cancel()
            with pytest.raises(asyncio.CancelledError):
                await collecting
        assert collecting.cancelled()


class _OneMessageStreamer(_EndingStreamer):
    """Delivers one message, then stops the collector and ends."""

    def __init__(self, collector: StreamCollector, message: dict[str, object]) -> None:
        self.collector = collector
        self.messages = [message]

    async def __anext__(self) -> dict[str, object]:
        if self.messages:
            return self.messages.pop()
        self.collector._stop_event.set()
        raise StopAsyncIteration


class TestWriting:
    async def test_stream_message_is_written_as_compact_json(self, tmp_path: pathlib.Path) -> None:
        collector = StreamCollector(streams=[StreamConfig(name="btc", stream="btcusdt@depth")], out_dir=tmp_path)
        streamer = _OneMessageStreamer(collector, {"stream": "btcusdt@depth", "data": {"E": 1, "b": [["1", "2"]]}})

        with patch.object(StreamCollector, "streamer", new=streamer):
            await asyncio.wait_for(collector.collect(), timeout=5)

        file = tmp_path / "btc" / "1970-01-01.jsonl.gz"
        assert gzip.decompress(file.read_bytes()) == b'{"E":1,"b":[["1","2"]]}\n'

    async def test_failed_stream_write_is_raised(self, tmp_path: pathlib.Path) -> None:
        collector = StreamCollector(streams=[StreamConfig(name="btc", stream="btcusdt@depth")], out_dir=tmp_path)
        collector.file_handlers["btcusdt@depth"].write = MagicMock(side_effect=OSError("disk full"))
        streamer = _OneMessageStreamer(collector, {"stream": "btcusdt@depth", "data": {"E": 1}})

        with patch.object(StreamCollector, "streamer", new=streamer), pytest.raises(OSError, match="disk full"):
            await asyncio.wait_for(collector.collect(), timeout=5)

    def test_every_file_is_closed_even_if_one_fails(self, tmp_path: pathlib.Path) -> None:
        streams = [StreamConfig(name=n, stream=n) for n in ("a", "b")]
        collector = StreamCollector(streams=streams, out_dir=tmp_path)
        collector.file_handlers["a"].close = MagicMock(side_effect=OSError("disk full"))
        collector.file_handlers["b"].close = MagicMock()

        with pytest.raises(OSError, match="disk full"):
            collector._close_handlers()
        collector.file_handlers["b"].close.assert_called_once()

    @pytest.mark.parametrize("payload", [{"lastUpdateId": 1}, [{"E": 1}], {"E": "x"}, {"E": 10**30}])
    async def test_without_an_event_time_the_receive_time_is_used(self, tmp_path: pathlib.Path, payload: Any) -> None:
        collector = StreamCollector(streams=[StreamConfig(name="btc", stream="btcusdt@depth20")], out_dir=tmp_path)
        streamer = _OneMessageStreamer(collector, {"stream": "btcusdt@depth20", "data": payload})

        before = datetime.now(UTC).date()
        with patch.object(StreamCollector, "streamer", new=streamer):
            await asyncio.wait_for(collector.collect(), timeout=5)

        (file,) = (tmp_path / "btc").iterdir()
        assert file.name.removesuffix(".jsonl.gz") in {str(before), str(datetime.now(UTC).date())}
        assert json.loads(gzip.decompress(file.read_bytes())) == payload

    async def test_messages_received_before_a_stop_are_written(self, tmp_path: pathlib.Path) -> None:
        collector = StreamCollector(streams=[StreamConfig(name="btc", stream="btcusdt@depth")], out_dir=tmp_path)
        streamer = _OneMessageStreamer(collector, {"stream": "btcusdt@depth", "data": {"E": 1}})

        with patch.object(StreamCollector, "streamer", new=streamer):
            await collector.stop()
            await asyncio.wait_for(collector.collect(), timeout=5)

        assert collector.items_processed == 1


class TestStreamHealth:
    def _collector(self, tmp_path: pathlib.Path) -> StreamCollector:
        streams = [StreamConfig(name=n, stream=n, stale_timeout=t) for n, t in (("a", 60), ("b", 300))]
        return StreamCollector(streams=streams, out_dir=tmp_path)

    def test_each_stream_has_its_own_limit(self, tmp_path: pathlib.Path) -> None:
        collector = self._collector(tmp_path)
        now = time.monotonic()
        collector._last_writes = {"a": now - 59, "b": now - 299}
        assert collector.health_check()
        collector._last_writes["a"] = now - 61
        assert not collector.health_check()

    async def test_a_stream_that_never_delivers_becomes_stale(self, tmp_path: pathlib.Path) -> None:
        collector = self._collector(tmp_path)
        with patch.object(StreamCollector, "streamer", new=_HangingStreamer()):
            collecting = asyncio.create_task(collector.collect())
            await asyncio.sleep(0.01)
            assert collector.health_check()
            with patch("binance_collector.collector.stream.time.monotonic", return_value=time.monotonic() + 61):
                assert not collector.health_check()
            collecting.cancel()
            await asyncio.gather(collecting, return_exceptions=True)
