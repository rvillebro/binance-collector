import asyncio
import gzip
import json
import pathlib
import shutil
import tempfile
import time
from collections.abc import AsyncIterator, Generator
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import unquote

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from binance_collector.collector import rest as rest_module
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


class FakeBinance:
    """A local REST server that gives the queued responses in order, then empty objects."""

    def __init__(self) -> None:
        self.url = ""
        self.responses: list[web.Response] = []
        self.requests: list[str] = []

    async def handle(self, request: web.Request) -> web.Response:
        self.requests.append(request.raw_path)
        return self.responses.pop(0) if self.responses else web.json_response({})


@pytest.fixture
async def binance() -> AsyncIterator[FakeBinance]:
    fake = FakeBinance()
    app = web.Application()
    app.router.add_get("/{path:.*}", fake.handle)
    async with TestServer(app) as server:
        fake.url = str(server.make_url("")).rstrip("/")
        yield fake


@pytest.fixture
async def rest(binance: FakeBinance, tmp_path: pathlib.Path) -> AsyncIterator[RestCollector]:
    """A collector for two endpoints, with one retry."""
    endpoints = [RestEndpointConfig(name=n, path=f"api/{n}?symbol=X", polling_interval=3600) for n in ("a", "b")]
    collector = RestCollector(endpoints=endpoints, out_dir=tmp_path, base_url=binance.url, max_retries=1)
    yield collector
    await collector.session.close()


class TestRestPolling:
    async def test_requests_the_path_as_configured(self, binance: FakeBinance, tmp_path: pathlib.Path) -> None:
        path = "api/v3/exchangeInfo?symbols=%5B%22BTCUSDT%22,%22ETHUSDT%22%5D"
        endpoint = RestEndpointConfig(name="info", path=path)
        collector = RestCollector(endpoints=[endpoint], out_dir=tmp_path, base_url=binance.url)
        binance.responses = [web.json_response({"symbols": []})]
        assert await collector._poll_endpoint(endpoint) == {"symbols": []}
        assert [unquote(r) for r in binance.requests] == ["/" + unquote(path)]
        await collector.session.close()

    async def test_an_empty_list_is_written(self, tmp_path: pathlib.Path) -> None:
        endpoints = [RestEndpointConfig(name="trades", path="aggTrades", polling_interval=3600)]
        collector = RestCollector(endpoints=endpoints, out_dir=tmp_path)

        with patch.object(collector, "_poll_endpoint", AsyncMock(return_value=[])):
            collecting = asyncio.create_task(collector.collect())
            await asyncio.sleep(0.05)
            await collector.stop()
            await asyncio.wait_for(collecting, timeout=5)

        assert collector.items_processed == 1

    async def test_the_content_type_does_not_matter(self, binance: FakeBinance, rest: RestCollector) -> None:
        binance.responses = [web.Response(text="[1]", content_type="text/plain")]
        assert await rest._poll_endpoint(rest.endpoints[0]) == [1]

    @pytest.mark.parametrize(
        "bad", [web.Response(text="{"), web.Response(body=b'"\xff"'), web.Response(status=503)], ids=str
    )
    async def test_transient_failures_are_retried(
        self, binance: FakeBinance, rest: RestCollector, bad: web.Response
    ) -> None:
        binance.responses = [bad, web.json_response({"ok": True})]
        with patch.object(rest, "_wait_unless_stopped", AsyncMock(return_value=False)):
            assert await rest._poll_endpoint(rest.endpoints[0]) == {"ok": True}

    async def test_a_client_error_is_not_retried(self, binance: FakeBinance, rest: RestCollector) -> None:
        binance.responses = [web.Response(status=400)]
        assert await rest._poll_endpoint(rest.endpoints[0]) is None
        assert len(binance.requests) == 1

    async def test_a_response_that_is_too_large_is_dropped(
        self, binance: FakeBinance, rest: RestCollector, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(rest_module, "MAX_RESPONSE_BYTES", 10)
        binance.responses = [web.json_response("x" * 9)]
        assert await rest._poll_endpoint(rest.endpoints[0]) is None
        assert len(binance.requests) == 1

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            (None, DEFAULT_RETRY_AFTER),
            ("5", 5.0),
            ("-3", 0.0),
            ("soon", DEFAULT_RETRY_AFTER),
            ("nan", DEFAULT_RETRY_AFTER),
            ("Wed, 21 Oct 2026 07:28:00 GMT", DEFAULT_RETRY_AFTER),
            ("999999999", MAX_RETRY_AFTER),
        ],
    )
    def test_parse_retry_after(self, value: str | None, expected: float) -> None:
        assert parse_retry_after(value) == expected


class TestRateLimit:
    @pytest.mark.parametrize("status", [418, 429])
    async def test_every_endpoint_pauses_and_they_resume_one_by_one(
        self, binance: FakeBinance, rest: RestCollector, monkeypatch: pytest.MonkeyPatch, status: int
    ) -> None:
        monkeypatch.setattr(rest_module, "RESUME_SPACING", 0.2)
        binance.responses = [web.Response(status=status, headers={"Retry-After": "0.3"})]
        a, b = rest.endpoints

        start = time.monotonic()
        polling_a = asyncio.create_task(rest._poll_endpoint(a))
        async with asyncio.timeout(5):
            while not rest._resume_times:
                await asyncio.sleep(0.005)
        polling_b = asyncio.create_task(rest._poll_endpoint(b))

        assert await asyncio.wait_for(polling_a, timeout=5) == {}
        assert 0.3 <= time.monotonic() - start < 0.5
        assert not polling_b.done()
        assert await asyncio.wait_for(polling_b, timeout=5) == {}
        assert time.monotonic() - start >= 0.5

    async def test_a_pause_is_healthy_and_so_is_the_time_to_recover(self, rest: RestCollector) -> None:
        now = time.monotonic()
        for ep in rest.endpoints:
            rest._active_endpoints[ep.name] = True
            rest._last_poll_times[ep.name] = now - 10 * 24 * 3600
        assert not rest.health_check()

        rest._pause(418, 3600)
        assert rest.health_check()
        with patch("binance_collector.collector.rest.time.monotonic", return_value=now + 2 * 3600):
            assert rest.health_check()
        with patch("binance_collector.collector.rest.time.monotonic", return_value=now + 5 * 3600):
            assert not rest.health_check()

    async def test_a_shorter_pause_does_not_cut_a_longer_one_short(self, rest: RestCollector) -> None:
        rest._pause(418, 1000)
        before = dict(rest._resume_times)
        rest._pause(429, 1)
        assert rest._resume_times == before

    async def test_stop_ends_a_pause(self, binance: FakeBinance, rest: RestCollector) -> None:
        binance.responses = [web.Response(status=429, headers={"Retry-After": "60"})]
        polling = asyncio.create_task(rest._poll_endpoint(rest.endpoints[0]))
        async with asyncio.timeout(5):
            while not rest._resume_times:
                await asyncio.sleep(0.005)
        await rest.stop()
        assert await asyncio.wait_for(polling, timeout=5) is None
        assert len(binance.requests) == 1


class TestOutputFiles:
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


STREAM = {"name": "btc", "stream": "btcusdt@depth"}
ENDPOINT = {"name": "btc", "path": "depth"}


class TestConfigChecks:
    @pytest.mark.parametrize(
        ("config", "message"),
        [
            ({"refresh_intervall": 5}, "Extra inputs"),
            ({"connection_limit": 5}, "Extra inputs"),
            ({"refresh_interval": 0}, "greater than 0"),
            ({"timeout": float("inf")}, "finite"),
            ({"base_url": "https://example.com"}, "ws or wss URL"),
            ({"base_url": "wss://"}, "ws or wss URL"),
            ({"streams": [STREAM | {"stale_timeout": -1}]}, "greater than 0"),
            ({"streams": [STREAM | {"stream": ""}]}, "at least 1 character"),
            ({"streams": [STREAM | {"name": "a/b"}]}, "file name"),
            ({"streams": [STREAM | {"name": "{dt}"}]}, "file name"),
            ({"streams": [STREAM | {"name": ".."}]}, "file name"),
            ({"streams": [STREAM | {"file_pattern": "{dt}.gz"}]}, r"must contain \{name\}"),
            ({"streams": [STREAM | {"file_pattern": "{name}/{date}.gz"}]}, "placeholders"),
            ({"streams": [STREAM | {"dt_timezone": "Mars/Base"}]}, "unknown time zone: Mars/Base"),
        ],
    )
    def test_bad_stream_configs(self, config: dict[str, Any], message: str) -> None:
        with pytest.raises(ValidationError, match=message):
            StreamCollectorConfig.model_validate({"streams": [STREAM]} | config)

    @pytest.mark.parametrize(
        ("config", "message"),
        [
            ({"base_url": "wss://example.com"}, "http or https URL"),
            ({"max_retries": -1}, "greater than or equal to 0"),
            ({"exponential_base": 0}, "greater than or equal to 1"),
            ({"endpoints": [ENDPOINT | {"polling_interval": 0}]}, "greater than 0"),
            ({"endpoints": [ENDPOINT | {"start_delay": -1}]}, "greater than or equal to 0"),
            ({"endpoints": [ENDPOINT | {"poling_interval": 5}]}, "Extra inputs"),
        ],
    )
    def test_bad_rest_configs(self, config: dict[str, Any], message: str) -> None:
        with pytest.raises(ValidationError, match=message):
            RestCollectorConfig.model_validate({"endpoints": [ENDPOINT]} | config)

    def test_good_values(self) -> None:
        rest = RestCollectorConfig.model_validate(
            {"base_url": "http://localhost:1/", "timeout": 2.5, "max_retries": 0, "endpoints": [ENDPOINT]}
        )
        assert (rest.base_url, rest.timeout) == ("http://localhost:1", 2.5)
        stream = StreamCollectorConfig.model_validate({"streams": [STREAM | {"dt_timezone": "Europe/Copenhagen"}]})
        assert str(stream.streams[0].dt_timezone) == "Europe/Copenhagen"

    def test_an_output_directory_may_contain_braces(self, tmp_path: pathlib.Path) -> None:
        collector = StreamCollector(streams=[StreamConfig.model_validate(STREAM)], out_dir=tmp_path / "{x}")
        with collector.file_handlers["btcusdt@depth"] as handler:
            handler.write(datetime(2024, 1, 15, tzinfo=UTC), b"1\n")
        assert (tmp_path / "{x}" / "btc" / "2024-01-15.jsonl.gz").exists()


class TestRestRetryLimits:
    def test_health_threshold_covers_timed_out_retries(self, tmp_path: pathlib.Path) -> None:
        endpoints = [RestEndpointConfig(name="ticker", path="ticker", polling_interval=5)]
        collector = RestCollector(endpoints=endpoints, out_dir=tmp_path, timeout=30, max_retries=3)
        # Four attempts that each time out after 30 s, plus backoff: 127 s since the last success.
        collector._active_endpoints["ticker"] = True
        collector._last_poll_times["ticker"] = time.monotonic() - 127

        assert collector.health_check()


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
