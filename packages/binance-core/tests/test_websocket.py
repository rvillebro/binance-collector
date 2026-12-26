import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from typing import Any

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from binance_core import websocket
from binance_core.websocket import DUPLICATE_WINDOW, BinanceWebsocketStreamer, _RecentMessages

A, B = "a@depth", "b@depth"


class FakeBinance:
    """A local WebSocket server. Tests decide what each connection receives and when it breaks."""

    def __init__(self) -> None:
        self.url = ""
        self.connections: list[web.WebSocketResponse] = []
        self.dials = 0
        self.refuse = False
        self.answer_pings = True
        self.requested: list[str] = []

    async def handle(self, request: web.Request) -> web.StreamResponse:
        self.dials += 1
        self.requested.append(request.path_qs)
        if self.refuse:
            return web.Response(status=503)
        ws = web.WebSocketResponse(autoping=self.answer_pings)
        await ws.prepare(request)
        self.connections.append(ws)
        async for _ in ws:
            pass
        return ws

    async def send(self, connection: int, stream: str, data: Any) -> None:
        await self.connections[connection].send_str(json.dumps({"stream": stream, "data": data}))

    async def wait_for_connections(self, count: int) -> None:
        async with asyncio.timeout(5):
            while len(self.connections) < count:
                await asyncio.sleep(0.005)


@pytest.fixture
async def binance() -> AsyncIterator[FakeBinance]:
    fake = FakeBinance()
    app = web.Application()
    app.router.add_get("/{path:.*}", fake.handle)
    async with TestServer(app) as server:
        fake.url = str(server.make_url("")).replace("http://", "ws://").rstrip("/")
        yield fake
        for ws in fake.connections:
            with contextlib.suppress(Exception):
                await ws.close()


@pytest.fixture
async def session() -> AsyncIterator[aiohttp.ClientSession]:
    async with aiohttp.ClientSession() as session:
        yield session


async def _next(streamer: BinanceWebsocketStreamer) -> Any:
    return (await asyncio.wait_for(anext(streamer), timeout=5))["data"]


async def _until(condition: Any) -> None:
    async with asyncio.timeout(5):
        while not condition():
            await asyncio.sleep(0.005)


class TestReceiving:
    async def test_messages_from_every_stream(self, binance: FakeBinance, session: aiohttp.ClientSession) -> None:
        async with BinanceWebsocketStreamer(session, [A, B], ws_base_url=binance.url) as streamer:
            await binance.wait_for_connections(1)
            await binance.send(0, A, {"n": 1})
            await binance.send(0, B, [2])
            assert await anext(streamer) == {"stream": A, "data": {"n": 1}}
            assert await anext(streamer) == {"stream": B, "data": [2]}
        assert binance.requested == ["/stream?streams=a@depth/b@depth"]

    async def test_a_path_in_the_base_url_is_kept(self, binance: FakeBinance, session: aiohttp.ClientSession) -> None:
        async with BinanceWebsocketStreamer(session, [A], ws_base_url=binance.url + "/market/"):
            await binance.wait_for_connections(1)
        assert binance.requested == ["/market/stream?streams=a@depth"]

    async def test_unusable_messages_are_ignored(self, binance: FakeBinance, session: aiohttp.ClientSession) -> None:
        async with BinanceWebsocketStreamer(session, [A], ws_base_url=binance.url) as streamer:
            await binance.wait_for_connections(1)
            for text in ("not json", "[]", '{"e":"serverShutdown"}', '{"stream":"other","data":1}', '{"stream":[]}'):
                await binance.connections[0].send_str(text)
            await binance.send(0, A, 1)
            assert await _next(streamer) == 1

    async def test_received_messages_can_be_read_after_stop(
        self, binance: FakeBinance, session: aiohttp.ClientSession
    ) -> None:
        async with BinanceWebsocketStreamer(session, [A], ws_base_url=binance.url) as streamer:
            await binance.wait_for_connections(1)
            for n in range(3):
                await binance.send(0, A, n)
            await _until(lambda: streamer._queue.qsize() == 3)
            streamer.stop()
            assert [m["data"] async for m in streamer] == [0, 1, 2]

    async def test_a_full_queue_fails_the_streamer(
        self, binance: FakeBinance, session: aiohttp.ClientSession, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(websocket, "MAX_QUEUE", 2)
        streamer = BinanceWebsocketStreamer(session, [A], ws_base_url=binance.url)
        running = asyncio.create_task(streamer.start())
        await binance.wait_for_connections(1)
        for n in range(3):
            await binance.send(0, A, n)
        with pytest.RaisesGroup(pytest.RaisesExc(RuntimeError, match="2 messages behind"), flatten_subgroups=True):
            await asyncio.wait_for(running, timeout=5)
        assert [m["data"] async for m in streamer] == [0, 1]


class TestDuplicates:
    def test_copies_from_a_connection_running_behind(self) -> None:
        recent = _RecentMessages()
        assert [recent.seen_or_add(m) for m in "abcabcd"] == [False] * 3 + [True] * 3 + [False]

    @pytest.mark.parametrize(
        "data",
        [
            {"e": "depthUpdate", "U": 1, "u": 5, "b": [], "a": []},
            {"e": "aggTrade", "a": 7, "p": "1.0"},
            {"e": "trade", "t": 7, "p": "1.0"},
        ],
    )
    async def test_copies_with_another_event_time(
        self, binance: FakeBinance, session: aiohttp.ClientSession, data: dict[str, Any]
    ) -> None:
        async with BinanceWebsocketStreamer(session, [A], ws_base_url=binance.url) as streamer:
            await binance.wait_for_connections(1)
            for event_time in (1000, 1001):
                await binance.send(0, A, {**data, "E": event_time})
            await binance.send(0, A, "last")
            assert await _next(streamer) == {**data, "E": 1000}
            assert await _next(streamer) == "last"

    async def test_unchanged_messages_without_an_id_are_kept(
        self, binance: FakeBinance, session: aiohttp.ClientSession
    ) -> None:
        klines = [{"e": "kline", "E": n, "k": {"t": 1, "c": "1.0"}} for n in (1000, 2000)]
        async with BinanceWebsocketStreamer(session, [A], ws_base_url=binance.url) as streamer:
            await binance.wait_for_connections(1)
            for kline in klines:
                await binance.send(0, A, kline)
            assert [await _next(streamer) for _ in klines] == klines

    def test_only_recent_messages_are_remembered(self) -> None:
        recent = _RecentMessages()
        for n in range(DUPLICATE_WINDOW + 1):
            assert not recent.seen_or_add(str(n))
        assert recent.seen_or_add("1")
        assert not recent.seen_or_add("0")
        assert len(recent._seen) == len(recent._order) == DUPLICATE_WINDOW


class TestReconnect:
    async def test_a_stable_connection_is_redialled_at_once(
        self, binance: FakeBinance, session: aiohttp.ClientSession, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(websocket, "STABLE_AFTER", 0.0)
        async with BinanceWebsocketStreamer(session, [A], ws_base_url=binance.url) as streamer:
            await binance.wait_for_connections(1)
            await binance.connections[0].close()
            async with asyncio.timeout(0.5):
                await binance.wait_for_connections(2)
            await binance.send(1, A, "after")
            assert await _next(streamer) == "after"

    async def test_failed_dials_back_off(
        self, binance: FakeBinance, session: aiohttp.ClientSession, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        delays: list[float] = []
        real_sleep = asyncio.sleep

        async def sleep(delay: float) -> None:
            if delay >= 1:
                delays.append(delay)
            await real_sleep(0 if delay < 1000 else delay)

        monkeypatch.setattr(websocket.asyncio, "sleep", sleep)
        binance.refuse = True
        async with BinanceWebsocketStreamer(session, [A], ws_base_url=binance.url):
            async with asyncio.timeout(5):
                while binance.dials < 11:
                    await real_sleep(0.005)
        assert [d for d in delays if d < 1000][:10] == [1, 2, 4, 8, 16, 32, 64, 128, 256, 300]

    async def test_a_silent_connection_is_replaced(
        self, binance: FakeBinance, session: aiohttp.ClientSession, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(websocket, "HEARTBEAT", 0.2)
        monkeypatch.setattr(websocket, "STABLE_AFTER", 0.0)
        binance.answer_pings = False
        async with BinanceWebsocketStreamer(session, [A], ws_base_url=binance.url):
            await binance.wait_for_connections(2)

    async def test_a_quiet_connection_that_answers_pings_is_kept(
        self, binance: FakeBinance, session: aiohttp.ClientSession, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(websocket, "HEARTBEAT", 0.1)
        async with BinanceWebsocketStreamer(session, [A], ws_base_url=binance.url):
            await binance.wait_for_connections(1)
            await asyncio.sleep(0.6)
            assert binance.dials == 1


class TestHandover:
    @pytest.fixture(autouse=True)
    def _overlap_wait(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(websocket, "OVERLAP_WAIT", 0.3)

    async def test_switches_once_every_stream_overlapped(
        self, binance: FakeBinance, session: aiohttp.ClientSession, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(websocket, "OVERLAP_WAIT", 60)
        async with BinanceWebsocketStreamer(
            session, [A, B], ws_base_url=binance.url, ws_refresh_interval=0.3
        ) as streamer:
            await binance.wait_for_connections(2)
            for connection in (0, 1):
                await binance.send(connection, A, 1)
            await asyncio.sleep(0.05)
            assert not binance.connections[0].closed  # B has not overlapped yet
            for connection in (1, 0):  # either connection may be ahead
                await binance.send(connection, B, 1)
            await _until(lambda: binance.connections[0].closed)
            await binance.send(1, A, 2)
            assert [await _next(streamer) for _ in range(3)] == [1, 1, 2]

    async def test_a_quiet_stream_does_not_block_it(self, binance: FakeBinance, session: aiohttp.ClientSession) -> None:
        async with BinanceWebsocketStreamer(session, [A], ws_base_url=binance.url, ws_refresh_interval=0.1):
            await binance.wait_for_connections(2)
            assert not binance.connections[0].closed
            await _until(lambda: binance.connections[0].closed)
            assert not binance.connections[1].closed

    async def test_the_old_connection_serves_until_the_new_one_connects(
        self, binance: FakeBinance, session: aiohttp.ClientSession
    ) -> None:
        async with BinanceWebsocketStreamer(session, [A], ws_base_url=binance.url, ws_refresh_interval=0.1) as streamer:
            await binance.wait_for_connections(1)
            binance.refuse = True
            await asyncio.sleep(0.6)  # past the refresh interval and the wait for an overlap
            assert binance.dials > 1
            await binance.send(0, A, "still here")
            assert await _next(streamer) == "still here"
            binance.refuse = False
            await _until(lambda: binance.connections[0].closed)

    async def test_the_old_connection_is_redialled_meanwhile(
        self, binance: FakeBinance, session: aiohttp.ClientSession, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(websocket, "OVERLAP_WAIT", 60)
        monkeypatch.setattr(websocket, "STABLE_AFTER", 0.0)
        async with BinanceWebsocketStreamer(session, [A], ws_base_url=binance.url, ws_refresh_interval=0.1):
            await binance.wait_for_connections(2)
            await binance.connections[0].close()
            await binance.wait_for_connections(3)

    async def test_stop_ends_it(
        self, binance: FakeBinance, session: aiohttp.ClientSession, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(websocket, "OVERLAP_WAIT", 60)
        streamer = BinanceWebsocketStreamer(session, [A], ws_base_url=binance.url, ws_refresh_interval=0.1)
        running = asyncio.create_task(streamer.start())
        await binance.wait_for_connections(2)
        streamer.stop()
        await asyncio.wait_for(running, timeout=2)
        await _until(lambda: all(c.closed for c in binance.connections))


async def test_cancelling_start_closes_the_connection(binance: FakeBinance, session: aiohttp.ClientSession) -> None:
    streamer = BinanceWebsocketStreamer(session, [A], ws_base_url=binance.url)
    running = asyncio.create_task(streamer.start())
    await binance.wait_for_connections(1)
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running
    await _until(lambda: binance.connections[0].closed)
    assert json.dumps([m async for m in streamer]) == "[]"
