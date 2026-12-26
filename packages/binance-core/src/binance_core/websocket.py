import asyncio
import contextlib
import json
import logging
import time
from collections import deque
from collections.abc import Hashable
from types import TracebackType
from typing import Any

import aiohttp

logger = logging.getLogger(__name__)

# Ping the server after this many seconds without data. Without an answer within half
# that time, the connection counts as dead. This finds connections that broke silently.
HEARTBEAT = 30.0

# A handover waits this long for an overlap on every stream. After that it switches as
# soon as the new connection is up, because a quiet stream may never overlap.
OVERLAP_WAIT = 10.0

# How far one connection may run behind the other, in messages per stream, and still
# have its copies recognised.
DUPLICATE_WINDOW = 1024

# A connection that lasted this many seconds is redialled at once when it is lost.
# Otherwise redials back off, from 1 s up to MAX_BACKOFF.
STABLE_AFTER = 10.0
MAX_BACKOFF = 300.0

# Messages waiting to be read by the consumer before the streamer gives up.
MAX_QUEUE = 100_000


def _identity(data: Any, text: str) -> Hashable:
    """Return what makes a message the same on every connection.

    Order book and trade messages are identified by their update or trade IDs. Their text can't
    be compared, because Binance's servers may give the same message event times (``E``) a
    millisecond apart. Messages without an ID, such as klines, are identified by their full text.
    """
    if isinstance(data, dict):
        ids = tuple(data[key] if isinstance(data.get(key), int) else None for key in ("U", "u", "a", "t"))
        if any(i is not None for i in ids):
            return ids
    return text


class _RecentMessages:
    """Remembers the last DUPLICATE_WINDOW messages of one stream, by the hash of their identity."""

    def __init__(self) -> None:
        self._order: deque[int] = deque()
        self._seen: set[int] = set()

    def seen_or_add(self, message: Hashable) -> bool:
        """Return True if *message* is remembered; otherwise remember it and return False."""
        key = hash(message)
        if key in self._seen:
            return True
        if len(self._order) == DUPLICATE_WINDOW:
            self._seen.remove(self._order.popleft())
        self._order.append(key)
        self._seen.add(key)
        return False


class BinanceWebsocketStreamer:
    """Streams messages from one or more Binance streams, for as long as needed.

    Lost connections are redialled. Before Binance's 24-hour limit, a handover moves to a new
    connection while the old one keeps serving, and copies delivered by both are dropped.

    Use it as an async context manager and iterate over it. Each message is a dict with
    ``stream`` and ``data``. After stop(), iteration ends once the messages already received
    have been read. It also ends if the streamer fails, which is logged; one cause is a
    consumer that falls MAX_QUEUE messages behind.

    Args:
        session: Session used to connect.
        streams: Stream names to subscribe to.
        ws_base_url: WebSocket server. A path is kept, as in ``wss://fstream.binance.com/market``.
        ws_refresh_interval: Seconds between handovers.
    """

    WS_BASE_URL = "wss://data-stream.binance.vision"
    WS_REFRESH_INTERVAL = 23 * 60 * 60  # 23 hours in seconds

    def __init__(
        self,
        session: aiohttp.ClientSession,
        streams: list[str],
        ws_base_url: str = WS_BASE_URL,
        ws_refresh_interval: float = WS_REFRESH_INTERVAL,
    ):
        self.session = session
        self.streams = streams
        self.ws_base_url = ws_base_url
        self.ws_refresh_interval = ws_refresh_interval

        self._stop_event = asyncio.Event()
        self._start_task: asyncio.Task[None] | None = None
        self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(MAX_QUEUE)

        self._recent = {stream: _RecentMessages() for stream in streams}
        self._not_overlapped: set[str] = set()  # streams a handover still waits for
        self._overlapped = asyncio.Event()

    async def start(self) -> None:
        """Stream until stop() is called. Raises if streaming can't go on."""
        running = asyncio.create_task(self._run())
        stopping = asyncio.create_task(self._stop_event.wait())
        try:
            await asyncio.wait((running, stopping), return_when=asyncio.FIRST_COMPLETED)
            if running.done():
                running.result()
        except* Exception as group:
            logger.error("%s failed", self, exc_info=group)
            raise
        finally:
            running.cancel()
            stopping.cancel()
            await asyncio.gather(running, stopping, return_exceptions=True)
            self._queue.shutdown()  # iteration ends once the queue has been read

    def stop(self) -> None:
        """Stop streaming. Messages already received can still be read."""
        self._stop_event.set()

    async def _run(self) -> None:
        """Keep one connection serving, handing over to a new one every refresh interval."""
        async with asyncio.TaskGroup() as tasks:  # a failed connection task fails the streamer
            serving = tasks.create_task(self._stay_connected(asyncio.Event()))
            while True:
                await asyncio.sleep(self.ws_refresh_interval)
                logger.info("%s handing over to a new connection", self)
                self._overlapped.clear()
                self._not_overlapped = set(self.streams)
                connected = asyncio.Event()
                successor = tasks.create_task(self._stay_connected(connected))
                try:
                    async with asyncio.timeout(OVERLAP_WAIT):
                        await self._overlapped.wait()
                    logger.info("%s every stream overlapped, closing the old connection", self)
                except TimeoutError:
                    await connected.wait()
                    logger.info("%s new connection is up, closing the old one without a full overlap", self)
                self._not_overlapped.clear()
                serving.cancel()
                serving = successor

    async def _stay_connected(self, connected: asyncio.Event) -> None:
        """Connect and receive messages, redialling until cancelled. *connected* is set while connected."""
        url = f"{self.ws_base_url.rstrip('/')}/stream?streams={'/'.join(self.streams)}"
        delay = 0.0
        while True:
            connected_at: float | None = None
            try:
                async with self.session.ws_connect(url, heartbeat=HEARTBEAT) as ws:
                    connected_at = time.monotonic()
                    connected.set()
                    logger.info("%s connected", self)
                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            self._receive(msg.data)
                logger.warning("%s connection lost (code %s, %s)", self, ws.close_code, ws.exception())
            except (aiohttp.ClientError, TimeoutError, OSError) as e:
                logger.warning("%s connection failed: %r", self, e)
            finally:
                connected.clear()

            if connected_at is not None and time.monotonic() - connected_at >= STABLE_AFTER:
                delay = 0.0
            else:
                delay = min(max(1.0, delay * 2), MAX_BACKOFF)
            logger.info("%s reconnecting in %.0f s", self, delay)
            await asyncio.sleep(delay)

    def _receive(self, text: str) -> None:
        """Queue a message for the consumer, unless it is a copy of a recent one."""
        try:
            message = json.loads(text)
            stream = message["stream"]
            recent = self._recent[stream]
            identity = _identity(message["data"], text)
        except (ValueError, KeyError, TypeError):
            logger.warning("%s ignoring a message without a known stream: %.200s", self, text)
            return

        if recent.seen_or_add(identity):
            if stream in self._not_overlapped:
                self._not_overlapped.remove(stream)
                if not self._not_overlapped:
                    self._overlapped.set()
            return
        try:
            self._queue.put_nowait(message)
        except asyncio.QueueFull:
            raise RuntimeError(f"The consumer is {MAX_QUEUE} messages behind") from None

    def __str__(self) -> str:
        return f"BinanceWebsocketStreamer<{len(self.streams)} streams>"

    def __aiter__(self) -> "BinanceWebsocketStreamer":
        return self

    async def __aenter__(self) -> "BinanceWebsocketStreamer":
        self._start_task = asyncio.create_task(self.start())
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.stop()
        if self._start_task:
            with contextlib.suppress(Exception):  # already logged by start()
                await self._start_task

    async def __anext__(self) -> dict[str, Any]:
        """Return the next message."""
        try:
            return await self._queue.get()
        except asyncio.QueueShutDown:
            raise StopAsyncIteration from None
