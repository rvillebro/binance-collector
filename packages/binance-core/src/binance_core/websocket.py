import asyncio
import contextlib
import logging
import time
import uuid
from types import TracebackType
from typing import Any

import aiohttp

logger = logging.getLogger(__name__)


class BinanceWebsocketStreamer:
    """Binance WebSocket streamer for real-time data collection.

    Manages WebSocket connection to Binance data streams with periodic refreshes
    to maintain connection stability. Supports both single and multiple streams.

    Attributes:
        WS_URL (str): Default Binance WebSocket URL.
        REFRESH_INTERVAL (int): Default refresh interval in seconds (23 hours).

    Args:
        streams (list[str]): Stream name(s) to subscribe to.
        ws_base_url (str, optional): WebSocket URL. Defaults to WS_BASE_URL.
        ws_refresh_interval (float, optional): Refresh interval in seconds.
            Defaults to WS_REFRESH_INTERVAL.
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

        # Tasks
        self._ws_task: asyncio.Task[None] | None = None
        self._msg_task: asyncio.Task[None] | None = None
        self._new_ws_task: asyncio.Task[None] | None = None

        # Events & queues
        self._stop_event = asyncio.Event()
        self._duplicate_event = asyncio.Event()
        self._raw_queue: asyncio.Queue[aiohttp.WSMessage] = asyncio.Queue()
        self._iterator_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

        # Stream duplicate tracking
        self._last_stream_data: dict[str, dict[str, Any] | None] = dict.fromkeys(self.streams)
        self._stream_duplicates = dict.fromkeys(self.streams, False)
        self._last_refresh_time: float | None = None

        # Stream health tracking for watchdog
        self._last_message_time: dict[str, float | None] = dict.fromkeys(self.streams)

        # Context manager task handle
        self._start_task: asyncio.Task[None] | None = None

    async def _websocket_handler(self, task_name: str) -> None:
        """Handle WebSocket connection and forward messages to queue."""
        logger.debug("%s '%s' started", self, task_name)
        ws: aiohttp.ClientWebSocketResponse | None = None
        try:
            # Build combined stream URL
            url = f"{self.ws_base_url}/stream?streams={'/'.join(self.streams)}"
            ws = await self.session.ws_connect(url)
            logger.info("%s '%s' websocket connection established", self, task_name)
            async for msg in ws:
                if msg.type != aiohttp.WSMsgType.TEXT:
                    logger.debug(
                        "%s '%s': Received unexpected message type: %s",
                        self,
                        task_name,
                        msg,
                    )
                    continue
                await self._raw_queue.put(msg)
        except asyncio.CancelledError:
            logger.debug("%s '%s' cancelled", self, task_name)
        except Exception:
            logger.exception("%s '%s' error", self, task_name)
        finally:
            if ws:
                await ws.close()
            logger.debug("%s '%s' finished", self, task_name)

    def _check_all_streams_duplicated(self) -> bool:
        """Check if all streams have received duplicate messages."""
        return all(self._stream_duplicates.values())

    def _reset_duplicate_tracking(self) -> None:
        """Reset duplicate tracking for all streams."""
        self._stream_duplicates = dict.fromkeys(self.streams, False)

    async def _message_processor(self, task_name: str) -> None:
        """Process WebSocket messages from queue and signal duplication."""
        logger.debug("%s '%s' started", self, task_name)
        try:
            while True:
                msg = await self._raw_queue.get()
                if msg is None:  # Sentinel for shutdown
                    break
                data = msg.json()

                # Extract stream name and raw payload from combined stream format
                stream_name = data.get("stream")
                if not stream_name:
                    logger.warning("Message missing 'stream' field: %s", data)
                    continue

                # Check for duplicates on this specific stream
                if data == self._last_stream_data[stream_name]:
                    self._stream_duplicates[stream_name] = True
                    # Check if all streams have duplicates
                    if self._check_all_streams_duplicated():
                        self._duplicate_event.set()
                    continue

                # Update last seen data for this stream
                self._last_stream_data[stream_name] = data
                # Update last message time for watchdog health check
                self._last_message_time[stream_name] = time.monotonic()
                await self._iterator_queue.put(data)
        except asyncio.CancelledError:
            logger.debug("%s '%s' cancelled", self, task_name)
        except Exception:
            logger.exception("%s '%s' error", self, task_name)

    def _create_message_processor_task(self) -> asyncio.Task[None]:
        """Create a new message processor task."""
        task_name = f"msg-processor-task-{uuid.uuid4().hex[-5:]}"
        return asyncio.create_task(self._message_processor(task_name), name=task_name)

    def _create_websocket_handler_task(self) -> asyncio.Task[None]:
        """Create a new WebSocket handler task."""
        self._last_refresh_time = time.monotonic()
        task_name = f"ws-handler-task-{uuid.uuid4().hex[-5:]}"
        return asyncio.create_task(self._websocket_handler(task_name), name=task_name)

    async def _handle_reconnection(self) -> None:
        """Handle periodic WebSocket reconnection."""
        while True:
            self._duplicate_event.clear()
            self._reset_duplicate_tracking()
            self._new_ws_task = self._create_websocket_handler_task()
            try:
                await asyncio.wait_for(self._duplicate_event.wait(), timeout=60)
            except TimeoutError:
                logger.debug("%s no duplicate event set", self)
                self._new_ws_task.cancel()
                continue

            if self._ws_task:
                self._ws_task.cancel()
            self._ws_task = self._new_ws_task
            self._new_ws_task = None
            break

    async def start(self) -> None:
        """Start streaming"""
        try:
            self._msg_task = self._create_message_processor_task()
            self._ws_task = self._create_websocket_handler_task()

            await self._main_loop()
        except Exception:
            logger.exception("%s unexpected error", self)
            raise
        finally:
            await self._cleanup()

    async def _main_loop(self) -> None:
        """Main event loop."""
        while True:
            sleep_time = self.ws_refresh_interval
            if self._last_refresh_time is not None:
                sleep_time -= time.monotonic() - self._last_refresh_time

            stop_event_wait_task = asyncio.create_task(self._stop_event.wait(), name="stop-event-wait-task")

            tasks = [stop_event_wait_task, self._msg_task, self._ws_task]
            active_tasks = [t for t in tasks if t is not None]

            try:
                done, _ = await asyncio.wait(
                    active_tasks,
                    timeout=max(0.0, sleep_time),
                    return_when=asyncio.FIRST_COMPLETED,
                )
            except Exception:
                logger.exception("%s error in main loop wait", self)
                stop_event_wait_task.cancel()
                raise

            if self._stop_event.is_set():
                logger.debug("%s stop event set, exiting main loop", self)
                break

            stop_event_wait_task.cancel()

            if not done:
                logger.info("%s performing periodic WebSocket reconnection", self)
                await self._handle_reconnection()
                continue

            if self._msg_task in done and self._msg_task is not None:
                # Check if it failed
                exc = self._msg_task.exception()
                if exc:
                    logger.error("%s message processor failed: %s", self, exc)
                logger.info("%s restarting message processor", self)
                # Add a small delay to prevent tight loop if connection fails immediately
                await asyncio.sleep(0.1)
                self._msg_task = self._create_message_processor_task()

            if self._ws_task in done and self._ws_task is not None:
                # Check if it failed
                exc = self._ws_task.exception()
                if exc:
                    logger.error("%s websocket handler failed: %s", self, exc)
                logger.info("%s restarting websocket handler", self)
                # Add a small delay to prevent tight loop if connection fails immediately
                await asyncio.sleep(0.1)
                self._ws_task = self._create_websocket_handler_task()

    async def _cleanup(self) -> None:
        """Clean up resources."""
        tasks = [t for t in [self._msg_task, self._ws_task, self._new_ws_task] if t and not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        # Shutdown queues after tasks have finished so WebSocket close completes first
        self._raw_queue.shutdown()
        self._iterator_queue.shutdown()

    def get_time_since_last_update(self) -> dict[str, float | None]:
        """Get time since last update for each stream.

        Returns:
            Dict mapping stream names to time since last update in seconds,
            or None if no messages have been received yet.
        """
        now = time.monotonic()
        result: dict[str, float | None] = {}
        for stream, last_time in self._last_message_time.items():
            if last_time is None:
                result[stream] = None
            else:
                result[stream] = now - last_time
        return result

    def stop(self) -> None:
        """Stop streaming"""
        self._stop_event.set()

    def __str__(self) -> str:
        return f"BinanceWebsocketStreamer<{', '.join(self.streams)}>"

    # Enables async iteration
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
        if self._start_task and not self._start_task.done():
            with contextlib.suppress(Exception):  # already logged inside start()
                await self._start_task

    async def __anext__(self) -> dict[str, Any]:
        """Get the next message from the iterator queue."""
        try:
            return await self._iterator_queue.get()
        except asyncio.QueueShutDown:
            raise StopAsyncIteration from None
