import asyncio
import logging
import pathlib
import time
from datetime import UTC, datetime
from typing import Any

from binance_core import BinanceWebsocketStreamer

from binance_collector.collector.base import BaseCollector, to_json_line
from binance_collector.config import StreamCollectorConfig, StreamConfig
from binance_collector.file_handlers import DatetimeFileHandler

__all__ = ["StreamCollector", "StreamConfig"]

logger = logging.getLogger(__name__)

# Seconds between flushes. On @depth streams 10 s adds about 1% to total file size; every message adds about 10%.
FLUSH_INTERVAL = 10.0


def _event_time(payload: Any) -> datetime:
    """Return a payload's event time (``E``, in milliseconds), or the current time if it has none."""
    event_time_ms = payload.get("E") if isinstance(payload, dict) else None
    if isinstance(event_time_ms, (int, float)):
        try:
            return datetime.fromtimestamp(event_time_ms / 1000, tz=UTC)
        except (ValueError, OverflowError, OSError):
            logger.warning("Ignoring an impossible event time: %s", event_time_ms)
    return datetime.now(UTC)


class StreamCollector(BaseCollector):
    """Handles data collection from multiple streams and writing to separate files."""

    def __init__(
        self,
        streams: list[StreamConfig],
        out_dir: str | pathlib.Path,
        base_url: str = StreamCollectorConfig.model_fields["base_url"].default,
        refresh_interval: float = StreamCollectorConfig.model_fields["refresh_interval"].default,
        timeout: float = StreamCollectorConfig.model_fields["timeout"].default,
        connection_limit: int = StreamCollectorConfig.model_fields["connection_limit"].default,
        connection_limit_per_host: int = StreamCollectorConfig.model_fields["connection_limit_per_host"].default,
    ):
        if not streams:
            raise ValueError("StreamCollector needs at least one stream")
        super().__init__(
            out_dir=out_dir,
            timeout=timeout,
            connection_limit=connection_limit,
            connection_limit_per_host=connection_limit_per_host,
        )
        self.streams = streams
        self.base_url = base_url
        self.refresh_interval = refresh_interval
        self._stale_timeouts: dict[str, float] = {}
        self._last_writes: dict[str, float] = {}

        self._streamer: BinanceWebsocketStreamer | None = None

        for cfg in self.streams:
            self._register_file_handler(
                cfg.stream, cfg.name, cfg.file_pattern, cfg.dt_format, cfg.dt_timezone, FLUSH_INTERVAL
            )
            self._stale_timeouts[cfg.stream] = cfg.stale_timeout

    @property
    def streamer(self) -> BinanceWebsocketStreamer:
        """Get or create the Binance streamer."""
        if self._streamer is None:
            self._streamer = BinanceWebsocketStreamer(
                session=self.session,
                streams=[s.stream for s in self.streams],
                ws_base_url=self.base_url,
                ws_refresh_interval=float(self.refresh_interval),
            )
        return self._streamer

    def health_check(self) -> bool:
        """Check that every stream was written to within its stale_timeout.

        Until its first message is written, a stream is measured from the start of the collection.
        """
        now = time.monotonic()
        healthy = True
        for stream, stale_timeout in self._stale_timeouts.items():
            staleness = now - self._last_writes.get(stream, now)
            if staleness > stale_timeout:
                logger.error("Stream %s is stale: nothing written for %.0f s", stream, staleness)
                healthy = False
        return healthy

    def _parse(self, msg: dict[str, Any]) -> tuple[DatetimeFileHandler, datetime, bytes] | None:
        """Return where, under which time and what to write for a combined-stream message, or None to skip it."""
        stream_name = msg.get("stream")
        payload = msg.get("data")
        if not stream_name or payload is None:
            logger.warning("StreamCollector: Message missing 'stream' or 'data' field: %s", msg)
            return None

        file_handler = self.file_handlers.get(stream_name)
        if not file_handler:
            logger.warning("StreamCollector: No file handler for stream '%s', skipping message", stream_name)
            return None

        return file_handler, _event_time(payload), to_json_line(payload)

    async def collect(self) -> None:
        """Collect data from the multi-stream and route to appropriate file handlers.

        A bad message is logged and skipped; any other failure, including a failed write, is
        logged and raised, and so is the stream ending without a stop request.
        """
        start = time.monotonic()
        self._last_writes = {cfg.stream: start for cfg in self.streams}
        try:
            async with self.streamer:
                if self._stop_event.is_set():  # stopped before there was a streamer to stop
                    self.streamer.stop()
                # After a stop, this still writes the messages already received.
                async for msg in self.streamer:
                    try:
                        record = self._parse(msg)
                    except Exception:
                        logger.exception("StreamCollector message processing error")
                        continue
                    if record is not None:
                        file_handler, event_time, line = record
                        file_handler.write(event_time, line)
                        self._last_writes[msg["stream"]] = time.monotonic()
                        self.items_processed += 1
                        if self.items_processed % 100 == 0:
                            await asyncio.sleep(0)  # a backlog must not keep other tasks from running

            # The streamer ends iteration quietly when its own loop dies (its __aexit__
            # swallows the error), so a stream that ends without a stop request is a failure.
            if not self._stop_event.is_set():
                raise RuntimeError("Websocket stream ended without a stop request")

        except asyncio.CancelledError:
            logger.debug("StreamCollector cancelled")
            raise
        except Exception:
            logger.exception("StreamCollector error")
            raise
        finally:
            # Close aiohttp session and all file handlers
            if self._session:
                await self._session.close()
            self._close_handlers()

    async def stop(self) -> None:
        """Stop the data collection."""
        self._stop_event.set()
        if self._streamer:
            self._streamer.stop()
