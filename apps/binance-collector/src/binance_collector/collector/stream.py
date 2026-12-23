import asyncio
import json
import logging
import pathlib
from datetime import UTC, datetime

from binance_core import BinanceWebsocketStreamer

from binance_collector.collector.base import BaseCollector
from binance_collector.config import StreamCollectorConfig, StreamConfig

__all__ = ["StreamCollector", "StreamConfig"]

logger = logging.getLogger(__name__)

# Seconds between flushes. On @depth streams 10 s adds about 1% to total file size; every message adds about 10%.
FLUSH_INTERVAL = 10.0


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
        """Check if all streams are healthy.

        Returns
        -------
        bool
            True if all streams are healthy, False otherwise.
        """
        stream_times = self.streamer.get_time_since_last_update()

        for stream, staleness in stream_times.items():
            if staleness is None:
                # Stream never received data and grace period ended
                logger.error("Stream %s never received data", stream)
                return False

            if staleness > self._stale_timeouts.get(stream, 10.0):
                logger.error(
                    "Stream %s stale: %.1fs since last update",
                    stream,
                    staleness,
                )
                return False
        return True

    async def collect(self) -> None:
        """Collect data from the multi-stream and route to appropriate file handlers.

        A bad message is logged and skipped; any other failure is logged and raised,
        including the stream ending without a stop request.
        """
        try:
            async with self.streamer:
                # The streamer queues messages meanwhile, so a slow repair loses nothing.
                for handler in self.file_handlers.values():
                    if self._stop_event.is_set():
                        break
                    await asyncio.to_thread(handler.prepare, datetime.now(UTC))
                async for msg in self.streamer:
                    if self._stop_event.is_set():
                        break
                    try:
                        # Extract stream name and raw payload from combined format
                        stream_name = msg.get("stream")
                        raw_payload = msg.get("data")

                        if not stream_name or raw_payload is None:
                            logger.warning(
                                "StreamCollector: Message missing 'stream' or 'data' field: %s",
                                msg,
                            )
                            continue

                        file_handler = self.file_handlers.get(stream_name)
                        if not file_handler:
                            logger.warning(
                                "StreamCollector: No file handler for stream '%s', skipping message",
                                stream_name,
                            )
                            continue

                        if not isinstance(raw_payload, dict):
                            logger.warning(
                                "StreamCollector: Unexpected payload type for stream '%s': %s",
                                stream_name,
                                type(raw_payload).__name__,
                            )
                            continue

                        # Extract timestamp from raw payload (E field = event time in milliseconds)
                        event_time_ms = raw_payload.get("E")
                        if not isinstance(event_time_ms, (int, float)):
                            logger.warning(
                                "StreamCollector: Message missing 'E' field (event time) for stream '%s': %s",
                                stream_name,
                                raw_payload,
                            )
                            continue
                        event_time = datetime.fromtimestamp(event_time_ms / 1000, tz=UTC)

                        # Save raw payload as JSONL (maintaining compatibility)
                        json_line = json.dumps(raw_payload) + "\n"
                        file_handler.write(event_time, json_line.encode("utf-8"))
                        self.items_processed += 1

                    except Exception:
                        logger.exception("StreamCollector message processing error")
                        continue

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
