import asyncio
import json
import logging
import pathlib
from abc import ABC, abstractmethod
from datetime import tzinfo
from typing import Any, Self

import aiohttp

from binance_collector.file_handlers import DatetimeFileHandler

logger = logging.getLogger(__name__)


def to_json_line(data: Any) -> bytes:
    """Encode *data* as one compact line of JSON."""
    return json.dumps(data, separators=(",", ":")).encode() + b"\n"


class BaseCollector(ABC):
    """Abstract base class for data collectors."""

    def __init__(
        self,
        out_dir: str | pathlib.Path,
        timeout: float = 30.0,
        connection_limit: int = 100,
        connection_limit_per_host: int = 30,
    ):
        self.out_dir = pathlib.Path(out_dir)
        self.timeout = timeout
        self.connection_limit = connection_limit
        self.connection_limit_per_host = connection_limit_per_host

        self.items_processed = 0  # records written so far: REST responses or stream messages

        self._stop_event = asyncio.Event()
        self.file_handlers: dict[str, DatetimeFileHandler] = {}
        self._session: aiohttp.ClientSession | None = None

    @property
    def session(self) -> aiohttp.ClientSession:
        """Get or create the HTTP session with proper configuration."""
        if self._session is None:
            timeout = aiohttp.ClientTimeout(total=self.timeout, connect=10)
            connector = aiohttp.TCPConnector(
                limit=self.connection_limit,
                limit_per_host=self.connection_limit_per_host,
            )
            headers = {"User-Agent": "Binance-Collector/1.0 (Python aiohttp)"}
            self._session = aiohttp.ClientSession(timeout=timeout, connector=connector, headers=headers)
        return self._session

    @property
    def stopping(self) -> bool:
        """Whether the collector was asked to stop."""
        return self._stop_event.is_set()

    @property
    def total_bytes_written(self) -> int:
        """Get total bytes written across all file handlers."""
        return sum(handler.total_bytes_written for handler in self.file_handlers.values())

    def _register_file_handler(
        self,
        key: str,
        name: str,
        file_pattern: str,
        dt_format: str,
        dt_timezone: tzinfo,
        flush_interval: float,
    ) -> None:
        """Create a DatetimeFileHandler and register it under key in file_handlers."""
        formatted_file_pattern = file_pattern.format(name=name, dt="{dt}")
        filepath_pattern = self.out_dir / formatted_file_pattern
        self.file_handlers[key] = DatetimeFileHandler(
            filepath_pattern=str(filepath_pattern),
            dt_format=dt_format,
            dt_timezone=dt_timezone,
            flush_interval=flush_interval,
        )

    def _close_handlers(self) -> None:
        """Close all file handlers, then raise the first error, if any: the last data may be lost."""
        errors: list[Exception] = []
        for key, handler in self.file_handlers.items():
            try:
                handler.close()
            except Exception as e:
                logger.exception("Failed to close the file for '%s'", key)
                errors.append(e)
        if errors:
            raise errors[0]

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, _exc_type: Any, _exc_val: Any, _exc_tb: Any) -> None:
        await self.stop()

    @abstractmethod
    def health_check(self) -> bool:
        """Return False, and log why, if anything has gone too long without new data."""
        pass

    @abstractmethod
    async def collect(self) -> None:
        """Collect data from the source."""
        pass

    @abstractmethod
    async def stop(self) -> None:
        """Stop the data collection."""
        pass
