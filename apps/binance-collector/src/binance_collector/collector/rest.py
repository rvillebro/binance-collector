import asyncio
import json
import logging
import pathlib
import time
from collections.abc import Awaitable
from datetime import UTC, datetime
from typing import Any

import aiohttp

from binance_collector.collector.base import BaseCollector
from binance_collector.config import RestCollectorConfig, RestEndpointConfig

__all__ = ["RestCollector", "RestEndpointConfig"]

logger = logging.getLogger(__name__)


async def wait_with_timeout(fut: Awaitable[Any], timeout: float) -> bool:
    """Wait for *fut*; return True if it completed within *timeout* seconds, False if it timed out."""
    try:
        await asyncio.wait_for(fut, timeout=timeout)
    except TimeoutError:
        return False
    return True


FLUSH_INTERVAL = 0.0  # flush every response: polls are infrequent, so it costs almost nothing

DEFAULT_RETRY_AFTER = 60.0
MAX_RETRY_AFTER = 300.0


def parse_retry_after(value: str | None) -> float:
    """Return the seconds to wait from a Retry-After header.

    Falls back to DEFAULT_RETRY_AFTER if the header is absent or not a number, and is capped at
    MAX_RETRY_AFTER so the health check can bound how long one poll may take.
    """
    if value is None:
        return DEFAULT_RETRY_AFTER
    try:
        return min(max(0.0, float(value)), MAX_RETRY_AFTER)
    except ValueError:
        # Retry-After may also be an HTTP-date; we don't parse that form.
        return DEFAULT_RETRY_AFTER


class RestCollector(BaseCollector):
    """Handles data collection from multiple REST endpoints and writing to separate files."""

    def __init__(
        self,
        endpoints: list[RestEndpointConfig],
        out_dir: str | pathlib.Path,
        base_url: str = RestCollectorConfig.model_fields["base_url"].default,
        timeout: int = RestCollectorConfig.model_fields["timeout"].default,
        max_retries: int = RestCollectorConfig.model_fields["max_retries"].default,
        exponential_base: int = RestCollectorConfig.model_fields["exponential_base"].default,
        connection_limit: int = RestCollectorConfig.model_fields["connection_limit"].default,
        connection_limit_per_host: int = RestCollectorConfig.model_fields["connection_limit_per_host"].default,
    ) -> None:
        if not endpoints:
            raise ValueError("RestCollector needs at least one endpoint")
        super().__init__(
            out_dir=out_dir,
            timeout=timeout,
            connection_limit=connection_limit,
            connection_limit_per_host=connection_limit_per_host,
        )
        self.endpoints = endpoints
        self.base_url = base_url
        self.max_retries = max_retries
        self.exponential_base = exponential_base

        self._max_poll_duration = self._worst_case_poll_duration()
        self._last_poll_times: dict[str, float] = {}
        self._active_endpoints: dict[str, bool] = {}

        for ep in self.endpoints:
            self._register_file_handler(ep.name, ep.name, ep.file_pattern, ep.dt_format, ep.dt_timezone, FLUSH_INTERVAL)

    def _worst_case_poll_duration(self) -> float:
        """Longest one _poll_endpoint call can take: every attempt times out and every retry waits its longest.

        A retry waits either the exponential backoff or a capped Retry-After, whichever applies.
        """
        requests = (self.max_retries + 1) * self.timeout
        waits = sum(max(float(self.exponential_base**i), MAX_RETRY_AFTER) for i in range(self.max_retries))
        return requests + waits

    def health_check(self) -> bool:
        """Check if all endpoints are healthy.

        Returns
        -------
        bool
            True if all endpoints are healthy, False otherwise.
        """
        current_time = time.monotonic()
        for ep in self.endpoints:
            last_time = self._last_poll_times.get(ep.name)

            if last_time is None:
                logger.error("Endpoint %s stale: never started", ep.name)
                return False

            staleness = current_time - last_time
            if not self._active_endpoints.get(ep.name, False):
                threshold = 2 * ep.start_delay + 60
            else:
                threshold = 2 * ep.polling_interval + self._max_poll_duration + 60

            if staleness > threshold:
                logger.error(
                    "Endpoint %s stale: %.1fs since last update (threshold: %.1fs)",
                    ep.name,
                    staleness,
                    threshold,
                )
                return False
        return True

    async def collect(self) -> None:
        """Collect data from REST endpoints and route to appropriate file handlers.

        Returns once every endpoint has stopped. If any endpoint fails, the others are
        cancelled and its exception is raised, so the service fails as a whole.
        """
        polling_tasks = [
            asyncio.create_task(self._collect_endpoint(ep), name=f"poll-{ep.name}") for ep in self.endpoints
        ]
        try:
            done, _ = await asyncio.wait(polling_tasks, return_when=asyncio.FIRST_EXCEPTION)
            for task in done:
                if not task.cancelled() and (error := task.exception()) is not None:
                    raise error
        except asyncio.CancelledError:
            logger.debug("RestCollector cancelled")
            raise
        finally:
            for task in polling_tasks:
                task.cancel()
            await asyncio.gather(*polling_tasks, return_exceptions=True)
            if self._session is not None:
                await self._session.close()
            self._close_handlers()

    async def _collect_endpoint(self, endpoint: RestEndpointConfig) -> None:
        """Collect data from a single endpoint with optional initial delay for spreading calls."""
        self._last_poll_times[endpoint.name] = time.monotonic()
        if endpoint.start_delay > 0 and await wait_with_timeout(self._stop_event.wait(), endpoint.start_delay):
            return
        self._active_endpoints[endpoint.name] = True
        try:
            file_handler = self.file_handlers.get(endpoint.name)
            if not file_handler:
                raise ValueError(f"No file handler found for endpoint '{endpoint.name}' ('{endpoint.path}')")
            await asyncio.to_thread(file_handler.prepare, datetime.now(UTC))
            while not self._stop_event.is_set():
                iter_start = time.monotonic()
                response_data = await self._poll_endpoint(endpoint)
                if response_data is not None:
                    self._last_poll_times[endpoint.name] = time.monotonic()
                    response_time = datetime.now(UTC)
                    json_line = json.dumps(response_data) + "\n"
                    file_handler.write(response_time, json_line.encode("utf-8"))
                    self.items_processed += 1

                wait_time = endpoint.polling_interval - (time.monotonic() - iter_start)
                if await wait_with_timeout(self._stop_event.wait(), max(0, wait_time)):
                    break
        except asyncio.CancelledError:
            logger.debug(
                "RestCollector endpoint '%s' ('%s') cancelled",
                endpoint.name,
                endpoint.path,
            )
            raise
        except Exception:
            logger.exception(
                "RestCollector endpoint '%s' ('%s') error",
                endpoint.name,
                endpoint.path,
            )
            raise

    async def _poll_endpoint(self, endpoint: RestEndpointConfig) -> Any | None:
        """Poll a single endpoint with retry logic and return the decoded JSON response.

        Returns None if every attempt failed. A valid empty body (``[]`` or ``{}``) is returned as is.
        """
        url = f"{self.base_url}/{endpoint.path}"

        for attempt in range(self.max_retries + 1):
            try:
                async with self.session.get(url) as response:
                    if 200 <= response.status < 300:
                        return await response.json()

                    if response.status == 429:
                        delay = parse_retry_after(response.headers.get("Retry-After"))
                    elif 500 <= response.status < 600:
                        delay = float(self.exponential_base**attempt)
                    else:
                        logger.warning(
                            "REST request failed with status %d: %s",
                            response.status,
                            response.reason,
                        )
                        return None

            except (TimeoutError, aiohttp.ClientError, ValueError) as e:
                # ValueError covers a 2xx body that is not valid JSON (json.JSONDecodeError).
                delay = float(self.exponential_base**attempt)
                logger.warning(
                    "Request error for endpoint '%s' (attempt %d/%d): %s",
                    endpoint.name,
                    attempt + 1,
                    self.max_retries + 1,
                    str(e),
                )

            if attempt < self.max_retries:
                logger.warning(
                    "Retrying endpoint '%s' (attempt %d/%d) after %.1f seconds",
                    endpoint.name,
                    attempt + 1,
                    self.max_retries + 1,
                    delay,
                )
                if await self._wait_unless_stopped(delay):
                    return None

        return None

    async def _wait_unless_stopped(self, delay: float) -> bool:
        """Wait *delay* seconds before a retry; return True early if the collector is stopped meanwhile."""
        return await wait_with_timeout(self._stop_event.wait(), delay)

    async def stop(self) -> None:
        """Stop the data collection."""
        self._stop_event.set()
