import asyncio
import json
import logging
import math
import pathlib
import time
from collections.abc import Awaitable
from datetime import UTC, datetime
from typing import Any

import aiohttp

from binance_collector.collector.base import BaseCollector, to_json_line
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
MAX_RETRY_AFTER = 3 * 24 * 3600.0  # Binance's longest ban

# After a pause, endpoints resume this many seconds apart. Many may be due by then, and
# polling them all at once could go straight over the limit again.
RESUME_SPACING = 5.0

# Well above Binance's largest response, exchangeInfo for every symbol, at about 18 MB.
MAX_RESPONSE_BYTES = 64 * 1024 * 1024


def parse_retry_after(value: str | None) -> float:
    """Return the seconds to wait from a Retry-After header.

    Falls back to DEFAULT_RETRY_AFTER if the header is absent or not a number, and is capped at
    MAX_RETRY_AFTER so a wrong value can't stop collection for good.
    """
    if value is None:
        return DEFAULT_RETRY_AFTER
    try:
        seconds = float(value)
    except ValueError:
        # Retry-After may also be an HTTP-date; we don't parse that form.
        return DEFAULT_RETRY_AFTER
    return min(max(0.0, seconds), MAX_RETRY_AFTER) if math.isfinite(seconds) else DEFAULT_RETRY_AFTER


async def read_json(response: aiohttp.ClientResponse) -> Any:
    """Decode a JSON body, whatever its Content-Type. Raises ResponseTooLargeError past MAX_RESPONSE_BYTES."""
    body = bytearray()
    async for chunk in response.content.iter_any():
        body += chunk
        if len(body) > MAX_RESPONSE_BYTES:
            raise ResponseTooLargeError(f"response is over {MAX_RESPONSE_BYTES} bytes")
    return json.loads(body)


class ResponseTooLargeError(Exception):
    """A response too large to keep; asking again would not help."""


class RestCollector(BaseCollector):
    """Handles data collection from multiple REST endpoints and writing to separate files."""

    def __init__(
        self,
        endpoints: list[RestEndpointConfig],
        out_dir: str | pathlib.Path,
        base_url: str = RestCollectorConfig.model_fields["base_url"].default,
        timeout: float = RestCollectorConfig.model_fields["timeout"].default,
        max_retries: int = RestCollectorConfig.model_fields["max_retries"].default,
        exponential_base: int = RestCollectorConfig.model_fields["exponential_base"].default,
    ) -> None:
        if not endpoints:
            raise ValueError("RestCollector needs at least one endpoint")
        super().__init__(
            out_dir=out_dir,
            timeout=timeout,
        )
        self.endpoints = endpoints
        self.base_url = base_url
        self.max_retries = max_retries
        self.exponential_base = exponential_base

        self._max_poll_duration = self._worst_case_poll_duration()
        self._last_poll_times: dict[str, float] = {}
        self._active_endpoints: dict[str, bool] = {}
        # When each endpoint may poll again after a rate limit or ban, which apply to all of them.
        self._resume_times: dict[str, float] = {}

        for ep in self.endpoints:
            self._register_file_handler(ep.name, ep.name, ep.file_pattern, ep.dt_format, ep.dt_timezone, FLUSH_INTERVAL)

    def _worst_case_poll_duration(self) -> float:
        """Longest one _poll_endpoint call can take, pauses aside: every attempt times out and is retried."""
        requests = (self.max_retries + 1) * self.timeout
        waits = sum(float(self.exponential_base**i) for i in range(self.max_retries))
        return requests + waits

    def health_check(self) -> bool:
        """Check that every endpoint was polled successfully within its expected time.

        A pause for a rate limit or ban doesn't count: restarting would only poll into it.
        """
        current_time = time.monotonic()
        for ep in self.endpoints:
            last_time = self._last_poll_times.get(ep.name)

            if last_time is None:
                logger.error("Endpoint %s stale: never started", ep.name)
                return False

            staleness = current_time - max(last_time, self._resume_times.get(ep.name, last_time))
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
            while not self._stop_event.is_set():
                iter_start = time.monotonic()
                response_data = await self._poll_endpoint(endpoint)
                if response_data is not None:
                    self._last_poll_times[endpoint.name] = time.monotonic()
                    response_time = datetime.now(UTC)
                    file_handler.write(response_time, to_json_line(response_data))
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
            if await self._stopped_while_paused(endpoint):
                return None
            try:
                async with self.session.get(url) as response:
                    if 200 <= response.status < 300:
                        return await read_json(response)

                    if response.status in (418, 429):  # banned, or about to be
                        self._pause(response.status, parse_retry_after(response.headers.get("Retry-After")))
                        continue
                    if 500 <= response.status < 600:
                        delay = float(self.exponential_base**attempt)
                    else:
                        logger.warning(
                            "Endpoint '%s' failed with status %d: %s", endpoint.name, response.status, response.reason
                        )
                        return None

            except ResponseTooLargeError as e:
                logger.error("Dropping the response for endpoint '%s': %s", endpoint.name, e)
                return None
            except (TimeoutError, aiohttp.ClientError, ValueError) as e:
                # ValueError covers a 2xx body that is not valid JSON (json.JSONDecodeError, UnicodeDecodeError).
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

    def _pause(self, status: int, seconds: float) -> None:
        """Pause every endpoint for *seconds*, then let them resume one after the other."""
        logger.warning("Rate limited (status %d), pausing every endpoint for %.0f s", status, seconds)
        resume = time.monotonic() + seconds
        for i, ep in enumerate(self.endpoints):
            self._resume_times[ep.name] = max(resume + i * RESUME_SPACING, self._resume_times.get(ep.name, 0.0))

    async def _stopped_while_paused(self, endpoint: RestEndpointConfig) -> bool:
        """Wait for any pause to end; return True if the collector is stopped meanwhile."""
        while (delay := self._resume_times.get(endpoint.name, 0.0) - time.monotonic()) > 0:
            if await self._wait_unless_stopped(delay):
                return True
        return False

    async def _wait_unless_stopped(self, delay: float) -> bool:
        """Wait *delay* seconds; return True early if the collector is stopped meanwhile."""
        return await wait_with_timeout(self._stop_event.wait(), delay)

    async def stop(self) -> None:
        """Stop the data collection."""
        self._stop_event.set()
