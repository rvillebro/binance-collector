import re
from collections import Counter
from collections.abc import Iterable
from datetime import UTC, tzinfo
from typing import Annotated, Any
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from pydantic import AfterValidator, BaseModel, BeforeValidator, ConfigDict, Field


def _check_unique(field: str, values: Iterable[str]) -> None:
    """Raise ValueError if any value appears more than once.

    Names pick the output directory and key the health state, and stream keys route
    messages, so a duplicate would mix two configs' data in one place.
    """
    duplicates = sorted(v for v, n in Counter(values).items() if n > 1)
    if duplicates:
        raise ValueError(f"duplicate {field}: {', '.join(duplicates)}")


def _check_name(name: str) -> str:
    if name in {".", ".."} or re.search(r"[/\\{}]", name):
        raise ValueError("must work as a file name: no '/', '\\', '{' or '}'")
    return name


def _check_file_pattern(pattern: str) -> str:
    if "{name}" not in pattern:
        raise ValueError("must contain {name}, or several streams or endpoints could write to the same file")
    if re.search(r"[{}]", pattern.replace("{name}", "").replace("{dt}", "")):
        raise ValueError("may only contain the placeholders {name} and {dt}")
    return pattern


def _parse_timezone(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    try:
        return ZoneInfo(value)
    except (KeyError, ValueError, OSError):  # an unknown zone is a KeyError, which pydantic would not report
        raise ValueError(f"unknown time zone: {value}") from None


def _check_url(*schemes: str) -> AfterValidator:
    def check(url: str) -> str:
        parts = urlsplit(url)
        if parts.scheme not in schemes or not parts.hostname:
            raise ValueError(f"must be a {' or '.join(schemes)} URL with a host")
        return url.rstrip("/")

    return AfterValidator(check)


NonEmpty = Annotated[str, Field(min_length=1)]
Seconds = Annotated[float, Field(gt=0, allow_inf_nan=False)]


class _Config(BaseModel):
    # Unknown fields are most likely typos, which would otherwise silently fall back to a default.
    model_config = ConfigDict(extra="forbid", arbitrary_types_allowed=True)


class _OutputConfig(_Config):
    """What a stream and an endpoint have in common: which files its data goes to."""

    name: Annotated[NonEmpty, AfterValidator(_check_name)]
    file_pattern: Annotated[str, AfterValidator(_check_file_pattern)] = "{name}/{dt}.jsonl.gz"
    dt_format: NonEmpty = "%Y-%m-%d"
    dt_timezone: Annotated[tzinfo, BeforeValidator(_parse_timezone)] = UTC


class StreamConfig(_OutputConfig):
    stream: NonEmpty
    stale_timeout: Seconds = 60.0


def _check_streams(streams: list[StreamConfig]) -> list[StreamConfig]:
    _check_unique("stream name", (s.name for s in streams))
    _check_unique("stream", (s.stream for s in streams))
    return streams


class StreamCollectorConfig(_Config):
    base_url: Annotated[str, _check_url("ws", "wss")] = "wss://data-stream.binance.vision"
    refresh_interval: Seconds = 82800  # 23 hours
    timeout: Seconds = 30
    streams: Annotated[list[StreamConfig], Field(min_length=1), AfterValidator(_check_streams)]


class RestEndpointConfig(_OutputConfig):
    path: NonEmpty
    start_delay: Annotated[float, Field(ge=0, allow_inf_nan=False)] = 0
    polling_interval: Seconds = 3600


def _check_endpoints(endpoints: list[RestEndpointConfig]) -> list[RestEndpointConfig]:
    _check_unique("endpoint name", (e.name for e in endpoints))
    return endpoints


class RestCollectorConfig(_Config):
    base_url: Annotated[str, _check_url("http", "https")] = "https://api.binance.com"
    timeout: Seconds = 30
    max_retries: Annotated[int, Field(ge=0)] = 3
    exponential_base: Annotated[int, Field(ge=1)] = 2
    endpoints: Annotated[list[RestEndpointConfig], Field(min_length=1), AfterValidator(_check_endpoints)]
