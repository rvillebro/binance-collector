from collections import Counter
from collections.abc import Iterable
from datetime import UTC, tzinfo
from typing import Any, cast
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, field_validator


def _check_unique(field: str, values: Iterable[str]) -> None:
    """Raise ValueError if any value appears more than once.

    Names pick the output directory and key the health state, and stream keys route
    messages, so a duplicate would mix two configs' data in one place.
    """
    duplicates = sorted(v for v, n in Counter(values).items() if n > 1)
    if duplicates:
        raise ValueError(f"duplicate {field}: {', '.join(duplicates)}")


class StreamConfig(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: str
    stream: str
    stale_timeout: float = 60.0
    file_pattern: str = "{name}/{dt}.jsonl.gz"
    dt_format: str = "%Y-%m-%d"
    dt_timezone: tzinfo = Field(default_factory=lambda: UTC)

    @field_validator("dt_timezone", mode="before")
    @classmethod
    def parse_timezone(cls, v: Any) -> tzinfo:
        if isinstance(v, str):
            return ZoneInfo(v)
        return cast(tzinfo, v)


class StreamCollectorConfig(BaseModel):
    base_url: str = "wss://data-stream.binance.vision"
    refresh_interval: float = 82800  # 23 hours
    timeout: float = 30
    connection_limit: int = 100
    connection_limit_per_host: int = 30
    streams: list[StreamConfig] = Field(min_length=1)

    @field_validator("streams")
    @classmethod
    def check_unique_streams(cls, v: list[StreamConfig]) -> list[StreamConfig]:
        _check_unique("stream name", (s.name for s in v))
        _check_unique("stream", (s.stream for s in v))
        return v


class RestEndpointConfig(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: str
    path: str
    start_delay: float = 0
    polling_interval: float = 3600
    file_pattern: str = "{name}/{dt}.jsonl.gz"
    dt_format: str = "%Y-%m-%d"
    dt_timezone: tzinfo = Field(default_factory=lambda: UTC)

    @field_validator("dt_timezone", mode="before")
    @classmethod
    def parse_timezone(cls, v: Any) -> tzinfo:
        if isinstance(v, str):
            return ZoneInfo(v)
        return cast(tzinfo, v)


class RestCollectorConfig(BaseModel):
    base_url: str = "https://api.binance.com"
    timeout: int = 30
    max_retries: int = 3
    exponential_base: int = 2
    connection_limit: int = 100
    connection_limit_per_host: int = 30
    endpoints: list[RestEndpointConfig] = Field(min_length=1)

    @field_validator("endpoints")
    @classmethod
    def check_unique_endpoints(cls, v: list[RestEndpointConfig]) -> list[RestEndpointConfig]:
        _check_unique("endpoint name", (e.name for e in v))
        return v
