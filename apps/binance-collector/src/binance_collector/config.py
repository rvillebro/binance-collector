from datetime import UTC, tzinfo
from typing import Any, cast
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, field_validator


class StreamConfig(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: str
    stream: str
    stale_timeout: float = 10.0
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
    streams: list[StreamConfig]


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
    endpoints: list[RestEndpointConfig]
