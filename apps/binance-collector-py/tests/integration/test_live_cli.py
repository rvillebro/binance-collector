import asyncio
import gzip
import json
import pathlib
from datetime import UTC, datetime
from unittest.mock import patch

import pytest
from binance_collector.cli import app
from binance_collector.collector.rest import RestCollector
from binance_collector.collector.stream import StreamCollector
from typer.testing import CliRunner

runner = CliRunner()


@pytest.fixture
def live_stream_config(tmp_path: pathlib.Path) -> pathlib.Path:
    config_path = tmp_path / "live_stream_config.json"
    config_data = {
        "refresh_interval": 3600,
        "streams": [{"name": "btc_live", "stream": "btcusdt@aggTrade", "file_pattern": "{name}/{dt}.jsonl.gz"}],
    }
    config_path.write_text(json.dumps(config_data))
    return config_path


@pytest.fixture
def live_rest_config(tmp_path: pathlib.Path) -> pathlib.Path:
    config_path = tmp_path / "live_rest_config.json"
    config_data = {
        "endpoints": [
            {
                "name": "ticker_live",
                "path": "api/v3/ticker/price?symbol=BTCUSDT",
                "polling_interval": 0.5,
                "file_pattern": "{name}/{dt}.jsonl.gz",
            }
        ]
    }
    config_path.write_text(json.dumps(config_data))
    return config_path


# Store original methods
ORIGINAL_STREAM_COLLECT = StreamCollector.collect
ORIGINAL_REST_COLLECT = RestCollector.collect


async def auto_stop_collect_stream(self: StreamCollector) -> None:
    """Real collection that stops after receiving some messages."""
    task = asyncio.create_task(ORIGINAL_STREAM_COLLECT(self))

    # Wait for at least 2 messages or timeout
    for _ in range(100):  # 10 seconds max
        if self.processed_messages >= 2:
            break
        await asyncio.sleep(0.1)

    await self.stop()
    try:
        await asyncio.wait_for(task, timeout=5.0)
    except TimeoutError:
        task.cancel()


async def auto_stop_collect_rest(self: RestCollector) -> None:
    """Real collection that stops after receiving some requests."""
    task = asyncio.create_task(ORIGINAL_REST_COLLECT(self))

    # Wait for at least 2 requests or timeout
    for _ in range(100):  # 10 seconds max
        if self.processed_requests >= 2:
            break
        await asyncio.sleep(0.1)

    await self.stop()
    try:
        await asyncio.wait_for(task, timeout=5.0)
    except TimeoutError:
        task.cancel()


@pytest.mark.live
def test_live_collect_stream_cli(live_stream_config: pathlib.Path, temp_output_dir: pathlib.Path) -> None:
    """Test live stream collection via CLI."""
    with patch.object(StreamCollector, "collect", autospec=True, side_effect=auto_stop_collect_stream):
        result = runner.invoke(app, ["stream", str(live_stream_config), "--out-dir", str(temp_output_dir)])

        assert result.exit_code == 0

        # Verify data was actually written
        date_str = datetime.now(UTC).strftime("%Y-%m-%d")
        output_file = temp_output_dir / "btc_live" / f"{date_str}.jsonl.gz"

        assert output_file.exists()
        with gzip.open(output_file, "rt") as f:
            lines = f.readlines()
            assert len(lines) >= 1
            data = json.loads(lines[0])
            assert data["s"] == "BTCUSDT"


@pytest.mark.live
def test_live_collect_rest_cli(live_rest_config: pathlib.Path, temp_output_dir: pathlib.Path) -> None:
    """Test live REST collection via CLI."""
    with patch.object(RestCollector, "collect", autospec=True, side_effect=auto_stop_collect_rest):
        result = runner.invoke(app, ["rest", str(live_rest_config), "-o", str(temp_output_dir)])

        assert result.exit_code == 0

        # Verify data was actually written
        date_str = datetime.now(UTC).strftime("%Y-%m-%d")
        output_file = temp_output_dir / "ticker_live" / f"{date_str}.jsonl.gz"

        assert output_file.exists()
        with gzip.open(output_file, "rt") as f:
            lines = f.readlines()
            assert len(lines) >= 1
            data = json.loads(lines[0])
            assert data["symbol"] == "BTCUSDT"
            assert "price" in data
