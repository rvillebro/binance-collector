import asyncio
import gzip
import json
import logging
from datetime import UTC, datetime
from pathlib import Path

import pytest
from binance_collector.collector.rest import RestCollector
from binance_collector.collector.stream import StreamCollector
from binance_collector.config import RestEndpointConfig, StreamConfig

logger = logging.getLogger(__name__)


@pytest.mark.live
class TestLiveRestCollector:
    """Live integration tests for REST data collection pipeline."""

    @pytest.mark.asyncio
    async def test_live_rest_ticker_collection(self, temp_output_dir: Path) -> None:
        """Test complete flow against real Binance REST API."""
        endpoints = [
            RestEndpointConfig(
                name="ticker",
                path="api/v3/ticker/price?symbol=BTCUSDT",
                polling_interval=0.5,
            )
        ]

        async with RestCollector(endpoints=endpoints, out_dir=temp_output_dir) as collector:
            # Run collection
            collect_task = asyncio.create_task(collector.collect())

            # Wait for at least 3 data points (with timeout)
            for _ in range(100):  # 10 seconds max
                if collector.processed_requests >= 3:
                    break
                await asyncio.sleep(0.1)

            await collector.stop()
            await collect_task

        # Verify files were created
        date_str = datetime.now(UTC).strftime("%Y-%m-%d")
        output_file = temp_output_dir / "ticker" / f"{date_str}.jsonl.gz"

        assert output_file.exists(), f"Expected output file at {output_file}"

        # Verify content
        with gzip.open(output_file, "rt") as f:
            lines = f.readlines()
            # We expect at least 3 requests
            assert len(lines) >= 3, f"Expected at least 3 data points, got {len(lines)}"

            for line in lines:
                data = json.loads(line)
                assert data["symbol"] == "BTCUSDT"
                assert "price" in data


@pytest.mark.live
class TestLiveStreamCollector:
    """Live integration tests for WebSocket stream collection pipeline."""

    @pytest.mark.asyncio
    async def test_live_stream_aggtrade_collection(self, temp_output_dir: Path) -> None:
        """Test complete flow against real Binance WebSocket API."""
        streams = [StreamConfig(name="btc", stream="btcusdt@aggTrade")]

        async with StreamCollector(
            streams=streams,
            refresh_interval=3600,
            out_dir=temp_output_dir,
        ) as collector:
            # Run collection
            collect_task = asyncio.create_task(collector.collect())

            # Wait for at least 3 messages (with timeout)
            for _ in range(100):  # 10 seconds max
                if collector.processed_messages >= 3:
                    break
                await asyncio.sleep(0.1)

            await collector.stop()
            await collect_task

        # Verify output files
        date_str = datetime.now(UTC).strftime("%Y-%m-%d")
        output_file = temp_output_dir / "btc" / f"{date_str}.jsonl.gz"

        assert output_file.exists(), f"Expected output file at {output_file}"

        # Verify content
        with gzip.open(output_file, "rt") as f:
            lines = f.readlines()
            # BTCUSDT aggTrade is usually high volume
            assert len(lines) >= 3, f"Expected at least 3 messages, got {len(lines)}"

            for line in lines:
                data = json.loads(line)
                # Binance aggTrade format: {"e":"aggTrade","E":123,"s":"BTCUSDT",...}
                assert data["s"] == "BTCUSDT"
                assert data["e"] == "aggTrade"
                assert "p" in data  # price
                assert "q" in data  # quantity

                assert "E" in data  # event time
