import asyncio

import aiohttp
import pytest
from binance_core.websocket import BinanceWebsocketStreamer


@pytest.mark.live
@pytest.mark.asyncio
async def test_live_connection_receives_messages() -> None:
    """Connect to Binance with a real stream and verify messages are received."""
    streams = ["btcusdt@aggTrade"]
    async with aiohttp.ClientSession() as session:
        streamer = BinanceWebsocketStreamer(session=session, streams=streams)

        # Use a task to start the streamer
        start_task = asyncio.create_task(streamer.start())

        try:
            # Wait for at least one message with a timeout
            msg = await asyncio.wait_for(streamer.__anext__(), timeout=10.0)
            assert "stream" in msg
            assert msg["stream"] == "btcusdt@aggTrade"
            assert "data" in msg
        finally:
            streamer.stop()
            await start_task


@pytest.mark.live
@pytest.mark.asyncio
async def test_live_multiple_streams() -> None:
    """Subscribe to multiple streams and verify messages from each."""
    streams = ["btcusdt@depth@100ms", "ethusdt@depth@100ms"]
    async with aiohttp.ClientSession() as session:
        streamer = BinanceWebsocketStreamer(session=session, streams=streams)

        start_task = asyncio.create_task(streamer.start())

        received_streams = set()
        try:
            # Wait for messages from both streams
            for _ in range(10):  # Try up to 10 messages
                msg = await asyncio.wait_for(streamer.__anext__(), timeout=5.0)
                received_streams.add(msg["stream"])
                if len(received_streams) == 2:
                    break

            assert "btcusdt@depth@100ms" in received_streams
            assert "ethusdt@depth@100ms" in received_streams
        finally:
            streamer.stop()
            await start_task


@pytest.mark.live
@pytest.mark.asyncio
async def test_live_graceful_stop() -> None:
    """Start streaming, call stop(), and verify clean shutdown."""
    streams = ["btcusdt@aggTrade"]
    async with aiohttp.ClientSession() as session:
        streamer = BinanceWebsocketStreamer(session=session, streams=streams)

        start_task = asyncio.create_task(streamer.start())

        # Let it run for a bit
        await asyncio.sleep(1)

        streamer.stop()
        # await_for with timeout to ensure it doesn't hang
        await asyncio.wait_for(start_task, timeout=5.0)
        assert start_task.done()
