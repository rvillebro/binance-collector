from collections.abc import Callable
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import aiohttp
import pytest


@pytest.fixture
def mock_ws_response() -> AsyncMock:
    """Mock aiohttp.ClientWebSocketResponse with controllable message iteration."""
    mock_ws = AsyncMock(spec=aiohttp.ClientWebSocketResponse)
    mock_ws.close = AsyncMock()
    # Default behavior: empty iterator
    mock_ws.__aiter__.return_value = []
    return mock_ws


@pytest.fixture
def mock_session(mock_ws_response: AsyncMock) -> MagicMock:
    """Mock aiohttp.ClientSession."""
    session = MagicMock(spec=aiohttp.ClientSession)
    session.ws_connect = AsyncMock(return_value=mock_ws_response)
    return session


@pytest.fixture
def message_factory() -> Callable[[str, dict[str, Any]], MagicMock]:
    """Helper to create valid Binance stream messages."""

    def _create_message(stream: str, data: dict[str, Any]) -> MagicMock:
        msg = MagicMock(spec=aiohttp.WSMessage)
        msg.type = aiohttp.WSMsgType.TEXT
        payload = {"stream": stream, "data": data}
        msg.json.return_value = payload
        return msg

    return _create_message
