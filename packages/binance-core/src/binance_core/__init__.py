import importlib.metadata

from binance_core.websocket import BinanceWebsocketStreamer

__all__ = ["BinanceWebsocketStreamer"]

__version__ = importlib.metadata.version("binance-core")
