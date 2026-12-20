import asyncio
import logging
import pathlib
import sys
from typing import Annotated

import typer
from pydantic import BaseModel, ValidationError
from rich.console import Console
from rich.markup import escape

from binance_collector.collector.base import BaseCollector
from binance_collector.collector.rest import RestCollector
from binance_collector.collector.stream import StreamCollector
from binance_collector.config import RestCollectorConfig, StreamCollectorConfig
from binance_collector.logging_setup import setup_logging
from binance_collector.runner import RunProfile, run

logger = logging.getLogger(__name__)

app = typer.Typer(
    name="binance-collector",
    help="🚀 Binance Data Collector CLI",
    rich_markup_mode="markdown",
)

ConfigPath = Annotated[
    pathlib.Path,
    typer.Argument(
        exists=True,
        file_okay=True,
        dir_okay=False,
        readable=True,
        help="path to JSON configuration file",
    ),
]

OutDir = Annotated[
    pathlib.Path,
    typer.Option(
        "--out-dir",
        "-o",
        file_okay=False,
        dir_okay=True,
        writable=True,
        help="Directory to save collected data",
        default_factory=pathlib.Path.cwd,
    ),
]


@app.command(name="rest")
def collect_rest(config_path: ConfigPath, out_dir: OutDir) -> None:
    """
    **🚀 Binance REST API Data Collector**

    Collect cryptocurrency data from multiple Binance REST API endpoints with configurable polling intervals.

    * Data is saved as compressed JSONL files with automatic endpoint- and datetime-based organization.

    * Use Ctrl+C for graceful shutdown.
    """
    console = _start_logging()
    config = _load_config(RestCollectorConfig, config_path)
    collector = RestCollector(**config.model_dump(exclude={"endpoints"}), endpoints=config.endpoints, out_dir=out_dir)

    endpoints = collector.endpoints
    profile = RunProfile(
        title="Starting REST API Polling",
        starting_status="Starting REST API data collection...",
        activity=f"Polling {len(endpoints)} endpoints",
        startup_log=f"Collecting {len(endpoints)} endpoints: "
        + ", ".join(f"{e.name} ({e.polling_interval}s)" for e in endpoints),
        items_heading="Endpoints",
        item_lines=[f"[cyan]{escape(e.name)}[/cyan] ({e.polling_interval}s)" for e in endpoints],
        noun="requests",
        rate_label="req/sec",
    )
    _run(collector, profile, out_dir, console)


@app.command(name="stream")
def collect_stream(config_path: ConfigPath, out_dir: OutDir) -> None:
    """
    **🚀 Binance Stream Data Collector**

    Collect real-time cryptocurrency data from multiple Binance WebSocket streams simultaneously.

    * Data is saved as compressed JSONL files with automatic stream- and datetime-based organization.

    * Use Ctrl+C for graceful shutdown.
    """
    console = _start_logging()
    config = _load_config(StreamCollectorConfig, config_path)
    collector = StreamCollector(**config.model_dump(exclude={"streams"}), streams=config.streams, out_dir=out_dir)

    streams = collector.streams
    profile = RunProfile(
        title="Starting Stream Collection",
        starting_status="Starting multi-stream data collection...",
        activity=f"Collecting {len(streams)} streams",
        startup_log=f"Collecting {len(streams)} streams: " + ", ".join(s.name for s in streams),
        items_heading="Streams",
        item_lines=[f"[cyan]{escape(s.name)}[/cyan]" for s in streams],
        noun="messages",
        rate_label="msg/sec",
        extra_banner_lines=[
            f"⏱️ [bold]Websocket refresh interval:[/bold] {collector.refresh_interval / 3600:.1f} hours",
        ],
    )
    _run(collector, profile, out_dir, console)


def _start_logging() -> Console | None:
    """Set up logging; return a Console when attached to a terminal, else None (e.g. under systemd)."""
    console = Console() if sys.stderr.isatty() else None
    setup_logging(console)
    return console


def _load_config[ConfigT: BaseModel](model: type[ConfigT], config_path: pathlib.Path) -> ConfigT:
    """Read and validate a JSON config file, exiting with code 1 if it is unreadable or invalid."""
    try:
        return model.model_validate_json(config_path.read_bytes())
    except ValidationError as e:
        logger.error("Invalid config: %s", e)
        raise typer.Exit(code=1) from e
    except Exception as e:
        logger.error("Failed to load or parse config file: %s", e)
        raise typer.Exit(code=1) from e


def _run(collector: BaseCollector, profile: RunProfile, out_dir: pathlib.Path, console: Console | None) -> None:
    """Run the collector; exit with code 1 if it failed, so systemd's Restart= can act."""
    try:
        asyncio.run(run(collector, profile, out_dir, console))
    except Exception as e:
        logger.critical("Collection failed, exiting: %r", e)
        raise typer.Exit(code=1) from e


if __name__ == "__main__":
    app()
