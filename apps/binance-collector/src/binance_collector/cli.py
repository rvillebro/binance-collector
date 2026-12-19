import asyncio
import logging
import pathlib
import sys
import time
from typing import Annotated, Any

import typer
from pydantic import ValidationError
from rich.console import Console
from sd_notify import AsyncWatchdog, SystemdManager

from binance_collector.collector.rest import RestCollector
from binance_collector.collector.stream import StreamCollector
from binance_collector.config import RestCollectorConfig, StreamCollectorConfig
from binance_collector.helpers import (
    SystemdStatus,
    datetime_now,
    format_bytes,
    format_elapsed_time,
    print_end_message,
    register_signal_handlers,
    setup_logging,
)

logger = logging.getLogger(__name__)

app = typer.Typer(
    name="binance-collector",
    help="🚀 Binance Data Collector CLI",
    rich_markup_mode="markdown",
)


@app.command(name="rest")
def collect_rest(
    config_path: Annotated[
        pathlib.Path,
        typer.Argument(
            exists=True,
            file_okay=True,
            dir_okay=False,
            readable=True,
            help="path to JSON configuration file",
        ),
    ],
    out_dir: Annotated[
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
    ],
) -> None:
    """
    **🚀 Binance REST API Data Collector**

    Collect cryptocurrency data from multiple Binance REST API endpoints with configurable polling intervals.

    * Data is saved as compressed JSONL files with automatic endpoint- and datetime-based organization.

    * Use Ctrl+C for graceful shutdown.
    """

    async def _internal_async() -> None:
        console = Console() if sys.stderr.isatty() else None
        setup_logging(console)

        # Load and parse config
        try:
            config = RestCollectorConfig.model_validate_json(config_path.read_bytes())
        except ValidationError as e:
            logger.error("Invalid config: %s", e)
            raise typer.Exit(code=1) from e
        except Exception as e:
            logger.error("Failed to load or parse config file: %s", e)
            raise typer.Exit(code=1) from e

        # Create REST collector and systemd manager
        collector_kwargs = config.model_dump(exclude={"endpoints"})
        collector_kwargs["endpoints"] = config.endpoints
        collector = RestCollector(**collector_kwargs, out_dir=out_dir)
        systemd = SystemdManager()
        watchdog = AsyncWatchdog(systemd, collector.health_check)

        # Register signal handlers
        register_signal_handlers(collector.stop)

        # Start data collection task, then attach watchdog
        start_time_monotonic = time.monotonic()
        collection_task = asyncio.create_task(collector.collect())
        await watchdog.start()

        # Log startup info
        endpoints_summary = ", ".join(f"{e.name} ({e.polling_interval}s)" for e in collector.endpoints)
        logger.info("Collecting %d endpoints: %s", len(collector.endpoints), endpoints_summary)
        logger.info("Output directory: %s", out_dir)

        if console:
            endpoints_list = "\n".join(
                f"   • [cyan]{e.name}[/cyan] ({e.polling_interval}s)" for e in collector.endpoints
            )
            console.print(f"""
🚀 [bold cyan]Starting REST API Polling[/bold cyan]
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

📊 [bold]Endpoints:[/bold] {len(collector.endpoints)} items
{endpoints_list}

📁 [bold]Output:[/bold] {out_dir}
   Config: [yellow]via JSON config file[/yellow]

🕐 [bold]Started at:[/bold] {datetime_now()}
""")

        done: set[asyncio.Task[Any]] = set()

        status_ctx = console.status("Starting REST API data collection...") if console else SystemdStatus(systemd)
        try:
            with status_ctx as status:
                while collection_task not in done:
                    elapsed_str = format_elapsed_time(time.monotonic() - start_time_monotonic)
                    bytes_written = format_bytes(collector.total_bytes_written)
                    status_msg = " | ".join(
                        [
                            f"Polling {len(collector.endpoints)} endpoints",
                            elapsed_str,
                            f"{collector.processed_requests:,} requests",
                            f"{bytes_written} written",
                        ]
                    )
                    status.update(status_msg)
                    done, _ = await asyncio.wait([collection_task], timeout=1, return_when=asyncio.FIRST_COMPLETED)
        finally:
            await watchdog.stop()

        if console:
            print_end_message(
                console,
                start_time_monotonic,
                collector.processed_requests,
                collector.total_bytes_written,
                items_label="Requests",
                rate_label="req/sec",
            )
        else:
            logger.info(
                "Collection complete: %d requests, %s written",
                collector.processed_requests,
                format_bytes(collector.total_bytes_written),
            )

    asyncio.run(_internal_async())


@app.command(name="stream")
def collect_stream(
    config_path: Annotated[
        pathlib.Path,
        typer.Argument(
            exists=True,
            file_okay=True,
            dir_okay=False,
            readable=True,
            help="path to JSON configuration file",
        ),
    ],
    out_dir: Annotated[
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
    ],
) -> None:
    """
    **🚀 Binance Stream Data Collector**

    Collect real-time cryptocurrency data from multiple Binance WebSocket streams simultaneously.

    * Data is saved as compressed JSONL files with automatic stream- and datetime-based organization.

    * Use Ctrl+C for graceful shutdown.
    """

    async def _internal_async() -> None:
        console = Console() if sys.stderr.isatty() else None
        setup_logging(console)

        # Load and parse config
        try:
            config = StreamCollectorConfig.model_validate_json(config_path.read_bytes())
        except ValidationError as e:
            logger.error("Invalid config: %s", e)
            raise typer.Exit(code=1) from e
        except Exception as e:
            logger.error("Failed to load or parse config file: %s", e)
            raise typer.Exit(code=1) from e

        # Create stream collector and systemd manager
        collector_kwargs = config.model_dump(exclude={"streams"})
        collector_kwargs["streams"] = config.streams
        collector = StreamCollector(**collector_kwargs, out_dir=out_dir)
        systemd = SystemdManager()
        watchdog = AsyncWatchdog(systemd, collector.health_check)

        # Register signal handlers
        register_signal_handlers(collector.stop)

        # Start data collection task, then attach watchdog
        start_time_monotonic = time.monotonic()
        collection_task = asyncio.create_task(collector.collect())
        await watchdog.start()

        # Log startup info
        streams_summary = ", ".join(f"{s.name}" for s in collector.streams)
        logger.info("Collecting %d streams: %s", len(collector.streams), streams_summary)
        logger.info("Output directory: %s", out_dir)

        if console:
            refresh_hours = collector.refresh_interval / 3600
            streams_list = "\n".join(f"   • [cyan]{s.name}[/cyan]" for s in collector.streams)
            console.print(f"""
🚀 [bold cyan]Starting Stream Collection[/bold cyan]
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

📊 [bold]Streams:[/bold] {len(collector.streams)} items
{streams_list}

📁 [bold]Output:[/bold] {out_dir}
   Config: [yellow]via JSON config file[/yellow]
⏱️ [bold]Websocket refresh interval:[/bold] {refresh_hours:.1f} hours

🕐 [bold]Started at:[/bold] {datetime_now()}
""")

        done: set[asyncio.Task[Any]] = set()

        status_ctx = console.status("Starting multi-stream data collection...") if console else SystemdStatus(systemd)
        try:
            with status_ctx as status:
                while collection_task not in done:
                    elapsed_str = format_elapsed_time(time.monotonic() - start_time_monotonic)
                    bytes_written = format_bytes(collector.total_bytes_written)
                    status_msg = " | ".join(
                        [
                            f"Collecting {len(collector.streams)} streams",
                            elapsed_str,
                            f"{collector.processed_messages:,} messages",
                            f"{bytes_written} written",
                        ]
                    )
                    status.update(status_msg)
                    done, _ = await asyncio.wait([collection_task], timeout=1, return_when=asyncio.FIRST_COMPLETED)
        finally:
            await watchdog.stop()

        if console:
            print_end_message(
                console,
                start_time_monotonic,
                collector.processed_messages,
                collector.total_bytes_written,
                items_label="Streams",
                rate_label="msg/sec",
            )
        else:
            logger.info(
                "Collection complete: %d messages, %s written",
                collector.processed_messages,
                format_bytes(collector.total_bytes_written),
            )

    asyncio.run(_internal_async())


if __name__ == "__main__":
    app()
