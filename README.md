# Binance Collector

Services that collect real-time market data from Binance (trades, order book, klines, tickers, ...) via WebSocket streams and REST polling, and store it as gzip-compressed JSONL files organized by stream/endpoint and date.

Split out of the [cryptic](https://github.com/rvillebro/cryptic) monorepo, with history preserved.

## Repository Structure

-   `apps/binance-collector/`: Python (`asyncio`/`aiohttp`) collector.
-   `apps/binance-collector-go/`: Go collector for high-performance, concurrent data collection.
-   `packages/binance-core/`: Python Binance WebSocket streamer with a 23-hour handover between connections.
-   `packages/sd-notify/`: Python systemd sd_notify integration.

The Python components live in a single [uv workspace](https://docs.astral.sh/uv/concepts/projects/workspaces/) with one lockfile and one shared environment.

## Getting Started

1.  Enter the Nix development environment (or use direnv):
    ```bash
    nix develop
    ```
2.  Install the Python dependencies:
    ```bash
    uv sync --all-packages
    ```
3.  Build the Go collector:
    ```bash
    make -C apps/binance-collector-go build
    ```

## Usage

```bash
# Python: WebSocket stream collection / REST polling
uv run binance-collector stream apps/binance-collector/configs/stream_config.json
uv run binance-collector rest apps/binance-collector/configs/rest_config.json

# Go
./apps/binance-collector-go/bin/binance-collector --help
```

See each app's README for configuration details.

## Development

Run `uv run pytest`, `uv run ty check`, `uv run ruff check --fix .` and `uv run ruff format .` from the root (all Python packages) or inside a package directory. Run `pre-commit run --all-files` before committing. Full details: [AGENTS.md](./AGENTS.md). Terms are defined in [GLOSSARY.md](./GLOSSARY.md).
