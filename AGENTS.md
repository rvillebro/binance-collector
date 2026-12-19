# Binance Collector

## Project Overview

Long-running services that collect real-time market data from Binance WebSocket streams and REST APIs and write it to gzip-compressed JSONL files. There are two interchangeable implementations: a Go one (high performance, low resource) and a Python one.

The collected data feeds the [cryptic](https://github.com/rvillebro/cryptic) trading-bot project, which this repository was split out of.

## Structure

```
binance-collector/
├── apps/
│   ├── binance-collector-go/   # Go data collection service
│   └── binance-collector-py/   # Python data collection service
├── packages/
│   ├── binance-core/           # Python Binance WebSocket utilities
│   └── sd-notify/              # Python systemd sd_notify integration
├── flake.nix                   # Nix dev environment (use `nix develop` or direnv)
└── pyproject.toml              # uv workspace root + shared ruff/ty/pytest config
```

Each app and package has its own AGENTS.md with component-specific instructions.

## Development Environment

Assume the Nix dev environment is active (`nix develop` or direnv).

The Python components form a single **uv workspace**: one `uv.lock`, one shared `.venv`, all members resolved together. After changing dependencies, run `uv sync --all-groups` from the root.

All Python tooling runs identically from the root (covers every member) or from inside a member's directory (covers just that member):

```bash
uv run pytest             # tests (live Binance tests deselected; -m live to run them)
uv run ty check           # type check
uv run ruff check --fix . # lint
uv run ruff format .      # format
```

The Go app is not part of the workspace; use its `make` targets (see its AGENTS.md).

## Pre-commit Hooks

**Always run pre-commit before committing:**

```bash
pre-commit run --all-files
```

Hooks enforce: trailing whitespace, EOF newlines, TOML/JSON validity, Ruff lint+format, and ty type checking.

## Conventions

- All Python packages use Ruff (lint + format) and ty for type checking.
- The Go app uses `golangci-lint` and `go fmt`.
- The on-disk file format (gzip JSONL, `{name}/{dt}` rotation) is consumed downstream: do not change it without a migration plan.
- Update documentation when behavior or interfaces change.
- Keep commit messages focused and descriptive.

## Agent skills

### Issue tracker

Issues are tracked as GitHub Issues in `rvillebro/binance-collector` via the `gh` CLI. See `docs/agents/issue-tracker.md`.

### Triage labels

Default canonical triage labels (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.
