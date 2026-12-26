# Binance Collector

## Project Overview

A long-running Python service that collects real-time market data from Binance WebSocket streams and REST APIs and writes it to gzip-compressed JSONL files. [#7](https://github.com/rvillebro/binance-collector/issues/7) tracks the work to make it production-ready.

The collected data feeds the [cryptic](https://github.com/rvillebro/cryptic) trading-bot project, which this repository was split out of.

## Structure

```
binance-collector/
├── apps/
│   └── binance-collector/      # Data collection service
├── packages/
│   ├── binance-core/           # Python Binance WebSocket utilities
│   └── sd-notify/              # Python systemd sd_notify integration
├── docs/adr/                   # Architecture decision records
├── docs/agents/                # Config for agent skills
├── GLOSSARY.md                 # Domain vocabulary
├── flake.nix                   # Nix dev environment (use `nix develop` or direnv)
└── pyproject.toml              # uv workspace root: shared dev deps + ruff/ty/pytest config
```

`apps/` holds runnable apps; `packages/` holds libraries. Every Python directory is a uv workspace member named after its distribution. Each app and package has its own AGENTS.md with component-specific instructions.

## Development Environment

Assume the Nix dev environment is active (`nix develop` or direnv).

The apps and packages form a single **uv workspace**: one `uv.lock`, one shared `.venv`, all members resolved together. After changing dependencies, run `uv sync --all-packages` from the root.

Workspace conventions:

- **Dev tooling lives only at the root.** The root `pyproject.toml` owns the `dev` dependency group (pytest, pytest-asyncio, ruff, ty) and all ruff/ty/pytest config. A member's `pyproject.toml` holds only package metadata and its *runtime* dependencies; do not add `[dependency-groups]` or `[tool.*]` lint/test config to members.
- **Declare every import.** A member lists each third-party package it imports in its own `dependencies`, even if another dependency pulls it in transitively. Workspace siblings are declared too, with `{ workspace = true }` under `[tool.uv.sources]`.
- **Versions are static and independent.** Each member sets `version = "x.y.z"` in its `pyproject.toml`; that is the only place the number is written. `__version__` reads it back via `importlib.metadata.version(...)`.
- **Tests:** pytest runs in `importlib` import mode, so test directories have no `__init__.py` and test modules may share basenames across members. `asyncio_mode = "auto"`: async tests need no `@pytest.mark.asyncio` marker.

All Python tooling runs identically from the root (covers every member) or from inside a member's directory (covers just that member):

```bash
uv run pytest             # tests (live Binance tests deselected; -m live to run them)
uv run ty check           # type check
uv run ruff check --fix . # lint
uv run ruff format .      # format
```

## Pre-commit Hooks

**Always run pre-commit before committing:**

```bash
pre-commit run --all-files
```

Hooks enforce: trailing whitespace, EOF newlines, TOML/JSON validity, Ruff lint+format, and ty type checking. They run no tests: run `uv run pytest` too. CI (`.github/workflows/ci.yml`) runs both on every PR.

## Conventions

- All Python packages use Ruff (lint + format) and ty for type checking.
- The on-disk file format (gzip JSONL, `{name}/{dt}` rotation, numbered parts) is consumed downstream: do not change it without a migration plan.
- Update documentation when behavior or interfaces change.
- Keep commit messages focused and descriptive.

## Agent skills

### Issue tracker

Issues are tracked as GitHub Issues in `rvillebro/binance-collector` via the `gh` CLI. See `docs/agents/issue-tracker.md`.

### Triage labels

Default canonical triage labels (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: one root `GLOSSARY.md`, with decisions in `docs/adr/`. See `docs/agents/domain.md`.
