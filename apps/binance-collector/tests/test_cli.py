import json
import pathlib
from unittest.mock import AsyncMock, patch

import pytest
from binance_collector.cli import app
from binance_collector.collector.rest import RestCollector
from binance_collector.collector.stream import StreamCollector
from binance_collector.runner import RunProfile
from typer.testing import CliRunner

runner = CliRunner()


@pytest.fixture
def valid_stream_config(tmp_path: pathlib.Path) -> pathlib.Path:
    config_path = tmp_path / "stream_config.json"
    config_data = {"refresh_interval": 3600, "streams": [{"name": "btcusdt_trades", "stream": "btcusdt@aggTrade"}]}
    config_path.write_text(json.dumps(config_data))
    return config_path


@pytest.fixture
def valid_rest_config(tmp_path: pathlib.Path) -> pathlib.Path:
    config_path = tmp_path / "rest_config.json"
    config_data = {"endpoints": [{"name": "ticker", "path": "ticker/price", "polling_interval": 60}]}
    config_path.write_text(json.dumps(config_data))
    return config_path


@pytest.fixture
def invalid_json_config(tmp_path: pathlib.Path) -> pathlib.Path:
    config_path = tmp_path / "invalid.json"
    config_path.write_text("{ invalid json")
    return config_path


@pytest.fixture
def invalid_schema_config(tmp_path: pathlib.Path) -> pathlib.Path:
    config_path = tmp_path / "invalid_schema.json"
    config_path.write_text(json.dumps({"wrong": "schema"}))
    return config_path


# Argument and Option Validation Tests


def test_collect_stream_missing_arg() -> None:
    result = runner.invoke(app, ["stream"])
    assert result.exit_code == 2


def test_collect_rest_missing_arg() -> None:
    result = runner.invoke(app, ["rest"])
    assert result.exit_code == 2


def test_collect_stream_nonexistent_file() -> None:
    result = runner.invoke(app, ["stream", "nonexistent.json"])
    assert result.exit_code == 2


def test_collect_rest_nonexistent_file() -> None:
    result = runner.invoke(app, ["rest", "nonexistent.json"])
    assert result.exit_code == 2


def test_collect_stream_help() -> None:
    result = runner.invoke(app, ["stream", "--help"])
    assert result.exit_code == 0
    assert "Collect real-time cryptocurrency data" in result.stdout


def test_collect_rest_help() -> None:
    result = runner.invoke(app, ["rest", "--help"])
    assert result.exit_code == 0
    assert "Collect cryptocurrency data from multiple Binance REST API" in result.stdout


# Config Parsing Error Tests


def test_collect_stream_invalid_json(invalid_json_config: pathlib.Path) -> None:
    result = runner.invoke(app, ["stream", str(invalid_json_config)])
    assert result.exit_code == 1


def test_collect_rest_invalid_json(invalid_json_config: pathlib.Path) -> None:
    result = runner.invoke(app, ["rest", str(invalid_json_config)])
    assert result.exit_code == 1


def test_collect_stream_invalid_schema(invalid_schema_config: pathlib.Path) -> None:
    result = runner.invoke(app, ["stream", str(invalid_schema_config)])
    assert result.exit_code == 1


def test_collect_rest_invalid_schema(invalid_schema_config: pathlib.Path) -> None:
    result = runner.invoke(app, ["rest", str(invalid_schema_config)])
    assert result.exit_code == 1


# Command wiring: each command builds its collector and profile, then hands both to the runner


def _run_args(run: AsyncMock) -> tuple[object, RunProfile, pathlib.Path]:
    run.assert_awaited_once()
    assert run.await_args is not None
    collector, profile, out_dir, _console = run.await_args.args
    return collector, profile, out_dir


@patch("binance_collector.cli.run", new_callable=AsyncMock)
def test_collect_stream_hands_collector_to_runner(
    run: AsyncMock, valid_stream_config: pathlib.Path, tmp_path: pathlib.Path
) -> None:
    out_dir = tmp_path / "out"
    out_dir.mkdir()

    result = runner.invoke(app, ["stream", str(valid_stream_config), "--out-dir", str(out_dir)])

    assert result.exit_code == 0
    collector, profile, run_out_dir = _run_args(run)
    assert isinstance(collector, StreamCollector)
    assert collector.out_dir == out_dir == run_out_dir
    assert collector.refresh_interval == 3600
    assert [s.name for s in collector.streams] == ["btcusdt_trades"]
    assert profile.activity == "Collecting 1 streams"
    assert profile.noun == "messages"
    assert profile.item_lines == ["[cyan]btcusdt_trades[/cyan]"]
    assert profile.extra_banner_lines == ["⏱️ [bold]Websocket refresh interval:[/bold] 1.0 hours"]


@patch("binance_collector.cli.run", new_callable=AsyncMock)
def test_collect_rest_hands_collector_to_runner(
    run: AsyncMock, valid_rest_config: pathlib.Path, tmp_path: pathlib.Path
) -> None:
    out_dir = tmp_path / "out_rest"
    out_dir.mkdir()

    result = runner.invoke(app, ["rest", str(valid_rest_config), "-o", str(out_dir)])

    assert result.exit_code == 0
    collector, profile, run_out_dir = _run_args(run)
    assert isinstance(collector, RestCollector)
    assert collector.out_dir == out_dir == run_out_dir
    assert [e.name for e in collector.endpoints] == ["ticker"]
    assert profile.activity == "Polling 1 endpoints"
    assert profile.noun == "requests"
    assert profile.item_lines == ["[cyan]ticker[/cyan] (60.0s)"]


@patch("binance_collector.cli.run", new_callable=AsyncMock)
def test_collect_defaults_out_dir_to_cwd(run: AsyncMock, valid_rest_config: pathlib.Path) -> None:
    result = runner.invoke(app, ["rest", str(valid_rest_config)])

    assert result.exit_code == 0
    _collector, _profile, out_dir = _run_args(run)
    assert out_dir == pathlib.Path.cwd()


@patch("binance_collector.cli.run", new_callable=AsyncMock, side_effect=RuntimeError("collector crashed"))
def test_collector_failure_exits_with_code_1(run: AsyncMock, valid_rest_config: pathlib.Path) -> None:
    result = runner.invoke(app, ["rest", str(valid_rest_config)])

    assert result.exit_code == 1


@patch("binance_collector.cli.run", new_callable=AsyncMock)
def test_names_are_escaped_for_the_banner(run: AsyncMock, tmp_path: pathlib.Path) -> None:
    config = tmp_path / "rest.json"
    config.write_text(json.dumps({"endpoints": [{"name": "depth[/v3]", "path": "depth", "polling_interval": 60}]}))

    result = runner.invoke(app, ["rest", str(config), "--out-dir", str(tmp_path)])

    assert result.exit_code == 0
    _collector, profile, _out_dir = _run_args(run)
    assert profile.item_lines == [r"[cyan]depth\[/v3][/cyan] (60.0s)"]
