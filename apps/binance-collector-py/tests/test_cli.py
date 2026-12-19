import json
import pathlib
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from binance_collector.cli import app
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


# Mocked Success Tests


@pytest.fixture
def mock_watchdog() -> MagicMock:
    watchdog = MagicMock()
    watchdog.start = AsyncMock()
    watchdog.stop = AsyncMock()
    return watchdog


@patch("binance_collector.cli.AsyncWatchdog")
@patch("binance_collector.cli.SystemdManager")
@patch("binance_collector.cli.StreamCollector")
@patch("binance_collector.cli.register_signal_handlers")
def test_collect_stream_success(
    mock_signals: MagicMock,
    mock_collector: MagicMock,
    mock_systemd_cls: MagicMock,
    mock_watchdog_cls: MagicMock,
    mock_watchdog: MagicMock,
    valid_stream_config: pathlib.Path,
) -> None:
    mock_watchdog_cls.return_value = mock_watchdog

    mock_instance = MagicMock()
    mock_instance.collect = AsyncMock()
    mock_instance.streams = [MagicMock(name="btcusdt_trades")]
    mock_instance.refresh_interval = 3600
    mock_instance.total_bytes_written = 100
    mock_instance.processed_messages = 10
    mock_collector.return_value = mock_instance

    result = runner.invoke(app, ["stream", str(valid_stream_config)])
    assert result.exit_code == 0
    mock_collector.assert_called_once()
    mock_instance.collect.assert_called_once()


@patch("binance_collector.cli.AsyncWatchdog")
@patch("binance_collector.cli.SystemdManager")
@patch("binance_collector.cli.RestCollector")
@patch("binance_collector.cli.register_signal_handlers")
def test_collect_rest_success(
    mock_signals: MagicMock,
    mock_collector: MagicMock,
    mock_systemd_cls: MagicMock,
    mock_watchdog_cls: MagicMock,
    mock_watchdog: MagicMock,
    valid_rest_config: pathlib.Path,
) -> None:
    mock_watchdog_cls.return_value = mock_watchdog

    mock_instance = MagicMock()
    mock_instance.collect = AsyncMock()
    mock_instance.endpoints = [MagicMock(name="ticker", polling_interval=60)]
    mock_instance.total_bytes_written = 200
    mock_instance.processed_requests = 5
    mock_collector.return_value = mock_instance

    result = runner.invoke(app, ["rest", str(valid_rest_config)])
    assert result.exit_code == 0
    mock_collector.assert_called_once()
    mock_instance.collect.assert_called_once()


@patch("binance_collector.cli.AsyncWatchdog")
@patch("binance_collector.cli.SystemdManager")
@patch("binance_collector.cli.StreamCollector")
@patch("binance_collector.cli.register_signal_handlers")
def test_collect_stream_out_dir_option(
    mock_signals: MagicMock,
    mock_collector: MagicMock,
    mock_systemd_cls: MagicMock,
    mock_watchdog_cls: MagicMock,
    mock_watchdog: MagicMock,
    valid_stream_config: pathlib.Path,
    tmp_path: pathlib.Path,
) -> None:
    out_dir = tmp_path / "out"
    out_dir.mkdir()

    mock_watchdog_cls.return_value = mock_watchdog

    mock_instance = MagicMock()
    mock_instance.collect = AsyncMock()
    mock_instance.streams = [MagicMock(name="btcusdt_trades")]
    mock_instance.refresh_interval = 3600
    mock_instance.total_bytes_written = 0
    mock_instance.processed_messages = 0
    mock_collector.return_value = mock_instance

    result = runner.invoke(app, ["stream", str(valid_stream_config), "--out-dir", str(out_dir)])
    assert result.exit_code == 0
    # Check that out_dir was passed to collector
    args, kwargs = mock_collector.call_args
    assert kwargs["out_dir"] == out_dir


@patch("binance_collector.cli.AsyncWatchdog")
@patch("binance_collector.cli.SystemdManager")
@patch("binance_collector.cli.RestCollector")
@patch("binance_collector.cli.register_signal_handlers")
def test_collect_rest_out_dir_option(
    mock_signals: MagicMock,
    mock_collector: MagicMock,
    mock_systemd_cls: MagicMock,
    mock_watchdog_cls: MagicMock,
    mock_watchdog: MagicMock,
    valid_rest_config: pathlib.Path,
    tmp_path: pathlib.Path,
) -> None:
    out_dir = tmp_path / "out_rest"
    out_dir.mkdir()

    mock_watchdog_cls.return_value = mock_watchdog

    mock_instance = MagicMock()
    mock_instance.collect = AsyncMock()
    mock_instance.endpoints = [MagicMock(name="ticker", polling_interval=60)]
    mock_instance.total_bytes_written = 0
    mock_instance.processed_requests = 0
    mock_collector.return_value = mock_instance

    result = runner.invoke(app, ["rest", str(valid_rest_config), "-o", str(out_dir)])
    assert result.exit_code == 0
    # Check that out_dir was passed to collector
    args, kwargs = mock_collector.call_args
    assert kwargs["out_dir"] == out_dir
