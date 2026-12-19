import shutil
import tempfile
from collections.abc import Generator
from pathlib import Path

import pytest


@pytest.fixture
def temp_output_dir() -> Generator[Path]:
    """Create a temporary directory for test output files."""
    tmp = tempfile.mkdtemp(prefix="binance_collector_test_")
    yield Path(tmp)
    shutil.rmtree(tmp)
