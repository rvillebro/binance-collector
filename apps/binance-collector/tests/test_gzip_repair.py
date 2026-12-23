import gzip
import os
import signal
import subprocess
import sys
import zlib
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import pytest
from binance_collector.file_handlers import DatetimeFileHandler
from binance_collector.gzip_repair import repair_unfinished_gzip

LINES = b"".join(b'{"n": %d}\n' % i for i in range(1000))


@pytest.fixture
def file(tmp_path: Path) -> Path:
    return tmp_path / "2024-01-15.jsonl.gz"


def _unfinished(data: bytes) -> bytes:
    compressor = zlib.compressobj(wbits=31)
    return compressor.compress(data) + compressor.flush(zlib.Z_SYNC_FLUSH)


def test_missing_file_is_ignored(file: Path) -> None:
    repair_unfinished_gzip(file)
    assert not file.exists()


@pytest.mark.parametrize(
    "content",
    [b"", gzip.compress(LINES), gzip.compress(b"1\n") + gzip.compress(b"2\n"), gzip.compress(b"1\n") + b"\0" * 9],
    ids=["empty", "one-member", "two-members", "zero-padded"],
)
def test_intact_file_is_untouched(file: Path, content: bytes) -> None:
    file.write_bytes(content)
    inode = file.stat().st_ino
    repair_unfinished_gzip(file)
    assert file.read_bytes() == content
    assert file.stat().st_ino == inode


def test_unfinished_member_after_finished_ones_is_repaired(file: Path) -> None:
    file.write_bytes(gzip.compress(b"first\n") + _unfinished(LINES))
    file.chmod(0o640)
    repair_unfinished_gzip(file)
    assert gzip.decompress(file.read_bytes()) == b"first\n" + LINES
    assert file.stat().st_mode & 0o777 == 0o640
    assert list(file.parent.iterdir()) == [file]


def test_any_cut_keeps_only_complete_lines(file: Path) -> None:
    content = gzip.compress(LINES)
    for cut in range(1, len(content), 37):
        file.write_bytes(content[:cut])
        readable = zlib.decompressobj(wbits=31).decompress(content[:cut])
        repair_unfinished_gzip(file)
        assert gzip.decompress(file.read_bytes()) == readable[: readable.rfind(b"\n") + 1]


def test_lines_longer_than_a_chunk_survive(file: Path) -> None:
    data = os.urandom(5000).hex().encode() + b"\n" + b"short\n"
    file.write_bytes(_unfinished(data))
    with patch("binance_collector.gzip_repair._CHUNK_SIZE", 100):
        repair_unfinished_gzip(file)
    assert gzip.decompress(file.read_bytes()) == data


def test_corrupt_files_are_moved_aside_and_never_overwritten(file: Path) -> None:
    corrupt = _unfinished(b"1\n") + gzip.compress(b"2\n")  # what appending without a repair produced
    for _ in range(2):
        file.write_bytes(corrupt)
        repair_unfinished_gzip(file)
        assert not file.exists()
    assert [p.read_bytes() for p in file.parent.iterdir()] == [corrupt, corrupt]


def test_failed_repair_keeps_the_original(file: Path) -> None:
    content = _unfinished(LINES)
    file.write_bytes(content)
    with (
        patch("binance_collector.gzip_repair.os.fsync", side_effect=OSError("disk full")),
        pytest.raises(OSError, match="disk full"),
    ):
        repair_unfinished_gzip(file)
    assert file.read_bytes() == content
    assert list(file.parent.iterdir()) == [file]


def test_handler_appends_readably_after_being_killed(file: Path) -> None:
    script = """
import os, signal, sys
from datetime import UTC, datetime
from binance_collector.file_handlers import DatetimeFileHandler
handler = DatetimeFileHandler(sys.argv[1])
handler.write(datetime(2024, 1, 15, tzinfo=UTC), b"before\\n")
os.kill(os.getpid(), signal.SIGKILL)
"""
    pattern = str(file.parent / "{dt}.jsonl.gz")
    killed = subprocess.run([sys.executable, "-c", script, pattern], check=False)
    assert killed.returncode == -signal.SIGKILL

    with DatetimeFileHandler(pattern) as handler:
        handler.write(datetime(2024, 1, 15, tzinfo=UTC), b"after\n")

    assert gzip.decompress(file.read_bytes()) == b"before\nafter\n"
