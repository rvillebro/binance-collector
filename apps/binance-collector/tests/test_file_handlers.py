import gzip
import os
import resource
import shutil
import tempfile
import zlib
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from binance_collector.file_handlers import (
    CompressedBytesTracker,
    DatetimeFileHandler,
)


class TestCompressedBytesTracker:
    """Test the CompressedBytesTracker wrapper."""

    def test_tracks_bytes_written(self) -> None:
        """Test that CompressedBytesTracker correctly tracks bytes."""
        mock_file = MagicMock()
        mock_file.write.return_value = 100

        tracker = CompressedBytesTracker(mock_file)

        # Write some data
        result = tracker.write(b"test data")

        assert result == 100
        assert tracker.bytes_written == 100
        mock_file.write.assert_called_once_with(b"test data")

    def test_accumulates_bytes_written(self) -> None:
        """Test that multiple writes accumulate correctly."""
        mock_file = MagicMock()
        mock_file.write.side_effect = [50, 75, 25]

        tracker = CompressedBytesTracker(mock_file)

        tracker.write(b"data1")
        tracker.write(b"data2")
        tracker.write(b"data3")

        assert tracker.bytes_written == 150


class TestDatetimeFileHandler:
    """Test the DatetimeFileHandler class."""

    def setup_method(self) -> None:
        """Set up test environment with temporary directory."""
        self.temp_dir = tempfile.mkdtemp()
        self.temp_path = Path(self.temp_dir)

    def teardown_method(self) -> None:
        """Clean up test environment."""
        if hasattr(self, "temp_dir") and os.path.exists(self.temp_dir):
            shutil.rmtree(self.temp_dir)

    def test_basic_write_functionality(self) -> None:
        """Test basic write functionality."""
        pattern = str(self.temp_path / "test_{dt}.jsonl.gz")
        handler = DatetimeFileHandler(pattern)

        dt = datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC)
        test_data = b'{"test": "data"}\n'

        handler.write(dt, test_data)
        handler.close()

        # Check file was created
        expected_file = self.temp_path / "test_2024-01-15.jsonl.gz"
        assert expected_file.exists()

        # Check content can be read
        with gzip.open(expected_file, "rb") as f:
            content = f.read()
            assert content == test_data

    def test_byte_tracking_single_file(self) -> None:
        """Test byte tracking for single file."""
        pattern = str(self.temp_path / "stream_{dt}.jsonl.gz")
        handler = DatetimeFileHandler(pattern)

        dt = datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC)

        # Write multiple chunks
        data1 = b'{"msg": 1}\n'
        data2 = b'{"msg": 2}\n'
        data3 = b'{"msg": 3}\n'

        handler.write(dt, data1)
        handler.write(dt, data2)
        handler.write(dt, data3)

        handler.close()

        # After close, tracked bytes should equal actual file size (includes gzip header/trailer)
        tracked_bytes = handler.total_bytes_written
        file_path = self.temp_path / "stream_2024-01-15.jsonl.gz"
        actual_size = file_path.stat().st_size
        assert tracked_bytes == actual_size, f"Tracked bytes {tracked_bytes} should equal file size {actual_size}"

    def test_file_rotation_creates_multiple_files(self) -> None:
        """Test that different dates create separate files."""
        pattern = str(self.temp_path / "stream_{dt}.jsonl.gz")
        handler = DatetimeFileHandler(pattern)

        dt1 = datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC)
        dt2 = datetime(2024, 1, 16, 12, 0, 0, tzinfo=UTC)

        handler.write(dt1, b'{"day": 1}\n')
        handler.write(dt2, b'{"day": 2}\n')

        handler.close()

        # Check both files exist
        file1 = self.temp_path / "stream_2024-01-15.jsonl.gz"
        file2 = self.temp_path / "stream_2024-01-16.jsonl.gz"

        assert file1.exists()
        assert file2.exists()

    def test_byte_tracking_file_rotation(self) -> None:
        """Test that byte tracking correctly accumulates across file rotations."""
        pattern = str(self.temp_path / "stream_{dt}.jsonl.gz")
        handler = DatetimeFileHandler(pattern)

        # Write data to first day
        dt1 = datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC)
        large_data1 = b'{"large": "' + b"x" * 1000 + b'"}\n'

        handler.write(dt1, large_data1)
        handler.write(dt1, large_data1)
        handler.write(dt1, large_data1)

        bytes_after_day1 = handler.total_bytes_written
        assert bytes_after_day1 > 0

        # Write data to second day (this should trigger file rotation)
        dt2 = datetime(2024, 1, 16, 12, 0, 0, tzinfo=UTC)
        large_data2 = b'{"large": "' + b"y" * 1000 + b'"}\n'

        handler.write(dt2, large_data2)
        handler.write(dt2, large_data2)

        bytes_after_day2 = handler.total_bytes_written

        handler.close()

        # Check final tracked bytes after close
        final_tracked_bytes = handler.total_bytes_written

        # Calculate actual total file sizes
        file1 = self.temp_path / "stream_2024-01-15.jsonl.gz"
        file2 = self.temp_path / "stream_2024-01-16.jsonl.gz"

        actual_total_size = file1.stat().st_size + file2.stat().st_size

        # Tracked bytes should be cumulative across files
        assert bytes_after_day2 > bytes_after_day1, "Should track cumulative bytes across file rotations"
        assert final_tracked_bytes == actual_total_size, (
            f"Tracked bytes {final_tracked_bytes} should equal total file size {actual_total_size}"
        )

    def test_multiple_file_rotations_cumulative_tracking(self) -> None:
        """Test byte tracking correctly accumulates across multiple file rotations."""
        pattern = str(self.temp_path / "stream_{dt}.jsonl.gz")
        handler = DatetimeFileHandler(pattern)

        # Write data across 5 different days
        dates = [
            datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC),
            datetime(2024, 1, 16, 12, 0, 0, tzinfo=UTC),
            datetime(2024, 1, 17, 12, 0, 0, tzinfo=UTC),
            datetime(2024, 1, 18, 12, 0, 0, tzinfo=UTC),
            datetime(2024, 1, 19, 12, 0, 0, tzinfo=UTC),
        ]

        data_per_day = b'{"data": "' + b"x" * 500 + b'"}\n'
        writes_per_day = 10

        for dt in dates:
            for _ in range(writes_per_day):
                handler.write(dt, data_per_day)

        handler.close()

        # Check tracked bytes after close
        tracked_bytes = handler.total_bytes_written

        # Calculate actual total across all files
        actual_total = 0
        for i, _dt in enumerate(dates, 15):
            file_path = self.temp_path / f"stream_2024-01-{i}.jsonl.gz"
            if file_path.exists():
                actual_total += file_path.stat().st_size

        # Should track cumulative bytes across all files
        assert tracked_bytes == actual_total, (
            f"Tracked bytes {tracked_bytes} should equal total file size {actual_total}"
        )

    def test_custom_date_format(self) -> None:
        """Test custom datetime format."""
        pattern = str(self.temp_path / "data_{dt}.jsonl.gz")
        handler = DatetimeFileHandler(pattern, dt_format="%Y%m%d_%H%M")

        dt = datetime(2024, 1, 15, 14, 30, 0, tzinfo=UTC)
        handler.write(dt, b'{"test": "data"}\n')
        handler.close()

        expected_file = self.temp_path / "data_20240115_1430.jsonl.gz"
        assert expected_file.exists()

    def test_subdirectory_creation(self) -> None:
        """Test that subdirectories are created automatically."""
        pattern = str(self.temp_path / "nested/sub/dir/file_{dt}.jsonl.gz")
        handler = DatetimeFileHandler(pattern)

        dt = datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC)
        handler.write(dt, b'{"test": "data"}\n')
        handler.close()

        expected_file = self.temp_path / "nested/sub/dir/file_2024-01-15.jsonl.gz"
        assert expected_file.exists()
        assert expected_file.parent.exists()


DAY1 = datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC)
DAY2 = datetime(2024, 1, 16, 12, 0, 0, tzinfo=UTC)


class TestParts:
    """A handler never writes to a file it did not create."""

    def _write(self, pattern: Path, data: bytes, dt_format: str = "%Y-%m-%d") -> None:
        with DatetimeFileHandler(str(pattern), dt_format=dt_format) as handler:
            handler.write(DAY1, data)

    def test_each_run_creates_the_next_part(self, tmp_path: Path) -> None:
        for data in (b"1\n", b"2\n", b"3\n"):
            self._write(tmp_path / "{dt}.jsonl.gz", data)

        files = sorted(tmp_path.iterdir())
        assert [f.name for f in files] == [
            "2024-01-15.jsonl.gz",
            "2024-01-15_002.jsonl.gz",
            "2024-01-15_003.jsonl.gz",
        ]
        assert [gzip.decompress(f.read_bytes()) for f in files] == [b"1\n", b"2\n", b"3\n"]

    def test_an_unfinished_file_is_left_untouched(self, tmp_path: Path) -> None:
        unfinished = tmp_path / "2024-01-15.jsonl.gz"
        unfinished.write_bytes(gzip.compress(b"before the crash\n")[:-10])
        before = unfinished.read_bytes()

        self._write(tmp_path / "{dt}.jsonl.gz", b"after\n")

        assert unfinished.read_bytes() == before
        assert gzip.decompress((tmp_path / "2024-01-15_002.jsonl.gz").read_bytes()) == b"after\n"

    def test_part_number_goes_before_the_extension(self, tmp_path: Path) -> None:
        for _ in range(2):
            self._write(tmp_path / "{dt}.jsonl.gz", b"1\n", dt_format="%Y.%m.%d")
            self._write(tmp_path / "all.gz", b"1\n")

        assert {f.name for f in tmp_path.iterdir()} == {
            "2024.01.15.jsonl.gz",
            "2024.01.15_002.jsonl.gz",
            "all.gz",
            "all_002.gz",
        }

    def test_a_late_message_goes_back_to_the_same_file(self, tmp_path: Path) -> None:
        with DatetimeFileHandler(str(tmp_path / "{dt}.jsonl.gz")) as handler:
            handler.write(DAY1, b"1\n")
            handler.write(DAY2, b"2\n")
            handler.write(DAY1, b"late\n")
            handler.write(DAY2, b"3\n")

        assert {f.name: gzip.decompress(f.read_bytes()) for f in tmp_path.iterdir()} == {
            "2024-01-15.jsonl.gz": b"1\nlate\n",
            "2024-01-16.jsonl.gz": b"2\n3\n",
        }
        assert handler.total_bytes_written == sum(f.stat().st_size for f in tmp_path.iterdir())


@contextmanager
def _file_size_limit(limit: int) -> Generator[None]:
    """Make the operating system refuse to grow any file past *limit* bytes, as a stand-in for a full disk."""
    soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
    resource.setrlimit(resource.RLIMIT_FSIZE, (limit, hard))
    try:
        yield
    finally:
        resource.setrlimit(resource.RLIMIT_FSIZE, (soft, hard))


class TestFailedWrite:
    def test_the_file_is_abandoned_and_later_writes_stay_readable(self, tmp_path: Path) -> None:
        handler = DatetimeFileHandler(str(tmp_path / "{dt}.jsonl.gz"))
        handler.write(DAY1, b"1\n")
        with _file_size_limit(100), pytest.raises(OSError):
            handler.write(DAY1, os.urandom(1000))
        handler.write(DAY1, b"2\n")
        handler.close()

        first = (tmp_path / "2024-01-15.jsonl.gz").read_bytes()
        assert zlib.decompressobj(wbits=31).decompress(first).startswith(b"1\n")
        assert gzip.decompress((tmp_path / "2024-01-15_002.jsonl.gz").read_bytes()) == b"2\n"

    def test_a_file_that_never_got_data_is_deleted(self, tmp_path: Path) -> None:
        handler = DatetimeFileHandler(str(tmp_path / "{dt}.jsonl.gz"), flush_interval=10)
        for limit in (0, 5):
            with _file_size_limit(limit), pytest.raises(OSError):
                handler.write(DAY1, b"1\n")
        handler.close()

        assert list(tmp_path.iterdir()) == []


class TestFlushing:
    """Data must be readable from disk before the handler is closed, as after a crash."""

    DT = datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC)

    @staticmethod
    def _read_unclosed(path: Path) -> bytes:
        return zlib.decompressobj(wbits=31).decompress(path.read_bytes())

    def test_every_write_is_on_disk_by_default(self, tmp_path: Path) -> None:
        handler = DatetimeFileHandler(str(tmp_path / "{dt}.jsonl.gz"))
        file = tmp_path / "2024-01-15.jsonl.gz"

        handler.write(self.DT, b"1\n")
        assert self._read_unclosed(file) == b"1\n"
        handler.write(self.DT, b"2\n")
        assert self._read_unclosed(file) == b"1\n2\n"
        handler.close()

    def test_flushes_at_most_once_per_interval(self, tmp_path: Path) -> None:
        handler = DatetimeFileHandler(str(tmp_path / "{dt}.jsonl.gz"), flush_interval=10)
        file = tmp_path / "2024-01-15.jsonl.gz"

        with patch("binance_collector.file_handlers.time.monotonic") as clock:
            clock.return_value = 100.0
            handler.write(self.DT, b"1\n")
            clock.return_value = 109.0
            handler.write(self.DT, b"2\n")
            assert self._read_unclosed(file) == b"1\n"
            clock.return_value = 110.0
            handler.write(self.DT, b"3\n")
            assert self._read_unclosed(file) == b"1\n2\n3\n"

        handler.close()
        with gzip.open(file, "rb") as f:
            assert f.read() == b"1\n2\n3\n"
