import gzip
import pathlib
import time
from datetime import UTC, datetime, tzinfo
from typing import IO, Any

from binance_collector.gzip_repair import repair_unfinished_gzip


class CompressedBytesTracker:
    """Wrapper that tracks compressed bytes written to underlying file object.

    Tracks all bytes written to disk during the current session, including
    gzip headers, compressed data, and trailers. Does not include pre-existing
    file size when appending to existing files.
    """

    def __init__(self, file_obj: IO[bytes]):
        self.file_obj = file_obj
        self.bytes_written = 0

    def write(self, data: bytes) -> int:
        bytes_written = self.file_obj.write(data)
        self.bytes_written += bytes_written
        return bytes_written

    def flush(self) -> None:
        self.file_obj.flush()

    def set_file_obj(self, new_file_obj: IO[bytes]) -> None:
        """Set a new file object, properly closing the old one."""
        if self.file_obj:
            self.file_obj.close()
        self.file_obj = new_file_obj

    def __getattr__(self, name: str) -> Any:
        return getattr(self.file_obj, name)


class DatetimeFileHandler:
    """A file handler that writes data to a gzip-compressed file with a timestamp in the filename.

    Tracks total bytes written to disk across all files during the session,
    including gzip headers, compressed data, and trailers.

    A write also flushes to the operating system if *flush_interval* seconds have passed since
    the last flush (0 flushes every write), so a killed process loses little data. Each flush
    makes the file slightly larger. There is no timer: data written since the last flush waits
    for the next write or for close().

    Before a file is first appended to, it is repaired if a crash left it unfinished. That reads
    the whole file, so async callers should call prepare() in a thread before the first write.
    """

    def __init__(
        self,
        filepath_pattern: str,
        dt_format: str = "%Y-%m-%d",
        dt_timezone: tzinfo = UTC,
        flush_interval: float = 0.0,
    ):
        self.filepath_pattern = filepath_pattern
        self.dt_format = dt_format
        self.dt_timezone = dt_timezone
        self.flush_interval = flush_interval
        self._last_flush = float("-inf")

        self._handle: gzip.GzipFile | None = None
        self._tracker: CompressedBytesTracker | None = None
        self._current_filepath: pathlib.Path | None = None
        self._appendable: set[pathlib.Path] = set()  # checked, or written by this handler

    def _filepath(self, dt: datetime) -> pathlib.Path:
        dt_str = dt.astimezone(self.dt_timezone).strftime(self.dt_format)
        return pathlib.Path(self.filepath_pattern.format(dt=dt_str))

    def prepare(self, dt: datetime) -> None:
        """Repair the file for *dt* if a crash left it unfinished. Call before the first write."""
        self._ensure_appendable(self._filepath(dt))

    def _ensure_appendable(self, filepath: pathlib.Path) -> None:
        if filepath not in self._appendable:
            repair_unfinished_gzip(filepath)
            self._appendable.add(filepath)

    def _update_handle(self, filepath: pathlib.Path) -> gzip.GzipFile:
        if self._handle:
            self._handle.close()
        self._ensure_appendable(filepath)
        # Create directory if it doesn't exist
        filepath.parent.mkdir(parents=True, exist_ok=True)
        # Create or update tracker with new file object
        file_obj = filepath.open("ab")
        if self._tracker is None:
            self._tracker = CompressedBytesTracker(file_obj)
        else:
            self._tracker.set_file_obj(file_obj)
        return gzip.GzipFile(fileobj=self._tracker, mode="ab")

    def write(self, dt: datetime, data: bytes) -> None:
        filepath = self._filepath(dt)
        if self._current_filepath != filepath:
            self._handle = self._update_handle(filepath)
            self._current_filepath = filepath
        if self._handle:
            self._handle.write(data)
            now = time.monotonic()
            if now - self._last_flush >= self.flush_interval:
                self._handle.flush()
                self._last_flush = now

    def close(self) -> None:
        if self._handle:
            self._handle.close()
        # Since GzipFile doesn't close the fileobj, we must close it explicitly
        if self._tracker and hasattr(self._tracker, "file_obj"):
            self._tracker.file_obj.close()

    def __enter__(self) -> "DatetimeFileHandler":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    @property
    def total_bytes_written(self) -> int:
        """Get the total number of bytes written to disk across all files.

        This includes gzip headers, compressed data, and trailers for all
        files written during the current session. Does not include pre-existing
        file sizes when appending.
        """
        return self._tracker.bytes_written if self._tracker else 0
