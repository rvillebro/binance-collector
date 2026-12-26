import contextlib
import gzip
import logging
import pathlib
import time
from datetime import UTC, datetime, tzinfo
from typing import IO, Any

logger = logging.getLogger(__name__)

# On order book data level 9 takes several times the CPU of level 6, for files only a few percent smaller.
_COMPRESS_LEVEL = 6
_EXTENSION = ".jsonl.gz"


class CompressedBytesTracker:
    """File object for GzipFile that counts the compressed bytes passed on to the real file."""

    def __init__(self, file_obj: IO[bytes]):
        self.file_obj = file_obj
        self.bytes_written = 0

    def write(self, data: bytes) -> int:
        bytes_written = self.file_obj.write(data)
        self.bytes_written += bytes_written
        return bytes_written

    def flush(self) -> None:
        self.file_obj.flush()


class DatetimeFileHandler:
    """A file handler that writes data to a gzip-compressed file with a timestamp in the filename.

    It only writes to files it created itself. If the file for a date already exists, it creates
    the next free part instead: ``2024-01-15.jsonl.gz``, then ``2024-01-15_002.jsonl.gz``, and so on.
    So it never appends to a file that a crash left unfinished, and two processes never share one.

    A write also flushes to the operating system if *flush_interval* seconds have passed since
    the last flush (0 flushes every write), so a killed process loses little data. Each flush
    makes the file slightly larger. There is no timer: data written since the last flush waits
    for the next write or for close(). The first write to a newly opened file always flushes.

    After a failed write, the file is abandoned, since its contents may be cut off anywhere.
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
        self._last_flush: float | None = None  # of the open file; None until its first flush

        self._gzip: gzip.GzipFile | None = None
        self._raw: IO[bytes] | None = None
        self._tracker: CompressedBytesTracker | None = None
        self._closed_bytes = 0  # written to files that are closed again
        self._current: pathlib.Path | None = None  # the open file's path before any part number
        self._created: dict[pathlib.Path, pathlib.Path] = {}  # the same path -> the file created for it

    def _filepath(self, dt: datetime) -> pathlib.Path:
        dt_str = dt.astimezone(self.dt_timezone).strftime(self.dt_format)
        return pathlib.Path(self.filepath_pattern.replace("{dt}", dt_str))

    def _open(self, filepath: pathlib.Path) -> None:
        if filepath in self._created:  # e.g. a late message just after midnight
            self._raw = self._created[filepath].open("ab")
        else:
            filepath.parent.mkdir(parents=True, exist_ok=True)
            self._created[filepath], self._raw = _create_next_part(filepath)
        self._tracker = CompressedBytesTracker(self._raw)
        self._gzip = gzip.GzipFile(filename="", fileobj=self._tracker, mode="wb", compresslevel=_COMPRESS_LEVEL)
        self._current = filepath
        self._last_flush = None

    def write(self, dt: datetime, data: bytes) -> None:
        filepath = self._filepath(dt)
        if self._current != filepath:
            self.close()
            self._open(filepath)
        assert self._gzip is not None
        try:
            self._gzip.write(data)
            now = time.monotonic()
            if self._last_flush is None or now - self._last_flush >= self.flush_interval:
                self._gzip.flush()
                self._last_flush = now
        except BaseException:
            self._abandon(filepath)
            raise

    def _abandon(self, filepath: pathlib.Path) -> None:
        """Close the file after a failed write, and delete it if nothing was ever written to it."""
        created = self._created[filepath]
        with contextlib.suppress(Exception):
            self.close()  # likely to fail for the same reason as the write
        self._created.pop(filepath, None)
        with contextlib.suppress(Exception):  # don't hide the write error
            if not _has_data(created):
                created.unlink()

    def close(self) -> None:
        """Finish and close the open file, if any. The handler can be used again afterwards."""
        gzip_file, raw, current = self._gzip, self._raw, self._current
        if self._tracker is None or gzip_file is None or raw is None or current is None:
            return
        try:
            try:
                gzip_file.close()
            finally:
                raw.close()  # GzipFile leaves a fileobj it was given open
        except BaseException:
            del self._created[current]  # it may be cut off, so never append to it
            raise
        finally:
            self._closed_bytes += self._tracker.bytes_written
            self._gzip = self._raw = self._tracker = self._current = None

    def __enter__(self) -> "DatetimeFileHandler":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    @property
    def total_bytes_written(self) -> int:
        """Total compressed bytes written across all files, including gzip headers and trailers."""
        return self._closed_bytes + (self._tracker.bytes_written if self._tracker else 0)


def _create_next_part(filepath: pathlib.Path) -> tuple[pathlib.Path, IO[bytes]]:
    """Create *filepath*, or its first free numbered part if it exists, and open it for writing."""
    extension = _EXTENSION if filepath.name.endswith(_EXTENSION) else filepath.suffix
    stem = filepath.name.removesuffix(extension)
    path, part = filepath, 1
    while True:
        try:
            file = path.open("xb")
        except FileExistsError:
            part += 1
            path = filepath.with_name(f"{stem}_{part:03}{extension}")
            continue
        if part > 1:
            logger.info("%s already exists, writing to %s", filepath, path.name)
        return path, file


def _has_data(path: pathlib.Path) -> bool:
    """Whether anything can be read from the start of a gzip file."""
    try:
        with gzip.open(path) as f:
            return bool(f.read(1))
    except EOFError:
        return False
