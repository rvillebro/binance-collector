"""Make a gzip file safe to append to after a crash.

A killed process leaves its last gzip member without an end. Appending another member
after it makes the file unreadable to standard gzip readers, so it must be finished first.
"""

import gzip
import logging
import os
import pathlib
import shutil
import zlib
from collections.abc import Generator

__all__ = ["repair_unfinished_gzip"]

logger = logging.getLogger(__name__)

_CHUNK_SIZE = 256 * 1024
_REPAIR_LEVEL = 6  # about 10x faster than the default 9 on order book data, for files about 4% larger


def _decompress(path: pathlib.Path) -> Generator[bytes]:
    """Yield everything that can be read from *path*, then raise EOFError if its last member is unfinished.

    ``gzip.open`` can't be used for this: it raises before returning the last data it decoded.
    """
    member = None
    with path.open("rb") as f:
        while chunk := f.read(_CHUNK_SIZE):
            while chunk:
                if member is None:
                    chunk = chunk.lstrip(b"\0")  # zero padding is allowed between members
                    if not chunk:
                        break
                    member = zlib.decompressobj(wbits=31)
                yield member.decompress(chunk)
                if not member.eof:
                    break
                chunk = member.unused_data
                member = None
    if member is not None:
        raise EOFError(f"{path} ends inside a gzip member")


def repair_unfinished_gzip(path: pathlib.Path) -> None:
    """Ensure a gzip JSONL file can be appended to; does nothing if it is missing or intact.

    An unfinished file is rewritten with every complete line that can be read from it, and
    replaced atomically. A file that is corrupt in some other way is renamed to ``*.corrupt``
    instead, because data after the damage may still be recoverable by hand.

    No other process may be writing to the file. This reads the whole file, so call it off
    the event loop.
    """
    if not path.exists():
        return
    try:
        for _ in _decompress(path):
            pass
    except EOFError:
        _rewrite_complete_lines(path)
    except zlib.error as e:
        moved_to = _move_aside(path)
        logger.error("%s is corrupt (%s); moved it to %s and starting a new file", path, e, moved_to)


def _rewrite_complete_lines(path: pathlib.Path) -> None:
    logger.warning("%s was left unfinished, repairing it", path)
    temp_path = path.with_name(path.name + ".repairing")
    partial_line = b""
    try:
        with temp_path.open("wb") as raw:
            with gzip.GzipFile(filename="", fileobj=raw, mode="wb", compresslevel=_REPAIR_LEVEL) as out:
                try:
                    for data in _decompress(path):
                        lines, newline, rest = data.rpartition(b"\n")
                        if newline:
                            out.write(partial_line + lines + newline)
                            partial_line = rest
                        else:
                            partial_line += rest
                except EOFError:
                    pass  # expected: this is the unfinished end
            raw.flush()
            os.fsync(raw.fileno())
        shutil.copymode(path, temp_path)
        temp_path.replace(path)
    except BaseException:
        temp_path.unlink(missing_ok=True)
        raise
    logger.info("Repaired %s, dropping %d bytes of an incomplete last line", path, len(partial_line))


def _move_aside(path: pathlib.Path) -> pathlib.Path:
    target = path.with_name(path.name + ".corrupt")
    n = 1
    while target.exists():
        n += 1
        target = path.with_name(f"{path.name}.corrupt{n}")
    path.rename(target)
    return target
