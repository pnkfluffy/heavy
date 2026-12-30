"""Read the bounded CIQ journal in append order across rolls.

A journal is path, the previous generation path.1 of older releases, and the dated archives
path.<19-digit nanosecond stamp>[.gz] that segments() lists."""
import gzip
import json
import os
import re
from collections.abc import Callable
from contextlib import ExitStack, suppress
from io import BufferedIOBase, BufferedReader
from pathlib import Path
from typing import Optional, Union, cast, final

from typed import Json, JsonObject

StrPath = Union[str, os.PathLike[str]]
Identity = tuple[int, int]
Entry = tuple[float, JsonObject]


def identity(info: os.stat_result) -> Identity:
    return info.st_dev, info.st_ino


def file_identity(path: Path) -> Optional[Identity]:
    with suppress(FileNotFoundError):
        return identity(path.stat())
    return None


def segments(path: str) -> list[tuple[int, str]]:
    """The dated archives of path as (stamp, file), oldest first. A stamp with both a raw and a .gz file gives the
    .gz file. [] when the folder is missing."""
    directory, name = os.path.split(path)
    pattern = re.compile(re.escape(name) + r"\.([0-9]{19})(\.gz)?")
    try:
        names = os.listdir(directory or ".")
    except FileNotFoundError:
        return []
    found: dict[int, str] = {}
    for candidate in names:
        match = pattern.fullmatch(candidate)
        if match and (match[2] or int(match[1]) not in found):
            found[int(match[1])] = os.path.join(directory, candidate)
    return sorted(found.items())


def archives(path: Path, since: float) -> list[Path]:
    return [Path(file) for stamp, file in segments(str(path)) if stamp >= since * 10**9]


def open_archive(path: StrPath) -> BufferedIOBase:
    """A raw archive, or its .gz file when compression replaced it since it was listed."""
    name = str(path)
    if not name.endswith(".gz"):
        try:
            return open(name, "rb")
        except FileNotFoundError:
            name += ".gz"
    return gzip.open(name, "rb")


def _open(files: ExitStack, path: Path) -> Optional[BufferedReader]:
    with suppress(FileNotFoundError):
        return files.enter_context(path.open("rb"))
    return None


@final
class Journal:
    def __init__(self, path: StrPath, *, accept: Optional[Callable[[JsonObject], object]] = None,
                 required: bool = False) -> None:
        self.path, self.accept, self.required = Path(path), accept, required
        self.chunks: dict[Identity, tuple[int, list[Entry]]] = {}
        self.since = float("inf")

    def update(self, since: float) -> list[Entry]:
        """The rows at or after since. path.1 and path are opened and the archives listed again until no rename
        moved path.1 or path meanwhile."""
        names = self.path.with_suffix(self.path.suffix + ".1"), self.path
        chunks: dict[Identity, tuple[int, list[Entry]]] = {}
        with ExitStack() as files:
            while True:
                before = [file_identity(name) for name in names]
                legacy, active = (_open(files, name) for name in names)
                found = archives(self.path, since)
                opened = [identity(os.fstat(stream.fileno())) if stream else None for stream in (legacy, active)]
                if before == opened == [file_identity(name) for name in names]:
                    break
                files.close()
            if legacy:
                self.read(legacy, since, chunks)
            for segment in found:
                with suppress(FileNotFoundError), open_archive(segment) as stream:
                    self.read(stream, since, chunks)
            if active:
                self.read(active, since, chunks)
        if self.required and not chunks:
            raise FileNotFoundError(self.path)
        self.chunks, self.since = chunks, since
        return [entry for _, rows in chunks.values() for entry in rows]

    def read(self, stream: BufferedIOBase, since: float, chunks: dict[Identity, tuple[int, list[Entry]]]) -> None:
        """Read the lines of stream after the offset its chunk reached (a gzip stream only once), keeping the rows
        at or after since."""
        info = os.fstat(stream.fileno())
        key = identity(info)
        if key in chunks:
            return
        offset, rows = self.chunks.get(key, (0, [])) if since >= self.since else (0, [])
        compressed = isinstance(stream, gzip.GzipFile)
        if not compressed and offset > info.st_size:
            offset, rows = 0, []
        rows = [entry for entry in rows if entry[0] >= since]
        if not compressed or not offset:
            stream.seek(offset)
            for line in stream:
                if not line.endswith(b"\n"):
                    break
                offset += len(line)
                try:
                    row = cast(Json, json.loads(line))
                except ValueError:
                    continue
                if not isinstance(row, dict):
                    continue
                at = row.get("t")
                if (isinstance(at, (int, float)) and not isinstance(at, bool) and at >= since
                        and (self.accept is None or self.accept(row))):
                    rows.append((at, row))
        chunks[key] = offset, rows
