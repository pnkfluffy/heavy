"""Process identities and job registrations on the caller."""

from collections.abc import Callable
from contextlib import suppress
from contextvars import ContextVar
from functools import lru_cache, wraps
import json
import os
import socket
import stat
import time
from typing import Optional, TypeVar, cast

from typed import ObjectMap, object_map

Process = tuple[str, Optional[str]]
Function = TypeVar("Function", bound=Callable[..., object])
_processes: "ContextVar[Optional[LinuxProcesses]]" = ContextVar("caller_processes", default=None)


def process_passes(function: Function) -> Function:
    @wraps(function)
    def wrapped(*args: object, **kwargs: object) -> object:
        token = _processes.set(LinuxProcesses())
        try:
            return function(*args, **kwargs)
        finally:
            _processes.reset(token)
    return cast(Function, wrapped)


def next_process_pass() -> None:
    _processes.set(LinuxProcesses())


@lru_cache(maxsize=1)
def linux_clock() -> Optional[tuple[int, int]]:
    with suppress(OSError, ValueError, StopIteration):
        with open("/proc/stat") as stream:
            boot = next(int(line.split()[1]) for line in stream if line.startswith("btime "))
        return boot, os.sysconf("SC_CLK_TCK")
    return None


def process_table() -> "Optional[LinuxProcesses]":
    if linux_clock() is not None:
        return _processes.get() or LinuxProcesses()


class LinuxProcesses:
    def __init__(self) -> None:
        self.rows: dict[int, Process] = {}

    def get(self, pid: int) -> Optional[Process]:
        if pid in self.rows:
            return self.rows[pid]
        try:
            with open(f"/proc/{pid}/stat", "rb") as stream:
                fields = stream.read().rpartition(b") ")[2].split()
            state = fields[0].decode("ascii")
            boot, hz = cast("tuple[int, int]", linux_clock())
            start = time.strftime("%a %b %e %H:%M:%S %Y", time.localtime(boot + int(fields[19]) // hz))
            row: Process = state, " ".join(start.split())
            if state != "Z":
                self.rows[pid] = row
            return row
        except (OSError, ValueError, IndexError, OverflowError):
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return None
            except OSError:
                pass
            return "?", None


def same_file(first: os.stat_result, second: os.stat_result) -> bool:
    return (first.st_dev, first.st_ino, first.st_mtime_ns) == (second.st_dev, second.st_ino, second.st_mtime_ns)


def prune_dead(path: str, opened: os.stat_result, row: ObjectMap, hostname: Optional[str]) -> None:
    if (stat.S_ISREG(opened.st_mode) and opened.st_uid == os.getuid() and row.get("caller_hostname", hostname) == hostname
            and same_file(opened, os.lstat(path))):
        os.unlink(path)


def registrations(directory: str, exclude: Optional[str] = None, *, prune: bool = False) -> list[ObjectMap]:
    out: list[ObjectMap] = []
    try:
        names = os.listdir(directory)
    except OSError:
        return out
    hostname = socket.gethostname() if prune and not os.path.islink(directory) else None
    for name in names:
        path = os.path.join(directory, name)
        if not name.endswith(".json") or path == exclude:
            continue
        with suppress(OSError, ValueError, OverflowError):
            with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)) as stream:
                opened = os.fstat(stream.fileno()) if hostname else None
                row = object_map(cast(object, json.load(stream)))
            if type(pid := row.get("pid")) is not int or pid <= 0:
                continue
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                if opened is not None:
                    prune_dead(path, opened, row, hostname)
                continue
            out.append(row)
    return out
