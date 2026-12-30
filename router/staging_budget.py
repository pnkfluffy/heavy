"""Bound the router's own attempt staging, preserving active jobs."""
import contextlib
import fcntl
import json
import os
import re
import shutil
import stat
import time
from collections.abc import Generator, Iterator
from typing import IO, NoReturn, Optional, cast

import locks

JOB = re.compile(r'^\d{14}-[0-9a-f]{4}(?:-reconcile)?$')
DEFAULT_CAP = 2 * 1024 * 1024 * 1024
# A reservation covers bounded console, proof snapshots, and bounded reconciliation.
DEFAULT_RESERVATION = 256 * 1024 * 1024


def _fail(error: OSError) -> NoReturn:
    raise error


def _size(path: str) -> int:
    total = 0
    for root, dirs, files in os.walk(path, followlinks=False, onerror=_fail):
        total += os.lstat(root).st_size
        total += sum(os.lstat(link).st_size for link in (os.path.join(root, name) for name in dirs) if os.path.islink(link))
        for name in files:
            with contextlib.suppress(FileNotFoundError):
                total += os.lstat(os.path.join(root, name)).st_size
    return total


def live_jobs(running: str) -> set[str]:
    live: set[str] = set()
    try:
        names = os.listdir(running)
    except FileNotFoundError:
        return live
    for name in names:
        if not name.endswith('.json'):
            continue
        with contextlib.suppress(OSError, ValueError, TypeError, KeyError):
            with open(os.path.join(running, name)) as source:
                entry = cast("dict[str, object]", json.load(source))
            os.kill(int(cast(str, entry['pid'])), 0)
            job = entry.get('job')
            if isinstance(job, str):
                live.add(job)
    return live


class Budget:
    def __init__(self, parent: str, running: str, cap: int = DEFAULT_CAP, reservation: int = DEFAULT_RESERVATION) -> None:
        self.parent: str = os.path.abspath(parent)
        self.running: str = running
        self.cap: int = int(cap)
        self.reservation: int = int(reservation)
        self.handles: dict[str, IO[str]] = {}
        self.inodes: dict[str, tuple[int, int]] = {}
        self.evicted: list[str] = []
        if self.cap <= 0 or self.reservation <= 0:
            raise ValueError('invalid staging budget')

    @contextlib.contextmanager
    def _locked(self, deadline: Optional[float] = None) -> Generator[None, None, None]:
        os.makedirs(self.parent, mode=0o700, exist_ok=True)
        if os.path.islink(self.parent):
            raise ValueError('unsafe staging root')
        with locks.held(os.path.join(self.parent, '.budget.lock'), deadline=deadline):
            yield

    def _entries(self) -> Iterator[tuple[str, str, int, int]]:
        for name in os.listdir(self.parent):
            if name == '.budget.lock':
                continue
            path = os.path.join(self.parent, name)
            with contextlib.suppress(FileNotFoundError):
                st = os.lstat(path)
                yield name, path, st.st_mtime_ns, (_size(path) if stat.S_ISDIR(st.st_mode) else st.st_size)

    @staticmethod
    def _active(path: str) -> bool:
        lease_path = os.path.join(path, '.active')
        try:
            fd = os.open(lease_path, os.O_RDWR | getattr(os, 'O_NOFOLLOW', 0))
            lease = os.fdopen(fd, 'r+')
        except FileNotFoundError:
            return False
        except OSError:
            return True
        with lease:
            return not locks.acquired(lease)

    def acquire(self, job: str) -> bool:
        if not JOB.fullmatch(job):
            raise ValueError('invalid job id')
        with self._locked():
            active = live_jobs(self.running)
            entries = [(stamp, name, path, size, not JOB.fullmatch(name) or not os.path.isdir(path) or os.path.islink(path)
                        or name.removesuffix('-reconcile') in active or self._active(path))
                       for name, path, stamp, size in self._entries()]
            # A live lease reserves its whole budget even before it writes bytes.
            used = sum(max(size, self.reservation) if busy else size for _, _, _, size, busy in entries)
            for _, name, path, size, busy in sorted(entries):
                if used + self.reservation <= self.cap:
                    break
                if not busy and name != job:
                    shutil.rmtree(path)
                    self.evicted.append(name)
                    used -= size
            if used + self.reservation > self.cap:
                return False
            path = os.path.join(self.parent, job)
            if os.path.lexists(path):
                return False
            os.mkdir(path, 0o700)
            handle = open(os.path.join(path, '.active'), 'a')
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.handles[job] = handle
            st = os.lstat(path)
            self.inodes[job] = (st.st_dev, st.st_ino)
            return True

    def adopt(self, job: str, fd: int) -> None:
        """Recover an inherited, still-locked lease after a router re-exec."""
        if not JOB.fullmatch(job):
            raise ValueError('invalid job id')
        path = os.path.join(self.parent, job, '.active')
        st = os.lstat(path)
        actual = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or (st.st_dev, st.st_ino) != (actual.st_dev, actual.st_ino):
            raise ValueError('lease does not match staging directory')
        self.handles[job] = os.fdopen(fd, 'a')
        directory = os.lstat(os.path.dirname(path))
        self.inodes[job] = (directory.st_dev, directory.st_ino)

    def release(self, job: str, delete: bool = True, deadline: Optional[float] = None) -> bool:
        if not JOB.fullmatch(job):
            raise ValueError('invalid job id')
        handle = self.handles.pop(job, None)
        expected = self.inodes.pop(job, None)
        if handle is None:
            return False
        try:
            with self._locked(deadline=deadline):
                path, current = os.path.join(self.parent, job), None
                with contextlib.suppress(FileNotFoundError):
                    current = os.lstat(path)
                if delete and current and stat.S_ISDIR(current.st_mode) and (current.st_dev, current.st_ino) == expected:
                    shutil.rmtree(path)
                return True
        finally:
            handle.close()


def prune_proof_manifests(directory: str, now: Optional[float] = None) -> None:
    """Remove router manifests after seven days without following links."""
    cutoff = (time.time() if now is None else now) - 7 * 24 * 60 * 60
    try:
        entries = os.scandir(directory)
    except FileNotFoundError:
        return
    with entries:
        for entry in entries:
            if not entry.name.endswith('.json') or not JOB.fullmatch(entry.name[:-5]):
                continue
            with contextlib.suppress(FileNotFoundError):
                info = entry.stat(follow_symlinks=False)
                if stat.S_ISREG(info.st_mode) and info.st_mtime < cutoff:
                    os.unlink(entry.path)
