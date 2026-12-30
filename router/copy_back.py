"""Copy-back through a stage: rsync writes job outputs into a fresh folder, publish() moves them into place.

Each destination is opened one component at a time without following links, from the caller's folder or an
allowed env folder, so a link in the destination path stops the copy-back before anything moves. publish() checks
every entry before it moves the first one. A caller entry that the copy would replace is kept in
.heavy-replaced-<job> when it changed after the job started or has another type.
"""
import datetime
import errno
import fcntl
import hashlib
import os
import shutil
import stat
from collections.abc import Generator, Iterable
from contextlib import contextmanager, suppress
from typing import Optional, final

FOLDER = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0)


class Refused(ValueError):
    """The copy-back would write through a link or outside every allowed folder; nothing was published."""


def lock(folder: str, root: str) -> int:
    """Block until no other copy-back into root runs; the lock is held until the returned descriptor is closed."""
    os.makedirs(folder, mode=0o700, exist_ok=True)
    name = hashlib.sha256(os.fsencode(os.path.realpath(root))).hexdigest() + ".lock"
    fd = os.open(os.path.join(folder, name), os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0), 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX)
    return fd


def _under(path: str, base: str) -> bool:
    return path == base or path.startswith(base.rstrip("/") + "/")


def _job_start(job_id: str) -> float:
    try:
        return datetime.datetime.strptime(job_id[:14], "%Y%m%d%H%M%S").timestamp()
    except ValueError:
        return 0.0


def _child(parent: int, name: str, shown: str, create: bool = False) -> int:
    if create:
        with suppress(FileExistsError):
            os.mkdir(name, 0o700, dir_fd=parent)
    try:
        return os.open(name, FOLDER, dir_fd=parent)
    except OSError as error:
        if error.errno in (errno.ELOOP, errno.ENOTDIR, errno.EMLINK):
            raise Refused("%s is a symbolic link or not a folder" % shown)
        raise


def _walk(anchor: str, parts: list[str], create: bool = False) -> int:
    fd = os.open(anchor, FOLDER & ~os.O_NOFOLLOW)
    try:
        for index, part in enumerate(parts):
            child = _child(fd, part, os.path.join(anchor, *parts[:index + 1]), create)
            os.close(fd)
            fd = child
    except BaseException:
        os.close(fd)
        raise
    return fd


@contextmanager
def _closing(fd: int) -> Generator[int, None, None]:
    try:
        yield fd
    finally:
        os.close(fd)


def _kind(st: Optional[os.stat_result]) -> Optional[int]:
    return stat.S_IFMT(st.st_mode) if st is not None else None


def _restore_file(backup: int, target: int, name: str, old: os.stat_result) -> None:
    """Link only the finished copy into a missing path. Keep the original inode in the backup."""
    temporary = ".heavy-partial-" + os.urandom(12).hex()
    with os.fdopen(os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=backup), "rb") as source:
        if not os.path.samestat(old, os.fstat(source.fileno())):
            raise OSError("backup changed: " + name)
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, old.st_mode & 0o777, dir_fd=backup)
        try:
            with os.fdopen(fd, "wb") as restored:
                shutil.copyfileobj(source, restored)
            with suppress(FileExistsError):
                os.link(temporary, name, src_dir_fd=backup, dst_dir_fd=target, follow_symlinks=False)
        finally:
            os.unlink(temporary, dir_fd=backup)


def resolve_anchor(path: str, anchors: Iterable[str]) -> tuple[str, list[str]]:
    """Where a copy-back to path starts, as (real folder, components below it). The folder is the deepest prefix
    of path that first resolves to one of anchors, so links above an anchor are followed and a link below it,
    even one back to the same anchor, is left for the no-follow walk to refuse."""
    reals, seen, found = {os.path.realpath(folder) for folder in anchors}, set[str](), None
    parts = os.path.normpath(path).split("/")
    for cut in range(1, len(parts) + 1):
        real = os.path.realpath("/".join(parts[:cut]) or "/")
        if real in reals and real not in seen:
            seen.add(real)
            found = real, parts[cut:]
    if found is None:
        raise Refused("%s is outside the work tree and every allowed output folder" % path)
    return found


def refusal(path: str, anchors: Iterable[str], is_file: bool) -> Optional[str]:
    """Why a copy-back to path would be refused with what exists now, or None. Job start checks env pulls with
    this, so a path it admits is refused later only if a link appears in it during the job."""
    try:
        real, parts = resolve_anchor(path, anchors)
        with suppress(FileNotFoundError):
            os.close(_walk(real, parts[:-1] if is_file else parts))
    except (Refused, OSError) as error:
        return str(error)
    return None


@final
class CopyBack:
    """One job's copy-back into root and its allowed env folders."""

    def __init__(self, job_id: str, root: str, env_roots: Iterable[Optional[str]]) -> None:
        self.job, self.root, self.env_roots = job_id, root, [path for path in env_roots if path]
        self.started = _job_start(job_id)
        self.stages = set[str]()
        self.landed, self.replaced = list[str](), list[str]()

    def place(self, destination: str) -> tuple[str, str]:
        """The stage path to give rsync instead of destination, and the folder that destination's files are
        compared with (--compare-dest)."""
        folder = destination.endswith("/")
        under_root = _under(os.path.normpath(destination), os.path.normpath(self.root))
        anchor, parts = resolve_anchor(destination, [self.root] if under_root else self.env_roots)
        stage = [".heavy-stage-" + self.job]
        folders = parts if folder else parts[:-1]
        os.close(_walk(anchor, stage + folders, create=True))
        self.stages.add(anchor)
        staged = os.path.join(anchor, *(stage + parts))
        return staged + ("/" if folder else ""), os.path.join(anchor, *folders)

    def staged(self) -> list[str]:
        """The stage folders made so far."""
        return [os.path.join(anchor, ".heavy-stage-" + self.job) for anchor in sorted(self.stages)]

    def publish(self) -> None:
        """Move every staged entry into place. Raises Refused before the first move, or OSError after a partial
        one; self.landed names what is in place."""
        for moving in (False, True):
            for anchor in sorted(self.stages):
                with _closing(_walk(anchor, [".heavy-stage-" + self.job])) as source, _closing(_walk(anchor, [])) as target:
                    self._merge(source, target, anchor, [], moving)

    def _merge(self, source: int, target: int, anchor: str, parts: list[str], moving: bool) -> None:
        for name in sorted(os.listdir(source)):
            if name.startswith(".heavy-partial-"):
                continue
            rel = parts + [name]
            new = os.stat(name, dir_fd=source, follow_symlinks=False)
            old: Optional[os.stat_result] = None
            with suppress(FileNotFoundError):
                old = os.stat(name, dir_fd=target, follow_symlinks=False)
            shown = os.path.join(anchor, *rel)
            if _kind(new) == stat.S_IFDIR and _kind(old) == stat.S_IFLNK:
                raise Refused("%s is a symbolic link" % shown)
            if _kind(new) == _kind(old) == stat.S_IFDIR:
                with _closing(_child(source, name, name)) as inner, _closing(_child(target, name, shown)) as outer:
                    self._merge(inner, outer, anchor, rel, moving)
                continue
            if not moving:
                continue
            if old is not None and (_kind(old) != _kind(new) or old.st_ctime >= self.started):
                with _closing(_walk(anchor, [".heavy-replaced-" + self.job, *parts], create=True)) as backup:
                    os.rename(name, name, src_dir_fd=target, dst_dir_fd=backup)
                    self.replaced.append(os.path.join(anchor, ".heavy-replaced-" + self.job, *rel))
                    try:
                        os.rename(name, name, src_dir_fd=source, dst_dir_fd=target)
                    except OSError as error:
                        if _kind(old) == _kind(new) == stat.S_IFREG:
                            try:
                                _restore_file(backup, target, name, old)
                            except OSError as restore:
                                raise OSError(f"{error}; restore failed: {restore}") from error
                        raise
            else:
                os.rename(name, name, src_dir_fd=source, dst_dir_fd=target)
            self.landed.append(shown)
