"""A process that runs code from releases/<commit> holds a shared flock on that folder for its lifetime.

Release cleanup removes a release only while it holds the same flock exclusively, so a client that started through
`current/` before two deploys keeps its files. The lock is on the directory itself: no file is added to the release,
and its hash and mtimes stay as deployed."""
import contextlib, fcntl, os, re
from collections.abc import Generator
from typing import Optional, cast


def release_root(path: str) -> Optional[str]:
    """The releases/<commit> folder that holds path after resolving links, or None outside a release store."""
    parts = os.path.realpath(path).split(os.sep)
    for index in range(len(parts) - 1, 0, -1):
        if parts[index - 1] == "releases" and re.fullmatch("[0-9a-f]{40}", parts[index]):
            return os.sep.join(parts[:index + 1])
    return None


def hold(*paths: str) -> list[int]:
    """Take the shared lease of each release that holds one of paths, and return the open descriptors.

    A release whose folder cannot be locked gets no lease. Cleanup then cannot lock it either, and keeps it."""
    fds: list[int] = []
    for root in sorted(cast("set[str]", {release_root(path) for path in paths} - {None})):
        try:
            fd = os.open(root, os.O_RDONLY)
        except OSError:
            continue
        try:
            fcntl.flock(fd, fcntl.LOCK_SH)
        except OSError:
            os.close(fd)
            continue
        fds.append(fd)
    return fds


@contextlib.contextmanager
def exclusive(root: str) -> Generator[None, None, None]:
    """Hold the release exclusively. Raises BlockingIOError while any process holds its lease."""
    fd = os.open(root, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)
