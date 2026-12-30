"""File locks of the router: an exclusive flock on a lock file, held for the life of a with block and freed by the
kernel when the holder dies, so no lock goes stale. Python 3.9, standard library only."""
from __future__ import annotations

import fcntl
import math
import time
from collections.abc import Callable, Generator
from contextlib import contextmanager
from typing import IO

Opener = Callable[[str], IO[str]]
POLL_S = .05


def append_open(path: str) -> IO[str]:
    return open(path, "a")


def acquired(stream: IO[str]) -> bool:
    try:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    return True


def remaining(deadline: float | None, limit: float = math.inf) -> float:
    """Seconds to the time.monotonic() deadline, at most limit; TimeoutError once the deadline has passed."""
    if deadline is None:
        return limit
    left = deadline - time.monotonic()
    if left <= 0:
        raise TimeoutError("operation timed out")
    return min(left, limit)


@contextmanager
def held(path: str, *, deadline: float | None = None, opener: Opener = append_open) -> Generator[IO[str], None, None]:
    """The lock of path; without a deadline the wait has no end."""
    with opener(path) as stream:
        if deadline is None:
            fcntl.flock(stream, fcntl.LOCK_EX)
        else:
            while not (remaining(deadline) and acquired(stream)):
                time.sleep(remaining(deadline, POLL_S))
        yield stream


@contextmanager
def attempt(path: str, *, opener: Opener = append_open) -> Generator[IO[str] | None, None, None]:
    """The lock of path when it is free now, else None."""
    with opener(path) as stream:
        yield stream if acquired(stream) else None


@contextmanager
def slot(prefix: str, count: int, deadline: float | None = None) -> Generator[int, None, None]:
    """The index of the first free lock of prefix.0 to prefix.<count - 1>, waiting until one is free."""
    while True:
        remaining(deadline)
        for index in range(count):
            with attempt(f"{prefix}.{index}") as stream:
                if stream is not None:
                    yield index
                    return
        time.sleep(remaining(deadline, POLL_S))


def append(path: str, text: str) -> None:
    """Append text to path under its own lock, so concurrent writers never interleave."""
    with held(path) as stream:
        stream.write(text)
