"""The cores that in-place agent runs hold in agent-run.slice. Python 3.9, standard library only.

A claim is a file in the claims folder named <pid>-<start>, where start is field 22 of /proc/<pid>/stat (clock ticks
since boot), holding the cores of that process's run. The heavy process that claims is the watcher of its in-place
run until the command ends, so a claim ends with that process: a claim whose pid is gone or now names a later
process counts for nothing and is removed at the next read, with no cleanup after a crash. claims() holds the lock
of the folder, so calls that decide at the same moment read and claim one after another."""
import contextlib
import os
import time
from collections.abc import Generator
from pathlib import Path
from typing import NamedTuple

import locks

LOCK_WAIT_S = 5.0


def started(pid: int) -> str:
    """Field 22 of /proc/<pid>/stat. OSError: there is no such process."""
    return Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()[19]


class Ledger(NamedTuple):
    folder: str

    def claimed(self) -> float:
        """The cores of the live claims. A claim of an ended process or one that does not parse is removed."""
        total = 0.0
        for name in os.listdir(self.folder):
            path = os.path.join(self.folder, name)
            pid, _, start = name.partition("-")
            try:
                cores = float(Path(path).read_text())
                if started(int(pid)) != start:
                    raise ProcessLookupError(name)
                total += cores
            except (OSError, ValueError, IndexError):
                with contextlib.suppress(OSError):
                    os.unlink(path)
        return total

    def claim(self, cores: float) -> None:
        """Claim cores for this process; a second claim replaces the first."""
        Path(self.folder, f"{os.getpid()}-{started(os.getpid())}").write_text(repr(cores))


@contextlib.contextmanager
def claims(folder: str) -> Generator[Ledger, None, None]:
    """The Ledger of folder, under its exclusive lock (<folder>.lock) until the block ends. TimeoutError when the
    lock is not free within LOCK_WAIT_S: heavy then routes the call rather than wait without end."""
    os.makedirs(folder, 0o700, exist_ok=True)
    with locks.held(folder + ".lock", deadline=time.monotonic() + LOCK_WAIT_S):
        yield Ledger(folder)
