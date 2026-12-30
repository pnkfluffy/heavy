"""Which gates wait for which suite runs, so the gate stops a Heavy client that only stale PR targets wait for."""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from concurrent.futures import Future

from gate_state import PRBase


PRBases = Mapping[tuple[int, str], tuple[str, int]]


def stale(pr_bases: PRBases, sha: str, base: PRBase | None) -> bool:
    """A PR gate of `sha` whose base a retarget or a newer pass superseded; a branch head gate (no base) never is."""
    return base is not None and pr_bases.get((base.number, sha)) != (base.ref, base.generation)


class Waits:
    """The suite runs (suite_future keys) that one gate waits for; ready once the gate has asked for all of them."""

    def __init__(self, sha: str, base: PRBase | None) -> None:
        self.sha: str = sha
        self.base: PRBase | None = base
        self.ready: bool = False
        self.flights: set[str] = set()
        self.future: Future[str] | None = None

    def done(self) -> bool:
        return self.future is not None and self.future.done()


def stoppable(waits: Iterable[Waits], pr_bases: PRBases) -> set[str]:
    """The runs that stale PR gates wait for and no live gate does; nothing while a live gate has not asked yet."""
    by_staleness: dict[bool, set[str]] = {True: set(), False: set()}
    for wait in waits:
        superseded = stale(pr_bases, wait.sha, wait.base)
        if not superseded and not wait.ready:
            return set()
        by_staleness[superseded].update(wait.flights)
    return by_staleness[True] - by_staleness[False]
