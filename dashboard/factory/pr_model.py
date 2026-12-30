"""The typed core of the PR view. prs.py reads the API object into Fact rows; every landing adapter parses its
landings into one Landed record that Rows.land() folds the same way; state_of() places a row at a moment and Fact.row()
is its entry in the `prs` list. Python 3.9, standard library only."""
from dataclasses import dataclass, field, replace
from typing import Literal, Optional, Union

from model import Json

Stage = Literal["landing", "merge", "batch", "verdict", "revert", "release"]
State = Literal["in_gate", "waiting_gate", "landed", "in_batch", "waiting_batch", "red_batch", "culprit", "reverted",
                "fixed_later", "released", "direct", "verified", "no_verdict", "no_release"]
STATES: dict[State, tuple[Stage, str]] = {
    "in_gate": ("landing", "in gate"),
    "waiting_gate": ("landing", "waiting for a gate"),
    "landed": ("merge", "landed"),
    "in_batch": ("batch", "in batch"),
    "waiting_batch": ("batch", "waiting for a batch"),
    "red_batch": ("verdict", "red batch"),
    "culprit": ("verdict", "named culprit"),
    "reverted": ("revert", "reverted"),
    "fixed_later": ("revert", "fixed by a later landing"),
    "released": ("release", "released"),
    "direct": ("release", "straight from Merge, no merge batch"),
    "verified": ("release", "verified green"),
    "no_verdict": ("batch", "no verdict after an hour"),
    "no_release": ("merge", "no release after an hour"),
}
GREEN = frozenset(("green", "passed"))
RED = frozenset(("red", "inherited"))
FIXED = {"green batch", "red specs pass again", "main already green", "bisect: main already green", "fixed (reverted)"}
RECENT_S = 3600
AT_MERGE_S = 300
TITLE_MAX = 60
Key = Union[int, str]


def at_or_before(t: Optional[float], now: float) -> bool:
    return t is not None and t <= now


def short(title: Optional[str]) -> str:
    title = " ".join(str(title or "").split())
    return title if len(title) <= TITLE_MAX else title[:TITLE_MAX - 1].rstrip() + "…"


def batch_verdict(outcome: str) -> str:
    """The verdict of a first batch from its batch-history outcome: a culprit's or a reverted PR's batch was red."""
    return "red" if outcome in ("reverted", "culprit") else outcome


@dataclass(frozen=True)
class PrRevert:
    state: Literal["reverted", "fixed_later"]
    ref: Optional[str]
    at: float

    def to_json(self) -> dict[str, Json]:
        return {"state": self.state, "ref": self.ref, "at": self.at}


@dataclass(frozen=True)
class Landed:
    at: float
    pr: Optional[int] = None
    sha: Optional[str] = None
    title: Optional[str] = None
    task: Optional[str] = None
    batch: Optional[str] = None
    verdict: Optional[str] = None
    verdict_at: Optional[float] = None
    ready: Optional[float] = None


@dataclass
class Fact:
    line: str
    key: Key
    pr: Optional[int] = None
    sha: Optional[str] = None
    title: Optional[str] = None
    task: Optional[str] = None
    gate: Optional[Literal["in_gate", "waiting_gate"]] = None
    ready: Optional[float] = None
    gate_start: Optional[float] = None
    landed: Optional[float] = None
    batch: Optional[str] = None
    batch_start: Optional[float] = None
    verdict: Optional[str] = None
    verdict_at: Optional[float] = None
    running: bool = False
    red: bool = False
    blocked_by: Optional[str] = None
    culprit: Optional[str] = None
    revert: Optional[PrRevert] = None
    back: bool = False
    jobs: list[str] = field(default_factory=list)
    gates: list[tuple[float, dict[str, Json]]] = field(default_factory=list)

    def row(self, state: State) -> dict[str, Json]:
        stage, words = STATES[state]
        sub = (f"blocked by {self.blocked_by}" if state == "red_batch" and self.blocked_by
               else "Passed on retry" if state == "verified" and self.verdict == "flaky"
               else words)
        return {"key": f"{self.line}:{self.key}", "line": self.line, "pr": self.pr, "sha": self.sha, "batch": self.batch,
                "title": short(self.title), "stage": stage, "state": state, "back": self.back and state == "reverted",
                "sub": sub,
                "times": {"ready": self.ready, "gate_start": self.gate_start, "landed": self.landed,
                          "batch_start": self.batch_start, "verdict": self.verdict_at},
                "verdict": self.verdict, "revert": None if self.revert is None else self.revert.to_json(),
                "task": self.task, "jobs": [*self.jobs], "gates": [g for _, g in sorted(self.gates, key=lambda g: g[0])]}


class Rows:
    """Facts by (line, key); the key is the PR number, else the landed commit, else the queued job. A commit seen
    with its PR is that PR's row from then on, so a PR named only by its commit is never a second row."""

    def __init__(self) -> None:
        self.by: dict[tuple[str, Key], Fact] = {}
        self.pr_of: dict[tuple[str, str], int] = {}

    def get(self, line: str, pr: Optional[int] = None, sha: Optional[str] = None, ident: str = "") -> Fact:
        sha8 = (sha or "")[:8]
        if pr is None and not ident:
            pr = self.pr_of.get((line, sha8))
        elif pr is not None and sha8:
            self.pr_of[line, sha8] = pr
            if (line, sha8) in self.by and (line, pr) not in self.by:
                self.by[line, pr] = replace(self.by.pop((line, sha8)), pr=pr, key=pr)
        key: Key = pr if pr is not None else ident or sha8
        fact = self.by.setdefault((line, key), Fact(line, key, pr, sha8 or None))
        fact.sha = fact.sha or sha8 or None
        return fact

    def land(self, line: str, x: Landed, now: float) -> Fact:
        f = self.get(line, x.pr, x.sha)
        f.title, f.task, f.landed, f.batch = f.title or x.title, f.task or x.task, x.at, x.batch
        f.ready = f.ready if x.ready is None else x.ready
        if at_or_before(x.verdict_at, now):
            f.verdict, f.verdict_at = x.verdict, x.verdict_at
        return f


@dataclass(frozen=True)
class Floor:
    """What places the rows of one project: its type, its merge batch, its newest live release, the newest landing a
    green batch or the verified ref covers (main is linear: all landings before it too) and whether verdicts were read."""
    direct: bool
    batch: bool
    release_at: Optional[float]
    green_to: float
    verdicts_read: bool
    pulls: bool


def state_of(f: Fact, floor: Floor, now: float) -> Optional[State]:
    """The furthest state the PR has reached at `now`, or None when it left the view."""
    rv = f.revert
    reverted = rv is not None and rv.state == "reverted"
    if rv is not None and reverted and (f.back or now - rv.at < RECENT_S):
        return "reverted"
    if f.culprit:
        return "culprit"
    if rv is not None and now - rv.at < RECENT_S:
        return rv.state
    if f.red:
        return "red_batch"
    return f.gate if f.landed is None or reverted else landed_state(f, f.landed, floor, now)


def landed_state(f: Fact, landed: float, floor: Floor, now: float) -> Optional[State]:
    recent = now - landed < RECENT_S
    released = floor.release_at is not None and floor.release_at <= now and landed <= floor.release_at
    if released and (recent or floor.batch and f.verdict not in GREEN):
        return "released"
    if floor.direct and floor.release_at:
        return None if released else "landed" if recent else "no_release"
    if floor.direct:
        return None if not recent else "landed" if now - landed < AT_MERGE_S else "direct"
    return batch_state(f, landed, floor, now) if floor.batch else "landed" if recent else None


def batch_state(f: Fact, landed: float, floor: Floor, now: float) -> Optional[State]:
    recent = now - landed < RECENT_S
    covered = landed <= floor.green_to and (f.verdict not in RED or floor.pulls and landed < floor.green_to)
    if f.verdict in GREEN or covered and not f.running:
        return "verified" if recent else None
    if f.running:
        return "in_batch"
    if f.verdict not in RED:
        return "waiting_batch" if recent else "no_verdict" if floor.verdicts_read else None
    return "landed" if recent else None
