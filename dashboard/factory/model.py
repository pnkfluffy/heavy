"""Factory record readers and the typed steps of a bisect-and-revert case.

order() sorts numbers before ISO timestamp text. raw() keeps a JSON value as sent by the producer.
The revert variants share a kind tag. revert_path() handles each variant.
"""
import json
import statistics
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime
from os import PathLike
from typing import IO, Literal, NoReturn, Optional, SupportsFloat, SupportsInt, Union, cast

Json = Union[None, bool, int, float, str, list["Json"], dict[str, "Json"]]
Obj = Mapping[str, object]
Row = dict[str, Json]
load = cast("Callable[[IO[str]], object]", json.load)
loads = cast("Callable[[Union[str, bytes]], object]", json.loads)
StepId = Literal["landed", "red", "bisect", "checks", "revert_pr", "taken", "revert_gate", "revert_landed",
                 "sent_back", "relanded", "green"]
StepState = Literal["wait", "now", "done", "skip", "failed", "nodata"]
STEP_LABEL: dict[StepId, str] = {
    "landed": "culprit landed", "red": "red merge batch", "bisect": "bisect", "checks": "pre-revert checks",
    "revert_pr": "revert PR opened", "taken": "taken by the lander", "revert_gate": "revert gate",
    "revert_landed": "undo landed", "sent_back": "back to its author", "relanded": "landed again",
    "green": "green merge batch"}
RevertWord = Literal["none", "landed", "in gate", "queued", "opened", "refused", "reverted by hand", "already green"]
Ending = Literal["open", "reverted", "revert failed", "revert closed", "already green", "needs a person"]


def byte_lines(stream: IO[bytes], offset: int, size: int) -> Iterator[tuple[int, bytes]]:
    stream.seek(offset)
    while offset < size and (line := stream.readline(size - offset)):
        offset += len(line)
        yield offset, line


def read_json_file(path: Union[str, PathLike[str]], encoding: Optional[str] = None) -> Json:
    try:
        with open(path, encoding=encoding) as stream:
            return raw(load(stream))
    except (OSError, ValueError):
        return None


def json_object(line: Union[str, bytes]) -> Optional[Row]:
    try:
        row = loads(line)
    except ValueError:
        return None
    return cast(Row, row) if isinstance(row, dict) else None


def json_lines(lines: Iterable[Union[str, bytes]]) -> Iterator[Row]:
    return (row for line in lines if (row := json_object(line)) is not None)


def assert_never(value: NoReturn) -> NoReturn:
    raise AssertionError(f"unhandled variant: {value!r}")


def obj(value: object) -> Obj:
    return cast("dict[str, object]", value) if isinstance(value, dict) else {}


def record(row: Obj, *keys: str) -> Obj:
    for key in keys:
        row = obj(row.get(key))
    return row


def text(value: object) -> str:
    return value if isinstance(value, str) else ""


def as_float(value: object) -> float:
    return float(cast(Union[str, bytes, SupportsFloat], value))


def as_int(value: object) -> int:
    return int(cast(Union[str, bytes, SupportsInt], value))


def items(value: object) -> list[object]:
    return list(cast("Iterable[object]", value)) if isinstance(value, (list, tuple, set, frozenset, dict, str)) else []


def objs(value: object) -> list[Obj]:
    return [cast(Obj, v) for v in items(value) if isinstance(v, dict)]


def num(value: object) -> Optional[float]:
    return value if isinstance(value, (int, float)) else None


def must(value: object) -> float:
    if not isinstance(value, (int, float)):
        raise TypeError("not a number: %r" % (value,))
    return value


def ts(s: object) -> Optional[float]:
    if isinstance(s, (int, float)):
        return float(s)
    return datetime.fromisoformat(cast(str, s).replace("Z", "+00:00")).timestamp() if s else None


def stamp(value: object) -> float:
    return must(ts(value))


def median(v: Iterable[float]) -> Optional[float]:
    values = [x for x in v if x]
    return statistics.median(values) if values else None


def order(value: object) -> tuple[int, float, str]:
    return (0, n, "") if (n := num(value)) is not None else (1, 0.0, value) if isinstance(value, str) else (2, 0.0, "")


def raw(value: object) -> Json:
    return cast(Json, value)


def since(later: object, start: object) -> Optional[int]:
    return int(must(later) - must(start)) if later and start else None


@dataclass(frozen=True)
class Step:
    id: StepId
    at: Json = None
    end: Json = None
    state: StepState = "wait"
    note: str = ""
    branch: Literal["main", "revert", "back"] = "main"

    def to_json(self) -> dict[str, Json]:
        return {"id": self.id, "label": STEP_LABEL[self.id], "at": self.at, "end": self.end, "state": self.state,
                "note": self.note, "branch": self.branch}


def undo(sid: StepId, at: Json = None, state: StepState = "skip", note: str = "") -> Step:
    return Step(sid, at, None, state, note, "revert")


@dataclass(frozen=True)
class NoRevert:
    kind: Literal["no_revert"] = "no_revert"


@dataclass(frozen=True)
class StoodDown:
    at: Json
    kind: Literal["stood_down"] = "stood_down"


@dataclass(frozen=True)
class ByHand:
    at: Json
    ref: str
    of: str
    kind: Literal["by_hand"] = "by_hand"


@dataclass(frozen=True)
class Refused:
    at: Json
    why: str
    kind: Literal["refused"] = "refused"


@dataclass(frozen=True)
class RevertCommit:
    state: Literal["wait", "opened", "landed"]
    ref: str
    at: Json
    landed_at: Json
    kind: Literal["commit"] = "commit"


@dataclass(frozen=True)
class RevertPr:
    number: Json
    opened: Optional[float]
    taken: Optional[float]
    precheck: str
    gate: tuple[Optional[float], Optional[float]]
    verdict: str
    landed_at: Optional[float]
    merge_sha: str
    stop: Optional[Literal["failed", "closed"]]
    kind: Literal["pr"] = "pr"


Revert = Union[NoRevert, StoodDown, ByHand, Refused, RevertCommit, RevertPr]


@dataclass(frozen=True)
class RevertPath:
    steps: tuple[Step, ...]
    ending: Ending = "open"
    fixed_at: Json = None


def _skipped(note: str) -> tuple[Step, ...]:
    return undo("revert_pr", note=note), undo("taken"), undo("revert_gate"), undo("revert_landed")


def _pr_path(r: RevertPr) -> RevertPath:
    start, end = r.gate
    taken = (undo("taken", state="skip", note="closed before the lander took it") if r.stop == "closed" and not r.taken
             else undo("taken", r.taken, "done" if r.taken else "now" if r.opened else "wait", r.precheck or "front of the line"))
    gate: StepState = ("done" if r.landed_at or (end and r.stop != "failed") else "failed" if r.stop == "failed"
                       else "skip" if r.stop else "now" if start else "wait")
    gate_note = {"done": "gate green", "failed": "gate red: " + r.verdict, "now": "gate running"}.get(gate, "")
    landed = (undo("revert_landed", r.landed_at, "done", f"#{r.number}" + (" · " + r.merge_sha[:7] if r.merge_sha else ""))
              if r.landed_at else undo("revert_landed", None, "skip" if r.stop else "wait", "revert PR closed" if r.stop else ""))
    steps = (undo("revert_pr", r.opened, "done" if r.opened or r.number else "now", f"#{r.number}" if r.number else ""),
             taken, Step("revert_gate", start, end, gate, gate_note, "revert"), landed)
    if r.landed_at:
        return RevertPath(steps, "reverted", r.landed_at)
    return RevertPath(steps, "revert failed" if r.stop == "failed" else "revert closed" if r.stop else "open")


def revert_path(r: Revert) -> RevertPath:
    if r.kind == "no_revert":
        return RevertPath(_skipped("no revert PR"))
    if r.kind == "stood_down":
        return RevertPath(_skipped("main already green, no revert"), "already green", r.at)
    if r.kind == "by_hand":
        return RevertPath((undo("revert_pr", note="reverted by hand"), undo("taken"), undo("revert_gate"),
                           undo("revert_landed", r.at, "done", f"{r.ref} undoes {r.of}")), "reverted", r.at)
    if r.kind == "refused":
        return RevertPath((undo("revert_pr", r.at, "failed", r.why), undo("taken"), undo("revert_gate"),
                           undo("revert_landed", note="a person decides")), "needs a person")
    if r.kind == "commit":
        landed = r.state == "landed"
        done: StepState = "done" if landed else "skip"
        steps = (undo("revert_pr", None if r.state == "wait" else r.at, "wait" if r.state == "wait" else "done",
                      "revert commit " + r.ref), undo("taken", state=done), undo("revert_gate", state=done),
                 undo("revert_landed", r.landed_at if landed else None, "done" if landed else "wait"))
        return RevertPath(steps, "reverted", r.landed_at) if landed else RevertPath(steps)
    if r.kind == "pr":
        return _pr_path(r)
    assert_never(r)


@dataclass(frozen=True)
class Episode:
    line: str
    key: str
    culprit: Json
    last_red: Json
    reds: int
    status: str
    open: bool
    closed: tuple[Json, Json]
    ending: str
    steps: tuple[Step, ...]
    fixed_at: Json
    failures: Json
    back: Optional[list[Json]] = None

    def to_json(self) -> dict[str, Json]:
        failures: Optional[list[Json]] = None if self.failures is None else [raw(f) for f in items(self.failures)]
        step = {s.id: s for s in self.steps}
        t0 = step["landed"].at
        out: dict[str, Json] = {
            "line": self.line, "key": self.key, "culprit": self.culprit, "t0": t0, "red_at": step["red"].at,
            "reds": self.reds, "last_red": self.last_red, "status": self.status, "closed_at": self.closed[0],
            "closed_by": self.closed[1], "ending": self.ending, "open": self.open,
            "steps": [s.to_json() for s in self.steps], "to_culprit_s": since(step["bisect"].end, t0),
            "to_fixed_s": since(self.fixed_at, t0), "to_green_s": since(step["green"].at, t0),
            "specs": [raw(items(f)[0]) for f in items(self.failures)], "failures": failures}
        if self.back is not None:
            out["back"] = self.back
        return out



def revert_state(state: Optional[RevertWord], ref: Optional[str] = None, at: Optional[float] = None,
                 landed_at: Optional[float] = None, **more: Json) -> dict[str, Json]:
    return {"state": state, "ref": ref, "at": at, "landed_at": landed_at, **more}
