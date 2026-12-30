"""Track where each Factory run started and when it finished.

Fix each start on first observation. Only a fresh sample can end a run.
History reads the journals backward and warm-starts the last hour.
"""
from __future__ import annotations

import json
import math
import os
import re
import urllib.parse
from collections.abc import Callable, Collection, Iterable, Iterator, Sequence
from itertools import chain
from os import PathLike
from pathlib import Path
from typing import cast

import inplace
from attempts import Health
from model import Json, Obj, Row, as_float, json_object, must, objs, raw, record
import shape

WINDOW_S = 3600
CAP = 400
SETTLE_S = 30
AGENT = "agent:"
DAY_S = 86400
HISTORY_CAP = 2000
BLOCK = 64 << 10
MAX_LINE = 1 << 20
SLACK_S = 900
AGENT_LOOKBACK_S = 7200
SPAN, SPAN_MIN, SPAN_MAX, AHEAD_S = 3600, 300, 14400, 60
NAMED_LANES = ("hotfix", "release", "gate", "batch", "revert")
JOB_FIELDS = ("job", "host", "cmd", "project", "repo", "task", "class", "kind", "caller_job", "shape", "factory_gate",
              "gate_head", "pr", "ref", "merge_batch", "named_lane", "hotfix", "preland", "exit", "finished_at",
              "duration_s", "queued_s", "job_id", "attempt_class", "attempt_reason", "caller_signal")
INFRA_EXIT, FACT_MAX = 98, 200
OUTCOME: dict[object, str] = {"success": "ok", 0: "ok", "cancelled": "cancelled", "infra": "infra", INFRA_EXIT: "infra"}
FACTS = ("exit", "signal", "caller_signal", "attempt_class", "attempt_reason", "job_id", "caller_task", "duration_s", "wall_s")
PAGE_NAME: dict[str, str] = {"caller_signal": "signal", "job_id": "caller_job", "caller_task": "caller_job"}
_NUMBER = rb"\s*(-?[0-9]+(?:\.[0-9]*)?(?:[eE][-+]?[0-9]+)?)"
_FINISHED = re.compile(rb'"finished_at":' + _NUMBER)
_DURATION = re.compile(rb'"duration_s":' + _NUMBER)
_T = re.compile(rb'"t":' + _NUMBER)


_command_head = cast("Callable[[object], str]", inplace.cmd_head)


class Runs:
    def __init__(self, window_s: int = WINDOW_S, cap: int = CAP, settle_s: int = SETTLE_S) -> None:
        self.window_s: int = window_s
        self.cap: int = cap
        self.settle_s: int = settle_s
        self.running: dict[str, Row] = {}
        self.finished: dict[str, Row] = {}

    def update(self, now: float, jobs: list[Row] | None, agent_runs: Row | None,
               health: Health | None, queue_at: float | None = None) -> Row:
        """Fold one build's inputs in and return the page part {"window_s", "runs"}."""
        if jobs is not None:
            at = queue_at or now
            self._see(now, {cast(str, j["k"]): (at - must(j.get("ran_s") or 0), _job(j)) for j in jobs
                            if j.get("state") == "running" and j.get("k")}, agent=False)
        if agent_runs is not None:
            at = must(agent_runs.get("at") or now)
            self._see(now, {AGENT + str(r["run"]): (at - must(r.get("ran_s") or 0), _agent(r))
                            for r in objs(agent_runs.get("running")) if r.get("run") is not None}, agent=True)
        if health is not None:
            for key, row in self.finished.items():
                self._settle(now, key, row, health)
        self._prune(now)
        return self.payload()

    def warm(self, runs: Iterable[Obj], now: float) -> None:
        """Fold finished history runs (history()["runs"]) in; a run already known keeps its row."""
        for row in runs:
            key = cast(str, row["k"])
            if key not in self.running:
                self.finished.setdefault(key, cast(Row, dict(row)))
        self._prune(now)

    def payload(self) -> Row:
        rows = chain(self.running.values(), self.finished.values())
        return {"window_s": self.window_s, "runs": raw(sorted(map(dict, rows), key=_start_order))}

    def _see(self, now: float, seen: dict[str, tuple[float, Row]], agent: bool) -> None:
        for key in [k for k in self.running if k.startswith(AGENT) == agent and k not in seen]:
            row = self.running.pop(key)
            self.finished[key] = dict(row, finished_at=now, status="ended")
        for key, (start, row) in seen.items():
            if key in self.running:
                self.running[key].update(row)
                continue
            self.finished.pop(key, None)
            self.running[key] = dict(row, k=key, started_at=min(start, now), finished_at=None, status="running",
                                     queued_at=min(start, now) - must(row.get("waited_s", 0)))

    def _settle(self, now: float, key: str, row: Row, health: Health) -> None:
        if "exit" in row or key.startswith(AGENT):
            return
        if end := health.end(key):
            row.update(_facts(end), status=_outcome(end))
        elif now - must(row["finished_at"]) > self.settle_s:
            row["status"] = "ok"

    def _prune(self, now: float) -> None:
        keep = sorted(((k, r) for k, r in self.finished.items() if now - must(r["finished_at"]) <= self.window_s),
                      key=lambda kr: must(kr[1]["finished_at"]), reverse=True)[:self.cap]
        self.finished = dict(keep)


def _job(j: Row) -> Row:
    return {**{key: j.get(key) for key in ("host", "line", "lane", "station", "label")},
            **{key: j[key] for key in ("pr", "usual_s", "waited_s", "caller") if j.get(key)}}


def _agent(r: Obj) -> Row:
    return {"host": shape.host_id(r.get("host")), "line": raw(r.get("line") or "other"), "lane": "agent", "station": "work",
            "label": raw(r.get("label") or "agent run")}


def lines_backward(path: str | PathLike[str], block: int = BLOCK, max_line: int = MAX_LINE) -> Iterator[bytes]:
    """Yield the complete lines of a file, newest first, holding one block and one partial line at a time.
    A line longer than max_line is skipped. A missing file yields nothing."""
    try:
        f = open(path, "rb")
    except FileNotFoundError:
        return
    with f:
        pos, carry, skip = f.seek(0, os.SEEK_END), b"", False
        while pos > 0:
            n = min(block, pos)
            pos -= n
            f.seek(pos)
            parts = (f.read(n) + carry).split(b"\n")
            carry = parts.pop(0)
            if skip and parts:
                parts.pop()
                skip = False
            yield from (line for line in reversed(parts) if line)
            if skip or len(carry) > max_line:
                carry, skip = b"", True
        if carry:
            yield carry


def first_time(paths: Sequence[str | PathLike[str]], pattern: re.Pattern[bytes], max_line: int = MAX_LINE) -> float | None:
    """The time on the first line of the oldest existing file of paths (newest first), or None."""
    for path in reversed(paths):
        try:
            with open(path, "rb") as f:
                return _number(pattern, f.readline(max_line))
        except FileNotFoundError:
            continue
    return None


def job_lane(row: Obj) -> str:
    """The queue lane of a finished job, as router/heavy.py job_queue_lane names it at admission."""
    named = str(row.get("named_lane") or "").strip().lower()
    if named in NAMED_LANES:
        return named
    if row.get("hotfix"):
        return "hotfix"
    batch = record(row, "merge_batch")
    if isinstance(batch.get("project"), str) and batch.get("id"):
        return "batch"
    if row.get("preland") or row.get("kind") == "gate":
        return "gate"
    return named or "work"


def _number(pattern: re.Pattern[bytes], line: bytes) -> float | None:
    m = pattern.search(line)
    return float(m[1]) if m else None


def _outcome(row: Obj) -> str:
    return OUTCOME.get(row.get("attempt_class")) or OUTCOME.get(row.get("exit"), "fail")


def _facts(row: Row) -> Row:
    return dict({PAGE_NAME.get(key, key): shape.clean(v)[:FACT_MAX] if isinstance(v, str) else v
                 for key in FACTS if (v := row.get(key)) is not None}, cmd=_command_head(row.get("cmd")))


def _timed_lines(paths: Iterable[str | PathLike[str]], pattern: re.Pattern[bytes], floor: float) -> Iterator[tuple[float, bytes]]:
    for line in chain.from_iterable(map(lines_backward, paths)):
        if (at := _number(pattern, line)) is not None:
            if at < floor:
                break
            yield at, line


def job_runs(paths: Iterable[str | PathLike[str]], from_ts: float, to_ts: float,
             task_line: Callable[[object], str] | None = None, cmd_usual: shape.Usual | None = None) -> list[Row]:
    """Finished routed jobs from the heavy job log (newest file first) that overlap [from_ts, to_ts]."""
    rows: dict[str, Row] = {}
    for finished, line in _timed_lines(paths, _FINISHED, from_ts - SLACK_S):
        if finished < from_ts or finished - (_number(_DURATION, line) or 0) > to_ts:
            continue
        if (row := json_object(line)) and (job := row.get("job")):
            rows.setdefault(str(job), {key: row[key] for key in JOB_FIELDS if key in row})
    return _job_rows(rows, task_line, cmd_usual)


def _job_rows(rows: dict[str, Row], task_line: Callable[[object], str] | None, cmd_usual: shape.Usual | None) -> list[Row]:
    shaped = [dict(r, lane=job_lane(r), ran=r.get("duration_s") or 0, waited=r.get("queued_s")) for r in rows.values()]
    out: list[Row] = []
    for j in shape.jobs_from_status({"running": shaped}, cmd_usual, None, None, None, task_line):
        row = rows[cast(str, j["k"])]
        finished = as_float(row["finished_at"])
        started = finished - as_float(row.get("duration_s") or 0)
        out.append(dict(_job(j), **_facts(row), k=j["k"], started_at=started, finished_at=finished,
                        queued_at=started - must(j["waited_s"]), status=_outcome(row)))
    return out


def agent_runs(paths: Iterable[str | PathLike[str]], from_ts: float, to_ts: float, line_of: inplace.LineOf) -> list[Row]:
    """Ended agent runs from the agent run record (newest file first) that overlap [from_ts, to_ts]."""
    ends: dict[object, Row] = {}
    starts: dict[object, Row] = {}
    for t, line in _timed_lines(paths, _T, from_ts - AGENT_LOOKBACK_S):
        if t < from_ts and len(starts) == len(ends):
            break
        if not (row := json_object(line)) or not (run := row.get("run")):
            continue
        event = row.get("event")
        if event == "end" and t >= from_ts:
            ends.setdefault(run, row)
        elif event == "start" and run in ends:
            starts.setdefault(run, row)
    return _agent_rows(ends, starts, to_ts, line_of)


def _agent_rows(ends: dict[object, Row], starts: dict[object, Row], to_ts: float, line_of: inplace.LineOf) -> list[Row]:
    out: list[Row] = []
    for run, start in starts.items():
        if as_float(start["t"]) > to_ts:
            continue
        line = line_of(cast(str, start.get("project") or ""), start.get("cmd") or "", start.get("job"))
        row = _agent({"host": start.get("host"), "line": line,
                           "label": shape.job_label({"cmd": start.get("cmd"), "project": line})})
        out.append(dict(row, **_facts({**start, **ends[run]}), k=AGENT + str(run), started_at=as_float(start["t"]),
                        finished_at=as_float(ends[run]["t"]), status="ended"))
    return out


def _start_order(row: Row) -> tuple[float, str]:
    return must(row["started_at"]), cast(str, row["k"])


def history(before: float, span: float, now: float, job_paths: Sequence[Path], agent_paths: Sequence[Path],
            hosts: Collection[str], line_of: inplace.LineOf, task_line: Callable[[object], str] | None = None,
            cmd_usual: shape.Usual | None = None, cap: int = HISTORY_CAP) -> Row:
    """Read overlapping runs from visible hosts, at most one day back.
    When capped, use the oldest kept finish time as the next page boundary.
    """
    floor = now - DAY_S
    found = [t for t in (first_time(job_paths, _FINISHED), first_time(agent_paths, _T)) if t is not None]
    oldest = max(min(found, default=now), floor)
    to_ts = min(before, now)
    if to_ts <= floor:
        return {"runs": [], "from_ts": to_ts, "to_ts": to_ts, "oldest_ts": oldest, "has_more": False}
    from_ts = max(to_ts - span, floor)
    runs = sorted((r for r in [*job_runs(job_paths, from_ts, to_ts, task_line, cmd_usual),
                               *agent_runs(agent_paths, from_ts, to_ts, line_of)]
                   if r["host"] in hosts and must(r["finished_at"]) >= from_ts and must(r["started_at"]) <= to_ts),
                  key=lambda r: must(r["finished_at"]), reverse=True)
    if len(runs) > cap:
        runs = runs[:cap]
        from_ts = must(runs[-1]["finished_at"])
    return {"runs": raw(sorted(runs, key=_start_order)), "from_ts": from_ts, "to_ts": to_ts,
            "oldest_ts": oldest, "has_more": from_ts > oldest}


def answer(query: str, now: float, read: Callable[[float, float, float], Row]) -> tuple[int, bytes]:
    """GET /factory/river?before=<epoch s>&span=<s> -> (HTTP code, JSON bytes). read(before, span, now) is history()
    on the server's files; span is clamped to SPAN_MIN..SPAN_MAX."""
    q = urllib.parse.parse_qs(query, keep_blank_values=True)
    try:
        before = float(q["before"][-1]) if "before" in q else now
        span = float(q["span"][-1]) if "span" in q else SPAN
    except ValueError:
        return 400, _json({"error": "before and span must be numbers"})
    if not all(math.isfinite(v) and v >= 0 for v in (before, span)):
        return 400, _json({"error": "before and span must be finite and not negative"})
    if before > now + AHEAD_S:
        return 400, _json({"error": "before is in the future"})
    return 200, _json(read(before, min(max(span, SPAN_MIN), SPAN_MAX), now))


def warm_start(runs: Runs, read: Callable[[float, float, float], Row], now: float, log: Callable[..., None]) -> None:
    """Start the river with the last WINDOW_S of finished runs, so a restart does not show an empty river."""
    try:
        runs.warm(objs(read(now, WINDOW_S, now)["runs"]), now)
    except Exception as e:
        log("river warm start:", repr(e))


def _json(value: Json) -> bytes:
    return json.dumps(value, separators=(",", ":")).encode()
