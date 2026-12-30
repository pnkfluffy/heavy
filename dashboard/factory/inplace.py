"""Summarize recent in-place runs and choose usual durations for active commands."""
from __future__ import annotations

import os
import re
import shlex
import statistics
import sys
import time
from collections import Counter, defaultdict
from functools import lru_cache
from importlib import import_module
import math
from types import ModuleType
from collections.abc import Callable, Iterable, Sequence

import factory_config as config
import shape
from pathlib import Path
from typing import Optional, TypedDict, cast, final
from model import Json, Obj, Row, raw

sys.path.insert(0, str(config.ROOT / "router"))
try:
    agent_runs: ModuleType | None = import_module("agent_runs")
except ImportError:                     # an installation without the agents' watcher: no in-place part
    agent_runs = None
finally:
    sys.path.pop(0)

HOURS, LIST_N, HEAD_WORDS = 24, 5, 4
COMMAND_MIN = 5
IDLE_MIN_S = 600
IDLE_CPU_RATE = 0.01
EVERY, TAIL_BYTES, LINGER = 15, 8 << 20, 20
PATH = config.HEAVY / "agent-runs.jsonl"
FIELDS = ("run", "t", "end_t", "host", "cmd", "family", "project", "job", "wall_s", "oom_kill", "stopped",
          "leftover_count", "signal")
LineOf = Callable[["str | None", object, object], str]
_latest: Row | None = None
_NET_TOOLS = frozenset(("curl", "wget", "scp", "rsync", "sftp", "aria2c", "ssh"))
_GIT_NET = frozenset(("clone", "fetch", "pull", "push", "lfs"))
_PKG_TOOLS = frozenset(("npm", "pnpm", "yarn", "pip", "pip3", "uv"))
_PKG_INSTALL = frozenset(("ci", "install", "sync", "download"))
_HEAVY_LOCAL = frozenset(("gate", "status", "where", "config", "config-check", "help", "log", "mirrors", "long-report"))


def _skip_timeout(words: list[str], i: int) -> int:
    j = i + 1
    while j < len(words) and words[j].startswith("-"):
        j += 2 if words[j] in ("-k", "-s", "--kill-after", "--signal") else 1
    return j + 1


def _skip_wrapper(words: list[str], i: int) -> int:
    word = words[i]
    base = word.rsplit("/", 1)[-1]
    if ("=" in word and not word.startswith("-")) or base == "env":
        return i + 1
    if base == "nice":
        if i + 2 < len(words) and words[i + 1] == "-n":
            return i + 3
        return i + 2 if i + 1 < len(words) and words[i + 1].startswith("-") else i + 1
    if base in ("timeout", "gtimeout"):
        return _skip_timeout(words, i)
    return i


def _cmd_words(cmd: str | None) -> list[str]:
    command = (cmd or "").strip()
    if not command:
        return []
    try:
        words = shlex.split(command)
    except ValueError:
        words = command.split()
    i = 0
    while i < len(words):
        nxt = _skip_wrapper(words, i)
        if nxt == i:
            break
        i = nxt
    return words[i:]


def _is_network_cmd(exe: str, rest: list[str]) -> bool:
    return (
        exe in _NET_TOOLS
        or (exe == "git" and any(w in _GIT_NET for w in rest[:3]))
        or (exe == "docker" and rest[:1] in (["pull"], ["push"]))
        or (exe == "gh" and rest[:2] == ["run", "watch"])
        or (exe in _PKG_TOOLS and bool(rest) and rest[0] in _PKG_INSTALL)
    )


def wait_kind(cmd: str | None) -> str | None:
    """'waiting' when cmd only waits on a remote heavy/Mac job, 'network' for a download/remote wait, else None."""
    words = _cmd_words(cmd)
    if not words:
        return None
    exe, rest = words[0].rsplit("/", 1)[-1], words[1:]
    if exe == "heavy":
        return None if "--local" in rest or (rest and rest[0] in _HEAVY_LOCAL) else "waiting"
    return "network" if _is_network_cmd(exe, rest) else None


def cmd_head(cmd: str | None) -> str:
    command = cmd or ""
    try:
        words = shlex.split(command)
    except ValueError:
        words = command.split()
    while words and "=" in words[0] and not words[0].startswith("-"):
        words.pop(0)
    out: list[str] = []
    for w in words[:HEAD_WORDS]:
        if any(c in w for c in "= ;&|$`'\"\n"):
            break
        out.append(w.rsplit("/", 1)[-1] or w)
        if w in ("-c", "-e", "--eval"):
            break
    return shape.clean(" ".join(out))[:80] or "command"


_Fields = TypedDict("_Fields", {
    "t": float, "wall_s": Optional[float], "cpu_s": Optional[float], "cmd": Optional[str], "family": Optional[str],
    "project": Optional[str], "job": object, "host": Optional[str], "oom_kill": int, "stopped": int,
    "leftover_count": int, "signal": int, "frozen": bool, "pause_note": Obj,
}, total=False)


class _Run(_Fields):
    run: str
    status: str
    end_t: Optional[float]


Group = tuple[str, str]
Medians = dict[Group, tuple[float, int]]


def _opt_float(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    val = float(value)
    return val if math.isfinite(val) and val > 0 else None


def _nonneg_float(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    val = float(value)
    return val if math.isfinite(val) and val >= 0 else None


@final
class PauseTracker:
    """Track frozen-cgroup pause intervals for live in-place runs so pause time never counts as run time."""

    def __init__(self, saved_intervals: Sequence[Sequence[Json]] = ()) -> None:
        self.intervals: dict[str, tuple[float, float | None]] = {
            str(run): (float(total), None if since is None else float(since))
            for run, total, since in cast("Sequence[tuple[str, float, float | None]]", saved_intervals)
        }

    def snapshot(self) -> list[list[Json]]:
        return [[run, total, since] for run, (total, since) in self.intervals.items()]

    def _apply_frozen(self, src: _Run, out: Row, now: float,
                      prev: tuple[float, float | None]) -> tuple[float, float]:
        total, since = prev
        note = src.get("pause_note") if isinstance(src.get("pause_note"), dict) else None
        note_since = _opt_float(note.get("since")) if note else None
        if since is None:
            since = note_since if note_since is not None and note_since <= now else now
        elif note_since is not None and note_since < since:
            since = note_since
        started_t = src.get("t")
        if isinstance(started_t, (int, float)) and since < started_t:
            since = float(started_t)
        ran_s = cast(int, out["ran_s"])
        out["paused"] = True
        out["paused_s"] = min(ran_s, int(total + max(0.0, now - since)))
        out["paused_since"] = round(since, 3)
        if note:
            if isinstance(reason := note.get("reason"), str) and reason:
                out["pause_reason"] = reason
            if (until := _opt_float(note.get("until"))) is not None:
                out["pause_until"] = round(until, 3)
        return total, since

    def mark(self, running: Sequence[tuple[_Run, Row]], now: float) -> None:
        next_intervals: dict[str, tuple[float, float | None]] = {}
        for src, out in running:
            run_id = src["run"]
            total, since = self.intervals.get(run_id, (0.0, None))
            if src.get("frozen") is True:
                next_intervals[run_id] = self._apply_frozen(src, out, now, (total, since))
                continue
            total += max(0.0, now - since) if since is not None else 0.0
            if total > 0:
                next_intervals[run_id] = (total, None)
                out["paused"] = False
                out["paused_s"] = min(cast(int, out["ran_s"]), int(total))
        self.intervals = next_intervals


@final
class IdleTracker:
    """Track unpaused in-place runs that use almost no CPU for IDLE_MIN_S (real hangs without needing history)."""

    def __init__(self, saved_intervals: Sequence[Sequence[Json]] = ()) -> None:
        self.state: dict[str, tuple[float, float, float]] = {
            str(run): (float(at), float(cpu), float(idle))
            for run, at, cpu, idle in cast("Sequence[tuple[str, float, float, float]]", saved_intervals)
        }

    def snapshot(self) -> list[list[Json]]:
        return [[run, at, cpu, idle] for run, (at, cpu, idle) in self.state.items()]

    def _step(self, run_id: str, cpu: float, out: Row, now: float) -> float:
        paused = bool(out.get("paused"))
        prev = self.state.get(run_id)
        if prev is None:
            active = max(0, cast(int, out["ran_s"]) - cast(int, out.get("paused_s") or 0))
            return float(active) if not paused and active >= IDLE_MIN_S and cpu <= active * IDLE_CPU_RATE else 0.0
        last_t, last_cpu, idle_s = prev
        if paused:
            return idle_s
        dt = max(0.0, now - last_t)
        if dt <= 0:
            return idle_s
        dcpu = max(0.0, cpu - last_cpu)
        return idle_s + dt if dcpu <= dt * IDLE_CPU_RATE else 0.0

    def mark(self, running: Sequence[tuple[_Run, Row]], now: float) -> None:
        next_state: dict[str, tuple[float, float, float]] = {}
        for src, out in running:
            if out.get("waiting_remote") or wait_kind(src.get("cmd")) is not None:
                continue
            cpu = _nonneg_float(src.get("cpu_s"))
            if cpu is None:
                continue
            run_id = src["run"]
            idle_s = self._step(run_id, cpu, out, now)
            next_state[run_id] = (now, cpu, idle_s)
            if not out.get("paused") and idle_s >= IDLE_MIN_S:
                out["idle_s"] = int(idle_s)
        self.state = next_state


def _medians(groups: dict[Group, list[float]], minimum: int) -> Medians:
    return {key: (statistics.median(walls), len(walls)) for key, walls in groups.items() if len(walls) >= minimum}


def usual_samples(rows: Iterable[_Run], project_of: Callable[[_Run], str | None]) -> Medians:
    command_key = lru_cache(maxsize=512)(shape.cmd_key)
    commands: dict[Group, list[float]] = defaultdict(list)
    for row in rows:
        if (row["end_t"] is None or row["status"] != "done" or (wall := row.get("wall_s")) is None
                or fault(row) or not (project := project_of(row))):
            continue
        cmd = row.get("cmd")
        normalized = command_key(cmd) if isinstance(cmd, str) else shape.cmd_key(cmd)
        if normalized:
            commands[project, normalized].append(float(wall))
    return _medians(commands, COMMAND_MIN)


def _label(row: _Run, line: str) -> Row:
    job = row.get("job")
    return {"run": row["run"], "line": line, "job": re.sub(r"^task-", "", str(job)) if job else None,
            "label": shape.job_label({"cmd": row.get("cmd"), "project": line})}


def _usual(sample: tuple[float, int] | None, label: str, suffix: str = "in-place runs",
           minimum: int = COMMAND_MIN) -> tuple[float, str] | None:
    return (sample[0], f"{label}: median of {sample[1]} passing {suffix}") if sample and sample[1] >= minimum else None


def summary(rows: Sequence[_Run], now: float, hours: float = HOURS, routed_usual: shape.Usual | None = None,
            line_of: LineOf | None = None, *, pause_tracker: PauseTracker | None = None,
            idle_tracker: IdleTracker | None = None) -> Row:
    routed = routed_usual or {}
    resolve: LineOf = line_of or (lambda project, _cmd, _job: shape.line_of(project))
    since = now - hours * 3600
    running = [r for r in rows if r["status"] == "running"]
    ended = [r for r in rows if (end := r["end_t"]) is not None and since <= end <= now]
    lost = [r for r in rows if r["end_t"] is None and r["status"] == "lost" and since <= (r.get("t") or 0) <= now]
    lines: dict[str, str] = {}

    def line_for(r: _Run) -> str:
        key = r["run"]
        if key not in lines:
            lines[key] = resolve(r.get("project") or "", r.get("cmd") or "", r.get("job"))
        return lines[key]

    def project_for(r: _Run) -> str | None:
        line = line_for(r)
        return r.get("project") if line == "other" else line

    commands = usual_samples(rows, project_for) if running else {}

    def live(r: _Run) -> Row:
        line, project, command = line_for(r), project_for(r), r.get("cmd")
        cmd = shape.cmd_key(command)
        usual, source = (_usual(commands.get((project or "", cmd)), "same project and command")
                         or _usual(routed.get(cmd), "same command", "runs (heavy log)")
                         or (None, None))
        row: Row = dict(_label(r, line), cmd=cmd_head(command), host=r.get("host"),
                        ran_s=round(max(0, now - (r.get("t") or now))),
                        usual_s=usual, usual_src=source, needs=raw(shape.needs_of(r, have=("inplace",))))
        if (limit := shape.cmd_limit(command)) is not None:
            row["limit_s"] = limit
        if wait_kind(command) == "waiting":
            row["waiting_remote"] = True
        return row

    pairs = [(r, live(r)) for r in running]
    if pause_tracker is not None:
        pause_tracker.mark(pairs, now)
    elif any(r.get("frozen") is True for r, _ in pairs):
        PauseTracker().mark(pairs, now)
    if idle_tracker is not None:
        idle_tracker.mark(pairs, now)
    elif any(_nonneg_float(r.get("cpu_s")) is not None for r, _ in pairs):
        IdleTracker().mark(pairs, now)
    live_rows = sorted((out for _, out in pairs), key=lambda x: -cast(int, x["ran_s"]))

    window = {r["run"]: r for r in running + ended + lost}.values()
    projects = Counter(map(line_for, window))
    look = sorted(((why, r) for r in window if (why := fault(r))), key=lambda x: -(x[1]["end_t"] or x[1].get("t") or 0))
    done = ((wall, r) for r in ended if (wall := r.get("wall_s")) is not None and r["status"] != "lost")
    longest = max(done, key=lambda pair: pair[0], default=None)
    return {
        "hours": hours, "at": now,
        "running": raw(live_rows),
        "totals": {"runs": len(window), "lost": sum(why == "lost" for why, _ in look),
                   "memory": sum(why == "memory" for why, _ in look),
                   "longest": dict(_label(longest[1], line_for(longest[1])), wall_s=longest[0]) if longest else None},
        "projects": [{"line": line, "runs": n} for line, n in sorted(projects.items(), key=lambda p: (-p[1], p[0]))],
        "look": [dict(_label(r, line_for(r)), why=why, wall_s=r.get("wall_s"), at=r["end_t"] or r.get("t")) for why, r in look[:LIST_N]],
        "look_n": len(look),
        "recent": [dict(_label(r, line_for(r)), at=end) for r in ended if (end := cast(float, r["end_t"])) >= now - LINGER],
    }


def fault(r: _Run) -> str | None:
    if r["status"] == "lost":
        return "lost"
    if r["end_t"] is None:
        return None
    if (r.get("oom_kill") or 0) > 0:
        return "memory"
    if isinstance(r.get("stopped"), int) and (r.get("leftover_count") or 0) > 0:
        return "stop"
    return "killed" if r.get("signal") == 9 else None


def read(path: Path = PATH, now: float | None = None, routed_usual: shape.Usual | None = None,
         line_of: LineOf | None = None, *, pause_tracker: PauseTracker | None = None,
         idle_tracker: IdleTracker | None = None) -> Row:
    now = time.time() if now is None else now
    runs = cast("Callable[..., list[_Run]]", cast(ModuleType, agent_runs).runs)
    return summary(runs(path, limit=TAIL_BYTES, fields=FIELDS), now, routed_usual=routed_usual, line_of=line_of,
                   pause_tracker=pause_tracker, idle_tracker=idle_tracker)


def latest() -> Row | None:
    return _latest


def loop(routed_usual: Callable[[], shape.Usual] = dict, line_of: LineOf | None = None,
         *, pause_tracker: PauseTracker | None = None, idle_tracker: IdleTracker | None = None,
         on_pauses: Callable[[list[list[Json]]], None] | None = None,
         on_idle: Callable[[list[list[Json]]], None] | None = None) -> None:
    global _latest
    tracker = pause_tracker or PauseTracker()
    idle = idle_tracker or IdleTracker()
    while True:
        start = time.time()
        try:
            _latest = read(PATH, start, routed_usual(), line_of, pause_tracker=tracker, idle_tracker=idle) if agent_runs and os.path.exists(PATH) else None
            if on_pauses is not None:
                on_pauses(tracker.snapshot())
            if on_idle is not None:
                on_idle(idle.snapshot())
        except (OSError, ValueError, TypeError, KeyError) as e:
            print(time.strftime("%H:%M:%S"), "in-place runs:", type(e).__name__, flush=True)
        time.sleep(max(1, EVERY - (time.time() - start)))
