"""Track paused running jobs and wait time excluded while eligible hosts are closed."""
from __future__ import annotations

from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Optional, TypedDict, cast, final
import re

import shape
from model import Json, Obj, Row, num, obj, text

PROC = Path("/proc")
Reports = dict[str, tuple[Json, dict[str, Obj]]]
Key = tuple[str, Optional[int]]


Interval = tuple[float, Optional[float]]


Clock = TypedDict("Clock", {"excluded_s": float, "pause": list[float], "open_at": float}, total=False)


def stopped_client(pid: object, proc: Path = PROC) -> bool:
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return False
    try:
        fields = (proc / str(pid) / "stat").read_text(errors="replace").rpartition(")")[2].split()
    except OSError:
        return False
    if fields and fields[0] == "T":
        return True
    try:
        for line in (proc / str(pid) / "cgroup").read_text(errors="replace").splitlines():
            if line.startswith("0::") and (cg := line[3:].strip()):
                events = Path("/sys/fs/cgroup") / cg.lstrip("/") / "cgroup.events"
                return any(row.strip() == "frozen 1" for row in events.read_text(errors="replace").splitlines())
    except OSError:
        return False
    return False


def owner_pause_window(job: Obj, closed: Obj, at: float) -> tuple[float, float] | None:
    why = text(job.get("why"))
    if why.startswith("turn on ") or any(part.endswith(" allowed") for part in why.split("; ")):
        return None
    windows: list[tuple[float, float]] = []
    for host, kind, reason in shape.why_parts(why):
        if kind in ("os", "mac", "overflow") or reason.startswith("required tool unavailable:") or "job wants --os" in reason:
            continue
        close = obj(closed.get(host))
        until = num(close.get("until")) or 0
        if until <= at or not re.match(r"owner\b", text(close.get("reason")).strip(), re.I):
            return None
        windows.append((num(close.get("since")) or at, until))
    return (max(start for start, _ in windows), min(end for _, end in windows)) if windows else None


@final
class Tracker:
    def __init__(self, client_stopped: Callable[[object], bool] = stopped_client, *, wait_clocks: Obj | None = None,
                 saved_intervals: Sequence[Sequence[Json]] = ()) -> None:
        self.client_stopped = client_stopped
        self.intervals = {(key, pid): (total, since) for key, pid, total, since
                          in cast("Sequence[tuple[str, int | None, float, float | None]]", saved_intervals)}
        self.wait_clocks = cast("dict[str, Clock]", wait_clocks or {})

    def mark_queue(self, queue: Row, reports: Reports, now: float, report_max_age: float, fallback_closed: Json = None) -> None:
        self.mark(cast("list[Row]", queue["running"]), reports, now, report_max_age)
        at = num(queue.get("at")) or now
        closed = shape.closed_rows(obj(queue.get("closed")), obj(fallback_closed))
        clocks: dict[str, Clock] = {}
        for job in cast("list[Row]", queue.get("waiting") or []):
            key = text(job.get("job"))
            if not key:
                continue
            before = self.wait_clocks.get(key, {})
            excluded, pause = before.get("excluded_s", 0), before.get("pause")
            window = owner_pause_window(job, closed, at)
            if pause and (not window or window[0] >= pause[1]):
                excluded += max(0, min(at, pause[1]) - pause[0])
                pause = None
            waited = num(job.get("waited")) or 0
            if window:
                since = pause[0] if pause else max(at - waited, window[0], before.get("open_at", 0))
                clocks[key] = {"excluded_s": excluded, "pause": [since, window[1]]}
                job.update(wait_paused=True, active_wait_s=max(0, waited - excluded - max(0, at - since)))
            elif excluded:
                clocks[key] = {"excluded_s": excluded, "open_at": before.get("open_at", at)}
                job.update(wait_paused=False, active_wait_s=max(0, waited - excluded))
        self.wait_clocks = clocks

    def snapshot(self) -> tuple[list[list[Json]], Obj]:
        return [[key, pid, total, since] for (key, pid), (total, since) in self.intervals.items()], self.wait_clocks

    def mark(self, jobs: Sequence[Row], reports: Reports, now: float, report_max_age: float) -> None:
        intervals: dict[Key, Interval] = {}
        for job in jobs:
            key = text(job.get("job")), cast("int | None", job.get("pid"))
            if not key[0]:
                continue
            at, rows = reports.get(text(job.get("host")), (None, {}))
            stopped = (num(at) is not None and 0 <= now - cast(float, at) <= report_max_age
                       and rows.get(key[0], {}).get("stopped") is True)
            paused = self.client_stopped(key[1]) or stopped
            total, since = self.intervals.get(key, (0, None))
            elapsed = max(0, now - (since if since is not None else now))
            if paused:
                intervals[key] = total, now if since is None else since
            elif (total := total + elapsed):
                intervals[key] = total, None
            else:
                continue
            job.update(paused=paused, paused_s=int(total + (elapsed if paused else 0)))
        self.intervals = intervals
