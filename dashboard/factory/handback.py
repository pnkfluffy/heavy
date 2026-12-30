"""Show settled merge-batch runs and failed or missing handbacks in Factory."""
from __future__ import annotations

from collections.abc import Callable, Iterable
from importlib import import_module
import os
from pathlib import Path
import sys
from typing import cast

import reds
import shape
from model import Json, Obj, Row, order, read_json_file, record, raw, objs, text

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "pipeline"))
try:
    engine = import_module("merge_batch")
    unresolved_culprit = cast("Callable[[Obj], bool]", engine.unresolved_culprit)
    handback_event = cast("Callable[[Obj], Obj | None]", engine.handback_event)
finally:
    sys.path.pop(0)

LABELS = {"failed": "handback failed: not sent to agent", "unconfigured": "no handback configured: not sent to agent"}
_RECORDS: dict[str, tuple[int, Json]] = {}


def flags(records: Iterable[Obj]) -> list[Row]:
    out: list[Row] = []
    for batch in records:
        if (event := handback_event(batch)) is None:
            continue
        delivery = record(batch, "handback")
        handback: Obj = delivery if delivery.get("key") == event["key"] else {}
        status = cast(str, handback.get("status") or "missing")
        if status == "delivered":
            continue
        culprit = next(iter(objs(record(batch, "recovery").get("culprits"))), cast(Obj, {}))
        error = handback.get("error")
        out.append({"project": raw(batch.get("project")), "tip": raw(batch.get("tip")), "id": raw(batch.get("id")),
                    "culprit": raw(culprit.get("sha")), "pr": raw(culprit.get("pr")), "event": raw(event["event"]),
                    "status": status, "label": LABELS.get(status, "handback missing"),
                    "error": raw(error and shape.clean(error)), "at": raw(batch.get("completedAt") or "")})
    return sorted(out, key=lambda flag: order(flag["at"]), reverse=True)


def pending(batch: Obj) -> Row | None:
    if not unresolved_culprit(batch):
        return None
    recovery = record(batch, "recovery")
    revert = record(recovery, "revert")
    culprit = objs(recovery.get("culprits"))[0]
    return {"project": raw(batch.get("project")), "culprit": raw(culprit["sha"]),
            "pr": raw(culprit.get("pr")), "revert": raw(revert.get("pr")), "at": raw(batch.get("completedAt"))}


def records(project: Obj, now: float, seen: set[str] | None = None, unresolved: list[Row] | None = None) -> list[Row]:
    if project.get("type") != "batch" or not (state := project.get("state")):
        return []
    try:
        entries = list(os.scandir(Path(cast("str | Path", state)) / "batches"))
    except OSError:
        return []
    out: list[Row] = []
    cutoff = now - reds.OPEN_DAYS * 86400
    for entry in entries:
        if not entry.name.endswith((".json", ".pair")):
            continue
        try:
            mtime = entry.stat().st_mtime_ns
        except OSError:
            continue
        old = mtime / 1e9 < cutoff
        if old and unresolved is None:
            continue
        if seen is not None:
            seen.add(entry.path)
        previous, value = _RECORDS.get(entry.path, (-1, None))
        if previous != mtime:
            value = read_json_file(entry.path, encoding="utf-8")
            # Keep only open cases once the history window expires.
            if old and isinstance(value, dict) and not unresolved_culprit(value):
                value = None
            _RECORDS[entry.path] = mtime, value
        if not isinstance(value, dict):
            continue
        if unresolved is not None and (case := pending(value)):
            unresolved.append(case)
        if not old:
            out.append(dict(value, archived=True) if entry.name.endswith(".pair") else value)
    return out


def scan(now: float, projects: shape.Projects) -> Row:
    seen: set[str] = set()
    unresolved: list[Row] = []
    found = [batch for project in projects.values() for batch in records(project, now, seen, unresolved)]
    for path in _RECORDS.keys() - seen:
        del _RECORDS[path]
    unresolved.sort(key=lambda r: order(r["at"]))
    cases = {(text(r["project"]), text(r["culprit"])): r for r in unresolved}
    return {"handback": raw(flags(found)), "unresolved": raw(list(cases.values()))}


def runs(project: Obj, now: float) -> list[Row]:
    out: list[Row] = []
    for record in records(project, now):
        ident, tip, started = (record.get(key) for key in ("id", "tip", "startedAt"))
        if not isinstance(ident, str) or not tip or not started:
            continue
        done = record.get("completedAt")
        verdict = "success" if record.get("verdict") in ("green", "flaky") else "failure"
        run: Row = {"databaseId": ident, "displayTitle": ident, "headSha": tip,
                    "status": "completed" if done else "in_progress", "conclusion": verdict if done else None,
                    "createdAt": started, "startedAt": started, "updatedAt": done or started}
        if record.get("verdict") == "flaky":
            run["flaky"] = True
        if record.get("archived"):
            run["archived"] = True
        out.append(run)
    return sorted(out, key=lambda run: order(run["createdAt"]), reverse=True)


def engine_runs(now: float, projects: shape.Projects) -> dict[str, Row]:
    sources = ((line, runs(project, now)) for line, project in projects.items()
               if project.get("engine_batch") and project.get("type") == "batch")
    return {line: {"runs": raw([run for run in found if not run.get("archived")][:10]),
                   "runs_all": raw(found), "jobs": {}, "err": None, "at": now}
            for line, found in sources}
