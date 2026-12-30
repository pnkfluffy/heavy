"""Live gate jobs and change stamps for the Gate tab (works with or without ciq).

Reads only the Gate tab's own live state:
- From ciq's queue snapshot when available.
- Without ciq: read-only scan of Heavy's queue-state/ and running/ JSON files (live PIDs only, regular non-symlink
  files, bounded size) plus active non-symlink gate log filenames (metadata only; log contents are never read).
No subprocesses or host probes are run here.
"""
from __future__ import annotations

import hashlib
import math
import os
import re
import time
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import cast

from model import Obj, Row, loads, obj, text

LOG_NAME = re.compile(r"^[0-9]{8}T[0-9]{6}-[A-Za-z0-9_.+-]{1,200}-a[0-9]{1,3}\.log$")
LIVE_LOG_S = 15.0
MAX_JSON_BYTES = 64 * 1024
GATE_TASK_PREFIXES = ("cr-pr-gate-", "pr-gate:", "gate_", "land-")


def pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _finite(value: object) -> float | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        number = float(value)
        return number if math.isfinite(number) else None
    return None


def _read_small_json(path: Path) -> Row | None:
    try:
        if path.is_symlink() or not path.is_file():
            return None
        if path.stat().st_size > MAX_JSON_BYTES:
            return None
        parsed = loads(path.read_bytes())
    except (OSError, ValueError):
        parsed = None
    return cast(Row, parsed) if isinstance(parsed, dict) else None


def _records(folder: Path) -> list[Row]:
    if folder.is_symlink() or not folder.is_dir():
        return []
    out: list[Row] = []
    try:
        entries = sorted(os.scandir(folder), key=lambda entry: entry.name)
    except OSError:
        return out
    for entry in entries:
        if not entry.name.endswith(".json"):
            continue
        row = _read_small_json(Path(entry.path))
        if row is None:
            continue
        pid = row.get("pid")
        if isinstance(pid, int) and not isinstance(pid, bool) and pid > 0:
            out.append(row)
    return out


def is_gate_row(row: Obj) -> bool:
    """Return True only for real gate checks: when a lane is set, require lane=='gate'; use prefixes only without a lane."""
    lane = row.get("lane")
    if isinstance(lane, bool):
        return lane
    lane_s = text(lane).strip().lower()
    if lane_s:
        return lane_s == "gate"
    task = text(row.get("task"))
    project = text(row.get("project"))
    return task.startswith(GATE_TASK_PREFIXES) or project.startswith("gate_")


def _normalize_project(project: str, task: str, aliases: Mapping[str, str]) -> str:
    if project in aliases:
        return aliases[project]
    if project.startswith("gate_"):
        short = project.removeprefix("gate_")
        return aliases.get(short, short)
    if task.startswith("cr-pr-gate-"):
        return "heavy"
    if project:
        return project
    return "heavy" if task.startswith("pr-gate:") else ""


def _is_path_like(value: str) -> bool:
    return "/" in value or "\\" in value or value.startswith(".")


def _short_command(cmd: str) -> str:
    """Return a short non-path check or command name from a shell command string."""
    tokens = cmd.strip().split()
    i = 0
    while i < len(tokens):
        tok = tokens[i].strip("'\"")
        base = os.path.basename(tok.rstrip("/\\"))
        if base == "env":
            i += 1
            while i < len(tokens) and "=" in tokens[i]:
                i += 1
            continue
        if base == "nice":
            i += 1
            if i < len(tokens) and tokens[i] == "-n":
                i += 2
            continue
        if base in ("python", "python3", "node", "bash", "sh", "zsh", "npx") and i + 1 < len(tokens):
            j = i + 1
            while j < len(tokens) and tokens[j] in ("-B", "-u", "-I"):
                j += 1
            if j < len(tokens):
                cand = tokens[j].strip("'\"")
                if cand == "-m" and j + 1 < len(tokens):
                    mod = tokens[j + 1].strip("'\"")
                    if mod and not _is_path_like(mod):
                        return mod.split(".")[-1]
                if cand and not cand.startswith("-"):
                    cand_base = os.path.basename(cand.rstrip("/\\"))
                    if cand_base and not _is_path_like(cand_base):
                        return cand_base
        if base and not _is_path_like(base):
            return base
        i += 1
    return ""


def _check_label(row: Obj) -> str:
    task = text(row.get("task")).strip()
    if task.startswith("cr-pr-gate-"):
        name = task.removeprefix("cr-pr-gate-").strip()
        if name and not _is_path_like(name):
            return name
    if task.startswith("pr-gate:"):
        part = task.split(":")[-1].strip()
        if part and not _is_path_like(part):
            return part
    if task and not _is_path_like(task):
        return task
    short = _short_command(text(row.get("cmd")))
    if short:
        return short
    job = text(row.get("job")).strip()
    if job and not _is_path_like(job):
        return job
    return "gate"


def _row_item(row: Obj, state: str, aliases: Mapping[str, str]) -> Row:
    task = text(row.get("task"))
    project = _normalize_project(text(row.get("project")), task, aliases)
    pr = row.get("pr")
    pr_val = pr if isinstance(pr, (int, str)) and not isinstance(pr, bool) else None
    ran = _finite(row.get("ran"))
    waited = _finite(row.get("waited"))
    return {
        "id": text(row.get("job")) or text(row.get("task")) or "gate",
        "project": project,
        "check": _check_label(row),
        "state": state,
        "host": text(row.get("host")) or None,
        "pr": pr_val,
        "ran_s": round(max(0.0, ran), 1) if ran is not None else None,
        "waited_s": round(max(0.0, waited), 1) if waited is not None else None,
        "source": text(row.get("source")) or "ciq",
    }


def running_from_queue(queue: Obj | None, aliases: Mapping[str, str] | None = None) -> list[Row]:
    if not isinstance(queue, Mapping):
        return []
    alias_map = aliases or {}
    out: list[Row] = []
    for state_key in ("running", "waiting"):
        raw_list = queue.get(state_key)
        if not isinstance(raw_list, list):
            continue
        for item in raw_list:
            row = obj(item)
            if row and is_gate_row(row):
                out.append(_row_item(row, state_key, alias_map))
    out.sort(key=lambda r: (0 if r["state"] == "running" else 1, -(r["ran_s"] or 0.0), text(r["id"])))
    return out


def _local_queue(data_dir: Path, now: float, alive: Callable[[int], bool]) -> Row:
    queued = {cast(int, r["pid"]): r for r in _records(data_dir / "queue-state")}
    runs = {cast(int, r["pid"]): r for r in _records(data_dir / "running")}
    running: list[Row] = []
    waiting: list[Row] = []
    for pid in sorted(set(queued) | set(runs)):
        if not alive(pid):
            continue
        rec, run = queued.get(pid, {}), runs.get(pid, {})
        lane = run.get("lane")
        if lane in (None, ""):
            lane = rec.get("lane")
        row: Row = {
            "pid": pid,
            "job": text(run.get("job")) or text(rec.get("job")) or f"local-{pid}",
            "task": text(run.get("task")) or text(rec.get("task")),
            "project": text(rec.get("project")),
            "cmd": text(run.get("cmd")) or text(rec.get("cmd")),
            "host": text(run.get("host")) or text(rec.get("host")),
            "lane": "gate" if lane is True else (False if lane is False else text(lane)),
            "source": "local",
        }
        pr = rec.get("pr")
        if isinstance(pr, (int, str)) and not isinstance(pr, bool):
            row["pr"] = pr
        queued_at = _finite(rec.get("queued_at"))
        started_at = _finite(rec.get("started_at"))
        if run or text(rec.get("state")) == "running":
            row["ran"] = max(0.0, now - (started_at or queued_at or now))
            if queued_at is not None and started_at is not None:
                row["waited"] = max(0.0, started_at - queued_at)
            running.append(row)
        else:
            row["waited"] = max(0.0, now - (queued_at or now))
            waiting.append(row)
    return {"running": running, "waiting": waiting, "source": "local"}


def log_folders(root: Path | None) -> list[tuple[str, Path]]:
    if root is None or root.is_symlink() or not root.is_dir():
        return []
    out: list[tuple[str, Path]] = []
    top = root / "logs"
    if not top.is_symlink() and top.is_dir():
        out.append(("", top))
    repos = root / "repos"
    if not repos.is_symlink() and repos.is_dir():
        for owner in sorted(p for p in repos.iterdir() if p.is_dir() and not p.is_symlink()):
            for repo in sorted(p for p in owner.iterdir() if p.is_dir() and not p.is_symlink()):
                logs = repo / "logs"
                if not logs.is_symlink() and logs.is_dir():
                    out.append((f"{owner.name}/{repo.name}", logs))
    return out


def _active_logs(gate_root: Path | None, now: float, default_project: str) -> list[Row]:
    out: list[Row] = []
    for repo, folder in log_folders(gate_root):
        try:
            entries = list(os.scandir(folder))
        except OSError:
            entries = []
        for entry in entries:
            if not LOG_NAME.match(entry.name) or not entry.is_file(follow_symlinks=False):
                continue
            try:
                st = entry.stat(follow_symlinks=False)
            except OSError:
                st = None
            if st is None or now - st.st_mtime > LIVE_LOG_S:
                continue
            stem = entry.name[:-4]
            stamp_s, _, rest = stem.partition("-")
            body, _, attempt = rest.rpartition("-a")
            check = body.rsplit("-", 1)[0] if "-" in body else body
            try:
                started = time.mktime(time.strptime(stamp_s, "%Y%m%dT%H%M%S"))
                ran_s = round(max(0.0, now - started), 1)
            except ValueError:
                ran_s = None
            out.append({
                "id": entry.name,
                "project": repo.split("/")[-1] if repo else default_project,
                "check": f"{check} (try {attempt})" if attempt.isdigit() and int(attempt) > 1 else check,
                "state": "running",
                "host": None,
                "pr": None,
                "ran_s": ran_s,
                "waited_s": None,
                "source": "gate-log",
            })
    return out


def running_checks(
    queue: Obj | None,
    heavy_dir: Path | None,
    gate_root: Path | None,
    *,
    aliases: Mapping[str, str] | None = None,
    now: float | None = None,
    alive: Callable[[int], bool] = pid_alive,
) -> tuple[list[Row], str]:
    """Return (active gate checks, source) from ciq when live, else Heavy's local files and active gate logs."""
    at = time.time() if now is None else now
    if isinstance(queue, Mapping):
        return running_from_queue(queue, aliases), "ciq"
    rows: list[Row] = []
    if heavy_dir is not None:
        rows.extend(running_from_queue(_local_queue(heavy_dir, at, alive), aliases))
    if not rows:
        rows.extend(_active_logs(gate_root, at, "heavy"))
    return rows, "local"


def paths_stamp(paths: Iterable[Path | None]) -> str:
    """Cheap fingerprint of non-symlink files/folders that back the Gate tab."""
    parts: list[str] = []
    for path in paths:
        if path is None:
            continue
        try:
            if path.is_symlink():
                continue
            st = path.stat()
            parts.append(f"{path}:{st.st_mtime_ns}:{st.st_size}")
        except OSError:
            parts.append(f"{path}:missing")
    return hashlib.sha1("|".join(parts).encode("utf-8")).hexdigest()[:12]
