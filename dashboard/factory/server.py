#!/usr/bin/env python3
"""Serve Factory, Machines and Time river views from a read-only background cache.

CIF_REPLAY=a.json,b.json loads recorded Factory answers in place of live reads.
GET /replay/next advances the recording. Bind replay to a spare localhost port.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import html
import json
import os
import re
import socket
import socketserver
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.request
from contextlib import closing
from copy import deepcopy
from collections.abc import Callable, Iterable, Mapping, Sequence
from http.client import HTTPResponse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from os import PathLike
from pathlib import Path
from typing import BinaryIO, Literal, TypedDict, cast

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
if __name__ == "__main__" and "--sample" in sys.argv[1:]:
    os.environ["CIF_SAMPLE"] = "1"

import attempts
import disk
import factory_config as config
import factory_port
import factory_static
import flow
import gate_stats
import handback
import inplace
import job_identity
import landing_history
from landing_log import Ledger as Ledger, Outbox as Outbox
import landings
import live_gate
import pauses
import prs as pr_view
import reds
import release
import river
import shape
import site_names
import web_remote
from model import Json, Obj, Row, as_float, as_int, items, loads, must, num, obj, objs, raw, read_json_file, record, text
from model import median as median, stamp as stamp, ts as ts


Refusals = dict[str, tuple[float, str, object]]
Health = attempts.Health


class GHStatus(TypedDict, total=False):
    next: float
    backoff: float
    runs: list[Row] | None
    runs_all: list[Row]
    jobs: dict[int, Row]
    err: str | None
    at: float | None
    shard_run: int | None
    shard_s: float | None


class ProjectOption(TypedDict):
    id: str
    name: str
    color: str
    branch: str
    type: str
    landing: str
    pr_branches: list[str]
    batch: bool
    release: bool
    ci_runs_release: bool


class OptionalState(TypedDict, total=False):
    attempt_health: Health
    build_err: Row | None
    built_reds: Row
    disk: Row | None
    flow_q_at: float
    home_refusals: Refusals
    host_reports: HostReports
    overflow: Row
    paused_jobs: list[Row]
    pause_intervals: list[list[Json]]
    inplace_pause_intervals: list[list[Json]]
    inplace_idle_intervals: list[list[Json]]
    prmeta: dict[int, Row]
    push: dict[str, Row]
    replay_i: int
    saved: tuple[float, bytes, str, str]
    titles: dict[int, str | None]
    titles_at: float
    wait_clocks: Obj
    want_titles: list[int]
    web_green: Json
    web_green_try: float
    web_reds_raw: list[Row]


class State(OptionalState):
    built: bytes
    calls: Row | None
    calls_err: str | None
    cmd_usual: shape.Usual
    episodes: dict[str, Row]
    gh: dict[str, GHStatus]
    kit: dict[str, Row]
    land: Row | None
    land_err: str | None
    machines: dict[str, Row]
    machines_at: float | None
    merged_prs: dict[str, Row]
    open_prs: dict[str, Row]
    queue: Row | None
    queue_at: float | None
    queue_err: str | None
    release: dict[str, Row]
    release_at: dict[str, tuple[ReleaseKey, float]]
    revert_prs: dict[str, Row]
    verified: dict[str, Row]
    web: Row | None
    web_err: str | None


T = cast(Callable[[str], str], site_names.T)
listen_port = factory_port.listen_port

CIQ_SOCK = os.environ.get("CIF_CIQ_SOCK", str(config.CIQ / "ciq.sock"))
HEAVY_LOG = os.environ.get("CIF_HEAVY_LOG", str(config.HEAVY / "jobs.log"))
LANDING_PROOFS = config.LANDING_PROOFS
LEDGER = LANDING_PROOFS / "landing-ledger.jsonl" if LANDING_PROOFS else None
LAND2 = config.LANDING_QUEUE
WEB_LAND = config.WEB_LAND
WEB_LANDINGS = WEB_LAND / "landings.jsonl" if WEB_LAND else None
WEB_RELEASE_RECEIPTS = WEB_LAND / "release-receipts" if WEB_LAND else None
RELEASE_EVERY = 300
ROUTER_CURRENT = config.HOME / ".local/share/compute-router-repo/current"
COORD_DB = config.TASK_STORE / "state.sqlite" if config.TASK_STORE else None
MACHINES = os.environ.get("CIF_MACHINES", "http://127.0.0.1:3001")
GH = os.environ.get("CIF_GH", str(config.TASK_STORE / "bin/gh") if config.TASK_STORE else "gh")
LAND_NOW = LAND2 / "now" if LAND2 else None
OUTBOX = LAND2 / "notify-outbox.jsonl" if LAND2 else None
STATE = os.environ.get("CIF_STATE", str(config.HOME / ".local/share/ci-factory-dashboard/state.json"))
WEB_EVERY, WEB_DAYS = 60, 7
KIT_PER_LOOP = 2
KIT_RUNS = 60
REVERT_RECHECK = 300
PORT = listen_port()
SAMPLE = str(config.ROOT / "examples/demo/dashboard-replay.json")
REPLAY = [SAMPLE] if config.SAMPLE else [p for p in os.environ.get("CIF_REPLAY", "").split(",") if p]
SAMPLE_NOTE = "Sample fleet: recorded data, not live data from this machine."
SAMPLE_MACHINES = (
    b'<!doctype html><html lang="en"><head><meta charset="utf-8"><title>Machines</title>'
    b'<meta name="viewport" content="width=device-width,initial-scale=1"><style>body{margin:0;padding:28px 22px;'
    b'background:#0e0f12;color:#8a909c;font:18px/1.4 -apple-system,BlinkMacSystemFont,Inter,system-ui,sans-serif}'
    b'h2{margin:0 0 8px;color:#e9ebef;font-size:28px}p{margin:0;max-width:640px}</style></head><body>'
    b'<h2>Not part of the sample</h2><p>The Machines tab shows the live CPU, memory and disk of your own hosts. '
    b'The recorded sample fleet fills the Factory and Time river tabs.</p></body></html>')
EMPTY_NOTE = ("Empty fleet: Heavy has logged no job on this machine yet (the demos and local-only runs are not "
              "logged).")
EMPTY_PAGE = ('<section id="empty" aria-labelledby="emptyTitle"><h2 id="emptyTitle">No machines yet</h2>'
              '<p>This is normal on a new machine: hosts and jobs show here once Heavy runs a job on a host over SSH. '
              'The demos and local-only runs are not logged.</p>'
              '<p class="lab">See a recorded sample fleet</p><div class="cmd"><code id="sampleCmd">%s</code>'
              '<button type="button" id="copySample">Copy</button></div>'
              '<p class="lab">Add a machine</p><div class="cmd"><code>heavy host add</code></div></section>')

QUEUE_EVERY, QUEUE_LIMIT = 5, 10
HOSTS_EVERY = 5
DISK_EVERY = 10
ATTEMPT_THRESHOLD = 3
ATTEMPT_EVERY = 15
ATTEMPT_PATHS = {
    "heavy": Path(HEAVY_LOG),
    "queue": config.HEAVY / "queue.log",
    "ciq": config.CIQ / "ciq.jsonl",
    "outbox": OUTBOX,
    "ledger": LEDGER,
    "invocations": WEB_LAND / "land-invocations.jsonl" if WEB_LAND else None,
}
CIQ_CLOSED = os.environ.get("CIF_CIQ_CLOSED", str(config.CIQ / "closed.json"))
HOME_JSONL = os.environ.get("CIF_HOME_JSONL", str(config.HEAVY / "home.jsonl"))
HOME_TAIL_BYTES = 256 * 1024
DISK_HOST = config.HOME_HOST
LAND_EVERY, LEDGER_EVERY = 15, 30
USUAL_EVERY = 600
GH_EVERY, GH_BACKOFF_MIN, GH_BACKOFF_MAX = 60, 300, 1800
HEAVY_TAIL_BYTES = 16 * 1024 * 1024
PRS_EVERY, GREEN_EVERY, SAVE_EVERY = 60, 300, 600
HOSTS = config.HOSTS
_site_value = cast(Callable[[str], object], config.site_config.get)
MAC_HOSTS = {text(host) for host in items(_site_value("hosts.minis"))} | {
    host for host, row in record(config.SHIPPED_ROUTING, "machines").items() if obj(row).get("platform") == "darwin"
}

LOCK = threading.Lock()
S: State = {"queue": None, "queue_at": None, "queue_err": None,
     "web": None, "web_err": None, "kit": {}, "revert_prs": {},
     "machines": {}, "machines_at": None,
     "land": None, "land_err": None,
     "cmd_usual": {},
     "gh": {}, "merged_prs": {}, "open_prs": {}, "built": b"{}", "calls": None, "calls_err": None,
     "episodes": {}, "release": {}, "release_at": {}, "verified": {}}
cast(dict[str, object], cast(object, S))[T("{app}_first_parent")] = {}
WEB_COUNT = release.LandingCount(WEB_LANDINGS, WEB_RELEASE_RECEIPTS) if WEB_LAND else None


def json_row(value: object) -> Row:
    return cast(Row, obj(value))


def json_rows(value: object) -> list[Row]:
    return cast(list[Row], objs(value))


def app_parents() -> Obj | None:
    value = cast(Obj, S).get(T("{app}_first_parent"))
    return obj(value) if value is not None else None


def log(*a: object) -> None:
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def hhmm(t: object, sec: bool = False) -> str | None:
    return config.local_time(must(t)).strftime("%H:%M:%S" if sec else "%H:%M") if t else None


def ciq_status() -> Row:
    deadline = time.monotonic() + QUEUE_LIMIT
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(QUEUE_LIMIT)
        if not os.path.exists(CIQ_SOCK):
            raise FileNotFoundError(CIQ_SOCK)
        s.connect(CIQ_SOCK)
        s.sendall(b'{"op":"status"}\n')
        buf = b""
        while b"\n" not in buf:
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("no answer in %d s" % QUEUE_LIMIT)
            s.settimeout(left)
            if not (chunk := s.recv(262144)):
                break
            buf += chunk
    return cast(Row, loads(buf.split(b"\n", 1)[0]))


# the copy-in phase of running jobs (shape.copy_until)
CR_RUNNING = os.environ.get("CIF_CR_RUNNING", str(config.HEAVY / "running"))
HEAVY_CACHE = os.environ.get("CIF_HEAVY_CACHE", str(config.HOME / ".cache/heavy"))
HostReports = dict[str, tuple[Json, dict[str, Obj]]]


def host_reports() -> HostReports:
    """{host: (report time, {job: row})} from heavy's latest host reports (read-only)."""
    try:
        names = os.listdir(HEAVY_CACHE)
    except OSError:
        return {}
    out: HostReports = {}
    for name in names:
        if not (match := re.fullmatch(r"probe-(.+)-[0-9a-f]+\.json", name)):
            continue
        data = read_json(os.path.join(HEAVY_CACHE, name))
        if not isinstance(data, dict):
            continue
        host, at = match[1], data.get("_t")
        if host not in out or must(at or 0) > must(out[host][0] or 0):
            rows = {key: row for row in objs(record(data, "p").get("running")) if (key := text(row.get("job")))}
            out[host] = at, rows
    return out


STARTED: dict[str, float] = {}   # job -> command start seen in a host report (a later report can miss it)


def mark_running(jobs: list[Row], now: float, reports: HostReports) -> None:
    running = [(key, j) for j in jobs if j.get("state") == "running" and (key := text(j.get("k")))]
    for key in STARTED.keys() - {key for key, _ in running}:
        del STARTED[key]
    for key, job in running:
        data = read_json(os.path.join(CR_RUNNING, os.path.basename(key) + ".json"))
        if not isinstance(data, dict):
            continue
        job["needs"] = raw(shape.needs_of(data, have=cast("Sequence[str]", job.get("needs", ()))))
        job["box"] = shape.box_record(data)
        at, rows = reports.get(text(job.get("host")), (None, {}))
        row = rows.get(key)
        if row and (row.get("phase") or "run") == "run" and (started := num(row.get("start"))) is not None:
            STARTED[key] = started
        if until := shape.copy_until(data.get("placed_at"), row, at, now, STARTED.get(key)):
            job["copy_until"] = until


def queue_loop() -> None:
    identity = job_identity.Reader(config.HEAVY / "queue-state", worker_task,
                                   batch_events=ATTEMPT_PATHS["ciq"], gate_root=config.GATE_ROOT, gate_default_repo=config.GATE_REPO)
    paused = pauses.Tracker(wait_clocks=S.get("wait_clocks"), saved_intervals=S.get("pause_intervals", ()))
    max_age = 2 * as_float(config.SHIPPED_ROUTING.get("probe_cache_s", 12))
    while True:
        t0 = time.time()
        try:
            j = identity.enrich(ciq_status(), config.PROJECTS, S["open_prs"].copy())
            if "running" not in j:
                raise ValueError("answer without running[]")
            reports = host_reports() if j["running"] else {}
            # CIQ carries the client PID while the job runs. jobs.log records it on completion.
            paused.mark_queue(j, reports, time.time(), max_age, read_json(CIQ_CLOSED))
            with LOCK:
                S["queue"], S["queue_at"], S["queue_err"] = j, num(j.get("at")) or time.time(), None
                S["host_reports"] = reports
                S["pause_intervals"], S["wait_clocks"] = paused.snapshot()
        except Exception as e:  # keep the last good answer
            msg = type(e).__name__ + (": " + str(e)[:80] if str(e) else "")
            with LOCK:
                if S["queue_err"] != msg:
                    log("queue:", msg)
                S["queue_err"] = msg
        time.sleep(max(1, QUEUE_EVERY - (time.time() - t0)))


# ---------------- hosts (Machines page numbers) ----------------
def hosts_loop() -> None:
    while True:
        try:
            with cast(BinaryIO, urllib.request.urlopen(MACHINES + "/api", timeout=3)) as response:
                hosts = objs(obj(loads(response.read())).get("hosts"))
            machines: dict[str, Row] = {}
            push: dict[str, Row] = {}
            for host in hosts:
                ident, live = text(host.get("id")), record(host, "now")
                push[ident] = shape.push_of(host)
                if host.get("online") and (capacity := live.get("ram_total")):
                    machines[ident] = {"mem": round(100 * must(live["ram_used"]) / must(capacity), 1), "cpu": raw(live.get("cpu"))}
            with LOCK:
                S["machines"], S["machines_at"], S["push"] = machines, time.time(), push
        except Exception as e:
            log("machines:", type(e).__name__)
        time.sleep(HOSTS_EVERY)


# ---------------- the home host's disk ----------------
DISK = disk.DiskSampler()


def tail_lines(path: str | PathLike[str], nbytes: int) -> list[str]:
    try:
        with open(path, "rb") as f:
            size = f.seek(0, 2)
            f.seek(max(0, size - nbytes))
            lines = f.read().decode("utf-8", "replace").split("\n")
    except OSError:
        return []
    return lines[int(size > nbytes):]


def attempts_loop() -> None:
    reader = attempts.Reader(ATTEMPT_PATHS, 32 * 1024 * 1024)
    while True:
        start = time.time()
        try:
            health = reader.poll(start)
            with LOCK:
                S["attempt_health"] = health
        except (ValueError, TypeError, OSError) as e:
            log("attempt health:", type(e).__name__)
        time.sleep(max(1, ATTEMPT_EVERY - (time.time() - start)))


def disk_loop() -> None:
    while True:
        t0 = time.time()
        try:
            DISK.sample(t0)
            snap = DISK.snapshot(t0)
        except Exception as e:
            snap = None
            log("disk:", e)
        try:
            refusals = shape.home_refusals(tail_lines(HOME_JSONL, HOME_TAIL_BYTES))
        except Exception as e:
            refusals = {}
            log("home.jsonl:", e)
        with LOCK:
            S["disk"], S["home_refusals"] = snap, refusals
        time.sleep(max(1, DISK_EVERY - (time.time() - t0)))


# ---------------- landing ledger (tailed) ----------------
LEDGER_OBJ = Ledger(LEDGER)
FLOW = shape.Flow()
RIVER = river.Runs()


def read_req(path: str | PathLike[str]) -> Row | None:
    try:
        j = cast(Row, read_json(path))
        return {"pr": j.get("pr"), "asked": ts(j.get("requestedAt")), "profile": j.get("profile"), "group": j.get("group"),
                "held": bool(j.get("held")), "behind": j.get("heldBehind")}
    except Exception:
        return None


def _requests(folder: Path) -> list[Row]:
    return [r for name in sorted(os.listdir(folder)) if name.endswith(".json") and (r := read_req(folder / name))]


def _gate_time(proof: Path, run_start: float | None) -> float:
    gates = [name for name in os.listdir(proof) if name.startswith("gate-")]
    if not gates:
        return 0
    gate = proof / max(gates)
    try:
        return min([(gate / name).stat().st_mtime for name in os.listdir(gate)] or [gate.stat().st_mtime])
    except OSError:
        return run_start or 0


def land_scan(now: float) -> Row:
    """Open ledger land requests (read-only): active = in the current run, queue = waiting for a run."""
    land2, proofs = Path(cast(Path, LAND2)), Path(cast(Path, LANDING_PROOFS))
    active, queued = _requests(land2 / "active"), _requests(land2 / "queue")
    folders: dict[object, tuple[str, str]] = {}
    for d in os.listdir(proofs):
        if m := re.match(r"land2-pr(\d+)-\w+-(\d{8}T\d{6}Z)$", d):
            pr, folder = int(m[1]), (m[2], d)
            folders[pr] = max(folders.get(pr, folder), folder)
    candidates = [(r, folders[r["pr"]]) for r in active if r["pr"] in folders]
    latest = max((when for _, (when, _) in candidates), default="")
    run_start = dt.datetime.strptime(latest, "%Y%m%dT%H%M%SZ").replace(tzinfo=dt.timezone.utc).timestamp() if latest else None
    gate_start, in_gate, gate_dir = 0.0, None, None
    for r, (when, name) in candidates:
        if when == latest and LEDGER_OBJ.gate_done.get(r["pr"], 0) < (run_start or 0):
            if (first := _gate_time(proofs / name, run_start)) > gate_start:
                gate_start, in_gate, gate_dir = first, r, proofs / name
    # active = in gate (counted as run), queue = waiting, held=true = held (the land tool's own words)
    out = shape.land_split(active, queued, now, run_start, LEDGER_OBJ.first_req, in_gate and in_gate["pr"])
    out.update(in_gate=None, run_start_hm=hhmm(run_start))
    if in_gate is not None and gate_dir is not None:
        prof = "full" if any("proof" in e for e in os.listdir(gate_dir)) else (in_gate["profile"] or "light")
        out["in_gate"] = {"pr": in_gate["pr"], "profile": prof, "ran_s": int(now - gate_start),
                          "usual_s": int(LEDGER_OBJ.p50(prof) or 0) or None,
                          "usual_src": T("{App}") + f" {prof} gate p50, landing ledger 3 d"}
    return out


def read_json(path: str | PathLike[str]) -> Json:
    return read_json_file(path)


_DONE: dict[Path, tuple[float, Row]] = {}


def _done_calls(dirs: Iterable[Path], now: float) -> Iterable[Row]:
    seen: dict[tuple[object, object], Row] = {}
    for directory in (d for d in dirs if d.is_dir()):
        for path in directory.iterdir():
            try:
                mt = path.stat().st_mtime
            except OSError:
                continue
            if now - mt > flow.LANDED_KEEP_S:
                continue
            at, row = _DONE.get(path, (-1, {}))
            if at != mt:
                data = obj(read_json(path))
                row = {k: raw(data.get(k)) for k in ("pr", "requestedAt", "finishedAt", "outcome", "rounds", "gates", "job")}
                _DONE[path] = mt, row
            seen.setdefault((row["pr"], row["finishedAt"]), row)
    for path in [p for p, (mt, _) in _DONE.items() if now - mt > flow.LANDED_KEEP_S]:
        del _DONE[path]
    return seen.values()


def calls_scan(now: float) -> Row:
    """Landing results (read-only): in flight = now/<call>/request.json; finished = now/done/*.json and done/*.json (last 6 h).
    A call is alive while its pid runs (the calls run on this host); the lock file is not touched."""
    root = Path(cast(Path, LAND_NOW))
    names = sorted(os.listdir(root)) if root.is_dir() else ()
    requests = (obj(read_json(root / name / "request.json")) for name in names if name != "done" and not name.startswith("."))
    inflight = [(row, bool(pid := row.get("pid")) and os.path.exists("/proc/%d" % as_int(pid))) for row in requests if row]
    out = flow.now_calls(inflight, _done_calls((root / "done", Path(cast(Path, LAND2)) / "done"), now), now, ts)
    out["window_s"] = flow.LANDED_KEEP_S
    return out


OUTBOX_OBJ = Outbox(OUTBOX)


# ---------------- usual times ----------------
def heavy_tail_records() -> Iterable[Obj]:
    """Rows with a duration in the newest bytes of jobs.log.1 and jobs.log (jobs.log rotates by rename)."""
    tail = attempts.Tail(Path(HEAVY_LOG), HEAVY_TAIL_BYTES, rotated=True)
    return (row for row in cast("Iterable[Obj]", tail.poll()) if "duration_s" in row)


# ---------------- GitHub (cached, rate-limit aware) ----------------
GH_ENV = dict(os.environ, GH_PROMPT_DISABLED="1", NO_COLOR="1", GH_NO_UPDATE_NOTIFIER="1")
GH_ENV.setdefault("GH_CONFIG_DIR", str(config.AGENT_HOME / ".config/gh"))


def gh(args: list[str]) -> object:
    p = subprocess.run([GH] + args, capture_output=True, text=True, timeout=30, env=GH_ENV)
    if p.returncode:
        errors = p.stderr.strip().splitlines()
        raise RuntimeError((errors[-1] if errors else "exit %d" % p.returncode)[:160])
    return loads(p.stdout or "null")


def _gh_retry(now: float, interval: float, previous: float, message: str) -> tuple[float, float, str]:
    limited = any(k in message.lower() for k in ("rate limit", "http 403", "http 429", "secondary"))
    delay = min(GH_BACKOFF_MAX, max(GH_BACKOFF_MIN, 2 * previous)) if limited else 0
    retry = now + (delay or interval)
    return delay, retry, ("rate limited, next try %s" % hhmm(retry)) if limited else "GitHub not answering"


def _run_jobs(repo: str, run: Obj) -> list[Row]:
    return json_rows(obj(gh(["api", f"repos/{repo}/actions/runs/{run['databaseId']}/jobs?per_page=100"])).get("jobs"))


def gh_repo(line: str, repo: str, wf: str, now: float) -> None:
    c = S["gh"].setdefault(line, {"next": 0, "backoff": 0, "runs": None, "jobs": {}, "err": None, "at": None,
                                  "shard_run": None, "shard_s": None})
    if now < c.get("next", 0):
        return
    app = line == T("{app}")
    try:
        runs_all = json_rows(gh(["run", "list", "-R", repo, "-w", wf, "-L", str(KIT_RUNS if app else 10), "--json",
                                 "databaseId,status,conclusion,createdAt,updatedAt,startedAt,headSha,displayTitle"]))
        if app:
            cast("Callable[[list[Row]], list[Row]]", landings.tested_heads)(runs_all)
        runs, jobs = runs_all[:10], dict[int, Row]()
        for r in [r for r in runs if r["status"] in ("queued", "in_progress")][:2 if app else 3]:
            jj = _run_jobs(repo, r)
            sd, st_ = cast("Callable[[list[Row]], tuple[int, int]]", landings.shards)(jj)
            jobs[cast(int, r["databaseId"])] = {"total": len(jj), "done": sum(x.get("status") == "completed" for x in jj),
                                                 "failed": sum(x.get("conclusion") == "failure" for x in jj),
                                                 "shards_done": sd, "shards_total": st_}
            if app:
                kit_running(r, jj)
        if app:
            kit_finished(repo, runs_all, now)
            revert_lookup(repo, now)
            titles_fetch(repo, now)
            green = next((r for r in runs if r["conclusion"] == "success"), None)
            if green is not None and green["databaseId"] != c.get("shard_run"):
                durations = [stamp(j["completed_at"]) - stamp(j["started_at"]) for j in _run_jobs(repo, green)
                             if text(j.get("name")).startswith("tests (") and j.get("conclusion") == "success"
                             and j.get("completed_at") and j.get("started_at")]
                c.update(shard_run=cast(int, green["databaseId"]), shard_s=median(durations) or c.get("shard_s"))
        c.update(runs=runs, runs_all=runs_all, jobs=jobs, err=None, at=now, backoff=0, next=now + GH_EVERY)
    except Exception as e:
        message = str(e)
        previous = c.get("backoff", 0)
        delay, retry, error = _gh_retry(now, GH_EVERY, previous, message)
        if c.get("err") != message:
            log("gh", line, message[:160])
        c.update(backoff=delay or previous, next=retry, err=error)


# ---------------- Release: merged and green, not shipped yet ----------------
ReleaseKey = tuple["str | None", "str | None", Json, "str | None"]


def kit_commit_targets(now: float) -> set[str]:
    recent = sorted(cast("Iterable[tuple[float, int, str]]", LEDGER_OBJ.landed.values()), reverse=True)[:20]
    oldest = next((at for at, _, _ in reversed(recent) if at), 0)
    targets = {text(k["head"]).lower() for k in S["kit"].values() if (verdict := k.get("verdict")) and
               stamp(k["red_at"]) >= (now - reds.OPEN_DAYS * 86400 if verdict == "red" else oldest)}
    return targets | {str(row[2]).lower() for row in recent if row[2]}


def release_key(project: Obj) -> ReleaseKey:
    return (cast("str | None", project.get("github")), cast("str | None", project.get("branch")),
            raw(record(project, "release").get("live")), cast("str | None", project.get("release_environment")))


def _release_history(line: str, key: ReleaseKey, revision: release.Revision | None, now: float) -> Row | None:
    repo, branch, _, kit = key
    app = bool(kit and repo and branch)
    if not (app or revision):
        return None
    if revision and not app and line == T("{web}") and WEB_COUNT:
        return WEB_COUNT.read({"sha": revision[0], "verified": revision[1]}, ts)
    if not (repo and branch):
        return {"err": "Landing branch unavailable"}
    targets = kit_commit_targets(now) if app else set[str]()
    if revision:
        targets.add(revision[0])
    commits, head = release.branch_commits(gh, repo, branch, targets)
    if app:
        parents = {text(c["sha"]).lower(): text(obj(items(c["parents"])[0])["sha"]).lower()
                   for c in commits if c.get("sha") and c.get("parents")}
        with LOCK:
            cast("dict[str, object]", cast(object, S))[T("{app}_first_parent")] = parents
    if revision:
        sha, at, label = revision
        return release.branch_release(sha, at, commits, head, ts, app, label)
    return None


def release_fetch(now: float, projects: shape.Projects) -> None:
    for line, project in projects.items():
        key = release_key(project)
        repo, _, source, kit = key
        if not (source or kit):
            continue
        previous = S["release_at"].get(line)
        if previous and previous[0] == key and now - previous[1] < RELEASE_EVERY:
            continue
        row: Row | None = None
        revision: release.Revision | None = None
        if source:
            try:
                revision = release.live_commit(obj(source), repo, gh, ROUTER_CURRENT, ts)
            except release.READ_ERRORS as error:
                log("release source", line, str(error)[:120])
                row = {"err": "Live release source unavailable"}
        try:
            updated = _release_history(line, key, revision, now)
            row = row if updated is None else updated
        except release.READ_ERRORS as error:
            log("release history", line, str(error)[:120])
            if source:
                row = {"err": "Landing history unavailable"}
        with LOCK:
            S["release_at"][line] = key, now
            if row is None:
                S["release"].pop(line, None)
            else:
                S["release"][line] = row


# ---------------- GitHub PR snapshots and landing history ----------------
def open_prs_fetch(now: float, projects: shape.Projects | None = None) -> None:
    project = (config.PROJECTS if projects is None else projects).get(T("{agent}"), {})
    repo, branch = text(project.get("github")), text(project.get("branch"))
    if not (repo and branch):
        return
    key = config.pr_source_key(repo, branch)
    cached = S["open_prs"].get(key, {})
    if now < must(cached.get("next", 0)):
        return
    try:
        result = dict(landing_history.open_snapshot(gh, repo, branch), err=False)
    except Exception as e:
        if not cached.get("err"):
            log("open PRs", key, str(e)[:120])
        result = dict(cached, err=str(e)[:120] or "unknown error")
    with LOCK:
        S["open_prs"][key] = dict(result, next=now + PRS_EVERY)


def merged_prs_fetch(now: float, projects: shape.Projects) -> dict[str, Row]:
    cutoff = flow.history_start(now)
    sources = {key: source for project in projects.values() for key, source in config.pr_sources(project).items()}
    updated: dict[str, Row] = {}
    for key, (repo, branch) in sources.items():
        cached = S["merged_prs"].get(key, {})
        if now < must(cached.get("next", 0)):
            continue
        try:
            history = landing_history.read(gh, repo, branch, cutoff, now, cached, ts, shape.clean)
            result = dict(history, err=None, next=now + PRS_EVERY)
        except Exception as e:
            message = str(e)
            backoff, retry, err = _gh_retry(now, PRS_EVERY, must(cached.get("backoff", 0)), message)
            if not cached.get("err"):
                log("landing history", key, message[:120])
            result = dict(cached, err=err, next=retry, backoff=backoff)
        updated[key] = dict(result, repo=repo, branch=branch)
    return updated


def refresh_projects(now: float) -> None:
    histories = merged_prs_fetch(now, config.PROJECTS)
    with LOCK:
        S["merged_prs"].update(histories)
    open_prs_fetch(now)


def web_green_fetch(now: float) -> None:
    """The green branch names the newest commit confirmed by a post-merge batch."""
    repo, branch = text(config.WEB.get("github")), text(config.WEB.get("green_branch"))
    if not (repo and branch) or now - S.get("web_green_try", 0) < GREEN_EVERY:
        return
    S["web_green_try"] = now
    try:
        sha = obj(gh(["api", f"repos/{repo}/branches/{branch}", "--jq", "{sha: .commit.sha}"]))
        with LOCK:
            S["web_green"] = cast("str | None", sha.get("sha"))
    except Exception as e:
        log(T("{web} green:"), str(e)[:120])


def green_for(line: str, now: float, bd: Obj | None) -> Row | None:
    """The green column of one project: flow.green_numbers on its landings."""
    bound = None
    if line == T("{app}"):
        cache = S["gh"].get(line, {})
        kits = S["kit"]
        greens = (r for r in (cache.get("runs_all") or ())
                  if r.get("status") == "completed" and kits.get(str(r["databaseId"]), {}).get("verdict") == "green")
        if (run := max(greens, key=lambda r: stamp(r["createdAt"]), default=None)) is None:
            return None
        landed = [(t, value) for t, _, value in LEDGER_OBJ.landed.values()]
        sha, bound = cast("str | None", run.get("headSha")), ts(run["createdAt"])
        source = "the newest green merge batch (kit verdict), run %s" % run["databaseId"]
    else:
        recent = cast("list[tuple[float, str, str]]", record(bd or {}, "landings").get("recent") or [])
        landed = [(t, c) for t, c, _ in recent]
        sha, source = cast("str | None", S.get("web_green")), "the green branch"
        if not sha:
            sha = next((c for _, c, v in sorted(recent, reverse=True) if v == "green"), None)
            source = "the newest landing the land tool marked green"
    out = flow.green_numbers(now, landed, sha, bound)
    if out:
        out["src"] = source
    return out


def _flat(c: Obj, rid: object = None) -> Row:
    o = record(c, "output")
    return {**{k: raw(c.get(k)) for k in ("name", "status", "conclusion", "started_at", "completed_at")},
            "summary": raw(o.get("summary") or ""), "text": raw(o.get("text") or ""), "title": raw(o.get("title")),
            "details_url": (text(c.get("details_url")) or text(c.get("html_url"))) + (f" /runs/{rid}/" if rid else "")}


def kit_running(run: Row, jobs: Iterable[Obj]) -> None:
    """A running batch run: its jobs list already holds the kit checks (no output there; specs come once later)."""
    rid = run["databaseId"]
    k = reds.kit_from_checks(rid, [_flat(j, rid) for j in jobs])
    old = S["kit"].get(str(rid), {})
    k.update(head=run["headSha"], final=False, **{key: old.get(key) for key in
             ("specs", "reason", "failures", "hosts", "infra_n", "infra_classes")},
             revert_check=old.get("revert_check") or k.get("revert_check"),
             bisect=k["bisect"] or old.get("bisect"), want_output=k["verdict"] == "red" and old.get("specs") is None)
    S["kit"][str(rid)] = k


def kit_checks(repo: str, rid: object, sha: str) -> Row:
    response = obj(gh(["api", f"repos/{repo}/commits/{sha}/check-runs?filter=all&per_page=100"]))
    return reds.kit_from_checks(rid, [_flat(c) for c in objs(response.get("check_runs"))])


def kit_finished(repo: str, runs: list[Row], now: float) -> None:
    """Finished runs (and running runs with a red verdict but no spec count): one check-runs read each, kept."""
    del now
    kits, n = S["kit"], 0
    for r in runs:
        rid = str(r["databaseId"])
        old, final = kits.get(rid, {}), r["status"] == "completed"
        if final and r["conclusion"] not in ("success", "failure"):
            continue
        covered = old.get("final") and (old.get("verdict") != "green" or "full_passed" in old)
        if not (final and not covered or old.get("want_output")) or n >= KIT_PER_LOOP:
            continue
        n += 1
        k = kit_checks(repo, r["databaseId"], text(r["headSha"]))
        k.update(head=r["headSha"], final=final, want_output=False)
        if old.get("verdict") and not k.get("verdict"):
            k = dict(old, hosts=old.get("hosts") or [], final=final, want_output=False)
        if not final and old:
            k.update({key: k[key] or old.get(key) for key in ("bisect_job", "revert_job")})
        kits[rid] = k
    keep = {str(r["databaseId"]) for r in runs}
    for rid in sorted(kits.keys() - keep, key=int)[:max(0, len(kits) - 120)]:
        del kits[rid]


def revert_lookup(repo: str, now: float) -> None:
    """One PR lookup per culprit (head branch ci-kit/revert-<sha8>); again every 5 min while missing or open."""
    owner = repo.split("/")[0]
    for k in S["kit"].values():
        culprits = items(record(k, "bisect").get("culprits"))
        if not culprits:
            continue
        sha = text(culprits[0])
        cached = S["revert_prs"].get(sha)
        if cached and (record(cached, "pr").get("state") == "closed" or now - must(cached["at"]) < REVERT_RECHECK
                       or (cached["pr"] is None and k.get("final"))):
            continue
        if (cached and cached["pr"] is None and (red_at := ts(k.get("red_at")))
                and now - red_at > reds.OPEN_DAYS * 86400):
            continue
        pulls = json_rows(gh(["api", f"repos/{repo}/pulls?state=all&head={owner}:ci-kit/revert-{sha}"]))
        p = pulls[0] if pulls else None
        pr = ({"number": p["number"], "state": p["state"],
               **{key: p.get(key) for key in ("title", "created_at", "merged_at")}} if p is not None else None)
        S["revert_prs"][sha] = {"pr": pr, "at": now}


TITLES_EVERY, TITLES_ONE_PER_LOOP = 300, 5
RELAND = re.compile(r"(?im)^\s*Reland-Of:\s*#?(\d+)")


def titles_fetch(repo: str, now: float) -> None:
    """PR titles: one list of the 100 PRs updated last, every 5 min; then at most 5 single reads per loop for
    PR numbers the page shows (queue, gate, batch windows, last landings) that the list missed. Kept for good."""
    t = S.setdefault("titles", {})
    if now - S.get("titles_at", 0) >= TITLES_EVERY:
        S["titles_at"] = now
        meta = S.setdefault("prmeta", {})
        for p in json_rows(gh(["api", f"repos/{repo}/pulls?state=all&sort=updated&direction=desc&per_page=100"])):
            pr = cast(int, p["number"])
            t[pr] = cast("str | None", p.get("title"))
            lm = re.search(r"task-(\d+)", text(record(p, "head").get("ref")))
            rm = RELAND.search(text(p.get("body")))
            meta[pr] = {"lane": "task-" + lm.group(1) if lm else None, "reland_of": int(rm.group(1)) if rm else None}
        for k in sorted(meta)[:-1500]:
            del meta[k]
    for pr in [p for p in S.get("want_titles", []) if p not in t][:TITLES_ONE_PER_LOOP]:
        try:
            t[pr] = cast("str | None", obj(gh(["api", f"repos/{repo}/pulls/{pr}"])).get("title"))
        except Exception:
            t[pr] = None


# ---------------- local bisect and revert (live local land files) ----------------
def web_read() -> Row:
    return web_remote.read(days=WEB_DAYS)


WEB_REPO = os.environ.get("CIF_WEB_REPO", str(config.WEB_CHECKOUT) if config.WEB_CHECKOUT else None)
REVERTS_RE = re.compile(r"^(?:Reverts:\s*|This reverts commit\s+)([0-9a-f]{7,40})", re.M)
_LANDING_COMMITS: dict[tuple[str, str], list[str] | None] = {}


def web_hand_reverts(d: Row, now: float) -> None:
    """Set hand_reverts to the first revert commit on main of a commit in each culprit's landing."""
    parents = record(d, "culprit_parent")
    d["hand_reverts"] = out = dict[str, Json]()
    if not parents:
        return
    git = ["git", "-C", cast(str, WEB_REPO)]
    p = subprocess.run(git + ["log", "origin/" + text(config.WEB["branch"]), "--since=%d" % int(now - (WEB_DAYS + 1) * 86400),
                              "--format=%H%x1f%ct%x1f%B%x1e"], capture_output=True, text=True, timeout=20)
    if p.returncode:
        raise RuntimeError("git log exit %d" % p.returncode)
    fields = (s.strip("\n").split("\x1f") for s in p.stdout.split("\x1e"))
    revs = sorted(((f[0], int(f[1]), targets) for f in fields if len(f) >= 3 and (targets := tuple(m[1] for m in REVERTS_RE.finditer(f[2])))),
                  key=lambda x: x[1])
    for c8, value in parents.items():
        parent = text(value)
        if not all(re.fullmatch(r"[0-9a-f]{7,40}", s) for s in (c8, parent)):
            continue
        key = c8, parent
        if key not in _LANDING_COMMITS:
            q = subprocess.run(git + ["rev-list", "--max-count=200", f"{parent}..{c8}"],
                               capture_output=True, text=True, timeout=10)
            _LANDING_COMMITS[key] = q.stdout.split() if q.returncode == 0 else None
        if (mine := _LANDING_COMMITS[key]) and (hit := next(((sha, at, ref) for sha, at, targets in revs if sha not in mine
                                 for ref in targets if any(commit.startswith(ref) for commit in mine)), None)):
            sha, at, ref = hit
            out[c8] = {"sha": sha[:10], "at": at, "of": ref[:10]}


WEB_TIPS = os.environ.get("CIF_WEB_TIPS", os.path.join(WEB_LAND, "tip-jobs") if WEB_LAND else None)
_TIP_CACHE: dict[str, tuple[float, str, set[str]]] = {}


def web_tip_passes(d: Row) -> None:
    """Merge each tip job after the oldest red into the red's spec passes."""
    oldest = min((must(r["time"]) for r in objs(d.get("reds")) if r.get("red_spec_names")), default=None)
    if oldest is None:
        return
    tips: list[tuple[float, str, set[str]]] = []
    for name in os.listdir(WEB_TIPS):
        m = re.fullmatch(r"([0-9a-f]{40})-(\d{10,20})", name)
        if not m or int(m.group(2)) / 1e9 < oldest - 3600:
            continue
        folder = os.path.join(cast(str, WEB_TIPS), name)
        retry = os.path.join(folder, "infra-retry-1", "tip-result.json")
        p = retry if os.path.isfile(retry) else os.path.join(folder, "tip-result.json")
        try:
            mt = os.path.getmtime(p)
            hit = _TIP_CACHE.get(p)
            if not hit or hit[0] != mt:
                proof = loads(Path(p).read_text(encoding="utf-8"))
                hit = _TIP_CACHE[p] = (mt, m.group(1), reds.tip_greens(proof, m.group(1)))
            tips.append(hit)
        except (OSError, ValueError):
            continue
    reds.merge_tip_passes(d, tips)


# ---------------- slow loop ----------------
def _poll_land(now: float, read: Callable[[float], Row], key: Literal["land", "calls", "web"]) -> None:
    """Run a scheduled read. A web error keeps the last good data and uses the normal poll interval."""
    web = key == "web"
    error = "web_err" if web else "land_err" if key == "land" else "calls_err"
    try:
        data = read(now)
        if key == "land":
            data["at"] = now
    except Exception as e:
        message = type(e).__name__
        if web and (detail := str(e)):
            message += ": " + detail[:80]
        if web and S["web_err"] != message:
            log(T("{web} reds:"), message)
        with LOCK:
            S[error] = message
        if not web:
            raise
        return
    with LOCK:
        S[key], S[error] = data, None


def _usual_tick() -> None:
    usual = shape.usual_from_log(heavy_tail_records())
    with LOCK:
        S["cmd_usual"] = usual


def _read_web(now: float) -> Row:
    data = web_read()
    for label, enabled, read in ((T("{web} hand reverts:"), WEB_REPO and config.WEB.get("branch"), lambda: web_hand_reverts(data, now)),
                                 (T("{web} tip jobs:"), True, lambda: web_tip_passes(data))):
        if enabled:
            try:
                read()
            except Exception as e:
                log(label, type(e).__name__, str(e)[:80])
    return data


def _guarded_tick(label: str, read: Callable[[], object]) -> bool:
    try:
        return read() is not False
    except Exception as e:
        log(label, e)
        return False


def _slow_gh_tick() -> None:
    for f in (config.reload_projects, refresh_projects, web_green_fetch):
        _guarded_tick(f.__name__, lambda: f(time.time()))
    for line, repo, wf in config.batches(config.PROJECTS):
        _guarded_tick("gh loop:", lambda: gh_repo(line, repo, wf, time.time()))
    engine_runs = cast("Callable[[float, shape.Projects], dict[str, GHStatus]]", handback.engine_runs)
    S["gh"].update(engine_runs(time.time(), config.PROJECTS))
    release_fetch(time.time(), config.PROJECTS)
    S["verified"] = release.verified_fetch(S["verified"], config.PROJECTS, gh, ts, time.time(), RELEASE_EVERY)


def slow_loop() -> None:
    last: dict[str, float] = {}
    while True:
        now = time.time()
        reads: tuple[tuple[str, int, object, Callable[[], bool | None]], ...] = (
            ("ledger", LEDGER_EVERY, LEDGER, LEDGER_OBJ.poll),
            ("land", LAND_EVERY, LAND2 and LANDING_PROOFS, lambda: _poll_land(now, land_scan, "land")),
            ("land now", LAND_EVERY, LAND_NOW, lambda: _poll_land(now, calls_scan, "calls")),
            ("outbox", LEDGER_EVERY, OUTBOX, OUTBOX_OBJ.poll),
            ("state save", 60, True, save_state),
            ("usual", USUAL_EVERY, True, _usual_tick),
            (T("{web} reds"), WEB_EVERY, WEB_LAND, lambda: _poll_land(now, _read_web, "web")),
        )
        for label, interval, enabled, read in reads:
            tick = time.monotonic() if read is save_state else now
            if not enabled or tick - last.get(label, float("-inf")) < interval:
                continue
            if _guarded_tick(label + ":", read) or read is save_state:
                last[label] = tick
        _slow_gh_tick()
        time.sleep(5)


# ---------------- router host rules (routing.json, read-only, every 10 min) ----------------
ROUTING = str(config.ROUTING) if config.SAMPLE else os.environ.get("CIF_ROUTING", str(config.ROUTING))


class _RulesCache(TypedDict):
    at: float
    rules: dict[str, Row] | None


_RULES: _RulesCache = {"at": 0, "rules": None}


def host_rules() -> dict[str, Row]:
    rules = _RULES["rules"]
    if time.time() - _RULES["at"] > USUAL_EVERY or rules is None:
        _RULES["at"] = time.time()
        try:
            routing = config.read_routing(ROUTING)
        except (OSError, ValueError):
            routing = None
        rules = shape.host_rules(routing) if routing else (rules or dict(shape.DEFAULT_RULES))
        _RULES["rules"] = rules
    return rules


# ---------------- own state (save results each minute, defer only landing poll timestamps) ----------------
def save_state() -> None:
    saved_at, old_body, old_rows, old_merged = S.get("saved", (0, b"", "", ""))
    with LOCK:
        sources = {line: deepcopy(src) for line, src in S["merged_prs"].items() if src.get("at")}
        d = {"kit": S["kit"], "revert_prs": S["revert_prs"], "episodes": S["episodes"].copy(),
             "titles": dict(sorted(S.get("titles", {}).items())[-1500:]), "prmeta": dict(S.get("prmeta", {})),
             "pause_intervals": S.get("pause_intervals", []),
             "inplace_pause_intervals": S.get("inplace_pause_intervals", []),
             "inplace_idle_intervals": S.get("inplace_idle_intervals", []),
             "wait_clocks": S.get("wait_clocks", {})}
    body = json.dumps(d, separators=(",", ":")).encode()
    results = json.dumps({line: dict(src, at=None, next=None) for line, src in sources.items()}, separators=(",", ":"))
    merged = json.dumps({"merged_prs": sources}, separators=(",", ":"))
    if body == old_body and results == old_rows and (merged == old_merged or time.monotonic() - saved_at < SAVE_EVERY):
        return
    tmp = Path(STATE + ".tmp")
    with tmp.open("wb") as output:
        output.writelines((memoryview(body)[:-1], b",", merged[1:].encode()))
    tmp.replace(STATE)
    S["saved"] = time.monotonic(), body, results, merged


def load_state() -> None:
    d = obj(read_json(STATE))
    if not d:
        return
    S["merged_prs"].update({config.pr_source_key(text(source["repo"]), text(source["branch"])): source
                            for value in record(d, "merged_prs").values() if (source := json_row(value))})
    for key, cache in (("kit", S["kit"]), ("revert_prs", S["revert_prs"]), ("episodes", S["episodes"])):
        cache.update(cast("dict[str, Row]", record(d, key)))
    S["pause_intervals"] = cast("list[list[Json]]", d.get("pause_intervals") or [])
    S["inplace_pause_intervals"] = cast("list[list[Json]]", d.get("inplace_pause_intervals") or [])
    S["inplace_idle_intervals"] = cast("list[list[Json]]", d.get("inplace_idle_intervals") or [])
    S["wait_clocks"] = record(d, "wait_clocks")
    S["titles"] = {int(k): cast("str | None", v) for k, v in record(d, "titles").items()}
    S["prmeta"] = {int(k): json_row(v) for k, v in record(d, "prmeta").items()}
    log("state: %d kit runs, %d episodes kept" % (len(S["kit"]), len(S["episodes"])))


# ---------------- worker -> task (read-only) ----------------
def _coord_row(db: Path, query: str, key: object) -> tuple[object, ...] | None:
    with closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=1)) as conn:
        return cast("tuple[object, ...] | None", conn.execute(query, (key,)).fetchone())


def worker_task(worker: object) -> int | None:
    if COORD_DB is not None:
        try:
            if row := _coord_row(COORD_DB, "select task from workers where id=?", worker):
                return cast(int, row[0])
        except sqlite3.Error:
            return None
    return None


_TOPICS: dict[int, tuple[object, str | None, str | None]] = {}


def task_line(job: object) -> str:
    """The project line of the topic of a task in the task store (shape.topic_line); "other" when the task names none."""
    if COORD_DB is None or not str(job or "").isdigit():
        return "other"
    task = as_int(job)
    if task not in _TOPICS:
        try:
            row = _coord_row(COORD_DB, "select top.name, top.cwd from tasks t join topics top on top.id = t.topic where t.id = ?", task)
        except sqlite3.Error:
            return "other"
        name, cwd = cast("tuple[object, str | None]", row or (None, None))
        repo = job_identity.repo_of(cwd) if cwd and os.path.isdir(cwd) else None
        _TOPICS[task] = name, cwd, repo
    return shape.topic_line(*_TOPICS[task])


def run_line(project: str | None, cmd: object, job: object) -> str:
    del cmd
    return task_line(job) if (line := shape.line_of(project)) == "other" else line


def river_history(before: float, span: float, now: float) -> Row:
    """The Time river's finished runs before `before` (river.history) from the heavy job log and the agent runs."""
    if REPLAY:
        return river.history(before, span, now, (), (), (), run_line, task_line)
    heavy, agent = Path(HEAVY_LOG), inplace.PATH
    return river.history(before, span, now, (heavy, heavy.with_name(heavy.name + ".1")),
                   (agent, agent.with_name(agent.name + ".1")), {h for h, _, _ in HOSTS}, run_line, task_line, S["cmd_usual"])


def _save_inplace_pauses(intervals: list[list[Json]]) -> None:
    with LOCK:
        S["inplace_pause_intervals"] = intervals


def _save_inplace_idle(intervals: list[list[Json]]) -> None:
    with LOCK:
        S["inplace_idle_intervals"] = intervals


def inplace_loop() -> None:
    tracker = inplace.PauseTracker(S.get("inplace_pause_intervals", ()))
    idle = inplace.IdleTracker(S.get("inplace_idle_intervals", ()))
    inplace.loop(lambda: S["cmd_usual"], run_line, pause_tracker=tracker, idle_tracker=idle,
                 on_pauses=_save_inplace_pauses, on_idle=_save_inplace_idle)


# ---------------- build the page object ----------------
def _finished_verdict(run: Row, kit: Row, now: float) -> Row:
    verdict = kit.get("verdict")
    result = "infra" if verdict and reds.kit_not_code(kit) else verdict
    at = (ts(kit.get("red_at")) if result else None) or stamp(run["updatedAt"])
    conclusion = cast(str, run["conclusion"])
    if not result and run.get("flaky") and conclusion == "success":
        result = "flaky"
    return {"result": result or {"success": "green", "failure": "red"}.get(conclusion, conclusion or "?"),
            "src": "ci-kit/verdict/batch" if verdict else "run conclusion", "at": hhmm(at),
            "ago_s": int(now - at), "minutes": round((stamp(run["updatedAt"]) - stamp(run["createdAt"])) / 60, 1),
            "sha": text(run["headSha"])[:7]}


def _running_verdict(run: Row, job: Row, usual: int | None, now: float) -> Row:
    head = text(run["headSha"])
    return {"ran_s": int(now - stamp(run.get("startedAt") or run["createdAt"])), "usual_s": usual,
            "state": run["status"], "jobs_done": job.get("done"), "jobs_total": job.get("total"),
            "failed": job.get("failed"), "shards_done": job.get("shards_done"), "shards_total": job.get("shards_total"),
            "sha": head[:7], "head": head[:12], "run": str(run["databaseId"])}


def verdicts_for(line: str, now: float) -> Row:
    cache: GHStatus = S["gh"].get(line, {})
    if (runs := cache.get("runs")) is None:
        return {"err": cache.get("err") or "not read yet", "last": None, "running": [], "unread": True}
    done = [r for r in runs if r["status"] == "completed" and r.get("conclusion") != "cancelled"]
    ok = [stamp(r["updatedAt"]) - stamp(r["createdAt"]) for r in done if r["conclusion"] == "success"]
    usual = median(ok)
    usual_s = int(usual) if usual else None
    kits = S["kit"] if line == T("{app}") else {}
    newest = next((r for r in cache.get("runs_all") or runs if record(kits, str(r["databaseId"])).get("verdict")), None)
    newest = newest or next(iter(done), None)
    last = _finished_verdict(newest, kits.get(str(newest["databaseId"]), {}), now) if newest else None
    jobs = cache.get("jobs", {})
    running: list[Json] = [_running_verdict(r, jobs.get(cast(int, r["databaseId"]), {}), usual_s, now)
                           for r in runs if r["status"] != "completed"]
    return {"err": cache.get("err"), "last": last, "running": running, "usual_s": usual_s,
            "usual_src": f"median of the last {len(ok)} green runs (GitHub)" if ok else None,
            "at": hhmm(cache.get("at"), True)}


def web_land_verdict(v: Row, obj_land: Obj, now: float) -> Row:
    rows = objs(record(obj_land, T("{web}")).get("last"))
    best = max((r for r in rows if r.get("batch_at") and r.get("batch_verdict") in ("green", "red", "flaky", "infra")),
               key=lambda r: must(r["batch_at"]), default=None)
    if best is None:
        return v
    at, age = must(best["batch_at"]), num(record(v, "last").get("ago_s"))
    if age is not None and now - age >= at:
        return v
    return dict(v, last={"result": raw(best["batch_verdict"]), "src": "land tool batch " + str(best.get("batch") or "?"),
                         "at": hhmm(at), "ago_s": int(now - at), "minutes": None,
                         "sha": str(best.get("sha") or "")[:7]}, usual_s=None, usual_src=None)


def _web_reds(data: Obj, now: float) -> list[Row]:
    rows = reds.web_reds(data, now)
    for row in rows:
        bisect = json_row(row["bisect"])
        row["kind"], row["batch"] = landings.web_kind(cast("str | None", row["batch"])), shape.clean(row["batch"])
        bisect["summary"] = shape.clean(bisect["summary"] or "") or None
        for part, key in (("culprit", "title"), ("revert", "why"), ("revert", "reason")):
            fields = json_row(row.get(part))
            if fields.get(key):
                fields[key] = shape.clean(fields[key])
    return rows


def build_reds(now: float, land: Obj | None) -> Row:
    """Show open and recent reds, with the reason for missing data."""
    with LOCK:
        bd, bd_err = S["web"], S["web_err"]
    app, web = T("{app}"), T("{web}")
    err = Row()
    lines: dict[str, list[Row] | None] = {app: None, web: None}
    if bd is not None:
        lines[web] = S["web_reds_raw"] = _web_reds(bd, now)
    if bd_err:
        err[web] = T("{Web} local files: ") + bd_err
    if kits := S["kit"]:
        reverts: dict[object, object] = {sha: r["pr"] for sha, r in S["revert_prs"].items()}
        merge_pr = cast("Mapping[object, object]", LEDGER_OBJ.merge_pr)
        k, _ = reds.app_reds(kits, reverts, LEDGER_OBJ.reverts, land, now, ts, merge_pr,
                             (bd or {}).get(T("{app}_owners")), parents=app_parents())
        reds.culprit_titles(k, cast("Mapping[object, object]", S.get("titles", {})))
        lines[app] = k
    if app_err := (S["gh"].get(app) or {}).get("err"):
        err[app] = app_err
    not_code: Row = {app: {rid: problem for rid, k in S["kit"].items() if (problem := reds.kit_not_code(k))},
                     web: {text(r["batch"]): r["not_code"] for r in lines[web] or [] if r.get("not_code")}}
    unconfirmed: Row = {line: {text(r[key]): r["unconfirmed"] for r in lines[line] or []
                               if r.get("unconfirmed") and not r.get("not_code")}
                        for line, key in ((app, "run"), (web, "batch"))}
    return {"lines": reds.summary(lines, now), "err": err,
            "not_code": not_code, "unconfirmed": unconfirmed, **handback.scan(now, config.PROJECTS)}


def app_runs() -> tuple[list[Row], list[landings.Landed], landings.Windows]:
    """The ledger batch runs, ledger landings and the window of landings each run tests."""
    cache: GHStatus = S["gh"].get(T("{app}"), {})
    runs, landed = cache.get("runs_all") or [], list(LEDGER_OBJ.landed.values())
    return runs, landed, landings.app_windows(runs, landed, ts) if runs else {}


def _landing_prs(land: Obj | None) -> list[int]:
    return [cast(int, p["pr"]) for key in ("active", "queued", "held") for p in objs((land or {}).get(key))]


def _app_landings(land: Obj | None) -> Row:
    titles = S.get("titles", {})
    runs, landed, windows = app_runs()
    last = landings.app_last(landed, windows, S["kit"], titles, runs=runs, ts=ts, parents=app_parents() or {})
    want = {cast(int, p["pr"]) for p in last} | set(_landing_prs(land))
    want.update(cast(int, pr) for w in windows.values() if w for pr in items(w["prs"]))
    S["want_titles"] = sorted(want, reverse=True)
    running = {str(r["databaseId"]) for r in runs if r["status"] != "completed"}
    return {"windows": {rid: dict(w, prs=raw([{"pr": raw(p), "title": titles.get(cast(int, p))} for p in items(w["prs"])])) if w else None
                        for rid, w in windows.items() if rid in running},
            "last": [*last], "titles": raw({p: titles[p] for p in want if titles.get(p)}), "groups": landings.groups(land)}


def _web_landings(data: Obj, history: Obj, source_counts: Json) -> Row:
    subject = {text(r.get("sha"))[:12]: raw(r.get("title")) for r in objs(history.get("rows"))}
    for row in json_rows(data.get("last")):
        batch = shape.clean(row["batch"]) if row.get("batch") else None
        row.update(batch=batch, kind=landings.web_kind(batch) if batch else None, title=subject.get(text(row.get("sha"))))
    for run in (*record(data, "heads").values(), *json_rows(data.get("running"))):
        row = json_row(run)
        row["kind"] = landings.web_kind(cast("str | None", row.get("name")))
    return {**{key: raw(data.get(key)) for key in ("last", "running", "heads", "queue", "browser_progress", "n_read")},
            "source_counts": source_counts}


def build_landings(now: float, land: Obj | None, merged_prs: landings.ProjectHistory, options: Iterable[ProjectOption]) -> Row:
    """What each running batch tests, recent landings, PR titles and land groups."""
    del now
    with LOCK:
        bd = S["web"]
    app, web = T("{app}"), T("{web}")
    native: Row = {app: _app_landings(land), web: None}
    if bd and (data := record(bd, "landings")):
        native[web] = _web_landings(data, merged_prs.get(web, {}), bd.get("source_counts"))
    out: Row = {}
    for option in options:
        line = option["id"]
        source = merged_prs.get(line)
        out[line] = native.get(line) if source is None or option["landing"] != "pulls" else {
            "last": [{"pr": raw(p["number"]), "sha": raw(p.get("sha")), "title": raw(p["title"]), "at": raw(p["mergedAt"]),
                      "requested_at": raw(p["createdAt"]), "repo": raw(p["repo"])} for p in objs(source.get("rows"))],
            "err": source["err"]}
    return out


def build_merge_history(now: float, merged_prs: landings.ProjectHistory, options: Iterable[ProjectOption],
                        app_repo: str | None = None) -> list[Row]:
    asked = {"ledger": {r["pr"]: ts(r["requestedAt"]) for r in LEDGER_OBJ.rows if r.get("outcome") == "landed" and r.get("requestedAt")},
             "jobs": record(S["web"] or {}, "landings", "calls")}
    kinds = {o["id"]: o["landing"] for o in options}
    return landing_history.merge_rows(now, flow.history_start(now), merged_prs, T("{app}"), app_repo,
                      list(LEDGER_OBJ.landed.values()), S.get("titles", {}), kinds, asked)


def _flow_tokens(tokens: list[Row], health: Health | None) -> None:
    for token in tokens:
        if health and token.get("job") and not token.get("pr") and token["station"] == "returned" and (at := num(token.get("at"))):
            if report := health.job(f"land-job:{token['job']}", since=at - 60, until=at):
                token["health"] = report
        token["note"] = shape.clean(token.get("note") or "")
        if tip := token.get("tip"):
            token["tip"] = shape.clean_host(cast(str, tip))
    S["want_titles"] = sorted(set(S.get("want_titles", [])) | {cast(int, t["pr"]) for t in tokens if t.get("pr")}, reverse=True)


def _flow_episodes(now: float, bd: Obj | None, back: list[Row], reverts: Mapping[object, object]) -> list[Row]:
    cached = S["episodes"]
    episodes = flow.app_episodes(S["kit"], reverts, LEDGER_OBJ.rows, OUTBOX_OBJ.rows, now, ts, [*back], parents=app_parents())
    if bd:
        episodes += flow.web_episodes(S.get("web_reds_raw", []), bd, now)
    cached.update({text(e["key"]): e for e in episodes if not e["open"]})
    built = {text(e["key"]): e for e in episodes}
    built.update((key, episode) for key, episode in cached.items() if key not in built)
    by_age = sorted(built.values(), key=lambda e: -(num(e.get("red_at")) or 0))
    visible = [e for line in (T("{app}"), T("{web}")) for e in [x for x in by_age if x["line"] == line][:10]]
    for e in visible:
        flow.no_fix_on_top(e)
        for step in json_rows(e["steps"]):
            step["note"] = shape.clean(step.get("note") or "")
    if len(cached) > 60:
        for key in sorted(cached, key=lambda k: num(cached[k].get("red_at")) or 0)[:-60]:
            del cached[key]
    return visible


def _flow_numbers(now: float, bd: Obj | None, merged_prs: landings.ProjectHistory, options: Iterable[ProjectOption]) -> Row:
    verdicts = [(stamp(k["red_at"]), text(k["verdict"])) for k in S["kit"].values() if k.get("verdict") and k.get("red_at")]
    landed = [r for r in LEDGER_OBJ.rows if r.get("outcome") == "landed"]
    rows = [(ts(r.get("requestedAt")), stamp(r["mergedAt"]), r.get("mode")) for r in landed if r.get("mergedAt")]
    since = flow.day_start(now)
    reverts = sum(1 for r in landed if r.get("kind") == "revert" and (ts(r.get("mergedAt")) or 0) >= since)
    native = flow.numbers(now, rows, verdicts, reverts, bd)
    nums: Row = {"since": native["since"]}
    for option in options:
        line = option["id"]
        if option["landing"] not in ("ledger", "jobs"):
            source = merged_prs.get(line, {})
            nums[line] = dict(flow.pr_numbers(now, objs(source["rows"])), at=source["at"]) if source.get("at") else None
        else:
            nums[line] = native[line]
            if part := json_row(nums[line]):
                try:
                    part["green"] = green_for(line, now, bd)
                except Exception as e:
                    log("green", line, e)
    return nums


def _flow_calls(now_calls: Row, err: str | None, health: Health | None) -> Row:
    answers: list[Json] = []
    for answer in json_rows(now_calls.get("answers")):
        row = dict(answer, detail=shape.clean(answer.get("detail") or ""))
        if health and row.get("pr") and (ran := num(row.get("ran_s"))) is not None:
            at = must(row["at"])
            if report := health.job(f"pr:{row['pr']}", since=at - ran, until=at + 10):
                row["health"] = report
        answers.append(row)
    return dict(now_calls, err=err, answers=answers)


def build_flow(now: float, land: Obj | None, merged_prs: landings.ProjectHistory,
               options: Iterable[ProjectOption], health: Health | None = None) -> Row:
    """The process view: land now calls, PR tokens, batch windows with failures, episodes, numbers."""
    with LOCK:
        calls, err, bd = S["calls"] or {"gating": [], "answers": []}, S["calls_err"], S["web"]
    titles = S.get("titles", {})
    title_map = cast("Mapping[object, object]", titles)
    runs, landed, windows = app_runs()
    tokens = flow.app_tokens(calls, land, landed, windows, runs, S["kit"], title_map, now,
                             returns=[*flow.ledger_returns(LEDGER_OBJ.rows[-200:], now, ts)])
    web, br = T("{web}"), S.get("built_reds", {})
    data = record(bd or {}, "landings") or None
    tokens += flow.web_tokens(data, now, record(br, "not_code").get(web), record(br, "unconfirmed").get(web))
    _flow_tokens(tokens, health)
    batches = flow.app_batches(runs, windows, S["kit"], title_map, (bd or {}).get(T("{app}_owners")), now, ts)
    reverts: dict[object, object] = {sha: c["pr"] for sha, c in S["revert_prs"].items()}
    meta = cast("Mapping[object, object]", S.get("prmeta", {}))
    back = flow.reverted_back(OUTBOX_OBJ.rows, LEDGER_OBJ.rows, meta, now, ts)
    for row in back:
        row["title"] = titles.get(cast(int, row["pr"]))
    episodes = _flow_episodes(now, bd, back, reverts)
    nums = _flow_numbers(now, bd, merged_prs, options)
    out_calls = _flow_calls(calls, err, health)
    history = landings.batch_history(
        {web: data}, {"back": back, "episodes": episodes}, merged_prs, br, options,
        runs_by_project={line: row.get("runs_all") or [] for line, row in S["gh"].copy().items()},
        app_landings=landed, cutoff=flow.history_start(now), app_titles=titles,
        app_parents=app_parents() or {}, kits=S["kit"].copy(), parse=ts,
    )
    return {"calls": out_calls, "tokens": [*tokens], "batches": [*batches], "episodes": [*episodes], "numbers": nums,
            "back": [*back], "batch_history": [*history]}


_DISK_DIRECTIONS = ("read", "write")
_DISK_STATES = ("insufficient_data", "idle", "ok", "busy", "waiting")


def mac_disk_latency(host: str | None, queue: Obj | None, now: float) -> Row | None:
    """Summarize the readings for a single line in both views."""
    if not (value := json_row(record(queue or {}, "disk_latency").get(host or ""))):
        return None
    at, devices = num(value["at"]), record(value, "devices")
    if value["stale"] or at is None or not -5 <= now - at <= 2 * must(value["period_s"]):
        stale = {name: dict(json_row(device), busy_pct=None, **{
            kind: dict(json_row(obj(device)[kind]), mean_ms=None, ops=None, state=_DISK_STATES[0])
            for kind in _DISK_DIRECTIONS}) for name, device in devices.items()}
        return dict(value, stale=True, devices=raw(stale), swapin_mib_s=None,
                    read_ms=None, write_ms=None, status="insufficient data", swap_in_mib_s=None)
    states, means = set[str](), Row()
    for direction in _DISK_DIRECTIONS:
        rows = [record(obj(device), direction) for device in devices.values()]
        states.update(text(r["state"]) for r in rows)
        means[direction + "_ms"] = max((must(r["mean_ms"]) for r in rows if r["state"] in _DISK_STATES[2:]
                                        and r["mean_ms"] is not None), default=None)
    state = next((s for s in reversed(_DISK_STATES) if s in states), _DISK_STATES[0])
    return dict(value, **means, status=state.replace("_", " "), swap_in_mib_s=value["swapin_mib_s"])


def host_disk_metrics(host: str | None, latency: object, local_disk: Obj | None) -> Row:
    local = host == DISK_HOST
    if not local and host not in MAC_HOSTS:
        return {}
    disk = (local_disk or {}) if local else record(obj(latency), "devices", "internal")
    metrics: Row = {"agents_stalled_pct": raw(disk.get("stall_pct"))} if local else {}
    pct = disk.get("busy_pct")
    value = num(pct) if type(pct) in (int, float) else None
    if value is None or not 0 <= value <= 100:
        value, state = None, None
    else:
        state = "ok" if value < 50 else "busy" if value <= 85 else "high"
    return dict(metrics, disk_busy={"pct": value, "state": state})


def _name_gate(land: Row, gate: Row, jobs: list[Row]) -> Row:
    match = max((j for j in jobs if j["state"] == "running" and j["line"] == T("{app}") and j["label"] == "land gate"),
                key=lambda j: must(j["ran_s"]), default=None)
    if match is not None:
        match.update(label=f"PR #{gate['pr']} {gate['profile']} gate", usual_s=gate["usual_s"], usual_src=gate["usual_src"])
        return dict(land, in_gate=dict(gate, matched=True))
    return dict(land, in_gate=dict(gate))


def _belts(now: float, projects: shape.Projects, merged_prs: landings.ProjectHistory) -> Row:
    belts = FLOW.counts(now)
    window = FLOW.window
    verdicts = sum(1 for line, _, _ in config.batches(projects)
                   for run in (S["gh"].get(line) or {}).get("runs") or []
                   if run["status"] == "completed" and run.get("conclusion") != "cancelled" and now - stamp(run["updatedAt"]) < window)
    merges = sum(1 for at in LEDGER_OBJ.merged.values() if now - at < window)
    merges += sum(1 for line, source in merged_prs.items() if line not in (T("{app}"), T("{web}"))
                  for row in objs(source.get("rows")) if 0 <= now - must(row["mergedAt"]) < window)
    for name, done in (("verdict", verdicts), ("merge", merges)):
        if done:
            belts.setdefault(name, {"done": 0, "arrived": 0})["done"] += done
    return cast(Row, belts)


def _host_numbers(host: Row, hid: str, state: Row, queue: Obj, mach: Row | None, agent_only: bool) -> None:
    if mach:
        host.update(mem_pct=round(must(mach["mem"])), src="host")
        if agent_only and (cpu := num(mach.get("cpu"))) is not None:
            host["cpu_pct"] = round(cpu)
    elif record(queue, "hosts", hid).get("cores"):
        host.update(mem_pct=state.get("mem_pct"), src="queue")
    elif hid == config.RENTED_HOST:
        host["src"] = "rented"
    if state["cpu_pct"] is not None:
        sample = record(queue, "samples", hid, "sample")
        host.update(cores=raw(sample["cores"]), cpu_busy=raw(sample["cpu_now"]))


def _factory_hosts(now: float, q: Obj | None, jobs: list[Row], rules: shape.Rules, mach: dict[str, Row],
                   push: dict[str, Row], disk: Row | None, health: Mapping[str | None, Row] | None) -> list[Json]:
    hosts: list[Json] = []
    queue = q or {}
    closed = shape.closed_rows(record(queue, "closed"), obj(read_json(CIQ_CLOSED)))
    whole = record(queue, "whole_session").get("host")
    running = [j.get("host") for j in jobs if j["state"] == "running"]
    for hid, name, mid in HOSTS:
        count = running.count(hid)
        agent_only = hid == config.HOME_HOST and hid not in rules
        state = shape.host_state(hid, None if agent_only else q, push.get(mid or ""), None, now)
        row: Row = {"id": hid, "name": name, "jobs": count, "cpu_pct": state["cpu_pct"], "mem_pct": None, "src": None}
        _host_numbers(row, hid, state, queue, mach.get(mid) if mid else None, agent_only)
        row.update(shape.host_flags(hid, count, num(state["cpu_pct"]), closed, now))
        if mid:
            row.update(online=state["online"], warn=state["warn"], state_why=state["why"])
        if hid == DISK_HOST and disk:
            row["disk"] = dict(disk)
        if hid in MAC_HOSTS:
            row["disk_latency"] = mac_disk_latency(hid, q, now)
        row.update(host_disk_metrics(hid, row.get("disk_latency"), disk))
        if health is not None:
            report = health.get(hid, {"count": 0, "recent": []})
            row["attempt_health"] = dict(report, alert=must(report["count"]) > ATTEMPT_THRESHOLD)
        if q:
            row["whole_host"] = whole == hid
        hosts.append(row)
    return hosts


def _merge_summary(now: float) -> Row | None:
    merged = LEDGER_OBJ.merged
    if not merged:
        return None
    pr, at = max(merged.items(), key=lambda item: item[1])
    return {"last_24h": sum(1 for t in merged.values() if now - t < 86400),
            "last_1h": sum(1 for t in merged.values() if now - t < 3600),
            "last_pr": raw(pr), "last_at": hhmm(at), "last_ago_s": int(now - at)}


def _merge_totals(ledger: Row | None, now: float, web_data: Obj | None, options: Iterable[ProjectOption], numbers: Obj, landings: Obj) -> Row:
    totals: Row = {}
    native = {"ledger": ledger, "jobs": web_remote.merge_summary(web_data, now, hhmm)}
    for option in options:
        line, adapter = option["id"], option["landing"]
        counts = record(numbers, line)
        if adapter == "pulls" and counts:
            last = next(iter(objs(record(landings, line)["last"])), cast(Obj, {}))
            totals[line] = {"last_1h": raw(counts["landed_1h"]), "last_24h": raw(counts["landed_24h"]),
                            "last_pr": raw(last.get("pr")), "last_sha": raw(last.get("sha")), "last_at": hhmm(num(last.get("at")))}
        else:
            totals[line] = native.get(adapter)
    return totals


def _project_verdict(option: ProjectOption, landings: Obj, now: float) -> Row:
    verdict = verdicts_for(option["id"], now)
    return web_land_verdict(verdict, landings, now) if option["landing"] == "jobs" else verdict


def build() -> Row:
    now = time.time()
    with LOCK:
        state, projects = S.copy(), config.PROJECTS
        at = state["release_at"]
        releases = {line: row for line, row in state["release"].items()
                    if line in projects and line in at and (key := release_key(projects[line]))[2] and at[line][0] == key}
        options = project_options(projects)
        merged_prs = {line: history for line, project in projects.items()
                      if (history := landing_history.combine(config.pr_sources(project), state["merged_prs"])) is not None}
    app_cache: GHStatus = S["gh"].get(T("{app}"), {})
    step = {(T("{app}"), "batch"): (app_cache.get("shard_s"), T("{App} batch test shard, last green batch (GitHub)"))}
    q = shape.add_home_refusals(state["queue"], state.get("home_refusals"), now)
    rules = host_rules()
    health, land, q_at = state.get("attempt_health"), state["land"], state["queue_at"]
    jobs = shape.jobs_from_status(q or {}, state["cmd_usual"], step, rules, projects, task_line, health.routed if health else None)
    mark_running(jobs, now, state.get("host_reports", {}))
    host_health, attempt_summary = attempts.summarize(health, now, shape.host_id) if health else (None, None)
    if health:
        for job in jobs:
            if report := health.job(text(job["k"])):
                job["health"] = report
    if land and (gate := json_row(land.get("in_gate"))):
        land = _name_gate(land, gate, jobs)
    if q_at and q_at != S.get("flow_q_at"):
        S["flow_q_at"] = q_at
        FLOW.update(now, jobs, _landing_prs(land) if land else None)
    belts = _belts(now, projects, merged_prs)
    fresh = (mach_at := state["machines_at"]) and now - mach_at < 30
    hosts = _factory_hosts(now, q, jobs, rules, state["machines"] if fresh else {},
                           state.get("push", {}) if fresh else {}, state.get("disk"), host_health)
    ledger = _merge_summary(now)
    obj_reds = S["built_reds"] = build_reds(now, land)
    obj_land = build_landings(now, land, merged_prs, options)
    obj_flow = build_flow(now, land, merged_prs, options, health)
    merges = _merge_totals(ledger, now, state["web"], options, record(obj_flow, "numbers"), obj_land)
    agent_runs = inplace.latest()
    snapshot: Row = {
        "built_at": now, "date": config.local_time(now).date().isoformat(),
        "queue": {"at": q_at, "at_hms": hhmm(q_at, True), "err": state["queue_err"], "ok": q is not None, "bad_rows": raw((q or {}).get("bad_rows", 0))},
        "stations": raw(shape.STATIONS),
        "jobs": raw(jobs), "river": RIVER.update(now, jobs if q is not None else None, agent_runs, health, q_at),
        "belts": belts, "flow_window_s": FLOW.window_s(now),
        "landing": {T("{app}"): land, T("{app}_err"): state["land_err"], T("{web}"): None},
        "projects": raw(options), "run_urls": raw(config.run_urls(projects)), "merges": merges,
        "verdicts": {o["id"]: _project_verdict(o, obj_land, now) for o in options if o["batch"]},
        "tiers": raw(shape.TIERS), "hosts": hosts, "release": raw(releases), "verified": raw(S["verified"]),
        "reds": obj_reds, "landings": obj_land, "flow": obj_flow,
        "merge_history": [*build_merge_history(now, merged_prs, options, cast("str | None", record(projects, T("{app}")).get("github")))],
        "merge_history_since": flow.history_start(now), "page_v": PAGE_V, "agent_runs": agent_runs,
    }
    if attempt_summary is not None:
        snapshot["attempt_health"] = attempt_summary
    if q and (merge_batch := q.get("merge_batch")):
        snapshot["merge_batch"] = raw(merge_batch)
    return dict(snapshot, prs=raw(pr_view.rows(snapshot, now)))


def replay_loop() -> None:
    """Test mode: serve recorded answers. Ages stay as recorded; the clock fields move to now."""
    snaps = [json_row(loads(Path(path).read_bytes())) for path in REPLAY]
    while True:
        with LOCK:
            i = S.setdefault("replay_i", 0) % len(snaps)
        obj: Row = {"projects": raw(project_options()), "run_urls": raw(config.run_urls(config.PROJECTS)),
                    "tiers": raw(shape.TIERS), **snaps[i]}
        for key in ("open_prs", "open_not_ready"):
            obj.pop(key, None)
        now = time.time()
        shift = now - must(obj["built_at"])
        obj.update(built_at=now, page_v=PAGE_V)
        if (since := obj.get("merge_history_since")) is not None:
            obj["merge_history_since"] = must(since) + shift
        for part in ("reds", "flow", "merge_history", "river"):
            if value := obj.get(part):
                obj[part] = shape.shift_times(value, shift)
        queue = record(obj, "queue")
        at = queue.get("at")
        shifted = must(at) + shift if at else None
        obj["queue"] = dict(json_row(queue), at=shifted, at_hms=hhmm(shifted, True) if at else None)
        publish_snapshot(obj)
        time.sleep(0.5)


def _paused_job(job: Row) -> Row:
    host = job.get("host")
    return {"id": job["k"], "label": job["label"], "host": config.HOST_NAMES.get(cast(str, host), host),
            "ran_s": job["ran_s"]}


def publish_snapshot(obj: Row) -> None:
    obj["hosts"] = raw(shape.order_display_hosts(objs(obj.get("hosts")), host_rules(), config.HOME_HOST,
                                                host_order=config.HOST_ORDER))
    body = json.dumps(obj, separators=(",", ":")).encode()
    paused_jobs = [_paused_job(job) for job in json_rows(obj["jobs"]) if job["state"] == "running" and job.get("paused")]
    paused_jobs.sort(key=lambda row: (-must(row["ran_s"]), text(row["id"])))
    with LOCK:
        S.update(built=body, paused_jobs=paused_jobs, overflow=shape.overflow_row(obj, time.time()))


def publish() -> None:
    publish_snapshot(build())


def build_loop() -> None:
    while True:
        err: Row | None = None
        try:
            publish()
        except Exception as e:
            log("build:", repr(e))
            err = {"at": time.time(), "err": repr(e)[:300]}
        with LOCK:
            S["build_err"] = err
        time.sleep(QUEUE_EVERY)


def served() -> bytes:
    """The last snapshot plus served_at and build_err, so the page ages a body the build loop could not replace (F1)."""
    with LOCK:
        body, err = S["built"], S.get("build_err")
    extra = json.dumps({"served_at": time.time(), **({"build_err": err} if err else {}), "fleet": fleet_state()},
                       separators=(",", ":")).encode()
    return extra if body.strip() == b"{}" else body[:-1] + b"," + extra[1:]


def page_json(value: object) -> str:
    return json.dumps(value, separators=(",", ":")).replace("<", r"\u003c")


def project_options(projects: shape.Projects | None = None) -> list[ProjectOption]:
    projects = config.PROJECTS if projects is None else projects
    colors, adapters = config.project_palette(projects), {T("{app}"): "ledger", T("{web}"): "jobs"}
    options: list[ProjectOption] = []
    for line, project in projects.items():
        settings = record(project, "release")
        branch = cast(str, project["branch"])
        kind = cast(str, project.get("type", "batch"))
        workflow = project.get("batch") or project.get("engine_batch")
        batch = kind == "batch" and (bool(project.get("github") and workflow) or (line == T("{web}") and WEB_LAND is not None))
        options.append({"id": line, "name": config.project_name(line, project), "color": colors[line], "branch": branch,
                        "type": kind, "landing": adapters.get(line, "pulls"), "pr_branches": [branch], "batch": batch,
                        "release": bool(settings.get("live")), "ci_runs_release": settings.get("ci_runs_release") is True})
    return options


def _page() -> str:
    html = (Path(HERE) / "page.html").read_text(encoding="utf-8")
    for placeholder, value in (
        ("/*@NAMES*/null", cast(object, site_names.with_cases())),
        ("/*@CLOSURE_SOURCE*/null", config.CLOSURE_SOURCE),
        ("/*@HOME_HOST*/null", config.HOME_HOST),
        ("/*@HOST_ICONS*/{}", config.HOST_ICONS),
        ('/*@CLOCK*/{"zone":"UTC","label":"UTC"}', config.CLOCK),
    ):
        html = html.replace(placeholder, page_json(value), 1)
    return html


_page_template = _page()
PAGE_V = hashlib.sha1(_page_template.encode()).hexdigest()[:12]
PAGE = _page_template.replace("/*@PV*/''", json.dumps(PAGE_V), 1)
EMBED = (Path(HERE) / "machines-head.html").read_bytes().removesuffix(b"\n")
EMBED_JS = (Path(HERE) / "machines-body.html").read_bytes().removesuffix(b"\n").replace(
    b"/*@CLOCK*/null", page_json(config.CLOCK).encode(), 1)
MACHINES_PAGE = (Path(HERE).parent / "machines/index.html").read_bytes()
MACHINES_EMBED = (MACHINES_PAGE.replace(b'fetch("/api"', b'fetch("/machines/api"')
                  .replace(b"</head>", EMBED + b"</head>", 1)
                  .replace(b"</body>", EMBED_JS + b"</body>", 1))
GATE_PAGE = (Path(HERE) / "gate.html").read_bytes()
UI_CSS = (Path(HERE) / "ui.css").read_bytes()
CHART_KIT = (Path(HERE) / "chart-kit.js").read_bytes()
GATE_V = hashlib.sha1(GATE_PAGE + UI_CSS + CHART_KIT).hexdigest()[:12]
GATE_CACHE_TTL_S = 15.0
GATE_REFRESH_S = 30.0
GATE_MAX_STALE_S = 60.0
GATE_ACTIVE_WINDOW_S = 600.0
GATE_EVENT_INTERVAL_S = 15.0
GATE_LIVE_POLL_S = 1.0
GATE_CLOCK: Callable[[], float] = time.monotonic


class _GateFlight:
    __slots__ = ("done", "result", "error")

    def __init__(self) -> None:
        self.done = threading.Event()
        self.result: Row | None = None
        self.error: BaseException | None = None


class _GateLiveState:
    __slots__ = ("stamp", "last_gate", "dirty", "running", "gen")

    def __init__(self) -> None:
        self.stamp: str | None = None
        self.last_gate = 0.0
        self.dirty = False
        self.running: str | None = None
        self.gen: int | None = None


_GATE_CACHE_LOCK = threading.Lock()
_GATE_COMPUTE_LOCK = threading.Lock()
_GATE_WAKE = threading.Event()
_GATE_CACHE: dict[tuple[int, str | None], tuple[float, str, Row]] = {}
_GATE_LAST_SEEN: dict[tuple[int, str | None], float] = {}
_GATE_INFLIGHT: dict[tuple[int, str | None], _GateFlight] = {}
_GATE_BG_INFLIGHT: set[tuple[int, str | None]] = set()
_GATE_GEN = 0
_GATE_LOOP_RUNNING = False


def gate_sources() -> gate_stats.GateSources:
    names = {line: config.project_name(line, proj) for line, proj in config.PROJECTS.items()}
    colors = config.project_palette(config.PROJECTS)
    if config.SAMPLE or REPLAY:
        return gate_stats.GateSources(
            app_id=T("{app}"), web_id=T("{web}"), agent_id=T("{agent}"), heavy_id="heavy",
            gate_root=config.GATE_ROOT, project_names=names, project_colors=colors,
            journal_reader=lambda _since: "",
        )
    return gate_stats.GateSources(
        app_id=T("{app}"), web_id=T("{web}"), agent_id=T("{agent}"), heavy_id="heavy",
        app_ledger=(config.LANDING_PROOFS / "landing-ledger.jsonl") if config.LANDING_PROOFS else None,
        web_ledger=(config.WEB_LAND / "land-invocations.jsonl") if config.WEB_LAND else None,
        jobs_log=Path(HEAVY_LOG),
        gate_root=config.GATE_ROOT,
        gate_repo=config.GATE_REPO_SLUG,
        flake_ledger=config.FLAKE_LEDGER,
        project_names=names,
        project_colors=colors,
    )


def gate_running() -> tuple[list[Row], str]:
    if config.SAMPLE or REPLAY:
        return [], "sample"
    with LOCK:
        queue = S.get("queue")
    aliases = {
        f"gate_{T('{app}')}": T("{app}"),
        f"gate_{T('{web}')}": T("{web}"),
        f"gate_{T('{agent}')}": T("{agent}"),
        config.GATE_REPO: "heavy",
    }
    return live_gate.running_checks(queue, config.HEAVY, config.GATE_ROOT, aliases=aliases)


def _active_gate_keys(mono: float) -> list[tuple[int, str | None]]:
    """Keep (7, None) warm always plus any (days, project) opened within GATE_ACTIVE_WINDOW_S."""
    default_key: tuple[int, str | None] = (7, None)
    with _GATE_CACHE_LOCK:
        stale = [k for k, seen in _GATE_LAST_SEEN.items() if k != default_key and mono - seen > GATE_ACTIVE_WINDOW_S]
        for k in stale:
            _GATE_LAST_SEEN.pop(k, None)
            _GATE_CACHE.pop(k, None)
        extras = [k for k in _GATE_LAST_SEEN if k != default_key]
    return [default_key, *extras]


def _compute_gate_key(days: int, project: str | None, *, mono: float | None = None) -> Row:
    """Compute and store one Gate window under _GATE_COMPUTE_LOCK (strictly one compute at a time)."""
    global _GATE_GEN
    key = (days, project)
    with _GATE_COMPUTE_LOCK:
        sources = gate_sources()
        stamp = gate_stats.source_stamp(sources)
        running, run_src = gate_running()
        started = GATE_CLOCK() if mono is None else mono
        computed = gate_stats.summary(
            sources, now=time.time(), days=days, project=project,
            running=running, running_source=run_src,
        )
        with _GATE_CACHE_LOCK:
            if len(_GATE_CACHE) > 24:
                keep = {(7, None), *(_GATE_LAST_SEEN.keys())}
                for old in [k for k in _GATE_CACHE if k not in keep]:
                    _GATE_CACHE.pop(old, None)
            _GATE_CACHE[key] = (started, stamp, computed)
            _GATE_GEN += 1
        return computed


def _trigger_gate_refresh(key: tuple[int, str | None]) -> None:
    """Ask gate_loop to refresh a stale window in the background (or run one daemon refresh if loop is off)."""
    if _GATE_LOOP_RUNNING:
        _GATE_WAKE.set()
        return
    with _GATE_CACHE_LOCK:
        if key in _GATE_BG_INFLIGHT:
            return
        _GATE_BG_INFLIGHT.add(key)

    def _run() -> None:
        try:
            _compute_gate_key(key[0], key[1])
        except Exception as e:
            log("gate refresh:", repr(e))
        finally:
            with _GATE_CACHE_LOCK:
                _GATE_BG_INFLIGHT.discard(key)

    threading.Thread(target=_run, daemon=True, name="gate_bg").start()


def gate_refresh_step(*, mono: float | None = None) -> int:
    """Refresh any active Gate window that is missing or past GATE_REFRESH_S (one compute at a time)."""
    now_mono = GATE_CLOCK() if mono is None else mono
    keys = _active_gate_keys(now_mono)
    sources = gate_sources()
    cur_stamp = gate_stats.source_stamp(sources)
    refreshed = 0
    for key in keys:
        with _GATE_CACHE_LOCK:
            hit = _GATE_CACHE.get(key)
        if hit is not None:
            cached_mono, cached_stamp, _ = hit
            age = now_mono - cached_mono
            if age < GATE_REFRESH_S:
                continue
            if cached_stamp == cur_stamp and age < GATE_MAX_STALE_S:
                continue
        _compute_gate_key(key[0], key[1], mono=now_mono)
        refreshed += 1
    return refreshed


def gate_loop() -> None:
    """Warm 7d and incremental caches at startup, then refresh active Gate windows in the background."""
    global _GATE_LOOP_RUNNING
    _GATE_LOOP_RUNNING = True
    try:
        _compute_gate_key(7, None)
        with _GATE_COMPUTE_LOCK:
            gate_stats.warm_incremental(gate_sources(), days=30)
    except Exception as e:
        log("gate warm:", repr(e))
    while True:
        try:
            gate_refresh_step()
        except Exception as e:
            log("gate loop:", repr(e))
        _GATE_WAKE.wait(timeout=5.0)
        _GATE_WAKE.clear()


def gate_answer(query: str) -> bytes:
    """Answer immediately with the last computed Gate result (triggering background refresh when stale)."""
    days, project = gate_stats.parse_query(query)
    running, run_src = gate_running()
    mono = GATE_CLOCK()
    cache_key = (days, project)
    flight: _GateFlight | None = None
    owner = False
    cached: Row | None = None
    stale = False
    with _GATE_CACHE_LOCK:
        _GATE_LAST_SEEN[cache_key] = mono
        hit = _GATE_CACHE.get(cache_key)
        if hit is not None:
            cached_mono, _, cached = hit
            stale = (mono - cached_mono) >= GATE_REFRESH_S
        else:
            flight = _GATE_INFLIGHT.get(cache_key)
            if flight is None:
                flight = _GateFlight()
                _GATE_INFLIGHT[cache_key] = flight
                owner = True
    if stale:
        _trigger_gate_refresh(cache_key)
    if cached is None:
        if owner:
            assert flight is not None
            try:
                computed = _compute_gate_key(days, project, mono=mono)
            except BaseException as exc:
                with _GATE_CACHE_LOCK:
                    flight.error = exc
                    _GATE_INFLIGHT.pop(cache_key, None)
                    flight.done.set()
                raise
            with _GATE_CACHE_LOCK:
                flight.result = computed
                _GATE_INFLIGHT.pop(cache_key, None)
                flight.done.set()
            cached = computed
        else:
            assert flight is not None
            flight.done.wait()
            if flight.error is not None:
                raise flight.error
            cached = flight.result
    assert cached is not None
    selected = text(cached.get("project")) or None
    filtered = [r for r in running if selected is None or text(r.get("project")) == selected]
    body = dict(cached, running=filtered, running_source=run_src)
    return json.dumps(body, separators=(",", ":")).encode()


def _gate_live_step(
    sources: gate_stats.GateSources, state: _GateLiveState, now_mono: float, interval_s: float = GATE_EVENT_INTERVAL_S,
) -> tuple[bool, str | None]:
    """Return (send_gate_event, running_payload_or_none) capped to at most one gate event per interval_s."""
    if _GATE_LOOP_RUNNING:
        with _GATE_CACHE_LOCK:
            cur_gen = _GATE_GEN
        if state.gen is None:
            state.gen = cur_gen
            state.last_gate = now_mono
            state.dirty = False
        elif cur_gen != state.gen:
            state.gen = cur_gen
            state.dirty = True
    else:
        cur_stamp = gate_stats.source_stamp(sources)
        if state.stamp is None:
            state.stamp = cur_stamp
            state.last_gate = now_mono
            state.dirty = False
        elif cur_stamp != state.stamp:
            state.stamp = cur_stamp
            state.dirty = True
    send_gate = False
    if state.dirty and (now_mono - state.last_gate) >= interval_s:
        send_gate = True
        state.last_gate = now_mono
        state.dirty = False
    rows, src = gate_running()
    payload = json.dumps({"running": rows, "source": src}, separators=(",", ":"))
    send_running = payload if payload != state.running else None
    if send_running is not None:
        state.running = payload
    return send_gate, send_running


def machines_state(api: Obj, now: float | None = None) -> Row:
    """Use the same host state and queue sample as Factory, with the live Machines agent flag."""
    now = time.time() if now is None else now
    with LOCK:
        queue, disk_now = S["queue"], S.get("disk")
        paused_jobs, overflow = S.get("paused_jobs", []), S.get("overflow")
    ids = {mid: hid for hid, _, mid in HOSTS if mid}
    rules, caps = host_rules(), read_json(config.CIQ / "capabilities.json")
    states = {hid: shape.machine_state(host, hid, queue, rules, caps, {}, now)
              for host in objs(api.get("hosts")) if (hid := ids.get(text(host.get("id"))))}
    merged = shape.machines_merge(api, states, ids)
    for host in json_rows(merged["hosts"]):
        hid = ids.get(text(host.get("id")))
        if hid in MAC_HOSTS:
            host["disk_latency"] = mac_disk_latency(hid, queue, now)
        host.update(host_disk_metrics(hid, obj(host.get("disk_latency")), disk_now))
    return dict(merged, paused_jobs=raw(paused_jobs), overflow=overflow,
                hosts=raw(shape.order_display_hosts(objs(merged["hosts"]), rules, config.HOME_HOST, ids, config.HOST_ORDER)))


def _quiet_log(self: BaseHTTPRequestHandler, *a: object) -> None:
    del self, a


class H(BaseHTTPRequestHandler):
    server_version: str = "ci-factory/1"
    log_message: Callable[..., None] = _quiet_log

    def send(self, code: int, body: bytes, ctype: str = "text/html; charset=utf-8",
             extra: Mapping[str, str] | None = None) -> None:
        body, coding = factory_static.coded(self.command, code, body, ctype, self.headers.get("Accept-Encoding", ""))
        self.send_response(code)
        headers = (("Content-Type", ctype), ("Content-Length", str(len(body))),
                   ("Cache-Control", "no-store"), ("X-Content-Type-Options", "nosniff"))
        for key, value in (*headers, *coding, *(extra or {}).items()):
            self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def proxy(self, path: str) -> tuple[int, bytes, str] | tuple[None, str, None]:
        try:
            with cast(HTTPResponse, urllib.request.urlopen(MACHINES + path, timeout=5)) as response:
                return response.status, response.read(), response.headers.get("Content-Type", "text/html")
        except Exception as e:
            return None, str(type(e).__name__), None

    def _machines_api(self) -> None:
        upstream = self.proxy("/api")
        if upstream[0] is None:
            return self.send(502, b'{"error":"machines page not answering"}', "application/json")
        code, body, ctype = upstream
        if code == 200:
            try:
                body = json.dumps(machines_state(cast(Obj, loads(body))), separators=(",", ":")).encode()
            except Exception as e:
                log("machines merge:", repr(e))
        return self.send(code, body, ctype)

    def _next_replay(self) -> None:
        with LOCK:
            S["replay_i"] = replay_i = S.get("replay_i", 0) + 1
            i = replay_i % len(REPLAY)
        time.sleep(0.7)
        return self.send(200, ("%d\n" % i).encode(), "text/plain")

    def do_GET(self: H) -> None:
        p = self.path.split("?", 1)[0]
        if p in ("/", "/index.html"):
            page = PAGE.replace("<!--@FLEET-->", fleet_line(fleet_state()), 1)
            return self.send(200, page.replace("/*@DATA*/null", served().decode().replace("</", "<\\/")).encode())
        if p == "/factory/api":
            return self.send(200, served(), "application/json")
        if p == "/factory/river":
            return self.send(*river.answer(self.path.partition("?")[2], time.time(), river_history), "application/json")
        if p in ("/machines/api", "/api"):
            if REPLAY:
                return self.send(404, b'{"error":"not part of the sample"}', "application/json")
            return self._machines_api()
        if p == "/replay/next" and REPLAY:
            return self._next_replay()
        if p == "/machines":
            return self.send(301, b"", extra={"Location": "/machines/"})
        if p == "/machines/":
            if REPLAY:
                return self.send(200, SAMPLE_MACHINES)
            return self.send(200, MACHINES_EMBED)
        if p == "/gate":
            return self.send(200, GATE_PAGE)
        if p == "/factory/ui.css":
            return self.send(200, UI_CSS, "text/css; charset=utf-8")
        if p == "/factory/chart-kit.js":
            return self.send(200, CHART_KIT, "text/javascript; charset=utf-8")
        if p == "/factory/gate":
            return self.send(200, gate_answer(self.path.partition("?")[2]), "application/json")
        if p == "/factory/gate/live":
            return self._stream_gate_live()
        return self.send(*factory_static.response(p))

    def _stream_gate_live(self) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        if self.command == "HEAD":
            return
        self.close_connection = True
        sources = gate_sources()
        live_state = _GateLiveState()
        quiet = 0.0
        try:
            self.wfile.write(b"event: version\ndata: " + GATE_V.encode() + b"\n\n")
            while True:
                sent = False
                send_gate, send_running = _gate_live_step(sources, live_state, GATE_CLOCK(), GATE_EVENT_INTERVAL_S)
                if send_gate:
                    self.wfile.write(b"event: gate\ndata: {}\n\n")
                    sent = True
                if send_running is not None:
                    self.wfile.write(b"event: running\ndata: " + send_running.encode() + b"\n\n")
                    sent = True
                quiet = 0.0 if sent else quiet + GATE_LIVE_POLL_S
                if quiet >= 15.0:
                    self.wfile.write(b": alive\n\n")
                    quiet = 0.0
                self.wfile.flush()
                time.sleep(GATE_LIVE_POLL_S)
        except (BrokenPipeError, ConnectionResetError, OSError):
            quiet = -1.0

    do_HEAD: Callable[[H], None] = do_GET


def start(*loops: Callable[[], None]) -> None:
    for f in loops:
        threading.Thread(target=f, daemon=True, name=f.__name__).start()


def heavy_ran() -> bool:
    """True once this home has Heavy state to read: heavy's job log, the jobs.log.1 that a rotation renames it to
    until the next job starts a new one, or the ciq socket."""
    return any(os.path.exists(path) for path in (HEAVY_LOG, HEAVY_LOG + ".1", CIQ_SOCK))


def fleet_state() -> Literal["sample", "live", "new", "empty"]:
    """A missing queue is an error only after Heavy has run."""
    if REPLAY:
        return "sample"
    if heavy_ran():
        return "live"
    installed = str(config.HOME / ".config/compute/routing.json")
    return "new" if config.site_config.system().installed_first(installed) else "empty"


def sample_command() -> str:
    return "python3 %s --sample" % os.path.relpath(os.path.join(HERE, "server.py"))


def fleet_line(state: str) -> str:
    """What the page shows above its tabs' views: the sample's one line, the one line of a new fleet, the empty state
    in place of the views, or nothing for a live fleet."""
    if state == "sample":
        return '<p class="fleet">%s</p>' % SAMPLE_NOTE
    if state == "new":
        return '<p class="fleet">%s Sample fleet: <code>%s</code></p>' % (EMPTY_NOTE, html.escape(sample_command()))
    if state == "empty":
        return EMPTY_PAGE % html.escape(sample_command())
    return ""


READERS = (queue_loop, hosts_loop, disk_loop, attempts_loop, inplace_loop, slow_loop, gate_loop)


def readers_when_heavy_runs() -> None:
    """A home where Heavy never ran has nothing to read: start the readers when its first state appears."""
    while not heavy_ran():
        time.sleep(5)
    log("Heavy state found: reading the queue, hosts and jobs")
    start(*READERS)


class Server(ThreadingHTTPServer):
    def server_bind(self) -> None:
        # HTTPServer waits for reverse DNS before it starts listening.
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(allow_abbrev=False, description="Heavy Factory dashboard: hosts, jobs and PR gates in a browser. "
                                     "For a sample fleet with no setup, add --sample.")
    parser.add_argument("--host", default=config.listen_host(), help="address to bind (default: %(default)s)")
    parser.add_argument("--port", type=int, default=PORT,
                        help="port to listen on (default: %(default)s; the PORT variable changes it)")
    parser.add_argument("--sample", action="store_true",
                        help="serve the recorded sample fleet of examples/demo, and read no live data")
    args = parser.parse_args(argv)
    host, port = cast(str, args.host), cast(int, args.port)
    if REPLAY:
        start(replay_loop)
    else:
        Path(STATE).parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        load_state()
        river.warm_start(RIVER, river_history, time.time(), log)
        start(build_loop, *(READERS if heavy_ran() else (readers_when_heavy_runs,)))
    srv = Server((host, port), H)
    log("listening on http://%s:%d/" % (host, port))
    if REPLAY:
        print("%s Press Ctrl-C to stop." % SAMPLE_NOTE, flush=True)
    elif fleet_state() in ("new", "empty"):
        print(EMPTY_NOTE)
        print("Sample fleet: %s" % sample_command(), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
