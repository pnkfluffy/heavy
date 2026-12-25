#!/usr/bin/env python3
"""CI factory dashboard: one small stdlib server on linux1.

Tabs: Machines (the :3001 page, proxied unchanged), Factory (floor view), Time river.
Every source is read-only. Background threads refresh a cache; HTTP requests only read the cache.
  queue    ciq status socket, every 5 s, 10 s limit, last good answer kept. Without ciq (local_fallback, the
           default), Heavy's own job files instead (live_jobs.py), checked every 0.25 s and read when they change
  stream   GET /factory/stream sends the page object as a server-sent event each time it is rebuilt; the build runs
           as soon as the queue answer changes, at most every QUEUE_EVERY otherwise
  hosts    Machines page /api (127.0.0.1:3001), every 5 s
  disk     linuxbox's disk: /proc/diskstats, the agents' and CI cgroups' io files, every 10 s; heavy's home.jsonl tail
  landing  App land2 queue/active folders every 15 s; landing ledger tail every 30 s
  usual    heavy job log (last 16 MB) every 10 min
  github   gh run list per repo every 60 s (one jobs call per running run), back off on rate limits
  flow     jobs that left / reached each station in the last 10 min (difference of two queue answers)
  land now App `land now` calls (land2/now/<call>/request.json, now/done/*.json) every 15 s
  alerts   the App land service's the CI admin alert outbox (land2/notify-outbox.jsonl, kind cicd) every 30 s
  state    the kit cache, revert PRs, PR titles and finished episodes are kept in state.json (own folder)
  river    GET /factory/river?before=&span= reads finished runs of the last 24 h back from the heavy job log and the
           agent run record (river.history); the river starts with the last hour of them (river.warm_start)

Test mode: CIF_REPLAY=a.json,b.json serves recorded /factory/api answers instead of live data (no reader runs);
GET /replay/next switches to the next one. Use it only on a spare port bound to 127.0.0.1.
--sample serves the recorded sample fleet of examples/demo the same way, on the config templates (CIF_SAMPLE): it
reads no file of this home, no queue socket and no host.
"""
import argparse
import datetime as dt
import errno
import hashlib
import html
import json
import os
import re
import socket
import socketserver
import sqlite3
import statistics as st
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
if __name__ == "__main__" and "--sample" in sys.argv[1:]:
    os.environ["CIF_SAMPLE"] = "1"
import attempts  # noqa: E402
import web_remote  # noqa: E402
import disk  # noqa: E402
import factory_config as config, factory_static  # noqa: E401,E402
from factory_port import listen_port  # noqa: E402
import flow  # noqa: E402
import landings  # noqa: E402
import pauses, prs as pr_view  # noqa: E401,E402
import reds  # noqa: E402
import release  # noqa: E402
import shape  # noqa: E402
import job_identity  # noqa: E402
import landing_history, inplace, river  # noqa: E402,E401
import handback
import gate_stats  # noqa: E402
import live_logs  # noqa: E402
import live_jobs  # noqa: E402
import host_probes  # noqa: E402
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); import site_names; from site_names import T  # noqa: E402,E702  (real names: the site file's names)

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
SAMPLE = os.path.join(os.path.dirname(os.path.dirname(HERE)), "examples", "demo", "dashboard-replay.json")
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
PRS_EVERY, GREEN_EVERY = 60, 300
HOSTS = config.HOSTS
MAC_HOSTS = set(config.site_config.get("hosts.minis")) | {
    host for host, row in config.SHIPPED_ROUTING.get("machines", {}).items() if row.get("platform") == "darwin"
}

LOCK = threading.Lock()
WAKE = threading.Event()             # set when a reader has news: the build loop rebuilds at once
BUILT = threading.Condition()        # notified after each new snapshot: /factory/stream sends it
LOCAL_EVERY = 0.25                   # how often Heavy's job folders are checked when there is no ciq
RIVER_RECENT_EVERY = 10              # how often the river folds in runs that ended in the last few minutes
S = {"queue": None, "queue_at": None, "queue_err": None,
     "web": None, "web_err": None, "web_at": None, "kit": {}, "revert_prs": {}, "gh_calls": [],
     "machines": {}, "machines_at": None,
     "land": None, "land_err": None,
     "cmd_usual": {},
     "gh": {}, "merged_prs": {}, "open_prs": {}, "built": b"{}", "calls": None, "calls_err": None,
     "episodes": {}, "release": {}, "release_at": {}, "verified": {}, T("{app}_first_parent"): {}}
WEB_COUNT = release.LandingCount(WEB_LANDINGS, WEB_RELEASE_RECEIPTS) if WEB_LAND else None


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def ts(s):
    if isinstance(s, (int, float)):
        return float(s)
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() if s else None


def hhmm(t, sec=False):
    return config.local_time(t).strftime("%H:%M:%S" if sec else "%H:%M") if t else None


def median(v):
    v = [x for x in v if x]
    return st.median(v) if v else None


# ---------------- queue ----------------
def ciq_status():
    deadline = time.monotonic() + QUEUE_LIMIT
    s = socket.socket(socket.AF_UNIX)
    try:
        s.settimeout(QUEUE_LIMIT)
        if not os.path.exists(CIQ_SOCK):
            raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), CIQ_SOCK)
        s.connect(CIQ_SOCK)
        s.sendall(b'{"op":"status"}\n')
        buf = b""
        while b"\n" not in buf:
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("no answer in %d s" % QUEUE_LIMIT)
            s.settimeout(left)
            d = s.recv(262144)
            if not d:
                break
            buf += d
        return json.loads(buf.split(b"\n", 1)[0])
    finally:
        s.close()


# rule R094: the copy-in phase of running jobs (shape.copy_until)
CR_RUNNING = os.environ.get("CIF_CR_RUNNING", str(config.HEAVY / "running"))
HEAVY_CACHE = os.environ.get("CIF_HEAVY_CACHE", str(config.HOME / ".cache/heavy"))


def host_reports():
    """{host: (report time, {job: row})} from heavy's latest host reports (read-only)."""
    out = {}
    try:
        names = os.listdir(HEAVY_CACHE)
    except OSError:
        return out
    for n in names:
        m = re.fullmatch(r"probe-(.+)-[0-9a-f]+\.json", n)
        if not m:
            continue
        try:
            with open(os.path.join(HEAVY_CACHE, n)) as f:
                d = json.load(f)
            rows = {r["job"]: r for r in (d.get("p") or {}).get("running") or [] if isinstance(r, dict) and r.get("job")}
        except (OSError, ValueError, TypeError, KeyError):
            continue
        t = d.get("_t")
        if m.group(1) not in out or (t or 0) > (out[m.group(1)][0] or 0):
            out[m.group(1)] = (t, rows)
    return out


STARTED = {}   # job -> command start seen in a host report (a later report can miss it)

# Without ciq nobody probes a host between two jobs: while a page is open, heavy's own status command does
HEAVY_COMMAND = next((str(d / "router" / "heavy.py") for d in Path(__file__).resolve().parents
                      if (d / "router" / "heavy.py").is_file()), None)
PROBES = host_probes.Refresher([sys.executable, "-B", HEAVY_COMMAND or "heavy", "status"], HEAVY_CACHE,
                               [hid for hid, _, _ in config.HOSTS if hid != config.RENTED_HOST],
                               every=float(os.environ.get("CIF_PROBE_EVERY", "20")), log=lambda *a: log(*a))


def probes_loop():
    PROBES.loop(active=lambda: bool(HEAVY_COMMAND) and S.get("queue_source") == "local")


def mark_copying(jobs, now, reports):
    live = {j.get("k") for j in jobs if j.get("state") == "running"}
    for k in [k for k in STARTED if k not in live]:
        del STARTED[k]
    for j in jobs:
        if j.get("state") != "running" or not j.get("k"):
            continue
        try:
            with open(os.path.join(CR_RUNNING, os.path.basename(j["k"]) + ".json")) as f:
                placed = json.load(f).get("placed_at")
        except (OSError, ValueError, AttributeError):
            continue
        t, rows = reports.get(j.get("host") or "", (None, {}))
        row = rows.get(j["k"])
        if row and (row.get("phase") or "run") == "run" and isinstance(row.get("start"), (int, float)):
            STARTED[j["k"]] = row["start"]
        until = shape.copy_until(placed, row, t, now, STARTED.get(j["k"]))
        if until:
            j["copy_until"] = until


def queue_loop():
    identity = job_identity.Reader(config.HEAVY / "queue-state", worker_task,
                                   batch_events=ATTEMPT_PATHS["ciq"], gate_root=config.GATE_ROOT, gate_default_repo=config.GATE_REPO)
    paused = pauses.Tracker(wait_clocks=S.get("wait_clocks"))
    paused.intervals = {(key, pid): (total, since) for key, pid, total, since in S.get("pause_intervals", [])}
    max_age = 2 * float(config.SHIPPED_ROUTING.get("probe_cache_s", 12))
    stamp, local = None, False
    while True:
        t0 = time.time()
        try:
            try:
                raw = ciq_status()
                if local:
                    log("queue: ciq answers again")
                local = False
            except (FileNotFoundError, ConnectionRefusedError):
                if not local:
                    log("queue: no ciq at %s; reading running jobs from Heavy's own files in %s" % (CIQ_SOCK, config.HEAVY))
                local = True
                _, stamp = live_jobs.changed(config.HEAVY, stamp)
                raw = live_jobs.status(config.HEAVY)
                raw.update(host_probes.answer(HEAVY_CACHE, raw["at"]))   # hosts and samples, as ciq would give them
            j = identity.enrich(raw, config.PROJECTS, S["open_prs"].copy())
            if "running" not in j:
                raise ValueError("answer without running[]")
            reports = host_reports() if j["running"] else {}
            # CIQ carries the client PID while the job runs. jobs.log records it on completion.
            paused.mark_queue(j, reports, time.time(), max_age, read_json(CIQ_CLOSED))
            with LOCK:
                S["queue"], S["queue_at"], S["queue_err"] = j, j.get("at") or time.time(), None
                S["queue_source"] = j.get("source") or "ciq"
                S["host_reports"] = reports
                S["pause_intervals"], S["wait_clocks"] = paused.snapshot()
            WAKE.set()
        except Exception as e:  # keep the last good answer
            msg = type(e).__name__ + (": " + str(e)[:80] if str(e) else "")
            with LOCK:
                if S["queue_err"] != msg:
                    log("queue:", msg)
                S["queue_err"] = msg
        if not local:
            time.sleep(max(1, QUEUE_EVERY - (time.time() - t0)))
            continue
        # no ciq: re-read the moment a job file appears, changes or goes, and at least every QUEUE_EVERY for the clocks
        while time.time() - t0 < QUEUE_EVERY:
            time.sleep(LOCAL_EVERY)
            moved, _ = live_jobs.changed(config.HEAVY, stamp)
            if moved:
                break


# ---------------- hosts (Machines page numbers) ----------------
def hosts_loop():
    while True:
        try:
            with urllib.request.urlopen(MACHINES + "/api", timeout=3) as r:
                j = json.load(r)
            m, push = {}, {}
            for h in j.get("hosts", []):
                now = h.get("now") or {}
                push[h.get("id")] = shape.push_of(h)
                if h.get("online") and now.get("ram_total"):
                    m[h["id"]] = {"mem": round(100 * now["ram_used"] / now["ram_total"], 1), "cpu": now.get("cpu")}
            with LOCK:
                S["machines"], S["machines_at"] = m, time.time()
                S["push"] = push
        except Exception as e:  # said once until it changes: without the Machines service this repeats every few seconds
            msg = type(e).__name__
            if S.get("machines_err") != msg:
                log("machines:", msg, "(no Machines service at %s; the Machines tab lists the hosts from Heavy's own probes)" % MACHINES
                    if isinstance(e, urllib.error.URLError) else "")
            S["machines_err"] = msg
        else:
            S["machines_err"] = None
        time.sleep(HOSTS_EVERY)


# ---------------- linuxbox's disk (rule R100) ----------------
DISK = disk.DiskSampler()


def tail_lines(path, nbytes):
    try:
        with open(path, "rb") as f:
            f.seek(0, 2)
            size = f.tell()
            f.seek(max(0, size - nbytes))
            data = f.read()
    except OSError:
        return []
    lines = data.decode("utf-8", "replace").split("\n")
    return lines[1:] if size > nbytes else lines


def attempts_loop():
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


def disk_loop():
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


# ---------------- App landing ledger (tailed) ----------------
class Ledger:
    def __init__(self, path):
        self.path, self.off, self.rest = path, 0, b""
        self.merged, self.first_req, self.gate_done, self.reverts, self.merge_pr = {}, {}, {}, {}, {}
        self.landed = {}   # pr -> (merged ts, pr, merge sha): the batch windows and the merge list
        self.rows = []     # trimmed rows of the last 3 days (episodes, numbers)
        self.totals = []   # (requested ts, profile, total s)

    def add(self, r):
        pr = r.get("pr")
        if r.get("mergeSha") and pr:  # merge commit on feat/app -> PR (names a bisect culprit)
            self.merge_pr[r["mergeSha"][:8]] = pr
        if r.get("kind") == "revert":  # ci-kit revert PRs through the land tool: outcome landed / not-landed
            self.reverts[pr] = {k: r.get(k) for k in ("outcome", "mergedAt", "requestedAt", "gateStartedAt", "why")}
        if r.get("mergedAt"):
            self.merged[pr] = max(self.merged.get(pr, 0), ts(r["mergedAt"]))
            self.landed[pr] = (ts(r["mergedAt"]), pr, r.get("mergeSha"))
        if r.get("requestedAt"):
            self.first_req[pr] = min(self.first_req.get(pr, 9e18), ts(r["requestedAt"]))
        if r.get("gateFinishedAt"):
            self.gate_done[pr] = max(self.gate_done.get(pr, 0), ts(r["gateFinishedAt"]))
        if r.get("requestedAt") or r.get("mergedAt"):
            self.rows.append({k: r.get(k) for k in ("pr", "kind", "mode", "requestedAt", "gateStartedAt", "gateFinishedAt", "mergedAt",
                                                     "outcome", "verdictClass", "mergeSha", "why", "call")})
        tot = (r.get("stageSeconds") or {}).get("total")
        if tot and r.get("requestedAt") and r.get("profile"):
            self.totals.append((ts(r["requestedAt"]), r["profile"], float(tot)))

    def poll(self):
        size = os.path.getsize(self.path)
        if size < self.off:  # rewritten: read again from the start
            self.__init__(self.path)
        if size == self.off:
            return
        with open(self.path, "rb") as f:
            f.seek(self.off)
            while self.off < size:
                line = f.readline(size - self.off)
                self.off += len(line)
                if not line.endswith(b"\n"):
                    self.rest += line
                    break
                line, self.rest = self.rest + line, b""
                if line.strip():
                    try:
                        self.add(json.loads(line))
                    except ValueError:
                        pass
        self.off = size
        self.rows = self.rows[-1500:]
        cut = time.time() - 4 * 86400
        self.totals = [t for t in self.totals if t[0] and t[0] > cut]

    def p50(self, profile, days=3):
        cut = time.time() - days * 86400
        return median([t for (r, p, t) in self.totals if p == profile and r > cut])


LEDGER_OBJ = Ledger(LEDGER)
FLOW, RIVER = shape.Flow(), river.Runs()


def read_req(path):
    try:
        with open(path) as f:
            j = json.load(f)
        return {"pr": j.get("pr"), "asked": ts(j.get("requestedAt")), "profile": j.get("profile"), "group": j.get("group"),
                "held": bool(j.get("held")), "behind": j.get("heldBehind")}
    except Exception:
        return None


def land_scan(now):
    """Open App land requests (read-only): active = in the current run, queue = waiting for a run."""
    active = [r for r in (read_req(os.path.join(LAND2, "active", n)) for n in sorted(os.listdir(os.path.join(LAND2, "active")))
                          if n.endswith(".json")) if r]
    queued = [r for r in (read_req(os.path.join(LAND2, "queue", n)) for n in sorted(os.listdir(os.path.join(LAND2, "queue")))
                          if n.endswith(".json")) if r]
    folders = {}
    for d in os.listdir(LANDING_PROOFS):
        m = re.match(r"land2-pr(\d+)-\w+-(\d{8}T\d{6}Z)$", d)
        if m:
            folders.setdefault(int(m.group(1)), []).append((m.group(2), d))
    act_prs = {r["pr"] for r in active}
    stamps = [max(folders[p])[0] for p in act_prs if p in folders]
    run_start = (dt.datetime.strptime(max(stamps), "%Y%m%dT%H%M%SZ").replace(tzinfo=dt.timezone.utc).timestamp()
                 if stamps else None)
    in_gate, gate_start = None, 0
    for r in active:
        if r["pr"] not in folders:
            continue
        stamp, d = max(folders[r["pr"]])
        if run_start and stamp != dt.datetime.fromtimestamp(run_start, dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ"):
            continue
        full = os.path.join(LANDING_PROOFS, d)
        gates = [e for e in os.listdir(full) if e.startswith("gate-")]
        if not gates or LEDGER_OBJ.gate_done.get(r["pr"], 0) >= (run_start or 0):
            continue
        g = os.path.join(full, sorted(gates)[-1])
        try:
            first = min([os.stat(os.path.join(g, e)).st_mtime for e in os.listdir(g)] or [os.stat(g).st_mtime])
        except OSError:
            first = run_start
        if first and first > gate_start:
            in_gate, gate_start = r, first
    # active = in gate (counted as run), queue = waiting, held=true = held (the land tool's own words)
    out = shape.land_split(active, queued, now, run_start, LEDGER_OBJ.first_req, in_gate and in_gate["pr"])
    out.update(in_gate=None, run_start_hm=hhmm(run_start))
    if in_gate:
        r = in_gate
        prof = "full" if any("proof" in e for e in os.listdir(os.path.join(LANDING_PROOFS, max(folders[r["pr"]])[1]))) else (r["profile"] or "light")
        out["in_gate"] = {"pr": r["pr"], "profile": prof, "ran_s": int(now - gate_start),
                          "usual_s": int(LEDGER_OBJ.p50(prof) or 0) or None,
                          "usual_src": T("{App}") + f" {prof} gate p50, landing ledger 3 d"}
    return out


def read_json(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


_DONE = {}


def calls_scan(now):
    """App land answers (read-only): in flight = now/<call>/request.json; finished = now/done/*.json and done/*.json (last 6 h).
    A call is alive while its pid runs (the calls run on this host); the lock file is not touched."""
    fl = []
    if os.path.isdir(LAND_NOW):
        for n in sorted(os.listdir(LAND_NOW)):
            if n in ("done",) or n.startswith("."):
                continue
            r = read_json(os.path.join(LAND_NOW, n, "request.json"))
            if r:
                alive = bool(r.get("pid")) and os.path.exists("/proc/%d" % int(r["pid"]))
                fl.append(({k: r.get(k) for k in ("pr", "step", "rounds", "merges", "gates", "requestedAt", "stepAt", "pid")}, alive))
    done = []
    # the serial land queue writes its finished requests to land2/done (the `land now` folder has been quiet
    #); read both, one answer per PR and finish time
    for d in (os.path.join(LAND_NOW, "done"), os.path.join(LAND2, "done")):
        if not os.path.isdir(d):
            continue
        for n in os.listdir(d):
            p = os.path.join(d, n)
            try:
                mt = os.stat(p).st_mtime
            except OSError:
                continue
            if now - mt > flow.LANDED_KEEP_S:
                continue
            if p not in _DONE or _DONE[p][0] != mt:
                r = read_json(p) or {}
                _DONE[p] = (mt, {k: r.get(k) for k in ("pr", "requestedAt", "finishedAt", "outcome", "rounds", "gates", "job")})
            done.append(_DONE[p][1])
    for n in [x for x in _DONE if now - _DONE[x][0] > flow.LANDED_KEEP_S]:
        del _DONE[n]
    seen, uniq = set(), []
    for r in done:
        k = (r.get("pr"), r.get("finishedAt"))
        if k not in seen:
            seen.add(k)
            uniq.append(r)
    out = flow.now_calls(fl, uniq, now, ts)
    out["window_s"] = flow.LANDED_KEEP_S
    return out


class Outbox:
    """The CI admin alerts of the App land service (kind cicd): LAND BATCH RED, REVERT PR OPENED, REVERT FAILED, HELD, ..."""
    def __init__(self, path):
        self.path, self.off, self.rows = path, 0, []

    def poll(self):
        size = os.path.getsize(self.path)
        if size < self.off:
            self.off, self.rows = 0, []
        with open(self.path, "rb") as f:
            f.seek(self.off)
            data = f.read(size - self.off)
        cut = data.rfind(b"\n") + 1
        self.off += cut
        for line in data[:cut].split(b"\n"):
            try:
                r = json.loads(line)
            except ValueError:
                continue
            if r.get("kind") != "cicd" and not (r.get("kind") == "message" and "LAND REVERTED" in str(r.get("text") or "")):
                continue    # the CI admin alerts, and the project-chat message that sends a reverted PR back to its author
            key = str(r.get("key") or "")
            m = re.match(r"revert-intake:(\d+):", key)
            self.rows.append({"at": ts(r.get("at")), "key": key[:80], "text": shape.clean(str(r.get("text") or "").split("\n")[0])[:160],
                              "alert": r.get("alert"), "pr": r.get("pr"), "pr_ref": m.group(1) if m else None,
                              "lane": r.get("lane"), "kind": r.get("kind")})
        self.rows = self.rows[-200:]


OUTBOX_OBJ = Outbox(OUTBOX)


# ---------------- usual times ----------------
def heavy_tail_records():
    """Rows with a duration in the newest bytes of jobs.log.1 and jobs.log (jobs.log rotates by rename)."""
    tail = attempts.Tail(Path(HEAVY_LOG), HEAVY_TAIL_BYTES, rotated=True)
    return (row for row in tail.poll() if "duration_s" in row)


# ---------------- GitHub (cached, rate-limit aware) ----------------
GH_ENV = dict(os.environ, GH_PROMPT_DISABLED="1", NO_COLOR="1", GH_NO_UPDATE_NOTIFIER="1")
GH_ENV.setdefault("GH_CONFIG_DIR", str(config.AGENT_HOME / ".config/gh"))


def gh(args):
    S["gh_calls"] = [t for t in S["gh_calls"] if t > time.time() - 600] + [time.time()]
    p = subprocess.run([GH] + args, capture_output=True, text=True, timeout=30, env=GH_ENV)
    if p.returncode != 0:
        err = (p.stderr or "").strip().splitlines()
        err = err[-1] if err else "exit %d" % p.returncode
        raise RuntimeError(err[:160])
    return json.loads(p.stdout or "null")


def gh_repo(line, repo, wf, now):
    c = S["gh"].setdefault(line, {"next": 0, "backoff": 0, "runs": None, "jobs": {}, "err": None, "at": None,
                                  "shard_run": None, "shard_s": None})
    if now < c["next"]:
        return
    try:
        runs_all = gh(["run", "list", "-R", repo, "-w", wf, "-L", str(KIT_RUNS) if line == T("{app}") else "10", "--json",
                       "databaseId,status,conclusion,createdAt,updatedAt,startedAt,headSha,displayTitle"])
        if line == T("{app}"):  # cut 5: read checks at the tested commit (title SHA), not the workflow commit
            landings.tested_heads(runs_all)
        runs = runs_all[:10]
        jobs = {}
        # one jobs call per run that has jobs (pending/waiting runs have none yet): App runs one batch, Web
        # may run a core batch and bisect runs side by side
        for r in [r for r in runs if r["status"] in ("queued", "in_progress")][:2 if line == T("{app}") else 3]:
            j = gh(["api", f"repos/{repo}/actions/runs/{r['databaseId']}/jobs?per_page=100"])
            jj = j.get("jobs", [])
            sd, st_ = landings.shards(jj)
            jobs[r["databaseId"]] = {"total": len(jj), "done": sum(1 for x in jj if x.get("status") == "completed"),
                                     "failed": sum(1 for x in jj if x.get("conclusion") == "failure"),
                                     "shards_done": sd, "shards_total": st_}
            if line == T("{app}"):  # the kit's verdict, bisect and revert while the run is still going (same answer)
                kit_running(r, jj)
        if line == T("{app}"):
            kit_finished(repo, runs_all, now)
            revert_lookup(repo, now)
            titles_fetch(repo, now)
        if line == T("{app}"):  # shard usual: one jobs call per new finished green run
            ok = [r for r in runs if r["conclusion"] == "success"]
            if ok and ok[0]["databaseId"] != c["shard_run"]:
                j = gh(["api", f"repos/{repo}/actions/runs/{ok[0]['databaseId']}/jobs?per_page=100"])
                d = [ts(x["completed_at"]) - ts(x["started_at"]) for x in j.get("jobs", [])
                     if x.get("name", "").startswith("tests (") and x.get("conclusion") == "success"
                     and x.get("completed_at") and x.get("started_at")]
                c["shard_run"], c["shard_s"] = ok[0]["databaseId"], median(d) or c["shard_s"]
        c.update(runs=runs, runs_all=runs_all, jobs=jobs, err=None, at=now, backoff=0, next=now + GH_EVERY)
    except Exception as e:
        msg = str(e)
        limited = any(k in msg.lower() for k in ("rate limit", "http 403", "http 429", "secondary"))
        if limited:
            c["backoff"] = min(GH_BACKOFF_MAX, max(GH_BACKOFF_MIN, 2 * c["backoff"]))
            c["next"] = now + c["backoff"]
        else:
            c["next"] = now + GH_EVERY
        if c["err"] != msg:
            log("gh", line, msg[:160])
        c["err"] = ("rate limited, next try %s" % hhmm(c["next"])) if limited else "GitHub not answering"


# ---------------- Release: merged and green, not shipped yet (rule R122) ----------------
def kit_commit_targets(line):
    recent = sorted(LEDGER_OBJ.landed.values(), reverse=True)[:20]
    oldest = min((row[0] for row in recent if row[0]), default=0)
    runs = (S["gh"].get(line) or {}).get("runs_all") or []
    targets = {str(r["headSha"]).lower() for r in runs if r.get("status") == "completed" and
               (S["kit"].get(str(r["databaseId"])) or {}).get("verdict") and
               (ts(r.get("createdAt")) or 0) >= oldest and r.get("headSha")}
    targets.update(str(row[2]).lower() for row in recent if row[2])
    return targets


def release_key(project):
    return (project.get("github"), project.get("branch"), (project.get("release") or {}).get("live"),
            project.get("release_environment"))


def release_fetch(now, projects):
    for line, project in projects.items():
        repo, branch, source, kit = release_key(project)
        if not source and not kit:
            continue
        key = (repo, branch, source, kit)
        previous = S["release_at"].get(line)
        if previous and previous[0] == key and now - previous[1] < RELEASE_EVERY:
            continue
        row = revision = None
        if source:
            try:
                revision = release.live_commit(source, repo, gh, ROUTER_CURRENT, ts)
            except (IndexError, KeyError, OSError, RuntimeError, TypeError, ValueError, subprocess.SubprocessError) as error:
                log("release source", line, str(error)[:120])
                row = {"err": "Live release source unavailable"}
        try:
            if kit and repo and branch:
                targets = kit_commit_targets(line)
                if revision:
                    targets.add(revision[0])
                commits, head = release.branch_commits(gh, repo, branch, targets)
                parents = {c["sha"].lower(): c["parents"][0]["sha"].lower()
                           for c in commits if c.get("sha") and c.get("parents")}
                with LOCK:
                    S[T("{app}_first_parent")] = parents
                if revision:
                    sha, at, label = revision
                    row = release.branch_release(sha, at, commits, head, ts, merges_only=True, source=label)
            elif revision:
                sha, at, label = revision
                if line == T("{web}") and WEB_COUNT:
                    row = WEB_COUNT.read({"sha": sha, "verified": at}, ts)
                elif repo and branch:
                    commits, head = release.branch_commits(gh, repo, branch, {sha})
                    row = release.branch_release(sha, at, commits, head, ts, source=label)
                else:
                    row = {"err": "Landing branch unavailable"}
        except (IndexError, KeyError, OSError, RuntimeError, TypeError, ValueError, subprocess.SubprocessError) as error:
            log("release history", line, str(error)[:120])
            if source:
                row = {"err": "Landing history unavailable"}
        with LOCK:
            S["release_at"][line] = (key, now)
            if row is None:
                S["release"].pop(line, None)
            else:
                S["release"][line] = row


# ---------------- GitHub PR snapshots and landing history ----------------
def open_prs_fetch(now, projects=None):
    project = (config.PROJECTS if projects is None else projects).get(T("{agent}"), {})
    repo, branch = project.get("github"), project.get("branch")
    if not repo or not branch:
        return
    key = config.pr_source_key(repo, branch)
    cached = S["open_prs"].get(key, {})
    if now < cached.get("next", 0):
        return
    try:
        result = dict(landing_history.open_snapshot(gh, repo, branch), err=False)
    except Exception as e:
        if not cached.get("err"):
            log("open PRs", key, str(e)[:120])
        result = dict(cached, err=str(e)[:120] or "unknown error")
    with LOCK:
        S["open_prs"][key] = dict(result, next=now + PRS_EVERY)


def merged_prs_fetch(now, projects):
    cutoff = flow.history_start(now)
    sources = {key: source for project in projects.values() for key, source in config.pr_sources(project).items()}
    updated = {}
    for key, (repo, branch) in sources.items():
        cached = S["merged_prs"].get(key, {})
        if now < cached.get("next", 0):
            continue
        try:
            history = landing_history.read(gh, repo, branch, cutoff, now, cached, ts, shape.clean)
            result = dict(history, err=None, next=now + PRS_EVERY)
        except Exception as e:
            msg = str(e)
            limited = any(k in msg.lower() for k in ("rate limit", "http 403", "http 429", "secondary"))
            backoff = min(GH_BACKOFF_MAX, max(GH_BACKOFF_MIN, 2 * cached.get("backoff", 0))) if limited else 0
            retry = now + (backoff or PRS_EVERY)
            err = "rate limited, next try %s" % hhmm(retry) if limited else "GitHub not answering"
            if not cached.get("err"):
                log("landing history", key, msg[:120])
            result = dict(cached, err=err, next=retry, backoff=backoff)
        updated[key] = dict(result, repo=repo, branch=branch)
    return updated


def refresh_projects(now):
    histories = merged_prs_fetch(now, config.PROJECTS)
    with LOCK:
        S["merged_prs"].update(histories)
    open_prs_fetch(now)


def web_green_fetch(now):
    if not config.WEB.get("github") or not config.WEB.get("green_branch"):
        return
    """Web's `green` branch: the newest commit the land tool's post-merge batches passed (one call per 5 min)."""
    if now - S.get("web_green_try", 0) < GREEN_EVERY:
        return
    S["web_green_try"] = now
    try:
        sha = gh(["api", f"repos/{config.WEB['github']}/branches/{config.WEB['green_branch']}", "--jq", "{sha: .commit.sha}"])
        with LOCK:
            S["web_green"] = (sha or {}).get("sha")
    except Exception as e:
        log(T("{web} green:"), str(e)[:120])


def green_for(line, now, bd):
    """The green column of one project: flow.green_numbers on its landings."""
    if line == T("{app}"):
        runs = (S["gh"].get(T("{app}")) or {}).get("runs_all") or []
        g = [r for r in runs if r.get("status") == "completed" and (S["kit"].get(str(r["databaseId"])) or {}).get("verdict") == "green"]
        if not g:
            return None
        r = max(g, key=lambda r: ts(r["createdAt"]))
        landed = [(t, sha) for t, pr, sha in LEDGER_OBJ.landed.values()]
        out = flow.green_numbers(now, landed, r.get("headSha"), ts(r["createdAt"]))
        if out:
            out["src"] = "the newest green merge batch (kit verdict), run %s" % r["databaseId"]
        return out
    rec = (((bd or {}).get("landings") or {}).get("recent")) or []
    sha = S.get("web_green")
    src = "the green branch"
    if not sha:   # GitHub not read yet: the land tool's own verdict per landing
        gl = [c for t, c, v in sorted(rec) if v == "green"]
        sha, src = (gl[-1] if gl else None), "the newest landing the land tool marked green"
    out = flow.green_numbers(now, [(t, c) for t, c, v in rec], sha)
    if out:
        out["src"] = src
    return out


def _flat(c, rid=None):
    o = c.get("output") or {}
    return {"name": c.get("name"), "status": c.get("status"), "conclusion": c.get("conclusion"),
            "started_at": c.get("started_at"), "completed_at": c.get("completed_at"),
            "summary": o.get("summary") or "", "text": o.get("text") or "", "title": o.get("title"),
            "details_url": (c.get("details_url") or c.get("html_url") or "") + (f" /runs/{rid}/" if rid else "")}


def kit_running(run, jobs):
    """A running batch run: its jobs list already holds the kit checks (no output there; specs come once later)."""
    rid = run["databaseId"]
    k = reds.kit_from_checks(rid, [_flat(j, rid) for j in jobs])
    old = S["kit"].get(str(rid)) or {}
    k.update(head=run["headSha"], final=False, specs=old.get("specs"), reason=old.get("reason"), failures=old.get("failures"),
             hosts=old.get("hosts"), infra_n=old.get("infra_n"), infra_classes=old.get("infra_classes"),
             revert_check=old.get("revert_check") or k.get("revert_check"),
             bisect=k["bisect"] or old.get("bisect"), want_output=k["verdict"] == "red" and old.get("specs") is None)
    S["kit"][str(rid)] = k


def kit_checks(repo, rid, sha):
    j = gh(["api", f"repos/{repo}/commits/{sha}/check-runs?filter=all&per_page=100"])
    return reds.kit_from_checks(rid, [_flat(c) for c in j.get("check_runs", [])])


def kit_finished(repo, runs, now):
    """Finished runs (and running runs with a red verdict but no spec count): one check-runs read each, kept."""
    n = 0
    for r in runs:
        rid = str(r["databaseId"])
        old = S["kit"].get(rid)
        if r["status"] == "completed" and r["conclusion"] not in ("success", "failure"):
            continue
        has_coverage = old and (old.get("verdict") != "green" or "full_passed" in old)
        need = (r["status"] == "completed" and not (has_coverage and old.get("final"))) or (old and old.get("want_output"))
        if not need or n >= KIT_PER_LOOP:
            continue
        n += 1
        k = kit_checks(repo, r["databaseId"], r["headSha"])
        # a finished run does not change any more (its verdict, bisect and revert jobs are part of the run)
        k.update(head=r["headSha"], final=r["status"] == "completed", want_output=False)
        if old and old.get("verdict") and not k.get("verdict"):   # a re-read never loses a verdict it had
            k = dict(old, hosts=old.get("hosts") or [], final=r["status"] == "completed", want_output=False)
        if r["status"] != "completed" and old:  # keep the job states of the running run
            k.update(bisect_job=k["bisect_job"] or old.get("bisect_job"), revert_job=k["revert_job"] or old.get("revert_job"))
        S["kit"][rid] = k
    keep = {str(r["databaseId"]) for r in runs}
    for rid in sorted([x for x in S["kit"] if x not in keep], key=int):
        if len(S["kit"]) > 120:
            del S["kit"][rid]


def revert_lookup(repo, now):
    """One PR lookup per culprit (head branch ci-kit/revert-<sha8>); again every 5 min while missing or open."""
    owner = repo.split("/")[0]
    for k in S["kit"].values():
        b = k.get("bisect") or {}
        for sha in (b.get("culprits") or [])[:1]:
            c = S["revert_prs"].get(sha)
            if c and (c["pr"] and c["pr"].get("state") == "closed" or now - c["at"] < REVERT_RECHECK):
                continue
            if c and c["pr"] is None and k.get("final"):  # the run (and its revert job) ended without a revert PR
                continue
            red_at = ts(k.get("red_at"))
            if c and c["pr"] is None and red_at and now - red_at > reds.OPEN_DAYS * 86400:
                continue
            j = gh(["api", f"repos/{repo}/pulls?state=all&head={owner}:ci-kit/revert-{sha}"])
            pr = None
            if j:
                p = j[0]
                pr = {"number": p["number"], "state": p["state"], "title": p.get("title"),
                      "created_at": p.get("created_at"), "merged_at": p.get("merged_at")}
            S["revert_prs"][sha] = {"pr": pr, "at": now}


TITLES_EVERY, TITLES_ONE_PER_LOOP = 300, 5
RELAND = re.compile(r"(?im)^\s*Reland-Of:\s*#?(\d+)")


def titles_fetch(repo, now):
    """PR titles: one list of the 100 PRs updated last, every 5 min; then at most 5 single reads per loop for
    PR numbers the page shows (queue, gate, batch windows, last landings) that the list missed. Kept for good."""
    t = S.setdefault("titles", {})
    if now - S.get("titles_at", 0) >= TITLES_EVERY:
        S["titles_at"] = now
        meta = S.setdefault("prmeta", {})
        for p in gh(["api", f"repos/{repo}/pulls?state=all&sort=updated&direction=desc&per_page=100"]) or []:
            t[p["number"]] = p.get("title")
            lm = re.search(r"task-(\d+)", ((p.get("head") or {}).get("ref") or ""))
            rm = RELAND.search(p.get("body") or "")
            meta[p["number"]] = {"lane": "task-" + lm.group(1) if lm else None, "reland_of": int(rm.group(1)) if rm else None}
        if len(meta) > 1500:
            for k in sorted(meta)[:-1500]:
                del meta[k]
    for pr in [p for p in S.get("want_titles", []) if p not in t][:TITLES_ONE_PER_LOOP]:
        try:
            t[pr] = gh(["api", f"repos/{repo}/pulls/{pr}"]).get("title")
        except Exception:
            t[pr] = None


# ---------------- Web bisect and revert (live local land files) ----------------
def web_read():
    return web_remote.read(days=WEB_DAYS)


# rule R105: a revert by hand on Web main. The land tool's ledger knows only its own reverts; a task record
# revert is a plain commit whose body names what it undoes ("Reverts: <sha>", or git's "This reverts commit <sha>"). When it
# undoes a commit of a culprit's landing (main before the landing .. the culprit), that case is "reverted, waiting for a green
# run" until its red specs pass again. Read from the local Web clone (linuxbox lands and pushes from it).
WEB_REPO = os.environ.get("CIF_WEB_REPO", str(config.WEB_CHECKOUT) if config.WEB_CHECKOUT else None)
REVERTS_RE = re.compile(r"^(?:Reverts:\s*|This reverts commit\s+)([0-9a-f]{7,40})", re.M)
_LANDING_COMMITS = {}


def web_hand_reverts(d, now):
    """d (web_remote answer) -> d["hand_reverts"] = {culprit8: {sha, at, of}}: the first revert commit on main of a
    commit in the culprit's landing."""
    par, out = d.get("culprit_parent") or {}, {}
    d["hand_reverts"] = out
    if not par:
        return
    git = ["git", "-C", WEB_REPO]
    p = subprocess.run(git + ["log", "origin/" + config.WEB["branch"], "--since=%d" % int(now - (WEB_DAYS + 1) * 86400),
                              "--format=%H%x1f%ct%x1f%B%x1e"], capture_output=True, text=True, timeout=20)
    if p.returncode != 0:
        raise RuntimeError("git log exit %d" % p.returncode)
    revs = []
    for rec in p.stdout.split("\x1e"):
        f = rec.strip("\n").split("\x1f")
        if len(f) >= 3 and REVERTS_RE.search(f[2]):
            revs.append((f[0], int(f[1]), REVERTS_RE.findall(f[2])))
    revs.sort(key=lambda x: x[1])
    for c8, parent in par.items():
        if not (re.fullmatch(r"[0-9a-f]{7,40}", c8 or "") and re.fullmatch(r"[0-9a-f]{7,40}", parent or "")):
            continue
        if (c8, parent) not in _LANDING_COMMITS:
            q = subprocess.run(git + ["rev-list", "--max-count=200", "%s..%s" % (parent, c8)], capture_output=True, text=True, timeout=10)
            _LANDING_COMMITS[(c8, parent)] = q.stdout.split() if q.returncode == 0 else None
        mine = _LANDING_COMMITS[(c8, parent)]
        if not mine:
            continue
        for sha, t, targets in revs:
            hit = next((x for x in targets if any(m.startswith(x) for m in mine)), None)
            if hit and sha not in mine:
                out[c8] = {"sha": sha[:10], "at": t, "of": hit[:10]}
                break


# the land tool's normal tip jobs. tip_job.py runs land.zsh --tip-proof tip-jobs/<sha>-<ns>/ (an infra
# retry in infra-retry-1/) and keeps only the newest in tip-state.json; batch-state.json and batches/ never get a green tip.
# The writer host is linuxbox (land/WRITER), so read its tip-jobs/ here.
WEB_TIPS = os.environ.get("CIF_WEB_TIPS", os.path.join(WEB_LAND, "tip-jobs") if WEB_LAND else None)
_TIP_CACHE = {}   # path -> (mtime, sha, green specs)


def web_tip_passes(d):
    """d (web_remote answer) -> merge each tip job after the oldest red into its reds' spec_pass (reds.merge_tip_passes)."""
    rs = [r for r in d.get("reds") or [] if r.get("red_spec_names")]
    if not rs:
        return
    oldest = min(r["time"] for r in rs)
    tips = []
    for name in os.listdir(WEB_TIPS):
        m = re.fullmatch(r"([0-9a-f]{40})-(\d{10,20})", name)
        if not m or int(m.group(2)) / 1e9 < oldest - 3600:
            continue
        folder = os.path.join(WEB_TIPS, name)
        retry = os.path.join(folder, "infra-retry-1", "tip-result.json")
        p = retry if os.path.isfile(retry) else os.path.join(folder, "tip-result.json")
        try:
            mt = os.path.getmtime(p)
        except OSError:
            continue
        hit = _TIP_CACHE.get(p)
        if not hit or hit[0] != mt:
            try:
                with open(p, encoding="utf-8") as f:
                    proof = json.load(f)
            except (OSError, ValueError):
                continue
            hit = _TIP_CACHE[p] = (mt, m.group(1), reds.tip_greens(proof, m.group(1)))
        tips.append(hit)    # time: when land.zsh wrote the result
    reds.merge_tip_passes(d, tips)


# ---------------- slow loop ----------------
def slow_loop():
    last = {"land": 0, "ledger": 0, "usual": 0, "web": 0}
    while True:
        now = time.time()
        try:
            if LEDGER and now - last["ledger"] >= LEDGER_EVERY:
                LEDGER_OBJ.poll()
                last["ledger"] = now
        except Exception as e:
            log("ledger:", e)
        try:
            if LAND2 and LANDING_PROOFS and now - last["land"] >= LAND_EVERY:
                land = land_scan(now)
                land["at"] = now
                with LOCK:
                    S["land"], S["land_err"] = land, None
                last["land"] = now
        except Exception as e:
            with LOCK:
                S["land_err"] = type(e).__name__
            log("land:", e)
        try:
            if LAND_NOW and now - last.get("calls", 0) >= LAND_EVERY:
                c = calls_scan(now)
                with LOCK:
                    S["calls"], S["calls_err"] = c, None
                last["calls"] = now
        except Exception as e:
            with LOCK:
                S["calls_err"] = type(e).__name__
            log("land now:", e)
        try:
            if OUTBOX and now - last.get("outbox", 0) >= LEDGER_EVERY:
                OUTBOX_OBJ.poll()
                last["outbox"] = now
        except Exception as e:
            log("outbox:", e)
        if now - last.get("save", 0) >= 60:
            last["save"] = now
            try:
                save_state()
            except Exception as e:
                log("state save:", e)
        try:
            if now - last["usual"] >= USUAL_EVERY:
                cu = shape.usual_from_log(heavy_tail_records())
                with LOCK:
                    S["cmd_usual"] = cu
                last["usual"] = now
        except Exception as e:
            log("usual:", e)
        if WEB_LAND and now - last["web"] >= WEB_EVERY:
            last["web"] = now
            try:
                d = web_read()
                try:
                    if WEB_REPO and config.WEB.get("branch"):
                        web_hand_reverts(d, now)
                except Exception as e:
                    log(T("{web} hand reverts:"), type(e).__name__, str(e)[:80])
                try:
                    web_tip_passes(d)
                except Exception as e:
                    log(T("{web} tip jobs:"), type(e).__name__, str(e)[:80])
                with LOCK:
                    S["web"], S["web_at"], S["web_err"] = d, now, None
            except Exception as e:
                msg = type(e).__name__ + (": " + str(e)[:80] if str(e) else "")
                if S["web_err"] != msg:
                    log(T("{web} reds:"), msg)
                with LOCK:
                    S["web_err"] = msg
        for f in (config.reload_projects, refresh_projects, web_green_fetch):
            try:
                f(time.time())
            except Exception as e:
                log(f.__name__, e)
        for line, repo, wf in config.batches(config.PROJECTS):
            try:
                gh_repo(line, repo, wf, time.time())
            except Exception as e:
                log("gh loop:", e)
        S["gh"].update(handback.engine_runs(time.time(), config.PROJECTS))
        release_fetch(time.time(), config.PROJECTS)
        S["verified"] = release.verified_fetch(S["verified"], config.PROJECTS, gh, ts, time.time(), RELEASE_EVERY)
        time.sleep(5)


# ---------------- router host rules (routing.json, read-only, every 10 min) ----------------
ROUTING = os.environ.get("CIF_ROUTING", str(config.ROUTING))
_RULES = {"at": 0, "rules": None}


def host_rules():
    if time.time() - _RULES["at"] > USUAL_EVERY or _RULES["rules"] is None:
        _RULES["at"] = time.time()
        try:
            d = config.site_config.system().read_routing(ROUTING)
        except (OSError, ValueError):
            d = None
        _RULES["rules"] = shape.host_rules(d) if d else (_RULES["rules"] or dict(shape.DEFAULT_RULES))
    return _RULES["rules"]



# ---------------- own state (kept across restarts; the dashboard's own file, never land or kit data) ----------------
def save_state():
    with LOCK:
        d = {"kit": S["kit"], "revert_prs": S["revert_prs"], "episodes": S["episodes"],
             "titles": {str(k): v for k, v in sorted((S.get("titles") or {}).items())[-1500:]},   # newest 1500 PRs, as prmeta
             "prmeta": {str(k): v for k, v in (S.get("prmeta") or {}).items()},
             "pause_intervals": S.get("pause_intervals", []), "wait_clocks": S.get("wait_clocks", {}),
             "merged_prs": {line: source for line, source in S["merged_prs"].items() if source.get("at")}}
    body = json.dumps(d, separators=(",", ":"))
    if (digest := hashlib.sha256(body.encode()).digest()) == S.get("state_body"):
        return
    tmp = STATE + ".tmp"
    with open(tmp, "w") as f:
        f.write(body)
    os.replace(tmp, STATE)
    S["state_body"] = digest


def load_state():
    d = read_json(STATE)
    if not d:
        return
    S["merged_prs"].update({config.pr_source_key(source["repo"], source["branch"]): source
                            for source in (d.get("merged_prs") or {}).values()})
    S["kit"].update(d.get("kit") or {})
    S["pause_intervals"] = d.get("pause_intervals") or []
    S["wait_clocks"] = d.get("wait_clocks") or {}
    S["revert_prs"].update(d.get("revert_prs") or {})
    S["episodes"].update(d.get("episodes") or {})
    S["titles"] = {int(k): v for k, v in (d.get("titles") or {}).items()}
    S["prmeta"] = {int(k): v for k, v in (d.get("prmeta") or {}).items()}
    log("state: %d kit runs, %d episodes kept" % (len(S["kit"]), len(S["episodes"])))


# ---------------- worker -> task (read-only) ----------------
def worker_task(worker):
    if COORD_DB is None:
        return None
    try:
        with sqlite3.connect(f"file:{COORD_DB}?mode=ro", uri=True, timeout=1) as db:
            row = db.execute("select task from workers where id=?", (worker,)).fetchone()
            return row[0] if row else None
    except sqlite3.Error:
        return None


_TOPICS = {}   # task id -> (topic name, topic folder, the folder's enrolled origin): a task keeps its topic


def task_line(job):
    """The project line of the topic of a task in the task store (shape.topic_line); "other" when the task names none."""
    if COORD_DB is None or not str(job or "").isdigit():
        return "other"
    task = int(job)
    if task not in _TOPICS:
        try:
            with sqlite3.connect(f"file:{COORD_DB}?mode=ro", uri=True, timeout=1) as db:
                row = db.execute("select top.name, top.cwd from tasks t join topics top on top.id = t.topic where t.id = ?",
                                 (task,)).fetchone()
        except sqlite3.Error:
            return "other"
        name, cwd = row or (None, None)
        _TOPICS[task] = (name, cwd, job_identity.repo_of(cwd) if cwd and os.path.isdir(cwd) else None)
    return shape.topic_line(*_TOPICS[task])


def run_line(project, cmd, job):
    line = shape.line_of(project)
    return task_line(job) if line == "other" else line


def river_history(before, span, now):
    """The Time river's finished runs before `before` (river.history) from the heavy job log and the agent runs. A
    recorded fleet (REPLAY) reads no file: its runs are the ones its answers hold."""
    if REPLAY:
        return river.history(before, span, now, (), (), (), run_line, task_line)
    heavy, agent = Path(HEAVY_LOG), Path(inplace.PATH)
    return river.history(before, span, now, (heavy, heavy.with_name(heavy.name + ".1")),
                         (agent, agent.with_name(agent.name + ".1")), {h for h, _, _ in HOSTS}, run_line, task_line)


def inplace_loop():
    inplace.loop(lambda: S["cmd_usual"], run_line)


# ---------------- build the page object ----------------
def verdicts_for(line, now):
    c = S["gh"].get(line) or {}
    runs = c.get("runs")
    if runs is None:
        return {"err": c.get("err") or "not read yet", "last": None, "running": []}
    done = [r for r in runs if r["status"] == "completed" and r.get("conclusion") != "cancelled"]  # cancelled = superseded
    ok = [ts(r["updatedAt"]) - ts(r["createdAt"]) for r in done if r["conclusion"] == "success"]
    usual = median(ok)
    last = None
    if line == T("{app}"):  # the newest finished run that has a kit verdict (a run that selected nothing has none)
        withv = [r for r in c.get("runs_all") or runs if (S["kit"].get(str(r["databaseId"])) or {}).get("verdict")]
        done = withv[:1] + [r for r in done if r not in withv[:1]]
    if done:
        r = done[0]  # App: may still run (bisect, revert) once its kit verdict is out
        kit = (S["kit"].get(str(r["databaseId"])) or {}).get("verdict") if line == T("{app}") else None
        if kit and reds.kit_not_code(S["kit"].get(str(r["databaseId"]))):   # not a code fault
            kit = "infra"
        vt = (ts((S["kit"].get(str(r["databaseId"])) or {}).get("red_at")) if kit else None) or ts(r["updatedAt"])
        # App: use ci-kit/verdict/batch to distinguish test red from infrastructure.
        last = {"result": kit or {"success": "green", "failure": "red"}.get(r["conclusion"], r["conclusion"] or "?"),
                "src": "ci-kit/verdict/batch" if kit else "run conclusion",
                "at": hhmm(vt), "ago_s": int(now - vt),
                "minutes": round((ts(r["updatedAt"]) - ts(r["createdAt"])) / 60, 1), "sha": r["headSha"][:7]}
    running = []
    for r in runs:
        if r["status"] != "completed":
            j = c.get("jobs", {}).get(r["databaseId"]) or {}
            start = ts(r.get("startedAt") or r["createdAt"])
            running.append({"ran_s": int(now - start), "usual_s": int(usual) if usual else None, "state": r["status"],
                            "jobs_done": j.get("done"), "jobs_total": j.get("total"), "failed": j.get("failed"),
                            "shards_done": j.get("shards_done"), "shards_total": j.get("shards_total"),
                            "sha": r["headSha"][:7], "head": r["headSha"][:12], "run": str(r["databaseId"])})
    return {"err": c.get("err"), "last": last, "running": running, "usual_s": int(usual) if usual else None,
            "usual_src": f"median of the last {len(ok)} green runs (GitHub)" if ok else None,
            "at": hhmm(c.get("at"), True)}


def web_land_verdict(v, obj_land, now):
    """Web batches run in the land tool now; GitHub full-suite.yml runs only by hand.
    The newest finished land-tool batch wins when it is newer than the GitHub run, so Verdict never shows a 2-day-old run."""
    rows = [x for x in (((obj_land or {}).get(T("{web}")) or {}).get("last") or [])
            if x.get("batch_at") and x.get("batch_verdict") in ("green", "red", "flaky", "infra")]
    if not rows:
        return v
    x = max(rows, key=lambda r: r["batch_at"])
    if v.get("last") and v["last"].get("ago_s") is not None and now - v["last"]["ago_s"] >= x["batch_at"]:
        return v
    return dict(v, last={"result": x["batch_verdict"], "src": "land tool batch " + str(x.get("batch") or "?"),
                         "at": hhmm(x["batch_at"]), "ago_s": int(now - x["batch_at"]), "minutes": None,
                         "sha": str(x.get("sha") or "")[:7]}, usual_s=None, usual_src=None)


def build_reds(now, land):
    """Bisect and revert per project: open reds and the last 10 reds, with what is missing named."""
    with LOCK:
        bd, bd_err, bd_at = S["web"], S["web_err"], S["web_at"]
    out = {"lines": {}, "err": {}, "usual": {}, "src": {}, "gh_calls_10m": len(S["gh_calls"])}
    if bd is not None:
        b = reds.web_reds(bd, now)
        S["web_reds_raw"] = b
        for r in b:  # the text that reaches the page: no paths
            r["kind"] = landings.web_kind(r["batch"])
            r["batch"], r["bisect"]["summary"] = shape.clean(r["batch"]), shape.clean(r["bisect"]["summary"] or "") or None
            for part, keys in ((r.get("culprit"), ("title",)), (r.get("revert"), ("why", "reason"))):
                for key in keys:
                    if part and part.get(key):
                        part[key] = shape.clean(part[key])
        out["lines"][T("{web}")] = b
        out["usual"][T("{web}")] = bd.get("usual")
        out["src"][T("{web}")] = {"at": hhmm(bd_at, True), "revert_mode": bd.get("mode"), "files_err": bd.get("err")}
    if bd_err:
        out["err"][T("{web}")] = T("{Web} local files: ") + bd_err
    kg = S["gh"].get(T("{app}")) or {}
    if S["kit"]:
        prs = {sha: c["pr"] for sha, c in S["revert_prs"].items()}
        k, usual = reds.app_reds(S["kit"], prs, LEDGER_OBJ.reverts, land, now, ts, LEDGER_OBJ.merge_pr,
                                 (bd or {}).get(T("{app}_owners")), parents=S.get(T("{app}_first_parent")))
        reds.culprit_titles(k, S.get("titles") or {})
        out["lines"][T("{app}")], out["usual"][T("{app}")] = k, usual
        out["src"][T("{app}")] = {"runs": len(S["kit"]), "final": sum(1 for x in S["kit"].values() if x.get("final"))}
    if kg.get("err"):
        out["err"][T("{app}")] = kg["err"]
    # rule R120: reds that are not a code fault, per batch (App run id, Web batch name) -> the
    # tool's own reason; the page shows them as "infra", never as red
    out["not_code"] = {T("{app}"): {rid: w for rid, k in S["kit"].items() for w in [reds.kit_not_code(k)] if w},
                       T("{web}"): {r["batch"]: r["not_code"] for r in (out["lines"].get(T("{web}")) or []) if r.get("not_code")}}
    # reds whose bisect could not confirm a culprit (host-mismatch, infra, unclear, ...): red with a small
    # "unconfirmed" note, open until a later green batch or a revert
    out["unconfirmed"] = {ln: {(r["run"] if ln == T("{app}") else r["batch"]): r["unconfirmed"]
                               for r in (out["lines"].get(ln) or []) if r.get("unconfirmed") and not r.get("not_code")}
                          for ln in (T("{app}"), T("{web}"))}
    out["lines"] = reds.summary({ln: out["lines"].get(ln) for ln in (T("{app}"), T("{web}"))}, now)
    return dict(out, handback=handback.scan(now, config.PROJECTS))


def build_landings(now, land, merged_prs, options=None):
    """What each running batch tests, recent landings, PR titles and land groups."""
    with LOCK:
        bd = S["web"]
    kg = S["gh"].get(T("{app}")) or {}
    titles = S.get("titles", {})
    landed = list(LEDGER_OBJ.landed.values())
    runs = kg.get("runs_all") or []
    win = landings.app_windows(runs, landed, ts) if runs else {}
    last = landings.app_last(landed, win, S["kit"], titles, runs=runs, ts=ts)
    parents = S.get(T("{app}_first_parent")) or {}
    for x in last:
        covered = landings.covering_run(x.get("sha"), runs, S["kit"], parents)
        if covered:
            rid, verdict = covered
            x.update(tested_by=rid, tested_state=verdict, verdict=verdict,
                     tested_at=landings.run_end(rid, runs, ts))
    want = set(p["pr"] for p in last)
    for w in win.values():
        want.update((w or {}).get("prs") or [])
    for k in ("active", "queued", "held"):
        want.update(p["pr"] for p in (land or {}).get(k) or [])
    S["want_titles"] = sorted(want, reverse=True)
    k = {"windows": {rid: dict(w, prs=[{"pr": p, "title": titles.get(p)} for p in w["prs"]]) if w else None
                     for rid, w in win.items() if any(r["status"] != "completed" and str(r["databaseId"]) == rid for r in runs)},
         "last": last, "titles": {p: titles.get(p) for p in want if titles.get(p)},
         "groups": landings.groups(land)}
    b = None
    if bd and bd.get("landings"):
        L = bd["landings"]
        subject = {(r.get("sha") or "")[:12]: r.get("title") for r in (merged_prs.get(T("{web}")) or {}).get("rows", ())}
        for x in L.get("last") or []:
            x["batch"] = shape.clean(x["batch"]) if x.get("batch") else None
            x["kind"], x["title"] = landings.web_kind(x["batch"]) if x["batch"] else None, subject.get(x.get("sha"))
        for h in list((L.get("heads") or {}).values()) + list(L.get("running") or []):
            h["kind"] = landings.web_kind(h.get("name"))
        b = {"last": L.get("last"), "running": L.get("running"), "heads": L.get("heads"), "queue": L.get("queue"),
             "browser_progress": L.get("browser_progress"), "n_read": L.get("n_read"), "source_counts": bd.get("source_counts")}
    native = {T("{app}"): k, T("{web}"): b}
    out = {}
    for option in options if options is not None else project_options():
        line = option["id"]
        source = merged_prs.get(line)
        out[line] = native.get(line) if source is None or option["landing"] != "pulls" else {
            "last": [{"pr": p["number"], "sha": p.get("sha"), "title": p["title"], "at": p["mergedAt"],
                      "requested_at": p["createdAt"], "repo": p["repo"]} for p in source.get("rows", [])],
            "err": source["err"]}
    return out


def build_merge_history(now, merged_prs, app_repo=None, options=None):
    cutoff = flow.history_start(now)
    asked = {"ledger": {r["pr"]: ts(r["requestedAt"]) for r in LEDGER_OBJ.rows if r.get("outcome") == "landed" and r.get("requestedAt")},
             "jobs": ((S["web"] or {}).get("landings") or {}).get("calls") or {}}
    kinds = {o["id"]: o["landing"] for o in (options if options is not None else project_options())}
    return landing_history.merge_rows(now, cutoff, merged_prs, T("{app}"), app_repo,
                                      list(LEDGER_OBJ.landed.values()), S.get("titles") or {}, kinds, asked)


def build_flow(now, land, merged_prs, options=None, health=None):
    """The process view: land now calls, PR tokens, batch windows with failures, episodes, numbers."""
    with LOCK:
        calls, calls_err, bd = S["calls"] or {"gating": [], "answers": []}, S["calls_err"], S["web"]
    kg = S["gh"].get(T("{app}")) or {}
    runs = kg.get("runs_all") or []
    titles = S.get("titles", {})
    landed = list(LEDGER_OBJ.landed.values())
    win = landings.app_windows(runs, landed, ts) if runs else {}
    toks = flow.app_tokens(calls, land, landed, win, runs, S["kit"], titles, now,
                               returns=flow.ledger_returns(LEDGER_OBJ.rows[-200:], now, ts))
    L = (bd or {}).get("landings") or None
    br = S.get("built_reds") or {}
    toks += flow.web_tokens(L, now, (br.get("not_code") or {}).get(T("{web}")), (br.get("unconfirmed") or {}).get(T("{web}")))
    for t in toks:
        if health and t.get("job") and not t.get("pr") and t["station"] == "returned" and t.get("at"):
            if report := health.job(f"land-job:{t['job']}", since=t["at"] - 60, until=t["at"]):
                t["health"] = report
        t["note"] = shape.clean(t.get("note") or "")
        if t.get("tip"):   # the tip keeps its repo-relative evidence path; web_remote removed absolute paths
            t["tip"] = shape._IP.sub("host", t["tip"])
    S["want_titles"] = sorted(set(S.get("want_titles") or []) | {t["pr"] for t in toks if t.get("pr")}, reverse=True)
    batches = flow.app_batches(runs, win, S["kit"], titles, (bd or {}).get(T("{app}_owners")), now, ts)
    prs = {sha: c["pr"] for sha, c in S["revert_prs"].items()}
    back = flow.reverted_back(OUTBOX_OBJ.rows, LEDGER_OBJ.rows, S.get("prmeta") or {}, now, ts)
    for x in back:
        x["title"] = titles.get(x["pr"])
    k_eps = flow.app_episodes(S["kit"], prs, LEDGER_OBJ.rows, OUTBOX_OBJ.rows, now, ts, back,
                             parents=S.get(T("{app}_first_parent")))
    b_eps = flow.web_episodes(S.get("web_reds_raw") or [], bd or {}, now) if bd else []
    for e in k_eps + b_eps:     # keep finished episodes: the loop replays them after the kit runs leave the cache
        if not e["open"]:
            S["episodes"][e["key"]] = e
    keep = {e["key"]: e for e in k_eps + b_eps}
    for key, e in S["episodes"].items():
        keep.setdefault(key, e)
    eps = sorted(keep.values(), key=lambda e: -(e.get("red_at") or 0))
    eps = [e for ln in (T("{app}"), T("{web}")) for e in [x for x in eps if x["line"] == ln][:10]]
    for e in eps:
        flow.no_fix_on_top(e)
        for st_ in e["steps"]:
            st_["note"] = shape.clean(st_.get("note") or "")
    if len(S["episodes"]) > 60:
        for key in sorted(S["episodes"], key=lambda k: S["episodes"][k].get("red_at") or 0)[:-60]:
            del S["episodes"][key]
    kv = [(ts(k["red_at"]), k["verdict"]) for k in S["kit"].values() if k.get("verdict") and k.get("red_at")]
    rows = [(ts(r.get("requestedAt")), ts(r["mergedAt"]), r.get("mode")) for r in LEDGER_OBJ.rows
            if r.get("outcome") == "landed" and r.get("mergedAt")]
    since = flow.day_start(now)
    k_rev = sum(1 for r in LEDGER_OBJ.rows if r.get("kind") == "revert" and r.get("outcome") == "landed" and (ts(r.get("mergedAt")) or 0) >= since)
    native = flow.numbers(now, rows, kv, k_rev, bd)
    nums = {"since": native["since"]}
    for option in options if options is not None else project_options():
        line = option["id"]
        if option["landing"] in ("ledger", "jobs"):
            nums[line] = native[line]
            if nums[line] is None:
                continue
            try:
                nums[line]["green"] = green_for(line, now, bd)
            except Exception as e:
                log("green", line, e)
            continue
        source = merged_prs.get(line, {})
        nums[line] = dict(flow.pr_numbers(now, source["rows"]), at=source["at"]) if source.get("at") else None
    out_calls = dict(calls, err=calls_err, answers=[])
    for answer in calls.get("answers") or []:
        a = dict(answer, detail=shape.clean(answer.get("detail") or ""))
        if health and a.get("pr") and a.get("ran_s") is not None:
            if report := health.job(f"pr:{a['pr']}", since=a["at"] - a["ran_s"], until=a["at"] + 10):
                a["health"] = report
        out_calls["answers"].append(a)
    cutoff = flow.history_start(now)
    runs_by_project = {line: row.get("runs_all") or [] for line, row in S["gh"].copy().items()}
    batch_history = landings.batch_history(
        {T("{web}"): L}, {"back": back, "episodes": eps}, merged_prs, br,
        options if options is not None else project_options(), runs_by_project=runs_by_project, app_landings=landed,
        cutoff=cutoff, app_titles=titles, app_parents=S.get(T("{app}_first_parent")) or {}, kits=S["kit"].copy(), parse=ts,
    )
    return {"calls": out_calls, "tokens": toks, "batches": batches, "episodes": eps, "numbers": nums,
            "back": back, "batch_history": batch_history}


def mac_disk_latency(host, queue, now):
    """Keep the device readings and summarize them for a single line in both views."""
    value = ((queue or {}).get("disk_latency") or {}).get(host)
    if not isinstance(value, dict):
        return None
    at = value["at"]
    stale = value["stale"] or at is None or not -5 <= now - at <= 2 * value["period_s"]
    if stale:
        devices = {name: {**device, "busy_pct": None, **{kind: dict(device[kind], mean_ms=None, ops=None, state="insufficient_data")
                                      for kind in ("read", "write")}}
                   for name, device in value["devices"].items()}
        value = dict(value, stale=True, devices=devices, swapin_mib_s=None)
    severity = ("insufficient_data", "idle", "ok", "busy", "waiting")
    states = []
    means = {}
    for direction in ("read", "write"):
        rows = [d[direction] for d in value["devices"].values()]
        states.extend(r["state"] for r in rows)
        means[direction + "_ms"] = max((r["mean_ms"] for r in rows
                                       if r["state"] in ("ok", "busy", "waiting") and r["mean_ms"] is not None),
                                      default=None)
    state = max((s for s in states if s in severity), key=severity.index, default=severity[0])
    return dict(value, **means, status=state.replace("_", " "), swap_in_mib_s=value["swapin_mib_s"])


def host_disk_metrics(host, latency, local_disk):
    if host == DISK_HOST:
        pct = (local_disk or {}).get("busy_pct")
        metrics = {"agents_stalled_pct": (local_disk or {}).get("stall_pct")}
    elif host in MAC_HOSTS:
        pct = ((latency or {}).get("devices", {}).get("internal") or {}).get("busy_pct")
        metrics = {}
    else:
        return {}
    if type(pct) not in (int, float) or not 0 <= pct <= 100:
        pct = state = None
    else:
        state = "ok" if pct < 50 else "busy" if pct <= 85 else "high"
    return dict(metrics, disk_busy={"pct": pct, "state": state})


def build():
    now = time.time()
    with LOCK:
        q, q_at, q_err = S["queue"], S["queue_at"], S["queue_err"]
        reports = S.get("host_reports", {})
        mach, mach_at = dict(S["machines"]), S["machines_at"]
        push = dict(S.get("push") or {})
        land, land_err = S["land"], S["land_err"]
        web_data = S["web"]
        disk_now, refusals = S.get("disk"), S.get("home_refusals")
        cmd_usual = S["cmd_usual"]
        health = S.get("attempt_health")
        projects = config.PROJECTS
        releases = {}
        for line, row in S["release"].items():
            if line in projects and line in S["release_at"]:
                key = release_key(projects[line])
                if key[2] and S["release_at"][line][0] == key:
                    releases[line] = row
        sources = {line: config.pr_sources(project) for line, project in projects.items()}
        options = project_options(projects)
        merged_prs = {o["id"]: history for o in options
                      if (history := landing_history.combine(sources[o["id"]], S["merged_prs"])) is not None}
    repos = config.batches(projects)
    kg = S["gh"].get(T("{app}")) or {}
    step = {(T("{app}"), "batch"): (kg.get("shard_s"), T("{App} batch test shard, last green batch (GitHub)"))}
    q = shape.add_home_refusals(q, refusals, now) if q else q
    rules = host_rules()
    jobs = shape.jobs_from_status(q or {}, cmd_usual, step, rules, projects, task_line)
    mark_copying(jobs, now, reports)
    host_health, attempt_summary = attempts.summarize(health, now, shape.host_id) if health else ({}, None)
    if health:
        for job in jobs:
            if report := health.job(job["k"]):
                job["health"] = report
    if land and land.get("in_gate"):  # the land runner's own queue job is the PR's gate: name it, use the gate's usual
        g = dict(land["in_gate"])
        mine = [j for j in jobs if j["state"] == "running" and j["line"] == T("{app}") and j["label"] == "land gate"]
        if mine:
            j = max(mine, key=lambda x: x["ran_s"])
            j.update(label=f"PR #{g['pr']} {g['profile']} gate", usual_s=g["usual_s"], usual_src=g["usual_src"])
            g["matched"] = True
        land = dict(land, in_gate=g)
    if q_at and q_at != S.get("flow_q_at"):  # one step per new queue answer
        S["flow_q_at"] = q_at
        prs = [p["pr"] for k in ("active", "queued", "held") for p in ((land or {}).get(k) or [])]
        FLOW.update(now, jobs, prs if land else None)
    belts = FLOW.counts(now)
    for line, _, _ in repos:  # GitHub batch completions belong to Verdict
        for r in (S["gh"].get(line) or {}).get("runs") or []:
            if r["status"] == "completed" and r.get("conclusion") != "cancelled" and now - ts(r["updatedAt"]) < FLOW.window:
                belts.setdefault("verdict", {"done": 0, "arrived": 0})["done"] += 1
    m10 = sum(1 for t in LEDGER_OBJ.merged.values() if now - t < FLOW.window)
    m10 += sum(1 for line, source in merged_prs.items() if line not in (T("{app}"), T("{web}")) for row in source.get("rows", ())
               if 0 <= now - row["mergedAt"] < FLOW.window)
    if m10:
        belts.setdefault("merge", {"done": 0, "arrived": 0})["done"] += m10
    mach_fresh = mach_at and now - mach_at < 30
    hosts = []
    qh = (q or {}).get("hosts") or {}
    ciq_closed = read_json(CIQ_CLOSED) or {}
    seen = S.setdefault("job_seen", {})
    for hid, name, mid in HOSTS:
        on = [j for j in jobs if j["state"] == "running" and j.get("host") == hid]
        if on:
            seen[hid] = now
        agent_only = hid == config.HOME_HOST and hid not in rules
        hs = shape.host_state(hid, None if agent_only else q, push.get(mid) if mach_fresh else None, seen.get(hid), now)
        h = {"id": hid, "name": name, "jobs": len(on), "cpu_pct": hs["cpu_pct"], "mem_pct": None, "src": None}
        if mid and mach_fresh and mid in mach:
            h.update(mem_pct=round(mach[mid]["mem"]), src="host")
            if agent_only and (cpu := mach[mid].get("cpu")) is not None:
                h["cpu_pct"] = round(cpu)
        elif hid in qh and qh[hid].get("cores"):
            h.update(mem_pct=hs.get("mem_pct"), src="queue")
            h.update({k: qh[hid][k] for k in ("load", "disk_free_gb") if qh[hid].get(k) is not None})
            if hs.get("probe_age_s") is not None:
                h["probe_age_s"] = hs["probe_age_s"]
        elif hid == config.RENTED_HOST:
            h["src"] = "rented"
        if hs["cpu_pct"] is not None:
            sample = q["samples"][hid]["sample"]
            h.update(cores=sample["cores"], cpu_busy=sample["cpu_now"])
        h.update(shape.host_flags(hid, len(on), hs["cpu_pct"], shape.closed_rows((q or {}).get("closed"), ciq_closed), now))
        if mid:   # rule R125: one state for both views (shape.host_state; the Machines proxy uses it too)
            h.update(online=hs["online"], warn=hs["warn"], state_why=hs["why"])
        if hid == DISK_HOST and disk_now:
            h["disk"] = dict(disk_now)
        if hid in MAC_HOSTS:
            h["disk_latency"] = mac_disk_latency(hid, q, now)
        h.update(host_disk_metrics(hid, h.get("disk_latency"), disk_now))
        if health:
            report = host_health.get(hid, {"count": 0, "recent": []})
            h["attempt_health"] = dict(report, alert=report["count"] > ATTEMPT_THRESHOLD)
        hosts.append(h)
    if q:
        whole = (q.get("whole_session") or {}).get("host") if isinstance(q.get("whole_session"), dict) else None
        for h in hosts:
            h["whole_host"] = whole == h["id"]
    merges = None
    if LEDGER_OBJ.merged:
        last_pr, last_t = max(LEDGER_OBJ.merged.items(), key=lambda x: x[1])
        merges = {"last_24h": sum(1 for t in LEDGER_OBJ.merged.values() if now - t < 86400),
                  "last_1h": sum(1 for t in LEDGER_OBJ.merged.values() if now - t < 3600),
                  "last_pr": last_pr, "last_at": hhmm(last_t), "last_ago_s": int(now - last_t)}
    obj_reds = build_reds(now, land)
    S["built_reds"] = obj_reds
    obj_land = build_landings(now, land, merged_prs, options)
    obj_flow = build_flow(now, land, merged_prs, options, health)
    web_merges, obj_merges = web_remote.merge_summary(web_data, now, hhmm), {}
    for option in options:
        line = option["id"]
        obj_merges[line] = {"ledger": merges, "jobs": web_merges}.get(option["landing"])
        if option["landing"] != "pulls":
            continue
        numbers = obj_flow["numbers"].get(line)
        if numbers is None:
            continue
        last = obj_land[line]["last"]
        obj_merges[line] = {"last_1h": numbers["landed_1h"], "last_24h": numbers["landed_24h"],
                            "last_pr": last[0]["pr"] if last else None,
                            "last_sha": last[0]["sha"] if last else None,
                            "last_at": hhmm(last[0]["at"]) if last else None}
    obj = {
        "built_at": now, "date": config.local_time(now).date().isoformat(),
        "queue": {"at": q_at, "at_hms": hhmm(q_at, True), "err": q_err, "ok": q is not None, "bad_rows": (q or {}).get("bad_rows", 0)},
        "stations": shape.STATIONS,
        "queue_source": S.get("queue_source"),
        "jobs": jobs, "river": RIVER.update(now, jobs if q is not None else None, (agent_runs := inplace.latest()), health, q_at),
        "bottleneck": shape.bottleneck(jobs)[0],
        "belts": belts, "flow_window_s": FLOW.window_s(now),
        "landing": {T("{app}"): land, T("{app}_err"): land_err, T("{web}"): None},
        "projects": options,
        "run_urls": config.run_urls(projects),
        "merges": obj_merges,
        "verdicts": {option["id"]: (web_land_verdict(verdicts_for(option["id"], now), obj_land, now)
                                    if option["landing"] == "jobs" else verdicts_for(option["id"], now))
                     for option in options if option["batch"]},
        "late_rule": {"factor": shape.LATE_FACTOR, "min_s": shape.LATE_MIN_S},
        "hosts": hosts,
        "release": releases, "verified": S["verified"],
        "reds": obj_reds,
        "landings": obj_land,
        "flow": obj_flow, "merge_history": build_merge_history(now, merged_prs, (projects.get(T("{app}")) or {}).get("github"), options),
        "merge_history_since": flow.history_start(now), "page_v": PAGE_V, "agent_runs": agent_runs,
        # the page draws its own machines list when no Machines service answers, and reads the gate's numbers
        # again when a verdict is added
        "machines_service": S.get("machines_err") is None and bool(S.get("machines_at")),
        "gate_stamp": hashlib.sha1(repr(live_logs.history_stamp(config.GATE_ROOT)).encode()).hexdigest()[:12],
    }
    if attempt_summary is not None:
        obj["attempt_health"] = attempt_summary
    if q and q.get("merge_batch"):
        obj["merge_batch"] = q["merge_batch"]
    return dict(obj, prs=pr_view.rows(obj, now))


def replay_loop():
    """Test mode: serve recorded answers. Ages stay as recorded; the clock fields move to now."""
    snaps = [json.load(open(p)) for p in REPLAY]
    while True:
        with LOCK:
            i = S.setdefault("replay_i", 0) % len(snaps)
        obj = {"projects": project_options(), **snaps[i]}
        obj.pop("open_prs", None)
        obj.pop("open_not_ready", None)
        now = time.time()
        shift = now - obj["built_at"]
        obj["built_at"] = now
        obj["page_v"] = PAGE_V
        if obj.get("merge_history_since") is not None:
            obj["merge_history_since"] += shift
        for part in ("reds", "flow", "merge_history", "river"):  # red and flow times move with the clock too, so ages stay as recorded
            if obj.get(part):
                obj[part] = shape.shift_times(obj[part], shift)
        obj["queue"] =dict(obj["queue"], at=obj["queue"]["at"] + shift if obj["queue"].get("at") else None,
                            at_hms=hhmm(obj["queue"]["at"] + shift, True) if obj["queue"].get("at") else None)
        publish_snapshot(obj)
        time.sleep(0.5)


def publish_snapshot(obj):
    obj["hosts"] = shape.order_display_hosts(obj.get("hosts") or [], host_rules(), config.HOME_HOST,
                                             host_order=config.HOST_ORDER)
    body = json.dumps(obj, separators=(",", ":")).encode()
    paused_jobs = [
        {"id": job["k"], "label": job["label"], "host": config.HOST_NAMES.get(job.get("host"), job.get("host")),
         "ran_s": job["ran_s"]}
        for job in obj["jobs"] if job["state"] == "running" and job.get("paused")
    ]
    paused_jobs.sort(key=lambda row: (-row["ran_s"], row["id"]))
    with LOCK:
        S.update(built=body, paused_jobs=paused_jobs,
                 overflow=shape.overflow_row(obj, S.setdefault("overflow_slots", {}), time.time()))


def publish():
    publish_snapshot(build())


def river_recent(now):
    """Fold in the runs that ended in the last few minutes from heavy's job log: a job shorter than one queue answer
    never shows as running, and without this it reached the river only on the next restart."""
    try:
        RIVER.warm(river_history(now, 5 * 60, now)["runs"], now)
    except Exception as e:
        log("river recent:", repr(e))


def build_loop():
    recent_at = 0.0
    while True:
        WAKE.clear()
        now = time.time()
        if now - recent_at >= RIVER_RECENT_EVERY:
            recent_at = now
            river_recent(now)
        try:
            publish()
            err = None
        except Exception as e:
            log("build:", repr(e))
            err = {"at": time.time(), "err": repr(e)[:300]}
        with LOCK:
            S["build_err"] = err
        with BUILT:
            S["built_n"] = S.get("built_n", 0) + 1
            BUILT.notify_all()
        WAKE.wait(QUEUE_EVERY)
        time.sleep(0.1)       # let a burst of job files settle into one build


def served():
    """The last snapshot plus served_at and build_err, so the page ages a body the build loop could not replace (F1)."""
    with LOCK:
        body, err = S["built"], S.get("build_err")
    extra = json.dumps({"served_at": time.time(), **({"build_err": err} if err else {}), "fleet": fleet_state()},
                       separators=(",", ":")).encode()
    return extra if body.strip() == b"{}" else body[:-1] + b"," + extra[1:]


# ---------------- HTTP ----------------
_VERDICTS = {}
GATE_DEFAULT_REPO = config.gate_default_repo()   # read once, as the projects are: the list is built every second


def logs_rows():
    """The Logs page's list: live_logs.listing() with each log's verdict and code from the last 30 days of verdicts,
    the default repository under its own name, and for a check that ended before its gate's verdict its exit code."""
    rows = live_logs.listing(config.GATE_ROOT)
    stamp = live_logs.history_stamp(config.GATE_ROOT)
    if _VERDICTS.get("stamp") != stamp:      # read the history again only when a verdict was added
        _VERDICTS.update(stamp=stamp, map=gate_stats.log_verdicts(gate_stats.read(config.GATE_ROOT, since=time.time() - 30 * gate_stats.DAY)))
    verdicts = _VERDICTS["map"]
    for row in rows:
        row["verdict"], row["code"] = verdicts.get(row["name"], (None, None))
        row["live"] = row["live"] and row["verdict"] is None     # a check with a verdict has ended
        row["exit"] = live_logs.ended(row["name"], row["bytes"], config.GATE_ROOT) if row["verdict"] is None else None
        row["live"] = row["live"] and row["exit"] is None        # and so has one whose last line is its exit code
        row["repo"] = row["repo"] or GATE_DEFAULT_REPO
    return rows


def page_json(value):
    return json.dumps(value, separators=(",", ":")).replace("<", r"\u003c")


LOGS_PAGE = (Path(HERE) / "logs.html").read_bytes()
GATE_PAGE = (Path(HERE) / "gate.html").read_bytes()
UI_CSS = (Path(HERE) / "ui.css").read_bytes()
CHART_KIT = (Path(HERE) / "chart-kit.js").read_bytes()
# what the Gate and Logs pages are made of: a tab opened before a new version reloads when this changes
LIVE_V = hashlib.sha1(LOGS_PAGE + GATE_PAGE + UI_CSS + CHART_KIT).hexdigest()[:12]
PAGE = (Path(HERE) / "page.html").read_text(encoding="utf-8")


def project_options(projects=None):
    projects = config.PROJECTS if projects is None else projects
    colors, adapters = config.project_palette(projects), {T("{app}"): "ledger", T("{web}"): "jobs"}
    options = []
    for line, project in projects.items():
        settings = project.get("release") or {}
        branches = list(dict.fromkeys(branch for _, branch in config.pr_sources(project).values()))
        batch = (kind := project.get("type", "batch")) == "batch" and (bool(project.get("github") and (project.get("batch") or project.get("engine_batch"))) or (line == T("{web}") and WEB_LAND is not None))
        options.append({
            "id": line, "name": config.project_name(line, project), "color": colors[line], "branch": project.get("branch"), "type": kind,
            "landing": adapters.get(line) or ("pulls" if branches else None), "pr_branches": branches, "batch": batch,
            "release": bool(settings.get("live")), "ci_runs_release": settings.get("ci_runs_release") is True,
        })
    return options


PAGE = PAGE.replace("/*@NAMES*/null", page_json(site_names.with_cases()), 1)   # neutral -> real names (the site file's names)
PAGE = PAGE.replace("/*@CLOSURE_SOURCE*/null", page_json(config.CLOSURE_SOURCE), 1)
PAGE = PAGE.replace("/*@HOME_HOST*/null", page_json(config.HOME_HOST), 1)
PAGE = PAGE.replace("/*@HOST_ICONS*/{}", page_json(config.HOST_ICONS), 1)
PAGE = PAGE.replace('/*@CLOCK*/{"zone":"UTC","label":"UTC"}', page_json(config.CLOCK), 1)
PAGE = PAGE.replace("/*@RUN_URL*/{}", page_json(config.run_urls(config.PROJECTS)), 1)
PAGE_V = hashlib.sha1(PAGE.encode()).hexdigest()[:12]   # an open tab reloads when this changes
PAGE = PAGE.replace("/*@PV*/''", json.dumps(PAGE_V), 1)
# Machines page inside the tab: its own Minimal/Detailed control and title move to the outer bar (the outer page
# calls its setMode() and reads its #summary); one column on a phone. Opened on its own, the page is unchanged.
EMBED = (b'<style>html.cif-embed .pagehead{display:none!important}html.cif-embed body{background:#0e0f12}'
         b'@media(max-width:600px){html.cif-embed .row{grid-template-columns:minmax(0,1fr)!important}}'
         # rule R134: the memory gauge stays inside its card; the less important memory text goes first
         b'.hl>div:first-child{min-width:0;overflow:hidden;flex:1 1 auto}.core{container-type:inline-size}'
         b'@container (max-width:330px){.ramM .cs{display:none}}@container (max-width:250px){.ramM .cf{display:none}}'
         # an offline machine: how long it has been offline, in its header; its stale numbers grey
         b'.cif-off{color:#ff5e57;font-weight:700;font-size:13px;white-space:nowrap;font-variant-numeric:tabular-nums}'
         b'.cif-warn{color:#f5b83d}.off-row .card{opacity:.32!important;filter:grayscale(1)}'
         # rule R112/R113: "offline" is a static icon; its tooltip (hover, focus, tap) has the words
         b'.cif-off{display:inline-flex;align-items:center;gap:5px;position:relative}'
         b'.cif-ic{display:inline-grid;place-items:center;width:20px;height:20px;border-radius:5px;cursor:help;outline:none}'
         b'.cif-ic:focus-visible{box-shadow:0 0 0 2px #e9ebef}.cif-ic svg{width:15px;height:15px;fill:none;stroke:currentColor;'
         b'stroke-width:2.1;stroke-linecap:round;stroke-linejoin:round}'
         b'.cif-ic[data-tip]:hover::after,.cif-ic[data-tip]:focus::after{content:attr(data-tip);position:absolute;left:0;top:calc(100% + 6px);'
         b'z-index:50;background:#2a2d35;border:1px solid #3d414c;color:#e9ebef;font:500 13px/1.35 system-ui,sans-serif;padding:5px 8px;'
         b'border-radius:6px;white-space:nowrap;box-shadow:0 6px 18px #000b;pointer-events:none}</style>'
         b'<script>if(window.top!==window)document.documentElement.classList.add("cif-embed")</script>')
# runs after the page's own script: wraps its render() (a global function) to add the two fixes above
EMBED_JS = b"""<script>(function(){
const GB=1073741824,bt=b=>b>=GB?(b/GB).toFixed(b>=10*GB?0:1)+" GB":Math.round(b/1048576)+" MB";
const dur=s=>{s=Math.max(0,Math.floor(s));const d=Math.floor(s/86400),h=Math.floor(s%86400/3600),m=Math.floor(s%3600/60);return (d?d+" d ":"")+(d||h?h+" h ":"")+m+" m"};
const OFF='<path d="m3 3 18 18"/><path d="M8.7 16.3a4.8 4.8 0 0 1 6.6 0M5.2 12.8a9.8 9.8 0 0 1 4.6-2.5M18.8 12.8a9.8 9.8 0 0 0-2.1-1.6M2 9.3a14.6 14.6 0 0 1 4-2.6M22 9.3A14.6 14.6 0 0 0 10.6 5.6M12 20h.01"/>';
const WARN='<path d="m21.73 18-8-14a2 2 0 0 0-3.48 0l-8 14A2 2 0 0 0 4 21h16a2 2 0 0 0 1.73-3"/><path d="M12 9v4"/><path d="M12 17h.01"/>';
const clock=/*@CLOCK*/null;
const at=t=>new Date(t*1000).toLocaleString("en-GB",{timeZone:clock.zone,month:"short",day:"numeric",hour:"2-digit",minute:"2-digit"})+" "+clock.label;
if(typeof render!=="function")return;const r0=render;
render=function(H){r0(H);for(const h of H||[]){const el=document.getElementById("r-"+h.id),n=h.now;if(!el||!n||!n.host)continue;
 const m=el.querySelector(".ramM");if(m&&n.ram_total){const fr=Math.max(0,n.ram_total-n.ram_used);
  m.innerHTML=Math.round(100*n.ram_used/n.ram_total)+"%<span class=cf> \\u00b7 "+bt(fr)+" free</span>"+(n.swap_total?"<span class=cs> \\u00b7 swap "+bt(n.swap_used||0).replace(/ GB$/,"")+"/"+bt(n.swap_total)+"</span>":"");
  m.title=Math.round(100*n.ram_used/n.ram_total)+"% used \\u00b7 "+bt(fr)+" free"+(n.swap_total?" \\u00b7 swap "+bt(n.swap_used||0)+" of "+bt(n.swap_total):"")}
 let b=el.querySelector(".cif-off:not(.cif-warn)");
 // rule R125: online comes from the shared host state; a failing probe or a silent stats agent is a warning
 let w=el.querySelector(".cif-warn");const W=(h.cif&&h.cif.warn)||[];
 if(h.online&&W.length){if(!w){w=document.createElement("span");w.className="cif-off cif-warn";el.querySelector(".rowhead h2").after(w);
   w.innerHTML='<span class="cif-ic" tabindex="0" role="img"><svg viewBox="0 0 24 24" aria-hidden="true">'+WARN+'</svg></span><span class="cif-d"></span>'}
  const wt="Online \\u{2014} "+W.join("; ");w.firstChild.setAttribute("aria-label",wt);w.firstChild.dataset.tip=wt;w.lastChild.textContent=W[0].split(/[:;]/)[0];
  if(n.cif_numbers==="queue"){const c=n.conn||[],t=c.length?c[c.length-1][0]:null;
   el.querySelector(".sub").textContent=n.host+" \\u00b7 CPU and memory from the CI queue"+(t?" \\u00b7 other numbers from its last report, "+at(t):"")}}
 else if(w)w.remove();
 if(h.online){if(b)b.remove();continue}
 const c=n.conn||[],t=c.length?c[c.length-1][0]:null;   // the last report: the newest connectivity sample it sent
 if(!b){b=document.createElement("span");b.className="cif-off";el.querySelector(".rowhead h2").after(b);
  b.innerHTML='<span class="cif-ic" tabindex="0" role="img"><svg viewBox="0 0 24 24" aria-hidden="true">'+OFF+'</svg></span><span class="cif-d"></span>'}
 const tip="Offline \\u{2014} "+(t?"for "+dur(Date.now()/1000-t)+", since "+at(t):"no report yet");
 b.firstChild.setAttribute("aria-label",tip);b.firstChild.dataset.tip=tip;b.lastChild.textContent=t?dur(Date.now()/1000-t):"";
 el.querySelector(".sub").textContent=(t?"since "+at(t)+" \\u00b7 ":"")+n.host+" \\u00b7 "+(n.model||n.os||"")+" \\u00b7 numbers are from its last report"}};
if(typeof last!=="undefined"&&last.length)render(last)})();</script>"""
EMBED_JS = EMBED_JS.replace(b"/*@CLOCK*/null", page_json(config.CLOCK).encode(), 1)
MACHINES_PAGE = (Path(HERE).parent / "machines/index.html").read_bytes()
MACHINES_EMBED = (MACHINES_PAGE.replace(b'fetch("/api"', b'fetch("/machines/api"')
                  .replace(b"</head>", EMBED + b"</head>", 1)
                  .replace(b"</body>", EMBED_JS + b"</body>", 1))


def machines_state(api, now=None):
    """rule R125/R126: the Machines page's answer with the host state the Factory view uses: the same
    shape.host_state() on the same queue answer and job times; only the stats agent flag is the page's live one."""
    now = time.time() if now is None else now
    with LOCK:
        q, seen, disk_now = S["queue"], dict(S.get("job_seen") or {}), S.get("disk")
        paused_jobs, overflow = S.get("paused_jobs", []), S.get("overflow")
    ids = {mid: hid for hid, _, mid in HOSTS if mid}
    rules, caps = host_rules(), read_json(config.CIQ / "capabilities.json")
    states = {hid: shape.machine_state(h, hid, q, rules, caps, seen, now)
              for h in api.get("hosts") or [] if (hid := ids.get(h.get("id")))}
    merged = shape.machines_merge(api, states, ids)
    merged.update(paused_jobs=paused_jobs, overflow=overflow)
    for h in merged["hosts"]:
        hid = ids.get(h.get("id"))
        if hid in MAC_HOSTS:
            h["disk_latency"] = mac_disk_latency(hid, q, now)
        h.update(host_disk_metrics(hid, h.get("disk_latency"), disk_now))
    return dict(merged, hosts=shape.order_display_hosts(merged["hosts"], rules, config.HOME_HOST, ids, config.HOST_ORDER))


class H(BaseHTTPRequestHandler):
    server_version = "ci-factory/1"

    def log_message(self, *a):
        pass

    def send(self, code, body, ctype="text/html; charset=utf-8", extra=None):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def proxy(self, path):
        try:
            with urllib.request.urlopen(MACHINES + path, timeout=5) as r:
                return r.status, r.read(), r.headers.get("Content-Type", "text/html")
        except Exception as e:
            return None, str(type(e).__name__), None

    def do_GET(self):
        p = self.path.split("?", 1)[0]
        if p in ("/", "/index.html", "/factory/api"):
            PROBES.watched()
        if p in ("/", "/index.html"):
            page = PAGE.replace("<!--@FLEET-->", fleet_line(fleet_state()), 1)
            return self.send(200, page.replace("/*@DATA*/null", served().decode().replace("</", "<\\/")).encode())
        if p == "/factory/api":
            return self.send(200, served(), "application/json")
        if p == "/factory/river":
            return self.send(*river.answer(self.path.partition("?")[2], time.time(), river_history), "application/json")
        if p == "/machines":
            return self.send(301, b"", extra={"Location": "/machines/"})
        if p == "/machines/":
            return self.send(200, SAMPLE_MACHINES if REPLAY else MACHINES_EMBED)
        if p in ("/machines/api", "/api") and REPLAY:
            return self.send(404, b'{"error":"not part of the sample"}', "application/json")
        if p in ("/machines/api", "/api"):
            code, body, ctype = self.proxy("/api")
            if code is None:
                return self.send(502, b'{"error":"machines page not answering"}', "application/json")
            if code == 200:
                try:
                    body = json.dumps(machines_state(json.loads(body)), separators=(",", ":")).encode()
                except Exception as e:   # keep the page's own answer
                    log("machines merge:", repr(e))
            return self.send(code, body, ctype)
        if p == "/replay/next" and REPLAY:
            with LOCK:
                S["replay_i"] = S.get("replay_i", 0) + 1
                i = S["replay_i"] % len(REPLAY)
            time.sleep(0.7)  # the replay loop publishes the next answer within 0.5 s
            return self.send(200, ("%d\n" % i).encode(), "text/plain")
        if p == "/healthz":
            return self.send(200, b"ok\n", "text/plain")
        if p == "/logs":
            return self.send(200, LOGS_PAGE)
        if p == "/gate":
            return self.send(200, GATE_PAGE)
        if p == "/factory/ui.css":
            return self.send(200, UI_CSS, "text/css; charset=utf-8")
        if p == "/factory/chart-kit.js":
            return self.send(200, CHART_KIT, "text/javascript; charset=utf-8")
        if p == "/factory/gate":
            body = gate_stats.answer(self.path.partition("?")[2], root=config.GATE_ROOT, default=config.gate_default_repo())
            return self.send(200, json.dumps(body, separators=(",", ":")).encode(), "application/json")
        if p == "/factory/logs":
            return self.send(200, json.dumps({"logs": logs_rows()}, separators=(",", ":")).encode(), "application/json")
        if p == "/factory/stream":
            return self.stream_page()
        if p == "/factory/live":
            return self.stream_live()
        if p == "/factory/logs/stream":
            return self.stream_log(urllib.parse.parse_qs(self.path.partition("?")[2]).get("name", [""])[0])
        return self.send(*factory_static.response(p))

    def event_stream(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()

    def stream_page(self):
        """Server-sent events: the page object (as /factory/api answers it) each time the build loop makes a new one,
        and a comment every 15 s so a proxy or a sleeping laptop sees the line alive."""
        self.event_stream()
        seen = -1
        try:
            while True:
                PROBES.watched()
                with BUILT:
                    if S.get("built_n", 0) == seen:
                        BUILT.wait(15)
                    n = S.get("built_n", 0)
                if n == seen:
                    self.wfile.write(b": alive\n\n")
                else:
                    seen = n
                    self.wfile.write(b"data: " + served() + b"\n\n")
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            return

    def stream_live(self):
        """Server-sent events for the Gate and Logs pages: `version` first (the pages' code, so a tab left open
        over a new version reloads itself), `gate` when a verdict is added to a history.jsonl, `logs` with the log
        list when a check log starts, grows or ends. Checked every second; `: alive` every 15 s."""
        self.event_stream()
        last_gate, last_logs, quiet = None, None, 0.0
        try:
            self.wfile.write(b"event: version\ndata: " + LIVE_V.encode() + b"\n\n")
            while True:
                gate = live_logs.history_stamp(config.GATE_ROOT)
                rows = logs_rows()
                logs = [(r["name"], r["bytes"], r["live"], r["verdict"], r["exit"]) for r in rows]
                sent = False
                if gate != last_gate:
                    if last_gate is not None:
                        self.wfile.write(b"event: gate\ndata: {}\n\n")
                        sent = True
                    last_gate = gate
                if logs != last_logs:
                    self.wfile.write(b"event: logs\ndata: " + json.dumps({"logs": rows}, separators=(",", ":")).encode() + b"\n\n")
                    last_logs, sent = logs, True
                quiet = 0.0 if sent else quiet + 1
                if quiet >= 15:
                    self.wfile.write(b": alive\n\n")
                    quiet = 0.0
                self.wfile.flush()
                time.sleep(1)
        except (BrokenPipeError, ConnectionResetError, OSError):
            return

    def stream_log(self, name):
        path = live_logs.find(name, config.GATE_ROOT)
        if path is None:
            return self.send(404, b'{"error":"no such log"}', "application/json")
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        if self.command == "HEAD":
            return
        self.close_connection = True

        def write(data):
            self.wfile.write(data)
            self.wfile.flush()
        live_logs.stream(path, write)

    do_HEAD = do_GET


def start(*loops):
    for f in loops:
        threading.Thread(target=f, daemon=True, name=f.__name__).start()


def heavy_ran():
    """True once this home has Heavy state to read: heavy's job log, the jobs.log.1 that a rotation renames it to
    until the next job starts a new one, or the ciq socket."""
    return any(os.path.exists(path) for path in (HEAVY_LOG, HEAVY_LOG + ".1", CIQ_SOCK))


def fleet_state():
    """The one place that tells the page's fleets apart. "sample": recorded answers (REPLAY). "live": Heavy state to
    read, where a missing queue answer is an error the page shows. "new": an installed routing or system file and no
    job logged yet. "empty": neither, so nothing is configured and a missing queue is no error."""
    if REPLAY:
        return "sample"
    if heavy_ran():
        return "live"
    installed = os.path.join(config.fleet_config.LIVE_DIR, "routing.json")
    return "new" if config.site_config.system().installed_first(installed) else "empty"


def sample_command():
    return "python3 %s --sample" % os.path.relpath(os.path.join(HERE, "server.py"))


def fleet_line(state):
    """What the page shows above its tabs' views: the sample's one line, the one line of a new fleet, the empty state
    in place of the views, or nothing for a live fleet."""
    if state == "sample":
        return '<p class="fleet">%s</p>' % SAMPLE_NOTE
    if state == "new":
        return '<p class="fleet">%s Sample fleet: <code>%s</code></p>' % (EMPTY_NOTE, html.escape(sample_command()))
    if state == "empty":
        return EMPTY_PAGE % html.escape(sample_command())
    return ""


READERS = (queue_loop, hosts_loop, probes_loop, disk_loop, attempts_loop, inplace_loop, slow_loop)


def readers_when_heavy_runs():
    """A home where Heavy never ran has nothing to read: start the readers when its first state appears."""
    while not heavy_ran():
        time.sleep(5)
    log("Heavy state found: reading the queue, hosts and jobs")
    start(*READERS)


class Server(ThreadingHTTPServer):
    daemon_threads = True

    def server_bind(self):
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]


def main(argv=None):
    parser = argparse.ArgumentParser(allow_abbrev=False, description="Heavy Factory dashboard: hosts, jobs and PR gates in a browser. "
                                     "For a sample fleet with no setup, add --sample.")
    parser.add_argument("--host", default=config.listen_host(), help="address to bind (default: %(default)s)")
    parser.add_argument("--port", type=int, default=PORT,
                        help="port to listen on (default: %(default)s; the PORT variable changes it)")
    parser.add_argument("--sample", action="store_true",
                        help="serve the recorded sample fleet of examples/demo, and read no live data")
    args = parser.parse_args(argv)
    host, port = args.host, args.port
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
