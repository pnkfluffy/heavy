#!/usr/bin/python3
"""ciq: the one queue for your job hosts and the overflow providers (overflow.py).

Each heavy client holds a connection for the life of its job. A local worker job on a Mac
stays counted after disconnect until the runner stops. The queue keeps
waiting jobs in the configured lane order with age promotion and answers two
questions for a client: "may I take this host now?" and "may I go to an overflow provider now?".

    ciq.py --help             print this help
    ciq.py serve              run the queue (launchd)
    ciq.py status [--json]    print the live table
    ciq.py mode [MODE]        show or set the mode: off | shadow | order (no set when policy.json is the site link)
    ciq.py close HOST --reason TEXT [--for MINUTES]   no new start on HOST for any caller or lane (default 30 min)
    ciq.py open HOST          end a close at once (a close also ends by itself at its --for time)
    ciq.py export --out FILE [--live]     the state that a move to another host carries
    ciq.py import FILE [--dry-run] [--policy-merge FILE] [--rehearsal]
    ciq.py move-check FILE [--wait S]     after the move: is every job of the export known to the new queue?

Python 3.9, standard library only.
"""
import asyncio
import collections
import datetime
import fcntl
import hashlib
import json
import math
import os
import re
import signal
import socket
import stat
import struct
import sys
import time

import ciq_move
import ciq_rules
import ciq_site
import overflow
import sampler

AGENT_HOME_HOST = ciq_site.agent_home()
HOME_RULE = AGENT_HOME_HOST + "_rule"                 # the room cause of its runner reserve and overflow rule
MAC_WORK_HOSTS = {*ciq_site.get("hosts.minis"), ciq_site.get("hosts.legacy_caller")} - {AGENT_HOME_HOST}


def memory_number(value):
    try:
        return type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        return False


def reported_guard(report, key, label, allow_empty=False):
    if not isinstance(report, dict) or key not in report:
        return None
    checks = report[key]
    if not isinstance(checks, list) or (not checks and not allow_empty):
        return label + ": checks unavailable"
    for check in checks:
        if not isinstance(check, list) or len(check) != 4:
            return label + ": invalid check"
        op, value, limit, why = check
        if op not in ("lt", "gt", "eq") or not memory_number(limit) or not isinstance(why, str) or not why:
            return label + ": invalid check"
        if not memory_number(value):
            return why
        if ((op == "lt" and value < limit) or (op == "gt" and value > limit)
                or (op == "eq" and value == limit)):
            return why
    return None


def reported_memory_guard(report):
    return reported_guard(report, "memory_guard", "memory guard")


def reported_disk_guard(report):
    return reported_guard(report, "disk_guard", "disk gate", allow_empty=True)


REAL_HOME = ciq_site.REAL_HOME
BASE = os.environ.get("CIQ_DIR") or os.path.join(REAL_HOME, ".local", "share", "ciq")
SOCK = os.environ.get("CIQ_SOCK") or os.path.join(BASE, "ciq.sock")
POLICY = os.path.join(BASE, "policy.json")
LOG = os.path.join(BASE, "ciq.jsonl")
STATUS = os.path.join(BASE, "status.json")
CAPS = os.path.join(BASE, "capabilities.json")    # the capability state per host (Queue.caps_track)
STATE = os.path.join(BASE, "state.json")
OVERFLOW_PASSES = os.path.join(BASE, "overflow-passes.jsonl")   # overflow_trace.passes
MOVED = os.path.join(BASE, "MOVED")              # the queue of this folder moved to another host: no start here
CLOSED = os.path.join(BASE, "closed.json")        # hosts closed for new starts (ciq close/open)          # running jobs and room counters (Queue.state_dump)
# heavy's own record of each client: {pid, queued_at, worker_limit_job, state}. Read only.
HEAVY_STATE = os.environ.get("CIQ_HEAVY_STATE") or os.path.join(REAL_HOME, ".local", "share", "compute-router", "queue-state")
try:
    with open(os.path.join(os.path.dirname(os.path.realpath(__file__)), "COMMIT")) as _stream:
        COMMIT = _stream.read().strip()
except OSError:
    COMMIT = "dev"
# Queue protocols served (lowest, highest). 2: the pass reply has no CPU placement turns.
# 3: CPU placement turns (`placement`, `take_turn`). A peer that is older gets the older path, never a refusal.
PROTO = (2, 3)
SECOND_QUEUE_S = 60       # another queue that holds SOCK for this long ends this one (Server.keep_socket)


def chosen_proto(offer):
    """The protocol for a client that offers `offer` (its highest). No offer: a client from before the number."""
    if isinstance(offer, bool) or not isinstance(offer, int):
        return PROTO[0]
    return max(PROTO[0], min(offer, PROTO[1]))


# Infer the supported protocols when a release predates explicit version numbers.
    # Protocol 3 adds CPU placement turns. Older queues can only offer protocol 2.
def ciq_proto_of(text):
    """(lowest, highest) protocol that a CIQ release's ciq.py serves."""
    if found := re.search(r"^PROTO = \((\d+), (\d+)\)", text, re.M):
        return int(found.group(1)), int(found.group(2))
    return (3, 3) if re.search(r"^    def take_turn\(", text, re.M) else (2, 2)


def router_proto_of(text):
    """(lowest, highest) queue protocol that a router release's heavy.py works with."""
    if found := re.search(r"^CIQ_PROTO = \((\d+), (\d+)\)", text, re.M):
        return int(found.group(1)), int(found.group(2))
    if "ciq_proto() >= 3" in text:
        return 2, 3
    return (3, 3) if "host requires CIQ CPU placement" in text else (2, 3)


def pair_problem(ciq_text, heavy_text):
    """None when heavy works with the protocol that this CIQ release's client speaks; else the refusal and the order."""
    speaks = ciq_proto_of(ciq_text)[1]
    low, high = router_proto_of(heavy_text)
    if low <= speaks <= high:
        return None
    if speaks < low:
        fix = ("roll the router back first to a release that takes protocol %d, then this CIQ; or deploy a CIQ that "
               "speaks %d" % (speaks, low))
    else:
        fix = "deploy a router that takes protocol %d first, then this CIQ" % speaks
    return ("unsupported pair: this CIQ speaks protocol %d, the live router takes %d-%d. Order: deploy CIQ before "
            "the router, roll back the router before CIQ. Now: %s" % (speaks, low, high, fix))

# Reply and status field `overflow`: the queue owns the overflow rule. heavy takes an overflow go only from a reply
# with this value.
OVERFLOW = "queue"

DEFAULT_POLICY = {
    "mode": "shadow",                # off | shadow | order
    # Lane values are wait targets. lane_priority.order sets the default rank.
    "lanes": {"hotfix": 0, "gate": 60, "revert": 60, "release": 120, "work": 300, "batch": 900},
    "fresh_s": 45,                   # a waiter's report older than this cannot hold a mini from a later job
    "grant_s": 30,                   # a turn that is not taken in this time counts as a failed grant
    "failed_grants": 2,
    "cooldown_s": 60,
    # room: hourly counters in status.json `room`, kept for keep_h hours.
    "room": {"keep_h": 24},
    "placement": {"late_after_s": 300, "warmup_s": 60, "overcommit": 1.15, "need_cap_by_lane": {}},
    # One lane order on every host: the merge path, then agent work. Work on linux1 does not wait
    # for it (Queue.home_work).
    "lane_priority": {"order": ["hotfix", "revert", "gate", "release", "batch", "work"]},
    # co_streams {project: [batch id prefix, ...]}: batches of these streams of one project may share its one turn, at
    # most one batch id for each stream in a turn (ciq_rules.batch_admits). {} = off.
    # stream_prefer_hosts {batch id prefix: [host, ...]}: soft host preference for jobs of a merge-batch stream.
    # When a preferred host fits now and no browser/exclusive job is running or waiting there, turn_host() picks it
    # first (up to two parts of the batch); when offline, closed, full, or busy with browser work, other hosts run at
    # once. {} = off.
    "merge_batch": {"max_parallel_projects": 1,
                    "co_streams": {"web": ["web-unit-batch-", "web-batch-tip-core-"]},
                    "stream_prefer_hosts": {"web-unit-batch-": ["laptop"]}},
    # turns: one turn per host is not a setting (Queue.turn_refusal).
    "turns": {"backfill": False},
    # A rerun of a failed test that says "on" goes first in its lane and keeps its merge batch only
    # when this is true; else it is a shadow rerun. No default enables on.
    "rerun_on": False,
    # restore: running jobs and the room counters are saved in STATE and loaded after a
    # restart. A restored job leaves when a fresh sample of its mini no longer lists it (after gone_after_s), or after
    # max_s on a mini without samples.
    "restore": {"enabled": True, "gone_after_s": 30, "max_s": 1800},
    "log_max_mb": 64,
    # overflow_trace: the record of each overflow decision, so that a later engine can be
    # compared with this one. log: an `overflow_decision` row in the queue log for each job whose decision (go, reason
    # kind) changes. passes: the inputs of each pass whose inputs or decision changed, in OVERFLOW_PASSES (two files of
    # passes_max_mb / 2 each). It changes no decision and no reply. enabled false = off.
    "overflow_trace": {"enabled": True, "log": True, "passes": True, "passes_max_mb": 64},
    # overflow_providers: the overflow providers and their rule (overflow.py).
    #   order [provider id, ...]; no paid start: only a funding source whose receipt check asks
    #   price 0 funds a start;
    #   providers {id: {plugin {module, path}, config (the plugin's private config file), label,
    #                   limits {day_starts {open_at, close_under, sample_max_age_s}}}}: the funding list and
    #   the availability samples come from the plugin (overflow.py, plugin loading); a plugin with no valid answer = no go;
    #   rules [{provider, shapes, lanes {lane: seconds}, when, job}]: measured batch delay starts at eligibility.
    # Empty (the default) = no overflow provider: no job gets an overflow go.
    "overflow_providers": {},
    # The sampler (sampler.py): one ssh session to each of `minis` runs heavy's runner
    # `cr_remote.py sample`. Off by default.
    "sampler": False,
    "minis": list(ciq_site.get("hosts.minis")),
    "sampler_every_s": 2,
    # Limits for a shared mini (sampler.py): {"<mini>": {"max_self_pct": 2.0, "max_other_cpu": 4.0,
    # "pause_s": 600, "every_s": 5}}. A mini with no entry has no limit.
    "sampler_limits": {},
    # fit.sample_max_age_s: an older sample of the sampler is "no sample".
    "fit": {"sample_max_age_s": 10},
}
SHAPE = re.compile(r"[0-9][0-9a-f.\-]*")
# A refusal with one of these causes is a rule of the old admission code, not a full mini.
POLICY_WHY = ("policy",)
ROOM_RESOURCE_DENIALS = ("closed", "disk", "mem", "part_cap")


def true_submitted(message, now):
    """The earliest queue time of a client: what it says, or what heavy wrote for the same pid and job.

    A client that says hello again after this service restarts can give a later time than its real one."""
    claimed = number(message.get("submitted_at")) or now
    try:
        state = ciq_move.read_json(os.path.join(HEAVY_STATE, "%d.json" % int(message.get("pid"))))
        queued = float(state.get("queued_at"))
        if state.get("worker_limit_job") == message.get("id") and 0 < queued <= now:
            return min(claimed, queued)
    except (AttributeError, OSError, ValueError, TypeError):
        pass
    return claimed


def work_home_closed(path=None):
    path = path or os.path.join(REAL_HOME, ".config", "compute", "temporary-hosts.json")
    try:
        with open(path) as stream:
            overlay = json.load(stream)
        if not overlay.get("enabled") or overlay.get("work_admission_state") != "closed":
            return False
        expires = overlay.get("expires")
        return not expires or datetime.datetime.now().astimezone() < datetime.datetime.fromisoformat(expires)
    except FileNotFoundError:
        return False
    except (OSError, AttributeError, TypeError, ValueError):
        return True


def load_policy(path=POLICY, good=None, start=False):
    """DEFAULT_POLICY with the file merged over it; no file: the defaults. Raises OSError or ValueError when the file
    is there but cannot be read or is not a JSON object (a dangling link included). With `good`, the service's copy of
    the last file that loaded, a missing file raises too; at a start the copy is loaded instead of raising."""
    policy = json.loads(json.dumps(DEFAULT_POLICY))
    try:
        if not os.path.lexists(path):
            if good and os.path.lexists(good):
                raise FileNotFoundError(path)
            return policy
        with open(path) as stream:
            data = json.load(stream)
        if not isinstance(data, dict):
            raise ValueError("policy is not a JSON object")
    except (OSError, ValueError):
        if not start:
            raise
        return load_policy(good)
    try:
        if good:
            ciq_move.write_json(good, data)
    except OSError:
        pass                 # a full disk must not block a policy that loaded; the next good load writes the copy
    for key, value in data.items():
        if ciq_rules.deleted_top_key(key):
            continue
        if isinstance(value, dict) and isinstance(policy.get(key), dict):
            policy[key].update(value)
        else:
            policy[key] = value
    return policy


def number(value):
    """A finite number >= 0, or None."""
    if isinstance(value, bool):
        return None
    try:
        value = float(value)
    except (OverflowError, TypeError, ValueError):
        return None
    return value if value == value and 0 <= value < float("inf") else None


WINDOW_START = {"open": False, "day": None, "at": None, "why": "no value yet"}   # a day window before its first count
LEASE_EVENT = "_project_lease"       # op event `<provider>_project_lease`: a project lease receipt of a provider


def overflow_inputs(facts):
    """The digest of a pass's overflow inputs: it joins a queue log row to its row in OVERFLOW_PASSES."""
    return hashlib.sha256(json.dumps(facts, sort_keys=True, default=str).encode()).hexdigest()[:16]


PLACEMENT_WINDOW_S = 45
PLACEMENT_BUCKET_S = 5
CpuReading = collections.namedtuple("CpuReading", "at busy jobs")
CpuRoom = collections.namedtuple("CpuRoom", "free measured warmup occupied")


class SampleStore(dict):
    """Queue.samples: mini -> (receive time, last sample line). It also keeps the CPU busy of each mini's recent
    samples, so CPU placement reads the recent samples, not one."""
    KEEP = 64

    def __init__(self, *args, **kwargs):
        super().__init__()
        self.busy = {}               # mini -> deque of CPU readings
        self.update(*args, **kwargs)

    def __setitem__(self, host, value):
        super().__setitem__(host, value)
        try:
            at, data = value
            busy, cores = number((data or {}).get("cpu_busy")), number((data or {}).get("cores"))
            stamp = number((data or {}).get("t")) or number(at)
        except (TypeError, ValueError, AttributeError):
            return
        if busy is None or not cores or stamp is None:
            return
        rows = self.busy.setdefault(host, collections.deque(maxlen=self.KEEP))
        if rows and stamp < rows[-1].at:
            rows.clear()
        if not rows or stamp > rows[-1].at:
            jobs = {str(row["id"]): cpu for row in (data.get("jobs") or ())
                    if isinstance(row, dict) and row.get("id") and (cpu := number(row.get("cpu"))) is not None}
            rows.append(CpuReading(stamp, busy, jobs))

    def update(self, *args, **kwargs):
        for host, value in dict(*args, **kwargs).items():
            self[host] = value

    def pop(self, host, *default):
        self.busy.pop(host, None)
        return super().pop(host, *default)

    def placement_readings(self, host, since):
        return [row for row in self.busy.get(host) or () if row.at >= since]


def merge_batch_identity(value, lane):
    if not isinstance(value, dict):
        return None
    project, batch = value.get("project"), value.get("id")
    if (lane != "batch" or not isinstance(project, str) or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,80}", project)
            or not isinstance(batch, str) or not re.fullmatch(r"[a-zA-Z0-9_.:+-]{1,160}", batch)):
        return None
    return {"project": project, "id": batch}


BatchView, batch_stream, batch_admits, merge_batch_view = (
    ciq_rules.BatchView, ciq_rules.batch_stream, ciq_rules.batch_admits, ciq_rules.merge_batch_view)


class ScoreboardHour:
    WAIT_SAMPLES = 4096

    def __init__(self, now):
        self.begin = int(now // 3600) * 3600
        self.end = self.begin + 3600
        self.since = now
        self.lost = 0
        self.lost_logged = 0
        self.requeues = 0
        self.late_s = 0.0
        self.starts = collections.Counter()
        self.waits = {}
        self.hosts = {}

    def late_seconds(self, job, now, late_after):
        return max(0.0, now - max(self.since, job.queued_since, job.submitted + late_after))

    def started(self, lane, waited):
        self.starts[lane] += 1
        self.waits.setdefault(lane, collections.deque(maxlen=self.WAIT_SAMPLES)).append(waited)

    def observe(self, host, elapsed, idle, cores, busy, load1):
        row = self.hosts.setdefault(host, collections.Counter())
        row["cpu_observed_s"] += elapsed
        row["cpu_busy_pct_s"] += 100 * min(cores, max(0, busy)) / cores * elapsed
        row["idle_with_waiters_core_s"] += idle * elapsed
        if load1 is not None:
            row["load1_observed_s"] += elapsed
            row["load1_per_core_s"] += load1 / cores * elapsed
            row["load1_excess_core_s"] += max(0, load1 - 1.25 * cores) * elapsed

    def snapshot(self, now, waiting, late_after):
        def wait_stats(samples, starts):
            ordered = sorted(samples)
            n = len(ordered)
            return {"starts": starts, "samples": n, "p50_s": ordered[n // 2], "p90_s": ordered[9 * n // 10],
                    "late": sum(1 for wait in ordered if wait >= late_after)}

        late_s = self.late_s + sum(self.late_seconds(job, now, late_after) for job in waiting)
        keys = ("cpu_observed_s", "idle_with_waiters_core_s", "load1_observed_s", "load1_excess_core_s")
        hosts = {}
        for host, row in self.hosts.items():
            hosts[host] = {key: round(row[key], 3) for key in keys}
            hosts[host]["cpu_busy_pct"] = round(row["cpu_busy_pct_s"] / row["cpu_observed_s"], 3)
            hosts[host]["load1_per_core"] = (
                round(row["load1_per_core_s"] / row["load1_observed_s"], 3) if row["load1_observed_s"] else None
            )
        return {"hour_start": self.begin, "observed_since": self.since, "through": now,
                "lost_turns": self.lost, "lost_log_events": self.lost_logged, "late_job_minutes": round(late_s / 60, 3),
                "lost_per_start": round(self.lost / sum(self.starts.values()), 2) if self.starts else None,
                "requeues": self.requeues,
                "wait_by_lane": {lane: wait_stats(samples, self.starts[lane]) for lane, samples in self.waits.items()},
                "hosts": hosts}


def boot_id():
    try:
        with open("/proc/sys/kernel/random/boot_id") as stream:
            return stream.read().strip()
    except OSError:
        return None


BOOT_ID = boot_id()
WORKER_JOB = re.compile(r"[0-9]{14}-[0-9a-f]{4}")
RECONNECT_S = 10


def linux_peer(sock):
    return struct.unpack("3i", sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i")))


def local_worker(sock, msg, job):
    """An SSH forward has a local peer too. Require the worker's own PID and scope."""
    if (not BOOT_ID or not hasattr(socket, "SO_PEERCRED") or not sock or job.task is None
            or msg.get("lane") != "work" or job.kind in ("gate", "preland", "hotfix", "release") or job.dry or job.preland
            or msg.get("mirror") or msg.get("merge_batch") or job.rerun
            or not WORKER_JOB.fullmatch(job.id)):
        return False
    try:
        pid, _, _ = linux_peer(sock)
        if pid != job.pid or pid <= 0:
            return False
        with open("/proc/%d/cgroup" % pid) as stream:
            return any(line.startswith("0::") and os.path.basename(line.strip()) == msg["caller_origin"] for line in stream)
    except OSError:
        return False


def process_start(pid):
    """Linux start ticks, zero for an exited process, None when its identity is unknown."""
    try:
        with open("/proc/%d/stat" % pid, "rb") as stream:
            fields = stream.read().rpartition(b") ")[2].split()  # comm can itself contain a closing parenthesis
            return 0 if fields[0] in (b"Z", b"X") else int(fields[19])
    except FileNotFoundError:
        return 0
    except (OSError, IndexError, ValueError):
        return None


def worker_dead(job):
    start = process_start(job.pid)
    return None if start is None else start != job.worker_identity[1]


class Job:
    __slots__ = ("id", "pid", "project", "lane", "cls", "kind", "cpu", "cpu_family_p90", "cpu_early", "cpu_early_by_host", "granted_at", "capable", "dry", "cmd", "submitted",
                 "due", "state", "host", "report_at", "hosts", "denials", "nofit_since", "turn", "failed", "cool", "last_why",
                 "started", "pin", "passes", "conn", "rule_since", "rule_wait", "first_turn", "urgent", "why_shape",
                 "why_at", "usable", "last_turn", "shape", "short", "free_since", "free_wait", "free_by",
                 "mem_gb", "mem_denied", "tiny", "preland",
                 "go_at", "room_since", "room_wait", "room_by", "room_cause", "room_cause_host", "restored", "admission_class", "admission_rank",
                 "rules_shape", "rules_at", "meter_since", "meter_state",
                 "trace_row", "trace_pass", "cpu_line_pct",
                 "merge_batch", "batch_key", "batch_grant", "batch_since", "queued_since", "prefer_not", "prefer_until", "rerun",
                 "take_refusal", "part", "batch_held", "portable", "task", "client_id", "worker_identity", "cancel_after")

    def __init__(self, info, now, lanes):
        self.id = self.client_id = str(info.get("id") or "")[:64]
        self.pid = info.get("pid") if type(info.get("pid")) is int else None     # state_load restores int pids only
        self.project = str(info.get("project") or "")[:80]
        self.part = ciq_rules.part_facts(info.get("part"))
        lane = str(info.get("lane") or "work")
        self.admission_class = str(info.get("admission_class") or "")[:24]
        if lane == "gate" and self.admission_class == "revert" and "revert" in lanes:
            lane = "revert"   # older callers mark their revert gate instead of sending a lane
        self.lane = lane if lane in lanes else "work"
        # a rerun of a failed test: before prefer_until it avoids its first run's host (Queue.prefer_refusal).
        # A shadow rerun (any rerun value but "on"; Queue.hello) only logs: it waits for another project's merge-batch
        # turn but holds, starts and extends none (Queue.batch_member), drains no mini and waits last in its lane. Its
        # turns follow the one_turn rule like any job's.
        prefer, rerun = info.get("prefer_not"), info.get("rerun")
        self.prefer_not = {str(h)[:64] for h in prefer[:8] if isinstance(h, str)} if isinstance(prefer, list) else set()
        self.prefer_until, self.rerun = number(info.get("prefer_until")) or 0.0, ("on" if rerun == "on" else "shadow") if rerun else None
        self.merge_batch = merge_batch_identity(info.get("merge_batch"), self.lane)
        self.batch_key = (self.merge_batch["project"], self.merge_batch["id"]) if self.merge_batch else None
        self.batch_grant = set()
        self.batch_since = None             # when the batch first had the turn (Queue.batch_since)
        self.batch_held = False             # blocked by a confirmed batch since the last eligible pass
        self.take_refusal = info.get("take_refusal") is True     # Queue.offer_holds
        self.portable, self.task = info.get("portable") is True, overflow.caller_task(info.get("caller_origin"))
        self.cls = str(info.get("class") or "compute")[:16]
        self.kind = str(info.get("kind") or "")[:24]
        self.cpu = number(info.get("cpu")) or 1.0
        self.cpu_family_p90 = number(info.get("cpu_family_p90"))
        line = info.get("cpu_line_pct")
        self.cpu_line_pct = float(line) if type(line) in (int, float) and 0 < line <= 100 else None
        self.cpu_early = number(info.get("cpu_early"))
        early_by_host = info.get("cpu_early_by_host")
        self.cpu_early_by_host = {
            host: early for host, value in early_by_host.items()
            if (early := number(value)) is not None
        } if isinstance(early_by_host, dict) else {}
        self.granted_at = None
        self.mem_gb = number(info.get("mem_gb"))     # heavy's memory ask; None: an older client, class default
        self.short = info.get("short") is True     # heavy's short rule; an older client sends nothing: not short
        # Facts of heavy's peak rule (tiny lane, gate lane). An older client sends nothing.
        self.tiny = info.get("tiny") is True
        self.preland = info.get("preland") is True
        # Wire API 2: the provider ids for which heavy built a lease client
        capable = info.get("overflow_capable")
        self.capable = [str(one)[:41] for one in capable if isinstance(one, str) and one][:8] if isinstance(capable, list) else []
        self.dry = bool(info.get("dry"))
        self.cmd = str(info.get("cmd") or "")[:120]
        self.shape = str(info.get("shape") or "")[:160]       # repo|task shape, the key of heavy's run history
        self.pin = info.get("pin")
        self.submitted = min(number(info.get("submitted_at")) or now, now)
        self.urgent = bool(info.get("urgent"))        # a commitment already made (a claimed GitHub runner): due at once
        self.due = self.submitted + (0.0 if self.urgent else float(lanes[self.lane]))
        self.state = "waiting"       # waiting | running | <provider id> (on a lease of that overflow provider)
        self.queued_since = now
        self.host = None
        self.report_at = None
        self.hosts = {}
        self.denials = {}
        self.nofit_since = None
        self.turn = {}               # host -> time the turn was given and not yet taken (None: it lapsed; the next pass counts it as failed)
        self.failed = {}             # host -> failed grants
        self.cool = {}               # host -> ignore this job's fit on the host until this time
        self.last_why = None
        self.why_shape = None
        self.why_at = 0.0
        self.started = None
        self.passes = 0
        self.conn = None
        self.rule_since = None       # since when a mini had measured room and only a rule of the old code refused
        self.rule_wait = 0.0
        self.free_since = None       # the time of the last pass (for the wait with free measured CPU)
        self.free_wait = 0.0         # seconds of wait in which a mini had free measured CPU for this job
        self.free_by = {}            # the same seconds by cause: turn, model, order
        self.first_turn = None
        self.usable = []             # at the last pass: minis that fit
        self.last_turn = []          # at the last pass: minis where it was this job's turn
        self.mem_denied = set()      # at the last pass: minis that refused this job for memory (reported guard, host reserve)
        self.admission_rank = 1
        self.go_at = None            # the time of the last pass that gave this job an overflow go
        self.room_since = None       # the time of the last pass (for the wait while a host had room)
        self.room_wait = 0.0         # seconds of wait in which a host that may run the job had room for it
        self.room_by = {}            # room_wait by cause (Queue.room_cause)
        self.room_cause = None       # the cause at the last pass, or None when no host had room then
        self.room_cause_host = None  # the room host of that cause
        self.restored = None
        self.worker_identity = self.cancel_after = None
        self.rules_shape = None      # the {host: rule} map of the last rule_refuse record (ciq_rules)
        self.rules_at = 0.0
        self.meter_since = None      # the time of the last pass (Queue.rule_meter_step)
        self.meter_state = None      # at the last pass: ({rule: with room}, any host with room)
        self.trace_row = None        # (go, reason kind) of the last overflow_decision row (overflow_trace)
        self.trace_pass = None       # (inputs, go, reason kind) of the last row in OVERFLOW_PASSES

    def key(self):
        return (self.admission_rank, self.due, self.submitted, self.id)

    def fits(self, host, now, fresh_s):
        if self.report_at is None or now - self.report_at > fresh_s:
            return False
        if self.cool.get(host, 0) > now:
            return False
        if host in self.mem_denied:  # refused for memory at its last pass: it cannot use it
            return False
        return bool((self.hosts.get(host) or {}).get("fit"))


class Queue:
    """The decision core. No I/O; time comes in as an argument, so tests and replays can drive it."""

    def __init__(self, policy=None, log=None):
        self.policy = policy or json.loads(json.dumps(DEFAULT_POLICY))
        self.pair_hosts = {rule["task_prefix"]: rule["pair_hosts"]
                           for rule in sampler.routing().get("part_caps") or ()
                           if isinstance(rule, dict) and isinstance(rule.get("task_prefix"), str)
                           and isinstance(rule.get("pair_hosts"), list)}
        self.jobs = {}
        self.offers = {}             # batch key -> first pass of its offer (Queue.offer_holds); a rival's turn ends it
        self.last_batch_project = None
        self.turn_streams = {}       # project -> {stream_prefix: batch_id} claimed during its active turn
        self.room = {}               # minute (epoch // 60) -> {counter: value} (policy room; status `room`)
        self.scoreboard_hour = None
        self.scoreboard_previous = None
        self.scoreboard_sample_at = None
        self.plugins = {}            # provider -> its plugin's last answer {funding, facts, why, at} (overflow.read_plugin)
        self.home = []
        queue_dir = os.environ.get("CIQ_DIR")
        self.shadow = overflow.Shadow(os.path.join(queue_dir, "plugs") if queue_dir else None)
        self.windows = {}            # provider -> its day window {open, day, at, why} (limits.day_starts)
        self.lease_cursors = {}      # (provider, project) -> the last source_seq of a project lease receipt
        self.check_tally = {}        # status `overflow_check`: the explicit money checks (Queue.explicit_check)
        self.log = log or (lambda record: None)
        self.trace = None            # overflow_trace.passes: a function that writes one row to OVERFLOW_PASSES
        self.trace_policy = None     # the digest of the overflow policy last written there
        self.explicit_logged = set()  # (job, reason kind) of the explicit_money rows written (Queue.explicit_check)
        self.placement_samples = {}  # host -> 5 s bucket -> first and latest CPU readings
        self.sampler_gaps = {}       # host -> (last fresh frame or first check, event published)
        self.samples = SampleStore()  # mini -> (receive time, last sample line) from sampler.py; keeps busy history
        self.caps = {}               # host -> {capability: {ok, since, last_ok, seen, error}} (caps_track)
        self.caps_saved = 0.0
        self.caps_path = None        # serve() sets CAPS; tests keep it in memory
        self.lost_logged = {}        # (job, host) -> last `lost` log time
        self.state_saved, self.state_held = 0.0, None   # the time and the job rows of the last state_dump
        self.closed = {}             # host -> {reason, since, until} (ciq close; CLOSED)
        self.closed_stamp = -1
        self.owner_held = set()      # reserved hosts at the last closed_load (ciq_rules.hold_state); not saved
        self.clock = None            # the time of the event in progress (report, take, expire): for sample ages
        self.sessions = {}           # mini -> facts of its sampler session (pid, since, starts, ended, rc, why)
        self.changed = 0             # a counter that moves on each event that can change a decision
        self.counts = {"submitted": 0, "started": 0, "gone_waiting": 0, "denied": 0, "order_breaks": 0,
                       "spill_breaks": 0}
        # passes that got no answer in time, as the clients report them with their next
        # answered pass, and the server's own slow answers (op handling time, event-loop lag)
        self.late = {"since": time.time(), "callers": {}, "slow_ops": {}, "loop_lag": {"max_s": 0.0, "over_1s": 0, "over_2s": 0}}

    def hello(self, info, now, peer=None):
        if info.get("rerun") == "on" and self.policy.get("rerun_on") is not True:
            info = dict(info, rerun="shadow")    # any client of this uid can send "on": it counts only when the policy enables it
        job = Job(info, now, self.policy["lanes"])
        if self.policy["mode"] == "order" and local_worker(peer, info, job):
            if start := process_start(job.pid):
                job.worker_identity = (BOOT_ID, start)
        if self.batch_member(job):
            job.batch_since = self.batch_since(job.batch_key)
        for ghost in [other for other in self.jobs.values() if other.restored is not None and not job.dry
                      and other.client_id == job.id and other.pid is not None and other.pid == job.pid]:
            if ghost.worker_identity:
                if ghost.worker_identity != job.worker_identity:
                    continue
                # Keep the reservation but use the current hello's admission facts if the caller retries.
                job.state, job.host, job.started = ghost.state, ghost.host, ghost.started
                job.submitted, job.due, job.granted_at = ghost.submitted, ghost.due, ghost.granted_at
                job.admission_rank = self.lane_rank(job)
                self.jobs[job.id] = job
                self.changed += 1
                self.log({"t": now, "ev": "worker_reconnected", "job": job.id, "host": job.host})
                return job, self.hello_reply(job, info, now)
            self.restored_drop(ghost, now, "its client says hello again")
        if not job.id or job.id in self.jobs:
            base, suffix = job.id or "job", len(self.jobs) + int(now * 1000) % 100000
            while "%s#%d" % (base, suffix) in self.jobs:
                suffix += 1
            job.id = "%s#%d" % (base, suffix)
            job.worker_identity = None
        job.admission_rank = self.lane_rank(job)
        self.jobs[job.id] = job
        if not job.dry:
            self.scheduler_hour(now)
            self.counts["submitted"] += 1
            origin = info.get("caller_origin")
            self.log({"t": now, "ev": "submit", "job": job.id, "lane": job.lane, "class": job.cls, "project": job.project,
                      "caller_origin": origin if isinstance(origin, str) and 1 <= len(origin) <= 256 and origin.isprintable() else None,
                      "shape": job.shape, "admission_class": job.admission_class, "admission_rank": job.admission_rank,
                      "cpu": job.cpu, "mem_gb": job.mem_gb, **{provider: provider in job.capable for provider in self.provider_ids()},
                      "short": job.short,
                      "tiny": job.tiny, "preland": job.preland, "pin": job.pin, "due_in": round(job.due - now, 1),
                      "waited": round(now - job.submitted, 1), "cmd": job.cmd,
                      **({"cpu_line_pct": job.cpu_line_pct} if job.cpu_line_pct is not None else {}),
                      **({"part": job.part} if job.part else {}),
                      **({"merge_batch": job.merge_batch} if job.merge_batch else {}),
                      **({"prefer_not": sorted(job.prefer_not), "prefer_until": job.prefer_until, "rerun": job.rerun} if job.prefer_not or job.rerun else {})})
        return job, self.hello_reply(job, info, now)

    def hello_reply(self, job, info, now):
        reply = {"ok": True, "id": job.id, "mode": self.policy["mode"], "overflow": OVERFLOW,
                 "due_in": round(job.due - now, 1)}
        if info.get("whole"):
            reply["note"] = "whole-host slot removed; job runs as a normal job"
        return reply

    batch_member = staticmethod(ciq_rules.batch_member)

    def batch_co_streams(self):
        return ciq_rules.batch_co_streams(self.policy)

    def record_turn_stream(self, key):
        if key is not None:
            self.last_batch_project = key[0]
        ciq_rules.record_turn_stream(self.turn_streams, key, self.batch_co_streams())

    def batch_view(self, now):
        if self.policy["mode"] != "order":
            return None
        most = (self.policy.get("merge_batch") or {}).get("max_parallel_projects")
        view = merge_batch_view(self.jobs.values(), now, 2 * float(self.policy["fresh_s"]),
                                most if type(most) is int and most >= 1 else 1, self.last_batch_project)
        ciq_rules.sync_turn_streams(self.turn_streams, view, self.batch_co_streams())
        return view

    def batch_since(self, key):
        """When the batch first had the turn. Every job of the batch carries it while any of them is in the queue."""
        return next((job.batch_since for job in self.jobs.values()
                     if self.batch_member(job) == key and not job.dry and job.batch_since is not None), None)

    def batch_turn_start(self, job, now):
        """The batch's first pass with the turn starts its clock on every job of the batch."""
        if job.batch_since is not None or self.batch_member(job) is None:
            return False
        for other in self.jobs.values():
            if self.batch_member(other) == job.batch_key and not other.dry:
                other.batch_since = now
        return True

    def batch_eligible(self, job, view):
        """A shadow rerun of a batch job waits while another project has the turn, and needs no turn of its own."""
        if view is None or job.batch_key is None:
            return True
        if job.rerun == "shadow":
            return job.batch_key[0] in view.active_projects or len(view.active_projects) < view.max_projects
        return batch_admits(job.batch_key, view.holders, view.max_projects,
                            self.batch_co_streams(), self.turn_streams, view.confirmed)

    def batch_grant_update(self, job, batch, turn, go, merge_batch_local, now):
        job.batch_grant = set(turn) if batch is not None else set()
        if batch is not None and (go or merge_batch_local is True) and self.offer_holds(job, now):
            job.batch_grant.add(None)           # local start or provider lease
        if batch is not None and (turn or job.batch_grant):
            self.record_turn_stream(self.batch_member(job))

    def batch_revoke(self, job):
        job.turn.clear()
        job.go_at = None
        self.offers.pop(job.batch_key, None)
        job.batch_grant.clear()
        job.denials, job.usable, job.last_turn = {}, [], []
        job.nofit_since = None

    def report(self, job, hosts, now, home_fallback=False, merge_batch_local=False, *, cpu_gate=False):
        """A client's pass over the minis. Returns the hosts it may take now, and whether it may go to an overflow
        provider (overflow_go)."""
        policy = self.policy
        self.clock = now
        job.passes += 1
        job.report_at = now
        job.hosts = {host: row for host, row in hosts.items() if isinstance(row, dict) and all(   # else: as if not sent
            row.get(key) is None or type(row[key]) in (int, float) and number(row[key]) is not None
            for key in ("cpu", "cores", "mem", "cpu_at"))} if isinstance(hosts, dict) else {}
        self.expire_turns(now, job)          # before the batch view: a dead turn of this job must not hold the batch
        batch = self.batch_view(now) if job.batch_key else None
        if not self.batch_eligible(job, batch):
            if batch.confirmed:
                job.batch_held = True
            projects = sorted(batch.active_projects)
            why = "waits for the merge batch turn: %s %s" % (", ".join(projects), "runs" if len(projects) == 1 else "run")
            self.batch_revoke(job)
            if not job.dry:
                if job.last_why != why:
                    self.log({"t": now, "ev": "merge_batch_wait", "job": job.id, "merge_batch": job.merge_batch, "why": why})
                job.last_why = why
            return {"mode": policy["mode"], "overflow": OVERFLOW, "turn": [],
                    "deny": {},
                    "router_guards": True,
                    "merge_batch_managed": True, "merge_batch_hold": why, "overflow_go": None, "overflow_why": why,
                    "poke": [other.id for other in self.jobs.values() if other.state == "waiting" and not other.dry
                             and other.batch_key and self.batch_eligible(other, batch)]}
        job.batch_held = False
        if batch is not None and not job.dry and self.batch_turn_start(job, now):
            self.changed += 1
            self.log({"t": now, "ev": "merge_batch_turn", "job": job.id, "merge_batch": job.merge_batch})
        if cpu_gate:
            job.hosts = {host: dict(report, placement_cpu=True)
                         if isinstance(report, dict) and report.get("fit") else report
                         for host, report in job.hosts.items()}
        home = job.hosts.get(AGENT_HOME_HOST) or {}
        home_pressure = job.lane == "work" and isinstance(home, dict) and home.get("why") == "home_pressure"
        self.router_guards(job)
        fit_hosts = [h for h, r in job.hosts.items() if isinstance(r, dict) and r.get("fit")]
        for host in fit_hosts:
            self.note_placement_sample(host, job.hosts[host], now)
        measured = any(self.placement_report(job.hosts[host]) for host in fit_hosts)

        refused = [r for r in job.hosts.values() if isinstance(r, dict) and not r.get("fit")]
        turn, deny = [], {}
        for host in fit_hosts:
            blocker = (self.closed_refusal(host, now) or self.disk_refusal(job, host, now)
                       or self.mem_refusal(job, host, now) or self.part_cap_refusal(job, host, now))
            report = job.hosts[host]
            if blocker is None and not self.home_work(job, host) and self.placement_report(report):
                blocker = self.placement_refusal(job, host, report, now) or self.reserve_refusal(job, host, report, now)
            if blocker is None:
                blocker = self.blocker(job, host, now)
            if blocker is None:
                blocker = self.turn_refusal(job, host, now) or self.prefer_refusal(job, host, now)
            if blocker is None:
                turn.append(host)
            else:
                deny[host] = blocker
        job.denials, job.mem_denied = deny, {host for host, blocker in deny.items() if blocker["kind"] == "mem"}
        if not job.dry:
            self.rule_log(job, now, deny, turn)
        usable = [h for h in fit_hosts if (deny.get(h) or {}).get("kind") not in ROOM_RESOURCE_DENIALS + ("cpu",)]
        for host in [h for h in job.turn if self.is_closed(h, now) or (deny.get(h) or {}).get("kind") in ("cpu", "mem", "disk", "part_cap")]:
            del job.turn[host]           # release a turn when the new pass finds the host full
        if turn and not job.turn and self.prefer_sibling_turn(job, turn, deny, now):
            turn = []
        if turn and (measured or self.backfill_enabled()):
            turn = [AGENT_HOME_HOST if measured and job.lane == "work" and AGENT_HOME_HOST in turn else self.turn_host(job, turn)]
        if not job.dry:
            for host in list(job.turn):
                if host not in turn:
                    del job.turn[host]       # a turn this pass did not renew ends now
        rule = any(r.get("why") in POLICY_WHY for r in refused)
        block, block_why = self.overflow_block()
        try:
            facts = self.overflow_facts(job, now, turn, rule, usable, block)
            if cpu_gate:
                since = self.batch_since(job.batch_key) if batch is not None else None
                rotation_at = now if batch is not None and since is None else since
                overflow.cpu_gate_facts(facts, block, policy.get("placement") or {}, rotation_at)
        except Exception as error:            # the trace and the overflow rule never stop a pass
            facts = None
            self.log({"t": now, "ev": "overflow_trace_error", "job": job.id, "error": repr(error)[:200]})
        decision = self.overflow_decide(job, now, facts, block, block_why)
        job.usable, job.last_turn = usable, list(turn)
        if usable or rule:
            job.nofit_since = None
        elif job.nofit_since is None:
            job.nofit_since = now if job.hosts else job.submitted
        room = [h for h, r in job.hosts.items() if isinstance(r, dict) and r.get("why") in POLICY_WHY
                and isinstance(r.get("cpu"), (int, float)) and r.get("cores") and r["cpu"] + job.cpu <= r["cores"]
                and (not isinstance(r.get("mem"), (int, float)) or r["mem"] >= 10)]
        if room and not fit_hosts:
            job.rule_since = job.rule_since or now
        elif job.rule_since is not None:
            job.rule_wait += now - job.rule_since
            job.rule_since = None
        need = min(job.cpu, float(policy.get("free_need_cpus", 3.0)))
        free = [h for h, r in job.hosts.items() if isinstance(r, dict) and (r.get("fit") or r.get("why") in ("cpu",) + POLICY_WHY)
                and isinstance(r.get("cpu"), (int, float)) and r.get("cores") and r["cores"] - r["cpu"] >= need
                and (deny.get(h) or {}).get("kind") not in ROOM_RESOURCE_DENIALS]
        if free and not job.dry:
            # the time since the last pass (at most 30 s) counts, by the cause at this pass: `turn` (a start is
            # due), a queue rule on a free mini (`order`), or `model` (heavy's CPU model refused)
            step = 0.0 if job.free_since is None else min(30.0, max(0.0, now - job.free_since))
            kinds = ["turn" if h in turn else (deny.get(h) or {}).get("kind") or ("order" if h in fit_hosts else "model") for h in free]
            kind = next((k for k in ("turn", "model", "order") if k in kinds), kinds[0])
            job.free_wait += step
            job.free_by[kind] = round(job.free_by.get(kind, 0.0) + step, 1)
        job.free_since = now
        if not job.dry:
            for host in turn:
                job.turn.setdefault(host, now)
            if turn and job.first_turn is None:
                job.first_turn = now
            self.room_wait_step(job, now, turn)
        go, go_why = bool(decision["go"]), decision["why"]
        if not job.dry:
            self.overflow_trace(job, now, facts, decision)
            job.go_at = now if go else None
            self.batch_grant_update(job, batch, turn, go, merge_batch_local, now)
        why = self.reason(job, turn, deny, overflow.label(block, decision["provider"]) if go else None)
        if not job.dry:
            shape = SHAPE.sub("N", why)
            if shape != job.why_shape or now - job.why_at >= 60:
                job.why_shape, job.why_at = shape, now
                self.log({"t": now, "ev": "wait", "job": job.id, "why": why, "waited": round(now - job.submitted, 1)})
            job.last_why = why
        if deny and not job.dry:
            self.counts["denied"] += 1
        return {"mode": policy["mode"], "overflow": OVERFLOW, "turn": turn, "deny": deny,
                "placement": measured, "home_pressure": home_pressure, "home_fallback": False,
                "router_guards": True,
                **({"merge_batch_managed": True} if batch is not None else {}),
                "memory_guard_checked": [host for host in turn if "memory_guard" in job.hosts[host]],
                "memory_asks_checked": [],   # older clients read this field; CIQ checks no memory asks
                "host_snapshot_checked": [host for host in turn if "disk_guard" in job.hosts[host]
                                          and "memory_guard" in job.hosts[host]],
                # wire API 2: the go with its funding source, or None, and the reason in words
                "overflow_go": self.overflow_go(decision, block),
                "overflow_why": go_why,
                "poke": sorted({d["job"] for d in deny.values() if d.get("job")}),
                "kept": []}            # protocol 2 and 3 clients read it; no host is kept for a job any more

    # ---- overflow providers (overflow.py: the rule; overflow.py, plugin loading: the plugins) ------------------------------
    def provider_ids(self):
        """The provider ids of the policy block in the order of `order` (none when the block cannot be used)."""
        block = self.policy.get("overflow_providers")
        if overflow.check_block(block) is not None:
            return []
        return list(block["order"]) + [one for one in block["providers"] if one not in block["order"]
                                       and isinstance(one, str) and overflow.ID.match(one)]

    def overflow_block(self):
        """(the block in force, None) or (None, why the policy block cannot be used). In force = the policy block with
        each provider's funding list and availability from its plugin (Queue.plugins, overflow.in_force)."""
        block = self.policy.get("overflow_providers")
        why = overflow.check_block(block)
        if why is not None:
            return None, why
        return overflow.in_force(block, self.plugins), None

    def overflow_decide(self, job, now, facts, block, block_why=None):
        """The overflow answer of this pass (overflow.decide). No block in force, no pass facts or an error = no go
        (fail closed); an error is logged and never stops the pass."""
        if block is None or facts is None:
            why = "overflow unavailable: " + (block_why or "no pass facts")
            return overflow.refused(why, round(job.due - now, 1))
        try:
            decision = overflow.decide(facts, block, now, self.policy.get("mode"))
        except Exception as error:
            self.log({"t": now, "ev": "overflow_engine_error", "job": job.id, "error": repr(error)[:200]})
            return overflow.refused("overflow error: " + type(error).__name__, round(job.due - now, 1))
        if not job.dry:
            self.shadow.note(job, facts, block, self.policy.get("mode"), decision, now)
        return decision

    def overflow_go(self, decision, block):
        """Reply field `overflow_go`: {provider, funding, account, why, source} for a go, else None.
        source is the funding source in full (the plugin's shape), so heavy claims from it and checks its receipt."""
        if not decision.get("go"):
            return None
        try:
            provider = decision.get("provider")
            sources = ((block.get("providers") or {}).get(provider) or {}).get("funding") or []
            source = next((one for one in sources if one.get("id") == decision.get("funding")), None)
            return {"provider": provider, "funding": decision.get("funding"), "account": decision.get("account"),
                    "why": decision.get("why"), "source": source}
        except Exception:
            return None

    def explicit_check(self, msg, now):
        """Op overflow_check: the queue's money checks for a job that asks the provider itself
        (an explicit provider-only job, a proof-set shard). A limit is a refusal in every policy mode (refuse true;
        heavy claims nothing while it holds) and is logged as row explicit_money_refuse, once per job and reason
        kind. A money check has no shadow mode and no policy row. Each check is counted (status.json overflow_check, by the
        caller's `class` and `path`). -> reply dict {limit, mode, refuse}."""
        job_id = str(msg.get("job") or "")[:64]
        cls = msg.get("class")
        cls = cls if isinstance(cls, str) and re.fullmatch(r"[a-z][a-z0-9_-]{0,23}", cls) else "unknown"
        path = str(msg.get("path") or "")[:40]
        try:
            block, why = self.overflow_block()
            if block is None:
                text = "overflow unavailable: " + why
            else:
                provider = msg.get("provider")
                provider = provider if isinstance(provider, str) and provider in block["providers"] else None
                facts = self.provider_facts(block, now, provider)
                text = overflow.explicit_limit(facts, block, now, provider)
        except Exception as error:
            text = "overflow error: " + type(error).__name__
        self.check_count(now, cls, path, text is not None)
        if text is not None:
            key = (job_id, SHAPE.sub("N", text))
            if key not in self.explicit_logged:
                self.explicit_logged.add(key)
                if len(self.explicit_logged) > 20000:
                    self.explicit_logged.clear()
                self.log({"t": now, "ev": "explicit_money_refuse", "job": job_id, "path": path, "class": cls,
                          "why": "explicit overflow money: " + text})
        # heavy logs `mode` with a refusal; a money check always enforces
        return {"limit": text, "mode": "enforce", "refuse": text is not None}

    def check_count(self, now, cls, path, would_refuse):
        """status.json overflow_check: the explicit money checks since the start, those that would refuse, by class
        and by path because refusals alone omit successful calls."""
        tally = self.check_tally
        if not tally:
            tally.update(since=round(now, 1), checks=0, would_refuse=0, by_class={}, by_path={})
        tally["checks"] += 1
        tally["would_refuse"] += int(bool(would_refuse))
        for key, name in (("by_class", cls), ("by_path", path or "unknown")):
            cell = tally[key].get(name)
            if cell is None:
                if len(tally[key]) >= 50:
                    continue
                cell = tally[key][name] = {"checks": 0, "would_refuse": 0}
            cell["checks"] += 1
            cell["would_refuse"] += int(bool(would_refuse))

    def overflow_policy_facts(self):
        """The policy values that the overflow decision reads: the replay needs them with the passes. With
        them the funding lists and the availability that the plugins gave."""
        policy = self.policy
        out = {key: policy.get(key) for key in ("mode", "lanes", "overflow_providers")}
        out["overflow_plugins"] = {provider: {"funding": state.get("funding"), "why": state.get("why")}
                                   for provider, state in sorted(self.plugins.items())}
        return out

    def provider_facts(self, block, now, provider=None):
        """The facts of a provider that its plugin gave (each funding source's sample fact) and its day window, closed
        once its count is older than sample_max_age_s (no plugin reading since, or a policy edit)."""
        provider = provider or (block.get("order") or [None])[0]
        state = self.plugins.get(provider) or {}
        out = {}
        for source in ((block.get("providers") or {}).get(provider) or {}).get("funding") or ():
            fact = (source.get("sample") or {}).get("fact")
            if isinstance(fact, str) and fact not in out:
                value = (state.get("facts") or {}).get(fact)
                out[fact] = list(value) if value else None
        window, rule = self.windows.get(provider) or WINDOW_START, overflow.day_rule(self.overflow_settings(provider))
        stale = bool(window.get("open")) and rule is not None and not overflow.fresh(window.get("at"), now, rule[2])
        out["window"] = {"open": bool(window.get("open")) and not stale,
                         "why": "no fresh count of free day starts" if stale else window.get("why")}
        return out

    def overflow_facts(self, job, now, turn, rule, usable, block=None, digest=True):
        """The inputs of one pass's overflow decision (overflow.py, Facts): the trace writes them, the rule reads
        them. Also without a block: external replay tools read the hosts that each pass offered from these rows."""
        facts = {"job": job.id, "lane": job.lane, "shape": job.shape, "submitted": job.submitted, "due": job.due,
                 "urgent": job.urgent, "capable": list(job.capable),
                 "turn": sorted(turn), "rule": bool(rule),
                 "usable": sorted(usable), "has_hosts": bool(job.hosts),
                 "hosts": {host: ((job.denials.get(host) or {}).get("kind") if report.get("fit") else report.get("why"))
                           if isinstance(report, dict) else "?" for host, report in sorted(job.hosts.items())}}
        if block is not None:
            facts.update(self.provider_facts(block, now), **overflow.owned_facts(job, self.jobs.values(), block, self.home, now, AGENT_HOME_HOST))
        else:
            facts["window"] = {"open": False, "why": WINDOW_START["why"]}
        if digest:
            facts["policy"] = self.overflow_policy_digest()
        return facts

    def overflow_policy_digest(self):
        return hashlib.sha256(json.dumps(self.overflow_policy_facts(), sort_keys=True, default=str).encode()).hexdigest()[:16]

    def overflow_trace(self, job, now, facts, decision):
        """Record what decided this pass's overflow answer. It reads only; nothing here
        changes a decision or a reply. Row `overflow_decision` in the queue log when (go, reason kind) changes for the
        job; one row of the pass inputs in OVERFLOW_PASSES when the inputs (time left out) or the answer changes."""
        settings = self.policy.get("overflow_trace") or {}
        if not isinstance(settings, dict) or settings.get("enabled") is False or facts is None:
            return
        try:
            go, why = bool(decision["go"]), decision["why"]
            why_class = SHAPE.sub("N", str(why))
            policy_digest = facts["policy"]
            inputs = overflow_inputs(facts)
            facets = dict(decision["facets"])
            provider, funding = (decision.get("provider"), decision.get("funding")) if go else (None, None)
            if settings.get("log", True) and job.trace_row != (go, why_class):
                job.trace_row = (go, why_class)
                self.log({"t": now, "ev": "overflow_decision", "job": job.id, "lane": job.lane, "go": go,
                          "provider": provider, "funding": funding, "why_class": why_class, "facets": facets,
                          "inputs": inputs})
            if settings.get("passes", True) and self.trace is not None and job.trace_pass != (inputs, go, why_class):
                job.trace_pass = (inputs, go, why_class)
                if policy_digest != self.trace_policy:
                    self.trace_policy = policy_digest
                    self.trace({"t": now, "ev": "overflow_policy", "v": 2, "digest": policy_digest,
                                "policy": self.overflow_policy_facts()})
                self.trace({"t": now, "ev": "overflow_pass", "v": 2, "inputs": inputs, "facts": facts,
                            "out": {"go": go, "why": why, "why_class": why_class,
                                    "limit": facets.get("limit"), "provider": provider, "funding": funding,
                                    "facets": facets}})
        except Exception as error:          # a trace must never stop a pass
            self.log({"t": now, "ev": "overflow_trace_error", "job": job.id, "error": repr(error)[:200]})

    def provider_update(self, provider, found, now):
        """Take one reading of a provider's plugin (overflow.read_plugin): its funding list, its sample facts, its
        free day starts (the day window, limits.day_starts) and why it is unavailable. Logs a change of availability
        (`overflow_plugin`) and of a sample (`<provider>_<fact>`). -> True when a decision may change."""
        found = found if isinstance(found, dict) else {"why": "no answer"}
        old = self.plugins.get(provider) or {}
        state = {"funding": found.get("funding"), "facts": dict(found.get("facts") or {}), "why": found.get("why"),
                 "at": round(now, 1)}
        self.plugins[provider] = state
        changed = False
        if (state["why"], state["funding"]) != (old.get("why"), old.get("funding")) or not old:
            changed = True
            self.log({"t": now, "ev": "overflow_plugin", "provider": provider, "ok": state["why"] is None,
                      "why": state["why"], "funding": [one.get("id") for one in state["funding"] or ()
                                                       if isinstance(one, dict)]})
        for source in state["funding"] or ():
            sample = source.get("sample") if isinstance(source, dict) else None
            fact = sample.get("fact") if isinstance(sample, dict) else None
            value = state["facts"].get(fact) if isinstance(fact, str) else None
            if isinstance(fact, str) and value != (old.get("facts") or {}).get(fact):
                changed = True
                self.log({"t": now, "ev": "%s_%s" % (provider, fact), "account": source.get("account"),
                          str(sample.get("unit") or "remaining"): value[1] if value else None,
                          "observed": value[2] if value else None})
        block = self.policy.get("overflow_providers")
        settings = ((block or {}).get("providers") or {}).get(provider) if isinstance(block, dict) else None
        if isinstance(settings, dict) and isinstance((settings.get("limits") or {}).get("day_starts"), dict):
            changed = self.set_day_starts(provider, found.get("day_starts"), now) or changed
        if changed:
            self.changed += 1
        return changed

    def rule_log(self, job, now, deny, turn):
        """rule_refuse: the registry rule of each host's refusal at this pass (CIQ's or the caller's) and whether the
        host had measured room without that rule."""
        rules, room = {}, {}
        for host, report in sorted(job.hosts.items()):
            if host in turn or (job.pin and host != job.pin):
                continue
            if host in deny:
                rules[host] = deny[host].get("rule") or "unregistered"
            elif isinstance(report, dict) and not report.get("fit"):
                rules[host] = ciq_rules.classify(report.get("msg") or report.get("why"))[0] or "unregistered"
            else:
                continue
            room[host] = self.measured_room(job, host, rules[host], deny.get(host))
        self.rule_meter_step(job, now, rules, room, bool(turn))
        if rules and ((rules, room) != job.rules_shape or now - job.rules_at >= 60):
            job.rules_shape, job.rules_at = (rules, room), now
            self.log({"t": now, "ev": "rule_refuse", "job": job.id, "lane": job.lane, "hosts": rules,
                      "with_room": sorted(host for host, ok in room.items() if ok)})
        elif not rules:
            job.rules_shape = None

    def measured_room(self, job, host, rule_id=None, deny=None):
        """Room by measurement only: the host is open and may run the job, its measured
        idle CPU covers the job's ask, its measured memory is under the capacity line (policy room.mem_capacity_pct,
        92) and its measured free disk less the job's own need is above the floor. No guard, reservation, forecast or
        order rule takes a host out of room; a capacity rule of the registry does."""
        report = job.hosts.get(host)
        if not isinstance(report, dict) or (job.pin and host != job.pin) or self.is_closed(host, self.clock):
            return False
        if rule_id is not None and rule_id in ciq_rules.ids():
            if ciq_rules.rule(rule_id)["kind"] == "capacity" or rule_id == "probe_missing":
                return False
        elif rule_id is not None:
            return False                   # a refusal outside the registry: no measurement to judge it by
        if deny is not None and deny.get("room") is False:
            return False                   # the refusal site measured no room without its own rule
        if deny is None and not report.get("fit"):
            _, room = ciq_rules.text_room(report.get("msg") or "", self.policy)
            if room is not True:
                return False               # the caller's text holds no measured value with room
        cores, busy = number(report.get("cores")), number(report.get("cpu"))
        if cores and busy is not None:
            limit = job.cpu_line_pct or 100.0
            if 100 * busy / cores >= limit or cores - busy < max(0.5, min(job.cpu, cores)):
                return False
        line = ciq_rules._mem_line(self.policy)
        for key in ("memory_guard", "disk_guard"):
            checks = report.get(key)
            if key in report and not isinstance(checks, list):
                return False
            for check in checks or ():
                if not isinstance(check, list) or len(check) != 4:
                    return False
                op, value, limit, why = check
                if not memory_number(value):
                    return False
                if (op == "lt" and value < limit) or (op == "gt" and value > limit) or (op == "eq" and value == limit):
                    if ciq_rules.classify(why)[0] != "mem_used" or value >= line:
                        return False
        inputs = report.get("disk_inputs")
        if isinstance(inputs, dict):
            free, floor, need = (number(inputs.get(key)) for key in ("free_gib", "floor_gib", "need_gib"))
            if None not in (free, floor, need) and free - need < floor:
                return False
        return True

    def rule_meter_step(self, job, now, rules, room, has_turn):
        """The with-room meter by rule: the seconds since the last pass (at most 30) belong to the state of that pass.
        Counters (policy room, per minute): ruleall|<lane>|<rule> refused job-s, rule|<lane>|<rule> job-s in which the
        rule refused a host with measured room, with_room_s[_<lane>] job-s in which any refused host had room (the job
        counts once)."""
        step = 0.0 if job.meter_since is None else min(30.0, max(0.0, now - job.meter_since))
        job.meter_since = now
        if step and job.meter_state is not None:
            by_rule, any_room = job.meter_state
            for rule_id, with_room in by_rule.items():
                self.room_add(now, "ruleall|%s|%s" % (job.lane, rule_id), step)
                if with_room:
                    self.room_add(now, "rule|%s|%s" % (job.lane, rule_id), step)
            if any_room:
                self.room_add(now, "with_room_s", step)
                self.room_add(now, "with_room_s_" + job.lane, step)
        if has_turn:
            job.meter_state = None
            return
        by_rule = {}
        for host, rule_id in rules.items():
            by_rule[rule_id] = by_rule.get(rule_id, False) or bool(room.get(host))
        job.meter_state = (by_rule, any(room.values())) if by_rule else None

    def take_provider(self, msg):
        """The provider of a `take` (op take): `provider` (wire API 2). None = a start on a mini."""
        provider = msg.get("provider")
        return provider if isinstance(provider, str) and overflow.ID.match(provider) else None

    def lease_receipt(self, provider, value):
        """The logged fields of a lease receipt of this provider, or {} when it matches no receipt check of the
        provider's funding sources (price 0 and the source's own values: overflow.receipt)."""
        block, _ = self.overflow_block()
        sources = (((block or {}).get("providers") or {}).get(provider) or {}).get("funding") or []
        return overflow.receipt(value, sources)

    def overflow_settings(self, provider):
        """The policy settings of one provider ({} when the block cannot be used or has no such provider)."""
        block = self.policy.get("overflow_providers")
        if not provider or overflow.check_block(block) is not None:
            return {}
        settings = (block.get("providers") or {}).get(provider)
        return settings if isinstance(settings, dict) else {}

    CLIENT_EVENTS = {"proof_set": ("verdict", "shards", "workers", "starts", "wall_s", "tree", "commit", "repo", "rerun",
                                   "passed", "failed", "skipped")}

    def client_event(self, msg, now):
        """Write a client's fact to the log (op event). Only the known kinds and their known fields; a value is a number
        or a short text. -> True when it was written."""
        kind = str(msg.get("ev") or "")
        if kind == "batch_finished":
            batch = merge_batch_identity(msg.get("merge_batch"), "batch")
            if self.policy.get("sampler") and msg.get("host") in self.policy.get("minis", []):
                return False
            if not batch or type(msg.get("pid")) is not int:
                return False
            for job in self.jobs.values():
                if (job.restored is not None and job.client_id == msg.get("id") and job.pid == msg["pid"]
                        and job.merge_batch == batch and job.host == msg.get("host")):
                    self.restored_drop(job, now, "its client finished the batch job")
                    return True
            return False
        provider = kind[:-len(LEASE_EVENT)] if kind.endswith(LEASE_EVENT) else None
        if provider and provider in self.provider_ids():
            # a project lease receipt of a provider (`<provider>_project_lease`; the watcher of the provider sends it)
            receipt = self.lease_receipt(provider, msg)
            project = msg.get("project")
            seq = msg.get("source_seq")
            if (not receipt or not isinstance(project, str) or not re.fullmatch(r"[a-z0-9-]{1,40}", project)
                    or type(seq) is not int or not 1 <= seq <= 9007199254740991):
                return False
            if seq > self.lease_cursors.get((provider, project), 0):
                self.log({"t": now, "ev": kind, "project": project, "source_seq": seq, **receipt})
                self.lease_cursors[(provider, project)] = seq
            return True
        fields = self.CLIENT_EVENTS.get(kind)
        if not fields:
            return False
        row = {"t": now, "ev": kind}
        for key in fields:
            value = msg.get(key)
            if isinstance(value, bool) or value is None:
                continue
            if isinstance(value, (int, float)):
                row[key] = value
            elif isinstance(value, str):
                row[key] = value[:200]
        self.log(row)
        return True

    def set_day_starts(self, provider, found, now):
        """Open or close a provider's day window from its free day starts (limits.day_starts): open at `open_at` or
        more, closed under `close_under`, no change between them. found: (free starts, observed at) from its plugin
        or None. -> True when the state changed."""
        rule = overflow.day_rule(self.overflow_settings(provider))
        if rule is None:
            return False
        on, off, age = rule
        was = bool((self.windows.get(provider) or WINDOW_START).get("open"))
        day, at = (number(found[0]), number(found[1])) if found else (None, None)
        if off > on:                       # it would close at the next reading after it opened
            state, day, why = False, None, "limits.day_starts close_under is above open_at"
        elif day is None or not overflow.fresh(at, now, age):
            state, day, why = False, None, "no fresh count of free day starts"
        else:
            state = day >= off if was else day >= on
            why = "%d free day starts (%s)" % (day, "open; closes under %d" % off if state else "closed; opens at %d" % on)
        self.windows[provider] = {"open": state, "day": day, "at": None if at is None else round(at, 1), "why": why}
        if state != was:
            self.changed += 1
            self.log({"t": now, "ev": "%s_window" % provider, "open": state, "day": day, "why": why})
        return state != was

    def router_guards(self, job):
        """Apply a client guard before scheduling the host."""
        for host, report in list(job.hosts.items()):
            if not isinstance(report, dict) or "router_guards" not in report:
                continue
            report = dict(report)
            guards = report.pop("router_guards")
            job.hosts[host] = report
            if not report.get("fit"):
                continue
            for guard in guards if isinstance(guards, list) else [{"msg": "invalid router guard"}]:
                guard = guard if isinstance(guard, dict) else {"msg": str(guard)}
                text = str(guard.get("msg") or "router guard")[:160]
                report.update(fit=False, why=str(guard.get("why") or "router"), msg=text)
                report.pop("cap", None)
                break

    def refuse(self, rule_id, why, kind, job=None, room=None, **extra):
        return ciq_rules.refuse(rule_id, why, kind, job=job, room=room, **extra)

    def refuse_text(self, why, kind, fallback, job=None, room=None, **extra):
        """A refusal whose text a caller made (a reported guard): its rule is the registry's rule for the text."""
        rule_id = ciq_rules.classify(why)[0] or fallback
        return self.refuse(rule_id, why, kind, job=job, room=room, **extra)

    def disk_refusal(self, job, host, now):
        report = job.hosts.get(host)
        if not isinstance(report, dict) or "disk_inputs" not in report:
            why = reported_disk_guard(report)
            if why is not None:
                return self.refuse_text(why, "disk", "disk_floor")
            sample = self.sample(host, now) or {}
            if isinstance(sample.get("storage_budget"), dict):
                return self.refuse("probe_missing", "disk gate: budgeted host requires measured disk reservation", "disk")
            return None
        found = self.disk_floor_rule(host, now, report["disk_inputs"])
        return None if found is None else self.refuse(found[0], found[1], "disk", room=found[2])

    def disk_floor_rule(self, host, now, inputs):
        """The disk floor on heavy's disk facts, with a newer sampler reading of free space when there is one.
        -> (rule id, text, measured room without the rule) or None."""
        if not isinstance(inputs, dict):
            return "probe_missing", "disk gate: invalid disk reservation facts", None
        free, floor, need, measured = (
            number(inputs.get(key)) for key in ("free_gib", "floor_gib", "need_gib", "measured_at"))
        if None in (free, floor, need, measured):
            return "probe_missing", "disk gate: incomplete disk reservation facts", None
        sample = self.sample(host, now) or {}
        sampled_at = number(sample.get("t"))
        sampled_free = number(sample.get("disk_free_gb"))
        if sampled_at is not None and sampled_at >= measured and not sample.get("disk_slow") and sampled_free is not None:
            free, measured = sampled_free * 1e9 / 2**30, sampled_at
        if now - measured > float(self.policy["fresh_s"]):
            return "probe_missing", "disk gate: stale disk measurement", None
        if free - need < floor:
            return "disk_floor", "disk gate (CIQ): %.2f free - %.2f need < %.2f GiB" % (free, need, floor), False
        return None

    def mem_refusal(self, job, host, now):
        """Respect the memory guard that the caller reported for the host."""
        guard = reported_memory_guard(job.hosts.get(host))
        return None if guard is None else self.refuse_text(guard, "mem", "mem_pressure")

    def running_on(self, host, but=None):
        return [other for other in self.jobs.values() if other is not but and other.state == "running" and other.host == host]

    def part_cap_refusal(self, job, host, now):
        there = (other for other in self.jobs.values() if other is not job and not other.dry
                 and ((other.state == "running" and other.host == host)
                      or (other.state == "waiting" and self.turn_live(other, host, now))))
        if job.lane in ("release", "batch", "work") and any(host in hosts for hosts in self.pair_hosts.values()):
            there = list(there)
            if refusal := self.pair_refusal(job, host, now, there):
                return refusal
        return self.part_limit_refusal(job, host, there)

    def pair_refusal(self, job, host, now, there):
        """Keep a lone part free for a sibling that could take this host in place of job."""
        running = [other for other in there if other.state == "running"]
        if len(running) != 1:
            return None
        first = running[0]
        group, batch = first.part.get("group"), self.batch_member(first)
        if not batch or host not in self.pair_hosts.get(group, ()):
            return None

        def sibling(other):
            return self.batch_member(other) == batch and other.part.get("group") == group

        if sibling(job):
            return None
        for other in self.jobs.values():
            if (other.dry or other.state != "waiting" or not sibling(other) or other.batch_held
                    or (other.pin and other.pin != host)
                    or any(h != host and self.turn_live(other, h, now) and not self.is_closed(h, now)
                           for h in other.turn)):
                continue
            if self.part_limit_refusal(other, host, running) or not self.host_fit(other, host, now, cpu=True):
                continue
            report = other.hosts[host]
            if self.placement_report(report) and self.reserve_refusal(other, host, report, now):
                continue
            return self.refuse("suite_part_cap", f"part cap {host} {group}* waiting for {other.id}", "part_cap", job=other.id)
        return None

    def part_limit_refusal(self, job, host, there):
        if (stream := ciq_rules.batch_stream(job.batch_key, self.batch_co_streams())) is not None:
            there = list(there)
            if mate := ciq_rules.co_stream_mate(job.batch_key, stream, there, self.batch_co_streams()):
                return self.refuse("suite_part_cap", f"part cap {host} {mate}* 1/1", "part_cap")
        if not (group := job.part.get("group")):
            return None
        if not (cap := job.part["overrides"].get(host, job.part["default"])):
            return None
        occupied = sum(group in other.part.get("groups", ()) for other in there)
        if occupied >= cap:
            return self.refuse("suite_part_cap", f"part cap {host} {group}* {occupied}/{cap}", "part_cap")
        return None

    def backfill_enabled(self):
        return (self.policy.get("turns") or {}).get("backfill") is True

    def turn_preference(self, job, host):
        report = job.hosts.get(host) or {}
        measured = self.placement_report(report)
        if measured:
            room = self.placement_room(job, host, report, self.clock)
            idle = room.free if room is not None else None
        else:
            room, idle = None, self.idle_cores(report)
        cores = number(report.get("cores"))
        running = self.running_on(host)
        mac_load = math.inf
        if host in MAC_WORK_HOSTS and cores:
            busy = room.measured if room else 0.0
            if (not measured and idle is not None and (at := number(report.get("cpu_at"))) is not None
                    and 0 <= self.clock - at <= self.placement_max_age(host)):
                busy = cores - idle
            mac_load = max(sum(number(other.cpu) or 0.0 for other in running), busy) / max(1e-9, cores - ciq_rules.host_reserve(self.policy, host)[0])
        if idle is not None and (host in MAC_WORK_HOSTS or measured):
            load, load_at, _ = self.measured_load(host, report, self.clock)
            if load is not None and cores:
                idle /= max(1.0, load / cores)
                idle -= max(0.0, load + self.load_pending(host, job, load_at, report, cores) - cores)
        return mac_load, (idle is None, -(idle or 0.0), sum(other is not job for other in running), host)

    def host_yields_to_browser(self, host, job, now):
        """Keep browser work and host-exclusive jobs (such as the headed session) ahead of a soft batch preference."""
        for other in self.jobs.values():
            if other is job or other.dry:
                continue
            if other.batch_key and job.batch_key and other.batch_key[0] == job.batch_key[0] and other.lane == "batch":
                continue     # same project's complementary batch stream runs on the remaining hosts
            exclusive = (other.pin == host
                         or (bool(other.hosts)
                             and {h for h, r in other.hosts.items() if isinstance(r, dict) and r.get("fit")} == {host}))
            if other.cls != "browser" and not exclusive:
                continue
            if other.state == "running" and other.host == host:
                return True
            if other.state == "waiting":
                report = other.hosts.get(host)
                if (isinstance(report, dict) and report.get("fit")
                        and other.report_at is not None and now - other.report_at <= self.policy["fresh_s"]):
                    return True
        return False

    def preferred_turn_host(self, job, hosts, now):
        """First soft-preferred host in hosts that is clear of browser/exclusive work and under two batch parts."""
        key = self.batch_member(job)
        preferred = ciq_rules.stream_preferred_hosts(key, ciq_rules.batch_stream_prefer_hosts(self.policy))
        for host in preferred:
            if host not in hosts or self.host_yields_to_browser(host, job, now):
                continue
            if sum(1 for other in self.running_on(host, but=job) if other.batch_key == key) >= 2:
                continue
            return host
        return None

    def prefer_sibling_turn(self, job, turn, deny, now):
        """Yield one pass while a same-batch sibling holds one_turn on a soft-preferred host with room for both."""
        key = self.batch_member(job)
        preferred = ciq_rules.stream_preferred_hosts(key, ciq_rules.batch_stream_prefer_hosts(self.policy))
        if not preferred or any(host in turn for host in preferred):
            return False
        for host in preferred:
            blocker = deny.get(host)
            if not blocker or blocker.get("rule") != "one_turn" or not (holder_id := blocker.get("job")):
                continue
            holder = self.jobs.get(holder_id)
            if not holder or holder.dry or holder.batch_key != key or self.host_yields_to_browser(host, job, now):
                continue
            if sum(1 for other in self.running_on(host, but=job) if other.batch_key == key) >= 1:
                continue
            report = job.hosts.get(host)
            if self.placement_report(report):
                room = self.placement_room(job, host, report, now)
                if room is None or room.free - self.placement_need(holder) + 1e-9 < self.placement_need(job):
                    continue
            return True
        return False

    def turn_host(self, job, hosts):
        existing = [host for host in hosts if host in job.turn]
        if not existing and (preferred := self.preferred_turn_host(job, hosts, self.clock)):
            return preferred
        keys = {host: self.turn_preference(job, host) for host in existing or hosts}
        first = min(keys, key=lambda host: keys[host][1])
        macs = [host for host in keys if host in MAC_WORK_HOSTS] if not existing and first in MAC_WORK_HOSTS else []
        return min(macs, key=keys.get) if macs else first

    @staticmethod
    def placement_report(report):
        return isinstance(report, dict) and report.get("placement_cpu") is True

    def placement_setting(self, key):
        default = DEFAULT_POLICY["placement"][key]
        settings = self.policy.get("placement") or {}
        value = number(settings.get(key)) if isinstance(settings, dict) else None
        return default if value is None else value

    def placement_late(self, job, now):
        return now - job.submitted >= self.placement_setting("late_after_s")

    @staticmethod
    def placement_reading(report):
        at, busy = number(report.get("cpu_at")), number(report.get("cpu"))
        if at is None or busy is None:
            return None
        jobs = report.get("cpu_jobs")
        return CpuReading(at, busy, jobs if isinstance(jobs, dict) else {})

    def note_placement_sample(self, host, report, now):
        row = self.placement_reading(report)
        if row is None or not 0 <= now - row.at <= PLACEMENT_WINDOW_S:
            return
        samples = self.placement_samples.setdefault(host, {})
        for bucket in list(samples):
            if now - samples[bucket][-1].at > PLACEMENT_WINDOW_S:
                del samples[bucket]
        bucket = int(row.at // PLACEMENT_BUCKET_S)
        first, latest = samples.get(bucket, (row, row))
        samples[bucket] = (row if row.at < first.at else first, row if row.at >= latest.at else latest)

    @staticmethod
    def placement_defaults_to_full_ask(job):
        lanes = ciq_rules.FULL_CPU_ASK_LANES
        return job.preland or job.lane in lanes

    def placement_need(self, job):
        ask = number(job.cpu) or 1.0
        cap = ciq_rules.placement_cap(self.policy, job.lane)
        return min(ask, cap) if cap is not None else ask

    def placement_readings(self, host, report, now, *, include_sampler=True):
        readings = [row for pair in (self.placement_samples.get(host) or {}).values() for row in pair]
        if include_sampler and isinstance(self.samples, SampleStore):
            readings.extend(self.samples.placement_readings(host, now - PLACEMENT_WINDOW_S))
        if row := self.placement_reading(report):
            readings.append(row)
        fresh = {row.at: row for row in readings if 0 <= now - row.at <= PLACEMENT_WINDOW_S}
        return ciq_rules.bucket_latest(fresh.values(), PLACEMENT_BUCKET_S), fresh

    def placement_grants(self, job, host, report, also):
        """Identify running jobs even before the next CPU sample."""
        grants = {}
        remote = report.get("cpu_grants")
        if isinstance(remote, dict):
            for job_id, row in remote.items():
                if isinstance(row, dict):
                    grants[job_id] = (number(row.get("cpus")), number(row.get("started")))
                else:       # old callers identify a live job without its age
                    grants[job_id] = (None, None)
        completed = report.get("completed")
        completed = completed if isinstance(completed, dict) else {}
        for other in self.jobs.values():
            if other.dry:
                continue
            if other.state == "running" and other.host == host:
                if other.started is not None and (number(completed.get(other.id)) or 0) >= other.started:
                    grants.pop(other.id, None)
                else:
                    grants[other.id] = (self.placement_need(other), other.started)
        grants.pop(job.id, None)
        if also is not None:
            grants.pop(also.id, None)
        return grants

    def placement_max_age(self, host):
        return min(PLACEMENT_WINDOW_S, max(15, self.sample_max_age(host)))

    def placement_sampler_fresh(self, host, now):
        if (self.sessions.get(host) or {}).get("paused"):
            return False
        got = self.samples.get(host)
        if got is None:
            return False
        at, data = got
        stamp = number(data.get("t"))
        age = now - (at if stamp is None else stamp)
        return (0 <= age <= self.placement_max_age(host)
                and number(data.get("cpu_busy")) is not None)

    def sample_gap_tick(self, now):
        hosts = set(self.policy.get("minis") or ()) if self.policy.get("sampler") else set()
        self.sampler_gaps = {host: gap for host, gap in self.sampler_gaps.items() if host in hosts}
        for host in sorted(hosts):
            if self.placement_sampler_fresh(host, now):
                self.sampler_gaps.pop(host, None)
                continue
            got = self.samples.get(host)
            baseline = now
            if got is not None and number(got[1].get("cpu_busy")) is not None:
                stamp = number(got[1].get("t"))
                baseline = min(now, got[0], stamp if stamp is not None else now)
            at, logged = self.sampler_gaps.setdefault(host, (baseline, False))
            if not logged and now - at > 30:
                self.sampler_gaps[host] = (at, True)
                self.log({"t": now, "ev": "sampler_no_fresh_sample", "host": host,
                          "age_s": round(now - at, 1), "paused": bool((self.sessions.get(host) or {}).get("paused"))})

    def placement_room(self, job, host, report, now, also=None):
        sampled = self.policy.get("sampler") and host in (self.policy.get("minis") or ())
        probe_fallback = sampled and not self.placement_sampler_fresh(host, now)
        if probe_fallback:
            session = self.sessions.get(host) or {}
            probe = self.placement_reading(report)
            if (not session.get("paused") or session.get("paused_why") != "other load"
                    or probe is None or not 0 <= now - probe.at <= self.placement_max_age(host)):
                return None
        cores = number(report.get("cores"))
        readings, fresh = self.placement_readings(host, report, now, include_sampler=not probe_fallback)
        if not cores or not readings:
            return None
        latest = max(readings, key=lambda row: row.at)
        if now - latest.at > self.placement_max_age(host):
            return None
        grants = self.placement_grants(job, host, report, also)
        warm_s = self.placement_setting("warmup_s")
        # Hand off a grant to measured CPU only when a sample covers the end of its warmup.
        settled = max((at + warm_s for _, at in grants.values() if at is not None and at + warm_s <= latest.at),
                      default=-math.inf)
        readings = [row for row in readings if row.at >= settled]
        measured = cores if latest.busy >= cores else min(cores, sum(row.busy for row in readings) / len(readings))
        warmup = self.placement_warmup(readings, fresh, grants, latest.at)
        return CpuRoom(cores - measured - warmup, measured, warmup, bool(grants or latest.jobs))

    def placement_warmup(self, readings, fresh, grants, sampled_at):
        warmup_s = self.placement_setting("warmup_s")
        warming = sorted(((started, job_id, grant) for job_id, (grant, started) in grants.items()
                          if grant is not None and started is not None and started + warmup_s > sampled_at), reverse=True)
        if not warming:
            return 0.0
        newest_first = sorted(fresh, reverse=True)
        baselines = {job_id: next((fresh[at] for at in newest_first if at <= started), None)
                     for started, job_id, _ in warming}
        observed = collections.defaultdict(float)
        for row in readings:
            attributed = {job_id: cpu for job_id, value in row.jobs.items() if (cpu := number(value)) is not None}
            unattributed = max(0.0, row.busy - sum(attributed.values()))
            credited = 0.0
            for started, job_id, grant in warming:
                if row.at < started:
                    continue
                used = attributed.get(job_id)
                if used is None:
                    baseline = baselines[job_id]
                    if baseline is None or row.at == started:
                        continue
                    # Host CPU and process attribution can update at different times.
                    baseline_attributed = sum(number(baseline.jobs.get(key)) or 0.0 for key in attributed)
                    baseline_unattributed = max(0.0, baseline.busy - baseline_attributed)
                    used = min(grant, max(0.0, unattributed - baseline_unattributed - credited))
                    credited += used
                observed[job_id] += used
        return sum(max(0.0, grant - observed[job_id] / len(readings)) for _, job_id, grant in warming)

    def placement_refusal(self, job, host, report, now):
        room = self.placement_room(job, host, report, now)
        if room is None:
            return ciq_rules.refuse("cpu_busy", "CPU placement: no fresh measurement", "cpu", room=False)
        need = self.placement_need(job)
        cores = number(report.get("cores"))
        if self.placement_defaults_to_full_ask(job) or ciq_rules.placement_cap(self.policy, job.lane) is not None:
            fits = room.free > 0 and room.free + 1e-9 >= need
        elif need > cores:
            fits = not room.occupied and room.free > 0
        else:
            overcommit = max(1.0, self.placement_setting("overcommit"))
            required = 0.5 if need <= 1 else need - cores * (overcommit - 1)
            fits = room.free + 1e-9 >= required
        if (not fits
                or (job.cpu_line_pct is not None and 100 * room.measured >= job.cpu_line_pct * cores)):
            return ciq_rules.refuse(
                "cpu_busy", "CPU placement: %.2f free, %.2f needed, %.2f busy, %.2f warmup" %
                (room.free, need, room.measured, room.warmup), "cpu", room=False)
        return None

    def reserve_refusal(self, job, host, report, now):
        """Enforce placement.reserve_by_host using live CPU measurements and sample memory."""
        reserve = ciq_rules.host_reserve(self.policy, host)
        if job.dry or not any(reserve):
            return None
        cores = number(report.get("cores"))
        room = self.placement_room(job, host, report, now)
        if not cores or room is None:
            return None
        if reserve[0] > 0:
            refusal = ciq_rules.reserve_cpu_refusal(
                max(0.0, cores - reserve[0]), room.measured, room.warmup, job.cpu, room.occupied, job.cpu_line_pct)
            if refusal is not None:
                return refusal
        if reserve[1] > 0 and job.mem_gb and self.placement_sampler_fresh(host, now):
            sample = (self.samples.get(host) or (None, {}))[1]
            total, free = number(sample.get("mem_gb")), number(sample.get("mem_free_gb"))
            if total and free is not None:
                return ciq_rules.reserve_mem_refusal(total, reserve[1], max(0.0, total - free), job.mem_gb, room.occupied)
        return None

    def measured_load(self, host, report, now):
        """Return load1, sample time and source, preferring the queue sample to the client probe."""
        sample = self.sample(host, now) or {}
        load = number(sample.get("load1"))
        if load is not None:
            return load, number(sample.get("t")) or now, "sample"
        loads = (report or {}).get("load") if isinstance(report, dict) else None
        if isinstance(loads, (list, tuple)) and loads:
            load = number(loads[0])
            if load is not None:
                return load, number(report.get("cpu_at")) or now, "report"
        return None, None, None

    LOAD_TAU_S = 60.0          # macOS and Linux load1: an exponential average over 1 min (5 s ticks)
    def load_pending(self, host, job, load_at, report, cores):
        """Return CPU asks not yet reflected in load1 at the time of its sample."""
        completed = (report or {}).get("completed") if isinstance(report, dict) else None
        completed = completed if isinstance(completed, dict) else {}
        pending = 0.0
        for other in self.running_on(host, but=job):
            grant = other.granted_at if other.granted_at is not None else other.started
            if grant is None or (number(completed.get(other.id)) or 0) >= grant:
                continue
            ask = max(0.0, min(cores, other.cpu or 0.0))
            age = load_at - grant
            if age < 0:
                pending += ask
            elif age < 3 * self.LOAD_TAU_S:
                pending += ask * math.exp(-age / self.LOAD_TAU_S)
        return pending

    def can_fit(self, job, host, now, cpu=True):
        return self.host_fit(job, host, now, cpu) and self.part_cap_refusal(job, host, now) is None

    def host_fit(self, job, host, now, cpu):
        report = job.hosts.get(host)
        if not job.fits(host, now, self.policy["fresh_s"]):
            return False
        if self.placement_report(report) and (self.placement_refusal(job, host, report, now) is not None if cpu else
                                               self.placement_need(job) > (number(report.get("cores")) or 0)):
            return False
        return (reported_memory_guard(report) is None and self.disk_refusal(job, host, now) is None
                and self.prefer_refusal(job, host, now) is None)

    def can_delay(self, earlier, host, now):
        """An earlier job needs this host only while it can use it and has no turn elsewhere."""
        if not self.backfill_enabled():
            return True
        if self.is_closed(host, now) or not self.can_fit(earlier, host, now, cpu=False):
            return False
        own_turn = self.turn_live(earlier, host, now)
        if own_turn:
            return True
        return not any(self.turn_live(earlier, other, now) and not self.is_closed(other, now)
                       and self.can_fit(earlier, other, now)
                       for other in earlier.turn)

    def blocker(self, job, host, now):
        """The reason why an earlier job goes first on this mini, or None."""
        batch = self.batch_view(now)
        if self.home_work(job, host):
            return None
        best = None
        backfill = self.backfill_enabled()
        rank = self.lane_rank(job), job.rerun == "shadow"   # a shadow rerun yields to the real jobs of its lane too
        for other in self.jobs.values():
            if (other.dry or other.state != "waiting" or other.rerun == "shadow" or (self.lane_rank(other), False) >= rank
                    or not self.batch_eligible(other, batch)):
                continue
            fits = (self.can_delay(other, host, now) if backfill else
                    self.can_fit(other, host, now, cpu=False))
            if not fits:
                continue
            if best is None or self.order_key(other) < self.order_key(best):
                best = other
        return self.order_refusal(job, host, now, best)

    @staticmethod
    def home_work(job, host):
        """Agent work starts on the home host at once, with no queue wait of ours; only the kernel protection of the
        CI slice guards the agents. No CPU placement, load line, order or
        one-turn rule of CIQ applies there. Memory, disk and close stay."""
        return job.lane == "work" and host == AGENT_HOME_HOST

    def turn_refusal(self, job, host, now):
        """One open turn per host (rule one_turn): even an earlier job waits until the holder starts or loses the turn
        (turn to start: p50 0.3 s, p90 2.6 s), so two jobs never race for the last room of a host.
        A job in cooldown cannot take a turn on this host until the cooldown ends."""
        holder = None if self.home_work(job, host) else self.turn_holder(host, now, but=job)
        if holder is not None:
            return ciq_rules.refuse("one_turn", "turn on %s given to %s %.0fs ago" % (
                host, holder.id, now - holder.turn[host]), "turn", job=holder.id)
        if job.cool.get(host, 0) > now:
            return ciq_rules.refuse("one_turn", "previous turn not taken; host cooling down", "turn")
        return None

    def prefer_refusal(self, job, host, now):
        """A rerun waits for another capable host until prefer_until: one that fits now or is refused only for load,
        busy slots or copy-in slots. With no such host, or from prefer_until on, its first run's host takes it."""
        if host not in job.prefer_not or now >= job.prefer_until:
            return None
        others = sorted(h for h, r in job.hosts.items() if h not in job.prefer_not and isinstance(r, dict)
                        and (r.get("fit") or r.get("why") in ("cpu", "copy", "class") + POLICY_WHY) and not self.is_closed(h, now))
        return ciq_rules.refuse("prefer_other_host", "rerun prefers %s for %.0fs" % (",".join(others), job.prefer_until - now),
                                "prefer") if others else None

    def order_refusal(self, job, host, now, best):
        """The order part of blocker(): best (the first waiting job in order that can use the host) goes first unless
        the host holds both; else None."""
        if best is not None and self.room_for_both(job, best, host):
            best = None                    # the host's measured idle CPU holds both jobs: the earlier one loses nothing
        if best is None:
            return None
        return self.refuse("queue_order", "%s (%s) goes first: %s jobs yield to %s jobs" % (
            best.id, best.lane, job.lane, best.lane), "order", job=best.id)

    def room_for_both(self, job, earlier, host):
        """An earlier job blocks a host only while the host cannot start both.
        True when the host's measured idle CPU covers both asks."""
        report = job.hosts.get(host)
        if self.placement_report(report):
            room = self.placement_room(job, host, report, self.clock, also=earlier)
            return room is not None and room.free >= self.placement_need(job) + self.placement_need(earlier)
        idle = self.idle_cores(report)
        return idle is not None and idle >= max(0.5, job.cpu) + max(0.5, earlier.cpu)

    def short_turn_ttl(self, host):
        settings = self.policy.get("placement") or {}
        values = settings.get("turn_ttl_s_by_host") if isinstance(settings, dict) else None
        if isinstance(values, dict) and host in values:
            return number(values[host])
        limits = (self.policy.get("sampler_limits") or {}).get(host) or {}
        return 10 if number(limits.get("max_self_pct")) else None

    def turn_live(self, job, host, now):
        since = job.turn.get(host)
        if since is None or job.cool.get(host, 0) > now:
            return False
        short = self.short_turn_ttl(host)
        return now - since < short if short else now - since <= self.policy["grant_s"]

    def offer_holds(self, job, now):
        """A local or lease offer holds the turn until resolved; with take_refusal, for grant_s from the batch's first."""
        return not job.take_refusal or ciq_rules.clamp_offer(self.offers, job.batch_key, now, self.policy["grant_s"])

    def expire_turns(self, now, reporting=None):
        for job, offered in [(job, self.offers.get(job.batch_key)) for job in self.jobs.values() if job.state == "waiting"]:
            if None in job.batch_grant and not self.offer_holds(job, now):
                job.batch_grant.discard(None)
                self.changed += 1
                self.log({"t": now, "ev": "offer_expired", "job": job.id, "age_s": None if offered is None else round(now - offered, 1)})
            for host, since in list(job.turn.items()):
                short, live = self.short_turn_ttl(host), self.turn_live(job, host, now)
                # a Mac grant ends with its turn, also for a caller that hangs: heavy takes it with take_turn
                if live or (job is not reporting and not short and host not in job.batch_grant):
                    job.turn[host] = min(since, now) if live else None    # min: after a clock step back it ends grant_s from now
                    continue
                del job.turn[host]
                if host in job.batch_grant:
                    job.batch_grant.discard(host)
                    self.changed += 1
                if self.home_work(job, host) or job.cool.get(host, 0) > now:
                    continue
                job.failed[host] = job.failed.get(host, 0) + 1
                if short or job.failed[host] >= self.policy["failed_grants"]:
                    job.cool[host] = now + self.policy["cooldown_s"]
                    job.failed[host] = 0
                    self.log({"t": now, "ev": "cooldown", "job": job.id, "host": host})
                if short:
                    self.changed += 1
                    self.log({"t": now, "ev": "turn_expired", "job": job.id, "host": host,
                              "age_s": None if since is None else round(now - since, 1)})

    def turn_holder(self, host, now, but=None):
        """The waiting job that holds an open turn on host (one turn per host, policy turns), or None."""
        for other in self.jobs.values():
            if other is not but and not other.dry and other.state == "waiting" and self.turn_live(other, host, now):
                return other
        return None

    def lane_rank(self, job):
        order = (self.policy.get("lane_priority") or {}).get("order") or DEFAULT_POLICY["lane_priority"]["order"]
        return order.index(job.lane) if job.lane in order else len(order)

    def order_key(self, job):
        # an "on" rerun's caller already waited: it goes first in its lane; a shadow rerun goes after every real job
        return self.lane_rank(job), {"on": 0, None: 1}.get(job.rerun, 2), job.due, job.submitted, job.id

    def goes_before(self, other, job):
        return self.order_key(other) < self.order_key(job)

    @staticmethod
    def idle_cores(report):
        """Measured idle cores of a host in a client's report (cores - CPU busy), or None."""
        if not isinstance(report, dict):
            return None
        cpu, cores = number(report.get("cpu")), number(report.get("cores"))
        if cpu is None or not cores:
            return None
        return max(0.0, cores - cpu)

    # ---- activity counters (policy room) ------------------------------------------------------
    def scoreboard_waiting(self):
        return (job for job in self.jobs.values() if job.state == "waiting" and not job.dry)

    def scheduler_hour(self, now):
        hour = self.scoreboard_hour
        if hour is not None and now >= hour.end:
            self.scoreboard_previous = hour.snapshot(hour.end, self.scoreboard_waiting(), self.placement_setting("late_after_s"))
            self.log({"t": now, "ev": "scheduler_scoreboard", **self.scoreboard_previous})
            hour = None
        if hour is None:
            self.scoreboard_hour = hour = ScoreboardHour(now)
        return hour

    def scoreboard_status(self, now):
        hour = self.scoreboard_hour
        current = None if hour is None else hour.snapshot(min(now, hour.end), self.scoreboard_waiting(),
                                                           self.placement_setting("late_after_s"))
        return {"current_hour": current, "previous_hour": self.scoreboard_previous}

    @staticmethod
    def scoreboard_load_sample(report):
        at = number(report.get("cpu_at"))
        if at is not None:
            loads = report.get("load")
            return at, number(loads[0]) if isinstance(loads, (list, tuple)) and loads else None
        sample = report.get("load_sample")
        if isinstance(sample, (list, tuple)) and len(sample) == 2:
            return number(sample[0]), number(sample[1])
        return None, None

    def scoreboard_host_samples(self, now):
        managed = MAC_WORK_HOSTS | {AGENT_HOME_HOST} | set(self.policy.get("minis") or ())
        sampled = set(self.policy.get("minis") or ()) if self.policy.get("sampler") else set()
        readings, need = {}, {}
        batch = self.batch_view(now)
        valid = {host: min(PLACEMENT_WINDOW_S, max(15, self.sample_max_age(host))) for host in managed}
        probe_hosts = set()
        for host in managed:
            session = self.sessions.get(host) or {}
            if session.get("paused"):
                if host in sampled and session.get("paused_why") == "other load":
                    probe_hosts.add(host)
            elif host not in sampled:
                probe_hosts.add(host)

        for host in managed & self.samples.keys():
            if self.placement_sampler_fresh(host, now):
                at, sample = self.samples[host]
                readings[host] = (number(sample.get("t")) or at, number(sample.get("cores")),
                                  number(sample.get("cpu_busy")), number(sample.get("load1")))

        for job in self.jobs.values():
            if job.dry or job.report_at is None or not 0 <= now - job.report_at <= self.policy["fresh_s"]:
                continue
            for host, report in job.hosts.items():
                if host not in managed or not isinstance(report, dict):
                    continue
                at, load = self.scoreboard_load_sample(report)
                if (host in probe_hosts and at is not None and 0 <= now - at <= valid[host]
                        and (host not in readings or at > readings[host][0])):
                    cores, busy = number(report.get("cores")), number(report.get("cpu"))
                    if cores and busy is not None:
                        readings[host] = (at, cores, busy, load)
                if (job.state == "waiting" and self.batch_eligible(job, batch)
                        and (not job.pin or host == job.pin)
                        and host not in job.mem_denied and not self.is_closed(host, now)
                        and (report.get("fit") or report.get("why") in ("cpu",) + POLICY_WHY)
                        and (job.denials.get(host) or {}).get("kind") not in ROOM_RESOURCE_DENIALS
                        and reported_disk_guard(report) is None and reported_memory_guard(report) is None):
                    need[host] = min(need.get(host, math.inf), self.placement_need(job))
        return readings, need

    def scoreboard_tick(self, now):
        hour = self.scheduler_hour(now)
        previous, self.scoreboard_sample_at = self.scoreboard_sample_at, now
        if previous is None or now <= previous:
            return
        elapsed = min(3.0, now - max(previous, hour.since))
        if not elapsed:
            return
        readings, need = self.scoreboard_host_samples(now)
        for host, (_, cores, busy, load) in readings.items():
            if cores is None or cores <= 0 or busy is None:
                continue
            idle = max(0.0, cores - busy)
            threshold = need.get(host, math.inf)
            hour.observe(host, elapsed, idle if idle >= threshold else 0.0, cores, busy, load)

    def room_hosts(self, job):
        """Hosts in the job's report that have room for it now (see policy room)."""
        out = []
        for host, report in job.hosts.items():
            if (not isinstance(report, dict) or (job.pin and host != job.pin)
                    or host in job.mem_denied or self.is_closed(host, self.clock)
                    or (job.denials.get(host) or {}).get("kind") in ROOM_RESOURCE_DENIALS
                    or reported_disk_guard(report) is not None or reported_memory_guard(report) is not None):
                continue
            if self.placement_report(report):
                if self.placement_refusal(job, host, report, self.clock) is None:
                    out.append(host)
                continue
            if report.get("fit"):
                out.append(host)
                continue
            idle = self.idle_cores(report)
            if report.get("why") in ("cpu",) + POLICY_WHY and idle is not None and idle >= max(job.cpu, 0.5):
                out.append(host)
        return out

    def room_add(self, now, key, value=1.0):
        minute = int(now // 60)
        row = self.room.setdefault(minute, {})
        row[key] = round(row.get(key, 0.0) + value, 1)
        keep_h = float((self.policy.get("room") or {}).get("keep_h", 24))
        if len(self.room) > keep_h * 60 + 5:
            for old in [m for m in self.room if m < minute - keep_h * 60]:
                del self.room[old]

    def room_wait_step(self, job, now, turn=()):
        """Count the seconds since the last pass (at most 30) in which a host that may run the job had room, and
        by cause. The seconds between two passes belong to the state of the EARLIER pass:
        a job that waited 15 s between its passes for a reason and got a turn at the second pass waited for that
        reason, not for its turn (when the later state was counted, "turn" took 566 of 2,600 s).
        The cause is the one of the room host with the most measured idle cores (a host that gives a turn first)."""
        step = 0.0 if job.room_since is None else min(30.0, max(0.0, now - job.room_since))
        job.room_since = now
        cause = job.room_cause
        if step and cause == "disk_capacity":
            self.room_add(now, "capacity|%s|disk" % job.lane, step)
        elif step and cause:
            job.room_wait += step
            self.room_add(now, "wait_room_s", step)
            self.room_add(now, "wait_room_s_" + job.lane, step)
            job.room_by[cause] = round(job.room_by.get(cause, 0.0) + step, 1)
            self.room_add(now, "cause|%s|%s" % (job.lane, cause), step)
            if cause == "turn" and job.room_cause_host:
                # the host of a turn that did not start by the next pass (the digest named linux1 for
                # turn seconds that the laptop copy-in slots and rsync failures caused)
                self.room_add(now, "turnhost|%s|%s" % (job.lane, job.room_cause_host), step)
        hosts = self.room_hosts(job)
        if hosts:
            host = max(hosts, key=lambda h: (h in turn, self.idle_cores(job.hosts.get(h)) or 0.0, h))
            job.room_cause = self.room_cause(job, host, turn, job.denials)
            job.room_cause_host = host
        elif any((job.denials.get(host) or {}).get("kind") == "disk" or report.get("why") == "disk"
                 for host, report in job.hosts.items()
                 if isinstance(report, dict) and (not job.pin or host == job.pin)):
            job.room_cause = "disk_capacity"
        else:
            job.room_cause = None

    # the client's CPU refusal texts (heavy peak_admission / measured_mini), mapped to one cause each
    ROOM_TEXTS = (
        (HOME_RULE, re.compile(r"overflow host: |runner reserve|only runner containers")),
        ("idle_floor", re.compile(r"no real CPU idle|below need")),
        ("suite_idle", re.compile(r"suite needs its peak in measured idle CPU: idle (?P<idle>[0-9.]+) - start-up charges (?P<pend>[0-9.]+) < (?P<need>[0-9.]+)")),
        ("idle_need", re.compile(r"needs its charge in measured idle CPU: idle (?P<idle>[0-9.]+) - start-up charges (?P<pend>[0-9.]+)")),
        ("cpu_target", re.compile(r"(?:accounted CPU|load1) (?P<acc>[0-9.]+) \+ pending (?P<pend>[0-9.]+) \+ reservation (?P<res>[0-9.]+) = [0-9.]+ > target (?P<target>[0-9.]+)")),
    )

    def room_cause(self, job, host, turn, deny):
        """Why a job with room on `host` did not start at this pass: turn (a start is due: heavy's final
        check or its copy-in slot), a queue rule (order, mem), or the client's CPU model:
        startup (CPU grants newer than the sample close it), suite_idle, idle_need,
        cpu_target (the model's charges of running jobs are above their measure), idle_floor,
        linux1_rule, rule (a lane or job rule), other."""
        if host in turn:
            return "turn"
        report = job.hosts.get(host) if isinstance(job.hosts.get(host), dict) else {}
        if report.get("fit"):
            kind = (deny.get(host) or {}).get("kind") or "order"
            if kind == "cpu" and deny[host].get("startup"):
                return "startup"
            return kind
        if report.get("why") in POLICY_WHY:
            return "rule"
        text = str(report.get("msg") or "")
        for cause, pattern in self.ROOM_TEXTS:
            m = pattern.search(text)
            if not m:
                continue
            values = {k: number(v) for k, v in m.groupdict().items()}
            if cause in ("suite_idle", "idle_need") and values.get("pend"):
                if values.get("idle") is not None and values.get("need") is not None and values["idle"] >= values["need"]:
                    return "startup"           # the measured idle CPU is enough: only the start-up charges close it
                if cause == "idle_need":
                    return "startup"
            if cause == "cpu_target" and values.get("pend") and None not in (values.get("acc"), values.get("res"), values.get("target")):
                if values["acc"] + values["res"] <= values["target"]:
                    return "startup"
            return cause
        return "other"

    def rules_status(self, now):
        totals = {}
        with_room = 0.0
        for minute, row in self.room.items():
            if minute <= int(now // 60) - 24 * 60:
                continue
            for key, seconds in row.items():
                kind, _, rest = key.partition("|")
                if kind in ("rule", "ruleall"):
                    rule_id = rest.split("|", 1)[-1]
                    if rule_id != "unregistered" and rule_id not in ciq_rules.ids():
                        continue
                    cell = totals.setdefault(rule_id, {"job_s": 0.0, "with_room_s": 0.0})
                    cell["with_room_s" if kind == "rule" else "job_s"] += seconds
                elif key == "with_room_s":
                    with_room += seconds
        return {"window_h": 24, "with_room_s": round(with_room), "by_rule": totals}

    def room_status(self, now):
        """Per clock hour (local time) and for the last 60 minutes: the counters of policy room."""
        minute = int(now // 60)
        last = {}
        hours = {}
        causes, cause_hours = {}, {}
        capacity, capacity_hours = {}, {}
        by_kind = {"cause": (causes, cause_hours), "capacity": (capacity, capacity_hours)}
        for m, row in self.room.items():
            label = time.strftime("%Y-%m-%dT%H", time.localtime(m * 60))
            bucket = hours.setdefault(label, {})
            for key, value in row.items():
                kind, separator, _ = key.partition("|")
                if separator and kind in ("rule", "ruleall"):
                    continue               # the rule meter: status `rules` (Queue.rules_status)
                if separator and kind in by_kind:
                    _, lane, cause = key.split("|", 2)
                    last_counters, hourly_counters = by_kind[kind]
                    row_h = hourly_counters.setdefault(label, {}).setdefault(lane, {})
                    row_h[cause] = round(row_h.get(cause, 0.0) + value, 1)
                    if m > minute - 60:
                        row_l = last_counters.setdefault(lane, {})
                        row_l[cause] = round(row_l.get(cause, 0.0) + value, 1)
                    continue
                bucket[key] = round(bucket.get(key, 0.0) + value, 1)
                if m > minute - 60:
                    last[key] = round(last.get(key, 0.0) + value, 1)
        waiting_room = [j.id for j in self.jobs.values() if j.state == "waiting" and not j.dry
                        and j.report_at is not None and now - j.report_at <= self.policy["fresh_s"] and self.room_hosts(j)]
        return {"last_60m": last, "by_hour": dict(sorted(hours.items())[-12:]),
                "cause_last_60m": causes, "cause_by_hour": dict(sorted(cause_hours.items())[-12:]),
                "capacity_last_60m": capacity, "capacity_by_hour": dict(sorted(capacity_hours.items())[-12:]),
                "waiting_with_room_now": len(waiting_room), "waiting_with_room_jobs": waiting_room[:20],
                "_doc": "wait_room_s[_lane]: "
                        "seconds that waiting jobs waited while a host that may run them had room; cause_last_60m / cause_by_hour: "
                        "the same seconds by lane and cause (Queue.room_cause: turn, order, "
                        "startup, suite_idle, idle_need, cpu_target, idle_floor, " + HOME_RULE + ", rule, other); capacity_last_60m / capacity_by_hour: disk waits that count separately."}

    def expire(self, now):
        self.clock = now
        self.expire_turns(now)
        live = {job.batch_key for job in self.jobs.values()}     # an offer outlives its batch for grant_s: a reconnect renews none
        self.offers = {k: at if k in live else min(at, now) for k, at in self.offers.items() if k in live or (at is not None and now - at <= self.policy["grant_s"])}
        return self.restored_check(now)

    def take_turn(self, job, host, now):
        """Consume a reservation before the client starts its remote work."""
        if job.state == "running" and job.host == host:
            return True
        if job.dry or job.state != "waiting" or not isinstance(host, str):
            return False
        if not self.turn_live(job, host, now) or self.is_closed(host, now):
            return False
        if refusal := self.part_cap_refusal(job, host, now):
            if refusal.get("job"):
                job.turn.pop(host, None)
                job.batch_grant.discard(host)
                self.changed += 1
            return False
        return self.take(job, host, now)

    def take(self, job, host, now, provider=None, receipt=None):
        """The client started on a mini, or got a lease of the overflow provider `provider` (its id: the job's state,
        host and start event are named after it)."""
        if job.dry:
            return True
        if provider is not None and provider not in self.provider_ids():
            # a queue state name or a provider out of the policy is no lease; heavy may hold one: leave a record
            self.log({"t": now, "ev": "lease_refused", "job": job.id, "provider": (provider if isinstance(provider, str) else repr(provider))[:80], "receipt": repr(receipt)[:300]})
            return False
        if job.state != "waiting":           # a start is counted once: only the same take again is true
            return job.state == (provider or "running") and job.host == (provider or host)
        managed = self.batch_member(job) is not None and self.policy["mode"] == "order"
        if job.batch_key is not None and not managed and not self.batch_eligible(job, self.batch_view(now)):
            return False                     # a shadow rerun: another project took the turn after its pass
        if managed:
            if job.batch_since is None:
                return False
            others = {other.batch_key for other in self.jobs.values()
                      if self.batch_member(other) and not other.dry and other.state != "waiting"} - {job.batch_key}
            view = self.batch_view(now)
            co_streams = self.batch_co_streams()
            if not batch_admits(job.batch_key, others, view.max_projects, co_streams, self.turn_streams) or job.take_refusal and not batch_admits(
                    job.batch_key, view.holders - {job.batch_key}, view.max_projects, co_streams, self.turn_streams, view.confirmed - {job.batch_key}):
                return False      # take_refusal: a late take (a slow lease claim) starts if no other batch holds
            if not job.take_refusal and not job.batch_grant and not (isinstance(host, str) and self.turn_live(job, host, now)):
                return False
        self.clock = now
        blocker = None if provider else (self.part_cap_refusal(job, host, now)
                                         or self.blocker(job, host, now) or self.turn_refusal(job, host, now))
        if blocker and managed and job.take_refusal and host == ciq_site.get("hosts.local_alias"):
            return False
        scoreboard = self.scheduler_hour(now)
        scoreboard.late_s += scoreboard.late_seconds(job, now, self.placement_setting("late_after_s"))
        scoreboard.started(job.lane, round(now - job.submitted, 1))
        policy = self.policy
        if job.rule_since is not None:
            job.rule_wait += now - job.rule_since
            job.rule_since = None
        lease = bool(provider)
        if lease:
            # self-check of the overflow rule: the job had the go at its last pass and no mini turn
            fits, go_age = list(job.last_turn), None if job.go_at is None else round(now - job.go_at, 1)
            if go_age is None or go_age > overflow.HOLD_S or fits:
                self.counts["spill_breaks"] += 1
                self.log({"t": now, "ev": "spill_break", "job": job.id, "mode": policy["mode"], "go_age": go_age,
                          "fits": fits, "full_for": None if job.nofit_since is None else round(now - job.nofit_since, 1),
                          "minis": {h: (r.get("why") or "fit") if isinstance(r, dict) else "?" for h, r in job.hosts.items()}})
            logged = self.lease_receipt(provider, receipt)
            if receipt is not None and not logged:     # the lease exists: record a receipt that no free check holds
                self.log({"t": now, "ev": "receipt_break", "job": job.id, "provider": provider, "receipt": repr(receipt)[:300]})
        else:
            # self-check of the order: no earlier job could use this mini
            # A job that took the mini with a valid turn is in order: an earlier job that reported after the grant
            # does not make the grant wrong. That case is logged as a race, not as a break.
            # Older clients can report a start they have already made.
            if blocker is not None:
                kind = "order_race" if host in job.turn else "order_break"
                self.counts[kind + "s"] = self.counts.get(kind + "s", 0) + 1
                self.log({"t": now, "ev": kind, "job": job.id, "host": host, "mode": policy["mode"],
                          "blocker": blocker.get("job"), "why": blocker.get("why"), "rule": blocker.get("rule")})
        job.state = provider if lease else "running"
        job.host = provider if lease else host
        job.started = now
        job.batch_grant.clear()
        self.offers.pop(job.batch_key, None)
        if managed:
            self.record_turn_stream(job.batch_key)
        job.granted_at = None if lease else job.turn.get(host)
        job.turn = {}
        self.changed += 1
        counter = provider if lease else "started"
        self.counts[counter] = self.counts.get(counter, 0) + 1
        self.log({"t": now, "ev": provider if lease else "start", "job": job.id, "host": job.host, "lane": job.lane,
                  "class": job.cls, "project": job.project, "wait": round(now - job.submitted, 1),
                  **({"merge_batch": job.merge_batch} if job.merge_batch else {}),
                  "rule_wait": round(job.rule_wait, 1), "free_wait": round(job.free_wait, 1), "free_by": dict(job.free_by), "passes": job.passes, "room_wait": round(job.room_wait, 1), "room_by": dict(job.room_by), "cpu": job.cpu, "short": job.short,
                  "placement_late": self.placement_late(job, now),
                  "turn_to_start": None if job.first_turn is None else round(now - job.first_turn, 1),
                  "late": round(now - job.due, 1), "full_for": None if job.nofit_since is None else round(now - job.nofit_since, 1),
                  "minis": {h: (r.get("why") or "fit") if isinstance(r, dict) else "?" for h, r in job.hosts.items()} if lease else None,
                  "shape": job.shape if lease else None,
                  **(logged if lease else {})})
        return True

    def lost(self, job, host, why, now):
        """The client had the turn and could not take the mini (the final check under the lock refused)."""
        if job.dry:
            return
        scoreboard = self.scheduler_hour(now)
        scoreboard.lost += 1
        job.turn.pop(host, None)
        if host is not None:
            job.batch_grant.discard(host)
        if isinstance(job.hosts.get(host), dict):
            job.hosts[host] = {"fit": False, "why": "lost", "msg": str(why)[:120]}
        # the fresh check under heavy's lock found no room: the time until the next pass is not a wait
        # with room, and the reason is logged
        job.room_cause = None
        self.room_add(now, "lost_" + str(host))
        last = self.lost_logged.get((job.id, host), 0.0)
        if now - last >= 60:
            scoreboard.lost_logged += 1
            self.lost_logged[(job.id, host)] = now
            if len(self.lost_logged) > 5000:
                self.lost_logged.clear()
            self.log({"t": now, "ev": "lost", "job": job.id, "host": host, "lane": job.lane, "why": str(why or "")[:160]})
        if job.cool.get(host, 0) <= now:
            job.failed[host] = job.failed.get(host, 0) + 1
            if job.failed[host] >= self.policy["failed_grants"]:
                job.cool[host] = now + self.policy["cooldown_s"]
                job.failed[host] = 0
        self.changed += 1

    def requeue(self, job, now, why):
        """A started job is back in the queue (copy-in failed, a provider refused the lease). It keeps its due time."""
        if job.dry or job.state == "waiting":
            return
        self.log({"t": now, "ev": "requeue", "job": job.id, "from": job.host, "why": str(why)[:160]})
        self.scheduler_hour(now).requeues += 1
        job.state, job.host, job.started = "waiting", None, None
        job.queued_since = now
        job.batch_grant.clear()
        job.report_at, job.hosts, job.nofit_since = None, {}, None
        job.usable, job.last_turn = [], []
        job.mem_denied = set()
        self.changed += 1

    def gone(self, job, now):
        """Keep a disconnected local worker in the same accounting as a restored job."""
        if self.jobs.get(job.id) is not job:
            return
        if (job.worker_identity and job.state == "running" and job.host in MAC_WORK_HOSTS
                and self.policy.get("sampler") and job.host in self.policy["minis"]):
            job.restored, job.cancel_after = now, now + RECONNECT_S
            self.changed += 1
            self.log({"t": now, "ev": "worker_disconnected", "job": job.id, "host": job.host})
            return
        if job.state == "waiting" and not job.dry:
            scoreboard = self.scheduler_hour(now)
            scoreboard.late_s += scoreboard.late_seconds(job, now, self.placement_setting("late_after_s"))
        del self.jobs[job.id]
        if job.dry:
            return
        self.clock = now
        self.changed += 1
        if job.rule_since is not None:
            job.rule_wait += now - job.rule_since
            job.rule_since = None
        if job.state == "waiting":
            self.counts["gone_waiting"] += 1
        self.log({"t": now, "ev": "end" if job.state != "waiting" else "left", "job": job.id, "host": job.host,
                  "lane": job.lane, "class": job.cls, "rule_wait": round(job.rule_wait, 1), "room_wait": round(job.room_wait, 1), "ran": None if job.started is None else round(now - job.started, 1),
                  "waited": round((job.started or now) - job.submitted, 1), "passes": job.passes})

    # ---- views --------------------------------------------------------------------------------------------
    def reason(self, job, turn, deny, go_label=None):
        if turn:
            return "turn on " + ",".join(sorted(turn))
        parts = []
        for host in sorted(job.hosts):
            report = job.hosts[host] if isinstance(job.hosts[host], dict) else {}
            if host in deny:
                parts.append("%s: %s" % (host, deny[host]["why"]))
            elif not report.get("fit"):
                parts.append("%s: %s" % (host, report.get("msg") or report.get("why") or "refused"))
        if go_label:
            parts.append("%s allowed" % go_label)            # an overflow go (the provider's label)
        return "; ".join(parts) or "no mini can run this job"

    def sample(self, host, now):
        """The last sample of a mini, or None ("no sample") when there is none or it is older than
        fit.sample_max_age_s."""
        got = self.samples.get(host)
        if got is None or now - got[0] > self.sample_max_age(host):
            return None
        return got[1]

    def disk_latency_status(self, host, now):
        got = self.samples.get(host)
        paused = (self.sessions.get(host) or {}).get("paused")
        row = got[1].get("disk_latency") if got and not paused else None
        return sampler.disk_status(host, row, now)

    def sample_max_age(self, host):
        """fit.sample_max_age_s (10 s), and at least two periods of a mini with its own sample period
."""
        limit = float((self.policy.get("fit") or {}).get("sample_max_age_s", 10))
        session = self.sessions.get(host) or {}
        if session.get("mode") == "lightweight":
            every = number(session.get("every_s"))
        else:
            every = number(((self.policy.get("sampler_limits") or {}).get(host) or {}).get("every_s"))
        return max(limit, 2 * every) if every else limit

    # ---- host close (an operator's `ciq close`, or a host reservation from ciq_rules.hold_state) --------
    def op_closed(self, host, now):
        row = self.closed.get(host)
        return isinstance(row, dict) and float(row.get("until") or 0) > now

    def is_closed(self, host, now=None):
        now = time.time() if now is None else now
        return self.op_closed(host, now) or ciq_rules.held(self.policy, host, self.samples, self.placement_sampler_fresh, now)

    def closed_refusal(self, host, now):
        if not self.is_closed(host, now):
            return None
        row, state = self.closed.get(host), ciq_rules.hold_state(self.policy, host, self.samples, self.placement_sampler_fresh, now)
        why = ciq_rules.HOLD_WHY[state] if not self.op_closed(host, now) else "%s (until %s)" % (
            row.get("reason") or "no reason", time.strftime("%H:%M", time.localtime(float(row["until"]))))
        return self.refuse("host_closed", "%s closed for new starts: %s" % (host, why), "closed")

    def closed_load(self, path, now):
        """Read CLOSED when it changed (ciq close/open write it); log each close and open, also the end by time, and each host reservation and release."""
        try:
            stamp = os.stat(path).st_mtime_ns
        except OSError:
            stamp = None
        before = {h for h in self.closed if self.op_closed(h, now)}
        if stamp != self.closed_stamp:
            self.closed_stamp = stamp
            self.closed, bad = ({}, None) if stamp is None else ciq_rules.load_closed(path, self.closed)
            if bad:
                self.log({"t": now, "ev": "closed_error", "path": path, "error": bad, "kept": sorted(self.closed)})
        after = {h for h in self.closed if self.op_closed(h, now)}
        for host in sorted(after - before):
            row = self.closed[host]
            self.log({"t": now, "ev": "close", "host": host, "reason": row.get("reason"), "until": row.get("until"),
                      "running": len(self.running_on(host))})
        for host in sorted(before - after):
            self.log({"t": now, "ev": "open", "host": host, "why": "ciq open" if host not in self.closed or
                      float(self.closed[host].get("until") or 0) > now else "its --for time ended"})
        self.owner_held, rows = ciq_rules.hold_rows(self.policy, self.samples, self.placement_sampler_fresh, self.owner_held, now)
        for row in rows:
            self.log(row)
        if before != after or rows:
            self.changed += 1

    LATE_KEEP_S = 3600

    def late_missed(self, caller, missed, now, limit=None):
        """A client's passes with no answer since its last answered one: {why: n}. Kept per caller, last hour too.
        limit: the client's reply limit now (it adapts); the highest and the last one are kept."""
        if not isinstance(missed, dict) or not missed:
            return
        row = self.late["callers"].setdefault(str(caller or "?")[:40], {"passes": 0, "by_why": {}, "recent": []})
        limit = number(limit)
        if limit is not None:
            row["limit_last_s"] = round(limit, 1)
            row["limit_max_s"] = max(row.get("limit_max_s", 0.0), round(limit, 1))
        for why, n in missed.items():
            try:
                n = max(0, int(n))
            except (TypeError, ValueError):
                continue
            why = str(why)[:40]
            row["passes"] += n
            row["by_why"][why] = row["by_why"].get(why, 0) + n
            row["recent"].append((now, n))
        row["recent"] = [r for r in row["recent"] if now - r[0] <= self.LATE_KEEP_S][-500:]
        row["last_at"] = now

    def late_slow(self, op, seconds, now):
        """The server took `seconds` to answer one op (read to write); kept when 0.5 s or more."""
        if seconds < 0.5:
            return
        row = self.late["slow_ops"].setdefault(str(op)[:20], {"over_05s": 0, "over_2s": 0, "max_s": 0.0})
        row["over_05s"] += 1
        row["over_2s"] += seconds >= 2
        row["max_s"] = max(row["max_s"], round(seconds, 2))
        row["last_at"] = now

    def late_lag(self, seconds):
        """The event loop woke `seconds` late (the 2 s tick): a loop that runs late answers late."""
        lag = self.late["loop_lag"]
        lag["max_s"] = max(lag["max_s"], round(seconds, 2))
        lag["over_1s"] += seconds >= 1
        lag["over_2s"] += seconds >= 2

    def late_status(self, now):
        callers = {}
        for name, row in self.late["callers"].items():
            callers[name] = {"passes": row["passes"], "by_why": dict(row["by_why"]),
                             "last_hour": sum(n for t, n in row["recent"] if now - t <= self.LATE_KEEP_S),
                             "last_ago_s": round(now - row.get("last_at", now))}
            for key in ("limit_last_s", "limit_max_s"):
                if key in row:
                    callers[name][key] = row[key]
        # the client's limit adapts from reply_timeout_s up to reply_limit_max_s; a client that learned
        # nothing starts at reply_cold_s; it connects again at once, then after 1, 2, 4 and 5 s
        return {"reply_timeout_s": 2.0, "reply_limit_max_s": 20.0, "reply_cold_s": 10.0, "retry_after_drop_s": 0, "retry_gap_max_s": 5,
                "since": self.late["since"], "callers": callers,
                "slow_ops": self.late["slow_ops"], "loop_lag": self.late["loop_lag"]}

    def host_watch(self, now):
        """Report file system event memory use and warn at host_watch_fseventsd_gb."""
        limit = float(self.policy.get("host_watch_fseventsd_gb", 3.0))
        out = {}
        for host, (at, data) in self.samples.items():
            value = number((data or {}).get("fseventsd_gb")) if isinstance(data, dict) else None
            if value is None or now - at > 120:
                continue
            out[host] = {"fseventsd_gb": value, "warn": value >= limit}
        return out

    def closed_status(self, now):
        return {h: dict(r, running_queue_jobs=len(self.running_on(h)), left_s=round(float(r["until"]) - now))
                for h, r in sorted(self.closed.items()) if self.op_closed(h, now)}

    STATE_FIELDS = ("id", "pid", "project", "lane", "cls", "kind", "cpu", "cpu_family_p90", "cpu_early", "cpu_early_by_host", "granted_at", "mem_gb", "short", "cmd",
                    "shape", "pin", "submitted", "due", "host", "started", "room_wait", "admission_class",
                    "cpu_line_pct", "merge_batch", "rerun", "part", "client_id", "worker_identity")

    def state_dump(self, path, now, every_s=5.0):
        """Save running jobs and counters, provider batch jobs in every mode so their project slot survives restart.
        True when saved, False when the write failed, None when skipped. Only the room counters wait for every_s: a
        start, requeue or end saves at once, and a clock step back never skips a save."""
        jobs = [job for job in self.jobs.values() if not job.dry and job.host is not None
                and (job.state == "running" or (job.batch_key and job.state != "waiting"))]
        closed = {h: dict(r) for h, r in self.closed.items() if self.op_closed(h, now)}
        streams = ciq_rules.dump_turn_streams(self.turn_streams, {j.batch_key[0] for j in jobs if self.batch_member(j)})
        held = ({(j.id, j.state, j.host, j.started, j.worker_identity) for j in jobs}, ciq_rules.turn_streams_key(streams),
                tuple(sorted((h, r.get("until")) for h, r in closed.items())))
        if not path or (held == self.state_held and 0 <= now - self.state_saved < every_s):
            return None
        running = [dict({key: getattr(job, key) for key in self.STATE_FIELDS}, state=job.state) for job in jobs]
        data = {"at": now, "running": running, "room": {str(m): row for m, row in self.room.items()},
                **({"closed": closed} if closed else {}), **({"turn_streams": streams} if streams else {})}
        try:
            tmp = path + ".tmp"
            with open(tmp, "w") as stream:
                json.dump(data, stream, separators=(",", ":"))
            os.replace(tmp, path)
            self.state_saved, self.state_held = now, held
            return True
        except OSError:
            return False

    def state_load(self, path, now):
        """Load what state_dump saved: running jobs come back as restored jobs (no client; see restored_check), the
        room counters of the last keep_h hours come back as they were."""
        rule = self.policy.get("restore") or {}
        if not path or rule.get("enabled") is False:
            return 0
        data = ciq_move.read_json(path)
        if not isinstance(data, dict):
            return 0
        self.closed = ciq_rules.close_rows(data.get("closed"), self.closed)
        keep_h = float((self.policy.get("room") or {}).get("keep_h", 24))
        room = data.get("room") if isinstance(data.get("room"), dict) else {}
        for minute, row in room.items():
            try:
                m = int(minute)
            except ValueError:
                continue
            if m >= int(now // 60) - keep_h * 60 and isinstance(row, dict):
                merged = self.room.setdefault(m, {})
                for key, value in row.items():
                    if (value := number(value)) is not None:
                        merged[key] = round(merged.get(key, 0.0) + value, 1)
        count = 0
        sampled = set(self.policy.get("minis") or ()) if self.policy.get("sampler") else set()
        for row in data.get("running") if isinstance(data.get("running"), list) else []:
            if not isinstance(row, dict):
                continue
            started = number(row.get("started") or now)
            bad = [key for key, ok in (("id", isinstance(row.get("id"), str) and row["id"]), ("started", started is not None),
                                       ("host", isinstance(row.get("host"), str)), ("state", isinstance(row.get("state") or "", str)),
                                       ("pid", row.get("pid") is None or type(row.get("pid")) is int)) if not ok]
            if bad:
                self.log({"t": now, "ev": "restore_skipped", "id": str(row.get("id"))[:64], "bad": bad})
                continue
            if row["id"] in self.jobs or (row["host"] not in sampled and not merge_batch_identity(row.get("merge_batch"), row.get("lane"))):
                continue
            if now - started > float(rule.get("max_s", 1800)) * 8:
                continue                     # a record far older than any run: not loaded
            job = Job({"id": row["id"], "pid": row.get("pid"), "project": row.get("project"), "lane": row.get("lane"),
                       "class": row.get("cls"), "kind": row.get("kind"), "cpu": row.get("cpu"),
                       "cpu_family_p90": row.get("cpu_family_p90"), "cpu_early": row.get("cpu_early"),
                       "cpu_line_pct": row.get("cpu_line_pct"),
                       "cpu_early_by_host": row.get("cpu_early_by_host"),
                       "mem_gb": row.get("mem_gb"),
                       "short": row.get("short"),
                       "cmd": row.get("cmd"), "shape": row.get("shape"), "pin": row.get("pin"),
                       "submitted_at": row.get("submitted"), "admission_class": row.get("admission_class"),
                       "merge_batch": row.get("merge_batch"), "rerun": row.get("rerun"), "part": row.get("part")}, now, self.policy["lanes"])
            job.admission_rank = self.lane_rank(job)
            job.state, job.host = row.get("state") or "running", row.get("host")
            job.started = started
            job.granted_at = number(row.get("granted_at"))
            job.restored, job.client_id = now, (row["client_id"] if isinstance(row.get("client_id"), str) and row["client_id"] else job.id)[:64]
            identity = row.get("worker_identity")
            if (BOOT_ID and isinstance(identity, list) and len(identity) == 2 and identity[0] == BOOT_ID
                    and type(identity[1]) is int and identity[1] > 0 and job.pid and job.pid > 0
                    and job.host in MAC_WORK_HOSTS and job.lane == "work" and job.state == "running"
                    and job.id == job.client_id and WORKER_JOB.fullmatch(job.id)):
                job.worker_identity, job.cancel_after = tuple(identity), now + RECONNECT_S
            if self.batch_member(job):
                since = self.batch_since(job.batch_key)
                job.batch_since = job.started if since is None else since
                self.record_turn_stream(job.batch_key)
            self.jobs[job.id] = job
            count += 1
        active_projects = {self.batch_member(j)[0] for j in self.jobs.values()
                           if self.batch_member(j) and not j.dry and j.state != "waiting"}
        ciq_rules.load_turn_streams(self.turn_streams, data.get("turn_streams"), active_projects)
        self.log({"t": now, "ev": "restored", "running": count, "room_minutes": len(room),
                  "saved_at": data.get("at")})
        return count

    def restored_check(self, now):
        """Retire restored jobs by sample or timeout. Return worker jobs due for cancellation."""
        rule = self.policy.get("restore") or {}
        gone_after, max_s = float(rule.get("gone_after_s", 30)), float(rule.get("max_s", 1800))
        sampled = set(self.policy.get("minis") or ()) if self.policy.get("sampler") else set()
        cancel = []
        for job in [j for j in self.jobs.values() if j.restored is not None]:
            if job.host in sampled:
                got = self.samples.get(job.host)
                fresh = (got and now - got[0] <= self.sample_max_age(job.host) and got[0] >= job.restored
                         and got[1].get("sample_mode") != "lightweight")
                if job.worker_identity:
                    dead = worker_dead(job)
                    # A restart can fall between take and registration on the host.
                    if dead is False:
                        job.restored = now
                        continue
                    if dead is None and now - job.restored < max_s:
                        continue
                    if (dead and now >= job.cancel_after and self.policy["mode"] == "order"
                            and not any(other is not job and other.client_id == job.id for other in self.jobs.values())):
                        cancel.append(job)
                        job.cancel_after = now + 15
                    if fresh and not isinstance(got[1].get("jobs"), list):
                        fresh = False
                if not fresh:
                    if now - job.restored > max_s:
                        self.restored_drop(job, now, "no fresh job sample of %s for %ds" % (job.host, max_s))
                    continue
                rows = [row for row in got[1].get("jobs") or [] if isinstance(row, dict) and str(row.get("id")) == job.client_id]
                listed = ciq_rules.restored_listed(job, [o for o in self.running_on(job.host, but=job) if o.client_id == job.client_id], rows, got[0] - (number(got[1].get("t")) or got[0]))
                if listed:
                    job.restored = now                # still runs: the clock starts again
                elif now - job.restored > gone_after:
                    self.restored_drop(job, now, "not in the sample of %s" % job.host)
            elif now - job.restored > max_s:
                self.restored_drop(job, now, "no sample of %s; after %ds" % (job.host, max_s))

        return [job for job in cancel if self.jobs.get(job.id) is job]

    def restored_drop(self, job, now, why):
        if self.jobs.get(job.id) is job:
            del self.jobs[job.id]
            self.changed += 1
            self.log({"t": now, "ev": "end", "job": job.id, "host": job.host, "lane": job.lane, "class": job.cls,
                      "restored": True, "why": why, "ran": None if job.started is None else round(now - job.started, 1)})

    # ---- capability loss --------------------------------------------------------------
    CAPS_MISSING_S = 1800            # a capability that was ok and is absent from the host's fresh list this long

    def caps_load(self, path):
        self.caps_path = path
        data = ciq_move.read_json(path)
        self.caps = {h: {c: dict(v) for c, v in row.items() if isinstance(v, dict)}
                     for h, row in (data if isinstance(data, dict) else {}).items() if isinstance(row, dict)}

    def caps_track(self, now):
        """Fold the capability verdicts of fresh samples (cr_remote.sample_caps: heavy's probes' last verdicts) into
        self.caps, one state per host and capability; saved to CAPS on a change and at least every 300 s."""
        changed = False
        for host, (at, data) in list(self.samples.items()):
            caps = data.get("caps") if isinstance(data, dict) else None
            if not isinstance(caps, dict) or now - at > 120:
                continue
            row = self.caps.setdefault(host, {})
            for name, verdict in caps.items():
                if not isinstance(verdict, dict) or not isinstance(verdict.get("ok"), bool):
                    continue
                ok, state = verdict["ok"], row.get(name)
                if state is None:
                    row[name] = {"ok": ok, "since": now, "last_ok": now if ok else None, "seen": now,
                                 "error": verdict.get("error")}
                    changed = True
                    continue
                if ok != state.get("ok"):
                    state.update(ok=ok, since=now)
                    changed = True
                if ok:
                    state["last_ok"] = now
                state.update(seen=now, error=verdict.get("error"))
        if self.caps_path and (changed or now - self.caps_saved >= 300):
            try:
                ciq_move.write_json(self.caps_path, self.caps)
                self.caps_saved = now
            except OSError:
                pass

    def capability_loss(self, now):
        """{host: [{cap, state, since, for_s, last_ok, error}]}: capabilities that were ok and now fail (state failing)
        or are no longer reported while the host reports others (state missing, after CAPS_MISSING_S)."""
        out = {}
        for host, row in self.caps.items():
            got = self.samples.get(host)
            fresh = got is not None and now - got[0] <= 120 and isinstance(got[1], dict) and bool(got[1].get("caps"))
            rows = []
            for name, state in sorted(row.items()):
                if not state.get("last_ok"):
                    continue               # never seen ok: no capability was lost
                if state.get("ok") is False:
                    rows.append({"cap": name, "state": "failing", "since": round(state["since"], 1),
                                 "for_s": round(now - state["since"]), "last_ok": round(state["last_ok"], 1),
                                 "error": state.get("error")})
                elif fresh and name not in got[1]["caps"] and now - float(state.get("seen") or now) >= self.CAPS_MISSING_S:
                    rows.append({"cap": name, "state": "missing", "since": round(state["seen"], 1),
                                 "for_s": round(now - state["seen"]), "last_ok": round(state["last_ok"], 1), "error": None})
            if rows:
                out[host] = rows
        return out

    def sample_status(self, now):
        minis = list(self.policy.get("minis") or []) if self.policy.get("sampler") else []
        rows = {}
        for host in minis + [h for h in self.samples if h not in minis]:
            got = self.samples.get(host)
            session = self.sessions.get(host)
            if session and session.get("paused"):
                session = dict(session, paused_left_s=max(0, round(session.get("paused_until", now) - now)))
            rows[host] = {"age": None if got is None else round(now - got[0], 1),
                          "fresh": not (session or {}).get("paused") and self.sample(host, now) is not None,
                          "sample": None if got is None else got[1],
                          "session": session}
        return rows

    def status(self, now):
        self.caps_track(now)
        waiting, running = [], []
        for job in sorted(self.jobs.values(), key=Job.key):
            if job.dry:
                continue
            row = {"job": job.id, "lane": job.lane, "class": job.cls, "project": job.project, "cpu": job.cpu,
                   "pid": job.pid, "cmd": job.cmd, "admission_class": job.admission_class, "admission_rank": job.admission_rank}
            if job.state == "waiting":
                row.update(waited=round(now - job.submitted), late=round(now - job.due),
                           is_late=self.placement_late(job, now), why=job.last_why,
                           report_age=None if job.report_at is None else round(now - job.report_at),
                           full_for=None if job.nofit_since is None else round(now - job.nofit_since), overflow_capable=list(job.capable))
                waiting.append(row)
            else:
                row.update(host=job.host, ran=round(now - (job.started or now)), waited=round((job.started or now) - job.submitted))
                running.append(row)
        hosts, memory_lines = {}, {}
        for job in self.jobs.values():
            for host, report in job.hosts.items():
                if not isinstance(report, dict) or not job.report_at:
                    continue
                if "cpu" in report:
                    seen = hosts.get(host)
                    if seen is None or job.report_at > seen["at"]:
                        hosts[host] = {"at": job.report_at, "cpu_busy": report.get("cpu"), "cores": report.get("cores"),
                                       "mem_free_pct": report.get("mem")}
                        load_at, load = self.scoreboard_load_sample(report)
                        if load_at is not None and 0 <= now - load_at <= self.policy["fresh_s"] and load is not None:
                            hosts[host]["load1"] = load
                    if report.get("why") == "mem" and report.get("msg"):
                        # the newest memory-line refusal of this host, with its biggest holders (heavy's
                        line = memory_lines.get(host)
                        if line is None or job.report_at > line[0]:
                            memory_lines[host] = (job.report_at, str(report.get("msg"))[:200])
        for host, (at, sample) in self.samples.items():
            seen = hosts.get(host)
            if self.sample(host, now) is None or number(sample.get("cpu_busy")) is None:
                continue
            if seen is None or seen.get("cpu_busy") is None or at > seen["at"]:
                hosts[host] = {"at": at, "cpu_busy": sample["cpu_busy"], "cores": sample.get("cores"),
                               "mem_free_pct": sample.get("mem_free_pct")}
                if (load := number(sample.get("load1"))) is not None:
                    hosts[host]["load1"] = load
        for host, (at, text) in memory_lines.items():
            if host in hosts and at >= hosts[host]["at"] - float(self.policy.get("fresh_s", 45)):
                hosts[host]["memory_line"] = text           # status.json only; the CLI's stdout lines do not change
        for host, seen in hosts.items():
            cores, load = number(seen.get("cores")), number(seen.get("load1"))
            if cores is not None and cores > 0 and load is not None:
                seen["load1_per_core"] = round(load / cores, 3)
            if load is None:
                load = number((self.sample(host, now) or {}).get("load1"))
                if load is not None:
                    seen["load1"] = load
            seen["age"] = round(now - seen.pop("at"))
            seen["running"] = sum(1 for j in self.jobs.values() if j.state == "running" and j.host == host)
        oldest = max([row["waited"] for row in waiting], default=0)
        batch_status = {}
        if (view := self.batch_view(now)) is not None:
            startable = {job.batch_key[0] for job in self.jobs.values()
                         if job.state == "waiting" and not job.dry and job.batch_key and self.batch_eligible(job, view)}
            # the Factory dashboard reads max_parallel_projects and mode
            batch_status["merge_batch"] = {"max_parallel_projects": view.max_projects,
                                           "mode": "work_conserving", "active_projects": sorted(view.active_projects),
                                           "next_project": view.next_project,
                                           "startable_projects": sorted(startable)}
        return {"at": now, "mode": self.policy["mode"], "overflow": OVERFLOW, "waiting": waiting,
                "running": running, "hosts": hosts,
                "room": self.room_status(now), "outside_shadow": self.shadow.status(),
                "scoreboard": self.scoreboard_status(now),
                "rules": self.rules_status(now),
                "closed": self.closed_status(now),
                # fseventsd's RSS per sampled Mac, warn at host_watch_fseventsd_gb
                "host_watch": self.host_watch(now),
                # passes with no answer in time (client side) and slow answers (server side)
                "late_answers": self.late_status(now),
                "restored": sorted(j.id for j in self.jobs.values() if j.restored is not None),
                # per provider `<provider>_cost` (heavy's proof-set reads its `window`), the providers in
                # force, and the explicit money checks
                **self.provider_status(),
                "overflow_check": json.loads(json.dumps(self.check_tally)) if self.check_tally else
                {"since": None, "checks": 0, "would_refuse": 0, "by_class": {}, "by_path": {}},
                "samples": self.sample_status(now),
                "disk_latency": {host: self.disk_latency_status(host, now) for host in sampler.CI_DISK_DEVICES},
                # capabilities a host had and lost, for the watcher
                "capability_loss": self.capability_loss(now),
                **batch_status, "counts": self.status_counts(waiting, oldest)}

    def status_counts(self, waiting, oldest):
        """status counts: the queue's counters, the waiting and running jobs, and per provider the starts on its
        leases (`<provider>`) and the jobs on them now (`on_<provider>`)."""
        jobs = [job for job in self.jobs.values() if not job.dry]
        ids = self.provider_ids() + sorted({job.state for job in jobs if job.state not in ("waiting", "running")}
                                           - set(self.provider_ids()))
        counts = dict(self.counts)
        for provider in ids:
            counts.setdefault(provider, 0)
        counts.update(waiting=len(waiting), late=sum(1 for row in waiting if row["is_late"]),
                      running=sum(1 for job in jobs if job.state == "running"))
        for provider in ids:
            counts["on_" + provider] = sum(1 for job in jobs if job.state == provider)
        counts["oldest_wait_s"] = oldest
        return counts

    def provider_status(self):
        """status.json per provider: `<provider>_cost` {settings, window, facts, unavailable} and `overflow`
        `overflow_providers` {why (the policy block cannot be used), providers {id: {available, why, funding, at}}}."""
        block, why = self.overflow_block()
        out = {}
        providers = {}
        for provider in self.provider_ids():
            settings = ((block or {}).get("providers") or {}).get(provider) or {}
            state = self.plugins.get(provider) or {}
            out["%s_cost" % provider] = {
                "settings": {key: settings.get(key) for key in ("label", "limits")},
                "window": self.windows.get(provider) or dict(WINDOW_START),
                "facts": state.get("facts"), "unavailable": settings.get("unavailable")}
            providers[provider] = {"available": not settings.get("unavailable"), "why": settings.get("unavailable"),
                                   "funding": [one.get("id") for one in settings.get("funding") or ()],
                                   "at": state.get("at")}
        out["overflow_providers"] = {"why": why, "providers": providers}
        return out


# ---- server ---------------------------------------------------------------------------------------------
class Server:
    def __init__(self):
        private_dir(BASE)
        self.policy_stamp = -1
        try:
            policy = load_policy(POLICY, POLICY + ".good", start=True)
        except (OSError, ValueError):
            policy = None                # no good copy either: the defaults; serve's first reload_policy logs the error
        self.queue = Queue(policy, self.write_log)
        self.queue.caps_load(CAPS)
        self.waiters = {}            # job id -> future that a `wait` call sleeps on
        self.poked = {}              # job id -> time of the last wake
        self.status_at = 0
        self.status_dirty = True
        self.window_at = 0.0         # the last reading of the overflow provider plugins (availability, day starts)
        self.plugin_reads = {}       # provider -> its plugin read still running (overflow.read_within)
        self.log_stream = open(LOG, "a", buffering=1)
        self.log_latest = ciq_site.journal_latest(LOG)    # the next segment name must not precede any row's t
        self.log_archive_at = 0
        self.queue.trace = self.write_trace
        self.queue.state_load(STATE, time.time())    # running jobs and room counters survive a restart
        self.queue.closed_load(CLOSED, time.time())
        self.listener = self.sock_id = self.bind_error = None      # the listening server and its socket file (file_id)
        self.sampler = sampler.Sampler(self.queue, self.write_log, on_sample=self.sample_came)

    def sample_came(self):
        self.status_dirty = True

    def write_log(self, record):
        try:
            record["t"] = round(record.get("t", time.time()), 2)
            self.log_stream.write(json.dumps(record, separators=(",", ":")) + "\n")
            if record["t"] < 10**10:
                self.log_latest = max(self.log_latest, record["t"])
            self.status_dirty = True
        except (OSError, ValueError):
            pass

    def write_trace(self, record, path=None):
        """One row of OVERFLOW_PASSES. Two files of passes_max_mb / 2 each: at
        the limit the file becomes `.1` (the older `.1` goes). A write error loses the row, never the pass."""
        path = path or OVERFLOW_PASSES
        try:
            settings = self.queue.policy.get("overflow_trace") or {}
            limit = float(settings.get("passes_max_mb", 64)) * 1048576 / 2
            line = json.dumps(record, separators=(",", ":"), default=str) + "\n"
            try:
                if os.path.getsize(path) + len(line) > limit:
                    os.replace(path, path + ".1")
                    self.queue.trace_policy = None    # the new file starts with the policy row again
                    record_policy = self.queue.overflow_policy_facts()
                    digest = hashlib.sha256(json.dumps(record_policy, sort_keys=True, default=str).encode()).hexdigest()[:16]
                    head = {"t": record.get("t"), "ev": "overflow_policy", "v": 1, "digest": digest, "policy": record_policy}
                    if record.get("ev") != "overflow_policy":
                        line = json.dumps(head, separators=(",", ":"), default=str) + "\n" + line
                        self.queue.trace_policy = digest
            except OSError:
                pass
            fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
            try:
                os.write(fd, line.encode())
            finally:
                os.close(fd)
        except (OSError, ValueError, TypeError):
            pass

    async def rotate(self):
        try:
            rolled = os.fstat(self.log_stream.fileno()).st_size > self.queue.policy.get("log_max_mb", 64) * 1048576
            if rolled:
                previous = self.log_stream
                self.log_stream = ciq_site.roll_journal(LOG, self.log_latest)
                previous.close()
            now = time.monotonic()
            if rolled or now >= self.log_archive_at:
                self.log_archive_at = now + 60
                await asyncio.to_thread(ciq_site.maintain_journal, LOG)
        except OSError as error:
            self.write_log({"ev": "log_rotation_error", "errno": error.errno})

    def reload_policy(self):
        try:
            stamp = os.stat(POLICY).st_mtime_ns
        except OSError:
            stamp = None
        if stamp != self.policy_stamp:
            self.policy_stamp = stamp
            try:
                policy = load_policy(POLICY, POLICY + ".good")
            except (OSError, ValueError) as error:
                # the defaults would mean mode shadow, and heavy starts nothing: keep the policy in force
                self.write_log({"t": time.time(), "ev": "policy_error", "error": repr(error)[:200],
                                "kept_mode": self.queue.policy.get("mode")})
                return
            old = self.queue.policy.get("mode")
            self.queue.policy = policy
            for job in self.queue.jobs.values():
                job.admission_rank = self.queue.lane_rank(job)
            new = self.queue.policy.get("mode")
            cap_problems = ciq_rules.placement_problems(self.queue.policy)
            self.write_log({"t": time.time(), "ev": "policy", "mode": new,
                            "placement_cpu_need": ciq_rules.placement_cpu_needs(self.queue.policy),
                            "preland_without_cap": "full_ask",
                            **({"placement_cap_errors": dict(cap_problems)} if cap_problems else {})})
            if old != new:
                self.poke_all()

    def poke_all(self, only=None):
        """Wake waiting clients so that they run a pass now. An event wakes the first few in due order (the ones
        that can get the turn); the others keep their timer. A named job (a blocker) is always woken."""
        now = time.time()
        if only is not None:
            chosen = [job_id for job_id in only if job_id in self.waiters]
        else:
            ranked = sorted((self.queue.order_key(self.queue.jobs[job_id]), job_id) for job_id in self.waiters if job_id in self.queue.jobs)
            chosen = [job_id for _, job_id in ranked if now - self.poked.get(job_id, 0) >= self.queue.policy.get("poke_gap_s", 3)]
            chosen = chosen[:int(self.queue.policy.get("poke_first", 6))]
        for job_id in chosen:
            future = self.waiters.get(job_id)
            if future is not None and not future.done():
                self.poked[job_id] = now
                future.set_result(True)

    def write_status(self, force=False):
        now = time.time()
        self.queue.state_dump(STATE, now)
        if not force and (not self.status_dirty or 0 <= now - self.status_at < 1):
            return
        self.status_at, self.status_dirty = now, False
        try:
            tmp = "%s.%d.tmp" % (STATUS, os.getpid())
            with open(tmp, "w") as stream:
                json.dump(self.queue.status(now), stream, separators=(",", ":"))
            os.replace(tmp, STATUS)
        except OSError:
            pass

    async def tick(self):
        while True:
            slept = time.time()
            await asyncio.sleep(2)
            self.queue.late_lag(max(0.0, time.time() - slept - 2))
            self.reload_policy()
            self.sampler.sync(self.queue.policy)
            self.queue.home = overflow.home_track(self.queue.home, self.queue.policy.get("overflow_providers"), time.time())
            before = self.queue.changed
            self.queue.closed_load(CLOSED, time.time())
            for job in self.queue.expire(time.time()):
                self.sampler.cancel(job)
            self.queue.sample_gap_tick(time.time())
            self.queue.scoreboard_tick(time.time())
            if self.queue.changed != before:
                self.poke_all()
            self.write_status(force=time.time() - self.status_at > 15)
            await self.rotate()
            if time.time() - self.window_at >= 20:
                # the overflow provider plugins (overflow.read_plugin), in a worker thread with a deadline (read_within):
                # funding list, samples and free day starts, as the watcher-log reads before them
                self.window_at = time.time()
                for provider in self.queue.provider_ids():
                    try:
                        settings = self.queue.overflow_settings(provider)
                        found = await overflow.read_within(self.plugin_reads, provider, settings)
                        if self.queue.provider_update(provider, found, time.time()):
                            self.poke_all()
                    except Exception as error:        # a plugin must never stop the queue
                        self.write_log({"t": time.time(), "ev": "overflow_plugin_error", "provider": provider,
                                        "error": repr(error)[:200]})
                for provider in [one for one in self.queue.plugins if one not in self.queue.provider_ids()]:
                    self.queue.plugins.pop(provider, None)     # a provider that left the policy
            for row in self.queue.shadow.tick(asyncio.get_running_loop(), self.queue.jobs, self.queue.provider_ids()):
                self.write_log(row)

    async def client(self, reader, writer):
        job = None
        try:
            uid = peer_uid(writer.get_extra_info("socket"))
            if uid not in allowed_uids():
                # only this service's own user (and root, and CIQ_PEER_UIDS) may talk to the queue
                self.write_log({"t": time.time(), "ev": "refused_peer", "uid": uid})
                writer.write(b'{"error":"peer not allowed"}\n')
                await writer.drain()
                return
            while True:
                line = await read_line(reader)
                if not line:
                    break
                msg, bad = None, "line too long"
                if line is not LINE_TOO_LONG:
                    try:
                        msg, bad = json.loads(line), "not a json object"
                    except ValueError:
                        bad = "not json"
                if not isinstance(msg, dict):
                    # a bad line gets an error answer; the connection and its job stay
                    writer.write((json.dumps({"error": bad}, separators=(",", ":")) + "\n").encode())
                    await writer.drain()
                    continue
                now = time.time()
                op = msg.get("op")
                before = self.queue.changed
                batch_take = op == "take" and job is not None and Queue.batch_member(job) is not None    # in every mode
                if op == "status":
                    reply = self.queue.status(now)
                elif op == "version":
                    reply = {"commit": COMMIT, "proto": list(PROTO)}
                elif op == "overflow_check":
                    reply = self.queue.explicit_check(msg, now)
                elif op == "work_home":
                    reply = {"closed": work_home_closed()}
                elif op == "event":
                    # a fact from a client that is not a job of the queue. Today only
                    # `proof_set`: one `heavy proof-set` run (N provider leases at once), with its starts and wall time;
                    # `<provider>_project_lease`: a project lease receipt of a provider (Queue.client_event).
                    reply = {"ok": self.queue.client_event(msg, now)}
                elif op == "hello":
                    if job is not None:
                        self.queue.gone(job, now)
                    msg["submitted_at"] = true_submitted(msg, now)
                    job, reply = self.queue.hello(msg, now, writer.get_extra_info("socket"))
                    resumed = job.state == "running"
                    replay_options = None
                    reply["proto"] = chosen_proto(msg.get("proto"))
                    reply["rerun"] = 1          # this queue orders reruns (Job.rerun); heavy starts none without it
                elif job is None:
                    reply = {"error": "hello first"}
                elif op == "pass":
                    # The client forgets its previous take on reconnect, so it cannot send requeue before this pass.
                    if resumed:
                        self.queue.requeue(job, now, "client resumed admission")
                        resumed = False
                    if msg.get("missed"):
                        self.queue.late_missed(msg.get("caller"), msg.get("missed"), now, msg.get("limit"))
                    options = {"merge_batch_local": msg.get("merge_batch_local") is True}
                    if not job.dry and options != replay_options:
                        self.write_log(dict(options, t=now, ev="pass_options", job=job.id))
                        replay_options = options
                    reply = self.queue.report(job, msg.get("hosts") or {}, now, cpu_gate=True, **options)
                    self.poke_all(only=set(reply.pop("poke", ())))
                elif op == "take":
                    if msg.get("require_turn") is True:
                        reply = {"ok": self.queue.take_turn(job, msg.get("host"), now)}
                    else:
                        reply = {"ok": self.queue.take(job, msg.get("host"), now, provider=self.queue.take_provider(msg),
                                                       receipt=msg.get("receipt"))}
                elif op == "disk_finished":
                    # Heavy sends this only after a command result, before copy-back.
                    if job.state == "running" and job.host == msg.get("host"):
                        job.worker_identity = None
                    reply = {"ok": True}
                elif op == "lost":
                    self.queue.lost(job, msg.get("host"), msg.get("why"), now)
                    reply = {"ok": True}
                elif op == "requeue":
                    self.queue.requeue(job, now, msg.get("why"))
                    reply = {"ok": True}
                elif op == "wait":
                    future = asyncio.get_event_loop().create_future()
                    self.waiters[job.id] = future
                    try:
                        seconds = max(0.0, min(float(msg.get("timeout") or 10), 60.0))
                        poked = await asyncio.wait_for(asyncio.shield(future), seconds)
                    except asyncio.TimeoutError:
                        poked = False
                    finally:
                        if self.waiters.get(job.id) is future:
                            del self.waiters[job.id]
                    reply = {"poke": bool(poked), "mode": self.queue.policy["mode"]}
                else:
                    reply = {"error": "unknown op"}
                if batch_take and reply.get("ok") and self.queue.changed != before:
                    if not self.queue.state_dump(STATE, now, every_s=0.0):
                        # a batch start that a restart would forget lets a second batch start beside it
                        self.queue.requeue(job, now, "state save failed")
                        reply = {"ok": False}
                if self.queue.changed != before:
                    self.poke_all()
                writer.write((json.dumps(reply, separators=(",", ":")) + "\n").encode())
                if op != "wait":
                    self.queue.late_slow(op, time.time() - now, now)
                await writer.drain()
                self.write_status()
        except (ConnectionError, asyncio.IncompleteReadError, OSError):
            pass
        finally:
            if job is not None:
                before = self.queue.changed
                self.queue.gone(job, time.time())
                self.waiters.pop(job.id, None)
                self.poked.pop(job.id, None)
                if self.queue.changed != before:
                    self.poke_all()
                self.write_status()
            try:
                writer.close()
            except OSError:
                pass

    async def bind(self):
        """Listen on SOCK in the place of a file that nobody listens on. An older listener ends only after that."""
        try:
            os.unlink(SOCK)
        except OSError:
            pass
        umask, old = os.umask(0o077), self.listener
        try:
            self.listener = await asyncio.start_unix_server(self.client, path=SOCK, limit=LINE_LIMIT)
        finally:
            os.umask(umask)
        self.sock_id = file_id(SOCK)
        if old is not None:
            old.close()          # it only stops to accept: the connected clients stay

    async def keep_socket(self):
        """Each 2 s: bind again when SOCK is gone or is not the file that this queue made. While another listener has it,
        the connected clients go on here. Only one that answers as a queue for SECOND_QUEUE_S ends this queue (exit 3)."""
        lost = rival = None                      # the start of the loss; (file, first answer) of a second queue
        while True:
            await asyncio.sleep(2)               # not in tick(): a listener that never answers holds the probe for 10 s
            found = file_id(SOCK)
            if found == self.sock_id and lost is None:
                continue
            holder = None if found == self.sock_id else await asyncio.to_thread(socket_holder, SOCK)
            now = time.monotonic()
            if holder:
                if lost is None:
                    lost = now
                    self.write_log({"ev": "socket_replaced", "pid": os.getpid(), "socket": SOCK, "holder": holder})
                if not holder.startswith("a queue "):
                    rival = None
                elif rival is None or rival[0] != found:
                    rival = found, now
                elif now - rival[1] > SECOND_QUEUE_S:
                    sys.stderr.write("ciq: %s is now held by %s; this queue stops (never two queues)\n" % (SOCK, holder))
                    self.stop("socket_replaced", 3)
                continue
            try:
                if found != self.sock_id:
                    await self.bind()
            except OSError as error:             # the next round tries again; one row per cause
                if self.bind_error != error.errno:
                    self.write_log({"ev": "socket_bind_error", "socket": SOCK, "error": repr(error)[:200]})
                self.bind_error = error.errno
                continue
            self.write_log({"ev": "socket_rebound", "pid": os.getpid(), "socket": SOCK, "reason": "replaced" if found else "missing",
                            "held_s": round(now - (lost or now), 1)})
            lost = rival = self.bind_error = None

    def stop(self, signame="SIGTERM", code=0):
        """the last act of the service. Save the running jobs and the room counters as they are NOW (the
        5 s save could be older), write the log line, remove the socket, and end at once. No client line is read
        after the save, and no `end` is written for the jobs: they go on, and the next queue (this host after a
        restart, or another host after a move) loads them from STATE."""
        now = time.time()
        try:
            self.queue.state_dump(STATE, now, every_s=0.0)
            self.write_status(force=True)
            jobs = [j for j in self.queue.jobs.values() if not j.dry]
            self.write_log({"t": now, "ev": "stop", "pid": os.getpid(), "signal": signame, "state_saved": self.queue.state_saved == now,
                            "running": sum(1 for j in jobs if j.state == "running"), **{"on_" + provider: sum(1 for j in jobs if j.state == provider)
                               for provider in self.queue.provider_ids()},
                            "waiting": sum(1 for j in jobs if j.state == "waiting")})
            self.log_stream.flush()
            os.fsync(self.log_stream.fileno())
        except (OSError, ValueError):
            pass
        try:
            if file_id(SOCK) == self.sock_id:        # never the socket of another queue
                os.unlink(SOCK)
        except OSError:
            pass
        os._exit(code)

    async def beat(self):
        """systemd's watchdog (ciq.service WatchdogSec): one line each 5 s while the event loop turns."""
        while True:
            sd_notify("WATCHDOG=1")
            await asyncio.sleep(5)

    async def serve(self):
        def refuse(code, text, **facts):
            self.write_log({"ev": "refused_start", "pid": os.getpid(), **facts})
            sys.stderr.write("ciq: %s\n" % text)
            return code

        if os.path.exists(MOVED):
            # never a second queue. The queue of this folder runs on another host now (the file names it).
            # A login, a restart of the service manager or a deploy must not start it here again.
            where = moved_to()
            return refuse(3, "the queue of %s moved (%s); this service does not start. Way back: remove %s" % (BASE, where, MOVED), moved=where)
        if (holder := socket_holder(SOCK)):
            # never a second queue. A queue (or the ssh forward to the queue of another host) holds this
            # socket path. To take the path from it would split the callers between two orders.
            return refuse(3, "%s is held by %s; this service does not start (stop that one first)" % (SOCK, holder), socket=SOCK, holder=holder)
        if (unsafe := unsafe_socket_dir(os.path.dirname(os.path.abspath(SOCK)))):
            # another user could swap the socket file: refuse (exit 4; a restart cannot cure it)
            return refuse(4, "the folder of %s is not safe (%s); this service does not start" % (SOCK, unsafe), socket=SOCK, unsafe=unsafe)
        self.lock = ciq_move.base_lock(BASE)      # held while this queue serves: no import writes under it
        if self.lock is None:
            return refuse(3, "an import or another queue holds %s/lock; this service does not start" % BASE, lock="held")
        loop = asyncio.get_event_loop()
        for name in ("SIGTERM", "SIGINT"):
            loop.add_signal_handler(getattr(signal, name), self.stop, name)
        await self.bind()
        self.reload_policy()
        self.write_log({"t": time.time(), "ev": "serve", "pid": os.getpid(), "mode": self.queue.policy["mode"],
                        "host": socket.gethostname().split(".")[0]})
        self.sampler.sync(self.queue.policy)
        tasks = (loop.create_task(self.tick(), name="tick"), loop.create_task(self.keep_socket(), name="keep_socket"),
                 loop.create_task(self.beat(), name="beat"))
        sd_notify("READY=1")
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            task = next(iter(done))
            error = "cancelled" if task.cancelled() else task.exception()
            sys.stderr.write("ciq: %s stopped unexpectedly: %s\n" % (task.get_name(), error))
            self.stop(task.get_name(), 1)
        finally:
            await self.sampler.stop()


def file_id(path):
    """(device, inode) that a client finds at a path, or None. A bound socket keeps its number also after an unlink."""
    try:
        info = os.stat(path)
        return info.st_dev, info.st_ino
    except OSError:
        return None


def private_dir(path):
    """Make the queue folder (mode 0700). A folder of this user with a wider mode is narrowed to 0700."""
    os.makedirs(path, mode=0o700, exist_ok=True)
    try:
        info = os.stat(path)
        if info.st_uid == os.getuid() and info.st_mode & 0o077:
            os.chmod(path, 0o700)
    except OSError:
        pass


def unsafe_socket_dir(path):
    """Why the socket folder is not safe, or None. Safe = a folder (not a link) of this user (or root) that no
    group or other user can write."""
    try:
        info = os.lstat(path)
    except OSError as error:
        return "cannot stat: %s" % error.strerror
    if not stat.S_ISDIR(info.st_mode):
        return "not a folder"
    if info.st_uid not in (os.getuid(), 0):
        return "owned by uid %d" % info.st_uid
    if info.st_mode & 0o022:
        return "mode %o: group or others may write" % stat.S_IMODE(info.st_mode)
    return None


def allowed_uids():
    """The user IDs that may use the socket: this service's own user, root, and the IDs in CIQ_PEER_UIDS
    (comma-separated; default none)."""
    words = (os.environ.get("CIQ_PEER_UIDS") or "").split(",")
    return {os.getuid(), 0} | {int(word) for word in words if word.strip().isdigit()}


def peer_uid(sock):
    """The user ID of the process at the other end of a unix socket, or None when the system does not say.
    Linux: SO_PEERCRED. macOS and BSD: getpeereid(3)."""
    if sock is None:
        return None
    if hasattr(socket, "SO_PEERCRED"):
        try:
            _pid, uid, _gid = linux_peer(sock)
            return uid
        except OSError:
            return None
    try:
        import ctypes
        import ctypes.util
        libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
        uid, gid = ctypes.c_uint32(), ctypes.c_uint32()
        if libc.getpeereid(sock.fileno(), ctypes.byref(uid), ctypes.byref(gid)) == 0:
            return uid.value
    except (OSError, AttributeError):
        pass
    return None


LINE_LIMIT = 1 << 20
LINE_TOO_LONG = object()


async def read_line(reader):
    """The next line of a client (b"" at the end), or LINE_TOO_LONG for a line over LINE_LIMIT bytes. The rest of a
    long line is read and thrown away, so the next line starts in step."""
    try:
        return await reader.readuntil(b"\n")
    except asyncio.IncompleteReadError as error:
        return error.partial
    except asyncio.LimitOverrunError as error:
        consumed = error.consumed
    while True:
        await reader.readexactly(consumed)
        try:
            await reader.readuntil(b"\n")
            return LINE_TOO_LONG
        except asyncio.IncompleteReadError:
            return b""
        except asyncio.LimitOverrunError as error:
            consumed = error.consumed


def sd_notify(text):
    """One line to systemd (Type=notify, WatchdogSec). No NOTIFY_SOCKET (launchd, a test): nothing happens."""
    path = os.environ.get("NOTIFY_SOCKET")
    if not path:
        return False
    try:
        if path.startswith("@"):
            path = "\0" + path[1:]
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
            sock.sendto(text.encode(), path)
        return True
    except OSError:
        return False


def socket_holder(path, timeout=10.0):
    """Who listens on a socket path: None (no file, or a file that nobody listens on), "a queue (commit X)", or
    "a listener that does not answer" (an ssh forward whose far side is slow or gone still accepts)."""
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
        probe.settimeout(timeout)
        try:
            probe.connect(path)
        except BlockingIOError:
            return "a listener with a full backlog"
        except OSError:
            return None
        try:
            data = ask_line(probe, {"op": "version"})
            if not data:
                return "a listener that closes at once (an ssh forward with no queue behind it)"
            reply = json.loads(data)
            return "a queue (commit %s)" % reply.get("commit") if reply.get("proto") else "a listener that gives no queue answer"
        except socket.timeout:
            return "a listener that does not answer"
        except (OSError, ValueError, AttributeError):
            return "a listener that gives no queue answer"


def ask_line(sock, message):
    """The answer line of a queue on a connected socket (b"" when it closes)."""
    sock.sendall((json.dumps(message) + "\n").encode())
    with sock.makefile("rb") as reader:
        return reader.readline()


def ask(message, timeout=3.0):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(timeout)
        sock.connect(SOCK)
        return json.loads(ask_line(sock, message))


def print_status(status):
    counts = status["counts"]
    leases = "".join(" | on %s %d, to %s %d" % (key[3:], counts[key], key[3:], counts.get(key[3:], 0))
                     for key in sorted(counts) if key.startswith("on_"))
    print("mode %s | waiting %d (oldest %ds) | running on minis %d | started %d%s" % (
        status["mode"], counts["waiting"], counts["oldest_wait_s"], counts["running"],
        counts["started"], leases))
    if batch := status.get("merge_batch"):
        print("  merge batch turn %s | next %s | startable projects %s" % (
            ", ".join(batch["active_projects"]) or "none", batch["next_project"] or "none",
            ", ".join(batch.get("startable_projects", ())) or "none"))
    for host, seen in sorted(status["hosts"].items()):
        print("  %-7s cpu %s/%s busy, mem free %s%%, %d running (sample %ss old)" % (
            host, seen.get("cpu_busy"), seen.get("cores"), seen.get("mem_free_pct"), seen["running"], seen["age"]))
    # the room counters on STDERR (stdout keeps its old lines; the full data is in status.json)
    room = (status.get("room") or {}).get("last_60m") or {}
    if room:
        sys.stdout.flush()
        sys.stderr.write("  last 60 min: wait with room %ss\n" % room.get("wait_room_s", 0))
        sys.stderr.flush()
    for host, row in sorted((status.get("samples") or {}).items()):
        line = row.get("sample") or {}
        print("  sample %-7s %s" % (host, "cpu %s/%s busy, mem free %s/%s GB, %s, swap-out %s/min, disk free %s GB, %d jobs (%ss old)" % (
            line.get("cpu_busy"), line.get("cores"), line.get("mem_free_gb"), line.get("mem_gb"), line.get("pressure"),
            line.get("swapout_rate"), line.get("disk_free_gb"), len(line.get("jobs") or []), row["age"])
            if row["fresh"] else "no sample (age %s s; session %s)" % (row["age"], row.get("session"))))
    for row in status["waiting"]:
        print("  wait %6ds %-7s %-8s %-22s %s" % (row["waited"], row["lane"], row["class"], row["job"], (row.get("why") or "")[:150]))
    for row in status["running"]:
        print("  run  %6ds %-7s %-8s %-22s on %s" % (row["ran"], row["lane"], row["class"], row["job"], row["host"]))


def moved_to():
    try:
        with open(MOVED) as stream:
            return stream.read().strip()[:200]
    except OSError:
        return "?"


def moved_refusal(command):
    """after the move no queue reads this folder's CLOSED and POLICY. `close`, `open`
    and `mode` here would say OK and change nothing; they refuse and name the host where the queue runs."""
    where = moved_to()
    host = where.split()[1] if where.startswith("to ") and len(where.split()) > 1 else "the host in %s" % MOVED
    sys.stderr.write(
        "ciq %s: REFUSED. The queue of this folder moved (%s): no queue reads %s or %s here, so this would change "
        "nothing. Run it where the queue runs, on %s:\n  /usr/bin/python3 %s/current/ciq.py %s ...\n"
        "(from another host: ssh <queue host> '/usr/bin/python3 %s/current/ciq.py %s ...')\n" % (
            command, where, os.path.basename(CLOSED), os.path.basename(POLICY), host, BASE, command, BASE, command))
    return 3


def close_command(args):
    """ciq close HOST --reason TEXT [--for MINUTES] | ciq open HOST. The service reads CLOSED within 2 s."""
    command, rest = args[0], args[1:]
    if not rest or rest[0].startswith("-"):
        print("usage: ciq close HOST --reason TEXT [--for MINUTES] | ciq open HOST", file=sys.stderr)
        return 2
    host, reason, minutes = rest[0], None, 30.0
    words = rest[1:]
    while words:
        word = words.pop(0)
        if word == "--reason" and words:
            reason = words.pop(0)
        elif word == "--for" and words:
            try:
                minutes = float(words.pop(0))
            except ValueError:
                print("--for needs minutes", file=sys.stderr)
                return 2
        else:
            print("unknown word: " + word, file=sys.stderr)
            return 2
    if command == "close" and not reason:
        print("ciq close needs --reason TEXT", file=sys.stderr)
        return 2
    if command == "close" and not 0 < minutes <= 24 * 60:
        print("--for must be 1 to 1440 minutes", file=sys.stderr)
        return 2
    # write_json replaces CLOSED, so concurrent commands need a stable lock beside it.
    with open(CLOSED + ".lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        now = time.time()
        data, note, bad = ciq_rules.prepare_closed(command, CLOSED, STATE, now, lambda: ask({"op": "status"}))
        if bad:
            print(bad, file=sys.stderr)
            return 2
        if command == "close":
            data[host] = {"reason": reason, "since": round(now, 1), "until": round(now + minutes * 60, 1)}
            text = "closed %s for new starts until %s (%s)" % (host, time.strftime("%H:%M", time.localtime(now + minutes * 60)), reason)
        else:
            data.pop(host, None)
            text = "opened %s" % host
        ciq_move.write_json(CLOSED, data, indent=1)
    if note:
        print(note, file=sys.stderr)
    print(text)
    return 0


def main(argv):
    os.umask(0o077)          # the queue's files hold job command lines: private to this user (0600, folders 0700)
    command = argv[1] if len(argv) > 1 else "status"
    if command == "serve":
        server = Server()
        if "CIQ_DIR" not in os.environ:
            server.queue.shadow.folder = overflow.PLUG_FOLDER
        return asyncio.run(server.serve()) or 0
    if command in ("export", "import", "move-check"):
        return ciq_move.main(argv[1:])
    if command == "pair-check":          # deploy.sh: pair-check CANDIDATE_CIQ_PY ROUTER_HEAVY_PY
        with open(argv[2]) as ciq_file, open(argv[3]) as heavy_file:
            ciq_text, heavy_text = ciq_file.read(), heavy_file.read()
        problem = pair_problem(ciq_text, heavy_text)
        print(problem or "pair ok: CIQ protocol %d, router %d-%d" % (ciq_proto_of(ciq_text)[1], *router_proto_of(heavy_text)))
        return 1 if problem else 0
    if command == "version":
        try:
            print(ask({"op": "version"}).get("commit"))
        except (OSError, ValueError):
            return 1
        return 0
    if command == "scoreboard":
        try:
            import ciq_scoreboard
        except ImportError:                 # the hourly report requires a separate extension
            return 2
        return ciq_scoreboard.scoreboard_command(argv[2:], LOG)
    if command == "status":
        try:
            status = ask({"op": "status"})
        except (OSError, ValueError) as error:
            fresh = "--json" not in argv and not os.path.isdir(BASE)
            print("no ciq queue on this machine yet: nothing is waiting or running\nnext: ciq is optional; see README.md"
                  if fresh else "ciq is not running (%s)" % type(error).__name__, file=None if fresh else sys.stderr)
            return 0 if fresh else 1
        if "--json" in argv:
            json.dump(status, sys.stdout, indent=1)
            print()
        else:
            print_status(status)
        return 0
    if command in ("close", "open", "mode") and os.path.exists(MOVED):
        return moved_refusal(command)
    if command in ("close", "open"):
        return close_command(argv[1:])
    if command == "mode":
        policy = ciq_move.read_json(POLICY, {})
        if len(argv) > 2 and os.path.islink(POLICY):
            sys.stderr.write(
                "ciq mode: REFUSED. %s links to %s. Writing here would replace the link. "
                "Change mode in the source policy and deploy it again. "
                "To turn off queue use on this host, run touch %s\n" % (POLICY, os.readlink(POLICY), os.path.join(BASE, "OFF")))
            return 3
        if len(argv) > 2:
            for word in argv[2:]:
                if word in ("off", "shadow", "order"):
                    policy["mode"] = word
                else:
                    print("unknown word: " + word, file=sys.stderr)
                    return 2
            ciq_move.write_json(POLICY, policy, indent=1)
        try:
            merged = load_policy()
        except (OSError, ValueError) as error:
            print("policy.json cannot be used (%s); the queue keeps its last good policy" % error, file=sys.stderr)
            return 1
        print("mode=%s" % merged["mode"])
        return 0
    print(__doc__)
    return 0 if command in ("-h", "--help", "help") else 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
