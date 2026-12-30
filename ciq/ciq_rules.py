#!/usr/bin/python3
"""ciq_rules: the one registry of the admission rules that can refuse a start.

Every refusal that CIQ makes goes through `refuse()`. Every refusal text that a caller (heavy) reports is mapped to
one rule by `classify()`. A rule has:

    id, kind       capacity: a measured physical line (it defines "room"); guard: a forecast, a reservation, an
                   order or a fail-closed rule (it can refuse while the host has measured room)
    source         ciq (CIQ decides) or router (heavy decides; CIQ only reads the text)
    harm           what the rule prevents
    harm_signal    the measured event that shows that harm occurred
    trigger        the measured inputs and the line that make the rule refuse
    texts          the patterns of its refusal texts
    room           f(match, policy) -> True | False | None: the measured values in the text pass the capacity line
                   when the rule's predicted or reserved term is removed (None: the text holds no measurement)

Every rule enforces; policy.json has no per-rule row.

    ciq_rules.py replay [--log FILE ...] [--hours 24] [--policy FILE] [--check] [--json]

Python 3.9, standard library only.
"""
import collections
import fnmatch
import math
import json
import os
import re
import sys
import time

import ciq_site

F = r"(-?[0-9.]+)"
DEFAULT_MEM_CAPACITY_PCT = 92.0          # the measured memory line that "room" uses
REPORT_CAP_S = 300.0
UNKNOWN_LIMIT_S = 300.0                  # replay --check fails above this many job-s of texts outside the registry
KINDS = ("capacity", "guard")
REQUIRED = ("id", "kind", "source", "harm", "harm_signal", "trigger", "owner")

FULL_CPU_ASK_LANES = frozenset(("hotfix", "revert", "gate", "batch", "release"))
PLACEMENT_CAP_KEY = "need_cap_by_lane"
PLACEMENT_CAP_PATH = "placement." + PLACEMENT_CAP_KEY
RESERVE_KEY = "reserve_by_host"
RESERVE_PATH = "placement." + RESERVE_KEY
RESERVE_FIELDS = ("cpus", "mem_gb")
HOLD_KEY = "hold_file"
BatchView = collections.namedtuple("BatchView", "active_projects holders next_project max_projects confirmed",
                                   defaults=(frozenset(),))


def batch_member(job):
    """The merge batch whose turn the job holds, starts or extends: none for a shadow rerun."""
    return job.batch_key if job.rerun != "shadow" else None


def batch_co_streams(policy):
    value = (policy.get("merge_batch") or {}).get("co_streams")
    return value if isinstance(value, dict) else {}


def batch_stream_prefer_hosts(policy):
    value = (policy.get("merge_batch") or {}).get("stream_prefer_hosts")
    return value if isinstance(value, dict) else {}


def stream_preferred_hosts(key, prefer_hosts):
    """Ordered soft-preferred hosts for merge-batch key (project, batch_id), or ()."""
    if not key or not prefer_hosts:
        return ()
    matched = [prefix for prefix in prefer_hosts if isinstance(prefix, str) and prefix and key[1].startswith(prefix)]
    if not matched:
        return ()
    hosts = prefer_hosts.get(max(matched, key=len))
    if not isinstance(hosts, (list, tuple)):
        return ()
    return tuple(host for host in hosts if isinstance(host, str) and host)


def batch_stream(key, co_streams):
    """The configured complementary stream prefix of merge-batch key (project, batch_id), or None."""
    prefixes = co_streams.get(key[0]) if key else None
    if not isinstance(prefixes, (list, tuple)):
        return None
    matched = [p for p in prefixes if isinstance(p, str) and p and key[1].startswith(p)]
    return max(matched, key=len) if matched else None


def co_stream_mate(key, stream, jobs, co_streams):
    """The other stream of the same project among the jobs of one host, or None. The streams of a turn run on
    different hosts only, because each of them can fill a host."""
    return next((mate for other in jobs if other.batch_key and other.batch_key[0] == key[0]
                 and (mate := batch_stream(other.batch_key, co_streams)) not in (None, stream)), None)


def batch_admits(key, holders, max_projects, co_streams=None, turn_streams=None, confirmed=None):
    """Batch key may hold the turn next to holders: it is one, or it joins its project's confirmed active turn on
    an unclaimed complementary stream (at most one batch id per stream per project turn, preventing chaining),
    or its project holds none and fewer than max_projects do."""
    if key in holders:
        return True
    projects = {held[0] for held in holders}
    if key[0] not in projects:
        return len(projects) < max_projects
    stream = batch_stream(key, co_streams)
    if stream is None:
        return False
    active = holders if confirmed is None else confirmed
    project_holders = [held for held in holders if held[0] == key[0]]
    if not project_holders or any(held not in active for held in project_holders):
        return False
    for held in project_holders:
        held_stream = batch_stream(held, co_streams)
        if held_stream is None or held_stream == stream:
            return False
    used = (turn_streams or {}).get(key[0]) or {}
    bound = used.get(stream)
    return bound is None or bound == key[1]


def merge_batch_view(jobs, now, fresh_s, max_projects, last_project=None):
    """The merge batch turn, derived from the jobs: one batch id per project in at most max_projects projects. A batch holds a confirmed turn while a job runs, has an untaken grant, or has a turn from a fresh
    report. At handoff the oldest fresh waiter from another project reserves the turn until its next pass.
    Otherwise the oldest late held batch goes first. Only a confirmed turn admits co_streams."""
    confirmed, waiting, held_rivals, late = set(), {}, [], []
    for job in jobs:
        key = batch_member(job)
        if key is None or job.dry:
            continue
        fresh = job.report_at is not None and now - job.report_at <= fresh_s
        if job.state != "waiting" or job.batch_grant or (fresh and job.turn):
            confirmed.add(key)
        elif fresh:
            waiting[key] = min(waiting.get(key, job.submitted), job.submitted)
            if job.batch_held:
                if max_projects == 1 and last_project is not None and key[0] != last_project:
                    held_rivals.append((job.submitted, key))
                elif now > job.due:
                    late.append((job.submitted, key))
    holders = set(confirmed)
    if not confirmed and (held_rivals or late):
        holders.add(min(held_rivals or late)[1])
    active_projects = {key[0] for key in holders}
    rivals = sorted((at, key) for key, at in waiting.items() if key[0] not in active_projects)
    return BatchView(active_projects, holders, rivals[0][1][0] if rivals else None, max_projects, frozenset(confirmed))


def record_turn_stream(turn_streams, key, co_streams):
    if key is None:
        return
    stream = batch_stream(key, co_streams)
    if stream is not None:
        turn_streams.setdefault(key[0], {}).setdefault(stream, key[1])


def sync_turn_streams(turn_streams, view, co_streams):
    confirmed_projects = {key[0] for key in view.confirmed}
    for project in list(turn_streams):
        if project not in confirmed_projects:
            del turn_streams[project]
    for key in view.confirmed:
        record_turn_stream(turn_streams, key, co_streams)


def dump_turn_streams(turn_streams, active_projects):
    return {project: dict(streams) for project, streams in turn_streams.items()
            if project in active_projects and isinstance(streams, dict) and streams}


def turn_streams_key(saved_streams):
    return tuple(sorted((project, tuple(sorted(streams.items()))) for project, streams in saved_streams.items()))


def load_turn_streams(turn_streams, raw, active_projects):
    if not isinstance(raw, dict):
        return
    for project, streams in raw.items():
        if not isinstance(project, str) or project not in active_projects or not isinstance(streams, dict):
            continue
        bucket = turn_streams.setdefault(project, {})
        for stream, batch_id in streams.items():
            if isinstance(stream, str) and stream and isinstance(batch_id, str) and batch_id:
                bucket.setdefault(stream, batch_id)


def _f(match, index):
    return float(match.group(index))


def _mem_line(policy):
    room = (policy or {}).get("room") or {}
    try:
        return float(room.get("mem_capacity_pct", DEFAULT_MEM_CAPACITY_PCT))
    except (TypeError, ValueError):
        return DEFAULT_MEM_CAPACITY_PCT


def _never(match, policy):
    return False


def _unknown(match, policy):
    return None


def _measured(match, policy):
    return True        # an order or hold rule: the host passed every measured line before the rule spoke


RULES = [
    # ---- guards ------------------------------------------------------------------------------------------------
    {"id": "queue_order", "kind": "guard", "source": "ciq",
     "harm": "a later job takes the room an earlier job needs", "harm_signal": "an earlier job late for its lane target",
     "trigger": "an earlier job in lane order can start on this host in the same pass",
     "owner": "queue policy",
     "texts": [r"goes first"],
     "room": _measured},
    {"id": "one_turn", "kind": "capacity", "source": "ciq",
     "harm": "two jobs race for the last room of one host; all but one lose the turn",
     "harm_signal": "lost turns (take_turn refused) per start",
     "trigger": "another waiting job holds a live turn on the host, or this job is cooling down there",
     "owner": "queue policy",
     "texts": [r"turn on \S+ given to", r"previous turn not taken"],
     "room": _never},
    {"id": "prefer_other_host", "kind": "guard", "source": "ciq",
     "harm": "a failed test reruns on the host it failed on", "harm_signal": "a rerun start on a prefer_not host",
     "trigger": "before prefer_until, a host in the job's prefer_not while another capable host is in its pass",
     "owner": "queue policy",
     "texts": [r"^rerun prefers ", r"^prefer-not: a rerun waits for another host first$"],
     "room": _measured},
    {"id": "probe_missing", "kind": "guard", "source": "router", "reach": "heavy",
     "harm": "a start on a host whose state nobody measured", "harm_signal": "any capacity harm on a host without a fresh sample",
     "trigger": "a host, disk or capability measurement is missing, stale or failed",
     "owner": "queue policy",
     "texts": [r"host probe unavailable", r"(?:^|: )home probe unavailable$",
               r"disk gate: (?:disk state probe failed|incomplete|stale|invalid|budgeted host requires)",
               r"host disk probe failed", r"checks unavailable", r"invalid check", r"CPU measurement unavailable",
               r"^healthy host: one-minute load or CPU count unavailable or stale$",
               r"^no sample of ", r"capability probe", r"not known on this host", r"^drained", r"not writable"],
     "room": _unknown},
    {"id": "copy_slots", "kind": "guard", "source": "router",
     "harm": "parallel copy-ins saturate the host's disk and network", "harm_signal": "copy-in timeout",
     "trigger": "copy-in slots of the host are full",
     "owner": "router copy-in limit",
     "texts": [r"copy-in slots full"],
     "room": _unknown},
    {"id": "suite_part_cap", "kind": "guard", "source": "router", "reach": "heavy",
     "harm": "the parts of one suite fill a host and slow each other", "harm_signal": "suite part timeout",
     "trigger": "count of a suite's running parts per host (heavy suite gate part cap)",
     "owner": "router suite gate (live before the registry)",
     "texts": [r"part cap \S+ "], "room": _unknown},
    {"id": "home_suite_offload", "kind": "guard", "source": "router",
     "harm": "a whole test suite crowds interactive work on the home host",
     "harm_signal": "home host load or agent stalls during a whole-suite run",
     "trigger": "a portable whole test suite not known fast routes off the home host before falling back",
     "owner": "router agent placement",
     "texts": [r"^whole test suite$"],
     "room": _unknown},
    # ---- capacity: measured lines -----------------------------------------------------------------------
    {"id": "cpu_busy", "kind": "capacity", "source": "ciq",
     "harm": "jobs slow down past their timeouts", "harm_signal": "test timeouts, CPU busy at 100 %",
     "trigger": "measured CPU busy % >= line, or measured load1 over its line, or no idle CPU, or home slice CPU quota/throttling over its line",
     "owner": "queue policy",
     "texts": [r"CPU placement:", r"CPU load1", r"no real CPU idle",
               r"needs a quiet host",
               r"^healthy host: load1 " + F + r" >= \d+ CPUs$",
               r"^agent-run\.slice has " + F + r" of " + F + r" cores free and it needs " + F + r"$",
               r"^[-\w]+ is " + F + r"% busy and it usually runs " + F + r" s$",
               r"^[-\w]+ is under pressure \(load1 " + F + r" > " + F + r"\) and it has no timing history$",
               r"^[-\w]+ is under pressure \(agent-run\.slice throttled in " + F + r"% of its periods > " + F + r"%\) and it has no timing history$"],
     "room": _never},
    {"id": "mem_used", "kind": "guard", "source": "router", "reach": "heavy",
     "harm": "the host swaps and jobs or interactive apps stall", "harm_signal": "swap-out rate, PSI, OOM kill",
     "trigger": "measured memory used % > max_used_pct (85)",
     "owner": "queue policy",
     "texts": [r"memory guard(?: \(queue\))?: used " + F + r"%"],
     "room": lambda m, p: _f(m, 1) < _mem_line(p)},
    {"id": "mem_pressure", "kind": "capacity", "source": "router",
     "harm": "the host swaps and jobs or interactive apps stall", "harm_signal": "swap-out rate, PSI, OOM kill",
     "trigger": "free memory under the floor, or swap-out rate, memory pressure or agent PSI over its line",
     "owner": "the CI admin",
     "texts": [r"memory guard(?: \(queue\))?: (?:swap|Linux|macOS|pressure|mem free )", r"memory free " + F + r"% below ",
               r"^[-\w]+ is under pressure \(MemAvailable " + F + r" GiB < " + F + r"\) and it has no timing history$"],
     "room": _never},
    {"id": "disk_slow", "kind": "capacity", "source": "router",
     "harm": "jobs stall on slow storage", "harm_signal": "disk probe latency",
     "trigger": "the disk probe reports a slow step", "owner": "router disk gate",
     "texts": [r"disk slow: "], "room": _never},
    {"id": "disk_floor", "kind": "capacity", "source": "router",
     "harm": "the disk fills", "harm_signal": "measured free space under the floor, ENOSPC",
     "trigger": "measured free - own need < floor",
     "owner": "queue policy",
     "texts": [r"disk internal " + F + r"-" + F + r"-" + F + r"=-?[0-9.]+<" + F + "GB", r"disk free " + F + r" GB < floor",
               r"disk gate \(CIQ\): " + F + r" free - " + F + r" need < " + F,
               # not the deleted disk_reservation text ("... reserved - ... need"): old logs name it unknown
               r"disk (?:gate|free|floor)(?!.* reserved - )"],
     "room": lambda m, p: (_f(m, 1) - _f(m, 3) >= _f(m, 4) if m.lastindex == 4
                           else _f(m, 1) - _f(m, 2) >= _f(m, 3) if m.lastindex == 3 else None)},
    {"id": "host_closed", "kind": "capacity", "source": "ciq",
     "harm": "a start on a host an operator closed", "harm_signal": "operator close",
     "trigger": "ciq close", "owner": "operator (ciq close)",
     "texts": [r"closed for new starts"],
     "room": _never},
    {"id": "host_excluded", "kind": "capacity", "source": "router",
     "harm": "a job starts on a host the caller excluded or where an earlier attempt failed",
     "harm_signal": "repeat infra failure or caller host exclusion broken",
     "trigger": "--avoid-host, COMPUTE_AVOID_HOSTS, a prior infra failure, exhausted storage reservation attempts, or caller host pin/opt-out",
     "owner": "router host exclusions",
     "texts": [r"^avoid-host: the caller asked for another host$",
               r"^infra retry: this job already failed on this host$",
               r"^storage reservation: this job exhausted its attempts$",
               r"^--host [-\w]+ asks for another host$",
               r"^it avoids [-\w]+$",
               r"^--strict-host asks for one host$",
               r"^--grant redeems a placement on another host$",
               r"^COMPUTE_STRICT_HOST asks for one host$",
               r"^project \S+ opts out \(agent-in-place-off\)$"],
     "room": _never},
    {"id": "incompatible", "kind": "capacity", "source": "router",
     "harm": "a job runs where its tools or platform are missing", "harm_signal": "job failure for a missing tool",
     "trigger": "the host lacks a tool, platform or role the job needs",
     "owner": "router capability rules",
     "texts": [r"required tool unavailable", r"(?:^|: )tool missing: [\w.@+-]+(?:,\s*[\w.@+-]+)*$",
               r"^[\w-]+: requirement [\w.@+-]+(?:,\s*[\w.@+-]+)* not offered$",
               r"^tool_[\w.@+-]+: exit \d+$",
               r"^[a-z0-9]+_batch_away_[a-z0-9-]+: exit \d+$",
               r"^Node \S+ missing from runner cache \(installed: [^)]+\)$",
               r"^asks for --os (?:darwin|linux)(?:; [-\w]+ is (?:darwin|linux))?$",
               r"^routing\.json command_platforms needs (?:darwin|linux)(?:; [-\w]+ is (?:darwin|linux))?$",
               r"^needs [\w.@+-]+(?:,[\w.@+-]+)*(?:; [-\w]+ (?:does not have it(?: \(check failed\))?|has no such tool on PATH))?$",
               r"^--remote-ref asks for a clean copy of a commit$",
               r"^--input belongs to a --remote-ref copy$",
               r"^--proof(?:-fresh|-max-age)? asks for a proof run in a managed copy$",
               r"^--services asks for service containers on a Docker host$",
               r"^(?:[-\w]+: )?platform (?:darwin|linux), job wants --os (?:darwin|linux)$",
               r"^(?:[-\w]+: )?command matches deny ", r"^[-\w]+ cannot run this job$",
               r"^[-\w]+ is in never_use_hosts$", r"^(?:[-\w]+: )?no docker or services jobs$",
               r"^(?:[-\w]+: )?headed-session capability not offered$"],
     "room": _never},
]

_BY_ID = {rule["id"]: rule for rule in RULES}
_COMPILED = [(rule, [re.compile(text, re.S) for text in rule["texts"]]) for rule in RULES]


def rule(rule_id):
    return _BY_ID[rule_id]


def ids():
    return [one["id"] for one in RULES]


def classify(text):
    """(rule id, match) of a refusal text, or (None, None) when no rule of the registry makes it."""
    text = str(text or "")
    for one, patterns in _COMPILED:
        for pattern in patterns:
            match = pattern.search(text)
            if match:
                return one["id"], match
    return None, None


def text_room(text, policy=None):
    """(rule id, with room) of one refusal text: with room True/False/None by the rule's measured values."""
    rule_id, match = classify(text)
    if rule_id is None:
        return None, None
    try:
        return rule_id, _BY_ID[rule_id]["room"](match, policy)
    except (TypeError, ValueError, IndexError):
        return rule_id, None


def refuse(rule_id, why, kind, job=None, room=None, **extra):
    """The deny record of one CIQ refusal. `room`: the measured room of the host
    without this rule (None: not known at the refusal site)."""
    if rule_id not in _BY_ID:
        raise KeyError("rule %s is not in the registry" % rule_id)
    out = {"job": job, "kind": kind, "why": why, "rule": rule_id}
    if room is not None:
        out["room"] = bool(room)
    out.update(extra)
    return out


def part_facts(part):
    if not isinstance(part, dict) or not isinstance(part.get("groups"), list):
        return {}
    groups = [group for group in part["groups"] if isinstance(group, str) and group]
    if not groups:
        return {}
    group = part.get("group")
    if group not in groups:
        return {"groups": groups}
    default, overrides = part.get("default"), part.get("overrides")
    return {"groups": groups, "group": group, "default": default if type(default) is int and default >= 0 else 0,
            "overrides": {host: cap for host, cap in overrides.items() if type(cap) is int and cap >= 0}
            if isinstance(overrides, dict) else {}}


def placement_lanes(policy):
    lanes = policy.get("lanes")
    return FULL_CPU_ASK_LANES | {"work"} | (set(lanes) if isinstance(lanes, dict) else set())


def placement_caps(policy):
    placement = policy.get("placement")
    return placement.get(PLACEMENT_CAP_KEY, {}) if isinstance(placement, dict) else {}


def placement_cap(policy, lane):
    caps = placement_caps(policy)
    cap = caps.get(lane) if isinstance(caps, dict) else None
    if isinstance(cap, bool):
        return None
    try:
        cap = float(cap)
    except (TypeError, ValueError, OverflowError):
        return None
    return cap if 0 <= cap < math.inf else None


def host_reserves(policy):
    placement = policy.get("placement")
    return placement.get(RESERVE_KEY, {}) if isinstance(placement, dict) else {}


def reserve_entry(policy, host):
    reserves = host_reserves(policy)
    entry = reserves.get(host) if isinstance(reserves, dict) else None
    return entry if isinstance(entry, dict) else {}


def host_reserve(policy, host):
    """(cores, memory GiB) of `host` that the policy keeps out of the queue's CPU placement (placement.reserve_by_host:
    {host: {"cpus": n, "mem_gb": n}}); (0.0, 0.0) for a host with no entry. A field that is absent or invalid is 0."""
    entry = reserve_entry(policy, host)
    return tuple(_finite(entry.get(field)) or 0.0 for field in RESERVE_FIELDS)


def close_until(row):
    """The end time of a CLOSED row (0.0 when it names none), or None when the row or its time cannot be used."""
    try:
        until = row.get("until")
        until = 0.0 if until is None else None if isinstance(until, bool) else float(until)
        time.localtime(until)            # the refusal text shows it: NaN, infinity and a far year raise here
    except (AttributeError, TypeError, ValueError, OverflowError, OSError):
        return None
    return until if until is not None and until >= 0 else None


def close_rows(data, kept):
    """The rows of CLOSED (`data`: its JSON value, None when it cannot be read) by host. `kept` has the rows in force:
    a file that is not an object keeps them all, and a broken row keeps the row of its host. A host that is not in the
    file is open."""
    if not isinstance(data, dict):
        return kept
    rows = {host: row if close_until(row) is not None else kept.get(host) for host, row in data.items()}
    return {host: dict(row) for host, row in rows.items() if row is not None}


def load_closed(path, kept):
    """Read CLOSED and merge with `kept` -> (rows, error or None). A broken file or row keeps the prior hold."""
    try:
        with open(path) as stream:
            data = json.load(stream)
    except (OSError, ValueError, RecursionError) as error:
        return kept, "%s: %s" % (type(error).__name__, str(error)[:120])
    if not isinstance(data, dict):
        return kept, "not a JSON object (%s)" % type(data).__name__
    bad = sorted(str(host) for host, row in data.items() if close_until(row) is None)
    return close_rows(data, kept), ("broken row for %s" % ", ".join(bad) if bad else None)


def check_closed_map(data, label="closed in the file"):
    """Why a closed-host map cannot be used, or None (None is allowed: no holds)."""
    if data is None:
        return None
    if not isinstance(data, dict):
        return "%s is not a JSON object" % label
    for host, row in data.items():
        if not isinstance(row, dict) or close_until(row) is None:
            return "%s has an invalid until for %s" % (label, host)
    return None


def read_closed_strict(path):
    """Read CLOSED for `ciq close`/`ciq open` -> (dict, None) or (None, error)."""
    try:
        with open(path) as stream:
            data = json.load(stream)
    except FileNotFoundError:
        return {}, None
    except (OSError, ValueError, RecursionError) as error:
        return None, "%s: %s: %s" % (path, type(error).__name__, str(error)[:120])
    if not isinstance(data, dict):
        return None, "%s is not a JSON object" % path
    bad = check_closed_map(data, path)
    return (None, bad) if bad else (data, None)


def backup_closed(path, now):
    """Copy a damaged CLOSED file to closed.json.broken-<time>, never overwriting an earlier copy."""
    stamp = time.strftime("%Y%m%d-%H%M%S", time.localtime(now))
    backup, suffix = "%s.broken-%s" % (path, stamp), 1
    while os.path.exists(backup):
        backup, suffix = "%s.broken-%s-%d" % (path, stamp, suffix), suffix + 1
    try:
        with open(path, "rb") as src:
            raw = src.read()
        fd = os.open(backup, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as dst:
            dst.write(raw)
    except OSError:
        return None
    return backup


def recover_closed(state_path, ask_status):
    """Holds in force from the running queue, else from saved state -> (dict, source) or (None, None)."""
    try:
        status = ask_status()
    except (OSError, ValueError):
        status = None
    if isinstance(status, dict) and isinstance(status.get("closed"), dict) and check_closed_map(status["closed"]) is None:
        return {h: {k: v for k, v in r.items() if k not in ("running_queue_jobs", "left_s")}
                for h, r in status["closed"].items()}, "running queue"
    try:
        with open(state_path) as stream:
            saved = json.load(stream)
    except (OSError, ValueError, RecursionError):
        saved = None
    if isinstance(saved, dict) and ("running" in saved or "closed" in saved) and check_closed_map(saved.get("closed")) is None:
        return {h: dict(r) for h, r in (saved.get("closed") or {}).items()}, os.path.basename(state_path)
    return None, None


def prepare_closed(command, closed_path, state_path, now, ask_status):
    """Load CLOSED for `ciq close`/`ciq open`, repairing a damaged file from the running queue or saved state.
    Returns (active_holds, note_line_or_None, error_line_or_None)."""
    data, bad = read_closed_strict(closed_path)
    if not bad:
        return {h: r for h, r in data.items() if close_until(r) > now}, None, None
    data, source = recover_closed(state_path, ask_status)
    if source is None and command == "open":
        return None, None, "ciq open: %s; older holds are unknown (queue down, state unreadable), file left untouched" % bad
    backup = backup_closed(closed_path, now)
    saved = "saved copy %s" % os.path.basename(backup) if backup else "could not save copy"
    if source is None:
        return {}, "ciq close: %s; %s, older holds are unknown (queue down, state unreadable), wrote new hold" % (bad, saved), None
    active = {h: r for h, r in data.items() if close_until(r) > now}
    return active, "ciq %s: %s; %s, took %d hold(s) from %s, wrote new file" % (command, bad, saved, len(active), source), None


def hold_path(value):
    """`value` when it is an absolute path that the sampler can send to the host (it encodes as UTF-8), else None."""
    if not isinstance(value, str) or not os.path.isabs(value) or "\0" in value:
        return None
    try:
        value.encode()
    except UnicodeEncodeError:
        return None
    return value


def hold_file(policy, host):
    """The hold file for `host` (placement.reserve_by_host.<host>.hold_file: an absolute path), or None.
    A fresh file reserves the whole host instead of the usual share (sampler.held)."""
    return hold_path(reserve_entry(policy, host).get(HOLD_KEY))


HOLD_WHY = {"fresh": "host hold signal is fresh", "unknown": "no recent sample confirms that the host hold has ended"}


def hold_state(policy, host, samples, fresh, now):
    """What the queue knows of the hold file of `host` -> None | "fresh" | "unknown".
    None: the host is not held. The policy names no signal file for it, or its last sample (samples: Queue.samples)
    says `hold`: false and the CPU placement rule still reads that sample (fresh: Queue.placement_sampler_fresh).
    "fresh": such a sample says `hold`: true. "unknown": anything else (no sample, a sample that the CPU placement rule
    reads no longer, a paused sampler, a line with no `hold` field or with another value). The host is held in both:
    only a sample that says the signal is clear opens the host."""
    if hold_file(policy, host) is None:
        return None
    value = samples[host][1].get("hold") if fresh(host, now) else None
    return None if value is False else "fresh" if value is True else "unknown"


def held(policy, host, samples, fresh, now):
    return hold_state(policy, host, samples, fresh, now) is not None


def hold_rows(policy, samples, fresh, was, now):
    """-> (the hosts held now, the journal rows of the changes since the hosts `was`): one `hold` row for a host that
    became held (`why`: its hold_state at that moment) and one `release` row for a host that is held no longer."""
    reserves = host_reserves(policy)
    states = {host: hold_state(policy, host, samples, fresh, now) for host in (reserves if isinstance(reserves, dict) else ())}
    now_held = {host for host, state in states.items() if state is not None}
    return now_held, ([{"t": now, "ev": "hold", "host": host, "why": states[host]} for host in sorted(now_held - was)]
                      + [{"t": now, "ev": "release", "host": host} for host in sorted(was - now_held)])


def placement_cpu_needs(policy):
    needs = {}
    for lane in sorted(placement_lanes(policy)):
        cap = placement_cap(policy, lane)
        fallback = "full_ask" if lane in FULL_CPU_ASK_LANES else "overcommit"
        needs[lane] = fallback if cap is None else cap
    return needs


def placement_cap_problems(policy):
    caps = placement_caps(policy)
    if not isinstance(caps, dict):
        return [(PLACEMENT_CAP_PATH, "must be an object with lane names as keys")]
    lanes = placement_lanes(policy)
    problems = []
    for lane in caps:
        key = "%s.%s" % (PLACEMENT_CAP_PATH, lane)
        if lane not in lanes:
            problems.append((key, "unknown lane"))
        elif placement_cap(policy, lane) is None:
            problems.append((key, "cap must be a finite number at or above zero"))
    return problems


def sampled_hosts(policy):
    """The hosts of the policy's sampler. A policy file with no `minis` has the site's hosts (ciq.DEFAULT_POLICY)."""
    minis = policy["minis"] if "minis" in policy else ciq_site.get("hosts.minis")
    return minis if policy.get("sampler") and isinstance(minis, list) else ()


def host_reserve_problems(policy):
    """A host name is not checked: hosts come and go. A signal file on a host that the sampler does not sample is
    named: no sample ever says that the signal is clear, so the host takes no start."""
    reserves = host_reserves(policy)
    if not isinstance(reserves, dict):
        return [(RESERVE_PATH, "must be an object with host names as keys")]
    problems = []
    for host, entry in reserves.items():
        key = "%s.%s" % (RESERVE_PATH, host)
        if not isinstance(entry, dict):
            problems.append((key, "must be an object with cpus, mem_gb and hold_file"))
            continue
        for field, value in entry.items():
            if field == HOLD_KEY:
                if hold_path(value) is None:
                    problems.append(("%s.%s" % (key, field), "must be an absolute path that encodes as UTF-8"))
                elif host not in sampled_hosts(policy):
                    problems.append(("%s.%s" % (key, field), "the sampler does not sample this host (policy sampler, "
                                     "minis): the host stays closed for new starts"))
            elif field not in RESERVE_FIELDS:
                problems.append(("%s.%s" % (key, field), "unknown key"))
            elif _finite(value) is None:
                problems.append(("%s.%s" % (key, field), "reserve must be a finite number at or above zero"))
    return problems


def placement_problems(policy):
    return placement_cap_problems(policy) + host_reserve_problems(policy)


RESTORE_SLACK_S = 5.0


def _finite(value):
    return float(value) if type(value) in (int, float) and 0 <= value <= sys.float_info.max else None


def bucket_latest(rows, bucket_s):
    """The latest of the readings in each bucket_s window."""
    buckets = {}
    for row in rows:
        bucket = int(row.at // bucket_s)
        previous = buckets.get(bucket)
        if previous is None or row.at >= previous.at:
            buckets[bucket] = row
    return list(buckets.values())


def restored_listed(job, twins, rows, skew=0.0):
    """Whether a host sample still lists the restored `job`. twins: the other running jobs of its host with its client
    id; rows: the sample's rows with that id; skew: server clock minus host clock. A row whose command started (host
    start + skew) over RESTORE_SLACK_S before the queue start of every live twin is an older run's. The live twins take
    the latest of the other rows. Each row left, latest command start first, goes to the restored twin that started
    last no more than RESTORE_SLACK_S after it; a row with no such twin or no start goes to the first restored twin
    in (started, id) order."""
    live = [twin for twin in twins if twin.restored is None]
    since = min((twin.started for twin in live if twin.started is not None), default=math.inf) - RESTORE_SLACK_S
    starts = sorted((_finite(row.get("start")) or math.inf) + skew for row in rows)
    old = [start for start in starts if start < since]
    newer = starts[len(old):max(len(old), len(starts) - len(live))]
    waiting = sorted([twin for twin in twins if twin.restored is not None] + [job], key=lambda twin: (twin.started, twin.id))
    for start in sorted(old + newer, key=lambda start: (start == math.inf, -start)):
        fits = [twin for twin in waiting if twin.started - RESTORE_SLACK_S <= start < math.inf]
        taker = fits[-1] if fits else waiting[0]
        if taker is job:
            return True
        waiting.remove(taker)
    return False


def reserve_cpu_refusal(cores, busy, warmup, need, occupied, line_pct):
    """Refusal for a host's CPU reserve using live measured busy, warmup, and the job's uncapped CPU ask."""
    if line_pct is not None and 100 * busy >= line_pct * cores:
        why = "%.2f busy is at the job's %.0f%% line of %.2f" % (busy, line_pct, cores)
    elif not occupied and busy <= cores / 2.0 and cores > 0:
        return None
    elif busy + warmup + need > cores:
        why = "%.2f busy + %.2f warmup + %.2f needed > %.2f" % (busy, warmup, need, cores)
    else:
        return None
    return refuse("cpu_busy", "CPU placement: host reserve: " + why, "cpu", room=False)


def reserve_mem_refusal(total, reserve, used, need, occupied):
    """Refusal for a host's memory reserve using live measured memory used and the job's memory ask."""
    left = max(0.0, total - reserve)
    if not occupied and used <= left / 2.0 and left > 0:
        return None
    if used + need <= left:
        return None
    why = "%.2f used + %.2f needed > %.2f" % (used, need, left)
    return refuse("mem_used", "host reserve: memory guard (queue): used %.1f%% of %.2f GiB, %s" % (
        100 * used / total, total, why), "mem")


def validate(rules=None):
    """Return invalid registry fields."""
    problems = []
    seen = set()
    for one in RULES if rules is None else rules:
        rid = one.get("id")
        if rid in seen:
            problems.append((rid, "duplicate id"))
        seen.add(rid)
        for key in REQUIRED:
            if one.get(key) in (None, ""):
                problems.append((rid, "missing " + key))
        if one.get("kind") not in KINDS:
            problems.append((rid, "kind must be one of %s" % (KINDS,)))
        if not one.get("texts"):
            problems.append((rid, "missing texts"))
        if not callable(one.get("room")):
            problems.append((rid, "missing room test"))
    return problems


# Deleted policy keys (dotted paths of fnmatch patterns): no code reads them. check-policy names each one that the
# policy still has, for the operator to drop.
DELETED_KEYS = ("rules", "whole", "whole_max_busy", "_rules.keep_and_drain",
                "yield", "hold", "keep", "admission_priority", "mac_work_overflow", "requeue_no_keep_s",
                "work_home_io", "work_home_timing", "*_cost", "cpu_placement", "fit.mode", "fit.enforce",
                "lane_priority.order_by_host", "lane_priority.age_to_work_s", "room.late_hosts",
                "overflow_providers.decider", "overflow_providers.prefer",
                "overflow_providers.providers.*.cost", "overflow_providers.providers.*.limits.max_running")
# The texts of deleted rules that the release before the deletion still writes: {rule id: (the day it was deleted,
# pattern)}. The replay counts them as retired, not outside the registry; they enforce nothing. When the window has
# no row of one, the replay says so: delete the entry.
RETIRED_TEXTS = {"whole_host": ("2026-12-26", re.compile(r"whole-host|timing-sensitive|whole host needs quiet CPU"))}
MISSING = object()


def policy_paths(policy, pattern):
    """The dotted paths in policy that pattern names."""
    found = [((), policy)]
    for part in pattern.split("."):
        found = [(path + (key,), node[key]) for path, node in found if isinstance(node, dict)
                 for key in sorted(node) if fnmatch.fnmatchcase(key, part)]
    return [".".join(path) for path, _ in found]


def policy_value(policy, dotted):
    node = policy
    for part in dotted.split("."):
        if not isinstance(node, dict) or part not in node:
            return MISSING
        node = node[part]
    return node


def is_deleted(dotted):
    parts = dotted.split(".")
    return any(len(parts) >= len(pattern.split(".")) and all(
        fnmatch.fnmatchcase(have, want) for want, have in zip(pattern.split("."), parts)) for pattern in DELETED_KEYS)


def rule_drift(policy):
    """[(rule, key, want, have)] for every `_rules` key whose value differs from the policy's (have: MISSING when the
    policy has no such key)."""
    out = []
    for name, rule in sorted((policy.get("_rules") or {}).items()):
        if not isinstance(rule, dict):
            continue
        for key, want in sorted((rule.get("keys") or {}).items()):
            have = policy_value(policy, key)
            if have != want:
                out.append((name, key, want, have))
    return out


def deleted_top_key(key):
    """True for a top-level policy key that no code reads: load_policy drops it."""
    return any("." not in pattern and fnmatch.fnmatchcase(key, pattern) for pattern in DELETED_KEYS)


def clamp_offer(offers, key, now, limit):
    """True while offers[key] is within `limit` of `now`; clamps on a clock step back and marks a lapse as None."""
    since = offers.setdefault(key, now)
    live = since is not None and now - since <= limit
    offers[key] = min(since, now) if live else None
    return live


def policy_notes(policy):
    """The lines check-policy prints at deploy: each deleted key that the policy still has, and each `_rules` entry
    that names a deleted key or a value that the policy does not have."""
    out = ["policy key %s is deleted: it does nothing; drop it" % path
           for pattern in DELETED_KEYS for path in policy_paths(policy or {}, pattern)]
    for name, rule in sorted(((policy or {}).get("_rules") or {}).items()):
        keys = sorted((rule.get("keys") or {}) if isinstance(rule, dict) else {})
        dead = [key for key in keys if is_deleted(key)]
        if dead and "_rules." + name not in DELETED_KEYS:
            out.append("_rules.%s names deleted keys %s: the code does not do what it says; drop it"
                       % (name, ", ".join(dead)))
    for name, key, want, have in rule_drift(policy or {}):
        if not is_deleted(key):
            out.append("_rules.%s says %s = %s, the policy has %s: the text disagrees with the policy" % (
                name, key, json.dumps(want), "nothing" if have is MISSING else json.dumps(have)))
    return out


def check_policy(policy):
    """Return invalid registry fields and invalid policy values."""
    return validate() + placement_problems(policy)


# ---- replay: the cost of each rule over a wait log ---------------------------------------------------------------
LIFE = ("wait", "start", "left", "end", "gone", "requeue")    # and a lease start: `ev` == `host` (a provider id)


def records(paths, since=None, until=None, log=None):
    job_key = b'"job"'
    sources = (ciq_site.journal_streams(log, since, required_key=job_key) if log
               else ciq_site.open_journal_paths(paths, "rb", since=since, required_key=job_key))
    for stream in sources:
        for line in stream:
            if not ciq_site.might_have_journal_key(line, job_key):
                continue
            try:
                row = ciq_site.decode_journal_line(line)
            except (ValueError, RecursionError):
                continue
            if not isinstance(row, dict) or not row.get("job"):
                continue
            event = row.get("ev")
            if event not in LIFE and (not event or event != row.get("host")):
                continue
            at = row.get("t")
            if not isinstance(at, (int, float)) or (isinstance(at, float) and not math.isfinite(at)):
                continue
            if (since is not None and at < since) or (until is not None and at >= until):
                continue
            yield row


def parts(why):
    """[(host, text)] of a wait reason ("host: text; host: text"); the memory guard's "biggest" list is skipped."""
    out = []
    for part in str(why or "").split("; "):
        match = re.match(r"(\S+): (.*)", part, re.S)
        if not match or match.group(1) == "biggest":
            continue
        out.append((match.group(1), match.group(2)))
    return out


def replay(rows, policy=None, cap_s=REPORT_CAP_S):
    """Per rule: job_s (seconds in which the rule refused the job on at least one host), with_room_s (the same, on
    a host where the rule's own measured values had room), jobs, unknown (texts outside the registry) and the
    total with-room job-s (job counted once). The seconds of a wait record run until the job's next record."""
    by_job = {}
    for row in rows:
        by_job.setdefault(row["job"], []).append(row)
    table = {}
    unknown = {}
    retired = dict.fromkeys(RETIRED_TEXTS, 0.0)
    total_room = 0.0
    first = last = None
    for job, lines in by_job.items():
        lines.sort(key=lambda row: row["t"])
        for index, row in enumerate(lines):
            first = row["t"] if first is None else min(first, row["t"])
            last = row["t"] if last is None else max(last, row["t"])
            if row["ev"] != "wait":
                continue
            step = min(lines[index + 1]["t"] - row["t"], cap_s) if index + 1 < len(lines) else 0.0
            seen = {}
            for host, text in parts(row.get("why")):
                rid, room = text_room(text, policy)
                if rid is None:
                    gone = next((name for name, (_, text_re) in RETIRED_TEXTS.items() if text_re.search(text)), None)
                    cell, key = (retired, gone) if gone else (unknown, re.sub(r"[0-9][0-9a-f.\-]*", "N", text)[:80])
                    cell[key] = cell.get(key, 0.0) + step
                    continue
                seen[rid] = seen.get(rid) or room is True
            for rid, room in seen.items():
                cell = table.setdefault(rid, {"job_s": 0.0, "with_room_s": 0.0, "jobs": set()})
                cell["job_s"] += step
                cell["jobs"].add(job)
                if room:
                    cell["with_room_s"] += step
            if any(seen.values()):
                total_room += step
    span_h = 0.0 if first is None else (last - first) / 3600.0
    out = {}
    for rid, cell in table.items():
        out[rid] = {"job_s": round(cell["job_s"]), "with_room_s": round(cell["with_room_s"]), "jobs": len(cell["jobs"]),
                    "kind": _BY_ID[rid]["kind"]}
    return {"span_h": round(span_h, 2), "rules": out, "with_room_s": round(total_room),
            "retired": {name: round(seconds) for name, seconds in retired.items()},
            "unknown": {k: round(v) for k, v in sorted(unknown.items(), key=lambda kv: -kv[1])}}


def main(argv):
    import argparse
    parser = argparse.ArgumentParser(prog="ciq_rules.py")
    sub = parser.add_subparsers(dest="cmd")
    one = sub.add_parser("replay", help="the cost of each rule over a CIQ log")
    base = os.environ.get("CIQ_DIR") or os.path.join(ciq_site.REAL_HOME, ".local", "share", "ciq")
    one.add_argument("--log", action="append", help="CIQ logs (default: the active log and its archives)")
    one.add_argument("--hours", type=float, default=24.0)
    one.add_argument("--until", type=float, help="end of the window (epoch; default: now)")
    one.add_argument("--policy", default=os.path.join(base, "policy.json"))
    one.add_argument("--check", action="store_true", help="exit 1 when texts outside the registry pass the limit")
    one.add_argument("--json", action="store_true")
    sub.add_parser("list", help="the registry")
    check = sub.add_parser("check-policy", help="validate policy.json and show the placement CPU needs")
    check.add_argument("policy")
    args = parser.parse_args(argv)
    if args.cmd == "list":
        for one in RULES:
            print("%-26s %-8s %-6s %s" % (one["id"], one["kind"], one["source"], one["harm"]))
        return 0
    if args.cmd == "check-policy":
        with open(args.policy) as stream:
            policy = json.load(stream)
        problems = check_policy(policy)
        for rid, problem in problems:
            print("rule %s: %s" % (rid, problem))
        for line in policy_notes(policy):
            print("note: " + line)
        if problems:
            return 1
        print("Placement CPU need by lane %s (uncapped preland uses full ask)"
              % json.dumps(placement_cpu_needs(policy)))
        return 0
    if args.cmd != "replay":
        parser.print_help()
        return 2
    try:
        with open(args.policy) as stream:
            policy = json.load(stream)
    except (OSError, ValueError):
        policy = {}
    until = args.until or time.time()
    since = until - args.hours * 3600
    log = None if args.log else os.path.join(base, "ciq.jsonl")
    result = replay(records(args.log, since=since, until=until, log=log), policy)
    if args.json:
        print(json.dumps(result, indent=1, sort_keys=True))
    else:
        print("span %.1f h; total with-room job-s %d" % (result["span_h"], result["with_room_s"]))
        for rid, cell in sorted(result["rules"].items(), key=lambda kv: -kv[1]["with_room_s"]):
            print("%-26s %-8s job-s %8d  with room %8d  jobs %5d" % (
                rid, cell["kind"], cell["job_s"], cell["with_room_s"], cell["jobs"]))
        for name, seconds in result["retired"].items():
            print("retired %s (deleted %s): %d job-s of the old release's texts, not enforced" % (
                name, RETIRED_TEXTS[name][0], seconds) if seconds else "retired entry %s has no rows in the window: delete it" % name)
        for shape, seconds in list(result["unknown"].items())[:10]:
            print("outside the registry: %6d job-s  %s" % (seconds, shape))
    unknown = sum(result["unknown"].values())
    if unknown > UNKNOWN_LIMIT_S:
        print("OUTSIDE THE REGISTRY: %d job-s of refusal texts no rule makes (limit %d)" % (unknown, UNKNOWN_LIMIT_S))
    return 1 if args.check and unknown > UNKNOWN_LIMIT_S else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
