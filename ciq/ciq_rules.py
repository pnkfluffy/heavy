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

Python 3.10 or later, standard library only.
"""
import fnmatch
import math
import json
import os
import re
import sys
import time

import ciq_site

F = r"(-?[0-9.]+)"
DEFAULT_MEM_CAPACITY_PCT = 92.0          # the measured memory line that "room" uses (rule 13 test value)
REPORT_CAP_S = 300.0
UNKNOWN_LIMIT_S = 300.0                  # replay --check fails above this many job-s of texts outside the registry
KINDS = ("capacity", "guard")
REQUIRED = ("id", "kind", "source", "harm", "harm_signal", "trigger", "owner")

FULL_CPU_ASK_LANES = frozenset(("hotfix", "revert", "gate", "batch", "release"))
PLACEMENT_CAP_KEY = "need_cap_by_lane"
PLACEMENT_CAP_PATH = "placement." + PLACEMENT_CAP_KEY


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
     "owner": "Rule R035 (lane order), STRICT-RULES-ROOT rule 11",
     "texts": [r"goes first"],
     "room": _measured},
    {"id": "one_turn", "kind": "capacity", "source": "ciq",
     "harm": "two jobs race for the last room of one host; all but one lose the turn",
     "harm_signal": "lost turns (take_turn refused) per start",
     "trigger": "another waiting job holds a live turn on the host, or this job did not take its last turn there "
                "(short-turn cooldown)",
     "owner": "Rule R035, STRICT-RULES-ROOT rule 11; the CI admin (SIMPLER.md section 4 PR 6)",
     "texts": [r"turn on \S+ given to", r"previous turn not taken"],
     "room": _never},
    {"id": "prefer_other_host", "kind": "guard", "source": "ciq",
     "harm": "a failed test reruns on the host it failed on", "harm_signal": "a rerun start on a prefer_not host",
     "trigger": "before prefer_until, a host in the job's prefer_not while another capable host is in its pass",
     "owner": "Rule R148", "texts": [r"^rerun prefers "], "room": _measured},
    {"id": "probe_missing", "kind": "guard", "source": "router", "reach": "heavy",
     "harm": "a start on a host whose state nobody measured", "harm_signal": "any capacity harm on a host without a fresh sample",
     "trigger": "a host, disk or capability measurement is missing, stale or failed",
     "owner": "fail-closed rule, STRICT-RULES-ROOT rule 15",
     "texts": [r"host probe unavailable", r"(?:^|: )home probe unavailable$",
               r"disk gate: (?:disk state probe failed|incomplete|stale|invalid|budgeted host requires)",
               r"host disk probe failed", r"checks unavailable", r"invalid check", r"CPU measurement unavailable",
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
    # ---- capacity: measured lines -----------------------------------------------------------------------
    {"id": "cpu_busy", "kind": "capacity", "source": "ciq",
     "harm": "jobs slow down past their timeouts", "harm_signal": "test timeouts, CPU busy at 100 %",
     "trigger": "measured CPU busy % >= line, or measured load1 over its line, or no idle CPU",
     "owner": "Rule R036",
     "texts": [r"CPU placement:", r"CPU load1", r"no real CPU idle",
               r"needs a quiet host",
               r"whole host needs quiet CPU"],
     "room": _never},
    {"id": "mem_used", "kind": "guard", "source": "router", "reach": "heavy",
     "harm": "the host swaps and jobs or the owner's apps stall", "harm_signal": "swap-out rate, PSI, OOM kill",
     "trigger": "measured memory used % > max_used_pct (85)",
     "owner": "the CI admin, STRICT-RULES-ROOT rule 13",
     "texts": [r"memory guard(?: \(queue\))?: used " + F + r"%"],
     "room": lambda m, p: _f(m, 1) < _mem_line(p)},
    {"id": "mem_pressure", "kind": "capacity", "source": "router",
     "harm": "the host swaps and jobs or the owner's apps stall", "harm_signal": "swap-out rate, PSI, OOM kill",
     "trigger": "measured swap-out rate, memory pressure or agent PSI over its line",
     "owner": "the CI admin",
     "texts": [r"memory guard(?: \(queue\))?: (?:swap|Linux|macOS|pressure)"],
     "room": _never},
    {"id": "disk_floor", "kind": "capacity", "source": "router",
     "harm": "the disk fills", "harm_signal": "measured free space under the floor, ENOSPC",
     "trigger": "measured free - own need < floor",
     "owner": "Rule R013 (disk floor)",
     "texts": [r"disk internal " + F + r"-" + F + r"-" + F + r"=-?[0-9.]+<" + F + "GB", r"disk free " + F + r" GB < floor",
               r"disk gate \(CIQ\): " + F + r" free - " + F + r" need < " + F,
               # not the deleted disk_reservation text ("... reserved - ... need"): old logs name it unknown
               r"disk (?:gate|free|floor)(?!.* reserved - )"],
     "room": lambda m, p: (_f(m, 1) - _f(m, 3) >= _f(m, 4) if m.lastindex == 4
                           else _f(m, 1) - _f(m, 2) >= _f(m, 3) if m.lastindex == 3 else None)},
    {"id": "whole_host", "kind": "capacity", "source": "ciq",
     "harm": "a timing-sensitive job shares its host", "harm_signal": "timing test failure",
     "trigger": "other jobs run on the host of a whole-host job",
     "owner": "the CI admin timing-sensitive rule",
     "texts": [r"whole-host", r"timing-sensitive"],
     "room": _never},
    {"id": "host_closed", "kind": "capacity", "source": "ciq",
     "harm": "a start on a host an operator closed", "harm_signal": "operator close",
     "trigger": "ciq close", "owner": "operator (ciq close)",
     "texts": [r"closed for new starts"],
     "room": _never},
    {"id": "incompatible", "kind": "capacity", "source": "router",
     "harm": "a job runs where its tools or platform are missing", "harm_signal": "job failure for a missing tool",
     "trigger": "the host lacks a tool, platform or role the job needs",
     "owner": "router capability rules",
     "texts": [r"required tool unavailable", r"(?:^|: )tool missing: [\w.@+-]+(?:,\s*[\w.@+-]+)*$",
               r"^[\w-]+: requirement [\w.@+-]+(?:,\s*[\w.@+-]+)* not offered$",
               r"^tool_[\w.@+-]+: exit \d+$",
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


CPU_FILL = 1.15
MEM_FILL = 0.85
SHOWN_SHARE = 0.8
SETTLE_S = 60.0
SET_UP_BOUND_S = 80.0
SHADOW_EVERY_S = 60.0
BUSY_MEAN_S = 15.0


def cpu_credit(jobs):
    return sum(max(0.0, max(e, 1.0) - (o or 0.0)) for e, o, shown in jobs if not shown)


def cpu_fit(cores, jobs, fresh, busy, other, need, fill, single=True):
    """jobs: (estimate, observed, shown) of each job that runs on the host."""
    if single and not jobs and (not fresh or busy <= cores / 2):
        return True
    if not fresh:
        return other + sum(max(e, 1.0) for e, _, _ in jobs) + need <= cores
    if busy >= cores:
        return False
    credit = cpu_credit(jobs)
    return busy + credit + need <= fill * cores


def is_shown(estimate, observed, started, now):
    """A reading has the job at SHOWN_SHARE of its estimate, or its command started SETTLE_S ago."""
    return (observed is not None and observed >= SHOWN_SHARE * estimate) or (started is not None and now - started >= SETTLE_S)


def _finite(value):
    return float(value) if type(value) in (int, float) and math.isfinite(value) and value >= 0 else None


def shadow_due(seen, key, now):
    if now - seen.get(key, -math.inf) < SHADOW_EVERY_S:
        return False
    for old in [old for old, at in seen.items() if now - at >= SHADOW_EVERY_S]:
        del seen[old]
    seen[key] = now
    return True


def shadow_rows(job, host, running, report, readings, store, sampled, now, max_age, live, need_old, seen):
    """The shadow rows of one live CPU placement answer (`live`: it admits). cpu_shadow when candidate D answers
    otherwise or reads no fresh measurement; mem_shadow when the same credit over GB refuses; cpu_shown when the latch
    of a running job sets, by a reading or by the settle time. Without a sampler row of the job, its command start is
    taken as SET_UP_BOUND_S after the queue's start."""
    cores = _finite(report.get("cores"))
    if not cores or job.dry:
        return []
    sample = (store.get(host) or (None, {}))[1]
    history = store.busy.get(host) or ()
    seen_jobs = {str(row.get("id")): row for row in sample.get("jobs") or () if isinstance(row, dict)} if sampled else {}
    latest = max(readings, key=lambda row: row.at, default=None)
    shows = [row for row in list(readings) + list(history if sampled else ()) if row.jobs and 0 <= now - row.at <= max_age]
    jobs_at = max(shows, key=lambda row: row.at).jobs if shows else {}
    fresh = latest is not None and 0 <= now - latest.at <= max_age
    recent = [row.busy for row in readings if 0 <= now - row.at <= BUSY_MEAN_S] if fresh else []
    busy = max(sum(recent) / len(recent) if recent else 0.0, latest.busy) if fresh else 0.0
    cpu_jobs, mem_jobs, latched = [], [], []
    for other in running:
        if other.dry:
            continue
        row = seen_jobs.get(other.id) or {}
        started = (_finite(row.get("start")) if row.get("phase") == "run" else None if row
                   else other.started + SET_UP_BOUND_S if other.started is not None else None)
        estimate, observed = other.cpu_mean or other.cpu, _finite(jobs_at.get(other.id))
        if not other.cpu_shown and is_shown(estimate, observed, started, now):
            other.cpu_shown = True
            latched.append({"ev": "cpu_shown", "t": now, "job": other.id, "host": host, "estimate": estimate, "observed": observed,
                            "by": "reading" if is_shown(estimate, observed, None, now) else "settle",
                            "after_s": round(now - other.started, 1) if other.started is not None else None})
        cpu_jobs.append((estimate, observed, other.cpu_shown))
        used = _finite(row.get("mem_gb")) if sampled else None
        mem_jobs.append((other.mem_gb or 0.0, used, is_shown(other.mem_gb or 0.0, used, started, now)))
    need = job.cpu_mean or job.cpu
    admit = (cpu_fit(cores, cpu_jobs, fresh, busy, (history[-1].other if history else None) or 0.0, need, CPU_FILL)
             and not (fresh and job.cpu_line_pct is not None and 100 * busy >= job.cpu_line_pct * cores))
    shadow = []
    if admit != live or not fresh:
        shadow.append({"ev": "cpu_shadow", "live": live, "d": admit, "busy": round(busy, 3), "credit": round(cpu_credit(cpu_jobs), 3),
                       "need_old": need_old, "need_new": need, "shown": sum(1 for job_facts in cpu_jobs if job_facts[2]),
                       "jobs": len(cpu_jobs), "mode": ("sampler" if sampled else "probe") if fresh else "blind"})
    total, free = _finite(sample.get("mem_gb")), _finite(sample.get("mem_free_gb"))
    if job.mem_gb and total and free is not None:
        used = max(0.0, total - free) if sampled else 0.0
        if not cpu_fit(total, mem_jobs, sampled, used, 0.0, job.mem_gb, MEM_FILL):
            shadow.append({"ev": "mem_shadow", "cpu_live": live, "d": False, "used_gb": round(used, 3),
                           "credit_gb": round(cpu_credit(mem_jobs), 3), "need_gb": job.mem_gb, "total_gb": total,
                           "mode": "sampler" if sampled else "blind"})
    return latched + [dict(row, t=now, job=job.id, host=host) for row in shadow if shadow_due(seen, (row["ev"], job.id, host), now)]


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
DELETED_KEYS = ("rules", "whole.priority_lanes", "whole.session_lanes", "whole.drain_max_s", "whole.group_max_s",
                "whole.rest_s", "_rules.keep_and_drain",
                "yield", "hold", "keep", "admission_priority", "mac_work_overflow", "requeue_no_keep_s",
                "work_home_io", "work_home_timing", "*_cost", "cpu_placement", "fit.mode", "fit.enforce",
                "lane_priority.order_by_host", "lane_priority.age_to_work_s", "room.late_hosts",
                "overflow_providers.decider", "overflow_providers.prefer",
                "overflow_providers.providers.*.cost", "overflow_providers.providers.*.limits.max_running")
# The texts of deleted rules that the release before the deletion still writes: {rule id: (the day it was deleted,
# pattern)}. The replay counts them as retired, not outside the registry; they enforce nothing. When the window has
# no row of one, the replay says so: delete the entry.
RETIRED_TEXTS = {}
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
    return validate() + placement_cap_problems(policy)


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
            except ValueError:
                continue
            if not isinstance(row, dict) or not row.get("job"):
                continue
            event = row.get("ev")
            if event not in LIFE and (not event or event != row.get("host")):
                continue
            at = row.get("t")
            if not isinstance(at, (int, float)) or (since is not None and at < since) or (until is not None and at >= until):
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
    import pwd
    base = os.environ.get("CIQ_DIR") or os.path.join(pwd.getpwuid(os.getuid()).pw_dir, ".local", "share", "ciq")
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
