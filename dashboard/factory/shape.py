"""Shape Factory queue rows, wait reasons, and host state for the dashboard."""
from __future__ import annotations

import datetime as dt
import math
import re
import shlex
import statistics as st
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from typing import Optional, TypedDict, cast

import factory_config as config
import job_identity
import site_names
from model import Json, Obj, Row, as_float, as_int, items, loads, must, num, obj, objs, raw, record, text

T = cast("Callable[[str], str]", site_names.T)
_project_name = cast("Callable[[str, Obj], str]", config.project_name)
_gate_task = cast("Callable[[object], tuple[str | None, str, int | None] | None]", job_identity.gate_task)
_queue_row_ok = cast("Callable[[object], bool]", job_identity.queue_row_ok)
Projects = Mapping[str, Obj]
Part = tuple[str, Optional[str], str]
Usual = Mapping["str | tuple[str]", Optional[tuple[float, int]]]
Rules = Mapping[str, Obj]


class _Reason(TypedDict):
    k: str
    h: list[str]
    t: str


class Why(_Reason, total=False):
    also: list[str]
    lim: str
    r: list[list[str]]


# lane -> station; the queue's own start target per lane is "due" (= waited - late in its answer)
TIERS = (("late", 4, 300), ("slow", 2, 0))

# the light gate is part of Landing. bisect and revert (revert only)
# are the return loop under the main line (red verdict -> ... -> back to Agent work).
STATIONS: list[Row] = [
    {"id": "work", "name": "Agent work", "lanes": "work"},
    {"id": "landing", "name": "Landing", "lanes": "gate, hotfix"},
    {"id": "merge", "name": "Merge"},
    {"id": "batch", "name": "Merge batch", "lanes": "batch"},
    {"id": "verdict", "name": "Verdict"},
    {"id": "release", "name": "Release", "lanes": "release"},
    {"id": "bisect", "name": "Bisect", "loop": True},
    {"id": "revert", "name": "Revert", "loop": True},
]

def line_of(project: str | None, projects: Projects | None = None) -> str:
    project = (project or "").rstrip("/")
    projects = config.PROJECTS if projects is None else projects
    for name in sorted(projects, key=len, reverse=True):
        if project.startswith(name + "-"):
            return name
    for name, rules in projects.items():
        if rules.get("checkout") and (project + "/").startswith(text(rules["checkout"]).rstrip("/") + "/"):
            return name
    for part in reversed([part for part in project.split("/") if part]):
        for name, rules in projects.items():
            repo = text(rules["github"])
            if part == name or part.lower() in (repo.rsplit("/", 1)[-1].lower(), repo.replace("/", "__").lower()):
                return name
    return "other"



def topic_line(name: object, cwd: str | None, repo: str | None = None, projects: Projects | None = None) -> str:
    projects = config.PROJECTS if projects is None else projects
    folder = (cwd or "").rstrip("/") + "/"
    for line, rules in projects.items():
        checkout = text(rules.get("checkout")).rstrip("/")
        if (checkout and cwd and folder.startswith(checkout + "/")) or (repo and repo == text(rules["github"]).replace("/", "__")):
            return line
    def words(value: object) -> str:
        return " %s " % " ".join(re.findall(r"[a-z0-9]+", str(value or "").lower()))
    said = words(name)
    for line, rules in projects.items():
        if any(words(label).strip() and words(label) in said for label in (line, _project_name(line, rules))):
            return line
    return "other"

def other_name(job: Obj, gate_label: str | None = None) -> str | None:
    if gate_label:
        return clean(gate_label)
    for value in filter(None, map(text, (job.get("repo"), job.get("project")))):
        base = re.split(r"[/\\]", value.rstrip("/\\"))[-1]
        if base and not re.fullmatch(r"task-\d+|tip-checkout.*", base):
            return clean(base)
    return None


def gate_pr(job: Obj) -> int | None:
    """Use the published PR, then the pull ref, then the PR in the gate task name."""
    if "pr" in job:
        return int(match[0]) if (match := re.fullmatch(r"[1-9][0-9]{0,9}", str(job["pr"] or ""))) else None
    ref = re.fullmatch(r"(?:refs/)?pull/([1-9][0-9]{0,9})/(?:head|merge)", str(job.get("ref") or ""))
    if ref:
        return int(ref[1])
    parsed = _gate_task(job.get("task")) or _gate_task(str(job.get("shape") or "").rsplit("|", 1)[-1])
    return parsed[2] if parsed else None


LANE_STATION = {lane: text(s["id"]) for s in STATIONS for lane in text(s.get("lanes")).split(", ") if lane}


def station_of(lane: str | None, batch: object, task: str = "", line: str = "other") -> str:
    """Map a lane to its station. A batch lane needs a batch, and a lifecycle task can be at Release."""
    station = LANE_STATION.get(lane or "", "work") if lane != "batch" or batch else "work"
    return "release" if station == "work" and line != "other" and task.startswith(line + "-lifecycle-") else station


LABELS: list[tuple[str, Callable[[re.Match[str]], str]]] = [
    (r"verify-local\.py --shard (\d+/\d+)", lambda m: f"verify shard {m.group(1)}"),
    (r"runner\.sh browser", lambda m: "browser gate"),
    (r"\.kitland-\w+/runner\.py", lambda m: "land gate"),
    (r"merge-history", lambda m: "structure proof"),
    (r"regenjob", lambda m: "regen job"),
    (r"spawnSync", lambda m: "spec group"),
    (r"--shard=(\d+/\d+)", lambda m: f"shard {m.group(1)}"),
    (r"tests/([\w-]+?)(?:-e2e)?(?:\.test)?\.mjs", lambda m: m.group(1).replace("lobby-", "") + (" e2e" if "e2e" in m.group(0) else "")),
    (r"E2E_PROOF_DIR", lambda m: "browser e2e run"),
    (r"vitest run[^\n]*?(test/[\w/.-]+)", lambda m: "vitest " + m.group(1).rstrip("/").split("/")[-1].replace(".test.ts", "")),
    (r"npm run typecheck;? (?:&& )?npm run lint", lambda m: "typecheck + lint + tests"),
    (r"npm run typecheck", lambda m: "typecheck"),
    (r"scripts/check-([\w-]+)\.mjs", lambda m: m.group(1).replace("-", " ") + " check"),
    (r"scripts/(?:[\w.-]+/)*([\w-]+)\.mjs", lambda m: m.group(1).replace("-", " ")),
    (r"unittest (\w+)", lambda m: "unit tests " + m.group(1)),
    (r"python3 \.([\w-]+)\.py", lambda m: m.group(1).replace("-", " ")),
    (r"python3 ([\w-]+)\.py", lambda m: m.group(1).replace("-", " ")),
    (r"node \.?([\w-]+)\.mjs", lambda m: m.group(1).replace("-", " ")),
    (r"bash \.([\w-]+)\.sh", lambda m: m.group(1).replace("-", " ")),
    (r"control\.sh (\w+)", lambda m: (config.RENTED_HOST or "outside runner") + " " + m.group(1)),
    (r"(?:^|/|\s)([\w-]+)\.sh\b", lambda m: m.group(1).replace("-", " ") + " script"),
    (r"git init", lambda m: "git fixture job"),
]


_JOB_LABELS = {"generic": "agent job", "compute": "compute job", "browser": "browser job"}


def label_of(cmd: str | None, project: str | None = "", klass: str | None = "") -> str:
    if project and "tip-checkout" in project:
        return "release tip smoke" if "smoke" in project else "release tip check"
    cmd = cmd or ""
    for pat, f in LABELS:
        if m := re.search(pat, cmd):
            return clean(f(m))[:28]
    return "browser e2e run" if "TMPDIR/proof" in cmd else _JOB_LABELS.get(klass or "", "job")


def command_caller(cmd: str | None) -> str:
    """Name only the executable or script; never expose inline code or command arguments."""
    try:
        words = shlex.split(cmd or "")
    except ValueError:  # queue commands can end part way through a quoted inline wrapper
        words = (cmd or "").split()
    while words and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*=\S*", words[0]):
        words.pop(0)
    if not words:
        return "caller not recorded"
    program = words[0].rsplit("/", 1)[-1]
    if re.fullmatch(r"python[\d.]*|node|bash|sh|zsh", program):
        for word in words[1:]:
            if word in ("-c", "-e", "--eval", "-m", "--"):
                break
            if not word.startswith("-") and re.search(r"\.(?:py|mjs|cjs|js|sh|zsh)$", word):
                return clean(word.rsplit("/", 1)[-1])[:48]
    return clean(program)[:48]


def caller_label(job: Obj) -> str:
    task = str(job.get("task") or "")
    part = re.fullmatch(r"author-preflight-(.+)-\d+", task)
    caller = (part.group(1).replace("-", " ") if part else
              "land dry" if "land-dry" in task else
              "host probe" if re.search(r"(?:host-match|probe)", task) else
              "tip check" if "tip" in task else
              "land gate" if re.search(r"(?:quick|gate)", task) else "")
    owner = job.get("caller_job")
    if owner and str(owner).isdigit() and not part:
        caller += (" · " if caller else "") + "job " + str(owner)
    return clean(caller or command_caller(text(job.get("cmd"))))[:120]


def job_label(job: Obj) -> str:
    task = str(job.get("task") or "")
    owner = str(job.get("caller_job") or "")
    if task.startswith("author-preflight-"):
        return T("{Web} author preflight") + (" (job " + owner + ")" if owner.isdigit() else "")
    if task.startswith("land-dry-"):
        return T("{App} land dry ") + clean(task[len("land-dry-"):]).replace("-", " ")[:28]
    label = label_of(*(text(job.get(k)) for k in ("cmd", "project", "class")))
    if label not in ("compute job", "agent job", "browser job", "job"):
        return label
    if task and not re.search(r"[/\\]", task):
        return clean(task).replace("-", " ")[:48]
    caller = command_caller(text(job.get("cmd")))
    runtime = "Python" if re.fullmatch(r"python[\d.]*", caller) else "JavaScript" if caller == "node" else caller
    line = line_of(text(job.get("repo") or job.get("project")))
    brand = {T("{web}"): T("{Web} "), T("{app}"): T("{App} "), T("{agent}"): T("{Agent} ")}.get(line, "")
    return brand + runtime + " " + str(job.get("lane") or "work") + " check"


_PATH = re.compile(r"(?:/[\w.@+-]+){2,}/?")
_IP = re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}\b")


def clean_host(value: str) -> str:
    return _IP.sub("host", value)


def clean(text: object) -> str:
    return clean_host(_PATH.sub("…", str(text)))


# Why a job waits: the queue gives one refusal per host ("host: text; host: text"). Each text maps to one
# kind. Hosts that only say "overflow host: linux1 can take the job" are a lane rule that sends the job to linux1:
# they are not the reason, the linux1 refusal is. Order = which kind names the wait when hosts differ.
WHY_KINDS: tuple[tuple[str, str, Callable[[str], bool]], ...] = (  # (kind, words shown, test on the refusal text)
    # heavy's home check on the home host decides first: the tool pins the job to macOS, or the
    # start memory line refuses it (home.jsonl "not_home"). The queue's own reasons of the Macs come after it.
    ("os", "needs macOS (set by the tool)", lambda t: "wants --os darwin" in t),
    # the home host lacks what the job needs (a tool, a requirement, a denied command path)
    ("mac", "needs a Mac", lambda t: t.startswith("tool missing") or "command matches deny" in t or " not offered" in t),
    ("homemem", "start memory line", lambda t: t.startswith("home start memory")),
    ("closed", "closed", lambda t: "closed for new starts" in t or " is closed" in t
                                   or t.startswith("home work: waiting for the")),
    ("mem", "memory guard", lambda t: "memory guard" in t or "mem free" in t or "swap" in t or "memory pressure" in t
                                      or "MemAvailable" in t),
    # a disk check that could not run is not a full disk
    ("diskcheck", "disk check failed", lambda t: "disk" in t and ("probe failed" in t or "marker" in t or "unknown" in t)),
    ("diskslow", "disk slow", lambda t: t.startswith("disk slow")),
    ("disk", "disk floor", lambda t: t.startswith("disk ") or "disk free" in t),
    ("whole", "whole-host slot", lambda t: "whole-host" in t),
    ("quiet", "needs a quiet host", lambda t: "quiet host" in t),
    ("slot", "slot limit", lambda t: "slots full" in t or "gate slot" in t),
    ("hold", "held for an older job", lambda t: t.startswith("held for") or t.startswith("kept for") or "goes first" in t),
    ("cpu", "CPU full", lambda t: "CPU" in t or "idle" in t or "peak model" in t or "load1" in t),
    ("turn", "starting", lambda t: t.startswith("turn on")),
)
WHY_ORDER = [k for k, _, _ in WHY_KINDS]
WHY_WORDS = {k: w for k, w, _ in WHY_KINDS}
HOME_HOST = config.HOME_HOST
BUSY_KINDS = {"mem", "cpu", "slot", "hold", "turn", "whole", "quiet", "diskslow"}   # a host busy now, not broken


def why_parts(why: str | None) -> list[Part]:
    """'host: text; host: text' -> [(host, kind, text)]; kind None when no rule matches."""
    out: list[Part] = []
    for p in (why or "").split("; "):
        host, _, text = p.partition(": ")
        if not text:
            continue
        # the memory guard's text names its biggest holders after "; biggest: " (ciq status); that is part of
        # the host's reason, not a host
        if host.strip() == "biggest" and out:
            h0, k0, t0 = out[-1]
            out[-1] = (h0, k0, t0 + "; " + p)
            continue
        kind = next((k for k, _, test in WHY_KINDS if test(text)), None)
        out.append((host.strip(), "overflow" if "overflow host" in text else kind, text))
    return out


def routed_hosts(routing: object) -> dict[str, Row]:
    return {host: {"roles": [raw(v) for v in items(row.get("roles"))],
                   "lane_off": [raw(v) for v in items(record(row, "jobs", "lane_off").get("*"))]}
            for host, value in record(obj(routing), "machines").items()
            if isinstance(value, dict) and (row := cast(Obj, value)).get("enabled") is not False}


DEFAULT_RULES = routed_hosts(config.SHIPPED_ROUTING)


def host_rules(routing: object) -> dict[str, Row]:
    return routed_hosts(routing) or dict(DEFAULT_RULES)


def order_display_hosts(hosts: Iterable[Obj], rules: Rules, home: str,
                        stats_ids: Mapping[str, str] | None = None, host_order: Iterable[str] | None = None) -> list[Row]:
    stats_ids = stats_ids or {}
    order = {host: i for i, host in enumerate(dict.fromkeys((*(host_order or ()), home, *rules)))}

    def host_id(row: Obj) -> str:
        key = text(row["id"])
        return stats_ids.get(key, key)

    def rank(row: Obj) -> tuple[bool, int]:
        hid = host_id(row)
        return hid == config.RENTED_HOST, order.get(hid, len(order))

    return [dict(cast(Row, row), agent_home=host_id(row) == home) for row in sorted(hosts, key=rank)]

def add_home_refusals(status: Obj | None, refusals: Mapping[str, tuple[float, str, object]] | None,
                      now: float, max_age: float = 120) -> Obj | None:
    if not refusals or not status:
        return status
    rows: list[Obj] = []
    for j in objs(status.get("waiting")):
        r = refusals.get(str(j.get("job")))
        waiting = str(j.get("why") or "")
        if r and now - r[0] <= max_age and not waiting.startswith("turn on"):
            _, host, reason = r
            why = str(reason or "")
            prefix = host + ": "
            refusal = why.startswith(("home start memory", "disk ", "tool missing")) or any(
                value in why for value in ("wants --os", "command matches deny", " not offered"))
            if refusal and not waiting.startswith(prefix) and "; " + prefix not in waiting:
                j = dict(j, why=prefix + str(reason).removeprefix(prefix) + ("; " + waiting if waiting else ""))
        rows.append(j)
    return dict(status, waiting=rows)


def home_refusals(lines: Iterable[str | bytes]) -> dict[str, tuple[float, str, object]]:
    """home.jsonl lines -> {job: (ts, host, why)} of the newest "not_home" row per job."""
    out: dict[str, tuple[float, str, object]] = {}
    for line in lines:
        try:
            r = obj(loads(line))
            if r.get("ev") == "not_home" and (job := r.get("job")) and not r.get("dry"):
                t = dt.datetime.fromisoformat(str(r.get("ts"))).timestamp()
                out[str(job)] = (t, str(r.get("host") or ""), r.get("why"))
        except (TypeError, ValueError):
            continue
    return out


def allowed_hosts(rules: Rules | None, lane: str | None, klass: str | None) -> set[str] | None:
    if not rules:
        return None
    return {h for h, r in rules.items() if lane not in items(r["lane_off"]) or not lane
            if not klass or not r["roles"] or klass in items(r["roles"])}


def _usable(host: str, allowed: Collection[str] | None, rules: Rules | None) -> bool:
    return allowed is None or host not in (rules or {}) or host in allowed


def why_detail(why: str | None, allowed: Collection[str] | None = None, rules: Rules | None = None) -> Why | None:
    if not why:
        return None
    if why.startswith("turn on"):
        hs = [h.strip() for h in why[8:].split(",")]
        return {"k": "turn", "h": [h for h in hs if _usable(h, allowed, rules)] or hs, "t": "starting"}
    if "no mini can run" in why:
        return {"k": "nofit", "h": [], "t": "no host fits"}
    parts0 = [p for p in why_parts(why) if p[1] != "overflow"]
    parts = [p for p in parts0 if _usable(p[0], allowed, rules)]
    if not parts:
        return {"k": "other", "h": [], "t": "waits for a host it may use" if parts0 else clean(why)[:40]}
    by: dict[str, list[tuple[str, str]]] = {}
    for host, kind, reason in parts:
        by.setdefault(kind or "other", []).append((host, reason))
    kinds = sorted(by, key=lambda k: WHY_ORDER.index(k) if k in WHY_ORDER else 99)
    k = next((k for k in kinds if k != "turn"), kinds[0])
    out: Why = {"k": k, "h": [h for h, _ in by[k]], "t": _reason_words(k, by[k])}
    if k in ("os", "mac"):
        out["h"] = []
    if len(kinds) > 1:
        out["also"] = [kk for kk in kinds if kk != k]
    if lim := wait_limit(parts, allowed, rules):
        out["lim"] = lim
    out["r"] = [[h, WHY_WORDS.get(kk or "") or clean(t)[:40]] for h, kk, t in parts]
    return out


def _reason_words(kind: str, rows: list[tuple[str, str]]) -> str:
    if kind == "hold":
        lanes = {m[1] for _, reason in rows if (m := re.search(r"(?:held|kept) for \S+ \((\w+)", reason))}
        if len(lanes) == 1:
            return "held for a %s job" % next(iter(lanes))
    source = cast(str, config.CLOSURE_SOURCE)
    if kind == "closed" and source in " ".join(t for _, t in rows).lower():
        return f"closed by the {source}"
    return WHY_WORDS.get(kind) or clean(rows[0][1])[:40]


def closed_words(host: str, text: str) -> str:
    """'mini2 closed for new starts: restart for macOS 27.2.1 update (...)' -> 'mini2 closed for restart'."""
    source = cast(str, config.CLOSURE_SOURCE)
    if source in text.lower():
        return f"{host} closed by the {source}"
    m = re.search(r"closed for new starts:\s*([^:(;]+)", text)
    why = (m.group(1).strip() if m else "").split(" for ")[0].strip()
    return "%s closed for %s" % (host, why) if why else "%s closed" % host


def wait_limit(parts: Sequence[Part], allowed: Collection[str] | None = None, rules: Rules | None = None) -> str | None:
    del rules
    if not parts:
        return None
    closed = next((p for p in parts if p[0] != HOME_HOST and p[1] == "closed"), None)
    home = next((p for p in parts if p[0] == HOME_HOST and p[1] not in ("turn", "os", "mac", None)), None)
    kinds = {p[1] for p in parts}
    closure = closed_words(closed[0], closed[2]) if closed else ""
    for kind in ("os", "mac"):
        if kind in kinds:
            return WHY_WORDS[kind] + (" · " + closure if closure else "")
    if home:
        return cast("Mapping[str, str]", config.HOST_NAMES).get(HOME_HOST, HOME_HOST) + ": " + (WHY_WORDS.get(home[1] or "") or clean(home[2])[:40])
    if closed and allowed is not None and HOME_HOST not in allowed:
        return "Macs only: " + closure
    if kinds <= BUSY_KINDS | {"closed"}:
        return "all hosts busy"
    if kinds <= BUSY_KINDS | {"closed", "disk"} and kinds & BUSY_KINDS:
        return "all hosts busy or low on disk"
    return None

def why_short(why: str | None, allowed: Collection[str] | None = None, rules: Rules | None = None) -> str | None:
    return _short_reason(why_detail(why, allowed, rules))


def _short_reason(d: Why | None) -> str | None:
    if not d:
        return None
    if d["k"] == "turn":
        return "next in line"
    if d["k"] == "closed":
        return ", ".join(d["h"]) + " " + d["t"]
    return d["t"] + (" on " + ", ".join(d["h"]) if d["h"] else "")


OUTSIDE_PCT = 90   # a host at or over this CPU with 0 queue jobs is busy outside the queue


def cpu_pct(cpu_busy: object, cores: object) -> int | None:
    busy, count = _finite_number(cpu_busy), _finite_number(cores)
    return round(100 * min(1.0, max(0.0, busy / count))) if busy is not None and count and count > 0 else None


def _finite_number(value: object) -> float | None:
    number = cast(float, value) if type(value) in (int, float) else None
    return number if number is not None and math.isfinite(number) else None


# the Machines view and the Factory view read one host state. The Machines view used
# only its own stats agent (a push within 6 s), so mini1 showed "offline" while the queue ran jobs on it.
STATE_FRESH_S = 120


def measured_cpu(sample: Obj, queue_age: float | None) -> int | None:
    age = num(sample.get("age"))
    if sample.get("fresh") and age is not None and queue_age is not None and queue_age <= 30 and queue_age + age <= STATE_FRESH_S:
        row = record(sample, "sample")
        return cpu_pct(row.get("cpu_now"), row.get("cores"))
    return None

def host_state(hid: str, q: Obj | None, push: Obj | None, job_seen_at: float | None, now: float) -> Row:
    del job_seen_at
    queue = q or {}
    q_age = max(0.0, now - as_float(queue.get("at") or now)) if queue else None
    row, sample = record(queue, "hosts", hid), record(queue, "samples", hid)
    age, sample_age = row.get("age"), sample.get("age")
    ages = [as_float(v) + q_age for v in (age, sample_age if sample.get("fresh") else None)
            if v is not None and q_age is not None]
    probe_age = min(ages, default=None)
    ciq_fresh = probe_age is not None and probe_age <= STATE_FRESH_S
    agent = push or {}
    agent_on, push_t = bool(agent.get("online")), agent.get("t")
    lost = [c.get("cap") for c in objs(record(queue, "capability_loss").get(hid)) if c.get("state") == "failing"]
    warn: list[Json] = []
    if lost:
        warn.append("probe regressed: " + ", ".join(map(str, lost[:4])) + (" +%d" % (len(lost) - 4) if len(lost) > 4 else ""))
    elif sample and not sample.get("fresh") and (ciq_fresh or agent_on):
        warn.append("probe failing: no queue sample for %s" %
                    (dur_s(as_float(sample_age) + (q_age or 0)) if sample_age is not None else "a while"))
    online = ciq_fresh or agent_on
    silent = "stats agent silent" + (" for " + dur_s(now - as_float(push_t)) if push_t else "") if agent and not agent_on else ""
    if ciq_fresh:
        running = any(r.get("host") == hid for r in objs(queue.get("running"))) or as_int(row.get("running") or 0)
        why = "jobs run on it" if running else "the queue's probe answered %s ago" % dur_s(probe_age)
    else:
        why = "its stats agent reports" if agent_on else "no queue probe or job in the last 2 min"
    if silent and online:
        warn.append(silent + "; CPU and memory from the queue")
    elif silent:
        why += "; " + silent
    out: Row = {"online": online, "warn": warn, "why": why, "probe_age_s": None if probe_age is None else round(probe_age),
                "agent": agent_on, "push_t": raw(push_t), "cpu_pct": measured_cpu(sample, q_age)}
    if row.get("cores"):
        free = num(row.get("mem_free_pct"))
        out["mem_pct"] = None if free is None else 100 - free
    return out

def dur_s(s: object) -> str:
    s = max(0, as_int(s or 0))
    if s < 60:
        return "%d s" % s
    return "%d m" % (s // 60) if s < 3600 else "%d h %d m" % (s // 3600, s % 3600 // 60)


def machine_state(host: Obj, hid: str, q: Obj | None, rules: Rules, caps: object, seen: Mapping[str, float], now: float) -> Row:
    routed = hid in rules
    state = host_state(hid, q if routed else None, push_of(host), seen.get(hid), now)
    rows: Obj = record(obj(caps), hid) if routed else {}
    state["unavailable"] = raw(sorted(name for name, value in rows.items()
                                      if (row := obj(value)).get("ok") is False and not row.get("last_ok")))
    if not routed:
        state["cpu_pct"] = raw(record(host, "now").get("cpu"))
    return state


def machines_merge(api: Obj | None, states: Mapping[str, Obj], ids: Mapping[str, str]) -> Row:
    """Apply Factory's measured CPU and use queue memory when the stats agent is silent."""
    out = dict(cast(Row, api or {}))
    hosts: list[Json] = []
    for host in objs(out.get("hosts")):
        hid = ids.get(text(host.get("id")))
        state = states.get(hid) if hid is not None else None
        if state is None:
            hosts.append(raw(host))
            continue
        row = dict(cast(Row, host), factory_host=hid, online=raw(state["online"]),
                   cif=raw({**{key: state[key] for key in ("warn", "why", "agent")}, "unavailable": state.get("unavailable", [])}))
        numbers = record(host, "now")
        if numbers.get("host"):
            now = dict(cast(Row, numbers), cpu=raw(state["cpu_pct"]))
            total, memory = num(now.get("ram_total")), num(state.get("mem_pct"))
            if state["online"] and not state["agent"] and total and memory is not None:
                now.update(ram_used=total * memory / 100, cif_numbers="queue")
            row["now"] = now
        hosts.append(row)
    out["hosts"] = hosts
    return out

BOX_NUMBERS, BOX_FRESH_S, BOX_START_S = ("cpu_pct", "mem_pct", "mem_used_gb", "mem_limit_gb", "cpus"), 90, 300


def box_record(record: Obj) -> Row:
    live, machine = record.get("live"), record.get(f"{config.RENTED_HOST}_machine")
    reading = obj(live)
    return {**({"machine": machine} if isinstance(machine, str) else {}),
            **{k: v for k in ("t", *BOX_NUMBERS) if (v := num(reading.get(k))) is not None and not isinstance(v, bool) and 0 <= v < 1e12}}


def overflow_row(obj: Obj, now: float) -> Row:
    row = next((h for h in objs(obj["hosts"]) if h["id"] == config.RENTED_HOST), None)
    if row is None:
        return {"name": "Cloud overflow", "state": "unconfigured", "jobs": 0, "why": None, "boxes": []}
    jobs = (j for j in objs(obj["jobs"]) if j["state"] == "running" and j.get("host") == row["id"])
    boxes: list[Json] = [_overflow_box(j, now) for j in sorted(jobs, key=lambda j: text(j["k"]))]
    closed = row.get("closed")
    return {"name": raw(row.get("name", row["id"])), "state": "paused" if closed else "active" if boxes else "standby",
            "jobs": len(boxes), "why": raw(closed and record(row, "closed")["why"]), "boxes": boxes}


def _overflow_box(job: Obj, now: float) -> Row:
    box = record(job, "box")
    fresh = now - as_float(box.get("t", 0)) < BOX_FRESH_S
    return {"id": raw(job["k"]), "label": raw(job["label"]), "ran_s": raw(job["ran_s"]), "machine": raw(box.get("machine")),
            "state": "active" if "t" in box or as_float(job["ran_s"]) > BOX_START_S else "starting",
            **{k: raw(box.get(k)) if fresh else None for k in BOX_NUMBERS}}

def push_of(machines_host: Obj | None) -> Row:
    """A Machines page /api host -> {"online", "t"}: t is its newest connectivity sample (sent every 5 s)."""
    host = machines_host or {}
    conn = items(record(host, "now").get("conn"))
    return {"online": bool(host.get("online")), "t": raw(items(conn[-1])[0]) if conn else None}

def closed_rows(queue_closed: Obj | None, ciq_closed: Obj | None) -> dict[str, Row]:
    """The queue's closed rows, with CIQ's closed.json filling a missing host or a missing reason."""
    out = {key: dict(cast(Row, value)) for key, value in (queue_closed or {}).items() if isinstance(value, dict)}
    for key, value in (ciq_closed or {}).items():
        if not isinstance(value, dict):
            continue
        other = cast(Row, value)
        row = out.setdefault(key, other.copy())
        if other.get("reason") and not str(row.get("reason") or "").strip():
            row["reason"] = other["reason"]
    return out

def host_flags(hid: str, jobs: int, pct: float | None, closed: Obj | None, now: float) -> Row:
    out: Row = {"outside": bool(pct is not None and pct >= OUTSIDE_PCT and jobs == 0), "closed": None}
    row = record(closed or {}, hid)
    until = row.get("until")
    if as_float(until or 0) > now:
        why, source = str(row.get("reason") or ""), cast(str, config.CLOSURE_SOURCE)
        out["closed"] = {"by": source if source in why.lower() else "close", "why": clean(why)[:200], "until": raw(until)}
    return out


CMD_PATH_PART = r"""[^\s/'\";&|<>()]+"""
CMD_PATH_START = r"(?<![\w./:$])/"
CMD_ABS_EXE = re.compile(rf"""^((?:env\s+)?(?:[a-zA-Z_]\w*=\S+\s+)*)(['\"]?)/(?:{CMD_PATH_PART}/)*({CMD_PATH_PART})\2(?=\s|$)""")
CMD_WORKTREE = re.compile(rf"{CMD_PATH_START}(?:{CMD_PATH_PART}/)*(?:cow-)?worktrees/task-\d+(/|(?![\w.-]))")
CMD_TEMP_PATH = re.compile(
    rf"(?:\$\{{TMPDIR\}}|\$TMPDIR|{CMD_PATH_START}(?:private/)?(?:var/folders/[^/\s]+/[^/\s]+/T|var/tmp|tmp|dev/shm))"
    + rf"/({CMD_PATH_PART})(/?)"
)
CMD_TEMP_NAME = re.compile(r"(?<![\w.-])(?:tmp\.[a-zA-Z0-9]{6,}|tmp[a-z0-9_]{8})(?![\w.-])")
CMD_SHARD = re.compile(r"""(?<![^\s'\"])(['\"]?)--shard(?:\s+|=)\d+/\d+\1(?=$|[\s'\";&|])""")
CMD_HASH = re.compile(r"(?<![\w])(?=[0-9a-f]*[a-f])[0-9a-f]{7,64}(?![\w])", re.I)
CIQ_CMD_LIMIT = 120  # CIQ status clips the command at this length.
USUAL_MIN = 5
_LIMIT_UNIT_S = {"": 1.0, "s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}
_SSH_CMD = re.compile(r"^(?:(?:env\s+)?(?:[A-Za-z_]\w*=\S+\s+)*)*(?:/[^\s/]+/)*ssh\b")
_OUTER_TIMEOUT = re.compile(
    r"^(?:(?:env\s+)?(?:[A-Za-z_]\w*=\S+\s+)*|(?:nice(?:\s+-n\s*\d+|\s+-\d+)?\s+))*"
    r"(?:(?:/[^\s/]+)*/)?g?timeout\s+(?:(?:-[a-zA-Z]\s+\S+|--[a-z-]+(?:=\S+)?|-[a-zA-Z]+)\s+)*"
    r"(\d+(?:\.\d+)?)([smhd]?)(?=\s|$)"
)
_INNER_TIMEOUT = re.compile(
    r"(?:^|[;&|\n(]\s*)(?:(?:env\s+)?(?:[A-Za-z_]\w*=\S+\s+)*|(?:nice(?:\s+-n\s*\d+|\s+-\d+)?\s+))*"
    r"(?:(?:/[^\s/]+)*/)?(?:g?timeout|\$T|\$\{T\})\s+"
    r"(?:(?:-[a-zA-Z]\s+\S+|--[a-z-]+(?:=\S+)?|-[a-zA-Z]+)\s+)*"
    r"(\d+(?:\.\d+)?)([smhd]?)(?=\s|$)"
)
_T_IS_TIMEOUT = re.compile(r"\bT=(?:g?timeout)\b")
_INNER_LIMIT_MIN_S = 60


def _parse_limit_s(amount: str, unit: str) -> int | None:
    seconds = float(amount) * _LIMIT_UNIT_S.get(unit, 1.0)
    return round(seconds) if math.isfinite(seconds) and seconds >= 1 else None


def cmd_limit(cmd: str | None) -> int | None:
    """Explicit timeout limit in seconds declared by cmd itself (outer timeout or shell-body timeout >= 60 s)."""
    command = (cmd or "").strip()
    if not command or _SSH_CMD.match(command):
        return None
    if outer := _OUTER_TIMEOUT.match(command):
        return _parse_limit_s(outer.group(1), outer.group(2))
    has_t = bool(_T_IS_TIMEOUT.search(command))
    limits: list[int] = []
    for match in _INNER_TIMEOUT.finditer(command):
        head = match.group(0)
        if ("$T" in head or "${T}" in head) and not has_t:
            continue
        if (seconds := _parse_limit_s(match.group(1), match.group(2))) is not None and seconds >= _INNER_LIMIT_MIN_S:
            limits.append(seconds)
    return max(limits) if limits else None


def cmd_key(cmd: str | None) -> str:
    text = (cmd or "").strip()
    text = CMD_ABS_EXE.sub(r"\1\3", text)
    text = CMD_WORKTREE.sub(lambda m: "" if m[1] else "<worktree>", text)
    text = CMD_TEMP_PATH.sub(lambda m: "" if m[2] else m[1] if "." in m[1] else "<tmp>", text)
    text = re.sub(r"(?<![\w./])\./(?=\w)", "", text)
    text = CMD_TEMP_NAME.sub("<tmp>", text)
    text = CMD_SHARD.sub("--shard=<shard>", text)
    text = CMD_HASH.sub("<hash>", text)
    return re.sub(r"\s+", " ", text)


def usual_from_log(records: Iterable[Obj]) -> dict[str | tuple[str], tuple[float, int] | None]:
    """Index passing Heavy runs by full command and by the prefix reported by CIQ."""
    runs: dict[str, list[float]] = {}
    prefixes: dict[str, set[str]] = {}
    for r in records:
        cmd, duration = text(r.get("cmd")), r.get("duration_s")
        if duration and r.get("exit") == 0 and cmd:
            key = cmd_key(cmd)
            runs.setdefault(key, []).append(as_float(duration))
            if len(cmd) >= CIQ_CMD_LIMIT:
                prefixes.setdefault(cmd_key(cmd[:CIQ_CMD_LIMIT]), set()).add(key)
    usual: dict[str | tuple[str], tuple[float, int] | None] = {
        k: (st.median(v), len(v)) for k, v in runs.items() if len(v) >= USUAL_MIN
    }
    for prefix, keys in prefixes.items():
        usual[(prefix,)] = usual.get(next(iter(keys))) if len(keys) == 1 else None
    return usual


# "copying" is the real copy-in of a running job: from its placement (the caller's running record,
# placed_at) to the start of its command on the host (the host report, heavy's probe-<host>-*.json, phase "run", start).
# Copy-in can finish within one page refresh (5 s), so the icon stays at least COPY_MIN_S after placement.
# When a report after placement omits the command, hold the icon for COPY_HOLD_S from the report time.
# started_at keeps the start time from an earlier report if a later report misses the running job.
COPY_MIN_S = 6
COPY_HOLD_S = 8


def copy_until(placed_at: object, row: Obj | None, probe_t: object, now: float, started_at: object = None) -> float | None:
    if not isinstance(placed_at, (int, float)) or placed_at <= 0:
        return None
    start = num(row.get("start")) if row and (row.get("phase") or "run") == "run" else None
    if start is None:
        start = num(started_at)
    if start is not None:
        end = float(start)
    else:
        end = probe_t + COPY_HOLD_S if isinstance(probe_t, (int, float)) and probe_t >= placed_at else placed_at
    end = max(end, placed_at + COPY_MIN_S)
    return round(end, 1) if end > now else None


def tier(elapsed: float, base: float) -> str | None:
    """Name of the first TIERS row (name, factor, floor in seconds; most severe first) that elapsed is past, or None."""
    return next((name for name, factor, floor in TIERS if elapsed > factor * base and elapsed >= floor), None)


def wait_tier(job: Obj) -> str | None:
    """Tier of a waiting job: its open wait (excluding time with all eligible hosts closed) against the lane's start target."""
    due = job.get("due_s")
    return None if job.get("wait_paused") or due is None else tier(must(job.get("active_wait_s", job["waited_s"])), must(due))


def host_id(h: object) -> str | None:
    name = str(h) if h else None
    rented = config.RENTED_HOST
    return rented if rented and name and (name == rented or name.startswith(rented + "-")) else name


NEEDS: tuple[tuple[str, dict[str, str], dict[str, str | None], tuple[str, ...]], ...] = (
    ("mac", {"os": "darwin"}, {"routed_reason": "darwin", "why": "wants --os darwin"}, ()),
    ("docker", {"resource_kind": "docker/services"}, {"routed_reason": "--services"}, ("services", "needs_docker")),
    ("browser", {"class": "browser", "kind": "browser", "resource_kind": "browser"}, {}, ("browser",)),
    ("heavy", {"kind": "heavy"}, {}, ()),
    ("spill", {}, {"placement_reason": "outside runner", **({"host": config.RENTED_HOST} if config.RENTED_HOST else {})}, ()),
    ("inplace", {}, {}, ("ip", "in_place", "private_path")),
)


def needs_of(*rows: Obj, have: Collection[str] = ()) -> list[str]:
    """Why a job runs where it runs: the NEEDS ids in have or shown by any row, in NEEDS order. A missing field shows none."""
    return [need for need, equal, within, flags in NEEDS if need in have or any(
        any(r.get(k) == v for k, v in equal.items()) or any(v is not None and v in str(r.get(k)) for k, v in within.items())
        or any(r.get(k) for k in flags) for r in rows)]


def queue_rows(status: Obj, state: str) -> list[Obj]:
    return [obj(j) for j in items(status.get(state)) if _queue_row_ok(j)]


def jobs_from_status(status: Obj, cmd_usual: Usual | None = None,
                     step_usual: Mapping[tuple[str, str], tuple[float | None, str]] | None = None,
                     rules: Rules | None = None, projects: Projects | None = None,
                     task_line: Callable[[object], str] | None = None, routed: Obj | None = None) -> list[Row]:
    project_rules = config.PROJECTS if projects is None else projects
    waiting = queue_rows(status, "waiting")
    totals = Counter(j.get("lane") for j in waiting)
    positions: Counter[object] = Counter()
    out: list[Row] = []
    for state, rows in (("running", queue_rows(status, "running")), ("waiting", waiting)):
        for row in rows:
            job = _queue_job(row, state, project_rules, task_line, routed or {})
            if state == "running":
                _running_job(job, row, cmd_usual or {}, step_usual or {})
            else:
                lane = row.get("lane")
                positions[lane] += 1
                _waiting_job(job, row, positions[lane], totals[lane], rules)
            out.append(job)
    return out


def _job_line(row: Obj, task: str, batch: Obj, projects: Projects, task_line: Callable[[object], str] | None) -> str:
    project = text(row.get("project"))
    tagged = T("{app}") if task.startswith("land-dry-") else text(row.get("repo")) or project
    names = (tagged, project, text(row.get("task")), str(row.get("shape") or "").split("|")[0])
    line = next((k for name in names if (k := line_of(name, projects)) != "other"), "other")
    if (batch_line := text(batch.get("project"))) in projects:
        return batch_line
    caller = row.get("caller_job")
    return task_line(caller) if line == "other" and task_line and caller else line


def _queue_job(row: Obj, state: str, projects: Projects, task_line: Callable[[object], str] | None, routed: Obj) -> Row:
    task, lane = str(row.get("task") or ""), text(row.get("lane"))
    batch: Obj = record(row, "merge_batch") if lane == "batch" else {}
    if not all(text(batch.get(k)) for k in ("project", "id")):
        batch = {}
    line = _job_line(row, task, batch, projects, task_line)
    gate_labels = cast("Mapping[str, str]", config.GATE_JOB_LABELS)
    gate_label = gate_labels.get(text(row.get("project"))) if task.startswith("cr-pr-gate-") else None
    gate_suite = raw(row.get("factory_gate"))
    station = "landing" if gate_label or gate_suite else station_of(lane, batch, task, line)
    if station == "landing" and line == T("{agent}") and not gate_suite and not re.search(r"verify-local\.py", text(row.get("cmd"))):
        station = "work"
    key = str(row.get("job", ""))
    job: Row = {"id": key[-4:], "k": key, "line": line, "station": station, "lane": raw(row.get("lane")),
                "class": raw(row.get("class")), "state": state, "label": gate_label or job_label(row), "caller": caller_label(row),
                "cpu": round(num(row.get("cpu")) or 0, 1),
                "waited_s": as_int(row.get("waited") or 0)}
    if needs := needs_of(row, {"routed_reason": routed.get(key)}):
        job["needs"] = raw(needs)
    if batch:
        job["merge_batch"] = {k: raw(batch[k]) for k in ("project", "id")}
    if gate_suite:
        project_name = clean(_project_name(line, projects[line]) if line in projects else line)
        job.update(caller=f"{project_name} · {gate_suite} gate", gate_suite=gate_suite)
    if line == "other" and (name := other_name(row, gate_label)):
        job["other_name"] = name
    if station == "landing" and (line != "other" or gate_suite) and (pr := gate_pr(row)):
        job.update(pr=pr, label=f"PR #{pr} · {job['label']}")
    elif gate_suite and (head := raw(row.get("gate_head"))):
        job.update(gate_head=head, label=f"{head} head · {job['label']}")
    return job


def _running_job(job: Row, row: Obj, cmd_usual: Usual,
                 step_usual: Mapping[tuple[str, str], tuple[float | None, str]]) -> None:
    job.update(host=host_id(row.get("host")), ran_s=as_int(row.get("ran") or 0))
    if row.get("paused") or row.get("paused_s"):
        job.update(paused=raw(row["paused"]), paused_s=raw(row["paused_s"]))
    cmd = text(row.get("cmd"))
    key = cmd_key(cmd)
    usual = cmd_usual.get((key,), cmd_usual.get(key)) if len(cmd) == CIQ_CMD_LIMIT else cmd_usual.get(key)
    if usual and usual[1] >= USUAL_MIN:
        seconds, count = usual
        job.update(usual_s=int(seconds), usual_src=f"same command: median of {count} passing runs (heavy log)")
    else:
        step = step_usual.get((text(job["line"]), text(job["station"])))
        job["usual_s"], job["usual_src"] = (int(step[0]), step[1]) if step and step[0] else (None, None)
    explicit = num(row.get("limit_s")) or num(row.get("max_run_s"))
    limit = int(explicit) if explicit is not None and explicit >= 1 else cmd_limit(cmd)
    if limit is not None:
        job["limit_s"] = limit


def _waiting_job(job: Row, row: Obj, position: int, total: int, rules: Rules | None) -> None:
    late, waited = num(row.get("late")), num(row.get("waited"))
    job.update(qpos=position, qn=total, due_s=int(waited - late) if late is not None and waited is not None else None)
    why = text(row.get("why"))
    if "merge_batch" in job and why.startswith(("waits for the merge batch turn:", "merge batch rotation:")):
        job.update(why="waiting for turn", why_k="batch_rotation")
    else:
        allowed = allowed_hosts(rules, text(job["lane"]), text(job["class"]))
        detail = why_detail(why, allowed, rules)
        job["why"] = _short_reason(detail)
        if detail:
            job.update(why_k=detail["k"], why_h=raw(detail["h"]))
            if limit := detail.get("lim"):
                job["why_lim"] = limit
            if display := detail.get("r"):
                job["why_r"] = raw(display)
    if (active := row.get("active_wait_s")) is not None:
        job.update(active_wait_s=as_int(active), wait_paused=bool(row.get("wait_paused")))
    mark = wait_tier(job)
    job.update(late=mark == "late", slow=mark == "slow")


def land_split(active: Iterable[Obj], queued: Iterable[Obj], now: float, run_start: float | None = None,
               first_req: Mapping[object, float] | None = None, gate_pr: object = None) -> Row:
    active_rows: list[Json] = []
    waiting: list[Row] = []
    held: list[Row] = []
    first = first_req or {}
    active = tuple(active)
    for r in active:
        if not r.get("held"):
            pr, asked = r["pr"], must(r.get("asked") or now)
            active_rows.append({"pr": raw(pr), "ran_s": int(now - (run_start or asked)),
                                "asked_s": int(now - first.get(pr, asked)), "gate": pr == gate_pr, "group": raw(r.get("group"))})
    for r in (*queued, *(r for r in active if r.get("held"))):
        row: Row = {"pr": raw(r["pr"]), "waited_s": int(now - must(r.get("asked") or now)), "group": raw(r.get("group"))}
        if r.get("held"):
            held.append(dict(row, behind=raw(r.get("behind"))))
        else:
            waiting.append(row)
    for rows in (waiting, held):
        rows.sort(key=lambda row: -as_int(row["waited_s"]))
    return {"active": active_rows, "queued": raw(waiting), "held": raw(held),
            "counts": {"in_gate": len(active_rows), "waiting": len(waiting), "held": len(held)}}

FLOW_WINDOW_S = 600      # belts move with the work that left a station in the last 10 min


class Flow:
    def __init__(self, window: float = FLOW_WINDOW_S) -> None:
        self.window: float = window
        self.prev: dict[object, tuple[object, str]] | None = None
        self.prev_prs: set[object] | None = None
        self.events: list[tuple[float, str, str]] = []
        self.since: float | None = None

    def update(self, now: float, jobs: Iterable[Obj], landing_prs: Iterable[object] | None = None) -> None:
        cur = {j["k"]: (j["state"], text(j["station"])) for j in jobs if j.get("k")}
        prs = set(landing_prs) if landing_prs is not None else None
        previous = self.prev
        if previous is None:
            self.since = now
        else:
            self.events.extend((now, station, "done") for k, (state, station) in previous.items()
                               if (k not in cur and state == "running")
                               or (state == "waiting" and k in cur and cur[k][1] != station))
            self.events.extend((now, cur[k][1], "arrived") for k in cur if k not in previous)
            if self.prev_prs is not None and prs is not None:
                self.events.extend([(now, "landing", "done")] * len(self.prev_prs - prs))
                self.events.extend([(now, "landing", "arrived")] * len(prs - self.prev_prs))
        self.prev, self.prev_prs = cur, prs
        cut = now - self.window
        self.events = [e for e in self.events if e[0] > cut]

    def counts(self, now: float) -> dict[str, dict[str, int]]:
        out: dict[str, dict[str, int]] = {}
        for t, station, kind in self.events:
            if t > now - self.window:
                out.setdefault(station, {"done": 0, "arrived": 0})[kind] += 1
        return out

    def window_s(self, now: float) -> int:
        return int(min(self.window, now - self.since)) if self.since else 0


def shift_times(o: Json, d: float) -> Json:
    if isinstance(o, dict):
        return {k: (v + d if k in ("red_at", "started_at", "finished_at", "merged_at", "at", "landed_at", "end", "since", "step_at", "t0", "last_red",
                                         "closed_at", "green_at")
                    and isinstance(v, (int, float))
                    else shift_times(v, d)) for k, v in o.items()}
    if isinstance(o, list):
        return [shift_times(v, d) for v in o]
    return o
