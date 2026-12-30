"""Where an agent's command runs, decided once. Python 3.9, standard library only.

The shim gives each command a ShimPlacement: Native runs the real tool as typed, Routed sends it to heavy. heavy
gives each agent call a Placement when its lane is final: Untouched (landing work, heavy routes it as before),
Routed (agent work that needs a routed job), Refused (a routed job of a kind routing.json agent_work remote_for leaves
out) or InPlace (the external runner starts it on this host). Call is what heavy knows about one call; decide() reads only
the Call, so a replay can ask the same question of old records. The land-dry policy
sorts a task into builder, land_dry or plain work. Offload keeps portable agent work here first: it routes a call only
when agent-run.slice has no room for its usual cores, or when the home host is measured busy or under pressure. The
variants are named tuples: the shim imports this module on every heavy-form command, and dataclasses would add its
inspect import to that start."""
from __future__ import annotations

import os
from collections.abc import Iterable, Iterator, Mapping, Sequence
from enum import Enum
from typing import TYPE_CHECKING, Literal, NamedTuple, Union, cast

import fleet
from typed import assert_never

if TYPE_CHECKING:
    from agent_suite import Suite

OFF_NAME = "agent-in-place-off"
ALL = "all"
CI_LANES = frozenset(("gate", "batch", "release", "hotfix", "revert"))
REMOTE_FOR = frozenset(("os", "host", "capability", "copy"))
LANDING_KINDS = frozenset(("gate", "preland", "hotfix", "release"))
LANDING_PRIORITY = frozenset(("preland", "main-tip", "release"))
JOB_ENV = ("HEAVY_JOB", "HEAVY_NESTED_PARENT")
FLAG_ENV = (("COMPUTE_LOCAL", "1"), ("GITHUB_ACTIONS", "true"))
BUILDER_TASK_PREFIXES = ("author-preflight-", "builder-preflight-", "builder-check-")
ELSEWHERE = {
    "--strict-host": ("host", "--strict-host asks for one host"),
    "--grant": ("host", "--grant redeems a placement on another host"),
    "--remote-ref": ("copy", "--remote-ref asks for a clean copy of a commit"),
    "--input": ("copy", "--input belongs to a --remote-ref copy"),
    "--proof": ("copy", "--proof asks for a proof run in a managed copy"),
    "--proof-fresh": ("copy", "--proof-fresh asks for a proof run in a managed copy"),
    "--proof-max-age": ("copy", "--proof-max-age asks for a proof run in a managed copy"),
    "--services": ("copy", "--services asks for service containers on a Docker host"),
}
WORKER_FLAGS = ("--jobs", "--workers", "-j")
DEFAULT_CORES = 1.0
Dry = Literal["builder", "land_dry", "plain"]
Full = Literal["cpu", "mem", "inel"]


class Native(NamedTuple):
    reason: str
    kind: Literal["native"] = "native"


class Routed(NamedTuple):
    """argv: the command for heavy; empty until the shim fills in the command as typed. full: why the home host did
    not take it, as the queue's refusal class: cpu or mem when it had no room of that kind, inel for another cause.
    returns: the home host takes it back when no other host is free within the bounded wait."""
    reason: str
    browser: bool = False
    pull: bool = False
    argv: tuple[str, ...] = ()
    full: Full = "inel"
    returns: bool = False
    kind: Literal["routed"] = "routed"


class Untouched(NamedTuple):
    reason: str
    kind: Literal["untouched"] = "untouched"


class Refused(NamedTuple):
    reason: str
    kind: Literal["refused"] = "refused"


class InPlace(NamedTuple):
    reason: str
    kind: Literal["in-place"] = "in-place"


ShimPlacement = Union[Native, Routed]
Placement = Union[Untouched, Routed, Refused, InPlace]


class CapabilityCheck(Enum):
    PRESENT = "present"
    ABSENT = "absent"
    FAILED = "failed"


class Pressure(NamedTuple):
    """The home host's live load, or the limits of it. load1: the 1-minute load average. mem_available_gib: GiB
    of MemAvailable. throttled: the share of agent-run.slice's CPU periods throttled in a short window (0 to 1)."""
    load1: float
    mem_available_gib: float
    throttled: float


class Offload(NamedTuple):
    """Portable agent work runs here first. Route a whole test suite unless it usually ends within suite_min_duration_s;
    it comes back after mac_wait_s without a free host, once the slice has suite_memory_gib free. Route other work when agent-run.slice's slice_cores have no
    room for its usual cores; or when it usually runs spill_min_duration_s while the home host is spill_cpu_ratio busy; or when it has no
    timing history while the home host is past the pressure limits, if it names no host path and no OS. Work that
    usually runs under spill_min_duration_s stays unless the slice is full."""
    spill_cpu_ratio: float
    spill_min_duration_s: float
    slice_cores: float
    pressure: Pressure | None = None
    suite_min_duration_s: float = 60
    mac_wait_s: float = 1200
    suite_memory_gib: float = 8.5


class Room(NamedTuple):
    """claimed: the cores that live in-place runs hold in agent-run.slice. need: the cores of this call."""
    claimed: float
    need: float


class Usual(NamedTuple):
    duration_s: float
    cpu_mean: float


class Call(NamedTuple):
    """What heavy knows about one call when its lane is final. marker: a job, CI or land-tool environment marker.
    landing_task: land-dry, builder or author preflight, the PR gate. land_tool: an ancestor is a land or batch tool.
    probe: a capability probe run. options: heavy's own words before the command. env: the caller's COMPUTE_*
    variables. os: the platform the job needs; os_asked: the caller named it. missing_tools: routing.json
    tool_requirements the command names and PATH lacks here. off: the names in OFF_NAME. private_path: a path the
    command names that exists only on this host, for this user. git: the command runs in a Git work tree. usual: its
    usual cost in place here, None when unknown. workers: the most workers it asks for. cpu_busy: the home host's
    busy share of its cores. offload: None keeps all agent work here. pressure: the home host's live load, None when
    not measured. host_bound: why the command may need this host's files though private_path is None; only the
    pressure row reads it. room: agent-run.slice's room, None when the call takes none."""
    lane: str
    home: bool
    marker: str | None = None
    priority: str = ""
    kind: str | None = None
    task: str = ""
    landing_task: bool = False
    land_tool: bool = False
    kit: bool = False
    probe: bool = False
    options: tuple[str, ...] = ()
    ignored_placement: frozenset[str] = frozenset()
    env: Mapping[str, str] = {}
    os: str | None = None
    os_asked: bool = False
    host_os: str = "linux"
    needs: frozenset[str] = frozenset()
    missing_tools: tuple[str, ...] = ()
    host_roles: frozenset[str] = frozenset()
    capability_checks: Mapping[str, CapabilityCheck] = {}
    home_name: str = ""
    project: str | None = None
    off: frozenset[str] = frozenset()
    private_path: str | None = None
    ci_lanes: frozenset[str] = CI_LANES
    remote_for: frozenset[str] = REMOTE_FOR
    git: bool = False
    usual: Usual | None = None
    workers: int = 0
    cpu_busy: float = 0.0
    offload: Offload | None = None
    pressure: Pressure | None = None
    host_bound: str | None = None
    room: Room | None = None
    suite: Suite | None = None
    stays: str = "agent work"
    slice_paused: str | None = None
    slice_name: str = "agent-run.slice"


def need_cores(usual: Usual | None, workers: int, cap: float) -> float:
    """The cores a call claims in agent-run.slice, at most cap: its usual cores, else the workers it asks for and at
    least DEFAULT_CORES. The mean in-place run uses 1.07 cores (p50 0.94) over 8,680 heavy in-place runs, and claims
    are summed against the slice, so the default is that mean and not a high percentile."""
    return min(cap, usual.cpu_mean if usual else max(workers, DEFAULT_CORES))


def asked_workers(words: Sequence[str]) -> int:
    """The largest count of --jobs N, --workers N or -j N (also =N and -jN) in words; 0 without one."""
    asked = [0]
    for word, after in zip(words, [*words[1:], ""]):
        flag = next((flag for flag in WORKER_FLAGS if word.startswith(flag)), None)
        if flag:
            value = word[len(flag):].lstrip("=") or after
            asked.append(int(value) if value.isascii() and value.isdigit() else 0)
    return max(asked)


def git_root(cwd: str) -> str | None:
    folder = os.path.realpath(cwd)
    while not os.path.exists(os.path.join(folder, ".git")):
        if os.path.dirname(folder) == folder:
            return None
        folder = os.path.dirname(folder)
    return folder


def marker(env: Mapping[str, str], native_env: Iterable[str], jobs: Iterable[str] = JOB_ENV,
           flags: Iterable[tuple[str, str]] = FLAG_ENV, own: str | None = None) -> str | None:
    """The first job marker, flag or native_env name set in env; a HEAVY_JOB equal to own is the caller's own run."""
    for key in jobs:
        if env.get(key) and not (key == "HEAVY_JOB" and env.get(key) == own):
            return key
    for key, value in flags:
        if env.get(key) == value:
            return f"{key}={value}"
    return next((key for key in native_env if not key.startswith("_") and env.get(key)), None)


def heavy_marker(env: Mapping[str, str], native_env: Iterable[str] = ()) -> str | None:
    """The markers heavy honours: a heavy call inside an in-place run (HEAVY_INPLACE) is the agent's own work."""
    return marker(env, native_env, own=env.get("HEAVY_INPLACE"))


def option_values(options: Iterable[str], ignored: Iterable[str] = ()) -> dict[str, list[str | None]]:
    """{flag: [values]} of heavy's own words."""
    from heavy_cli import VALUED
    out: dict[str, list[str | None]] = {}
    words = list(options)
    while words and words[0] != "--":
        word = words.pop(0)
        if word.startswith("-"):
            value = words.pop(0) if word in VALUED and words else None
            if word not in ignored:
                out.setdefault(word, []).append(value)
    return out


def landing(call: Call) -> str | None:
    """Not agent work: the reason, or None."""
    from heavy_cli import GATE_FLAGS
    rules = ((ALL in call.off, f"the in-place path is off ({OFF_NAME})"),
             (not call.home, "not the agents' home host"),
             (bool(call.marker), f"inside {call.marker}"),
             (call.probe, "a probe run"),
             (call.lane in call.ci_lanes, f"the {call.lane} lane"),
             (call.priority in LANDING_PRIORITY or call.kind in LANDING_KINDS, "a landing mark"),
             (call.land_tool or call.landing_task or call.kit, "a landing tool"),
             (bool(GATE_FLAGS & set(option_values(call.options))), "a gate option"))
    return next((reason for hit, reason in rules if hit), None)


def capability_routes(call: Call) -> Iterator[tuple[str, str]]:
    checks = call.capability_checks
    available = (call.host_roles - checks.keys()) | {need for need, got in checks.items() if got is CapabilityCheck.PRESENT}
    missing = sorted(call.needs - available)
    if missing:
        failed = any(checks.get(need) is CapabilityCheck.FAILED for need in missing)
        yield "capability", f"needs {','.join(missing)}; {call.home_name} does not have it" + " (check failed)" * failed
    if call.missing_tools:
        yield "capability", f"needs {','.join(call.missing_tools)}; {call.home_name} has no such tool on PATH"


def routes(call: Call) -> Iterator[tuple[str, str]]:
    """Each reason that agent work must route, as (kind of fleet_config.AGENT_WORK remote_for, reason), in order."""
    words = option_values(call.options, call.ignored_placement)
    if not call.private_path:
        yield from capability_routes(call)
    if call.os and call.os != call.host_os:
        asked = f"asks for --os {call.os}" if call.os_asked else f"routing.json command_platforms needs {call.os}"
        yield "os", f"{asked}; {call.home_name} is {call.host_os}"
    yield from (("host", f"--host {host} asks for another host") for host in words.get("--host", ())
                if host != call.home_name)
    env_avoid = () if "COMPUTE_AVOID_HOSTS" in call.ignored_placement else (
        host.strip() for name in ("COMPUTE_AVOID_HOSTS", "COMPUTE_AVOID_HOST") for host in call.env.get(name, "").split(","))
    avoid = {host for host in words.get("--avoid-host", ()) if host} | set(env_avoid)
    if call.home_name in avoid:
        yield "host", f"it avoids {call.home_name}"
    yield from (ELSEWHERE[flag] for flag in ELSEWHERE if flag in words)
    if call.env.get("COMPUTE_STRICT_HOST") == "1" and "COMPUTE_STRICT_HOST" not in call.ignored_placement:
        yield "host", "COMPUTE_STRICT_HOST asks for one host"


def can_route_off_home(call: Call) -> bool:
    """True when an agent call on the home host can route to another host instead of staying in place."""
    if not call.git or call.private_path or call.host_bound or "--local" in option_values(call.options):
        return False
    return not (call.os and call.os == call.host_os)


def decide(call: Call) -> Placement:
    reason = landing(call)
    if reason:
        return Untouched(reason)
    route = next(routes(call), None)
    if route:
        kind, why = route
        if kind in call.remote_for:
            return Routed(why)
        return Refused(f"{why}; routing.json agent_work.remote_for does not name {kind}")
    if call.private_path:
        return InPlace(f"the command reads {call.private_path}, which exists only here")
    if call.project and call.project in call.off:
        return Routed(f"project {call.project} opts out ({OFF_NAME})")
    if call.slice_paused and can_route_off_home(call):
        return Routed(call.slice_paused, full="inel")
    return offload_reason(call) or InPlace(call.stays)


def pressure_hit(reading: Pressure, limit: Pressure) -> tuple[Full, str] | None:
    """The first reading past its limit, as (the room it lacks, the reading worded); None when all are within."""
    hits: tuple[tuple[bool, Full, str], ...] = (
        (reading.load1 > limit.load1, "cpu", f"load1 {reading.load1:.0f} > {limit.load1:g}"),
        (reading.mem_available_gib < limit.mem_available_gib, "mem",
         f"MemAvailable {reading.mem_available_gib:.1f} GiB < {limit.mem_available_gib:g}"),
        (reading.throttled > limit.throttled, "cpu",
         f"agent-run.slice throttled in {reading.throttled:.0%} of its periods > {limit.throttled:.0%}"))
    return next(((full, why) for hit, full, why in hits if hit), None)


def offload_reason(call: Call) -> Routed | None:
    """Agent work that routes off the home host for lack of room, None when it stays. A --local call runs here
    anyway. A call outside a Git tree, one that may need this host's files (host_bound) and one that names an OS
    stay when the slice is full, as the pressure rule keeps them; their claims still count."""
    rule, usual, room = call.offload, call.usual, call.room
    if rule is None or not call.git or "--local" in option_values(call.options):
        return None
    bound = call.host_bound or call.os
    if call.suite and not bound and (usual is None or usual.duration_s >= rule.suite_min_duration_s):
        return Routed("whole test suite", full="cpu", returns=True)
    if room and not bound and room.claimed + room.need > rule.slice_cores:
        free = max(0.0, rule.slice_cores - room.claimed)
        return Routed(f"agent-run.slice has {free:.1f} of {rule.slice_cores:g} cores free and it needs {room.need:.1f}",
                      full="cpu")
    if usual:
        busy = usual.duration_s >= rule.spill_min_duration_s and call.cpu_busy >= rule.spill_cpu_ratio
        return Routed(f"{call.home_name} is {call.cpu_busy:.0%} busy and it usually runs {usual.duration_s:.0f} s",
                      full="cpu") if busy else None
    hit = pressure_hit(call.pressure, rule.pressure) if rule.pressure and call.pressure and not bound else None
    return Routed(f"{call.home_name} is under pressure ({hit[1]}) and it has no timing history",
                  full=hit[0]) if hit else None


def routed_reason(placement: Placement) -> str | None:
    """The reason heavy records for a call it routes, None for one that runs here. A refused call stops heavy."""
    if placement.kind == "in-place":
        return None
    if placement.kind == "refused":
        raise SystemExit("[heavy] refused, not in place: " + placement.reason)
    if placement.kind == "routed" or placement.kind == "untouched":
        return placement.reason
    assert_never(placement)


def decision(placement: ShimPlacement) -> str:
    """The decision word of the shim's agent-shims.jsonl row."""
    if placement.kind == "native":
        return "native"
    if placement.kind == "routed":
        return "route"
    assert_never(placement)


def dry_kind(task: object, cfg: fleet.Settings) -> Dry:
    text = str(task or "")
    if text.startswith(BUILDER_TASK_PREFIXES):
        return "builder"
    rule = fleet.section(cfg, "land_dry")
    prefix = rule.get("task_prefix")
    if rule.get("enabled") is True and isinstance(prefix, str) and prefix and text.startswith(prefix):
        return "land_dry"
    return "plain"


def dry_platform(kind: Dry, lane: str, platform: str | None, *, local: bool) -> str | None:
    """land-dry work keeps the work lane and routed hosts (the home host and Mac overflow)."""
    if kind == "land_dry" and (lane not in ("", "work") or platform not in (None, "linux", "darwin") or local):
        raise ValueError("land-dry jobs require the work lane and routed hosts")
    return platform


def dry_rule(kind: Dry, cfg: fleet.Settings) -> dict[str, object] | None:
    """The execution rule of land-dry work; builders keep their native timeout and work-lane rule."""
    if kind != "land_dry":
        return None
    limit = cast(float, fleet.section(cfg, "land_dry")["max_run_s"])
    return {"max_run_s": float(limit), "mode": "enforce", "allow_long": False, "lane": "work"}
