"""The typed config layer: machines, projects and per-stage resources of one installation.

Sources, lowest first:
1. config/defaults.json (published): the default of every field.
2. The installation's own files: system.json (the hosts and the enrolled projects, router/system_config.py), and
   routing.json and site.json with the keys of the system file beside them. An absent routing.json or site.json with
   a system file beside it reads as the built-in defaults of that system file (system_config.read_routing,
   read_site).

The code keeps no host or project name: it asks this module (or site_config) for them. Unknown names fail with
an error that names the known ones. `python3 router/fleet_config.py check` validates an installation;
`machines`, `projects` and `stage PROJECT PART` print the resolved view (--json for tools such as the dashboard).

apply_stages(cfg) turns the enrolled projects into Heavy's routing settings. It reads no project file.
Python 3.9, standard library only.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from dataclasses import asdict, dataclass
from datetime import date
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from typing import Protocol, TypedDict, cast, final

import agent_placement
import site_config
from typed import ObjectMap, object_map

HERE = os.path.dirname(os.path.realpath(__file__))
CONFIG_DIR = os.path.join(os.path.dirname(HERE), "config")
REAL_HOME = site_config.REAL_HOME
LIVE_DIR = os.path.join(REAL_HOME, ".config", "compute")
DEFAULTS_ENV = "COMPUTE_CONFIG_DEFAULTS"
ROUTING_ENV = "COMPUTE_ROUTING_CONFIG"
MEASURE = "measure"
STAGE_FIELDS = ("cpu_ask", "cpu_line_pct", "mem_ask_gib", "mem_limit_gib", "priority")
PROVIDER_STATES = ("allowed", "not_qualified", "off")
PROVIDER_QUALIFICATIONS = ("legacy", "trial", "qualified", "not_qualified")
MERGE_TASK = "{p}-merge-[0-9a-f]{{40}}"
MERGE_BATCH_FORMS: tuple[ObjectMap, ...] = (
    {"task": MERGE_TASK, "id": "task"},
    {"task": "{p}-batch-(?:[0-9]+|checks)", "id": "ref"},
    {"task": "{p}-unit-batch-[0-9]+", "id": "task", "allow_missing_repo": True},
    {"task": "{p}-batch-tip-(?!recovery\\b)[0-9A-Za-z]+(?:-(?!recovery\\b)[0-9A-Za-z]+)*", "id": "task",
     "allow_missing_repo": True},
)
AGENT_WORK = {"ci_lanes": agent_placement.CI_LANES, "remote_for": agent_placement.REMOTE_FOR}
AGENT_SCOPE = {"cpu_quota_percent": ("CPUQuotaPerSecUSec", 10000), "memory_high_gib": ("MemoryHigh", 1 << 30),
               "memory_max_gib": ("MemoryMax", 1 << 30), "memory_swap_max_gib": ("MemorySwapMax", 1 << 30)}
AGENT_SCOPE_DEFAULTS: dict[str, float] = {"memory_swap_max_gib": 0}
AGENT_CI_LANES_KEPT = ("gate", "batch", "release", "revert")



def section(node: Mapping[str, object], *keys: str) -> ObjectMap:
    for key in keys:
        node = cast(ObjectMap, node.get(key) or {})
    return cast(ObjectMap, node)


class ConfigError(ValueError):
    """A config file or value is wrong."""


@final
class UnknownName(ConfigError, KeyError):
    """A machine, project, lane or role name that the config does not define."""

    def _message(self) -> str:
        return cast(str, self.args[0]) if self.args else "unknown name"

    __str__ = _message


def _read(path: str) -> ObjectMap:
    try:
        data = site_config.system().read_json(path)
    except ValueError as error:
        raise ConfigError("%s: not valid JSON: %s" % (path, error))
    if not isinstance(data, dict):
        raise ConfigError("%s: must be a JSON object" % path)
    return cast(ObjectMap, data)


def _first(paths: Iterable[str | None]) -> str | None:
    return next((path for path in paths if path and os.path.isfile(path)), None)


def defaults_path() -> str | None:
    return _first([os.environ.get(DEFAULTS_ENV), os.path.join(CONFIG_DIR, "defaults.json"),
                   os.path.join(LIVE_DIR, "defaults.json")])


def routing_path() -> str | None:
    """The live ~/.config/compute/routing.json (or the live system.json beside it), COMPUTE_ROUTING_CONFIG,
    config/routing.json beside this module, then the published template: the order of heavy.site_routing_path
    (system_config.installed_first). An absent one of the last two with a system file beside it counts after the
    files."""
    return site_config.system().installed_first(os.path.join(LIVE_DIR, "routing.json"), os.environ.get(ROUTING_ENV),
                                                os.path.join(CONFIG_DIR, "routing.json")) or _first(
        [os.path.join(CONFIG_DIR, "routing.example.json")])


_DEFAULTS: dict[str, ObjectMap] = {}


def defaults(path: str | None = None) -> ObjectMap:
    """config/defaults.json as a dict (cached per path)."""
    path = path or defaults_path()
    if not path:
        raise ConfigError("no config/defaults.json beside %s and %s is not set" % (HERE, DEFAULTS_ENV))
    if path not in _DEFAULTS:
        _DEFAULTS[path] = _read(path)
    return _DEFAULTS[path]


def plain(node: object) -> object:
    """A settings dict without its "_" note keys."""
    return noted(cast(ObjectMap, node)) if isinstance(node, dict) else node


def noted(node: Mapping[str, object]) -> ObjectMap:
    return {key: value for key, value in node.items() if not str(key).startswith("_")}


repo_key = site_config.repo_key


OUTSIDE = "outside"


def check_provider_policy(data: Mapping[str, object], path: str, errors: list[str]) -> None:
    if data.get("state") not in PROVIDER_STATES:
        errors.append(path + ".state must be allowed, not_qualified or off")
    if "qualification" not in data:
        return
    qualification = object_map(data["qualification"])
    field_path = path + ".qualification"
    state = qualification.get("state")
    if state not in PROVIDER_QUALIFICATIONS:
        errors.append(field_path + " needs a valid state")
        return
    day, evidence = qualification.get("date"), qualification.get("evidence_path")
    if (state, day, evidence) == ("legacy", None, None):
        return
    try:
        if date.fromisoformat(cast(str, day)).isoformat() != day:
            raise ValueError(day)
    except (TypeError, ValueError):
        errors.append(field_path + ".date must be YYYY-MM-DD")
    if not isinstance(evidence, str) or not evidence.strip():
        errors.append(field_path + ".evidence_path must name a proof file")


def check_provider_lanes(rules: object, path: str, lanes: Collection[str], errors: list[str]) -> None:
    if not isinstance(rules, dict):
        errors.append(path + " must be an object")
        return
    for lane, rule in noted(cast(ObjectMap, rules)).items():
        lane_path = path + "." + lane
        if lane not in lanes or not isinstance(rule, dict):
            errors.append(lane_path + " must be an object for a known lane")
            continue
        check_provider_policy(cast(ObjectMap, rule), lane_path, errors)


def provider_policy_for(cfg: Mapping[str, object], provider: str, lane: str) -> tuple[object, object]:
    """(state, qualification state) of outside runners for the lane."""
    policy = cast(ObjectMap, section(cfg, "provider_project_policy", provider, "lanes").get(lane, {}))
    return policy.get("state", "allowed"), section(policy, "qualification").get("state", "legacy")


OffloadFields = TypedDict("OffloadFields", {"spill_cpu_ratio": float, "spill_min_duration_s": float,
                                             "slice_cores": float})


@dataclass
class Stage:
    cpu_ask: float | None = None
    cpu_line_pct: float | None = None
    mem_ask_gib: float | None = None
    mem_limit_gib: float | None = None
    priority: int | None = None


@dataclass
class Machine:
    name: str
    ssh_host: str
    platform: str
    backend: str
    cores: float | str | None
    mem_gb: float | str | None
    roles: list[str]
    offers: list[str]
    priority: int
    disk_floor_gb: float | None
    max_used_pct: float | None
    lanes_off: dict[str, list[str]]
    enabled: bool
    caller: bool = False

    def lane_open(self, repo: str, lane: str) -> bool:
        return lane not in (list(self.lanes_off.get(repo) or []) + list(self.lanes_off.get("*") or []))


@dataclass
class Project:
    name: str
    github: str
    repo_key: str
    branch: str
    resources: dict[str, Stage]


def _number(value: object, path: str, errors: list[str], allow_measure: bool = False, integer: bool = False) -> None:
    if value is None:
        return
    measure = allow_measure and value == MEASURE
    if not (measure or site_config.number(value) and cast(float, value) > 0 and (_integer(value) or not integer)):
        errors.append("%s must be a positive %s%s, not %r" % (path, "integer" if integer else "number",
                                                               ' or "measure"' if allow_measure else "", value))


def _integer(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _percent(value: object, path: str, errors: list[str]) -> None:
    if value is not None and not (site_config.number(value) and 0 < cast(float, value) <= 100):
        errors.append(path + " must be a percent in (0, 100]")


def _strings(value: object, path: str, errors: list[str]) -> None:
    if not isinstance(value, list) or not all(isinstance(v, str) and v for v in cast("list[object]", value)):
        errors.append("%s must be a list of names" % path)


def check_stage(value: object, path: str, errors: list[str]) -> None:
    """Validate one stage dict (an enrolled project's resources.<part> or defaults stages.<part>)."""
    if not isinstance(value, dict):
        errors.append("%s must be an object" % path)
        return
    data = cast(ObjectMap, value)
    unknown = sorted(k for k in data if k not in STAGE_FIELDS and not k.startswith("_"))
    if unknown:
        errors.append("%s: unknown fields %s (known: %s)" % (path, ", ".join(unknown), ", ".join(STAGE_FIELDS)))
    for key in ("cpu_ask", "mem_ask_gib", "mem_limit_gib"):
        _number(data.get(key), "%s.%s" % (path, key), errors)
    _percent(data.get("cpu_line_pct"), path + ".cpu_line_pct", errors)
    if (priority := data.get("priority")) is not None and not _integer(priority):
        errors.append("%s.priority must be an integer" % path)


def merge_batch_rules(projects: Iterable[Project]) -> list[ObjectMap]:
    """MERGE_BATCH_FORMS for each project, with the recovery job of each form."""
    rules: list[ObjectMap] = []
    for project in projects:
        for form in MERGE_BATCH_FORMS:
            batch = "(?P<batch>%s)" % cast(str, form["task"]).format(p=re.escape(project.name))
            rule = dict(form, task=batch, repo=project.repo_key, project=project.name)
            rules += [rule, dict(rule, task=batch + "-recovery", recovery=True)]
            if form["task"] == MERGE_TASK:
                # Placement distinguishes the parts. The turn still belongs to the original batch.
                rules.append(dict(rule, task="parts-" + batch))
    return rules


def part_cap_matches(cfg: Mapping[str, object], task: str) -> list[ObjectMap]:
    rules = cast(Iterable[object], cfg.get("part_caps") or ())
    return [rule for rule in map(object_map, rules) if (prefix := rule.get("task_prefix")) and task.startswith(str(prefix))]


def part_cap_rule(matches: Iterable[ObjectMap], lane: str) -> ObjectMap | None:
    return next((rule for rule in matches if not (lanes := cast("Collection[str] | None", rule.get("lanes")))
                 or lane in lanes), None)


def part_cap_value(rule: Mapping[str, object], host: str | None = None) -> int:
    try:
        overrides = cast("dict[str | None, object]", rule.get("per_host_overrides") or {})
        return max(0, int(cast("int | str", overrides.get(host, rule.get("per_host", 0)) or 0)))
    except (TypeError, ValueError):
        return 0


def part_cap_facts(cfg: Mapping[str, object], task: str, lane: str) -> ObjectMap | None:
    matches = part_cap_matches(cfg, task)
    if not matches:
        return None
    facts: ObjectMap = {"groups": list(dict.fromkeys(str(rule["task_prefix"]) for rule in matches))}
    if rule := part_cap_rule(matches, lane):
        facts.update(group=str(rule["task_prefix"]), default=part_cap_value(rule),
                     overrides={host: part_cap_value(rule, host) for host in section(rule, "per_host_overrides")})
    return facts


def merge_batch_identity(rules: Iterable[ObjectMap], lane: str, task: str | None, repo: str | None,
                         remote_commit: str | None = None) -> ObjectMap | None:
    """{project, id, recovery} of the merge batch that Heavy's declared invocation belongs to, or None."""
    if lane != "batch":
        return None
    matches: list[ObjectMap] = []
    for rule in rules:
        if repo != rule["repo"] and (repo or not rule.get("allow_missing_repo")):
            continue
        match = re.fullmatch(cast(str, rule["task"]), task or "")
        if match is None:
            continue
        needs_commit = rule["id"] == "ref"
        batch_id = remote_commit if needs_commit else match.group("batch")
        if needs_commit and not (batch_id and re.fullmatch(r"[0-9a-f]{40}", batch_id)):
            continue
        matches.append({"project": rule["project"], "id": batch_id, "recovery": rule.get("recovery", False)})
    return matches[0] if len(matches) == 1 else None


def agent_work(routing: Mapping[str, object]) -> dict[str, frozenset[str]]:
    """routing.json agent_work as {ci_lanes, remote_for} frozensets; a missing key keeps its default."""
    work = section(routing, "agent_work")
    return {key: frozenset(cast(Iterable[str], work.get(key, default))) for key, default in AGENT_WORK.items()}


def agent_offload(routing: Mapping[str, object]) -> agent_placement.Offload | None:
    """routing.json agent_work.offload as an agent_placement.Offload; None without one."""
    raw = section(routing, "agent_work", "offload")
    if not raw:
        return None
    fields = noted(raw)
    pressure = fields.pop("pressure", None)
    limits = agent_placement.Pressure(**cast("dict[str, float]", plain(pressure))) if pressure else pressure
    return agent_placement.Offload(**cast(OffloadFields, cast(object, fields)),
                                   pressure=cast("agent_placement.Pressure | None", limits))


def agent_scope(routing: Mapping[str, object]) -> tuple[tuple[tuple[str, int], ...], int | None]:
    """routing.json agent_work.scope as ((systemd property, value), ...) of each in-place scope and the worker threads
    of its command (None: no cap)."""
    scope = {**AGENT_SCOPE_DEFAULTS, **cast("dict[str, float]", section(routing, "agent_work", "scope"))}
    limits = tuple((name, int(scope[key] * unit)) for key, (name, unit) in AGENT_SCOPE.items() if key in scope)
    return limits, cast("int | None", scope.get("threads"))


def _slice_line(key: str, value: object) -> str:
    if key == "cpu_weight":
        if _integer(value) and 1 <= cast(int, value) <= 10000:
            return "CPUWeight=%d" % cast(int, value)
    elif site_config.number(value):
        v = cast(float, value)
        if v >= 0 if key == "memory_swap_max_gib" else v > 0:
            if key == "cpu_quota_percent":
                return "CPUQuota=%g%%" % v
            size = "0" if not v else next(("%d%s" % (int(v * m), s) for m, s in ((1, "G"), (1024, "M")) if v * m == int(v * m)), str(int(v * (1 << 30))))
            return "%s=%s" % (AGENT_SCOPE[key][0], size)
    raise ValueError("agent_work.slice.%s is invalid: %r" % (key, value))


def agent_slice(routing: Mapping[str, object]) -> list[str]:
    """routing.json agent_work.slice as systemd [Slice] Key=Value lines, with Heavy's safe swap-cap default."""
    raw = {**AGENT_SCOPE_DEFAULTS, **noted(section(routing, "agent_work", "slice"))}
    keys = ("cpu_weight", "cpu_quota_percent", "memory_high_gib", "memory_max_gib", "memory_swap_max_gib")
    if unknown := sorted(set(raw) - set(keys)):
        raise ValueError("agent_work.slice: unknown keys " + ", ".join(unknown))
    return [_slice_line(key, raw[key]) for key in keys if key in raw]


def check_agent_work(routing: Mapping[str, object], lanes: Iterable[str]) -> list[str]:
    """-> the errors of routing.json agent_work."""
    path = "routing.json agent_work"
    raw = routing.get("agent_work", {})
    if not isinstance(raw, dict):
        return [path + " must be an object"]
    work = cast(ObjectMap, raw)
    errors: list[str] = []
    known_keys = {*AGENT_WORK, "offload", "scope", "slice"}
    unknown = sorted(set(noted(work)) - known_keys)
    if unknown:
        errors.append("%s: unknown keys %s (known: %s)" % (path, ", ".join(unknown), ", ".join(sorted(known_keys))))
    known = {"ci_lanes": sorted(set(lanes) - {"work"}), "remote_for": sorted(AGENT_WORK["remote_for"])}
    for key, names in known.items():
        at, value = "%s.%s" % (path, key), work.get(key, [])
        if not isinstance(value, list) or not all(isinstance(v, str) and v for v in cast("list[object]", value)):
            errors.append(at + " must be a list of names")
            continue
        listed = cast("list[str]", value)
        errors += ['%s: unknown name "%s"; known: %s' % (at, name, ", ".join(names)) for name in listed if name not in names]
        errors += ["%s repeats %s" % (at, name) for name in sorted({n for n in listed if listed.count(n) > 1})]
        if key == "ci_lanes" and key in work:
            errors += ["%s must name %s: CI work in that lane always routes" % (at, lane)
                       for lane in AGENT_CI_LANES_KEPT if lane not in listed]
    return errors


ROUTING_HOST_FIELDS = (("land_dry.hosts", False), ("gate_probe_recovery.hosts", False), ("mini_alerts.hosts", False),
                       ("gate_probe_recovery.caller", False), ("never_use_hosts", False),
                       ("actions_runners.local_hosts", False), ("actions_runners.excluded_hosts", False),
                       ("cleanup.release_lane_exclude_hosts", False), ("disk_gate.cache_s_by_host", True),
                       ("headroom.disk_floor_gb", True), ("mini_alerts.disk_volumes", True))


def host_refs(out: list[tuple[str, str]], path: str, values: object) -> None:
    names = (values,) if isinstance(values, str) else cast(Iterable[object], values or ())
    out.extend((path, name) for name in names if isinstance(name, str))


@final
class Fleet:
    """The resolved config of one installation."""

    def __init__(self, routing: ObjectMap, site: ObjectMap, enrolled: dict[str, site_config.Enrollment],
                 defaults_data: ObjectMap) -> None:
        self.routing, self.site, self.enrolled, self.defaults = routing, site, enrolled, defaults_data
        self.lanes: tuple[str, ...] = tuple(cast(Iterable[str], defaults_data.get("lanes") or ()))
        self.local_alias: str | None = cast("str | None", section(site, "hosts").get("local_alias"))
        self.providers, self.callers = (OUTSIDE,), sorted(noted(section(routing, "callers", "hosts")))
        self.machines: dict[str, Machine] = {name: self._machine(name, cast(ObjectMap, data))
                                             for name, data in noted(section(routing, "machines")).items()
                                             if isinstance(data, dict)}
        self.projects: dict[str, Project] = {name: self._project(name, row) for name, row in sorted(enrolled.items())}

    def _priority(self, name: str) -> int:
        tiers = cast(Sequence[object], self.routing.get("host_tiers") or ())
        return next((i for i, tier in enumerate(tiers) if isinstance(tier, list) and name in tier), len(tiers))

    def _machine(self, name: str, data: ObjectMap) -> Machine:
        default = noted(section(self.defaults, "machine"))
        resolved = {**default, **data}
        jobs = object_map(data.get("jobs"))
        platform = str(resolved.get("platform") or default.get("platform")).lower()
        roles = list(cast(Iterable[str], resolved.get("roles") or ()))
        offers = sorted({platform, *roles, *cast(Iterable[str], jobs.get("requirements_ok") or ())})
        priority = data.get("priority")
        fixed = {key: resolved.get(key) for key in ("backend", "cores", "mem_gb", "disk_floor_gb", "max_used_pct")}
        return cast(Callable[..., Machine], Machine)(
            **fixed, name=name, ssh_host=data.get("ssh_host") or name, platform=platform, roles=roles, offers=offers,
            priority=priority if _integer(priority) else self._priority(name), caller=name in self.callers,
            lanes_off={k: list(cast(Iterable[str], v)) for k, v in noted(section(jobs, "lane_off")).items()},
            enabled=resolved.get("enabled") is not False)

    def known_hosts(self) -> set[str]:
        """Every name a host list may hold: machines, callers and the local alias."""
        aliases = (self.local_alias,) if self.local_alias else ()
        return {*self.machines, *self.callers, *aliases}

    def machine(self, name: str) -> Machine:
        if name not in self.machines:
            raise UnknownName('unknown machine "%s"; known machines: %s (add it to routing.json machines)'
                              % (name, ", ".join(sorted(self.machines)) or "none"))
        return self.machines[name]

    def roles(self) -> list[str]:
        return sorted({role for m in self.machines.values() for role in m.roles})

    def _project(self, name: str, row: site_config.Enrollment) -> Project:
        base = noted(section(self.defaults, "stage"))
        defaults = section(self.defaults, "stages")
        resources: dict[str, Stage] = {}
        for lane in self.lanes:
            merged = {**base, **noted(section(defaults, lane)), **(row["resources"].get(lane) or {})}
            resources[lane] = cast(Callable[..., Stage], Stage)(**{k: merged[k] for k in STAGE_FIELDS if k in merged})
        return Project(name=name, github=row["github"], repo_key=repo_key(row["github"]), branch=row["branch"],
                       resources=resources)

    def project(self, name: str) -> Project:
        match = self.projects.get(name) or next((p for p in self.projects.values() if name in (p.github, p.repo_key)), None)
        if match is not None:
            return match
        raise UnknownName('unknown project "%s"; known projects: %s (enroll it with pipeline/cli.py enroll)'
                          % (name, ", ".join(sorted(self.projects)) or "none"))

    def stage(self, project: str, lane: str) -> Stage:
        if lane not in self.lanes:
            raise UnknownName('unknown pipeline part "%s"; known: %s' % (lane, ", ".join(self.lanes)))
        return self.project(project).resources[lane]

    def stage_machines(self, project: str, lane: str) -> list[str]:
        """The machines that may take this part of this project: enabled, and the lane open for the repo."""
        p = self.project(project)
        return [m.name for m in sorted(self.machines.values(), key=lambda m: (m.priority, m.name))
                if m.enabled and m.lane_open(p.repo_key, lane)]

    def stage_today(self, project: str, lane: str) -> ObjectMap:
        """Where today's routing config sets this part's resources (for the `stage` view and the docs)."""
        return {"machines": self.stage_machines(project, lane),
                "cpu_reservation_defaults": plain(section(self.routing, "cpu_reservations").get("defaults") or {})}

    def check(self) -> list[str]:
        """-> a list of errors (empty = the config is valid)."""
        return (self.check_machines() + check_agent_work(self.routing, self.lanes) + self.check_names()
                + self.check_projects() + self.check_provider_defaults())

    def check_machines(self) -> list[str]:
        errors: list[str] = []
        d = noted(section(self.defaults, "machine"))
        platforms = set(cast(Iterable[str], self.defaults.get("platforms") or ()))
        for name, value in noted(section(self.routing, "machines")).items():
            path = "routing.json machines.%s" % name
            if not isinstance(value, dict):
                errors.append(path + " must be an object")
                continue
            data = cast(ObjectMap, value)
            platform = str(data.get("platform") or d.get("platform")).lower()
            if platforms and platform not in platforms:
                errors.append("%s.platform must be one of %s, not %r" % (path, ", ".join(sorted(platforms)), platform))
            for field, measure, integer in (("cores", True, True), ("mem_gb", True, False), ("disk_floor_gb", False, False)):
                _number(data.get(field), path + "." + field, errors, allow_measure=measure, integer=integer)
            _strings(data.get("roles", []), path + ".roles", errors)
            if "enabled" in data and not isinstance(data["enabled"], bool):
                errors.append(path + ".enabled must be true or false")
            _percent(data.get("max_used_pct"), path + ".max_used_pct", errors)
            if "priority" in data and not _integer(data["priority"]):
                errors.append(path + ".priority must be an integer")
            errors.extend('%s.jobs.lane_off.%s: unknown lane "%s"; known: %s' % (path, repo, lane, ", ".join(self.lanes))
                          for repo, lanes in noted(section(data, "jobs", "lane_off")).items()
                          for lane in cast(Iterable[str], lanes or ()) if lane not in self.lanes)
        if not isinstance(self.routing.get("local_fallback", False), bool):
            errors.append("routing.json local_fallback must be true or false")
        return errors


    def check_provider_defaults(self) -> list[str]:
        errors: list[str] = []
        project = section(self.defaults, "project")
        defaults = project.get("provider_lanes", {})
        check_provider_lanes(defaults, "defaults.json project.provider_lanes", self.lanes, errors)
        return errors + ["defaults.json project.provider_lanes needs " + lane for lane in self.lanes
                         if "provider_lanes" in project and isinstance(defaults, dict) and lane not in defaults]

    def host_references(self) -> list[tuple[str, str]]:
        """(path, name) for every host name that routing.json and site.json use outside machines."""
        r = self.routing
        out: list[tuple[str, str]] = []
        tiers = cast(Iterable[object], r.get("host_tiers") or ())
        out.extend(("routing.json host_tiers", host) for tier in tiers if isinstance(tier, list)
                   for host in cast("list[object]", tier) if isinstance(host, str))
        for name, data in noted(section(r, "classes")).items():
            host_refs(out, f"routing.json classes.{name}.prefer", cast(ObjectMap, data or {}).get("prefer"))
        for dotted, names_are_keys in ROUTING_HOST_FIELDS:
            *parents, field = dotted.split(".")
            values = section(r, *parents).get(field)
            host_refs(out, "routing.json " + dotted, sorted(noted(object_map(values))) if names_are_keys else values)
        for name, data in noted(section(r, "machines")).items():
            host_refs(out, f"routing.json machines.{name}.home.callers", section(cast(ObjectMap, data or {}), "home").get("callers"))
        for name, data in noted(section(r, "callers", "hosts")).items():
            entry = cast(ObjectMap, data or {})
            prefix = f"routing.json callers.hosts.{name}."
            sets = section(entry, "set")
            host_refs(out, prefix + "set.machines", sorted(noted(object_map(sets.get("machines")))))
            host_refs(out, prefix + "set.mini_alerts.hosts", section(sets, "mini_alerts").get("hosts"))
            host_refs(out, prefix + "never_use_hosts_add", entry.get("never_use_hosts_add"))
        for i, profile in enumerate(cast(Iterable[object], r.get("e2e_profiles") or ())):
            host_refs(out, f"routing.json e2e_profiles[{i}].services_host", object_map(profile).get("services_host"))
        for key, value in noted(section(self.site, "hosts")).items():
            if key != "local_alias":
                host_refs(out, "site.json hosts." + key, value)
        remote = noted(section(self.site, "remote"))
        for key in ("legacy_caller", "batch_runner_hosts", "sharp_bundled_libvips_hosts"):
            host_refs(out, "site.json remote." + key, remote.get(key))
        return out

    def check_names(self) -> list[str]:
        known = self.known_hosts()
        return ['unknown machine "%s" in %s; known: %s' % (name, path, ", ".join(sorted(known)))
                for path, name in self.host_references() if name not in known]

    def check_projects(self) -> list[str]:
        errors: list[str] = []
        for name, row in sorted(self.enrolled.items()):
            for lane, stage in row["resources"].items():
                path = "site.json enrolled.%s.resources.%s" % (name, lane)
                if lane not in self.lanes:
                    errors.append('%s: unknown pipeline part "%s"; known: %s' % (path, lane, ", ".join(self.lanes)))
                else:
                    check_stage(stage, path, errors)
        for lane, stage in noted(section(self.defaults, "stages")).items():
            check_stage(stage, "defaults.json stages.%s" % lane, errors)
        return errors

    def stage_overrides(self) -> dict[str, dict[str, ObjectMap]]:
        """{repo key: {lane: {field: value}}} of every stage field that differs from the measured rule (not None).
        Empty for an installation that sets no resources."""
        out: dict[str, dict[str, ObjectMap]] = {}
        for project in self.projects.values():
            for lane, stage in project.resources.items():
                if fields := {k: v for k, v in cast(ObjectMap, asdict(stage)).items() if v is not None}:
                    out.setdefault(project.repo_key, {})[lane] = fields
        return out


def load(routing: ObjectMap | None = None, site: ObjectMap | None = None, defaults_data: ObjectMap | None = None) -> Fleet:
    """The Fleet of this installation. Each argument overrides one source (a dict); by default the live files."""
    if routing is None:
        path = routing_path()
        if not path:
            raise ConfigError("no routing.json: set %s or install ~/.config/compute/routing.json" % ROUTING_ENV)
        try:
            routing = site_config.system().read_routing(path)
        except (OSError, ValueError) as error:
            raise ConfigError(str(error))
    try:
        if site is None:
            site = site_config.load()
        enrolled = site_config.enrolled(site)
    except (KeyError, ValueError) as error:
        raise ConfigError(cast(object, error.args[0]))
    if defaults_data is None:
        defaults_data = defaults()
    return Fleet(routing, site, enrolled, defaults_data)


def apply_stages(cfg: ObjectMap, fleet: Fleet | None = None) -> ObjectMap:
    """Write what heavy reads about the enrolled projects into the routing config; returns cfg.
    - project_names and project_base_branches: {repo key: name} and {repo key: branch}.
    - merge_batch_rules: MERGE_BATCH_FORMS for each project (heavy's batch identity).
    - stage_resources: {repo key: {lane: {field: value}}} of the resources a row or the defaults set.
    - provider_project_policy: the outside-runner policy of the defaults.
    """
    fleet = fleet or load(routing=cfg)
    errors = fleet.check_projects() + fleet.check_provider_defaults()
    if errors:
        raise ConfigError("project stage resources or outside-runner policies are invalid: " + "; ".join(errors))
    projects = fleet.projects.values()
    cfg["project_base_branches"] = {p.repo_key: p.branch for p in projects}
    cfg["project_names"] = {p.repo_key.lower(): p.name for p in projects}
    provider_lanes = section(fleet.defaults, "project").get("provider_lanes", {})
    cfg["provider_project_policy"] = {provider: {"lanes": provider_lanes} for provider in fleet.providers}
    for key, value in (("merge_batch_rules", merge_batch_rules(projects)), ("stage_resources", fleet.stage_overrides())):
        if value:
            cfg[key] = value
    return cfg


class Args(Protocol):
    command: str
    json: bool
    project: str
    part: str


def display_rows(rows: Sequence[Machine | Project], as_json: bool) -> None:
    if as_json:
        print(json.dumps([cast(ObjectMap, asdict(row)) for row in rows], indent=2))
        return
    for row in rows:
        if isinstance(row, Machine):
            print("%-12s %-6s cores %-7s mem %-7s tier %d roles %s" % (
                row.name, row.platform, row.cores, row.mem_gb, row.priority, ",".join(row.roles)))
        else:
            print("%-12s %s %s" % (row.name, row.github, row.branch))


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="fleet_config", description=(__doc__ or "").split("\n")[0])
    parser.add_argument("--json", action="store_true", help="machine-readable output")
    sub = parser.add_subparsers(dest="command", required=True)
    for name, help_text in (("check", "validate machines, host names and projects"), ("machines", "the resolved machines"),
                            ("projects", "the enrolled projects")):
        sub.add_parser(name, help=help_text)
    stage = sub.add_parser("stage", help="the resources of one part of one project")
    for name in ("project", "part"):
        stage.add_argument(name)
    args = cast(Args, cast(object, parser.parse_args(argv)))
    try:
        fleet = load()
        if args.command == "check":
            errors = fleet.check()
            if args.json:
                print(json.dumps({"ok": not errors, "errors": errors}, indent=2))
            else:
                for error in errors:
                    print("error: " + error)
                print("%s: %d machines, %d projects, %d errors" % ("ok" if not errors else "invalid", len(fleet.machines),
                                                                   len(fleet.projects), len(errors)))
            return 1 if errors else 0
        if args.command == "machines":
            machines = sorted(fleet.machines.values(), key=lambda m: (m.priority, m.name))
            display_rows(machines, args.json)
        elif args.command == "projects":
            display_rows(list(fleet.projects.values()), args.json)
        elif args.command == "stage":
            row = {"project": args.project, "part": args.part, "settings": asdict(fleet.stage(args.project, args.part)),
                   "today": fleet.stage_today(args.project, args.part)}
            print(json.dumps(row, indent=2))
    except ConfigError as error:
        print("fleet_config: " + str(error), file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
