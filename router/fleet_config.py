#!/usr/bin/python3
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
import argparse
import json
import os
import re
import sys
from dataclasses import asdict, dataclass
from datetime import date
from typing import Any, Dict, List, Optional

import site_config

HERE = os.path.dirname(os.path.realpath(__file__))
CONFIG_DIR = os.path.join(os.path.dirname(HERE), "config")
REAL_HOME = os.path.expanduser("~")
LIVE_DIR = os.path.join(REAL_HOME, ".config", "compute")
DEFAULTS_ENV = "COMPUTE_CONFIG_DEFAULTS"
ROUTING_ENV = "COMPUTE_ROUTING_CONFIG"
MEASURE = "measure"
STAGE_FIELDS = ("cpu_ask", "cpu_line_pct", "mem_ask_gib", "mem_limit_gib", "priority")
PROVIDER_STATES = ("allowed", "not_qualified", "off")
PROVIDER_QUALIFICATIONS = ("legacy", "trial", "qualified", "not_qualified")
MERGE_BATCH_FORMS = (
    {"task": "{p}-merge-[0-9a-f]{{40}}", "id": "task"},
    {"task": "{p}-batch-(?:[0-9]+|checks)", "id": "ref"},
    {"task": "{p}-unit-batch-[0-9]+", "id": "task", "allow_missing_repo": True},
    {"task": "{p}-batch-tip-(?!recovery\\b)[0-9A-Za-z]+(?:-(?!recovery\\b)[0-9A-Za-z]+)*", "id": "task",
     "allow_missing_repo": True},
)
AGENT_WORK = {"ci_lanes": frozenset(("gate", "batch", "release", "hotfix", "revert")),
              "remote_for": frozenset(("os", "host", "capability", "copy"))}
AGENT_CI_LANES_KEPT = ("gate", "batch", "release", "revert")


class ConfigError(ValueError):
    """A config file or value is wrong."""


class UnknownName(ConfigError, KeyError):
    """A machine, project, lane or role name that the config does not define."""

    def __str__(self):
        return self.args[0] if self.args else "unknown name"


def _read(path):
    try:
        with open(path, encoding="utf-8") as stream:
            data = json.load(stream, object_pairs_hook=site_config.unique_keys)
    except ValueError as error:
        raise ConfigError("%s: not valid JSON: %s" % (path, error))
    if not isinstance(data, dict):
        raise ConfigError("%s: must be a JSON object" % path)
    return data


def _first(paths):
    for path in paths:
        if path and os.path.isfile(path):
            return path
    return None


def defaults_path():
    return _first([os.environ.get(DEFAULTS_ENV), os.path.join(CONFIG_DIR, "defaults.json"),
                   os.path.join(LIVE_DIR, "defaults.json")])


def routing_path():
    """The live ~/.config/compute/routing.json (or the live system.json beside it), COMPUTE_ROUTING_CONFIG,
    config/routing.json beside this module, then the published template: the order of heavy.site_routing_path
    (system_config.installed_first). An absent one of the last two with a system file beside it counts after the
    files."""
    return site_config.system().installed_first(os.path.join(LIVE_DIR, "routing.json"), os.environ.get(ROUTING_ENV),
                                                os.path.join(CONFIG_DIR, "routing.json")) or _first(
        [os.path.join(CONFIG_DIR, "routing.example.json")])


_DEFAULTS = {}


def defaults(path=None):
    """config/defaults.json as a dict (cached per path)."""
    path = path or defaults_path()
    if not path:
        raise ConfigError("no config/defaults.json beside %s and %s is not set" % (HERE, DEFAULTS_ENV))
    if path not in _DEFAULTS:
        _DEFAULTS[path] = _read(path)
    return _DEFAULTS[path]


def plain(node):
    """A settings dict without its "_" note keys."""
    return {k: v for k, v in node.items() if not str(k).startswith("_")} if isinstance(node, dict) else node


repo_key = site_config.repo_key


OUTSIDE = "outside"      # the one policy name of every outside runner


def check_provider_policy(data, path, errors):
    if data.get("state") not in PROVIDER_STATES:
        errors.append(path + ".state must be allowed, not_qualified or off")
    if "qualification" not in data:
        return
    qualification = data["qualification"]
    field_path = path + ".qualification"
    if not isinstance(qualification, dict) or qualification.get("state") not in PROVIDER_QUALIFICATIONS:
        errors.append(field_path + " needs a valid state")
        return
    day, evidence = qualification.get("date"), qualification.get("evidence_path")
    if qualification["state"] == "legacy" and day is None and evidence is None:
        return
    try:
        if date.fromisoformat(day).isoformat() != day:
            raise ValueError(day)
    except (TypeError, ValueError):
        errors.append(field_path + ".date must be YYYY-MM-DD")
    if not isinstance(evidence, str) or not evidence.strip():
        errors.append(field_path + ".evidence_path must name a proof file")


def check_provider_lanes(rules, path, lanes, errors):
    if not isinstance(rules, dict):
        errors.append(path + " must be an object")
        return
    for lane, rule in plain(rules).items():
        lane_path = path + "." + lane
        if lane not in lanes or not isinstance(rule, dict):
            errors.append(lane_path + " must be an object for a known lane")
            continue
        check_provider_policy(rule, lane_path, errors)


def provider_policy_for(cfg, provider, lane):
    """(state, qualification state) of outside runners for the lane."""
    policy = (((cfg.get("provider_project_policy") or {}).get(provider) or {}).get("lanes") or {}).get(lane, {})
    return policy.get("state", "allowed"), (policy.get("qualification") or {}).get("state", "legacy")


@dataclass
class Stage:
    cpu_ask: Optional[float] = None
    cpu_line_pct: Optional[float] = None
    mem_ask_gib: Optional[float] = None
    mem_limit_gib: Optional[float] = None
    priority: Optional[int] = None

    def is_default(self):
        return self == Stage()


@dataclass
class Machine:
    name: str
    ssh_host: str
    platform: str
    backend: str
    cores: Any
    mem_gb: Any
    roles: List[str]
    offers: List[str]
    priority: int
    disk_floor_gb: Optional[float]
    max_used_pct: Optional[float]
    lanes_off: Dict[str, List[str]]
    enabled: bool
    caller: bool = False

    def lane_open(self, repo, lane):
        return lane not in (list(self.lanes_off.get(repo) or []) + list(self.lanes_off.get("*") or []))


@dataclass
class Project:
    name: str
    github: str
    repo_key: str
    branch: str
    resources: Dict[str, Stage]


def _number(value, path, errors, allow_measure=False, integer=False):
    if value is None:
        return
    if allow_measure and value == MEASURE:
        return
    if not (site_config.number(value) and value > 0 and (_integer(value) or not integer)):
        errors.append("%s must be a positive %s%s, not %r" % (path, "integer" if integer else "number",
                                                               ' or "measure"' if allow_measure else "", value))


def _integer(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _percent(value, path, errors):
    if value is not None and not (site_config.number(value) and 0 < value <= 100):
        errors.append(path + " must be a percent in (0, 100]")


def _strings(value, path, errors):
    if not isinstance(value, list) or not all(isinstance(v, str) and v for v in value):
        errors.append("%s must be a list of names" % path)


def check_stage(data, path, errors):
    """Validate one stage dict (an enrolled project's resources.<part> or defaults stages.<part>)."""
    if not isinstance(data, dict):
        errors.append("%s must be an object" % path)
        return
    unknown = sorted(k for k in data if k not in STAGE_FIELDS and not k.startswith("_"))
    if unknown:
        errors.append("%s: unknown fields %s (known: %s)" % (path, ", ".join(unknown), ", ".join(STAGE_FIELDS)))
    for key in ("cpu_ask", "mem_ask_gib", "mem_limit_gib"):
        _number(data.get(key), "%s.%s" % (path, key), errors)
    _percent(data.get("cpu_line_pct"), path + ".cpu_line_pct", errors)
    if data.get("priority") is not None and not _integer(data["priority"]):
        errors.append("%s.priority must be an integer" % path)


def merge_batch_rules(projects):
    """MERGE_BATCH_FORMS for each project, with the recovery job of each form."""
    rules = []
    for project in projects:
        for form in MERGE_BATCH_FORMS:
            batch = "(?P<batch>%s)" % form["task"].format(p=re.escape(project.name))
            rule = dict(form, task=batch, repo=project.repo_key, project=project.name)
            rules += [rule, dict(rule, task=batch + "-recovery", recovery=True)]
    return rules


def part_cap_matches(cfg, task):
    return [rule for rule in cfg.get("part_caps") or ()
            if isinstance(rule, dict) and rule.get("task_prefix") and task.startswith(str(rule["task_prefix"]))]


def part_cap_rule(matches, lane):
    return next((rule for rule in matches if not rule.get("lanes") or lane in rule["lanes"]), None)


def part_cap_value(rule, host=None):
    try:
        return max(0, int((rule.get("per_host_overrides") or {}).get(host, rule.get("per_host", 0)) or 0))
    except (TypeError, ValueError):
        return 0


def part_cap_facts(cfg, task, lane):
    matches = part_cap_matches(cfg, task)
    if not matches:
        return None
    facts = {"groups": list(dict.fromkeys(str(rule["task_prefix"]) for rule in matches))}
    if rule := part_cap_rule(matches, lane):
        facts.update(group=str(rule["task_prefix"]), default=part_cap_value(rule),
                     overrides={host: part_cap_value(rule, host) for host in (rule.get("per_host_overrides") or {})})
    return facts


def merge_batch_identity(rules, lane, task, repo, remote_commit=None):
    """{project, id, recovery} of the merge batch that Heavy's declared invocation belongs to, or None."""
    if lane != "batch":
        return None
    matches = []
    for rule in rules:
        if repo != rule["repo"] and (repo or not rule.get("allow_missing_repo")):
            continue
        match = re.fullmatch(rule["task"], task or "")
        if match is None:
            continue
        if rule["id"] == "ref":
            if not remote_commit or not re.fullmatch(r"[0-9a-f]{40}", remote_commit):
                continue
            batch_id = remote_commit
        else:
            batch_id = match.group("batch")
        matches.append({"project": rule["project"], "id": batch_id, "recovery": rule.get("recovery", False)})
    return matches[0] if len(matches) == 1 else None


def agent_work(routing):
    """routing.json agent_work as {ci_lanes, remote_for} frozensets; a missing key keeps its default."""
    section = plain(routing.get("agent_work") or {})
    return {key: frozenset(section.get(key, default)) for key, default in AGENT_WORK.items()}


def check_agent_work(routing, lanes):
    """-> the errors of routing.json agent_work."""
    path = "routing.json agent_work"
    section = routing.get("agent_work", {})
    if not isinstance(section, dict):
        return [path + " must be an object"]
    errors = []
    unknown = sorted(set(plain(section)) - set(AGENT_WORK))
    if unknown:
        errors.append("%s: unknown keys %s (known: %s)" % (path, ", ".join(unknown), ", ".join(sorted(AGENT_WORK))))
    known = {"ci_lanes": sorted(set(lanes) - {"work"}), "remote_for": sorted(AGENT_WORK["remote_for"])}
    for key, names in known.items():
        at, value = "%s.%s" % (path, key), section.get(key, [])
        if not isinstance(value, list) or not all(isinstance(v, str) and v for v in value):
            errors.append(at + " must be a list of names")
            continue
        errors += ['%s: unknown name "%s"; known: %s' % (at, name, ", ".join(names)) for name in value if name not in names]
        errors += ["%s repeats %s" % (at, name) for name in sorted({n for n in value if value.count(n) > 1})]
        if key == "ci_lanes" and key in section:
            errors += ["%s must name %s: CI work in that lane always routes" % (at, lane)
                       for lane in AGENT_CI_LANES_KEPT if lane not in value]
    return errors


class Fleet:
    """The resolved config of one installation."""

    def __init__(self, routing, site, enrolled, defaults_data):
        self.routing = routing
        self.site = site
        self.enrolled = enrolled                    # {name: row} as site_config.enrolled gives it
        self.defaults = defaults_data
        self.lanes = tuple(defaults_data.get("lanes") or ())
        self.local_alias = (site.get("hosts") or {}).get("local_alias")
        # one fixed policy and host-list name for every outside runner: heavy's config names no plug
        self.providers = (OUTSIDE,)
        self.callers = sorted(plain(((routing.get("callers") or {}).get("hosts") or {})))
        self.machines = {name: self._machine(name, data) for name, data in plain(routing.get("machines") or {}).items()
                         if isinstance(data, dict)}
        self.projects = {name: self._project(name, row) for name, row in sorted(enrolled.items())}

    # ---- machines
    def _priority(self, name):
        tiers = self.routing.get("host_tiers") or []
        for index, tier in enumerate(tiers):
            if isinstance(tier, list) and name in tier:
                return index
        return len(tiers)

    def _machine(self, name, data):
        d = plain(self.defaults.get("machine") or {})
        get = lambda key: data.get(key, d.get(key))
        jobs = data.get("jobs") if isinstance(data.get("jobs"), dict) else {}
        platform = str(get("platform") or d.get("platform")).lower()
        roles = list(get("roles") or [])
        offers = sorted(set([platform] + roles + list(jobs.get("requirements_ok") or [])))
        cores = data.get("cores", d.get("cores"))
        return Machine(
            name=name, ssh_host=data.get("ssh_host") or name, platform=platform, backend=get("backend"),
            cores=cores, mem_gb=data.get("mem_gb", d.get("mem_gb")),
            roles=roles, offers=offers,
            priority=data["priority"] if _integer(data.get("priority")) else self._priority(name),
            disk_floor_gb=get("disk_floor_gb"), max_used_pct=get("max_used_pct"),
            lanes_off={k: list(v) for k, v in plain(jobs.get("lane_off") or {}).items()},
            enabled=get("enabled") is not False, caller=name in self.callers)

    def known_hosts(self):
        """Every name a host list may hold: machines, callers and the local alias."""
        names = set(self.machines) | set(self.callers)
        if self.local_alias:
            names.add(self.local_alias)
        return names

    def machine(self, name):
        if name not in self.machines:
            raise UnknownName('unknown machine "%s"; known machines: %s (add it to routing.json machines)'
                              % (name, ", ".join(sorted(self.machines)) or "none"))
        return self.machines[name]

    def roles(self):
        return sorted({role for m in self.machines.values() for role in m.roles})

    # ---- projects
    def _project(self, name, row):
        resources = {}
        stage_defaults = plain(self.defaults.get("stages") or {})
        base = plain(self.defaults.get("stage") or {})
        for lane in self.lanes:
            merged = {**base, **plain(stage_defaults.get(lane) or {}), **(row["resources"].get(lane) or {})}
            resources[lane] = Stage(**{k: merged[k] for k in STAGE_FIELDS if k in merged})
        return Project(name=name, github=row["github"], repo_key=repo_key(row["github"]), branch=row["branch"],
                       resources=resources)

    def project(self, name):
        if name in self.projects:
            return self.projects[name]
        for project in self.projects.values():
            if name in (project.github, project.repo_key):
                return project
        raise UnknownName('unknown project "%s"; known projects: %s (enroll it with pipeline/cli.py enroll)'
                          % (name, ", ".join(sorted(self.projects)) or "none"))

    def stage(self, project, lane):
        if lane not in self.lanes:
            raise UnknownName('unknown pipeline part "%s"; known: %s' % (lane, ", ".join(self.lanes)))
        return self.project(project).resources[lane]

    def stage_machines(self, project, lane):
        """The machines that may take this part of this project: enabled, and the lane open for the repo."""
        p = self.project(project)
        return [m.name for m in sorted(self.machines.values(), key=lambda m: (m.priority, m.name))
                if m.enabled and m.lane_open(p.repo_key, lane)]

    def stage_today(self, project, lane):
        """Where today's routing config sets this part's resources (for the `stage` view and the docs)."""
        return {
            "machines": self.stage_machines(project, lane),
            "cpu_reservation_defaults": plain((self.routing.get("cpu_reservations") or {}).get("defaults") or {}),
        }

    # ---- validation
    def check(self):
        """-> a list of errors (empty = the config is valid)."""
        errors = []
        d = plain(self.defaults.get("machine") or {})
        platforms = set(self.defaults.get("platforms") or ())
        for name, data in plain(self.routing.get("machines") or {}).items():
            path = "routing.json machines.%s" % name
            if not isinstance(data, dict):
                errors.append(path + " must be an object")
                continue
            platform = str(data.get("platform") or d.get("platform")).lower()
            if platforms and platform not in platforms:
                errors.append("%s.platform must be one of %s, not %r" % (path, ", ".join(sorted(platforms)), platform))
            _number(data.get("cores"), path + ".cores", errors, allow_measure=True, integer=True)
            _number(data.get("mem_gb"), path + ".mem_gb", errors, allow_measure=True)
            _number(data.get("disk_floor_gb"), path + ".disk_floor_gb", errors)
            _strings(data.get("roles", []), path + ".roles", errors)
            if "enabled" in data and not isinstance(data["enabled"], bool):
                errors.append(path + ".enabled must be true or false")
            _percent(data.get("max_used_pct"), path + ".max_used_pct", errors)
            if "priority" in data and not _integer(data["priority"]):
                errors.append(path + ".priority must be an integer")
            lane_off = ((data.get("jobs") or {}).get("lane_off") or {})
            for repo, lanes in plain(lane_off).items():
                for lane in lanes or ():
                    if lane not in self.lanes:
                        errors.append('%s.jobs.lane_off.%s: unknown lane "%s"; known: %s' % (path, repo, lane, ", ".join(self.lanes)))
        if "local_fallback" in self.routing and not isinstance(self.routing["local_fallback"], bool):
            errors.append("routing.json local_fallback must be true or false")
        errors += check_agent_work(self.routing, self.lanes)
        errors += self.check_names()
        errors += self.check_projects()
        errors += self.check_provider_defaults()
        return errors

    def check_provider_defaults(self):
        errors = []
        project = self.defaults.get("project") or {}
        defaults = project.get("provider_lanes", {})
        check_provider_lanes(defaults, "defaults.json project.provider_lanes", self.lanes, errors)
        if "provider_lanes" in project and isinstance(defaults, dict):
            for lane in self.lanes:
                if lane not in defaults:
                    errors.append("defaults.json project.provider_lanes needs " + lane)
        return errors

    def host_references(self):
        """(path, name) for every host name that routing.json and site.json use outside machines."""
        r, out = self.routing, []

        def add(path, values):
            if isinstance(values, str):
                values = [values]
            for value in values or ():
                if isinstance(value, str):
                    out.append((path, value))

        def keys(path, node):
            add(path, sorted(plain(node)) if isinstance(node, dict) else [])

        add("routing.json host_tiers", [h for tier in r.get("host_tiers") or () if isinstance(tier, list) for h in tier])
        for cls, data in plain(r.get("classes") or {}).items():
            add("routing.json classes.%s.prefer" % cls, (data or {}).get("prefer"))
        for section in ("land_dry", "gate_probe_recovery", "mini_alerts"):
            add("routing.json %s.hosts" % section, (r.get(section) or {}).get("hosts"))
        add("routing.json gate_probe_recovery.caller", (r.get("gate_probe_recovery") or {}).get("caller"))
        add("routing.json never_use_hosts", r.get("never_use_hosts"))
        add("routing.json actions_runners.local_hosts", (r.get("actions_runners") or {}).get("local_hosts"))
        add("routing.json actions_runners.excluded_hosts", (r.get("actions_runners") or {}).get("excluded_hosts"))
        add("routing.json cleanup.release_lane_exclude_hosts", (r.get("cleanup") or {}).get("release_lane_exclude_hosts"))
        keys("routing.json disk_gate.cache_s_by_host", (r.get("disk_gate") or {}).get("cache_s_by_host"))
        keys("routing.json headroom.disk_floor_gb", (r.get("headroom") or {}).get("disk_floor_gb"))
        keys("routing.json mini_alerts.disk_volumes", (r.get("mini_alerts") or {}).get("disk_volumes"))
        for name, data in plain(r.get("machines") or {}).items():
            add("routing.json machines.%s.home.callers" % name, ((data or {}).get("home") or {}).get("callers"))
        for name, entry in plain((r.get("callers") or {}).get("hosts") or {}).items():
            sets = (entry or {}).get("set") or {}
            keys("routing.json callers.hosts.%s.set.machines" % name, sets.get("machines"))
            add("routing.json callers.hosts.%s.set.mini_alerts.hosts" % name, (sets.get("mini_alerts") or {}).get("hosts"))
            add("routing.json callers.hosts.%s.never_use_hosts_add" % name, (entry or {}).get("never_use_hosts_add"))
        for i, profile in enumerate(r.get("e2e_profiles") or ()):
            if isinstance(profile, dict) and profile.get("services_host"):
                add("routing.json e2e_profiles[%d].services_host" % i, profile["services_host"])
        hosts = plain(self.site.get("hosts") or {})
        for key, value in hosts.items():
            if key != "local_alias":
                add("site.json hosts." + key, value)
        remote = plain(self.site.get("remote") or {})
        add("site.json remote.legacy_caller", remote.get("legacy_caller"))
        add("site.json remote.batch_runner_hosts", remote.get("batch_runner_hosts"))
        add("site.json remote.sharp_bundled_libvips_hosts", remote.get("sharp_bundled_libvips_hosts"))
        return out

    def check_names(self):
        known = self.known_hosts()
        return ['unknown machine "%s" in %s; known: %s' % (name, path, ", ".join(sorted(known)))
                for path, name in self.host_references() if name not in known]

    def check_projects(self):
        errors = []
        for name, row in sorted(self.enrolled.items()):
            for lane, stage in row["resources"].items():
                path = "site.json enrolled.%s.resources.%s" % (name, lane)
                if lane not in self.lanes:
                    errors.append('%s: unknown pipeline part "%s"; known: %s' % (path, lane, ", ".join(self.lanes)))
                else:
                    check_stage(stage, path, errors)
        for lane, stage in plain(self.defaults.get("stages") or {}).items():
            check_stage(stage, "defaults.json stages.%s" % lane, errors)
        return errors

    def stage_overrides(self):
        """{repo key: {lane: {field: value}}} of every stage field that differs from the measured rule (not None).
        Empty for an installation that sets no resources."""
        out = {}
        for p in self.projects.values():
            for lane, stage in p.resources.items():
                set_fields = {k: v for k, v in asdict(stage).items() if v is not None}
                if set_fields:
                    out.setdefault(p.repo_key, {})[lane] = set_fields
        return out


def load(routing=None, site=None, defaults_data=None):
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
        raise ConfigError(error.args[0])
    if defaults_data is None:
        defaults_data = defaults()
    return Fleet(routing, site, enrolled, defaults_data)


def apply_stages(cfg, fleet=None):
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
    provider_lanes = (fleet.defaults.get("project") or {}).get("provider_lanes", {})
    cfg["provider_project_policy"] = {provider: {"lanes": provider_lanes} for provider in fleet.providers}
    for key, value in (("merge_batch_rules", merge_batch_rules(projects)), ("stage_resources", fleet.stage_overrides())):
        if value:
            cfg[key] = value
    return cfg


def _view(obj):
    return asdict(obj)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="fleet_config", description=__doc__.split("\n")[0])
    parser.add_argument("--json", action="store_true", help="machine-readable output")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("check", help="validate machines, host names and projects")
    sub.add_parser("machines", help="the resolved machines")
    sub.add_parser("projects", help="the enrolled projects")
    stage = sub.add_parser("stage", help="the resources of one part of one project")
    stage.add_argument("project")
    stage.add_argument("part")
    args = parser.parse_args(argv)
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
            rows = [_view(m) for m in sorted(fleet.machines.values(), key=lambda m: (m.priority, m.name))]
            if args.json:
                print(json.dumps(rows, indent=2))
            else:
                for m in rows:
                    print("%-12s %-6s cores %-7s mem %-7s tier %d roles %s" % (
                        m["name"], m["platform"], m["cores"], m["mem_gb"], m["priority"], ",".join(m["roles"])))
            return 0
        if args.command == "projects":
            rows = [_view(p) for p in fleet.projects.values()]
            if args.json:
                print(json.dumps(rows, indent=2))
            else:
                for p in rows:
                    print("%-12s %s %s" % (p["name"], p["github"], p["branch"]))
            return 0
        if args.command == "stage":
            row = {"project": args.project, "part": args.part, "settings": _view(fleet.stage(args.project, args.part)),
                   "today": fleet.stage_today(args.project, args.part)}
            print(json.dumps(row, indent=2))
            return 0
    except ConfigError as error:
        print("fleet_config: " + str(error), file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
