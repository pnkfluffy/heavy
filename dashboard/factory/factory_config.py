"""The Factory settings, derived from the site file, the routing machines and the enrolled projects."""

from __future__ import annotations

import colorsys
import os
import re
import subprocess
import sys
import time
from collections.abc import Callable, Iterable, Mapping
from datetime import datetime
from itertools import count
from pathlib import Path
from typing import cast
from zoneinfo import ZoneInfo

from model import Obj, Row, loads, obj, raw, record, text

ROOT = Path(__file__).resolve().parents[2]
SAMPLE = os.environ.get("CIF_SAMPLE") == "1"
if SAMPLE:
    os.environ["COMPUTE_SITE_CONFIG"] = str(ROOT / "config" / "site.example.json")
    os.environ["PR_GATE_STATE_DIR"] = str(ROOT / "examples" / "demo" / "no-gate-state")
sys.path.insert(0, str(ROOT / "router"))
try:
    import agent_hooks
    import fleet_config
    import site_config as site_config
    from site_names import T
finally:
    sys.path.pop(0)
sys.path.append(str(ROOT / "router"))
site_config.allow_unknown()


def routing_file(own: Path) -> Path:
    """Prefer this checkout's routing file, then the installed file or template."""
    if SAMPLE:
        return SITE / "routing.example.json"
    return own if own.is_file() else Path(cast(str, fleet_config.routing_path()))


LOCALTIME = Path("/etc/localtime")


def local_zone(link: Path = LOCALTIME) -> ZoneInfo:
    parts = link.resolve().parts
    try:
        return ZoneInfo("/".join(parts[parts.index("zoneinfo") + 1:]))
    except (ValueError, KeyError):
        return ZoneInfo("UTC")


TIME_ZONE = local_zone()
CLOCK = {"zone": TIME_ZONE.key, "label": datetime.now(TIME_ZONE).tzname()}


def local_time(timestamp: float) -> datetime:
    return datetime.fromtimestamp(timestamp, TIME_ZONE)

SITE = ROOT / "config"
HOME = Path(site_config.REAL_HOME)
_setting = site_config.get
_enrolled = cast("Callable[[], dict[str, Obj]]", site_config.enrolled)
SITE_AGENT_HOME = Path(site_config.home_path("paths.gate_home"))
AGENT_HOME = Path(os.environ.get("CIF_AGENT_HOME", SITE_AGENT_HOME))


def listen_host() -> str:
    return os.environ.get("CIF_BIND") or text(_setting("dashboard.bind", None)) or "127.0.0.1"


def agent_path(path: str | Path) -> Path:
    p = Path(path)
    return AGENT_HOME / (p.relative_to(SITE_AGENT_HOME) if p.is_relative_to(SITE_AGENT_HOME) else p)


# The Factory reads Actions runs of these two projects through their own adapters (server.py gh_repo, landings).
ACTIONS: dict[str, Row] = {T("{app}"): {"batch": "batch-kit.yml", "link_runs": True, "release_environment": "ci-kit-release-head"},
           T("{web}"): {"batch": "full-suite.yml", "green_branch": "green"}}


def project_file(row: Obj) -> Obj:
    if SAMPLE:
        return {}
    env = None
    if os.environ.get("HEAVY_HOME", "").strip():
        env = {**os.environ, "HOME": str(HOME), "XDG_CONFIG_HOME": str(HOME / ".config")}
    try:
        result = subprocess.run(["git", "-C", cast(str, row["checkout"]), "show", f"origin/{row['branch']}:.ci/factory.json"],
                                env=env, capture_output=True, text=True, timeout=10)
        data = obj(loads(result.stdout))
    except (OSError, ValueError, subprocess.SubprocessError):
        return {}
    return data if data.get("version") == 2 else {}


def load_projects(enrolled: Mapping[str, Obj]) -> dict[str, Obj]:
    projects: dict[str, Obj] = {}
    for name, row in enrolled.items():
        data = project_file(row)
        kind, state = data.get("type"), row.get("state")
        projects[name] = dict(ACTIONS.get(name, {}), github=row["github"], branch=row["branch"],
                              checkout=row["checkout"], type=kind if kind in ("batch", "direct") else row["type"],
                              state=state, verified=row.get("verified"), name=record(data, "owner").get("name"),
                              engine_batch=name not in ACTIONS and bool(state)
                              and os.path.isdir(os.path.join(cast("str | Path", state), "batches")))
    return projects


def project_name(project_id: str, row: Obj) -> str:
    name = row.get("name")
    return name if isinstance(name, str) and name.strip() else re.sub(r"[-_]+", " ", project_id).title()


def project_palette(projects: Iterable[str]) -> dict[str, str]:
    colors: dict[str, str] = {}
    used: set[str] = set()
    steps = count()
    for line in projects:
        color = ""
        for _ in range(360):
            step = next(steps)
            hue = (42 + step * 137.507764) % 360
            rgb = colorsys.hls_to_rgb(hue / 360, .76 + .02 * ((step // 64) % 3), .58)
            color = "#" + "".join(f"{round(channel * 255):02x}" for channel in rgb)
            if 72 <= hue <= 336 and color not in used:
                break
        colors[line] = color
        used.add(color)
    return colors


def gate_job_labels(gate_repos: Mapping[str, Obj], projects: Mapping[str, Obj]) -> dict[str, str]:
    names = (cast(str, row["project"]) for row in list(gate_repos.values())[1:])
    return {name: project_name(name, projects.get(name, {})) for name in names}


PROJECTS: Mapping[str, Obj] = load_projects(_enrolled())
GATE_JOB_LABELS: dict[str, str] = gate_job_labels(site_config.gate_repos(), PROJECTS)
NAMES_EVERY = 300   # seconds between re-reads of each project's .ci/factory.json name (one git show per project)


def site_stamp() -> tuple[str | None, tuple[int, int] | None, tuple[int, int] | None]:
    path = site_config.source()
    beside = site_config.system().sibling(path)
    return path, site_config.stamp_of(path), site_config.stamp_of(beside) if beside else None


_READ: dict[str, object] = {"stamp": site_stamp(), "at": time.time()}


def reload_projects(now: float) -> bool:
    """Reload after a site edit or when project names need a fresh read."""
    stamp = site_stamp()
    if stamp == _READ["stamp"] and now - cast(float, _READ["at"]) < NAMES_EVERY:
        return False
    _READ.update(stamp=stamp, at=now)
    projects = load_projects(_enrolled())
    if projects == PROJECTS:
        return False
    globals().update(PROJECTS=projects, GATE_JOB_LABELS=gate_job_labels(site_config.gate_repos(), projects))
    return True


def pr_source_key(repo: str, branch: str) -> str:
    return f"{repo.lower()}:{branch}"


def pr_sources(project: Obj) -> dict[str, tuple[str, str]]:
    repo, branch = cast(str, project["github"]), cast(str, project["branch"])
    return {pr_source_key(repo, branch): (repo, branch)}


def batches(projects: Mapping[str, Obj]) -> list[tuple[str, str, str]]:
    return [(name, cast(str, project["github"]), cast(str, project["batch"])) for name, project in projects.items()
            if project.get("github") and project.get("batch")]


ROUTING = (ROOT.parent.parent / "current/config/routing.json" if ROOT.parent.name == "releases" and not SAMPLE
           else routing_file(SITE / "routing.json"))
def read_routing(path: str) -> Obj:
    return site_config.system().read_routing(path)


SHIPPED_ROUTING = read_routing(str(routing_file(SITE / "routing.json")))
HOME_HOST = cast(str, _setting("hosts.agent_home"))
HOST_ORDER = cast("list[str]", _setting("dashboard.host_order", None) or [])


def configured_rented_host(outside: Obj) -> str | None:
    """Use the lease ID only when it names an enabled plug."""
    lease = outside.get("lease_id")
    return lease if isinstance(lease, str) and lease and record(outside, "plugs").get(lease) else None


RENTED_HOST = configured_rented_host(obj(_setting("outside_runners", {})))
RENTED_ICON = {"size": [498, 462], "deck": [40, 480, 362, 0.28], "parts": [
    [0, 1, [[490, 362], [498, 369], [498, 404], [490, 412], [473, 412], [465, 420], [465, 454], [458, 462], [84, 462],
            [81, 461], [69, 445], [59, 434], [50, 427], [40, 422], [27, 417], [8, 412], [0, 404], [0, 369], [8, 362]]],
    [0.6, 0.8, [[234, 5], [252, 7], [322, 240], [244, 338], [52, 338], [44, 323]]],
    [0.6, 0.8, [[453, 132], [436, 128], [282, 322], [290, 338], [488, 338], [498, 326]]]]}


def display_hosts(routing: Obj, home: str, rented: str | None, shown: Obj) -> list[tuple[str, str, str | None]]:
    hosts = dict.fromkeys((*record(routing, "machines"), home))
    placements = cast("Mapping[str, Mapping[str, str | None]]", shown)
    rows = [(host, cast(str, own.get("name", host)), own.get("stats", host))
            for host in hosts for own in (placements.get(host) or {},)]
    return rows + ([(rented, rented[:1].upper() + rented[1:], None)] if rented else [])


HOSTS: list[tuple[str, str, str | None]] = display_hosts(SHIPPED_ROUTING, HOME_HOST, RENTED_HOST, obj(_setting("dashboard.hosts", {})))
HOST_NAMES: dict[str, str] = {host: name for host, name, _ in HOSTS}
HOST_ICONS: Row = {RENTED_HOST: raw(RENTED_ICON)} if RENTED_HOST else {}

CIQ = HOME / ".local/share/ciq"
HEAVY = HOME / ".local/share/compute-router"
GATE_ROOT = Path(os.environ.get("PR_GATE_STATE_DIR", HOME / ".local/share/cr-pr-gate"))
GATE_REPO_SLUG: str = text(_setting("deploy.origin")).removeprefix("https://github.com/").removesuffix(".git")
GATE_REPO: str = GATE_REPO_SLUG.replace("/", "__")
FLAKE_LEDGER: Path | None = None if SAMPLE else Path(
    os.environ.get("CIF_FLAKE_LEDGER", str(HOME / ".local/state/ciq-goal-watch/escape-ledger.json"))
)
# The land kit's own folders: its queue sits next to the kit in the worker scratch and its proofs are named after the
# controller checkout.
APP = PROJECTS.get(T("{app}"))
AGENT_SCRATCH = agent_path(site_config.home_path("paths.agent_scratch"))
LANDING_PROOFS = AGENT_SCRATCH.parent / "proofs" / Path(cast(str, APP["checkout"])).name if APP else None
LANDING_QUEUE = AGENT_SCRATCH / T("{agent}-9e/land2") if APP else None
_store = agent_hooks.store()
TASK_STORE = AGENT_HOME / _store if _store else None
CLOSURE_SOURCE: object = _setting("dashboard.closure_source")
WEB: Obj = PROJECTS.get(T("{web}"), {})
WEB_LAND = AGENT_HOME / T(".local/state/{web-site}/land") if WEB else None
WEB_CHECKOUT = agent_path(cast(str, WEB["checkout"])) if WEB else None
WATCHER_STATE = agent_path(site_config.home_path("dashboard.watcher_state"))
WEB_FAILURE_OWNERS = WATCHER_STATE / T("ci-health.json.{web}-failures.json") if WEB else None


def run_urls(projects: Mapping[str, Obj]) -> dict[str, str]:
    return {line: f"https://github.com/{project['github']}/actions/runs/"
            for line, project in projects.items() if project.get("github") and project.get("link_runs")}
