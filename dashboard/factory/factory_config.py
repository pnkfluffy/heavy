"""The Factory settings, derived from the site file, the routing machines and the enrolled projects."""

import colorsys
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime
from itertools import count
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
SAMPLE = os.environ.get("CIF_SAMPLE") == "1"
if SAMPLE:
    os.environ["COMPUTE_SITE_CONFIG"] = str(ROOT / "config" / "site.example.json")
    # The sample has no gate of its own, and reads no state of this machine: the Gate and Logs tabs (live_logs.py,
    # gate_stats.py) get a state folder that is never there, so they show no verdict and no log of this home's gate.
    os.environ["PR_GATE_STATE_DIR"] = str(ROOT / "examples" / "demo" / "no-gate-state")
sys.path.insert(0, str(ROOT / "router"))
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)
try:
    import agent_hooks
    import fleet_config
    import site_config
finally:
    sys.path.pop(0)


def routing_file(own):
    """The routing.json that the Factory shows: the template for the sample fleet (CIF_SAMPLE, which also reads the
    site template), else own (config/routing.json of this checkout or release) when it exists, else the one heavy
    reads (fleet_config.routing_path: an installed system.json alone counts), else the template."""
    if SAMPLE:
        return SITE / "routing.example.json"
    return own if own.is_file() else Path(fleet_config.routing_path())


def local_zone(link=Path("/etc/localtime")):
    """The host's time zone: the zone file /etc/localtime links to, UTC when it names none."""
    parts = link.resolve().parts
    try:
        return ZoneInfo("/".join(parts[parts.index("zoneinfo") + 1:]))
    except (ValueError, KeyError):
        return ZoneInfo("UTC")


TIME_ZONE = local_zone()
CLOCK = {"zone": TIME_ZONE.key, "label": datetime.now(TIME_ZONE).tzname()}


def local_time(timestamp):
    return datetime.fromtimestamp(timestamp, TIME_ZONE)

SITE = ROOT / "config"
HOME = Path(site_config.REAL_HOME)
SITE_AGENT_HOME = Path(site_config.home_path("paths.gate_home"))
AGENT_HOME = Path(os.environ.get("CIF_AGENT_HOME", SITE_AGENT_HOME))


def listen_host():
    return os.environ.get("CIF_BIND") or site_config.get("dashboard.bind", None) or "127.0.0.1"


def agent_path(path):
    path = Path(path)
    if path.is_relative_to(SITE_AGENT_HOME):
        return AGENT_HOME / path.relative_to(SITE_AGENT_HOME)
    return AGENT_HOME / path


# The Factory reads Actions runs of these two projects through their own adapters (server.py gh_repo, landings).
ACTIONS = {T("{app}"): {"batch": "batch-kit.yml", "link_runs": True, "release_environment": "ci-kit-release-head"},
           T("{web}"): {"batch": "full-suite.yml", "green_branch": "green"}}


def project_file(row):
    """The project's version 2 .ci/factory.json at origin/<branch> of its controller checkout, {} when unreadable or
    for the sample fleet, whose template projects have no checkout of their own."""
    if SAMPLE:
        return {}
    env = None
    if (os.environ.get("HEAVY_HOME") or "").strip():
        env = {**os.environ, "HOME": str(HOME), "XDG_CONFIG_HOME": str(HOME / ".config")}
    try:
        text = subprocess.run(["git", "-C", row["checkout"], "show", "origin/%s:.ci/factory.json" % row["branch"]],
                              env=env, capture_output=True, text=True, timeout=10).stdout
        data = json.loads(text)
    except (OSError, ValueError, subprocess.SubprocessError):
        return {}
    return data if isinstance(data, dict) and data.get("version") == 2 else {}


def load_projects(enrolled):
    projects = {}
    for name, row in enrolled.items():
        data = project_file(row)
        kind = data.get("type") if data.get("type") in ("batch", "direct") else row["type"]
        projects[name] = dict(ACTIONS.get(name, {}), github=row["github"], branch=row["branch"],
                              checkout=row["checkout"], type=kind, state=row.get("state"), verified=row.get("verified"),
                              name=(data.get("owner") or {}).get("name"),
                              engine_batch=name not in ACTIONS and bool(row.get("state"))
                              and os.path.isdir(os.path.join(row["state"], "batches")))
    return projects


def project_name(project_id, row):
    name = row.get("name")
    if not isinstance(name, str) or not name.strip():
        return re.sub(r"[-_]+", " ", project_id).title()
    return name


def project_palette(projects):
    colors, used, steps = {}, set(), count()
    for line in projects:
        for _ in range(360):
            step = next(steps)
            hue = (42 + step * 137.507764) % 360
            lightness = .76 + .02 * ((step // 64) % 3)
            rgb = colorsys.hls_to_rgb(hue / 360, lightness, .58)
            color = "#" + "".join(f"{round(channel * 255):02x}" for channel in rgb)
            if 72 <= hue <= 336 and color not in used:
                break
        colors[line] = color
        used.add(color)
    return colors


def gate_job_labels(gate_repos, projects):
    """{project: name} of the projects whose PR gate jobs (task cr-pr-gate-*) get the project's name as their label:
    every repository the gate serves except the first, this router's own."""
    return {row["project"]: project_name(row["project"], projects.get(row["project"], {}))
            for row in list(gate_repos.values())[1:]}


def gate_default_repo():
    """The repository whose gate state is at the top of the gate's state folder: the first one the gate serves."""
    return next(iter(site_config.gate_repos()), "")


PROJECTS = load_projects(site_config.enrolled())
GATE_JOB_LABELS = gate_job_labels(site_config.gate_repos(), PROJECTS)
NAMES_EVERY = 300   # seconds between re-reads of each project's .ci/factory.json name (one git show per project)


def site_stamp():
    """(path, (mtime_ns, size) of the site file in use and of the system file beside it): a change means the
    enrollment may have changed. A fleet with only a system file has no site file (None)."""
    path = site_config.source()
    beside = site_config.system().sibling(path)
    return path, site_config.stamp_of(path), beside and site_config.stamp_of(beside)


_READ = {"stamp": site_stamp(), "at": time.time()}


def reload_projects(now):
    """Follow a site.json edit at once and a .ci/factory.json rename within NAMES_EVERY, without a restart; otherwise
    one stat. True when PROJECTS changed."""
    global PROJECTS, GATE_JOB_LABELS
    stamp = site_stamp()
    if stamp == _READ["stamp"] and now - _READ["at"] < NAMES_EVERY:
        return False
    _READ.update(stamp=stamp, at=now)
    projects = load_projects(site_config.enrolled())
    if projects == PROJECTS:
        return False
    PROJECTS, GATE_JOB_LABELS = projects, gate_job_labels(site_config.gate_repos(), projects)
    return True


def pr_source_key(repo, branch):
    return f"{repo.lower()}:{branch}"


def pr_sources(project):
    return {pr_source_key(project["github"], project["branch"]): (project["github"], project["branch"])}


def batches(projects):
    return [(name, project["github"], project["batch"]) for name, project in projects.items()
            if project.get("github") and project.get("batch")]


ROUTING = (ROOT.parent.parent / "current/config/routing.json" if ROOT.parent.name == "releases" and not SAMPLE
           else routing_file(SITE / "routing.json"))
SHIPPED_ROUTING = site_config.system().read_routing(str(routing_file(SITE / "routing.json")))
HOME_HOST = site_config.get("hosts.agent_home")
HOST_ORDER = site_config.get("dashboard.host_order", None) or []


def configured_rented_host(outside):
    """The outside runner's host id: outside_runners.lease_id when the site registers a plug of that name
    (outside_runners.plugs, the system file's enabled plugs), else None."""
    lease = outside.get("lease_id")
    return lease if isinstance(lease, str) and lease and (outside.get("plugs") or {}).get(lease) else None


RENTED_HOST = configured_rented_host(site_config.get("outside_runners", {}))
# The rented boxes' tile: a sailboat drawn on the deck point (fractions of the view box).
RENTED_ICON = {"viewbox": [0.0, 0.0, 497.985, 462.094], "deck": [0.5, 0.875], "path": (
    "M490.123 361.461C494.464 361.461 497.985 364.978 497.985 369.323V403.916C497.985 408.256 494.464 411.777 490.123 "
    "411.777H473.317C468.941 411.777 465.396 415.327 465.396 419.699V454.232C465.396 458.573 461.875 462.094 457.534 "
    "462.094H84.3579C83.1446 462.094 81.9773 461.511 81.2263 460.558C52.4607 424.054 51.9691 423.595 7.86426 "
    "411.777C3.67043 410.653 0 408.256 0 403.916V369.323C0 364.978 3.52235 361.461 7.86426 361.461H490.123ZM234.167 "
    "4.81756C238.589 -2.56834 249.679 -1.18229 252.148 7.06463L321.938 240.22L244.366 338.334H51.9617C44.2696 "
    "338.334 39.5154 329.947 43.4665 323.347L234.167 4.81756ZM453.056 132.260C451.192 124.166 440.791 121.826 "
    "435.640 128.341L282.295 322.292C277.163 328.784 281.786 338.334 290.063 338.334H488.080C494.445 338.334 "
    "499.157 332.414 497.728 326.210L453.056 132.260Z")}


def display_hosts(routing, home, rented, shown):
    """[(id, name, machines-page id)]: the routing machines, the agent home and the rented boxes. A host is named by
    its id and has machines-page stats under its id unless the site's dashboard.hosts says otherwise. No rented row
    when rented is None (the site has no connected outside runner)."""
    rows = []
    for host in dict.fromkeys((*(routing.get("machines") or {}), home)):
        own = shown.get(host) or {}
        rows.append((host, own.get("name", host), own.get("stats", host)))
    return rows + ([(rented, rented[:1].upper() + rented[1:], None)] if rented else [])


HOSTS = display_hosts(SHIPPED_ROUTING, HOME_HOST, RENTED_HOST, site_config.get("dashboard.hosts", {}))
HOST_NAMES = {host: name for host, name, _ in HOSTS}
HOST_ICONS = {RENTED_HOST: RENTED_ICON} if RENTED_HOST else {}

CIQ = HOME / ".local/share/ciq"
HEAVY = HOME / ".local/share/compute-router"
GATE_ROOT = Path(os.environ.get("PR_GATE_STATE_DIR", HOME / ".local/share/cr-pr-gate"))
GATE_REPO = (site_config.get("deploy.origin") or "").removeprefix("https://github.com/").removesuffix(".git").replace("/", "__")
# The land kit's own folders: its queue sits next to the kit in the worker scratch and its proofs are named after the
# app's controller checkout (the land kit's land.py LAND_HOME, LAND_K).
APP = PROJECTS.get(T("{app}"))
AGENT_SCRATCH = agent_path(site_config.home_path("paths.agent_scratch"))
LANDING_PROOFS = AGENT_SCRATCH.parent / "proofs" / Path(APP["checkout"]).name if APP else None
LANDING_QUEUE = AGENT_SCRATCH / T("{agent}-9e/land2") if APP else None
TASK_STORE = AGENT_HOME / agent_hooks.store() if agent_hooks.store() else None
CLOSURE_SOURCE = site_config.get("dashboard.closure_source")
WEB = PROJECTS.get(T("{web}"), {})
WEB_LAND = AGENT_HOME / T(".local/state/{web-site}/land") if WEB else None
WEB_CHECKOUT = agent_path(WEB["checkout"]) if WEB else None
WATCHER_STATE = agent_path(site_config.home_path("dashboard.watcher_state"))
WEB_FAILURE_OWNERS = WATCHER_STATE / T("ci-health.json.{web}-failures.json") if WEB else None


def run_urls(projects):
    return {line: f"https://github.com/{project['github']}/actions/runs/"
            for line, project in projects.items() if project.get("github") and project.get("link_runs")}
