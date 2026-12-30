"""Site settings: the values that describe one installation (hosts, paths, project names, repository URLs).

The code keeps no private value of an installation. It reads them from one JSON file, `site.json`:

1. the file named by COMPUTE_SITE_CONFIG (a caller's file: not read for settings a caller must not steer, such as
   outside_runners);
2. `config/site.json` beside this module's release or checkout (`<release>/router/..` -> `<release>/config`);
3. `~/.config/compute/site.json` under the Heavy home (the live config folder).

A site file that is absent but has a system file beside it (`~/.config/compute/system.json`, or `config/system.json`
of a checkout) reads as the neutral site of that system file (system_config.builtin_site).

The system file beside the site file (router/system_config.py) adds the keys it owns: the enrollment, the pushers,
the agent home, the plugs, the control plane slice and the kit seals.

`config/site.example.json` is the committed template with neutral values. Without a site file the loader uses
the template, so a new checkout runs its tests. `get("a.b")` returns one value; a missing key is an error, so a
template and a site file cannot drift without a test failure (tests/test_site_config.py).
"""
import importlib.util
import math
import os
import sys
from collections.abc import Callable, Iterable, Mapping
from functools import cache
from importlib.machinery import SourceFileLoader
from typing import Optional, Protocol, TypedDict, Union, cast

Settings = dict[str, object]
FileStamp = tuple[int, int, int, int, int]
Stamp = Optional[FileStamp]
Enrollment = TypedDict("Enrollment", {"github": str, "repo_id": int, "branch": str, "gate_branches": list[str],
    "gate": str, "type": str, "resources": dict[str, Settings], "handback": Optional[Settings], "verified": Optional[str],
    "checkout": str, "state": str})


class SystemFiles(Protocol):
    ALLOW_UNKNOWN: bool
    NAME: str
    Invalid: type[ValueError]
    def check_schema(self, system: object, /) -> list[str]: ...
    def cli_error(self, error: object, fix: str = ..., *, code: int = ...) -> int: ...
    def read_json(self, path: str, /) -> object: ...
    def read_routing(self, path: str, /) -> Settings: ...
    def installed_first(self, installed: str, /, *others: Optional[str]) -> Optional[str]: ...
    def first(self, paths: Iterable[str], /) -> Optional[str]: ...
    def file_stamp(self, path: str, /) -> FileStamp: ...
    def sibling(self, path: str, /) -> Optional[str]: ...
    def read_site(self, path: str, /, *, require_object: bool) -> Settings: ...
    def refuse_release(self, path: str, /) -> None: ...
    def write(self, path: str, edits: list[tuple[tuple[str, ...], object]], /) -> str: ...

NAME = "site.json"
EXAMPLE = "site.example.json"
ENV = "COMPUTE_SITE_CONFIG"


def resolve_home() -> str:
    path = os.path.join(os.path.dirname(os.path.realpath(__file__)), "remote", "heavy_home.py")
    spec = importlib.util.spec_from_file_location("site_heavy_home", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    cast(SourceFileLoader, spec.loader).exec_module(module)
    return cast(Callable[[], str], module.heavy_home)()


REAL_HOME = resolve_home()
TABLES = frozenset({"kit_seals", "dashboard.hosts", "remote.hold_file",
                    "unit_alerts.owners", "unit_alerts.allowed_exits"})

_MISSING = object()
_CACHE: dict[str, tuple[tuple[Stamp, Stamp, bool], Settings]] = {}
ALLOW_UNKNOWN = False
_LOGGED_UNKNOWN: set[tuple[str, tuple[str, ...]]] = set()


def allow_unknown(enabled: bool = True) -> None:
    """Let read-only observers ignore unknown config keys (logging one line) while keeping strict checks elsewhere."""
    globals()["ALLOW_UNKNOWN"] = enabled
    system().ALLOW_UNKNOWN = enabled


def _note_unknown(scope: str, unknown: list[str]) -> None:
    key = (scope, tuple(unknown))
    if key not in _LOGGED_UNKNOWN:
        _LOGGED_UNKNOWN.add(key)
        sys.stderr.write("config: ignoring unknown keys in %s: %s\n" % (scope, ", ".join(unknown)))


def number(value: object) -> bool:
    """A JSON number: an int or a finite float, never a bool."""
    return isinstance(value, int) and not isinstance(value, bool) or isinstance(value, float) and math.isfinite(value)


def repo_key(github: object) -> str:
    """"owner/repo" -> "owner__repo" (the key heavy uses for a repository)."""
    return str(github).replace("/", "__")


def candidates(caller: bool = True) -> list[str]:
    """The site files in search order, then the template beside this module. caller=False leaves out the file of
    COMPUTE_SITE_CONFIG."""
    config = os.path.join(os.path.dirname(os.path.dirname(os.path.realpath(__file__))), "config")
    override = os.environ.get(ENV) if caller else None
    return [*([override] if override else []), os.path.join(config, NAME),
            os.path.join(REAL_HOME, ".config", "compute", NAME), os.path.join(config, EXAMPLE)]


def source(caller: bool = True) -> str:
    """The path of the site file in use (caller=False: the release or home file, never COMPUTE_SITE_CONFIG): the
    first file, else the first absent one with a system file beside it, else the template."""
    paths = candidates(caller)
    if found := system().first(paths[:-1]) or (paths[-1] if os.path.isfile(paths[-1]) else None):
        return found
    raise FileNotFoundError("no site settings: set %s or create config/%s from config/%s" % (ENV, NAME, EXAMPLE))


@cache
def system() -> SystemFiles:
    """router/system_config.py beside this file, loaded by path (deploy.py, cr_remote.py and the pipeline load this
    file by path, so the folder may not be on sys.path)."""
    spec = importlib.util.spec_from_file_location(
        "site_system_config", os.path.join(os.path.dirname(os.path.realpath(__file__)), "system_config.py"))
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    cast(SourceFileLoader, spec.loader).exec_module(module)
    return cast(SystemFiles, cast(object, module))


def stamp_of(path: str) -> Stamp:
    """Return None if the file vanishes between reads."""
    try:
        return system().file_stamp(path)
    except OSError:
        return None


def load(path: Optional[str] = None) -> Settings:
    """The site settings as a dict with the keys of the system file beside it, cached per path until the site or
    system file changes, so an edit takes effect on the next call without a restart. The stamp is taken
    before the read: a write during the read leaves a stale stamp, and the next call reads again."""
    path = path or source()
    beside = system().sibling(path)
    stamp = stamp_of(path), stamp_of(beside) if beside else None, ALLOW_UNKNOWN
    cached = _CACHE.get(path)
    if cached is None or cached[0] != stamp:
        cached = _CACHE[path] = (stamp, system().read_site(path, require_object=True))
    return cached[1]


def get(key: str, default: object = _MISSING, data: Optional[Mapping[str, object]] = None) -> object:
    """One value by dotted key ("hosts.agent_home"). A missing key raises KeyError unless a default is given."""
    node: object = load() if data is None else data
    for part in key.split("."):
        if not isinstance(node, dict) or part not in node:
            if default is _MISSING:
                raise KeyError("site setting %s is missing (%s)" % (key, source() if data is None else "data"))
            return default
        node = cast(Mapping[str, object], node)[part]
    return node


def home_path(key: str, data: Optional[Mapping[str, object]] = None) -> str:
    """A path setting: absolute as written, else relative to the Heavy home."""
    value = cast(str, get(key, data=data))
    return value if os.path.isabs(value) else os.path.join(REAL_HOME, value)


def gate_home(data: Optional[Mapping[str, object]] = None) -> str:
    """paths.gate_home: the HOME whose gh login and Git credentials the PR gate, the merge batch and history sync use."""
    return os.path.normpath(home_path("paths.gate_home", data))


def table(key: str, data: Optional[Mapping[str, object]] = None) -> Settings:
    """A settings object by dotted key, without its "_" note keys."""
    return {name: value for name, value in cast(Settings, get(key, data=data)).items() if not name.startswith("_")}


ROW_KEYS = {"github", "repo_id", "branch", "gate_branches", "checkout", "gate", "type", "resources", "handback", "verified"}
HANDBACK_KEYS = {"target", "adapter", "argv", "url", "headers", "cwd", "env", "reply", "timeout_s"}
PROJECT_TYPES = ("batch", "direct")
RESOURCE_PARTS = ("gate", "batch", "release", "work", "hotfix", "revert")
RESOURCE_NUMBERS = ("cpu_ask", "cpu_line_pct", "mem_ask_gib", "mem_limit_gib", "priority")


RowError = Callable[[str, str], ValueError]


def _identity(row: Settings, bad: RowError) -> tuple[str, int, str]:
    if missing := next((key for key in ("github", "repo_id", "branch") if key not in row), None):
        raise bad(missing, "is missing")
    if not isinstance(github := row["github"], str) or github.count("/") != 1 or " " in github:
        raise bad("github", "must be owner/repo")
    if not isinstance(repo_id := row["repo_id"], int) or isinstance(repo_id, bool) or repo_id <= 0:
        raise bad("repo_id", "must be the GitHub repository id")
    if not isinstance(branch := row["branch"], str) or not branch.strip():
        raise bad("branch", "must be a branch name")
    return github, repo_id, branch


def _row(name: str, value: object, data: Optional[Mapping[str, object]]) -> Enrollment:
    def bad(key: str, why: str) -> ValueError:
        return ValueError("site enrolled.%s.%s %s" % (name, key, why))

    if not isinstance(value, dict):
        raise ValueError("site enrolled.%s must be an object" % name)
    row = cast(Settings, value)
    unknown = sorted(key for key in row.keys() - ROW_KEYS if not key.startswith("_"))
    if unknown:
        if not ALLOW_UNKNOWN:
            raise bad(unknown[0], "is not an enrollment key (%s)" % ", ".join(sorted(ROW_KEYS)))
        _note_unknown("site enrolled." + name, unknown)
    github, repo_id, branch = _identity(row, bad)
    raw_sides = row.get("gate_branches", [])
    sides = cast(list[object], raw_sides)
    if not isinstance(raw_sides, list) or not all(isinstance(b, str) and b.strip() for b in sides) \
            or len(set(sides)) != len(sides) or branch in sides:
        raise bad("gate_branches", "must list other branch names, each once")
    gate = row.get("gate", "heavy")
    if gate not in ("heavy", "own"):
        raise bad("gate", 'must be "heavy" (the PR gate serves it) or "own" (its own tool gates it)')
    kind = row.get("type", "batch")
    if kind not in PROJECT_TYPES:
        raise bad("type", 'must be "batch" (a merge batch follows the merge) or "direct" (the merge goes to release)')
    resources = _resources(row.get("resources", {}), bad)
    checkout = row.get("checkout")
    if checkout is not None and (not isinstance(checkout, str) or not checkout.strip()):
        raise bad("checkout", "must be a path")
    route = row.get("handback")
    handback = _handback(route, bad) if route is not None else None
    verified = row.get("verified")
    if verified is not None and (not isinstance(verified, str) or not verified.startswith("refs/heads/")
                                 or verified[len("refs/heads/"):] in (branch, *sides)):
        raise bad("verified", "must be a refs/heads/ ref other than the branch and the gate branches")
    return {"github": github, "repo_id": repo_id, "branch": branch, "gate_branches": cast(list[str], sides), "gate": cast(str, gate),
            "type": cast(str, kind), "resources": resources, "handback": handback, "verified": verified,
            "checkout": os.path.join(REAL_HOME, checkout) if checkout else os.path.join(home_path("pipeline.checkouts", data), name),
            "state": os.path.join(home_path("pipeline.state_root", data), name)}


def _resources(value: object, bad: RowError) -> dict[str, Settings]:
    parts = cast(Settings, value)
    if not isinstance(value, dict) or parts.keys() - RESOURCE_PARTS or not all(
            isinstance(part, dict) and not cast(Settings, part).keys() - RESOURCE_NUMBERS and
            all(number(v) and cast(float, v) > 0 for v in cast(Settings, part).values()) for part in parts.values()):
        raise bad("resources", "maps pipeline parts to positive numbers (%s)" % ", ".join(RESOURCE_NUMBERS))
    return cast(dict[str, Settings], parts)


def _handback(value: object, bad: RowError) -> Settings:
    route = cast(Settings, value)
    if not isinstance(value, dict):
        raise bad("handback", "must be an object of %s" % ", ".join(sorted(HANDBACK_KEYS)))
    unknown = sorted(route.keys() - HANDBACK_KEYS)
    if unknown:
        if not ALLOW_UNKNOWN:
            raise bad("handback", "must be an object of %s" % ", ".join(sorted(HANDBACK_KEYS)))
        _note_unknown("site enrolled.handback", unknown)
    target = route.get("target")
    if not isinstance(target, str) or not target.strip() or "\n" in target:
        raise bad("handback.target", "must be a one-line target (a room, a topic, an address)")
    adapter = route.get("adapter")
    if adapter is not None and (not isinstance(adapter, str) or not adapter):
        raise bad("handback.adapter", "must be stdout, webhook, argv or a module name")
    argv = route.get("argv")
    if adapter == "argv" and (not isinstance(argv, list) or not argv or not all(isinstance(a, str) for a in cast(list[object], argv))):
        raise bad("handback.argv", "must be a non-empty list of strings with the argv adapter")
    if adapter == "webhook" and not str(route.get("url", "")).startswith(("http://", "https://")):
        raise bad("handback.url", "must be an http(s) URL with the webhook adapter")
    timeout = route.get("timeout_s", 20)
    if not isinstance(timeout, (int, float)) or isinstance(timeout, bool) or not 0 < timeout <= 600:
        raise bad("handback.timeout_s", "must be seconds, more than 0 and at most 600")
    return route


def enrolled(data: Optional[Mapping[str, object]] = None) -> dict[str, Enrollment]:
    """{project: row}: the enrollment, the one thing a site writes for a project. A row is the GitHub slug, the
    repository id (the gate's trust pin) and the branch whose .ci/factory.json is the project's config; gate_branches
    (the other branches the PR gate serves, each with its own project file; GitHub branch protection adds none), checkout,
    gate ("own" when the project's own tool gates it), type ("direct" when a merge goes straight to release, without a
    merge batch), verified (the ref its merge batch fast-forwards to a green tip) and resources only where the site
    differs from the default. Type "batch": Heavy's merge batch tests a project's landings after the merge."""
    rows: dict[str, Enrollment] = {}
    owners: dict[tuple[str, Union[str, int]], str] = {}
    for name, value in table("enrolled", data=data).items():
        row = rows[name] = _row(name, value, data)
        for key in (("repo_id", row["repo_id"]), ("repository", repo_key(row["github"]).lower())):
            if key in owners:
                raise ValueError("site enrolled.%s %s %s is also enrolled.%s: a repository is enrolled once"
                                 % (name, key[0], key[1], owners[key]))
            owners[key] = name
    return rows


def pushers(data: Optional[Mapping[str, object]] = None) -> list[str]:
    """The GitHub logins whose pushes and PRs the gate serves (one list for every enrolled repository)."""
    value = get("pushers", data=data)
    if not isinstance(value, list) or not all(isinstance(v, str) and v for v in cast(list[object], value)):
        raise ValueError("site pushers must be a list of GitHub logins")
    return list(cast(list[str], value))


def gate_publisher(data: Optional[Mapping[str, object]] = None) -> str:
    """The GitHub login that posts the PR gate's ci-cd/gate status (the gh login of paths.gate_home). A ci-cd/gate
    status by any other login does not count (router/gate_status.py). A missing value is a ValueError, as a bad one:
    the readers treat it as an unreadable gate."""
    value = get("gate_publisher", None, data=data)
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError("site gate_publisher must be the GitHub login that posts ci-cd/gate")
    return value


def gate_repos(data: Optional[Mapping[str, object]] = None) -> dict[str, Settings]:
    """{owner/repo: row with its project name} of the repositories that the PR gate serves: every enrolled project
    without gate "own". The repository that this router deploys from is first; the gate keeps the first one's state
    at the top of its state folder (gh-tools/pr_gate.py state_for_repo)."""
    rows = {row["github"].lower(): dict(row, project=name) for name, row in enrolled(data).items()
            if row["gate"] == "heavy"}
    origin = cast(str, get("deploy.origin", data=data)).lower().removesuffix(".git")
    return dict(sorted(rows.items(), key=lambda item: not origin.endswith("/" + item[0])))


def remote_subset(data: Optional[Mapping[str, object]] = None) -> Settings:
    """The settings that the remote runner (cr_remote.py) needs; heavy embeds them when it installs the runner."""
    return dict(table("remote", data=data), thin_task_prefix=get("projects.thin_task_prefix", data=data),
                local_alias=get("hosts.local_alias", data=data), local_agent=get("paths.local_agent", data=data),
                runner_pool=table("runner_pool", data=data))


def keys(node: Mapping[str, object], prefix: str = "") -> set[str]:
    """All dotted leaf keys of a settings dict ("_" keys are notes and are skipped). The entries of a TABLES section are
    site data, not settings: the template has the section, not its entries."""
    out: set[str] = set()
    for name, value in node.items():
        if name.startswith("_"):
            continue
        dotted = prefix + name
        if isinstance(value, dict) and value and dotted not in TABLES:
            out |= keys(cast(Settings, value), dotted + ".")
        else:
            out.add(dotted)
    return out
