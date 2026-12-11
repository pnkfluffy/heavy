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

NAME = "site.json"
EXAMPLE = "site.example.json"
ENV = "COMPUTE_SITE_CONFIG"


def resolve_home():
    path = os.path.join(os.path.dirname(os.path.realpath(__file__)), "remote", "heavy_home.py")
    spec = importlib.util.spec_from_file_location("site_heavy_home", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.heavy_home()


REAL_HOME = resolve_home()
# Sections whose entries are site data, not settings: the template has the section, not its entries.
TABLES = frozenset({"kit_seals", "dashboard.hosts"})

_MISSING = object()
_CACHE = {}
_SYSTEM = {}


def unique_keys(pairs):
    """A JSON object whose keys are all different: json.load would keep the last of a repeated key."""
    out = {}
    for key, value in pairs:
        if key in out:
            raise ValueError('repeated key "%s"' % key)
        out[key] = value
    return out


def number(value):
    """A JSON number: an int or a finite float, never a bool."""
    return isinstance(value, int) and not isinstance(value, bool) or isinstance(value, float) and math.isfinite(value)


def repo_key(github):
    """"owner/repo" -> "owner__repo" (the key heavy uses for a repository)."""
    return str(github).replace("/", "__")


def candidates(caller=True):
    """The site files in search order, then the template beside this module. caller=False leaves out the file of
    COMPUTE_SITE_CONFIG."""
    here = os.path.dirname(os.path.realpath(__file__))
    config = os.path.join(os.path.dirname(here), "config")
    out = []
    if caller and os.environ.get(ENV):
        out.append(os.environ[ENV])
    out += [os.path.join(config, NAME), os.path.join(REAL_HOME, ".config", "compute", NAME), os.path.join(config, EXAMPLE)]
    return out


def source(caller=True):
    """The path of the site file in use (caller=False: the release or home file, never COMPUTE_SITE_CONFIG): the
    first file, else the first absent one with a system file beside it, else the template."""
    paths = candidates(caller)
    found = system().first(paths[:-1]) or (paths[-1] if os.path.isfile(paths[-1]) else None)
    if found:
        return found
    raise FileNotFoundError("no site settings: set %s or create config/%s from config/%s" % (ENV, NAME, EXAMPLE))


def system():
    """router/system_config.py beside this file, loaded by path (deploy.py, cr_remote.py and the pipeline load this
    file by path, so the folder may not be on sys.path)."""
    if not _SYSTEM:
        spec = importlib.util.spec_from_file_location(
            "site_system_config", os.path.join(os.path.dirname(os.path.realpath(__file__)), "system_config.py"))
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        _SYSTEM["module"] = module
    return _SYSTEM["module"]


def stamp_of(path):
    if not os.path.exists(path):
        return None
    stat = os.stat(path)
    return stat.st_mtime_ns, stat.st_size


def load(path=None):
    """The site settings as a dict with the keys of the system file beside it, cached per path until the site or
    system file's mtime or size changes, so an edit takes effect on the next call without a restart."""
    path = path or source()
    beside = system().sibling(path)
    stamp = (stamp_of(path), beside and stamp_of(beside))
    cached = _CACHE.get(path)
    if cached is None or cached[0] != stamp:
        if os.path.isfile(path):
            data = system().read_json(path)
        else:
            data = system().builtin_site(system().missing(path))
        if not isinstance(data, dict):
            raise system().Invalid("%s: site settings must be a JSON object" % path)
        data = system().site(data, path)
        # The stamp is taken before the read: a write during the read leaves a stale stamp, and the next call reads again.
        cached = _CACHE[path] = (stamp, data)
    return cached[1]


def get(key, default=_MISSING, data=None):
    """One value by dotted key ("hosts.agent_home"). A missing key raises KeyError unless a default is given."""
    node = load() if data is None else data
    for part in key.split("."):
        if not isinstance(node, dict) or part not in node:
            if default is _MISSING:
                raise KeyError("site setting %s is missing (%s)" % (key, source() if data is None else "data"))
            return default
        node = node[part]
    return node


def home_path(key, data=None):
    """A path setting: absolute as written, else relative to the Heavy home."""
    value = get(key, data=data)
    return value if os.path.isabs(value) else os.path.join(REAL_HOME, value)


def table(key, data=None):
    """A settings object by dotted key, without its "_" note keys."""
    return {name: value for name, value in get(key, data=data).items() if not name.startswith("_")}


ROW_KEYS = {"github", "repo_id", "branch", "gate_branches", "checkout", "gate", "type", "resources", "handback", "verified"}
HANDBACK_KEYS = {"target", "adapter", "argv", "url", "headers", "cwd", "env", "reply", "timeout_s"}
# batch: Heavy's merge batch tests a project's landings after the merge; direct: a merge goes straight to release.
PROJECT_TYPES = ("batch", "direct")
RESOURCE_PARTS = ("gate", "batch", "release", "work", "hotfix", "revert")
RESOURCE_NUMBERS = ("cpu_ask", "cpu_line_pct", "mem_ask_gib", "mem_limit_gib", "priority")


def _row(name, row, data):
    def bad(key, why):
        return ValueError("site enrolled.%s.%s %s" % (name, key, why))
    if not isinstance(row, dict):
        raise ValueError("site enrolled.%s must be an object" % name)
    for key in sorted(set(row) - ROW_KEYS):
        if not key.startswith("_"):
            raise bad(key, "is not an enrollment key (%s)" % ", ".join(sorted(ROW_KEYS)))
    for key in ("github", "repo_id", "branch"):
        if key not in row:
            raise bad(key, "is missing")
    if not isinstance(row["github"], str) or row["github"].count("/") != 1 or " " in row["github"]:
        raise bad("github", "must be owner/repo")
    if not isinstance(row["repo_id"], int) or isinstance(row["repo_id"], bool) or row["repo_id"] <= 0:
        raise bad("repo_id", "must be the GitHub repository id")
    if not isinstance(row["branch"], str) or not row["branch"].strip():
        raise bad("branch", "must be a branch name")
    sides = row.get("gate_branches", [])
    if not isinstance(sides, list) or not all(isinstance(b, str) and b.strip() for b in sides) \
            or len(set(sides)) != len(sides) or row["branch"] in sides:
        raise bad("gate_branches", "must list other branch names, each once")
    gate = row.get("gate", "heavy")
    if gate not in ("heavy", "own"):
        raise bad("gate", 'must be "heavy" (the PR gate serves it) or "own" (its own tool gates it)')
    kind = row.get("type", "batch")
    if kind not in PROJECT_TYPES:
        raise bad("type", 'must be "batch" (a merge batch follows the merge) or "direct" (the merge goes to release)')
    resources = row.get("resources", {})
    if not isinstance(resources, dict) or set(resources) - set(RESOURCE_PARTS) or not all(
            isinstance(part, dict) and not set(part) - set(RESOURCE_NUMBERS) and all(
                number(v) and v > 0 for v in part.values())
            for part in resources.values()):
        raise bad("resources", "maps pipeline parts to positive numbers (%s)" % ", ".join(RESOURCE_NUMBERS))
    checkout = row.get("checkout")
    if checkout is not None and (not isinstance(checkout, str) or not checkout.strip()):
        raise bad("checkout", "must be a path")
    handback = row.get("handback")
    if handback is not None:
        _handback(handback, bad)
    verified = row.get("verified")
    if verified is not None and (not isinstance(verified, str) or not verified.startswith("refs/heads/")
                                 or verified[len("refs/heads/"):] in (row["branch"], *sides)):
        raise bad("verified", "must be a refs/heads/ ref other than the branch and the gate branches")
    home = lambda value: value if os.path.isabs(value) else os.path.join(REAL_HOME, value)
    return {"github": row["github"], "repo_id": row["repo_id"], "branch": row["branch"], "gate_branches": sides, "gate": gate,
            "type": kind, "resources": resources, "handback": handback, "verified": verified,
            "checkout": home(checkout) if checkout else os.path.join(home_path("pipeline.checkouts", data), name),
            "state": os.path.join(home_path("pipeline.state_root", data), name)}


def _handback(value, bad):
    if not isinstance(value, dict) or set(value) - HANDBACK_KEYS:
        raise bad("handback", "must be an object of %s" % ", ".join(sorted(HANDBACK_KEYS)))
    target = value.get("target")
    if not isinstance(target, str) or not target.strip() or "\n" in target:
        raise bad("handback.target", "must be a one-line target (a room, a topic, an address)")
    adapter = value.get("adapter")
    if adapter is not None and (not isinstance(adapter, str) or not adapter):
        raise bad("handback.adapter", "must be stdout, webhook, argv or a module name")
    argv = value.get("argv")
    if adapter == "argv" and (not isinstance(argv, list) or not argv or not all(isinstance(a, str) for a in argv)):
        raise bad("handback.argv", "must be a non-empty list of strings with the argv adapter")
    if adapter == "webhook" and not str(value.get("url", "")).startswith(("http://", "https://")):
        raise bad("handback.url", "must be an http(s) URL with the webhook adapter")
    timeout = value.get("timeout_s", 20)
    if not isinstance(timeout, (int, float)) or isinstance(timeout, bool) or not 0 < timeout <= 600:
        raise bad("handback.timeout_s", "must be seconds, more than 0 and at most 600")


def enrolled(data=None):
    """{project: row}: the enrollment, the one thing a site writes for a project. A row is the GitHub slug, the
    repository id (the gate's trust pin) and the branch whose .ci/factory.json is the project's config; gate_branches
    (the other branches the PR gate serves, each with its own project file; GitHub branch protection adds none), checkout,
    gate ("own" when the project's own tool gates it), type ("direct" when a merge goes straight to release, without a
    merge batch), verified (the ref its merge batch fast-forwards to a green tip) and resources only where the site
    differs from the default."""
    rows, owners = {}, {}
    for name, row in table("enrolled", data=data).items():
        rows[name] = _row(name, row, data)
        for key in (("repo_id", row["repo_id"]), ("repository", repo_key(row["github"]).lower())):
            if key in owners:
                raise ValueError("site enrolled.%s %s %s is also enrolled.%s: a repository is enrolled once"
                                 % (name, key[0], key[1], owners[key]))
            owners[key] = name
    return rows


def pushers(data=None):
    """The GitHub logins whose pushes and PRs the gate serves (one list for every enrolled repository)."""
    value = get("pushers", data=data)
    if not isinstance(value, list) or not all(isinstance(v, str) and v for v in value):
        raise ValueError("site pushers must be a list of GitHub logins")
    return list(value)


def gate_publisher(data=None):
    """The GitHub login that posts the PR gate's ci-cd/gate status (the gh login of paths.gate_home). A ci-cd/gate
    status by any other login does not count (router/gate_status.py). A missing value is a ValueError, as a bad one:
    the readers treat it as an unreadable gate."""
    value = get("gate_publisher", None, data=data)
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError("site gate_publisher must be the GitHub login that posts ci-cd/gate")
    return value


def gate_repos(data=None):
    """{owner/repo: row with its project name} of the repositories that the PR gate serves: every enrolled project
    without gate "own". The repository that this router deploys from is first; the gate keeps the first one's state
    at the top of its state folder (gh-tools/pr_gate.py state_for_repo)."""
    rows = {row["github"].lower(): dict(row, project=name) for name, row in enrolled(data).items()
            if row["gate"] == "heavy"}
    origin = get("deploy.origin", data=data).lower().removesuffix(".git")
    return dict(sorted(rows.items(), key=lambda item: not origin.endswith("/" + item[0])))


def remote_subset(data=None):
    """The settings that the remote runner (cr_remote.py) needs; heavy embeds them when it installs the runner."""
    return dict(table("remote", data=data), thin_task_prefix=get("projects.thin_task_prefix", data=data),
                local_alias=get("hosts.local_alias", data=data), local_agent=get("paths.local_agent", data=data),
                runner_pool=table("runner_pool", data=data))


def keys(node, prefix=""):
    """All dotted leaf keys of a settings dict ("_" keys are notes and are skipped)."""
    out = set()
    for name, value in node.items():
        if name.startswith("_"):
            continue
        dotted = prefix + name
        if isinstance(value, dict) and value and dotted not in TABLES:
            out |= keys(value, dotted + ".")
        else:
            out.add(dotted)
    return out
