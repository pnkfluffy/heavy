"""system.json: the one settings file of a fleet, checked against config/system.schema.json (every object closed).

A routing.json or site.json reads the system file in its own real folder: system.json, or system.example.json
beside a template. That file owns the keys of routing_leaves and site_leaves and writes each of them over what the
routing or site file sets. The committed files set none of them (tests/test_system_config.py). A file with no system
file beside it (a test fixture) is read as written.

A fleet may have only the system file. A missing routing.json or site.json beside it reads as empty, and each key
that a routing file leaves out takes its built-in default (builtin_routing): the routing block of
config/defaults.json, a callers entry and a class per role from the hosts. Each system host joins the compute and
generic classes and the class of each offer, so a new host needs no routing.json edit: prefer orders the hosts, and
enabled false or never_use_hosts keeps one out.

Python 3.9, standard library only: deploy.py and site_config.py load this file by path.
"""
import copy
import json
import math
import os
import operator
import platform
import re
import shutil
import sys
import tempfile
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Optional, TypedDict, Union, cast

Settings = dict[str, object]
Path = Union[str, os.PathLike[str]]
Leaf = tuple[tuple[str, ...], object]
Number = Union[int, float]
Schema = TypedDict("Schema", {"$schema": str, "$defs": dict[str, "Schema"], "title": str, "description": str,
    "$ref": str, "oneOf": list["Schema"], "const": object, "enum": list[object], "type": str, "required": list[str],
    "properties": dict[str, "Schema"], "additionalProperties": Union[bool, "Schema"], "propertyNames": "Schema",
    "minItems": int, "uniqueItems": bool, "items": "Schema", "minLength": int, "pattern": str, "minimum": Number,
    "maximum": Number, "exclusiveMinimum": Number}, total=False)

NAME = "system.json"
EXAMPLE = "system.example.json"
CONFIG_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.realpath(__file__))), "config")
SCHEMA = os.path.join(CONFIG_DIR, "system.schema.json")
BASE_ROLES = ("compute", "generic")
NEVER_SYNC = ("never_sync_globs", "never_sync_untracked_globs")
CLASS_OFFERS = ("browser",)
LOCAL_OS = {"Linux": "linux", "Darwin": "darwin"}
PYTHON = "/usr/bin/python3"
KEYWORDS = Schema.__optional_keys__


def _number(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) or isinstance(value, float) and math.isfinite(value)


TYPES: dict[str, Callable[[object], bool]] = {
    "object": lambda v: isinstance(v, dict),
    "array": lambda v: isinstance(v, list),
    "string": lambda v: isinstance(v, str),
    "boolean": lambda v: isinstance(v, bool),
    "integer": lambda v: isinstance(v, int) and not isinstance(v, bool),
    "number": _number,
}
FileStamp = tuple[int, int, int, int, int]
_CACHE: dict[Path, tuple[tuple[FileStamp, bool], Settings]] = {}
ALLOW_UNKNOWN = False


class Invalid(ValueError):
    """The system file, or a routing or site file beside it, is wrong. The text names the file and the key."""


class NoConfig(FileNotFoundError):
    """Neither the routing or site file nor a system file beside it exists."""


def unique_keys(pairs: Iterable[tuple[str, object]]) -> Settings:
    out: Settings = {}
    for key, value in pairs:
        if key in out:
            raise Invalid('repeated key "%s"' % key)
        out[key] = value
    return out


def read_json(path: Path) -> object:
    try:
        with open(path, encoding="utf-8") as handle:
            return cast(object, json.load(handle, object_pairs_hook=unique_keys))
    except (ValueError, PermissionError, IsADirectoryError) as error:
        problem = "not valid JSON: %s" % error if isinstance(error, ValueError) else error.strerror
        raise Invalid("%s: %s" % (path, problem)) from None


def cli_error(error: object, fix: str = "edit the config file named above, then retry.", *, code: int = 2) -> int:
    print("[heavy] " + " ".join(str(error).splitlines()), file=sys.stderr)
    print("fix: " + fix, file=sys.stderr)
    return code


def same(a: object, b: object) -> bool:
    return (type(a) is type(b) or _number(a) and _number(b)) and a == b


def errors(value: object, schema: Schema, at: str = "", root: Optional[Schema] = None,
           ignored: Optional[list[str]] = None) -> list[str]:
    """The schema errors of value as "/json/pointer: why" lines (the keywords of KEYWORDS only)."""
    root = schema if root is None else root
    if unknown := set(schema) - KEYWORDS:
        raise Invalid("system schema %s uses unsupported keywords %s" % (at or "/", ", ".join(sorted(unknown))))
    where = at or "/"
    if "$ref" in schema:
        node: object = root
        for part in schema["$ref"].lstrip("#/").split("/"):
            node = cast(Mapping[str, object], node)[part]
        return errors(value, cast(Schema, node), at, root, ignored)
    if "oneOf" in schema and sum(not errors(value, one, at, root) for one in schema["oneOf"]) != 1:
        return ["%s: matches none of its allowed forms" % where]
    if "const" in schema and not same(value, schema["const"]):
        return ["%s: must be %s" % (where, json.dumps(schema["const"]))]
    if "enum" in schema and not any(same(value, one) for one in schema["enum"]):
        return ["%s: must be one of %s" % (where, ", ".join(json.dumps(one) for one in schema["enum"]))]
    if "type" in schema and not TYPES[schema["type"]](value):
        return ["%s: must be of type %s" % (where, schema["type"])]
    if isinstance(value, dict):
        return _object_errors(cast(Settings, value), schema, at, root, ignored)
    return _value_errors(value, schema, at, root, ignored)


def _object_errors(value: Settings, schema: Schema, at: str, root: Schema,
                   ignored: Optional[list[str]] = None) -> list[str]:
    where = at or "/"
    out = [f"{where}: {key} is missing" for key in schema.get("required", ()) if key not in value]
    properties, extra = schema.get("properties", {}), schema.get("additionalProperties", True)
    for key, item in value.items():
        path = f"{at}/{key}"
        if "propertyNames" in schema and errors(key, schema["propertyNames"], path, root):
            out.append(f'{path}: "{key}" is not an allowed name')
        elif key in properties:
            out.extend(errors(item, properties[key], path, root, ignored))
        elif extra is False:
            if ignored is not None:
                ignored.append(path)
            else:
                out.append(f'{where}: unknown key "{key}"')
        elif isinstance(extra, dict):
            out.extend(errors(item, extra, path, root, ignored))
    return out


def _value_errors(value: object, schema: Schema, at: str, root: Schema,
                  ignored: Optional[list[str]] = None) -> list[str]:
    where = at or "/"
    out: list[str] = []
    if isinstance(value, list):
        items = cast(list[object], value)
        if len(items) < (minimum := schema.get("minItems", 0)):
            out.append("%s: needs at least %d items" % (where, minimum))
        if schema.get("uniqueItems") and len({json.dumps(item, sort_keys=True) for item in items}) != len(items):
            out.append(f"{where}: repeats an item")
        if "items" in schema:
            out.extend(problem for index, item in enumerate(items)
                       for problem in errors(item, schema["items"], f"{at}/{index}", root, ignored))
    elif isinstance(value, str):
        if len(value) < schema.get("minLength", 0):
            out.append(f"{where}: is too short")
        if "pattern" in schema and not re.search(schema["pattern"], value):
            out.append(f"{where}: does not match {schema['pattern']}")
    elif _number(value):
        limits = (("minimum", operator.lt, "at least"), ("maximum", operator.gt, "at most"),
                  ("exclusiveMinimum", operator.le, "more than"))
        raw = cast(Mapping[str, Number], schema)
        out.extend(f"{where}: must be {label} {raw[key]}" for key, compare, label in limits
                   if key in raw and compare(cast(Number, value), raw[key]))
    return out


def rules(system: Settings) -> list[str]:
    """The rules the schema cannot say."""
    plugs = cast(dict[str, Settings], system.get("plugs", {}))
    out = [f"/plugs/{name}: paid true needs max_running"
           for name, plug in plugs.items() if plug["paid"] and "max_running" not in plug]
    for name, host in cast(dict[str, Settings], system.get("hosts", {})).items():
        if host.get("local") and "ssh" in host:
            out.append("/hosts/%s: a local host (this machine, no SSH) takes no ssh address" % name)
    if "primary" not in system and not system.get("hosts"):
        out.append("/: without primary, hosts needs at least one host (the first one is the primary unless a non-local host follows a local one)")
    return out


def filled(system: Settings) -> Settings:
    """A checked system file with the default of each key it may leave out: primary (the first non-local host,
    else the first host), pushers and projects (none)."""
    out = dict(system, pushers=system.get("pushers", []), projects=system.get("projects", {}))
    if "primary" not in out:
        hosts = cast(dict[str, Settings], system["hosts"])
        name = next((key for key, row in hosts.items() if not row.get("local")), next(iter(hosts)))
        host = hosts[name]
        out["primary"] = {"host": name, "ssh": host.get("ssh", name), "hostnames": list(cast(Iterable[str], host.get("hostnames", [name])))}
    return out


def check_schema(system: object) -> list[str]:
    """Before host add, the host list may still be empty."""
    return errors(system, cast(Schema, read_json(SCHEMA)))


def check(system: object, schema: Optional[Schema] = None, *, ignored: Optional[list[str]] = None) -> list[str]:
    """The errors of a decoded system file (empty = valid). With ignored, unknown keys go there instead."""
    found = errors(system, cast(Schema, read_json(SCHEMA)) if schema is None else schema, ignored=ignored)
    return found or rules(cast(Settings, system))


def file_stamp(path: Path) -> FileStamp:
    """Include file identity because a replacement can preserve the size and mtime."""
    stat = os.stat(path)
    return stat.st_dev, stat.st_ino, stat.st_ctime_ns, stat.st_mtime_ns, stat.st_size


def load(path: Path, *, allow_unknown: Optional[bool] = None) -> Settings:
    """The checked system file, cached until the file changes."""
    tolerant = ALLOW_UNKNOWN if allow_unknown is None else allow_unknown
    stamp = (file_stamp(path), tolerant)
    cached = _CACHE.get(path)
    if cached is None or cached[0] != stamp:
        data = read_json(path)
        ignored: Optional[list[str]] = [] if tolerant else None
        found = check(data, ignored=ignored)
        if found:
            raise Invalid("%s: %s" % (path, "; ".join(found)))
        if ignored:
            sys.stderr.write("config: ignoring unknown keys in %s: %s\n" % (path, ", ".join(sorted(ignored))))
        cached = _CACHE[path] = (stamp, filled(cast(Settings, data)))
    return cached[1]


def sibling(path: Path) -> Optional[str]:
    """The system file in the real folder of a routing or site file, or None."""
    real = os.path.realpath(path)
    name = EXAMPLE if os.path.basename(real).endswith(".example.json") else NAME
    found = os.path.join(os.path.dirname(real), name)
    return found if os.path.isfile(found) else None


def builtin_routing(system: Settings) -> Settings:
    """The routing keys that a fleet without them gets: the routing block of config/defaults.json, a callers entry
    for each host (self_host_ok: a one-box fleet may send jobs to the box it runs on), and one class per role with
    the hosts that offer it, in system order."""
    defaults = cast(dict[str, Settings], read_json(os.path.join(CONFIG_DIR, "defaults.json")))
    out = {key: value for key, value in defaults["routing"].items() if not key.startswith("_")}
    hosts = cast(dict[str, Settings], system["hosts"])
    out["callers"] = {"hosts": {name: {"self_host_ok": True} for name in hosts}}
    out["classes"] = {}
    return with_classes(out, system, all_offers=True)


def with_builtins(data: Settings, system: Settings) -> Settings:
    """A copy of a decoded routing.json with each top-level key it leaves out, and each never-sync list that its sync
    block leaves out, taken from builtin_routing. A sync block or never-sync list that is null (or not an object or a
    list) counts as left out; an empty list stays empty."""
    builtin, out = builtin_routing(system), copy.deepcopy(data)
    out.update((key, value) for key, value in builtin.items() if key not in out)
    builtin_sync = cast(Settings, builtin["sync"])
    if not isinstance(out["sync"], dict):
        out["sync"] = copy.deepcopy(builtin_sync)
    sync = cast(Settings, out["sync"])
    sync.update((key, builtin_sync[key]) for key in NEVER_SYNC if not isinstance(sync.get(key), list))
    return out


SITE_EMPTY = ("gate_repo_keys", "local_job_projects", "requirements", "browser_words", "mac_only_tools",
              "proven_browser_commands")


def builtin_site(system: Settings) -> Settings:
    """The site.json of a fleet without one: the template's keys with neutral values. No project list names an
    example project, the deploy origin is empty, the pipeline controller is the primary, and there is no gate
    publisher unless the system file names one."""
    out = cast(dict[str, Settings], read_json(os.path.join(CONFIG_DIR, "site.example.json")))
    out["projects"].update((key, []) for key in SITE_EMPTY)
    out["deploy"]["origin"] = ""
    out["pipeline"]["controller"] = cast(Settings, system["primary"])["host"]
    out.pop("gate_publisher")
    return cast(Settings, out)


def routing_leaves(system: Settings, routing: Settings) -> list[Leaf]:
    """[(key path, value)] that the system file writes into a routing.json."""
    primary = cast(Settings, system["primary"])
    primary_name = cast(str, primary["host"])
    callers = cast(Settings, cast(Settings, routing.get("callers") or {}).get("hosts") or {})
    aliases = ("hostnames", "tailscale_ip")
    out: list[Leaf] = [(("callers", "hosts", primary_name, key), primary[key]) for key in aliases if key in primary]
    machine_keys = ("disk_floor_gb", "os", "base_dir", "tailscale_ip", "guest", "enabled")
    for name, host in cast(dict[str, Settings], system["hosts"]).items():
        machine = {"ssh_host": host.get("ssh", name)}
        if host.get("local"):
            machine.update(backend="local", platform=LOCAL_OS.get(platform.system(), "linux"))
        machine.update((key, host[key]) for key in ("cores", "mem_gb") if key in host)
        machine["roles"] = [*BASE_ROLES, *cast(Iterable[str], host.get("offers", ()))]
        machine.update((("platform" if key == "os" else key), host[key]) for key in machine_keys if key in host)
        out.extend((("machines", name, key), value) for key, value in machine.items())
        if name in callers and name != primary_name:
            out.extend((("callers", "hosts", name, key), host[key]) for key in aliases if key in host)
    if "agent_work" in system:
        out.append((("agent_work",), system["agent_work"]))
    for section, target, key in (("sync", "sync", "seed_marker_unsigned"), ("alerts", "mini_alerts", "topic")):
        if section in system:
            out.append(((target, key), cast(Settings, system[section])[key]))
    return out


def with_classes(routing: Settings, system: Settings, *, all_offers: bool = False) -> Settings:
    """routing with every system host in the prefer list of the compute and generic classes, of each class that one
    of its offers names, and of the class of each offer in CLASS_OFFERS, which the host makes when the routing has
    none (after the hosts the list names)."""
    classes = cast(dict[str, dict[str, list[str]]], routing.setdefault("classes", {}))
    for name, host in cast(dict[str, Settings], system["hosts"]).items():
        offers = (offer for offer in cast(Iterable[str], host.get("offers", ()))
                  if all_offers or offer in classes or offer in CLASS_OFFERS)
        for role in (*BASE_ROLES, *offers):
            prefer = classes.setdefault(role, {}).setdefault("prefer", [])
            if all_offers or name not in prefer:
                prefer.append(name)
    return routing


def site_leaves(system: Settings) -> list[Leaf]:
    """[(key path, value)] that the system file writes into a site.json."""
    projects = cast(dict[str, Settings], system["projects"])
    enrolled = {name: {"github": project["repo"], **{k: v for k, v in project.items() if k != "repo"}}
                for name, project in projects.items()}
    primary_name = cast(Settings, system["primary"])["host"]
    plugs = {name: plug for name, plug in cast(dict[str, Settings], system.get("plugs", {})).items() if plug["enabled"]}
    out: list[Leaf] = [(("hosts", "agent_home"), primary_name), (("enrolled",), enrolled),
           (("pushers",), system["pushers"]), (("outside_runners", "plugs"), {name: [primary_name] for name in plugs}),
           (("outside_runners", "allow_paid"), any(plug["paid"] for plug in plugs.values()))]
    out += [((key,), system[key]) for key in ("control_plane", "kit_seals", "gate_publisher") if key in system]
    return out


def _descend(node: object, path: Sequence[str]) -> object:
    for part in path:
        node = cast(Settings, node).get(part, KeyError) if isinstance(node, dict) else KeyError
    return node


def apply(data: Settings, leaves: Iterable[Leaf]) -> Settings:
    """A copy of data with each leaf of the system file written in."""
    out = copy.deepcopy(data)
    for path, value in leaves:
        node = out
        for part in path[:-1]:
            if not isinstance(child := node.setdefault(part, {}), dict):
                break
            node = cast(Settings, child)
        else:
            node[path[-1]] = copy.deepcopy(value)
    return out


def overlaps(data: Settings, leaves: Iterable[Leaf]) -> list[str]:
    """The dotted keys that data sets and the system file owns (a committed routing or site file sets none)."""
    return [".".join(path) for path, _ in leaves if _descend(data, path) is not KeyError]


def routing(data: Settings, path: Path) -> Settings:
    """A decoded routing.json with the keys of the system file beside path and the built-in default of each key it
    leaves out."""
    if found := sibling(path):
        system = load(found)
        return with_classes(apply(with_builtins(data, system), routing_leaves(system, data)), system)
    return data


def site(data: Settings, path: Path) -> Settings:
    """A decoded site.json with the keys of the system file beside path."""
    found = sibling(path)
    return data if found is None else apply(data, site_leaves(load(found)))


def missing(path: Path) -> Settings:
    """The system file beside a missing routing or site file; NoConfig when there is none."""
    found = sibling(path)
    if found is None:
        raise NoConfig(2, "no Heavy config: no %s and no %s beside it; run `heavy host add` or write %s" % (
            os.path.basename(path), NAME, os.path.join(os.path.dirname(path), NAME)), path)
    return load(found)


def routing_layers(path: str) -> list[tuple[str, Settings]]:
    """[(path, the routing.json as written), ("system file", with the system keys and built-in defaults)]. Without
    the file, the written layer is empty and the system file beside it must exist (NoConfig)."""
    if os.path.isfile(path):
        data = read_json(path)
        if not isinstance(data, dict):
            raise Invalid("%s: routing settings must be a JSON object" % path)
    else:
        missing(path)
        data = {}
    raw = cast(Settings, data)
    return [(path, raw), ("system file", routing(raw, path))]


def read_routing(path: str) -> Settings:
    """routing.json at path with the keys of the system file beside it; without the file, the built-in routing."""
    return routing_layers(path)[-1][1]


def read_site(path: Path, *, require_object: bool = False) -> Settings:
    """site.json at path; without the file, the neutral site of the system file beside it."""
    data = read_json(path) if os.path.isfile(path) else builtin_site(missing(path))
    if require_object and not isinstance(data, dict):
        raise ValueError("%s: site settings must be a JSON object" % path)
    return site(cast(Settings, data), path)


def first(paths: Iterable[Optional[str]]) -> Optional[str]:
    """The first path that is a file, else the first one with a system file beside it, else None."""
    candidates = [path for path in paths if path]
    return next((path for path in candidates if os.path.isfile(path)), None) or next(
        (path for path in candidates if sibling(path)), None)


def installed_first(installed: str, *others: Optional[str]) -> Optional[str]:
    """The routing.json path to read: installed (the Heavy home's file) when it or a system file beside it exists,
    so no caller's file and no checkout's file replaces an installed fleet; else first(others)."""
    return installed if os.path.isfile(installed) or sibling(installed) else first(others)


def release_of(path: Path) -> Optional[str]:
    """The deployed release folder (one with DEPLOY.json) above the real path of path, or None."""
    folder = os.path.dirname(os.path.realpath(path))
    while not os.path.isfile(os.path.join(folder, "DEPLOY.json")):
        if os.path.dirname(folder) == folder:
            return None
        folder = os.path.dirname(folder)
    return folder


def refuse_release(path: Path) -> None:
    if (release := release_of(path)) is not None:
        raise Invalid(f"{path} is in the deployed release {release}, which only a deploy changes: "
                      + "edit the file in a router checkout and deploy it")


def members(text: str, start: int) -> tuple[dict[str, tuple[int, int]], int]:
    """({key: (start, end) of its value}, index of the closing brace) of the JSON object that opens at text[start]."""
    decoder, space = json.JSONDecoder(), re.compile(r"[ \t\n\r]*")

    def after_space(index: int) -> int:
        return cast(re.Match[str], space.match(text, index)).end()

    spans: dict[str, tuple[int, int]] = {}
    at = after_space(start + 1)
    while text[at] != "}":
        key, at = cast(tuple[str, int], decoder.raw_decode(text, at))
        at = after_space(text.index(":", at) + 1)
        _, end = cast(tuple[object, int], decoder.raw_decode(text, at))
        spans[key] = (at, end)
        at = after_space(end)
        if text[at] == ",":
            at = after_space(at + 1)
    return spans, at


def with_member(text: str, keys: Sequence[str], value: object) -> str:
    """The JSON text with the member at keys (object keys from the top) set to value, written as its neighbours are
    (on one line, or one per line; an empty object of a file with several lines gets one per line). An absent parent
    object is added first. Every other byte stays as it is."""
    data = cast(Settings, json.loads(text))
    start = text.index("{")
    for depth, key in enumerate(keys[:-1]):
        spans = members(text, start)[0]
        if key not in spans:
            return with_member(with_member(text, keys[:depth + 1], {}), keys, value)
        start = spans[key][0]
    rows, close = members(text, start)
    name = keys[-1]
    if "\n" in text[start:close] or not rows and "\n" in text.strip():
        line = text.rfind("\n", 0, start) + 1
        outer = text[line:len(text) - len(text[line:].lstrip())]
        unit = outer or "  "
        body = json.dumps(value, indent=unit, ensure_ascii=False).replace("\n", "\n" + outer + unit)
        between, first, last = ",\n" + outer + unit, "\n" + outer + unit, "\n" + outer
    else:
        body, between, first, last = json.dumps(value, ensure_ascii=False), ", ", "", ""
    member = json.dumps(name) + ": " + body
    if name in rows:
        out = text[:rows[name][0]] + body + text[rows[name][1]:]
    elif rows:
        end = max(end for _, end in rows.values())
        out = text[:end] + between + member + text[end:]
    else:
        out = text[:start + 1] + first + member + last + text[close:]
    expected = node = copy.deepcopy(data)
    for key in keys[:-1]:
        node = cast(Settings, node[key])
    node[name] = value
    if cast(object, json.loads(out)) != expected:
        raise RuntimeError("the settings file edit changed more than %s" % ".".join(keys))
    return out


EMPTY = '{\n  "version": 1,\n  "hosts": {}\n}\n'


def write(path: Path, edits: Iterable[tuple[Sequence[str], object]], system: bool = True) -> str:
    """Write each (keys, value) of edits into the settings file at path and keep every other byte; one atomic
    replace. A missing system file starts as an empty one (its folder is made). system: the result must be a valid
    system file. A file inside a deployed release is refused (only a deploy changes it)."""
    refuse_release(path)
    real = os.path.realpath(path)
    try:
        with open(real, encoding="utf-8") as handle:
            text = handle.read()
    except FileNotFoundError:
        if not system:
            raise
        text = EMPTY
    for keys, value in edits:
        text = with_member(text, keys, value)
    if system and (found := check(cast(object, json.loads(text, object_pairs_hook=unique_keys)))):
        raise Invalid("%s: %s" % (path, "; ".join(found)))
    folder = os.path.dirname(real)
    os.makedirs(folder, mode=0o700, exist_ok=True)
    handle, temp = tempfile.mkstemp(dir=folder, prefix="." + os.path.basename(real) + ".")
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as stream:
            stream.write(text)
        if os.path.exists(real):
            shutil.copymode(real, temp)
        os.replace(temp, real)
    except BaseException:
        os.unlink(temp)
        raise
    return text


def deploy_hosts(system: Settings) -> Settings:
    """{"controller", "hosts": {name: {ssh, python, hostnames}}}: the primary deploys; hosts with deploy true get the
    same release."""
    primary = cast(Settings, system["primary"])
    rows = [(primary["host"], primary["ssh"], primary["hostnames"]), *((name, host.get("ssh", name), host.get(
        "hostnames", [name])) for name, host in cast(dict[str, Settings], system["hosts"]).items() if host.get("deploy"))]
    hosts = {cast(str, name): {"ssh": ssh, "python": PYTHON, "hostnames": list(cast(Iterable[str], names))}
             for name, ssh, names in rows}
    return {"controller": primary["host"], "hosts": hosts}


def plug_limits(system: Settings, name: str) -> Optional[Settings]:
    """The limits of plug NAME as its settings take them: {max_running, day_starts}, or None when it sets none."""
    plug = cast(dict[str, Settings], system.get("plugs", {})).get(name)
    if plug is not None and "max_running" in plug:
        day = plug.get("day_window")
        return {"max_running": plug["max_running"], "day_starts": dict(cast(Settings, day)) if day else None}
    return None
