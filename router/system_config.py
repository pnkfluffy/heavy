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
import platform
import re
import shutil
import sys
import tempfile

NAME = "system.json"
EXAMPLE = "system.example.json"
CONFIG_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.realpath(__file__))), "config")
SCHEMA = os.path.join(CONFIG_DIR, "system.schema.json")
BASE_ROLES = ("compute", "generic")
NEVER_SYNC = ("never_sync_globs", "never_sync_untracked_globs")
CLASS_OFFERS = ("browser",)
LOCAL_OS = {"Linux": "linux", "Darwin": "darwin"}
PYTHON = "/usr/bin/python3"
KEYWORDS = frozenset(("$schema", "$defs", "$ref", "title", "description", "type", "properties", "required",
                      "additionalProperties", "propertyNames", "items", "minItems", "uniqueItems", "enum", "const",
                      "oneOf", "pattern", "minLength", "minimum", "maximum", "exclusiveMinimum"))
TYPES = {
    "object": lambda v: isinstance(v, dict),
    "array": lambda v: isinstance(v, list),
    "string": lambda v: isinstance(v, str),
    "boolean": lambda v: isinstance(v, bool),
    "integer": lambda v: isinstance(v, int) and not isinstance(v, bool),
    "number": lambda v: (isinstance(v, int) and not isinstance(v, bool)) or (isinstance(v, float) and math.isfinite(v)),
}
_CACHE = {}


class Invalid(ValueError):
    """The system file, or a routing or site file beside it, is wrong. The text names the file and the key."""


class NoConfig(FileNotFoundError):
    """Neither the routing or site file nor a system file beside it exists."""


def unique_keys(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise Invalid('repeated key "%s"' % key)
        out[key] = value
    return out


def read_json(path):
    try:
        with open(path, encoding="utf-8") as handle:
            return json.load(handle, object_pairs_hook=unique_keys)
    except (ValueError, PermissionError, IsADirectoryError) as error:
        problem = "not valid JSON: %s" % error if isinstance(error, ValueError) else error.strerror
        raise Invalid("%s: %s" % (path, problem)) from None


def cli_error(error, fix="edit the config file named above, then retry.", *, code=2):
    print("[heavy] " + " ".join(str(error).splitlines()), file=sys.stderr)
    print("fix: " + fix, file=sys.stderr)
    return code


def same(a, b):
    return type(a) is type(b) and a == b or TYPES["number"](a) and TYPES["number"](b) and a == b


def errors(value, schema, at="", root=None):
    """The schema errors of value as "/json/pointer: why" lines (the keywords of KEYWORDS only)."""
    root = schema if root is None else root
    unknown = set(schema) - KEYWORDS
    if unknown:
        raise Invalid("system schema %s uses unsupported keywords %s" % (at or "/", ", ".join(sorted(unknown))))
    where = at or "/"
    if "$ref" in schema:
        node = root
        for part in schema["$ref"].lstrip("#/").split("/"):
            node = node[part]
        return errors(value, node, at, root)
    if "oneOf" in schema and sum(not errors(value, one, at, root) for one in schema["oneOf"]) != 1:
        return ["%s: matches none of its allowed forms" % where]
    if "const" in schema and not same(value, schema["const"]):
        return ["%s: must be %s" % (where, json.dumps(schema["const"]))]
    if "enum" in schema and not any(same(value, one) for one in schema["enum"]):
        return ["%s: must be one of %s" % (where, ", ".join(json.dumps(one) for one in schema["enum"]))]
    if "type" in schema and not TYPES[schema["type"]](value):
        return ["%s: must be of type %s" % (where, schema["type"])]
    out = []
    if isinstance(value, dict):
        out += ["%s: %s is missing" % (where, key) for key in schema.get("required", ()) if key not in value]
        properties, extra = schema.get("properties", {}), schema.get("additionalProperties", True)
        for key, item in value.items():
            path = "%s/%s" % (at, key)
            if "propertyNames" in schema and errors(key, schema["propertyNames"], path, root):
                out.append('%s: "%s" is not an allowed name' % (path, key))
            elif key in properties:
                out += errors(item, properties[key], path, root)
            elif extra is False:
                out.append('%s: unknown key "%s"' % (where, key))
            elif isinstance(extra, dict):
                out += errors(item, extra, path, root)
    if isinstance(value, list):
        if len(value) < schema.get("minItems", 0):
            out.append("%s: needs at least %d items" % (where, schema["minItems"]))
        if schema.get("uniqueItems") and len({json.dumps(one, sort_keys=True) for one in value}) != len(value):
            out.append("%s: repeats an item" % where)
        if "items" in schema:
            for index, item in enumerate(value):
                out += errors(item, schema["items"], "%s/%d" % (at, index), root)
    if isinstance(value, str):
        if len(value) < schema.get("minLength", 0):
            out.append("%s: is too short" % where)
        if "pattern" in schema and not re.search(schema["pattern"], value):
            out.append("%s: does not match %s" % (where, schema["pattern"]))
    if TYPES["number"](value):
        if "minimum" in schema and value < schema["minimum"]:
            out.append("%s: must be at least %s" % (where, schema["minimum"]))
        if "maximum" in schema and value > schema["maximum"]:
            out.append("%s: must be at most %s" % (where, schema["maximum"]))
        if "exclusiveMinimum" in schema and value <= schema["exclusiveMinimum"]:
            out.append("%s: must be more than %s" % (where, schema["exclusiveMinimum"]))
    return out


def rules(system):
    """The rules the schema cannot say."""
    out = []
    for name, plug in system.get("plugs", {}).items():
        if plug["paid"] and "max_running" not in plug:
            out.append("/plugs/%s: paid true needs max_running" % name)
    for name, host in system.get("hosts", {}).items():
        if host.get("local") and "ssh" in host:
            out.append("/hosts/%s: a local host (this machine, no SSH) takes no ssh address" % name)
    if "primary" not in system and not system.get("hosts"):
        out.append("/: without primary, hosts needs at least one host (the first one is the primary)")
    return out


def filled(system):
    """A checked system file with the default of each key it may leave out: primary (the first host that is not a
    local host, else the first host), pushers and projects (none)."""
    out = dict(system, pushers=system.get("pushers", []), projects=system.get("projects", {}))
    if "primary" not in out:
        name, host = next(((name, host) for name, host in system["hosts"].items() if not host.get("local")),
                          next(iter(system["hosts"].items())))
        out["primary"] = {"host": name, "ssh": host.get("ssh", name), "hostnames": list(host.get("hostnames", [name]))}
    return out


def check(system, schema=None):
    """The errors of a decoded system file (empty = valid)."""
    found = errors(system, read_json(SCHEMA) if schema is None else schema)
    return found or rules(system)


def load(path):
    """The checked system file, cached until its mtime or size changes."""
    stat = os.stat(path)
    stamp = (stat.st_mtime_ns, stat.st_size)
    cached = _CACHE.get(path)
    if cached is None or cached[0] != stamp:
        data = read_json(path)
        found = check(data)
        if found:
            raise Invalid("%s: %s" % (path, "; ".join(found)))
        cached = _CACHE[path] = (stamp, filled(data))
    return cached[1]


def sibling(path):
    """The system file in the real folder of a routing or site file, or None."""
    real = os.path.realpath(path)
    name = EXAMPLE if os.path.basename(real).endswith(".example.json") else NAME
    found = os.path.join(os.path.dirname(real), name)
    return found if os.path.isfile(found) else None


def builtin_routing(system):
    """The routing keys that a fleet without them gets: the routing block of config/defaults.json, a callers entry
    for each host (self_host_ok: a one-box fleet may send jobs to the box it runs on), and one class per role with
    the hosts that offer it, in system order."""
    routing = read_json(os.path.join(CONFIG_DIR, "defaults.json"))["routing"]
    out = {key: value for key, value in routing.items() if not key.startswith("_")}
    out["callers"] = {"hosts": {name: {"self_host_ok": True} for name in system["hosts"]}}
    classes = out["classes"] = {}
    for name, host in system["hosts"].items():
        for role in (*BASE_ROLES, *host.get("offers", ())):
            classes.setdefault(role, {"prefer": []})["prefer"].append(name)
    return out


def with_builtins(data, system):
    """A copy of a decoded routing.json with each top-level key it leaves out, and each never-sync list that its sync
    block leaves out, taken from builtin_routing. A sync block or never-sync list that is null (or not an object or a
    list) counts as left out; an empty list stays empty."""
    builtin, out = builtin_routing(system), copy.deepcopy(data)
    for key, value in builtin.items():
        out.setdefault(key, value)
    if not isinstance(out["sync"], dict):
        out["sync"] = copy.deepcopy(builtin["sync"])
    for key in NEVER_SYNC:
        if not isinstance(out["sync"].get(key), list):
            out["sync"][key] = builtin["sync"][key]
    return out


SITE_EMPTY = ("gate_repo_keys", "local_job_projects", "requirements", "browser_words", "mac_only_tools",
              "proven_browser_commands")


def builtin_site(system):
    """The site.json of a fleet without one: the template's keys with neutral values. No project list names an
    example project, the deploy origin is empty, the pipeline controller is the primary, and there is no gate
    publisher unless the system file names one."""
    out = read_json(os.path.join(CONFIG_DIR, "site.example.json"))
    out["projects"].update((key, []) for key in SITE_EMPTY)
    out["deploy"]["origin"] = ""
    out["pipeline"]["controller"] = system["primary"]["host"]
    out.pop("gate_publisher")
    return out


def routing_leaves(system, routing):
    """[(key path, value)] that the system file writes into a routing.json."""
    primary, callers = system["primary"], ((routing.get("callers") or {}).get("hosts") or {})
    out = [(("callers", "hosts", primary["host"], key), primary[key]) for key in ("hostnames", "tailscale_ip")
           if key in primary]
    for name, host in system["hosts"].items():
        machine = {"ssh_host": host.get("ssh", name)}
        if host.get("local"):
            machine.update(backend="local", platform=LOCAL_OS.get(platform.system(), "linux"))
        machine.update((key, host[key]) for key in ("cores", "mem_gb") if key in host)
        machine["roles"] = [*BASE_ROLES, *host.get("offers", ())]
        if "disk_floor_gb" in host:
            machine["disk_floor_gb"] = host["disk_floor_gb"]
        if "os" in host:
            machine["platform"] = host["os"]
        machine.update((key, host[key]) for key in ("base_dir", "tailscale_ip", "guest", "enabled") if key in host)
        out += [(("machines", name, key), value) for key, value in machine.items()]
        if name in callers and name != primary["host"]:
            out += [(("callers", "hosts", name, key), host[key])
                    for key in ("hostnames", "tailscale_ip") if key in host]
    if "agent_work" in system:
        out.append((("agent_work",), system["agent_work"]))
    if "sync" in system:
        out.append((("sync", "seed_marker_unsigned"), system["sync"]["seed_marker_unsigned"]))
    if "alerts" in system:
        out.append((("mini_alerts", "topic"), system["alerts"]["topic"]))
    return out


def with_classes(routing, system):
    """routing with every system host in the prefer list of the compute and generic classes, of each class that one
    of its offers names, and of the class of each offer in CLASS_OFFERS, which the host makes when the routing has
    none (after the hosts the list names)."""
    classes = routing.setdefault("classes", {})
    for name, host in system["hosts"].items():
        offers = [offer for offer in host.get("offers", ()) if offer in classes or offer in CLASS_OFFERS]
        for role in [*BASE_ROLES, *offers]:
            prefer = classes.setdefault(role, {}).setdefault("prefer", [])
            if name not in prefer:
                prefer.append(name)
    return routing


def site_leaves(system):
    """[(key path, value)] that the system file writes into a site.json."""
    enrolled = {}
    for name, project in system["projects"].items():
        row = {"github": project["repo"]}
        row.update((key, value) for key, value in project.items() if key != "repo")
        enrolled[name] = row
    plugs = {name: plug for name, plug in system.get("plugs", {}).items() if plug["enabled"]}
    out = [(("hosts", "agent_home"), system["primary"]["host"]), (("enrolled",), enrolled),
           (("pushers",), system["pushers"]),
           (("outside_runners", "plugs"), {name: [system["primary"]["host"]] for name in plugs}),
           (("outside_runners", "allow_paid"), any(plug["paid"] for plug in plugs.values()))]
    out += [((key,), system[key]) for key in ("control_plane", "kit_seals", "gate_publisher") if key in system]
    return out


def apply(data, leaves):
    """A copy of data with each leaf of the system file written in."""
    out = copy.deepcopy(data)
    for path, value in leaves:
        node = out
        for part in path[:-1]:
            node = node.setdefault(part, {})
            if not isinstance(node, dict):
                break
        else:
            node[path[-1]] = copy.deepcopy(value)
    return out


def overlaps(data, leaves):
    """The dotted keys that data sets and the system file owns (a committed routing or site file sets none)."""
    out = []
    for path, _ in leaves:
        node = data
        for part in path:
            node = node.get(part, KeyError) if isinstance(node, dict) else KeyError
        if node is not KeyError:
            out.append(".".join(path))
    return out


def routing(data, path):
    """A decoded routing.json with the keys of the system file beside path and the built-in default of each key it
    leaves out."""
    found = sibling(path)
    if found is None:
        return data
    system = load(found)
    return with_classes(apply(with_builtins(data, system), routing_leaves(system, data)), system)


def site(data, path):
    """A decoded site.json with the keys of the system file beside path."""
    found = sibling(path)
    return data if found is None else apply(data, site_leaves(load(found)))


def missing(path):
    """The system file beside a missing routing or site file; NoConfig when there is none."""
    found = sibling(path)
    if found is None:
        raise NoConfig(2, "no Heavy config: no %s and no %s beside it; run `heavy host add` or write %s" % (
            os.path.basename(path), NAME, os.path.join(os.path.dirname(path), NAME)), path)
    return load(found)


def routing_layers(path):
    """[(path, the routing.json as written), ("system file", with the system keys and built-in defaults)]. Without
    the file, the written layer is empty and the system file beside it must exist (NoConfig)."""
    if os.path.isfile(path):
        data = read_json(path)
        if not isinstance(data, dict):
            raise Invalid("%s: routing settings must be a JSON object" % path)
    else:
        missing(path)
        data = {}
    return [(path, data), ("system file", routing(data, path))]


def read_routing(path):
    """routing.json at path with the keys of the system file beside it; without the file, the built-in routing."""
    return routing_layers(path)[-1][1]


def read_site(path):
    """site.json at path; without the file, the neutral site of the system file beside it."""
    return site(read_json(path) if os.path.isfile(path) else builtin_site(missing(path)), path)


def first(paths):
    """The first path that is a file, else the first one with a system file beside it, else None."""
    paths = [path for path in paths if path]
    return next((path for path in paths if os.path.isfile(path)), None) or next(
        (path for path in paths if sibling(path)), None)


def installed_first(installed, *others):
    """The routing.json path to read: installed (the Heavy home's file) when it or a system file beside it exists,
    so no caller's file and no checkout's file replaces an installed fleet; else first(others)."""
    return installed if os.path.isfile(installed) or sibling(installed) else first(others)


def release_of(path):
    """The deployed release folder (one with DEPLOY.json) above the real path of path, or None."""
    folder = os.path.dirname(os.path.realpath(path))
    while not os.path.isfile(os.path.join(folder, "DEPLOY.json")):
        if os.path.dirname(folder) == folder:
            return None
        folder = os.path.dirname(folder)
    return folder


def refuse_release(path):
    release = release_of(path)
    if release is not None:
        raise Invalid("%s is in the deployed release %s, which only a deploy changes: edit the file in a router "
                      "checkout and deploy it" % (path, release))


def members(text, start):
    """({key: (start, end) of its value}, index of the closing brace) of the JSON object that opens at text[start]."""
    decoder, space = json.JSONDecoder(), json.decoder.WHITESPACE
    spans, at = {}, space.match(text, start + 1).end()
    while text[at] != "}":
        key, at = decoder.raw_decode(text, at)
        at = space.match(text, text.index(":", at) + 1).end()
        _, end = decoder.raw_decode(text, at)
        spans[key] = (at, end)
        at = space.match(text, end).end()
        if text[at] == ",":
            at = space.match(text, at + 1).end()
    return spans, at


def with_member(text, keys, value):
    """The JSON text with the member at keys (object keys from the top) set to value, written as its neighbours are
    (on one line, or one per line; an empty object of a file with several lines gets one per line). An absent parent
    object is added first. Every other byte stays as it is."""
    data = json.loads(text)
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
        node = node[key]
    node[name] = value
    if json.loads(out) != expected:
        raise RuntimeError("the settings file edit changed more than %s" % ".".join(keys))
    return out


EMPTY = '{\n  "version": 1,\n  "hosts": {}\n}\n'


def write(path, edits, system=True):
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
    if system:
        found = check(json.loads(text, object_pairs_hook=unique_keys))
        if found:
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


def deploy_hosts(system):
    """{"controller", "hosts": {name: {ssh, python, hostnames}}}: the primary deploys; hosts with deploy true get the
    same release."""
    primary = system["primary"]
    hosts = {primary["host"]: {"ssh": primary["ssh"], "python": PYTHON, "hostnames": list(primary["hostnames"])}}
    for name, host in system["hosts"].items():
        if host.get("deploy"):
            hosts[name] = {"ssh": host.get("ssh", name), "python": PYTHON,
                           "hostnames": list(host.get("hostnames", [name]))}
    return {"controller": primary["host"], "hosts": hosts}


def plug_limits(system, name):
    """The limits of plug NAME as its settings take them: {max_running, day_starts}, or None when it sets none."""
    plug = system.get("plugs", {}).get(name)
    if plug is None or "max_running" not in plug:
        return None
    day = plug.get("day_window")
    return {"max_running": plug["max_running"], "day_starts": dict(day) if day else None}
