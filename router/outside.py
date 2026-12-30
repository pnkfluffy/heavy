"""Client of outside runner plugs: this module and tests/fixtures/outside-cases.json are the contract.

A plug is a long-lived service that serves one Unix socket in the plug folder. The site file registers each plug
with the hosts it runs on (outside_runners.plugs); heavy uses a socket only for a plug registered for this host.
Every failure (no registration, no socket, a slow, wrong or unknown-version reply, a paid offer) is a "no": the job
stays with the local hosts. Standard library only, so the queue imports this file too.
"""
from __future__ import annotations

import base64
import binascii
import importlib.util
from importlib.machinery import SourceFileLoader
import json
import os
import pwd
import re
import socket
import stat
import sys
import time
from collections.abc import Callable, Iterable, Mapping
from contextlib import suppress
from types import ModuleType
from typing import NamedTuple, cast, final

V = 1
INFRA_EXIT = 98
TIMEOUT_EXIT = 124
HEALTH = ("ok", "degraded", "down")
COSTS = ("free", "paid")
PHASES = ("prepare", "transfer_in", "unpack", "execution", "copy_back")
LINE_MAX = 1 << 20
OUT_MAX = 64 << 10
VALID_MAX_S = 300.0
ACCEPT_MAX_S = 300.0
DEADLINE_GRACE_S = 60.0
REST_S = 300.0
STRIKES = 3
STRIKE_WINDOW_S = 300.0
# The plug installer and queue load this file alone, without the router package.
_home = os.environ.get("HEAVY_HOME", "").strip()
HOME = os.path.abspath(_home) if _home else pwd.getpwuid(os.getuid()).pw_dir
REST_FILE = os.path.join(HOME, ".local", "share", "compute-router", "outside-rest.json")
NAME = re.compile(r"[a-z][a-z0-9-]{0,30}")
MODULES = os.path.join(os.path.dirname(os.path.dirname(os.path.realpath(__file__))), "plugs")
_WARNED: set[str] = set()
_ALIAS: dict[str, str] = {}


def plug_folder() -> str | None:
    """The folder of plug sockets: $XDG_RUNTIME_DIR/heavy/plugs on Linux, ~/Library/Caches/heavy/plugs on macOS (a
    socket path there must stay under 104 bytes). None when Linux has no runtime folder for this uid."""
    if sys.platform == "darwin":
        return os.path.join(HOME, "Library", "Caches", "heavy", "plugs")
    runtime = os.environ.get("XDG_RUNTIME_DIR") or "/run/user/%d" % os.getuid()
    return os.path.join(runtime, "heavy", "plugs") if os.path.isdir(runtime) else None


class Plug(NamedTuple):
    name: str
    path: str


class Hello(NamedTuple):
    name: str
    label: str
    version: str
    health: str
    why: str


@final
class Offer(NamedTuple):
    take: bool
    why: str
    cost: str
    eta_s: float
    cls: str
    valid_s: float
    ticket: str = ""

    def _safe_repr(self) -> str:
        """Without the ticket: an offer in a log line or a traceback must not carry it."""
        return "Offer(take=%r, why=%r, cost=%r, eta_s=%r, cls=%r, valid_s=%r, ticket=%s)" % (
            *self[:6], "<set>" if self.ticket else "''")

    __repr__ = _safe_repr


class Quote(NamedTuple):
    """The answer of `quote`: the fields of an offer without a ticket. It holds nothing and starts nothing."""
    take: bool
    why: str
    cost: str
    eta_s: float
    cls: str
    valid_s: float


class End(NamedTuple):
    exit: int
    stage: str
    infra: bool
    why: str
    copied: int
    env_id: str
    refused: str | None
    out_overflow: bool
    facts: dict[str, object]


@final
class PlugError(Exception):
    """absent, slow, invalid or unknown (the plug does not know the op): the caller treats it as no."""

    def __init__(self, kind: str, why: str) -> None:
        super().__init__(why)
        self.kind, self.why = kind, why


def _site_settings() -> dict[str, object]:
    import site_config
    return site_config.load(site_config.source(caller=False))


def _outside_settings(site: Mapping[str, object] | None) -> dict[str, object]:
    return cast("dict[str, object]", (site or {}).get("outside_runners") or {})


def paid_allowed(site: Mapping[str, object] | None = None) -> bool:
    """The site setting outside_runners.allow_paid; anything but true is false. site: the loaded site settings, by
    default those of the release or home site file: a caller's COMPUTE_SITE_CONFIG cannot allow paid runs."""
    return _outside_settings(_site_settings() if site is None else site).get("allow_paid") is True


def system_config() -> ModuleType:
    """router/system_config.py of this release, loaded by path (plugs/install.py loads this file by path)."""
    spec = importlib.util.spec_from_file_location(
        "outside_system_config", os.path.join(os.path.dirname(os.path.realpath(__file__)), "system_config.py"))
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    cast(SourceFileLoader, spec.loader).exec_module(module)
    return module


def this_host(site_file: str | None = None) -> str:
    """This host's name in the site's host lists: COMPUTE_CALLER, else the callers.hosts entry of the routing.json
    beside the site file (with the host names of its system file) that lists the short host name, else the short
    host name. site_file: by default the release or home site file, never a caller's COMPUTE_SITE_CONFIG."""
    name = os.environ.get("COMPUTE_CALLER", "").strip()
    if name:
        return name
    if site_file is None:
        import site_config
        site_file = site_config.source(caller=False)
    if site_file not in _ALIAS:
        short = socket.gethostname().split(".")[0].lower()
        _ALIAS[site_file] = short
        try:
            routing = os.path.join(os.path.dirname(site_file), "routing.json")
            read_routing = cast("Callable[[str], dict[str, dict[str, dict[str, object]]]]", getattr(system_config(), "read_routing"))
            hosts = (read_routing(routing).get("callers") or {}).get("hosts") or {}
            for alias, entry in hosts.items():
                hostnames = cast("dict[str, Iterable[object]]", entry or {}).get("hostnames", ())
                if short in [str(one).split(".")[0].lower() for one in hostnames or ()]:
                    _ALIAS[site_file] = alias
                    break
        except (OSError, ValueError, AttributeError, TypeError):
            pass
    return _ALIAS[site_file]


def registered(site: Mapping[str, object] | None = None, host: str | None = None, modules: str | None = None) -> list[str]:
    """The names of the plugs that the site file registers for this host, sorted: outside_runners.plugs is
    {name: [host, ...]}. A name is used only when it matches NAME and plugs/<name>/ of this release is a real folder;
    a registered name with no folder is named once on stderr and counts as not installed. site: by default the
    settings of the release or home site file: a caller's COMPUTE_SITE_CONFIG cannot register a plug."""
    table = _outside_settings(_site_settings() if site is None else site).get("plugs")
    host = this_host() if host is None else host
    found: list[str] = []
    modules = MODULES if modules is None else modules
    entries = cast("dict[object, object]", table).items() if isinstance(table, dict) else ()
    for name, hosts in sorted(entries, key=lambda pair: cast(str, pair[0])):
        if not (isinstance(name, str) and NAME.fullmatch(name) and isinstance(hosts, list) and host in hosts):
            continue
        folder = os.path.join(modules, name)
        if os.path.isdir(folder) and not os.path.islink(folder):
            found.append(name)
        elif name not in _WARNED:
            _WARNED.add(name)
            print("[heavy] plug %s is registered but %s is not a folder: local hosts only" % (name, folder),
                  file=sys.stderr)
    return found


def _ours(info: os.stat_result, kind: Callable[[int], bool]) -> bool:
    return info.st_uid == os.getuid() and kind(info.st_mode)


def plugs(folder: str | None = None, names: Iterable[str] | None = None) -> list[Plug]:
    """The plugs of this host: each registered name (names; default registered()) with a `<name>.sock` socket in the
    folder. The folder must be a real folder of our uid with mode 0700, each socket a real socket of our uid;
    anything else is skipped, and so is the socket of a name that is not registered. [] = local hosts only."""
    names, folder = (registered() if names is None else names), (folder or plug_folder())
    info = None
    with suppress(OSError):
        info = os.lstat(folder) if folder and names else None
    if folder is None or info is None or not _ours(info, stat.S_ISDIR) or stat.S_IMODE(info.st_mode) & 0o077:
        return []
    found: list[Plug] = []
    for name in names:
        path = os.path.join(folder, name + ".sock")
        with suppress(OSError):
            if _ours(os.lstat(path), stat.S_ISSOCK):
                found.append(Plug(name, path))
    return found


def _check_socket(plug: Plug) -> None:
    try:
        info = os.lstat(plug.path)
    except OSError:
        raise PlugError("absent", "plug absent")
    if not _ours(info, stat.S_ISSOCK):
        raise PlugError("absent", "plug socket is not ours")


class _Lines:
    """Newline-delimited JSON from one connection, each read bounded by a monotonic deadline."""

    def __init__(self, sock: socket.socket) -> None:
        self.sock: socket.socket = sock
        self.buffer: bytes = b""

    def read(self, deadline: float) -> dict[str, object] | None:
        """The next line as a dict with v == V, or None at end of stream. PlugError slow or invalid."""
        while b"\n" not in self.buffer:
            if len(self.buffer) > LINE_MAX:
                raise PlugError("invalid", "plug reply invalid: line too long")
            left = deadline - time.monotonic()
            if left <= 0:
                raise PlugError("slow", "plug slow")
            self.sock.settimeout(left)
            try:
                chunk = self.sock.recv(65536)
            except socket.timeout:
                raise PlugError("slow", "plug slow")
            except OSError:
                return None
            if not chunk and self.buffer:
                raise PlugError("invalid", "plug reply invalid: no newline")
            if not chunk:
                return None
            self.buffer += chunk
        line, self.buffer = self.buffer.split(b"\n", 1)
        if len(line) > LINE_MAX:
            raise PlugError("invalid", "plug reply invalid: line too long")
        return _reply(line)


def _reply(line: bytes) -> dict[str, object]:
    try:
        raw = cast(object, json.loads(line))
    except (ValueError, RecursionError):
        raise PlugError("invalid", "plug reply invalid: not JSON")
    if not isinstance(raw, dict):
        raise PlugError("invalid", "plug reply invalid: not an object")
    value = cast("dict[str, object]", raw)
    version = value.get("v")
    if type(version) is not int or version != V:
        raise PlugError("invalid", "plug reply invalid: v is %r" % (version,))
    if "error" in value:
        error = str(value["error"])[:160]
        raise PlugError("unknown" if error.startswith("unknown op") else "invalid",
                        "plug refused the request: %s" % error)
    return value


def _open(plug: Plug, request: Mapping[str, object], deadline: float) -> socket.socket:
    _check_socket(plug)
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        sock.settimeout(max(deadline - time.monotonic(), 0.001))
        sock.connect(plug.path)
        sock.sendall(json.dumps(dict(request, v=V), separators=(",", ":")).encode() + b"\n")
    except OSError as error:
        sock.close()
        if isinstance(error, socket.timeout):
            raise PlugError("slow", "plug slow")
        raise PlugError("absent", "plug absent: %s" % type(error).__name__)
    return sock


def _call(plug: Plug, request: Mapping[str, object], timeout_s: float) -> dict[str, object]:
    """One request, one reply, within one total deadline."""
    deadline = time.monotonic() + timeout_s
    sock = _open(plug, request, deadline)
    with sock:
        reply = _Lines(sock).read(deadline)
    if reply is None:
        raise PlugError("invalid", "plug reply invalid: closed without a reply")
    return reply


NUMBER = (int, float)
LIVE = ("cpu_pct", "mem_pct", "mem_used_gb", "mem_limit_gb", "cpus")


def _number(value: object) -> bool:
    return isinstance(value, NUMBER) and not isinstance(value, bool) and value == value and 0 <= value < float("inf")


def live_numbers(live: Mapping[str, object]) -> dict[str, object]:
    """The numbers of a beat's `live` that the contract keeps: the LIVE keys whose values are finite numbers >= 0."""
    return {key: live[key] for key in LIVE if _number(live.get(key))}


def _fields(value: Mapping[str, object], spec: Mapping[str, object], what: str) -> dict[str, object]:
    """The fields of spec from value, each checked: a type, a tuple of allowed values, or (type, None) for optional."""
    out: dict[str, object] = {}
    for name, rule in spec.items():
        got = value.get(name)
        kind = rule
        if isinstance(rule, tuple):
            parts = cast("tuple[object, ...]", rule)
            if len(parts) == 2 and parts[1] is None:
                if got is None:
                    out[name] = None
                    continue
                kind = parts[0]
        if isinstance(kind, tuple) and all(isinstance(one, str) for one in cast("tuple[object, ...]", kind)):
            ok = got in cast("tuple[object, ...]", kind)
        elif kind is NUMBER:
            ok = _number(got)
        else:
            ok = isinstance(got, cast("type[object] | tuple[type[object], ...]", kind)) and not (kind is int and isinstance(got, bool))
        if not ok:
            raise PlugError("invalid", "plug reply invalid: %s.%s" % (what, name))
        out[name] = got
    return out


HELLO = {"name": str, "label": str, "version": str, "health": HEALTH, "why": (str, None)}
JOB_FIELDS = ("job", "lane", "kind", "project", "age_s", "holding", "local_room")
QUOTE = {"take": bool, "why": (str, None), "cost": COSTS, "eta_s": NUMBER, "class": (str, None), "valid_s": NUMBER}
OFFER = dict(QUOTE, ticket=(str, None))
CANCEL = {"confirmed": bool, "why": (str, None)}
STATUS = {"health": HEALTH, "why": (str, None), "busy": int, "waiting": int, "starts_today": int, "by": list}
END = {"exit": int, "stage": PHASES, "infra": bool, "why": (str, None), "copied": int, "env_id": (str, None),
       "refused": (str, None), "out_overflow": bool, "facts": (dict, None)}
FACTS = {"machine": (str, None), "cpu_model": (str, None), "copy_in_s": (NUMBER, None), "warm": (bool, None),
         "seed": (dict, None), "resources": (dict, None), "phases": (dict, None), "guest_infra": (str, None),
         "cancel": (("confirmed", "unconfirmed"), None), "timeout": (bool, None), "remote_ref": (dict, None)}


def hello(plug: Plug, timeout_s: float = 1.0) -> Hello:
    one = _fields(_call(plug, {"op": "hello"}, timeout_s), HELLO, "hello")
    one["why"] = one["why"] or ""
    return Hello._make(one.values())


def status(plug: Plug, timeout_s: float = 1.0) -> dict[str, object]:
    """Display only: health, why, busy, waiting, starts_today, by [[purpose, busy, waiting]]."""
    return _fields(_call(plug, {"op": "status"}, timeout_s), STATUS, "status")


def drain(plug: Plug, for_s: float, timeout_s: float = 1.0) -> int | None:
    """Ask the plug to take no new job for for_s seconds (0 ends the drain); its runs go on. -> its busy count, or
    None when the plug does not know `drain`: the caller can then only wait for status.busy. For a deploy that
    restarts the plug, never for a job. Raises PlugError as hello does."""
    try:
        return cast(int, _fields(_call(plug, {"op": "drain", "for_s": for_s}, timeout_s), {"busy": int}, "drain")["busy"])
    except PlugError as error:
        if error.kind == "unknown":
            return None
        raise


def _strike_quietly(plug: Plug, rest_file: str | None) -> None:
    with suppress(OSError):
        strike(plug, rest_file)


def _no(why: str) -> Offer:
    return Offer(False, why, "free", 0.0, "", 0.0)


def _ask(plug: Plug, op: str, job: Mapping[str, object], needs: Mapping[str, object],
         timeout_s: float, allow_paid: bool, rest_file: str | None) -> Offer:
    """Offer or quote as an Offer with an empty ticket for a quote. A slow or invalid reply is a strike. An
    `unknown op` reply raises PlugError unknown for quote and is invalid for offer, which every plug knows."""
    with suppress(OSError):
        if resting(plug, rest_file):
            return _no("plug resting")
    try:
        one = _fields(_call(plug, dict(job, op=op, needs=needs), timeout_s), OFFER if op == "offer" else QUOTE, op)
    except PlugError as error:
        if error.kind == "unknown" and op == "quote":
            raise
        if error.kind != "absent":
            _strike_quietly(plug, rest_file)
        return _no(error.why)
    if op == "offer" and one["take"] and not one["ticket"]:
        _strike_quietly(plug, rest_file)
        return _no("plug reply invalid: offer.ticket")
    if one["take"] and one["cost"] != "free" and not allow_paid:
        return _no("paid offer refused: outside_runners.allow_paid is false")
    one.update(why=one["why"] or "", eta_s=float(cast(float, one["eta_s"])),
               valid_s=min(float(cast(float, one["valid_s"])), VALID_MAX_S),
               ticket=(one.get("ticket") or "") if one["take"] else "")
    one["class"] = one["class"] or ""
    return Offer._make(one[key] for key in OFFER)


def offer(plug: Plug, job: Mapping[str, object], needs: Mapping[str, object], timeout_s: float = 0.5,
          allow_paid: bool = False, rest_file: str | None = None) -> Offer:
    """May this plug take the job now? A take holds a place in the plug's running cap and carries the ticket that
    the job's start sends back. Never raises: absent, slow, invalid, resting and paid are take=False. A slow or
    invalid reply counts against the plug (STRIKES in STRIKE_WINDOW_S put it to rest)."""
    return _ask(plug, "offer", job, needs, timeout_s, allow_paid, rest_file)


def quote(plug: Plug, job: Mapping[str, object], needs: Mapping[str, object], timeout_s: float = 0.5,
          allow_paid: bool = False, rest_file: str | None = None) -> Quote | None:
    """Would this plug take the job now? The same request and answer as offer, but the plug holds nothing and makes
    no ticket: for a caller that will not start the job. Sends the job description only, never a path. -> None when
    the plug does not know quote (no answer: no strike, and no offer in its place); otherwise as offer, never
    raises."""
    try:
        return Quote._make(_ask(plug, "quote", {key: job[key] for key in JOB_FIELDS if key in job},
                                needs, timeout_s, allow_paid, rest_file)[:6])
    except PlugError:
        return None


def cancel(plug: Plug, job: str, lease: str, timeout_s: float = 10.0) -> bool:
    """True only when the plug confirms that the run is stopped and its machine released."""
    try:
        return cast(bool, _fields(_call(plug, {"op": "cancel", "job": job, "lease": lease}, timeout_s), CANCEL, "cancel")["confirmed"])
    except PlugError:
        return False


def _end(stage: str, why: str, facts: dict[str, object] | None = None) -> End:
    return End(INFRA_EXIT, stage, True, why, 0, "", None, False, facts or {})


def _machine(name: str | None, what: str) -> None:
    """A machine name goes into stderr lines, the queue log and a re-exec environment: no NUL and no line break."""
    if name is not None and any(char in name for char in "\0\n\r"):
        raise PlugError("invalid", "plug reply invalid: %s" % what)


EVENTS: dict[str, Mapping[str, object]] = {
    "accepted": {"lease": str, "machine": str, "cost": COSTS}, "phase": {"name": PHASES, "t": NUMBER},
    "out": {"fd": int, "b64": str}, "beat": {"t": NUMBER}, "end": END,
}


def _event(event: dict[str, object]) -> dict[str, object]:
    """A validated run event; an `out` event gets its decoded bytes as `data`. A beat's `live` is
    filtered, never rejected: a bad sample never ends a run."""
    kind = event.get("ev")
    if not isinstance(kind, str) or kind not in EVENTS:
        raise PlugError("invalid", "plug reply invalid: event %r" % (kind,))
    checked = _fields(event, EVENTS[kind], kind)
    if kind == "accepted":
        _machine(cast(str, checked["machine"]), "accepted.machine")
    elif kind == "out":
        try:
            data = base64.b64decode(cast(str, checked["b64"]), validate=True)
        except (binascii.Error, ValueError):
            raise PlugError("invalid", "plug reply invalid: out.b64")
        if checked["fd"] not in (1, 2) or len(data) > OUT_MAX:
            raise PlugError("invalid", "plug reply invalid: out")
        return dict(event, data=data)
    elif kind == "beat":
        live = event.pop("live", None)
        if isinstance(live, dict):
            event["live"] = live_numbers(cast("dict[str, object]", live))
    elif kind == "end":
        if not 0 <= cast(int, checked["exit"]) <= 255 or cast(int, checked["copied"]) < 0:
            raise PlugError("invalid", "plug reply invalid: end.exit or end.copied")
        facts = _fields(cast("dict[str, object]", checked["facts"] or {}), FACTS, "end.facts")
        _machine(cast("str | None", facts["machine"]), "end.facts.machine")
        phases = cast("dict[str, object]", facts["phases"] or {})
        _fields(phases, dict.fromkeys(phases, NUMBER), "end.facts.phases")
    return event


def start(plug: Plug, run: Mapping[str, object], on_event: Callable[[dict[str, object]], None],
          first_event_s: float = 10.0, beat_s: float = 90.0, allow_paid: bool = False, cancel_s: float = 10.0,
          rest_file: str | None = None, accept_max_s: float = ACCEPT_MAX_S, grace_s: float | None = None) -> End:
    """Run one job on the plug. run: the start fields of the contract (job, ticket, needs, root, files, argv,
    deadline_s, ...). on_event gets every validated event after `accepted`, before `end`, except a beat without
    `live`. Never raises for a plug failure: it returns an End.

    - run.deadline_s must be a positive number: without it nothing is sent (stage prepare, infra). The same for a
      grace_s that is not a finite number >= 0.
    - No event within first_event_s, a broken stream before `accepted`, or no `accepted` within accept_max_s while
      the plug beats: stage prepare, infra; the plug rests (a well-formed `end` before `accepted` is an answer).
    - `accepted` with a paid cost while paid runs are not allowed: cancel, stage prepare, infra.
    - After `accepted`, no event within beat_s or the connection closes: cancel. facts.cancel says whether the plug
      confirmed it. The end stage is never earlier than the last stage seen, and `out` means execution, so the
      caller's stage rule never requeues a command that already ran.
    - After `accepted`, no `end` within deadline_s + grace_s, whatever beats arrive: cancel; exit TIMEOUT_EXIT, not
      infra, facts.timeout true, as a local command stopped at its deadline. Beats prove liveness, not progress.
      grace_s defaults to deadline_s, at most DEADLINE_GRACE_S: a short job gets a short grace."""
    limit = _deadline(run.get("deadline_s"))
    if limit is None:
        return _end("prepare", "start needs a positive deadline_s")
    if grace_s is None:
        grace_s = min(limit, DEADLINE_GRACE_S)
    elif not _number(grace_s):
        return _end("prepare", "start needs a finite grace_s that is not negative")
    request = dict(run, op="start", require={"cost": "any" if allow_paid else "free"})
    began = time.monotonic()
    deadline = began + first_event_s
    try:
        sock = _open(plug, request, deadline)
    except PlugError as error:
        _rest_quietly(plug, rest_file)
        return _end("prepare", error.why)
    with sock:
        return _stream(_Lines(sock), plug, run, on_event, deadline, began + accept_max_s, beat_s,
                       limit, grace_s, allow_paid, cancel_s, rest_file)


def _deadline(value: object) -> float | None:
    if not isinstance(value, NUMBER) or isinstance(value, bool):
        return None
    try:
        limit = float(value)
    except OverflowError:
        return None
    return limit if 0 < limit < float("inf") else None


def _read_event(lines: _Lines, deadline: float, lease: str | None) -> dict[str, object]:
    reply = lines.read(deadline)
    if reply is None:
        raise PlugError("closed", "plug closed the run")
    event = _event(reply)
    kind = event["ev"]
    if lease is None and kind not in ("accepted", "end", "beat") and not (
            kind == "phase" and event["name"] == "prepare"):
        raise PlugError("invalid", "plug reply invalid: %s before accepted" % kind)
    return event


def _stream(lines: _Lines, plug: Plug, run: Mapping[str, object], on_event: Callable[[dict[str, object]], None],
            deadline: float, run_until: float, beat_s: float, limit: float, grace_s: float,
            allow_paid: bool, cancel_s: float, rest_file: str | None) -> End:
    lease, stage = None, "prepare"
    while True:
        try:
            event = _read_event(lines, deadline, lease)
        except PlugError as error:
            if lease is None:
                _rest_quietly(plug, rest_file)
                return _end("prepare", error.why)
            return _interrupted(plug, run, lease, cancel_s, error, run_until, stage, limit, grace_s)
        deadline = min(time.monotonic() + beat_s, run_until)
        kind = event["ev"]
        if kind == "accepted":
            if lease is not None:
                continue
            lease = cast(str, event["lease"])
            run_until = time.monotonic() + limit + grace_s
            deadline = min(time.monotonic() + beat_s, run_until)
            if event["cost"] != "free" and not allow_paid:
                return _end("prepare", "paid run refused: outside_runners.allow_paid is false",
                            _cancel_run(plug, run, lease, cancel_s))
        elif kind == "end":
            return _finish(event, plug, lease, stage, rest_file)
        elif kind in ("phase", "out"):
            next_stage = "execution" if kind == "out" else cast(str, event["name"])
            stage = max(stage, next_stage, key=PHASES.index)
        if lease is not None and (kind != "beat" or "live" in event):
            on_event(event)


def _interrupted(plug: Plug, run: Mapping[str, object], lease: str, cancel_s: float, error: PlugError,
                 run_until: float, stage: str, limit: float, grace_s: float) -> End:
    facts = _cancel_run(plug, run, lease, cancel_s)
    how = "confirmed" if facts["cancel"] == "confirmed" else "not confirmed"
    if error.kind == "slow" and time.monotonic() >= run_until:
        return End(TIMEOUT_EXIT, stage, False, "no end within deadline_s %g s + %g s; cancel %s" % (
            limit, grace_s, how), 0, "", None, False, dict(facts, timeout=True))
    return _end(stage, "%s; cancel %s" % (error.why, how), facts)


def _cancel_run(plug: Plug, run: Mapping[str, object], lease: str, timeout: float) -> dict[str, object]:
    return {"cancel": "confirmed" if cancel(plug, cast(str, run.get("job", "")), lease, timeout)
            else "unconfirmed", "lease": lease}


def _finish(event: dict[str, object], plug: Plug, lease: str | None, stage: str, rest_file: str | None) -> End:
    if lease is None and event["stage"] != "prepare":
        _rest_quietly(plug, rest_file)
        return _end("prepare", "plug reply invalid: end before accepted")
    fields = {**event, "stage": max(stage, cast(str, event["stage"]), key=PHASES.index),
              "why": event["why"] or "", "env_id": event["env_id"] or "",
              "facts": dict(cast("dict[str, object]", event["facts"] or {}), lease=lease)}
    return End._make(fields[key] for key in End._fields)


def _rest_quietly(plug: Plug, rest_file: str | None) -> None:
    with suppress(OSError):
        rest(plug, rest_file=rest_file)


def _with_rest(path: str | None, change: Callable[[dict[str, object]], None] | None = None) -> dict[str, object]:
    """Read (and with change, rewrite) the rest file under an exclusive lock. -> the state after the change."""
    from io_state import read_object, write_atomic
    from locks import held

    path = path or REST_FILE
    os.makedirs(os.path.dirname(path), mode=0o700, exist_ok=True)
    with held(path + ".lock"):
        state = read_object(path)
        if change is not None:
            change(state)
            write_atomic(path, json.dumps(state, sort_keys=True).encode())
        return state


def _entry(state: Mapping[str, object], plug: Plug) -> dict[str, object]:
    one = state.get(plug.name)
    return cast("dict[str, object]", one) if isinstance(one, dict) else {}


def resting(plug: Plug, rest_file: str | None = None, now: float | None = None) -> bool:
    now = time.time() if now is None else now
    until = _entry(_with_rest(rest_file), plug).get("until")
    return isinstance(until, NUMBER) and now < until


def rest(plug: Plug, seconds: float = REST_S, rest_file: str | None = None, now: float | None = None) -> None:
    now = time.time() if now is None else now

    def change(state: dict[str, object]) -> None:
        state[plug.name] = dict(_entry(state, plug), until=now + seconds, strikes=[])
    _with_rest(rest_file, change)


def strike(plug: Plug, rest_file: str | None = None, now: float | None = None) -> bool:
    """Count one slow or invalid reply. -> True when this strike put the plug to rest."""
    now = time.time() if now is None else now
    rested = False

    def change(state: dict[str, object]) -> None:
        nonlocal rested
        one = _entry(state, plug)
        previous = cast(Iterable[object], one.get("strikes") or ())
        strikes = [t for t in previous if isinstance(t, NUMBER) and now - t < STRIKE_WINDOW_S] + [now]
        rested = len(strikes) >= STRIKES
        state[plug.name] = dict(one, until=now + REST_S, strikes=[]) if rested else dict(one, strikes=strikes)
    _with_rest(rest_file, change)
    return rested
