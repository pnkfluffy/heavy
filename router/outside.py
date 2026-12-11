"""Client of outside runner plugs: this module and tests/fixtures/outside-cases.json are the contract.

A plug is a long-lived service that serves one Unix socket in the plug folder. The site file registers each plug
with the hosts it runs on (outside_runners.plugs); heavy uses a socket only for a plug registered for this host.
Every failure (no registration, no socket, a slow, wrong or unknown-version reply, a paid offer) is a "no": the job
stays with the local hosts. Standard library only, so the queue imports this file too.
"""
import base64
import binascii
import fcntl
import importlib.util
import json
import os
import re
import socket
import stat
import sys
import time
from typing import Callable, List, NamedTuple, Optional

from remote.heavy_home import heavy_home

V = 1
INFRA_EXIT = 98                  # heavy's exit code for an infrastructure failure
TIMEOUT_EXIT = 124               # heavy's exit code of a command stopped at its deadline (reason queue_deadline)
HEALTH = ("ok", "degraded", "down")
COSTS = ("free", "paid")
PHASES = ("prepare", "transfer_in", "unpack", "execution", "copy_back")
LINE_MAX = 1 << 20               # one reply or event line; a longer line is an invalid reply
OUT_MAX = 64 << 10               # decoded bytes of one `out` event
VALID_MAX_S = 300.0              # an offer is cached at most this long, whatever the plug says
ACCEPT_MAX_S = 300.0             # a start waits this long at most for `accepted` while the plug beats
DEADLINE_GRACE_S = 60.0          # after `accepted`, a run gets deadline_s plus min(deadline_s, this) for its end
REST_S = 300.0
STRIKES = 3                      # slow or invalid replies within STRIKE_WINDOW_S put a plug to rest
STRIKE_WINDOW_S = 300.0
HOME = heavy_home()
REST_FILE = os.path.join(HOME, ".local", "share", "compute-router", "outside-rest.json")
NAME = re.compile(r"[a-z][a-z0-9-]{0,30}")
MODULES = os.path.join(os.path.dirname(os.path.dirname(os.path.realpath(__file__))), "plugs")
_WARNED = set()
_ALIAS = {}


def plug_folder():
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


class Offer(NamedTuple):
    take: bool
    why: str
    cost: str
    eta_s: float
    cls: str
    valid_s: float
    ticket: str = ""             # a take's single-use ticket: the start of this job sends it back

    def __repr__(self):
        """Without the ticket: an offer in a log line or a traceback must not carry it."""
        return "Offer(take=%r, why=%r, cost=%r, eta_s=%r, cls=%r, valid_s=%r, ticket=%s)" % (
            *self[:6], "<set>" if self.ticket else "''")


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
    refused: Optional[str]
    out_overflow: bool
    facts: dict


class PlugError(Exception):
    """absent, slow, invalid or unknown (the plug does not know the op): the caller treats it as no."""

    def __init__(self, kind, why):
        super().__init__(why)
        self.kind = kind
        self.why = why


def paid_allowed(site=None):
    """The site setting outside_runners.allow_paid; anything but true is false. site: the loaded site settings, by
    default those of the release or home site file: a caller's COMPUTE_SITE_CONFIG cannot allow paid runs."""
    if site is None:
        import site_config
        site = site_config.load(site_config.source(caller=False))
    return ((site or {}).get("outside_runners") or {}).get("allow_paid") is True


def system_config():
    """router/system_config.py of this release, loaded by path (plugs/install.py loads this file by path)."""
    spec = importlib.util.spec_from_file_location(
        "outside_system_config", os.path.join(os.path.dirname(os.path.realpath(__file__)), "system_config.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# ---- discovery -----------------------------------------------------------------------------------------------
def this_host(site_file=None):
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
            hosts = (system_config().read_routing(routing).get("callers") or {}).get("hosts") or {}
            for alias, entry in hosts.items():
                if short in [str(one).split(".")[0].lower() for one in (entry or {}).get("hostnames") or []]:
                    _ALIAS[site_file] = alias
                    break
        except (OSError, ValueError, AttributeError, TypeError):
            pass
    return _ALIAS[site_file]


def registered(site=None, host=None, modules=None):
    """The names of the plugs that the site file registers for this host, sorted: outside_runners.plugs is
    {name: [host, ...]}. A name is used only when it matches NAME and plugs/<name>/ of this release is a real folder;
    a registered name with no folder is named once on stderr and counts as not installed. site: by default the
    settings of the release or home site file: a caller's COMPUTE_SITE_CONFIG cannot register a plug."""
    if site is None:
        import site_config
        site = site_config.load(site_config.source(caller=False))
    table = ((site or {}).get("outside_runners") or {}).get("plugs")
    host = this_host() if host is None else host
    found = []
    for name, hosts in sorted(table.items()) if isinstance(table, dict) else ():
        if not (isinstance(name, str) and NAME.fullmatch(name) and isinstance(hosts, list) and host in hosts):
            continue
        folder = os.path.join(MODULES if modules is None else modules, name)
        if os.path.isdir(folder) and not os.path.islink(folder):
            found.append(name)
        elif name not in _WARNED:
            _WARNED.add(name)
            print("[heavy] plug %s is registered but %s is not a folder: local hosts only" % (name, folder),
                  file=sys.stderr)
    return found


def _ours(info, kind):
    return info.st_uid == os.getuid() and kind(info.st_mode)


def plugs(folder=None, names=None) -> List[Plug]:
    """The plugs of this host: each registered name (names; default registered()) with a `<name>.sock` socket in the
    folder. The folder must be a real folder of our uid with mode 0700, each socket a real socket of our uid;
    anything else is skipped, and so is the socket of a name that is not registered. [] = local hosts only."""
    names = registered() if names is None else names
    folder = folder or plug_folder()
    try:
        info = os.lstat(folder) if folder and names else None
    except OSError:
        return []
    if info is None or not _ours(info, stat.S_ISDIR) or stat.S_IMODE(info.st_mode) & 0o077:
        return []
    found = []
    for name in names:
        path = os.path.join(folder, name + ".sock")
        try:
            if _ours(os.lstat(path), stat.S_ISSOCK):
                found.append(Plug(name, path))
        except OSError:
            continue
    return found


def _check_socket(plug):
    try:
        info = os.lstat(plug.path)
    except OSError:
        raise PlugError("absent", "plug absent")
    if not _ours(info, stat.S_ISSOCK):
        raise PlugError("absent", "plug socket is not ours")


# ---- the wire ------------------------------------------------------------------------------------------------
class _Lines:
    """Newline-delimited JSON from one connection, each read bounded by a monotonic deadline."""

    def __init__(self, sock):
        self.sock = sock
        self.buffer = b""

    def read(self, deadline):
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
            if not chunk:
                if self.buffer:
                    raise PlugError("invalid", "plug reply invalid: no newline")
                return None
            self.buffer += chunk
        line, self.buffer = self.buffer.split(b"\n", 1)
        if len(line) > LINE_MAX:
            raise PlugError("invalid", "plug reply invalid: line too long")
        try:
            value = json.loads(line)
        except (ValueError, RecursionError):
            raise PlugError("invalid", "plug reply invalid: not JSON")
        if not isinstance(value, dict):
            raise PlugError("invalid", "plug reply invalid: not an object")
        if type(value.get("v")) is not int or value["v"] != V:
            raise PlugError("invalid", "plug reply invalid: v is %r" % (value.get("v"),))
        if "error" in value:
            error = str(value.get("error"))[:160]
            raise PlugError("unknown" if error.startswith("unknown op") else "invalid",
                            "plug refused the request: %s" % error)
        return value


def _open(plug, request, deadline):
    _check_socket(plug)
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        sock.settimeout(max(deadline - time.monotonic(), 0.001))
        sock.connect(plug.path)
        sock.sendall(json.dumps(dict(request, v=V), separators=(",", ":")).encode() + b"\n")
    except socket.timeout:
        sock.close()
        raise PlugError("slow", "plug slow")
    except OSError as error:
        sock.close()
        raise PlugError("absent", "plug absent: %s" % type(error).__name__)
    return sock


def _call(plug, request, timeout_s):
    """One request, one reply, within one total deadline."""
    deadline = time.monotonic() + timeout_s
    sock = _open(plug, request, deadline)
    try:
        reply = _Lines(sock).read(deadline)
    finally:
        sock.close()
    if reply is None:
        raise PlugError("invalid", "plug reply invalid: closed without a reply")
    return reply


NUMBER = (int, float)


def _fields(value, spec, what):
    """The fields of spec from value, each checked: a type, a tuple of allowed values, or (type, None) for optional."""
    out = {}
    for name, rule in spec.items():
        got = value.get(name)
        optional = isinstance(rule, tuple) and len(rule) == 2 and rule[1] is None
        if optional and got is None:
            out[name] = None
            continue
        kind = rule[0] if optional else rule
        if isinstance(kind, tuple) and all(isinstance(one, str) for one in kind):
            ok = got in kind
        elif kind is NUMBER:
            ok = isinstance(got, NUMBER) and not isinstance(got, bool) and got == got and 0 <= got < float("inf")
        else:
            ok = isinstance(got, kind) and not (kind is int and isinstance(got, bool))
        if not ok:
            raise PlugError("invalid", "plug reply invalid: %s.%s" % (what, name))
        out[name] = got
    return out


HELLO = {"name": str, "label": str, "version": str, "health": HEALTH, "why": (str, None)}
JOB_FIELDS = ("job", "lane", "kind", "project", "age_s", "holding", "local_room")     # the request of offer and quote
QUOTE = {"take": bool, "why": (str, None), "cost": COSTS, "eta_s": NUMBER, "class": (str, None), "valid_s": NUMBER}
OFFER = dict(QUOTE, ticket=(str, None))
CANCEL = {"confirmed": bool, "why": (str, None)}
STATUS = {"health": HEALTH, "why": (str, None), "busy": int, "waiting": int, "starts_today": int, "by": list}
END = {"exit": int, "stage": PHASES, "infra": bool, "why": (str, None), "copied": int, "env_id": (str, None),
       "refused": (str, None), "out_overflow": bool, "facts": (dict, None)}
FACTS = {"machine": (str, None), "cpu_model": (str, None), "copy_in_s": (NUMBER, None), "warm": (bool, None),
         "seed": (dict, None), "resources": (dict, None), "phases": (dict, None), "guest_infra": (str, None),
         "cancel": (("confirmed", "unconfirmed"), None), "timeout": (bool, None), "remote_ref": (dict, None)}


def hello(plug: Plug, timeout_s=1.0) -> Hello:
    one = _fields(_call(plug, {"op": "hello"}, timeout_s), HELLO, "hello")
    return Hello(one["name"], one["label"], one["version"], one["health"], one["why"] or "")


def status(plug: Plug, timeout_s=1.0) -> dict:
    """Display only: health, why, busy, waiting, starts_today, by [[purpose, busy, waiting]]."""
    return _fields(_call(plug, {"op": "status"}, timeout_s), STATUS, "status")


def drain(plug: Plug, for_s, timeout_s=1.0) -> Optional[int]:
    """Ask the plug to take no new job for for_s seconds (0 ends the drain); its runs go on. -> its busy count, or
    None when the plug does not know `drain`: the caller can then only wait for status.busy. For a deploy that
    restarts the plug, never for a job. Raises PlugError as hello does."""
    try:
        return _fields(_call(plug, {"op": "drain", "for_s": for_s}, timeout_s), {"busy": int}, "drain")["busy"]
    except PlugError as error:
        if error.kind == "unknown":
            return None
        raise


def _no(why):
    return Offer(False, why, "free", 0.0, "", 0.0)


def _strike_quietly(plug, rest_file):
    try:
        strike(plug, rest_file)
    except OSError:
        pass


def _ask(plug, op, job, needs, timeout_s, allow_paid, rest_file):
    """offer or quote: (the checked reply, None) or (None, the why of a no). A slow or invalid reply is a strike. An
    `unknown op` reply raises PlugError unknown for quote and is invalid for offer, which every plug knows."""
    try:
        if resting(plug, rest_file):
            return None, "plug resting"
    except OSError:
        pass
    try:
        one = _fields(_call(plug, dict(job, op=op, needs=needs), timeout_s), OFFER if op == "offer" else QUOTE, op)
    except PlugError as error:
        if error.kind == "unknown" and op == "quote":
            raise
        if error.kind != "absent":
            _strike_quietly(plug, rest_file)
        return None, error.why
    if op == "offer" and one["take"] and not one["ticket"]:
        _strike_quietly(plug, rest_file)
        return None, "plug reply invalid: offer.ticket"
    if one["take"] and one["cost"] != "free" and not allow_paid:
        return None, "paid offer refused: outside_runners.allow_paid is false"
    return one, None


def offer(plug: Plug, job: dict, needs: dict, timeout_s=0.5, allow_paid=False, rest_file=None) -> Offer:
    """May this plug take the job now? A take holds a place in the plug's running cap and carries the ticket that
    the job's start sends back. Never raises: absent, slow, invalid, resting and paid are take=False. A slow or
    invalid reply counts against the plug (STRIKES in STRIKE_WINDOW_S put it to rest)."""
    one, why = _ask(plug, "offer", job, needs, timeout_s, allow_paid, rest_file)
    if one is None:
        return _no(why)
    return Offer(one["take"], one["why"] or "", one["cost"], float(one["eta_s"]), one["class"] or "",
                 min(float(one["valid_s"]), VALID_MAX_S), one["ticket"] or "" if one["take"] else "")


def quote(plug: Plug, job: dict, needs: dict, timeout_s=0.5, allow_paid=False, rest_file=None) -> Optional[Quote]:
    """Would this plug take the job now? The same request and answer as offer, but the plug holds nothing and makes
    no ticket: for a caller that will not start the job. Sends the job description only, never a path. -> None when
    the plug does not know quote (no answer: no strike, and no offer in its place); otherwise as offer, never
    raises."""
    job = {name: job[name] for name in JOB_FIELDS if name in job}
    try:
        one, why = _ask(plug, "quote", job, needs, timeout_s, allow_paid, rest_file)
    except PlugError:
        return None
    if one is None:
        return Quote(False, why, "free", 0.0, "", 0.0)
    return Quote(one["take"], one["why"] or "", one["cost"], float(one["eta_s"]), one["class"] or "",
                 min(float(one["valid_s"]), VALID_MAX_S))


def cancel(plug: Plug, job: str, lease: str, timeout_s=10.0) -> bool:
    """True only when the plug confirms that the run is stopped and its machine released."""
    try:
        return _fields(_call(plug, {"op": "cancel", "job": job, "lease": lease}, timeout_s), CANCEL, "cancel")["confirmed"]
    except PlugError:
        return False


def _end(stage, why, facts=None, exit_code=INFRA_EXIT):
    return End(exit_code, stage, True, why, 0, "", None, False, facts or {})


def _machine(name, what):
    """A machine name goes into stderr lines, the queue log and a re-exec environment: no NUL and no line break."""
    if name is not None and any(char in name for char in "\0\n\r"):
        raise PlugError("invalid", "plug reply invalid: %s" % what)


def _event(event):
    """A validated run event; an `out` event gets its decoded bytes as `data`."""
    kind = event.get("ev")
    if kind == "accepted":
        _machine(_fields(event, {"lease": str, "machine": str, "cost": COSTS}, "accepted")["machine"], "accepted.machine")
    elif kind == "phase":
        _fields(event, {"name": PHASES, "t": NUMBER}, "phase")
    elif kind == "out":
        _fields(event, {"fd": int, "b64": str}, "out")
        try:
            data = base64.b64decode(event["b64"], validate=True)
        except (binascii.Error, ValueError):
            raise PlugError("invalid", "plug reply invalid: out.b64")
        if event["fd"] not in (1, 2) or len(data) > OUT_MAX:
            raise PlugError("invalid", "plug reply invalid: out")
        event = dict(event, data=data)
    elif kind == "beat":
        _fields(event, {"t": NUMBER}, "beat")
    elif kind == "end":
        _fields(event, END, "end")
        if not 0 <= event["exit"] <= 255 or event["copied"] < 0:
            raise PlugError("invalid", "plug reply invalid: end.exit or end.copied")
        facts = _fields(event["facts"] or {}, FACTS, "end.facts")
        _machine(facts["machine"], "end.facts.machine")
        _fields(facts["phases"] or {}, dict.fromkeys(facts["phases"] or (), NUMBER), "end.facts.phases")
    else:
        raise PlugError("invalid", "plug reply invalid: event %r" % (kind,))
    return event


def start(plug: Plug, run: dict, on_event: Callable[[dict], None], first_event_s=10.0, beat_s=90.0,
          allow_paid=False, cancel_s=10.0, rest_file=None, accept_max_s=ACCEPT_MAX_S,
          grace_s=None) -> End:
    """Run one job on the plug. run: the start fields of the contract (job, ticket, needs, root, files, argv,
    deadline_s, ...). on_event gets every validated event after `accepted`, before `end`. Never raises for a plug
    failure: it returns an End.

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
    limit = run.get("deadline_s")
    try:
        limit = None if isinstance(limit, bool) or not isinstance(limit, NUMBER) else float(limit)
    except OverflowError:
        limit = None
    if limit is None or not 0 < limit < float("inf"):
        return _end("prepare", "start needs a positive deadline_s")
    if grace_s is None:
        grace_s = min(limit, DEADLINE_GRACE_S)
    elif isinstance(grace_s, bool) or not isinstance(grace_s, NUMBER) or not 0 <= grace_s < float("inf"):
        return _end("prepare", "start needs a finite grace_s that is not negative")
    request = dict(run, op="start", require={"cost": "any" if allow_paid else "free"})
    began = time.monotonic()
    run_until = None
    deadline = began + first_event_s
    try:
        sock = _open(plug, request, deadline)
    except PlugError as error:
        _rest_quietly(plug, rest_file)
        return _end("prepare", error.why)
    lease, stage = None, "prepare"

    def later(name):
        return name if PHASES.index(name) > PHASES.index(stage) else stage
    try:
        lines = _Lines(sock)
        while True:
            try:
                event = lines.read(deadline)
                if event is None:
                    raise PlugError("closed", "plug closed the run")
                event = _event(event)
                kind = event["ev"]
                if lease is None and kind not in ("accepted", "end", "beat") and not (
                        kind == "phase" and event["name"] == "prepare"):
                    raise PlugError("invalid", "plug reply invalid: %s before accepted" % kind)
            except PlugError as error:
                if lease is None:
                    _rest_quietly(plug, rest_file)
                    return _end("prepare", error.why)
                confirmed = cancel(plug, run.get("job", ""), lease, cancel_s)
                facts = {"cancel": "confirmed" if confirmed else "unconfirmed", "lease": lease}
                if error.kind == "slow" and time.monotonic() >= run_until:
                    return End(TIMEOUT_EXIT, stage, False, "no end within deadline_s %g s + %g s; cancel %s" % (
                        limit, grace_s, "confirmed" if confirmed else "not confirmed"), 0, "", None, False,
                        dict(facts, timeout=True))
                return _end(stage, "%s; cancel %s" % (error.why, "confirmed" if confirmed else "not confirmed"), facts)
            deadline = time.monotonic() + beat_s
            if lease is None:
                deadline = min(deadline, began + accept_max_s)
            else:
                deadline = min(deadline, run_until)
            if kind == "accepted":
                if lease is not None:
                    continue
                lease = event["lease"]
                run_until = time.monotonic() + limit + grace_s
                deadline = min(time.monotonic() + beat_s, run_until)
                if event["cost"] != "free" and not allow_paid:
                    confirmed = cancel(plug, run.get("job", ""), lease, cancel_s)
                    return _end("prepare", "paid run refused: outside_runners.allow_paid is false",
                                {"cancel": "confirmed" if confirmed else "unconfirmed", "lease": lease})
            elif kind == "phase":
                stage = later(event["name"])
            elif kind == "out":
                stage = later("execution")
            elif kind == "end":
                if lease is None and event["stage"] != "prepare":
                    _rest_quietly(plug, rest_file)
                    return _end("prepare", "plug reply invalid: end before accepted")
                return End(event["exit"], later(event["stage"]), event["infra"], event["why"] or "",
                           event["copied"], event["env_id"] or "", event["refused"], event["out_overflow"],
                           dict(event["facts"] or {}, lease=lease))
            if lease is not None and kind != "beat":
                on_event(event)
    finally:
        sock.close()


def _rest_quietly(plug, rest_file):
    try:
        rest(plug, rest_file=rest_file)
    except OSError:
        pass


# ---- rest state: one file shared by every heavy process -----------------------------------------------------
def _with_rest(path, change=None):
    """Read (and with change, rewrite) the rest file under an exclusive lock. -> the state after the change."""
    path = path or REST_FILE
    os.makedirs(os.path.dirname(path), mode=0o700, exist_ok=True)
    with open(path + ".lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            with open(path) as handle:
                state = json.load(handle)
            state = state if isinstance(state, dict) else {}
        except (OSError, ValueError):
            state = {}
        if change is not None:
            change(state)
            temporary = "%s.%d" % (path, os.getpid())
            with open(temporary, "w") as handle:
                json.dump(state, handle, sort_keys=True)
            os.replace(temporary, path)
        return state


def _entry(state, plug):
    one = state.get(plug.name)
    return one if isinstance(one, dict) else {}


def resting(plug: Plug, rest_file=None, now=None) -> bool:
    now = time.time() if now is None else now
    until = _entry(_with_rest(rest_file), plug).get("until")
    return isinstance(until, NUMBER) and now < until


def rest(plug: Plug, seconds=REST_S, rest_file=None, now=None):
    now = time.time() if now is None else now

    def change(state):
        state[plug.name] = dict(_entry(state, plug), until=now + seconds, strikes=[])
    _with_rest(rest_file, change)


def strike(plug: Plug, rest_file=None, now=None) -> bool:
    """Count one slow or invalid reply. -> True when this strike put the plug to rest."""
    now = time.time() if now is None else now
    rested = []

    def change(state):
        one = _entry(state, plug)
        strikes = [t for t in one.get("strikes") or () if isinstance(t, NUMBER) and now - t < STRIKE_WINDOW_S]
        strikes.append(now)
        if len(strikes) >= STRIKES:
            one, strikes = dict(one, until=now + REST_S), []
            rested.append(True)
        state[plug.name] = dict(one, strikes=strikes)
    _with_rest(rest_file, change)
    return bool(rested)
