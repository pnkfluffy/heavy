"""heavy's client of ciq, the one queue.

Every function fails open: on any error the session goes dead and heavy runs its own admission code as before
(a caller with `ciq_required` waits instead: heavy.ciq_pass).
The connection stays open until heavy exits. The queue can retain a disconnected worker while its Mac job ends.
A file named OFF next to the socket turns the client off for every heavy process on its next pass.

A caller may reach the queue through an ssh socket forward on a poor link:
- The reply limit adapts. It starts at the limit that the other clients of this caller learned (see below), or at
  REPLY_COLD_S (10 s) when nothing fresh was learned (not worse than the value that a slow link needed;
  the connect limit is the same value). It follows the measured answer time
  (4 x the smoothed time + 1 s, and at least 2 x the last answer time), doubles after a call with no answer, and
  never passes REPLY_MAX_S (20 s). The
  processes of one caller share what they learned in BASE/reply-limit.json, so a new client (`heavy where` makes
  one pass only) starts with the limit that the link needs now.
- A late answer does not end the lease. The connection stays; the next call reads the late answer first (the stream
  stays in step). Only LATE_DROP calls in a row with no answer end the connection.
- After a lost connection the client connects again on its next call (no 30 s wait). When that fails too, the gap
  grows 1, 2, 4 s up to RETRY_MAX_S (5 s; under one pass, so each pass tries again).
- A pass after passes with no answer sends their count and the reply limit now (`missed`, `limit`): status.json
  `late_answers.callers` shows both.
- A file named MIRROR next to the socket holds the socket path of a second queue (the new queue in shadow mode
  before a move). The client sends it the same hello, pass, take, lost and requeue lines and reads no answer from
  it. The mirror never changes what this module returns and never waits.

Wire API 2: heavy reports `overflow_capable` (the provider ids for which it built a lease client, from its
job key of the same name); the reply's `overflow_go` (the go with its funding source, or None)
and `overflow_why` (the reason in words) answer. heavy feature-detects API.

Owned first: the hello says whether the job is `portable` (no darwin platform, container, requirement,
browser class or hard pin: the home host could run it), and a pass reports each host that the caller excluded
(heavy's reason AVOID_REASON, set only for a host whose platform fits) with the reason `avoid`, and a host that
heavy excluded after a failed attempt (EXCLUDED_REASONS) with the reason `inel`.
"""
import json
import os
import ciq_site
import socket
import sys
import time

BASE = os.environ.get("CIQ_DIR") or os.path.join(ciq_site.REAL_HOME, ".local", "share", "ciq")
SOCK = os.environ.get("CIQ_SOCK") or os.path.join(BASE, "ciq.sock")
OFF = os.path.join(BASE, "OFF")
MIRROR = os.path.join(BASE, "MIRROR")
LIMIT_FILE = os.path.join(BASE, "reply-limit.json")
LANES = frozenset({"batch", "gate", "hotfix", "release", "revert", "work"})
AVOID_REASON = "avoid-host: "
EXCLUDED_REASONS = ("infra retry: ", "storage reservation: ")
API = 2                     # wire API of this client: overflow_capable, overflow_go/_why
PROTO = 3                   # the highest queue protocol this client speaks (ciq.PROTO); sent in `hello`
WHOLE_HOST_NOTE = "whole-host slot removed; job runs as a normal job"


def _local_alias():
    """The caller's own copy host name (site hosts.local_alias; heavy's pseudo host for a job copy on the caller).
    A site file without the key, or no site file, keeps the old name "pro". Never raises: every call fails open."""
    try:
        return str(ciq_site.get("hosts.local_alias"))
    except Exception:
        return "pro"


LOCAL_HOST = _local_alias()


def _number(name, default):
    try:
        return float(os.environ.get(name) or default)
    except ValueError:
        return float(default)


REPLY_MIN_S = _number("CIQ_REPLY_MIN_S", 2.0)      # the reply limit on a healthy path
REPLY_MAX_S = max(REPLY_MIN_S, _number("CIQ_REPLY_MAX_S", 20.0))
# a client with nothing measured and no fresh shared limit starts at 10 s (the value that a slow link
# needed), not at the floor: on a slow link its first pass must not be worse than that. The limit, the connect
# limit included, then follows the answers (REPLY_MIN_S to REPLY_MAX_S).
REPLY_COLD_S = min(REPLY_MAX_S, max(REPLY_MIN_S, _number("CIQ_REPLY_COLD_S", 10.0)))
RETRY_MAX_S = _number("CIQ_RETRY_MAX_S", 5.0)      # the longest gap between two connection attempts
LATE_DROP = 3                                      # calls in a row with no answer that end the connection
LIMIT_SHARE_S = 600.0                              # a shared limit older than this is not used
_S = {"sock": None, "buf": b"", "job": None, "info": None, "reply": None, "mode": "off",
      "taken": None, "dead_at": 0.0, "since": {}, "proto": None, "rerun": False,
      # why the last pass had no answer, and the passes with no answer since the last one
      # that had one (sent with the next answered pass; the queue counts them in status.json `late_answers`)
      "miss": None, "missed": {},
      # answers that are still to come on this connection, calls in a row with no answer, failed
      # connection attempts in a row, the smoothed answer time, the reply limit now, the last look at LIMIT_FILE
      "pending": 0, "late_run": 0, "fails": 0, "rtt": None, "limit": None, "limit_at": 0.0, "limit_saved": None}
_M = {"sock": None, "job": None, "path": None, "dead_at": 0.0, "checked": 0.0, "sent": 0}      # the mirror (shadow queue)
CALLER = (socket.gethostname() or "?").split(".")[0][:40]


def reply_limit(now=None):
    """The seconds that a call waits for the queue's answer now."""
    now = time.time() if now is None else now
    if _S["limit"] is None or (_S["rtt"] is None and now - _S["limit_at"] >= 5.0):
        # no answer measured by this process yet: use what the other clients of this caller learned
        _S["limit_at"] = now
        shared = None
        try:
            with open(LIMIT_FILE) as stream:
                row = json.load(stream)
            if now - float(row["at"]) <= LIMIT_SHARE_S:
                shared = float(row["limit"])
        except (OSError, ValueError, KeyError, TypeError):
            pass
        base = (REPLY_COLD_S if shared is None else REPLY_MIN_S) if _S["limit"] is None else _S["limit"]
        _S["limit"] = min(REPLY_MAX_S, max(REPLY_MIN_S, base, shared or 0.0))
    return _S["limit"]


def _share_limit(now):
    """Tell the other clients of this caller the limit, when it moved by a quarter or more. Never raises."""
    limit, saved = _S["limit"], _S["limit_saved"]
    if saved is not None and abs(limit - saved) < 0.25 * saved:
        return
    _S["limit_saved"] = limit
    try:
        tmp = "%s.%d.tmp" % (LIMIT_FILE, os.getpid())
        with open(tmp, "w") as stream:
            json.dump({"limit": round(limit, 2), "at": round(now, 1), "rtt": None if _S["rtt"] is None else round(_S["rtt"], 3),
                       "pid": os.getpid()}, stream)
        os.replace(tmp, LIMIT_FILE)
    except OSError:
        pass


def _answered(seconds, now=None):
    """One call got its answer in `seconds`: the limit follows the answer time (up at once, down a quarter a call)."""
    now = time.time() if now is None else now
    _S["late_run"] = 0
    _S["rtt"] = seconds if _S["rtt"] is None else 0.8 * _S["rtt"] + 0.2 * seconds
    want = min(REPLY_MAX_S, max(REPLY_MIN_S, 4.0 * _S["rtt"] + REPLY_MIN_S / 2.0, 2.0 * seconds))
    limit = reply_limit(now)
    _S["limit"] = want if want >= limit else max(want, limit - (limit - want) / 4.0)
    _share_limit(now)


def _late(now=None):
    """One call got no answer in the limit: the next one waits two times as long."""
    now = time.time() if now is None else now
    _S["late_run"] += 1
    _S["limit"] = min(REPLY_MAX_S, reply_limit(now) * 2.0)
    _share_limit(now)


def _retry_gap():
    """Seconds between a failure and the next connection attempt: 0 after the first failure, then 1, 2, 4, 8 up to
    RETRY_MAX_S."""
    fails = _S["fails"]
    return 0.0 if fails <= 1 else min(RETRY_MAX_S, float(2 ** min(fails - 2, 10)))


def _missed(why, seconds):
    """Record one pass with no answer from the queue: why in a few words, and the seconds it cost."""
    _S["miss"] = {"why": why, "s": round(float(seconds), 1), "at": time.time()}
    # few keys in the queue's counts (the limit in the text changes)
    key = "reconnect wait" if why.startswith("reconnect in") else "no answer" if why.startswith("no answer in") else why
    _S["missed"][key] = _S["missed"].get(key, 0) + 1


def last_miss():
    """{why, s, at} of the last pass that had no answer, or None. heavy names it on stderr."""
    return _S["miss"]


def why_of(message):
    """The cause class of a refusal. `policy` is a rule of the old admission code; all others are measured."""
    text = (message or "").lower()
    if text.startswith(("waiting for hotfix priority", "waiting for preland priority", "preland reserve")):
        return "policy"
    if "memory" in text or "swap" in text:
        return "mem"
    if "disk" in text:
        return "disk"
    if ("browser cap" in text or "suite cap" in text or "part cap" in text or "tiny" in text):
        return "class"
    if "probe" in text or "unavailable" in text or "unreachable" in text or "invalid" in text:
        return "down"
    return "cpu"


def event(kind, fields, timeout=None):
    """send one fact to the queue's log (server op `event`), on a connection of its own, with no job.
    -> True when the server wrote it. Never raises."""
    try:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(reply_limit() if timeout is None else timeout)
        try:
            sock.connect(SOCK)
            sock.sendall((json.dumps(dict(fields or {}, op="event", ev=kind)) + "\n").encode())
            data = b""
            while not data.endswith(b"\n"):
                part = sock.recv(65536)
                if not part:
                    break
                data += part
            return bool(json.loads(data.decode() or "{}").get("ok"))
        finally:
            sock.close()
    except (OSError, ValueError):
        return False


def overflow_check(job, path, timeout=None, job_class=None, provider=None):
    """Ask the queue's money checks before an explicit provider claim (an explicit provider-only job, a proof-set
    shard), on a connection of its own. job_class: the job class that the queue counts the check under
    (status.json overflow_check.by_class; e.g. "explicit", "proof_set"; default "unknown"); provider: the provider id
    to check (default: the first of the queue's order). -> the reply dict ({limit, mode, refuse}) or None when the
    queue gives no answer. Never raises; in shadow mode the caller claims as before."""
    try:
        limit = reply_limit() if timeout is None else timeout
        deadline = time.monotonic() + limit        # one total deadline for connect, send and every recv

        def left():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise socket.timeout("overflow_check deadline")
            return remaining

        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(left())
        try:
            sock.connect(SOCK)
            sock.settimeout(left())
            message = {"op": "overflow_check", "job": str(job or "")[:64], "path": str(path)[:40],
                       "class": str(job_class or "unknown")[:24]}
            if provider:
                message["provider"] = str(provider)[:41]
            sock.sendall((json.dumps(message) + "\n").encode())
            data = b""
            while not data.endswith(b"\n"):
                sock.settimeout(left())
                part = sock.recv(65536)
                if not part:
                    break
                data += part
            reply = json.loads(data.decode() or "{}")
            return reply if isinstance(reply, dict) else None
        finally:
            sock.close()
    except (OSError, ValueError):
        return None


def lane_of(job, environ):
    declared = str(environ.get("COMPUTE_LANE", "")).strip().lower()
    if declared in LANES:
        return declared
    priority = str(environ.get("COMPUTE_PRIORITY", "")).strip().lower()
    if job.get("hotfix"):
        return "hotfix"
    if priority == "release" or job.get("resource_kind") == "release":
        return "release"
    if job.get("preland") or job.get("lane"):
        return "gate"
    if job.get("suite"):
        return "batch"
    return "work"


def _drop(failed=True):
    """End the connection. failed=False: on purpose (OFF, a new job, heavy asks for a new hello): the next call may
    connect at once."""
    sock = _S["sock"]
    _S.update(sock=None, buf=b"", reply=None, mode="off", dead_at=time.time(), pending=0, late_run=0)
    if failed:
        _S["fails"] += 1
    else:
        _S["dead_at"] = 0.0
    if sock is not None:
        try:
            sock.close()
        except OSError:
            pass


def _readline(sock, deadline):
    """One line of the queue, or socket.timeout at the deadline, or OSError("closed")."""
    while b"\n" not in _S["buf"]:
        left = deadline - time.time()
        if left <= 0:
            raise socket.timeout()
        sock.settimeout(left)
        chunk = sock.recv(65536)
        if not chunk:
            raise OSError("closed")
        _S["buf"] += chunk
    line, _S["buf"] = _S["buf"].split(b"\n", 1)
    return line


def _stale(line):
    """The answer of an earlier call, read late. It is too old for a decision; the mode in it is still true."""
    try:
        reply = json.loads(line)
    except ValueError:
        return
    if isinstance(reply, dict) and reply.get("mode"):
        _S["mode"] = reply.get("mode", "off")


def _call(message, timeout=None, measure=True):
    """Send one line and read its answer. None = no answer in the limit (the connection stays for the late answer,
    until LATE_DROP calls in a row had none) or the connection ended. timeout: this call's own limit (the `wait` op)."""
    sock = _S["sock"]
    if sock is None:
        return None
    began = time.time()
    limit = reply_limit(began) if timeout is None else timeout
    deadline = began + limit
    sent = False
    try:
        while _S["pending"] > 0:             # late answers of earlier calls come first: the stream stays in step
            _stale(_readline(sock, deadline))
            _S["pending"] -= 1
        sock.settimeout(max(0.05, deadline - time.time()))
        sock.sendall((json.dumps(message, separators=(",", ":")) + "\n").encode())
        sent = True
        reply = json.loads(_readline(sock, deadline))
        if not isinstance(reply, dict):
            raise ValueError("reply")
        if reply.get("error") == "hello first":      # the queue does not know this connection's job (its hello was lost)
            raise OSError("hello first")
        _S["fails"] = 0
        if measure:
            _answered(time.time() - began)
        else:
            _S["late_run"] = 0
        return reply
    except socket.timeout:
        _missed("no answer in %gs" % round(limit, 1), time.time() - began)
        _late()
        if sent:
            _S["pending"] += 1               # the answer is still to come; the lease stays
        elif _S["pending"] == 0:
            _drop()                          # the send itself did not end: a part of a line may be out
            return None
        if _S["late_run"] >= LATE_DROP:
            _drop()
        return None
    except (OSError, ValueError) as exc:
        _missed("connection closed" if str(exc) == "closed" else "connection error", time.time() - began)
        _drop()
        return None


def _hello(info):
    if os.path.exists(OFF) or os.environ.get("CIQ") == "0":
        if _S["sock"] is not None:
            _drop(failed=False)
        return False
    if _S["sock"] is not None and _S["job"] == info["id"]:
        return True
    if _S["sock"] is not None:
        _drop(failed=False)
    gap = _retry_gap()
    if time.time() - _S["dead_at"] < gap:
        _missed("reconnect in %ds" % max(1, round(gap - (time.time() - _S["dead_at"]))), 0)
        return False
    began = time.time()
    try:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(reply_limit(began))
        sock.connect(SOCK)
    except OSError:
        _missed("no connection", time.time() - began)
        _S["dead_at"] = time.time()
        _S["fails"] += 1
        return False
    _S.update(sock=sock, buf=b"", job=info["id"], info=info, taken=None, requeue_why=None, pending=0, late_run=0, proto=None,
              rerun=False)
    reply = _call(dict(info, op="hello", proto=PROTO))
    if reply is None:
        # no answer in the limit: the connection stays (the hello may be on its way; its answer is read first by the
        # next call). The queue gives no order to this pass.
        return False
    if not reply.get("ok"):
        _drop()
        return False
    _S["fails"] = 0
    chosen = reply.get("proto")
    _S.update(mode=reply.get("mode", "off"),
              proto=chosen if isinstance(chosen, int) and not isinstance(chosen, bool) else 2,
              rerun=reply.get("rerun") == 1)
    return True


def rerun_ready():
    """True when the queue of this heavy's last hello orders reruns of failed tests (its reply's `rerun`). It stays
    after the connection ends: heavy asks after its job, before it starts a rerun."""
    return _S["rerun"] is True


def proto():
    """The protocol the queue chose in this connection's hello (2 for a queue from before the number), or None."""
    return _S["proto"]


# ---- the mirror: the same lines to a second queue (shadow before a move). It never waits and never raises. ---------
MIRROR_CHECK_S = 5.0
MIRROR_RETRY_S = 30.0


def _mirror_path(now):
    if now - _M["checked"] >= MIRROR_CHECK_S:
        _M["checked"] = now
        path = None
        try:
            with open(MIRROR) as stream:
                path = stream.readline().strip() or None
        except OSError:
            pass
        if path != _M["path"]:
            _mirror_drop()
            _M.update(path=path, dead_at=0.0)
    return _M["path"]


def _mirror_drop():
    sock = _M["sock"]
    _M.update(sock=None, job=None, dead_at=time.time())
    if sock is not None:
        try:
            sock.close()
        except OSError:
            pass


def _mirror(message):
    """Send one line of this job to the shadow queue too. Answers are thrown away without a wait."""
    try:
        now = time.time()
        path = _mirror_path(now)
        info = _S["info"]
        if not path or info is None or path == SOCK:
            return
        if _M["sock"] is not None and _M["job"] != info["id"]:
            _mirror_drop()
            _M["dead_at"] = 0.0
        lines = []
        if _M["sock"] is None:
            if now - _M["dead_at"] < MIRROR_RETRY_S:
                return
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.settimeout(0.2)
            try:
                sock.connect(path)
            except OSError:
                sock.close()
                _M["dead_at"] = now
                return
            _M.update(sock=sock, job=info["id"])
            lines.append(dict(info, op="hello", mirror=True))
        if message.get("op") != "hello":
            lines.append(message)
        sock = _M["sock"]
        sock.setblocking(False)
        try:
            while sock.recv(65536):          # throw the answers away; an empty read = the shadow queue closed
                pass
            raise OSError("closed")
        except (BlockingIOError, InterruptedError):
            pass
        sock.settimeout(0.2)
        sock.sendall(b"".join((json.dumps(line, separators=(",", ":")) + "\n").encode() for line in lines))
        _M["sent"] += len(lines)
    except Exception:
        _mirror_drop()


def capable_ids(value):
    """The provider ids of heavy's job key overflow_capable (a list of ids; anything else = none)."""
    if not isinstance(value, (list, tuple)):
        return []
    return [one[:41] for one in value if isinstance(one, str) and one][:8]


def _info(job, cls, forced, hard_pin, dry, started, want, environ):
    try:
        submitted = float(environ.get("HEAVY_REEXEC_QUEUED_AT") or started)
    except (TypeError, ValueError):
        submitted = started
    # A job keeps the earliest queue time that this process has seen for it. A new hello after the queue service
    # restarts must not make an old job look new.
    key = str(job.get("job") or os.getpid())
    peak = job.get("peak") or {}
    if key not in _S["since"] and peak.get("timing_sensitive"):
        sys.stderr.write("[ciq] " + WHOLE_HOST_NOTE + "\n")
    submitted = _S["since"][key] = min(submitted, _S["since"].get(key, submitted))
    stage = job.get("stage_resources") or {}
    cpu = peak.get("cpus") or job.get("reservation_cpus") or (want[0] if want else 1) or 1     # the CPUs that admission asks for
    rerun = (job.get("rerun_mode") if job.get("rerun_mode") in ("shadow", "on") else "shadow") if job.get("rerun_of") else None
    return {"id": str(job.get("job") or os.getpid()), "pid": os.getpid(), "project": str(job.get("project") or job.get("root") or "")[-60:],
            "admission_class": str(job.get("admission_class") or ""),
            **({"part": job["part"]} if job.get("part") else {}),
            **({"caller_origin": job["caller_origin"]} if "caller_origin" in job else {}),
            **({"merge_batch": job["merge_batch"]} if job.get("merge_batch") and rerun != "shadow" else {}),
            **({"prefer_not": [str(host)[:64] for host in job["prefer_not"][:8]], "prefer_until": job.get("prefer_until")}
               if isinstance(job.get("prefer_not"), list) and job["prefer_not"] else {}),
            **({"rerun": rerun} if rerun else {}),
            **({"cpu_line_pct": stage["cpu_line_pct"]} if "cpu_line_pct" in stage else {}),
            "lane": lane_of(job, environ), "class": cls, "kind": job.get("resource_kind") or job.get("kind"),
            "cpu": float(cpu), "cpu_family_p90": peak.get("family_p90"),
            "cpu_early": job.get("cpu_early"),
            "cpu_early_by_host": job.get("cpu_early_by_host"),
            "mem_peak_s": job.get("mem_peak_s"), "mem_cap_gb": job.get("mem_cap_gb"),
            "portable": (job.get("os") in (None, "", "linux") and not job.get("needs_docker") and not job.get("requirements")
                         and not job.get("services") and not job.get("shared_services") and cls != "browser" and not hard_pin),
            # wire API 2: heavy sets job["overflow_capable"] (provider ids); an older heavy does not: no overflow go
            # for its jobs (fail closed)
            "overflow_capable": capable_ids(job.get("overflow_capable")),
            # this queue ignores it; an older queue release gives no go without it (a rollback)
            "funding_protocol": job.get("funding_protocol") is True,
            "take_refusal": job.get("take_refusal") is True,     # heavy does not start a refused take (older: no)
            "mem_gb": job.get("mem_gb"),               # heavy's memory ask (an older heavy sends none)
            "short": job.get("short") is True,         # heavy's short rule (an older heavy sets nothing)
            # the facts of heavy's peak rule (tiny lane, gate lane)
            "tiny": bool(peak.get("tiny")), "preland": bool(job.get("preland")),
            "dry": bool(dry), "submitted_at": submitted, "pin": forced if hard_pin else None,
            "shape": "%s|%s" % ("" if peak.get("repo") in (None, "", "None") else peak.get("repo"),
                                (peak.get("signature") or {}).get("task_shape") or (peak.get("signature") or {}).get("family") or ""),
            "urgent": str(job.get("cmd") or "").startswith("./runner.sh") and bool(job.get("preland")),
            "cmd": str(job.get("cmd") or "")[:120]}


# The probe keys that a pass sends for a fitting host. router_guards: the refusal texts
# of heavy's rules that CIQ decides by registry mode ([{"why": cause, "msg": text}]); heavy sends them only when this
# list has the key.
# load: heavy's probe [load1, load5, load15] at cpu_at; the queue's turn preference and Mac room for home-first work
# read it for a host that its own sampler does not watch (mini1).
REPORT_KEYS = ("cpu_at", "cpu_starts", "cpu_jobs", "memory_guard", "memory_asks", "disk_guard", "disk_inputs",
               "sample_at", "router_guards", "load", "cpu_grants")


def cpu_report(probe):
    report = {"cpu": probe.get("cpu_busy"), "cores": probe.get("ncpu"), "completed": probe.get("completed") or {}}
    for key in REPORT_KEYS:
        if key in probe:
            report[key] = probe[key]
    return report


def report(job, cls, forced, hard_pin, dry, started, want, candidates, capacity_reasons, incapable, slotless, probes, environ=None):
    """One admission pass of heavy, told to the queue. Returns the queue's reply, or None when there is no queue."""
    try:
        environ = os.environ if environ is None else environ
        info = _info(job, cls, forced, hard_pin, dry, started, want, environ)
        if not _hello(info):
            return None
        if not dry:
            requeue()
        fits = {name: capacity for capacity, name in candidates if name != LOCAL_HOST}
        hosts = {}
        for name, probe in probes.items():
            if name == LOCAL_HOST:
                continue
            probe = probe or {}
            row = {"cpu": probe.get("cpu_busy"), "cores": probe.get("ncpu"), "mem": probe.get("mem_free_pct")}
            if name in fits:
                row.update(fit=True, cap=round(float(fits[name]), 3))
                row.update(cpu_report(probe))
            elif name in incapable:
                row.update(fit=False, why="inel", msg=str(incapable[name])[:160])
            elif not probe:
                row.update(fit=False, why="down", msg="no probe")
            else:
                message = str(capacity_reasons.get(name) or "refused")
                row.update(fit=False, why=why_of(message), msg=message[:160])
            if not row["fit"]:
                loads = probe.get("load") or probe.get("load_raw")
                at = probe.get("cpu_at") or probe.get("_probe_t")
                if at is not None and isinstance(loads, (list, tuple)) and loads:
                    row["load_sample"] = [at, loads[0]]
            hosts[name] = row
        for name in slotless:
            hosts.setdefault(name, {"fit": False, "why": "copy", "msg": "copy-in slots full"})
        for name, why in incapable.items():
            if name not in hosts and name != LOCAL_HOST and str(why).startswith((AVOID_REASON,) + EXCLUDED_REASONS):
                hosts[name] = {"fit": False, "why": "avoid" if str(why).startswith(AVOID_REASON) else "inel",
                               "msg": str(why)[:160]}
        if home_refusal := job.get("overflow_home_refusal"):
            name, reason, detail = home_refusal
            hosts[name] = {"fit": False, "why": reason, "msg": str(detail)[:160]}
        message = {"op": "pass", "hosts": hosts}
        if job.get("merge_batch_local") is True:
            message["merge_batch_local"] = True
        if job.get("home_fallback"):
            message["home_fallback"] = True
        if _S["missed"]:
            # with the reply limit of this pass, so status.json late_answers shows it
            message.update(missed=dict(_S["missed"]), caller=CALLER, limit=round(reply_limit(), 2))
        reply = _call(message)
        _mirror({"op": "pass", "hosts": hosts})
        _S["reply"] = reply
        if reply:
            _S["missed"] = {}
            _S["miss"] = None
            _S["mode"] = reply.get("mode", "off")
        return reply
    except Exception:
        _drop()
        return None


def order(job=None, environ=None):
    """True while the queue gives the order. Then heavy's own lane yields and reserves do not apply.

    The first call says hello, so that the first pass of a job (and the one pass of `heavy where`) is in the
    queue's order too. heavy calls this without arguments; the job facts come from heavy's own _GATE_JOB."""
    try:
        if _S["sock"] is None and time.time() - _S["dead_at"] >= _retry_gap():
            if job is None:
                import sys
                job = getattr(sys.modules.get("__main__"), "_GATE_JOB", None)
            if isinstance(job, dict) and job.get("job"):
                environ = os.environ if environ is None else environ
                import sys
                began = getattr(sys.modules.get("__main__"), "_YIELD_T0", None)      # when this heavy process started
                _hello(_info(job, job.get("job_class") or "compute", None, bool(job.get("strict_pin")), bool(job.get("dry")),
                             began if isinstance(began, (int, float)) else time.time(), None, environ))
        return _S["sock"] is not None and _S["mode"] == "order" and not os.path.exists(OFF)
    except Exception:
        _drop()
        return False


def deny_reason(name):
    reply = _S["reply"] or {}
    return "queue: " + str(reply.get("merge_batch_hold") or
                          ((reply.get("deny") or {}).get(name) or {}).get("why") or "an earlier job goes first")


def overflow_reason():
    """The queue's reason for the overflow answer of the last pass, for heavy's log."""
    return "queue: " + str((_S["reply"] or {}).get("overflow_why") or "minis not full")


def take(name, provider=None, receipt=None):
    """Tell the queue that this job took the mini `name`, or a lease of the overflow provider `provider` (its id).
    Returns False when the queue refused the take; True when accepted. Otherwise None, but False for a merge batch
    job of a caller that does not start a refused take (no answer, no socket, or an unresolved earlier take: the
    queue may not know of the start, and the next report requeues)."""
    info = _S["info"] or {}
    unknown = False if info.get("take_refusal") and info.get("merge_batch") else None
    try:
        provider = provider[:41] if isinstance(provider, str) and provider else None
        if _S["sock"] is not None and _S["taken"] is None:
            _S["taken"] = provider or name
            message = {"op": "take", "host": name}
            if provider:
                message["provider"] = provider
            if provider and receipt:
                message["receipt"] = receipt
            reply = _call(message)           # no answer in the limit: the lease stays, the queue has the line
            if reply is not None and reply.get("ok") is not True:
                _S["taken"] = None
                return False
            _mirror(message)
            return True if reply is not None else unknown
    except Exception:
        _drop()
    return unknown


def take_turn(name):
    """Return true only after CIQ confirms the live turn for this host."""
    if _S["sock"] is None or _S["taken"] is not None:
        return False
    _S["taken"] = name
    message = {"op": "take", "host": name, "require_turn": True}
    reply = _call(message)
    if reply is None:
        return False    # the next report requeues an unacknowledged start
    if reply.get("ok") is not True:
        _S["taken"] = None
        return False
    _mirror({"op": "take", "host": name})
    return True


def requeue(why=None):
    """Release a taken host now. Keep the cause for the next pass if the reply is late."""
    taken = _S["taken"]
    if _S["sock"] is None or taken is None:
        return
    if why:
        _S["requeue_why"] = str(why)[:160]
    message = {"op": "requeue", "why": _S.get("requeue_why") or "back in the queue after %s" % taken}
    reply = _call(message)
    _mirror(message)
    if reply and reply.get("ok"):
        _S.update(taken=None, requeue_why=None)


def disk_finished(name):
    if _S["sock"] is not None and _S["taken"] == name:
        _call({"op": "disk_finished", "host": name}, timeout=1.0, measure=False)


def lost(name, why=None):
    try:
        if _S["sock"] is not None:
            message = {"op": "lost", "host": name, "why": str(why or "")[:160]}
            _call(message)
            _mirror(message)
    except Exception:
        _drop()


def wait(seconds):
    """Sleep up to `seconds`; return early when the queue says that something changed. False = the caller must sleep."""
    try:
        if _S["sock"] is None or _S["mode"] != "order" or seconds <= 0:
            return False
        started = time.monotonic()
        reply = _call({"op": "wait", "timeout": seconds}, timeout=seconds + max(5.0, reply_limit()), measure=False)
        if reply is None:
            return False
        if reply.get("poke"):
            time.sleep(0.2 + (os.getpid() % 10) / 10.0)      # spread the clients that wake together
        elif time.monotonic() - started < seconds - 1:
            return False
        return True
    except Exception:
        _drop()
        return False
