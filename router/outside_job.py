"""Heavy's side of one job on an outside runner plug (router/outside.py): pure functions that heavy.py calls.

Heavy asks a plug only on a queue go. Standard library only."""
from __future__ import annotations

import math
import re
import time
from collections.abc import Collection, Iterable, Mapping, MutableMapping
from typing import BinaryIO, TextIO, cast, final

import outside
from typed import object_map

REMOVED_FLAG = re.compile(r"--(?:provider|provider-size|[a-z0-9]+-only|[a-z0-9]+-size)")
REMOVED_VALUED = re.compile(r"--(?:provider|provider-size|[a-z0-9]+-size)")
REMOVED_ENV = re.compile(r"COMPUTE_(?:PROVIDER|[A-Z0-9]+_ONLY)")
REMOVED_NOTICE = ("heavy: ignored removed option(s) %s: outside runners start only on a queue go; "
                  "this job runs as a normal job")


def removed_options(argv: list[str], environ: Mapping[str, str | None], valued: Collection[str]) -> tuple[list[str], list[str], list[str]]:
    """The options and variables of the removed provider-only path, taken out of one call.

    argv: heavy's words after the program name. Only heavy's own option position is read: the words before the
    command (after `where`), up to `--` or the first word that is no option. valued: heavy's options that take a
    value, so a value is never read as an option. -> (argv without them, the environment names to drop, their
    names for the notice)."""
    head = argv[:1] if argv[:1] == ["where"] else []
    words, kept, names = list(argv[len(head):]), list[str](), list[str]()
    while words and words[0].startswith("-") and words[0] != "--":
        word = words.pop(0)
        removed = REMOVED_FLAG.fullmatch(word) is not None
        (names if removed else kept).append(word)
        takes_value = REMOVED_VALUED.fullmatch(word) is not None if removed else word in valued
        if takes_value:
            if not removed:
                kept.extend(words[:1])
            del words[:1]
    drop = sorted(name for name, value in environ.items() if REMOVED_ENV.fullmatch(name) and value not in (None, ""))
    return head + kept + words, drop, names + drop


NAME = re.compile(r"[a-z0-9][a-z0-9_.-]{0,40}")
OUTSIDE_DEADLINE_S = 21600
OUT_CAP_BYTES = 64 << 20
WHY_MAX = 160
ENV_PREFIX = "HEAVY_OUTSIDE_"


def go(placement: object) -> tuple[str, str] | None:
    """The queue's go for an outside start -> (plug, class), or None (fail closed). The old go names the plug as
    `provider` and the class as `source.id`; the new go has `plug` and `class`. Only in order mode with the queue
    owning the overflow rule."""
    fields = object_map(placement)
    if (fields.get("mode"), fields.get("overflow")) != ("order", "queue"):
        return None
    found = object_map(fields.get("overflow_go"))
    plug = found.get("plug") or found.get("provider")
    cls = found.get("class") or object_map(found.get("source")).get("id")
    if all(isinstance(one, str) and NAME.fullmatch(one) for one in (plug, cls)):
        return cast(str, plug), cast(str, cls)
    return None


def upper(plug: str) -> str:
    """A plug name in a variable name: upper-cased, other characters as _."""
    return re.sub(r"[^A-Z0-9]", "_", plug.upper())


def switch(plug: str, suffix: str) -> str:
    """A caller switch named after a plug: COMPUTE_<PLUG>_<SUFFIX>."""
    return "COMPUTE_%s_%s" % (upper(plug), suffix)


def plug_env_prefix(plug: str) -> str:
    """HEAVY_<PLUG>_: the variables of a plug's own service. They never reach a job."""
    return "HEAVY_%s_" % upper(plug)


def needs(os_filter: object, cpus: int | str, mem_gib: float | None, capabilities: Iterable[str] | None,
          browser: object, docker: object, services: object, timing_sensitive: object, whole_host: object,
          git: object, commit: str | None, repo: str | None, node: str | None, gate: object) -> dict[str, object]:
    """The job's declared needs: one canonical object for `offer` and `start` (the plug binds its ticket to it)."""
    return {"os": os_filter or None, "arch": None, "cpus": max(1, int(cpus)), "mem_gib": mem_gib or None,
            "disk_gib": None, "capabilities": sorted(capabilities or ()), "browser": bool(browser),
            "docker": bool(docker), "services": bool(services), "secret_env": False,
            "timing_sensitive": bool(timing_sensitive), "whole_host": bool(whole_host), "git": git,
            "commit": commit or None, "repo": repo or None, "node": node or None, "gate": bool(gate)}


SECRET_NAME = ("SECRET", "TOKEN", "PASSWORD", "PASSWD", "CREDENTIAL", "PRIVATE_KEY", "API_KEY", "ACCESS_KEY",
               "AUTHORIZATION")


def secret_environment(environment: Iterable[object]) -> bool:
    """True when an environment name looks like a secret: an outside runner gets no credential."""
    return any(word in str(key).upper() for key in environment for word in SECRET_NAME)


REFUSAL_BACKOFF_S = 60.0
PERMANENT_REASON = re.compile(
    r"the runner is \S+, the job needs \S+$|the runner has no Docker|the runner starts no services|" +
    r"the caller asked for local hosts only|the job needs a whole host|the job is timing sensitive|" +
    r"the job needs secrets;|needs\.capabilities must be |host capability: |no Git mirror for the caller's tree|" +
    r"Node .{1,40} missing from the runner profile$|lease_memory_too_small$|git_mirror_unavailable$|" +
    r"browser_isolation_required$|unsupported_environment_path$|not eligible\b|argv\b|start needs require\.cost |start refused:"
)
TRANSIENT_START = re.compile(r"start refused:.*(?:mount table is unreadable|changed its mount during the check|" +
                             r"changed during the check| is unreadable \()", re.S)
REFUSALS_ENV = ENV_PREFIX + "REFUSALS"
NOT_BEFORE_ENV = ENV_PREFIX + "RETRY_NOT_BEFORE"
REFUSED_PREFIX = ENV_PREFIX + "REFUSED_"


def retry_clock() -> float:
    """Use the same clock before and after exec, including on macOS Python 3.9."""
    return time.clock_gettime(time.CLOCK_MONOTONIC)


def refusals(environ: Mapping[str, str], plug: str = "") -> tuple[int, float]:
    """Read the count and deadline across re-exec. A permanent refusal or invalid state has no finite deadline."""
    try:
        count = int(environ.get(REFUSALS_ENV) or 0)
        not_before = float(environ.get(NOT_BEFORE_ENV) or 0)
        valid = count >= 0 and 0 <= not_before < math.inf and REFUSED_PREFIX + plug not in environ
        return count, not_before if valid else math.inf
    except ValueError:
        return 0, math.inf


def may_ask(environ: Mapping[str, str], now: float, plug: str) -> str | None:
    _, not_before = refusals(environ, plug)
    return "permanent_refusal" if not_before == math.inf else "retry_backoff" if now < not_before else None


def count_refusal(environ: MutableMapping[str, str], now: float, plug: str, why: str | None = None) -> None:
    """Record one refusal. A standing restriction blocks this plug. Other refusals wait 60 s, then 120 s."""
    count, not_before = refusals(environ, plug)
    if not_before == math.inf:
        return
    count += 1
    reason = (why or "").removeprefix("start: ").removeprefix("claim refused: ")
    if PERMANENT_REASON.match(reason) and not TRANSIENT_START.match(reason):
        environ[REFUSED_PREFIX + plug] = "1"
    else:
        environ[NOT_BEFORE_ENV] = repr(now + REFUSAL_BACKOFF_S * min(count, 2))
    environ[REFUSALS_ENV] = str(count)


REQUEUE_LIMIT = 3
REQUEUES_ENV = ENV_PREFIX + "REQUEUES"


def count_requeue(environ: MutableMapping[str, str]) -> bool:
    """Count a non-refusal requeue. True when the job must wait for local hosts, including on invalid state."""
    try:
        count = int(environ.get(REQUEUES_ENV) or 0) + 1
    except ValueError:
        count = REQUEUE_LIMIT
    count = min(count, REQUEUE_LIMIT) if count > 0 else REQUEUE_LIMIT
    environ[REQUEUES_ENV] = str(count)
    return count >= REQUEUE_LIMIT


def start_request(job: Mapping[str, object], job_id: str, offer: outside.Offer, job_needs: Mapping[str, object],
                  root: str, files: Iterable[str], never_sync_globs: Iterable[str] | None, rel_cwd: str,
                  argv: Iterable[str], env: Mapping[str, str], env_paths: object, pulls: Iterable[str],
                  pull_changed: bool, default_node: str | None, remote_ref: str | None, git_commit: str | None,
                  git_refs: Iterable[str] | None, node_heap_gib: float | None, deadline_s: float,
                  queued_at: float | str | None) -> dict[str, object]:
    """The start fields of the contract (section 3). `require` is set by outside.start. The class is the offer's:
    the ticket binds it. Results come back into root. git_index is the plug's choice."""
    return {"job": job, "job_id": job_id, "ticket": offer.ticket, "class": offer.cls, "needs": job_needs,
            "root": root, "files": list(files), "never_sync_globs": list(never_sync_globs or ()), "rel_cwd": rel_cwd,
            "argv": list(argv), "env": dict(env), "env_paths": env_paths, "pulls": list(pulls),
            "pull_changed": bool(pull_changed), "default_node": default_node, "output_root": root,
            "output_env_paths": env_paths, "remote_ref": remote_ref, "git_commit": git_commit or None,
            "git_refs": list(git_refs or ()) or None, "git_index": None, "node_heap_gib": node_heap_gib,
            "deadline_s": deadline_s, "out_cap_bytes": OUT_CAP_BYTES, "queued_at": queued_at}


class Abort(Exception):
    """Raised from the event callback to leave a run before execution: the plug cancels when the connection closes."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason: str = reason


@final
class Output:
    """The command's output of one run. Live: each `out` event goes to its stream at once. Held: the events go to
    one file (up to cap bytes) and reach the streams only with emit(), when the run is final."""

    def __init__(self, hold_path: str | None = None, cap: int | None = None) -> None:
        self.hold_path, self.size, self.overflow, self.emitted = hold_path, 0, False, False
        self.cap = OUT_CAP_BYTES if cap is None else cap
        self.file: BinaryIO | None = open(hold_path, "wb") if hold_path else None

    def write(self, fd: int, data: bytes, streams: Mapping[int, TextIO]) -> None:
        if self.file is None:
            self._send(fd, data, streams)
            return
        if self.overflow or self.size + len(data) > self.cap:
            self.overflow = True
            return
        self.size += len(data)
        self.file.write(bytes([fd]) + len(data).to_bytes(4, "big") + data)

    @staticmethod
    def _send(fd: int, data: bytes, streams: Mapping[int, TextIO]) -> None:
        stream = streams[fd]
        target = cast("BinaryIO | None", getattr(stream, "buffer", None))
        if target is not None:
            stream.flush()
            target.write(data)
            target.flush()
        else:
            stream.write(data.decode("utf-8", "replace"))
            stream.flush()

    def emit(self, streams: Mapping[int, TextIO]) -> None:
        """Print the held output, in the order it arrived. One time only."""
        if self.file is None or self.emitted:
            return
        self.emitted = True
        self.file.close()
        with open(cast(str, self.hold_path), "rb") as held:
            while len(head := held.read(5)) == 5:
                self._send(head[0], held.read(int.from_bytes(head[1:], "big")), streams)

    def close(self) -> None:
        if self.file is not None and not self.file.closed:
            self.file.close()


REFUSED = "refused"
REQUEUE = "requeue"
REMOTE_REF = "remote_ref"
COPY_BACK = "copy_back"
GUEST = "guest"
RETRY = "retry"
INFRA = "infra"
OVERFLOW = "overflow"
FINAL = "final"


def outcome(end: outside.End, accepted: bool, held_overflow: bool = False) -> str:
    """What the end of a run means, before the caller's own rules (single attempt, held output, the gate guard).
    held_overflow: heavy's own hold of the output is not complete (Output.overflow)."""
    facts = end.facts or {}
    if end.refused == "remote_ref":
        return REMOTE_REF
    if not accepted:
        return REFUSED
    if outside.PHASES.index(end.stage) < outside.PHASES.index("execution"):
        return REQUEUE
    if end.stage == "copy_back" and str(end.why or "").startswith("copy-back failed"):
        return COPY_BACK
    if end.infra:
        if facts.get("cancel") == "confirmed":
            return RETRY
        if "cancel" not in facts and (facts.get("guest_infra") or end.why == "guest infrastructure"):
            return GUEST
        return INFRA
    return OVERFLOW if end.out_overflow or held_overflow else FINAL


def timed_out(end: outside.End) -> bool:
    """True when the run was stopped at its deadline (by heavy's client or by the plug)."""
    return not end.infra and end.exit == outside.TIMEOUT_EXIT and bool(
        (end.facts or {}).get("timeout") or str(end.why or "").startswith("deadline_s"))


def cancel_unconfirmed(end: outside.End) -> bool:
    """True when the plug did not confirm that the run is stopped: another plug start could be a second run."""
    return (end.facts or {}).get("cancel") == "unconfirmed"


def guest_reason(end: outside.End) -> str:
    """The runner's own text for a guest infrastructure end."""
    return str((end.facts or {}).get("guest_infra") or end.why or "guest infrastructure")
