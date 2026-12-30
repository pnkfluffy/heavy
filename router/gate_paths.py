"""Gate storage paths and caller-side reservation failures."""
from collections.abc import Callable, Iterable, Mapping
from contextlib import suppress
import hashlib
import json
import locks
import math
import os
import time
from typing import Optional, cast


RESERVATION_FAILED = "storage_reservation_failed"
RESERVE_HOST_REASON = "storage reservation: this job exhausted its attempts"


class ReserveError(RuntimeError):
    """A failed storage request and its stable retry fingerprint."""
    def __init__(self, message: str, fingerprint: str) -> None:
        super().__init__(message)
        self.fingerprint: str = fingerprint


def rule(machine: Mapping[str, object], lane: str) -> Optional[dict[str, object]]:
    value = cast("Optional[dict[str, object]]", machine.get('gate_storage'))
    if lane != 'gate' or not isinstance(value, dict):
        return None
    base = value.get('base_dir')
    floor = value.get('min_free_gb')
    if (not isinstance(base, str) or not os.path.isabs(base)
            or os.path.normpath(base) != base or not base.endswith('/compute-router.noindex')
            or isinstance(floor, bool) or not isinstance(floor, (float, int))
            or not math.isfinite(floor) or floor < 30):
        raise ValueError('invalid gate storage path or floor')
    return value


def allowed(machine: Mapping[str, object], base: object) -> bool:
    setting = rule(machine, 'gate')
    return isinstance(base, str) and base in (machine.get('base_dir', 'compute-router.noindex'),
                    setting['base_dir'] if setting else None)


def reserve_diagnostic(output: str, wt_name: object, redact: Callable[[str], str]) -> tuple[str, str]:
    """Return a safe log line and stable fingerprint for a runner refusal."""
    busy = "HEAVY_COPY_BUSY: %s: " % wt_name
    lines = [line.strip() for line in output.splitlines() if line.strip()]
    for line in reversed(lines):
        message = line.removeprefix("RuntimeError: ")
        if message in ("HEAVY_GATE_STORAGE_FLOOR",
                        "fresh caller copy reservation protocol required; no copy input was written",
                        "the same job already has a remote runner; refusing another sync",
                        "copy process guard unavailable; no copy input was written"):
            return message, message
        if message.startswith(busy):
            reason = message[len(busy):]
            if reason in ("another reserved/running/uncollected job", "unknown or linked copy metadata",
                          "unknown source commit needs a fresh copy without old Git state",
                          "copy lock held", "live process still uses copy"):
                return message, reason
            if reason.startswith("a process still uses the copy: "):
                return busy + "a process still uses the copy", "a process still uses the copy"
    return redact(output), hashlib.sha256((lines[-1] if lines else "").encode("utf-8", "replace")).hexdigest()


def reserve_fingerprint(error: BaseException) -> str:
    if isinstance(error, ReserveError):
        return error.fingerprint
    if isinstance(error, RuntimeError):
        return "%s: %s" % (type(error).__name__, error)
    return "%s: %s %s" % (type(error).__name__, getattr(error, "errno", None), getattr(error, "returncode", None))


def reserve_failure_reason(eligible: Iterable[str], excluded: Mapping[str, object], attempts: int) -> Optional[str]:
    if failed := sorted(name for name in eligible if excluded.get(name) == RESERVE_HOST_REASON):
        return "%s: %d attempts on %s" % (RESERVATION_FAILED, attempts, ", ".join(failed))


def finish_failed_reservation(why: str, rec: dict[str, object], registration: str) -> bool:
    if not why.startswith(RESERVATION_FAILED + ":"):
        return False
    with suppress(OSError):
        os.unlink(registration)
    rec.update(host=None, exit=98, attempt_class="infra", attempt_reason=RESERVATION_FAILED,
               proof_reason=RESERVATION_FAILED, command_ended=False, warning=why)
    return True


def claim_wt(base: str, registry: str, host: str, lr: str, info: Mapping[str, object], write_json_atomic: Callable[[str, object], None], avoid: Iterable[str] = (), fixed: Optional[str] = None) -> str:
    """Copy name for this job on host. A copy that another live job on the same host is using gets a sibling copy
    (<name>-s2, -s3 ...) so a second sync never rewrites files under a running job (e.g. two e2e shards)."""
    os.makedirs(registry, exist_ok=True)
    with locks.held(os.path.join(registry, ".lock"), opener=lambda path: open(path, "w")):
        busy: set[object] = set(avoid)
        for f in os.listdir(registry):
            if not f.endswith(".json") or os.path.join(registry, f) == lr:
                continue
            with suppress(ProcessLookupError, ValueError, KeyError, OSError):
                j = cast("dict[str, object]", json.load(open(os.path.join(registry, f))))
                os.kill(cast(int, j["pid"]), 0)
                if j.get("host") == host and j["pid"] != os.getpid():
                    busy.add(j.get("wt_name"))
        name, n = base, 1
        while name in busy:
            n += 1
            name = "%s-s%d" % (base, n)
        if fixed:
            name = fixed                    # a per-job overlay copy is this job's alone
        info = dict(info, host=host, wt_name=name)
        with suppress(OSError, ValueError):
            with open(lr) as stream:
                previous = cast("dict[str, object]", json.load(stream))
            if previous.get("host") == host and previous.get("placed_at"):
                # Copy claims must keep the admitted job's memory facts until execution starts.
                info.update({key: previous[key] for key in ("placed_at", "mem_peak_s", "mem_fp_gb", "mem_ask_gb") if key in previous})
        info.setdefault("placed_at", info.get("start", time.time()))
        write_json_atomic(lr, info)
    return name
