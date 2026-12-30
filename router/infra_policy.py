"""Infrastructure verdicts and shared, class-scoped host health state."""
import json
import os
import re
import time
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Callable, Literal, Optional, TypedDict, cast

import io_state
import locks


_CHECKS = (
    (re.compile(r"\benospc\b|no space left on device|disk (?:is )?full"), "disk full"),
    (re.compile(r"unmounted|not mounted|missing volume|volume .*missing"), "volume unavailable"),
    (re.compile(r"docker.*(?:socket|daemon).*(?:fail|refused|unavailable|connect|permission|not running)"), "Docker unavailable"),
)
_INSTALL_CHECKS = (*_CHECKS, (re.compile(r"\b(econnreset|etimedout|eai_again)\b"), "install network error"))
_CHECKS_BY_STAGE = dict(preflight=_CHECKS, launcher=_CHECKS, preparation=_INSTALL_CHECKS, install=_INSTALL_CHECKS)


def classify(stage: str, rc: Optional[int], reason: Optional[str] = "", transport: bool = False) -> tuple[Literal["infra", "success", "command"], str]:
    """Never scan user-command output. Test logs can mention node_modules or ENOSPC."""
    text = (reason or "").lower()
    if transport:
        return "infra", "transport failure"
    if stage in ("copy_in", "copy_back") and rc:
        return "infra", stage.replace("_", " ") + " failed"
    if rc == 98 and stage != "execution":
        return "infra", "exit 98"
    if stage == "launcher" and rc == 255:
        return "infra", "launcher exit %s" % rc
    if rc and (label := next((label for check, label in _CHECKS_BY_STAGE.get(stage, ()) if check.search(text)), None)):
        return "infra", label
    return ("success", "completed") if rc == 0 else ("command", "command or unclassified preparation failure")


_HealthRecord = TypedDict("_HealthRecord", {"failures": list[float], "until": float, "reason": str, "host": str,
                                             "job_class": str}, total=False)


@dataclass(eq=False, repr=False)
class HealthStore:
    path: str
    drain_s: float = 60
    window_s: float = 600
    threshold: int = 2
    clock: Callable[[], float] = time.time

    @contextmanager
    def _locked(self) -> Generator[dict[str, _HealthRecord], None, None]:
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        with locks.held(self.path + ".lock"):
            yield (state := cast("dict[str, _HealthRecord]", io_state.read_object(self.path)))
            io_state.write_json(self.path, state)

    @staticmethod
    def _key(host: str, job_class: str) -> str:
        return json.dumps([host, job_class], separators=(",", ":"))

    def snapshot(self) -> dict[str, _HealthRecord]:
        with self._locked() as state:
            return dict(state)

    def drained(self, host: str, job_class: str) -> Optional[_HealthRecord]:
        with self._locked() as state:
            record: _HealthRecord = state.get(self._key(host, job_class)) or {}
            return record.copy() if record.get("until", 0) > self.clock() else None

    def fail(self, host: str, job_class: str, reason: str, preflight: bool = False) -> bool:
        now = self.clock()
        with self._locked() as state:
            record = state.setdefault(self._key(host, job_class), {})
            failures = [t for t in record.get("failures", []) if now - self.window_s <= t <= now]
            if not preflight:
                failures.append(now)
            record["failures"] = failures
            if drain := bool(preflight or len(failures) >= self.threshold):
                record.update(until=now + self.drain_s, reason=reason, host=host, job_class=job_class)
            return drain

    def passed(self, host: str, job_class: str) -> None:
        with self._locked() as state:
            key = self._key(host, job_class)
            record = state.get(key)
            if record and (until := record.get("until", 0)) and until <= self.clock():
                state.pop(key, None)
