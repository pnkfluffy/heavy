"""heavy's retries. A step answers each attempt with a RunOutcome: Finished (a success, or a failure that another
attempt would repeat) or Transient (a dropped connection, a timeout). Attempts is the budget of whole-command attempts
that a re-exec of heavy carries in HEAVY_INFRA_CONTEXT. Python 3.9, standard library only."""
from __future__ import annotations

import json
import math
import random
import time
from dataclasses import dataclass, field
from typing import Callable, Generic, Literal, TypeVar, Union, cast

from agent_suite import Suite, split_of
from typed import assert_never

T = TypeVar("T")
Record = dict[str, object]


@dataclass(frozen=True)
class Finished(Generic[T]):
    value: T
    kind: Literal["finished"] = "finished"


@dataclass(frozen=True)
class Transient(Generic[T]):
    value: T
    kind: Literal["transient"] = "transient"


RunOutcome = Union[Finished[T], Transient[T]]


def retry(attempt: Callable[[int], RunOutcome[T]], pause: Callable[[int, T], float | None]) -> RunOutcome[T]:
    """The first Finished outcome, or the Transient one after which pause(number, value) gives no wait."""
    number = 1
    while True:
        outcome = attempt(number)
        if outcome.kind == "finished":
            return outcome
        if outcome.kind == "transient":
            wait = pause(number, outcome.value)
            if wait is None:
                return outcome
            time.sleep(wait)
            number += 1
        else:
            assert_never(outcome)


@dataclass(frozen=True)
class Backoff:
    """The waits before attempts 2, 3, ... of a step, each plus a random 0 to jitter seconds."""
    waits: tuple[float, ...]
    jitter: float = 1.0

    @property
    def attempts(self) -> int:
        return len(self.waits) + 1

    def pause(self, number: int, left: float = math.inf) -> float | None:
        """The wait after attempt number, at most left; None after the last attempt or once no time is left."""
        if number >= self.attempts or left <= 0:
            return None
        return min(self.waits[number - 1] + (random.uniform(0, self.jitter) if self.jitter else 0), left)


def _names(value: object) -> set[str]:
    return {str(item) for item in cast("list[object]", value)} if isinstance(value, list) else set()


def _of(kind: type[T], value: object) -> T | None:
    return value if isinstance(value, kind) else None


def _record(value: object) -> Record | None:
    return cast(Record, value) if isinstance(value, dict) else None


@dataclass
class Attempts:
    """index counts the attempts already used; a retry is allowed while index < limit."""
    index: int = 0
    limit: int = 0
    root_job: str | None = None
    failed_hosts: set[str] = field(default_factory=set)
    failed_outside_machines: set[str] = field(default_factory=set)
    last_failure: Record | None = None
    ssh_retry: Record | None = None
    routed_reason: str | None = None
    suite: Suite | None = None
    single_attempt: bool = False
    pin_notice_sent: bool = False
    last_stage: object = None

    def allows(self, host: str | None, *, same_host: bool, pinned: bool) -> bool:
        """Another attempt is in the budget; a job pinned to its host retries only there."""
        return not self.single_attempt and self.index < self.limit and (same_host or not pinned) and host is not None

    def failover_refusal(self) -> str | None:
        """Why a transport failure does not move to another host; None while its one SSH failover is unused."""
        if self.ssh_retry:
            return "SSH failover already used"
        return "single attempt requested" if self.single_attempt else None

    @classmethod
    def resume(cls, saved: object, pid: int, *, reexec: bool) -> Attempts:
        """Only a re-exec with 1 to 4 attempts used resumes the budget; the process `pid` keeps its pin notice sent."""
        data = cast(Record, saved) if isinstance(saved, dict) else {}
        pin, index = data.get("pin_notice_pid") == pid, data.get("index")
        if not reexec or index not in (1, 2, 3, 4):
            return cls(pin_notice_sent=pin)
        return cls(index=cast(int, index), root_job=_of(str, data.get("root_job")), pin_notice_sent=pin,
                   failed_hosts=_names(data.get("failed_hosts")),
                   failed_outside_machines=_names(data.get("failed_outside_machines")),
                   last_failure=_record(data.get("last_failure")), ssh_retry=_record(data.get("ssh_retry")),
                   routed_reason=_of(str, data.get("routed_reason")), suite=split_of(data.get("suite")))

    def context(self, leases: list[Record], stage: Record | None, pid: int) -> str:
        pin = {"pin_notice_pid": pid} if self.pin_notice_sent else {}
        return json.dumps(dict(index=self.index, root_job=self.root_job, leases=leases,
                               failed_hosts=list(self.failed_hosts),
                               failed_outside_machines=list(self.failed_outside_machines),
                               last_failure=self.last_failure, last_stage=stage, ssh_retry=self.ssh_retry,
                               routed_reason=self.routed_reason, suite=self.suite, **pin))
