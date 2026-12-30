"""Find terminal failed outputs superseded by a collected rerun or a landing of the agent task that ran them
(router/agent_hooks.py: task_of, task_landed)."""
import math
import re
from bisect import bisect_right
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from datetime import datetime
from functools import lru_cache
from typing import Optional, cast

import agent_hooks
from placement import read_history
from remote.cr_remote import FAILED_OUTPUT_GRACE_S, FAILED_OUTPUT_TTL_S

Row = Mapping[str, object]
Successes = dict[tuple[object, ...], list[tuple[float, str]]]


def finished(row: Row) -> float:
    stamp = row.get("finished_at")
    if type(stamp) in (float, int) and math.isfinite(cast(float, stamp)):
        return cast(float, stamp)
    try:
        return datetime.fromisoformat(cast(str, row["ts"])).timestamp() + float(cast(float, row["duration_s"]))
    except (KeyError, TypeError, ValueError, OverflowError):
        return 0


def valid_attempt(job: object) -> bool:
    return isinstance(job, str) and re.fullmatch(r"[0-9]{14}-[0-9a-f]{4}", job) is not None


def rerun_keys(row: Row) -> Iterator[tuple[object, ...]]:
    root = row.get("root_job")
    if valid_attempt(root):
        yield ("attempt-group", root)
    identity = tuple(row.get(field) for field in ("repo", "worktree", "task"))
    if not all(isinstance(value, str) and value for value in identity):
        return
    key = row.get("output_rerun_key")
    if isinstance(key, str) and re.fullmatch(r"[0-9a-f]{64}", key):
        yield ("same-run", *identity, key)
    elif key is None:
        command = row.get("cmd")
        proof = row.get("proof_reconcile")
        pulls = cast(Row, proof).get("pull_paths") if isinstance(proof, dict) else None
        if (isinstance(command, str) and 0 < len(command) < 1000 and isinstance(pulls, list)
                and pulls and all(isinstance(path, str) for path in cast("list[object]", pulls))):
            yield ("legacy-run", *identity, row.get("cwd"), command, tuple(sorted(cast("list[str]", pulls))))


def _reruns(row: Row, ended: float, successes: Successes, cutoff: float) -> list[tuple[float, str, str]]:
    """The first collected success after the failure under each rerun key, when it ended by cutoff."""
    evidence: list[tuple[float, str, str]] = []
    for key in rerun_keys(row):
        matches = successes.get(key, [])
        index = bisect_right(matches, (ended, "\uffff"))
        if index < len(matches) and matches[index][0] <= cutoff:
            evidence.append((matches[index][0], "rerun", matches[index][1]))
    return evidence


def eligible(rows: Iterable[Row], hosts: Collection[str], now: float, task_of: Callable[[Row], Optional[int]],
             landing: Callable[[int], Iterable[float]]) -> dict[str, list[dict[str, object]]]:
    """task_of(row) -> the agent task of a job or None; landing(task) -> the times its work landed."""
    successes: Successes = {}
    failures: list[tuple[float, Row]] = []
    for row in rows:
        job = row.get("job")
        if (not valid_attempt(job) or row.get("command_ended") is not True
                or not now - FAILED_OUTPUT_GRACE_S <= (ended := finished(row)) <= now):
            continue
        copy_result = row.get("copy_back")
        copy_back = cast(Row, copy_result).get("ok") if isinstance(copy_result, dict) else None
        if row.get("host") in hosts and type(row.get("command_exit")) is int and row["command_exit"] != 0 and copy_back is False:
            failures.append((ended, row))
        elif type(row.get("command_exit")) is int and row["command_exit"] == row.get("exit") == 0 and copy_back is True:
            for key in rerun_keys(row):
                successes.setdefault(key, []).append((ended, cast(str, job)))
    successes = {key: sorted(matches) for key, matches in successes.items()}
    landings = lru_cache(maxsize=None)(landing)
    cutoff = now - FAILED_OUTPUT_TTL_S
    selected: dict[str, list[dict[str, object]]] = {}
    for ended, row in failures:
        if now - ended < FAILED_OUTPUT_TTL_S:
            continue
        evidence = _reruns(row, ended, successes, cutoff)
        task = task_of(row)
        if not evidence and task is not None:
            evidence.extend((at, "landed", str(task)) for at in landings(task) if ended < at <= cutoff)
        if evidence:
            at, kind, witness = min(evidence)
            selected.setdefault(cast(str, row["host"]), []).append(dict(
                job=row["job"], exit=row["command_exit"], at=at, kind=kind, witness=witness))
    return selected


@lru_cache(maxsize=1)
def for_cleanup(log: str, home: str, hosts: tuple[str, ...], now: float) -> dict[str, list[dict[str, object]]]:
    return eligible(read_history([log]), hosts, now, lambda row: agent_hooks.task_of(row, home),
                    lambda task: agent_hooks.task_landed(task, home))
