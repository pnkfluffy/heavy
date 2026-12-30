"""Read-only attempt health for the Factory."""
from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime
import os
import math
import re
import sys
from pathlib import Path
from typing import IO, TypedDict, cast

sys.path.append(str(Path(__file__).resolve().parents[2] / "router"))
from ciq_journal import Journal
from model import Obj, Row, byte_lines, items, json_lines, obj, raw, record


HOUR = 3600
HISTORY = 6 * HOUR
ADMISSION = re.compile(r"^admission identity job=(\S+)")
LAND_OUTCOMES = {
    "gate-budget": ("timeout", "gate budget exceeded", False),
    "gate-budget-retry": ("timeout", "gate budget exceeded", True),
    "gate-infra-retry": ("infra", "landing gate infrastructure failure", True),
    "host-wait": ("infra", "waiting for a host", False),
    "host-wait-retry": ("infra", "waiting for a host", True),
    "host-retry": ("infra", "landing gate infrastructure failure", True),
}
COPY_TIMEOUT = re.compile(r"^copy-in (?:slot wait|I/O timeout) job=(\S+) host=(\S+) released")
_PATTERNS = (
    (r"(?:seed_failed|shared_lower_failed)(?=.*\bssh\b.*timed?[-_ ]?out)", "infra", "copy seed failed: SSH timed out"),
    (r"\bssh connect(?:ion)? timed?[-_ ]?out", "infra", "SSH connect timed out"),
    (r"seed_failed|shared_lower_failed", "infra", "copy seed failed"),
    (r"gate[- ]budget|\bbudget exceeded\b", "timeout", "gate budget exceeded"),
    (r"host[- ]wait", "infra", "waiting for a host"),
    (r"work run cap|safety cap|run[- ]time cap|run cap|capped", "timeout", "run time cap reached"),
    (r"timed?[-_ ]?out|timeout|deadline|command over", "timeout", "attempt timed out"),
    (r"memory cap|cgroup|oom", "infra", "cgroup memory cap reached"),
    (r"sigkill|exit 137", "infra", "runner killed (SIGKILL)"),
    (r"lost runner or result|lost.host|remote exit missing|host.lost|runner.lost", "infra", "lost runner or result"),
    (r"reconnect|ssh|transport", "infra", "SSH connection interrupted"),
    (r"overload", "infra", "host overloaded"),
    (r"copy.in|unpack|workspace", "infra", "workspace setup failed"),
)
REASONS = tuple((re.compile(p, re.I | re.S), kind, label) for p, kind, label in _PATTERNS)
Issue = tuple[str, str]
_End = tuple[float, "str | None", "float | None", "Issue | None"]
_Timeouts = Mapping[tuple[str, "str | None"], list[float]]
_TimedRow = tuple[float, Row]
INFRA = ("infra", "infrastructure failure")
LAND_INFRA = ("infra", "landing gate infrastructure failure")
COPY_IN = ("timeout", "copy-in timed out")
_JOB_LABELS = ((re.compile(r"pr:([0-9]+)"), "#"),
               (re.compile(r"land-job:([a-zA-Z0-9_-]{1,32})"), "Job "),
               (re.compile(r"[0-9]{14}-([a-f0-9]{4})"), "Job "))


def number(value: object) -> float | None:
    return value if (type(value) is int or type(value) is float) and math.isfinite(value) and value >= 0 else None


def timestamp(value: object) -> float | None:
    if isinstance(value, str):
        try:
            instant = datetime.fromisoformat(value)
            return instant.timestamp() if instant.tzinfo else None
        except ValueError:
            return None
    return number(value)


def classify(reason: object, default: Issue | None = None) -> Issue | None:
    message = str(reason or "")
    return next(((kind, label) for pattern, kind, label in REASONS if pattern.search(message)), default)


def duration(row: Obj, *keys: str) -> float | None:
    return next((value for key in keys if (value := number(row.get(key))) is not None), None)


class Tail:
    """Keep byte offsets; finish a partial append on the next read."""
    def __init__(self, path: Path, limit: int, rotated: bool = False) -> None:
        self.path: Path = path
        self.limit: int = limit
        self.previous: Path | None = path.with_name(path.name + ".1") if rotated else None
        self.offsets: dict[tuple[int, int], int] = {}

    def poll(self) -> Iterator[Row]:
        for path in (self.previous, self.path):
            if path is None:
                continue
            try:
                with path.open("rb") as stream:
                    yield from self._rows(stream)
            except OSError:
                continue

    def _rows(self, stream: IO[bytes]) -> Iterator[Row]:
        """Stream the complete lines after the stored offset, at most `limit` bytes, one line in memory at a time."""
        stat = os.fstat(stream.fileno())
        key = (stat.st_dev, stat.st_ino)
        offset = self.offsets.get(key, 0)
        if offset > stat.st_size:
            offset = 0
        position = max(offset, stat.st_size - self.limit)
        partial = position > offset
        for end, line in byte_lines(stream, position, stat.st_size):
            if not line.endswith(b"\n"):
                return
            self.offsets[key] = end
            if not partial:
                yield from json_lines(line.splitlines())
            partial = False


@dataclass(frozen=True)
class Attempt:
    job: str
    at: float
    host: str | None
    kind: str
    reason: str
    retry: bool = False
    run: float | None = None


def setup_time(row: Obj) -> float:
    to_exec, queued = duration(row, "to_exec_s"), duration(row, "queued_s")
    return max(0, to_exec - queued) if to_exec is not None and queued is not None else duration(row, "sync_s") or 0


def heavy(row: Obj) -> Attempt | None:
    job, host = cast("str | None", row.get("job")), cast("str | None", row.get("host"))
    at = heavy_time(row, timestamp(row.get("ts")))
    if not job or at is None or row.get("dry"):
        return None
    retry = row.get("retrying") is True
    long_job = record(row, "long")
    enforced = bool(long_job.get("enforced"))
    issue = _heavy_issue(row, enforced, retry, host)
    if issue is None:
        return None
    if not host or row.get("command_started") is False:
        return Attempt(job, at, host, *issue, retry, 0)
    ran = duration(row, "run_s", "capped_s")
    if ran is None:
        ran = next((r for key, phases in row.items() if key.endswith("_phases")
                    and (r := duration(obj(phases), "command_s")) is not None), None)
    if ran is None and (wall := duration(row, "duration_s")) is not None:
        ran = max(0, wall - setup_time(row))
    return Attempt(job, at, host, *issue, retry, (duration(long_job, "limit_s") or ran) if enforced else ran)


def _heavy_issue(row: Obj, enforced: bool, retry: bool, host: str | None) -> Issue | None:
    limits = ((enforced or row.get("capped_s"), ("timeout", "run time cap reached")),
              (row.get("execution_timeout"), ("timeout", "attempt timed out")),
              (row.get("memory_cap_gib"), ("infra", "cgroup memory cap reached")))
    if limit := next((issue for active, issue in limits if active), None):
        return limit
    code, infra = row.get("exit"), retry or row.get("attempt_class") == "infra"
    if not infra and code in (None, 0):
        return None
    issue = classify(row.get("attempt_reason") or row.get("warning") or row.get("proof_reason"))
    timeout = ("timeout", "attempt timed out" if host else "queue deadline exceeded") if code == 124 else None
    return issue or (INFRA if infra else timeout)


def ciq_events(rows: Iterable[Obj], copy_timeouts: _Timeouts) -> tuple[dict[str, list[_End]], list[Attempt]]:
    starts: dict[str, tuple[float, str | None]] = {}
    ends: defaultdict[str, list[_End]] = defaultdict(list)
    issues: list[Attempt] = []
    events = ((at, row) for row in rows if (at := timestamp(row.get("t"))) is not None)
    for at, row in sorted(events, key=lambda e: e[0]):
        job, host, ev = cast("str | None", row.get("job")), cast("str | None", row.get("host")), row.get("ev")
        if not job:
            continue
        if ev == "start" or (host and ev == host):
            starts[job] = (at, host)
            continue
        if ev not in ("end", "requeue", "left"):
            continue
        start, start_host = starts.pop(job, (None, None))
        host = host or cast("str | None", row.get("from")) or start_host
        why = row.get("why")
        reason, ran = row.get("reason") or why, duration(row, "run_s", "ran")
        if ran is None:
            waiting = ev == "requeue" and str(why or "").startswith("back in the queue after ")
            ran = 0 if waiting else max(0, at - start) if start is not None else None
        if ev == "requeue":
            matches = copy_timeouts.get((job, host), [])
            timeout = next((t for t in matches if (start is None or start <= t) and 0 <= at - t <= 120), None)
            if timeout is not None:
                matches.remove(timeout)
                issue, ran = COPY_IN, 0
            else:
                issue = classify(reason) or ("infra", "returned to the queue")
            issues.append(Attempt(job, at, host, *issue, True, ran))
            continue
        failure = row.get("failure_class") or row.get("failureClass")
        infra = str(failure or "").lower() in ("infra", "infrastructure", "host", "runner", "lost")
        issue = classify(failure) or classify(reason) or (INFRA if infra else None)
        if ev == "end":
            ends[job].append((at, host, ran, issue))
        elif issue:
            issues.append(Attempt(job, at, None, *issue, False, 0))
    issues.extend(Attempt(job, at, host, *COPY_IN, True, 0)
                  for (job, host), times in copy_timeouts.items() for at in times)
    return ends, issues


def land_code(row: Obj) -> str | None:
    code = cast("str | None", row.get("outcome"))
    if code == "not-landed" and row.get("verdictClass") == "budget":
        return "gate-budget"
    return code if code in LAND_OUTCOMES else None


def land_events(outbox: Iterable[Obj], ledger: Iterable[Obj]) -> list[Attempt]:
    gates: dict[tuple[str, float, str], Attempt] = {}
    for row in ledger:
        if not (code := land_code(row)) or row.get("dryRun"):
            continue
        if (at := timestamp(row.get("gateFinishedAt"))) is None or (pr := row.get("pr")) is None:
            continue
        job = f"pr:{pr}"
        start = timestamp(row.get("gateStartedAt"))
        ran = duration(row, "run_s")
        if ran is None and start is not None and not code.startswith("host-wait"):
            stages = record(row, "stageSeconds")
            ran = max(0, at - start - sum(duration(stages, key) or 0
                                         for key in ("bundle", "queue", "sync", "install", "gitSetup")))
        gates[(job, at, code)] = Attempt(job, at, cast("str | None", row.get("host")), *LAND_OUTCOMES[code], ran)
    for row in outbox:
        if row.get("kind") != "cicd":
            continue
        code = cast("str | None", row.get("alert") or row.get("key"))
        if code not in ("gate-budget", "host-wait") or (at := timestamp(row.get("at"))) is None:
            continue
        pr = row.get("pr")
        job = f"pr:{pr}" if pr is not None else "land"
        if not any(abs(stamp - at) <= 10 and ((source_code == code and key == job)
                   or (code == "host-wait" and source_code == "host-retry")) for key, stamp, source_code in gates):
            gates[(job, at, code)] = Attempt(job, at, cast("str | None", row.get("host")), *LAND_OUTCOMES[code],
                                             duration(row, "run_s"))
    return list(gates.values())


def invocation_events(rows: Iterable[Obj]) -> Iterator[Attempt]:
    for row in rows:
        at = timestamp(row.get("finished_at"))
        elapsed = timestamp(row.get("started_at"))
        job = row.get("job")
        if not job or at is None:
            continue
        job = f"land-job:{job}"
        tried = row.get("attempts")
        if tried and not isinstance(tried, list):
            continue
        attempts = items(cast(object, tried))
        for index, item in enumerate(attempts):
            if not isinstance(item, dict):
                continue
            attempt = obj(cast(object, item))
            ran = duration(attempt, "run_s", "elapsed_seconds")
            # Legacy rows give ordered gate durations and the invocation start, without per-gate timestamps.
            end = timestamp(attempt.get("finished_at")) or (min(at, elapsed + ran)
                                                           if elapsed is not None and ran is not None else at)
            elapsed = end
            failure = str(attempt.get("failure_class") or attempt.get("result") or "").lower()
            fallback = LAND_INFRA if failure in ("infra", "infrastructure") else None
            issue = classify(attempt.get("reason")) or classify(failure) or fallback
            if issue:
                yield Attempt(job, end, cast("str | None", attempt.get("host")), *issue, index + 1 < len(attempts), ran)
        if not attempts and "infra" in (row.get("outcome"), row.get("error_kind")):
            yield Attempt(job, at, cast("str | None", row.get("host")), *LAND_INFRA)


def queue_facts(rows: Iterable[Obj]) -> tuple[dict[str, tuple[object, float]], _Timeouts, Obj]:
    admissions: dict[str, tuple[object, float]] = {}
    copy_timeouts: defaultdict[tuple[str, str | None], list[float]] = defaultdict(list)
    routed: dict[str, object] = {}
    for row in rows:
        message = row.get("msg")
        at = timestamp(row.get("ts"))
        if not isinstance(message, str) or at is None:
            continue
        if match := ADMISSION.match(message):
            if (pid := row.get("pid")) is not None:
                admissions[match[1]] = (pid, at)
            if routed_reason := row.get("routed_reason"):
                routed[match[1]] = routed_reason
        elif match := COPY_TIMEOUT.match(message):
            copy_timeouts[match[1], match[2]].append(at)
    return admissions, copy_timeouts, routed


def badges(rows: Iterable[Attempt]) -> Row | None:
    kinds = {row.kind for row in rows}
    retries = sum(row.retry for row in rows)
    reasons = Counter(row.reason for row in rows)
    if not kinds:
        return None
    wording = ", ".join(f"{reason} ({count} times)" if count > 1 else reason
                        for reason, count in reasons.most_common(3))
    return {"retries": retries, "kind": "timeout" if "timeout" in kinds else "infra", "reason": wording}


@dataclass
class Health:
    attempts: list[Attempt]
    by_job: dict[str, list[Attempt]]
    roots: dict[str, str]
    ended: dict[str, Row] = field(default_factory=dict)
    routed: Obj = field(default_factory=dict[str, object])

    def job(self, job: str, since: float | None = None, until: float | None = None) -> Row | None:
        return badges([a for a in self.by_job.get(self.roots.get(job, job), [])
                       if (since is None or a.at >= since) and (until is None or a.at <= until)])

    def recent(self, now: float) -> list[Attempt]:
        return [a for a in self.attempts if 0 <= now - a.at < HOUR]

    def end(self, job: str) -> Row | None:
        """The final heavy row of this job when it exited non-zero, else None."""
        return self.ended.get(job)


def collect(heavy_rows: Iterable[Row], queue_rows: Iterable[Obj], ciq_rows: Iterable[Obj], outbox_rows: Iterable[Obj],
            ledger_rows: Iterable[Obj], invocation_rows: Iterable[Obj]) -> Health:
    admissions, copy_timeouts, routed = queue_facts(queue_rows)
    ends, attempts = ciq_events(ciq_rows, copy_timeouts)
    roots: dict[str, str] = {}
    previous_by_pid: dict[tuple[object, str], tuple[str, float]] = {}
    retry_records: set[tuple[str, object, object, str | None, str]] = set()
    final: dict[str, Row] = {}
    for row in heavy_rows:
        job = cast("str | None", row.get("job"))
        if not job or row.get("dry"):
            continue
        root = cast("str | None", row.get("root_job")) or job
        roots[job] = root
        retrying = row.get("retrying")
        if row.get("exit") not in (None, 0) and retrying is not True:
            final[job] = row
        if (a := heavy(row)) is None:
            continue
        key = (job, row.get("attempt"), row.get("ts"), a.host, a.reason)
        if retrying is False and key in retry_records:
            continue
        if a.retry:
            retry_records.add(key)
        a = _reconcile(a, row, ends.get(job, []))
        attempts.append(a)
        if a.retry and (pid := row.get("pid")) is not None:
            previous_by_pid[pid, job] = (root, a.at)
    attempts.extend(Attempt(job, at, host, *issue, False, ran)
                    for job, rows in ends.items() for at, host, ran, issue in rows if issue)
    # Heavy re-exec keeps its PID and writes the new CIQ ID before the new attempt finishes.
    _link_retries(roots, admissions, previous_by_pid)
    attempts.extend(land_events(outbox_rows, ledger_rows))
    attempts.extend(invocation_events(invocation_rows))
    attempts.sort(key=lambda a: (a.at, a.job), reverse=True)
    by_job: defaultdict[str, list[Attempt]] = defaultdict(list)
    for a in attempts:
        by_job[roots.get(a.job, a.job)].append(a)
    return Health(attempts, by_job, roots, final, routed)


def _reconcile(a: Attempt, row: Obj, candidates: list[_End]) -> Attempt:
    matching = (i for i, (_, host, _, _) in enumerate(candidates) if a.host and host == a.host)
    index = min(matching, key=lambda i: abs(candidates[i][0] - a.at), default=None)
    if index is None:
        return a
    at, _, ran, issue = candidates.pop(index)
    kind, reason = issue if issue and (issue[0] == "timeout" and a.kind != "timeout"
                                      or a.reason == INFRA[1]) else (a.kind, a.reason)
    run = max(0, ran - setup_time(row)) if a.run is None and ran is not None else a.run
    return replace(a, at=at, kind=kind, reason=reason, run=run)


def _link_retries(roots: dict[str, str], admissions: Mapping[str, tuple[object, float]],
                  previous_by_pid: Mapping[tuple[object, str], tuple[str, float]]) -> None:
    by_pid: defaultdict[object, list[tuple[float, str]]] = defaultdict(list)
    for job, (pid, at) in admissions.items():
        by_pid[pid].append((at, job))
    for pid, jobs in by_pid.items():
        jobs.sort()
        for (_, previous), (admitted, job) in zip(jobs, jobs[1:]):
            if (prior := previous_by_pid.get((pid, previous))) and -10 <= admitted - prior[1] <= 120:
                roots.setdefault(job, prior[0])


def public_row(attempt: Attempt) -> Row:
    # Source IDs and exception text stay internal. The row needs only a short job label.
    name = next((prefix + hit[1] for pattern, prefix in _JOB_LABELS if (hit := pattern.fullmatch(attempt.job))), None)
    return {"label": name or ("Landing attempt" if attempt.job.startswith("land") else "Job"),
            "at": attempt.at, "run_s": attempt.run, "health": badges([attempt])}


_HostTotal = TypedDict("_HostTotal", {"count": int, "recent": list[Row]})


def summarize(health: Health, now: float, host_id: Callable[[object], str | None]) -> tuple[dict[str | None, Row], Row]:
    hosts: defaultdict[str | None, _HostTotal] = defaultdict(lambda: {"count": 0, "recent": []})
    landing: list[Row] = []
    wasted: float = 0
    for a in health.recent(now):
        counts = a.retry or a.kind == "timeout"
        if counts and a.run is not None:
            wasted += min(a.run, a.at - (now - HOUR))
        if a.host:
            h = hosts[host_id(a.host)]
            h["count"] += int(counts)
            if len(h["recent"]) < 12:
                h["recent"].append(public_row(a))
        if a.job.startswith(("pr:", "land")) and len(landing) < 20:
            landing.append(public_row(a))
    return cast("dict[str | None, Row]", hosts), {"wasted_job_minutes": round(wasted / 60, 1), "landing": raw(landing)}


def heavy_time(row: Obj, stamp: float | None) -> float | None:
    # The initial timestamp precedes placement. Newer records include a finish time.
    if (end := timestamp(row.get("finished_at"))) is not None:
        return end
    return stamp + (duration(row, "duration_s") or 0) + (duration(row, "queued_s") or 0) if stamp is not None else None


def ciq_attempt(row: Obj) -> bool:
    return row.get("ev") in ("end", "left", "requeue", "start", row.get("host"))


def source_time(key: str, row: Obj) -> float | None:
    if key == "heavy":
        job, root = row.get("job"), row.get("root_job")
        if job and not row.get("dry") and (row.get("retrying") or row.get("execution_timeout")
                                          or row.get("exit") not in (None, 0) or root and root != job):
            return heavy_time(row, timestamp(row.get("ts")))
        return None
    if key == "queue" and not str(row.get("msg", "")).startswith(("admission identity", "copy-in slot wait", "copy-in I/O timeout")):
        return None
    if key == "ledger" and not land_code(row):
        return None
    return timestamp(row.get("finished_at") or row.get("gateFinishedAt") or row.get("at") or row.get("t") or row.get("ts"))


class Reader:
    def __init__(self, paths: Mapping[str, Path | None], limit: int) -> None:
        self.tails: dict[str, Tail] = {key: Tail(path, limit, rotated=key in ("heavy", "queue"))
                                      for key, path in paths.items() if key != "ciq" and path is not None}
        ciq_path = paths["ciq"]
        self.ciq: Journal | None = Journal(ciq_path, accept=ciq_attempt) if ciq_path is not None else None
        self.rows: dict[str, list[_TimedRow]] = {key: [] for key in paths}

    def poll(self, now: float) -> Health:
        for key, tail in self.tails.items():
            rows = self.rows[key]
            rows.extend((at, row) for row in tail.poll()
                        if (at := source_time(key, row)) is not None and now - at <= HISTORY)
            self.rows[key] = [(at, row) for at, row in rows if now - at <= HISTORY]
        if self.ciq is not None:
            self.rows["ciq"] = self.ciq.update(now - HISTORY)
        source = {key: [row for _, row in rows] for key, rows in self.rows.items()}
        return collect(source["heavy"], source["queue"], source["ciq"], source["outbox"],
                       source["ledger"], source["invocations"])
