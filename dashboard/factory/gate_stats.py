"""Gate statistics from recorded checks.

Sources and calculations
- Nearest-rank integer-second percentiles: p50 = round(ordered[(n + 1) // 2 - 1]),
  p90 = round(ordered[(n * 9 + 9) // 10 - 1]), over_300 = (raw_p90 > 300).
- Optional project inputs include landing ledgers, gate results and paired shard and type checks.
- Heavy pairs job records with the gate service journal and reads suite results for pass rates and retries.
- Gate can read an existing history.jsonl in the gate state folder. It does not create this file.
- Unstable tests: escape-ledger.json (excluding infra-host-overload) plus gate retries on pass.

Adapted from public Heavy PR 39 (Marius Mirzac).
"""
from __future__ import annotations

import collections
import gzip
import math
import os
import re
import stat
import subprocess
import threading
import time
import urllib.parse
import zlib
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import IO, cast

import live_gate
from model import Json, Obj, Row, loads, obj, raw, text

DAY = 86400
TARGET_S = 300
RECENT = 16
TIMELINE = 90
ALLOWED_DAYS = (1, 7, 14, 30)

SHARD_RE = re.compile(r"scripts/verify-local\.py --shard (\d+)/(\d+)\s*$")
TYPES_RE = re.compile(r"scripts/check-types\.py\s*$")
LAUNCH_S = 120
LOOKBACK_S = 2 * LAUNCH_S

SEEK_MIN_SPAN = 256 * 1024
SEEK_PROBE_BYTES = 64 * 1024
SEEK_PROBE_MIN_LINES = 16
SEEK_REORDER_SLACK_S = 6 * 3600
MAX_RESULT_BYTES = 2 * 1024 * 1024
MAX_STORE_BYTES = 32 * 1024 * 1024
MAX_EVIDENCE_CACHE = 8192
MAX_JSONL_CACHE = 32
PRUNE_HORIZON_S = 65 * DAY
NOT_FLAKES = frozenset({"infra-host-overload"})

_CACHE_LOCK = threading.Lock()
_EVIDENCE_CACHE: collections.OrderedDict[str, tuple[tuple[int, int, int, int], Obj]] = collections.OrderedDict()


@dataclass
class _JsonlFileCache:
    dev: int
    ino: int
    mtime_ns: int
    size: int
    offset: int
    covered_since: float
    rows: list[tuple[float, Row]]


_JSONL_CACHE: collections.OrderedDict[
    tuple[str, tuple[str, ...], tuple[str, ...], tuple[bytes, ...]], _JsonlFileCache
] = collections.OrderedDict()
_RESULTS_CACHE: tuple[str, tuple[int, int, int, int], list[tuple[float, str, bool, float | None, bool]]] | None = None
_FLAKE_CACHE: tuple[str, tuple[int, int, int, int], list[tuple[str, str, float | None, bool, str | None, str]], dict[str, int]] | None = None
_JOURNAL_CACHE: tuple[float, float, list[str], set[str]] | None = None


def clear_caches() -> None:
    """Clear all in-memory incremental file caches (used by tests)."""
    global _RESULTS_CACHE, _FLAKE_CACHE, _JOURNAL_CACHE
    with _CACHE_LOCK:
        _EVIDENCE_CACHE.clear()
        _JSONL_CACHE.clear()
        _RESULTS_CACHE = None
        _FLAKE_CACHE = None
        _JOURNAL_CACHE = None


@dataclass(frozen=True)
class GateSources:
    app_id: str
    web_id: str
    agent_id: str
    heavy_id: str = "heavy"
    app_ledger: Path | None = None
    web_ledger: Path | None = None
    jobs_log: Path | None = None
    gate_root: Path | None = None
    gate_repo: str = ""
    flake_ledger: Path | None = None
    project_names: Mapping[str, str] = ()  # type: ignore[assignment]
    project_colors: Mapping[str, str] = ()  # type: ignore[assignment]
    journal_reader: Callable[[float], str] | None = None


@dataclass(frozen=True)
class GateAttempt:
    project: str
    at: float
    window_at: float
    total_s: float
    wait_s: float | None
    wall_s: float
    passed: bool
    kind: str  # passed | retried | change | ci
    label: str
    sha: str | None = None
    reason: str | None = None
    checks: tuple[Row, ...] = ()


@dataclass
class ProjectBucket:
    attempts: list[GateAttempt]
    unpaired: int = 0
    reason: str | None = None
    check_runs: list[tuple[str, str, bool, float | None, str | None]] = ()  # type: ignore[assignment]


def finite_float(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        number = float(value)
    except OverflowError:
        number = float("nan")
    return number if math.isfinite(number) else None


def event_time(value: object) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return finite_float(value)
    if isinstance(value, str) and value:
        try:
            stamp = datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
        except (ValueError, OverflowError):
            stamp = float("nan")
        return stamp if math.isfinite(stamp) else None
    return None


def _regular_stat(path: Path, max_bytes: int) -> os.stat_result | None:
    """Return lstat for a regular non-symlink file within max_bytes, else None."""
    try:
        info = path.lstat()
    except OSError:
        info = None
    if info is None or stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode) or info.st_size > max_bytes:
        return None
    return info


def read_safe_json(
    path: Path, max_bytes: int = MAX_RESULT_BYTES, *, project: Callable[[Obj], Obj] | None = None,
) -> Obj | None:
    """Read a regular non-symlink JSON object bounded by max_bytes, caching projected proof files by stat."""
    info = _regular_stat(path, max_bytes)
    if info is None:
        return None
    cacheable = max_bytes <= MAX_RESULT_BYTES and project is not None
    key = str(path)
    sig = (info.st_dev, info.st_ino, info.st_mtime_ns, info.st_size)
    if cacheable:
        with _CACHE_LOCK:
            hit = _EVIDENCE_CACHE.get(key)
            if hit is not None and hit[0] == sig:
                _EVIDENCE_CACHE.move_to_end(key)
                return hit[1]
    try:
        data = loads(path.read_bytes())
    except (OSError, ValueError):
        data = None
    if not isinstance(data, dict):
        return None
    raw_obj = cast(Obj, data)
    result = project(raw_obj) if project is not None else raw_obj
    if cacheable:
        with _CACHE_LOCK:
            _EVIDENCE_CACHE[key] = (sig, result)
            _EVIDENCE_CACHE.move_to_end(key)
            while len(_EVIDENCE_CACHE) > MAX_EVIDENCE_CACHE:
                _EVIDENCE_CACHE.popitem(last=False)
    return result


def _slim_app_evidence(data: Obj) -> Obj:
    steps = {k: v for k, v in obj(data.get("stepSeconds")).items() if finite_float(v) is not None}
    red = [text(s) for s in cast(list[object], data.get("redSteps") or []) if text(s)]
    return cast(Obj, {
        "budgetChargeSeconds": finite_float(data.get("budgetChargeSeconds")),
        "redSteps": red,
        "failedStage": text(data.get("failedStage")) or None,
        "stepSeconds": steps,
    })


def _slim_web_evidence(data: Obj) -> Obj:
    raw_stages = data.get("stages")
    stages: list[Row] = []
    if isinstance(raw_stages, list):
        for s_val in raw_stages:
            s = obj(s_val)
            name = text(s.get("name"))
            if name:
                stages.append({
                    "name": name, "seconds": finite_float(s.get("seconds")),
                    "exit": s.get("exit"), "complete": s.get("complete") is True,
                })
    return cast(Obj, {
        "gate_kind": text(data.get("gate_kind")),
        "sha": data.get("sha"),
        "result": text(data.get("result")),
        "admission_wait_seconds": finite_float(data.get("admission_wait_seconds")),
        "run_seconds": finite_float(data.get("run_seconds")),
        "flaky": bool(data.get("flaky")),
        "load_flakes": bool(data.get("load_flakes")),
        "stages": stages,
    })


def _slim_app_row(row: Row) -> Row:
    return {
        "pr": row.get("pr"), "dryRun": row.get("dryRun"),
        "requestedAt": row.get("requestedAt"), "gateFinishedAt": row.get("gateFinishedAt"),
        "mergedAt": row.get("mergedAt"), "verdictClass": row.get("verdictClass"),
        "queueWaitSeconds": row.get("queueWaitSeconds"), "gateRounds": row.get("gateRounds"),
        "records": row.get("records"), "prHead": row.get("prHead"), "mergeSha": row.get("mergeSha"),
    }


def _slim_web_row(row: Row) -> Row:
    raw_atts = row.get("attempts")
    atts: list[Row] = []
    if isinstance(raw_atts, list):
        for a_val in raw_atts:
            a = obj(a_val)
            atts.append({"sha": a.get("sha"), "started_at": a.get("started_at"), "finished_at": a.get("finished_at"), "proof": a.get("proof")})
    return {
        "started_at": row.get("started_at"), "finished_at": row.get("finished_at"),
        "pushed_at": row.get("pushed_at"),
        "sha": row.get("sha"), "proof": row.get("proof"), "job": row.get("job"),
        "attempts": raw(atts) if isinstance(raw_atts, list) else None,
    }


def _slim_job_row(row: Row) -> Row:
    head = text(obj(row.get("tree")).get("head"))
    return {
        "project": row.get("project"), "task": row.get("task"), "pr": row.get("pr"),
        "ts": row.get("ts"), "finished_at": row.get("finished_at"), "duration_s": row.get("duration_s"),
        "cmd": row.get("cmd"), "attempt_class": row.get("attempt_class"),
        "command_ended": row.get("command_ended"), "exit": row.get("exit"),
        "tree": {"head": head} if head else None,
    }


def _row_max_time(row: Mapping[str, object], fields: Sequence[str]) -> float | None:
    best: float | None = None
    for key in fields:
        stamp = event_time(row.get(key))
        if stamp is not None and (best is None or stamp > best):
            best = stamp
    return best


def _row_completion_time(row: Mapping[str, object], fields: Sequence[str], require_completion: bool) -> float | None:
    best = _row_max_time(row, fields[1:] if require_completion and len(fields) > 1 else fields)
    if fields and fields[0] == "ts":
        ts = event_time(row.get("ts"))
        dur = finite_float(row.get("duration_s"))
        if ts is not None and dur is not None and dur >= 0:
            queued = finite_float(row.get("queued_s"))
            end = ts + (queued if queued is not None and queued > 0 else 0.0) + dur
            if best is None or end > best:
                best = end
    return best


def _align_line_start(stream: IO[bytes], offset: int) -> int:
    if offset <= 0:
        stream.seek(0)
        return 0
    stream.seek(offset - 1)
    if stream.read(1) != b"\n":
        stream.readline()
    return stream.tell()


def _probe_block(
    stream: IO[bytes], start: int, limit: int, cutoff: float, order_fields: Sequence[str], require_completion: bool,
) -> tuple[int, int, int, bool, float | None, int]:
    pos = _align_line_start(stream, start)
    valid = lines = 0
    max_ts: float | None = None
    all_valid = True
    while stream.tell() < limit and (stream.tell() - pos < SEEK_PROBE_BYTES or lines < SEEK_PROBE_MIN_LINES):
        line = stream.readline()
        if not line:
            break
        lines += 1
        try:
            parsed = loads(line)
        except ValueError:
            parsed = None
        if not isinstance(parsed, dict):
            all_valid = False
            continue
        stamp = _row_completion_time(cast(Obj, parsed), order_fields, require_completion)
        if stamp is None:
            all_valid = False
            continue
        valid += 1
        if max_ts is None or stamp > max_ts:
            max_ts = stamp
        if max_ts >= cutoff:
            break
    return pos, lines, valid, all_valid, max_ts, stream.tell()


def _seek_offset(stream: IO[bytes], size: int, cutoff: float, order_fields: Sequence[str]) -> int:
    if size <= SEEK_MIN_SPAN:
        return 0
    seek_cutoff = cutoff - SEEK_REORDER_SLACK_S
    _, _, valid0, _, max0, _ = _probe_block(stream, 0, size, seek_cutoff, order_fields, False)
    if valid0 and max0 is not None and max0 >= seek_cutoff:
        return 0
    lo, hi = 0, size
    lo_max = max0 if valid0 else None
    while hi - lo > SEEK_MIN_SPAN:
        mid = (lo + hi) // 2
        pos, lines, valid, all_valid, max_ts, end = _probe_block(stream, mid, hi, seek_cutoff, order_fields, True)
        if lines > 0 and all_valid and valid == lines and max_ts is not None and max_ts < seek_cutoff:
            if lo_max is not None and max_ts < lo_max - SEEK_REORDER_SLACK_S:
                hi = mid
                continue
            if pos <= lo or end >= hi:
                break
            lo = pos
            lo_max = max_ts if lo_max is None else max(lo_max, max_ts)
        else:
            hi = mid
    return lo


def _iter_stream(
    stream: IO[bytes], since: float, fields: Sequence[str], order_fields: Sequence[str],
    needles: Sequence[bytes], seekable: bool,
) -> Iterator[Row]:
    if seekable:
        size = os.fstat(stream.fileno()).st_size
        _align_line_start(stream, _seek_offset(stream, size, since, order_fields))
    for line in stream:
        if any(needle not in line for needle in needles):
            continue
        try:
            parsed = loads(line)
        except ValueError:
            parsed = None
        if not isinstance(parsed, dict):
            continue
        row = cast(Row, parsed)
        stamp = _row_max_time(row, fields)
        if stamp is not None and stamp >= since:
            yield row


def _segment_pairs(path: Path) -> list[tuple[int, Path | None, Path | None]]:
    directory = path.parent
    pattern = re.compile(re.escape(path.name) + r"\.([0-9]{19})(\.gz)?")
    found: dict[int, list[Path | None]] = {}
    try:
        names = os.listdir(directory)
    except OSError:
        names = []
    for name in names:
        match = pattern.fullmatch(name)
        if not match:
            continue
        end = int(match.group(1))
        pair = found.setdefault(end, [None, None])
        full = directory / name
        if full.is_symlink():
            continue
        pair[1 if match.group(2) else 0] = full
    return [(end, pair[0], pair[1]) for end, pair in sorted(found.items())]


def _parse_jsonl_tail(
    stream: IO[bytes], since: float, fields: Sequence[str], needles: Sequence[bytes],
    project: Callable[[Row], Row] | None = None,
) -> tuple[list[tuple[float, Row]], int]:
    """Read complete newline-terminated lines from current stream offset, returning (matched rows, end offset)."""
    matched: list[tuple[float, Row]] = []
    end_pos = stream.tell()
    while True:
        line = stream.readline()
        if not line:
            break
        if not line.endswith(b"\n"):
            break
        end_pos = stream.tell()
        if any(needle not in line for needle in needles):
            continue
        try:
            parsed = loads(line)
        except ValueError:
            parsed = None
        if not isinstance(parsed, dict):
            continue
        row = cast(Row, parsed)
        stamp = _row_max_time(row, fields)
        if stamp is not None and stamp >= since:
            matched.append((stamp, project(row) if project is not None else row))
    return matched, end_pos


def _read_cached_jsonl(
    candidate: Path, is_gz: bool, since: float, fields: Sequence[str], order_fields: Sequence[str],
    needles: Sequence[bytes], seen_inodes: set[tuple[int, int]],
    project: Callable[[Row], Row] | None = None,
) -> list[Row]:
    """Read matching rows from one JSONL segment, reusing immutable segments and tailing growing files."""
    try:
        st = candidate.lstat()
    except OSError:
        st = None
    if st is None or stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        return []
    inode = (st.st_dev, st.st_ino)
    if inode in seen_inodes:
        return []
    seen_inodes.add(inode)
    ckey = (str(candidate), tuple(fields), tuple(order_fields), tuple(needles))
    with _CACHE_LOCK:
        cached = _JSONL_CACHE.get(ckey)
        if cached is not None:
            _JSONL_CACHE.move_to_end(ckey)
    if (
        cached is not None
        and cached.dev == st.st_dev
        and cached.ino == st.st_ino
        and cached.mtime_ns == st.st_mtime_ns
        and cached.size == st.st_size
        and since >= cached.covered_since
    ):
        return [row for stamp, row in cached.rows if stamp >= since]
    if (
        not is_gz
        and cached is not None
        and cached.dev == st.st_dev
        and cached.ino == st.st_ino
        and st.st_size >= cached.offset
        and since >= cached.covered_since
    ):
        try:
            with candidate.open("rb") as raw_stream:
                info = os.fstat(raw_stream.fileno())
                if (info.st_dev, info.st_ino) == inode and info.st_size >= cached.offset:
                    raw_stream.seek(cached.offset)
                    added, end_pos = _parse_jsonl_tail(raw_stream, cached.covered_since, fields, needles, project)
                    rows = list(cached.rows)
                    if added:
                        rows.extend(added)
                        newest = max(stamp for stamp, _ in rows)
                        floor = newest - PRUNE_HORIZON_S
                        if floor > cached.covered_since:
                            rows = [(stamp, row) for stamp, row in rows if stamp >= floor]
                    entry = _JsonlFileCache(
                        dev=info.st_dev, ino=info.st_ino, mtime_ns=info.st_mtime_ns,
                        size=info.st_size, offset=end_pos, covered_since=cached.covered_since, rows=rows,
                    )
                    with _CACHE_LOCK:
                        _JSONL_CACHE[ckey] = entry
                        _JSONL_CACHE.move_to_end(ckey)
                    return [row for stamp, row in rows if stamp >= since]
        except OSError:
            seen_inodes.add((-1, -1))
            return []
    try:
        with candidate.open("rb") as raw_stream:
            info = os.fstat(raw_stream.fileno())
            if is_gz:
                with gzip.GzipFile(fileobj=raw_stream, mode="rb") as gz_stream:
                    rows = [(s, project(r) if project is not None else r)
                            for r in _iter_stream(cast(IO[bytes], gz_stream), since, fields, order_fields, needles, False)
                            if (s := _row_max_time(r, fields)) is not None]
                end_pos = info.st_size
            else:
                _align_line_start(raw_stream, _seek_offset(raw_stream, info.st_size, since, order_fields))
                rows, end_pos = _parse_jsonl_tail(raw_stream, since, fields, needles, project)
    except (OSError, EOFError, zlib.error):
        seen_inodes.add((-1, -1))
        return []
    entry = _JsonlFileCache(
        dev=info.st_dev, ino=info.st_ino, mtime_ns=info.st_mtime_ns,
        size=info.st_size, offset=end_pos, covered_since=since, rows=rows,
    )
    with _CACHE_LOCK:
        _JSONL_CACHE[ckey] = entry
        _JSONL_CACHE.move_to_end(ckey)
        while len(_JSONL_CACHE) > MAX_JSONL_CACHE:
            _JSONL_CACHE.popitem(last=False)
    return [row for stamp, row in rows if stamp >= since]


def iter_rotated_jsonl(
    path: Path | None, since: float, fields: Sequence[str], order_fields: Sequence[str],
    needles: Sequence[bytes] = (), *, project: Callable[[Row], Row] | None = None,
) -> Iterator[Row]:
    """Stream recent JSONL rows across .1, timestamped archives, and active log using incremental caching."""
    if path is None or path.is_symlink():
        return
    seen_inodes: set[tuple[int, int]] = set()
    candidates: list[tuple[Path, bool]] = []
    prev = path.with_name(path.name + ".1")
    prev_gz = path.with_name(path.name + ".1.gz")
    if prev.is_file() and not prev.is_symlink():
        candidates.append((prev, False))
    elif prev_gz.is_file() and not prev_gz.is_symlink():
        candidates.append((prev_gz, True))
    for end, plain, gz in _segment_pairs(path):
        if end < since * 10**9:
            continue
        if plain is not None:
            candidates.append((plain, False))
        elif gz is not None:
            candidates.append((gz, True))
    if path.is_file() and not path.is_symlink():
        candidates.append((path, path.name.endswith(".gz")))

    for candidate, is_gz in candidates:
        yield from _read_cached_jsonl(candidate, is_gz, since, fields, order_fields, needles, seen_inodes, project)


def summarize_times(values: Sequence[float]) -> Row:
    """Use the nearest rank for each percentile."""
    ordered = sorted(values)
    count = len(ordered)
    if not count:
        return {"p50_s": None, "p90_s": None, "attempts": 0, "over_300_s": 0, "over_300_pct": None, "over": None}
    p50_raw = ordered[(count + 1) // 2 - 1]
    p90_raw = ordered[(count * 9 + 9) // 10 - 1]
    over = sum(v > TARGET_S for v in ordered)
    return {
        "p50_s": round(p50_raw),
        "p90_s": round(p90_raw),
        "attempts": count,
        "over_300_s": over,
        "over_300_pct": round(100.0 * over / count, 1),
        "over": p90_raw > TARGET_S,
    }


def _pct(part: int | float, whole: int | float) -> float | None:
    return None if not whole else round(100.0 * part / whole, 1)


def _change(now_value: float | None, before: float | None) -> float | None:
    if now_value is None or before is None:
        return None
    return round(now_value - before, 1)


def _change_pct(now_value: float | None, before: float | None) -> float | None:
    if now_value is None or not before:
        return None
    return round(100.0 * (now_value - before) / before, 1)


def _read_app(sources: GateSources, since: float, current_start: float, now: float) -> ProjectBucket:
    bucket = ProjectBucket(attempts=[], check_runs=[])
    if sources.app_ledger is None or not sources.app_ledger.exists():
        bucket.reason = "landing ledger unavailable"
        return bucket
    fields = ("requestedAt", "gateFinishedAt", "mergedAt")
    for row in iter_rotated_jsonl(sources.app_ledger, since, fields, fields, project=_slim_app_row):
        if not row.get("pr") or row.get("dryRun"):
            continue
        requested = event_time(row.get("requestedAt"))
        if requested is None or requested < since or requested > now:
            continue
        verdict_class = text(row.get("verdictClass"))
        if verdict_class not in ("green", "test"):
            continue
        in_current = requested >= current_start
        finished = event_time(row.get("gateFinishedAt"))
        queue_wait = finite_float(row.get("queueWaitSeconds"))
        rec_path = text(row.get("records"))
        evidence = read_safe_json(Path(rec_path) / ".baseline-gate-result.json", project=_slim_app_evidence) if rec_path else None
        run_s = finite_float(evidence.get("budgetChargeSeconds")) if evidence else None
        if finished is None or queue_wait is None or run_s is None or queue_wait + run_s < 0:
            if in_current:
                bucket.unpaired += 1
            continue
        passed = verdict_class == "green"
        rounds = row.get("gateRounds")
        retried = passed and isinstance(rounds, int) and not isinstance(rounds, bool) and rounds > 1
        kind = "retried" if retried else ("passed" if passed else "change")
        red_steps = {text(s) for s in cast(list[object], (evidence or {}).get("redSteps") or []) if text(s)}
        checks = _app_checks(evidence, red_steps, bucket, sources.app_id, in_current)
        reason = None if passed else (text((evidence or {}).get("failedStage")) or (sorted(red_steps)[0] if red_steps else "test"))
        bucket.attempts.append(GateAttempt(
            project=sources.app_id, at=finished, window_at=requested, total_s=queue_wait + run_s,
            wait_s=queue_wait, wall_s=run_s, passed=passed, kind=kind,
            label=f"PR #{row.get('pr')}", sha=text(row.get("prHead")) or text(row.get("mergeSha")) or None,
            reason=reason, checks=tuple(checks),
        ))
    return bucket


def _app_checks(evidence: Obj | None, red_steps: set[str], bucket: ProjectBucket, project: str, record_run: bool) -> list[Row]:
    checks: list[Row] = []
    step_secs = obj((evidence or {}).get("stepSeconds"))
    for step, sec_val in step_secs.items():
        sec = finite_float(sec_val)
        ok = step not in red_steps
        if record_run:
            bucket.check_runs.append((project, step, ok, sec, None if ok else "failed"))
        checks.append({"id": step, "verdict": "pass" if ok else "fail", "seconds": round(sec, 1) if sec is not None else None})
    return checks


def _read_web(sources: GateSources, since: float, current_start: float, now: float) -> ProjectBucket:
    bucket = ProjectBucket(attempts=[], check_runs=[])
    if sources.web_ledger is None or not sources.web_ledger.exists():
        bucket.reason = "land invocation ledger unavailable"
        return bucket
    fields = ("started_at", "finished_at", "pushed_at")
    for row in iter_rotated_jsonl(sources.web_ledger, since, fields, fields, project=_slim_web_row):
        requested = event_time(row.get("started_at"))
        if requested is None or requested < since or requested > now:
            continue
        proof_root = text(row.get("proof"))
        attempts = row.get("attempts")
        if not proof_root or not isinstance(attempts, list):
            continue
        in_current = requested >= current_start
        for idx, attempt_val in enumerate(attempts, 1):
            attempt = obj(attempt_val)
            if not attempt:
                continue
            result_path = Path(proof_root) / f"attempt-{idx}" / "thin-gate" / "result.json"
            data = read_safe_json(result_path, project=_slim_web_evidence)
            if not data or text(data.get("gate_kind")) != "thin" or data.get("sha") != attempt.get("sha"):
                continue
            wait = finite_float(data.get("admission_wait_seconds"))
            run = finite_float(data.get("run_seconds"))
            if wait is None or run is None or wait + run < 0:
                if in_current:
                    bucket.unpaired += 1
                continue
            _append_web_attempt(bucket, sources.web_id, row, attempt, data, requested, wait, run, in_current)
    return bucket


def _append_web_attempt(
    bucket: ProjectBucket, project: str, row: Obj, attempt: Obj, data: Obj, requested: float, wait: float, run: float, record_run: bool,
) -> None:
    res = text(data.get("result"))
    passed = res in ("pass", "pass-known-red")
    flaky = bool(data.get("flaky") or data.get("load_flakes"))
    kind = "retried" if (passed and flaky) else ("passed" if passed else ("ci" if res == "infra" else "change"))
    finished = event_time(attempt.get("finished_at")) or event_time(row.get("finished_at")) or (requested + wait + run)
    sha = text(attempt.get("sha")) or text(row.get("sha"))
    checks = _web_checks(data, bucket, project, record_run)
    reason = None if passed else (res or "fail")
    bucket.attempts.append(GateAttempt(
        project=project, at=finished, window_at=requested, total_s=wait + run,
        wait_s=wait, wall_s=run, passed=passed, kind=kind,
        label=f"commit {sha[:7]}" if sha else text(row.get("job")) or "landing",
        sha=sha or None, reason=reason, checks=tuple(checks),
    ))


def _web_checks(data: Obj, bucket: ProjectBucket, project: str, record_run: bool) -> list[Row]:
    checks: list[Row] = []
    stages = data.get("stages")
    if not isinstance(stages, list):
        return checks
    for stage_val in stages:
        stage = obj(stage_val)
        name = text(stage.get("name"))
        if not name:
            continue
        sec = finite_float(stage.get("seconds"))
        ex = stage.get("exit")
        ok = (ex == 0 and not isinstance(ex, bool)) or (ex is None and stage.get("complete") is True)
        short = name.removeprefix("node scripts/").removeprefix("npm run ")
        if record_run:
            bucket.check_runs.append((project, short, ok, sec, None if ok else "failed"))
        checks.append({"id": short, "verdict": "pass" if ok else "fail", "seconds": round(sec, 1) if sec is not None else None})
    return checks


def _is_zero_or_none(value: object) -> bool:
    return value is None or (value == 0 and not isinstance(value, bool))


def _attempt_count(jobs: Sequence[tuple[float, int, int, float | None, bool, float | None]]) -> int:
    by_total: dict[int, collections.Counter[int]] = collections.defaultdict(collections.Counter)
    for _, number, total, _, _, _ in jobs:
        by_total[total][number] += 1
    return sum(max(counts.values()) for counts in by_total.values())


def _read_agent(sources: GateSources, since: float, current_start: float, now: float) -> ProjectBucket:
    """Pair agent gate shard and typecheck runs on jobs.log, plus pass/fail per attempt."""
    bucket = ProjectBucket(attempts=[], check_runs=[])
    if sources.jobs_log is None or not sources.jobs_log.exists():
        bucket.reason = "jobs log unavailable"
        return bucket
    project_tag = f"gate_{sources.agent_id}"
    needle = f'"{project_tag}"'.encode()
    shards: dict[str, list[tuple[float, int, int, float | None, bool, float | None]]] = collections.defaultdict(list)
    ok_checks: dict[str, list[tuple[float, float, float | None]]] = collections.defaultdict(list)
    bad_checks: dict[str, list[tuple[float, float | None]]] = collections.defaultdict(list)
    for row in iter_rotated_jsonl(sources.jobs_log, since - LOOKBACK_S, ("ts",), ("ts", "finished_at"), (needle,), project=_slim_job_row):
        if text(row.get("project")) != project_tag:
            continue
        head = text(obj(row.get("tree")).get("head"))
        requested = event_time(row.get("ts"))
        command = text(row.get("cmd"))
        if not head or requested is None or requested > now or not command:
            continue
        attempt_class = text(row.get("attempt_class"))
        ended = row.get("command_ended") is True
        finished = event_time(row.get("finished_at"))
        dur = finite_float(row.get("duration_s"))
        shard = SHARD_RE.search(command)
        if shard:
            if attempt_class not in ("success", "command") or not ended:
                continue
            ok = attempt_class == "success" and _is_zero_or_none(row.get("exit"))
            shards[head].append((requested, int(shard.group(1)), int(shard.group(2)), finished, ok, dur))
        elif TYPES_RE.search(command):
            if attempt_class == "success" and ended and _is_zero_or_none(row.get("exit")) and finished is not None and finished >= requested:
                ok_checks[head].append((requested, finished, dur))
            else:
                bad_checks[head].append((requested, finished))
    _pair_agent_clusters(sources.agent_id, shards, ok_checks, bad_checks, since, current_start, bucket)
    return bucket


def _pair_agent_clusters(
    project: str,
    shards: Mapping[str, list[tuple[float, int, int, float | None, bool, float | None]]],
    ok_checks: Mapping[str, list[tuple[float, float, float | None]]],
    bad_checks: Mapping[str, list[tuple[float, float | None]]],
    since: float,
    current_start: float,
    bucket: ProjectBucket,
) -> None:
    for head, jobs in shards.items():
        clusters: list[list[tuple[float, int, int, float | None, bool, float | None]]] = []
        for job in sorted(jobs, key=lambda item: item[:3]):
            if not clusters or job[0] - clusters[-1][-1][0] > LAUNCH_S:
                clusters.append([job])
            else:
                clusters[-1].append(job)
        free_ok = list(ok_checks.get(head, ()))
        bad = bad_checks.get(head, ())
        for cluster in clusters:
            free_ok = _pair_one_agent_cluster(project, head, cluster, free_ok, bad, since, current_start, bucket)


def _pair_one_agent_cluster(
    project: str,
    head: str,
    cluster: Sequence[tuple[float, int, int, float | None, bool, float | None]],
    free_ok: list[tuple[float, float, float | None]],
    bad: Sequence[tuple[float, float | None]],
    since: float,
    current_start: float,
    bucket: ProjectBucket,
) -> list[tuple[float, float, float | None]]:
    first, last_req = cluster[0][0], cluster[-1][0]
    count = _attempt_count(cluster)
    if not (count == 1 and last_req - first <= LAUNCH_S):
        remaining = [check for check in free_ok if check[1] > last_req + 1]
        if last_req >= current_start:
            bucket.unpaired += count if first >= current_start else _attempt_count([j for j in cluster if j[0] >= current_start])
        return remaining
    before = [check for check in free_ok if check[0] <= first and -1 <= first - check[1] <= LAUNCH_S]
    chosen = max(before, key=lambda check: (check[1], check[0])) if before else None
    remaining = [c for c in free_ok if c is not chosen] if chosen is not None else free_ok
    if first < since:
        return remaining
    in_current = first >= current_start
    total = cluster[0][2]
    ends = [job[3] for job in cluster]
    valid = total >= 1 and len(cluster) == total and {j[1] for j in cluster} == set(range(1, total + 1)) and all(e is not None for e in ends)
    if not valid or chosen is None:
        if in_current:
            bucket.unpaired += 1
        return remaining
    overlap = sum(1 for c in before if c[0] <= chosen[1] and chosen[0] <= c[1]) > 1
    bad_between = any(chosen[0] <= br <= first or (bf is not None and chosen[1] < bf <= first + 1) for br, bf in bad)
    max_end = max(cast(list[float], ends))
    elapsed = max_end - chosen[0]
    if overlap or bad_between or elapsed < 0:
        if in_current:
            bucket.unpaired += 1
        return remaining
    passed = all(j[4] for j in cluster)
    checks: list[Row] = [{"id": "check-types", "verdict": "pass", "seconds": round(chosen[2], 1) if chosen[2] is not None else None}]
    if in_current:
        bucket.check_runs.append((project, "check-types", True, chosen[2], None))
    for job in cluster:
        name = f"verify-shard-{job[1]}/{job[2]}"
        if in_current:
            bucket.check_runs.append((project, "verify-local", job[4], job[5], None if job[4] else "failed"))
        checks.append({"id": name, "verdict": "pass" if job[4] else "fail", "seconds": round(job[5], 1) if job[5] is not None else None})
    bucket.attempts.append(GateAttempt(
        project=project, at=max_end, window_at=first, total_s=elapsed, wait_s=None, wall_s=elapsed,
        passed=passed, kind="passed" if passed else "change", label=f"head {head[:7]}", sha=head,
        reason=None if passed else "verify-local", checks=tuple(checks),
    ))
    return remaining


def _run_journalctl(since: float) -> str | None:
    try:
        done = subprocess.run(
            ["journalctl", "--user", "-u", "cr-pr-gate.service", "--since", f"@{int(since)}", "--no-pager", "-o", "cat"],
            capture_output=True, text=True, timeout=12, check=False,
        )
        return done.stdout if done.returncode == 0 else None
    except (OSError, subprocess.SubprocessError):
        return None


def _default_journal(since: float) -> str:
    """Incrementally fetch cr-pr-gate.service journal lines, pulling only new lines after the first read."""
    global _JOURNAL_CACHE
    now = time.time()
    with _CACHE_LOCK:
        cached = _JOURNAL_CACHE
    if cached is not None and since >= cached[0]:
        covered, last_fetch, lines, tail_seen = cached
        delta = _run_journalctl(max(covered, last_fetch - 5.0))
        if delta is None:
            return "\n".join(lines)
        new_lines = list(lines)
        new_seen = set(tail_seen)
        for line in delta.splitlines():
            if line and line not in new_seen:
                new_lines.append(line)
                new_seen.add(line)
        if len(new_seen) > 400:
            new_seen = set(new_lines[-200:])
        with _CACHE_LOCK:
            _JOURNAL_CACHE = (covered, now, new_lines, new_seen)
        return "\n".join(new_lines)
    full = _run_journalctl(since)
    if full is None:
        return ""
    lines = [line for line in full.splitlines() if line]
    with _CACHE_LOCK:
        _JOURNAL_CACHE = (since, now, lines, set(lines[-200:]))
    return "\n".join(lines)


def _load_compact_results(path: Path) -> list[tuple[float, str, bool, float | None, bool]]:
    global _RESULTS_CACHE
    info = _regular_stat(path, MAX_STORE_BYTES)
    if info is None:
        return []
    key = str(path)
    sig = (info.st_dev, info.st_ino, info.st_mtime_ns, info.st_size)
    with _CACHE_LOCK:
        if _RESULTS_CACHE is not None and _RESULTS_CACHE[0] == key and _RESULTS_CACHE[1] == sig:
            return _RESULTS_CACHE[2]
    store = read_safe_json(path, max_bytes=MAX_STORE_BYTES)
    if not store:
        return []
    compact: list[tuple[float, str, bool, float | None, bool]] = []
    for key_name, val in obj(store.get("suites")).items():
        row = obj(val)
        at = finite_float(row.get("epoch")) or event_time(row.get("at"))
        if at is None:
            continue
        verdict = text(row.get("verdict"))
        if verdict not in ("pass", "fail", "timeout", "error", "no_host"):
            continue
        suite = key_name.split(":", 1)[0]
        sec = finite_float(row.get("seconds"))
        passed = verdict == "pass"
        attempts = row.get("attempts")
        failed_first = row.get("failed_first")
        retried = passed and ((isinstance(attempts, int) and not isinstance(attempts, bool) and attempts > 1) or bool(failed_first))
        compact.append((at, suite, passed, sec, retried))
    with _CACHE_LOCK:
        _RESULTS_CACHE = (key, sig, compact)
    return compact


def _read_heavy_results(gate_root: Path | None, since: float, now: float, project: str) -> tuple[list[tuple[str, str, bool, float | None, str | None]], list[Row]]:
    """Read per-suite pass rates and flaky-retry passes from cr-pr-gate/results.json."""
    check_runs: list[tuple[str, str, bool, float | None, str | None]] = []
    flaky_rows: list[Row] = []
    if gate_root is None:
        return check_runs, flaky_rows
    for at, suite, passed, sec, retried in _load_compact_results(gate_root / "results.json"):
        if at < since or at > now:
            continue
        code = "flaky-retry" if retried else (None if passed else "fail")
        check_runs.append((project, suite, passed, sec, code))
        if retried:
            flaky_rows.append({"project": project, "spec": suite, "at": at, "open": False, "source": "gate-retry"})
    return check_runs, flaky_rows


def _read_heavy(sources: GateSources, since: float, current_start: float, now: float) -> tuple[ProjectBucket, list[Row]]:
    bucket = ProjectBucket(attempts=[], check_runs=[])
    suite_runs, flaky_rows = _read_heavy_results(sources.gate_root, current_start, now, sources.heavy_id)
    bucket.check_runs.extend(suite_runs)
    if sources.jobs_log is None or not sources.jobs_log.exists() or not sources.gate_repo:
        return bucket, flaky_rows
    heavy_rows: dict[int, list[Row]] = collections.defaultdict(list)
    for row in iter_rotated_jsonl(sources.jobs_log, since, ("ts",), ("ts", "finished_at"), (b'"heavy"', b'"cr-pr-gate-'), project=_slim_job_row):
        task = text(row.get("task"))
        pr = row.get("pr")
        if text(row.get("project")) != "heavy" or not task.startswith("cr-pr-gate-") or not isinstance(pr, (int, str)):
            continue
        try:
            pr_num = int(pr)
        except ValueError:
            pr_num = 0
        if pr_num > 0:
            heavy_rows[pr_num].append(row)
    reader = sources.journal_reader or _default_journal
    output = reader(since)
    if not output:
        return bucket, flaky_rows
    pat = re.compile(
        r"([^ ]+) " + re.escape(sources.gate_repo)
        + r" ([0-9a-f]+) (pending|success|failure): PR (\d+)(?: \([^():]+: (?:[^()]|\([^()]*\))+\))*:"
    )
    by_pr: dict[int, list[tuple[str, float, str]]] = collections.defaultdict(list)
    for line in output.splitlines():
        match = pat.match(line)
        if not match:
            continue
        stamp = event_time(match.group(1))
        if stamp is not None and stamp <= now:
            by_pr[int(match.group(4))].append((match.group(3), stamp, match.group(2)))
    for pr_num, events in by_pr.items():
        events.sort(key=lambda item: item[1])
        _pair_heavy_pr(sources.heavy_id, pr_num, events, heavy_rows.get(pr_num, ()), current_start, bucket)
    return bucket, flaky_rows


def _pair_heavy_pr(
    project: str, pr_num: int, events: Sequence[tuple[str, float, str]], rows: Sequence[Row], current_start: float, bucket: ProjectBucket,
) -> None:
    for index, (state, pending, head) in enumerate(events):
        if state != "pending":
            continue
        next_pending = next((item[1] for item in events[index + 1:] if item[0] == "pending"), float("inf"))
        found = next(((st, res) for res, st, sha in events[index + 1:] if sha == head and res in ("success", "failure") and st < next_pending), None)
        if found is None:
            continue
        verdict_at, result = found
        matched = [r for r in rows if pending <= (event_time(r.get("ts")) or 0.0) <= verdict_at]
        terminal = [
            r for r in matched
            if text(r.get("attempt_class")) in ("success", "command")
            and r.get("command_ended") and finite_float(r.get("duration_s")) is not None
        ]
        starts = [event_time(r.get("ts")) for r in terminal]
        if not terminal or any(s is None for s in starts):
            continue
        elapsed = verdict_at - min(cast(list[float], starts))
        if elapsed < 0:
            if pending >= current_start:
                bucket.unpaired += 1
            continue
        passed = result == "success"
        grouped_checks: dict[str, list[tuple[bool, float | None]]] = {}
        failed_suite: str | None = None
        for r in terminal:
            suite = text(r.get("task")).removeprefix("cr-pr-gate-")
            ok = text(r.get("attempt_class")) == "success" and _is_zero_or_none(r.get("exit"))
            if not ok and failed_suite is None:
                failed_suite = suite
            sec = finite_float(r.get("duration_s"))
            grouped_checks.setdefault(suite, []).append((ok, sec))
        checks: list[Row] = []
        for suite, runs in grouped_checks.items():
            all_ok = all(ok for ok, _ in runs)
            secs = [s for _, s in runs if s is not None]
            label_id = f"{suite} ×{len(runs)}" if len(runs) > 1 else suite
            checks.append({
                "id": label_id,
                "verdict": "pass" if all_ok else "fail",
                "seconds": round(max(secs), 1) if secs else None,
            })
        bucket.attempts.append(GateAttempt(
            project=project, at=verdict_at, window_at=pending, total_s=elapsed, wait_s=None, wall_s=elapsed,
            passed=passed, kind="passed" if passed else "change", label=f"PR #{pr_num}", sha=head,
            reason=None if passed else (failed_suite or "gate-fail"), checks=tuple(checks),
        ))


def _read_history_jsonl(gate_root: Path | None, since: float, current_start: float, now: float, default_project: str) -> tuple[dict[str, ProjectBucket], list[Row]]:
    """Public fallback: read history.jsonl when present under gate_root."""
    buckets: dict[str, ProjectBucket] = {}
    flaky_rows: list[Row] = []
    if gate_root is None or gate_root.is_symlink() or not gate_root.is_dir():
        return buckets, flaky_rows
    folders: list[tuple[str, Path]] = [(default_project, gate_root)]
    repos = gate_root / "repos"
    if not repos.is_symlink() and repos.is_dir():
        for owner in sorted(p for p in repos.iterdir() if p.is_dir() and not p.is_symlink()):
            for repo in sorted(p for p in owner.iterdir() if p.is_dir() and not p.is_symlink()):
                folders.append((repo.name, repo))
    seen_logs: set[tuple[str, str]] = set()
    for proj, folder in folders:
        hist = folder / "history.jsonl"
        if hist.is_symlink() or not hist.is_file():
            continue
        bucket = buckets.setdefault(proj, ProjectBucket(attempts=[], check_runs=[]))
        for row in iter_rotated_jsonl(hist, since, ("at",), ("at",)):
            at = event_time(row.get("at"))
            wall = finite_float(row.get("wall_s"))
            if at is None or at < since or at > now or wall is None or wall < 0:
                continue
            in_current = at >= current_start
            wait = finite_float(row.get("wait_s"))
            wait_ok = wait if wait is not None and wait >= 0 else None
            total = wall + (wait_ok or 0.0)
            state = text(row.get("state"))
            code = text(row.get("code"))
            passed = state == "success"
            kind = "retried" if (passed and code == "HV-221") else ("passed" if passed else ("ci" if code.startswith("HV-1") else "change"))
            checks_map = obj(row.get("checks"))
            checks: list[Row] = []
            ran = False
            for cid, cval in checks_map.items():
                crow = obj(cval)
                log_name = text(crow.get("log"))
                reused = bool(crow.get("reused")) or (bool(log_name) and (proj, log_name) in seen_logs)
                if log_name:
                    seen_logs.add((proj, log_name))
                if not reused:
                    ran = True
                    csec = finite_float(crow.get("seconds"))
                    cok = text(crow.get("verdict")) == "pass"
                    if in_current:
                        bucket.check_runs.append((proj, cid, cok, csec, text(crow.get("code")) or None))
                checks.append({"id": cid, "verdict": text(crow.get("verdict")), "seconds": finite_float(crow.get("seconds")), "reused": reused})
            if not ran and checks_map:
                continue
            if kind == "retried" and in_current:
                flaky_rows.append({"project": proj, "spec": code or "HV-221", "at": at, "open": False, "source": "history"})
            bucket.attempts.append(GateAttempt(
                project=proj, at=at, window_at=at, total_s=total, wait_s=wait_ok,
                wall_s=wall, passed=passed, kind=kind, label=text(row.get("label")) or f"PR #{row.get('pr') or ''}".strip(),
                sha=text(row.get("sha")) or None, reason=None if passed else (code or text(row.get("title")) or "fail"),
                checks=tuple(checks),
            ))
    return buckets, flaky_rows


def _read_flake_ledger(path: Path | None, since: float, now: float) -> tuple[list[Row], dict[str, int]]:
    """Read escape-ledger.json (excluding infra-host-overload), cached by stat."""
    global _FLAKE_CACHE
    if path is None:
        return [], {}
    info = _regular_stat(path, MAX_STORE_BYTES)
    if info is None:
        return [], {}
    key = str(path)
    sig = (info.st_dev, info.st_ino, info.st_mtime_ns, info.st_size)
    with _CACHE_LOCK:
        hit = _FLAKE_CACHE if (_FLAKE_CACHE is not None and _FLAKE_CACHE[0] == key and _FLAKE_CACHE[1] == sig) else None
    if hit is not None:
        entries, open_counts = hit[2], hit[3]
    else:
        data = read_safe_json(path, max_bytes=MAX_STORE_BYTES)
        if not data:
            return [], {}
        entries = []
        open_specs: dict[str, set[str]] = collections.defaultdict(set)
        for item_val in obj(data.get("rows")).values():
            item = obj(item_val)
            if text(item.get("class")) != "flaky" or text(item.get("resolution")) in NOT_FLAKES:
                continue
            proj = text(item.get("project"))
            spec = text(item.get("spec"))
            if not proj or not spec:
                continue
            is_open = not item.get("resolved_at")
            if is_open:
                open_specs[proj].add(spec)
            entries.append((proj, spec, event_time(item.get("at")), is_open, text(item.get("owner")) or None, text(item.get("source")) or "flake-ledger"))
        open_counts = {proj: len(specs) for proj, specs in open_specs.items()}
        with _CACHE_LOCK:
            _FLAKE_CACHE = (key, sig, entries, open_counts)
    in_window: list[Row] = [
        {"project": proj, "spec": spec, "at": at, "open": is_open, "owner": owner, "source": src}
        for proj, spec, at, is_open, owner, src in entries
        if at is not None and since <= at <= now
    ]
    return in_window, dict(open_counts)


def _day_starts(start: float, now: float) -> list[float]:
    first = time.localtime(start)
    out: list[float] = []
    while True:
        at = time.mktime((first.tm_year, first.tm_mon, first.tm_mday + len(out), 0, 0, 0, 0, 0, -1))
        if at > now:
            return out
        out.append(at)


def _window_stats(attempts: Sequence[GateAttempt]) -> Row:
    passed = sum(1 for a in attempts if a.passed)
    timing = summarize_times([a.total_s for a in attempts])
    retried = sum(1 for a in attempts if a.kind == "retried")
    return {
        "verdicts": len(attempts),
        "passed": passed,
        "failed": len(attempts) - passed,
        "retried": retried,
        "pass_rate": _pct(passed, len(attempts)),
        "p50_s": timing["p50_s"],
        "p90_s": timing["p90_s"],
        "over_300_s": timing["over_300_s"],
        "over_300_pct": timing["over_300_pct"],
        "over": timing["over"],
    }


def _per_day(attempts: Sequence[GateAttempt], start: float, days: int, value_fn: Callable[[list[GateAttempt]], Json]) -> list[Json]:
    span = max(1, days)
    buckets: list[list[GateAttempt]] = [[] for _ in range(span)]
    for item in attempts:
        idx = int((item.at - start) // DAY)
        if 0 <= idx < span:
            buckets[idx].append(item)
    return [value_fn(bucket) for bucket in buckets]


def _aggregate_unstable(flaky_events: Sequence[Row], open_by_project: Mapping[str, int], project: str | None) -> Row:
    filtered = [row for row in flaky_events if project is None or text(row.get("project")) == project]
    grouped: dict[tuple[str, str], Row] = {}
    for row in filtered:
        key = (text(row.get("project")), text(row.get("spec")))
        entry = grouped.get(key)
        if entry is None:
            entry = {
                "project": key[0],
                "spec": key[1],
                "flips": 0,
                "open": bool(row.get("open")),
                "last_at": row.get("at"),
                "source": text(row.get("source")),
            }
            grouped[key] = entry
        entry["flips"] = cast(int, entry["flips"]) + 1
        entry["open"] = bool(entry["open"]) or bool(row.get("open"))
        last = finite_float(entry.get("last_at")) or 0.0
        cur = finite_float(row.get("at")) or 0.0
        if cur > last:
            entry["last_at"] = cur
    specs = sorted(grouped.values(), key=lambda r: (-cast(int, r["flips"]), not bool(r["open"]), -(finite_float(r.get("last_at")) or 0.0)))
    open_total = open_by_project.get(project, 0) if project else sum(open_by_project.values())
    return {
        "flips": len(filtered),
        "unique_specs": len(specs),
        "open_specs": open_total,
        "by_project": dict(open_by_project),
        "specs": specs[:20],
    }


_SHARD_TESTS_RE = re.compile(r"^tests-\d+$")
_SHARD_VERIFY_RE = re.compile(r"^verify-shard-\d+/\d+$")


def normalize_check_id(cid: str) -> str:
    """Fold numbered shard checks (tests-1..N, verify-shard-i/n) into one check name."""
    if _SHARD_TESTS_RE.match(cid):
        return "tests"
    if _SHARD_VERIFY_RE.match(cid):
        return "verify-shard"
    return cid


def _aggregate_checks(check_runs: Sequence[tuple[str, str, bool, float | None, str | None]]) -> list[Row]:
    grouped: dict[tuple[str, str], tuple[int, int, list[float]]] = {}
    for proj, raw_cid, ok, sec, _ in check_runs:
        cid = normalize_check_id(raw_cid)
        total, passed, secs = grouped.get((proj, cid), (0, 0, []))
        total += 1
        passed += 1 if ok else 0
        if sec is not None and sec >= 0:
            secs.append(sec)
        grouped[(proj, cid)] = (total, passed, secs)
    all_secs = sum(sum(secs) for _, _, secs in grouped.values())
    out: list[Row] = []
    for (proj, cid), (total, passed, secs) in grouped.items():
        timing = summarize_times(secs)
        spent = sum(secs)
        out.append({
            "project": proj,
            "id": cid,
            "runs": total,
            "pass_rate": _pct(passed, total),
            "p50_s": timing["p50_s"],
            "p90_s": timing["p90_s"],
            "seconds": round(spent, 1),
            "share": _pct(spent, all_secs) or 0.0,
        })
    out.sort(key=lambda r: (cast(float, r["pass_rate"]) if r["pass_rate"] is not None else 101.0, -cast(int, r["runs"]), text(r["id"])))
    return out[:24]


def _aggregate_reasons(attempts: Sequence[GateAttempt]) -> list[Row]:
    by_reason: dict[str, Row] = {}
    for item in attempts:
        if item.passed and item.kind != "retried":
            continue
        code = item.reason or ("flaky-retry" if item.kind == "retried" else "gate-failed")
        entry = by_reason.get(code)
        if entry is None:
            entry = {"code": code, "count": 0, "projects": {}}
            by_reason[code] = entry
        entry["count"] = cast(int, entry["count"]) + 1
        projs = cast(dict[str, Json], entry["projects"])
        projs[item.project] = cast(int, projs.get(item.project, 0)) + 1
    return sorted(by_reason.values(), key=lambda r: (-cast(int, r["count"]), text(r["code"])))[:12]


def _slim_attempt(item: GateAttempt) -> Row:
    return {
        "at": round(item.at, 1),
        "project": item.project,
        "label": item.label,
        "sha": item.sha,
        "kind": item.kind,
        "passed": item.passed,
        "reason": item.reason,
        "total_s": round(item.total_s, 1),
        "wait_s": round(item.wait_s, 1) if item.wait_s is not None else None,
        "wall_s": round(item.wall_s, 1),
        "checks": raw(list(item.checks[:10])),
    }


def _collect_buckets(sources: GateSources, before_start: float, start: float, now: float) -> tuple[dict[str, ProjectBucket], list[Row]]:
    buckets: dict[str, ProjectBucket] = {
        sources.app_id: _read_app(sources, before_start, start, now),
        sources.web_id: _read_web(sources, before_start, start, now),
        sources.agent_id: _read_agent(sources, before_start, start, now),
    }
    heavy_bucket, heavy_flaky = _read_heavy(sources, before_start, start, now)
    buckets[sources.heavy_id] = heavy_bucket
    flaky_rows = list(heavy_flaky)
    if not any(b.attempts for b in buckets.values()):
        hist_buckets, hist_flaky = _read_history_jsonl(sources.gate_root, before_start, start, now, sources.heavy_id)
        for proj, b in hist_buckets.items():
            buckets[proj] = b
        flaky_rows.extend(hist_flaky)
    return buckets, flaky_rows


def _build_kpis(
    current: Sequence[GateAttempt], before: Sequence[GateAttempt], unstable: Obj, start: float, days: int,
) -> list[Row]:
    cur, prev = _window_stats(current), _window_stats(before)
    p50_cur = finite_float(cur["p50_s"])
    p90_cur = finite_float(cur["p90_s"])
    over_cur = cast(int, cur["over_300_s"])
    over_pct = cur["over_300_pct"]
    open_specs = cast(int, unstable.get("open_specs") or 0)
    flips = cast(int, unstable.get("flips") or 0)
    win_label = "24h" if days == 1 else f"{days}d"
    retried = cast(int, cur["retried"])
    pass_note = (
        f"{cur['passed']} passed ({retried} retried) · {cur['failed']} failed"
        if retried else f"{cur['passed']} passed · {cur['failed']} failed"
    )
    prev_verdicts = cast(int, prev["verdicts"])
    verdict_change = _change_pct(finite_float(cur["verdicts"]), finite_float(prev_verdicts)) if prev_verdicts >= 10 else None
    return [
        {
            "id": "verdicts", "label": "Verdicts", "value": cur["verdicts"], "unit": "",
            "change": verdict_change, "change_unit": "%", "good": "neutral",
            "note": f"Gate checks, last {win_label}",
            "spark": _per_day(current, start, days, lambda b: len(b)),
        },
        {
            "id": "pass_rate", "label": "Pass rate", "value": cur["pass_rate"], "unit": "%",
            "change": _change(finite_float(cur["pass_rate"]), finite_float(prev["pass_rate"])),
            "change_unit": " pts", "good": "up", "note": pass_note,
            "spark": _per_day(current, start, days, lambda b: _pct(sum(1 for x in b if x.passed), len(b))),
        },
        {
            "id": "median_s", "label": "Time to verdict", "value": p50_cur, "unit": "s",
            "change": _change_pct(p50_cur, finite_float(prev["p50_s"])),
            "change_unit": "%", "good": "down", "p90_s": p90_cur, "over_300_s": over_cur, "over_300_pct": over_pct,
            "note": f"{over_cur} over 5 min ({over_pct}%)" if p90_cur is not None else "Target ≤ 5 min",
            "spark": _per_day(current, start, days, lambda b: summarize_times([x.total_s for x in b])["p50_s"]),
        },
        {
            "id": "unstable", "label": "Unstable tests", "value": flips, "unit": "",
            "change": None, "change_unit": "", "good": "down",
            "note": f"flips in {win_label} · {open_specs} open specs" if open_specs else f"flips & retries in {win_label}",
            "spark": _per_day(current, start, days, lambda b: sum(1 for x in b if x.kind == "retried")),
        },
    ]


def _build_daily(current: Sequence[GateAttempt], before: Sequence[GateAttempt], start: float, now: float, days: int) -> list[Row]:
    starts = _day_starts(start, now)
    out: list[Row] = []
    for i, day_start in enumerate(starts):
        day_end = starts[i + 1] if i + 1 < len(starts) else now + 1
        bucket = [a for a in current if day_start <= a.at < day_end]
        earlier = [a for a in before if day_start - days * DAY <= a.at < day_end - days * DAY]
        counts = {"passed": 0, "retried": 0, "change": 0, "ci": 0}
        for item in bucket:
            counts[item.kind] = counts.get(item.kind, 0) + 1
        cur_t = summarize_times([a.total_s for a in bucket])
        prev_t = summarize_times([a.total_s for a in earlier])
        waits = [a.wait_s for a in bucket if a.wait_s is not None]
        out.append({
            **counts,
            "at": round(day_start, 1),
            "before": len(earlier),
            "p50_s": cur_t["p50_s"],
            "p90_s": cur_t["p90_s"],
            "before_p50_s": prev_t["p50_s"],
            "wait_p50_s": summarize_times(waits)["p50_s"] if waits else None,
        })
    return out


def summary(
    sources: GateSources,
    *,
    now: float | None = None,
    days: int = 7,
    project: str | None = None,
    running: Sequence[Row] = (),
    running_source: str = "ciq",
) -> Row:
    at = time.time() if now is None else now
    days = days if days in ALLOWED_DAYS else 7
    start = at - days * DAY
    before_start = at - 2 * days * DAY
    buckets, retry_flaky = _collect_buckets(sources, before_start, start, at)
    ledger_flaky, open_specs = _read_flake_ledger(sources.flake_ledger, start, at)

    all_flaky = [*ledger_flaky, *[r for r in retry_flaky if (finite_float(r.get("at")) or 0.0) >= start]]
    names = dict(sources.project_names) if sources.project_names else {}
    colors = dict(sources.project_colors) if sources.project_colors else {}

    project_rows: list[Row] = []
    valid_projects: set[str] = set()
    for pid, bucket in buckets.items():
        cur_items = [a for a in bucket.attempts if a.window_at >= start]
        stats = _window_stats(cur_items)
        proj_flips = sum(1 for r in all_flaky if text(r.get("project")) == pid)
        if cur_items or bucket.unpaired or open_specs.get(pid, 0) or proj_flips:
            valid_projects.add(pid)
        project_rows.append({
            "id": pid,
            "name": names.get(pid) or pid.replace("-", " ").title(),
            "color": colors.get(pid) or "#4d98fe",
            **stats,
            "unpaired": bucket.unpaired,
            "reason": bucket.reason,
            "unstable_flips": proj_flips,
            "open_flaky_specs": open_specs.get(pid, 0),
        })
    project_rows.sort(key=lambda r: text(r["name"]).lower())
    active_projects = [r for r in project_rows if r["id"] in valid_projects]

    selected = project if project in valid_projects else None
    selected_buckets = [buckets[selected]] if selected else list(buckets.values())
    all_attempts = sorted((a for b in selected_buckets for a in b.attempts), key=lambda a: a.at)
    current = [a for a in all_attempts if a.window_at >= start]
    before = [a for a in all_attempts if before_start <= a.window_at < start]
    selected_check_runs = [c for b in selected_buckets for c in b.check_runs]

    unstable = _aggregate_unstable(all_flaky, open_specs, selected)
    waits = [a.wait_s for a in current if a.wait_s is not None]
    timing_all = summarize_times([a.total_s for a in current])
    timing_obj: Row = {
        **timing_all,
        "measured_wait": len(waits),
        "wait_p50_s": summarize_times(waits)["p50_s"] if waits else None,
        "checks_p50_s": summarize_times([a.wall_s for a in current])["p50_s"],
        "target_s": TARGET_S,
    }
    filtered_running = [r for r in running if selected is None or text(r.get("project")) == selected]
    return {
        "at": round(at, 1),
        "days": days,
        "project": selected,
        "projects": active_projects,
        "running": list(filtered_running),
        "running_source": running_source,
        "kpis": _build_kpis(current, before, unstable, start, days),
        "timing": timing_obj,
        "daily": _build_daily(current, before, start, at, days),
        "checks": _aggregate_checks(selected_check_runs),
        "unstable": unstable,
        "reasons": _aggregate_reasons(current),
        "timeline": [_slim_attempt(a) for a in current[-TIMELINE:]],
        "recent": [_slim_attempt(a) for a in reversed(current[-RECENT:])],
    }


def warm_incremental(sources: GateSources, *, now: float | None = None, days: int = 30) -> None:
    """Prime incremental JSONL, evidence JSON, results, flake and journal caches once without storing unused window views."""
    at = time.time() if now is None else now
    days = days if days in ALLOWED_DAYS else 30
    start = at - days * DAY
    before_start = at - 2 * days * DAY
    _collect_buckets(sources, before_start, start, at)
    _read_flake_ledger(sources.flake_ledger, start, at)


def parse_query(query: str) -> tuple[int, str | None]:
    asked = urllib.parse.parse_qs(query)
    try:
        days = int(asked.get("days", ["7"])[0])
    except ValueError:
        days = 7
    days = days if days in ALLOWED_DAYS else 7
    proj = asked.get("project", [None])[0]
    return days, proj or None


def source_stamp(sources: GateSources) -> str:
    return live_gate.paths_stamp((
        sources.app_ledger,
        sources.web_ledger,
        sources.jobs_log,
        sources.gate_root / "results.json" if sources.gate_root else None,
        sources.gate_root / "history.jsonl" if sources.gate_root else None,
        sources.flake_ledger,
    ))
