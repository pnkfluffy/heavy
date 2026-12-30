"""Read the local land logs and receipts for the Factory dashboard."""
from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
import datetime as dt
from functools import lru_cache
from itertools import islice
import json
import os
import re
import statistics as st
import subprocess
import sys
import time
from typing import ClassVar, IO, Optional, Union, cast
import weakref

import factory_config as config
import landings
import reds
import shape
import file_checkpoint
import site_names
from model import Json, Obj, Row, items, load, loads, must, num, obj, objs, raw, record, text
from model import byte_lines, json_lines

T = cast("Callable[[str], str]", site_names.T)
Path = Union[str, os.PathLike[str]]
Stamp = tuple[int, int, int, int, int]
Batches = Mapping[str, Obj]
GetResult = Callable[[str], Optional["ResultSummary"]]
Spec = Union[str, int, float]
LAND = cast(Path, config.WEB_LAND)
OWNERS = str(config.WEB_FAILURE_OWNERS) if config.WEB_FAILURE_OWNERS else None
_web_kind = cast("Callable[[str], str | None]", landings.web_kind)


class LandingTail:
    def __init__(self) -> None:
        self.clear()

    def clear(self) -> None:
        self.path: Path | None = None
        self.checkpoint: Obj | None = None
        self.rows: list[Row] = []
        self.parents: Row = {}

    def refresh(self, path: Path) -> None:
        with open(path, "rb") as f:
            stat, seen = file_checkpoint.observe(f)
            if path != self.path or not file_checkpoint.resumable(f, stat, self.checkpoint or {}):
                self.clear()
            offset = int(must((self.checkpoint or {}).get("offset", 0)))
            for end, line in byte_lines(f, offset, stat.st_size):
                if not line.endswith(b"\n"):
                    break
                offset = end
                try:
                    row = obj(loads(line))
                    sha, parent = text(row.get("sha")), raw(row.get("parent_tip"))
                    if sha and row.get("job"):
                        self.rows.append(landing_row(row))
                        if parent:
                            self.parents[sha] = parent
                except (ValueError, TypeError, AttributeError, RecursionError):
                    continue
            self.path, self.checkpoint = path, file_checkpoint.checkpoint(f, stat, seen, offset)


def landing_row(row: Obj) -> Row:
    elapsed = num(row.get("elapsed_seconds"))
    job, sha = str(row["job"])[:60], text(row["sha"])[:12]
    landing: Row = {"time": ts(row.get("time")), "job": job, "sha": sha,
                    "parent": re.sub(r"[^0-9a-f]", "", str(row.get("parent_tip") or ""))[:12] or None,
                    "elapsed": float(elapsed) if elapsed is not None else None,
                    **{k: raw(row.get(k)) for k in ("lane", "verdict", "batch_observation", "core_observation")}}
    observations = record(row, "batch_observations")
    if observations:
        if any(value and not isinstance(value, dict) for value in observations.values()):
            raise AttributeError("batch observation must be an object")
        name, value = max(observations.items(), key=lambda item: str(obj(item[1]).get("time") or ""))
        if safe_name(name):
            observation = obj(value)
            landing["obs"] = {"batch": name, "status": raw(observation.get("status")), "time": ts(observation.get("time"))}
    if REVERT_JOB.fullmatch(job):
        value = row.get("reverts")
        reverts = items(cast(object, value)) if isinstance(value, list) else []
        proof = REVERT_PROOF.search(str(row.get("proof") or ""))
        culprit = re.sub(r"[^0-9a-f]", "", str(reverts[0] if reverts else proof[1] if proof else ""))[:7]
        landing["label"] = culprit + " revert" if culprit else "revert " + sha[:7]
    return landing

def ts(s: object) -> float | None:
    try:
        return dt.datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp() if s else None
    except ValueError:
        return None


def safe_name(n: str | None) -> bool:
    return re.fullmatch(r"[\w.+-]{1,120}", n or "") is not None


def red_rows(name: str) -> int | None:
    try:
        with open(os.path.join(LAND, "batches", name + ".md"), encoding="utf-8", errors="replace") as f:
            return sum(1 for line in f if re.match(r"\|\s*[^|]+\|\s*red\s*\|", line))
    except OSError:
        return None


class Specs(dict[str, object]):
    """spec -> verdict of one receipt. Equal maps are one shared object while any cached summary holds it."""
    __slots__: ClassVar[tuple[str, ...]] = ("__weakref__",)
    __weakref__: weakref.ReferenceType[Specs] | None
    _shared: weakref.WeakValueDictionary[int, Specs] = weakref.WeakValueDictionary()

    @classmethod
    def shared(cls, specs: dict[str, object]) -> Specs:
        try:
            key = hash(frozenset(specs.items()))
        except TypeError:
            return cls(specs)
        kept = cls._shared.get(key)
        if kept is not None and kept == specs:
            return kept
        shared = cls._shared[key] = cls(specs)
        return shared


@dataclass(frozen=True)
class ResultSummary:
    sha: str | None
    verdict: str | None
    row_count: int
    passed: tuple[Spec, ...]
    failed: tuple[Spec, ...]
    specs: dict[str, object]
    failures: tuple[tuple[str, tuple[str, ...], int], ...]

    @classmethod
    def from_receipt(cls, receipt: Obj) -> ResultSummary:
        sha, verdict = cast("str | None", receipt.get("sha")), cast("str | None", receipt.get("verdict"))
        rows = objs(receipt.get("results"))
        passed: set[Spec] = set()
        failed: set[Spec] = set()
        specs: dict[str, object] = {}
        failures: list[tuple[str, tuple[str, ...], int]] = []
        for row in rows:
            spec, status = cast(Spec, row.get("spec")), row.get("verdict")
            if not spec:
                continue
            spec = sys.intern(spec) if isinstance(spec, str) else spec
            status = sys.intern(status) if isinstance(status, str) else status
            specs[str(spec)] = status
            if status == "green" and row.get("sha", sha) == sha:
                passed.add(spec)
            if status in ("red", "inherited"):
                failed.add(spec)
            if status not in ("green", "skipped", "cached") and len(failures) < 8:
                tests = items(row.get("failures"))
                names = tuple(str(test).split("::", 1)[-1][:140] for test in islice(tests, 3))
                failures.append((str(spec)[:100], names, len(tests)))
        return cls(sha, verdict, len(rows), tuple(sorted(passed)), tuple(sorted(failed)), Specs.shared(specs), tuple(failures))


def result_stamp(stat: os.stat_result) -> Stamp:
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


class WebCache:
    def __init__(self, land: Path) -> None:
        self.land: Path = land
        self.landings: LandingTail = LandingTail()
        self.results: dict[str, tuple[Stamp, int, ResultSummary | None]] = {}

    def prune(self, batches: Batches) -> None:
        for name in self.results.keys() - batches.keys():
            del self.results[name]

    def result(self, name: str) -> ResultSummary | None:
        path = os.path.join(self.land, "batches", name, "result.json")
        try:
            seen = time.time_ns()
            stamp = result_stamp(os.stat(path))
            cached = self.results.get(name)
            if cached is not None and cached[0] == stamp and max(stamp[3:]) + file_checkpoint.RACY_NS <= cached[1]:
                return cached[2]
            with open(path, encoding="utf-8", errors="replace") as f:
                try:
                    receipt = load(f)
                except ValueError:
                    receipt = None
                unchanged = stamp == result_stamp(os.fstat(f.fileno()))
        except OSError:
            self.results.pop(name, None)
            return None
        summary = ResultSummary.from_receipt(cast(Obj, receipt)) if isinstance(receipt, dict) else None
        if unchanged:
            self.results[name] = stamp, seen, summary
        else:
            self.results.pop(name, None)
        return summary


def owners_file(path: Path) -> Row | None:
    try:
        with open(path, encoding="utf-8") as f:
            data = obj(load(f))
    except (OSError, ValueError):
        return None
    jobs = [_owner(row) for row in objs(data.get("signatures"))]
    owners = [who for _, who, _ in jobs if who]
    run = data.get("run")
    return {"run": str(run) if run is not None else None, "at": ts(data.get("at")), "owners": raw(sorted(set(owners))),
            "signatures": len(jobs), "owned": len(owners), "jobs": [[job, who, plan] for job, who, plan in jobs[:12]]}


def _owner(row: Obj) -> tuple[str, str | None, str | None]:
    job = str(row.get("job") or "")[:100]
    owner = row.get("owner")
    if isinstance(owner, dict):
        details = cast(Obj, owner)
        return job, str(details.get("owner") or "")[:40] or None, str(details.get("plan") or "")[:160] or None
    return job, str(owner)[:40] if owner else None, None

def window(name: str) -> int | None:
    try:
        with open(os.path.join(LAND, "batches", name, "bisect.md"), encoding="utf-8", errors="replace") as f:
            text = f.read(200000)
    except OSError:
        return None
    m = re.search(r"## Window\n(.*?)(\n## |\Z)", text, re.S)
    if not m:
        return None
    return sum(1 for line in m.group(1).splitlines() if re.match(r"\|\s*\d+\s*\|", line))


@lru_cache(maxsize=1)
def web_cache(land: Path) -> WebCache:
    return WebCache(land)


@dataclass(frozen=True)
class _Batch:
    data: Obj
    at: float | None
    lane: str | None
    verdict: str | None

def _parse_batches(batches: Batches) -> dict[str, _Batch]:
    return {name: _Batch(data, ts(data.get("time")), cast("str | None", data.get("lane")),
                         cast("str | None", data.get("observation"))) for name, data in batches.items()}


def _read_record(filename: str) -> Obj:
    with open(os.path.join(LAND, filename), encoding="utf-8") as stream:
        return obj(load(stream))


def read(days: float = 7) -> Row:
    now = dt.datetime.now(dt.timezone.utc).timestamp()
    errors: list[Json] = []
    try:
        batches = {name: obj(value) for name, value in record(_read_record("batch-state.json"), "batches").items()}
    except (OSError, ValueError) as e:
        errors.append("batch-state.json: " + type(e).__name__)
        batches = {}
    parsed = _parse_batches(batches)
    cache = web_cache(LAND)
    cache.prune(batches)
    get_result = lru_cache(maxsize=None)(cache.result)
    lane_last, greens, last_green, observations, bisect_lanes, usual = _batch_history(parsed, now, days)
    ledger, landed, landed_rows = _read_ledger(now, errors)
    try:
        mode = raw(_read_record("auto-revert.json").get("mode"))
    except (OSError, ValueError):
        mode = None
    owners = owners_file(OWNERS) if OWNERS else {}
    if owners is None:
        errors.append(T("{web}-failures.json: not readable"))
    cut = now - days * 86400
    rows = [_red_batch(name, batch, ledger.get(name, []), get_result) for name, batch in parsed.items()
            if batch.verdict == "red" and batch.at and batch.at >= cut and safe_name(name)]
    rows.sort(key=lambda row: must(row["time"]))
    out: Row = {"at": now, "reds": raw(rows), "last_green": raw(last_green), "usual": usual, "mode": mode,
                "owners": owners, "err": errors, "bisect_lanes": raw(bisect_lanes), "obs": raw(observations),
                "reverts_today": {"landed": landed}, "lane_last": raw(lane_last), "lanes_config": None,
                "greens": raw(greens), "reverts_today_rows": {"landed": landed_rows},
                T("{app}_owners"): owners_file(OWNERS.replace(T("{web}-failures"), T("{app}-failures"))) if OWNERS else {}}
    out["full_greens"] = raw(_full_green_batches(rows, parsed, get_result))
    _spec_pass(rows, parsed, cut, get_result, 20)
    landings = _landings_part(out, parsed, now, cache.landings)
    try:
        with os.scandir(os.path.join(LAND, "tip-jobs")) as entries:
            tip_jobs = sum(entry.is_dir() for entry in entries)
    except OSError as e:
        errors.append("tip-jobs: " + type(e).__name__)
        tip_jobs = 0
    out["source_counts"] = {"batches": len(batches), "landings": landings["n_read"], "tip_jobs": tip_jobs}
    return out


def _batch_history(batches: Mapping[str, _Batch], now: float, days: float) -> tuple[
    dict[str, float], list[list[Json]], dict[str, float], list[list[Json]], list[str], Row
]:
    lane_last: dict[str, float] = {}
    last_green: dict[str, float] = {}
    greens: list[list[Json]] = []
    obs: list[list[Json]] = []
    starts: list[float] = []
    runs: list[float] = []
    blanes: set[str] = set()
    for name, batch in batches.items():
        at, lane, verdict, data = batch.at, batch.lane or "?", batch.verdict, batch.data
        q, s, e = (ts(data.get(key)) for key in ("bisect_queued", "bisect_started", "bisect_finished"))
        if any(data.get(k) for k in ("bisect", "bisect_queued", "bisect_started")):
            blanes.add(lane)
        if q and s and s >= q:
            starts.append(s - q)
        if s and e and e >= s:
            runs.append(e - s)
        if not at:
            continue
        lane_last[lane] = max(lane_last.get(lane, 0), at)
        if at > now - 36 * 3600 and verdict in ("red", "green") and safe_name(name):
            obs.append([at, batch.lane, verdict, raw(data.get("bisect_outcome")), e])
        if verdict == "green":
            last_green[lane] = max(last_green.get(lane, 0), at)
            if at > now - days * 86400:
                greens.append([at, lane])
    usual: Row = {"bisect_start_s": st.median(starts) if starts else None, "bisect_start_n": len(starts),
                  "bisect_run_s": st.median(runs) if runs else None, "bisect_run_n": len(runs)}
    return lane_last, sorted(greens), last_green, sorted(obs), sorted(blanes), usual


def _read_ledger(now: float, errors: list[Json]) -> tuple[dict[str, list[Row]], int, int]:
    ledger: dict[str, list[Row]] = {}
    today = config.local_time(now).date()
    culprits: set[str] = set()
    landed_rows = 0
    try:
        with open(os.path.join(LAND, "auto-revert-ledger.jsonl"), encoding="utf-8", errors="replace") as stream:
            for row in json_lines(stream):
                kind, at, batch = row.get("kind"), ts(row.get("time")), text(row.get("batch"))
                if kind == "landed" and at and config.local_time(at).date() == today:
                    values = row.get("culprits")
                    cs = items(cast(object, values)) if isinstance(values, list) else []
                    landed_rows += 1
                    culprits.add(str(row.get("culprit") or (cs[0] if cs else "") or batch)[:12])
                if kind in ("prepared", "revert-attempt", "landed", "escalated", "fixed-forward") and batch:
                    ledger.setdefault(batch, []).append({"kind": raw(kind), "time": at,
                                                        **{k: raw(row.get(k)) for k in ("culprit", "revert", "job")},
                                                        "reason": str(row.get("reason") or "")[:200] or None})
    except OSError as e:
        errors.append("auto-revert-ledger.jsonl: " + type(e).__name__)
    return ledger, len(culprits), landed_rows


def _red_batch(name: str, batch: _Batch, ledger: list[Row], get_result: GetResult) -> Row:
    row = batch.data
    match = re.search(r"specs ([^;]*);", text(row.get("event_text")))
    specs = red_rows(name)
    if specs is None and match:
        specs = sum(bool(x.strip()) for x in match[1].split(","))
    result = get_result(name)
    counts, art_wait = row.get("counts"), row.get("art_wait")
    return {"name": name, "sha": raw(row.get("sha")), "lane": batch.lane, "time": batch.at, "specs": specs,
            "bisect": raw(row.get("bisect")),
            "failures": [[spec, list(tests), count] for spec, tests, count in result.failures] if result else None,
            "queued": ts(row.get("bisect_queued")), "started": ts(row.get("bisect_started")),
            "finished": ts(row.get("bisect_finished")), "outcome": raw(row.get("bisect_outcome")),
            "summary": text(row.get("bisect_summary"))[:200], "confirmed": raw(row.get("confirmed_observation")),
            "counts": {k: raw(cast(Obj, counts).get(k)) for k in ("green", "red", "infra")} if isinstance(counts, dict) else None,
            "art_wait": {"status": raw(cast(Obj, art_wait).get("status"))} if isinstance(art_wait, dict) else None,
            "window": window(name), "reverts": [{"culprit": text(r.get("culprit"))[:12], "outcome": raw(r.get("outcome")),
                                                "revert": text(r.get("revert"))[:12] or None} for r in objs(row.get("reverts"))],
            "ledger": [_revert_shas(r, r.copy()) for r in ledger]}


def _revert_shas(row: Obj, out: Row) -> Row:
    return dict(out, culprit=text(row.get("culprit"))[:12], revert=text(row.get("revert"))[:12] or None)


@lru_cache(maxsize=512)
def core_inventory(repo: Path | None, head: str) -> frozenset[str]:
    if not repo or not re.fullmatch(r"[0-9a-f]{40}", head):
        return frozenset()
    git = subprocess.run(["git", "-C", repo, "show", head + ":tests/browser-core.json"],
                         capture_output=True, text=True, check=True, timeout=5)
    paths = loads(git.stdout)
    names = [text(path) for path in items(cast(object, paths))] if isinstance(paths, (list, dict)) else []
    return frozenset("core:" + name for name in names) if all(names) else frozenset()


GreenBatches = dict[str, list[tuple[float, str, str, list[Spec]]]]


def full_green_batches(red_rows: Sequence[Row], batches: Batches, get_result: GetResult) -> GreenBatches:
    return _full_green_batches(red_rows, _parse_batches(batches), get_result)


def _full_green_batches(red_rows: Sequence[Row], batches: Mapping[str, _Batch], get_result: GetResult) -> GreenBatches:
    oldest: dict[str | None, float] = {}
    for red in red_rows:
        if reds.web_requires_full(red):
            lane, at = cast("str | None", red["lane"]), must(red["time"])
            oldest[lane] = min(at, oldest.get(lane, at))
            result = get_result(text(red["name"]))
            if (result.sha if result else None) == red.get("sha"):
                red["failed_specs"] = raw(list(result.failed)) if result else []
    greens: GreenBatches = {}
    for name, batch in batches.items():
        lane, at, head = batch.lane, batch.at, text(batch.data.get("sha"))
        if lane is None or lane not in oldest or at is None or at <= oldest[lane] or not head or not safe_name(name):
            continue
        if batch.verdict != "green" or batch.data.get("done") is not True or not _full_lane(name, lane, batch.data):
            continue
        receipt = get_result(name)
        if receipt and receipt.sha == head and receipt.verdict == "green" and (lane != "core" or _covers_core(head, receipt)):
            greens.setdefault(lane, []).append((at, head, name, list(receipt.passed)))
    for candidates in greens.values():
        candidates.sort()
    return greens


def _full_lane(name: str, lane: str, batch: Obj) -> bool:
    full = record(batch, "selection").get("full")
    if lane == "full":
        return batch.get("full_completion", full) is True
    return _web_kind(name) == lane and (full is True if lane == "unit" else full is not False)


def _covers_core(head: str, receipt: ResultSummary) -> bool:
    try:
        expected = core_inventory(config.WEB_CHECKOUT, head)
    except (OSError, ValueError, subprocess.SubprocessError):
        return False
    return bool(receipt.passed) and receipt.row_count == len(receipt.passed) and frozenset(receipt.passed) == frozenset(expected)


def spec_pass(red_rows: Sequence[Row], batches: Batches, cut: float, get_result: GetResult, keep: int = 20) -> None:
    _spec_pass(red_rows, _parse_batches(batches), cut, get_result, keep)


def _spec_pass(red_rows: Sequence[Row], batches: Mapping[str, _Batch], cut: float, get_result: GetResult, keep: int) -> None:
    later = sorted((batch.at or 0, name, batch.lane) for name, batch in batches.items()
                   if (batch.at or 0) >= cut and safe_name(name))
    for red in red_rows:
        if reds.web_requires_full(red):
            continue
        result = get_result(text(red["name"]))
        if not result or not result.specs:
            continue
        mine = [spec for spec, verdict in result.specs.items() if verdict not in ("green", "skipped", "cached")]
        red["red_specs"] = len(mine)
        if not mine or len(mine) > keep:
            continue
        red["red_spec_names"] = raw(mine)
        got: Row = {}
        at, lane = must(red["time"]), red.get("lane")
        for t, name, candidate_lane in later:
            if t > at and candidate_lane in (lane, "full") and (candidate := get_result(name)):
                for spec in mine:
                    if spec not in got and candidate.specs.get(spec) == "green":
                        got[spec] = t
                if len(got) == len(mine):
                    break
        red["spec_pass"] = got


_Holder = tuple[str, Optional[str], Optional[float]]
_FINISHED = {"green", "red", "flaky", "infra", "inherited"}


def landings_part(out: Row, batches: Batches, now: float, tail: LandingTail | None = None) -> None:
    _landings_part(out, _parse_batches(batches), now, tail or LandingTail())


def _landings_part(out: Row, batches: Mapping[str, _Batch], now: float, tail: LandingTail) -> Row:
    try:
        tail.refresh(os.path.join(LAND, "landings.jsonl"))
    except OSError as e:
        tail.clear()
        cast("list[Json]", out["err"]).append("landings.jsonl: " + type(e).__name__)
    lands = tail.rows
    out["landing_parents"] = tail.parents.copy()
    landed, parents = _landing_links(objs(out.get("reds")), lands)
    out.update(culprit_landed=landed, culprit_parent=parents)
    running, heads, held, finished = _landing_batches(batches, lands, now)
    last = [_landing_verdict(row, batches, held, finished) for row in reversed(lands[-20:])]
    today = config.local_time(now).date()
    timed = [(t, row) for row in lands if (t := num(row["time"]))]
    today_lands = [row for t, row in timed if config.local_time(t).date() == today]
    view: Row = {"today": len(today_lands), "last_24h": sum(now - 86400 < t <= now for t, _ in timed),
                 "last": raw(last), "running": raw(running), "heads": raw(heads), "n_read": len(lands),
                 "elapsed_today": [row["elapsed"] for row in today_lands if row.get("elapsed")],
                 "times": [t for t, _ in timed if t > now - 6 * 3600],
                 "recent": [[t, row["sha"], row.get("verdict")] for t, row in timed if t > now - 36 * 3600],
                 "calls": {text(row["sha"]): t - elapsed for t, row in timed
                           if (elapsed := num(row["elapsed"])) and t > now - 48 * 3600},
                 "browser_progress": browser_progress(running), "returns": raw(returns(now))}
    out["landings"] = view
    try:
        view["queue"] = [_turn(row) for row in items(_read_record("turns.json").get("queue"))]
    except (OSError, ValueError) as e:
        view["queue"] = None
        cast("list[Json]", out["err"]).append("turns.json: " + type(e).__name__)
    return view


def _turn(value: object) -> Row:
    if not isinstance(value, dict):
        return {"job": str(value)[:60], "time": None}
    row = cast(Obj, value)
    at = row.get("time")
    return {"job": str(row.get("job") or row.get("id") or "?")[:60],
            "time": raw(row.get("joined_at") or ts(row.get("joined") or at) or at)}


def _landing_links(reds_data: Iterable[Obj], lands: list[Row]) -> tuple[Row, Row]:
    landed: Row = {}
    parents: Row = {}
    for red in reds_data:
        match = re.search(r"SHA ([0-9a-f]{7,40})", text(red.get("summary")))
        culprit = match[1] if match else next((c for row in objs(red.get("reverts")) if (c := text(row.get("culprit")))), "")
        if culprit:
            hit = next((row for row in lands if (sha := text(row["sha"])).startswith(culprit[:12]) or culprit.startswith(sha)), None)
            if hit:
                landed[culprit[:8]] = hit["time"]
                if hit.get("parent"):
                    parents[culprit[:8]] = hit["parent"]
    return landed, parents


def _landing_batches(batches: Mapping[str, _Batch], lands: list[Row], now: float) -> tuple[
    list[Row], dict[str, Row], dict[str, _Holder], dict[str, _Holder]
]:
    jobs = {text(row["sha"]): row["job"] for row in lands}
    recent = sorted(((batch.at or 0, name, batch) for name, batch in batches.items()
                     if batch.data.get("rows") and (batch.at or 0) > now - 2 * 86400), reverse=True)[:300]
    held: dict[str, _Holder] = {}
    finished: dict[str, _Holder] = {}
    running: list[Row] = []
    heads: dict[str, Row] = {}
    for at, name, batch in recent:
        shas = [text(sha)[:12] for sha in items(batch.data.get("rows"))]
        info = name, batch.verdict, at
        for sha in shas:
            held.setdefault(sha, info)
            if batch.verdict in _FINISHED:
                finished.setdefault(sha, info)
        head = text(batch.data.get("sha"))[:12]
        rows: list[Json] = [{"sha": sha, "job": jobs.get(sha)} for sha in shas]
        if batch.verdict == "running" and not batch.data.get("stale") and safe_name(name) and at > now - 6 * 3600:
            running.append({"name": name, "sha": head, "lane": batch.lane, "time": at, "rows": rows})
        if head and head not in heads:
            heads[head] = {"name": name, "lane": batch.lane, "observation": batch.verdict,
                           "rows": [{"sha": sha, "job": jobs.get(sha)} for sha in shas]}
    return running, heads, held, finished


def _landing_verdict(row: Row, batches: Mapping[str, _Batch], held: Mapping[str, _Holder],
                     finished: Mapping[str, _Holder]) -> Row:
    out = row.copy()
    sha = text(row["sha"])
    hit = finished.get(sha) or held.get(sha)
    obs = obj(out.pop("obs", None))
    if obs and (not hit or hit[1] not in _FINISHED):
        name = text(obs["batch"])
        batch = batches.get(name)
        verdict = batch.verdict if batch else None
        hit = name, verdict or cast("str | None", obs.get("status")), num(obs.get("time"))
    out["batch"], out["batch_verdict"] = (hit[0], hit[1]) if hit else (None, row.get("batch_observation"))
    out["batch_at"] = hit[2] if hit and hit[1] not in (None, "running") else None
    return out


def merge_summary(data: Obj | None, now: float, hhmm: Callable[[float | None], str | None]) -> Row | None:
    if not data or any(text(err).startswith("landings.jsonl:") for err in items(data.get("err"))):
        return None
    rows = record(data, "landings")
    if not rows:
        return None
    last = max((row for row in objs(rows["last"]) if row.get("time")), key=lambda row: must(row["time"]), default=cast(Obj, {}))
    return {"last_1h": sum(0 <= now - must(t) < 3600 for t in items(rows["times"])),
            "last_24h": raw(rows["last_24h"]), "last_pr": None, "last_sha": raw(last.get("sha")),
            "last_at": hhmm(num(last.get("time")))}

class JsonStream:
    """Decode one JSON value at a time from a text file, so memory follows the largest value, not the file."""
    CHUNK: ClassVar[int] = 1 << 18
    SPACE: ClassVar[re.Pattern[str]] = re.compile(r"[ \t\n\r]*")
    DECODER: ClassVar[json.JSONDecoder] = json.JSONDecoder()

    def __init__(self, f: IO[str]) -> None:
        self.f: IO[str] = f
        self.buf: str = ""
        self.pos: int = 0

    def more(self) -> bool:
        data = self.f.read(max(self.CHUNK, len(self.buf) - self.pos))
        self.buf, self.pos = self.buf[self.pos:] + data, 0
        return bool(data)

    def peek(self) -> str:
        while True:
            self.pos = cast("re.Match[str]", self.SPACE.match(self.buf, self.pos)).end()
            if self.pos < len(self.buf) or not self.more():
                return self.buf[self.pos:self.pos + 1]

    def take(self, chars: str) -> str:
        char = self.peek()
        if not char or char not in chars:
            raise ValueError("expected one of %r at %d" % (chars, self.pos))
        self.pos += 1
        return char

    def value(self) -> Json:
        while True:
            self.peek()
            try:
                value, end = cast("tuple[Json, int]", self.DECODER.raw_decode(self.buf, self.pos))
            except ValueError:
                if self.more():
                    continue
                raise
            if end == len(self.buf) and self.more():
                continue
            self.pos = end
            return value


def cadence_groups(stream: JsonStream) -> Iterator[Json]:
    stream.take("{")
    if stream.peek() == "}":
        return
    while True:
        key = stream.value()
        stream.take(":")
        if key == "queued_cohorts" and stream.peek() == "[":
            stream.take("[")
            if stream.peek() == "]":
                stream.take("]")
            else:
                yield stream.value()
                while stream.take(",]") == ",":
                    yield stream.value()
        else:
            value = stream.value()
            if key == "cohort":
                yield value
        if stream.take(",}") == "}":
            return


def browser_progress(running: Iterable[Obj]) -> Row | None:
    active = next((b for b in running if b.get("lane") == "core"), None)
    if active is not None:
        return {"state": "running", "landings": len(items(active.get("rows")))}
    rows: set[str] = set()
    try:
        with open(os.path.join(LAND, "cadence-state.json"), encoding="utf-8") as f:
            for group in cadence_groups(JsonStream(f)):
                rows.update(waiting_shas(group))
    except (OSError, ValueError):
        return None
    return {"state": "waiting", "landings": len(rows)}


def waiting_shas(group: object) -> Iterator[str]:
    row = obj(group)
    completed = {_cadence_sha(item) for item in items(row.get("complete"))}
    yield from (sha for item in objs(row.get("rows")) if (sha := text(item.get("sha"))) and sha not in completed)

def _cadence_sha(value: object) -> str:
    return text(cast(Obj, value).get("sha")) if isinstance(value, dict) else text(value)


RETURN_WORD = {"gate-failed": "RED", "rebase-conflict": "CONFLICT", "error": "REFUSED"}
REFUSED_WHY = {"gate-failed": "gate red", "rebase-conflict": "conflict", "FastGateBlocked": "gate red",
               "LandingConflict": "conflict", "RuntimeError": "land tool error", "KeyboardInterrupt": "stopped by hand",
               "FileNotFoundError": "land tool error"}
REVERT_JOB = re.compile(r"auto-revert-(.+)")
REVERT_PROOF = re.compile(r"/revert/([0-9a-f]{7,40})/")
LEDGER_REL = T("{web-site}/land/auto-revert-ledger.jsonl")
INVOC_REL = T("{web-site}/land/land-invocations.jsonl")
# ledger rows that end a revert attempt
REVERT_END = ("fixed-forward", "fix-on-top", "escalated", "landed")
ABS_PATH = re.compile(r"(?<![\w.-])/(?:[\w.@+-]+/)+[\w.@+-]*")   # absolute paths never reach the page


def tail_rows(path: Path, size: int = 1024 * 1024) -> list[Obj] | None:
    try:
        n = os.path.getsize(path)
        with open(path, "rb") as f:
            f.seek(max(0, n - size))
            data = f.read().split(b"\n")[1 if n > size else 0:]
    except OSError:
        return None
    return list(json_lines(data))


def zulu(t: float | None) -> str:
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%H:%M:%SZ") if t else "?"


def classify_return(r: Obj, ledger: Iterable[Obj] | None) -> dict[str, str]:
    job, oc, ek = str(r.get("job") or "?"), text(r.get("outcome")), text(r.get("error_kind"))
    t0, t1 = ts(r.get("started_at")), ts(r.get("finished_at"))
    evidence = f"{INVOC_REL}, job {job} at {zulu(t1)}"
    why = REFUSED_WHY.get(ek) or REFUSED_WHY.get(oc) or str(ek or oc or "unknown")
    m = REVERT_JOB.fullmatch(job)
    if not m:
        word = RETURN_WORD.get(oc, "REFUSED")
        say = "refused: " + why if word == "REFUSED" else word.lower()
        note = f" ({ek})" if ek and ek not in say else ""
        return {"label": job, "word": word, "say": say, "tone": "red", "tip": f"{job} · {say}{note} · evidence: {evidence}"}
    batch = m.group(1)
    pm = REVERT_PROOF.search(str(r.get("proof") or ""))
    short = (pm.group(1) if pm else "")[:7]
    end = next((row for row in ledger or () if row.get("batch") == batch and row.get("kind") in REVERT_END
                and (tx := ts(row.get("time"))) and t0 and t0 <= tx <= (t1 or tx) + 1800
                and str(row.get("culprit") or "").startswith(short)), cast(Obj, {}))
    short = short or str(end.get("culprit") or "")[:7]
    label = (short + " revert") if short else "revert " + batch[-6:]
    kind, reason = end.get("kind"), ABS_PATH.sub("…", str(end.get("reason") or ""))
    if kind == "fixed-forward":
        word, say, tone = "STOOD DOWN", "revert stood down: main already green", "grey"
        fb = str(end.get("fixed_by") or "")[:7]
        reason = (reason or "main already green") + (" by " + fb if fb else "")
    elif kind == "fix-on-top" or (kind == "escalated" and "conflict" in reason) or (not end and oc == "rebase-conflict"):
        word, say, tone = "STOOD DOWN", "revert stood down: conflict, a person decides", "amber"
        reason = reason or "the revert does not apply on main"
    elif kind == "escalated" and "gate" in reason or (not end and oc == "gate-failed"):
        word, say, tone = "REFUSED", "refused: gate red", "red"
    else:
        word, say, tone = "REFUSED", "refused: " + (reason[:40] if kind == "escalated" and reason else why), "red"
    if end:
        evidence = f"{LEDGER_REL}, {kind} {zulu(ts(end.get('time')))}"
    tip = "automatic revert of %s (batch %s) · %s%s · evidence: %s" % (
        short or "?", batch, say, " — " + reason[:160] if reason else "", evidence)
    return {"label": label, "word": word, "say": say, "tone": tone, "tip": tip}


def return_commit(receipt: Obj) -> Row:
    sha = receipt.get("sha")
    if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{7,40}", sha):
        return {}
    for tree in (receipt.get("worktree"), cast(object, config.WEB_CHECKOUT)):
        if not isinstance(tree, (str, os.PathLike)) or not tree:
            continue
        try:
            result = subprocess.run(["git", "log", "-1", "--no-show-signature", "--format=%B", sha, "--"],
                                    cwd=cast(Path, tree), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                    text=True, errors="replace", timeout=2)
        except (OSError, ValueError, subprocess.TimeoutExpired):
            continue
        if result.returncode == 0 and result.stdout:
            return {"sha": sha[:12], "title": shape.clean(result.stdout.splitlines()[0]).strip()[:160]}
    return {"sha": sha[:12]}


def returns(now: float, hours: float = 3) -> list[Row] | None:
    out: list[Row] = []
    rows = tail_rows(os.path.join(LAND, "land-invocations.jsonl"))
    if rows is None:
        return None
    ledger: list[Obj] | None = None
    for r in reversed(rows):
        t = ts(r.get("finished_at"))
        if not t or t < now - hours * 3600 or r.get("outcome") == "pushed" or not r.get("job"):
            continue
        if ledger is None and REVERT_JOB.fullmatch(str(r["job"])):
            ledger = tail_rows(os.path.join(LAND, "auto-revert-ledger.jsonl")) or []
        c = classify_return(r, ledger)
        out.append({"time": t, "job": str(r["job"])[:60], "word": c["word"], "label": c["label"][:24], "say": c["say"][:60],
                    "tone": c["tone"], "tip": c["tip"][:400],
                    "why": str(r.get("error_kind") or r.get("outcome") or "")[:40], "started": ts(r.get("started_at")),
                    **return_commit(r)})
        if len(out) == 20:
            break
    return out


if __name__ == "__main__":
    if not LAND:
        raise SystemExit("Set the legacy source directory in the project registration.")
    print(json.dumps(read(days=float(sys.argv[1]) if len(sys.argv) > 1 else 7), separators=(",", ":")))
