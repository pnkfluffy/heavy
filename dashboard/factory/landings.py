"""Map ledger and local landings to the batches that test them.

Use ledger entries and batch tips to infer the window unless local batch state records it directly.
"""
from __future__ import annotations

import re
import sys
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import cast

from model import Json, Obj, Row, items, must, num, obj, objs, raw, record, text

sys.path.append(str(next(d / "router" for d in Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file())))
import site_names

T = cast("Callable[[str], str]", site_names.T)
Landed = tuple[float, object, Json]
Windows = dict[str, "Row | None"]
Titles = Mapping[int, "str | None"]
ParseTime = Callable[[object], "float | None"]
ProjectHistory = Mapping[str, Row]
Runs = Sequence[Obj]
Kits = Mapping[str, Row]


# local post-merge batch kinds, by batch name (one list; batch-state.json, batches/<name>.md, landing rows).
# "core" replaces the earlier feature browser batches and daily full browser run.
WEB_KINDS = [
    (r"^core-core-[0-9a-f]{12}$", "core"),
    (r"^release-core-[0-9a-f]{16}-\d+$", "core release certification"),
    (r"^feature-", "feature browser batch"),
    (r"^full-run-", "daily full browser run"),
    (r"^full-marker-", "full browser marker"),
    (r"^cohort-", "browser batch retry"),
    (r"^release-browser-", "release browser"),
    (r"^unit-unit-", "unit"),
    (r"^tip-", "tip check"),
    (r"^hotfix-", "hotfix"),
]


def web_kind(name: str | None) -> str:
    return next((kind for pat, kind in WEB_KINDS if re.search(pat, name or "")), "other")


def app_windows(runs: Iterable[Obj], landed: Sequence[Landed], parse: ParseTime) -> Windows:
    """Map each run to the landings since the previous run, or None if its head did not land."""
    at = {text(sha)[:8]: (t, pr) for t, pr, sha in landed if sha}
    ordered = sorted(cast("Sequence[tuple[float, int, str]]", landed))
    out: Windows = {}
    prev: str | None = None
    for r in sorted(runs, key=lambda r: cast(float, parse(r["createdAt"]))):
        rid, head = str(r["databaseId"]), cast(str, r["headSha"])[:8]
        out[rid] = None
        if hit := at.get(head):
            prior = at.get(prev) if prev is not None else None
            prs = [raw(pr) for t, pr, _ in ordered if prior[0] < t <= hit[0]] if prior else [raw(hit[1])]
            out[rid] = {"head": head, "base": prev, "prs": prs}
        prev = head
    return out


def run_state(rid: str, by_id: Mapping[str, Obj], kits: Kits) -> str | None:
    """Prefer the recorded verdict, then use the run or kit status."""
    k, r = record(kits, rid), by_id.get(rid)
    if verdict := text(k.get("verdict")):
        return verdict
    if r is None:
        return ("skipped" if k.get("final") else "running") if k else None
    if r.get("status") != "completed":
        return "running"
    return "cancelled" if r.get("conclusion") == "cancelled" else "skipped"


def _created(run: Obj) -> str:
    return cast(str, run.get("createdAt") or "")


def _tested_by(rid: str, runs: Runs, by_id: Mapping[str, Obj], kits: Kits,
               state: str | None) -> tuple[str | None, str | None]:
    if state != "cancelled":
        return rid, state
    created = _created(by_id[rid])
    later = (str(r["databaseId"]) for r in sorted(runs, key=_created) if _created(r) > created)
    return next(((nid, state) for nid in later if (state := run_state(nid, by_id, kits)) != "cancelled"), (None, "next"))


def tested_by(rid: str, runs: Runs | None, kits: Kits) -> tuple[str | None, str | None]:
    """A cancelled run hands its landings to the next newer run that was not cancelled."""
    by_id = {str(r["databaseId"]): r for r in runs or ()}
    return _tested_by(rid, runs or (), by_id, kits, run_state(rid, by_id, kits))


def run_end(rid: str, runs: Runs | None, ts: ParseTime) -> float | None:
    end = next((r["updatedAt"] for r in runs or () if str(r.get("databaseId")) == str(rid)
                and r.get("status") == "completed" and r.get("updatedAt")), None)
    return ts(end) if end is not None else None


def app_last(landed: Iterable[Landed], windows: Windows, kits: Kits, titles: Titles,
             n: int = 20, runs: Runs | None = None, ts: ParseTime | None = None, parents: Obj | None = None) -> list[Row]:
    """Recent ledger landings and their batch verdicts, with tested-by coverage when runs are available."""
    by_id = {str(r["databaseId"]): r for r in runs or ()}
    window_for: dict[object, str] = {}
    for rid, window in windows.items():
        for pr in items(window["prs"]) if window else ():
            window_for.setdefault(pr, rid)
    out: list[Row] = []
    for t, pr, sha in sorted(cast("Iterable[tuple[float, int, str]]", landed), reverse=True)[:n]:
        rid, short = window_for.get(pr), text(sha)[:8]
        k = record(kits, rid or "")
        verdict = k.get("verdict")
        if rid and verdict is None:
            verdict = "no verdict: tests skipped" if k.get("final") else ("running" if k else None)
        row: Row = {"pr": pr, "title": titles.get(pr), "at": t, "sha": short, "batch": rid, "verdict": raw(verdict)}
        if runs is not None:
            state = run_state(rid, by_id, kits) if rid else "next"
            by, tested = _tested_by(rid, runs, by_id, kits, state) if rid else (None, "next")
            row.update(state=state, tested_by=by, tested_state=tested)
            if ts and by:
                row["tested_at"] = run_end(by, runs, ts)
            if parents is not None and (covered := covering_run(short, runs, kits, parents)):
                by, result = covered
                row.update(tested_by=by, tested_state=result, verdict=result, tested_at=run_end(by, runs, cast(ParseTime, ts)))
        out.append(row)
    return out


def shards(jobs: Iterable[Obj]) -> tuple[int, int]:
    """Count the completed and total test shards of a batch run."""
    t = [j for j in jobs if text(j.get("name")).startswith("tests (")]
    return sum(1 for j in t if j.get("status") == "completed"), len(t)


def groups(land: Obj | None) -> Row:
    """Group the PRs in active, queued and held land requests."""
    grouped: dict[str, set[int]] = {}
    for k in ("active", "queued", "held"):
        for p in objs((land or {}).get(k)):
            if group := text(p.get("group")):
                grouped.setdefault(group, set()).add(cast(int, p["pr"]))
    return {k: raw(sorted(v)) for k, v in grouped.items()}


# A named-tip batch run's headSha is the workflow commit, not the tested commit. The tested
# commit is the full SHA in a matching workflow title. Today's kit puts the same SHA in both, so this
# preserves the workflow commit in workflowHeadSha.
_NAMED = re.compile(r"Batch \(ci-kit\) batch ([0-9a-f]{40})")


def tested_heads(runs: list[Row] | None) -> list[Row] | None:
    """Set headSha to the tested commit in place and return the supplied rows."""
    for r in runs or ():
        if (m := _NAMED.fullmatch(text(r.get("displayTitle")).strip())) and r.get("headSha") != m[1]:
            r["workflowHeadSha"], r["headSha"] = r.get("headSha"), m[1]
    return runs


def _ancestry(head: str | None, parents: Obj) -> Iterator[str]:
    seen: set[str] = set()
    while head and head not in seen:
        yield head
        seen.add(head)
        head = text(parents.get(head) or parents.get(head[:8]))


def covering_run(merge_sha: str, runs: Runs | None, kits: Kits, first_parent: Obj | None) -> tuple[str, str] | None:
    """Find the newest finished batch with a verdict whose first-parent path covers the merge."""
    if not merge_sha:
        return None
    target, parents = merge_sha[:8].lower(), first_parent or {}
    candidates = ((_created(run), rid, verdict) for run in runs or () if run.get("status") == "completed"
                  and (verdict := text(record(kits, rid := str(run.get("databaseId"))).get("verdict")))
                  and any(head[:8] == target for head in _ancestry(text(run.get("headSha")).lower(), parents)))
    return best[1:] if (best := max(candidates, default=None)) else None


def batch_results(runs: Iterable[Obj], parse: ParseTime, verdict_of: Callable[[Obj], str | None],
                  finished_of: ParseTime = lambda run: None) -> dict[str, Row]:
    """Return the result, start and end of each finished run with a verdict."""
    full: dict[str, Row] = {}
    for run in runs:
        verdict, finished = verdict_of(run), finished_of(run)
        if finished is None and run.get("status") == "completed":
            finished = parse(run.get("updatedAt"))
        if verdict and finished is not None and (head := text(run.get("headSha"))):
            rid = str(run["databaseId"])
            full[rid] = {"run": rid, "head": head.lower(), "verdict": verdict,
                         "started_at": parse(run.get("startedAt")), "finished_at": finished}
    return full


def first_batch_by_merge(windows: Windows, results: Mapping[str, Row], parents: Obj,
                         merges: Mapping[object, tuple[str, float]]) -> dict[object, Row]:
    """Use explicit members or a recorded first-parent path to prove coverage."""
    by_sha = {sha.lower(): pr for pr, (sha, _) in merges.items() if sha}
    covered: dict[object, Row] = {}
    for run, result in sorted(results.items(), key=lambda item: must(item[1]["finished_at"])):
        members = set(items(record(windows, run).get("prs")))
        finished = must(result["finished_at"])
        members.update(pr for head in _ancestry(text(result["head"]), parents)
                       if (pr := by_sha.get(head) or by_sha.get(head[:8])) is not None)
        for pr in members & merges.keys():
            if merges[pr][1] <= finished:
                covered.setdefault(pr, result)
    return covered


def _reverted(process: Obj, app: str) -> set[tuple[object, object]]:
    reverted: set[tuple[object, object]] = {(app, r["pr"]) for r in objs(process.get("back")) if r.get("at")}
    reverted_episodes = (e for e in objs(process.get("episodes")) if any(
        s.get("id") == "revert_landed" and s.get("state") == "done" for s in objs(e.get("steps"))))
    for episode in reverted_episodes:
        c = record(episode, "culprit")
        reverted.update((episode["line"], key) for key in (c.get("pr"), text(c.get("sha"))[:8]) if key)
    return reverted


def _first_result(result: Row | None, native: Obj, merged: float, not_code: Obj) -> Row | None:
    at, verdict = num(native.get("batch_at")), text(native.get("batch_verdict"))
    if at and verdict and at >= merged and (not result or at < must(result["finished_at"])):
        name = cast(str, native["batch"])
        return {"run": name, "verdict": "infra" if not_code.get(name) else verdict, "finished_at": at, "started_at": None}
    return result if result and must(result["finished_at"]) >= merged else None


def _batch_outcome(batch: Row, reverted: set[tuple[object, object]], line: str, app: str,
                   pr: object, sha: str, kits: Kits) -> Json:
    if (verdict := batch["verdict"]) != "red":
        return verdict
    if (line, pr) in reverted or (line, sha[:8]) in reverted:
        return "reverted"
    culprits = items(record(kits, cast(str, batch["run"]), "bisect").get("culprits")) if line == app else ()
    return "culprit" if any(text(c)[:8].lower() == sha[:8] for c in culprits) else verdict


def batch_history(land: Obj, process: Obj, merged_prs: ProjectHistory, reds_data: Row | None, options: Iterable[Obj], *,
                  cutoff: float, runs_by_project: Mapping[str, list[Row]], app_landings: list[Landed],
                  app_titles: Titles, app_parents: Obj, kits: Kits, parse: ParseTime) -> list[Row]:
    app, web = T("{app}"), T("{web}")
    web_merges = {text(r["sha"])[:12]: r for r in objs(record(land, web).get("last")) if r.get("sha")}
    not_code, reverted = record(reds_data or {}, "not_code"), _reverted(process, app)
    history: list[Row] = []
    for line in (cast(str, project["id"]) for project in options if project["batch"]):
        pulls = {p["number"]: p for p in objs(record(merged_prs, line).get("rows"))
                 if p["number"] is not None and must(p["mergedAt"]) >= cutoff}
        for merged, pr, sha in (m for m in app_landings if line == app and m[0] >= cutoff):
            pulls.setdefault(pr, {"mergedAt": merged, "sha": sha, "title": app_titles.get(cast(int, pr)) or ""})
        if not pulls:
            continue
        runs, failures = runs_by_project.get(line, []), record(not_code, line)
        app_line = line == app

        def verdict_of(run: Obj) -> str | None:
            rid = str(run["databaseId"])
            if failures.get(rid):
                return "infra"
            if run.get("flaky") and run.get("conclusion") == "success":
                return "flaky"
            return cast("str | None", record(kits, rid).get("verdict")) if app_line else _CONCLUSIONS.get(text(run.get("conclusion")))

        def finished_of(run: object) -> float | None:
            return parse(record(kits, str(obj(run)["databaseId"])).get("red_at")) if app_line else None

        results = batch_results(runs, parse, verdict_of, finished_of)
        windows = app_windows(runs, app_landings, parse) if app_line else {}
        merges = {pr: (text(p.get("sha")), must(p["mergedAt"])) for pr, p in pulls.items()}
        covering = first_batch_by_merge(windows, results, app_parents if app_line else {}, merges)
        for pr, (sha, merged) in merges.items():
            sha = sha.lower()
            native: Obj = web_merges.get(sha[:12], {}) if line == web else {}
            if not (batch := _first_result(covering.get(pr), native, merged, failures)):
                continue
            start, end = num(batch["started_at"]), must(batch["finished_at"])
            history.append({"line": line, "pr": raw(pr), "title": raw(pulls[pr]["title"]), "at": merged,
                            "started_at": max(merged, start) if start is not None and start <= end else None,
                            "finished_at": end, "outcome": _batch_outcome(batch, reverted, line, app, pr, sha, kits),
                            "run": batch["run"]})
    return sorted(history, key=lambda row: (-must(row["at"]), cast(str, row["line"]), cast(int, row["pr"])))


_CONCLUSIONS = {"success": "green", "failure": "red"}
