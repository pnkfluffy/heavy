"""The CI process, shaped for the Factory floor: pure functions, no I/O.

Main line:   Agents -> Agent work -> Landing (gates side by side) -> Merge -> Post-merge batch -> Verdict -> Release -> Users
Return loop: Verdict (red) -> Bisect -> Revert -> Agent work: the culprit PR (and up to 5 dependents) goes back to its
             author's agent until it lands again
             (a PR with Reland-Of: #N, or the same lane) or the case ages out (BACK_KEEP_S).
             The undo commit lands on the branch but is not a path on the floor: it is the step
             "undo landed" in the case. Only Landing points into Merge.
Landing return: a PR whose landing check answers RED or CONFLICT goes straight back to Agent work (it never
             merged, so there is nothing to revert). REFUSED and HELD are ours, not an agent return.
             Revert-only on every project: there is no fix on top.

A PR token is one PR (local: one landing job) on its station:
  landing  gate (a `land now` call or the queue's active run), queued, held (the land tool holds it; none since 14 Nov)
  returned CONFLICT / RED (on the Landing -> Agent work path) and REFUSED / HELD (our marker) for RETURN_KEEP_S
  merge    landed, not yet in a batch window
  batch    in the window of a running batch
  verdict  in a finished window whose verdict is red or flaky (a release takes only a green commit)
  release  in the newest green window (releasable)
An episode is one culprit: red -> bisect -> pre-revert checks -> revert PR -> taken by the lander -> revert gate ->
landed -> green batch; or a failed revert (the step that failed is marked).
"""
import re
import statistics as st
from collections.abc import Container, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Optional, cast

import factory_config as config
import model
import reds
from model import Json, Obj, Step, items, must, num, obj, objs, order, raw
from reds import Parse, Row, T
RETURN_KEEP_S = 3600          # a returned PR stays beside Landing for 1 h
LANDED_KEEP_S = 6 * 3600      # landed PRs older than this have left the floor (Users)
TOKENS_MAX = 60
BACK_KEEP_S = 24 * 3600       # a reverted PR rests at Agent work ("back with its author") until it lands again, max 24 h
REVERT_ONLY_AT = 1794647640   # A culprit returns to its author after the revert.
WORDS = {"landed": "LANDED", "conflict": "CONFLICT", "red": "RED", "refused": "REFUSED", "abandoned": "REFUSED",
         "recovered": "LANDED", "gate-test": "RED", "gate-host": "INFRA", "error": "INFRA"}
# the serial land queue's own outcome words (land2/done) -> one plain reason; a cancel or dry run is no answer
SKIP_OUTCOMES = {"cancelled", "dry-run-green", "stopped-by-operator"}
OUTCOME_WHY = {"gate-test": "a test failed in its gate", "gate-host": "a test machine problem in its gate",
               "refused-stack": "its stack is not ready", "refused-names": "a name check failed", "refused-base": "its base is not main",
               "refused-head": "its head changed", "feat-moved-3-times": "main moved 3 times during its gate", "error": "land tool error"}


def day_start(now: float) -> float:
    d = config.local_time(now)
    return d.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()


# ---------------- land now ----------------
def history_start(now: float) -> float:
    return (config.local_time(day_start(now)) - timedelta(days=1)).timestamp()


def now_calls(in_flight: Iterable[tuple[Obj, object]], done: Iterable[Obj], now: float, parse: Parse) -> Row:
    """`land now` calls. in_flight: [(request, alive)] from now/<call>/request.json; done: [request] from now/done/*.json.
    -> {"gating": [{pr, step, rounds, gates, since, step_at, ran_s, step_s, alive}], "answers": [{pr, word, detail, at, ran_s}]}"""
    gating: list[Row] = []
    for r, alive in in_flight:
        since = parse(r.get("requestedAt"))
        step_at = parse(r.get("stepAt")) or since
        gating.append({"pr": raw(r.get("pr")), "step": raw(r.get("step") or "start"), "rounds": raw(r.get("rounds") or r.get("merges") or 0),
                       "gates": raw(r.get("gates") or 0), "since": since, "step_at": step_at, "alive": bool(alive),
                       "ran_s": model.since(now, since), "step_s": model.since(now, step_at), "mode": "now"})
    answers: list[Row] = []
    for r in done:
        o, at = obj(r.get("outcome")), parse(r.get("finishedAt"))
        oc = str(o.get("outcome") or "?")
        if not at or now - at > LANDED_KEEP_S or oc in SKIP_OUTCOMES:
            continue
        word = WORDS.get(oc) or ("REFUSED" if oc.startswith(("refused", "feat-moved")) else oc.upper())
        answers.append({"pr": raw(r.get("pr")), "word": word, "detail": short(o.get("detail") or o.get("reason") or OUTCOME_WHY.get(oc, "")),
                        "reason": raw(o.get("reason")), "at": at, "ran_s": model.since(at, parse(r.get("requestedAt"))),
                        "rounds": raw(r.get("rounds")), "gates": raw(r.get("gates")), **({"job": raw(r["job"])} if r.get("job") else {})})
    gating.sort(key=lambda g: num(g["since"]) or 0)
    answers.sort(key=lambda a: -(num(a["at"]) or 0))
    return {"gating": [*gating], "answers": [*answers]}


_PATH = re.compile(r"(?:/[\w.@+-]+){2,}/?")


def short(text: object, n: int = 120) -> str:
    return _PATH.sub("…", " ".join(str(text).split()))[:n]


# ---------------- PR tokens ----------------
def _at_of(v: object, parse: Parse) -> Optional[float]:
    try:
        return parse(v) if v and v != "None" else None
    except (TypeError, ValueError):
        return None


def ledger_returns(rows: Iterable[Obj], now: float, parse: Parse) -> list[Row]:
    """Landing ledger rows that did not land and go back to the author (the queue's not-landed rows and land
    now rows): verdictClass test -> RED, conflict -> CONFLICT. Other classes (feat-moving, host, ...) are ours, not a
    return. -> [{pr, word, detail, at}] of the last RETURN_KEEP_S."""
    out: list[Row] = []
    for r in rows or []:
        if r.get("kind") == "revert" or r.get("outcome") != "not-landed":
            continue
        cls = str(r.get("verdictClass") or "")
        word = "RED" if cls == "test" else "CONFLICT" if "conflict" in cls else None
        at = _at_of(r.get("gateFinishedAt"), parse) or _at_of(r.get("requestedAt"), parse)
        if word and at and now - at < RETURN_KEEP_S and r.get("pr") is not None:
            pr = r["pr"]
            out.append({"pr": int(str(pr)) if str(pr).isdigit() else raw(pr), "word": word, "detail": short(r.get("why") or cls), "at": at,
                        **({"job": raw(r["job"])} if r.get("job") else {})})
    return out


@dataclass
class _Floor:
    titles: Mapping[object, object]
    out: list[Row] = field(default_factory=lambda: list[Row]())
    seen: set[object] = field(default_factory=lambda: set[object]())
    prs: set[object] = field(default_factory=lambda: set[object]())
    labels: dict[object, Json] = field(default_factory=lambda: dict[object, Json]())

    def pr(self, pr: object, station: str, state: Json, note: Json = "", **more: Json) -> None:
        if pr is None or (pr, station) in self.seen:
            return
        self.seen.add((pr, station))
        self.prs.add(pr)
        self.out.append({"key": "k%s" % (pr,), "line": T("{app}"), "pr": raw(pr), "label": "#%s" % (pr,),
                         "title": raw(self.titles.get(pr) or self.titles.get(str(pr))), "station": station, "state": state, "note": note,
                         "word": more.get("word"), "at": more.get("at"), "group": more.get("group"), **({"job": more["job"]} if more.get("job") else {})})

    def job(self, job: object, station: str, state: Json, note: Json, **more: Json) -> None:
        if job in self.seen:           # a job that landed again shows once, where its newest landing is
            return
        self.seen.add(job)
        name = str(job)
        self.out.append({"key": "b" + name, "line": T("{web}"), "pr": None, "job": raw(job),
                         "label": self.labels.get(job) or (("revert " + name[-6:]) if name.startswith("auto-revert-") else web_job(job)[:12]),
                         "title": raw(job), "station": station, "state": state, "note": note, "word": more.pop("word", None),
                         "at": more.pop("at", None), "group": more.pop("group", None), **more})


def _returned(floor: _Floor, answers: list[Obj], now: float) -> None:
    # one answer per PR, the newest: a PR that landed after a RED is not back with its author. The queue's not-landed
    # rows (ledger_returns) count too; a `land now` answer for the same PR at the same time wins (it has the detail).
    newest, in_land_s = dict[str, Obj](), {str(x) for x in floor.prs}
    for a in sorted(answers, key=lambda a: -(num(a.get("at")) or 0)):
        newest.setdefault(str(a["pr"]), a)
    for a in sorted(newest.values(), key=lambda a: -(num(a.get("at")) or 0)):
        if a["word"] in ("CONFLICT", "RED", "REFUSED") and now - must(a["at"]) < RETURN_KEEP_S and str(a["pr"]) not in in_land_s:
            floor.pr(a["pr"], "returned", "returned", raw(a["detail"]), word=raw(a["word"]), at=raw(a["at"]), job=raw(a.get("job")))


# landed PRs: where their batch window is now. Windows do not overlap (a PR is in the first batch after it landed).
# Merge = landed after the newest batch with a verdict and not in a running window; Verdict = in that newest window
# when red or flaky; Release = in the newest green window. Older PRs have left the floor (users).
Windows = tuple[Mapping[str, Obj], Mapping[object, str], Optional[str], Optional[str], float]


def _place(floor: _Floor, w: Windows, kits: Mapping[str, object], t: float, pr: object) -> None:
    status, holder, newest, green, cut = w
    rid = holder.get(pr)
    run, k = obj(status.get(rid) if rid else None), obj(kits.get(rid) if rid else None)
    if t > cut and rid and not k.get("verdict") and run.get("status") != "completed":
        floor.pr(pr, "batch", "testing", "merge batch run %s" % rid, at=t, group="run %s" % rid)
    elif t > cut and rid and not k.get("verdict"):
        floor.pr(pr, "merge", "landed", ("merge batch %s superseded (cancelled)" if run.get("conclusion") == "cancelled" else
                                         "merge batch %s ended without a verdict (tests skipped)") % rid, at=t)
    elif t > cut:
        floor.pr(pr, "merge", "landed", "waits for the next merge batch", at=t)
    elif rid == newest and k.get("verdict") in ("red", "flaky"):
        nc = reds.kit_not_code(k)     # a red that is not a code fault is infra, never red
        v = "infra" if nc else raw(k["verdict"])
        floor.pr(pr, "verdict", v, "%s merge batch %s%s" % (v, rid, " · " + nc if nc else ""), at=t, group="run %s" % rid)
    elif rid == green:
        floor.pr(pr, "release", "green", "green merge batch %s" % rid, at=t, group="run %s" % rid)


def app_tokens(calls: Obj, land: object, landed: Sequence[tuple[float, object, object]], windows: object, runs: Sequence[Obj],
               kits: Mapping[str, object], titles: Mapping[object, object], now: float, returns: Optional[list[Obj]] = None) -> list[Row]:
    """calls: now_calls(); land: queue split (active/queued/held); landed: [(merged ts, pr, sha)];
    windows: {run id: {head, base, prs}}; runs: GitHub batch runs; kits: {run id: kit}; titles: {pr: title}."""
    floor, lands = _Floor(titles), obj(land)
    for g in objs(calls.get("gating")):
        floor.pr(g["pr"], "landing", "gate", "in gate · %s" % (g["step"],), at=raw(g["since"]))
    for part, state, note, waited in (("active", "gate", "in gate", "ran_s"), ("queued", "queued", "waits in the land queue", "waited_s")):
        for p in objs(lands.get(part)):
            floor.pr(p["pr"], "landing", state, note, at=now - (num(p.get(waited)) or 0), group=raw(p.get("group")))
    for p in objs(lands.get("held")):
        floor.pr(p["pr"], "returned", "held", "held" + (" behind #%s" % (p["behind"],) if p.get("behind") else ""), word="HELD",
                 at=now - (num(p.get("waited_s")) or 0), group=raw(p.get("group")))
    in_landing, status, at_sha = set(floor.prs), {str(r["databaseId"]): r for r in runs}, {str(sha or "")[:8]: t for t, _, sha in landed}
    _returned(floor, objs(calls.get("answers")) + objs(returns), now)
    holder = {p: rid for rid, w in obj(windows).items() for p in items(obj(w).get("prs"))}
    fin = [str(r["databaseId"]) for r in sorted(runs, key=lambda r: order(r.get("createdAt") or ""), reverse=True)
           if obj(kits.get(str(r["databaseId"]))).get("verdict") and obj(windows).get(str(r["databaseId"]))]
    newest, green = fin[0] if fin else None, next((rid for rid in fin if obj(kits[rid])["verdict"] == "green"), None)
    head = at_sha.get(str(status[newest].get("headSha", ""))[:8], 0) if newest else 0
    w: Windows = status, holder, newest, green, max([head] + [t for t, pr, _ in landed if newest and holder.get(pr) == newest])
    for t, pr, _ in sorted(landed, reverse=True):
        if now - t > LANDED_KEEP_S or len(floor.out) >= TOKENS_MAX:
            break
        if pr not in in_landing:
            _place(floor, w, kits, t, pr)
    return floor.out


def web_job(job: object) -> str:
    j = str(job or "?")
    return j[5:] if j.startswith("task-") else j


def _place_job(floor: _Floor, x: Obj, running: set[object], newest: tuple[object, object], notes: tuple[Obj, Obj]) -> tuple[object, object]:
    v, b, at, green_b, red_b = x.get("batch_verdict") or x.get("verdict"), x.get("batch"), raw(x["time"]), newest[0], newest[1]
    if b in running or v == "running":
        floor.job(x["job"], "batch", "testing", "merge batch " + str(b or "?"), at=at, group=raw(b))
    elif v == "green" and green_b in (None, b):
        # A passing change waits at Release until its receipt arrives.
        floor.job(x["job"], "release", "green", "green merge batch " + str(b or "?") + " · not shipped yet", at=at, group=raw(b))
        return b, red_b
    elif v in ("red", "flaky") and red_b in (None, b) and green_b is None:
        nc = notes[0].get(b) if v == "red" and isinstance(b, str) else None   # not a code fault -> infra
        un = notes[1].get(b) if v == "red" and isinstance(b, str) else None   # red, no culprit confirmed
        v = "infra" if nc else v
        floor.job(x["job"], "verdict", raw(v), "%s merge batch %s%s" % (v, b or "?", " · " + str(nc or un) if nc or un else ""), at=at, group=raw(b))
        return green_b, b
    elif v in (None, "pending") and green_b is None and red_b is None:
        floor.job(x["job"], "merge", "landed", "waits for the next merge batch", at=at)
    return newest


def web_tokens(L: object, now: float, not_code: object = None, unconfirmed: object = None) -> list[Row]:
    """For job-based landings, L = web_remote landings part (queue, returns, last). The landing train is retired
    (land/trains not written)."""
    lands, floor = obj(L), _Floor({})
    if not lands:
        return floor.out
    for q in objs(lands.get("queue")):
        floor.job(q.get("job"), "landing", "queued", "waits for its turn to land", at=raw(q.get("time")))
    for r in objs(lands.get("returns")):
        if now - must(r["time"]) < RETURN_KEEP_S:
            # a readable name (culprit + "revert", never a cut id), plain words, a tone, a tip
            ex = {k: raw(r[k]) for k in ("say", "tone", "tip", "sha", "title", "label") if r.get(k)}
            floor.job(r["job"], "returned", "returned", raw(r.get("say") or r.get("why") or ""), word=raw(r["word"]), at=raw(r["time"]), **ex)
    busy, running, newest = set(floor.seen), {x["name"] for x in objs(lands.get("running"))}, (None, None)   # newest green and newest red batch: older landings have left the floor
    for x in objs(lands.get("last")):      # newest first
        if not x.get("time") or now - must(x["time"]) > LANDED_KEEP_S or x.get("job") in busy:
            continue
        if x.get("label"):   # an automatic revert shows its culprit + "revert", never a cut job id
            floor.labels[x["job"]] = raw(x["label"])
        newest = _place_job(floor, x, running, newest, (obj(not_code), obj(unconfirmed)))
    return floor.out


# ---------------- batch windows: running and last, with failures ----------------
def app_batches(runs: Sequence[Obj], windows: object, kits: Mapping[str, object], titles: Mapping[object, object], owners: object,
                _now: float, parse: Parse) -> list[Row]:
    """Running batch runs and the newest finished one with a verdict: window PRs, shards, verdict, failures, owner."""
    out: list[Row] = []
    finished_done, table = False, obj(owners)
    for r in sorted(runs, key=lambda r: order(r.get("createdAt") or ""), reverse=True):
        rid = str(r["databaseId"])
        k, w = obj(kits.get(rid)), obj(windows).get(rid)
        running = r["status"] != "completed" and not k.get("verdict")
        if not running and (finished_done or not k.get("verdict")):
            continue
        own = table if table and str(table.get("run")) == rid else obj(None)
        out.append({"line": T("{app}"), "run": rid, "head": str(r["headSha"])[:8], "state": "running" if running else raw(k.get("verdict")),
                    "at": parse(k.get("red_at")) if k.get("red_at") else parse(r.get("createdAt")),
                    # the batch's own time (start -> verdict) for the one time rule (bar = time in the batch)
                    "start": parse(r.get("startedAt") or r.get("createdAt")), "queued": r["status"] in ("queued", "pending", "waiting"),
                    "end": None if running else (parse(k.get("red_at")) or parse(r.get("updatedAt"))),
                    "prs": [{"pr": raw(p), "title": raw(titles.get(p) or titles.get(str(p)))} for p in items(obj(w).get("prs"))],
                    "window_known": bool(w), "failures": raw(k.get("failures") or []), "flaky": raw(k.get("flaky_specs") or []),
                    "reason": raw(k.get("reason")), "owner": ", ".join(str(o) for o in items(own["owners"])) if own.get("owners") else None,
                    "owner_known": bool(own), "owner_jobs": raw(own.get("jobs")) if own else None})
        finished_done = finished_done or not running
        if len(out) >= 4:
            break
    return out


# ---------------- episodes: one culprit through the return loop ----------------
def reverted_back(outbox: Iterable[Obj], ledger_rows: Iterable[Obj], prmeta: Mapping[object, object], now: float, parse: Parse) -> list[Row]:
    """PRs sent back to their author's agent by a revert (`LAND REVERTED app #N lane=task-X`, the CI admin alert or the
    project-chat message; one row per PR: the culprit and each dependent reverted with it). Each: {pr, lane, sha, at,
    reland: {pr, at, by} | None, back: still with its author (no reland, under BACK_KEEP_S)}.
    prmeta: {pr: {lane, reland_of}} from the PR list (head branch task-N, body `Reland-Of: #N`)."""
    rows: dict[int, Row] = {}
    for o in outbox:
        m = REVERTED.search(str(o.get("text") or ""))
        pr = o.get("pr") if o.get("alert") == "reverted" else None
        if not m and not pr:
            continue
        n = int(m.group(1)) if m else int(cast("str", pr))
        lane, km = raw((m.group(2) if m else None) or o.get("lane")), re.search(r":([0-9a-f]{7,40})", str(o.get("key") or ""))
        r = rows.setdefault(n, {"pr": n, "lane": lane, "sha": km.group(1)[:8] if km else None, "at": raw(o.get("at")),
                                "canary": "CANARY" in (str(o.get("text") or ""))})
        r["at"] = min(num(r["at"]) or 9e18, num(o.get("at")) or 9e18)
        r["lane"] = r["lane"] or lane
        r["sha"] = r["sha"] or (km.group(1)[:8] if km else None)
    landed = sorted([x for x in ledger_rows if x.get("outcome") == "landed" and x.get("mergedAt") and x.get("kind") != "revert"],
                    key=lambda x: order(x["mergedAt"]))
    for r in sorted(rows.values(), key=lambda r: num(r["at"]) or 0):
        r["reland"] = None
        for x in landed:
            t = parse(x["mergedAt"])
            if not t or t <= (num(r["at"]) or 0) or x["pr"] == r["pr"]:
                continue
            meta = obj(prmeta.get(x["pr"]) or prmeta.get(str(x["pr"])))
            by = "Reland-Of" if meta.get("reland_of") == r["pr"] else "same lane" if r["lane"] and meta.get("lane") == r["lane"] else None
            if by:
                r["reland"] = {"pr": raw(x["pr"]), "at": t, "by": by}
                break
        r["back"] = not r["reland"] and now - (num(r["at"]) or 0) < BACK_KEEP_S
    return [*sorted(rows.values(), key=lambda r: num(r["at"]) or 0)]


REVERTED = re.compile(T(r"LAND REVERTED {app} #(\d+)(?: lane=(\S+))?"))
EXPIRED = "older than %d days" % reds.OPEN_DAYS


def _app_revert(pr_info: Obj, oc: Obj, revert_rows: Mapping[object, list[Obj]], precheck: list[Obj], parse: Parse) -> model.Revert:
    number = pr_info.get("number") or (oc.get("pr") if oc.get("url") else None)
    if not number and oc.get("action") != "prepare":
        return model.NoRevert()
    rows = sorted(revert_rows.get(number) or [], key=lambda r: order(r.get("requestedAt") or ""))
    row = next((r for r in rows if r.get("outcome") == "landed"), rows[-1] if rows else obj(None))
    landed_at = parse(row.get("mergedAt")) or parse(pr_info.get("merged_at"))
    stop = None if landed_at else "failed" if row.get("outcome") == "not-landed" else "closed" if pr_info.get("state") == "closed" else None
    note = "precheck failed %s, taken on the next pass" % ", ".join(hm(num(o["at"])) for o in precheck) if precheck else ""
    return model.RevertPr(raw(number), parse(pr_info.get("created_at")), parse(row.get("requestedAt")), note,
                          (parse(row.get("gateStartedAt")), parse(row.get("gateFinishedAt"))), str(row.get("verdictClass") or "?"),
                          landed_at, str(row.get("mergeSha") or ""), stop)


def app_episodes(kits: Mapping[str, object], revert_prs: Mapping[object, object], ledger_rows: Iterable[Obj], outbox: Iterable[Obj],
                 now: float, parse: Parse, back: Optional[list[Obj]] = None, parents: Optional[Obj] = None) -> list[Row]:
    """kits: {run: kit} (kit_from_checks + head); revert_prs: {culprit sha8: PR or None};
    ledger_rows: [{pr, kind, mode, requestedAt, gateStartedAt, gateFinishedAt, mergedAt, outcome, verdictClass, mergeSha, why}];
    outbox: [{at, key, text}] the CI admin alerts. Revert-only: no fix-on-top branch."""
    landed_by_pr: dict[object, Obj] = {}
    landed_by_sha: dict[str, Obj] = {}
    revert_rows: dict[object, list[Obj]] = {}
    for r in ledger_rows:
        if r.get("mergedAt") and r.get("outcome") == "landed":
            landed_by_pr[r["pr"]] = r
            if r.get("mergeSha"):
                landed_by_sha[str(r["mergeSha"])[:8]] = r
        if r.get("kind") == "revert":
            revert_rows.setdefault(r["pr"], []).append(r)
    runs = sorted(map(obj, kits.values()), key=lambda k: parse(k.get("red_at")) or 0)
    greens, by, out = reds.app_green_batches(runs, parse), dict[str, list[Obj]](), list[Row]()
    for k in runs:
        culprits = items(obj(k.get("bisect")).get("culprits"))
        if k.get("verdict") == "red" and culprits and not reds.kit_not_code(k):  # infra is never a case
            by.setdefault(cast("str", culprits[0]), []).append(k)
    for sha, ks in by.items():
        k, pr_info = ks[0], obj(revert_prs.get(sha))
        b, rc, rj, bj = obj(k["bisect"]), obj(k.get("revert_check")), obj(k.get("revert_job")), obj(k.get("bisect_job"))
        red_at, b_end, who = parse(k.get("red_at")), parse(b.get("completed_at")), obj((items(b.get("who")) or [{}])[0])
        crow = landed_by_sha.get(sha) or obj(None)
        m = re.search(r"undo #(\d+)", str(pr_info.get("title") or ""))
        cpr = who.get("pr") or crow.get("pr") or (int(m.group(1)) if m else None)
        crow = landed_by_pr.get(cpr) or obj(None) if not crow and cpr else crow
        t0, outs = parse(crow.get("mergedAt")), objs(rc.get("outcomes"))
        oc = next((o for o in outs if o.get("culprit") == sha), outs[0] if outs else None) or obj(None)
        c_end, action = parse(rc.get("completed_at")) or parse(rj.get("completed_at")), oc.get("action")
        c_note = ({"prepare": "kit: open a revert PR", "escalate": "kit: no revert, a person decides"}.get(action) if isinstance(action, str) else None) or "kit: %s" % (action or "no data",)
        if oc.get("code"):
            c_note += " (%s)" % (KIT_CODE.get(str(oc["code"]), oc["code"]),)
        precheck = [o for o in [*outbox] if str(o.get("key") or "").startswith("revert-intake:")
                    and o.get("pr_ref") in {str(pr_info.get("number")), str(oc.get("pr") or "")}]
        path = model.revert_path(_app_revert(pr_info, oc, revert_rows, precheck, parse))
        # the second half of a revert: the culprit (and its dependents) back to the author's agent
        mine = [x for x in (back or []) if x["pr"] == cpr or (x.get("sha") and x["sha"] == sha)]
        home = next((x for x in mine if x["pr"] == cpr), mine[0] if mine else None)
        deps, rl = [x["pr"] for x in mine if x is not home], obj(home.get("reland") if home else None)
        sent = [Step("sent_back", raw(home["at"]), None, "done", "#%s to %s%s" % (home["pr"], home.get("lane") or "its author",
                     (" · with %s" % ", ".join("#%s" % (d,) for d in deps)) if deps else ""), "back"),
                Step("relanded", raw(rl["at"]) if rl else None, None, "done" if rl else ("now" if home["back"] else "skip"),
                     ("#%s (%s)" % (rl["pr"], rl["by"])) if rl else ("with its author" if home["back"] else "aged out"), "back")] if home else [
            Step("sent_back", state="wait" if (red_at or 0) > REVERT_ONLY_AT - 3600 else "skip", branch="back")] if path.ending == "reverted" else []
        green_at, green_run = reds.app_first_green(greens, ks[-1], parse, parents, num(path.fixed_at) or 0)
        steps = [Step("landed", t0, None, "done" if t0 else "nodata", "#%s merged" % (cpr,) if cpr else "culprit PR: no data"),
                 Step("red", red_at, None, "done", "batch run %s · %s" % (k["run"], plural(k.get("specs"), "spec"))),
                 Step("bisect", parse(bj.get("started_at")) or red_at, b_end, "done" if b_end else "now",
                      "culprit %s%s%s" % (("#%s " % (cpr,)) if cpr else "", sha, (" · %s probes" % (b["probes"],)) if b.get("probes") is not None else "")),
                 Step("checks", parse(rj.get("started_at")) or b_end, c_end, "done" if c_end else ("now" if b_end else "wait"), c_note),
                 *path.steps, *sent[:1], Step("green", green_at, None, "done" if green_at else ("now" if path.fixed_at else "wait"),
                                              "batch run %s" % (green_run,) if green_run else ""), *sent[1:]]
        last_red = max(parse(x.get("red_at")) or 0 for x in ks)
        expired_at = last_red + reds.OPEN_DAYS * 86400 if now - last_red >= reds.OPEN_DAYS * 86400 else None
        closes = sorted((at, why) for at, why in ((num(path.fixed_at), "revert landed"), (reds.app_first_green(greens, ks[-1], parse, parents)[0], "green batch"),
                                                  (num(rl.get("at")) if rl.get("by") == "Reland-Of" else None, "relanded"), (expired_at, EXPIRED)) if at)
        closed: tuple[Json, Json] = closes[0] if closes else (None, None)
        out.append(model.Episode(T("{app}"), "k:" + sha, {"sha": sha, "pr": raw(cpr), "job": raw(who.get("job"))}, last_red, len(ks),
                                 ST_FIXED if closes else case_status_k(path, action, found=bool(c_end and b_end)), not closes, closed,
                                 {EXPIRED: "expired", "relanded": "relanded"}.get(str(closed[1]), path.ending), tuple(steps), path.fixed_at,
                                 raw(k.get("failures")), [{"pr": raw(x["pr"]), "lane": raw(x.get("lane")), "at": raw(x["at"]), "reland": raw(x.get("reland")),
                                                           "with_author": raw(x["back"])} for x in mine]).to_json())
    return sorted(out, key=lambda e: -(num(e["red_at"]) or 0))


# revert-only, so no fix on top. Cases kept in state.json from before keep their old words;
# this rewrites them once when they are shown.
_OLD_ENDING = {"fix forward": "already green", "revert failed, fix forward": "revert failed"}
_OLD_NOTE = {"fixed forward instead": "main already green, no revert", "revert refused: fix on top": "revert conflict"}
KIT_CODE = {"fixed-forward-or-flaky": "main already green or flaky"}   # the kit's own code -> plain words


def no_fix_on_top(e: dict[str, Json]) -> dict[str, Json]:
    """A stored case -> the same case without fix-on-top steps, words or fields."""
    e.pop("ff_then", None)
    steps = [cast("dict[str, Json]", s) for s in items(e.get("steps")) if obj(s).get("branch") != "ff" and isinstance(s, dict)]
    e["steps"] = [*steps]
    for s in steps:
        note = s.get("note")
        if isinstance(note, str):
            note = _OLD_NOTE.get(note, note)
            for code, words in KIT_CODE.items():
                note = note.replace("(%s)" % code, "(%s)" % words)
        s["note"] = note
    e["ending"] = _OLD_ENDING.get(end, end) if isinstance(end := e.get("ending"), str) else end
    for key, old, new in (("status", "author fixing on top", ST_PERSON), ("closed_by", "fixed on top", "main already green")):
        if e.get(key) == old:
            e[key] = new
    return e

# one plain status per case row
ST_FINDING, ST_REVERTED, ST_PERSON, ST_FIXED = "finding culprit", "reverted, back with author", "a person decides", "fixed"
ST_REVERT_WAIT = "reverted, waiting for a green run"   # a revert by hand; no pass seen yet


def case_status_k(path: model.RevertPath, action: object, *, found: bool) -> str:
    """An open ledger case -> its plain status. Revert-only: a closed revert PR is a person's call."""
    if path.ending in ("revert failed", "revert closed") or action == "escalate":
        return ST_PERSON
    if path.ending == "reverted" or path.steps[0].state == "done":
        return ST_REVERTED
    return ST_PERSON if found else ST_FINDING


def case_status_b(revert: model.Revert, *, bisect_done: bool) -> str:
    """An open local case -> its plain status."""
    if revert.kind == "by_hand":
        return ST_REVERT_WAIT
    if revert.kind == "refused":
        return ST_PERSON
    if revert.kind == "commit" and revert.state != "wait":
        return ST_REVERTED
    return ST_PERSON if bisect_done else ST_FINDING


def hm(t: Optional[float]) -> str:
    return config.local_time(t).strftime("%H:%M") if t else "—"


def plural(n: object, w: str) -> str:
    return "%s %s%s" % ("?" if n is None else n, w, "" if n == 1 else "s")


def _web_revert(rv: Obj) -> model.Revert:
    st_, at = rv.get("state"), raw(rv.get("at"))
    if st_ == "reverted by hand":
        return model.ByHand(at, str(rv.get("ref") or "?"), str(rv.get("of") or "?"))
    if st_ == "already green":   # the land tool stood the revert down: main was green again
        return model.StoodDown(at)
    if st_ == "refused":
        return model.Refused(at, str(rv.get("why") or ""))
    return model.RevertCommit("opened" if st_ == "opened" else "landed" if st_ == "landed" else "wait", str(rv.get("ref") or ""), at, raw(rv.get("landed_at")))


def web_episodes(bd_reds: Iterable[Obj], data: Obj, _now: float) -> list[Row]:
    """Local failures with a culprit (bisect lanes only), one per culprit commit; reverts are commits (no PRs)."""
    by: dict[str, list[Obj]] = {}
    for r in sorted(bd_reds, key=lambda r: num(r["red_at"]) or 0):
        if not (r.get("measure") or not r.get("culprit") or r.get("not_code")):   # infra is never a case
            by.setdefault(cast("str", obj(r["culprit"])["sha"]), []).append(r)
    out: list[Row] = []
    for sha, rs in by.items():
        r, last = rs[0], rs[-1]
        b, rv = obj(r["bisect"]), obj(r["revert"])
        revert = _web_revert(rv)
        path, t0, found = model.revert_path(revert), raw(obj(data.get("culprit_landed")).get(sha)), raw(b.get("finished_at"))
        is_open = any(x.get("case_open", x.get("open")) for x in rs)
        cl = sorted([x for x in rs if x.get("closed_at")], key=lambda x: num(x["closed_at"]) or 0)
        closed = (raw(cl[-1]["closed_at"]), raw(cl[-1]["closed_by"])) if cl and not is_open else (None, None if is_open else raw(last.get("closed_by")))
        g, note, pa = raw(last.get("green_at")), "lane %s" % (last.get("lane"),), raw(last.get("passed_at"))
        if pa and last.get("passed_from") and (not g or must(pa) <= must(g)):   # the red specs went green first (tip job)
            g, note = pa, "red specs green in " + ", ".join(str(x) for x in items(last["passed_from"]))
        steps = (Step("landed", t0, None, "done" if t0 else "nodata", str(obj(r["culprit"]).get("job") or "")),
                 Step("red", raw(r["red_at"]), None, "done", "%s · %s" % (str(r["batch"])[:40], plural(r.get("specs"), "spec"))),
                 Step("bisect", raw(b.get("started_at") or r["red_at"]), found, "done" if found else "now", "culprit %s" % sha),
                 Step("checks", found, raw(rv.get("at")), "done" if rv.get("state") not in (None, "none") else "wait",
                      "revert mode %s" % (data.get("mode") or "no data",)),
                 *path.steps, Step("green", g, None, "done" if g else ("now" if path.fixed_at else "wait"), note))
        out.append(model.Episode(T("{web}"), "b:" + sha, raw(r["culprit"]), raw(last["red_at"]), len(rs),
                                 case_status_b(revert, bisect_done=b.get("state") == "done") if is_open else ST_FIXED, is_open, closed,
                                 path.ending, steps, path.fixed_at, raw(r.get("failures"))).to_json())
    return sorted(out, key=lambda e: -(num(e["red_at"]) or 0))


# ---------------- honest numbers ----------------
def red_seconds(verdicts: Iterable[tuple[float, str]], since: float, now: float) -> int:
    """verdicts: [(t, 'red'|'green'|'flaky')] of one line, any order -> seconds red within [since, now]."""
    total, red_from = 0.0, None
    for t, v in sorted(verdicts):
        if v == "red" and red_from is None:
            red_from = t
        elif v in ("green", "flaky") and red_from is not None:
            total += max(0, min(t, now) - max(red_from, since))
            red_from = None
    if red_from is not None:
        total += max(0, now - max(red_from, since))
    return int(total)


def red_seconds_union(intervals: Iterable[tuple[Optional[float], Optional[float]]], since: float, now: float) -> int:
    total, end = 0.0, since
    for a, b in sorted((max(must(a), since), min(b or now, now)) for a, b in intervals):
        total += max(0, b - max(a, end))
        end = max(end, b)
    return int(total)


def web_red_intervals(obs: Iterable[object], measure_lanes: Container[object] = ()) -> list[tuple[Optional[float], Optional[float]]]:
    """web obs [[t, lane, observation, bisect outcome, bisect finished]] -> red intervals per lane (bisect lanes only).
    A red whose bisect ended non-culprit (flaky, infra, stopped) ends at the bisect's end."""
    out: list[tuple[Optional[float], Optional[float]]] = []
    by: dict[object, list[tuple[Optional[float], object, object, Optional[float]]]] = {}
    for t, lane, ob, outc, fin in sorted(map(items, obs), key=lambda x: num(x[0]) or 0):
        if lane not in measure_lanes:
            by.setdefault(lane, []).append((num(t), ob, outc, num(fin)))
    for xs in by.values():
        start = None
        for t, ob, outc, fin in xs:
            if ob == "red" and start is None:
                start = t
                if outc and outc != "culprit" and fin:
                    out.append((start, fin))
                    start = None
            elif ob == "green" and start is not None:
                out.append((start, t))
                start = None
        if start is not None:
            out.append((start, None))
    return out


def median_s(v: Iterable[object]) -> Optional[int]:
    xs = [x for x in map(num, v) if x is not None and x >= 0]
    return int(st.median(xs)) if xs else None


def p90_s(v: Iterable[object]) -> Optional[int]:
    xs = sorted(x for x in map(num, v) if x is not None and x >= 0)
    return int(xs[min(len(xs) - 1, int(round(0.9 * (len(xs) - 1))))]) if xs else None


def green_numbers(now: float, landed: Iterable[tuple[Optional[float], object]], green_sha: Optional[str], bound: Optional[float] = None) -> Optional[Row]:
    """what green post-merge batches confirmed. landed: [(landed ts, commit)] of one project;
    green_sha: the newest commit a full post-merge batch passed (ledger: the newest kit-green batch head; local: the
    `green` branch); bound: when that commit is not a landing in the list, the batch start (landings before it are in it).
    -> {"confirmed_today", "landed_today", "newest_at", "newest_ago_s", "sha"} or None (no green commit known)."""
    since = day_start(now)
    rows = sorted((t, str(c or "")) for t, c in landed if t)
    today = [t for t, _ in rows if t >= since]
    t_g = None
    if green_sha:
        g = green_sha.lower()
        t_g = next((t for t, c in reversed(rows) if c and (c.lower().startswith(g[:8]) or g.startswith(c.lower()[:8]))), None)
    if t_g is None and bound:
        t_g = max([t for t, _ in rows if t <= bound] or [None], key=lambda v: v or 0)
    if t_g is None:
        return None if not green_sha else {"confirmed_today": None, "landed_today": len(today), "newest_at": None,
                                            "newest_ago_s": None, "sha": green_sha[:7]}
    return {"confirmed_today": sum(1 for t in today if t <= t_g), "landed_today": len(today), "newest_at": t_g,
            "newest_ago_s": int(now - t_g), "sha": (green_sha or "")[:7] or None}


def pr_numbers(now: float, prs: Sequence[Obj]) -> Row:
    """Count GitHub landings and measure time from PR open to merge."""
    since = day_start(now)
    today = [p for p in prs if p.get("mergedAt") and must(p["mergedAt"]) >= since]
    rl = [must(p["mergedAt"]) - must(p["createdAt"]) for p in today if p.get("createdAt")]
    ages = [now - must(p["mergedAt"]) for p in prs if p.get("mergedAt")]
    return {"landed_1h": sum(0 <= age < 3600 for age in ages),
            "landed_24h": sum(0 <= age < 86400 for age in ages), "landed_today": len(today),
            "ready_s": median_s(rl), "ready_p90_s": p90_s(rl), "n": len(rl), "red_s": None,
            "reverts": sum(1 for p in today if re.match(r"\s*revert\b", str(p.get("title") or ""), re.I)),
            "green": None}


def numbers(now: float, k_landed_rows: Sequence[tuple[Optional[float], float, object]], k_verdicts: Sequence[tuple[float, str]],
            k_reverts_today: Json, bd: Optional[Obj]) -> Row:
    """k_landed_rows: [(requested ts, merged ts, mode)]; k_verdicts: [(t, verdict)]; bd: web_remote answer or None.
    The ready-to-landed time includes every landing today, regardless of the land mode."""
    since = day_start(now)
    rl = [m - r for r, m, _ in k_landed_rows if m >= since and r]
    k: Row = {"landed_1h": sum(1 for _, m, _ in k_landed_rows if now - m < 3600),
              "landed_today": sum(1 for _, m, _ in k_landed_rows if m >= since),
              "ready_s": median_s(rl), "ready_p90_s": p90_s(rl), "n": len(rl),
              "red_s": red_seconds(k_verdicts, since, now) if k_verdicts else None,
              "reverts": k_reverts_today}
    b: Optional[Row] = None
    if bd:
        lands, obs = obj(bd.get("landings")), [items(o) for o in items(bd.get("obs"))]
        tms, el, lanes = items(lands.get("times")), items(lands.get("elapsed_today")), set(items(bd.get("bisect_lanes")))
        measure = {o[1] for o in obs if lanes and o[1] not in lanes}
        measure |= reds.retired_lanes(bd, now)   # a retired lane's last red is not red time any more
        b = {"landed_1h": sum(1 for t in tms if now - must(t) < 3600), "landed_today": raw(lands.get("today", len(el))),
             "ready_s": median_s(el), "n": len(el),
             "red_s": red_seconds_union(web_red_intervals(obs, measure), since, now) if bd.get("obs") else None,
             "reverts": raw(obj(bd.get("reverts_today")).get("landed")),
             "red_lanes": [raw(ln) for ln in sorted({str(o[1]) for o in obs if o[1] and o[1] not in measure})]}
    return {T("{app}"): k, T("{web}"): b, "since": hm(since)}
