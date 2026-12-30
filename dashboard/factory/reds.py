"""Bisect and revert after a red post-merge batch: pure shaping for the page (no I/O; tests feed recorded data).

One red, both projects:
  {line, batch, head, lane, red_at, age_s, specs, owner, owner_known,
   bisect: {state queued|running|done|none|None, outcome, summary, started_at, finished_at, ran_s, window, left},
   culprit: {sha, pr, job} | None, revert: {state, ref, at, landed_at} (state None = no data),
   open, late, late_why, slow, to_culprit_s, to_revert_s}
Rules (same as the jobs on the page):
  late (red)   = an open red with no bisect started, or with no owner, after max(2 x the usual bisect start, 5 min);
                 never when every failure signature of the run has an owner
  slow (amber) = a bisect that runs over 2 x its usual run time
  open         = not closed, and red in the last OPEN_DAYS days, and (local) its lane
                 still in use: a batch of that lane ran in the last LANE_LIVE_S, or the land tool's lane list names it;
                 a red on a retired lane is closed as "lane retired"
  closed       = the earliest of: the first qualifying green batch after it,
                 all its red specs pass again in a later batch, the revert landed (or local: fixed on top), a
                 non-culprit bisect outcome (flaky, pre-existing, ...), or infra (the tool's own result: never a case);
                 closed_at / closed_by name it
  measure      = a red on a lane that has no bisect by design (local full runs and manual runs):
                 never open, never late, never in the bisect-and-revert loop; listed apart with failures and owners
"""
import json
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Optional, cast

from model import Json, Obj, RevertWord, items, must, num, obj, objs, raw, revert_state
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); import site_names  # noqa: E402,E702  (real names: the site file's names)

T = cast("Callable[[str], str]", site_names.T)
LATE_FACTOR, LATE_MIN_S, SLOW_FACTOR = 2, 300, 2
OPEN_DAYS = 3
# a lane is in use when a batch of it ran in the last 24 h (or the tool's lane list names it)
LANE_LIVE_S = 86400
# Bisect outcomes that close a red. "host-mismatch" and "infra" are not here any more: they
# only say the bisect could not confirm a culprit, so the red stays open until a later green batch or a revert.
RESOLVED = {"flaky", "pre-existing", "fixed-forward", "stopped"}
# A done bisect with one of these outcomes found the cause (or closed the red): no "unconfirmed" note.
CONFIRMED = RESOLVED | {"culprit"}
Row = dict[str, Json]
Parse = Callable[[object], Optional[float]]


Green = tuple[Optional[float], Json]
Candidate = tuple[float, object, Json, Iterable[object]]


def native_host(h: object) -> bool:
    """A host without the provider prefix counts as native."""
    return not str(h).startswith("cloudvm-")


# the kit's infra class codes in plain words (the tooltip shows them)
INFRA_WORDS = {"receipt-missing": "a test machine sent no result", "runner-lost": "a test machine went away"}


def machine_problem(n: float) -> str:
    return "test machine problem: %d machine failure%s, no failed test" % (n, "" if n == 1 else "s")


def kit_not_code(k: object) -> Optional[str]:
    """kit facts of one batch run -> why its red is not a code fault (the kit's own words), or None.

    grey "infra" only when the kit's own result is infra: the verdict is infrastructure, the
    red has no red spec but infrastructure entries (infra counts), or the revert step withheld the revert as
    fixed-forward-or-flaky and the red ran only on native hosts, or the revert step says flaky.
    """
    kit = obj(k)
    v = kit.get("verdict")
    if v in ("infra", "infrastructure"):
        cl = [INFRA_WORDS.get(str(c), str(c)) for c in items(kit.get("infra_classes"))]
        return "test machine problem" + (" (%s)" % ", ".join(cl) if cl else "")
    if v != "red":
        return None
    if kit.get("specs") == 0 and (num(kit.get("infra_n")) or 0) > 0:
        return machine_problem(must(kit["infra_n"]))
    hosts = items(kit.get("hosts"))
    native = bool(hosts) and all(native_host(h) for h in hosts)
    words = {"flaky": "flaky test", "fixed-forward-or-flaky": "flaky or fixed later; no revert" if native else None}
    why = {words.get(str(o.get("code") or "")) for o in objs(obj(kit.get("revert_check")).get("outcomes"))}
    named = sorted(w for w in why if w)
    return "; ".join(named) if why and len(named) == len(why) else None


def web_not_code(red: object) -> Optional[str]:
    """Failed local batch (web_remote row) -> why it is not a code fault (the land tool's own result), or None.

    only an infra result of the land tool: the batch's counts have infra but no red, or the batch waits on a
    landing art sync with status infra. The bisect outcome (host-mismatch, infra) never makes a red infra.
    """
    rec = obj(red)
    c = obj(rec.get("counts"))
    if (num(c.get("infra")) or 0) > 0 and c.get("red") == 0:
        return machine_problem(must(c["infra"]))
    return "art sync problem" if obj(rec.get("art_wait")).get("status") == "infra" else None


def unconfirmed(outcome: object) -> Optional[str]:
    """A done bisect that could not confirm a culprit (host-mismatch, infra, unclear, ...) -> the short note, or None."""
    return "unconfirmed: bisect " + outcome if isinstance(outcome, str) and outcome and outcome not in CONFIRMED else None


def ran_s(now: float, state: object, start: Optional[float], end: Optional[float]) -> Optional[int]:
    return int(now - start) if start and state == "running" else int(end - start) if start and end else None


def close(r: Row, at: Json, why: str) -> None:
    """The one way to close an open red after finish(): a close always has its time (prs.red_open reads it)."""
    r["open"], r["late"], r["late_why"], r["slow"] = False, False, None, False
    r["closed_at"], r["closed_by"] = at, why


def _closes(r: Row, b: Obj, rv: Obj, red_at: float, green: Green) -> list[tuple[float, str]]:
    """each way a red closes, with its time; the earliest one names the close."""
    end, landed, at, passed = num(b["finished_at"]), num(rv["landed_at"]), num(rv["at"]), num(r.get("passed_at"))
    closes: list[tuple[float, str]] = []
    if b["state"] == "done" and (b.get("outcome") or "") in RESOLVED:
        closes.append((end or red_at, "bisect: " + {"fixed-forward": "main already green"}.get(str(b["outcome"]), str(b["outcome"]))))
    if rv["state"] == "landed":
        closes.append((landed or red_at, "revert landed"))
    elif rv["state"] == "already green":
        closes.append((landed or at or red_at, "main already green"))
    if r.get("not_code"):
        closes.append((red_at, "infra"))
    if green[0] is not None and green[0] > red_at:
        closes.append((green[0], "green batch"))
    if passed and passed > red_at:
        closes.append((passed, "red specs pass again"))
    closes.sort(key=lambda x: x[0])
    if rv["state"] == "reverted by hand":   # a pass after a revert by hand: fixed by that revert
        closes = [(t, "fixed (reverted)" if why in PASSES and t >= (at or 0) else why) for t, why in closes]
    return closes


def finish(r: Row, now: float, usual: Obj, green: Green, *, wait: bool) -> Row:
    """Add age, open, closed_at, closed_by, late, slow, the two durations and the green run to one red.
    usual: {bisect_start_s, bisect_run_s}; green: (the first qualifying green batch after the red, its run name);
    wait: an open red waits for a later full run of its kind."""
    b, rv, red_at, usual_run = obj(r["bisect"]), obj(r["revert"]), must(r["red_at"]), num(usual.get("bisect_run_s"))
    end, landed, took = num(b["finished_at"]), num(rv["landed_at"]), num(b["ran_s"])
    r["age_s"] = age_s = int(now - red_at)
    closes = _closes(r, b, rv, red_at, green)
    if green[0] is not None and green[0] > red_at:
        r["green_at"] = green[0]
    r["closed_at"], r["closed_by"] = closes[0] if closes else (None, None)
    if not closes and age_s >= OPEN_DAYS * 86400:
        r["closed_at"], r["closed_by"] = red_at + OPEN_DAYS * 86400, "older than %d days" % OPEN_DAYS
    r["open"] = r["case_open"] = is_open = not closes and age_s < OPEN_DAYS * 86400 and not r.get("measure")   # the case rule; summary() may close the red row (newer red) but not its case
    target, why = max(LATE_FACTOR * (num(usual.get("bisect_start_s")) or 0), LATE_MIN_S), list[str]()
    if is_open and age_s > target and not r["owners_all"]:   # every failure owned: a person has it
        if b["state"] in ("queued", "none") or (b["state"] is None and r.get("line") == T("{web}")):
            why.append("no bisect after %d m" % (target // 60))
        if r["owner_known"] and not r["owner"] and rv["state"] not in ("in gate", "queued"):
            why.append("no owner")
    r["late"], r["late_why"] = bool(why), " · ".join(why) or None
    r["slow"] = bool(b["state"] == "running" and usual_run and took and took > SLOW_FACTOR * usual_run)
    r["usual_bisect_s"] = int(usual_run) if usual_run is not None else None
    r["to_culprit_s"] = int(end - red_at) if b["outcome"] == "culprit" and end else None
    r["to_revert_s"] = to_revert = int(landed - red_at) if landed else None
    if to_revert is not None and to_revert < 0:   # the revert of this culprit landed before this red
        r["to_revert_s"], r["revert_before_red"] = None, True
    if green[1]:
        r["green_run"] = green[1]
    if wait and is_open:
        r["coverage_wait"] = COVERAGE_WAIT
    return r


NO_BISECT_NAMES = re.compile(r"^(full-run-|full-marker-)")


def owner_fields(owners: object, run: object) -> Row:
    """Watcher table (latest red run only) -> owner, owner_known, owners_all for one red."""
    table = obj(owners)
    if not (table and str(table.get("run")) == str(run)):
        return {"owner": None, "owner_known": False, "owners_all": False, "owner_jobs": None}
    return {"owner": ", ".join(str(o) for o in items(table.get("owners"))) or None, "owner_known": True,
            "owners_all": bool(table.get("signatures")) and table.get("owned") == table.get("signatures"), "owner_jobs": raw(table.get("jobs"))}


# ---------------- local (land tool files, read locally on the home host by web_remote.py) ----------------
def _web_revert(red: Obj, hand: object = None) -> Row:
    """revert state from batch-state reverts[] and the auto-revert ledger; no record -> 'none' once the bisect is done.
    hand: a revert by hand on main of a commit in the culprit's landing (server.web_hand_reverts)."""
    led, by_hand = sorted(objs(red.get("ledger")), key=lambda x: num(x.get("time")) or 0), obj(hand)
    by = {kind: [x for x in led if x["kind"] == kind] for kind in ("landed", "fixed-forward", "escalated")}
    outs = [x.get("outcome") for x in objs(red.get("reverts"))]
    if by["landed"]:
        return revert_state("landed", str(by["landed"][-1].get("revert") or "")[:8] or None, num(by["landed"][-1]["time"]), num(by["landed"][-1]["time"]))
    if by_hand:   # it does not close the red; its red specs must pass again first
        return revert_state("reverted by hand", str(by_hand["sha"])[:10], num(by_hand["at"]), num(by_hand["at"]), of=raw(by_hand.get("of")))
    if "fixed-forward" in outs or by["fixed-forward"]:
        t = max([num(x["time"]) for x in by["fixed-forward"]] or [None], key=lambda v: v or 0)
        return revert_state("already green", None, t, t)   # the land tool stood the revert down
    if "fix-on-top" in outs:   # the old kind for a revert conflict; revert-only
        return revert_state("refused", why="revert conflict")
    prep, esc = [x for x in led if x["kind"] in ("prepared", "revert-attempt")], by["escalated"]
    if (prep or any(o in ("prepared", "already prepared") for o in outs)) and not (
            esc and prep and (num(esc[-1]["time"]) or 0) > (num(prep[-1]["time"]) or 0)):
        return revert_state("opened", str(prep[-1].get("revert") or "")[:8] or None, num(prep[-1]["time"])) if prep else revert_state("opened")
    if esc or any(o in ("escalated", "already escalated") for o in outs):
        reason = esc[-1].get("reason") if esc else None
        return revert_state("refused", None, num(esc[-1]["time"]) if esc else None, why=stop_why(reason), reason=raw(reason))
    return revert_state("refused", why="revert error") if "error" in outs else revert_state("none")


def stop_why(reason: object) -> str:
    """The land tool's escalation reason -> plain words: "revert conflict in a/b/c.json" -> "conflict in c.json"."""
    m = re.match(r"revert conflict in (\S+)", str(reason or ""))
    if m:
        return "conflict in " + m.group(1).rsplit("/", 1)[-1]
    return str(reason)[:80] if reason else "a person decides"


def _culprit_web(red: Obj) -> Optional[Row]:
    """The bisect summary "culprit job J SHA S (title) for ...; job J2 SHA S2 (...)" -> the first culprit, its title, and
    how many more it named."""
    s = str(red.get("summary") or "")
    m = re.search(r"culprit job (\S+) SHA ([0-9a-f]{7,40})(?: \(([^)]*)\))?", s)
    if m:
        return {"sha": m.group(2)[:8], "pr": None, "job": m.group(1), "title": m.group(3),
                "more": max(0, len(re.findall(r"\bSHA [0-9a-f]{7,40}", s)) - 1)}
    return next(({"sha": str(x["culprit"])[:8], "pr": None, "job": None} for x in objs(red.get("reverts")) if x.get("culprit")), None)


def retired_lanes(data: Obj, now: float) -> set[str]:
    """Local lanes no longer in use: no batch of the lane in the last LANE_LIVE_S and not in the tool's lane list.
    No lane data (older web_remote, read error) -> no lane is retired."""
    conf = set(items(data.get("lanes_config")))
    return {ln for ln, t in obj(data.get("lane_last")).items() if ln not in conf and now - (num(t) or 0) > LANE_LIVE_S}


def newer_tip(head: object, previous: object, parents: Obj) -> bool:
    """A strict descendant on the landing writer's parent chain."""
    seen = {head}
    while isinstance(head, str) and (head := parents.get(head)) and head not in seen:
        if head == previous:
            return True
        seen.add(head)
    return False


WEB_FULL_LANES = {"unit", "core", "full"}
COVERAGE_WAIT = "no later full run of this kind"


def web_requires_full(red: Obj) -> bool:
    lane, sha = red.get("lane"), str(red.get("sha") or "")
    tip_red = lane == "unit" and re.fullmatch(r"[0-9a-f]{40}", sha) and red["name"] == "tip-" + sha
    return lane in WEB_FULL_LANES and not tip_red


def covering_green(candidates: Iterable[Candidate], after: float, failed_head: object, failed: set[object], parents: Obj) -> Green:
    if not failed:
        return (None, None)
    return next(((at, run) for at, head, run, passed in candidates
                 if at > after and failed.issubset(passed) and newer_tip(head, failed_head, parents)), (None, None))


def web_first_green(data: Obj, red: Obj) -> Green:
    t, lane = must(red["time"]), red.get("lane")
    if lane in WEB_FULL_LANES:
        rows = obj(data.get("full_greens")).get(str(lane)) if web_requires_full(red) else None
        greens = ((num(at) or 0, head, raw(run), items(passed)) for at, head, run, passed in map(items, items(rows)))
        return covering_green(greens, t, red.get("sha"), set(items(red.get("failed_specs"))), obj(data.get("landing_parents")))
    for o in [*map(items, items(data.get("greens"))), *(o for o in map(items, items(data.get("obs"))) if o[2] == "green")]:
        at = num(o[0])
        if at is not None and at > t and o[1] in (lane, "full"):
            return at, None
    lg = obj(data.get("last_green"))
    later = [x for x in (num(lg.get(lane)) if isinstance(lane, str) else None, num(lg.get("full"))) if x and x > t]
    return (min(later), None) if later else (None, None)


def web_passed_at(red: Obj) -> Optional[float]:
    """web_remote spec_pass {spec: first later green time} -> the time all red specs passed again, or None.
    red_specs: the count of red specs (spec_pass lists only those that passed)."""
    n, times = num(red.get("red_specs")), [num(v) for v in obj(red.get("spec_pass")).values()]
    passed = [t for t in times if t]
    return max(passed) if n and len(times) >= n and len(passed) == len(times) else None


def tip_greens(proof: object, sha: object) -> set[str]:
    """one tip job's tip-result.json -> the spec names it shows green,
    in the batch result names: fault:N (faults.cases status pass), formal:NAME (models status green), boot:boot-smoke.
    A tip gate runs only its selection, so a spec it did not run is not green. Wrong sha -> nothing."""
    tip = obj(proof)
    if not tip or tip.get("sha") != sha:
        return set()
    f = obj(tip.get("faults"))
    out: set[str] = {"fault:%s" % (c["id"],) for c in objs(f.get("cases")) if c.get("status") == "pass" and c.get("id") is not None
                     } if isinstance(tip.get("faults"), dict) and f.get("sha") in (None, sha) else set()
    out |= {"formal:" + k for k, v in obj(tip.get("models")).items() if obj(v).get("status") == "green"}
    if obj(tip.get("boot_smoke")).get("passed") is True:
        out.add("boot:boot-smoke")
    return out


def merge_tip_passes(data: Obj, tips: Iterable[tuple[float, str, set[str]]]) -> None:
    """tips: [(time, sha, {green spec names})] from the tool's tip jobs -> each red's spec_pass gets the first tip after the
    red where a red spec is green (if earlier than its batch pass); spec_src names the record ("tip <sha8>" or "batch")."""
    ordered = sorted(tips)
    for red in objs(data.get("reds")):
        names = items(red.get("red_spec_names"))
        if not names:
            continue
        sp: dict[str, Json] = {k: raw(v) for k, v in obj(red.get("spec_pass")).items()}
        src: dict[str, Json] = {s: "batch" for s in sp}
        for t, sha, greens in ordered:
            if t <= must(red["time"]):
                continue
            for s in map(str, names):
                if s in greens and (s not in sp or t < (num(sp[s]) or 0)):
                    sp[s], src[s] = t, "tip " + sha[:8]
        cast("dict[str, object]", red).update(spec_pass=sp, spec_src=src)


def web_reds(data: Obj, now: float) -> list[Row]:
    """web_remote.py answer -> reds (oldest first)."""
    out: list[Row] = []
    blanes, retired = set(items(data.get("bisect_lanes"))), retired_lanes(data, now)
    for red in objs(data.get("reds")):
        st, fails, culprit, specs = red.get("bisect"), red.get("failures"), _culprit_web(red), red.get("specs")
        state = ("done" if st == "done" or red.get("finished") or red.get("outcome")   # an outcome means the bisect ended
                 else "running" if st == "running" or red.get("started") else "queued" if red.get("queued") else "none")
        measure = bool(NO_BISECT_NAMES.match(str(red["name"]))) or (bool(blanes) and red.get("lane") not in blanes)
        requires_full, shown = web_requires_full(red), "by design" if measure else state
        passed = None if requires_full else web_passed_at(red)
        hand = obj(data.get("hand_reverts")).get(str(obj(culprit).get("sha", ""))[:8])
        r: Row = {"line": T("{web}"), "batch": raw(red["name"]), "head": str(red.get("sha") or "")[:8], "lane": raw(red.get("lane")),
                  "red_at": raw(red["time"]), "specs": raw(specs if specs is not None else (len(items(fails)) if fails else None)),
                  "failures": raw(fails), "measure": measure, "passed_at": passed, **owner_fields(data.get("owners"), red["name"]),
                  "bisect": {"state": shown, "outcome": raw(red.get("outcome")), "summary": raw(red.get("summary") or None),
                             "started_at": raw(red.get("started")), "finished_at": raw(red.get("finished")), "window": raw(red.get("window") or None),
                             "left": None, "ran_s": ran_s(now, shown, num(red.get("started")), num(red.get("finished")))},
                  "culprit": culprit, "revert": _web_revert(red, hand) if state == "done" else revert_state("none"),
                  "not_code": web_not_code(red), "unconfirmed": unconfirmed(red.get("outcome")) if state == "done" else None}
        if passed and red.get("spec_src"):   # which records showed the red specs green
            r["passed_from"] = [*sorted({str(v) for v in obj(red["spec_src"]).values()})]
        r = finish(r, now, obj(data.get("usual")), web_first_green(data, red), wait=requires_full)
        if r["lane"] in retired:
            r["lane_retired"] = True
            if r["open"]:
                close(r, now, "lane retired")
                r["case_open"] = False
        out.append(r)
    return out


# ---------------- ledger (external check runs on the batch run, revert PR, land ledger) ----------------
def _json(s: object) -> object:
    try:
        return cast(object, json.loads(s if isinstance(s, str) else ""))
    except ValueError:
        return None


def _strs(value: object, width: int, keep: int) -> list[Json]:
    return list[Json](str(x)[:width] for x in items(value))[:keep]


def _verdict(rid: str, mine: list[Obj], v: Optional[Obj], b: Optional[Obj], k: Row) -> Obj:
    """The verdict, its time and (a full green) the passed specs of one batch run into k -> the verdict text."""
    if v and v.get("status") == "completed":
        summary = obj(_json(v.get("summary")) if str(v.get("summary") or "").startswith("{") else None)
        k["verdict"] = raw(summary.get("verdict") or {"success": "green", "failure": "red", "neutral": "flaky"}.get(str(v.get("conclusion"))))
        k["red_at"], t = raw(v.get("completed_at")), _json(v.get("text"))     # the time of the verdict (red or not)
        text_ = obj(t)
        if k["verdict"] == "green":
            full = summary.get("kind") == "full" and summary.get("lane") == "batch" and str(text_.get("run")) == rid and isinstance(t, dict)
            k["full_passed"] = [*kit_passed_specs(rid, mine)] if full else []
        return text_
    # a later batch run on the same head replaces the verdict check; the bisect check of this run keeps a
    # copy of this run's verdict (its text "verdict"). The time is then the bisect check's start (seconds later).
    bv = obj(_json(b.get("text"))).get("verdict") if b else None
    copy = obj(bv)
    if b and isinstance(bv, dict) and str(copy.get("run")) == rid and copy.get("verdict"):
        k["verdict"], k["red_at"], k["verdict_from"] = raw(copy["verdict"]), raw(b.get("started_at")), "ci-kit/bisect/batch"
        return copy
    return obj(None)


def _for_run(text: object, rid: str) -> bool:
    run = obj(payload := _json(text)).get("run")
    return not isinstance(payload, dict) or run is None or str(run) == rid


def kit_from_checks(run_id: object, checks: Sequence[Obj]) -> Row:
    """GitHub check runs of one batch run (jobs and external checks) -> kit facts for that run.

    checks: [{name, status, conclusion, started_at, completed_at, summary, text, details_url}] (output fields flat).
    """
    rid = str(run_id)
    mine = [c for c in checks if any(rid in str(c.get(f) or "") for f in ("details_url", "summary", "text"))]
    by: dict[object, Obj] = {}
    for c in mine:
        by.setdefault(c["name"], c)
    k: Row = {"run": rid, "verdict": None, "red_at": None, "specs": None, "reason": None, "bisect_job": None, "bisect": None, "revert_job": None}
    v = next((c for c in mine if c["name"] == "ci-kit/verdict/batch" and _for_run(c.get("text"), rid)), None)
    b, rv = by.get("ci-kit/bisect/batch"), by.get("ci-kit/revert/batch")
    t = _verdict(rid, mine, v, b, k)
    specs, fl, infra = items(t.get("redSpecs")), obj(t.get("failures")), t.get("infrastructure")
    n = len(items(infra))
    if k["verdict"] and isinstance(t.get("redSpecs"), list):
        failures: list[Json] = [[raw(sp), _strs(ts, 140, 3), len(ts)] for sp in specs[:8]
                                for ts in [items(obj(fl.get(sp)).get("tests")) if isinstance(sp, str) else []]]
        k.update(specs=len(specs), reason=raw(t.get("reason")), failures=failures, flaky_specs=_strs(t.get("flakySpecs"), 100, 8),
                 infra_classes=_strs(t.get("infraClasses"), 40, 4), infra_n=n if isinstance(infra, list) else 0, hosts=_strs(t.get("hosts"), 60, 12))   # native-only reds
    elif k["verdict"] and v and (m := re.search(r'"redSpecs":\[(.*?)\]', str(v.get("text") or ""))):
        k["specs"] = len(re.findall(r'"[^"]+"', m.group(1)))
    for name, key in (("bisect", "bisect_job"), ("revert", "revert_job")):
        if by.get(name):
            k[key] = {f: raw(by[name].get(f)) for f in ("status", "conclusion", "started_at", "completed_at")}
    if b:
        s, cl = obj(_json(b.get("summary"))), obj(_json(b.get("text"))).get("culprits")
        bisect: Row = {"status": raw(s.get("status")), "culprits": [str(c)[:8] for c in items(s.get("culprits"))],
                       "title": raw(b.get("title")), "completed_at": raw(b.get("completed_at")), "probes": raw(s.get("probes"))}
        who: list[Json] = [{"sha": str(c.get("sha") or "")[:8], "pr": raw(c.get("pr")), "job": raw(c.get("job"))} for c in objs(obj(cl).get("culprits"))]
        k["bisect"] = {**bisect, "who": who[:3]} if not cl or isinstance(cl, dict) else bisect
    if rv:
        outcomes: list[Json] = [{"culprit": str(o.get("culprit") or "")[:8], "action": raw(o.get("action")), "code": raw(o.get("code")),
                                 "pr": raw(o.get("pr")), "url": raw(o.get("url"))} for o in objs(obj(_json(rv.get("summary"))).get("outcomes"))]
        k["revert_check"] = {"completed_at": raw(rv.get("completed_at")), "title": raw(rv.get("title")), "outcomes": outcomes[:3]}
    return k


def _ts(s: object, parse: Parse) -> Optional[float]:
    return parse(s) if s else None


def kit_passed_specs(run: str, checks: Iterable[Obj]) -> list[str]:
    """Passing specs from the most recent published attempt of each shard of this run."""
    parts: dict[str, tuple[int, list[object]]] = {}
    for check in checks:
        if not str(check["name"]).startswith("ci-kit/shard/batch/") or check.get("status") != "completed":
            continue
        info = _json(check.get("summary"))
        part, attempt, at = obj(info).get("part"), obj(info).get("attempt", 1), obj(info)
        if (isinstance(info, dict) and str(at.get("run")) == run and at.get("lane") == "batch" and isinstance(part, str)
                and type(attempt) is int and (part not in parts or attempt > parts[part][0])):
            rows = _json(check.get("text"))
            parts[part] = attempt, [r for r in items(rows) if isinstance(rows, list)]
    return sorted({row[0] for _, rows in parts.values() for r in rows for row in [items(r)]
                   if isinstance(r, list) and len(row) >= 2 and isinstance(row[0], str) and row[1] == "passed"})


def app_green_batches(kits: Iterable[Obj], parse: Parse) -> list[Candidate]:
    return sorted((must(parse(k["red_at"])), k["head"], raw(k["run"]), set(items(k["full_passed"])))
                  for k in kits if k.get("verdict") == "green" and k.get("red_at") and k.get("head") and k.get("full_passed"))


def app_first_green(candidates: Sequence[Candidate], red: Obj, parse: Parse, parents: Optional[Obj], after: float = 0) -> Green:
    failures, at = {items(row)[0] for row in items(red.get("failures"))}, _ts(red.get("red_at"), parse)
    if at is None or len(failures) != red.get("specs"):
        return (None, None)
    return covering_green(candidates, max(at, after), red.get("head"), failures, parents or {})


def app_reds(kits: Mapping[str, object], revert_prs: Mapping[object, object], ledger_reverts: Mapping[object, object],
             land: object, now: float, parse: Parse, merge_pr: Optional[Mapping[object, object]] = None,
             owners: object = None, parents: Optional[Obj] = None) -> tuple[list[Row], Row]:
    """kits: {run id: kit_from_checks(...)} (with "head"); revert_prs: {culprit sha8: GitHub PR or None};
    ledger_reverts: {pr: ledger row}; land: the page's land object (active / queued PR numbers); parse: ISO -> ts."""
    runs = sorted(map(obj, kits.values()), key=lambda k: _ts(k.get("red_at"), parse) or 0)
    greens, starts, durs, out = app_green_batches(runs, parse), list[float](), list[float](), list[Row]()
    gate, queue = {p["pr"] for p in objs(obj(land).get("active"))}, {p["pr"] for p in objs(obj(land).get("queued"))}
    for k in runs:
        bj = obj(k.get("bisect_job"))
        s, e = _ts(bj.get("started_at"), parse), _ts(bj.get("completed_at"), parse)
        if k["verdict"] == "red" and s and k.get("red_at"):
            starts.append(max(0, s - must(_ts(k["red_at"], parse))))
        if bj.get("conclusion") == "success" and s and e:
            durs.append(e - s)
    usual: Row = {"bisect_start_s": sorted(starts)[len(starts) // 2] if starts else None, "bisect_run_s": sorted(durs)[len(durs) // 2] if durs else None}
    for k in (k for k in runs if k["verdict"] == "red" and k.get("red_at")):
        bj, bc = obj(k.get("bisect_job")), obj(k.get("bisect"))
        job, culprits = bj.get("status"), items(bc.get("culprits"))
        state = ("done" if bc.get("status") == "done" else "running" if job == "in_progress"
                 else "queued" if job in ("queued", "waiting", "pending")
                 else ("done" if bj.get("conclusion") == "success" else "none") if job == "completed" else None)
        outcome = ("culprit" if culprits else bc.get("title") or "no culprit") if state == "done" else None
        culprit: Optional[Row] = {"sha": raw(culprits[0]), "pr": raw((merge_pr or {}).get(culprits[0])), "job": None,
                                  "more": len(culprits) - 1} if culprits else None
        pr = obj(revert_prs.get(culprits[0]) if culprits else None)
        rv = revert_state("none" if (culprits[0] in revert_prs if culprits else state == "done") else None)
        if pr and culprit is not None:
            if m := re.search(r"undo #(\d+)", str(pr.get("title") or "")):
                culprit["pr"] = int(m.group(1))
            n, led = pr["number"], obj(ledger_reverts.get(pr["number"]))
            landed, failed = pr.get("merged_at") or led.get("mergedAt"), led.get("outcome") == "not-landed"
            word: RevertWord = ("landed" if landed else "in gate" if n in gate else "queued" if n in queue
                                else "refused" if failed or pr.get("state") == "closed" else "opened")
            rv = revert_state(word, "#%d" % n, _ts(pr.get("created_at"), parse), _ts(landed, parse),
                              **({"why": "gate red" if failed else "PR closed"} if word == "refused" else {}))
        start, end = _ts(bj.get("started_at"), parse), _ts(bc.get("completed_at") or (bj.get("completed_at") if state == "done" else None), parse)
        r: Row = {"line": T("{app}"), "batch": "batch run " + str(k["run"]), "head": str(k.get("head") or "")[:8], "lane": "batch",
                  "red_at": must(_ts(k["red_at"], parse)), "specs": raw(k.get("specs")), "failures": raw(k.get("failures")),
                  "bisect": {"state": state, "outcome": raw(outcome), "summary": raw(bc.get("title")), "started_at": start, "finished_at": end,
                             "window": None, "left": None, "ran_s": ran_s(now, state, start, end)},
                  "culprit": culprit, "revert": rv, "run": raw(k["run"]), "not_code": kit_not_code(k),
                  "unconfirmed": ("unconfirmed: no culprit" if outcome != "culprit" else None) if state == "done" else None,
                  **owner_fields(owners, k["run"])}
        out.append(finish(r, now, usual, app_first_green(greens, k, parse, parents), wait=True))
    return out, usual


def dur(s: object) -> str:
    sec = max(0, int(num(s) or 0))
    return "%d s" % sec if sec < 60 else "%d m" % (sec // 60) if sec < 3600 else "%d h %d m" % (sec // 3600, sec % 3600 // 60)


def test_file(spec: object) -> str:
    """A red spec -> its file name: "unit:tests/a/b.mjs" -> "b.mjs", "guard:node scripts/c.mjs" -> "c.mjs"; a spec that
    names no file ("check:pairing-ui", "fault:11") stays as it is."""
    s = str(spec)
    rest = s.split(":", 1)[1] if re.match(r"[a-z]+:\S", s) else s
    last = rest.split()[-1] if rest.split() else rest
    return last.rsplit("/", 1)[-1] if ("/" in last or "." in last) else s


def tests_text(r: Obj, first: int = 3) -> Optional[str]:
    """The failing tests of a red: the first 3 file names, then "+N" (N counts every red spec, also those cut off)."""
    names = list(dict.fromkeys(test_file(f[0]) for f in map(items, items(r.get("failures"))) if f and f[0]))
    total = max(num(r.get("specs")) or 0, len(names))
    return (", ".join(names[:first]) + (" +%d" % (total - first) if total > first else "")) if names else None


REVERT_WORDS = {None: "revert: no data", "none": "no revert yet", "in gate": "revert PR %s in its gate",
                "queued": "revert PR %s queued to land", "landed": "reverted, waiting for a green run",
                "reverted by hand": "reverted by hand, waiting for a green run", "already green": "fix landed (fixed forward)"}
BISECT_WORDS = {None: "bisect: no data", "none": "no bisect yet", "queued": "bisect queued", "running": "bisect running",
                "by design": "no bisect on this lane"}
PASSES = ("green batch", "red specs pass again")


def _closed_words(r: Obj, v: Obj) -> Json:
    why, t, green = r.get("closed_by"), num(r.get("closed_at")), num(r.get("green_at"))
    if why in ("revert landed", "fixed (reverted)") or (v.get("state") in ("landed", "reverted by hand") and why in PASSES):
        red_at = must(r["red_at"])
        return ("reverted, green again after " + dur(green - red_at)) if green else "reverted after " + dur((t or red_at) - red_at)
    if why in ("main already green", "bisect: fixed-forward") or v.get("state") == "already green":
        return "fix landed (fixed forward)"
    if why in PASSES and t:
        return "green again after " + dur(t - must(r["red_at"]))
    return "test machine problem" if why == "infra" else raw(why or "closed")


def path_words(r: Obj) -> Json:
    """One red -> where it is on the return path, in plain words:
    "red 41 m · bisect running" -> "revert a change open" -> "reverted, green again after 1 h 58 m", or
    "fix landed (fixed forward)", or "revert stopped: conflict in <file>"."""
    b, v = obj(r.get("bisect")), obj(r.get("revert"))
    if not r.get("open"):
        return _closed_words(r, v)
    st, ref = v.get("state"), v.get("ref")
    if not r.get("culprit"):
        state = b.get("state")
        step = (BISECT_WORDS.get(state) if state is None or isinstance(state, str) else None) or "bisect done: " + str(b.get("outcome") or "no culprit")
        return "red %s · %s" % (dur(r.get("age_s")), step)
    if st == "refused":
        return "revert stopped: " + str(v.get("why") or "a person decides")
    if st == "opened":
        return ("revert PR %s open" % ref) if isinstance(ref, str) and ref.startswith("#") else "revert %s being landed" % (ref or "prepared",)
    w = REVERT_WORDS.get(st, "revert " + str(st)) if st is None or isinstance(st, str) else "revert " + str(st)
    return w % (ref or "",) if "%s" in w else w


def story(r: Row) -> Row:
    """WHO and WHAT of one red for the Verdict and Revert stages: {who, title, path, tests}."""
    c = obj(r.get("culprit"))
    who = ("culprit " + ("#%s" % c["pr"] if c.get("pr") else str(c.get("sha") or "?")) + (" +%d" % c["more"] if c.get("more") else "")
           if c else None)
    r["story"] = {"who": who, "title": raw(c.get("title")), "path": path_words(r), "tests": tests_text(r)}
    return r


def culprit_titles(rows: Iterable[Row], titles: Mapping[object, object]) -> Iterable[Row]:
    """Failed batches in the ledger: each culprit PR gets its title ({pr: title}, the server's titles_fetch: the 100 PRs updated last)."""
    for r in rows:
        c = r.get("culprit")
        if isinstance(c, dict) and c.get("pr"):
            c["title"] = raw(titles.get(c["pr"]))
    return rows


def summary(reds_by_line: Mapping[str, Optional[list[Row]]], _now: float, keep: int = 10) -> dict[str, Json]:
    """Per line: open reds (newest first) and the last `keep` reds (newest first)."""
    out: dict[str, Json] = {}
    for line, rows in reds_by_line.items():
        if rows is None:
            out[line] = None
            continue
        measure = sorted([r for r in rows if r.get("measure")], key=lambda r: -must(r["red_at"]))
        newest = sorted([r for r in rows if not r.get("measure")], key=lambda r: -must(r["red_at"]))
        # A newer OPEN red on the same lane is the lane's state now, so the older red is not open any more. A newer red
        # that is already closed (infra, flaky, pre-existing) says nothing about the older one.
        newer_open: dict[object, Json] = {}
        for r in newest:
            if r["lane"] in newer_open and r["open"]:
                close(r, newer_open[r["lane"]], "newer red on the same lane")
            elif r["open"]:
                newer_open[r["lane"]] = r["red_at"]
        for r in newest + measure:
            story(r)
        last: list[Json] = [*newest[:keep]]
        # reds closed only because their lane is retired (Post-merge History), not cut by `keep`
        retired: list[Json] = [r for r in newest if r.get("closed_by") == "lane retired" and (num(r["age_s"]) or 0) < OPEN_DAYS * 86400]
        young: list[Json] = [r for r in measure if (num(r["age_s"]) or 0) < OPEN_DAYS * 86400]
        out[line] = {"open": [r for r in newest if r["open"]], "last": last, "retired": retired[:5], "measure": young[:5]}
    return out
