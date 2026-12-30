"""Read one row per PR at its furthest stage from the Factory API.

Historical views count only facts at or before now. Live queue jobs and running batches need a current sample.
"""
from __future__ import annotations

import re
from collections.abc import Callable, Iterable
from typing import cast

from model import Obj, Row, must, num, obj, objs, raw, record, text
from pr_model import FIXED, GREEN, RED, Fact, Floor, Landed, PrRevert, Rows, at_or_before, batch_verdict, state_of

LIVE_S = 120
PASSING = GREEN | frozenset(("flaky",))
PR_LABEL = re.compile(r"\bPR #(\d+)\b")
TASK = re.compile(r"(\d+)$")


def task_id(value: object) -> str | None:
    m = TASK.search(str(value or ""))
    return m.group(1) if m else None


def part(api: Obj, key: str, line: str) -> Obj:
    return record(api, key, line)


def land_all(rows: Rows, line: str, api: Obj, now: float, when: str,
             parse: Callable[[Obj], Landed]) -> list[Fact]:
    """Fold the landings of a line at or before `now` (time field `when`) into their rows; -> those rows."""
    return [rows.land(line, parse(x), now) for x in objs(part(api, "landings", line).get("last"))
            if at_or_before(num(x.get(when)), now)]


def read_reds(rows: Rows, line: str, api: Obj, now: float, members: Callable[[Obj], Iterable[Fact]]) -> None:
    """Culprits, reverts and the PRs inside a red batch that is still open at `now`."""
    for red in objs(record(api, "reds", "lines", line).get("last")):
        red_at, closed_at = num(red.get("red_at")), num(red.get("closed_at"))
        if not at_or_before(red_at, now):
            continue
        open_now = not at_or_before(closed_at, now)
        who = cast("str | None", record(red, "story").get("who"))
        for f in members(red) if open_now else ():
            f.red, f.blocked_by = True, f.blocked_by or who
        c, named = record(red, "culprit"), num(record(red, "bisect").get("finished_at"))
        pr, sha = cast("int | None", c.get("pr")), cast("str | None", c.get("sha"))
        if not (pr or sha) or not at_or_before(named or red_at, now):
            continue
        f = rows.get(line, pr, sha)
        m = obj(next((m for m in objs(api.get("merge_history")) if text(m["sha"])[:8] == f.sha), None))
        f.task, f.title, f.landed = f.task or task_id(c.get("job")), f.title or cast("str | None", m.get("title")), f.landed or num(m.get("merged_at"))
        rv = record(red, "revert")
        if rv.get("state") == "landed" and at_or_before(at := num(rv["landed_at"]), now):
            f.revert = PrRevert("reverted", cast("str | None", rv.get("ref")), must(at))
        elif not open_now and red.get("closed_by") in FIXED:
            f.revert = f.revert or PrRevert("fixed_later", None, must(closed_at))
        elif open_now:
            f.culprit = cast("str | None", red.get("run") or red.get("batch"))


def _read_batches(rows: Rows, line: str, flow: Obj, now: float, live: bool) -> None:
    for x in (r for r in objs(flow.get("batch_history")) if r.get("line") == line):
        if not at_or_before(at := num(x.get("at")), now):
            continue
        f = rows.get(line, cast(int, x["pr"]))
        f.title, f.landed, f.batch = f.title or cast("str | None", x.get("title")), f.landed or at, f.batch or cast("str | None", x.get("run"))
        if at_or_before(start := num(x.get("started_at")), now):
            f.batch_start = f.batch_start or start
        if at_or_before(end := num(x.get("finished_at")), now):
            f.verdict, f.verdict_at = batch_verdict(cast(str, x["outcome"])), end
    for b in (r for r in objs(flow.get("batches")) if r.get("line") == line):
        run, start = cast("str | None", b.get("run")), num(b.get("start"))
        end, state = num(b.get("end")), cast("str | None", b.get("state"))
        for p in objs(b.get("prs")):
            f = rows.get(line, cast(int, p["pr"]))
            f.title = f.title or cast("str | None", p.get("title"))
            if f.batch in (None, run):
                f.batch, f.batch_start = run, start or f.batch_start
                f.running = live and state == "running"
                if end and at_or_before(end, now) and state not in ("running", None):
                    f.verdict, f.verdict_at = f.verdict or state, f.verdict_at or end


def read_ledger(rows: Rows, line: str, api: Obj, now: float, live: bool) -> None:
    flow = record(api, "flow")
    if live:
        land = part(api, "landing", line)
        for x in objs(land.get("active")):
            f = rows.get(line, cast(int, x["pr"]))
            f.gate, f.ready, f.gate_start = "in_gate", now - must(x.get("asked_s", 0)), now - must(x.get("ran_s", 0))
        for x in objs(land.get("queued")) + objs(land.get("held")):
            f = rows.get(line, cast(int, x["pr"]))
            f.gate, f.ready = f.gate or "waiting_gate", now - must(x.get("waited_s", 0))
    land_all(rows, line, api, now, "at", lambda x: Landed(
        must(x["at"]), cast(int, x["pr"]), cast("str | None", x.get("sha")), cast("str | None", x.get("title")),
        batch=cast("str | None", x.get("batch") or x.get("tested_by")),
        verdict=cast("str | None", x.get("tested_state") or x.get("verdict")), verdict_at=num(x.get("tested_at"))))
    _read_batches(rows, line, flow, now, live)
    for a in objs(record(flow, "calls").get("answers")):
        at, pr = num(a.get("at")), cast(int, a.get("pr"))
        if at is not None and at <= now and (f := rows.by.get((line, pr))):
            f.gates.append((at, dict({"at": at}, **{key: raw(a.get(key)) for key in ("ran_s", "word", "gates")})))
    for x in objs(flow.get("back")):
        pr, back = cast(int, x.get("pr")), bool(x.get("back"))
        if (line, pr) in rows.by or back:
            f = rows.get(line, cast(int, x["pr"]), cast("str | None", x.get("sha")))
            f.task, f.title = f.task or task_id(x.get("lane")), f.title or cast("str | None", x.get("title"))
            f.back = back and at_or_before(num(x.get("at")), now)
    read_reds(rows, line, api, now, lambda red: [
        f for f in rows.by.values()
        if f.line == line and (f.batch == red.get("run") or f.verdict in RED and f.verdict_at == red.get("red_at"))])


def read_jobs(rows: Rows, line: str, api: Obj, now: float, live: bool) -> None:
    land = part(api, "landings", line)
    land_all(rows, line, api, now, "time", lambda x: Landed(
        must(x["time"]), sha=cast("str | None", x.get("sha")), title=f"job {x['job']}" if x.get("job") else None,
        task=task_id(x.get("job")), batch=cast("str | None", x.get("batch")),
        verdict=cast("str | None", x.get("batch_verdict")), verdict_at=num(x.get("batch_at"))))
    if live:
        for b in objs(land.get("running")):
            name, at = cast("str | None", b.get("name")), num(b.get("time"))
            for m in objs(b.get("rows")):
                f = rows.get(line, sha=cast("str | None", m.get("sha")))
                f.batch, f.batch_start, f.running, f.task = name, at, True, f.task or task_id(m.get("job"))
        for q in objs(land.get("queue")):
            job = f"job {q['job']}"
            f = rows.get(line, ident=job)
            f.gate, f.ready, f.task, f.title = "waiting_gate", num(q.get("time")), task_id(q["job"]), job
    read_reds(rows, line, api, now, lambda red: [
        f for f in rows.by.values() if f.line == line and f.verdict in RED and
        (f.batch == red.get("batch") or f.verdict == "inherited" and must(red["red_at"]) <= (f.verdict_at or 0))])


def read_pulls(rows: Rows, line: str, api: Obj, now: float, live: bool) -> None:
    landed = land_all(rows, line, api, now, "at", lambda x: Landed(
        must(x["at"]), cast(int, x["pr"]), cast("str | None", x.get("sha")), cast("str | None", x.get("title")),
        ready=num(x.get("requested_at"))))
    for x in objs(record(api, "flow").get("batch_history")):
        f = rows.by.get((line, cast(int, x.get("pr"))))
        if x.get("line") == line and f and f.landed and at_or_before(end := num(x.get("finished_at")), now):
            f.batch, f.batch_start, f.verdict_at = cast("str | None", x.get("run")), num(x.get("started_at")), end
            f.verdict = batch_verdict(cast(str, x["outcome"]))
    green = max((must(f.landed) for f in landed if f.verdict in PASSING), default=0)
    after = sorted((f for f in landed if must(f.landed) > green), key=lambda f: must(f.landed))
    for f in after:
        f.red = f.verdict in RED
    for b in objs(part(api, "verdicts", line).get("running")) if live else []:
        head = text(b.get("head") or b.get("sha"))[:8]
        tip = next((i for i, f in enumerate(after) if head and f.sha and f.sha.startswith(head)), -1)
        for f in after[:tip + 1]:
            if f.verdict is None:
                f.batch, f.batch_start, f.running = cast("str | None", b.get("run")), must(api["built_at"]) - (num(b.get("ran_s")) or 0), True


ADAPTERS = {"ledger": read_ledger, "jobs": read_jobs, "pulls": read_pulls}


def read_queue_jobs(rows: Rows, lines: set[str], api: Obj, now: float) -> None:
    for j in objs(api.get("jobs")):
        m, line = PR_LABEL.search(text(j.get("label"))), text(j.get("line"))
        if not m or j.get("station") != "landing" or line not in lines:
            continue
        f = rows.get(line, int(m.group(1)))
        f.jobs.append(cast(str, j["k"]))
        running = j.get("state") == "running"
        since = now - (num(j.get("ran_s" if running else "waited_s")) or 0)
        if running:
            f.gate, f.gate_start = "in_gate", min(f.gate_start or since, since)
        else:
            f.gate, f.ready = f.gate or "waiting_gate", min(f.ready or since, since)


def rows(api: Obj, now: float | None = None) -> list[Row]:
    """API object -> the `prs` list: one row per PR in view, newest landing or request first."""
    built = must(api["built_at"])
    now = built if now is None else now
    live = abs(now - built) <= LIVE_S
    options = {cast(str, o["id"]): o for o in objs(api.get("projects"))}
    facts = Rows()
    if live:
        read_queue_jobs(facts, set(options), api, now)
    for line, option in options.items():
        if read := ADAPTERS.get(text(option.get("landing"))):
            read(facts, line, api, now, live)
    green_to: dict[str, float] = {}
    for f in facts.by.values():
        passing = PASSING if options[f.line].get("landing") == "pulls" else GREEN
        if f.landed and (f.verdict in passing or f.sha and f.sha == part(api, "verified", f.line).get("sha")):
            green_to[f.line] = max(green_to.get(f.line, 0), f.landed)
    floors = {line: Floor(o.get("type") == "direct", cast(bool, o["batch"]), num(part(api, "release", line).get("at")),
                          green_to.get(line, 0), "unread" not in part(api, "verdicts", line), o.get("landing") == "pulls")
              for line, o in options.items()}
    ordered = sorted(facts.by.values(), key=lambda f: -(f.landed or f.ready or f.gate_start or now))
    return [f.row(state) for f in ordered if (state := state_of(f, floors[f.line], now))]
