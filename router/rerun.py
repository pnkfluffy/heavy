"""The one rerun rule: a failed test reruns once on another host; a pass is green and
one line in DATA/reruns.jsonl; a second failure is red.

The unit is one failed test file (router/test_results.py records); a failure whose output names no failed file (setup,
lint, a crash) gets no rerun (no-units). A job that exits 0 but names a failed file (a runner that retries in the job
and exits 0, like a kit with its own in-shard retry) gets the rerun too, always in shadow: it cannot change a passing exit code. The rule
(plan, decide, log_lines) is pure. heavy.py parses its own job record into First at the boundary (after). The rerun
runs under a supervisor process (`python3 rerun.py supervise`): it starts the rerun as a new heavy client, stops it at
its deadline, reads its facts back into Second and writes the log lines.

shadow: the caller hands the rerun to a detached supervisor only after its proof line, its pulls and the end of its
queue connection (launch), and exits with the first run's code at once. At most SLOTS reruns run per host (take_slot);
every rerun writes exactly one line, whatever ends it (write_once, reclaim). on: the caller waits for the supervisor,
because the verdict depends on the rerun; a caller signal stops the rerun and the first verdict stands.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import atexit
import select
import shutil
import fcntl
import json
import fleet
import io_state
import locks
import os
import re
import shlex
import signal
import subprocess
import sys
import threading
import time
from typing import Callable, Literal

import work_timing

Mode = Literal["off", "shadow", "on"]
SkipReason = Literal["budget", "no-host", "no-units", "not-test", "infra", "off", "detach", "killed", "error",
                     "tree-changed", "tree-gone", "busy", "lost", "queue-old", "unit-limit"]
MODES = ("off", "shadow", "on")
TEST_KINDS = frozenset(("test", "gate", "preland"))
GATE_BUDGET_S = 300.0
PREFER_WAIT_S = 120.0
UNITS_ENV = "HEAVY_RERUN_UNITS"
MAX_UNITS = 50
MAX_UNITS_ENV_BYTES = 64 * 1024
COMMAND_UNIT = "command"
LOGGED_SKIPS = frozenset(("budget", "no-host", "no-units", "detach", "killed", "error", "tree-changed", "tree-gone",
                          "busy", "lost", "queue-old", "unit-limit"))
PREFLIGHT_KINDS = frozenset(("gate", "preland"))     # the 300 s budget, in any lane

_TEST_FILE = re.compile(r"\.(?:test|spec)\.[cm]?[jt]sx?$|(?:^|/)(?:tests?|specs?)/\S+\.[cm]?[jt]sx?$")
_PY_FILE = re.compile(r"(?:^|/)test\w*\.py$")
_PY_MODULE = re.compile(r"^\w+(?:\.\w+)*$")


@dataclass(frozen=True)
class Unit:
    name: str
    runner: str          # vitest | node-test | unittest | wrapper
    seconds: float | None


@dataclass(frozen=True)
class First:
    job: str
    host: str
    exit: int
    argv: tuple[str, ...]
    kind: str | None
    lane: str
    project: str
    wall_s: float
    infra: bool
    mac: bool            # the first run was on a Mac of the fleet: the rerun stays on Macs


@dataclass(frozen=True)
class Plan:
    units: tuple[Unit, ...]
    argv: list[str]
    env: dict[str, str]
    avoid: str
    budget_s: float      # the seconds that the rerun's run may take
    wait_s: float        # prefer another host for this long, then take the first host too
    deadline_s: float    # the whole rerun (queue wait and run) ends by then
    narrowed: bool
    mac_only: bool


@dataclass(frozen=True)
class Skip:
    reason: SkipReason
    unit_count: int | None = None


@dataclass(frozen=True)
class Second:
    job: str | None
    host: str | None     # None: the rerun never started
    exit: int | None
    results: list[dict] = field(default_factory=list)
    seconds: float | None = None
    wait_s: float | None = None
    stop: str | None = None   # timeout | killed: the rerun was stopped before its own exit


@dataclass(frozen=True)
class Outcome:
    verdict: Literal["green", "red"]
    rerun_host: str
    same_host: bool
    per_unit: dict[str, str | None]
    narrowed: bool
    failed_elsewhere: bool = False   # every unit passed, but the rerun exited non-zero (a file past the cap, setup)


def mode_for(cfg: dict, project: str) -> Mode:
    """routing.json rerun.mode: {"default": "shadow", "<project>": "on"}. A missing or unknown value is shadow."""
    modes = fleet.section(cfg, "rerun").get("mode") or {}
    if not isinstance(modes, dict):
        modes = {"default": modes}
    value = modes.get(project, modes.get("default", "shadow"))
    return value if value in MODES else "shadow"


def failed_units(results: list[dict]) -> tuple[Unit, ...]:
    """The failed files of one run, whatever its exit code."""
    return tuple(Unit(r["file"], r["runner"], r.get("seconds")) for r in results
                 if r.get("outcome") in ("fail", "timeout"))


def _matches(arg: str, name: str) -> bool:
    arg = arg[2:] if arg.startswith("./") else arg
    return arg == name or arg.endswith("/" + name) or name.endswith("/" + arg)


_VALUED = frozenset(("-k", "-p", "-s", "-t", "--reporter", "--config", "--project", "--test-name-pattern",
                     "--test-reporter", "--test-reporter-destination"))


def _file_arg(arg: str, runner: str) -> str | None:
    """The unit name an argv element names, or None when it names no test file."""
    if arg.startswith("-"):
        return None
    if runner == "unittest":
        if _PY_FILE.search(arg):
            return arg
        return arg.replace(".", "/") + ".py" if _PY_MODULE.match(arg) else None
    return arg if _TEST_FILE.search(arg) else None


def _runner_of(argv: list[str]) -> tuple[str, int] | None:
    """The test runner that the argv starts, and the index after its own word: file arguments come after it."""
    words = [os.path.basename(a) for a in argv]
    for index, word in enumerate(words):
        if re.fullmatch(r"node(?:js)?\d*", word) and "--test" in argv[index + 1:]:
            return "node-test", index + 1
        if word == "vitest":
            return "vitest", index + 1
        if re.fullmatch(r"python(?:3(?:\.\d+)?)?", word) and "unittest" in argv[index + 1:]:
            at = argv.index("unittest", index + 1)
            return (None if "discover" in argv[at + 1:] else ("unittest", at + 1))
    return None


def _shown(argv: list[str], runner: str, results: list[dict]) -> set[str]:
    """The files whose outcome the first run's output showed: their records, and for node --test every file inside
    the collector's named-file cap (it records only the failed ones). A file past the cap or without a record is not
    shown: it may have failed too, so the rerun keeps it."""
    shown = {r["file"] for r in results}
    if runner == "node-test":
        shown |= set(work_timing.test_files(shlex.join(argv)))
    return shown


def narrow(argv: list[str], units: tuple[Unit, ...], results: list[dict] = ()) -> tuple[list[str], dict[str, str], bool]:
    """Drop the test files that the first run showed passing when the argv names its test files; else keep the argv
    and name the units in HEAVY_RERUN_UNITS (one per line) for a wrapper. -> (argv, env, narrowed); narrowed: only
    the failed units remain."""
    if not units:
        return list(argv), {}, False
    env = {UNITS_ENV: "\n".join(u.name for u in units)}
    found = _runner_of(argv)
    if found is None:
        return list(argv), env, False
    runner, start = found
    shown = _shown(argv, runner, list(results))
    kept, dropped, extra, named = list(argv[:start]), 0, 0, 0
    for index in range(start, len(argv)):
        arg = argv[index]
        name = None if argv[index - 1] in _VALUED else _file_arg(arg, runner)
        failed = name is not None and any(_matches(name, u.name) for u in units)
        if name is not None and not failed and any(_matches(name, s) for s in shown):
            dropped += 1
            continue
        kept.append(arg)
        extra += name is not None and not failed
        named += failed
    if not dropped or not named:
        return list(argv), env, False
    return kept, env, not extra


def _predicted_s(units, history, first, narrowed):
    if not narrowed:
        return first.wall_s           # the whole suite runs again
    seconds = [history(u.name) or u.seconds for u in units]
    return first.wall_s if any(s is None for s in seconds) else sum(seconds)


def plan(first: First, results: list[dict], history: Callable[[str], float | None], cfg: dict, mode: Mode,
         elapsed_s: float) -> Plan | Skip:
    """The rerun of a failed run, or why there is none. results: the first run's per-file records (when it has
    some, a failure outside every file is not a test failure, and there is nothing to rerun)."""
    if mode == "off":
        return Skip("off")
    if (first.kind or "") not in TEST_KINDS and first.lane != "gate":
        return Skip("not-test")
    if first.infra:
        return Skip("infra")
    units = failed_units(results)
    if not units:
        return Skip("no-units")
    if len(units) > MAX_UNITS:
        return Skip("unit-limit", len(units))
    argv, env, narrowed = narrow(list(first.argv), units, results)
    if len(env[UNITS_ENV].encode("utf-8")) > MAX_UNITS_ENV_BYTES:
        return Skip("unit-limit", len(units))
    predicted = _predicted_s(units, history, first, narrowed)
    prefer = float(fleet.section(cfg, "rerun").get("prefer_wait_s", PREFER_WAIT_S))
    if first.lane == "gate" or first.kind in PREFLIGHT_KINDS:
        budget = GATE_BUDGET_S - elapsed_s
        if predicted > budget:
            return Skip("budget")
        wait, deadline = min(prefer, budget - predicted), budget
    else:
        budget = first.wall_s
        if predicted > budget:
            return Skip("budget")
        wait, deadline = prefer, prefer + budget
    return Plan(units=units, argv=argv, env=env, avoid=first.host, budget_s=round(budget, 1), wait_s=round(wait, 1),
                deadline_s=round(deadline, 1), narrowed=narrowed, mac_only=first.mac)


def decide(plan: Plan, second: Second | None) -> Outcome | Skip:
    """Green when every failed unit passed on the rerun and it exited 0; red otherwise. A rerun that never got a
    host is no-host; one stopped at its deadline is budget (the first verdict stands); one killed is killed."""
    if second is None or second.host is None:
        return Skip("killed" if second is not None and second.stop == "killed" else "no-host")
    if second.exit is None:
        return Skip({"timeout": "budget", "killed": "killed"}.get(second.stop, "error"))
    seen: dict[str, str | None] = {}
    for row in second.results:
        seen[row["file"]] = row.get("outcome") if row["file"] not in seen else None
    per_unit: dict[str, str | None] = {}
    for unit in plan.units:
        per_unit[unit.name] = seen.get(unit.name) if unit.name not in per_unit else None
    narrowed = plan.narrowed or bool(plan.env) and bool(seen) and seen.keys() <= per_unit.keys()
    passed = 0 < len(per_unit) == sum(outcome == "pass" for outcome in per_unit.values())
    elsewhere = passed and second.exit != 0
    return Outcome(verdict="green" if passed and not elsewhere else "red", rerun_host=second.host,
                   same_host=second.host == plan.avoid, per_unit=per_unit, narrowed=narrowed, failed_elsewhere=elsewhere)


def log_lines(first: First, facts: dict, plan: Plan | Skip, outcome: Outcome | Skip | None, second: Second | None,
              mode: Mode, now: str) -> list[dict]:
    """One DATA/reruns.jsonl line per failed unit. facts: repo, tree, task. No line for off, not-test and infra.
    ending: pass or fail (the rerun ran to its exit), timeout (stopped at its deadline), or the skip reason."""
    skip = plan if isinstance(plan, Skip) else outcome if isinstance(outcome, Skip) else None
    if skip is not None and skip.reason not in LOGGED_SKIPS:
        return []
    units = plan.units if isinstance(plan, Plan) else (Unit(COMMAND_UNIT, "command", first.wall_s),)
    base = {"v": 1, "t": now, "project": first.project, "repo": facts.get("repo"), "tree": facts.get("tree"),
            "lane": first.lane, "task": facts.get("task"), "mode": mode}
    if skip is not None and skip.unit_count is not None:
        base["unit_count"] = skip.unit_count
    if second is not None and second.host is None and isinstance(second.job, str) and second.job.strip() not in ("", first.job):
        base["child"] = second.job
    if isinstance(outcome, Outcome):
        ending = "pass" if outcome.verdict == "green" else "fail"
    else:
        ending = "timeout" if skip.reason == "budget" and second is not None and second.host else skip.reason
    lines = []
    for unit in units:
        line = dict(base, unit=unit.name, runner=unit.runner,
                    first={"job": first.job, "host": first.host, "outcome": "fail", "seconds": unit.seconds},
                    rerun=None, skipped=skip.reason if skip else None, verdict="red", ending=ending,
                    narrowed=bool(isinstance(outcome, Outcome) and outcome.narrowed))
        if second is not None and second.host:
            rerun_outcome = outcome.per_unit[unit.name] if isinstance(outcome, Outcome) else None
            line["rerun"] = {"job": second.job, "host": second.host, "outcome": rerun_outcome, "seconds": second.seconds,
                             "wait_s": second.wait_s, "same_host": second.host == first.host}
            if rerun_outcome == "pass" and not outcome.failed_elsewhere:
                line["verdict"] = "green"
        lines.append(line)
    return lines


def summary(first: First, outcome: Outcome | Skip, mode: Mode) -> str:
    """The one stderr line for the caller."""
    tail = "; shadow: the exit code stays %d" % first.exit if mode == "shadow" else ""
    if isinstance(outcome, Skip):
        return "[heavy] rerun skipped (%s)%s" % (outcome.reason, tail)
    return "[heavy] rerun on %s%s: %d of %d failed files passed; %s%s" % (
        outcome.rerun_host, " (same host)" if outcome.same_host else "",
        sum(o == "pass" for o in outcome.per_unit.values()), len(outcome.per_unit), outcome.verdict, tail)


def append_log(path: str, lines: list[dict]) -> None:
    if not lines:
        return
    os.makedirs(os.path.dirname(path), mode=0o700, exist_ok=True)
    locks.append(path, "".join(json.dumps(line, sort_keys=True) + "\n" for line in lines))


DROP_OPTIONS = {"--pull": 1, "--pull-changed": 0, "--proof": 0, "--proof-max-age": 1, "--proof-fresh": 0,
                "--hold": 1, "--grant": 1}     # the rerun writes no caller output and stores no proof
TAIL_BYTES = 8 << 20
GRACE_S = 10.0            # SIGTERM to the rerun's heavy client (it cancels its remote job), then SIGKILL
START_S = 5.0             # the caller waits this long for the supervisor's start line
_PENDING = []             # shadow: the rerun that launch() hands to a detached supervisor after the proof line


def child_options(options: list[str], plan: Plan, valued: frozenset) -> list[str]:
    """The caller's heavy options for the rerun, without its pulls and proof, kept on Macs when the first run was on
    a Mac, with the units for a wrapper. Ends with --."""
    out, items = [], iter(options)
    for option in items:
        if option == "--":
            break
        if option in DROP_OPTIONS:
            if DROP_OPTIONS[option]:
                next(items, None)
            continue
        out.append(option)
        if option in valued:
            out.append(next(items, ""))
    if plan.mac_only and "--os" not in out:
        out += ["--os", "darwin"]
    for key, value in plan.env.items():
        out += ["-e", "%s=%s" % (key, value)]
    return out + ["--"]


CALLER_MARKS = ("HEAVY_OUTSIDE_", "HEAVY_INFRA_CONTEXT", "HEAVY_REEXEC_QUEUED_AT")


def child_env(environ: dict, first: First, plan: Plan, mode: Mode, folder: str, now: float) -> dict:
    """The rerun's environment: HEAVY_RERUN for its soft placement and queue order (placement.rerun_preference) and
    its supervisor's pending lines (watch_supervisor), and its own attempt file instead of the caller's. The marks
    of the caller's own attempt (outside start, infra retry, queue time) are not the rerun's."""
    kept = {key: value for key, value in environ.items() if not key.startswith(CALLER_MARKS)}
    return dict(kept, HEAVY_ATTEMPT_FILE=os.path.join(folder, "attempt.json"),
                HEAVY_RERUN=json.dumps({"of": first.job, "avoid": [first.host], "until": round(now + plan.wait_s, 1),
                                        "mode": mode, "pending": os.path.join(folder, PENDING_FILE)}))


def joins_batch(environ) -> bool:
    """A shadow rerun is not a job of its project's merge batch: it holds no batch turn (an on rerun is)."""
    if not environ.get("HEAVY_RERUN"):
        return True
    try:
        return json.loads(environ["HEAVY_RERUN"]).get("mode") == "on"
    except (ValueError, AttributeError):
        return False


def read_tail(path: str, max_bytes: int = TAIL_BYTES) -> list[dict]:
    try:
        with open(path, "rb") as stream:
            stream.seek(max(0, os.fstat(stream.fileno()).st_size - max_bytes))
            data = stream.read()
    except OSError:
        return []
    rows = []
    for line in data.splitlines()[1:] if len(data) >= max_bytes else data.splitlines():
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if isinstance(row, dict):
            rows.append(row)
    return rows


def history_p90(rows: list[dict]) -> Callable[[str], float | None]:
    """The p90 of each file's recorded seconds in test-results.jsonl."""
    seconds = {}
    for row in rows:
        if isinstance(row.get("seconds"), (int, float)) and row.get("file"):
            seconds.setdefault(row["file"], []).append(float(row["seconds"]))

    def p90(name):
        values = sorted(seconds.get(name) or ())
        return values[max(0, -(-len(values) * 9 // 10) - 1)] if values else None
    return p90


def now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S%z")


# -- the caller (heavy.main) --

def after(h, code: int) -> int:
    """heavy's hook (main), after the job and before its pulls and proof line: a failed test job reruns its failed
    files once on another host, and so does a passing one whose output names a failed file. shadow (the default) only
    plans here; launch() starts the rerun. on waits for the rerun: a green rerun gives exit 0. Agent in-place work
    never gets here (agent_inplace.enter ends the process). h is the heavy module."""
    del _PENDING[:]
    seed, rec = dict(h._RERUN_SEED), dict(h._REF_JOB.get("last_rec") or {})
    if not seed or os.environ.get("HEAVY_RERUN") or rec.get("dry") or rec.get("job") != seed.get("job"):
        return code
    if code == 0 and not failed_units(h._REF_JOB.get("last_results") or []):
        return code
    try:
        return _rerun(h, code, seed, rec)
    except Exception as error:          # a fault in the rerun never changes the job's result
        h.warn("rerun skipped: %s" % type(error).__name__)
        return code


def _rerun(h, code, seed, rec):
    cfg, site = h.load_cfg(), io_state.read_object(h.INSTALLED_CONFIG)    # the mode: only the site's routing.json, no caller's copy
    host = str(rec.get("host") or "")
    mode = mode_for(site, seed["project"])
    if code == 0 and mode == "on":
        mode = "shadow"                 # the caller passes either way; on would only make it wait for the rerun
    first = First(job=rec["job"], host=host, exit=code, argv=tuple(seed["argv"]), kind=seed["kind"], lane=seed["lane"],
                  project=seed["project"], wall_s=float((rec.get("resources") or {}).get("wall_s") or rec.get("duration_s") or 0),
                  infra=rec.get("attempt_class") == "infra" or rec.get("command_ended") is not True,
                  mac=host in fleet.section(cfg, "machines"))
    the_plan = plan(first, h._REF_JOB.get("last_results") or [], history_p90(read_tail(h.TEST_RESULTS_LOG)), site, mode,
                    time.time() - seed["started"])
    facts = {"repo": rec.get("repo"), "tree": (rec.get("tree") or {}).get("id"), "task": seed.get("task")}
    log = os.path.join(h.DATA, "reruns.jsonl")
    if isinstance(the_plan, Skip):
        append_log(log, log_lines(first, facts, the_plan, None, None, mode, now_iso()))
        return code
    browser = seed["prog"] in ("pw", "browser") and "--class" not in seed["options"]
    spec = {"first": asdict(first), "plan": asdict(the_plan), "facts": facts, "mode": mode,
            "cwd": h._REF_JOB.get("orig_cwd") or seed["cwd"],     # a --ref checkout is gone by launch; --ref stays
            "log": log, "results": h.TEST_RESULTS_LOG, "jobs": h.LOG, "attached": mode == "on",
            "argv": ([sys.executable, os.path.realpath(h.__file__)] + (["--class", "browser"] if browser else [])
                     + child_options(seed["options"], the_plan, h.heavy_cli.VALUED) + the_plan.argv)}
    env = {k: v for k, v in os.environ.items() if k != "HEAVY_ATTEMPT_FILE"}
    old = queue_old(h.ciq_client)
    if old:
        append_log(log, skipped(spec, "queue-old", old))
        return code
    if mode == "shadow" and not h._REF_JOB.get("orig_cwd"):
        why = ephemeral_folder(spec["cwd"], seed.get("root") or h._GATE_JOB.get("root"))
        if why:
            append_log(log, skipped(spec, "tree-gone", why))
            return code
    if mode == "shadow":
        _PENDING.append((first.job, spec, env))
        return code
    end_queue_job(h)                    # on: the failed first job leaves CIQ; the rerun job holds the batch's turn
    return _attached(h, first, spec, env)


def ephemeral_folder(cwd: str, root: str | None = None) -> str | None:
    """Reason a detached shadow rerun cannot rely on cwd after the caller exits, or None for a Git work tree.
    A non-Git snapshot folder (.heavy-seed.json with no .git) or plain non-Git copy is owned by the caller
    and commonly removed as soon as heavy returns."""
    target = root or cwd
    if not target or not os.path.isdir(target):
        return "folder is already gone"
    if os.path.isfile(os.path.join(target, ".heavy-seed.json")) and not os.path.lexists(os.path.join(target, ".git")):
        return "snapshot folder (.heavy-seed.json, no .git) may be removed when the caller exits"
    if root is not None:
        if not os.path.lexists(os.path.join(root, ".git")):
            return "non-Git folder (no .git at root) may be removed when the caller exits"
        return None
    path = os.path.realpath(target)
    while True:
        if os.path.isfile(os.path.join(path, ".heavy-seed.json")) and not os.path.lexists(os.path.join(path, ".git")):
            return "snapshot folder (.heavy-seed.json, no .git) may be removed when the caller exits"
        if os.path.lexists(os.path.join(path, ".git")):
            return None
        parent = os.path.dirname(path)
        if parent == path:
            return "non-Git folder (no .git) may be removed when the caller exits"
        path = parent


def queue_old(client) -> str | None:
    """Why the queue cannot order a rerun, or None. A queue from before reruns treats one as a real job (it could
    take a host from a real gate or hold a merge-batch turn), so a rerun needs the `rerun` capability that the
    queue announces in its hello reply (ciq_client.rerun_ready)."""
    ready = getattr(client, "rerun_ready", None)
    if ready is None:
        return "the queue client has no rerun capability"
    try:
        return None if ready() is True else "the queue did not announce the rerun capability in its hello"
    except Exception as error:
        return "the queue capability check failed (%s)" % type(error).__name__


def end_queue_job(h):
    """Close this heavy's CIQ connection: CIQ ends the first job (and its project's merge-batch turn) with it."""
    drop = getattr(h.ciq_client, "_drop", None)
    if drop is not None:
        drop(failed=False)


def _attached(h, first, spec, env):
    """on: wait for the supervisor. A caller signal (its timeout) closes the supervisor's stdin, which stops the
    rerun and logs it killed; the first verdict stands. The wait ends by the plan's deadline plus the grace."""
    child = start(h.DATA, spec, env)
    if child is None:
        return first.exit
    try:
        result = json.loads(child.stdout.readline() or "{}")
    except SystemExit:
        child.stdin.close()
        h.warn("rerun stopped by a caller signal; the first verdict stands (exit %d)" % first.exit)
        return first.exit
    finally:
        child.stdout.close()
    if result.get("summary"):
        sys.stderr.write(result["summary"] + "\n")
    path = os.environ.get("HEAVY_ATTEMPT_FILE")
    record = io_state.read_object(path) if path else {}
    if record.get("job") == first.job and result.get("record"):
        record["rerun"] = result["record"]
        io_state.write_json(os.path.abspath(path), record)
    return 0 if result.get("verdict") == "green" else first.exit


def launch(h, code: int, signum) -> int:
    """heavy's hook (main), after the proof line and the pulls: a shadow rerun goes to a detached supervisor, after
    this heavy's queue connection is closed, and the caller exits with the first run's code at once. A caller
    that was stopped starts no rerun. A rerun that does not start is logged (busy, detach)."""
    if not _PENDING:
        return code
    job, spec, env = _PENDING.pop()
    if signum or job != h._RERUN_SEED.get("job"):
        return code
    try:
        end_queue_job(h)
        child = start(h.DATA, spec, env)
        if child is not None:
            child.stdout.close()
            h.say("rerun of %d failed unit(s) runs detached (shadow: the exit code stays %d)" % (
                len(spec["plan"]["units"]), code))
    except Exception as error:          # a fault in the rerun never changes the job's result
        h.warn("rerun skipped: %s" % type(error).__name__)
    return code


def skipped(spec: dict, reason: SkipReason, detail: str) -> list[dict]:
    lines = log_lines(_first(spec), spec["facts"], Skip(reason), None, None, spec["mode"], now_iso())
    return [dict(line, detail=detail[:200]) for line in lines]


# -- the host-wide cap: SLOTS flock'd files in DATA/rerun-slots. A live supervisor holds one slot's lock (the kernel
# drops it when the holder dies, even by SIGKILL). The slot's record names the rerun's folder in DATA/tmp, whose
# killed.json holds the rerun's pending lines. Whoever removes killed.json writes the rerun's one line: the
# supervisor (finish), the rerun's client (claim_pending), the caller (detach) or reclaim (lost). --

SLOTS = 4                 # live detached reruns per host: shadow gathers evidence, it is not work
PENDING_FILE = "killed.json"


def _slot_record(fd: int) -> dict:
    try:
        value = json.loads(os.pread(fd, 1 << 16, 0) or b"{}")
    except ValueError:
        return {}
    return value if isinstance(value, dict) else {}


def _set_slot_record(fd: int, record: dict | None) -> None:
    os.ftruncate(fd, 0)
    if record:
        os.pwrite(fd, json.dumps(record).encode(), 0)


def take_slot(data: str) -> int | None:
    """The fd of a free slot, locked, or None when every slot has a live holder. On the way it reclaims each free
    slot whose record still names a folder: its holder died without writing the rerun's line."""
    folder = os.path.join(data, "rerun-slots")
    os.makedirs(folder, mode=0o700, exist_ok=True)
    taken = None
    for index in range(SLOTS):
        path = os.path.join(folder, "slot-%d" % index)
        if taken is not None and not (os.path.exists(path) and os.path.getsize(path)):
            continue                     # free and clean: leave it to the next caller
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            continue
        reclaim(data, fd)
        if taken is None:
            taken = fd
        else:
            os.close(fd)
    return taken


def reclaim(data: str, fd: int) -> None:
    """A slot with no live holder and a record: write the pending lines as lost if no one wrote the rerun's line
    (a SIGKILL of every process, a reboot, a supervisor stopped until its client ended and then killed), remove
    the folder and clear the record."""
    record = _slot_record(fd)
    folder = str(record.get("folder") or "")
    if os.path.dirname(folder) == os.path.join(data, "tmp") and os.path.basename(folder).startswith("heavy-rerun-"):
        pending = os.path.join(folder, PENDING_FILE)
        try:
            os.rename(pending, pending + ".lost")
        except OSError:
            pass                         # its line was written
        else:
            value = io_state.read_object(pending + ".lost")
            detail = "its supervisor ended with no line; the rerun started %s" % record.get("t")
            append_log(value.get("log") or "", [dict(line, ending="lost", skipped="lost", detail=detail)
                                                for line in value.get("lines") or ()])
        shutil.rmtree(folder, ignore_errors=True)
    _set_slot_record(fd, None)


def prepare(spec: dict, data: str, fd: int) -> dict:
    """The rerun's folder and its pending killed lines, before the supervisor exists: from here exactly one line is
    written whatever ends the rerun."""
    tmp = os.path.join(data, "tmp")
    os.makedirs(tmp, mode=0o700, exist_ok=True)
    folder = os.path.join(tmp, "heavy-rerun-%d-%s" % (os.getpid(), os.urandom(4).hex()))
    _set_slot_record(fd, {"folder": folder, "t": now_iso(), "job": spec["first"]["job"]})
    os.mkdir(folder, 0o700)
    spec = dict(spec, folder=folder, slot_fd=fd)
    killed = log_lines(_first(spec), spec["facts"], _plan(spec), Skip("killed"), Second(None, None, None, stop="killed"),
                       spec["mode"], now_iso())
    pending = os.path.join(folder, PENDING_FILE)
    io_state.write_json(pending, {"log": spec["log"], "lines": killed})
    return spec


def write_once(spec: dict, lines: list[dict]) -> bool:
    """Write the rerun's lines unless another writer did: removing the pending file makes this the only writer."""
    try:
        os.unlink(os.path.join(spec["folder"], PENDING_FILE))
    except FileNotFoundError:
        return False
    append_log(spec["log"], lines)
    return True


def release(spec: dict) -> None:
    """After the rerun's line: remove its folder and free its slot. A folder whose lines a client claimed stays for
    reclaim, because that client may still be writing them."""
    if not os.path.exists(os.path.join(spec["folder"], PENDING_FILE + ".claimed")):
        shutil.rmtree(spec["folder"], ignore_errors=True)
        _set_slot_record(spec["slot_fd"], None)
    os.close(spec["slot_fd"])


def start(data: str, spec: dict, env: dict, popen=subprocess.Popen):
    """Start the rerun's supervisor in a free slot. None when the rerun did not start; its line is written then."""
    fd = take_slot(data)
    if fd is None:
        append_log(spec["log"], skipped(spec, "busy", "%d reruns run on this host" % SLOTS))
        return None
    spec = prepare(spec, data, fd)
    try:
        child = spawn(spec, env, popen=popen)
    except OSError as error:
        write_once(spec, skipped(spec, "detach", str(error)))
        release(spec)
        return None
    os.close(fd)                         # the supervisor holds the slot's lock now
    return child


def spawn(spec: dict, env: dict, popen=subprocess.Popen):
    """Start the supervisor in its own session with no caller stream and with the slot's fd, hand it the spec on
    stdin and wait for its start line. attached (on): the caller keeps the supervisor's stdin open; EOF stops the
    rerun."""
    child = popen([sys.executable, "-B", os.path.abspath(__file__), "supervise"], env=env, cwd=spec["folder"],
                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, start_new_session=True,
                  close_fds=True, pass_fds=(spec["slot_fd"],))
    try:
        child.stdin.write(json.dumps(spec).encode() + b"\n")
        child.stdin.flush()
        if not spec["attached"]:
            child.stdin.close()
        ready, _, _ = select.select([child.stdout], [], [], START_S)
        line = child.stdout.readline() if ready else b""
    except OSError as error:
        line = str(error).encode()
    if line != b"started\n":
        _stop(child)
        raise OSError("the supervisor did not start (%s)" % (line.decode("utf-8", "replace").strip()
                                                             or "no start line in %.0f s" % START_S))
    return child


def _stop(child, sig=signal.SIGTERM):
    for signum, grace in ((sig, GRACE_S), (signal.SIGKILL, 5)):
        try:
            child.send_signal(signum)
            child.wait(timeout=grace)
            return
        except (OSError, subprocess.TimeoutExpired):
            continue


# -- the supervisor (python3 rerun.py supervise) and the rerun's heavy client --

def _first(spec):
    return First(**dict(spec["first"], argv=tuple(spec["first"]["argv"])))


def _plan(spec):
    value = dict(spec["plan"])
    return Plan(**dict(value, units=tuple(Unit(**unit) for unit in value["units"])))


STOP = {"why": None}      # the supervisor's stop reason: its signal handlers and the attached EOF set "killed"
STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)


def _die_with_parent():
    """In the rerun's client, before exec (Linux): SIGTERM when the supervisor dies, even by SIGKILL. The client
    then cancels its remote job. Elsewhere the client's stdin pipe does the same (watch_supervisor)."""
    try:
        import ctypes
        ctypes.CDLL(None, use_errno=True).prctl(1, signal.SIGTERM)       # PR_SET_PDEATHSIG
    except (OSError, AttributeError):
        pass


def run_child(argv: list[str], env: dict, cwd: str, deadline_s: float, attempt_path: str, poll_s: float = 0.5,
              popen=subprocess.Popen) -> Second:
    """Run the rerun's heavy client until it ends, deadline_s passes (timeout) or STOP names a reason (killed).
    Its console output goes nowhere. It dies with this process: its stdin is a pipe that only this process holds
    (watch_supervisor), and on Linux it gets SIGTERM when this process dies. The attempt file says when it got a
    host and how it ended. A client that died by a signal before its end has its remote job cancelled."""
    started = time.monotonic()
    child = popen(argv, env=env, cwd=cwd, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                  start_new_session=True, preexec_fn=_die_with_parent if sys.platform.startswith("linux") else None)
    host_at = why = None
    try:
        while child.poll() is None:
            why = STOP["why"] or ("timeout" if time.monotonic() - started >= deadline_s else None)
            if why:
                break
            time.sleep(poll_s)
            if host_at is None and io_state.read_object(attempt_path).get("host"):
                host_at = time.monotonic()
    finally:
        if child.poll() is None:
            _stop(child)
            try:
                os.killpg(child.pid, signal.SIGKILL)       # what the client left in its own session
            except OSError:
                pass
    why = why or STOP["why"]             # a stop of the unit: the client can end first, before the loop sees STOP
    record = io_state.read_object(attempt_path)
    if host_at is None and record.get("host"):
        host_at = time.monotonic()
    ended = record.get("terminal") is True and isinstance(record.get("exit"), int)
    if not ended and why is None and (child.returncode < 0 or child.returncode - 128 in STOP_SIGNALS):
        why = "killed"
    if not ended and record.get("host") and record.get("job") and (child.returncode or 0) < 0:
        cancel_remote(record["host"], record["job"])
    return Second(job=record.get("job"), host=record.get("host"), exit=record["exit"] if ended else None,
                  seconds=record.get("command_s"), wait_s=round(host_at - started, 1) if host_at else None, stop=why)


def cancel_remote(host: str, job: str) -> None:
    """The client died without its own cancel (SIGKILL): ask the host's runner to cancel the job now, as heavy's
    retry does (Backend.cancel_and_confirm). The runner's client lease (lease_s) still ends it if this fails."""
    try:
        import heavy
        heavy.backend_for(host, heavy.load_cfg()).cancel_and_confirm(job)
    except Exception:
        pass


def finish(spec: dict, second: Second | None) -> tuple[Outcome | Skip, list[dict]]:
    """Decide the rerun and write its line once (write_once). second None: the caller's folder was gone before the
    client started. A detached rerun syncs the caller's folder after the caller ended: when that folder is gone
    (an agent's job checkout is removed at its exit), a rerun that did not pass is tree-gone; when its work tree
    is not the first run's, it decides nothing (tree-changed). An attached pass needs a successful job record
    even for a gate archive without a tree ID."""
    if second is not None and second.job:
        rows = [row for row in read_tail(spec["results"]) if row.get("job") == second.job]
        second = Second(second.job, second.host, second.exit, rows, second.seconds, second.wait_s, second.stop)
    the_plan = _plan(spec)
    outcome = decide(the_plan, second) if second is not None else Skip("tree-gone")
    green, killed = isinstance(outcome, Outcome) and outcome.verdict == "green", getattr(outcome, "reason", "") == "killed"
    tree = spec["facts"].get("tree")
    require_job = green and spec["attached"]
    job = None
    if not green and not killed and not os.path.isdir(spec["cwd"]):
        outcome = Skip("tree-gone")
    elif isinstance(outcome, Outcome) and (tree or require_job):
        job = next((row for row in reversed(read_tail(spec["jobs"])) if row.get("job") == second.job), None)
        recorded_tree = job.get("tree", {}) if job else {}
        if not isinstance(recorded_tree, dict):
            outcome = Skip("error")
        elif require_job and (not job or job.get("host") != second.host or job.get("retrying")
                              or job.get("attempt_class") != "success" or job.get("command_ended") is not True
                              or any(type(job.get(k)) is not int or job[k] != 0 for k in ("exit", "command_exit"))):
            outcome = Skip("error")
        elif job and recorded_tree.get("id") != tree:
            outcome = Skip("tree-changed")
    lines = log_lines(_first(spec), spec["facts"], the_plan, outcome, second, spec["mode"], now_iso())
    if not write_once(spec, lines):
        return outcome, []
    if isinstance(outcome, Outcome) and outcome.verdict == "green" and tree and job:
        import failure_records
        failure_records.confirmed_rerun(os.path.dirname(spec["log"]), spec["first"]["job"])
    return outcome, lines


def watch_supervisor(environ) -> None:
    """heavy's hook (main) in a rerun's own heavy client. When the supervisor died (even by SIGKILL), this client
    writes the pending killed lines once and stops: EOF on stdin makes it SIGTERM itself (on Linux the kernel
    already sent SIGTERM), which cancels its remote job (the caller-signal path of the backends), and at exit it
    claims the lines if its parent is gone."""
    try:
        pending = json.loads(environ.get("HEAVY_RERUN") or "{}").get("pending")
    except (ValueError, AttributeError):
        return
    if not pending:
        return
    parent = os.getppid()

    def at_exit():
        if os.getppid() != parent:
            signal.signal(signal.SIGTERM, signal.SIG_IGN)       # the watcher's own SIGTERM: this process ends anyway
            claim_pending(pending)
    atexit.register(at_exit)

    def watch():
        try:
            while os.read(0, 1):
                pass
        except OSError:
            pass
        claim_pending(pending)
        os.kill(os.getpid(), signal.SIGTERM)
    threading.Thread(target=watch, daemon=True).start()


_CLAIM = threading.Lock()     # the watcher thread and the exit hook of one client claim under it


def claim_pending(pending: str) -> bool:
    """Write the pending killed lines if no one did: the rename makes this the only writer."""
    with _CLAIM:
        try:
            os.rename(pending, pending + ".claimed")
        except OSError:
            return False
        value = io_state.read_object(pending + ".claimed")
        append_log(value.get("log") or "", value.get("lines") or [])
        return True


def run(spec: dict, started: Callable[[], None] = lambda: None) -> tuple[Outcome | Skip, list[dict]]:
    """The supervisor's work: call started(), run the rerun in the caller's folder and write its line. The caller
    made the folder and its pending killed lines (prepare), so some process writes them if this one dies."""
    started()
    if not os.path.isdir(spec["cwd"]):
        return finish(spec, None)
    env = child_env(dict(os.environ), _first(spec), _plan(spec), spec["mode"], spec["folder"], time.time())
    return finish(spec, run_child(spec["argv"], env, spec["cwd"], spec["plan"]["deadline_s"], env["HEAVY_ATTEMPT_FILE"]))


def result_line(spec: dict, outcome: Outcome | Skip, lines: list[dict]) -> str:
    """What an attached (on) supervisor prints for its caller at the end."""
    first, rerun_host = _first(spec), next((line["rerun"]["host"] for line in lines if line["rerun"]), None)
    verdict = outcome.verdict if isinstance(outcome, Outcome) else None
    return json.dumps({"verdict": verdict, "summary": summary(first, outcome, spec["mode"]),
                       "record": {"mode": spec["mode"], "units": [line["unit"] for line in lines],
                                  "hosts": [first.host, rerun_host], "outcome": verdict or outcome.reason}}) + "\n"


def supervisor_main() -> int:
    """python3 rerun.py supervise: the spec comes on stdin (one JSON line). SIGTERM, SIGINT, SIGHUP and, when
    attached, EOF on stdin stop the rerun (killed). It holds the rerun's slot (spec slot_fd) until its end. Prints
    "started"; then a detached supervisor drops its streams, and an attached one prints result_line at the end."""
    spec = json.loads(sys.stdin.buffer.readline())
    stop_on_signals()
    if spec["attached"]:
        threading.Thread(target=lambda: (sys.stdin.buffer.read(), STOP.update(why="killed")), daemon=True).start()

    def started():
        sys.stdout.write("started\n")
        sys.stdout.flush()
        if not spec["attached"]:
            _detach_streams()
    try:
        outcome, lines = run(spec, started)
    except Exception as error:           # every ending writes one line: an unexpected fault is error
        outcome = Skip("error" if os.path.isdir(spec["cwd"]) else "tree-gone")
        lines = skipped(spec, outcome.reason, "%s: %s" % (type(error).__name__, error))
        lines = lines if write_once(spec, lines) else []
    finally:
        release(spec)
    if spec["attached"]:
        sys.stdout.write(result_line(spec, outcome, lines))
        sys.stdout.flush()
    return 0


def stop_on_signals():
    for signum in STOP_SIGNALS:
        signal.signal(signum, lambda signum, frame: STOP.update(why="killed"))


def _detach_streams():
    null = os.open(os.devnull, os.O_RDWR)
    for fd in (0, 1, 2):
        os.dup2(null, fd)
    os.close(null)


if __name__ == "__main__":
    if sys.argv[1:] != ["supervise"]:
        sys.exit("usage: rerun.py supervise  (the spec on stdin; heavy starts it)")
    sys.exit(supervisor_main())
