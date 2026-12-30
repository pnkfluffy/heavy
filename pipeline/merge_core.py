"""The typed core of the PR gate (gh-tools/pr_gate.py) and the merge batch: one Heavy runner, suite outcome, verdict,
status call, and atomic JSON files. Their outcome unions use assert_never (router/typed.py)."""
from __future__ import annotations

import json
import math
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Generator, Iterable, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Literal, Union

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "router"))
from io_state import write_atomic
from typed import assert_never

STATUS_LIMIT = 140
INFRA_EXITS = (75, 98)
GATE_VERDICTS = ("fail", "timeout", "error", "no_host", "pass")
CommitState = Literal["success", "failure", "pending", "error"]


@dataclass(frozen=True)
class Placed:
    kind: Literal["placed"]
    host: str
    since: float | None


@dataclass(frozen=True)
class Waiting:
    kind: Literal["waiting"]
    queued: bool


Placement = Union[Placed, Waiting]


@dataclass(frozen=True)
class HeavyExit:
    returncode: int | None
    host: str | None = None
    run_s: float | None = None


@dataclass(frozen=True)
class Limits:
    timeout: float
    poll: float
    grace: float
    queue: float = math.inf


def run_heavy(process: subprocess.Popen[bytes], placement: Callable[[int], Placement], limits: Limits,
              stop: threading.Event | None = None) -> HeavyExit:
    """Wait for a heavy client; its clock starts when Heavy places the job, so a wait for a host spends limits.queue.
    SIGTERM at a limit or `stop`: heavy closes its CIQ lease and cancels a remote job (router/heavy.py main)."""
    queued, started, host, since = time.monotonic(), None, None, None
    while process.poll() is None:
        seen = placement(process.pid)
        if seen.kind == "placed":
            host = seen.host
            if started is None or seen.since != since:
                since = seen.since
                started = time.monotonic() - (0.0 if since is None else max(0.0, time.time() - since))
        elif seen.kind == "waiting":
            if seen.queued and started is not None:
                queued, started, host, since = time.monotonic(), None, None, None
        else:
            assert_never(seen)
        remaining = (queued + limits.queue if started is None else started + limits.timeout) - time.monotonic()
        if (remaining <= 0 or (stop is not None and stop.is_set())) and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=limits.grace)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            return HeavyExit(None, host, limits.timeout if host else None)
        try:
            process.wait(timeout=max(0.0, min(remaining, limits.poll)))
        except subprocess.TimeoutExpired:
            continue
    return HeavyExit(process.returncode, host, None if started is None else time.monotonic() - started)


def git(repo: str | Path, *args: str) -> str:
    """The stripped output of a git command in repo; a failure raises CalledProcessError."""
    return subprocess.check_output(["git", "-C", str(repo), *args], text=True, timeout=120).strip()


def read_json(path: Path) -> object:
    """The JSON value in path; None when there is no such file."""
    return json.loads(path.read_text()) if path.is_file() else None


def write_json(path: Path, value: object, indent: int | None = None) -> None:
    """Replace path with the JSON of value at once: a reader sees the old file or the new one, never a part."""
    path.parent.mkdir(parents=True, exist_ok=True)
    data = json.dumps(value, indent=indent, sort_keys=True) + "\n"
    write_atomic(str(path), data.encode(), mode=0o600, durable=True, sync_parent=False)


@contextmanager
def extracted(git: Sequence[str], trees: Iterable[tuple[str, str]], parent: Path, prefix: str) -> Generator[Path, None, None]:
    """A new folder under parent with each (folder, tree-ish) of `trees` as plain files in it, removed on exit; `git`
    is the command that reads the repository."""
    parent.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix=prefix, dir=parent))
    try:
        for folder, tree in trees:
            target = root / folder
            target.mkdir(parents=True, exist_ok=True)
            with subprocess.Popen([*git, "archive", tree], stdout=subprocess.PIPE) as archive:
                subprocess.run(["tar", "-x", "-C", str(target)], stdin=archive.stdout, check=True, timeout=300)
            if archive.returncode != 0:
                raise subprocess.CalledProcessError(archive.returncode, "git archive " + tree)
        yield root
    finally:
        shutil.rmtree(root, ignore_errors=True)


@dataclass(frozen=True)
class SuitePassed:
    kind: Literal["passed"]


@dataclass(frozen=True)
class SuiteFailed:
    kind: Literal["failed"]
    code: int


@dataclass(frozen=True)
class SuiteInfra:
    kind: Literal["infra"]
    why: Literal["timeout", "no_host", "heavy_exit"]
    reason: str


SuiteOutcome = Union[SuitePassed, SuiteFailed, SuiteInfra]


def exit_outcome(run: HeavyExit, deadline: float) -> SuiteOutcome:
    """A gate suite read from the heavy client's exit: 75 and 98 are Heavy refusals and infrastructure failures."""
    if run.returncode is None:
        if run.host:
            return SuiteInfra("infra", "timeout", f"timeout after {deadline} s on {run.host}")
        return SuiteInfra("infra", "no_host", "no host")
    if run.returncode in INFRA_EXITS:
        return SuiteInfra("infra", "heavy_exit", f"heavy infrastructure exit {run.returncode}")
    return SuitePassed("passed") if run.returncode == 0 else SuiteFailed("failed", run.returncode)


def attempt_outcome(code: int | None, infra: str | None) -> SuiteOutcome:
    """A batch suite read from Heavy's attempt record: `infra` names why it has no terminal command result."""
    if infra or code is None:
        return SuiteInfra("infra", "timeout" if code is None else "heavy_exit", infra or "no terminal Heavy result")
    return SuitePassed("passed") if code == 0 else SuiteFailed("failed", code)


def gate_verdict(outcome: SuiteOutcome) -> str:
    """The suite verdict that the gate stores in results.json (GATE_VERDICTS)."""
    if outcome.kind == "passed":
        return "pass"
    if outcome.kind == "failed":
        return "fail"
    if outcome.kind == "infra":
        return "error" if outcome.why == "heavy_exit" else outcome.why
    assert_never(outcome)


Verdict = Literal["green", "red", "no_host", "infra"]


def fold(verdicts: Iterable[object]) -> Verdict:
    """The verdict of a gate's suites: the worst stored verdict; none, or one the gate does not know, is infra."""
    worst = min(map(str, verdicts), default="", key=lambda name: GATE_VERDICTS.index(name) if name in GATE_VERDICTS else -1)
    outcomes: dict[str, Verdict] = {"pass": "green", "fail": "red", "no_host": "no_host"}
    return outcomes.get(worst, "infra")


def batch_verdict(name: str) -> Literal["green", "flaky", "red"]:
    """A settled batch record's verdict: green or flaky, else red (red, or inherited from an earlier batch)."""
    if name == "flaky":
        return "flaky"
    return "green" if name == "green" else "red"


def commit_state(verdict: Verdict | Literal["flaky"]) -> CommitState:
    """The GitHub commit state of a verdict; a gate with no host is pending, so a later gate tries again."""
    if verdict in ("green", "flaky"):
        return "success"
    if verdict == "red":
        return "failure"
    if verdict == "no_host":
        return "pending"
    if verdict == "infra":
        return "error"
    assert_never(verdict)


def status_call(slug: str, sha: str, context: str, state: CommitState, description: str) -> tuple[str, ...]:
    """The `gh api` arguments that post one commit status."""
    return ("-X", "POST", f"repos/{slug}/statuses/{sha}", "-f", "state=" + state, "-f", "context=" + context,
            "-f", "description=" + description[:STATUS_LIMIT])
