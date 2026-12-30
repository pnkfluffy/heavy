"""Local failure journal. Never used for routing, retries, proof or test verdicts.

heavy log --failures [JOB|--all] emits JSON lines. Keep the last 90 days on access.
Console text is untrusted. Only reproduce fixed diagnostic words in the tail.
The optional test file must exist under this checkout. Never store a test title,
command, error message, environment, absolute path or an arbitrary wrapper unit.
"""
from contextlib import closing, contextmanager, suppress
import json
import os
import re
from pathlib import Path
import sqlite3
import sys
import time

_KEEP = 90 * 86400
_DB = "failures.sqlite3"
_JOB = re.compile(r"[0-9]{14}-(?:[0-9a-f]{4}|[0-9a-f]{6})")
_TREE = re.compile(r"(?:[a-f0-9]{40}|[a-f0-9]{64})(?:\+[a-f0-9]{16})?")
_PROJECT = re.compile(r"(?:[\w.-]{1,64}/)?[\w.-]{1,80}", re.ASCII)
_DIAGNOSTIC = re.compile(
    r"\b(?:AssertionError|TypeError|SyntaxError|ValueError|ImportError|ModuleNotFoundError|"
    r"FileNotFoundError|RuntimeError|TimeoutError|ReferenceError|RangeError|ERROR|FAILED|FAIL|"
    r"ECONNREFUSED|EADDRINUSE|ENOSPC|ENOENT|ENOMEM|EACCES|EPIPE|ECONNRESET|ETIMEDOUT|"
    r"SIGKILL|SIGTERM|SIGSEGV|SIGABRT|out of memory|timed out|command not found|"
    r"not ok|testTimeoutFailure|hookFailed|ERR_MODULE_NOT_FOUND|error TS[0-9]{4})\b")


def tail(text):
    """One allowlisted event per matching line. Drop all other text, including values."""
    return [hit[0] for line in text[-32768:].splitlines() if (hit := _DIAGNOSTIC.search(line))][-8:]


def _test_file(root, name):
    path = name.removeprefix("core:").removeprefix("unit:").removeprefix("./")
    if not root or len(path) > 200 or not re.fullmatch(r"[\w-][\w./-]*\.(?:py|[cm]?[jt]sx?)", path, re.ASCII):
        return None
    if any(part.startswith(".") or not part for part in path.split("/")):
        return None
    base = os.path.realpath(root)
    candidate = os.path.join(base, path)
    if os.path.realpath(candidate) == candidate and os.path.isfile(candidate):
        return path
    return None


def _reason(rec, tests, phase):
    kind = rec.get("attempt_class", "")
    warning = rec.get("warning") or ""
    if rec.get("oom_kill"):
        return "machine", "out of memory"
    if kind == "cancelled" or rec.get("stopped"):
        return "cancelled", "caller stopped"
    if warning.startswith("strict pin refused by rule:") or kind.endswith("-guard"):
        return "refused", "admission"
    if rec.get("remote_ref_reason") or rec.get("copy_refusal_reason") or rec.get("git_base_refusal"):
        return "refused", "input"
    if warning.startswith(("copy-in", "sync failed")):
        return "machine", "copy-in"
    if warning == "e2e services failed":
        return "machine", "services"
    if kind == "infra":
        return "machine", "transport" if rec.get("host_fault") else phase or "placement"
    if (rec.get("copy_back") or {}).get("ok") is False and rec.get("command_exit") == 0:
        return "machine", "copy-back"
    if tests:
        return "change", "test"
    if rec.get("execution_timeout") or rec.get("hung"):
        return None, "timeout"
    if str(rec.get("proof_reason")).endswith("install_failed"):
        return None, "install"
    return None, phase or "command"


def _row(rec, results, evidence):
    phase, first, events = evidence
    tests = [r["file"] for r in results if r["outcome"] in ("fail", "timeout")]
    tests = tests or rec.get("test_failed_files") or rec.get("test_timeout_files") or []
    # results() sorts by file. Only assert an order when the stream or a single failure gives it.
    name = first if first in tests else tests[0] if len(tests) == 1 else ""
    project = rec.get("project") or ""
    tree = rec.get("tree") or {}
    tree = (tree.get("id") if isinstance(tree, dict) else tree) or ""
    path = _test_file(rec.get("worktree"), name or first or "")
    reason, step = _reason(rec, tests or path, phase)
    if step == "test" and not path:
        if re.fullmatch(r"fault:[0-9]{1,6}", name):
            step = name
        elif name in ("build", "check", "smoke", "lint", "typecheck", "unit", "browser", "install", "integration"):
            step = name
    if reason is None and step == "command":
        if any(event.startswith("error TS") for event in events):
            reason, step = "change", "typecheck"
        elif "AssertionError" in events or "testTimeoutFailure" in events:
            reason, step = "change", "test"
    return dict(v=1, job=rec["job"], at=time.time(), project=project if _PROJECT.fullmatch(project) else None,
                tree=tree if _TREE.fullmatch(tree) else None, exit=rec.get("exit"), command_exit=rec.get("command_exit"),
                step=step, test=path, tail=events, **{"class": reason},
                basis="inferred" if reason == "change" else "unknown" if reason is None else "observed")


@contextmanager
def _journal(data):
    with closing(sqlite3.connect(os.path.join(data, _DB), timeout=1)) as db, db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE IF NOT EXISTS failures(job TEXT PRIMARY KEY, at REAL, body TEXT, client INTEGER)")
        db.execute("CREATE INDEX IF NOT EXISTS age ON failures(at)")
        db.execute("DELETE FROM failures WHERE at <= ?", (time.time() - _KEEP,))
        db.commit()  # A slow reader must not block new receipts.
        yield db


def record(data, rec, results=(), evidence=(None, None, ())):
    """One row per job. Final receipt replaces an early caller-signal receipt or a retry."""
    if rec.get("dry") or rec.get("exit") == 0 or not _JOB.fullmatch(str(rec.get("job") or "")):
        return
    try:
        row = _row(rec, results, evidence)
        with _journal(data) as db:
            db.execute("INSERT OR REPLACE INTO failures VALUES(?, ?, ?, ?)",
                       (row["job"], row["at"], json.dumps(row), rec.get("pid")))
    except (OSError, sqlite3.Error, ValueError, TypeError, AttributeError, KeyError):
        with suppress(OSError, ValueError):
            print("[heavy] could not store failure record", file=sys.stderr)


def _update(data, query, args, expected, **updates):
    if not os.path.exists(os.path.join(data, _DB)):
        return
    try:
        with _journal(data) as db:
            db.execute("BEGIN IMMEDIATE")
            found = db.execute(query, args).fetchone()
            if found:
                row = json.loads(found[0])
                if row["class"] in expected:
                    row.update(updates)
                    db.execute("UPDATE failures SET body = ? WHERE job = ?", (json.dumps(row), row["job"]))
    except (OSError, sqlite3.Error, ValueError, TypeError, KeyError):
        with suppress(OSError, ValueError):
            print("[heavy] could not update failure record", file=sys.stderr)


def confirmed_rerun(data, job):
    _update(data, "SELECT body FROM failures WHERE job = ?", (job,), ("change", None),
            **{"class": "flake", "basis": "rerun"})


def superseded(data: Path, client: int, submitted: float) -> None:
    """Only a cancelled attempt by this gate client during this submission can be stale."""
    _update(data, "SELECT body FROM failures WHERE client = ? AND at >= ? ORDER BY at DESC LIMIT 1",
            (client, submitted), ("cancelled",), **{"class": "superseded", "step": "superseded"})


def show(data, args):
    if len(args) > 1 or args and args[0] != "--all" and not _JOB.fullmatch(args[0]):
        print("usage: heavy log --failures [JOB|--all]", file=sys.stderr)
        return 2
    if not os.path.exists(os.path.join(data, _DB)):
        return 0
    try:
        with _journal(data) as db:
            if args and args[0] != "--all":
                rows = db.execute("SELECT body FROM failures WHERE job = ?", args)
            else:
                rows = db.execute("SELECT body FROM failures ORDER BY at DESC LIMIT ?", (-1 if args else 20,))
            for body, in rows:
                print(body)
    except sqlite3.Error:
        print("[heavy] could not read failure records", file=sys.stderr)
        return 1
    return 0
