"""Read the live release SHA and count the landings after it."""
from __future__ import annotations

import os
import re
import subprocess
import time
import urllib.request
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from os import PathLike
from pathlib import Path
from typing import BinaryIO, cast
from urllib.parse import quote, urlsplit

from model import Json, Obj, Row, json_object, loads, must, obj, read_json_file, record, stamp, text, ts

MAX_SOURCE_BYTES = 256 * 1024
SHA = re.compile(r"[a-f0-9]{40}", re.I)
SHA_PREFIX = re.compile(r"[a-f0-9]{7,40}", re.I)
READ_ERRORS = (IndexError, KeyError, OSError, RuntimeError, TypeError, ValueError, subprocess.SubprocessError)
Gh = Callable[[list[str]], object]
Parse = Callable[[object], "float | None"]
Revision = tuple[str, "float | None", str]


def json_field(value: object, field: str) -> object:
    for part in field.split("."):
        value = (cast(list[object], value)[int(part)] if isinstance(value, list) and part.isdecimal()
                 else cast(Obj, value)[part])
    return value


def source_value(raw: object, field: str) -> tuple[str, object]:
    if isinstance(raw, bytes):
        decoded = raw.decode().strip()
        raw = decoded if SHA.fullmatch(decoded) else loads(decoded)
    sha = raw if isinstance(raw, str) else json_field(raw, field)
    if not isinstance(sha, str) or not SHA.fullmatch(sha):
        raise ValueError("release source did not provide a full commit SHA")
    return sha.lower(), raw


def invocation(unit: str) -> tuple[str, int]:
    result = subprocess.run(["systemctl", "--user", "show", "-p", "ActiveState",
                             "-p", "ExecMainStartTimestampMonotonic", "-p", "InvocationID", "--", unit],
                            check=True, capture_output=True, text=True, timeout=5)
    properties = dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)
    started = int(properties.get("ExecMainStartTimestampMonotonic", 0))
    identifier = properties.get("InvocationID")
    if properties.get("ActiveState") != "active" or not identifier or started <= 0:
        raise ValueError("release service has no active invocation")
    return identifier, started


def log_time(line: str) -> float | None:
    try:
        prefix = line.split(maxsplit=1)[0]
        return ts(prefix) if "T" in prefix else None
    except (IndexError, OSError, OverflowError, ValueError):
        return None


def log_commit(path: str | PathLike[str], expression: str | re.Pattern[str], since: float | None = None) -> str:
    """Read the last matching commit in the current log, then its numeric rotations."""
    pattern = re.compile(expression)
    path = Path(path)
    prefix = path.name + "."
    rotations = [(int(suffix), item) for item in path.parent.iterdir()
                 if item.name.startswith(prefix) and (suffix := item.name[len(prefix):]).isdecimal()
                 and item.is_file()]
    for item in (path, *(item for _, item in sorted(rotations))):
        if not item.is_file():
            continue
        with item.open(encoding="utf-8", errors="replace") as stream:
            matches = (match[1] for line in stream if (match := pattern.search(line)) and (
                since is None or ((at := log_time(line)) is not None and not (at < since))))
            commit = next(iter(deque(matches, maxlen=1)), None)
        if commit:
            if not SHA_PREFIX.fullmatch(commit):
                raise ValueError("release log did not provide a commit SHA")
            return commit.lower()
    raise ValueError("release commit not found in log")


def github_commit(gh: Gh, repo: str | None, ref: str) -> object:
    return gh(["api", f"repos/{repo}/commits/{quote(ref, safe='')}"])


def live_commit(spec: Obj, repo: str | None, gh: Gh, caller_pointer: str | PathLike[str] | None, parse: Parse) -> Revision:
    kind = spec["kind"]
    if kind == "git_ref":
        commit = github_commit(gh, repo, cast(str, spec["ref"]))
        sha, _ = source_value(commit, "sha")
        return sha, parse(record(obj(commit), "commit", "committer").get("date")), "GitHub ref"
    if kind == "router_callers":
        pointer = Path(cast("str | PathLike[str]", spec.get("path") or caller_pointer))
        if not pointer.is_symlink():
            raise ValueError("router current pointer is not a symlink")
        sha, _ = source_value(pointer.resolve(strict=True).name, "sha")
        return sha, None, "router current pointer"
    if kind == "file":
        if pattern := cast("str | re.Pattern[str] | None", spec.get("sha_pattern")):
            return _log_revision(spec, pattern, repo, gh)
        path = Path(cast(str, spec["path"]))
        if not path.is_file():
            raise ValueError("release source is not a regular file")
        with path.open("rb") as stream:
            raw, label = stream.read(MAX_SOURCE_BYTES + 1), "release file"
    elif kind == "url":
        raw, label = _release_endpoint(cast(str, spec["url"]), gh)
    else:
        raise ValueError("unknown release source")
    if isinstance(raw, bytes) and len(raw) > MAX_SOURCE_BYTES:
        raise ValueError("release source response too large")
    field = cast(str, spec.get("sha_field", "sha"))
    sha, value = source_value(raw, field)
    if isinstance(value, list) and (index := field.partition(".")[0]).isdecimal():
        value = cast(list[object], value)[int(index)]
    row = obj(cast(object, value))
    return sha, parse(row.get("verified") or row.get("created_at")), label


def _log_revision(spec: Obj, pattern: str | re.Pattern[str], repo: str | None, gh: Gh) -> Revision:
    unit = cast("str | None", spec.get("active_unit"))
    active = invocation(unit) if unit else None
    since = None
    if active:
        elapsed = time.monotonic() - active[1] / 1_000_000
        if elapsed < 0:
            raise ValueError("release service start is outside this boot")
        since = time.time() - elapsed
    commit = log_commit(cast(str, spec["path"]), pattern, since)
    if not SHA.fullmatch(commit):
        commit, _ = source_value(github_commit(gh, repo, commit), "sha")
    if active and invocation(cast(str, unit)) != active:
        raise ValueError("release service changed invocation during the read")
    return commit, since, "release log"


def _release_endpoint(address: str, gh: Gh) -> tuple[object, str]:
    url = urlsplit(address)
    if url.scheme == "https" and url.netloc == "api.github.com":
        endpoint = url.path.lstrip("/") + ("?" + url.query if url.query else "")
        return gh(["api", endpoint]), "GitHub release endpoint"
    if url.scheme not in ("http", "https"):
        raise ValueError("release URL must use HTTP or HTTPS")
    with cast(BinaryIO, urllib.request.urlopen(address, timeout=10)) as response:
        return response.read(MAX_SOURCE_BYTES + 1), "release endpoint"


def branch_commits(gh: Gh, repo: str, branch: str, targets: set[str]) -> tuple[list[Row], str | None]:
    """Read enough GitHub pages to find the required commits on the landing branch."""
    commits: list[Row] = []
    head: str | None = None
    for page in range(1, 101):
        ref = quote(head or branch, safe="")
        rows = cast(list[Row], gh(["api", f"repos/{repo}/commits?sha={ref}&per_page=100&page={page}"]))
        if not rows:
            break
        head = cast(str, rows[0]["sha"]) if head is None else head
        commits += rows
        targets = targets.difference(cast(str, commit["sha"]) for commit in rows)
        if not targets or len(rows) < 100:
            break
    return commits, head


def branch_release(release_sha: str, at: float | None, commits: Sequence[Obj], head: str | None,
                   parse: Parse, merges_only: bool = False, source: str = "landing branch",
                   include_pending: bool = False) -> Row:
    """Walk the first-parent path from the landing head to the shipped commit."""
    by_sha = {sha: commit for commit in commits if (sha := cast("str | None", commit.get("sha")))}
    pending: list[Json] = []
    oldest: Obj = {}
    current, n = head, 0
    while current != release_sha:
        commit = by_sha.pop(cast(str, current), {})
        if not (parents := cast("Sequence[object] | None", commit.get("parents"))):
            return {"err": "release head not on branch first-parent history"}
        if include_pending:
            pending.append(current)
        if not merges_only or len(parents) > 1:
            oldest, n = commit, n + 1
        parent = parents[0]
        current = cast("str | None", cast(Obj, parent).get("sha") if isinstance(parent, dict) else parent)
    since = record(oldest, "commit", "committer").get("date")
    return {"sha": release_sha[:8], "at": at, "n": n, "unit": "commits",
            "since": parse(since), "src": source, **({"pending": pending, "verified": release_sha} if include_pending else {})}


def verified_lag(gh: Gh, repo: str, branch: str, ref: str, parse: Parse) -> Row | None:
    """Return first-parent lag, or None if GitHub says the verified ref is absent."""
    try:
        sha, at, label = live_commit({"kind": "git_ref", "ref": ref}, repo, gh, None, parse)
    except RuntimeError as error:
        if "No commit found" not in str(error):
            raise
        return None
    commits, head = branch_commits(gh, repo, branch, {sha})
    row = branch_release(sha, at, commits, head, parse, source=label, include_pending=True)
    return {"err": "verified is not on the %s first-parent line" % branch} if "err" in row else row


def verified_fetch(previous: Mapping[str, Row], projects: Mapping[str, Obj], gh: Gh, parse: Parse,
                   now: float, every: float) -> dict[str, Row]:
    """Cache lag for each configured verified ref, including failures and missing refs."""
    rows: dict[str, Row] = {}
    for line, project in projects.items():
        ref = cast("str | None", project.get("verified"))
        if not ref:
            continue
        old = previous.get(line)
        if old and old["ref"] == ref and now - must(old["read_at"]) < every:
            rows[line] = old
            continue
        try:
            row = verified_lag(gh, cast(str, project["github"]), cast(str, project["branch"]), ref, parse) or {}
        except READ_ERRORS as error:
            row = {"err": "verified ref unreadable: %s" % str(error)[:120]}
        rows[line] = dict(row, ref=ref, read_at=now)
    return rows


def web_root(state: Obj | None, receipts_dir: str | PathLike[str] | None = None) -> str | None:
    """The latest approved release built from MAIN, independent of later hotfixes."""
    if not receipts_dir:
        return cast("str | None", (state or {}).get("sha"))
    try:
        names = os.listdir(receipts_dir)
    except OSError:
        return None
    best = None
    for name in (name for name in names if name.endswith(".json")):
        try:
            receipt = obj(read_json_file(os.path.join(receipts_dir, name), encoding="utf-8"))
            if receipt.get("verdict") not in ("owner-approved", "owner-reviewed"):
                continue
            if not (target := cast("str | None", receipt.get("target"))) or target != receipt.get("main"):
                continue
            when = stamp(cast(str, receipt["time"]).replace("Z", "+00:00"))
        except (KeyError, OSError, TypeError, ValueError):
            continue
        if best is None or when > best[0]:
            best = when, target
    return best[1] if best else None


class LandingCount:
    """Counts distinct feature landings after MAIN's latest approved release."""

    def __init__(self, path: str | PathLike[str] | None, receipts_dir: str | PathLike[str] | None = None) -> None:
        self.path: str | PathLike[str] | None = path
        self.receipts_dir: str | PathLike[str] | None = receipts_dir
        self.root: str | None = None
        self.off: int | None = None
        self.n: int = 0
        self.size: int = 0
        self.since: float | None = None
        self._seen: set[str] = set()

    def read(self, state: Obj, parse: Parse) -> Row:
        root = web_root(state, self.receipts_dir)
        if not root:
            return {"err": "no approved main release receipt" if self.receipts_dir else "release-state.json: no release"}
        path = cast("str | PathLike[str]", self.path)
        size = os.path.getsize(path)
        reset = root != self.root or self.off is None or size < self.size
        if reset:
            self.root, self.off, self.n, self.since, self.size = root, None, 0, None, 0
            self._seen.clear()
        with open(path, "rb") as stream:
            if reset:
                marker = root.encode()
                self.off = max((stream.tell() for line in iter(stream.readline, b"") if marker in line[:4096]
                                and (row := json_object(line)) and row.get("sha") == root),
                               default=None)
            if self.off is None:
                return {"err": "release root %s not in landings.jsonl" % root[:8]}
            stream.seek(self.off)
            for line in stream:
                if not line.endswith(b"\n"):
                    break
                self.off += len(line)
                if (not (x := json_object(line)) or "hotfix" in str(x.get("lane") or "")
                        or not (sha := cast("str | None", x.get("sha"))) or sha in self._seen):
                    continue
                self._seen.add(sha)
                self.n += 1
                t = parse(x.get("time"))
                if t and (self.since is None or t < self.since):
                    self.since = t
        self.size = size
        return {"sha": text(state.get("sha"))[:8], "at": parse(state.get("verified")), "n": self.n, "unit": "landings",
                "since": self.since, "root": root[:8],
                "src": "land/release-receipts" if self.receipts_dir else "land/release-state.json"}
