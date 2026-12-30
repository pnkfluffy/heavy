"""Label Heavy jobs from queue-state or legacy Linux caller metadata."""
from __future__ import annotations

import math
import os
from pathlib import Path
import re
import subprocess
import time
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping
from os import PathLike
from typing import Union, cast

import factory_config as config
import site_names
from ciq_journal import Journal
from model import Json, Obj, Row, must, obj, raw, read_json_file, record, text

T = cast("Callable[[str], str]", site_names.T)
GateTarget = Union[int, str, None]
GateTargets = dict[tuple[str, str], set[GateTarget]]
BATCH_HISTORY = 24 * 3600
GATE_TASK = re.compile(r"(?:cr-pr-gate-|pr-gate:([\w.-]+/[\w.-]+):)([\w.-]+)", re.ASCII)
GATE_TASK_PR = re.compile(r"(.+)-pr-([1-9][0-9]{0,9})", re.ASCII)
GATE_KEY = re.compile(r"([\w-]+):(?:public-tests\+)?([0-9a-f]{40})(?:\+[0-9a-f]{40})*")
GATE_TARGET = re.compile(r"PR ([1-9][0-9]{0,9}):|(\S+?): ")
AGENT_GATE_SHARD = re.compile(r"(?:^|/|\s)verify-local\.py --shard [1-4]/4(?:\s|$)")


def gate_task(task: object, published: bool = False) -> tuple[str | None, str, int | None] | None:
    """Parse gate tasks. Only qualified names can supply a PR absent from queue-state."""
    match = GATE_TASK.fullmatch(str(task or ""))
    if not match:
        return None
    slug, suite = match[1], match[2]
    named = slug and not published and GATE_TASK_PR.fullmatch(suite)
    return (slug, named[1], int(named[2])) if named else (slug, suite, None)


def gate_targets(path: str | PathLike[str]) -> GateTargets:
    posted = record(obj(read_json_file(path)), "posted")
    targets: defaultdict[tuple[str, str], set[GateTarget]] = defaultdict(set)
    for row in map(obj, posted.values()):
        if row.get("state") not in ("pending", "rechecking"):
            continue
        # a PR target says "..."; a branch-head target says "main: ..." (its branch)
        said = str(row.get("detail") or row.get("description"))
        label = GATE_TARGET.match(said)
        target = (int(label[1]) if label[1] else label[2]) if label else None
        keys, _, selection = str(row.get("key") or "").partition(" selection:")
        tokens = keys.split()
        selected = selection.split(",")
        for index, match in enumerate(map(GATE_KEY.fullmatch, tokens)):
            if match is None:
                continue
            suite, tree = match.groups()
            if index == 0 and any(re.fullmatch(r"tests:[0-9a-f]{16}", token) for token in tokens[1:]):
                targets["tests", tree[:12]].add(target)
            names = [suite, "dashboard", "router-mac"] if suite == "router" else [suite]
            for name in names:
                if not selection or name in selected:
                    targets[name, tree[:12]].add(target)
    return dict(targets)


def repo_map(projects: Mapping[str, Obj]) -> dict[str, str]:
    return {repo.replace("/", "__"): name for name, project in projects.items()
            if (repo := cast("str | None", project.get("github")))}


def repo_of(root: str | Path, repos: dict[str, str] | None = None) -> str | None:
    root = Path(root)
    try:
        marker = root / ".heavy-seed.json"
        if marker.is_file():
            root = Path(cast(str, obj(read_json_file(marker))["worktree"]))
        url = subprocess.run(["git", "-C", str(root), "remote", "get-url", "origin"],
                             capture_output=True, text=True, timeout=2).stdout.strip()
        candidates = repos if repos is not None else repo_map(config.PROJECTS)
        return next((repo for repo in candidates if url.removesuffix(".git").endswith(repo.replace("__", "/"))), None)
    except (OSError, ValueError, KeyError, subprocess.SubprocessError):
        return None


QUEUE_NUMBERS = ("cpu", "waited", "late", "ran", "paused_s", "active_wait_s")
QUEUE_TEXTS = ("job", "lane", "task", "project", "repo", "cmd", "why", "class", "host")


def queue_row_ok(row: object) -> bool:
    """Validate CIQ field types and require paused and paused_s to appear together."""
    values = obj(row)
    numbers = (values.get(key) for key in QUEUE_NUMBERS)
    return (isinstance(row, dict) and all(v is None or type(v) in (int, float) and math.isfinite(cast(float, v)) for v in numbers)
            and all(isinstance(values.get(key), (str, type(None))) for key in QUEUE_TEXTS)
            and ("paused" in values) == ("paused_s" in values))


class Reader:
    def __init__(self, state: str | PathLike[str], worker_task: Callable[[int], Json] | None = None,
                 proc: str | PathLike[str] = "/proc", batch_events: str | PathLike[str] | None = None, *,
                 gate_root: Path | None = None, gate_default_repo: str | None = None) -> None:
        self.state: Path = Path(state)
        self.proc: Path = Path(proc)
        no_task: Callable[[int], None] = lambda _worker: None
        self.worker_task: Callable[[int], Json] = worker_task or no_task
        self.cache: dict[str, Row] = {}
        self.repos: dict[str, str] = repo_map(config.PROJECTS)
        accept: Callable[[Row], bool] = lambda row: isinstance(row.get("merge_batch"), dict)
        self.batch_events: Journal | None = Journal(batch_events, accept=accept) if batch_events else None
        self.batch_ids: dict[str, tuple[float, Json]] = {}
        self.gate_root: Path | None = gate_root
        self.gate_default_repo: str | None = gate_default_repo
        self.gate_cache: dict[Path, tuple[tuple[int, int, int], GateTargets]] = {}
        self.gate_revisions: dict[tuple[str, int, str], str] = {}

    def identity(self, row: Obj) -> Row:
        pid, key = row.get("pid"), cast("str | None", row.get("job"))
        if not isinstance(pid, int) or pid <= 0 or not key:
            return {}
        published = cast(Row, obj(read_json_file(self.state / f"{pid}.json")))
        published_job = published.get("job")
        if published_job and published_job != key:
            return {}
        if published_job == key and published.get("pid") == pid:
            return {k: published[k] or None for k in ("repo", "project", "task", "caller_job", "worker", "pr")
                    if k in published and (published[k] or k == "pr")}
        if (found := self.cache.get(key)) is not None:
            return found
        found = self._legacy_identity(pid, row)
        if found:
            self.cache[key] = found
        return found

    def _legacy_identity(self, pid: int, row: Obj) -> Row:
        try:
            process = self.proc / str(pid)
            with (process / "cmdline").open("rb") as stream:
                args = stream.read(65536).decode(errors="replace").split("\0")
            # Read only Heavy caller arguments. Never inspect a worker's argv or environment.
            if not any(Path(a).name in ("heavy", "heavy.py") for a in args[:3]):
                return {}
            root = (process / "cwd").resolve(strict=True)
            if not str(root).endswith(str(row.get("project") or "")):
                return {}  # legacy status carries the cwd suffix; exclude reused/remote PIDs
            repo = repo_of(root, self.repos)
            options = args[:args.index("--")] if "--" in args else args
            task = next((value for flag, value in zip(options, options[1:]) if flag == "--task"), None)
            owners = list(re.finditer(r"/task-(\d+)(?=/|$)", str(root)))
            worker = re.search(T(r"/{agent}-w(\d+)/"), str(root))
            fields: Row = {"repo": repo or None, "project": self.repos[repo] if repo else None, "task": task,
                           "caller_job": int(owners[-1][1]) if owners else None, "worker": worker[1] if worker else None}
            found: Row = {name: value for name, value in fields.items() if value is not None}
            if worker and (caller := self.worker_task(int(worker[1]))):
                found["caller_job"] = caller
        except (OSError, ValueError, RuntimeError):
            return {}
        return found

    def read_batch_ids(self, status: Obj) -> None:
        if self.batch_events is None:
            return
        live = {row.get("job") for state in ("running", "waiting")
                for row in cast("Iterable[Obj]", status.get(state) or ()) if row.get("lane") == "batch"}
        at = must(status.get("at", float("inf")))
        since = must(status.get("at", time.time())) - BATCH_HISTORY
        self.batch_ids.update({key: (stamp, event["merge_batch"]) for stamp, event in self.batch_events.update(since)
                               if (key := cast("str | None", event.get("job"))) and (key in live or stamp > at)})
        # A submit can arrive between the status response and this log read.
        self.batch_ids = {key: value for key, value in self.batch_ids.items() if key in live or value[0] > at}

    def native_gate_pr(self, row: Obj, task: str, heads: Obj) -> Json:
        pid = row.get("pid")
        if not heads or type(pid) is not int or pid <= 0:
            return None
        key = (cast(str, row["job"]), pid, task)
        revision = self.gate_revisions.get(key)
        if revision is None:
            try:
                checkout = (self.proc / str(pid) / "cwd").resolve(strict=True)
                # Heavy uses the checkout path as the task for an unnamed ref job.
                if task != f"{checkout}:." or not re.fullmatch(r"heavy-ref-[0-9a-f]{16}", checkout.parent.name):
                    return None
                result = subprocess.run(["git", "-C", str(checkout), "rev-parse", "--verify", "HEAD"],
                                        capture_output=True, text=True, timeout=2)
            except (OSError, RuntimeError, subprocess.SubprocessError):
                return None
            revision = result.stdout.strip()
            if result.returncode or not re.fullmatch(r"[0-9a-f]{40}", revision):
                return None
            self.gate_revisions[key] = revision
        return raw(heads.get(revision))

    def gate_identity(self, row: Obj, archive: object, heads: Obj) -> Row:
        task = str(row.get("task") or "")
        enrolled = {repo.lower(): repo for repo in self.repos}
        reported = str(row.get("repo") or "").replace("/", "__")
        reported = enrolled.get(reported.lower(), reported)
        project = self.repos.get(reported)
        pr = row.get("pr")
        if (project == T("{agent}") and row.get("lane") == "gate"
                and (task == T("{agent}-related-gate") or AGENT_GATE_SHARD.search(text(row.get("cmd"))))):
            native = None if pr else self.native_gate_pr(row, task, heads)
            return dict(project=project, factory_gate="verify", **({"pr": native} if native else {}))
        parsed = gate_task(task, "pr" in row)
        if not parsed:
            return {}
        slug, suite, named = parsed
        slug = slug.replace("/", "__") if slug else None
        qualified = enrolled.get(slug.lower(), slug) if slug else None
        if qualified and (qualified not in self.repos or project and reported != qualified):
            return {}
        identity: Row = {"project": project, "factory_gate": suite} if project else {}
        if identity and (pr or not self.gate_root):
            return dict(identity, pr=named) if named else identity
        repo = qualified or (reported if project else None)
        names = (Path(str(archive or "")).name, self.checkout_name(row))
        found = self._matching_archives((repo,) if repo else self.repos, suite, names, bool(qualified))
        if len(found) != 1:
            return identity
        repo, candidates = next(iter(found.items()))
        target = {} if pr else self._archive_target(candidates, named, "pr" in row)
        return {"repo": repo, "project": self.repos[repo], "factory_gate": suite, **target}

    @staticmethod
    def _archive_target(candidates: set[GateTarget], named: int | None, branch_head: bool) -> Row:
        if named:
            return {"pr": named}
        if branch_head:
            branches = [target for target in candidates if isinstance(target, str)]
            return {"gate_head": branches[0]} if len(branches) == 1 else {}
        values = candidates - {None}
        return {"pr": pr} if len(values) == 1 and isinstance(pr := next(iter(values)), int) else {}

    def _matching_archives(self, repos: Iterable[str], suite: str, names: tuple[str, str | None],
                           qualified: bool) -> dict[str, set[GateTarget]]:
        prefix = r"tests(?:-\d+)?" if suite == "tests" else re.escape(suite)
        pattern = re.compile(prefix + r"-([0-9a-f]{12})(?:\.[0-9a-f]{7})*-[\w-]+")
        tree = next((match[1] for name in names if (match := pattern.fullmatch(name or ""))), None)
        found: dict[str, set[GateTarget]] = {}
        for repo in repos:
            parts = repo.split("__", 1)
            if len(parts) != 2 or any(not re.fullmatch(r"[\w.-]+", part) or part in (".", "..") for part in parts):
                continue
            candidates = None
            if tree and self.gate_root is not None:
                root = self.gate_root if repo == self.gate_default_repo else self.gate_root.joinpath("repos", *parts)
                candidates = self.archive_targets(root / "results.json").get((suite, tree))
            if qualified or candidates:
                found[repo] = candidates or set()
        return found

    def checkout_name(self, row: Obj) -> str | None:
        pid = row.get("pid")
        if type(pid) is not int or pid <= 0:
            return None
        try:
            return Path(os.readlink(self.proc / str(pid) / "cwd")).name
        except OSError:
            return None

    def archive_targets(self, path: Path) -> GateTargets:
        try:
            st = path.stat()
            stamp = st.st_mtime_ns, st.st_size, st.st_ino
        except OSError:
            return {}
        cached = self.gate_cache.get(path)
        if cached is None or cached[0] != stamp:
            cached = self.gate_cache[path] = stamp, gate_targets(path)
        return cached[1]

    def enrich(self, status: Row, projects: Mapping[str, Obj] | None = None, open_prs: Obj | None = None) -> Row:
        self.read_batch_ids(status)
        if projects is not None:
            repos = repo_map(projects)
            if repos != self.repos:
                self.repos = repos
                self.cache.clear()
        agent = (config.PROJECTS if projects is None else projects).get(T("{agent}"), {})
        github, branch = text(agent.get("github")), text(agent.get("branch"))
        source = config.pr_source_key(github, branch) if github and branch else None
        snapshot = obj((open_prs or {}).get(cast(str, source)))
        heads: Obj = record(snapshot, "heads") if not snapshot.get("err") else {}
        live: set[str | None] = set()
        result: Row = dict(status, bad_rows=0)
        for state in ("running", "waiting"):
            rows: list[Json] = []
            for value in cast("Iterable[object]", status.get(state) or []):
                row = cast(Row, value)
                if not queue_row_ok(row) or not queue_row_ok(enriched := dict(row, **self.identity(row))):
                    result["bad_rows"] = cast(int, result["bad_rows"]) + 1
                    continue
                key = cast("str | None", row.get("job"))
                live.add(key)
                enriched.update(self.gate_identity(enriched, row.get("project"), heads))
                if row.get("lane") == "batch" and not row.get("merge_batch") and key in self.batch_ids:
                    enriched["merge_batch"] = self.batch_ids[key][1]
                rows.append(enriched)
            result[state] = rows
        self.cache = {key: val for key, val in self.cache.items() if key in live}
        self.gate_revisions = {key: val for key, val in self.gate_revisions.items() if key[0] in live}
        return result
