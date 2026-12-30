#!/usr/bin/python3
"""Required pre-merge checks for the enrolled repositories (site file `enrolled`, rows without gate "own").
The service also watches the landing branch of each batch project with gate "own" (batch_wake.Watch).

Eligible same-repo PRs have an allowed author, a pinned repo ID and a verified push (gate_trust.py).
The gate posts pending for refused pushers. For eligible PRs it tests the merge and posts status on the head.

A repository gives its own gate: the gate checks of .ci/factory.json at the tip of the PR's base branch
(gate_project.py). The checks whose `when` matches the test merge diff run; a branch head runs them all. A PR also
runs the tests step (gate.tests): the test files that import or read a path of the diff, in up to
gate_tests.TEST_SHARDS Heavy jobs (gate_tests.py). Each suite runs in an archive of the tested tree, with the tip of
every other served branch in `.<side>-src`.
The gate caches results by tree. Trust, lane, retries and the status context are not in a project file.

With repo.autoMerge the service checks one settled PR per pass after it submits the ordinary gates. It gates
an approved head on the current tip and asks for a fresh receipt before logging the tested merge as ready.
The log is a snapshot. The gate never merges a PR. A ci-cd/land status grants no approval.

usage: pr_gate.py run [--interval S] [--wake-file PATH]   the service loop (pr_gate_poll.py; cr-pr-gate.service)
       pr_gate.py tick [--pr N]          one pass, waiting for gates; --pr skips settled same-branch PRs; refused
                                         while the service runs (one process owns the state folder)
       pr_gate.py status [PR|SHA]        what the service recorded; PR numbers include base freshness
       pr_gate.py rerun PR|SHA           request a gate on the current base (retry failed suites)

PR_GATE_REPO=owner/repo selects a repository. By default, the service runs all and CLI commands use the first.
"""
from __future__ import annotations

import batch_wake
import concurrent.futures
from concurrent.futures import Future, ThreadPoolExecutor
from collections.abc import Collection, Iterable, Mapping, Sequence
from contextlib import suppress
import datetime
import gate_flights
import gate_order
import gate_project
import gate_tests
import gate_trust
from gate_state import (Busy, PRBase, STATUS_LIMIT, Store, View, forget, github_state, legacy_base_ref, shown_row,
                        StatusRow, SuiteRow, suite_trees, trees_of)
import itertools
import json
import math
import os
import pr_gate_poll
import re
import subprocess
import sys
import threading
import time
from statistics import median
from typing import Callable, Literal, NamedTuple, TypedDict, Union, cast, final, overload
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'pipeline'))
from engine import plans  # noqa: E402
from engine.config import unique_keys  # noqa: E402
import merge_core  # noqa: E402
import gate_status  # noqa: E402
import failure_records  # noqa: E402
import site_config  # noqa: E402

CONTEXT = 'ci-cd/gate'
REPOS = cast(Callable[[], dict[str, 'RepoRow']], site_config.gate_repos)()
DEFAULT_REPO = next(iter(REPOS), '')
REPO_OVERRIDE = os.environ.get('PR_GATE_REPO', '').lower()
SLUG = REPO_OVERRIDE or DEFAULT_REPO
HOME = Path(site_config.REAL_HOME)      # the account home; HOME may name the Agent home (gh login)
STATE_DIR = Path(os.environ.get('PR_GATE_STATE_DIR', HOME / '.local/share/cr-pr-gate'))
HEAVY = os.environ.get('PR_GATE_HEAVY', str(HOME / '.local/bin/heavy'))
GH = os.environ.get('PR_GATE_GH', 'gh')
HEAVY_QUEUE_STATE = HOME / '.local/share/compute-router/queue-state'
SUITE_DEADLINE_FLOOR_S = 3600
SUITE_QUEUE_LIMIT_S = 7200      # allow capacity to recover before retrying with no host
SUITE_TERM_GRACE_S = 30
MAX_ATTEMPTS = 3
ERROR_REUSE_S = 900       # a suite error is reused this long; later gates of the same tree try again
TARGET_WORKERS = 64      # a gate thread only waits for its suites and posts; every open PR gets one at once
SUITE_WORKERS = 32
# Every suite of every repository: the gate lane (never placed on this host), one more run after a failure (a timing
# test can fail on a loaded host; a real failure fails twice) and after an infrastructure error.
PLACEMENT = ('--lane', 'gate', '--no-install', '--retry-infra', '1', '--kind', 'test')
FAIL_RETRIES = 1
DRAIN_POLL_S = 1
REPAIR_S = 300      # GitHub's ci-cd/gate of a live commit is read again after this delay

FINAL = {'success', 'failure', 'error'}
HEAD = 'head'           # the role of a branch head; a PR's role is its number
SELECTION_KEY = ' selection:'
JOB = re.compile(r'(?:^|[\s,])job=([^\s,]+)')     # the Heavy job ID in a suite log, when Heavy printed one
TESTS_KEY = ' tests:'
SUITE_RANK = {name: rank for rank, name in enumerate(merge_core.GATE_VERDICTS)}


RepoRow = TypedDict('RepoRow', {
    'project': str, 'branch': str, 'github': str, 'repo_id': int,
    'gate': str, 'type': str,
})


Runner = Callable[..., subprocess.CompletedProcess[Union[str, bytes]]]
SuiteRunner = Callable[..., Union[merge_core.HeavyExit, subprocess.CompletedProcess[Union[str, bytes]]]]


PullRef = TypedDict('PullRef', {'ref': str, 'sha': str, 'repo': Union[dict[str, object], None]})
PullOptions = TypedDict('PullOptions', {'user': Union[dict[str, object], None], 'updated_at': str, 'draft': bool},
                       total=False)


class Pull(PullOptions):
    number: int
    base: PullRef
    head: PullRef


Inputs = tuple[tuple[str, str], ...]
GateState = Union[merge_core.CommitState, Literal['rechecking']]


class Target(NamedTuple):
    sha: str
    label: str
    side: gate_project.Side
    inputs: Inputs                   # (folder of the work copy, tree): the tested tree at ".", then the companions
    selected: frozenset[str] | None   # suite ids; None runs every suite
    number: int | None = None
    base: PRBase | None = None
    tests: gate_tests.Plan | None = None     # the tests step of a PR; None runs no test job
    receipt: str | None = None              # only a settled candidate needs a final receipt


def required_text(row: Mapping[str, object], key: str) -> str:
    return cast(str, row[key])


def target_inputs(side: gate_project.Side, tree: str, tips: Mapping[str, str]) -> Inputs:
    return (('.', tree), *((f'.{name}-src', tip) for name, tip in sorted(tips.items()) if name != side.name))


def tree_key(inputs: Inputs) -> str:
    return '+'.join(tree for _, tree in inputs)


def suite_key(suite: gate_project.Suite, inputs: Inputs) -> str:
    return suite.id + ':' + tree_key(inputs) + '#' + gate_tests.digest(
        [list(suite.argv), sorted(suite.env.items()), suite.os, [folder for folder, _ in inputs]])


def role_of(target: Target) -> str:
    return HEAD if target.number is None else str(target.number)


def state_for_repo(slug: str) -> Path:
    if slug == DEFAULT_REPO or slug not in REPOS:
        return STATE_DIR
    owner, repo = slug.split('/')
    return STATE_DIR / 'repos' / owner / repo


def now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).astimezone().isoformat(timespec='seconds')


def queue_placement(pid: int, submitted: float) -> merge_core.Placement:
    """Where Heavy's queue state puts this client's job; a row of an earlier client with this pid is no answer."""
    try:
        row = cast(dict[str, object], merge_core.read_json(HEAVY_QUEUE_STATE / f'{pid}.json'))
        fresh = row['pid'] == pid and float(cast('str | float', row['queued_at'])) >= submitted
        started, host, state = row.get('started_at'), row.get('host'), row['state']
    except (OSError, ValueError, TypeError, KeyError):
        return merge_core.Waiting('waiting', queued=False)
    return (merge_core.Placed('placed', cast(str, host), started) if fresh and state == 'running' and host
            and isinstance(started, (int, float)) else merge_core.Waiting('waiting', fresh and state == 'queued'))


def run_graceful(argv: Sequence[str], *, timeout: float, stop: threading.Event | None = None, **kwargs: object) -> merge_core.HeavyExit:
    submitted = time.time()
    with cast(Callable[..., subprocess.Popen[bytes]], subprocess.Popen)(argv, **kwargs) as process:
        result = merge_core.run_heavy(process, lambda pid: queue_placement(pid, submitted), merge_core.Limits(
            timeout, 0.25, SUITE_TERM_GRACE_S, SUITE_QUEUE_LIMIT_S), stop)
        if result.returncode is None and stop is not None and stop.is_set():
            failure_records.superseded(HEAVY_QUEUE_STATE.parent, process.pid, submitted)
        return result


def log(message: str) -> None:
    print(now() + ' ' + message, flush=True)


@final
class Gate:
    def __init__(self, store: Store | None = None, runner: Callable[..., object] = subprocess.run,
                 state_dir: str | Path | None = None, *, slug: str | None = None, origin: str | None = None,
                 suite_runner: SuiteRunner | None = None, receipt: str | None = None) -> None:
        self.slug: str = SLUG if slug is None else slug
        self.origin: str = origin or f'https://github.com/{self.slug}.git'
        self.row: RepoRow | None = REPOS.get(self.slug)
        self.sides: dict[str, gate_project.Side] = {}         # served branch -> gate_project.Side, read at the branch tips of the last pass
        self.side_cache: dict[tuple[str, str], gate_project.SideResult] = {}    # (branch, commit) -> (Side or None, problem or None)
        self.plans: dict[tuple[str, str], gate_tests.Plan] = {}         # (base commit, test merge tree) -> gate_tests.Plan of the PRs of the last pass
        self.pushers: gate_trust.Pushers = gate_trust.Pushers(self.gh, self.slug, cast(Callable[[], Iterable[str]], site_config.pushers)())
        self.state_dir: Path = Path(state_dir) if state_dir is not None else state_for_repo(self.slug)
        self.mirror, self.logs = self.state_dir / 'mirror.git', self.state_dir / 'logs'
        self.wake: batch_wake.Wake = batch_wake.Wake(self.state_dir / 'batch.request')
        self.store: Store = store or Store(self.state_dir / 'results.json')
        self.live_roles: dict[str, dict[str, str]] = {}    # sha -> {role: label} of the targets of the last pass; their worst is the status
        self.repaired: dict[str, float] = {}      # sha -> monotonic time of its next GitHub status check (repair)
        self.run_cmd: Runner = cast(Runner, runner)
        self.run_suite_cmd: SuiteRunner = suite_runner or (run_graceful if runner is subprocess.run else self.run_cmd)
        self.lock: threading.Lock = threading.Lock()
        self.suite_futures: dict[str, Future[SuiteRow | None]] = {}
        self.target_waits: dict[tuple[str, str], gate_flights.Waits] = {}  # (sha, role) -> gate_flights.Waits of its newest gate
        self.pr_bases: dict[tuple[int, str], tuple[str, int]] = {}  # (PR number, head) -> (base branch, generation)
        self.receipt, self.land_round = receipt, set[int]()
        self.logged: dict[int, tuple[str, str]] = {}
        self.generations: itertools.count[int] = itertools.count(1)   # never reused: a stale gate can never match a later PR base
        self.status_locks: dict[str, threading.RLock] = {}
        self.head_runs: dict[str, tuple[str, Future[str]]] = {}
        self.in_flight: dict[str, tuple[Future[SuiteRow | None], threading.Event]] = {}
        self.waits: set[gate_flights.Waits] = set()  # gate_flights.Waits of every gate in flight, registered before its thread starts
        self.suite_pool, self.target_pool = ThreadPoolExecutor(SUITE_WORKERS), ThreadPoolExecutor(TARGET_WORKERS)
        self.head_suite_pool, self.head_target_pool = ThreadPoolExecutor(SUITE_WORKERS), ThreadPoolExecutor(TARGET_WORKERS)

    @overload
    def git(self, *args: str, check: Literal[True] = True, text: Literal[True] = True) -> str: ...
    @overload
    def git(self, *args: str, check: bool, text: Literal[True] = True) -> str | None: ...
    @overload
    def git(self, *args: str, check: Literal[True] = True, text: Literal[False]) -> bytes: ...

    def git(self, *args: str, check: bool = True, text: bool = True) -> str | bytes | None:
        result = self.run_cmd(['git', '--git-dir', str(self.mirror), *args], capture_output=True, text=text,
                              timeout=300)
        if result.returncode:
            if not check:
                return None
            error = cast(str, result.stderr) if text else cast(bytes, result.stderr).decode(errors='replace')
            raise RuntimeError('git ' + ' '.join(args[:2]) + ': ' + (error or '').strip()[-300:])
        return (cast(str, result.stdout) or '').strip() if text else cast(bytes, result.stdout) or b''

    def gh(self, *args: str) -> object:
        result = cast(subprocess.CompletedProcess[str], self.run_cmd(
            [GH, 'api', *args], capture_output=True, text=True, timeout=120))
        if result.returncode != 0:
            raise RuntimeError('gh api ' + args[-1 if args[0] != '-X' else 2] + ': ' + (result.stderr or '').strip()[-300:])
        return cast(object, json.loads(result.stdout)) if (result.stdout or '').strip() else None

    def close(self) -> None:
        self.store.close()

    def status_lock(self, sha: str) -> threading.RLock:
        return self.status_locks.setdefault(sha, threading.RLock())

    def role_row(self, sha: str, role: str) -> StatusRow:
        rows = self.store.roles(sha)
        return (rows.get(role) if rows is not None else self.store.posted(sha)) or cast(StatusRow, cast(object, {}))

    def record(self, sha: str, role: str, row: StatusRow, *, github: bool = True, pusher_skip: bool = False) -> None:
        with self.status_lock(sha):
            rows = self.store.roles(sha) or {}
            rows[role] = row
            shown = cast(StatusRow, self.shown(sha, rows, role))
            if github:
                self.publish(sha, shown)
            self.store.set_role(sha, role, row, shown, pusher_skip=pusher_skip)

    def shown(self, sha: str, rows: Mapping[str, StatusRow], role: str | None = None, *, unfinished: bool = True) -> StatusRow | None:
        """The worst row over the live roles of sha (and `role`); an unfinished one is pending unless `unfinished`=False."""
        with self.lock:
            live: dict[str, str | None] = dict(self.live_roles.get(sha, {}))
        if role is not None:
            live.setdefault(role, None)
        candidates = [rows.get(name) or StatusRow(key=None, state='pending', at=now(),
                                                  description=f'{label}: waiting for its gate')
                      for name, label in sorted(live.items()) if unfinished or name in rows]
        return shown_row(candidates) if candidates else None

    def resync(self, shas: Iterable[str]) -> None:
        for sha in shas:
            with self.status_lock(sha):
                rows, posted = self.store.roles(sha), self.store.posted(sha) or cast(StatusRow, cast(object, {}))
                shown = self.shown(sha, rows, unfinished=False) if rows else None
                if shown and (github_state(shown), required_text(shown, 'description')) != (
                        posted.get('state') and github_state(posted), posted.get('description')):
                    self.publish(sha, shown)
                    self.store.set_shown(sha, shown)

    def publish(self, sha: str, shown: StatusRow) -> None:
        state, description = github_state(shown), required_text(shown, 'description')
        self.gh(*merge_core.status_call(self.slug, sha, CONTEXT, state, description))
        self.wake.posted(sha, state)
        self.repaired.pop(sha, None)    # read GitHub's newest status on the next pass
        log(f'{self.slug} {sha[:12]} {state}: {description}')

    def repair(self) -> None:
        """Restore the trusted verdict when the latest GitHub status differs."""
        publisher, clock = cast(Callable[[], str], site_config.gate_publisher)(), time.monotonic()
        with self.lock:
            busy = {sha for (sha, _), waits in self.target_waits.items() if not waits.done()}
            due = [sha for sha in self.live_roles if sha not in busy and clock >= self.repaired.get(sha, 0)]
        for sha in due:
            with self.status_lock(sha):
                rows = self.store.roles(sha)
                shown = self.shown(sha, rows) if rows else self.store.posted(sha)
                try:
                    newest = gate_status.newest(cast('list[gate_status.Status]', self.gh(f'repos/{self.slug}/commits/{sha}/statuses?per_page=100') or []))
                    if shown:
                        if newest is None or (newest.get('state'), newest.get('description')) != (
                                github_state(shown), required_text(shown, 'description')):
                            log(f'{self.slug} {sha[:12]}: GitHub shows another ci-cd/gate; posting the gate verdict again')
                            self.publish(sha, shown)
                        elif not gate_status.posted_by(newest, publisher):
                            log(f'ERROR: {self.slug} {sha[:12]}: the gate posts as {newest.get("creator")!r}, not the '
                                f'site gate_publisher {publisher!r}: deploy.py and the merge batch do not count it')
                except (OSError, RuntimeError, subprocess.SubprocessError, ValueError) as error:
                    log(f'{self.slug} {sha[:12]} status repair failed: {error}')
            self.repaired[sha] = clock + REPAIR_S

    def post(self, sha: str, state: GateState, detail: str, key: str | None, *, role: str = HEAD, base: PRBase | None = None, retry_at: float | None = None, pusher_skip: bool = False) -> None:
        with self.status_lock(sha):
            if gate_flights.stale(self.pr_bases, sha, base):
                return
            description = detail[:STATUS_LIMIT]
            row: StatusRow = {'key': key, 'state': state, 'description': description, 'at': now(), 'base': None}
            already_pending = False
            if base:
                role = str(base.number)
                before = self.role_row(sha, role)
                already_pending = (state == 'pending' and key is not None and before.get('key') is None
                                   and before.get('state') == state and before.get('base') == base.sha
                                   and before.get('base_ref') == base.ref and before.get('description') == description)
                row.update(base=base.sha, base_ref=base.ref, pr_number=base.number)
            if retry_at is not None:
                row['retry_at'] = retry_at
            self.record(sha, role, row, github=not already_pending, pusher_skip=pusher_skip)

    def tree(self, commit: str) -> str:
        return self.git('rev-parse', commit + '^{tree}')

    def side_at(self, branch: str, commit: str) -> gate_project.SideResult:
        key = (branch, commit)
        if key not in self.side_cache:
            self.side_cache[key] = found = gate_project.load(self.mirror, commit, cast(RepoRow, self.row)['project'], branch)
            if found[1]:
                log(f'{self.slug} {branch} {commit[:12]}: no gate from its project file: {found[1]["message"]}')
        return self.side_cache[key]

    def serve(self, heads: Mapping[str, str]) -> set[str]:
        self.side_cache = {key: side for key, side in self.side_cache.items() if heads.get(key[0]) == key[1]}
        self.sides = {}
        old: set[str] = set()
        for branch, commit in heads.items():
            side, problem = self.side_at(branch, commit)
            if side is None:
                if problem is not None and problem['message'] == gate_project.VERSION_1:
                    old.add(branch)
            elif side.name in {other.name for other in self.sides.values()}:
                log(f'{self.slug} {branch}: its first gate check {side.name!r} already names another branch')
            else:
                self.sides[branch] = side
        return old

    def changed_paths(self, base_tree: str, merge_tree: str) -> list[str] | None:
        with suppress(OSError, RuntimeError, subprocess.SubprocessError):
            diff = self.git('diff-tree', '--name-only', '--no-renames', '-r', '-z', base_tree, merge_tree, text=False)
            if diff.endswith(b'\0'):
                return os.fsdecode(diff).split('\0')[:-1]
        return None

    def tests_plan(self, known: Mapping[tuple[str, str], gate_tests.Plan], tests: gate_project.Tests, base: str, merge_tree: str, paths: Sequence[str] | None) -> gate_tests.Plan:
        key = (base, merge_tree)
        if key not in self.plans:
            self.plans[key] = known.get(key) or gate_tests.plan(
                tests, gate_tests.tree_files(self.git, merge_tree), paths,
                lambda blobs: gate_tests.cat_file(cast(Callable[..., subprocess.CompletedProcess[bytes]], self.run_cmd), self.mirror, blobs), self.store.test_seconds())
        return self.plans[key]

    def eligible_prs(self, repo_id: int, authors: Collection[str], pr_number: int | None, branches: Collection[str]) -> Iterable[Pull]:
        for page in itertools.count(1):
            batch = cast(list[Pull], self.gh(f'repos/{self.slug}/pulls?state=open&per_page=100&page={page}'))
            for pr in (p for p in batch if pr_number in (None, p.get('number'))):
                if reason := self._pr_refusal(pr, repo_id, authors, branches):
                    log(f'skip {self.slug} PR #{pr["number"]}: {reason}')
                else:
                    yield pr
            if len(batch) < 100:
                break

    def _pr_refusal(self, pr: Pull, repo_id: int, authors: Collection[str], branches: Collection[str]) -> str | None:
        base, head = pr.get('base') or cast(PullRef, cast(object, {})), pr.get('head') or cast(PullRef, cast(object, {}))
        author, sha = (pr.get('user') or {}).get('login'), head.get('sha')
        if (branch := base.get('ref')) not in branches:
            return f'base branch {branch!r} is not a branch that the gate serves'
        for ref, reason in ((base, 'base repository does not match the configured repository'),
                            (head, 'head repository differs from the base repository or is unavailable')):
            if (ref.get('repo') or {}).get('id') != repo_id:
                return reason
        if not isinstance(author, str) or author.lower() not in authors:
            return f'author {author!r} is not in the allow-list'
        if reason := self.pushers.refusal(head.get('ref'), sha):
            self.post_pusher_skip(sha)
        return reason

    def post_pusher_skip(self, sha: object) -> None:
        if not isinstance(sha, str) or not re.fullmatch('[0-9a-f]{40}', sha) or sha in self.store.data['pusher_pending']:
            return
        try:
            self.post(sha, 'pending', 'Waiting for a verified push by an allowed account', 'pusher-skip:' + sha,
                      role='pusher', pusher_skip=True)
        except (OSError, RuntimeError, subprocess.SubprocessError, ValueError) as error:
            log(f'{self.slug} {sha[:12]} pending status failed: {error}')

    def land_approved(self, receipt: str, base: PRBase, head: str) -> bool:
        ask: dict[str, object] = dict(repo=self.slug.casefold(), pr=base.number, target=base.ref, head=head)
        args = [part for key, value in ask.items() for part in ('--' + key, str(value))]
        try:
            result = self.run_cmd(['/usr/bin/python3', '-B', receipt, 'decide', *args], capture_output=True, text=True, timeout=1)
            answer = cast(dict[str, object], json.loads(result.stdout, object_pairs_hook=unique_keys, parse_constant=int))
            return (result.returncode, answer['decision'], json.dumps(answer['bound'], sort_keys=True)) == (
                0, 'approved', json.dumps(ask, sort_keys=True))
        except (OSError, subprocess.SubprocessError, ValueError, LookupError, TypeError, RuntimeError) as error:
            log(f'{self.slug} PR #{base.number}: land receipt unread: {type(error).__name__}')
            return False

    def pr_status(self, number: int, head: str, branch: str, sha: str) -> tuple[PRBase, StatusRow, bool]:
        with self.status_lock(head):
            posted = self.role_row(head, str(number))
            state, detail = posted.get('state'), posted.get('description') or ''
            is_pr = posted.get('pr_number') == number or ('pr_number' not in posted and
                     re.search(rf'(?:^|\. )PR {number}[: ]|^merge conflict with ', detail))
            recorded = (posted.get('base_ref') or legacy_base_ref(
                posted, {name: side.name for name, side in self.sides.items()})) if is_pr else None
            previous, generation = self.pr_bases.get((number, head), (recorded, None))
            generation = next(self.generations) if generation is None or previous != branch else generation
            base = PRBase(number, branch, sha, generation)
            self.pr_bases[number, head] = (branch, generation)
            final = state in FINAL | {'rechecking'}
            if previous not in (None, branch) or (is_pr and recorded != branch and (final or recorded is not None)):
                self.post(head, 'pending', f'PR {number}: suites running in Heavy', None, base=base)
                return base, self.role_row(head, str(number)), False
            if is_pr and state == 'rechecking':
                self.record(head, str(number), {**posted, 'state': 'success', 'key': None, 'base_ref': branch, 'pr_number': number,
                              'base': posted.get('base') if posted.get('base_ref') else None}, github=False)
            return base, posted, bool(final and is_pr)

    def targets(self, pr_number: int | None = None) -> Iterable[Target]:
        if (enrollment := self.row) is None:
            log(f'skip repository {self.slug}: not enrolled for this gate')
            return
        repo_id, trunk = enrollment['repo_id'], enrollment['branch']
        if refusal := gate_trust.repo_refusal(self.slug, repo_id, self.gh(f'repos/{self.slug}') or {}):
            log(f'ERROR: skip repository {self.slug}: {refusal}; no fetch and no status')
            return
        # The enrollment names the served branches, the landing branch first. GitHub's branch protection does not:
        # whoever can push a branch that a protection rule matches must not run code on the gate lane.
        branches = pr_gate_poll.served_branches(enrollment)
        prs = list(self.eligible_prs(repo_id, self.pushers.allowed, pr_number, branches))
        if pr_number is not None and not prs:
            raise RuntimeError(f'{self.slug} PR #{pr_number} is not an eligible open PR')
        if not (self.mirror / 'HEAD').exists():
            self.mirror.parent.mkdir(parents=True, exist_ok=True)
            self.run_cmd(['git', 'init', '--bare', '-q', str(self.mirror)], check=True, timeout=60)
        specs = ['+refs/heads/%s:refs/heads/%s' % (name, name) for name in branches]
        specs += ['+refs/pull/%d/head:refs/pull/%d/head' % (pr['number'], pr['number']) for pr in prs]
        self.git('fetch', '-q', '--no-tags', self.origin, *specs)
        if pr_number is None:
            open_prs = {(pr['number'], pr['head']['sha']) for pr in prs}
            self.pr_bases = {key: value for key, value in self.pr_bases.items() if key in open_prs}
        heads = {name: self.git('rev-parse', 'refs/heads/' + name) for name in branches}
        old = self.serve({name: tip for name, tip in heads.items() if not self.branch_refusal(name, tip)})
        landing = self.sides.get(trunk) if pr_number is None else None
        if landing and (suites := landing.cfg.get('batch', {}).get('suites')):
            queue = plans.queue_branch(cast(list[plans.BatchSuite], suites))
            if not queue or queue in self.sides:
                self.wake.seen(heads[trunk], prs, heads[queue] if queue else None)
        tips = {side.name: self.tree(heads[name]) for name, side in self.sides.items()}
        candidates: dict[int, tuple[PRBase, str, StatusRow]] = {}
        out: list[Target] = []
        known = self.plans
        if pr_number is None:
            out = [Target(heads[name], name, side, target_inputs(side, tips[side.name], tips), None) for name, side in self.sides.items()]
            self.plans = {}
        listed: list[tuple[str, str, str]] = []         # (head, role, label) of every PR of a served base in this pass
        served = self.sides.keys() | old
        for pr in sorted((p for p in prs if p['base']['ref'] in served), key=lambda row: row.get('updated_at') or '', reverse=True):
            number, head, branch = pr['number'], pr['head']['sha'], pr['base']['ref']
            listed.append((head, str(number), 'PR %d' % number))
            base, posted, settled = self.pr_status(number, head, branch, heads[branch])
            if settled and branch == trunk and not pr.get('draft'):
                candidates[number] = (base, head, posted)
            elif not settled and (target := self._pr_target(head, base, posted, tips, known)):
                out.append(target)
        self.set_live(out, listed, whole=pr_number is None)
        yield from out
        if pr_number is None:
            self.logged = {n: self.logged[n] for n in self.logged.keys() & candidates.keys()}
        if self.receipt and candidates and landing and landing.cfg['repo'].get('autoMerge') is True:
            self.land_round = self.land_round.intersection(candidates) or set(candidates)
            base, head, posted = candidates[min(self.land_round)]
            self.land_round.remove(base.number)
            if self.land_approved(self.receipt, base, head) and (target := self._pr_target(head, base, posted, tips, known)):
                yield target._replace(receipt=self.receipt)
            else:
                self.logged.pop(base.number, None)

    def _pr_target(self, head: str, base: PRBase, posted: StatusRow, tips: Mapping[str, str],
                   known: Mapping[tuple[str, str], gate_tests.Plan]) -> Target | None:
        number, branch, tip = base.number, base.ref, cast(str, base.sha)
        if self.git('cat-file', '-e', head + '^{commit}', check=False) is None:
            return None                    # pushed after the fetch: the next pass has it
        conflict = f'merge conflict with {branch}; update the PR'
        # GitHub's refs/pull/N/merge can lag a base move. Build the current test merge here.
        merged = cast(subprocess.CompletedProcess[str], self.run_cmd(
            ['git', '--git-dir', str(self.mirror), 'merge-tree', '--write-tree', tip, head],
            capture_output=True, text=True, timeout=300))
        if merged.returncode:
            key = 'conflict:' + head + ':' + tip
            if merged.returncode == 1 and (posted.get('key'), posted.get('description')) != (key, conflict):
                self.post(head, 'failure', conflict, key, base=base)
            return None
        merge_tree = merged.stdout.split()[0]
        side, label = self.sides.get(branch), 'PR %d' % number
        if side is None:
            # The one path from version 1: the PR that brings the version 2 file gates itself by that file.
            side, _ = self.side_at(branch, head)
            if side is None or side.name in tips:
                key = 'version-1:' + head + ':' + tip
                if posted.get('key') != key:
                    self.post(head, 'failure', gate_project.VERSION_1, key, base=base)
                return None
            label += ' (bootstrap: base has version 1)'
        paths = self.changed_paths(self.tree(tip), merge_tree)
        checks, tests = gate_project.selected(side, paths)
        planned = self.tests_plan(known, cast(gate_project.Tests, side.tests), tip, merge_tree, paths) if tests else None
        return Target(head, label, side, target_inputs(side, merge_tree, tips), checks, number, base, planned)

    def set_live(self, targets: Iterable[Target], listed: Iterable[tuple[str, str, str]], whole: bool) -> None:
        live: dict[str, dict[str, str]] = {}
        pending = ((target.sha, role_of(target), target.label) for target in targets)
        settled = ((head, role, label) for head, role, label in listed if self.role_row(head, role))
        for sha, role, label in itertools.chain(pending, settled):
            live.setdefault(sha, {})[role] = label
        with self.lock:
            if whole:
                changed, self.live_roles = set(self.live_roles) | set(live), live
            else:
                changed = set(live)
                for sha, roles in live.items():
                    self.live_roles.setdefault(sha, {}).update(roles)
        self.resync(changed)

    def branch_refusal(self, branch: str, tip: str) -> str | None:
        if reason := self.pushers.refusal(branch, tip):
            log(f'skip {self.slug} branch {branch} {tip[:12]}: {reason}')
            self.post_pusher_skip(tip)
        return reason

    def suite_future(self, suite: gate_project.Suite, inputs: Inputs, pr_number: int | None, superseded: Future[str] | None = None, *, revert: bool = False, waits: gate_flights.Waits | None = None) -> Future[SuiteRow | None]:
        key = suite_key(suite, inputs)
        head_pool = pr_number is None or revert
        with self.lock:
            if waits is not None:
                waits.flights.add(key)
            if running := self.in_flight.get(key):
                return running[0]
            future = self.suite_futures.get(key)
            # Only the head that owns a queued future can cancel it.
            if future is not None and future.running():
                return future
            if superseded is not None:
                return self.head_suite_pool.submit(self.run_suite, suite, inputs, pr_number, superseded)
            if head_pool or future is None or future.done():
                pool = self.head_suite_pool if head_pool else self.suite_pool
                future = self.suite_futures[key] = pool.submit(self.run_suite, suite, inputs, pr_number)
            return future

    def run_suite(self, suite: gate_project.Suite, inputs: Inputs, pr_number: int | None = None, superseded: Future[str] | None = None) -> SuiteRow | None:
        """One Heavy run per suite and trees at a time. Waiting callers receive the same result."""
        key = suite_key(suite, inputs)
        with self.lock:
            if superseded is not None and superseded.done():
                return None
            run = self.in_flight.get(key)
            owns_run = run is None
            if run is None:
                future: Future[SuiteRow | None] = concurrent.futures.Future()
                future.set_running_or_notify_cancel()
                run = self.in_flight[key] = (future, threading.Event())
        pending, stop = run
        if not owns_run:
            return pending.result()
        try:
            try:
                result = self.run_suite_once(suite, inputs, pr_number, stop)
            except Exception as error:
                result = SuiteRow(verdict='error', reason='gate: ' + str(error)[:200], epoch=time.time())
                self.store.set_suite(key, result)
            pending.set_result(result)
            return result
        except BaseException as error:
            pending.set_exception(error)
            raise
        finally:
            with self.lock:
                if self.in_flight.get(key) is run:     # stop_stale drops a stopped run at once
                    del self.in_flight[key]

    def run_suite_once(self, suite: gate_project.Suite, inputs: Inputs, pr_number: int | None, stop: threading.Event | None = None) -> SuiteRow:
        key = suite_key(suite, inputs)
        known = self.store.suite(key)
        if known and (known.get('verdict') in ('pass', 'fail')
                      or time.time() - known.get('epoch', 0) < ERROR_REUSE_S):
            return known
        retries = {'timeout': 1, 'fail': FAIL_RETRIES, 'no_host': MAX_ATTEMPTS, 'error': MAX_ATTEMPTS}
        failed: list[str] = []
        result = SuiteRow(verdict='error')
        for attempts in range(1, MAX_ATTEMPTS + 1):
            result = self.heavy(suite, inputs, attempts, pr_number, stop=stop)
            verdict = result['verdict']
            if verdict == 'stopped':
                return result
            result['attempts'] = attempts
            if retries.get(verdict, 0) <= 0:
                break
            retries[verdict] -= 1
            if verdict == 'fail':
                failed.append(required_text(result, 'log'))
            note = ' failed' if verdict == 'fail' else f': {required_text(result, "reason")}'
            repeat = '; running it once more' if verdict in ('fail', 'timeout') else ''
            log(f'{key[:20]} attempt {attempts}{note}{repeat}')
        if failed:
            result['failed_first'] = failed
        result['epoch'] = time.time()
        self.store.set_suite(key, result)
        return result

    def submission_env(self, pr_number: int | None) -> dict[str, str]:
        """The heavy client's own env: the gate's, never a project file's (its env goes to the placed job only)."""
        env = {**os.environ, 'COMPUTE_PRIORITY': 'preland', 'HEAVY_GATE_REPO': self.slug, 'HEAVY_GATE_PR': str(pr_number)}
        if pr_number is None:
            del env['HEAVY_GATE_PR']
        return env

    def heavy(self, suite: gate_project.Suite, inputs: Inputs, attempt: int, pr_number: int | None = None, stop: threading.Event | None = None) -> SuiteRow:
        self.logs.mkdir(parents=True, exist_ok=True)
        stamp = datetime.datetime.now().strftime('%Y%m%dT%H%M%S')
        # the companions are in the name: the same suite and tree can run at once with another companion tip
        trees, short = tree_key(inputs), inputs[0][1][:12] + ''.join('.' + tree[:7] for _, tree in inputs[1:])
        log_path = self.logs / f'{stamp}-{suite.id}-{short}-a{attempt}.log'
        started = time.time()
        try:
            job_env = [flag for name, value in sorted(suite.env.items()) for flag in ('-e', name + '=' + value)]
            argv = [HEAVY, *PLACEMENT, '--task', 'cr-pr-gate-' + ('tests' if suite.files else suite.id),
                    *(['--os', suite.os] if suite.os else []), *job_env, '--', *suite.argv]
            with merge_core.extracted(['git', '--git-dir', str(self.mirror)], inputs, self.state_dir / 'work',
                                      f'{suite.id}-{short}-') as work, open(log_path, 'w') as out:
                out.write(f'# {CONTEXT} {suite.id} tree {trees} attempt {attempt}\n# cwd archive of the tree; '
                          + ' '.join(argv) + '\n')
                out.flush()
                deadline = self.suite_deadline(suite)
                result = self.run_suite_cmd(argv, cwd=str(work), env=self.submission_env(pr_number), stdout=out,
                                            stderr=subprocess.STDOUT, timeout=deadline, stop=stop)
                run = merge_core.HeavyExit(result.returncode, cast('str | None', getattr(result, 'host', None)), cast('float | None', getattr(result, 'run_s', None)))
                if stop is not None and stop.is_set():
                    out.write(f'\n# {CONTEXT} {suite.id}: no open PR target waits for this run; the heavy client was ended\n')
                    return {'verdict': 'stopped', 'log': str(log_path)}
                outcome = merge_core.exit_outcome(run, deadline)
                if run.returncode is None and outcome.kind == 'infra':
                    out.write(f'\n# {CONTEXT} {suite.id}: {outcome.reason}; the heavy client was ended\n')
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            return {'verdict': 'error', 'reason': 'setup: ' + str(error)[:200], 'log': str(log_path), 'at': now()}
        text = log_path.read_text(errors='replace')
        found = JOB.search(text)
        row: SuiteRow = {'log': str(log_path), 'job': found and found.group(1), 'seconds': round(time.time() - started), 'at': now(),
               'exit': run.returncode, 'verdict': merge_core.gate_verdict(outcome),
               'reason': f'exit {run.returncode}' if outcome.kind != 'infra' else outcome.reason}
        if run.run_s is not None:
            row.update(host=run.host, run_s=round(run.run_s, 2))
        if suite.id == 'dashboard' and (skipped := sum(line.startswith('test_') and line.rstrip().endswith(
                " ... skipped 'Linux Chromium paths'") for line in text.splitlines())):
            row['linux_only_skipped'] = skipped
        if suite.files:
            self.store.add_test_seconds(gate_tests.timings(text, suite.files))
        if run.host and suite.os:
            row['host_class'] = suite.os
        return row

    def suite_deadline(self, suite: gate_project.Suite) -> int:
        with self.store.lock:
            runs = sorted((row.get('epoch', 0), seconds) for key, row in self.store.data['suites'].items()
                          if key.split(':', 1)[0] == suite.id and row.get('verdict') == 'pass'
                          and isinstance(seconds := row.get('run_s'), (int, float)))
        return max(SUITE_DEADLINE_FLOOR_S, math.ceil(3 * median([seconds for _, seconds in runs[-20:]] or [0])))

    def gate(self, target: Target, superseded: Future[str] | None = None, *, revert: bool = False, waits: gate_flights.Waits | None = None) -> str:
        sha, label, side, base, selected = target.sha, target.label, target.side, target.base, target.selected
        if gate_flights.stale(self.pr_bases, sha, base):
            return 'pending'
        key = gate_key(target)
        if target.tests and (refused := gate_tests.refusal(target.tests)):
            self.post(sha, 'failure', f'{label}: {refused}', key, base=base)
            return 'failure'
        role = role_of(target)
        before = self.role_row(sha, role)
        rechecking = (target.number is None and before.get('state') in ('success', 'rechecking')
                      and selection_of(before.get('key')) == selection_of(key))
        if rechecking:
            self.record(sha, role, {**before, 'key': key, 'state': 'rechecking'}, github=False)
            log(f'{self.slug} {sha[:12]} rechecking {label} on the new base; the green status stays')
        else:
            self.post(sha, 'pending', f'{label}: suites running in Heavy', key, base=base)
        suites = [suite for suite in side.suites.values() if selected is None or suite.id in selected]
        if target.tests:
            suites.extend(map(cast(gate_project.Tests, side.tests).suite, itertools.count(1), target.tests.shards))
            label += f' (every test: {target.tests.full})' if target.tests.full else ''
        queued = [(suite.id, self.suite_future(suite, target.inputs, target.number, superseded, revert=revert, waits=waits))
                  for suite in suites]
        if waits is not None:
            waits.ready = True
            self.stop_stale()
        results = self._collect_suites(queued, superseded)
        if results is None:
            self.post(sha, 'error', f'{label}: superseded by {cast("Future[str]", superseded).result()}', 'superseded:' + key)
            return 'error'
        results = one_tests_row(results) if target.tests else results
        state = merge_core.commit_state(merge_core.fold(row.get('verdict') for row in results.values()))
        retry_at = time.time() + ERROR_REUSE_S if state == 'pending' else None
        detail = describe(label, results, side.suites)
        preserve = state == 'pending' or state == 'success' and before.get('description') == detail[:STATUS_LIMIT]
        if rechecking and preserve:
            self.record(sha, role, {**before, 'key': key, 'state': 'rechecking' if state == 'pending' else 'success',
                                    'retry_at': retry_at if retry_at is not None else 0, 'at': now()}, github=False)
        else:
            self.post(sha, state, detail, key, base=base, retry_at=retry_at)
        return state

    def _collect_suites(self, queued: Sequence[tuple[str, Future[SuiteRow | None]]],
                        superseded: Future[str] | None) -> dict[str, SuiteRow] | None:
        results: dict[str, SuiteRow] = {}
        for suite, future in queued:
            if superseded is not None:
                concurrent.futures.wait((future, cast('Future[SuiteRow | None]', superseded)), return_when=concurrent.futures.FIRST_COMPLETED)
                if superseded.done():
                    break
            try:
                results[suite] = cast(SuiteRow, future.result())
            except Exception as error:      # a bug here must not leave the status pending forever
                results[suite] = {'verdict': 'error', 'reason': 'gate: ' + str(error)[:200]}
        if superseded is not None and superseded.done():
            for _, future in queued:
                future.cancel()
            return None
        return results

    def needs_gate(self, target: Target) -> bool:
        posted = self.role_row(target.sha, role_of(target))
        return posted.get('key') != gate_key(target) or (
            posted.get('state') not in FINAL and time.time() >= posted.get('retry_at', 0))

    def take_reruns(self) -> None:
        for request in sorted((self.state_dir / 'rerun').glob('*')):
            sha = request.name
            with self.lock:
                if any(key[0] == sha and not waits.done() for key, waits in self.target_waits.items()):
                    continue
            forget(self.store, sha)
            request.unlink()        # a request marker that this service wrote nothing else into
            log(sha[:12] + ' rerun requested')

    def tick(self, wait: bool = False, pr_number: int | None = None) -> int:
        if pr_number is None:
            self.take_reruns()
        started: list[Future[str]] = []
        pending, targets = itertools.tee(self.targets(pr_number))
        for target in pending:
            sha, number = target.sha, target.number
            with self.lock:
                superseded = self._head_run(target.label, sha) if number is None else None
                running = self.target_waits.get((sha, role_of(target)))
                if running is not None and not running.done() and not gate_flights.stale(self.pr_bases, sha, running.base):
                    continue
            if not self.needs_gate(target):
                continue
            revert = None
            if (base := target.base) and (revert := gate_order.reverted(self.git, base.ref, sha, target.inputs[0][1])):
                log(f'{sha[:12]} reverts {revert[:12]} on {base.ref} exactly: it runs before PR work')
            pool = self.head_target_pool if number is None or revert else self.target_pool
            waits = gate_flights.Waits(sha, target.base)
            with self.lock:     # before the gate thread can reach stop_stale: a live gate that has not asked yet
                self.waits.add(waits)
                self.target_waits[sha, role_of(target)] = waits
            try:
                waits.future = pool.submit(self.gate, target, superseded, revert=bool(revert), waits=waits)
            except BaseException:
                with self.lock:
                    self.waits.discard(waits)
                    self.target_waits.pop((sha, role_of(target)), None)
                raise
            started.append(waits.future)
        self.stop_stale()
        if pr_number is None:
            self.repair()
            self.land(targets)
        for future in started if wait else ():
            future.result()
        return len(started)

    def land(self, targets: Iterable[Target]) -> None:
        """Log once each approved PR whose ci-cd/gate success tested this pass's merge (gate key) as ready to land."""
        for target in targets:
            base, row, key = target.base, self.role_row(target.sha, role_of(target)), gate_key(target)
            if (base and (row.get('state'), row.get('key')) == ('success', key)
                    and target.receipt and self.land_approved(target.receipt, base, target.sha)):
                if self.logged.get(base.number) != (target.sha, key):
                    log(f'{self.slug} PR #{base.number}: ready to land {target.sha[:12]}, tree {target.inputs[0][1][:12]} '
                        f'tested on {base.ref} {base.sha[:12]}')
                self.logged[base.number] = (target.sha, key)
            elif base:
                self.logged.pop(base.number, None)

    def _head_run(self, label: str, sha: str) -> Future[str]:
        if label in self.head_runs:
            old_sha, superseded = self.head_runs[label]
            if old_sha == sha:
                return superseded
            superseded.set_result(sha)
        future: Future[str] = concurrent.futures.Future()
        self.head_runs[label] = (sha, future)
        return future

    def stop_stale(self) -> None:
        with self.lock:
            self.waits = {waits for waits in self.waits if not waits.done()}
            for flight in gate_flights.stoppable(self.waits, self.pr_bases):
                if (queued := self.suite_futures.pop(flight, None)) is not None:
                    queued.cancel()
                if run := self.in_flight.pop(flight, None):
                    run[1].set()

    def busy(self) -> bool:
        with self.lock:
            return bool(self.in_flight) or any(not waits.done() for waits in self.target_waits.values())

    def flights(self) -> frozenset[tuple[str, str]]:
        with self.lock:
            return frozenset(key for key, waits in self.target_waits.items() if not waits.done())


def outcome_reason(results: Mapping[str, SuiteRow]) -> str:
    """Use the same verdict order as the gate. Never copy setup exception text into a status."""
    worst = min(results.values(), key=lambda row: SUITE_RANK.get(row['verdict'], -1), default=None)
    if not worst or worst['verdict'] == 'pass':
        return ''
    if worst['verdict'] == 'error':
        return 'HV-101 setup failed' if worst.get('reason', '').startswith('setup:') else 'HV-103 Heavy error'
    return {'no_host': 'HV-102', 'fail': 'HV-201', 'timeout': 'HV-211'}.get(worst['verdict'], '')


def describe(label: str, results: Mapping[str, SuiteRow], suites: Mapping[str, gate_project.Suite]) -> str:
    deadlines = [suite for suite, row in results.items() if row['verdict'] in ('timeout', 'no_host')]
    brief = {suite: f'{suite} {required_text(row, "reason") if suite in deadlines else row["verdict"]}'
             for suite, row in results.items()}
    parts = [brief[suite] + (f' (log {Path(row.get("log") or "?").name})' if row['verdict'] != 'pass'
                             else ' on retry' if row.get('failed_first') else '') for suite, row in results.items()]
    if linux_skips := results.get('dashboard', SuiteRow(verdict='pass')).get('linux_only_skipped'):
        label += f' (dashboard: {linux_skips} Linux-only tests skipped)'
    skipped = ', '.join(sorted(suites.keys() - results.keys()))
    suffix = f'. Skipped {skipped} (not run for this diff)' if skipped else ''
    prefix = f'{label}: '
    for report in (parts, brief.values()):
        if len(detail := prefix + ', '.join(report) + suffix) <= STATUS_LIMIT:
            reason = outcome_reason(results)
            marked = f'{detail} [{reason}]'
            return marked if reason and len(marked) <= STATUS_LIMIT else detail
    essentials = [brief[suite] for suite in deadlines] or (f'{suite} {row["verdict"]}' for suite, row in results.items())
    return prefix + ', '.join(essentials) + suffix


def gate_key(target: Target) -> str:
    """State readers take selection to the end, so the tests digest comes first."""
    return (f'{target.side.name}:{tree_key(target.inputs)}'
            + (TESTS_KEY + target.tests.digest if target.tests else '')
            + ('' if target.selected is None else SELECTION_KEY + ','.join(sorted(target.selected))))


def selection_of(key: str | None) -> str:
    return (key or '').partition(SELECTION_KEY)[2]


def one_tests_row(results: dict[str, SuiteRow]) -> dict[str, SuiteRow]:
    jobs = [name for name in results if gate_project.TESTS_ID.match(name)]
    if not jobs:
        return results
    worst = min(jobs, key=lambda name: SUITE_RANK.get(str(results[name]['verdict']), -1))
    return {**{name: row for name, row in results.items() if name not in jobs}, 'tests': results[worst]}


def release_of(path: str | Path) -> str | None:
    with suppress(OSError):
        return str(Path(path).resolve())
    return None


def serve(interval: float, gates: Sequence[pr_gate_poll.PollGate] | None = None, wake_file: str | Path | None = None) -> int:
    """A release change or SIGTERM drains active gates before exiting."""
    with pr_gate_poll.Poll(interval, wake_file or STATE_DIR / 'wake', GH, log) as poll:
        receipt = os.environ.get('PR_GATE_RECEIPT') or None
        if not receipt and gates is None:
            log('PR_GATE_RECEIPT is not set. The gate will run checks without marking PRs ready to land.')
        gates = gates or ([Gate(slug=REPO_OVERRIDE, receipt=receipt)] if REPO_OVERRIDE else [Gate(slug=slug, receipt=receipt) for slug in REPOS] + [
            batch_wake.Watch(name, row, STATE_DIR, GH) for name, row in cast(Callable[[], dict[str, RepoRow]], site_config.enrolled)().items()
            if row['gate'] == 'own' and row['type'] == 'batch'])
        me = os.path.abspath(sys.argv[0])
        loaded = release_of(me)
        log(f'{CONTEXT} service started from {loaded}')
        while True:
            poll.sweep(gates)
            if release_of(me) != loaded or poll.wait():
                break
        log(('SIGTERM' if poll.stopping.is_set() else 'new release installed')
            + ': no new gate; waiting for the gates in flight')
        while any(gate.busy() for gate in gates):
            time.sleep(DRAIN_POLL_S)
        log('no gate in flight; exiting for a restart')
        return 0


def find(store: View, ref: str) -> tuple[str, PullRef | None]:
    posted = store.data['posted']
    if ref in posted:
        return ref, None
    matches = [sha for sha in posted if sha.startswith(ref)] if len(ref) >= 7 else []
    if len(matches) == 1:
        return matches[0], None
    if ref.isdigit():
        pr = cast(Pull, json.loads(subprocess.run([GH, 'api', f'repos/{SLUG}/pulls/{ref}'], capture_output=True, text=True,
                                       check=True).stdout))
        return pr['head']['sha'], pr['base']
    raise SystemExit('unknown PR or commit: ' + ref)


def report_status(store: View, rest: Sequence[str]) -> None:
    if rest:
        sha, base = find(store, rest[0])
        row = store.posted(sha)
        trees = trees_of((row or {}).get('key'))
        report: dict[str, object] = {'sha': sha, 'posted': row, 'suites': {key: result for key, result in store.data['suites'].items()
                                                        if suite_trees(key) == trees}}
        if base is not None:
            report['stale'] = not (row and row.get('base') == base['sha'] and row.get('base_ref') == base['ref'])
        print(json.dumps(report, indent=1))
    else:
        rows = sorted(store.data['posted'].items(), key=lambda item: item[1].get('at', ''))[-20:]
        for sha, row in rows:
            print(sha[:12], row.get('state'), row.get('at'), row.get('description'))


def main(argv: Sequence[str]) -> int:
    if not argv or argv[0] in ('-h', '--help'):
        print(__doc__)
        return 0
    os.environ['HOME'] = cast(Callable[[], str], site_config.gate_home)()      # gh, git and heavy inherit it; the unit file sets no HOME
    command, rest = argv[0], argv[1:]
    if REPO_OVERRIDE and REPO_OVERRIDE not in REPOS:
        raise SystemExit(f'unknown configured repository: {REPO_OVERRIDE}')
    if command == 'run':
        interval, wake_file = pr_gate_poll.options(rest, STATE_DIR / 'wake')
        return serve(interval, wake_file=wake_file)
    if command == 'tick':
        if rest and (len(rest) != 2 or rest[0] != '--pr' or not rest[1].isdigit() or int(rest[1]) < 1):
            raise SystemExit('usage: pr_gate.py tick [--pr N]')
        try:
            gate = Gate()
        except Busy as error:
            raise SystemExit(f'pr_gate.py tick: {error}. The service owns it: use `pr_gate.py rerun` instead.')
        gate.tick(wait=True, pr_number=int(rest[1]) if rest else None)
        return 0
    state_dir = state_for_repo(SLUG)
    store = View(state_dir / 'results.json')
    if command == 'status':
        report_status(store, rest)
        return 0
    if command == 'rerun':
        sha, _ = find(store, rest[0])
        (state_dir / 'rerun').mkdir(parents=True, exist_ok=True)
        (state_dir / 'rerun' / sha).write_text(now() + '\n')
        print('the next pass of the service runs ' + sha + ' again')
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
