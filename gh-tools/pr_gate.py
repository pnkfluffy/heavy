#!/usr/bin/python3
"""Required pre-merge checks for the enrolled repositories (site file `enrolled`, rows without gate "own").

Eligible same-repo PRs have an allowed author, a pinned repo ID and a verified push (gate_trust.py).
The gate posts pending for refused pushers. For eligible PRs it tests the merge and posts status on the head.

A repository gives its own gate: the gate checks of .ci/factory.json at the tip of the PR's base branch
(gate_project.py). The checks whose `when` matches the test merge diff run; a branch head runs them all. A PR also
runs the tests step (gate.tests): the test files that import or read a path of the diff, in up to
gate_tests.TEST_SHARDS Heavy jobs (gate_tests.py). Each suite runs in an archive of the tested tree, with the tip of
every other served branch in `.<side>-src`.
The gate caches results by tree. Trust, lane, retries and the status context are not in a project file.

usage: pr_gate.py run [--interval S]     the service loop (systemd/cr-pr-gate.service)
       pr_gate.py tick [--pr N]          one pass, waiting for gates; --pr skips settled same-branch PRs; refused
                                         while the service runs (one process owns the state folder)
       pr_gate.py status [PR|SHA]        what the service recorded; PR numbers include base freshness
       pr_gate.py rerun PR|SHA           request a gate on the current base (retry failed suites)

PR_GATE_REPO=owner/repo selects a repository. By default, the service runs all and CLI commands use the first.
"""
import batch_wake
import concurrent.futures
import datetime
import gate_flights
import gate_order
import gate_history
import gate_project
import gate_report
import gate_tests
import gate_trust
from gate_state import (Busy, PRBase, STATUS_LIMIT, Store, VERDICTS, View, forget, github_state, legacy_base_ref,
                        shown_row, suite_trees, trees_of, worst_verdict)
import itertools
import json
import math
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from statistics import median
from typing import NamedTuple, Optional
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'router'))
import gate_status  # noqa: E402
import site_config  # noqa: E402

CONTEXT = 'ci-cd/gate'
REPOS = site_config.gate_repos()
DEFAULT_REPO = next(iter(REPOS), '')
REPO_OVERRIDE = os.environ.get('PR_GATE_REPO', '').lower()
SLUG = REPO_OVERRIDE or DEFAULT_REPO
HOME = Path(site_config.REAL_HOME)
STATE_DIR = Path(os.environ.get('PR_GATE_STATE_DIR', HOME / '.local/share/cr-pr-gate'))
HEAVY = os.environ.get('PR_GATE_HEAVY', str(HOME / '.local/bin/heavy'))
GH = os.environ.get('PR_GATE_GH', 'gh')
COMMENTS = os.environ.get('PR_GATE_COMMENTS', '1') != '0'   # the failing output as one PR comment (gate_report.py)
HEAVY_QUEUE_STATE = HOME / '.local/share/compute-router/queue-state'
SUITE_DEADLINE_FLOOR_S = 3600    # replay: the slowest passing Heavy run in 30 h took 3394 s
SUITE_QUEUE_LIMIT_S = 7200      # allow capacity to recover before retrying with no host
SUITE_TERM_GRACE_S = 30
MAX_ATTEMPTS = 3
ERROR_REUSE_S = 900       # a suite error is reused this long; later gates of the same tree try again
INFRA_EXITS = {75, 98}     # Heavy: 75 refusal or no host, 98 infrastructure failure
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
TESTS_KEY = ' tests:'


class Target(NamedTuple):
    sha: str
    label: str
    side: gate_project.Side
    inputs: tuple                   # (folder of the work copy, tree): the tested tree at ".", then the companions
    selected: Optional[frozenset]   # suite ids; None runs every suite
    number: Optional[int] = None
    base: Optional[PRBase] = None
    tests: Optional[gate_tests.Plan] = None     # the tests step of a PR; None runs no test job
    asked: Optional[float] = None               # when the PR head was pushed, or the PR opened if that was later


def tree_key(inputs):
    return '+'.join(tree for _, tree in inputs)


def suite_key(suite, inputs):
    """A verdict answers for one command on these trees: the key names the trees, then a digest of everything that
    runs (argv with a test job's files, env, OS need, companion folders). A changed command is another run."""
    return suite.id + ':' + tree_key(inputs) + '#' + gate_tests.digest(
        [list(suite.argv), sorted(suite.env.items()), suite.os, [folder for folder, _ in inputs]])


def role_of(target):
    return HEAD if target.number is None else str(target.number)


def state_for_repo(slug):
    if slug == DEFAULT_REPO or slug not in REPOS:
        return STATE_DIR
    owner, repo = slug.split('/')
    return STATE_DIR / 'repos' / owner / repo


def now():
    return datetime.datetime.now(datetime.timezone.utc).astimezone().isoformat(timespec='seconds')


class SuiteRun(NamedTuple):
    returncode: Optional[int]
    host: Optional[str] = None
    run_s: Optional[float] = None


def heavy_state(pid, submitted):
    try:
        row = json.loads((HEAVY_QUEUE_STATE / f'{pid}.json').read_text())
        if row['pid'] == pid and float(row['queued_at']) >= submitted:
            return row
    except (OSError, ValueError, TypeError, KeyError):
        pass
    return {}


def run_graceful(argv, *, timeout, stop=None, **kwargs):
    submitted = time.time()
    queued = time.monotonic()
    host, started, stamp = None, None, None
    with subprocess.Popen(argv, **kwargs) as process:
        while process.poll() is None:
            row = heavy_state(process.pid, submitted)
            wall_start = row.get('started_at')
            if row.get('state') == 'running' and row.get('host') and isinstance(wall_start, (int, float)):
                if wall_start != stamp:
                    stamp, host = wall_start, row['host']
                    started = time.monotonic() - max(0.0, time.time() - stamp)
            elif row.get('state') == 'queued' and started is not None:
                host, started, stamp = None, None, None
                queued = time.monotonic()

            base, limit = (started, timeout) if started is not None else (queued, SUITE_QUEUE_LIMIT_S)
            remaining = base + limit - time.monotonic()
            # SIGTERM: heavy exits, which closes its CIQ lease and cancels a remote job (router/heavy.py main)
            if (remaining <= 0 or stop is not None and stop.is_set()) and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=SUITE_TERM_GRACE_S)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                return SuiteRun(None, host, timeout if host else None)
            try:
                process.wait(timeout=max(0, min(remaining, 0.25)))
            except subprocess.TimeoutExpired:
                continue
        return SuiteRun(process.returncode, host, time.monotonic() - started if started is not None else None)


def log(message):
    print(now() + ' ' + message, flush=True)


class Gate:
    def __init__(self, store=None, runner=subprocess.run, state_dir=None, *, slug=None, origin=None,
                 suite_runner=None):
        self.slug = SLUG if slug is None else slug
        self.origin = origin or f'https://github.com/{self.slug}.git'
        self.row = REPOS.get(self.slug)
        self.sides = {}         # served branch -> gate_project.Side, read at the branch tips of the last pass
        self.side_cache = {}    # (branch, commit) -> (Side or None, problem or None)
        self.plans = {}         # (base commit, test merge tree) -> gate_tests.Plan of the PRs of the last pass
        self.pushers = gate_trust.Pushers(self.gh, self.slug, site_config.pushers())
        self.state_dir = Path(state_dir) if state_dir is not None else state_for_repo(self.slug)
        self.mirror = self.state_dir / 'mirror.git'
        self.logs = self.state_dir / 'logs'
        self.wake = batch_wake.Wake(self.state_dir / 'batch.request')    # systemd/heavy-merge-batch.path
        self.store = store or Store(self.state_dir / 'results.json')
        self.live_roles = {}    # sha -> {role: label} of the targets of the last pass; their worst is the status
        self.repaired = {}      # sha -> monotonic time of its next GitHub status check (repair)
        self.run_cmd = runner
        self.run_suite_cmd = suite_runner or (run_graceful if runner is subprocess.run else runner)
        # the sizes of the hosts that ran the checks, for the history line; a gate with a test runner has no hosts
        self.host_sizes = host_sizes if runner is subprocess.run else dict
        self.rerun_at = {}      # sha -> when its rerun was asked for, until its verdict
        self.lock = threading.Lock()
        self.suite_futures = {}
        self.target_waits = {}  # (sha, role) -> gate_flights.Waits of its newest gate
        self.pr_bases = {}  # (PR number, head) -> (base branch, generation)
        self.generations = itertools.count(1)   # never reused: a stale gate can never match a later PR base
        self.status_locks = {}
        self.head_runs = {}
        self.in_flight = {}
        self.stops = {}     # suite run in flight -> its stop Event
        self.waits = set()  # gate_flights.Waits of every gate in flight, registered before its thread starts
        self.suite_pool, self.target_pool, self.head_target_pool, self.head_suite_pool = gate_order.pools(
            SUITE_WORKERS, TARGET_WORKERS)

    def git(self, *args, check=True, text=True):
        result = self.run_cmd(['git', '--git-dir', str(self.mirror), *args], capture_output=True, text=text,
                              timeout=300)
        if check and result.returncode != 0:
            error = result.stderr.decode(errors='replace') if not text else result.stderr
            raise RuntimeError('git ' + ' '.join(args[:2]) + ': ' + (error or '').strip()[-300:])
        if result.returncode != 0:
            return None
        return (result.stdout or '').strip() if text else result.stdout or b''

    def gh(self, *args):
        result = self.run_cmd([GH, 'api', *args], capture_output=True, text=True, timeout=120)
        if result.returncode != 0:
            raise RuntimeError('gh api ' + args[-1 if args[0] != '-X' else 2] + ': ' + (result.stderr or '').strip()[-300:])
        return json.loads(result.stdout) if (result.stdout or '').strip() else None

    def close(self):
        self.store.close()

    def status_lock(self, sha):
        return self.status_locks.setdefault(sha, threading.RLock())

    def role_row(self, sha, role):
        rows = self.store.roles(sha)
        return (rows.get(role) if rows is not None else self.store.posted(sha)) or {}

    def record(self, sha, role, row, *, github=True, pusher_skip=False):
        """Store the row of one role of sha; GitHub shows the worst over its live roles, an unfinished one as pending."""
        with self.status_lock(sha):
            rows = self.store.roles(sha) or {}
            rows[role] = row
            shown = self.shown(sha, rows, role)
            if github:
                self.publish(sha, shown)
            self.store.set_role(sha, role, row, shown, pusher_skip=pusher_skip)

    def shown(self, sha, rows, role=None, *, unfinished=True):
        """The worst row over the live roles of sha (and `role`); an unfinished one is pending unless `unfinished`=False."""
        with self.lock:
            live = dict(self.live_roles.get(sha, {}))
        if role is not None:
            live.setdefault(role, None)
        if not unfinished:
            live = {name: label for name, label in live.items() if name in rows}
        return shown_row([rows.get(name) or {'key': None, 'state': 'pending', 'at': now(),
                                             'description': f'{label}: waiting for its gate'}
                          for name, label in sorted(live.items())]) if live else None

    def resync(self, shas):
        """After a pass changed the live roles (a PR closed, a role joined): post each commit whose worst row changed."""
        for sha in shas:
            with self.status_lock(sha):
                rows, posted = self.store.roles(sha), self.store.posted(sha) or {}
                shown = self.shown(sha, rows, unfinished=False) if rows else None
                if shown and (github_state(shown), shown['description']) != (
                        posted.get('state') and github_state(posted), posted.get('description')):
                    self.publish(sha, shown)
                    self.store.set_shown(sha, shown)

    def publish(self, sha, shown):
        state = github_state(shown)
        self.gh('-X', 'POST', f'repos/{self.slug}/statuses/{sha}', '-f', 'state=' + state, '-f',
                'context=' + CONTEXT, '-f', 'description=' + shown['description'])
        self.wake.posted(sha, state)
        self.repaired.pop(sha, None)    # read GitHub's newest status on the next pass
        log(f'{self.slug} {sha[:12]} {state}: {shown["description"]}')

    def repair(self):
        """Post the status of a live commit again when GitHub's newest ci-cd/gate says something else: any account with
        write access can post that context, and branch protection reads the newest one."""
        publisher, clock = site_config.gate_publisher(), time.monotonic()
        with self.lock:
            busy = {sha for (sha, _), waits in self.target_waits.items() if not waits.done()}
            due = [sha for sha in self.live_roles if sha not in busy and clock >= self.repaired.get(sha, 0)]
        for sha in due:
            with self.status_lock(sha):
                rows = self.store.roles(sha)
                shown = self.shown(sha, rows) if rows else self.store.posted(sha)
                try:
                    newest = gate_status.newest(self.gh(f'repos/{self.slug}/commits/{sha}/statuses?per_page=100') or [])
                    if shown and (newest is None or (newest.get('state'), newest.get('description'))
                                  != (github_state(shown), shown['description'])):
                        log(f'{self.slug} {sha[:12]}: GitHub shows another ci-cd/gate; posting the gate verdict again')
                        self.publish(sha, shown)
                    elif shown and not gate_status.posted_by(newest, publisher):
                        log(f'ERROR: {self.slug} {sha[:12]}: the gate posts as {newest.get("creator")!r}, not the site '
                            f'gate_publisher {publisher!r}: deploy.py and the merge batch do not count it')
                except (OSError, RuntimeError, subprocess.SubprocessError, ValueError) as error:
                    log(f'{self.slug} {sha[:12]} status repair failed: {error}')
            self.repaired[sha] = clock + REPAIR_S

    def post(self, sha, state, detail, key, *, role=HEAD, base=None, retry_at=None, pusher_skip=False):
        with self.status_lock(sha):
            if base and self.pr_bases.get((base.number, sha)) != (base.ref, base.generation):
                return             # A retarget superseded this PR gate.
            description = detail[:STATUS_LIMIT]
            role = str(base.number) if base else role
            before = self.role_row(sha, role)
            already_pending = (base and state == 'pending' and key is not None and before.get('key') is None
                               and before.get('state') == state and before.get('base') == base.sha
                               and before.get('base_ref') == base.ref and before.get('description') == description)
            row = {'key': key, 'state': state, 'description': description, 'at': now(), 'base': base.sha if base else None}
            if base:
                row.update(base_ref=base.ref, pr_number=base.number)
            if retry_at is not None:
                row['retry_at'] = retry_at
            self.record(sha, role, row, github=not already_pending, pusher_skip=pusher_skip)

    def ensure_mirror(self):
        if not (self.mirror / 'HEAD').exists():
            self.mirror.parent.mkdir(parents=True, exist_ok=True)
            self.run_cmd(['git', 'init', '--bare', '-q', str(self.mirror)], check=True, timeout=60)

    def tree(self, commit):
        return self.git('rev-parse', commit + '^{tree}')

    def side_at(self, branch, commit):
        """(Side, None) when the project file at `commit` is this project's valid version 2 file for `branch`."""
        key = (branch, commit)
        if key not in self.side_cache:
            self.side_cache[key] = found = gate_project.load(self.mirror, commit, self.row['project'], branch)
            if found[1]:
                log(f'{self.slug} {branch} {commit[:12]}: no gate from its project file: {found[1]["message"]}')
        return self.side_cache[key]

    def serve(self, heads):
        """Read the side of every verified branch tip, the landing branch first, so it keeps its side name; return the
        branches whose tip still has a version 1 file."""
        self.side_cache = {key: found for key, found in self.side_cache.items() if key in set(heads.items())}
        self.sides, old = {}, set()
        for branch, commit in heads.items():
            side, problem = self.side_at(branch, commit)
            if side is None:
                if problem['message'] == gate_project.VERSION_1:
                    old.add(branch)
            elif side.name in {other.name for other in self.sides.values()}:
                log(f'{self.slug} {branch}: its first gate check {side.name!r} already names another branch')
            else:
                self.sides[branch] = side
        return old

    def changed_paths(self, base_tree, merge_tree):
        """The paths of the test merge diff, or None (every file) when Git cannot give them."""
        try:
            diff = self.git('diff-tree', '--name-only', '--no-renames', '-r', '-z', base_tree, merge_tree,
                            check=False, text=False)
        except (OSError, subprocess.SubprocessError):
            return None
        if not diff or not diff.endswith(b'\0'):
            return None
        return os.fsdecode(diff).split('\0')[:-1]

    def tests_plan(self, known, tests, base, merge_tree, paths):
        """The tests step of one test merge. A pass reads each merge once: a later pass takes the plan from `known`."""
        key = (base, merge_tree)
        if key not in self.plans:
            self.plans[key] = known.get(key) or gate_tests.plan(
                tests, gate_tests.tree_files(self.git, merge_tree), paths,
                lambda blobs: gate_tests.cat_file(self.run_cmd, self.mirror, blobs), self.store.test_seconds())
        return self.plans[key]

    def eligible_prs(self, repo_id, authors, pr_number, branches):
        prs = []
        page = 1
        while True:
            batch = self.gh(f'repos/{self.slug}/pulls?state=open&per_page=100&page={page}')
            for pr in batch:
                if pr_number is not None and pr['number'] != pr_number:
                    continue
                base, head = pr.get('base') or {}, pr.get('head') or {}
                author = (pr.get('user') or {}).get('login')
                if base.get('ref') not in branches:
                    reason = f'base branch {base.get("ref")!r} is not a branch that the gate serves'
                elif (base.get('repo') or {}).get('id') != repo_id:
                    reason = 'base repository does not match the configured repository'
                elif (head.get('repo') or {}).get('id') != repo_id:
                    reason = 'head repository differs from the base repository or is unavailable'
                elif not isinstance(author, str) or author.lower() not in authors:
                    reason = f'author {author!r} is not in the allow-list'
                else:
                    sha = head.get('sha')
                    reason = self.pushers.refusal(head.get('ref'), sha)
                    if reason:
                        self.post_pusher_skip(sha)
                if reason is None:
                    prs.append(pr)
                    continue
                log(f'skip {self.slug} PR #{pr["number"]}: {reason}')
            if len(batch) < 100:
                return prs
            page += 1

    def post_pusher_skip(self, sha):
        if not isinstance(sha, str) or not re.fullmatch('[0-9a-f]{40}', sha) or sha in self.store.pusher_pending:
            return
        try:
            self.post(sha, 'pending', 'Waiting for a verified push by an allowed account', 'pusher-skip:' + sha,
                      role='pusher', pusher_skip=True)
        except (OSError, RuntimeError, subprocess.SubprocessError, ValueError) as error:
            log(f'{self.slug} {sha[:12]} pending status failed: {error}')

    def pr_status(self, number, head, branch, sha):
        with self.status_lock(head):
            posted = self.role_row(head, str(number))
            detail = posted.get('description') or ''
            state = posted.get('state')
            is_pr = posted.get('pr_number') == number or ('pr_number' not in posted and (
                re.search(rf'(?:^|\. )PR {number}[: ]', detail) or detail.startswith('merge conflict with ')))
            recorded = (posted.get('base_ref') or legacy_base_ref(
                posted, {name: side.name for name, side in self.sides.items()})) if is_pr else None
            previous, generation = self.pr_bases.get((number, head), (recorded, None))
            if generation is None or previous != branch:
                generation = next(self.generations)
            base = PRBase(number, branch, sha, generation)
            self.pr_bases[number, head] = (branch, generation)
            final = state in FINAL or state == 'rechecking'
            if (previous is not None and previous != branch) or (
                    is_pr and recorded != branch and (final or recorded is not None)):
                self.post(head, 'pending', f'PR {number}: suites running in Heavy', None, base=base)
                return base, self.role_row(head, str(number)), False
            if not final or not is_pr:
                return base, posted, False
            if state == 'rechecking':
                self.record(head, str(number), dict(posted, state='success', key=None, base_ref=branch, pr_number=number,
                                                    base=posted.get('base') if posted.get('base_ref') else None),
                            github=False)
            return base, posted, True

    def targets(self, pr_number=None):
        """Every branch head and open PR that the gate tests in this pass."""
        if self.row is None:
            log(f'skip repository {self.slug}: not enrolled for this gate')
            return []
        repo_id = self.row['repo_id']
        if refusal := gate_trust.repo_refusal(self.slug, repo_id, self.gh(f'repos/{self.slug}') or {}):
            log(f'ERROR: skip repository {self.slug}: {refusal}; no fetch and no status')
            return []
        # The enrollment names the served branches, the landing branch first. GitHub's branch protection does not:
        # whoever can push a branch that a protection rule matches must not run code on the gate lane.
        branches = list(dict.fromkeys([self.row['branch'], *self.row.get('gate_branches', ())]))
        prs = self.eligible_prs(repo_id, self.pushers.allowed, pr_number, branches)
        if pr_number is not None and not prs:
            raise RuntimeError(f'{self.slug} PR #{pr_number} is not an eligible open PR')
        self.ensure_mirror()
        specs = ['+refs/heads/%s:refs/heads/%s' % (name, name) for name in branches]
        specs += ['+refs/pull/%d/head:refs/pull/%d/head' % (pr['number'], pr['number']) for pr in prs]
        self.git('fetch', '-q', '--no-tags', self.origin, *specs)
        if pr_number is None:
            listed = {(pr['number'], pr['head']['sha']) for pr in prs}
            self.pr_bases = {key: value for key, value in self.pr_bases.items() if key in listed}
        heads = {name: self.git('rev-parse', 'refs/heads/' + name) for name in branches}
        old = self.serve({name: tip for name, tip in heads.items() if not self.branch_refusal(name, tip)})
        landing = self.sides.get(self.row['branch'])
        if pr_number is None and landing is not None and landing.cfg.get('batch', {}).get('suites'):
            self.wake.seen(heads[self.row['branch']], prs)
        tips = {side.name: self.tree(heads[name]) for name, side in self.sides.items()}

        def inputs(side, tree):
            return (('.', tree), *((f'.{name}-src', tip) for name, tip in sorted(tips.items()) if name != side.name))

        out = ([Target(heads[name], name, side, inputs(side, tips[side.name]), None) for name, side in self.sides.items()]
               if pr_number is None else [])
        known = self.plans
        if pr_number is None:
            self.plans = {}
        listed = []         # (head, role, label) of every PR of a served base in this pass
        for pr in sorted(prs, key=lambda row: row.get('updated_at') or '', reverse=True):
            number, head, branch = pr['number'], pr['head']['sha'], pr['base']['ref']
            if branch not in self.sides and branch not in old:
                continue
            listed.append((head, str(number), 'PR %d' % number))
            base, posted, settled = self.pr_status(number, head, branch, heads[branch])
            if settled:
                continue
            conflict = f'merge conflict with {branch}; update the PR'
            if self.git('cat-file', '-e', head + '^{commit}', check=False) is None:
                continue                    # pushed after the fetch: the next pass has it
            # GitHub's refs/pull/N/merge can lag a base move. Build the current test merge here.
            merged = self.run_cmd(['git', '--git-dir', str(self.mirror), 'merge-tree', '--write-tree', base.sha, head],
                                  capture_output=True, text=True, timeout=300)
            if merged.returncode != 0:
                if merged.returncode == 1:
                    key = 'conflict:' + head + ':' + base.sha
                    if posted.get('key') != key or posted.get('description') != conflict:
                        self.post(head, 'failure', conflict, key, base=base)
                continue
            merge_tree = merged.stdout.split()[0]
            side, label = self.sides.get(branch), 'PR %d' % number
            if side is None:
                # The one path from version 1: the PR that brings the version 2 file gates itself by that file.
                side, _ = self.side_at(branch, head)
                if side is None or side.name in tips:
                    key = 'version-1:' + head + ':' + base.sha
                    if posted.get('key') != key:
                        self.post(head, 'failure', gate_project.VERSION_1, key, base=base)
                    continue
                label += ' (bootstrap: base has version 1)'
            paths = self.changed_paths(self.tree(base.sha), merge_tree)
            checks, tests = gate_project.selected(side, paths)
            planned = self.tests_plan(known, side.tests, base.sha, merge_tree, paths) if tests else None
            asked = max((at for at in (self.pushers.pushed_at.get(head), gate_trust.epoch(pr.get('created_at')))
                         if at is not None), default=None)
            out.append(Target(head, label, side, inputs(side, merge_tree), checks, number, base, planned, asked))
        self.set_live(out, listed, whole=pr_number is None)
        return out

    def set_live(self, targets, listed, whole):
        """Swap in the live roles of this pass at once: the branch heads, and each PR with a row or a gate now."""
        live = {}
        for target in targets:
            live.setdefault(target.sha, {})[role_of(target)] = target.label
        for head, role, label in listed:
            if self.role_row(head, role):
                live.setdefault(head, {})[role] = label
        with self.lock:
            if whole:
                changed, self.live_roles = set(self.live_roles) | set(live), live
            else:
                changed = set(live)
                for sha, roles in live.items():
                    self.live_roles.setdefault(sha, {}).update(roles)
        self.resync(changed)

    def branch_refusal(self, branch, tip):
        """Why the gate must not serve this branch tip: the same exact-sha pusher check as a PR head."""
        reason = self.pushers.refusal(branch, tip)
        if reason:
            log(f'skip {self.slug} branch {branch} {tip[:12]}: {reason}')
            self.post_pusher_skip(tip)
        return reason

    def suite_future(self, suite, inputs, pr_number, superseded=None, *, revert=False, waits=None):
        key = suite_key(suite, inputs)
        head_pool = pr_number is None or revert
        with self.lock:
            if waits is not None:
                waits.flights.add(key)
            if running := self.in_flight.get(key):
                return running
            future = self.suite_futures.get(key)
            # Only the head that owns a queued future can cancel it.
            if superseded is not None:
                if future is not None and future.running():
                    return future
                return self.head_suite_pool.submit(self.run_suite, suite, inputs, pr_number, superseded)
            # a head or exact revert does not wait for a queued PR run; run_suite keeps it to one Heavy run
            if future is None or future.done() or (head_pool and not future.running()):
                pool = self.head_suite_pool if head_pool else self.suite_pool
                future = pool.submit(self.run_suite, suite, inputs, pr_number)
                self.suite_futures[key] = future
            return future

    def run_suite(self, suite, inputs, pr_number=None, superseded=None):
        """One Heavy run per suite and trees at a time. Waiting callers receive the same result."""
        key = suite_key(suite, inputs)
        with self.lock:
            if superseded is not None and superseded.done():
                return
            running = self.in_flight.get(key)
            if running is None:
                pending = self.in_flight[key] = concurrent.futures.Future()
                pending.set_running_or_notify_cancel()
                stop = self.stops[key] = threading.Event()
        if running is not None:
            return running.result()
        try:
            try:
                result = self.run_suite_once(suite, inputs, pr_number, stop)
            except Exception as error:
                result = {'verdict': 'error', 'reason': 'gate: ' + str(error)[:200], 'epoch': time.time()}
                self.store.set_suite(key, result)
        except BaseException as error:
            pending.set_exception(error)
            raise
        else:
            pending.set_result(result)
            return result
        finally:
            with self.lock:
                if self.in_flight.get(key) is pending:     # stop_stale drops a stopped run at once
                    del self.in_flight[key], self.stops[key]

    def run_suite_once(self, suite, inputs, pr_number, stop=None):
        key = suite_key(suite, inputs)
        known = self.store.suite(key)
        if known and (known.get('verdict') in ('pass', 'fail')
                      or time.time() - known.get('epoch', 0) < ERROR_REUSE_S):
            return known
        attempts, result, failed, timeouts = 0, None, [], 0
        while attempts < MAX_ATTEMPTS:
            attempts += 1
            result = self.heavy(suite, inputs, attempts, pr_number, stop=stop)
            if result['verdict'] == 'stopped':
                return result
            result['attempts'] = attempts
            if result['verdict'] == 'timeout':
                timeouts += 1
                if timeouts > 1:
                    break
                log(f'{key[:20]} attempt {attempts}: {result["reason"]}; running it once more')
                continue
            if result['verdict'] == 'fail' and len(failed) < FAIL_RETRIES:
                failed.append(result['log'])
                log(f'{key[:20]} attempt {attempts} failed; running it once more')
                continue
            if result['verdict'] not in ('no_host', 'error'):
                break
            log(f'{key[:20]} attempt {attempts}: {result["reason"]}')
        if failed:
            result['failed_first'] = failed
        result['epoch'] = time.time()
        self.store.set_suite(key, result)
        return result

    def submission_env(self, pr_number):
        """The heavy client's own env: the gate's, never a project file's (its env goes to the placed job only)."""
        env = {**os.environ, 'COMPUTE_PRIORITY': 'preland', 'HEAVY_GATE_REPO': self.slug}
        if pr_number is None:
            env.pop('HEAVY_GATE_PR', None)
        else:
            env['HEAVY_GATE_PR'] = str(pr_number)
        return env

    def heavy(self, suite, inputs, attempt, pr_number=None, stop=None):
        self.logs.mkdir(parents=True, exist_ok=True)
        stamp = datetime.datetime.now().strftime('%Y%m%dT%H%M%S')
        # the companions are in the name: the same suite and tree can run at once with another companion tip
        trees, short = tree_key(inputs), inputs[0][1][:12] + ''.join('.' + tree[:7] for _, tree in inputs[1:])
        log_path = self.logs / f'{stamp}-{suite.id}-{short}-a{attempt}.log'
        (self.state_dir / 'work').mkdir(parents=True, exist_ok=True)
        work = Path(tempfile.mkdtemp(prefix=f'{suite.id}-{short}-', dir=str(self.state_dir / 'work')))
        started = time.time()
        try:
            for folder, tree in inputs:
                target = work / folder
                target.mkdir(parents=True, exist_ok=True)
                archive = subprocess.Popen(['git', '--git-dir', str(self.mirror), 'archive', tree], stdout=subprocess.PIPE)
                subprocess.run(['tar', '-x', '-C', str(target)], stdin=archive.stdout, check=True, timeout=300)
                archive.stdout.close()
                if archive.wait(timeout=60) != 0:
                    raise RuntimeError('git archive failed')
            job_env = [flag for name, value in sorted(suite.env.items()) for flag in ('-e', name + '=' + value)]
            argv = [HEAVY, *PLACEMENT, '--task', 'cr-pr-gate-' + ('tests' if suite.files else suite.id),
                    *(['--os', suite.os] if suite.os else []), *job_env, '--', *suite.argv]
            env = self.submission_env(pr_number)
            with open(log_path, 'w') as out:
                out.write(f'# {CONTEXT} {suite.id} tree {trees} attempt {attempt}\n# cwd archive of the tree; '
                          + ' '.join(argv) + '\n')
                out.flush()
                deadline = self.suite_deadline(suite)
                result = self.run_suite_cmd(argv, cwd=str(work), env=env, stdout=out, stderr=subprocess.STDOUT,
                                            timeout=deadline, stop=stop)
                code, host, run_s = result.returncode, getattr(result, 'host', None), getattr(result, 'run_s', None)
                if stop is not None and stop.is_set():
                    out.write(f'\n# {CONTEXT} {suite.id}: no open PR target waits for this run; the heavy client was ended\n')
                    return {'verdict': 'stopped', 'log': str(log_path)}
                if code is None:
                    reason = f'timeout after {deadline} s on {host}' if host else 'no host'
                    out.write(f'\n# {CONTEXT} {suite.id}: {reason}; the heavy client was ended\n')
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            return {'verdict': 'error', 'reason': 'setup: ' + str(error)[:200], 'log': str(log_path), 'at': now()}
        finally:
            shutil.rmtree(work, ignore_errors=True)    # a git archive of the tree; regenerable
        seconds = round(time.time() - started)
        job = job_id(log_path)
        row = {'log': str(log_path), 'job': job, 'seconds': seconds, 'at': now(), 'exit': code}
        if run_s is not None:
            row.update(host=host, run_s=round(run_s, 2))
        if suite.id == 'dashboard':
            with log_path.open(errors='replace') as log:
                skipped = sum(line.startswith('test_') and line.rstrip().endswith(" ... skipped 'Linux Chromium paths'")
                              for line in log)
            if skipped:
                row['linux_only_skipped'] = skipped
        if suite.files:
            self.store.add_test_seconds(gate_tests.timings(log_path.read_text(errors='replace'), suite.files))
        if host and suite.os:
            row['host_class'] = suite.os
        if code is None:
            row.update(verdict='timeout' if host else 'no_host', reason=reason)
        elif code in INFRA_EXITS:
            row.update(verdict='error', reason=f'heavy infrastructure exit {code}')
        else:
            row.update(verdict='pass' if code == 0 else 'fail', reason=f'exit {code}')
        return row

    def suite_deadline(self, suite):
        with self.store.lock:
            runs = sorted((row.get('epoch', 0), row['run_s']) for key, row in self.store.data['suites'].items()
                          if key.split(':', 1)[0] == suite.id and row.get('verdict') == 'pass'
                          and isinstance(row.get('run_s'), (int, float)))
        recent = [seconds for _, seconds in runs[-20:]]
        return max(SUITE_DEADLINE_FLOOR_S, math.ceil(3 * median(recent))) if recent else SUITE_DEADLINE_FLOOR_S

    def gate(self, target, superseded=None, *, revert=False, waits=None):
        """Run the selected suites and report one verdict."""
        sha, label, side, base, selected = target.sha, target.label, target.side, target.base, target.selected
        if base and self.pr_bases.get((base.number, sha)) != (base.ref, base.generation):
            return 'pending'
        key = gate_key(target)
        if target.tests and (refused := gate_tests.refusal(target.tests)):
            self.post(sha, 'failure', f'{label}: {refused}', key, base=base)
            return 'failure'
        role = role_of(target)
        before = self.role_row(sha, role)
        # The first verdict of a head counts from its push, or from the rerun asked for it. A later one (a tip
        # checked again, a PR moved to another base branch) has no such moment, and its history line has no wait.
        asked = None
        if before.get('state') not in FINAL and before.get('state') != 'rechecking':
            asked = max((at for at in (target.asked, self.rerun_at.get(sha)) if at is not None), default=None)
        rechecking = (target.number is None and before.get('state') in ('success', 'rechecking')
                      and selection_of(before.get('key')) == selection_of(key))
        if rechecking:
            self.record(sha, role, dict(before, key=key, state='rechecking'), github=False)
            log(f'{self.slug} {sha[:12]} rechecking {label} on the new base; the green status stays')
        else:
            self.post(sha, 'pending', f'{label}: suites running in Heavy', key, base=base)
        results = {}
        suites = [suite for suite in side.suites.values() if selected is None or suite.id in selected]
        if target.tests:
            suites += [side.tests.suite(number, files) for number, files in enumerate(target.tests.shards, 1)]
            if target.tests.full:
                label += f' (every test: {target.tests.full})'
        started = time.time()
        queued = [(suite.id, self.suite_future(suite, target.inputs, target.number, superseded, revert=revert, waits=waits))
                  for suite in suites]
        if waits is not None:
            waits.ready = True
            self.stop_stale()
        for suite, future in queued:
            if superseded is not None:
                concurrent.futures.wait((future, superseded), return_when=concurrent.futures.FIRST_COMPLETED)
                if superseded.done():
                    break
            try:
                results[suite] = future.result()
            except Exception as error:      # a bug here must not leave the status pending forever
                results[suite] = {'verdict': 'error', 'reason': 'gate: ' + str(error)[:200]}
        if superseded is not None and superseded.done():
            for _, future in queued:
                future.cancel()
            self.post(sha, 'error', f'{label}: superseded by {superseded.result()}', 'superseded:' + key)
            return 'error'
        if target.tests:
            results = one_tests_row(results)
        worst = worst_verdict(results.values())
        state = {'pass': 'success', 'fail': 'failure', 'no_host': 'pending'}.get(worst, 'error')
        retry_at = time.time() + ERROR_REUSE_S if worst == 'no_host' else None
        parts, brief_parts, deadline_parts = [], [], []
        for suite, row in results.items():
            part = f'{suite} {row["verdict"]}'
            if row['verdict'] in ('timeout', 'no_host'):
                part = f'{suite} {row["reason"]}'
                deadline_parts.append(part)
            brief_parts.append(part)
            if row.get('verdict') == 'pass' and row.get('failed_first'):
                part += ' on retry'
            if row.get('verdict') != 'pass':
                part += f' (log {Path(row.get("log") or "?").name})'
            parts.append(part)
        if linux_skips := results.get('dashboard', {}).get('linux_only_skipped'):
            label += f' (dashboard: {linux_skips} Linux-only tests skipped)'
        skipped = ''
        if names := ', '.join(sorted(side.suites.keys() - results.keys())):
            skipped = f'. Skipped {names} (not run for this diff)'
        for report in (parts, brief_parts, deadline_parts or [f'{suite} {row["verdict"]}' for suite, row in results.items()]):
            detail = f'{label}: ' + ', '.join(report) + skipped
            if len(detail) <= STATUS_LIMIT:
                break
        detail = gate_report.with_code(gate_report.outcome(results), detail, STATUS_LIMIT)
        if target.number is not None and state != 'pending':
            self.report(target, results, state)
        if state != 'pending':
            self.rerun_at.pop(sha, None)
            try:
                gate_history.append(self.state_dir, gate_history.entry(target.label, target.number, sha, state,
                                                                       results, started, hosts=self.host_sizes(),
                                                                       asked=asked))
            except (OSError, ValueError, TypeError) as error:   # the page's history never blocks a verdict
                log(f'{self.slug} {sha[:12]} gate history: {error}')
        if rechecking and state == 'pending':
            self.record(sha, role, dict(before, key=key, state='rechecking', retry_at=retry_at, at=now()), github=False)
        elif rechecking and state == 'success' and before.get('description') == detail[:STATUS_LIMIT]:
            self.record(sha, role, dict(before, key=key, state='success', retry_at=0, at=now()), github=False)
        else:
            self.post(sha, state, detail, key, base=base, retry_at=retry_at)
        return state

    def report(self, target, results, state):
        """Keep the PR's one gate comment in step with this verdict: the failing output, or passed once it was red.
        A comment that fails to post is logged; the status never waits for it."""
        base = target.base
        if not COMMENTS or (base and self.pr_bases.get((base.number, target.sha)) != (base.ref, base.generation)):
            return
        try:
            body = (gate_report.comment_body(target.label, target.sha, results) if state != 'success'
                    else gate_report.green_body(target.label, target.sha))
            if body is None:
                return
            found = self.gate_comment(target.number)
            if found is None and state == 'success':
                return      # a PR that was never red gets no comment
            if found is None:
                self.gh('-X', 'POST', f'repos/{self.slug}/issues/{target.number}/comments', '-f', 'body=' + body)
            elif found.get('body') != body:
                self.gh('-X', 'PATCH', f'repos/{self.slug}/issues/comments/{found["id"]}', '-f', 'body=' + body)
        except (OSError, RuntimeError, subprocess.SubprocessError, ValueError) as error:
            log(f'{self.slug} PR {target.number}: gate comment failed: {error}')

    def gate_comment(self, number):
        """The gate's own comment on PR `number` (MARKER, posted by the gate's login), or None."""
        publisher = site_config.gate_publisher()
        for page in range(1, 11):
            rows = self.gh(f'repos/{self.slug}/issues/{number}/comments?per_page=100&page={page}') or []
            for row in rows:
                author = (row.get('user') or {}).get('login')
                if (row.get('body') or '').startswith(gate_report.MARKER) and (not publisher or author == publisher):
                    return row
            if len(rows) < 100:
                return None
        return None

    def needs_gate(self, target):
        posted = self.role_row(target.sha, role_of(target))
        if not posted or posted.get('key') != gate_key(target):
            return True
        return posted.get('state') not in FINAL and time.time() >= posted.get('retry_at', 0)

    def take_reruns(self):
        """`pr_gate.py rerun` drops a file in rerun/; the service owns results.json and applies it here."""
        folder = self.state_dir / 'rerun'
        for request in sorted(folder.glob('*')) if folder.is_dir() else []:
            sha = request.name
            with self.lock:
                if any(key[0] == sha and not waits.done() for key, waits in self.target_waits.items()):
                    continue
            forget(self.store, sha)
            try:
                self.rerun_at[sha] = request.stat().st_mtime
            except OSError:
                pass
            request.unlink()        # a request marker that this service wrote nothing else into
            log(sha[:12] + ' rerun requested')

    def tick(self, wait=False, pr_number=None):
        if pr_number is None:
            self.take_reruns()
        started = []
        for target in self.targets(pr_number):
            sha, number = target.sha, target.number
            superseded = None
            with self.lock:
                if number is None:
                    old_sha, superseded = self.head_runs.get(target.label, (None, None))
                    if old_sha != sha:
                        if superseded is not None:
                            superseded.set_result(sha)
                        superseded = concurrent.futures.Future()
                        self.head_runs[target.label] = (sha, superseded)
                running = self.target_waits.get((sha, role_of(target)))
                if running is not None and not running.done() and not running.stale(self.pr_bases):
                    continue
            if not self.needs_gate(target):
                continue
            revert = number is not None and gate_order.reverted(self.git, target.base.ref, sha, target.inputs[0][1])
            if revert:
                log(f'{sha[:12]} reverts {revert[:12]} on {target.base.ref} exactly: it runs before PR work')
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
        if wait:
            for future in started:
                future.result()
        return len(started)

    def stop_stale(self):
        with self.lock:
            self.waits = {waits for waits in self.waits if not waits.done()}
            for flight in gate_flights.stoppable(self.waits, self.pr_bases):
                if (queued := self.suite_futures.pop(flight, None)) is not None:
                    queued.cancel()
                if (stop := self.stops.pop(flight, None)) is not None:
                    stop.set()
                    del self.in_flight[flight]

    def busy(self):
        with self.lock:
            return bool(self.in_flight) or any(not waits.done() for waits in self.target_waits.values())


def gate_key(target):
    """Distinguish a partial PR verdict, and the test files of a PR, from the full verdict for the same trees.
    The readers of results.json (dashboard/factory/job_identity.py, pipeline/engine/history.py) split the part
    before the selection at spaces and take the selection to the end, so the tests step is before it."""
    return (f'{target.side.name}:{tree_key(target.inputs)}'
            + (TESTS_KEY + target.tests.digest if target.tests else '')
            + ('' if target.selected is None else SELECTION_KEY + ','.join(sorted(target.selected))))


def selection_of(key):
    return (key or '').partition(SELECTION_KEY)[2]


def one_tests_row(results):
    """The suite results of a gate with a tests step, with one `tests` row for its jobs: the worst job."""
    jobs = [name for name in results if gate_project.TESTS_ID.match(name)]
    if not jobs:
        return results
    worst = min(jobs, key=lambda name: VERDICTS.index(results[name]['verdict']) if results[name]['verdict'] in VERDICTS
                else -1)      # a verdict the gate does not know is the worst
    return {**{name: row for name, row in results.items() if name not in jobs}, 'tests': results[worst]}


def job_id(log_path):
    """The Heavy job ID from the log (`job=...`), when Heavy printed one."""
    try:
        text = Path(log_path).read_text(errors='replace')
    except OSError:
        return None
    for token in text.replace(',', ' ').split():
        if token.startswith('job=') and len(token) > 4:
            return token[4:]
    return None


def release_of(path):
    try:
        return str(Path(path).resolve())
    except OSError:
        return None


def serve(interval, gates=None):
    """The service loop. A deploy that moved `current` to a new release, or SIGTERM (systemctl stop and restart; the
    unit's KillMode=mixed signals this process only, so its Heavy clients go on): start no gate, let the gates in
    flight post, then exit; systemd starts the new code."""
    gates = gates or [Gate(slug=slug) for slug in ([REPO_OVERRIDE] if REPO_OVERRIDE else REPOS)]
    me = os.path.abspath(sys.argv[0])
    loaded = release_of(me)
    stopping = threading.Event()
    previous = signal.signal(signal.SIGTERM, lambda *_: stopping.set())
    try:
        log(f'{CONTEXT} service started from {loaded}')
        while True:
            for gate in gates:
                try:
                    count = gate.tick()
                    if count:
                        log(f'{gate.slug}: started {count} gate(s)')
                except Exception as error:      # GitHub or the network: retry this repository on the next pass
                    log(f'{gate.slug}: pass failed: ' + str(error)[:300])
            if release_of(me) != loaded or stopping.wait(interval):
                break
        log(('SIGTERM' if stopping.is_set() else 'new release installed')
            + ': no new gate; waiting for the gates in flight')
        while any(gate.busy() for gate in gates):
            time.sleep(DRAIN_POLL_S)
        log('no gate in flight; exiting for a restart')
        return 0
    finally:
        signal.signal(signal.SIGTERM, previous)


def find(store, ref):
    posted = store.data['posted']
    if ref in posted:
        return ref, None
    matches = [sha for sha in posted if sha.startswith(ref)] if len(ref) >= 7 else []
    if len(matches) == 1:
        return matches[0], None
    if ref.isdigit():
        pr = json.loads(subprocess.run([GH, 'api', f'repos/{SLUG}/pulls/{ref}'], capture_output=True, text=True,
                                       check=True).stdout)
        return pr['head']['sha'], pr['base']
    raise SystemExit('unknown PR or commit: ' + ref)


def measured_cores(path=HOME / '.local/share/compute-router/jobs.log', tail=1 << 20):
    """{host: CPU count} that heavy measured on each host (host_ncpu of its newest line in jobs.log)."""
    found = {}
    try:
        with open(path, 'rb') as stream:
            stream.seek(0, os.SEEK_END)
            stream.seek(max(0, stream.tell() - tail))
            lines = stream.read().splitlines()
    except OSError:
        return found
    for line in lines:
        if b'"host_ncpu"' not in line:
            continue
        try:
            row = json.loads(line)
        except ValueError:
            continue
        cores = row.get('host_ncpu') if isinstance(row, dict) else None
        if isinstance(row.get('host'), str) and isinstance(cores, int) and not isinstance(cores, bool) and cores > 0:
            found[row['host']] = cores
    return found


def host_sizes():
    """Each job host's cores and OS for the Gate page's cost card: cores from system.json, else as heavy measured
    them on the host (heavy host add leaves cores out and measures them); {} when unknown."""
    try:
        system = site_config.system()
        path = system.sibling(site_config.source())
        hosts = system.load(path).get('hosts', {}) if path else {}
    except (OSError, ValueError) as error:
        log(f'host sizes: {error}')
        return {}
    measured = measured_cores()
    return {name: {'cores': host.get('cores') if isinstance(host.get('cores'), int) else measured.get(name),
                   'os': host.get('os')}
            for name, host in hosts.items() if isinstance(host, dict)}


def gate_home():
    """The HOME whose gh login and Git credentials the gate uses: the site setting paths.gate_home (router/site_config.py
    of this tree; relative to the Heavy home)."""
    router = str(Path(__file__).resolve().parent.parent / 'router')
    if router not in sys.path:
        sys.path.insert(0, router)
    import site_config
    return os.path.normpath(site_config.home_path('paths.gate_home'))


def main(argv):
    if not argv or argv[0] in ('-h', '--help'):
        print(__doc__)
        return 0
    os.environ['HOME'] = gate_home()      # gh, git and heavy inherit it; the unit file sets no HOME
    command, rest = argv[0], argv[1:]
    if REPO_OVERRIDE and REPO_OVERRIDE not in REPOS:
        raise SystemExit(f'unknown configured repository: {REPO_OVERRIDE}')
    if command == 'run':
        interval = int(rest[rest.index('--interval') + 1]) if '--interval' in rest else 60
        return serve(interval)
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
        if rest:
            sha, base = find(store, rest[0])
            row = store.posted(sha)
            trees = trees_of((row or {}).get('key'))
            report = {'sha': sha, 'posted': row, 'suites': {key: result for key, result in store.data['suites'].items()
                                                            if suite_trees(key) == trees}}
            if base is not None:
                report['stale'] = not (row and row.get('base') and row['base'] == base.get('sha')
                                       and row.get('base_ref') == base.get('ref'))
            print(json.dumps(report, indent=1))
        else:
            rows = sorted(store.data['posted'].items(), key=lambda item: item[1].get('at', ''))[-20:]
            for sha, row in rows:
                print(sha[:12], row.get('state'), row.get('at'), row.get('description'))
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
