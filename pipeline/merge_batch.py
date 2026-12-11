#!/usr/bin/python3
"""The merge batch: the one batch, bisect and revert engine. `cli.py batch`
(recover.py) drives the same engine on a local branch.

The tick runs the batch suites of `.ci/factory.json` at the newest landing tip, once for every landing since the
last verdict, and records one verdict per batch in <state>/batches/<tip>.json. It fast-forwards the project's
`verified` ref (its site row), a branch at the newest first-parent tip whose batch is green or flaky.

The tick then settles each verdict: a red batch runs its red suites once more at the tip, bisects the window over
first-parent landings by the failing test ids, and plans a revert when bisect names a single landing and a fresh
pair confirms at least one of its failures (revert only, rule R080). The plan uses the revert policy of the
culprit's parent. The red suites must pass on the revert commit before its PR opens; the PR lands through the
normal gate, and the batch merges it only when the plan leaves it to the batch (not confirm-only). Every verdict
gets one `ci-cd/batch` status on its tip, and each revert or escalation goes back to the project's site row
`handback` (hand_back), with its delivery kept in the record.
Each suite runs as task <project>-merge-<tip>, so it waits for its project's turn in CIQ's merge-batch rotation;
its timeout starts when Heavy places it. --dry-run makes the revert commit locally and records the pushes, PRs and
statuses it would make; it works on a copy of the records and saves nothing in the state folder. --wake FILE
serves the request file that the PR gate writes on a landing or a revert PR status (systemd/heavy-merge-batch.path
starts it).
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from datetime import datetime, timezone
import fcntl
import importlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
import traceback

from engine import batch, bisect, config, projects, revert, verdict
from engine.tree import GitTree, TreeError

FAILED_TEST = re.compile(r'^(?:FAIL|ERROR): (\w+) \(([\w.]+)\)', re.M)
FAILED_NODE_TEST = re.compile(r'^\s*not ok \d+ - (.+?)\s*$', re.M)
STATUS = 'ci-cd/batch'
GATE = 'ci-cd/gate'
ROOT = Path(__file__).resolve().parents[1]
MERGE_PR = re.compile(r'^Merge pull request #(\d+)')
SQUASH_PR = re.compile(r'\(#(\d+)\)$')
STATUS_LIMIT = 140
HANDBACK_TRIES = 5
HANDBACK_LINE = 300
PROBE_PARALLEL = 3
SETTLE_SECONDS = 3600
PLACEMENT = {'darwin': ['--os', 'darwin'], 'linux': ['--os', 'linux'], 'git': []}


def git(repo, *args):
    return subprocess.check_output(['git', '-C', str(repo), *args], text=True, timeout=120).strip()


def read(path):
    return json.loads(path.read_text()) if path.is_file() else None


def save(path, record):
    with tempfile.NamedTemporaryFile(mode='w', dir=path.parent, delete=False) as stream:
        json.dump(record, stream, sort_keys=True)
        stream.write('\n')
    os.replace(stream.name, path)


@contextmanager
def lock(state):
    state.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (state / 'batch.lock').open('a') as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def heavy_argv(suite, tip, task):
    """A suite without `trees` runs on Heavy's copy of the tip; one with `trees` runs on the folder of tree_copy."""
    unknown = set(suite.get('needs', [])) - PLACEMENT.keys()
    if unknown:
        raise ValueError('%s needs %s; this driver places only %s' % (suite['id'], sorted(unknown), sorted(PLACEMENT)))
    placement = [flag for need in sorted(suite.get('needs', [])) for flag in PLACEMENT[need]]
    source = [] if suite.get('trees') else ['--ref', tip, '--git-state']
    env = [part for key, value in sorted(suite.get('env', {}).items()) for part in ('-e', key + '=' + value)]
    return ['heavy', '--lane', 'batch', *placement, '--class', 'compute', '--kind', 'test', '--suite',
            '--no-install', *source, *env, '--task', task, '--', *suite['run']]


def suite_ids(repo, sha):
    """The batch suite ids of .ci/factory.json at sha (none when the file is missing or unreadable): a suite that a
    commit's own file lacks is `absent` there, as a parent that passed."""
    try:
        return {suite.get('id') for suite in json.loads(git(repo, 'show', sha + ':.ci/factory.json'))['batch']['suites']}
    except (subprocess.SubprocessError, ValueError, KeyError, TypeError, AttributeError):
        return set()


def pinned_trees(repo, suite):
    """{folder: commit} of a suite's `trees`, each the tip of its origin branch now; one batch uses one pin."""
    return {folder: git(repo, 'rev-parse', '--verify', 'origin/%s^{commit}' % branch)
            for folder, branch in sorted(suite.get('trees', {}).items())}


@contextmanager
def tree_copy(repo, tip, trees, work):
    """A plain folder: the tip at "." and each tree of `trees` in its folder."""
    work.mkdir(exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix='trees-', dir=work))
    try:
        for folder, commit in {'.': tip, **trees}.items():
            target = root / folder
            target.mkdir(exist_ok=True)
            archive = subprocess.Popen(['git', '-C', str(repo), 'archive', commit], stdout=subprocess.PIPE)
            subprocess.run(['tar', '-x', '-C', str(target)], stdin=archive.stdout, check=True, timeout=300)
            archive.stdout.close()
            if archive.wait(timeout=60) != 0:
                raise subprocess.CalledProcessError(archive.returncode, 'git archive ' + commit)
        yield root
    finally:
        shutil.rmtree(root, ignore_errors=True)


def run_on_host(argv, cwd, env, stream, attempt_file, timeout, poll=5):
    """The exit of argv, or None when it ran over `timeout` s on its host. The clock starts when Heavy writes the
    host into the attempt file: a suite that waits for its project's merge-batch turn is not timed out."""
    with subprocess.Popen(argv, cwd=cwd, env=env, stdout=stream, stderr=subprocess.STDOUT) as process:
        started = None
        while True:
            try:
                return process.wait(timeout=poll)
            except subprocess.TimeoutExpired:
                pass
            if started is None and (read_quiet(attempt_file) or {}).get('host'):
                started = time.monotonic()
            if started is not None and time.monotonic() - started > timeout:
                process.terminate()
                try:
                    process.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                return None


def read_quiet(path):
    try:
        return read(path)
    except ValueError:
        return None


def heavy_attempt(repo, argv, timeout, log, poll=5):
    """(exit, job, infra reason or None) of one Heavy run; its output goes to log."""
    with tempfile.TemporaryDirectory(prefix='merge-batch-') as temp:
        attempt_file = Path(temp) / 'attempt.json'
        env = dict(os.environ, HEAVY_ATTEMPT_FILE=str(attempt_file), COMPUTE_PRO_OK='0')
        with log.open('w') as stream:
            code = run_on_host(argv, repo, env, stream, attempt_file, timeout, poll)
        if code is None:
            return None, None, 'timed out after %d s on its host' % timeout
        attempt = read(attempt_file) or {}
    if attempt.get('terminal') is not True or attempt.get('attempt_class') == 'infra' or attempt.get('command_exit') != code:
        return code, attempt.get('job'), attempt.get('attempt_reason') or 'no terminal Heavy result (exit %s)' % code
    return code, attempt.get('job'), None


def failed_tests(log):
    """Test ids that fail in one log. unittest: Python 3.11 prints the full id, 3.9 the class. node --test (TAP):
    `node:` and the test name."""
    text = log.read_text(errors='replace') if log.is_file() else ''
    python = {where if where.endswith('.' + name) else where + '.' + name for name, where in FAILED_TEST.findall(text)}
    return python | {'node:' + name for name in FAILED_NODE_TEST.findall(text) if not re.search(r'#\s*(SKIP|TODO)', name, re.I)}


def suite_row(repo, suite, tip, task, logs, attempt=heavy_attempt, trees=None, label=None):
    """One verdict row per suite: a failure counts only when its one re-run fails too. `trees` pins the suite's
    other trees (a bisect probe reuses the batch's pin); by default each names its origin branch tip now.
    `label` names the logs of a confirm or probe run, which share the batch's Heavy task."""
    jobs, paths = [], []
    row = {'spec': suite['id'], 'jobs': jobs, 'logs': paths}
    started = time.monotonic()
    try:
        trees = pinned_trees(repo, suite) if trees is None else trees
        if trees:
            row['trees'] = trees
        argv = heavy_argv(suite, tip, task)
        with tree_copy(repo, tip, trees, logs.parent / 'work') if trees else nullcontext(repo) as cwd:
            for run in (1, 2):
                paths.append(str(logs / ('%s-%s-a%d.log' % (label or task, suite['id'], run))))
                code, job, infra = attempt(cwd, argv, suite['timeoutSeconds'], Path(paths[-1]))
                jobs.append(job)
                row.update(exit=code, seconds=round(time.monotonic() - started, 2), attempts=run)
                if infra:
                    reason_code = verdict.infra_class(infra)
                    return {**row, 'result': 'infra', 'reason': infra, 'reason_code': reason_code,
                            'failure_class': 'timeout' if reason_code == 'timeout-no-output' else 'infra'}
                if code == 0:
                    return {**row, 'result': 'passed' if run == 1 else 'flaky'}
    except (OSError, subprocess.SubprocessError) as error:
        return {**row, 'result': 'infra', 'reason_code': 'tree-copy',
                'seconds': round(time.monotonic() - started, 2), 'reason': 'tree copy: %s' % str(error)[:200]}
    tests = set().union(*(failed_tests(Path(path)) for path in paths))
    return {**row, 'result': 'failed', 'tests': sorted(tests)}


def advance_verified(repo, ref, chain, records, dry=False):
    """Fast-forward `ref` on origin to the newest tip of `chain` (first-parent, newest first) that a green or
    flaky record covers. Every tick reconciles, so a push that failed is retried by the next tick. A dry run
    names the push and does not make it."""
    greens = {record['tip'] for record in records if record.get('verdict') in batch.BASE_VERDICTS}
    target = next((sha for sha in chain if sha in greens), None)
    try:
        listed = git(repo, 'ls-remote', 'origin', ref)
        current = listed.split()[0] if listed else None
        if target is None or current == target or (current is not None and current not in chain[chain.index(target):]):
            return {'ref': ref, 'sha': current, 'moved': False,
                    'behind': chain.index(current) if current in chain else None}
        if dry:
            return {'ref': ref, 'sha': current, 'moved': False, 'dry': target}
        git(repo, 'push', '--quiet', 'origin', '%s:%s' % (target, ref))
    except subprocess.SubprocessError as error:
        return {'ref': ref, 'sha': None, 'moved': False, 'error': str(error)}
    return {'ref': ref, 'sha': target, 'moved': True, 'behind': chain.index(target)}


@contextmanager
def state_of(project, forge):
    """The state folder of a tick. A dry run works on a copy of the batch records, so it never writes into the
    live folder that the next live tick reads (W8)."""
    live = Path(project.state)
    if forge.mode != 'dry':
        yield live
        return
    with tempfile.TemporaryDirectory(prefix='merge-batch-dry-') as temp:
        copy = Path(temp)
        (copy / 'batches').mkdir()
        for path in (live / 'batches').glob('*.json'):
            shutil.copy2(path, copy / 'batches' / path.name)
        yield copy


def tick(project, ref, initial_green, forge, attempt=heavy_attempt, engine=None):
    """forge: the live, dry or local forge that settle() posts and opens PRs through; engine: the Batch class
    (`cli.py batch` lands its revert on a local branch). initial_green None: no commit is known green, and the
    window reaches back to the root."""
    repo = Path(project.checkout)
    with state_of(project, forge) as state, lock(state):
        records, logs = state / 'batches', state / 'logs'
        records.mkdir(exist_ok=True)
        logs.mkdir(exist_ok=True)
        tip = GitTree(repo, ref).commit
        cfg, problems = config.validate(GitTree(repo, tip), project.name)
        if problems:
            raise ValueError('invalid factory config at %s: %s' % (tip, json.dumps(problems)))
        landings = git(repo, 'rev-list', '--first-parent', tip).splitlines()
        seeds, chain = [], landings
        if initial_green:
            seed = GitTree(repo, initial_green).commit
            if seed not in landings:
                raise ValueError('initial green commit is not on the landing chain')
            seeds, chain = [{'tip': seed, 'verdict': 'green', 'completedAt': ''}], landings[:landings.index(seed) + 1]
        previous = [read(path) for path in records.glob('*.json')] + seeds
        window = batch.window(chain, previous, [])
        known = attributed(chain, previous, window['base'])
        result = run_window(project, repo, records, logs, tip, cfg, window, attempt, known, forge)
        steps = (engine or Batch)(project, repo, records, logs, cfg, chain, attempt, forge, known)
        stored = result if result['verdict'] in SETTLED else read(records / (tip + '.json'))
        if stored and stored['verdict'] in SETTLED:
            settled = steps.settle(stored)
            result = settled if result is stored else result
        if forge.mode == 'live':
            steps.drive_reverts()
            undelivered = steps.hand_back()
            if undelivered:
                result = {**result, 'retry': result.get('retry') or 'handback not delivered: ' + undelivered}
        if forge.mode == 'local' or not project.verified:
            return result
        return {**result, 'verified': advance_verified(repo, project.verified, landings, previous + [result],
                                                       forge.mode == 'dry')}


def run_window(project, repo, records, logs, tip, cfg, window, attempt, known, forge):
    if not window['landings'] and window['last']:
        return {'project': project.name, 'tip': tip, 'verdict': 'covered'}
    current = read(records / (tip + '.json'))
    if current is not None and current['verdict'] in SETTLED:
        return current
    task = '%s-merge-%s' % (project.name, tip)
    suites = cfg['batch']['suites']
    started_at = datetime.now(timezone.utc).isoformat()
    with ThreadPoolExecutor(max_workers=len(suites)) as pool:
        rows = list(pool.map(lambda suite: suite_row(repo, suite, tip, task, logs, attempt), suites))
    for row in rows:
        if row['result'] == 'failed' and known.get(row['spec']):
            row['inherited'] = sorted(known[row['spec']])
    record = {**verdict.decide(rows), 'project': project.name, 'id': task, 'tip': tip,
              'base': window['base'], 'landings': window['landings'], 'rows': rows,
              'mode': forge.mode,
              'startedAt': started_at, 'completedAt': datetime.now(timezone.utc).isoformat()}
    save(records / (tip + '.json'), record)
    return record


# A bisect key is one failing test of a suite ("full::test_x.T.test_y"), or the suite itself when its failure
# named no test ("export").
SEP = '::'
SETTLED = ('green', 'flaky', 'red', 'inherited')
MERGE_METHOD = {'squash': 'squash', 'merge-commit': 'merge', 'rebase': 'rebase'}


class Retry(Exception):
    """A confirm or probe run ended on infrastructure: the step is not saved and the next tick runs it again."""


class Unresolved(Exception):
    """The settle time limit passed before the bisect named a culprit: hold, no revert."""


def keys_of(record, known=None):
    """The bisect keys of a red record, without the ones an earlier batch of the window already explained. A key
    is explained only by itself: a suite-level key ('*') does not explain a named test of that suite (W4)."""
    known = known or {}
    return sorted(spec + SEP + test if test else spec
                  for spec in record['red'] for test in (record['failures'].get(spec) or [None])
                  if (test or '*') not in known.get(spec, set()))


def attributed(chain, records, base):
    """{spec: test ids} that an earlier red batch of this window already explained (a culprit or a red base).
    Only records newer than the green base count: a landed revert ends the window with a green batch."""
    newer = set(chain[:chain.index(base)]) if base in chain else set()
    out = {}
    for record in records:
        if record.get('tip') not in newer:
            continue
        for key in (record.get('recovery') or {}).get('explained', []):
            spec, _, test = key.partition(SEP)
            out.setdefault(spec, set()).add(test or '*')
    return out


def hold(verdict, reason):
    """The recovery of a red batch that names no culprit to revert."""
    return {'bisect': {'statuses': {}, 'probes': [], 'rounds': 0}, 'culprits': [], 'explained': [],
            'action': 'record', 'verdict': verdict, 'reason': reason}


def answers(rows, keys):
    """{key: passed | flaky | absent | failed | missing} of bisect keys from the suite rows of one commit."""
    out = {}
    for key in keys:
        spec, _, test = key.partition(SEP)
        row = rows[spec]
        if row['result'] in ('passed', 'flaky', 'absent'):
            out[key] = row['result']
        elif test and not row.get('tests'):
            out[key] = 'missing'
        else:
            out[key] = 'failed' if not test or test in row['tests'] else 'passed'
    return out


class Batch:
    """settle(): the live steps after a verdict. Each step saves the record when it is done, so a tick after a
    crash or a restart continues at the first step that is missing. A dry run saves none of them.

    A culprit is named only from runs of this batch: its failing tests pass at the window base
    in the confirm run, which runs the tip and the base at the same time. After bisect, a fresh pair must fail at
    the candidate and pass at its parent. A failure at the base too is the environment (a Mac image, the clock,
    the network, a pinned tree): hold, no revert."""

    workers = None

    def __init__(self, project, repo, records, logs, cfg, chain, attempt, forge, known):
        self.project, self.repo, self.records, self.logs, self.cfg = project, repo, records, logs, cfg
        self.chain, self.attempt, self.forge, self.known = chain, attempt, forge, known
        self.present = {}
        self.suites = {suite['id']: suite for suite in cfg['batch']['suites']}

    def save(self, record):
        if self.forge.mode != 'dry':
            save(self.records / (record['tip'] + '.json'), record)
        return record

    def settle(self, record):
        recovery = record.setdefault('recovery', {}) if record['verdict'] == 'red' else None
        try:
            if recovery is not None and 'confirm' not in recovery:
                recovery['confirm'] = self.confirm(record)
                self.save(record)
            if recovery is not None and 'bisect' not in recovery:
                try:
                    recovery.update(self.bisect(record) if recovery['confirm']['confirmed'] else
                                    hold('unresolved', 'not repeated on the confirm run'))
                except Unresolved as error:
                    recovery.update(hold('unresolved', str(error)))
                self.save(record)
            done = (recovery or {}).get('revert') or {}
            if recovery is not None and recovery['action'] == 'revert' and not done.get('pr') and not done.get('outcome'):
                stale = self.stale(record)
                recovery['revert'] = {**done, 'outcome': 'not opened: ' + stale} if stale else self.open_revert(record, done)
                self.save(record)
        except Retry as error:
            return {**record, 'retry': str(error)}
        return self.post(record)

    def post(self, record):
        state, description = status_of(record)
        if record.get('status') != {'state': state, 'description': description, 'posted': True}:
            posted = self.forge.post_status(record['tip'], state, description)
            record['status'] = {'state': state, 'description': description, 'posted': posted}
            self.save(record)
        return record

    def deadline(self, record):
        started = datetime.fromisoformat(record['completedAt']).timestamp()
        if time.time() > started + SETTLE_SECONDS:
            raise Unresolved('unresolved after %d min; hold' % (SETTLE_SECONDS // 60))

    def rows(self, plan, label, record):
        """{(commit, spec): row} of every (commit, spec) of `plan` with the trees that the batch pinned, all at
        the same time, under the batch's own Heavy task (one merge-batch turn)."""
        pins = {row['spec']: row.get('trees', {}) for row in record['rows']}

        def run(item):
            commit, spec = item
            if spec not in self.present.setdefault(commit, suite_ids(self.repo, commit)):
                return {'spec': spec, 'result': 'absent', 'jobs': [], 'logs': []}
            return suite_row(self.repo, self.suites[spec], commit, record['id'], self.logs, self.attempt,
                             trees=pins.get(spec, {}), label='%s-%s-%s' % (record['id'], label, commit[:12]))
        with ThreadPoolExecutor(max_workers=self.workers or len(plan)) as pool:
            rows = list(pool.map(run, plan))
        if any(row['result'] == 'infra' for row in rows):
            raise Retry('%s: %s' % (label, '; '.join(row.get('reason', '') for row in rows if row['result'] == 'infra')))
        return dict(zip(plan, rows))

    def confirm(self, record):
        tip, base = record['tip'], record['base']
        rows = self.rows([(commit, spec) for commit in (tip, base) for spec in record['red']], 'confirm', record)
        same = all(rows[tip, spec]['result'] == 'failed' and (
            not record['failures'].get(spec) or set(rows[tip, spec]['tests']) & set(record['failures'][spec]))
            for spec in record['red'])

        def brief(commit):
            return {spec: {'result': rows[commit, spec]['result'], 'tests': rows[commit, spec].get('tests', []),
                           'jobs': rows[commit, spec]['jobs']} for spec in record['red']}
        return {'confirmed': same, 'rows': brief(tip), 'base': brief(base)}

    def probe(self, record):
        def answer(commit, keys):
            self.deadline(record)
            specs = sorted({key.partition(SEP)[0] for key in keys})
            rows = self.rows([(commit, spec) for spec in specs], 'probe', record)
            return answers({spec: rows[commit, spec] for spec in specs}, keys)
        return answer

    def bisect(self, record):
        """The first-parent landings from the window base to the tip, searched per failing test id."""
        base, tip = record['base'], record['tip']
        confirm = record['recovery']['confirm']
        keys = keys_of(record, self.known)
        at_tip, at_base = answers(confirm['rows'], keys), answers(confirm['base'], keys)
        statuses = {key: 'pre-existing' if at_base[key] == 'failed' else 'not repeated' if at_tip[key] != 'failed'
                    else 'unsure at the base' for key in keys
                    if at_tip[key] != 'failed' or at_base[key] not in ('passed', 'absent')}
        searched = [key for key in keys if key not in statuses]
        search = {'probes': [], 'rounds': 0}
        if searched:
            points = list(reversed(self.chain[:self.chain.index(base) + 1]))
            cache = [(sha, key, 'failed' if sha == tip else 'passed') for sha in (tip, base) for key in searched]
            search = bisect.run(bisect.initial_state(points, 0, searched), self.probe(record), cache=cache,
                                parallel=self.workers or PROBE_PARALLEL)
            statuses.update((key, item['status']) for key, item in search['specs'].items())
        groups = bisect.culprits(search) if searched else []
        out = {'bisect': {'statuses': statuses, 'probes': search['probes'], 'rounds': search['rounds']},
               'culprits': [{**group, 'pr': pr_number(self.repo, group['sha'])} for group in groups]}
        held = self.held(record, out, statuses, groups)
        out['explained'] = sorted(key for key, status in statuses.items() if status in ('culprit', 'pre-existing'))
        if held:
            return {**out, 'action': 'record', **held}
        policy = self.policy(groups[0]['sha'])
        if policy is None:
            return {**out, 'action': 'record', 'verdict': 'culprit',
                    'reason': 'no valid .ci/factory.json at the parent of %s' % groups[0]['sha'][:12]}
        plan = revert.plan(policy, self.repo, groups[0]['sha'], tip)
        if plan['action'] != 'revert' or plan.get('rung') != 'exact':
            return {**out, 'action': 'record', 'verdict': 'culprit', 'plan': plan,
                    'reason': plan.get('reason') or plan.get('code')}
        return {**out, 'action': 'revert', 'verdict': 'culprit', 'plan': plan}

    def policy(self, culprit):
        """The factory config in force when the culprit landed (its first parent's): a culprit's own edit of
        neverAuto or confirmOnly never applies to its revert (W2)."""
        cfg, problems = config.validate(GitTree(self.repo, culprit + '^1'), self.project.name)
        return None if problems else cfg

    def held(self, record, out, statuses, groups):
        """{verdict, reason} when the evidence names no single culprit, else None."""
        names = ', '.join(label(culprit) for culprit in out['culprits'])
        open_keys = sorted(key for key, status in statuses.items() if status not in ('culprit', 'pre-existing'))
        if len(groups) > 1:
            return {'verdict': 'two culprits', 'reason': 'cannot separate %s' % names}
        if not groups:
            if open_keys:
                return {'verdict': 'unresolved', 'reason': 'unresolved: %s' % ', '.join(
                    '%s %s' % (key, statuses[key]) for key in open_keys[:3])}
            return {'verdict': 'environment', 'reason': 'environment: fails at the base %s too, in this batch' %
                    record['base'][:12]}
        if open_keys:
            return {'verdict': 'unresolved', 'reason': 'cannot separate %s; unresolved: %s' % (names, ', '.join(
                open_keys[:3]))}
        culprit = groups[0]
        self.deadline(record)
        candidate, parent = culprit['sha'], culprit['parent']
        specs = sorted({key.partition(SEP)[0] for key in culprit['specs']})
        rows = self.rows([(commit, spec) for commit in (candidate, parent) for spec in specs], 'pair', record)
        at = {commit: answers({spec: rows[commit, spec] for spec in specs}, culprit['specs'])
              for commit in (candidate, parent)}
        for spec in specs:
            row = rows[candidate, spec]
            if not row.get('tests'):
                continue
            first, second = [failed_tests(Path(path)) for path in row['logs']]
            for test in first ^ second:
                key = spec + SEP + test
                if key in at[candidate]:
                    at[candidate][key] = 'flaky' if first and second else 'missing'
        out['bisect']['pair'] = at
        confirmed = [key for key in culprit['specs']
                     if at[candidate][key] == 'failed' and at[parent][key] in ('passed', 'absent')]
        if confirmed:
            for key in culprit['specs']:
                if key not in confirmed:
                    statuses[key] = 'flaky'
            out['culprits'][0]['specs'] = confirmed
            return None
        out['culprits'] = []
        for key in culprit['specs']:
            statuses[key] = 'flaky' if at[candidate][key] in ('passed', 'flaky') else 'unresolved'
        return {'verdict': 'unresolved', 'reason': '%s did not fail again beside its parent' % names}

    def stale(self, record):
        """Why a revert of this record's culprit is no longer wanted, else None."""
        tip, culprit = record['tip'], record['recovery']['culprits'][0]['sha']
        newer = self.chain[:self.chain.index(tip)] if tip in self.chain else []
        if newer and 'This reverts commit %s' % culprit in git(self.repo, 'log', '--format=%B', '%s..%s' % (tip, newer[0])):
            return 'the culprit is already reverted on %s' % self.project.branch
        greens = {item['tip'] for item in self.records_now() if item.get('verdict') in batch.BASE_VERDICTS}
        green = next((sha for sha in newer if sha in greens), None)
        return 'the batch at %s is green again' % green[:12] if green else None

    def records_now(self):
        return [item for item in (read(path) for path in self.records.glob('*.json')) if item]

    def drive_reverts(self):
        """Each open revert PR of the chain: the batch merges it when its own
        ci-cd/gate is green and closes it when it is stale. It never edits the PR; a red gate, a conflict, an
        edited head or a PR closed by hand holds main red, and nothing more happens to that PR."""
        for record in self.records_now():
            done = (record.get('recovery') or {}).get('revert') or {}
            if record['tip'] not in self.chain or not isinstance(done.get('pr'), int) or done.get('outcome'):
                continue
            outcome = self.drive(record, done)
            if outcome:
                done['outcome'] = outcome
                print('merge batch %s: revert #%d %s' % (record['id'], done['pr'], outcome), file=sys.stderr)
                self.post(self.save(record))

    def drive(self, record, done):
        number = done['pr']
        pull = self.forge.pull(number)
        if pull['merged']:
            return 'merged'
        if pull['state'] != 'open':
            return 'held: closed by hand'
        stale = self.stale(record)
        if stale:
            self.forge.close_pr(number, 'Closed by the merge batch: %s.' % stale)
            return 'closed: ' + stale
        if pull['head'] != done['commit']:
            return 'held: its head is not the batch revert commit'
        if pull['mergeable'] is False:
            return 'held: it conflicts with %s' % self.project.branch
        if done.get('merger') != 'batch':
            return None
        gate = self.forge.gate(pull['head'])
        if gate == 'success':
            self.forge.merge(number, pull['head'], MERGE_METHOD[self.cfg['repo'].get('merge', 'merge-commit')],
                             git(self.repo, 'log', '-1', '--format=%B', done['commit']))
            return 'merged'
        return 'held: its ci-cd/gate is %s' % gate if gate in ('failure', 'error') else None

    def revert_specs(self, record):
        """The suites a revert commit must pass before it is published: the red ones."""
        return record['red']

    def open_revert(self, record, done):
        """The revert commit of the culprit on the tip. The suites of revert_specs run on it first: bisect names
        the first failing landing, which in a window that broke, was fixed and broke again (W6) is not the one the
        tip fails by, so a revert that leaves them red is held. Then publish()."""
        recovery = record['recovery']
        commit = done.get('commit') or revert_commit(self.repo, recovery['culprits'][0]['sha'], record['tip'],
                                                     recovery['plan']['tree'])
        specs = done.get('checked') or self.revert_specs(record)
        if 'checked' not in done:
            rows = self.rows([(commit, spec) for spec in specs], 'revert', record)
            red = [spec for spec in specs if rows[commit, spec]['result'] == 'failed']
            if red:
                return {'commit': commit, 'outcome': 'held: %s still fails on the revert %s' % (
                    ', '.join(red), commit[:12])}
            recovery['revert'] = {'commit': commit, 'checked': specs}
            self.save(record)
        return {**self.publish(record, commit), 'checked': specs}

    def publish(self, record, commit):
        """The tested revert on its own branch, one PR. Only a revert the plan leaves to the batch gets
        merger "batch"; drive() merges no other (a confirm-only one waits for a person, W1)."""
        recovery = record['recovery']
        culprit = recovery['culprits'][0]
        branch = 'revert/batch-' + culprit['sha'][:12]
        title = 'revert: %s (red batch %s)' % (label(culprit), record['id'])
        out = {'commit': commit, 'branch': branch, 'title': title,
               'merger': 'person' if recovery['plan'].get('confirm') else 'batch'}
        self.forge.push(commit, branch)
        out['pr'] = self.forge.open_pr(branch, self.project.branch, title, evidence(self.repo, record))
        return out

    def hand_back(self):
        """Hand each settled red of the chain back to the project (site row `handback`) once per event, and keep
        the receipt in its record. A failed delivery is tried again on each tick, up to HANDBACK_TRIES in a row;
        it never blocks a revert. Returns why the newest failure is still owed, else None."""
        owed = None
        for record in self.records_now():
            event = handback_event(record)
            done = record.get('handback') or {}
            if record['tip'] not in self.chain or event is None or done.get('key') == event['key'] and (
                    done.get('status') != 'failed' or done.get('attempts', 0) >= HANDBACK_TRIES):
                continue
            attempts = done.get('attempts', 0) if done.get('key') == event['key'] else 0
            data = handback_data(record, event, repo=self.project.github, branch=self.project.branch)
            record['handback'] = deliver(self.project.handback, data, event['key'], attempts)
            self.save(record)
            if record['handback']['status'] == 'failed' and record['handback']['attempts'] < HANDBACK_TRIES:
                owed = '%s %s: %s' % (record['id'], event['event'], record['handback']['error'])
        return owed


def pr_number(repo, sha):
    subject = git(repo, 'log', '-1', '--format=%s', sha)
    found = MERGE_PR.match(subject) or SQUASH_PR.search(subject)
    return int(found.group(1)) if found else None


def label(culprit):
    return '#%d' % culprit['pr'] if culprit.get('pr') else culprit['sha'][:12]


def revert_command(repo, culprit):
    """`git revert` of a landing: `-m 1` for a merge, plain for a squash commit."""
    merge = len(git(repo, 'rev-list', '--parents', '-n', '1', culprit).split()) == 3
    return 'git revert %s%s' % ('-m 1 ' if merge else '', culprit)


def revert_commit(repo, culprit, tip, tree):
    """The commit that `git revert` of the culprit makes on the tip: engine.revert's exact tree, git's message. Its
    dates are the tip's commit date, so a retry after a lost reply makes the same commit (W7)."""
    subject = git(repo, 'log', '-1', '--format=%s', culprit)
    parent = git(repo, 'rev-parse', culprit + '^1')
    if revert_command(repo, culprit).startswith('git revert -m'):
        message = 'Revert "%s"\n\nThis reverts commit %s, reversing\nchanges made to %s.\n' % (subject, culprit, parent)
    else:
        message = 'Revert "%s"\n\nThis reverts commit %s.\n' % (subject, culprit)
    when = git(repo, 'log', '-1', '--format=%cI', tip)
    env = dict(os.environ, GIT_AUTHOR_NAME='Heavy merge batch', GIT_AUTHOR_EMAIL='heavy@localhost',
               GIT_COMMITTER_NAME='Heavy merge batch', GIT_COMMITTER_EMAIL='heavy@localhost',
               GIT_AUTHOR_DATE=when, GIT_COMMITTER_DATE=when)
    return subprocess.check_output(['git', '-C', str(repo), 'commit-tree', tree, '-p', tip, '-m', message],
                                   text=True, env=env, timeout=120).strip()


def evidence(repo, record):
    recovery = record['recovery']
    culprit = recovery['culprits'][0]
    lines = ['Red merge batch `%s` at `%s` (%d landings since `%s`).' % (record['id'], record['tip'], record['landings'],
                                                                         record['base']),
             '', 'Failing tests (failed twice at the tip, again on the confirm run, and passed at the window base '
                 'in that same run):']
    lines += ['- `%s`' % key for key in sorted(culprit['specs'])]
    lines += ['', 'Bisect over first-parent landings found candidate `%s` and parent `%s`.' % (
        culprit['sha'], culprit['parent']), '', '| probe | round | commit | results |', '|---|---|---|---|']
    lines += ['| %d | %d | `%s` | %s |' % (probe['id'], probe['round'], probe['sha'][:12], ', '.join(
        '%s %s' % (key, result) for key, result in sorted((probe['results'] or {}).items())) or 'no result')
              for probe in recovery['bisect']['probes']]
    pair = recovery['bisect'].get('pair')
    if pair:
        lines += ['', 'Final paired run:', '', '| commit | results |', '|---|---|']
        lines += ['| `%s` | %s |' % (sha[:12], ', '.join('%s %s' % item for item in sorted(pair[sha].items())))
                  for sha in (culprit['sha'], culprit['parent'])]
    lines += ['', 'This PR is `%s` on the batch tip: revert only, no fix on top (rule R080). The merge batch '
              'merges it when its own ci-cd/gate is green, and closes it when main is green again or the culprit '
              'is already reverted.' % revert_command(repo, culprit['sha'])]
    if recovery['plan'].get('confirm'):
        lines += ['', 'Confirm-only path: %s. A person merges this revert.' % '; '.join(
            recovery['plan']['pathClass']['reasons'])]
    return '\n'.join(lines)


def status_of(record):
    """(state, description) of the one ci-cd/batch status of a settled batch."""
    landings = '%d landing%s' % (record['landings'], '' if record['landings'] == 1 else 's')
    if record['verdict'] == 'green':
        return 'success', 'green: %s' % landings
    if record['verdict'] == 'flaky':
        return 'success', 'green, flaky %s: %s' % (', '.join(record['flaky']), landings)
    if record['verdict'] == 'inherited':
        return 'failure', 'red: the failures an earlier batch of this window explained (%s)' % ', '.join(record['inherited'])
    recovery = record['recovery']
    if not recovery['confirm']['confirmed']:
        return 'failure', 'red %s, not repeated on the confirm run; no revert' % ', '.join(record['red'])
    if recovery['action'] == 'record':
        return 'failure', ('red %s: %s; no revert' % (', '.join(record['red']), recovery['reason']))[:STATUS_LIMIT]
    culprit, done = recovery['culprits'][0], recovery.get('revert', {})
    pr = '#%s' % done['pr'] if isinstance(done.get('pr'), int) else 'PR pending'
    return 'failure', ('red %s: culprit %s; revert %s%s' % (', '.join(record['red']), label(culprit), pr, (
        ' ' + done['outcome']) if done.get('outcome') else ''))[:STATUS_LIMIT]


def handback_event(record):
    """{event, key, reason} that a settled red record hands back to its project, else None. reverting: the revert PR
    is open and merges itself; reverted: it landed; escalated: a person must act (no single culprit, a refused or
    confirm-only revert, a held PR); batch_red: `cli.py batch` without --apply-revert. A stale revert needs nothing."""
    recovery = record.get('recovery') or {}
    if record.get('verdict') != 'red' or 'bisect' not in recovery:
        return None
    done = recovery.get('revert') or {}
    outcome = done.get('outcome') or ''
    revert = '#%d' % done['pr'] if isinstance(done.get('pr'), int) else (done.get('commit') or '')[:12]
    if recovery['action'] == 'record':
        event, reason = 'escalated', recovery['reason']
    elif outcome.startswith(('closed', 'not opened')):
        return None
    elif outcome == 'not applied':
        event, reason = 'batch_red', 'run again with --apply-revert to revert it'
    elif outcome == 'merged' or outcome.startswith('landed'):
        event, reason = 'reverted', 'revert %s %s' % (revert, outcome)
    elif outcome:
        event, reason = 'escalated', 'revert %s %s' % (revert, outcome)
    elif recovery['plan'].get('confirm'):
        event, reason = 'escalated', 'confirm-only, a person merges revert %s: %s' % (
            revert, '; '.join(recovery['plan']['pathClass']['reasons']))
    elif isinstance(done.get('pr'), int):
        event, reason = 'reverting', 'revert %s is open; it merges when its %s is green' % (revert, GATE)
    else:
        return None
    return {'event': event, 'key': '%s: %s' % (event, reason), 'reason': reason}


def handback_data(record, event, **extra):
    """The JSON of one handback: what the owning agent needs to act on it."""
    recovery = record.get('recovery') or {}
    culprit = (recovery.get('culprits') or [{}])[0]
    done = recovery.get('revert') or {}
    return {'event': event['event'], 'reason': event['reason'], 'project': record['project'], 'batch': record['id'],
            'tip': record['tip'], 'base': record.get('base'), 'failing_specs': record.get('red', []),
            'culprit': culprit.get('sha'), 'pr': culprit.get('pr'), 'revert_commit': done.get('commit'),
            'revert_pr': done['pr'] if isinstance(done.get('pr'), int) else None, **extra}


def summary(data):
    """At most three plain lines, without backticks, for the handback target."""
    def line(text):
        return ' '.join(str(text).replace('`', "'").split())[:HANDBACK_LINE]
    where = ' '.join(part for part in (data.get('project'), data.get('branch')) if part)
    found = ['failing: ' + (', '.join(data.get('failing_specs') or []) or 'none')]
    if data.get('culprit'):
        found.append('culprit: %s%s%s' % (data['culprit'][:12], ' ' + data['culprit_subject'] if data.get(
            'culprit_subject') else '', ' (#%s)' % data['pr'] if data.get('pr') else ''))
    if data.get('revert_commit') or data.get('revert_pr'):
        found.append('revert: %s' % ' '.join(part for part in ((data.get('revert_commit') or '')[:12], '#%s' % data[
            'revert_pr'] if data.get('revert_pr') else '') if part))
    reason = 'reason: ' + data['reason'] + ('; proof: ' + data['proof'] if data.get('proof') else '')
    return '\n'.join(line(text) for text in ('heavy batch %s: %s at %s' % (data['event'], where, data['tip'][:12]),
                                              '; '.join(found), reason))


def handback_env(data):
    return {'HEAVY_EVENT': data['event'], 'HEAVY_EVENT_JSON': json.dumps(data, sort_keys=True),
            'HEAVY_REPO': data.get('repo') or data['project'], 'HEAVY_BRANCH': data.get('branch') or '',
            'HEAVY_TIP': data['tip'], 'HEAVY_CULPRIT': data.get('culprit') or '',
            'HEAVY_REVERT_COMMIT': data.get('revert_commit') or '',
            'HEAVY_FAILING_SPECS': ' '.join(data.get('failing_specs') or []), 'HEAVY_PR': str(data.get('pr') or ''),
            'HEAVY_PROOF': data.get('proof') or ''}


def router_module(name):
    """A module of the router beside this pipeline (site_config, gate_status)."""
    router = str(ROOT / 'router')
    if router not in sys.path:
        sys.path.insert(0, router)
    return importlib.import_module(name)


def deliver(route, data, key, attempts=0):
    """One handback through router/notify.py -> its receipt {key, event, status, at, attempts, target, error, text}.
    route: the project's handback setting, {target, adapter, argv | url, ...} (notify settings), or None:
    status unconfigured. A delivery error is a failed receipt, never an exception."""
    text = summary(data)
    receipt = {'key': key, 'event': data['event'], 'at': datetime.now(timezone.utc).isoformat(), 'text': text,
               'target': (route or {}).get('target'), 'attempts': attempts, 'error': None}
    if not route:
        return {**receipt, 'status': 'unconfigured', 'error': 'no handback in the site row of the project'}
    settings = {name: value for name, value in route.items() if name != 'target'}
    settings.update(data=data, env=handback_env(data))
    try:
        sent = router_module('notify').send('event', text, route.get('target'), settings)
        delivered, error = sent.delivered, None if sent.delivered else sent.detail or 'not delivered'
    except Exception as failure:
        delivered, error = False, '%s: %s' % (type(failure).__name__, str(failure)[:200])
    return {**receipt, 'attempts': attempts + 1, 'status': 'delivered' if delivered else 'failed', 'error': error}


class GitHub:
    """The live forge: git pushes from the checkout and `gh api` calls. Nothing is forced; every call is safe to
    repeat (an existing branch or open PR is reused, a status is posted again). A closed PR is never reused."""
    mode = 'live'

    def __init__(self, repo, slug):
        self.repo, self.slug = repo, slug

    def gh(self, *args):
        return json.loads(subprocess.check_output(['gh', 'api', *args], text=True, timeout=120) or 'null')

    def push(self, commit, branch):
        listed = git(self.repo, 'ls-remote', 'origin', 'refs/heads/' + branch)
        if not listed:
            git(self.repo, 'push', '--quiet', 'origin', '%s:refs/heads/%s' % (commit, branch))

    def open_pr(self, branch, base, title, body):
        owner = self.slug.split('/')[0]
        found = self.gh('repos/%s/pulls?state=open&head=%s:%s' % (self.slug, owner, branch))
        if found:
            return found[0]['number']
        return self.gh('-X', 'POST', 'repos/%s/pulls' % self.slug, '-f', 'title=' + title, '-f', 'head=' + branch,
                       '-f', 'base=' + base, '-f', 'body=' + body)['number']

    def pull(self, number):
        data = self.gh('repos/%s/pulls/%d' % (self.slug, number))
        return {'state': data['state'], 'merged': data['merged'], 'head': data['head']['sha'],
                'mergeable': data['mergeable']}

    def gate(self, sha):
        """The ci-cd/gate state of sha as the site's gate publisher posted it; pending when it posted none."""
        site_config, gate_status = router_module('site_config'), router_module('gate_status')
        return gate_status.read(self.slug, sha, site_config.gate_publisher(), timeout=120) or 'pending'

    def merge(self, number, sha, method, message):
        title, _, body = message.partition('\n')
        self.gh('-X', 'PUT', 'repos/%s/pulls/%d/merge' % (self.slug, number), '-f', 'sha=' + sha,
                '-f', 'merge_method=' + method, '-f', 'commit_title=%s (#%d)' % (title, number),
                '-f', 'commit_message=' + body.strip())

    def close_pr(self, number, comment):
        self.gh('-X', 'POST', 'repos/%s/issues/%d/comments' % (self.slug, number), '-f', 'body=' + comment)
        self.gh('-X', 'PATCH', 'repos/%s/pulls/%d' % (self.slug, number), '-f', 'state=closed')

    def post_status(self, sha, state, description):
        self.gh('-X', 'POST', 'repos/%s/statuses/%s' % (self.slug, sha), '-f', 'state=' + state,
                '-f', 'context=' + STATUS, '-f', 'description=' + description[:STATUS_LIMIT])
        return True


class DryForge:
    """--dry-run: records what the live forge would do; pushes, opens, merges, closes and posts nothing. It sees
    no PR, so it never merges or closes one."""
    mode = 'dry'

    def __init__(self):
        self.actions = []

    def push(self, commit, branch):
        self.actions.append({'push': branch, 'commit': commit})

    def open_pr(self, branch, base, title, body):
        self.actions.append({'pr': title, 'head': branch, 'base': base, 'body': body})
        return 'dry'

    def post_status(self, sha, state, description):
        self.actions.append({'status': STATUS, 'sha': sha, 'state': state, 'description': description})
        return False


def gate_home():
    """The HOME whose gh login and Git credentials the batch uses: the site setting paths.gate_home, as the PR gate
    (gh-tools/pr_gate.py). The unit file sets no HOME and does no fetch of its own."""
    return os.path.normpath(router_module('site_config').home_path('paths.gate_home'))


# A busy lock or an infra verdict keeps the claimed request; the batch runs it again after this pause.
WAKE_RETRY_S = 300


def serve_wake(request, run, sleep=time.sleep):
    """Run ticks until no request is left. A tick claims the newest request (request.taken), and only a settled tick
    (exit 0 or 1) drops the claim. A request written during a tick, also while it waits for its merge-batch turn,
    is the next tick's claim. A process that dies leaves the claim, and the path unit starts it again."""
    claimed = request.with_name(request.name + '.taken')
    code = 0
    while True:
        try:
            os.replace(request, claimed)
        except FileNotFoundError:
            if not claimed.exists():
                return code
        try:
            code = run()
        except Exception:
            traceback.print_exc()
            code = 75
        if code in (0, 1):
            claimed.unlink(missing_ok=True)
        else:
            sleep(WAKE_RETRY_S)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--project', required=True)
    parser.add_argument('--ref', required=True)
    parser.add_argument('--initial-green', required=True,
                        help='a first-parent commit whose full suites passed, the base of the first window')
    parser.add_argument('--dry-run', action='store_true',
                        help='run the live steps; make the revert commit locally; push, open and post nothing')
    parser.add_argument('--wake', type=Path, help='the request file of the PR gate (gh-tools/batch_wake.py)')
    args = parser.parse_args(argv)
    if args.wake:
        return serve_wake(args.wake, lambda: run_tick(args))
    return run_tick(args)


def run_tick(args):
    try:
        os.environ['HOME'] = gate_home()
        project = projects.load(args.project, fetch=True)
        forge = DryForge() if args.dry_run else GitHub(Path(project.checkout), project.github)
        result = tick(project, args.ref, args.initial_green, forge)
    except BlockingIOError:
        print(json.dumps({'project': args.project, 'verdict': 'busy'}))
        return 75
    except (OSError, ValueError, TreeError, subprocess.SubprocessError, bisect.BisectError,
            revert.RevertError) as error:
        print(str(error), file=sys.stderr)
        return 75
    if isinstance(forge, DryForge):
        result['dry'] = forge.actions
    print(json.dumps(result, indent=2, sort_keys=True))
    if result.get('retry'):
        return 75
    return {'green': 0, 'flaky': 0, 'covered': 0, 'infra': 75}.get(result['verdict'], 1)


if __name__ == '__main__':
    sys.exit(main())
