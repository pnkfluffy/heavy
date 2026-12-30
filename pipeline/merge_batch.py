#!/usr/bin/python3
"""The merge batch: the one batch, bisect and revert engine. `cli.py batch`
(recover.py) drives the same engine on a local branch.

The tick runs the batch suites of `.ci/factory.json` at the newest landing tip, once for every landing since the
last verdict. The active pair lives in <state>/batches/<tip>.json. Other queue pins use <tip>-<queue>.pair.
The project's `verified` ref fast-forwards to the newest first-parent tip whose batch is green or flaky.

The tick then settles each verdict: a red batch runs its red suites once more at the tip, bisects the window over
first-parent landings by the failing test ids, and plans a revert when bisect names a single landing and a fresh
pair confirms at least one of its failures (revert only). The plan uses the revert policy of the
culprit's parent. The red suites must pass on the revert commit before its PR opens; the PR lands through the
normal gate, and the batch merges it only when the plan leaves it to the batch (not confirm-only). The confirm
run, the probes and the pair run only the red test files of a suite that runs by file (batch_proofs.py). Every verdict
gets one `ci-cd/batch` status on its tip, and a routed red alerts its owner before confirmation. A search timeout or
a protected revert sends a second alert. A timed-out search resumes only on the same tip. The handback key
identifies each delivery across retries.
Each suite runs as task <project>-merge-<tip>, so it waits for its project's turn in CIQ's merge-batch rotation;
its timeout starts when Heavy places it. --dry-run makes the revert commit locally and records the pushes, PRs and
statuses it would make; it works on a copy of the records and saves nothing in the state folder. --wake FILE
serves the request file that the PR gate writes on a landing or a revert PR status. An external watcher can
start the batch. --proof-store with --proof-key turns on signed proofs of main (batch_proofs.Proofs).
"""
from __future__ import annotations

import argparse
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from datetime import datetime, timezone
from itertools import product
import fcntl
import importlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from typing import Literal, Optional, Protocol, TypedDict, Union, cast, final, runtime_checkable
from urllib.parse import quote

import batch_proofs
import merge_core
from merge_core import git, write_json as save
from engine import batch, bisect, config, history, plans, projects, revert, verdict
from engine.tree import GitTree, TreeError

STATUS = 'ci-cd/batch'
GATE = 'ci-cd/gate'
HANDBACK_TRIES = 5
HANDBACK_LINE = 300
PROBE_PARALLEL = 3
SETTLE_SECONDS = 3600
SEARCH_STARTS = 50
RESUME = 'continue the saved search'
TIMEOUT = 'search not finished, '
BLOCKED = 'Automatic revert blocked. Review manually. '
PLACEMENT = {'darwin': ['--os', 'darwin'], 'linux': ['--os', 'linux'], 'git': []}


AttemptResult = tuple[Optional[int], Optional[str], Optional[str]]
Attempt = Callable[[Path, Sequence[str], float, Path], AttemptResult]
Known = dict[str, set[str]]
Pair = tuple[str, str]
Pull = TypedDict('Pull', {'state': str, 'merged': bool, 'head': str, 'mergeable': Optional[bool]})
_GitHubHead = TypedDict('_GitHubHead', {'sha': str})
_GitHubPull = TypedDict('_GitHubPull', {'state': str, 'merged': bool, 'head': _GitHubHead, 'mergeable': Optional[bool]})
_Receipt = TypedDict('_Receipt', {'job': str, 'host': str, 'terminal': bool, 'attempt_class': str,
                                 'command_exit': int, 'attempt_reason': str}, total=False)
HandbackKind = Literal['escalated', 'reverting', 'reverted', 'batch_red']
_KeyedEvent = TypedDict('_KeyedEvent', {'event': str, 'reason': str, 'key': str})


_HandbackDetails = TypedDict('_HandbackDetails', {
    'batch': Optional[str], 'base': Optional[str], 'failing_specs': list[str], 'culprit': Optional[str],
    'pr': Optional[int], 'revert_commit': Optional[str], 'revert_pr': Optional[int], 'repo': Optional[str],
    'branch': str, 'culprit_subject': str, 'proof': str, 'verdict': str, 'pushed': bool, 'handback': batch.HandbackReceipt,
}, total=False)


class HandbackData(batch.HandbackEvent, _HandbackDetails):
    project: str
    tip: str


class Forge(Protocol):
    mode: str
    def post_status(self, sha: str, state: merge_core.CommitState, description: str, /) -> bool: ...


@runtime_checkable
class LocalRecovery(Forge, Protocol):
    workers: int
    def approve(self, record: batch.BatchRecord, done: batch.RevertProgress,
                run: Callable[[], batch.RevertProgress]) -> batch.RevertProgress: ...
    def publish(self, repo: Path, record: batch.BatchRecord, commit: str) -> batch.RevertProgress: ...


_ProofOptions = TypedDict('_ProofOptions', {'proofs': batch_proofs.Proofs}, total=False)


TickArgs = TypedDict('TickArgs', {'project': str, 'ref': Optional[str], 'initial_green': str, 'dry_run': bool})


def read(path: Path) -> batch.BatchRecord | None:
    return cast(Optional[batch.BatchRecord], merge_core.read_json(path))


def heavy_argv(suite: plans.BatchSuite, tip: str, task: str) -> list[str]:
    """A suite without `trees` runs on Heavy's copy of the tip; one with `trees` runs on a plain folder of the tip and its trees."""
    needs = sorted(suite.get('needs', []))
    unknown = set(needs) - PLACEMENT.keys()
    if unknown:
        raise ValueError('%s needs %s; this driver places only %s' % (suite['id'], sorted(unknown), sorted(PLACEMENT)))
    placement = [flag for need in needs for flag in PLACEMENT[need]]
    source = [] if suite.get('trees') else ['--ref', tip, '--git-state']
    env = [part for key, value in sorted(suite.get('env', {}).items()) for part in ('-e', key + '=' + value)]
    return ['heavy', '--lane', 'batch', *placement, '--class', 'compute', '--kind', 'test', '--suite',
            '--no-install', *source, *env, '--task', task, '--', *batch_proofs.file_command(suite)]


def suite_ids(repo: Path, sha: str, project: str | None = None) -> set[str]:
    """Only a genuinely absent suite can count as passing on the parent."""
    try:
        text = git(repo, 'show', sha + ':' + config.CONFIG_PATH)
        data = json.loads(text, object_pairs_hook=config.unique_keys)
        if 'batch' not in data:
            direct, _ = config.validate(GitTree(repo, sha), project, text=text)
            if direct is None:
                raise ValueError('invalid direct project')
            return set()
        suites = cast(plans.Config, data)['batch']['suites']
        if not isinstance(cast(object, suites), list) or not suites:
            raise ValueError('invalid suite list')
        ids = {suite['id'] for suite in suites}
        if len(ids) != len(suites) or not all(isinstance(cast(object, key), str) and key for key in ids):
            raise ValueError('invalid suite id')
        return ids
    except subprocess.CalledProcessError as error:
        if not git(repo, 'ls-tree', '--name-only', sha, '--', config.CONFIG_PATH):
            return set()
        raise Retry('cannot read %s at %s' % (config.CONFIG_PATH, sha[:12])) from error
    except (ValueError, KeyError, TypeError) as error:
        raise Unresolved('invalid suite list in %s at %s' % (config.CONFIG_PATH, sha[:12])) from error


def batch_key(tip: str, queue: str | None) -> str:
    return f'{tip}-{queue}' if queue else tip


def record_paths(records: Path) -> list[Path]:
    # Snapshot both lists before moving anything. Vacate active slots before restoring archived pairs.
    return [*records.glob('*.json'), *records.glob('*.pair')]


def record_name(record: batch.BatchRecord, active: str | None) -> str:
    tip, queue = record['tip'], record.get('queue')
    return tip + '.json' if queue == active else batch_key(tip, queue) + '.pair'


def select_pairs(records: Path, queue: str | None) -> list[batch.BatchRecord]:
    """Under batch.lock, expose only the selected queue to a rollback. Older versions reconcile every *.json."""
    previous = []
    for path in record_paths(records):
        item = cast(batch.BatchRecord, read(path))
        previous.append(item)
        if queue or item.get('queue') or path.suffix == '.pair':
            target = path.with_name(record_name(item, queue))
            if path != target:
                if target.exists():
                    raise ValueError(f'duplicate batch record: {target.name}')
                if path.suffix == '.pair' and target.suffix == '.json' and item.get('status', {}).get('posted'):
                    item['status'] = {**item['status'], 'posted': False}
                    save(path, item)
                path.rename(target)
    return previous


def pinned_trees(repo: Path, suite: plans.BatchSuite, queue: str | None = None) -> dict[str, str]:
    """{folder: commit} of a suite's `trees`, each the tip of its origin branch now; one batch uses one pin."""
    return {folder: queue if folder == '.ciq-src' and queue else
            git(repo, 'rev-parse', '--verify', 'origin/%s^{commit}' % branch)
            for folder, branch in sorted(suite.get('trees', {}).items())}


def attempt_placement(path: Path) -> merge_core.Placement:
    """Heavy writes the host into the attempt file when it places the job: the clock of a suite starts there, so a
    suite that waits for its project's merge-batch turn is not timed out."""
    try:
        host = cast(_Receipt, merge_core.read_json(path) or {}).get('host')
    except ValueError:
        host = None
    return merge_core.Placed('placed', host, None) if host else merge_core.Waiting('waiting', queued=False)


def heavy_attempt(repo: Path, argv: Sequence[str], timeout: float, log: Path, poll: float = 5) -> AttemptResult:
    """(exit, job, infra reason or None) of one Heavy run; its output goes to log."""
    with tempfile.TemporaryDirectory(prefix='merge-batch-') as temp:
        attempt_file = Path(temp) / 'attempt.json'
        env = dict(os.environ, HEAVY_ATTEMPT_FILE=str(attempt_file), COMPUTE_PRO_OK='0')
        with log.open('w') as stream, subprocess.Popen(argv, cwd=repo, env=env, stdout=stream,
                                                       stderr=subprocess.STDOUT) as process:
            code = merge_core.run_heavy(process, lambda _: attempt_placement(attempt_file),
                                        merge_core.Limits(timeout, poll, 30)).returncode
        if code is None:
            return None, None, 'timed out after %d s on its host' % timeout
        attempt = cast(_Receipt, merge_core.read_json(attempt_file) or {})
    job = attempt.get('job')
    if attempt.get('terminal') is True and attempt.get('attempt_class') != 'infra' and attempt.get('command_exit') == code:
        return code, job, None
    return code, job, attempt.get('attempt_reason') or 'no terminal Heavy result (exit %s)' % code


def failed_tests(log: Path) -> set[str]:
    """batch_proofs.failed_ids of a log file; a missing log names none."""
    return batch_proofs.failed_ids(log.read_text(errors='replace') if log.is_file() else '')


def run_parts(repo: Path, suite: plans.BatchSuite, tip: str, task: str, logs: Path, attempt: Attempt,
              row: batch.SuiteRow, log_prefix: str | None = None) -> tuple[int | None, str | None]:
    """One logical attempt. Only the log paths and part commands differ across jobs in the same batch."""
    parts = suite.get('parts')
    assert parts is not None
    count = parts['count']
    paths = [logs / f"{log_prefix or task}-{suite['id']}-a1-part{i}.log" for i in range(1, count + 1)]

    def run(index: int) -> AttemptResult:
        values = {'n': str(index), 'total': str(count)}
        command = [config.PLACEHOLDER.sub(lambda match: values[match[1]], arg) for arg in parts['run']]
        argv = heavy_argv({**suite, 'run': command}, tip, 'parts-' + task)
        return attempt(repo, argv, suite['timeoutSeconds'], paths[index - 1])

    with ThreadPoolExecutor(max_workers=count) as pool:
        results = list(pool.map(run, range(1, count + 1)))
    failed = [i for i, (code, _, infra) in enumerate(results) if code == 1 and not infra]
    problem = next(((i, infra or f'part did not return a test verdict (exit {code})')
                    for i, (code, _, infra) in enumerate(results) if infra or code not in (0, 1)), None)
    issue = problem or batch_proofs.part_coverage(paths)
    # History links the first log for a flake and the last for infrastructure.
    order = sorted(range(count), key=lambda i: i not in failed)
    if not failed and issue and issue[0] is not None:
        order.remove(issue[0])
        order.append(issue[0])
    for index in order:
        row['logs'].append(str(paths[index]))
        row['jobs'].append(results[index][1])
    if issue:
        return (1 if failed else 75), issue[1]
    return int(bool(failed)), None


def suite_row(repo: Path, suite: plans.BatchSuite, tip: str, task: str, logs: Path, attempt: Attempt = heavy_attempt,
              trees: Mapping[str, str] | None = None, label: str | None = None,
              log_prefix: str | None = None) -> batch.SuiteRow:
    """One verdict row per suite: a failure counts only when its one re-run fails too. `trees` pins the suite's
    other trees (a bisect probe reuses the batch's pin); by default each names its origin branch tip now.
    `label` names the logs of a confirm or probe run, which share the batch's Heavy task."""
    paths: list[str] = []
    prefix = label or log_prefix or task
    row: batch.SuiteRow = {'spec': suite['id'], 'jobs': [], 'logs': paths, 'result': 'failed'}
    started = time.monotonic()
    try:
        trees = pinned_trees(repo, suite) if trees is None else trees
        if trees:
            row['trees'] = dict(trees)
        argv = heavy_argv(suite, tip, task)
        with merge_core.extracted(['git', '-C', str(repo)], {'.': tip, **trees}.items(), logs.parent / 'work',
                                  'trees-') if trees else nullcontext(repo) as cwd:
            first_log = 0
            initial = None
            if label is None and suite.get('parts') and batch_proofs.TRACE_OUT not in suite.get('env', {}):
                initial = run_parts(cwd, suite, tip, task, logs, attempt, row, log_prefix=prefix)
                # Class setup failures can prevent test starts. Keep the incomplete logs for diagnosis
                # but base the verdict and culprit search on the original full protocol.
                if initial[0] == 1 and initial[1]:
                    first_log = len(paths)
                    initial = None
            for run in (1, 2):
                if run == 1 and initial is not None:
                    code, infra = initial
                else:
                    paths.append(str(logs / ('%s-%s-a%d.log' % (prefix, suite['id'], run))))
                    code, job, infra = attempt(cwd, argv, suite['timeoutSeconds'], Path(paths[-1]))
                    row['jobs'].append(job)
                    if suite.get('parts') and not infra and code not in (0, 1):
                        infra = f'full run did not return a test verdict (exit {code})'
                row = {**row, 'exit': code, 'seconds': round(time.monotonic() - started, 2), 'attempts': run}
                outcome = merge_core.attempt_outcome(code, infra)
                if outcome.kind == 'infra':
                    reason_code = verdict.infra_class(outcome.reason)
                    return {**row, 'result': 'infra', 'reason': outcome.reason, 'reason_code': reason_code,
                            'failure_class': 'timeout' if reason_code == 'timeout-no-output' else 'infra'}
                if outcome.kind == 'passed':
                    return {**row, 'result': 'passed' if run == 1 and not first_log else 'flaky'}
    except (OSError, subprocess.SubprocessError) as error:
        return {**row, 'result': 'infra', 'reason_code': 'tree-copy',
                'seconds': round(time.monotonic() - started, 2), 'reason': 'tree copy: %s' % str(error)[:200]}
    row['tests'] = sorted({test for path in paths[first_log:] for test in failed_tests(Path(path))})
    return row


def advance_verified(repo: Path, ref: str, chain: Sequence[str], records: Iterable[batch.VerdictKey],
                     dry: bool = False) -> batch.Verified:
    """Fast-forward `ref` on origin to the newest tip of `chain` (first-parent, newest first) that a green or
    flaky record covers. Every tick reconciles, so a push that failed is retried by the next tick. A dry run
    names the push and does not make it."""
    greens = {record['tip'] for record in records if record.get('verdict') in batch.BASE_VERDICTS}
    target = next((sha for sha in chain if sha in greens), None)
    try:
        listed = git(repo, 'ls-remote', 'origin', ref)
        current = listed.split()[0] if listed else None
        result: batch.Verified = {'ref': ref, 'sha': current, 'moved': False}
        if target is not None and (current is None or current in chain[chain.index(target) + 1:]):
            if dry:
                return {**result, 'dry': target}
            git(repo, 'push', '--quiet', 'origin', f'{target}:{ref}')
            return {**result, 'sha': target, 'moved': True, 'behind': chain.index(target)}
        return {**result, 'behind': chain.index(current) if current in chain else None}
    except subprocess.SubprocessError as error:
        return {'ref': ref, 'sha': None, 'moved': False, 'error': str(error)}


@contextmanager
def state_of(project: projects.Project, forge: Forge) -> Generator[Path, None, None]:
    """The state folder of a tick. A dry run works on a copy of the batch records, so it never writes into the
    live folder that the next live tick reads."""
    live, dry = Path(project.state), forge.mode == 'dry'
    with tempfile.TemporaryDirectory(prefix='merge-batch-dry-') if dry else nullcontext(live) as folder:
        state = Path(folder)
        state.mkdir(mode=0o700, parents=True, exist_ok=True)
        if dry:
            (state / 'batches').mkdir()
            for record in record_paths(live / 'batches'):
                shutil.copy2(record, state / 'batches' / record.name)
        with (state / 'batch.lock').open('a') as stream:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield state


def tick(project: projects.Project, ref: str, initial_green: str | None, forge: Forge, attempt: Attempt = heavy_attempt,
         proofs: batch_proofs.Proofs | None = None) -> batch.BatchResult:
    """Run a batch through the live, dry or local forge. A missing initial green commit extends the window to the
    root. The optional proof store belongs to the batch suite, and the local forge can land a revert on a local
    branch."""
    repo = Path(project.checkout)
    with state_of(project, forge) as state:
        records, logs = state / 'batches', state / 'logs'
        records.mkdir(exist_ok=True)
        logs.mkdir(exist_ok=True)
        tip = GitTree(repo, ref).commit
        cfg, problems = config.validate(GitTree(repo, tip), project.name)
        if cfg is None:
            raise ValueError('invalid factory config at %s: %s' % (tip, json.dumps(problems)))
        landings = git(repo, 'rev-list', '--first-parent', tip).splitlines()
        seeds: list[batch.Verdict] = []
        chain = landings
        if initial_green:
            seed = GitTree(repo, initial_green).commit
            if seed not in landings:
                raise ValueError('initial green commit is not on the landing chain')
            seeds.append({'tip': seed, 'verdict': 'green', 'completedAt': ''})
            chain = landings[:landings.index(seed) + 1]
        branch = plans.queue_branch(cfg['batch']['suites'])
        queue = GitTree(repo, 'refs/remotes/origin/' + branch).commit if branch else None
        previous = select_pairs(records, queue)
        window = batch.window(chain, [*previous, *seeds])
        matching = [item for item in previous if item.get('queue') == queue]
        known = attributed(chain, matching, window['base'])
        steps = Batch(project, repo, records, logs, cfg, chain, attempt, forge, known, queue=queue)
        result = run_window(project, repo, records, logs, tip, cfg, window, attempt, known, forge, proofs, matching, queue)
        stored = cast(batch.BatchRecord, result) if result['verdict'] in SETTLED else read(records / (tip + '.json'))
        if stored and stored['verdict'] in SETTLED:
            settled = steps.settle(stored, ref)
            result = settled if result is stored else result
        if forge.mode == 'live':
            result = steps.reconcile(result, window['base'])
        if forge.mode != 'local' and (verified := project.verified):
            result['verified'] = advance_verified(repo, verified, landings, [*matching, *seeds, result], forge.mode == 'dry')
        return result


def run_window(project: projects.Project, repo: Path, records: Path, logs: Path, tip: str, cfg: plans.Config,
               window: batch.Window, attempt: Attempt, known: Known, forge: Forge,
               proofs: batch_proofs.Proofs | None = None, previous: Sequence[batch.BatchRecord] = (),
               queue: str | None = None) -> batch.BatchResult:
    key = batch_key(tip, queue)
    path = records / (tip + '.json')
    current = read(path)
    if not window['landings'] and window['last'] and (not queue or current and current['verdict'] in batch.BASE_VERDICTS):
        covered: batch.BatchResult = {'project': project.name, 'tip': tip, 'verdict': 'covered'}
        if queue:
            covered['queue'] = queue
        return covered
    if current and current['verdict'] in SETTLED:
        # A manual dry run can recheck an expired window without touching the live record.
        if forge.mode != 'dry' or not current.get('recovery', {}).get('reason', '').startswith(TIMEOUT):
            return current
    task = '%s-merge-%s' % (project.name, tip)
    batch_id = '%s-merge-%s' % (project.name, key)
    suites = cfg['batch']['suites']
    started_at = datetime.now(timezone.utc).isoformat()

    def run(suite: plans.BatchSuite, label: str | None = None) -> batch.SuiteRow:
        trees = pinned_trees(repo, suite, queue) if queue else None
        return suite_row(repo, suite, tip, task, logs, attempt, trees,
                         '%s-%s' % (batch_id, label) if label else None, log_prefix=batch_id)
    lookup = proofs and batch_proofs.Lookup(proofs, project.branch, repo, previous, tip, suites, forge.mode, run)
    with ThreadPoolExecutor(max_workers=len(suites)) as pool:
        rows = list(pool.map(lookup.row if lookup else run, suites))
    for row in rows:
        if row['result'] == 'failed' and known.get(row['spec']):
            row['inherited'] = sorted(known[row['spec']])
    record: batch.BatchRecord = {**verdict.decide(rows), 'project': project.name, 'id': batch_id, 'tip': tip,
              'base': window['base'], 'landings': window['landings'], 'rows': rows,
              'mode': forge.mode,
              'startedAt': started_at, 'completedAt': datetime.now(timezone.utc).isoformat()}
    if queue:
        record['queue'] = queue
        if record['verdict'] == 'red' and (not window['landings'] or window['last'] == tip):
            record['recovery'] = hold(f'no router landing for queue {queue[:12]}')
    if lookup:
        lookup.settle(record)
    save(path, record)
    return record


# A bisect key is one failing test of a suite ("full::test_x.T.test_y"), or the suite itself when its failure
# named no test ("export").
SEP = '::'
SETTLED = (*batch.TEST_VERDICTS, 'inherited')
MERGE_METHOD = {'squash': 'squash', 'merge-commit': 'merge', 'rebase': 'rebase'}


class Retry(Exception):
    """A confirm or probe run ended on infrastructure: the step is not saved and the next tick runs it again."""


class Unresolved(Exception):
    """The search cannot reliably name a culprit. Hold without a revert."""


def keys_of(record: batch.BatchRecord, known: Known | None = None) -> list[str]:
    """The bisect keys of a red record, without the ones an earlier batch of the window already explained. A key
    is explained only by itself: a suite-level key ('*') does not explain a named test of that suite."""
    known = known or {}
    return sorted(spec + SEP + test if test else spec
                  for spec in record['red'] for test in (record['failures'].get(spec) or [None])
                  if (test or '*') not in known.get(spec, set()))


def attributed(chain: Sequence[str], records: Iterable[batch.BatchRecord], base: str) -> Known:
    """{spec: test ids} that an earlier red batch of this window already explained (a culprit or a red base).
    Only records newer than the green base count: a landed revert ends the window with a green batch."""
    newer: set[str] = set(chain[:chain.index(base)]) if base in chain else set()
    out: Known = {}
    for record in records:
        if record['tip'] not in newer:
            continue
        for key in (record.get('recovery') or {}).get('explained', []):
            spec, _, test = key.partition(SEP)
            out.setdefault(spec, set()).add(test or '*')
    return out


def hold(reason: str) -> batch.Recovery:
    """The recovery of a red batch that names no culprit to revert."""
    return {'bisect': {'statuses': {}, 'probes': [], 'rounds': 0}, 'culprits': [], 'explained': [],
             'action': 'record', 'verdict': 'unresolved', 'reason': reason}


def paused(recovery: batch.Recovery) -> bool:
    return ('checkpoint' in recovery and 'bisect' in recovery and 'revert' not in recovery
            and recovery.get('action') == 'record' and recovery.get('reason', '').startswith(TIMEOUT))


def unresolved_culprit(record: Mapping[str, object]) -> bool:
    """A proven culprit remains open even if an older engine closed its PR on a passing batch."""
    recovery = cast(batch.Recovery, record.get('recovery') or {})
    culprits = recovery.get('culprits', [])
    if (record.get('verdict') != 'red' or record.get('mode', 'live') != 'live'
            or recovery.get('verdict') != 'culprit' or recovery.get('resolvedBy')
            or len(culprits) != 1 or not culprits[0].get('sha')):
        return False
    outcome = recovery.get('revert', {}).get('outcome', '')
    return (outcome.endswith(' is green again')
            or not outcome.startswith(('merged', 'landed', 'closed:', 'resolved:', 'not opened:')))


def recovery_for(record: batch.BatchRecord) -> batch.Recovery:
    return cast(batch.Recovery, cast(Mapping[str, object], record)['recovery'])


def revert_details(record: batch.BatchRecord) -> tuple[batch.Culprit, batch.ExactRevert]:
    recovery = cast(batch.PlannedRevert, cast(object, recovery_for(record)))
    return recovery['culprits'][0], recovery['plan']


def answers(rows: Mapping[str, batch.Brief], keys: Iterable[str]) -> dict[str, bisect.Result]:
    """{key: passed | flaky | absent | failed | missing} of bisect keys from the suite rows of one commit."""
    out: dict[str, bisect.Result] = {}
    for key in keys:
        spec, _, test = key.partition(SEP)
        row = rows[spec]
        result, tests = row['result'], row.get('tests', [])
        if result in ('passed', 'flaky', 'absent'):
            out[key] = result
        else:
            out[key] = 'failed' if not test or test in tests else 'passed' if tests else 'missing'
    return out


@final
class Batch:
    """settle(): the live steps after a verdict. Each step saves the record when it is done, so a tick after a
    crash or a restart continues at the first step that is missing. A dry run saves only to its own copy.

    A culprit is named only from runs of this batch: its failing tests pass at the window base
    in the confirm run, which runs the tip and the base at the same time. After bisect, a fresh pair must fail at
    the candidate and pass at its parent. A failure at the base too is the environment (a Mac image, the clock,
    the network, a pinned tree): hold, no revert."""

    def __init__(self, project: projects.Project, repo: Path, records: Path, logs: Path, cfg: plans.Config,
                 chain: Sequence[str], attempt: Attempt, forge: Forge, known: Known,
                 queue: str | None = None) -> None:
        self.queue = queue
        self.project, self.repo, self.records, self.logs, self.cfg = project, repo, records, logs, cfg
        self.chain, self.attempt, self.forge, self.known = chain, attempt, forge, known
        self.local = forge if isinstance(forge, LocalRecovery) else None
        self.workers = self.local.workers if self.local else None
        self.ref: str | None = None
        self.until = 0.0
        self.present: dict[str, set[str]] = {}
        self.suites = {suite['id']: suite for suite in cfg['batch']['suites']}

    def save(self, record: batch.BatchRecord) -> None:
        if self.forge.mode != 'dry':
            save(self.records / record_name(record, self.queue), record)

    def settle(self, record: batch.BatchRecord, ref: str | None = None) -> batch.BatchRecord:
        self.ref = ref
        try:
            if record['verdict'] == 'red':
                if self.forge.mode == 'live' and self.project.handback and 'recovery' not in record:
                    self.alert(record)
                self.recover(record, record.setdefault('recovery', {}))
        except Retry as error:
            return {**record, 'retry': str(error)}
        return self.post(record)

    def moved(self, record: batch.BatchRecord) -> bool:
        if self.forge.mode != 'live' or record['tip'] != self.chain[0]:
            return False
        if self.ref and GitTree(self.repo, self.ref).commit != record['tip']:
            return True
        return any(row.get('trees', {}) != pinned_trees(self.repo, self.suites[row['spec']]) for row in record['rows'])

    def recover(self, record: batch.BatchRecord, recovery: batch.Recovery) -> None:
        resuming = paused(recovery)
        saved_plan = 'bisect' in recovery and not resuming
        if not saved_plan:
            if not recovery and self.forge.mode == 'live':
                recovery['checkpoint'] = {'remaining': SEARCH_STARTS, 'answers': {}}
            start = time.time() if resuming else datetime.fromisoformat(cast(str, record['completedAt'])).timestamp()
            self.until = start + SETTLE_SECONDS
            try:
                if resuming and self.moved(record):
                    raise Unresolved('branch moved during the search, manual review required')
                if 'checkpoint' in recovery:
                    check = recovery['checkpoint']
                    if (not isinstance(cast(object, check), dict) or type(check.get('remaining')) is not int
                            or not 0 <= check['remaining'] <= SEARCH_STARTS or not isinstance(check.get('answers'), dict)):
                        raise Unresolved('invalid search checkpoint, manual review required')
                if 'confirm' not in recovery:
                    self.reserve(record)
                    recovery['confirm'] = self.confirm(record)
                    self.save(record)
                outcome = self.bisect(record) if recovery['confirm']['confirmed'] else hold('not repeated on the confirm run')
                recovery.pop('reason', None)
                recovery.update(outcome)
            except Unresolved as error:
                if str(error).startswith(TIMEOUT) and 'checkpoint' in recovery:
                    recovery.update(hold(recovery.get('reason') or str(error)))
                    self.save(record)
                    return
                recovery.update(hold(str(error)))
            recovery.pop('checkpoint', None)
            self.save(record)
        done = recovery.get('revert', {})
        if recovery.get('action') == 'revert' and not (done.get('pr') or done.get('outcome')):
            if saved_plan and self.block_saved_revert(record):
                self.save(record)
                return
            if stale := self.stale(record):
                recovery['revert'] = {**done, 'outcome': 'not opened: ' + stale}
                if 'checked' in done and isinstance(self.forge, GitHub):
                    branch = revert_branch(revert_details(record)[0])
                    number = self.forge.find_pr(branch, self.project.branch)
                    if number and self.forge.pull(number)['head'] == done['commit']:
                        recovery['revert'] = {**done, 'branch': branch, 'pr': number}
            else:
                run = lambda: self.test_revert(record, done)
                recovery['revert'] = self.local.approve(record, done, run) if self.local else run()
            self.save(record)

    def post(self, record: batch.BatchRecord) -> batch.BatchRecord:
        state, description = status_of(record)
        if queue := record.get('queue'):
            description = f'queue {queue}: {description}'[:merge_core.STATUS_LIMIT]
        if record.get('status') != {'state': state, 'description': description, 'posted': True}:
            posted = self.forge.post_status(record['tip'], state, description)
            record['status'] = {'state': state, 'description': description, 'posted': posted}
            self.save(record)
        return record

    def reserve(self, record: batch.BatchRecord, search: bisect.State | None = None) -> None:
        recovery = recovery_for(record)
        checkpoint = recovery.get('checkpoint')
        if checkpoint is not None and not checkpoint['remaining']:
            raise Unresolved('search start limit reached, manual review required')
        if 'confirm' in recovery and time.time() > self.until:
            # Count overlapping suspect ranges once. At the final pair just one candidate remains.
            left = len({i for item in search['specs'].values() if item['status'] in ('searching', 'culprit')
                        for i in range(item['lo'] + 1, item['hi'] + 1)}) if search else 1
            next_step = 'resuming at this tip' if checkpoint else 'review or restart the search'
            raise Unresolved(f"{TIMEOUT}{left} of {record['landings']} changes left, {next_step} "
                             f"({SETTLE_SECONDS // 60} min limit). Run "
                             f"python3 pipeline/merge_batch.py --dry-run --project {record['project']} "
                             f"--ref {record['tip']} --initial-green {record['base']}")
        if checkpoint is not None:
            checkpoint['remaining'] -= 1
            self.save(record)

    def rows(self, plan: Sequence[Pair], label: str, record: batch.BatchRecord,
             files: Mapping[str, list[str]] | None = None) -> dict[Pair, batch.SuiteRow]:
        """Run each (commit, suite) pair with the pinned trees, under the batch's Heavy task. A file-scoped
        suite can run only its narrowed red files. The caller supplies the plan order and proof context."""
        pins = {row['spec']: row.get('trees', {}) for row in record['rows']}

        for commit, _ in plan:
            if commit not in self.present:
                self.present[commit] = suite_ids(self.repo, commit, self.project.name)

        def run(item: Pair) -> batch.SuiteRow:
            commit, spec = item
            if spec not in self.present[commit]:
                return {'spec': spec, 'result': 'absent', 'jobs': [], 'logs': []}
            suite = batch_proofs.scoped(self.repo, self.suites[spec], commit, (files or {}).get(spec))
            task = '%s-merge-%s' % (record['project'], record['tip'])
            return suite_row(self.repo, suite, commit, task, self.logs, self.attempt,
                             trees=pins.get(spec, {}), label='%s-%s-%s' % (record['id'], label, commit[:12]))
        with ThreadPoolExecutor(max_workers=self.workers or len(plan)) as pool:
            rows = list(pool.map(run, plan))
        if reasons := [row.get('reason', '') for row in rows if row['result'] == 'infra']:
            raise Retry('%s: %s' % (label, '; '.join(reasons)))
        return dict(zip(plan, rows))

    def confirm(self, record: batch.BatchRecord) -> batch.Confirmation:
        tip, base = record['tip'], record['base']
        narrow = batch_proofs.narrow(self.repo, self.suites, record)

        def again(spec: str) -> bool:
            failed = record['failures'].get(spec)
            return rows[tip, spec]['result'] == 'failed' and (
                not failed or not set(rows[tip, spec].get('tests', [])).isdisjoint(failed))
        rows = self.rows(list(product((tip, base), record['red'])), 'confirm', record, narrow['files'])
        if not all(map(again, narrow['files'])):
            self.reserve(record)
            rows.update(self.rows(list(product((tip, base), sorted(narrow['files']))), 'confirm-full', record))
            narrow = batch_proofs.widened(narrow, 'the red files alone did not fail again at the tip')

        briefs: list[dict[str, batch.Brief]] = [
            {spec: {'result': row['result'], 'tests': row.get('tests', []), 'jobs': row['jobs']}
             for spec in record['red'] for row in (rows[commit, spec],)} for commit in (tip, base)]
        return {'confirmed': all(map(again, record['red'])), 'rows': briefs[0], 'base': briefs[1], 'narrow': narrow}

    def bisect(self, record: batch.BatchRecord) -> batch.Recovery:
        """Search the first-parent landings from the window base to the tip per failing test ID.
        The culprit's first parent sets the revert policy, so the culprit cannot set the rules for its own revert."""
        base, tip = record['base'], record['tip']
        confirm = cast(batch.Confirmation, recovery_for(record).get('confirm'))
        files = scope['files'] if (scope := confirm.get('narrow')) else None

        checkpoint = recovery_for(record).get('checkpoint')
        lock = threading.Lock()

        def probe(commit: str, keys: list[str]) -> dict[str, bisect.Result]:
            with lock:
                if checkpoint and commit in checkpoint['answers']:
                    saved = checkpoint['answers'][commit]
                    if (not isinstance(cast(object, saved), dict) or set(saved) != set(keys)
                            or any(value not in ('passed', 'failed', 'flaky', 'absent', 'missing') for value in saved.values())):
                        raise Unresolved('invalid probe checkpoint, manual review required')
                    return saved
                self.reserve(record, search)
            specs = sorted({key.partition(SEP)[0] for key in keys})
            rows = self.rows(list(product((commit,), specs)), 'probe', record, files)
            result = answers({spec: rows[commit, spec] for spec in specs}, keys)
            if checkpoint:
                with lock:
                    checkpoint['answers'][commit] = result
                    self.save(record)
            return result

        keys = keys_of(record, self.known)
        at_tip, at_base = answers(confirm['rows'], keys), answers(confirm['base'], keys)
        statuses: dict[str, str] = {key: 'pre-existing' if at_base[key] == 'failed' else 'not repeated' if at_tip[key] != 'failed'
                    else 'unsure at the base' for key in keys
                    if at_tip[key] != 'failed' or at_base[key] not in ('passed', 'absent')}
        results: batch.Search = {'statuses': statuses, 'probes': [], 'rounds': 0}
        culprits: list[batch.Culprit] = []
        if searched := [key for key in keys if key not in statuses]:
            points = list(reversed(self.chain[:self.chain.index(base) + 1]))
            cache: list[tuple[str, str, bisect.Result]] = [(sha, key, 'failed' if sha == tip else 'passed') for sha in (tip, base) for key in searched]
            search = bisect.initial_state(points, 0, searched)
            bisect.run(search, probe, cache=cache, parallel=self.workers or PROBE_PARALLEL)
            statuses.update((key, item['status']) for key, item in search['specs'].items())
            results.update(probes=search['probes'], rounds=search['rounds'])
            culprits = [{**group, 'pr': history.pr_and_title(git(self.repo, 'log', '-1', '--format=%s', group['sha']))[0]}
                        for group in bisect.culprits(search)]
        held = self.held(record, results, culprits, files)
        explained = sorted(key for key, status in statuses.items() if status in ('culprit', 'pre-existing'))
        out: batch.Recovery = {'bisect': results, 'culprits': culprits, 'explained': explained, 'action': 'record', 'verdict': 'culprit'}
        if held:
            return {**out, 'verdict': held[0], 'reason': held[1]}
        if self.moved(record):
            raise Unresolved('branch moved during the search, manual review required')
        return {**out, **self.plan_revert(culprits[0]['sha'], tip)}

    def plan_revert(self, first: str, tip: str) -> batch.Recovery:
        if (policy := config.validate(GitTree(self.repo, first + '^1'), self.project.name)[0]) is None:
            return {'action': 'record', 'reason': 'no valid .ci/factory.json at the parent of %s' % first[:12]}
        plan = revert.plan(policy, self.repo, first, tip)
        if (plan.get('action'), plan.get('rung')) == ('revert', 'exact'):
            return {'plan': plan, 'action': 'revert'}
        reason = cast(str, plan.get('reason') or plan.get('code'))
        if plan.get('code') == 'never-auto':
            reason = BLOCKED + reason
        return {'plan': plan, 'action': 'record', 'reason': reason}

    def block_saved_revert(self, record: batch.BatchRecord) -> bool:
        """A saved exact plan may predate the current migration checks."""
        recovery = recovery_for(record)
        fresh = self.plan_revert(recovery['culprits'][0]['sha'], record['tip'])
        if fresh['action'] == 'revert':
            return False
        recovery.update(fresh)
        return True

    def held(self, record: batch.BatchRecord, search: batch.Search,
             culprits: list[batch.Culprit], files: Mapping[str, list[str]] | None) -> tuple[str, str] | None:
        """{verdict, reason} when the evidence names no single culprit, else None."""
        names, statuses = ', '.join(map(label, culprits)), search['statuses']
        open_keys = sorted(key for key, status in statuses.items() if status not in ('culprit', 'pre-existing'))
        if len(culprits) > 1:
            return 'two culprits', 'cannot separate %s' % names
        if open_keys:
            if culprits:
                return 'unresolved', 'cannot separate %s; unresolved: %s' % (names, ', '.join(open_keys[:3]))
            return 'unresolved', 'unresolved: ' + ', '.join('%s %s' % (key, statuses[key]) for key in open_keys[:3])
        if not culprits:
            return 'environment', 'environment: fails at the base %s too, in this batch' % record['base'][:12]
        culprit = culprits[0]
        pair = search['pair'] = self.confirm_pair(record, culprit, files)
        candidate, parent = pair[culprit['sha']], pair[culprit['parent']]
        confirmed = [key for key in culprit['specs'] if candidate[key] == 'failed' and parent[key] in ('passed', 'absent')]
        for key in set(culprit['specs']) - set(confirmed):
            statuses[key] = 'flaky' if confirmed or candidate[key] in ('passed', 'flaky') else 'unresolved'
        if confirmed:
            culprit['specs'] = confirmed
            return None
        culprits.clear()
        return 'unresolved', '%s did not fail again beside its parent' % names

    def confirm_pair(self, record: batch.BatchRecord, culprit: batch.Culprit,
                     files: Mapping[str, list[str]] | None) -> dict[str, dict[str, bisect.Result]]:
        self.reserve(record)
        candidate, parent = culprit['sha'], culprit['parent']
        specs = sorted({key.partition(SEP)[0] for key in culprit['specs']})
        rows = self.rows(list(product((candidate, parent), specs)), 'pair', record, files)
        at = {commit: answers({spec: rows[commit, spec] for spec in specs}, culprit['specs']) for commit in (candidate, parent)}
        for spec in specs:
            if (row := rows[candidate, spec]).get('tests'):
                first, second = [failed_tests(Path(path)) for path in row['logs']]
                mixed = 'flaky' if first and second else 'missing'
                at[candidate].update((key, mixed) for test in first ^ second if (key := spec + SEP + test) in at[candidate])
        return at

    def stale(self, record: batch.BatchRecord) -> str | None:
        """Only a no-op inverse proves the culprit is gone from the current tree."""
        if record['tip'] not in self.chain[1:]:
            return None
        tip, culprit = self.chain[0], recovery_for(record)['culprits'][0]
        tree, _ = revert.exact_tree(self.repo, culprit['sha'], tip)
        if tree == git(self.repo, 'rev-parse', tip + '^{tree}'):
            return 'the culprit is already reverted on %s' % self.project.branch
        return None

    def drive(self, record: batch.BatchRecord, done: batch.RevertProgress, number: int, covered: bool) -> str | None:
        """Only a strict forge can attest the owner, refs, pusher, gate and previous write.
        GitHub supplies no such transaction. Never resume one through the ordinary merge path.

        A strict read binds the project, PR, refs and tip. None means unresolved. A trusted receipt names
        the actual ordered update parents and tree, or the attributed squash on the first-parent chain.
        Only the fixture supplies this read and a conditional update. The gate key covers head, tip and tree.
        A definite refusal raises ValueError. A lost reply leaves the saved attempt open for observation."""
        forge = cast(GitHub, self.forge)
        if observe := getattr(forge, 'strict_revert', None):
            try:
                culprit, plan = revert_details(record)
                repo, tip, original = self.repo, self.chain[0], done['commit']
                branch, sha = done['branch'], culprit['sha']
                if (record['project'], record['verdict'], done['merger'], branch, plan['confirm'], done['checked'],
                        self.cfg['repo'].get('merge'), recovery_for(record).get('action')) != (
                        self.project.name, 'red', 'batch', 'revert/batch-' + sha[:12], False, record['red'], 'squash', 'revert'):
                    return None
                prior = done.get('attempt', batch.RevertAttempt(kind='ready', head=original, tip=record['tip'], tree=plan['tree']))
                if (evidence := observe(self.project, number, branch, tip, original, prior)) is None:
                    return None
                receipt, trusted, head, gate, update = evidence
                if trusted is not True or receipt != prior:
                    return 'held: unexpected revert result'
                if prior['kind'] == 'merge':
                    return 'merged'
                if stale := self.stale(record):
                    return 'resolved: ' + stale
                if covered:
                    return None
                tree = git(repo, 'merge-tree', '--write-tree', tip, original)
                fresh = revert.plan(self.cfg, repo, sha, tip)
                paths = git(repo, 'diff', '--name-only', tip, tree).splitlines()
                if not paths or (fresh['tree'], fresh['confirm'], fresh['pathClass'], paths) != (
                        tree, False, plan['pathClass'], plan['pathClass']['paths']):
                    return 'held: revert policy or paths changed'
                if (tree, original) != (git(repo, 'merge-tree', '--write-tree', tip, head),
                                        revert_commit(repo, sha, record['tip'], plan['tree'])):
                    return 'held: revert plan changed'
                behind = git(repo, 'merge-base', tip, head) != tip
                kind = 'update' if behind else 'merge' if gate == (head, tip, tree) else 'ready'
                done['attempt'] = {'kind': kind, 'head': head, 'tip': tip, 'tree': tree}
                self.save(record)
                try:
                    if behind:
                        update(number, expected_head_sha=head, tip=tip)
                    elif kind == 'merge':
                        forge.merge(number, head, 'squash', git(repo, 'log', '-1', '--format=%B', original))
                except ValueError as refusal:
                    return 'held: {}, head={head}, mergeable={mergeable}'.format(refusal, **forge.pull(number))
            except (ValueError, LookupError, revert.RevertError, subprocess.CalledProcessError) as error:
                return 'held: ' + str(error)
            except (OSError, subprocess.TimeoutExpired) as error:
                print(error, file=sys.stderr)
            return None
        if 'attempt' in done:
            return 'held: missing strict evidence'
        pull = forge.pull(number)
        if pull['head'] != done.get('commit'):
            return 'held: its head is not the batch revert commit'
        if pull['merged'] or pull['state'] != 'open':
            return 'merged' if pull['merged'] else 'held: closed by hand'
        if stale := self.stale(record):
            forge.close_pr(number, 'Closed by the merge batch: %s.' % stale)
            return 'closed: ' + stale
        if pull['mergeable'] is False:
            return 'held: it conflicts with %s' % self.project.branch
        if covered or done.get('merger') != 'batch':
            return None
        gate = forge.gate(pull['head'])
        if gate == 'success':
            if self.moved(record):
                return 'held: branch moved during the gate check'
            forge.merge(number, pull['head'], MERGE_METHOD[cast(str, self.cfg['repo'].get('merge', 'merge-commit'))],
                        git(self.repo, 'log', '-1', '--format=%B', pull['head']))
            return 'merged'
        return 'held: its ci-cd/gate is %s' % gate if gate in ('failure', 'error') else None

    def test_revert(self, record: batch.BatchRecord, done: batch.RevertProgress) -> batch.RevertProgress:
        """Test the revert at the tip before publishing it. A first failing landing can precede a fix and a second
        failure in the same window. Hold any revert that still fails. A local revert must pass every suite.
        A confirm-only revert has a person as its merger."""
        culprit, plan = revert_details(record)
        commit = done.get('commit') or revert_commit(self.repo, culprit['sha'], record['tip'], plan['tree'])
        if 'checked' not in done:
            specs = sorted(self.suites) if self.local else record['red']
            rows = self.rows([(commit, spec) for spec in specs], 'revert', record)
            if red := [spec for spec in specs if rows[commit, spec]['result'] == 'failed']:
                return {'commit': commit, 'outcome': f"held: {', '.join(red)} still fails on the revert {commit[:12]}"}
            recovery_for(record)['revert'] = done = {'commit': commit, 'checked': specs}
            self.save(record)
        if self.local:
            return {**self.local.publish(self.repo, record, commit), 'checked': done['checked']}
        if self.moved(record):
            return {**done, 'outcome': 'held: branch moved during the revert check'}
        branch = revert_branch(culprit)
        title = 'revert: %s (red batch %s)' % (label(culprit), record['id'])
        forge = cast(Union[GitHub, DryForge], self.forge)
        forge.push(commit, branch)
        pr = forge.open_pr(branch, self.project.branch, title, evidence(self.repo, record))
        return {**done, 'branch': branch, 'title': title, 'pr': pr, 'merger': 'person' if plan['confirm'] else 'batch'}

    def alert(self, record: batch.BatchRecord) -> str | None:
        """Drain the existing handback slot in order, including a red left by a crash on an older tip."""
        if record['verdict'] == 'red' and not record.get('handback'):
            end = record['completedAt']
            completed = datetime.fromisoformat(end).timestamp() if isinstance(end, str) else end
            if datetime.now(timezone.utc).timestamp() - completed >= 2 * 3600:
                return None
        while event := handback_event(record):
            previous = record.get('handback', {})
            same = previous.get('key') == event['key']
            failed_assignment = previous.get('event') == 'batch_red' and previous.get('status') == 'failed'
            attempts = previous.get('attempts', 0) if same or failed_assignment else 0
            if same and (previous.get('status') != 'failed' or attempts >= HANDBACK_TRIES):
                break
            if event['event'] == 'batch_red':
                # If the receiver accepts and the reply is lost, send the outcome instead of a second assignment.
                record.setdefault('recovery', {})
                self.save(record)
                owner = self.cfg.get('owner', {}).get('name') or self.project.name
                event['reason'] = f"Owner: {owner}. Batch {record['id']}."
            data = handback_data(record, event, repo=self.project.github, branch=self.project.branch)
            route = self.project.handback
            if route:
                route = {**route, 'timeout_s': min(10, cast(float, route.get('timeout_s', 10)))}
            receipt = record['handback'] = deliver(route, data, event['key'], attempts)
            self.save(record)
            if receipt['status'] == 'failed' and receipt['attempts'] < HANDBACK_TRIES:
                return '%s %s: %s' % (record['id'], event['event'], receipt['error'])
        return None

    def reconcile(self, result: batch.BatchResult, base: str) -> batch.BatchResult:
        """Resolve open reverts before delivering handbacks from their saved outcomes."""
        # The current tick can advance the green base before we deliver an older red.
        green = result['tip'] if result['verdict'] in batch.BASE_VERDICTS else base
        covered = set(self.chain[self.chain.index(green) + 1:])
        records = [item for path in record_paths(self.records) if (item := read(path)) and item['tip'] in self.chain]
        for record in records:
            recovery = record.get('recovery', {})
            done = recovery.get('revert', {})
            # Resolve these from Git alone. Keep the PR outcome and delivery receipt intact.
            if (record.get('queue') != self.queue or recovery.get('action') == 'record'
                    or done.get('outcome', '').startswith(('closed:', 'not opened:'))):
                if unresolved_culprit(record) and self.stale(record):
                    recovery['resolvedBy'] = self.chain[0]
                    self.save(record)
                continue
            if (record['tip'] != result['tip'] and record.get('mode') == 'live' and recovery.get('action') == 'revert'
                    and 'checked' in done and not (done.get('pr') or done.get('outcome'))):
                self.recover(record, recovery)
                self.post(record)
                done = recovery['revert']
            if (record.get('mode') == 'live' and recovery.get('action') == 'revert'
                    and done.get('outcome', '').startswith('held:') and (stale := self.stale(record))):
                done['outcome'] = 'resolved: %s at %s' % (stale, self.chain[0])
                self.save(record)
            if isinstance(number := done.get('pr'), int) and not done.get('outcome'):
                if self.block_saved_revert(record):
                    outcome = 'held: ' + recovery['reason']
                elif not (outcome := self.drive(record, done, number, record['tip'] in covered)):
                    continue
                done['outcome'] = outcome
                print('merge batch %s: revert #%d %s' % (record['id'], number, outcome), file=sys.stderr)
                self.save(record)
                self.post(record)
        owed = None
        for record in records:
            if record.get('queue') != self.queue and record.get('handback', {}).get('status') != 'failed':
                continue
            if record['tip'] in covered and not record.get('handback'):
                continue
            # Retry older alerts, but only the current tip can keep this wake open.
            error = self.alert(record)
            if record['tip'] == result['tip'] and record.get('queue') == self.queue:
                owed = error
                if result['verdict'] in SETTLED and 'retry' not in result:
                    result = record
        if 'retry' not in result:
            if paused(result.get('recovery', {})):
                result['retry'] = RESUME
            elif owed:
                result['retry'] = 'handback not delivered: ' + owed
        return result


def revert_branch(culprit: batch.Culprit) -> str:
    return 'revert/batch-' + culprit['sha'][:12]


def label(culprit: batch.Culprit) -> str:
    return '#%d' % culprit['pr'] if culprit.get('pr') else culprit['sha'][:12]


def revert_command(repo: Path, culprit: str) -> str:
    """`git revert` of a landing: `-m 1` for a merge, plain for a squash commit."""
    return 'git revert %s%s' % ('-m 1 ' if ' ' in git(repo, 'show', '-s', '--format=%P', culprit) else '', culprit)


def revert_commit(repo: Path, culprit: str, tip: str, tree: str) -> str:
    """The commit that `git revert` of the culprit makes on the tip: engine.revert's exact tree, git's message. Its
    dates are the tip's commit date, so a retry after a lost reply makes the same commit."""
    parents, _, subject = git(repo, 'log', '-1', '--format=%P%n%s', culprit).partition('\n')
    suffix = ', reversing\nchanges made to ' + parents.split()[0] if ' ' in parents else ''
    message = f'Revert "{subject}"\n\nThis reverts commit {culprit}{suffix}.\n'
    identity = {'NAME': 'Heavy merge batch', 'EMAIL': 'heavy@localhost', 'DATE': git(repo, 'log', '-1', '--format=%cI', tip)}
    env = {**os.environ, **{f'GIT_{role}_{k}': v for role in ('AUTHOR', 'COMMITTER') for k, v in identity.items()}}
    return subprocess.check_output(['git', '-C', str(repo), 'commit-tree', tree, '-p', tip, '-m', message],
                                   text=True, env=env, timeout=120).strip()


def evidence(repo: Path, record: batch.BatchRecord) -> str:
    culprit, plan = revert_details(record)
    search = cast(batch.Search, cast(Mapping[str, object], recovery_for(record))['bisect'])
    lines = ['Red merge batch `{id}` at `{tip}` ({landings} landings since `{base}`).'.format(**record), '',
             'Failing tests (failed twice at the tip, again on the confirm run, and passed at the window base in that same run):',
             *('- `%s`' % key for key in sorted(culprit['specs'])), '',
             'Bisect over first-parent landings found candidate `{sha}` and parent `{parent}`.'.format(**culprit),
             '', '| probe | round | commit | results |', '|---|---|---|---|']
    lines += ['| %d | %d | `%s` | %s |' % (probe['id'], probe['round'], probe['sha'][:12], ', '.join(
        '%s %s' % (key, result) for key, result in sorted((probe['results'] or {}).items())) or 'no result')
              for probe in search['probes']]
    if pair := search.get('pair'):
        lines += ['', 'Final paired run:', '', '| commit | results |', '|---|---|']
        lines += ['| `%s` | %s |' % (sha[:12], ', '.join('%s %s' % item for item in sorted(pair[sha].items())))
                  for sha in (culprit['sha'], culprit['parent'])]
    lines += ['', ('This PR is `%s` on the batch tip: revert only, no fix on top. The merge batch '
              + 'requires a green ci-cd/gate to merge. A later passing batch pauses automatic merging. '
              + 'It closes this PR only if the exact revert leaves the tree unchanged.') % revert_command(repo, culprit['sha'])]
    if plan.get('confirm'):
        lines += ['', 'Confirm-only path: %s. A person merges this revert.' % '; '.join(plan['pathClass']['reasons'])]
    return '\n'.join(lines)


def recovery_report(red: Sequence[str], recovery: batch.Recovery) -> tuple[str, tuple[HandbackKind, str] | None]:
    failing, limit = ', '.join(red), merge_core.STATUS_LIMIT
    fields = cast(Mapping[str, object], recovery)
    if fields['action'] == 'record':
        reason, confirm = str(fields['reason']), recovery.get('confirm')
        status = (f'red {failing}: {reason}; no revert' if confirm is None or confirm['confirmed']
                  else f'red {failing}, not repeated on the confirm run; no revert')
        return status[:limit], ('escalated', reason)
    planned, done = cast(batch.PlannedRevert, fields), recovery.get('revert', {})
    pr = f'#{number}' if isinstance(number := done.get('pr'), int) else None
    ref = pr or done.get('commit', '')[:12]
    status = f"red {failing}: culprit {label(planned['culprits'][0])}; revert {pr or 'PR pending'}"
    if outcome := done.get('outcome'):
        status = f'{status} {outcome}'[:limit]
        if outcome.startswith(('closed', 'not opened', 'resolved:')):
            return status, None
        if outcome == 'not applied':
            return status, ('batch_red', 'run again with --apply-revert to revert it')
        merged = outcome == 'merged' or outcome.startswith('landed')
        return status, ('reverted' if merged else 'escalated', f'revert {ref} {outcome}')
    if (plan := planned['plan']).get('confirm'):
        reasons = '; '.join(plan['pathClass']['reasons'])
        return status[:limit], ('escalated', f'confirm-only, a person merges revert {ref}: {reasons}')
    return status[:limit], ('reverting', f'revert {ref} is open; it merges when its {GATE} is green') if pr else None


def status_of(record: batch.BatchRecord) -> tuple[merge_core.CommitState, str]:
    """(state, description) of the one ci-cd/batch status of a settled batch."""
    state = merge_core.commit_state(merge_core.batch_verdict(outcome := record['verdict']))
    landings = '1 landing' if record['landings'] == 1 else '%d landings' % record['landings']
    if outcome == 'green':
        return state, 'green: %s' % landings
    if outcome == 'flaky':
        return state, 'flaky %s: passed on retry, %s' % (', '.join(record['flaky']), landings)
    if outcome == 'inherited':
        return state, 'red: the failures an earlier batch of this window explained (%s)' % ', '.join(record['inherited'])
    return state, recovery_report(record['red'], recovery_for(record))[0]


def handback_event(record: Mapping[str, object]) -> _KeyedEvent | None:
    """The event owed by a red batch, or None. The handback key stays stable across retries."""
    if record['verdict'] != 'red':
        return None
    recovery = cast(batch.Recovery, record.get('recovery', {}))
    if recovery.get('resolvedBy'):
        return None
    receipt = cast(batch.Handback, record.get('handback', {}))
    # Older settled records keep their original outcome keys. New live batches use the batch ID.
    if record.get('mode') == 'live':
        assigned = receipt.get('key') == record['id'] and receipt.get('status') == 'delivered'
        first = not receipt and 'recovery' not in record
        if first or (assigned and not recovery.get('reason', '').startswith((TIMEOUT, BLOCKED))):
            return {'event': 'batch_red', 'key': str(record['id']), 'reason': 'red batch'}
    if 'bisect' not in recovery:
        if record.get('mode') == 'live' and receipt.get('status') == 'failed':
            return {'event': 'escalated', 'key': 'assignment unconfirmed', 'reason': 'Red batch awaiting confirmation.'}
        return None
    found = recovery_report(cast(list[str], record['red']), recovery)[1]
    return {'event': found[0], 'key': '%s: %s' % found, 'reason': found[1]} if found else None


def handback_data(record: Mapping[str, object], event: batch.HandbackEvent, **extra: object) -> HandbackData:
    """The JSON of one handback: what the owning agent needs to act on it."""
    recovery = cast(batch.Recovery, record.get('recovery', {}))
    if event['event'] == 'batch_red' and record.get('mode') == 'live':
        recovery = {}  # Keep the original alert identical if a retry follows the search.
    culprit, done = next(iter(recovery.get('culprits', [])), {}), recovery.get('revert', {})
    return cast(HandbackData, cast(object, {'event': event['event'], 'reason': event['reason'], 'project': record['project'],
                              'batch': record['id'], 'tip': record['tip'], 'base': record.get('base'),
                              'failing_specs': record.get('red', []), 'culprit': culprit.get('sha'),
                              'pr': culprit.get('pr'), 'revert_commit': done.get('commit'),
                              'revert_pr': pr if isinstance(pr := done.get('pr'), int) else None, **extra}))


def summary(data: HandbackData) -> str:
    """At most three plain lines, without backticks, for the handback target."""
    found = ['failing: ' + (', '.join(data.get('failing_specs', [])) or 'none')]
    if culprit := data.get('culprit'):
        subject, pr = data.get('culprit_subject'), data.get('pr')
        found.append(' '.join(filter(None, (f'culprit: {culprit[:12]}', subject, f'(#{pr})' if pr else ''))))
    commit, revert_pr = (data.get('revert_commit') or '')[:12], data.get('revert_pr')
    if ref := ' '.join(filter(None, (commit, f'#{revert_pr}' if revert_pr else ''))):
        found.append('revert: ' + ref)
    where = ' '.join(filter(None, (data['project'], data.get('branch'))))
    lines = (f"heavy batch {data['event']}: {where} at {data['tip'][:12]}", '; '.join(found),
             'reason: ' + data['reason'] + ('; proof: ' + proof if (proof := data.get('proof')) else ''))
    return '\n'.join(' '.join(line.replace('`', "'").split())[:HANDBACK_LINE] for line in lines)


def handback_env(data: HandbackData) -> dict[str, str]:
    optional = {f'HEAVY_{field.upper()}': data.get(field) or '' for field in ('branch', 'culprit', 'revert_commit', 'proof')}
    return {**optional, 'HEAVY_EVENT': data['event'], 'HEAVY_EVENT_JSON': json.dumps(data, sort_keys=True),
            'HEAVY_REPO': data.get('repo') or data['project'], 'HEAVY_TIP': data['tip'],
            'HEAVY_FAILING_SPECS': ' '.join(data.get('failing_specs') or []), 'HEAVY_PR': str(data.get('pr') or '')}


def deliver(route: Mapping[str, object] | None, data: HandbackData, key: str, attempts: int = 0) -> batch.Handback:
    """One handback through router/notify.py -> its receipt {key, event, status, at, attempts, target, error, text}.
    route: the project's handback setting, {target, adapter, argv | url, ...} (notify settings), or None:
    status unconfigured. A delivery error is a failed receipt, never an exception."""
    text, at = summary(data), datetime.now(timezone.utc).isoformat()
    settings = dict(route or {})
    target = cast(Optional[str], settings.pop('target', None))
    status, error = 'unconfigured', 'no handback in the site row of the project'
    if route:
        attempts += 1
        settings.update(data=data, env=handback_env(data))
        try:
            import notify
            receipt = notify.send('event', text, target, settings)
            status, error = ('delivered', None) if receipt.delivered else ('failed', receipt.detail or 'not delivered')
        except Exception as failure:
            status, error = 'failed', '%s: %s' % (type(failure).__name__, str(failure)[:200])
    return {'key': key, 'event': data['event'], 'at': at, 'text': text, 'target': target, 'attempts': attempts,
            'status': status, 'error': error}


@final
class GitHub:
    """The live forge: git pushes from the checkout and `gh api` calls. Nothing is forced; every call is safe to
    repeat (an existing branch or open PR is reused, a status is posted again). A closed PR is never reused."""
    mode = 'live'

    def __init__(self, repo: Path, slug: str) -> None:
        self.repo, self.slug = repo, slug

    def gh(self, *args: str) -> object:
        return cast(object, json.loads(subprocess.check_output(['gh', 'api', *args], text=True, timeout=120) or 'null'))

    def push(self, commit: str, branch: str) -> None:
        if not git(self.repo, 'ls-remote', 'origin', 'refs/heads/' + branch):
            git(self.repo, 'push', '--quiet', 'origin', '%s:refs/heads/%s' % (commit, branch))

    def find_pr(self, branch: str, base: str) -> int | None:
        owner, pulls = self.slug.split('/')[0], f'repos/{self.slug}/pulls'
        query = f'{pulls}?state=open&head={owner}:{branch}&base=' + quote(base, safe='')
        opened = cast(list[dict[str, int]], self.gh(query))
        return opened[0]['number'] if opened else None

    def open_pr(self, branch: str, base: str, title: str, body: str) -> int:
        return self.find_pr(branch, base) or cast(dict[str, int], self.gh(
            '-X', 'POST', f'repos/{self.slug}/pulls', '-f', 'title=' + title, '-f', 'head=' + branch,
            '-f', 'base=' + base, '-f', 'body=' + body))['number']

    def pull(self, number: int) -> Pull:
        data = cast(_GitHubPull, self.gh('repos/%s/pulls/%d' % (self.slug, number)))
        return Pull(state=data['state'], merged=data['merged'], head=data['head']['sha'], mergeable=data['mergeable'])

    def gate(self, sha: str) -> str:
        """The ci-cd/gate state of sha as the site's gate publisher posted it; pending when it posted none."""
        site_config = cast(projects.Site, cast(object, importlib.import_module('site_config')))
        import gate_status
        return gate_status.read(self.slug, sha, site_config.gate_publisher(), timeout=120) or 'pending'

    def merge(self, number: int, sha: str, method: str, message: str) -> None:
        title, _, body = message.partition('\n')
        self.gh('-X', 'PUT', 'repos/%s/pulls/%d/merge' % (self.slug, number), '-f', 'sha=' + sha,
                '-f', 'merge_method=' + method, '-f', 'commit_title=%s (#%d)' % (title, number),
                '-f', 'commit_message=' + body.strip())

    def close_pr(self, number: int, comment: str) -> None:
        self.gh('-X', 'POST', 'repos/%s/issues/%d/comments' % (self.slug, number), '-f', 'body=' + comment)
        self.gh('-X', 'PATCH', 'repos/%s/pulls/%d' % (self.slug, number), '-f', 'state=closed')

    def post_status(self, sha: str, state: merge_core.CommitState, description: str) -> bool:
        self.gh(*merge_core.status_call(self.slug, sha, STATUS, state, description))
        return True


@final
class DryForge:
    """--dry-run: records what the live forge would do; pushes, opens, merges, closes and posts nothing. It sees
    no PR, so it never merges or closes one."""
    mode = 'dry'

    def __init__(self) -> None:
        self.actions: list[dict[str, str]] = []

    def push(self, commit: str, branch: str) -> None:
        self.actions.append({'push': branch, 'commit': commit})

    def open_pr(self, branch: str, base: str, title: str, body: str) -> str:
        self.actions.append({'pr': title, 'head': branch, 'base': base, 'body': body})
        return 'dry'

    def post_status(self, sha: str, state: merge_core.CommitState, description: str) -> bool:
        self.actions.append({'status': STATUS, 'sha': sha, 'state': state, 'description': description})
        return False


def gate_home() -> str:
    """The HOME whose gh login and Git credentials the batch uses: the site setting paths.gate_home, as the PR gate
    (gh-tools/pr_gate.py). The unit file sets no HOME and does no fetch of its own."""
    return cast(projects.Site, cast(object, importlib.import_module('site_config'))).gate_home()


# A busy lock or an infra verdict keeps the claimed request; the batch runs it again after this pause.
WAKE_RETRY_S, COMPLETED_RED_EXIT, CONTINUE_SEARCH = 300, 3, 76


def completed_red(result: Mapping[str, object]) -> bool:
    """An inherited failure posts its own status but owes no new owner alert."""
    status = result.get('status')
    if not isinstance(status, Mapping) or status.get('posted') is not True:
        return False
    if result.get('verdict') == 'inherited':
        return True
    handback = result.get('handback')
    if not isinstance(handback, Mapping) or handback.get('status') != 'delivered':
        return False
    if 'recovery' not in result:
        return True
    if not isinstance(result['recovery'], Mapping) or 'red' not in result:
        return False
    expected = handback_event(result)
    return expected is not None and handback.get('key') == expected['key']


def serve_wake(request: Path, run: Callable[[], int], sleep: Callable[[float], None] = time.sleep) -> int:
    """Run ticks until no request is left. A tick claims the newest request (request.taken), and only a settled tick
    (exit 0, 1 or COMPLETED_RED_EXIT) drops the claim. A request written during a tick, also while it waits for its
    merge-batch turn, is the next tick's claim. A process that dies leaves the claim, and the path unit starts it again."""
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
        if code in (0, 1, COMPLETED_RED_EXIT):
            claimed.unlink(missing_ok=True)
        elif code != CONTINUE_SEARCH and not request.exists():
            sleep(WAKE_RETRY_S)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--project', required=True)
    parser.add_argument('--ref', help='the landing ref; origin/<branch> of the project row by default')
    parser.add_argument('--initial-green', required=True,
                        help='a first-parent commit whose full suites passed, the base of the first window')
    parser.add_argument('--dry-run', action='store_true',
                        help='run the live steps; make the revert commit locally; push, open and post nothing')
    parser.add_argument('--wake', type=Path, help='the request file of the PR gate (gh-tools/batch_wake.py)')
    parser.add_argument('--completed-red-exit', action='store_true', help='exit 3 instead of 1 on a settled red batch')
    parser.add_argument('--proof-store', help='reuse and write signed main proofs of test files in this folder')
    parser.add_argument('--proof-key', help='the private key file of --proof-store, of a user that runs no test')
    namespace = parser.parse_args(argv)
    flags = cast(Mapping[str, object], vars(namespace))
    if bool(flags['proof_store']) != bool(flags['proof_key']):
        parser.error('--proof-store and --proof-key go together')
    if wake := cast(Optional[Path], flags['wake']):
        return serve_wake(wake, lambda: run_tick(namespace))
    return run_tick(namespace)


def run_tick(namespace: argparse.Namespace) -> int:
    args = cast(TickArgs, cast(object, vars(namespace)))
    try:
        os.environ['HOME'] = gate_home()
        project = projects.load(args['project'], fetch=True)
        forge = DryForge() if args['dry_run'] else GitHub(Path(project.checkout), project.github)
        store = cast(Optional[str], getattr(namespace, 'proof_store', None))
        options: _ProofOptions = {'proofs': batch_proofs.Proofs(store, cast(str, getattr(namespace, 'proof_key')))} if store else {}
        result = tick(project, args['ref'] or 'origin/' + project.branch, args['initial_green'], forge, **options)
    except BlockingIOError:
        print(json.dumps({'project': args['project'], 'verdict': 'busy'}))
        return 75
    except (OSError, ValueError, TreeError, subprocess.SubprocessError, bisect.BisectError,
            revert.RevertError) as error:
        print(str(error), file=sys.stderr)
        return 75
    if isinstance(forge, DryForge):
        result['dry'] = forge.actions
    print(json.dumps(result, indent=2, sort_keys=True))
    if result.get('retry'):
        return CONTINUE_SEARCH if result['retry'] == RESUME and getattr(namespace, 'wake', None) else 75
    red = COMPLETED_RED_EXIT if getattr(namespace, 'completed_red_exit', False) and completed_red(result) else 1
    return {'green': 0, 'flaky': 0, 'covered': 0, 'infra': 75, 'red': red, 'inherited': red}.get(result['verdict'], 1)


if __name__ == '__main__':
    sys.exit(main())
