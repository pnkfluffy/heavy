"""The merge batch by test file: the red files of a red suite, and the signed proofs of main (merge_batch.py).

A file-scoped suite (FILE_SCOPED) runs each test file listed by a project runner in its own process, so the runner of
the registry gives the same verdict for a list of files as the suite gives for them. Two uses:

Red files. narrow() reads the logs of a red suite and names the test files of its failing tests; the confirm run,
the bisect probes and the culprit pair then run only those files (scoped()). Everything that is not certain is the
full suite: a failing test in no runnable file or in two, a file that printed no unittest summary (crashed or
killed), a runner line (a timeout, untracked files), a commit that lacks a red file or lists its test files another
way. The batch itself and the check of the revert commit always run the full suite.

Proofs. Proofs is the opt-in store of router/input_proofs.py: a batch runs only the files whose signed proof of a
green main batch no longer matches the tip, with the canaries of the others (at least one), under the input
tracer; a green live batch of a main commit writes the proofs of the files it ran. The controller runs no code of
the commit and gives the store key and its path to no job. Trace folders come back from a Heavy host only below a
folder that Heavy copies back (a private $TMPDIR, or `trace_root` below Heavy's output folder).
"""
from __future__ import annotations

import ast
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import fnmatch
import json
from pathlib import Path
import posixpath
import re
import shutil
import subprocess
import tempfile
from typing import Protocol, cast, final

from engine import config, object_map
from engine.batch import BatchProofs, BatchRecord, Narrowed, ProofCounts, ProofEnvironment, SuiteRow
from engine.plans import BatchSuite
from merge_core import git

import input_proofs

FAILED_TEST = re.compile(r'^(?:FAIL|ERROR): (\w+) \(([\w.]+)\)', re.M)
FAILED_NODE_TEST = re.compile(r'^\s*not ok \d+ - (.+?)\s*$', re.M)
FILE_SCOPED: dict[tuple[str, ...], tuple[str, ...]] = {
    ('/bin/sh', 'tests/run.sh'): ('/usr/bin/python3', '-B', 'tests/run_files.py')}
# This test command belongs to the project under review.
RUN_FILES = 'tests/run_files.py'
TRACE_OUT = 'HEAVY_INPUT_TRACE_OUT'
HOST = 'heavy'
IMPORT_ERROR = 'unittest.loader._FailedTest.'
RAN = re.compile(r'^Ran \d+ tests? in ', re.M)
FAILED = re.compile(r'^FAILED \(', re.M)
OK = re.compile(r'^OK(?: \(.*\))?\s*$', re.M)
RUNNER_LINE = re.compile(r'^tests/run(?:\.sh|_files\.py)\b.*: .*$', re.M)
GATE_LINE = re.compile(r'^gate-tests: (\d+) exit (-?\d+) in ', re.M)
NODE_SKIP = re.compile(r'#\s*(SKIP|TODO)', re.I)
TAP_BOUNDARY = re.compile(r"^\s*(?:location: '(.+?)(?::\d+)*'\s*$|(?:not )?ok \d+\b|# Subtest: |\d+\.\.\d+\s*$)")
LOOKUP_ERRORS = (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError)
WRAPPER = ('/bin/sh', '-c', '''out=$HEAVY_INPUT_TRACE_OUT
mkdir -p "$out" || exit 75
untracked() { git -c core.quotePath=true ls-files --others --exclude-standard; }
if [ -e .git ]; then untracked > "$out/untracked.txt" || exit 75; fi
status=0
/usr/bin/python3 -B tests/run_files.py "$@" || status=$?
if [ -e "$out/untracked.txt" ]; then
    left=$(untracked | awk 'FILENAME != "-" { before[$0] = 1; next } $0 != "" && !($0 in before)' \\
        "$out/untracked.txt" -) || exit 75
    if [ -n "$left" ]; then
        printf 'tests/run.sh: tests left untracked files:\\n%s\\n' "$left" >&2
        [ "$status" != 0 ] || status=1
    fi
fi
exit "$status"
''', 'batch-proofs')


class SuiteRunner(Protocol):
    def __call__(self, suite: BatchSuite, label: str | None = None, /) -> SuiteRow: ...


class IgnoreAlerts:
    def alert(self, _row: dict[str, object], /) -> None:
        return None


def python_ids(text: str) -> set[str]:
    failures = ((match[1], match[2]) for match in FAILED_TEST.finditer(text))
    return {where.removesuffix('.' + name) + '.' + name for name, where in failures}


def part_coverage(logs: Sequence[Path]) -> tuple[int | None, str] | None:
    """Return the zero-based log index for a bad receipt or None for a disagreement across parts."""
    plans: set[tuple[str, int]] = set()
    recorded = 0
    for index, path in enumerate(logs, 1):
        try:
            with path.open(errors='replace') as stream:
                line, = (s for s in stream if s.startswith('BATCH-PART '))
            row = object_map(json.loads(line.removeprefix('BATCH-PART '), object_pairs_hook=config.unique_keys))
        except (OSError, ValueError):
            return index - 1, f'part {index} needs one readable BATCH-PART receipt'
        plan, count, ran = row.get('plan'), row.get('count'), row.get('ran')
        if (type(row.get('index')) is not int or row['index'] != index or type(row.get('total')) is not int
                or row['total'] != len(logs) or not isinstance(plan, str) or not re.fullmatch('[0-9a-f]{64}', plan)
                or type(count) is not int or type(ran) is not int or not 0 < ran <= count):
            return index - 1, f'invalid coverage receipt for part {index}'
        plans.add((plan, count))
        recorded += ran
    if len(plans) != 1 or recorded != next(iter(plans))[1]:
        return None, 'batch parts disagree on the test plan or did not cover it'
    return None


def failed_ids(text: str) -> set[str]:
    """Test ids that fail in the text of one log. unittest: Python 3.11 prints the full id, 3.9 the class.
    node --test (TAP): `node:` and the test name."""
    node = {'node:' + match[1] for match in FAILED_NODE_TEST.finditer(text) if not NODE_SKIP.search(match[1])}
    return python_ids(text) | node


def runnable(repo: str | Path, commit: str) -> dict[str, str | None] | None:
    """{test file: its module name, None for a Node file} of every file the full suite runs at `commit`, or None.
    The groups are the literals GROUPS and NODE_FOLDERS of the optional project runner, read and never run,
    with the rules of its command(). None when they do not parse, or when a group folder holds a package:
    tests/run.sh then runs the folder as one discovery."""
    try:
        source = ast.parse(git(repo, 'show', '%s:%s' % (commit, RUN_FILES)))
        found = {node.targets[0].id: cast(object, ast.literal_eval(node.value)) for node in source.body
                 if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name)
                 and node.targets[0].id in ('GROUPS', 'NODE_FOLDERS')}
        groups = cast(dict[str, tuple[Sequence[str], object]], found['GROUPS'])
        node_folders = cast(Sequence[object], found['NODE_FOLDERS'])
        tops = {glob: extra[extra.index('-t') + 1] if '-t' in extra else None for glob, (extra, _) in groups.items()}
        if not isinstance(node_folders, (tuple, list)) or not all(
                isinstance(name, str) for name in (*tops, *filter(None, tops.values()), *node_folders)):
            return None
        paths = git(repo, 'ls-tree', '-r', '-z', '--name-only', '--full-tree', commit).split('\0')
    except (subprocess.SubprocessError, SyntaxError, ValueError, KeyError, TypeError, AttributeError, IndexError):
        return None

    def group_of(folder: str) -> str | None:
        return next((glob for glob in tops if fnmatch.fnmatchcase(folder, glob) and folder.count('/') == glob.count('/')),
                    None)
    out: dict[str, str | None] = {}
    for path in filter(None, paths):
        folder, name = posixpath.split(path)
        group = group_of(folder)
        if name == '__init__.py' and group_of(posixpath.dirname(folder)) is not None:
            return None
        if name.endswith('.test.mjs') and folder in node_folders:
            out[path] = None
        elif group is not None and name.startswith('test_') and name.endswith('.py') and name[:-3].isidentifier():
            top = folder if (template := tops[group]) is None else template.replace('{folder}', folder)
            if folder != top and not folder.startswith(top + '/'):
                return None
            out[path] = posixpath.relpath(path[:-3], top).replace('/', '.')
    return out


def python_files(ids: set[str], files: Mapping[str, str | None]) -> set[str]:
    """(the files of unittest ids, None) or (None, why): the module of an id is its longest dotted prefix that is
    the module of a runnable file; an import failure names its module after IMPORT_ERROR."""
    modules: dict[str, list[str]] = {}
    out: set[str] = set()
    for file, module in files.items():
        if module:
            modules.setdefault(module, []).append(file)
    for test in sorted(ids):
        parts = test.removeprefix(IMPORT_ERROR).split('.')
        names = ('.'.join(parts[:count]) for count in range(len(parts), 0, -1))
        found = next((modules[name] for name in names if name in modules), ())
        if len(found) != 1:
            raise Unusable('%s is in %d runnable test files' % (test, len(found)))
        out.add(found[0])
    return out


def node_files(text: str, files: Mapping[str, str | None]) -> set[str]:
    """(the files of failing Node tests, None) or (None, why): the `location:` of the block of each `not ok`."""
    lines = text.splitlines()
    out: set[str] = set()
    for index, line in enumerate(lines):
        failed = FAILED_NODE_TEST.match(line)
        if not failed or NODE_SKIP.search(failed.group(1)):
            continue
        located = next(filter(None, map(TAP_BOUNDARY.match, lines[index + 1:])), None)
        where = located and located[1]
        found = [file for file, module in files.items() if module is None and where and where.endswith('/' + file)]
        if len(found) != 1:
            raise Unusable('node test %r has no location in one runnable file' % failed.group(1)[:80])
        out.add(found[0])
    return out


def red_files(text: str, files: Mapping[str, str | None], expected_python: int,
              ran: Sequence[str] | None = None) -> tuple[list[str], None] | tuple[None, str]:
    """(sorted test files that fail in the text of one log, None) or (None, why the log does not name them).
    files: runnable() of the commit; expected_python: the Python files that ran; ran: the arguments of a
    project runner invocation, None for the full suite."""
    if runner := RUNNER_LINE.search(text):
        return None, 'a runner line: ' + runner.group(0)[:120]
    try:
        python = python_files(python_ids(text), files)
        red = python | node_files(text, files)
    except Unusable as error:
        return None, str(error)
    summaries, failed = len(RAN.findall(text)), len(FAILED.findall(text))
    if summaries != expected_python:
        return None, '%d unittest summaries for %d Python files' % (summaries, expected_python)
    if len(OK.findall(text)) + failed != expected_python:
        return None, 'a Python file ended with neither OK nor FAILED'
    if failed != len(python):
        return None, '%d failed unittest runs for %d red Python files' % (failed, len(python))
    if ran is not None:
        exits = [(int(match[1]), match[2]) for match in GATE_LINE.finditer(text)]
        if sorted(number for number, _ in exits) != list(range(1, len(ran) + 1)) \
                or {ran[number - 1] for number, code in exits if code != '0'} != red:
            return None, 'the files that failed are not the files of the failing tests'
    return (sorted(red), None) if red else (None, 'no failing test names a file')


def row_red_files(repo: str | Path, tip: str, row: SuiteRow) -> tuple[list[str], None] | tuple[None, str]:
    """red_files() of both attempts of a red row."""
    files = runnable(repo, tip)
    ran = row.get('files')
    if files is None or not set(ran or ()) <= files.keys():
        return None, 'cannot list the test files of %s' % tip[:12]
    expected = sum(1 for file in (files if ran is None else ran) if files[file])
    red: set[str] = set()
    for path in map(Path, row['logs']):
        try:
            text = path.read_text(errors='replace')
        except OSError:
            return None, 'no log %s' % path.name
        found, why = red_files(text, files, expected, ran)
        if found is None:
            return None, cast(str, why)
        red.update(found)
    return (sorted(red), None) if red else (None, 'the row has no log')


def file_command(suite: BatchSuite) -> tuple[str, ...]:
    return tuple(cast(Sequence[str], cast(Mapping[str, object], suite)['run']))


def narrow(repo: str | Path, suites: Mapping[str, BatchSuite], record: BatchRecord) -> Narrowed:
    """{'files': {spec: red test files}, 'why': {spec: why the full suite runs}} of the red file-scoped suites of a
    batch record; a suite that is not file-scoped is in neither."""
    rows = {row['spec']: row for row in record['rows']}
    narrowed = {spec: row_red_files(repo, record['tip'], rows[spec]) for spec in record['red']
                if file_command(suites[spec]) in FILE_SCOPED}
    return {'files': {spec: files for spec, (files, _) in narrowed.items() if files is not None},
            'why': {spec: why for spec, (_, why) in narrowed.items() if why is not None}}


def widened(narrowed: Narrowed, why: str) -> Narrowed:
    """`narrowed` with every suite back on its full run."""
    return {'files': {}, 'why': {**narrowed['why'], **dict.fromkeys(narrowed['files'], why)}}


def scoped(repo: str | Path, suite: BatchSuite, commit: str, files: Sequence[str] | None) -> BatchSuite:
    """The suite to run at `commit` for the red `files`: the registry's runner on them when the suite is
    file-scoped and the full suite runs each of them at `commit`, else the suite unchanged."""
    runner = FILE_SCOPED.get(file_command(suite))
    if not runner or not files or not set(files) <= (runnable(repo, commit) or {}).keys():
        return suite
    return {**suite, 'run': [*runner, *files]}


class Unusable(Exception):
    """A traced run whose results cannot be read as the results of its files."""


@final
class Proofs:
    """The proof store of a merge batch. The controller uses its installed router library and holds the store key.
    trace_root is the folder for the trace folders of its runs. The default is the process temporary folder."""
    def __init__(self, store_dir: str | Path, key_path: str | Path, trace_root: str | Path | None = None) -> None:
        self.lib = input_proofs
        self.store = input_proofs.Store(store_dir, input_proofs.load_key(key_path))
        self.trace_root = trace_root


@dataclass
class Trace:
    tree: input_proofs.Tree
    expected: ProofEnvironment | None
    observed: tuple[list[dict[str, object]], ProofEnvironment] | None = None


@final
class Lookup:
    """One batch at `tip`: row() is the verdict row of a suite, settle() writes the proofs after the verdict.
    run(suite, label=None) is merge_batch.suite_row at the tip; a label names the logs of a second run of a suite.
    The first file-scoped suite uses the store."""

    def __init__(self, proofs: Proofs, branch: str, repo: Path, previous: Sequence[BatchRecord], tip: str,
                 suites: Sequence[BatchSuite], mode: str, run: SuiteRunner) -> None:
        """previous: the batch records of the project, as the tick read them."""
        self.store, self.trace_root = proofs.store, proofs.trace_root
        self.branch, self.repo, self.previous, self.tip, self.mode, self.run = branch, repo, previous, tip, mode, run
        self.spec = next((suite['id'] for suite in suites if file_command(suite) in FILE_SCOPED), None)
        self.alerts: input_proofs.Alerts = self.store if mode == 'live' else IgnoreAlerts()
        self.folders: list[str] = []
        self.done: tuple[Trace, SuiteRow, ProofCounts] | None = None
        self.chain: list[str] = []

    def main(self) -> tuple[list[str], ProofEnvironment | None]:
        """(the green live batch tips on the first-parent chain of origin/<branch>, newest first, and the
        environment {klass, profile} of the newest that has one, or None)."""
        try:
            self.chain = git(self.repo, 'rev-list', '--first-parent', 'refs/remotes/origin/' + self.branch).split()
        except subprocess.SubprocessError:
            return [], None
        green = {record['tip']: record for record in self.previous
                 if record['verdict'] == 'green' and record.get('mode') == 'live'}
        tips = [sha for sha in self.chain if sha in green]
        envs = (row['proofs'].get('env') for row in map(green.__getitem__, tips) if 'proofs' in row)
        return tips, next((env for env in envs if set(object_map(env)) == {'klass', 'profile'}), None)

    def traced(self, suite: BatchSuite, files: list[str], trace: Trace, label: str | None = None,
               *, expected: ProofEnvironment | None = None) -> tuple[SuiteRow, str, str | None]:
        """(row, trace folder) of one run of `files` under the input tracer."""
        out = tempfile.mkdtemp(prefix='batch-trace-', dir=self.trace_root)
        self.folders.append(out)
        row = self.run({**suite, 'run': [*WRAPPER, *files], 'env': {**suite.get('env', {}), TRACE_OUT: out}}, label).copy()
        row['files'] = files
        if row['result'] not in ('passed', 'flaky'):
            return row, out, None
        try:
            results, env = self.observed(out, suite, files)
        except Unusable as error:
            return row, out, str(error)
        if expected is not None and env != expected:
            return row, out, 'the environment of the run is not the one of the reused proofs'
        trace.observed = results, env
        return row, out, None

    def result(self, out: str, number: int, file: str) -> dict[str, object]:
        try:
            result = cast(dict[str, object], json.loads(Path(out, f'{number}.json').read_text()))
            if result['file'] != file or cast(dict[str, object], result['closure'])['file'] != file:
                raise Unusable('result %d of the traced run is not of %s' % (number, file))
            return result
        except LOOKUP_ERRORS as error:
            raise Unusable('no result of %s from the traced run: %s' % (file, type(error).__name__))

    def observed(self, out: str, suite: BatchSuite, files: Sequence[str]) -> tuple[list[dict[str, object]], ProofEnvironment]:
        """(results, environment {klass, profile}) of a traced run in which every file passed."""
        results = [self.result(out, number, file) for number, file in enumerate(files, 1)]
        failed = next((file for file, row in zip(files, results) if row.get('outcome') != 'pass'), None)
        if failed is not None:
            raise Unusable('%s did not pass in the traced run' % failed)
        try:
            toolchain, profile = (cast(dict[str, object], json.loads(Path(out, name).read_text()))
                                  for name in ('toolchain.json', 'profile.json'))
            klass = input_proofs.env_class(sorted(suite.get('needs', [])), toolchain, FILE_SCOPED[file_command(suite)])
            return results, {'klass': klass, 'profile': {**profile}}
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
            raise Unusable('no environment class of the traced run: %s: %s' % (type(error).__name__, error))

    def canaries(self, out: str, files: Sequence[str], picked: Sequence[str], reused: Mapping[str, str]) -> str | None:
        """Why a canary of `picked` does not match the proof it reused (the file is disabled), else None."""
        bad = None
        for file in picked:
            try:
                proof = next((one for one in self.store.proofs(file) if input_proofs.digest(one) == reused[file]), None)
                if proof is None or input_proofs.canary_result(self.alerts, file, proof, self.result(
                        out, files.index(file) + 1, file), merge=self.tip, host=HOST):
                    bad = bad or 'canary %s does not match its proof' % file
            except (Unusable,) + LOOKUP_ERRORS as error:
                bad = bad or 'canary %s: %s' % (file, error)
        return bad

    def select(self, files: list[str], tree: input_proofs.Tree, env: ProofEnvironment | None,
               tips: list[str]) -> tuple[list[str], dict[str, str], Sequence[str]]:
        """(files to run, {file: digest of its reused proof}, canaries): everything runs without a trusted
        environment or when the store cannot be read."""
        if env is None:
            return files, {}, ()
        try:
            chosen = input_proofs.select(self.store, files, tree, klass=env['klass'], env_profile=env['profile'],
                                     main_commits=tips, merge=self.tip)
        except LOOKUP_ERRORS:
            return files, {}, ()
        return sorted(set(chosen.run) | set(chosen.canaries)), chosen.reused, chosen.canaries

    def row(self, suite: BatchSuite) -> SuiteRow:
        if suite['id'] != self.spec:
            return self.run(suite)
        try:
            return self.lookup(suite)
        except (Unusable,) + LOOKUP_ERRORS as error:
            self.done = None
            why = str(error) if isinstance(error, Unusable) else '%s: %s' % (type(error).__name__, str(error)[:200])
            return {**self.run(suite), 'proofs': {'why': why}}

    def lookup(self, suite: BatchSuite) -> SuiteRow:
        """The row of the file-scoped suite. A lookup that would run no file runs its first reused file as a
        canary, so every reuse is checked against the environment of a real run."""
        files = sorted(runnable(self.repo, self.tip) or ())
        if not files:
            raise Unusable('cannot list the test files of %s' % self.tip[:12])
        tree = input_proofs.git_tree(git(self.repo, 'rev-parse', '--absolute-git-dir'), self.tip)
        tips, expected = self.main()
        to_run, reused, picked = self.select(files, tree, expected, tips)
        if not to_run:
            picked = to_run = [min(reused, key=lambda file: input_proofs.digest([self.tip, file]))]
        counts: ProofCounts = {'reused': len(files) - len(to_run), 'ran': len(to_run), 'canaries': len(picked)}
        trace = Trace(tree, expected)
        row, out, problem = self.traced(suite, to_run, trace, expected=expected if reused else None)
        if row['result'] in ('passed', 'flaky', 'failed'):
            problem = self.canaries(out, to_run, picked, reused) or problem
        if problem and reused and row['result'] in ('passed', 'flaky'):
            first = row
            counts = {'reused': 0, 'ran': len(files), 'canaries': 0, 'fallback': problem, 'first': row['jobs']}
            trace.observed = None
            row, _, problem = self.traced(suite, files, trace, 'all')
            if first['result'] == 'flaky' and row['result'] == 'passed':
                row['result'], row['logs'] = 'flaky', first['logs'] + row['logs']
        if problem and row['result'] == 'passed':
            counts['unrecorded'] = problem
        row['proofs'] = counts
        self.done = trace, row, counts
        return row

    def settle(self, record: BatchRecord) -> None:
        """Set record['proofs'] and, for a green live batch of a main commit whose row passed at once, write
        the proofs of the files it ran. Removes the trace folders."""
        try:
            if self.done is None:
                return
            trace, row, counts = self.done
            out = cast(BatchProofs, cast(object, {name: value for name, value in counts.items()
                                                 if name in ('reused', 'ran', 'canaries')}))
            out['env'], out['recorded'] = trace.observed[1] if trace.observed else trace.expected, 0
            if (trace.observed and row['result'] == 'passed' and 'unrecorded' not in counts
                    and self.mode == 'live' and record['verdict'] == 'green' and self.tip in self.chain):
                try:
                    results, env = trace.observed
                    proofs = [input_proofs.proof(result, commit=self.tip, ref='main', host=HOST, job=row['jobs'][0],
                                             klass=env['klass'], tree=trace.tree, env_profile=env['profile'])
                              for result in results]
                    out['recorded'] = len([self.store.add_proof(proof) for proof in proofs])
                except LOOKUP_ERRORS as error:
                    out['unrecorded'] = '%s: %s' % (type(error).__name__, str(error)[:200])
            record['proofs'] = out
        finally:
            for folder in self.folders:
                shutil.rmtree(folder, ignore_errors=True)
