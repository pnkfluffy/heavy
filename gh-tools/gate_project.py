"""The gate of one branch, read from the project file (.ci/factory.json, version 2) at a commit of the gate's mirror.

Each gate check is one suite; the first check names the branch's side. A project file gives commands, their `when`
paths, an operating system need and plain environment values. Its gate.tests gives the folders of the test files
and the one command that runs a list of them; gate_tests.py selects the files of a PR. Its gate.failRetries says
whether a failed check runs once more. Trust, lane, hosts, the retries after a timeout or an infrastructure error,
the number of test jobs and the status context are not in it: pipeline/engine/config.py refuses a file that names
one, and gh-tools/pr_gate.py sets them.
"""
import re
import subprocess
import sys
from pathlib import Path
from typing import NamedTuple, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'pipeline'))
from engine import config, plans  # noqa: E402
from engine.tree import GitTree, TreeError  # noqa: E402
import gate_tests  # noqa: E402

VERSION_1 = config.check_version({'version': 1})[0]['message']
OS_NEEDS = ('linux', 'darwin')
# The gate runs a check as the literal command of these keys. A file that asks for more gets no gate, not a part of one.
CHECK_KEYS = {'id', 'run', 'when', 'seconds', 'needs', 'env'}
TESTS_KEYS = {'use', 'select', 'seconds', 'fileSeconds', 'needs'}
SELECT_KEYS = {'kind', 'roots'}
ADAPTER_KEYS = {'adapter', 'command'}
FILES = '{files}'
TESTS_ID = re.compile(r'tests(-\d+)?\Z')       # the tests step and its jobs in a status and in the verdict store


class Suite(NamedTuple):
    id: str
    argv: tuple
    os: Optional[str]
    env: dict
    files: tuple = ()   # of a job of the tests step: the test files in its command
    fail_retries: Optional[int] = None      # gate.failRetries; None leaves it to pr_gate.FAIL_RETRIES


class Tests(NamedTuple):
    argv: tuple         # the command; its '{files}' argument becomes the test files of one job
    roots: tuple        # the folders of the test files
    file_seconds: float  # the price of a test file that the gate has not timed
    os: Optional[str]
    fail_retries: Optional[int] = None

    def suite(self, number, files):
        at = self.argv.index(FILES)
        return Suite('tests-%d' % number, (*self.argv[:at], *files, *self.argv[at + 1:]), self.os, {}, tuple(files),
                     self.fail_retries)


class Side(NamedTuple):
    name: str       # other served branches of the repository see this branch's tip in `.<name>-src`
    cfg: dict
    suites: dict    # check id -> Suite
    tests: Optional[Tests] = None


def os_need(needs):
    return next((need for need in needs if need in OS_NEEDS), None)


def unsupported_tests(cfg):
    """(JSON pointer, reason) of the first part of gate.tests and its adapter that the PR gate cannot run, or None."""
    tests = cfg['gate']['tests']
    if extra := sorted(tests.keys() - TESTS_KEYS):
        return '/gate/tests/' + extra[0], 'the PR gate does not read this key'
    select = tests['select']
    if select['kind'] != 'import-graph':
        return '/gate/tests/select', 'the PR gate knows one "import-graph" selector'
    if extra := sorted(select.keys() - SELECT_KEYS):
        return '/gate/tests/select/' + extra[0], 'the PR gate does not read this key'
    at, adapter = '/tests/' + tests['use'], cfg['tests'][tests['use']]
    if adapter['adapter'] != 'command':
        return at + '/adapter', 'the PR gate runs a "command" adapter'
    if extra := sorted(adapter.keys() - ADAPTER_KEYS):
        return f'{at}/{extra[0]}', 'the PR gate does not read this key'
    command = adapter['command']
    if command.count(FILES) != 1 or [name for arg in command for name in config.PLACEHOLDER.findall(arg)] != ['files']:
        return at + '/command', 'the PR gate fills one "{files}" argument and no other placeholder'
    return None


def unsupported(cfg):
    """(JSON pointer, reason) of the first part of the gate plan that the PR gate cannot run, or None."""
    for at in ('/gate/smoke', '/land/admission'):
        section, _, key = at[1:].partition('/')
        if cfg.get(section, {}).get(key):
            return at, 'the PR gate runs gate.checks and gate.tests only'
    tests = 'tests' in cfg['gate']
    if tests and (refused := unsupported_tests(cfg)):
        return refused
    for index, check in enumerate(cfg['gate']['checks']):
        at = '/gate/checks/%d' % index
        if tests and TESTS_ID.match(check['id']):
            return at + '/id', 'with gate.tests, "tests" and "tests-N" name the tests step'
        if extra := sorted(check.keys() - CHECK_KEYS):
            return f'{at}/{extra[0]}', 'the PR gate does not read this key'
        if any(config.PLACEHOLDER.search(arg) for arg in check['run']):
            return at + '/run', 'the PR gate fills no placeholder'
    return None


def load(mirror, commit, project, branch):
    """(Side, None) when the file at `commit` is the valid file of `project` for `branch`, else (None, problem)."""
    return side_of(GitTree(mirror, commit), project, branch)


def side_of(tree, project, branch):
    """load() for an engine tree: a commit of the mirror, or a folder (a repository's test of its own file)."""
    try:
        cfg, problems = config.validate(tree, project, branch=branch)
    except (OSError, TreeError, subprocess.SubprocessError) as error:
        return None, config.problem('E-TREE', '/', str(error))
    if problems:
        return None, problems[0]
    if cfg['repo']['branch'] != branch:
        return None, config.problem('E-BRANCH', '/repo/branch', f'is "{cfg["repo"]["branch"]}", not "{branch}"')
    if refused := unsupported(cfg):
        return None, config.problem('E-GATE', *refused)
    retries = cfg['gate'].get('failRetries')
    suites = {check['id']: Suite(check['id'], tuple(check['run']), os_need(check.get('needs', [])),
                                 dict(check.get('env', {})), fail_retries=retries)
              for check in cfg['gate']['checks']}
    tests = None
    if step := cfg['gate'].get('tests'):
        tests = Tests(tuple(cfg['tests'][step['use']]['command']), tuple(step['select']['roots']),
                      float(step.get('fileSeconds', gate_tests.FILE_SECONDS)), os_need(step.get('needs', [])),
                      retries)
    return Side(cfg['gate']['checks'][0]['id'], cfg, suites, tests), None


def selected(side, paths):
    """(The check ids of the gate plan for the changed paths, whether its tests step runs). No ids (None) means every
    check: without paths or without a match."""
    ids = {step['id'] for step in plans.gate(side.cfg, paths)['steps']}
    checks = frozenset(ids & side.suites.keys())
    return (checks if checks and checks != side.suites.keys() else None), side.tests is not None and 'tests' in ids
