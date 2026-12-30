"""Read a branch project file from the gate mirror. The file sets commands and needs. The site controls trust, placement, retries, and status."""
from __future__ import annotations

import re
import subprocess
import sys
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path
from typing import NamedTuple, Protocol, TypedDict, Union, cast

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'pipeline'))
from engine import config, plans  # noqa: E402
from engine.tree import GitTree, TreeError  # noqa: E402
import gate_tests  # noqa: E402

OS_NEEDS = ('linux', 'darwin')
# The gate runs a check as the literal command of these keys. A file that asks for more gets no gate, not a part of one.
CHECK_KEYS = {'id', 'run', 'when', 'seconds', 'needs', 'env'}
TESTS_KEYS = {'use', 'select', 'seconds', 'fileSeconds', 'needs'}
SELECT_KEYS = {'kind', 'roots'}
ADAPTER_KEYS = {'adapter', 'command'}
FILES = '{files}'
TESTS_ID = re.compile(r'tests(-\d+)?\Z')       # the tests step and its jobs in a status and in the verdict store


Problem = TypedDict('Problem', {'code': str, 'at': str, 'message': str})


_Options = TypedDict('_Options', {'needs': list[str], 'env': dict[str, str], 'fileSeconds': float}, total=False)


class _Check(_Options):
    id: str
    run: list[str]


_Select = TypedDict('_Select', {'kind': str, 'roots': list[str]})


class _TestStep(_Options):
    use: str
    select: _Select


_Adapter = TypedDict('_Adapter', {'adapter': str, 'command': list[str]})
_GateOptions = TypedDict('_GateOptions', {'tests': _TestStep}, total=False)


class _Gate(_GateOptions):
    checks: list[_Check]


_RepoOptions = TypedDict('_RepoOptions', {'autoMerge': bool}, total=False)


class _Repo(_RepoOptions):
    branch: str


Config = TypedDict('Config', {'gate': _Gate, 'repo': _Repo, 'batch': dict[str, object]})


class _Tree(Protocol):
    def read(self, rel: str) -> str | None: ...
    def exists(self, rel: str) -> bool: ...
    def files(self) -> list[str]: ...


_Plan = TypedDict('_Plan', {'steps': list[dict[str, str]]})
_gate = cast('Callable[[Config, Sequence[str] | None], _Plan]', plans.gate)
_validate = cast(Callable[..., tuple[Config, list[Problem]]], config.validate)
_problem = cast(Callable[[str, str, str], Problem], config.problem)
_check_version = cast(Callable[[Mapping[str, object]], list[Problem]], config.check_version)
VERSION_1 = _check_version({'version': 1})[0]['message']


class Suite(NamedTuple):
    id: str
    argv: tuple[str, ...]
    os: str | None
    env: dict[str, str]
    files: tuple[str, ...] = ()


class Tests(gate_tests.TestSpec):
    __slots__: tuple[()] = ()

    def suite(self, number: int, files: Iterable[str]) -> Suite:
        at = self.argv.index(FILES)
        return Suite('tests-%d' % number, (*self.argv[:at], *files, *self.argv[at + 1:]), self.os, {}, tuple(files))


class Side(NamedTuple):
    name: str       # other served branches of the repository see this branch's tip in `.<name>-src`
    cfg: Config
    suites: dict[str, Suite]
    tests: Tests | None = None


SideResult = Union[tuple[Side, None], tuple[None, Problem]]
_Refusal = Union[tuple[str, str], None]


def os_need(needs: Iterable[str]) -> str | None:
    return next((need for need in needs if need in OS_NEEDS), None)


def _extra_key(at: str, obj: Mapping[str, object], allowed: set[str]) -> _Refusal:
    key = min(obj.keys() - allowed, default=None)
    return (f'{at}/{key}', 'the PR gate does not read this key') if key is not None else None


def _adapter(cfg: Config, use: str) -> _Adapter:
    return cast(Mapping[str, dict[str, _Adapter]], cast(object, cfg))['tests'][use]


def unsupported_tests(cfg: Config) -> _Refusal:
    tests = cast(Mapping[str, _TestStep], cast(object, cfg['gate']))['tests']
    if extra := _extra_key('/gate/tests', tests, TESTS_KEYS):
        return extra
    select = tests['select']
    if select['kind'] not in gate_tests.SELECTORS:
        return '/gate/tests/select', 'the PR gate knows the "import-graph" and "inputs" selectors'
    if extra := _extra_key('/gate/tests/select', select, SELECT_KEYS):
        return extra
    at, adapter = '/tests/' + tests['use'], _adapter(cfg, tests['use'])
    if adapter['adapter'] != 'command':
        return at + '/adapter', 'the PR gate runs a "command" adapter'
    if extra := _extra_key(at, adapter, ADAPTER_KEYS):
        return extra
    command = adapter['command']
    if command.count(FILES) != 1 or [match[1] for arg in command for match in config.PLACEHOLDER.finditer(arg)] != ['files']:
        return at + '/command', 'the PR gate fills one "{files}" argument and no other placeholder'
    return None


def unsupported(cfg: Config) -> _Refusal:
    sections = cast(Mapping[str, Mapping[str, object]], cfg)
    for section, key in (('gate', 'smoke'), ('land', 'admission')):
        if sections.get(section, {}).get(key):
            return f'/{section}/{key}', 'the PR gate runs gate.checks and gate.tests only'
    tests = 'tests' in cfg['gate']
    if tests and (refused := unsupported_tests(cfg)):
        return refused
    for index, check in enumerate(cfg['gate']['checks']):
        at = f'/gate/checks/{index}'
        if tests and TESTS_ID.match(check['id']):
            return at + '/id', 'with gate.tests, "tests" and "tests-N" name the tests step'
        if extra := _extra_key(at, check, CHECK_KEYS):
            return extra
        if any(config.PLACEHOLDER.search(arg) for arg in check['run']):
            return at + '/run', 'the PR gate fills no placeholder'
    return None


def load(mirror: str | Path, commit: str, project: str, branch: str) -> SideResult:
    return side_of(GitTree(mirror, commit), project, branch)


def side_of(tree: _Tree, project: str, branch: str) -> SideResult:
    """Read a valid side or return the first config problem."""
    try:
        cfg, problems = _validate(tree, project, branch=branch)
    except (OSError, TreeError, subprocess.SubprocessError) as error:
        return None, _problem('E-TREE', '/', str(error))
    if problems:
        return None, problems[0]
    declared = cfg['repo']['branch']
    if declared != branch:
        return None, _problem('E-BRANCH', '/repo/branch', f'is "{declared}", not "{branch}"')
    if refused := unsupported(cfg):
        return None, _problem('E-GATE', *refused)
    suites = {check['id']: Suite(check['id'], tuple(check['run']), os_need(check.get('needs', [])),
                                 dict(check.get('env', {})))
              for check in cfg['gate']['checks']}
    tests = None
    if step := cfg['gate'].get('tests'):
        tests = Tests(tuple(_adapter(cfg, step['use'])['command']), tuple(step['select']['roots']),
                      float(step.get('fileSeconds', gate_tests.FILE_SECONDS)), os_need(step.get('needs', [])),
                      step['select']['kind'])
    return Side(cfg['gate']['checks'][0]['id'], cfg, suites, tests), None


def selected(side: Side, paths: Sequence[str] | None) -> tuple[frozenset[str] | None, bool]:
    """Select checks and the tests step. None means run every check."""
    ids = {step['id'] for step in _gate(side.cfg, paths)['steps']}
    checks = frozenset(ids & side.suites.keys())
    return (checks if checks and checks != side.suites.keys() else None), side.tests is not None and 'tests' in ids
