"""Describe gate and batch work without running it."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Literal, TypedDict, Union, cast

from . import globs
from .rules import get as rule

Changed = TypedDict('Changed', {'changed': list[str]})
When = Union[Literal['always'], Changed]
CountFile = TypedDict('CountFile', {'kind': Literal['count-file'], 'file': str})
Rerun = TypedDict('Rerun', {'kind': Literal['rerun-on-base']})
Baseline = Union[CountFile, Rerun]
Selector = TypedDict('Selector', {'kind': Literal['related-name', 'import-graph', 'inputs']})
StepId = TypedDict('StepId', {'id': str})


class Check(StepId, total=False):
    use: str
    run: list[str]
    baseline: Baseline
    inheritable: bool
    needs: list[str]
    env: dict[str, str]


class GateCheck(Check):
    seconds: int
    when: When


class BatchParts(TypedDict):
    count: int
    run: list[str]


class BatchSuiteOptions(Check, total=False):
    parts: BatchParts
    trees: dict[str, str]
    when: When
    alwaysBeforeRelease: bool
    prepare: list[str]
    files: list[str]


class BatchSuite(BatchSuiteOptions):
    timeoutSeconds: int


SkipException = TypedDict('SkipException', {'file': str, 'reason': str})


GateTestOptions = TypedDict('GateTestOptions', {'maxFiles': int, 'needs': list[str]}, total=False)


class GateTests(GateTestOptions):
    use: str
    select: Selector
    seconds: int


GateOptions = TypedDict('GateOptions', {'smoke': GateCheck, 'tests': GateTests, 'defer': list[StepId]}, total=False)


class Gate(GateOptions):
    checks: list[GateCheck]
    budgetSeconds: int


class BatchOptions(TypedDict, total=False):
    skipExceptions: list[SkipException]


class Batch(BatchOptions):
    suites: list[BatchSuite]
Repo = TypedDict('Repo', {'docsOnly': list[str], 'branch': str, 'merge': str}, total=False)
Land = TypedDict('Land', {'admission': list[GateCheck]}, total=False)
Lifecycle = TypedDict('Lifecycle', {'suites': list[StepId]})
AdapterOptions = TypedDict('AdapterOptions', {'listCommand': list[str], 'shardFlags': list[str],
                                               'reportFlags': list[str]}, total=False)


class Adapter(AdapterOptions):
    adapter: str
    command: list[str]


GeneratorOptions = TypedDict('GeneratorOptions', {'check': list[str], 'inputs': list[str]}, total=False)


class Generator(StepId, GeneratorOptions):
    outputs: list[str]
    generator: list[str]


ConfigOptions = TypedDict('ConfigOptions', {
    'owner': dict[str, str], 'tests': dict[str, Adapter], 'land': Land,
    'lifecycle': Lifecycle, 'generated': list[Generator],
}, total=False)


class Config(ConfigOptions):
    project: str
    type: Literal['batch', 'direct']
    repo: Repo
    gate: Gate
    batch: Batch
    revert: dict[str, object]
    toolchain: dict[str, object]
    release: dict[str, object]


Step = TypedDict('Step', {'id': str, 'kind': str, 'seconds': int, 'needs': list[str]})

GateSection = tuple[Literal['admission', 'check', 'smoke'], str, Sequence[GateCheck]]


def gate_sections(cfg: Config) -> tuple[GateSection, GateSection, GateSection]:
    gate = cfg['gate']
    return (('admission', '/land/admission', cfg.get('land', {}).get('admission', [])),
            ('check', '/gate/checks', gate['checks']),
            ('smoke', '/gate/smoke', (gate['smoke'],) if 'smoke' in gate else ()))


GatePlan = TypedDict('GatePlan', {
    'stage': Literal['gate'], 'project': str, 'docsOnly': bool, 'admission': list[Step], 'steps': list[Step],
    'deferred': list[str], 'seconds': int, 'budgetSeconds': int, 'admissionSeconds': int,
    'limits': dict[str, int], 'fits': bool,
})


def when_applies(when: When, changed: Sequence[str] | None) -> bool:
    if when == 'always' or changed is None:
        return True
    match = globs.matcher(when['changed'])
    return any(match(path) or match(path + '/') for path in changed)


def docs_only(cfg: Config, changed: Sequence[str] | None) -> bool:
    patterns = cfg['repo'].get('docsOnly') or []
    return bool(changed and patterns and all(map(globs.matcher(patterns), changed)))


def step(check: GateCheck, kind: str) -> Step:
    fields = cast(Mapping[str, object], check)
    baseline = check.get('baseline')
    out = {'id': check['id'], 'kind': kind, 'seconds': check['seconds'], 'needs': sorted(check.get('needs', [])),
           **{key: fields[key] for key in ('use', 'run', 'baseline', 'mode', 'env') if key in fields},
           'inheritable': check.get('inheritable', bool(baseline and baseline['kind'] == 'rerun-on-base'))}
    return cast(Step, cast(object, out))


def gate(cfg: Config, changed: Sequence[str] | None = None) -> GatePlan:
    g = cfg['gate']
    docs = docs_only(cfg, changed)
    admission, steps, smoke = ([step(check, role) for check in checks if when_applies(check['when'], changed)]
                               for role, _, checks in gate_sections(cfg))
    if 'tests' in g and not docs:
        tests = g['tests']
        selected = {'id': 'tests', 'kind': 'tests', 'use': tests['use'], 'select': tests['select']['kind'],
                    'maxFiles': tests.get('maxFiles'), 'seconds': tests['seconds'], 'needs': sorted(tests.get('needs', []))}
        steps.append(cast(Step, cast(object, selected)))
    steps.extend(smoke)
    seconds, admission_seconds = (sum(s['seconds'] for s in group) for group in (steps, admission))
    budget = g['budgetSeconds']
    gate_limit, landing_limit = rule('gate.maxBudgetSeconds'), rule('gate.maxLandingSeconds')
    return GatePlan(stage='gate', project=cfg['project'], docsOnly=docs, admission=admission, steps=steps,
                    deferred=[d['id'] for d in g.get('defer', [])], seconds=seconds, budgetSeconds=budget,
                    admissionSeconds=admission_seconds, limits=dict(gate=gate_limit, landing=landing_limit),
                    fits=seconds <= budget and admission_seconds + budget <= landing_limit)


SUITE_EXTRA = ('when', 'alwaysBeforeRelease', 'prepare', 'files', 'parts')


def queue_branch(suites: Sequence[BatchSuite]) -> str | None:
    branches = {trees['.ciq-src'] for suite in suites if '.ciq-src' in (trees := suite.get('trees', {}))}
    if len(branches) > 1:
        raise ValueError('batch suites must use the same queue branch')
    return next(iter(branches), None)


def batch(cfg: Config) -> dict[str, object]:
    suites = [dict({'id': s['id'], 'use': s.get('use'), 'timeoutSeconds': s['timeoutSeconds'],
                    'needs': sorted(s.get('needs', []))},
                   **{k: s[k] for k in filter(s.__contains__, SUITE_EXTRA)}) for s in cfg['batch']['suites']]
    return {**cfg['batch'], 'stage': 'batch', 'project': cfg['project'], 'inFlight': rule('batch.inFlight'),
            'atNewestTip': rule('batch.atNewestTip'), 'suites': suites}
