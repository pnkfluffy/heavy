"""Classify batch receipts. Confirmed red outranks infrastructure and starts bisect."""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Literal, TypedDict, cast

from . import object_map, projects
from .rules import get as rule


def lease_id(data: object = None) -> str:
    """The id that names the infra classes of this site's outside runner (`<id>-cap`, `<id>-launcher`): the site
    setting outside_runners.lease_id. The kits' infra class lists and the stored history use these names."""
    value = projects.site_config().get('outside_runners.lease_id', data=data)
    if not isinstance(value, str) or not re.fullmatch(r'[a-z][a-z0-9]{0,30}', value):
        raise ValueError('site setting outside_runners.lease_id must be a lower-case id, not %r' % (value,))
    return value


CLASSES = ('red', 'infra', 'inherited', 'flaky', 'green')
RESULTS = ('passed', 'failed', 'flaky', 'skipped', 'missing', 'infra')
NonFailure = Literal['passed', 'flaky', 'skipped', 'missing', 'infra']
VerdictKind = Literal['red', 'infra', 'inherited', 'flaky', 'green']
SILENT_SKIP_REASON = 'green without running: all tests skipped in every part'


VerdictFacts = TypedDict('VerdictFacts', {
    'red': list[str], 'inherited': list[str], 'flaky': list[str], 'quarantined': list[str],
    'infrastructure': list[str], 'infraClasses': list[str], 'failures': dict[str, list[str]],
    'specs': int, 'startsBisect': bool,
})


class Verdict(VerdictFacts):
    verdict: VerdictKind


@dataclass(frozen=True)
class Result:
    spec: str
    kind: NonFailure


@dataclass(frozen=True)
class Failure:
    spec: str
    tests: set[str]
    known: set[object]
    kind: Literal['failed'] = 'failed'


def lease_patterns(lease: str) -> list[tuple[str, re.Pattern[str]]]:
    return [
        (lease + '-cap', re.compile(r'\b' + re.escape(lease) + r' cap reached|start cap reached|no capacity|backlog full|overage_cap', re.I)),
        (lease + '-launcher', re.compile(r'launcher (?:unreachable|fetch failed)|operation was aborted due to timeout|fetch failed', re.I)),
    ]


# Infrastructure classes, with the names published by the external test runner, so readers of the verdict
# check keep working. Order matters: the first match names the class.
PLANNED_MISSING = ('receipt-missing', re.compile(r'^(?:[^:]+: )?no result for planned file ', re.I))
OTHER_PATTERNS = [
    ('machine-silent', re.compile(r'machine_silent|wrote nothing for|machine_stopped_without_report|'
                                  + r'runner_exited_without_report|machine_fault', re.I)),
    ('runner-missing', re.compile(r'no runner|runner (?:was )?(?:not found|missing|offline)|lost communication with the server',
                                  re.I)),
    ('job-cancelled', re.compile(r'\bcancelled\b|cancelled or timed out', re.I)),
    ('test-process-signal', re.compile(r'test-process-signal', re.I)),
    ('copy-in', re.compile(r'copy-in (?:failed|timeout)|rsync .*copy-in|sync failed|'
                           + r'^(?:[^:]+: )?(?:copy in failed|copy_reservation_changed|'
                           + r'copy-in source (?:missing|disappeared (?:before execution|during rsync)))$', re.I)),
    ('copy-back', re.compile(r'copy-back FAILED|rsync exit 12|^(?:[^:]+: )?copy back failed$', re.I)),
    ('ssh-lost', re.compile(r'ssh transport unavailable|kex_exchange_identification|Connection (?:reset|closed) by .* port|'
                            + r'rsync exit 255|Permission denied \(publickey\)|Could not read from remote repository|host-lost|'
                            + r'^(?:[^:]+: )?(?:transport failure|caller signal \w+ after \d+ SSH reconnects'
                            + r'(?:, host unreachable at the signal)?)$', re.I)),
    ('exit-98', re.compile(r'exit(?:ed|=| code)? ?98\b', re.I)),
    ('exit-137-oom', re.compile(r'exit(?:ed|=| code)? ?137\b|OOMKilled|Killed process|out of memory', re.I)),
    ('exit-255', re.compile(r'exit(?:ed|=| code)? ?255\b', re.I)),
    ('enospc', re.compile(r'ENOSPC|no space left on device|^(?:[^:]+: )?disk full$', re.I)),
    ('missing-dependency', re.compile(r'npm ci failed|Cannot find module|ERR_MODULE_NOT_FOUND|command not found', re.I)),
    ('node-mismatch', re.compile(r'must run on Node|node version mismatch|engine "node" is incompatible', re.I)),
    ('slow-vm', re.compile(r'slow-vm|slow shard|more than [\d.]+x (?:its )?typical|same host as the slow attempt', re.I)),
    ('timeout-no-output', re.compile(r'timed out|no output for|idle timeout', re.I)),
    ('receipt-missing', re.compile(r'no result|no test report|incomplete test report|without a heavy proof|missing receipt|'
                                   + r'result directory .* absent|did not report|without a complete result|'
                                   + r'did not produce a complete verdict', re.I)),
    ('client-disconnect', re.compile(r'client disconnected|terminating job', re.I)),
    ('art-sync', re.compile(r'art sync', re.I)),
]


def infra_patterns(lease: str | None = None) -> list[tuple[str, re.Pattern[str]]]:
    """The infra classes in match order, the lease classes named after `lease` (None: this site's lease_id())."""
    return [PLANNED_MISSING, *lease_patterns(lease or lease_id()), *OTHER_PATTERNS]


def infra_class(reason: object, lease: str | None = None) -> str:
    text = str(reason or '')
    return next((name for name, pattern in infra_patterns(lease) if pattern.search(text)), 'unclassified')


class VerdictError(ValueError):
    pass


def parse_row(raw: object) -> Result | Failure:
    row = object_map(raw)
    spec, result = row.get('spec'), row.get('result')
    if not isinstance(spec, str) or result not in RESULTS:
        raise VerdictError(f'a row needs spec and result in {", ".join(RESULTS)}: {repr(raw)[:200]}')
    if result == 'failed':
        tests = {name for name in cast(Iterable[object], row.get('tests') or ()) if isinstance(name, str)}
        return Failure(spec, tests, set(cast(Iterable[object], row.get('inherited') or ())))
    return Result(spec, result)


def decide(rows: Sequence[object], infrastructure: Iterable[str] = (),
           quarantine: Iterable[str] = (), skip_exceptions: Iterable[str] = ()) -> Verdict:
    non_failures: dict[NonFailure, set[str]] = {kind: set() for kind in ('passed', 'flaky', 'skipped', 'missing', 'infra')}
    inherited: set[str] = set()
    failures: dict[str, set[str]] = {}
    for row in map(parse_row, rows):
        if row.kind != 'failed':
            non_failures[row.kind].add(row.spec)
        elif (row.tests <= row.known if row.tests else '*' in row.known):
            inherited.add(row.spec)
        else:
            failures.setdefault(row.spec, row.tests)
    if rule('verdict.infraStartsRevert'):
        raise VerdictError('rules.json: verdict.infraStartsRevert must stay false')
    infrastructure = list(infrastructure)
    unreported = [*infrastructure, *non_failures['missing'], *non_failures['infra']]
    if not unreported:  # a part that did not report may have run the file
        ran = failures.keys() | inherited | non_failures['passed'] | non_failures['flaky']
        failures.update({spec: {SILENT_SKIP_REASON} for spec in non_failures['skipped'] - ran - set(skip_exceptions)})
    specs = len(inherited.union(failures, *non_failures.values()))
    quarantined = set(quarantine) & (inherited | failures.keys())
    red = failures.keys() - quarantined
    inherited -= red | quarantined
    flaky = non_failures['flaky'] - red - inherited - quarantined
    reasons = [
        *infrastructure,
        *('no result for planned file ' + spec for spec in sorted(non_failures['missing'])),
        *(spec + ': infrastructure' for spec in sorted(non_failures['infra'] - red)),
    ]
    precedence = (('red', red), ('infra', reasons), ('inherited', inherited), ('flaky', flaky or quarantined))
    verdict = cast(VerdictKind, next((kind for kind, evidence in precedence if evidence), 'green'))
    return Verdict(verdict=verdict, red=sorted(red), inherited=sorted(inherited), flaky=sorted(flaky),
                   quarantined=sorted(quarantined), infrastructure=reasons,
                   infraClasses=sorted({infra_class(reason) for reason in reasons}),
                   failures={spec: sorted(failures[spec]) for spec in sorted(red)}, specs=specs, startsBisect=verdict == 'red')
