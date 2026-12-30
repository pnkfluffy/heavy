"""Choose the first-parent batch window. Keep its base until a green or flaky batch covers it."""
from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Literal, Optional, TypedDict, Union

from . import bisect, revert, verdict
from .rules import get as rule

TEST_VERDICTS = ('green', 'flaky', 'red')
BASE_VERDICTS = ('green', 'flaky')
VerdictKey = TypedDict('VerdictKey', {'tip': str, 'verdict': str})


class Verdict(VerdictKey):
    completedAt: Union[str, float]


ProofEnvironment = TypedDict('ProofEnvironment', {'klass': str, 'profile': dict[str, object]})
ProofCounts = TypedDict('ProofCounts', {'reused': int, 'ran': int, 'canaries': int, 'fallback': str,
                                       'first': list[Optional[str]], 'unrecorded': str, 'why': str}, total=False)
BatchProofs = TypedDict('BatchProofs', {'reused': int, 'ran': int, 'canaries': int, 'env': Optional[ProofEnvironment],
                                       'recorded': int, 'unrecorded': str}, total=False)
Narrowed = TypedDict('Narrowed', {'files': dict[str, list[str]], 'why': dict[str, str]})
SuiteResult = Union[bisect.Result, Literal['infra']]
_AnswerDetails = TypedDict('_AnswerDetails', {'tests': list[str]}, total=False)


class Brief(_AnswerDetails):
    result: SuiteResult
    jobs: list[Optional[str]]


_SuiteDetails = TypedDict('_SuiteDetails', {
    'trees': dict[str, str], 'exit': Optional[int], 'seconds': float, 'attempts': int, 'reason': str, 'reason_code': str,
    'failure_class': str, 'inherited': list[str], 'files': list[str], 'proofs': ProofCounts,
}, total=False)


class SuiteRow(Brief, _SuiteDetails):
    spec: str
    logs: list[str]


Confirm = TypedDict('Confirm', {'confirmed': bool, 'rows': dict[str, Brief], 'base': dict[str, Brief]})
_ConfirmExtra = TypedDict('_ConfirmExtra', {'narrow': Narrowed}, total=False)


class Confirmation(Confirm, _ConfirmExtra):
    pass


class Culprit(bisect.Culprit):
    pr: Optional[int]


_SearchDetails = TypedDict('_SearchDetails', {'pair': dict[str, dict[str, bisect.Result]]}, total=False)


class Search(_SearchDetails):
    statuses: dict[str, str]
    probes: list[bisect.Probe]
    rounds: int


ExactRevert = TypedDict('ExactRevert', {'tree': str, 'confirm': bool, 'pathClass': revert.PathClass})
PlannedRevert = TypedDict('PlannedRevert', {'culprits': list[Culprit], 'plan': ExactRevert})
RevertAttempt = TypedDict('RevertAttempt', {'kind': Literal['update', 'ready', 'merge'], 'head': str, 'tip': str, 'tree': str})
RevertProgress = TypedDict('RevertProgress', {'commit': str, 'checked': list[str], 'outcome': str,
                                             'branch': str, 'title': str, 'merger': str, 'pr': Union[int, str],
                                             'pushed': bool, 'attempt': RevertAttempt}, total=False)
Checkpoint = TypedDict('Checkpoint', {'remaining': int, 'answers': dict[str, dict[str, bisect.Result]]})
Recovery = TypedDict('Recovery', {'checkpoint': Checkpoint, 'confirm': Confirmation, 'bisect': Search, 'culprits': list[Culprit],
                                  'explained': list[str], 'action': str, 'verdict': str, 'reason': str,
                                  'plan': dict[str, object], 'revert': RevertProgress, 'resolvedBy': str}, total=False)
HandbackEvent = TypedDict('HandbackEvent', {'event': str, 'reason': str})
HandbackReceipt = TypedDict('HandbackReceipt', {'status': str, 'at': str, 'attempts': int, 'target': Optional[str],
                                                'error': Optional[str]})
Handback = TypedDict('Handback', {'key': str, 'event': str, 'status': str, 'at': str, 'attempts': int,
                                  'target': Optional[str], 'error': Optional[str], 'text': str})
_Status = TypedDict('_Status', {'state': str, 'description': str, 'posted': bool})
Verified = TypedDict('Verified', {'ref': str, 'sha': Optional[str], 'moved': bool, 'behind': Optional[int],
                                  'dry': str, 'error': str}, total=False)
_ResultDetails = TypedDict('_ResultDetails', {
    'queue': str, 'retry': str, 'verified': Verified, 'dry': list[dict[str, str]], 'recovery': Recovery,
    'status': _Status, 'handback': Handback, 'proofs': BatchProofs,
}, total=False)


class BatchResult(VerdictKey, _ResultDetails):
    project: str


class BatchRecord(BatchResult, Verdict, verdict.VerdictFacts):
    id: str
    base: str
    landings: int
    rows: list[SuiteRow]
    mode: str
    startedAt: str

Window = TypedDict('Window', {'base': str, 'landings': int, 'last': Optional[str]})


def window(chain: Sequence[str], verdicts: Iterable[Verdict]) -> Window:
    """Choose a window on a newest-first first-parent chain."""
    if not rule('batch.atNewestTip') or rule('batch.inFlight') != 1:
        raise ValueError('rules.json: one batch in flight at the newest tip')
    on_path = set(chain)
    ordered = sorted(filter(lambda v: v['tip'] in on_path, verdicts), key=lambda v: v['completedAt'], reverse=True)
    last = next((v['tip'] for v in ordered if v['verdict'] in TEST_VERDICTS), None)
    base = next((v['tip'] for v in ordered if v['verdict'] in BASE_VERDICTS), chain[-1])
    return {'base': base, 'landings': chain.index(base), 'last': last}
