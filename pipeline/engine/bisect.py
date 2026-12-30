"""Find each red spec's first-parent culprit with parallel probes and cached results.
A flaky result below the tip counts as a pass. Revert confirms the red culprit and green parent.
"""
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from math import floor
from typing import Literal, TypedDict, cast

Result = Literal['passed', 'failed', 'flaky', 'absent', 'missing']
Status = Literal['searching', 'culprit', 'pre-existing', 'infrastructure', 'flaky']
FINAL = ('culprit', 'pre-existing', 'infrastructure', 'flaky')
_ORDER: dict[Result | None, int] = {'flaky': 0, 'failed': 1, 'passed': 2, 'absent': 2, 'missing': 3, None: 3}
_UNAVAILABLE = {None: 'ended without a result', 'missing': 'did not report the spec'}
_REPORTED: tuple[Result, ...] = ('flaky', 'failed', 'passed', 'absent')
_SearchDetails = TypedDict('_SearchDetails', {'culprit': str, 'parent': str, 'flakyAt': str, 'failedAt': str,
                                             'reason': str, 'passSource': str, 'failSource': str}, total=False)


class Search(_SearchDetails):
    status: Status
    lo: int
    hi: int
    loKnown: bool


Plan = TypedDict('Plan', {'index': int, 'sha': str, 'specs': list[str]})


class Probe(Plan):
    id: int
    round: int
    results: dict[str, Result] | None


State = TypedDict('State', {'points': list[str], 'start': int, 'rounds': int, 'probes': list[Probe],
                            'specs': dict[str, Search]})
Culprit = TypedDict('Culprit', {'sha': str, 'parent': str, 'specs': list[str]})
Cache = dict[tuple[str, str], Result]


class BisectError(ValueError):
    pass


def initial_state(points: list[str], start: int, specs: Iterable[str]) -> State:
    if not isinstance(cast(object, points), list) or not isinstance(cast(object, start), int) or not 0 <= start < len(points) - 1:
        raise BisectError('bisect needs a base before the tip')
    if not specs or not all(isinstance(cast(object, s), str) and s for s in specs):
        raise BisectError('invalid red specs')
    return {'points': list(points), 'start': start, 'rounds': 0, 'probes': [],
            'specs': {s: {'status': 'searching', 'lo': start, 'hi': len(points) - 1, 'loKnown': False} for s in specs}}


def _phase(state: State, index: int, result: Result | None) -> Literal['flaky', 'failed', 'passed', 'missing']:
    if result == 'absent' or result == 'flaky' and index != len(state['points']) - 1:
        return 'passed'
    return result or 'missing'


def _fail(item: Search, index: int, points: list[str], source: str) -> None:
    lo, hi = item['lo'], item['hi']
    if index == lo and not item['loKnown']:
        if lo > 0:
            item.update(hi=lo, lo=0, loKnown=False)
        else:
            item.update(status='pre-existing', failedAt=points[index])
    elif lo < index < hi:
        item.update(hi=index, failSource=source)
    elif index == hi:
        item.setdefault('failSource', source)


def apply(state: State, spec: str, index: int, raw: Result, origin: str) -> None:
    item = state['specs'][spec]
    if item['status'] != 'searching':
        return
    phase, points = _phase(state, index, raw), state['points']
    if phase == 'flaky':
        item.update(status='flaky', flakyAt=points[index], reason=f'flaky at {points[index][:8]} ({origin})')
        return
    if phase == 'failed':
        _fail(item, index, points, origin)
    elif phase == 'passed' and item['lo'] <= index < item['hi']:
        note = {'flaky': ', passed on its rerun', 'absent': ', spec absent at this commit'}.get(raw, '')
        item.update(lo=index, loKnown=True, passSource=origin + note)
    if item['loKnown'] and item['hi'] - item['lo'] == 1:
        item.update(status='culprit', culprit=points[item['hi']], parent=points[item['lo']])


def _cache_order(state: State, index: int, raw: Result) -> tuple[int, int]:
    phase = _phase(state, index, raw)
    return _ORDER[phase], -index if phase == 'passed' else index


def apply_cache(state: State, known: Cache) -> None:
    """Apply tip flakes, then failures, then passes from the newest down."""
    points = state['points']
    for name, item in state['specs'].items():
        while item['status'] == 'searching':
            lo, hi = item['lo'], item['hi']
            hits: list[tuple[int, Result]] = [(i, result) for i in range(lo, hi + 1)
                                            if (result := known.get((points[i], name))) in _REPORTED]
            for i, result in sorted(hits, key=lambda hit: _cache_order(state, *hit)):
                apply(state, name, i, result, 'cache')
            if item['lo'] >= lo:
                break


def plan_round(state: State, parallel: int) -> list[Plan]:
    eligible: dict[str, range] = {}
    chosen: set[int] = set()
    gaps: set[tuple[int, int]] = set()
    active = ((name, row) for name, row in state['specs'].items() if row['status'] == 'searching')
    for name, row in active:
        lo, hi, known = row['lo'], row['hi'], row['loKnown']
        eligible[name] = range(lo + bool(known), max(lo + 1, hi))
        gaps.add((lo, hi))
        if not known and len(chosen) < parallel:
            chosen.add(lo)
    for lo, hi in sorted(gaps, key=lambda gap: (gap[0] - gap[1], gap[0])):
        count = min(parallel - len(chosen), hi - lo - 1)
        if count <= 0:
            break
        chosen.update(lo + floor(k * (hi - lo) / (count + 1) + 0.5) for k in range(1, count + 1))
    return [Plan(index=index, sha=state['points'][index], specs=specs) for index in sorted(chosen)
            if (specs := sorted(name for name, interval in eligible.items() if index in interval))]


def _result(answer: Mapping[str, object], name: str) -> Result:
    raw = answer.get(name)
    return cast(Result, next((result for result in _REPORTED if raw == result), 'missing'))


def _round(state: State, planned: list[Plan], probe: Callable[[str, list[str]], Mapping[str, object] | None],
           known: Cache) -> None:
    state['rounds'] += 1
    with ThreadPoolExecutor(max_workers=len(planned)) as pool:
        answers = list(pool.map(probe, (item['sha'] for item in planned), (item['specs'] for item in planned)))
    batch = [Probe(id=pid, round=state['rounds'], sha=item['sha'], index=item['index'], specs=item['specs'],
                   results=None if answer is None else {s: _result(answer, s) for s in item['specs']})
             for pid, (item, answer) in enumerate(zip(planned, answers), len(state['probes']) + 1)]
    state['probes'].extend(batch)
    observations: list[tuple[Probe, str, Result | None]] = [
        (row, name, None if results is None else results[name])
        for row in batch for results in (row['results'],) for name in row['specs']]
    known.update(((row['sha'], name), result) for row, name, result in observations
                 if result in ('passed', 'failed', 'flaky'))
    for row, name, result in sorted(observations, key=lambda hit: _ORDER[_phase(state, hit[0]['index'], hit[2])]):
        if result is not None and result != 'missing':
            apply(state, name, row['index'], result, f"probe {row['id']}")
        elif (target := state['specs'][name])['status'] == 'searching':
            target.update(status='infrastructure', reason=f"probe at {row['sha'][:8]} {_UNAVAILABLE[result]}")


def run(state: State, probe: Callable[[str, list[str]], Mapping[str, object] | None],
        cache: Iterable[tuple[str, str, Result]] = (), parallel: int = 1, max_rounds: int = 50) -> State:
    """Drive the search. Probes in a round run together."""
    known: Cache = {}
    for sha, spec, result in cache:
        key = (sha, spec)
        known[key] = result if known.get(key, result) == result else 'flaky'
    for _ in range(max_rounds):
        apply_cache(state, known)
        if not (planned := plan_round(state, max(1, parallel))):
            open_specs = [s for s, item in state['specs'].items() if item['status'] not in FINAL]
            if open_specs:
                raise BisectError('bisect ended without a final state for ' + ', '.join(open_specs))
            return state
        _round(state, planned, probe, known)
    raise BisectError('bisect did not finish in %d rounds' % max_rounds)


def culprits(state: State) -> list[Culprit]:
    groups: dict[str, Culprit] = {}
    for spec, item in state['specs'].items():
        if item['status'] != 'culprit':
            continue
        found = cast(Mapping[str, str], item)
        sha = found['culprit']
        groups.setdefault(sha, {'sha': sha, 'parent': found['parent'], 'specs': []})['specs'].append(spec)
    return sorted(groups.values(), key=lambda group: state['points'].index(group['sha']))
