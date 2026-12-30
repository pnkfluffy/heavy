"""Typed projections of host state for the private history export."""

from __future__ import annotations

from collections.abc import Collection, MutableMapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Literal, Optional, Union, cast
import hashlib
import re

from . import history, object_map


Scalar = Union[Literal['number', 'boolean', 'job', 'timestamp', 'test', 'date', 'pr'], frozenset[str], re.Pattern[str]]
ScalarValue = Union[str, int, float, bool]
Projection = Union[ScalarValue, None, dict[ScalarValue, 'Projection'], list['Projection']]
Counts = MutableMapping[str, int]


@dataclass(frozen=True)
class Index:
    key: Scalar
    value: Schema


@dataclass(frozen=True)
class Digest:
    source: str


Schema = Union[Scalar, dict[str, 'Schema'], tuple['Schema', ...], Index, Digest]


ID = re.compile(r'[A-Za-z0-9_][A-Za-z0-9_./:@#+-]{0,199}')
SHA = re.compile(r'(?:[0-9a-f]{40}|[0-9a-f]{64})')
DIGEST = re.compile(r'[0-9a-f]{64}')
JOB = re.compile(r'[0-9]{1,12}')
PR_LABEL = re.compile(r'PR [0-9]{1,10}:')
GATE_STATES = frozenset(('pending', 'rechecking', 'success', 'failure', 'error'))
VERDICTS = frozenset('green red infra flaky inherited quarantined blocked rolled-back aborted neutral no_verdict'.split())
ATTEMPT_RESULTS = VERDICTS | {'failed', 'passed', 'reported', 'pass', 'fail', 'error', 'timeout', 'no_host', 'budget'}
RULE_MODES = frozenset(('off', 'log', 'shadow', 'enforce', 'live'))
STAGE_MODES = frozenset(('off', 'shadow', 'live'))
STAGE_NAMES = frozenset(('config verdict flakes bisect revert release batch gate land '
                         + 'planner core full nightly tip unit').split())
LANE_NAMES = frozenset(('batch', 'gate', 'hotfix', 'release', 'revert', 'work', 'default'))
LANE_NUMBERS = Index(LANE_NAMES, 'number')

POLICY_RULE: dict[str, Schema] = {
    'mode': RULE_MODES, 'budget_job_s_day': 'number', 'lanes': (LANE_NAMES,), 'factor': LANE_NUMBERS,
    'hosts': (ID,), 'charge': ID, 'pending': ID, 'self_demote': 'boolean', 'share_room': 'boolean',
    **dict.fromkeys(('load_factor', 'check_s', 'window_h', 'notify_timeout_s'), 'number'),
}

OVERFLOW_ROUTE: dict[str, Schema] = {
    'provider': ID, 'shapes': (ID,), 'lanes': LANE_NUMBERS, 'job': {'whole_host': 'boolean'},
    'when': {'home_fallback': 'boolean', 'local_refusals': (ID,), 'local_turn': 'boolean', 'policy_refusal': 'boolean'},
}
POLICY: dict[str, Schema] = {
    'mode': frozenset(('order', 'off', 'shadow', 'enforce', 'queue', 'fifo')),
    'overflow': frozenset(('queue', 'off', 'never', 'manual', 'auto')),
    'minis': (ID,), 'sampler': 'boolean',
    'fit': {'mode': RULE_MODES, 'enforce': {'mem': (ID,)}},
    'keep': {'enabled': 'boolean', 'max_hosts': 'number', 'max_s': 'number', 'pass_short': 'boolean'},
    'hold': {'enabled': 'boolean', 'lanes': (LANE_NAMES,), 'last': (ID,), 'max_hosts': 'number',
             'max_s': 'number', 'pass_short': 'boolean', 'pause_s': 'number'},
    'turns': {'backfill': 'boolean'},
    'whole': {'drain_max_s': 'number', 'group_max_s': 'number'},
    'restore': {'on_drop': 'boolean'},
    'lane_priority': {'age_to_work_s': LANE_NUMBERS, 'order': (LANE_NAMES,), 'order_by_host': Index(ID, (LANE_NAMES,))},
    'merge_batch': {'mode': frozenset(('off', 'shadow', 'live', 'fixed', 'serial', 'work_conserving')),
                    'max_parallel_projects': 'number', 'turn_stale_s': 'number'},
    'cpu_placement': {'busy_confirm': {'hosts': (ID,), 'resolution': 'number', 'samples': 'number', 'window_s': 'number'},
                      'running_batch_p90_fraction': 'number'},
    'placement': {'cloudvm_overflow': 'boolean', 'late_after_s': 'number', 'need_cap_by_lane': LANE_NUMBERS,
                  'turn_ttl_s_by_host': Index(ID, 'number'), 'warmup_s': 'number'},
    'room': {'keep_h': 'number', 'late_hosts': (ID,), 'mem_capacity_pct': 'number'},
    'sampler_limits': Index(ID, dict.fromkeys('every_s max_other_cpu max_self_pct pause_s'.split(), 'number')),
    'work_home_io': {'ci_full_avg60_pct': 'number', 'system_some_avg60_pct': 'number'},
    'cloudvm_cost': {'provider': ID},
    'overflow_providers': {
        'order': (ID,), 'decider': ID, 'paid_starts': frozenset(('never', 'manual', 'always')),
        'prefer': ({'for_s': 'number', 'lane': LANE_NAMES, 'provider': ID, 'shapes': (ID,), 'when': ID},),
        'rules': (OVERFLOW_ROUTE,),
        'providers': Index(ID, {
            'label': ID, 'limits': dict.fromkeys(('day_starts', 'max_running'), 'number'),
            'cost': {'break_even_wait': 'boolean',
                     **dict.fromkeys('default_extra_s newest scan_s since start_s'.split(), 'number')},
        }),
    },
    'rules': Index(ID, POLICY_RULE),
}

RED_ROWS: tuple[Schema, ...] = ({
    'id': ID, 'red_id': ID, 'project': ID, 'sha': SHA, 'commit': SHA, 'culprit': SHA, 'red_on': SHA,
    'spec': 'test', 'test': 'test', 'test_id': 'test', 'tests': ('test',),
    'owner': ID, 'owner_job': 'job', 'run': ID, 'batch': ID, 'batches': (ID,),
    'stage': STAGE_NAMES,
    **dict.fromkeys('at created_at updated_at expires red_at closed resolved_at'.split(), 'timestamp'),
    'state': frozenset(('open', 'closed', 'resolved', 'active', 'expired')),
    'classification': frozenset(('flaky', 'fixture', 'red', 'infra', 'masking')),
    'signature_sha256': Digest('signature'),
},)

FLAKE_ROW: dict[str, Schema] = {
    'schema': 'number', 'id': ID, 'project': ID, 'spec': 'test', 'test': 'test', 'test_id': 'test', 'tests': ('test',),
    'commit': SHA, 'sha': SHA, 'run': ID, 'run_attempt': 'job', 'batch': ID, 'owner_job': 'job',
    **dict.fromkeys('at first_seen last_seen deadline resolved_at expires'.split(), 'timestamp'),
    'count': 'number', 'fail_count': 'number', 'pass_count': 'number', 'class': frozenset(('flaky', 'masking')),
    'state': frozenset(('open', 'closed', 'resolved', 'active', 'expired', 'quarantined')),
    'source': ID, 'resolution': frozenset(('fix-verified', 'infra-host-overload', 'single-flip-expired', 'not-reproduced-7d')),
}
ESCAPE_LEDGER: dict[str, Schema] = {
    'rows': Index(ID, dict(FLAKE_ROW, attempts=({
        'result': ATTEMPT_RESULTS, 'verdict': ATTEMPT_RESULTS, 'source': ID, 'batch': ID, 'attempt': 'number',
        'round': 'number', 'fresh': 'boolean', 'commit': SHA, 'sha': SHA, 'expected': SHA, 'seconds': 'number',
        'at': 'timestamp', 'test': 'test', 'tests': ('test',),
    },))),
    'quarantined': Index('test', 'timestamp'),
    'quarantine_prs': Index('test', 'pr'),
}

STAGE_DATA: dict[str, Schema] = {
    'observed': 'boolean', 'enabled': 'boolean', 'landed': SHA, 'verified': SHA,
    'limitSeconds': 'number', 'pendingSince': 'timestamp', 'endedAt': 'timestamp',
    'mode': STAGE_MODES, 'verdict': VERDICTS, 'last_verdict': VERDICTS, 'last_verdict_at': 'timestamp',
    'attempts': ({'at': 'timestamp', 'startedAt': 'timestamp', 'completedAt': 'timestamp',
                  'verdict': VERDICTS, 'result': ATTEMPT_RESULTS, 'sha': SHA, 'id': ID, 'decisive': 'boolean',
                  'seconds': 'number'},),
}
STAGE_METRICS: dict[str, Schema] = {
    'schema_version': 'number', 'at': 'number', 'window_s': 'number',
    'projects': Index(ID, {
        'main_red': {'since': 'timestamp', 'age_s': 'number', 'sha': SHA, 'verdict': VERDICTS},
        'main_red_observed': 'boolean', 'last_verdict': VERDICTS,
        'stages': Index(STAGE_NAMES, STAGE_DATA),
    }),
}
GATE_ROW: dict[str, Schema] = {'at': 'timestamp', 'description': PR_LABEL, 'state': GATE_STATES, 'suites': (ID,)}
GATE_INDEX: dict[str, Schema] = {'posted': Index(SHA, GATE_ROW)}

STATE_SCHEMAS: dict[str, Schema] = {
    'policy.json': POLICY,
    'owners.json': RED_ROWS,
    'flake-ledger.json': {'rows': Index(ID, FLAKE_ROW)},
    'escape-ledger.json': ESCAPE_LEDGER,
    'slo.json': STAGE_METRICS,
}


def schema_for(path: Path, gate_days: Collection[str] | None) -> Schema | None:
    return GATE_INDEX if gate_days is not None else STATE_SCHEMAS.get(path.name)


def timestamp(value: object) -> str | None:
    if not isinstance(value, str) or not history.valid_text(value, 64):
        return None
    try:
        parsed = history.parse(value)
        return history.iso(parsed) if parsed.utcoffset() is not None else None
    except (OverflowError, ValueError):
        return None


def scalar_text(value: str, spec: Scalar, roots: Sequence[str], counts: Counts) -> ScalarValue | None:
    if spec == 'test':
        return history.test_id(value, roots, counts)
    if spec == 'date':
        try:
            return value if date.fromisoformat(value).isoformat() == value else None
        except ValueError:
            return None
    if spec == 'pr':
        pr = re.fullmatch(r'https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/pull/([0-9]{1,10})', value)
        return int(pr[1]) if pr else None
    pattern = JOB if spec == 'job' else spec
    if isinstance(pattern, frozenset):
        return value if value in pattern else None
    outside_id = pattern is ID and ('://' in value or value.count('/') > 1)
    if isinstance(pattern, str) or not pattern.fullmatch(value) or outside_id:
        return None
    return value if history.redact(value, roots) == value else None


def try_scalar(value: object, spec: Scalar, roots: Sequence[str], counts: Counts) -> ScalarValue | None:
    if spec == 'number':
        return history.number(value)
    if spec == 'boolean':
        return value if type(value) is bool else None
    if spec == 'timestamp':
        return timestamp(value)
    if spec == 'job' and type(value) is int and 0 < value < 10**12:
        return value
    return scalar_text(value, spec, roots, counts) if type(value) is str else None


def field_value(value: dict[str, object], key: str, spec: Schema,
                roots: Sequence[str], counts: Counts) -> Projection:
    if isinstance(spec, Digest):
        source = value.get(spec.source)
        if type(source) is str:
            return hashlib.sha256(source.encode('utf-8', errors='surrogatepass')).hexdigest()
        if spec.source in value:
            counts['wrong type'] += 1
            return None
        spec = DIGEST
    return project(value[key], spec, roots, counts) if key in value else None


def object_projection(value: dict[str, object], spec: dict[str, Schema] | Index,
                      roots: Sequence[str], counts: Counts) -> dict[ScalarValue, Projection]:
    if isinstance(spec, Index):
        return {clean_key: clean for key, item in value.items() if not key.startswith('_note')
                if (clean_key := cast(Optional[ScalarValue], project(key, spec.key, roots, counts))) is not None
                if (clean := project(item, spec.value, roots, counts)) is not None}
    return {key: clean for key, child in spec.items()
            if not key.startswith('_note') and (clean := field_value(value, key, child, roots, counts)) is not None}


def project(value: object, spec: Schema, roots: Sequence[str], counts: Counts) -> Projection:
    if isinstance(spec, (dict, Index)) and isinstance(value, dict):
        return object_projection(cast(dict[str, object], value), spec, roots, counts)
    if isinstance(spec, tuple) and isinstance(value, list):
        return [clean for item in cast(list[object], value)
                if (clean := project(item, spec[0], roots, counts)) is not None]
    if isinstance(spec, (str, re.Pattern, frozenset)) and (scalar := try_scalar(value, spec, roots, counts)) is not None:
        return scalar
    counts['wrong type'] += 1
    return None


def mark_last_verdict(value: Projection) -> None:
    projects = cast(dict[str, dict[str, dict[str, object]]], value).get('projects', {})
    for project_state in projects.values():
        for stage in cast(dict[str, dict[str, object]], project_state.get('stages', {})).values():
            attempts = cast(Sequence[dict[str, str]], stage.get('attempts', ()))
            verdicts = [(row['at'], row['verdict']) for row in attempts if 'at' in row and 'verdict' in row]
            if verdicts:
                stage['last_verdict_at'], stage['last_verdict'] = max(verdicts)


def posted_row(row: dict[str, object], at: str, counts: Counts) -> dict[str, object]:
    fields: dict[str, object] = {'at': at}
    if 'state' in row:
        fields['state'] = row['state']
    for name in filter(row.__contains__, ('key', 'description')):
        if type(value := row[name]) is not str:
            counts['wrong type'] += 1
        elif name == 'key':
            keys, _, selection = value.partition(' selection:')
            suites = {token.split(':', 1)[0] for token in keys.split() if ':' in token}
            fields['suites'] = sorted(suites.union(selection.split(',') if selection else ()))
        elif label := re.search(r'(?:^|: )(PR [0-9]{1,10})(?: \(bootstrap: base has version 1\))?:', history.text(value)):
            fields['description'] = label[1] + ':'
    return fields


def gate_posted_index(value: object, days: Collection[str], counts: Counts) -> dict[str, dict[str, dict[str, object]]]:
    if not isinstance(raw := object_map(value).get('posted'), dict):
        raise ValueError('invalid gate posted index')
    posted: dict[str, dict[str, object]] = {}
    for sha, item in cast(dict[str, object], raw).items():
        row = object_map(item)
        if (at := timestamp(row.get('at'))) is None:
            counts['wrong type'] += 1
        elif at[:10] in days:
            posted[sha] = posted_row(row, at, counts)
    return {'posted': posted}
