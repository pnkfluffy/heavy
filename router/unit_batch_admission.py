"""Bounded CPU admission for an opt-in, worker-capped UNIT runner."""
from collections.abc import Container, Generator, Mapping
from contextlib import contextmanager, suppress
import math
from typing import Optional, Union, cast

import site_config

Row = dict[str, object]
Number = Union[float, str]


def history_signature(cfg: Mapping[str, object], signature: Row, task: Optional[str], env: Mapping[str, str]) -> Row:
    """Changing the cap-aware wrapper must not erase its full-speed resource history."""
    rule = cast(Row, cfg.get('unit_batch_admission') or {})
    family = rule.get('history_family')
    if (rule.get('enabled') is True and env.get('HEAVY_UNIT_BATCH_ADMISSION') == '1'
            and signature.get('class') == 'compute' and isinstance(family, str)
            and str(task).startswith(cast(str, rule.get('task_prefix', site_config.get('projects.unit_batch_prefix'))))):
        return dict(signature, family=family)
    return signature


def plan(cfg: Mapping[str, object], job: Mapping[str, object], name: str, probe: Optional[Mapping[str, object]], now: float) -> Optional[Row]:
    """The bounded worker ask for this job on host name, or None for the normal ask. It keeps full-speed admission
    when the original ask already fits."""
    rule = cast(Row, cfg.get('unit_batch_admission') or {})
    peak = cast(Row, job.get('peak') or {})
    machine = cast("dict[str, Row]", cfg.get('machines', {})).get(name, {})
    if (rule.get('enabled') is not True or job.get('unit_batch_protocol') != '1'
            or job.get('unit_batch_lane') != 'batch' or job.get('job_class') != 'compute'
            or (job.get('repo_key') or peak.get('repo')) not in cast("Container[object]", rule.get('repos', []))
            or not str(job.get('task', '')).startswith(cast(str, rule.get('task_prefix', site_config.get('projects.unit_batch_prefix'))))
            or machine.get('platform', 'darwin') != 'darwin' or name in (site_config.get('hosts.local_alias'), site_config.get('hosts.agent_home'))
            or not peak.get('enforced') or not probe):
        return None
    with suppress(KeyError, TypeError, ValueError, OverflowError):
        age = now - float(cast(Number, job['unit_batch_queued_at']))
        wait = float(cast(Number, rule['wait_s']))
        low, high = int(cast(Number, rule['min_workers'])), int(cast(Number, job['unit_batch_max_workers']))
        overhead = float(cast(Number, rule['overhead_cpus']))
        cores = float(cast(Number, probe.get('ncpu') or machine['cores']))
        busy = float(cast(Number, probe['cpu_busy']))
        idle = cores - busy - float(cast(Number, machine.get('headroom_pct', 0))) * cores / 100
        if (not all(math.isfinite(n) for n in (age, wait, overhead, cores, busy, idle))
                or wait <= 0 or age < wait or low < 4 or high < low or high > 8
                or overhead < 1 or cores <= 0 or not 0 <= busy <= cores):
            return None
        if idle >= min(float(cast(Number, peak['cpus'])), 0.8 * cores):
            return None
        workers = min(max(low, high - 1), math.floor(idle - overhead))
        cpus = workers + overhead
        if workers < low or cpus >= float(cast(Number, peak['cpus'])):
            return None
        return dict(host=name, workers=workers, cpus=cpus, idle_cores=round(idle, 3),
                    waited_s=round(age, 3), wait_s=wait, normal_peak_cpus=peak['cpus'])
    return None


def _cap(row: Row, keys: tuple[str, ...], cpus: object) -> None:
    """Lower each of keys that row sets to at most cpus."""
    for key in keys:
        if row.get(key) is not None:
            row[key] = min(cast(float, row[key]), cast(float, cpus))


@contextmanager
def provisional(job: dict[str, object], selected: Optional[Row]) -> Generator[None, None, None]:
    """Use the bounded ask through all normal guards, without changing other hosts."""
    if not selected:
        yield
        return
    saved = {key: job.get(key) for key in ('peak', 'reservation_cpus', 'startup_cpus')}
    job['peak'] = dict(cast(Row, job['peak']), cpus=selected['cpus'], source='unit-workers')
    _cap(job, ('reservation_cpus', 'startup_cpus'), selected['cpus'])
    try:
        yield
    finally:
        for key, value in saved.items():
            if value is None:
                job.pop(key, None)
            else:
                job[key] = value


def registration(info: Mapping[str, object], selected: Optional[Row]) -> Row:
    info = dict(info)
    if selected:
        info.update(peak_reservation_cpus=selected['cpus'], peak_reservation_source='unit-workers',
                    unit_batch_admission=selected)
        _cap(info, ('cpus', 'reservation_cpus'), selected['cpus'])
    return info


def commit(job: dict[str, object], selected: Optional[Row]) -> None:
    if selected:
        job['unit_batch_admission'] = selected
        cast(Row, job['peak']).update(cpus=selected['cpus'], source='unit-workers')
        _cap(job, ('reservation_cpus', 'startup_cpus'), selected['cpus'])
