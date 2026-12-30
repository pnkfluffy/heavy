"""Advisory gate capacity. Normal admission still validates each actual job."""
import argparse
from collections.abc import Callable, Generator, Iterable, Mapping, Sized
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, suppress
import json
import math
import os
import time
from typing import Optional, Protocol, cast

import site_config

Row = dict[str, object]


class PeakAdmission(Protocol):
    """heavy's peak_admission module."""
    SETTINGS: Row
    PeakHistory: Callable[[object, Row], object]

    def signature(self, repo: Optional[str], cls: str, command: str, task: Optional[str], *, declared: object) -> Row: ...
    def reserve(self, history: object, sig: Row, kind: str, command: str, settings: Row, *, declared: object, slot_cpus: float, cores: float) -> tuple[float, str, int]: ...
    def class_enforced(self, settings: Row, cls: str) -> bool: ...
    def size_key(self, declared: object) -> Optional[str]: ...


class UnitBatchAdmission(Protocol):
    def history_signature(self, cfg: Row, signature: Row, task: Optional[str], env: Mapping[str, str]) -> Row: ...


class Router(Protocol):
    """The members of heavy (router/heavy.py) that the gate capacity report reads."""
    _GATE_JOB: Row
    peak_admission: PeakAdmission
    unit_batch_admission: UnitBatchAdmission
    TIMING_LOG: str
    LOG: str

    @staticmethod
    def gate_job(router: "Router") -> Row:
        return router._GATE_JOB

    def host_excluded(self, name: str, cfg: Row) -> bool: ...
    def admission_probe(self, name: str, cfg: Row, *, fresh: bool) -> Optional[Row]: ...
    def probe_health_reason(self, probe: Optional[Row]) -> Optional[str]: ...
    def capability_block(self, probe: Row, names: Iterable[str]) -> Optional[str]: ...
    def measured_mini(self, name: str, probe: Row, cfg: Row, *, reason: Row) -> Optional[float]: ...
    def mini_start_slot_block(self, name: str, probe: Row, cfg: Row) -> Optional[str]: ...
    def admission_jobs(self, name: str, probe: Row) -> Sized: ...
    def read_history(self, paths: list[str]) -> object: ...
    def job_cpus(self, command: str, cfg: Row) -> tuple[float, float]: ...
    def host_platform(self, name: str, cfg: Row) -> str: ...


@contextmanager
def gate_context(router: Router, repo: str, lane: str, command: Optional[str] = None, peak: Optional[Row] = None, requirements: Iterable[str] = ()) -> Generator[None, None, None]:
    previous = dict(Router.gate_job(router))
    old_lane = os.environ.get('COMPUTE_LANE')
    Router.gate_job(router).clear()
    Router.gate_job(router).update(dry=True, admission_advisory=True, repo_key=repo, os='darwin', job_class='compute',
                                   cmd=command or site_config.get('projects.caller_labels.thin_gate_units'), peak=peak or {}, planning_peak=peak or {}, preland=lane in ('gate', 'hotfix'),
                                   hotfix=lane == 'hotfix', capabilities=list(requirements))
    os.environ['COMPUTE_LANE'] = lane
    try:
        yield
    finally:
        Router.gate_job(router).clear()
        Router.gate_job(router).update(previous)
        if old_lane is None:
            os.environ.pop('COMPUTE_LANE', None)
        else:
            os.environ['COMPUTE_LANE'] = old_lane


_UNSET = object()


def host_capacity(router: Router, cfg: Row, name: str, overhead: float, requirements: Iterable[str], probe: object = _UNSET) -> Row:
    """Report the same measured CPU, memory and disk eligibility as Heavy."""
    row: Row = dict(eligible=False, max_workers=0)
    if router.host_excluded(name, cfg):
        return dict(row, reason='host excluded by policy')
    p = cast(Row, router.admission_probe(name, cfg, fresh=True) if probe is _UNSET else probe)
    if health := router.probe_health_reason(p):
        return dict(row, reason=health)
    tools = cast("Iterable[str]", p.get('tools') or ())
    if 'python3' not in tools or not any(t == 'node' or t.startswith('node@') for t in tools):
        return dict(row, reason='required tool unavailable')
    if router.capability_block(p, requirements) or any(
            (cast("dict[str, Row]", p.get('capabilities', {})).get(cap) or {}).get('ok') is not True for cap in requirements):
        return dict(row, reason='required capability unavailable')
    detail: Row = {}
    if (room := router.measured_mini(name, p, cfg, reason=detail)) is None:
        return dict(row, reason=detail.get('reason', 'CPU, memory or disk guard'))
    if blocked := router.mini_start_slot_block(name, p, cfg):
        return dict(row, reason=blocked)
    cores = cast(float, p.get('ncpu') or cast("dict[str, Row]", cfg.get('machines') or {}).get(name, {}).get('cores', 10))
    idle = room * cores
    workers = max(1, min(8, math.floor(cores - overhead)))
    return dict(row, eligible=True, cores=cores, idle_cores=round(idle,3), available_cores=round(idle,3),
                pending_cores=0, load_factor=1, max_workers=workers, running=len(router.admission_jobs(name, p)),
                reason='advisory; final admission required')


def planning_peak(router: Router, cfg: Row, repo: str, command: Optional[str], task: Optional[str], kind: str, declared: object = None, history: object = None) -> Row:
    """Use the actual wrapper's fine/task/coarse history, as a real Heavy job does. declared: the job's
    HEAVY_RESERVE_CPUS (size buckets); history: a PeakHistory to reuse.

    Native carrier copies can have a repo identity; anonymous snapshot copies use the same wrapper's coarse bucket.
    The estimate covers both until copy-in chooses it."""
    if not command:
        return {}
    settings = router.peak_admission.SETTINGS
    history = router.peak_admission.PeakHistory(router.read_history([router.TIMING_LOG, router.LOG]), settings) if history is None else history
    cores = min((m.get('cores', 10) for m in cast("dict[str, dict[str, float]]", cfg['machines']).values()), default=10)
    estimates: list[Row] = []
    for history_repo in (repo, None):
        signature = router.peak_admission.signature(history_repo, 'compute', command, task, declared=declared)
        signature = router.unit_batch_admission.history_signature(cfg, signature, task, {})
        cpus, source, samples = router.peak_admission.reserve(
            history, signature, kind, command, settings, declared=declared,
            slot_cpus=router.job_cpus(command, cfg)[0], cores=cores)
        estimates.append(dict(cpus=cpus, source=source, samples=samples, history_repo=history_repo))
    peak = max(estimates, key=lambda value: cast(float, value['cpus']))
    return dict(peak, contexts=estimates, enforced=router.peak_admission.class_enforced(settings, 'compute'))


def snapshot(router: Router, cfg: Row, repo: str, lane: str = 'gate', overhead: float = 1.5, requirements: Iterable[str] = (),
             command: Optional[str] = None, task: Optional[str] = None, kind: str = 'preland') -> Row:
    """Probe independent hosts together so the first sample does not go stale."""
    started = time.time()
    settings = router.peak_admission.SETTINGS
    history = router.peak_admission.PeakHistory(router.read_history([router.TIMING_LOG, router.LOG]), settings) if command else None
    peak = planning_peak(router, cfg, repo, command, task, kind, history=history)
    sized: dict[Optional[str], Row] = {}
    def peak_for(ask: object) -> Optional[Row]:
        if not command:
            return None
        key = router.peak_admission.size_key(ask)
        if key not in sized:
            sized[key] = planning_peak(router, cfg, repo, command, task, kind, declared=ask, history=history)
        return sized[key]
    with gate_context(router, repo, lane, command, peak, requirements):
        Router.gate_job(router)['planning_peak_for'] = peak_for
        names = [name for name in cast("dict[str, Row]", cfg['machines']) if name not in (site_config.get('hosts.local_alias'), site_config.get('hosts.agent_home'))
                 and router.host_platform(name, cfg) == 'darwin']
        def probe(name: str) -> Optional[Row]:
            if router.host_excluded(name, cfg):
                return None
            with suppress(OSError, ValueError):
                return router.admission_probe(name, cfg, fresh=True)
            return None
        with ThreadPoolExecutor(max_workers=4) as pool:
            probes = dict(zip(names, pool.map(probe, names)))
        hosts = {name: host_capacity(router, cfg, name, overhead, requirements, probes[name]) for name in names}
    order = sorted((name for name, row in hosts.items() if row['eligible']), key=lambda name: (-cast(float, hosts[name]['idle_cores']), cast(int, hosts[name]['running']), name))
    return dict(schema=1, sampled_at=started, max_age_seconds=15, repo=repo, lane=lane,
                overhead_cpus=overhead, order=order, hosts=hosts, planning_peak=peak,
                advisory=True, final_admission_required=True)


def main(router: Router, cfg: Row, argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog='heavy gate-capacity')
    parser.add_argument('--repo', required=True)
    parser.add_argument('--lane', choices=['gate', 'hotfix', 'release', 'batch'], default='gate')
    parser.add_argument('--requires', default='')
    parser.add_argument('--command', help='Actual wrapper source for reservation history; never executed')
    parser.add_argument('--task')
    parser.add_argument('--kind', default='preland')
    args = cast("dict[str, str]", vars(parser.parse_args(argv)))
    print(json.dumps(snapshot(router, cfg, args['repo'], args['lane'],
                              requirements=tuple(filter(None, args['requires'].split(','))),
                              command=args['command'], task=args['task'], kind=args['kind']), sort_keys=True))
    return 0
