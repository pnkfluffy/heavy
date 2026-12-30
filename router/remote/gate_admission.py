"""Measured-host admission and start receipts for gates whose caller owns retries."""
import json
import math
import os
from pathlib import Path
import re
import subprocess
import time
from collections.abc import Mapping, MutableMapping, Sequence, Sized
from contextlib import suppress
from typing import Callable, NoReturn, Optional, Protocol, cast, final


GATE_ADMISSION_MARK = "# Gate admission helper embedded by Heavy."
GATE_START_FIELDS = ("host_start_load1", "host_start_ncpu", "ran_on_loaded_host")
GATE_WAIT_PHASE = "healthy-host-wait"
PROBE_FRESH_COLLAPSE_S = 3
GATE_OPTIONS = {"--single-attempt": "single_attempt", "--healthy-host": "healthy_host",
                "--gate-wait-seconds": "wait_seconds"}


class GateBackend(Protocol):
    """The SSH backend of heavy that reports a gate start; its optional caller_rec is read with getattr."""
    name: str
    base: str
    cfg: Mapping[str, object]


class RetryAttempt(Protocol):
    """heavy's retry.Attempts: the fields that set_retry_limit reads and the limit it sets."""
    index: int
    limit: int
    single_attempt: bool
    ssh_retry: Optional[Mapping[str, object]]


def real(value: object) -> Optional[float]:
    """value when its type is exactly int or float (a bool is not a number here), else None."""
    return value if type(value) is int or type(value) is float else None


def embed_gate_admission(source: str) -> str:
    if source.count(GATE_ADMISSION_MARK) != 1:
        raise ValueError("expected one gate admission helper marker")
    return source.replace(GATE_ADMISSION_MARK, Path(__file__).read_text(), 1)


class HealthyPlacementChanged(Exception):
    """The host declined this placement before the command started."""


@final
class GateOptions:
    def __init__(self, invocation_at: float) -> None:
        self.invocation_at = invocation_at
        self.single_attempt = self.healthy_host = False
        self.wait_seconds = self.wait_until = None

    def parse(self, flag: str, args: list[str]) -> bool:
        attr = GATE_OPTIONS.get(flag)
        if attr is None:
            return False
        if attr == "wait_seconds":
            if not args or not re.fullmatch(r"[0-9]+", args[0]):
                raise SystemExit("[heavy] --gate-wait-seconds needs a nonnegative integer")
            self.wait_seconds = float(args.pop(0))
            if not math.isfinite(self.wait_seconds):
                raise SystemExit("[heavy] --gate-wait-seconds is too large")
        else:
            setattr(self, attr, True)
        return True

    def validate(self, unmanaged: object) -> None:
        if self.wait_seconds is not None:
            if not self.single_attempt:
                raise SystemExit("[heavy] --gate-wait-seconds requires --single-attempt")
            self.wait_until = float(os.environ.get("HEAVY_REEXEC_QUEUED_AT") or self.invocation_at) + self.wait_seconds
        if self.fleet_only and unmanaged:
            raise SystemExit("[heavy] gate host selection requires a measured fleet host through the queue")

    @property
    def fleet_only(self) -> bool:
        return self.healthy_host or self.wait_until is not None

    def remote_header(self) -> dict[str, bool]:
        return dict(single_attempt=self.single_attempt, healthy_host=self.healthy_host,
                    report_gate_start=self.fleet_only or self.single_attempt)

    def set_wait_remaining(self, header: MutableMapping[str, object]) -> None:
        if self.wait_until is not None:
            header["gate_wait_seconds_left"] = max(0.0, self.wait_until - time.time())

    def check_remote_result(self, completed: object, phase: object, rc: object, host: str, note: Callable[[str, dict[str, object]], object]) -> None:
        if self.fleet_only and completed and rc == 98 and phase == GATE_WAIT_PHASE:
            note("healthy host placement changed on %s; returning to the queue before command start" % host, {})
            os.environ["HEAVY_REEXEC_QUEUED_AT"] = os.environ.get("HEAVY_REEXEC_QUEUED_AT") or str(self.invocation_at)
            raise HealthyPlacementChanged()


def gate_wait_reached(job: Mapping[str, object]) -> bool:
    until = job.get("gate_wait_until")
    return until is not None and time.time() >= cast(float, until)


def healthy_load_sample(probe: Optional[Mapping[str, object]], max_age: float = PROBE_FRESH_COLLAPSE_S) -> Optional[tuple[float, int]]:
    p = probe or {}
    sample_at, cores = real(p.get("_probe_t")), p.get("ncpu")
    load = cast("Sequence[object]", p.get("load_raw") or p.get("load") or ())
    if (sample_at is None or not 0 <= time.time() - sample_at <= max_age
            or type(cores) is not int or cores <= 0 or not load
            or (first := real(load[0])) is None or not math.isfinite(first) or first < 0):
        return None
    return first, cores


def healthy_load_refusal(sample: Optional[tuple[float, int]], below_cores: object = True) -> Optional[str]:
    if sample is None:
        return "healthy host: one-minute load or CPU count unavailable or stale"
    load, cores = sample
    if below_cores and load >= cores:
        return "healthy host: load1 %.2f >= %d CPUs" % (load, cores)
    return None


def fleet_gate(job: Mapping[str, object]) -> object:
    return job.get("healthy_host") or job.get("gate_wait_until") is not None


def rank_gate_hosts(job: Mapping[str, object], candidates: list[tuple[float, str]], probes: Mapping[str, Mapping[str, object]], incapable: dict[str, str], order: Callable[[tuple[float, str]], tuple[float, int, str]], cfg: Mapping[str, object], wait_reached: bool) -> bool:
    below_cores = job.get("healthy_host") and not wait_reached
    if not (below_cores or wait_reached):
        return False
    ratios: dict[str, float] = {}
    max_age = float(cast(float, cfg.get("probe_cache_s", 12)))
    for item in candidates[:]:
        name = item[1]
        sample = healthy_load_sample(probes.get(name), max_age)
        if refusal := healthy_load_refusal(sample, below_cores):
            candidates.remove(item)
            incapable[name] = refusal
        elif sample:
            load, cores = sample
            ratios[name] = load / cores
    candidates.sort(key=lambda item: (ratios[item[1]], order(item)))
    return bool(ratios)


def gate_poll_delay(job: Mapping[str, object], wait_reached: bool, delay: float) -> float:
    until = job.get("gate_wait_until")
    if until is not None and not wait_reached:
        return min(delay, max(0, cast(float, until) - time.time()))
    return delay


def gate_reservation_probe(job: MutableMapping[str, object], name: str, cfg: Mapping[str, object], checked_probe: object, cached_probe: Callable[..., Optional[Mapping[str, object]]], admit_on_cpu: Callable[[str, Optional[Mapping[str, object]], Mapping[str, object]], object]) -> tuple[object, bool]:
    load_probe = cached_probe(name, cfg, fresh=True)
    below_cores = job.get("healthy_host") and not gate_wait_reached(job)
    if refusal := healthy_load_refusal(healthy_load_sample(load_probe), below_cores):
        cast("dict[str, str]", job.setdefault("reservation_refusals", {}))[name] = refusal
        return None, False
    return checked_probe if checked_probe is not None else admit_on_cpu(name, load_probe, cfg), True


def starting_load_fields(sample: tuple[object, object]) -> dict[str, object]:
    load, cores = sample
    return dict(host_load1=load, host_ncpu=cores, host_load_max=load)


def copy_ready_sample(options: GateOptions, host: str, local_host: str, cfg: Mapping[str, object], probe: Callable[..., Optional[Mapping[str, object]]]) -> Optional[tuple[float, int]]:
    if options.single_attempt and host != local_host:
        return healthy_load_sample(probe(host, cfg, fresh=True))
    return None


def read_gate_start_load(status: Mapping[str, object]) -> dict[str, object]:
    if isinstance(sample := status.get("gate_start_load"), dict) and all(key in sample for key in GATE_START_FIELDS):
        return {key: cast("dict[str, object]", sample)[key] for key in GATE_START_FIELDS}
    return {}


def report_gate_start(backend: GateBackend, header: Mapping[str, object], status: Mapping[str, object], facts: Mapping[str, object], receipt: Callable[..., object], say: Callable[[str], object]) -> bool:
    start_load = read_gate_start_load(status)
    caller_rec = cast("Optional[dict[str, object]]", getattr(backend, "caller_rec", None))
    if caller_rec is not None:
        caller_rec.update(start_load)
    sample = (facts["host_load1"], facts["host_ncpu"]) if facts["host_ncpu"] else None
    receipt(header["job_id"], backend.name, remote_base=backend.base, starting_load=sample, gate_start=start_load)
    loaded = start_load.get("ran_on_loaded_host")
    say("healthy host started job=%s host=%s ran_on_loaded_host=%s load1=%s ncpu=%s" %
        (header["job_id"], backend.name, str(loaded).lower() if loaded is not None else "unknown",
         start_load.get("host_start_load1", "unknown"), start_load.get("host_start_ncpu", "unknown")))
    return True


def gate_start_sample(host_cores: Callable[[], int]) -> Optional[dict[str, object]]:
    try:
        load, cores = os.getloadavg()[0], host_cores()
    except (AttributeError, OSError):
        return None
    if not 0 <= load < math.inf or cores <= 0:
        return None
    return dict(host_start_load1=load, host_start_ncpu=cores, ran_on_loaded_host=load >= cores)


def gate_start_blocked(header: Mapping[str, object], until: Optional[float], sample: Optional[Mapping[str, object]]) -> object:
    healthy = header.get("healthy_host")
    if sample is None:
        return healthy or until is not None
    return healthy and (until is None or time.monotonic() < until) and sample["ran_on_loaded_host"]


@final
class RemoteGateStart:
    def __init__(self, header: Mapping[str, object], sample: Callable[[], Optional[Mapping[str, object]]], refuse: Callable[[bool], object]) -> None:
        remaining = header.get("gate_wait_seconds_left")
        self.until = time.monotonic() + cast(float, remaining) if remaining is not None else None
        self.header, self.sample, self.refuse = header, sample, refuse
        self.track = header.get("report_gate_start")

    def before_prepare(self) -> None:
        if self.track and (self.header.get("healthy_host") or self.until is not None):
            if gate_start_blocked(self.header, self.until, self.sample()):
                self.refuse(False)

    def before_command(self, directory: Optional[str]) -> None:
        if self.track:
            sample = self.sample()
            if gate_start_blocked(self.header, self.until, sample):
                self.refuse(True)
            if sample is not None and directory:
                with open(os.path.join(directory, "gate-start-load"), "w") as stream:
                    json.dump(sample, stream)
        elif directory:
            self.write_execution(directory)

    def after_command_start(self, directory: Optional[str]) -> None:
        if self.track and directory:
            self.write_execution(directory)

    @staticmethod
    def write_execution(directory: str) -> None:
        with open(os.path.join(directory, "phase"), "w") as stream:
            stream.write("execution")


def idle_order(probes: Mapping[str, Mapping[str, object]], cfg: Mapping[str, object], local_host: str, pro_running: Callable[[], Sized], admission_jobs: Callable[[str, Mapping[str, object]], Sized], item: tuple[float, str]) -> tuple[float, int, str]:
    capacity, name = item
    probe = probes.get(name) or {}
    if name == local_host:
        cores, running = os.cpu_count() or 1, len(pro_running())
    else:
        cores = cast(float, probe.get("ncpu") or cast("dict[str, dict[str, float]]", cfg.get("machines") or {}).get(name, {}).get("cores", 10))
        running = len(admission_jobs(name, probe))
    return (-round(capacity * cores, 2), running, name)


def seed_transport_load(backend: GateBackend, facts: MutableMapping[str, object], host_overloaded: Callable[..., object]) -> None:
    start = cast("dict[str, object]", getattr(backend, "caller_rec", None) or {})
    if start.get("host_load1") is not None:
        sample = start["host_load1"], start["host_ncpu"]
        facts.update(starting_load_fields(sample), host_overload=host_overloaded(*sample, backend.cfg))


def update_transport_load(status: Mapping[str, object], facts: MutableMapping[str, object], cfg: Mapping[str, object], host_overloaded: Callable[..., object]) -> None:
    if isinstance(status.get("platform"), str):
        facts["platform"] = status["platform"]
    if status.get("host_load1") is not None:
        with suppress(TypeError, ValueError):
            load1, ncpu = float(cast(float, status["host_load1"])), int(cast(int, status.get("host_ncpu") or 0)) or None
            facts.update(host_load1=round(load1, 2), host_ncpu=ncpu,
                         host_load_max=round(max(load1, cast(float, facts["host_load_max"] or 0.0)), 2))
            facts["host_overload"] = facts["host_overload"] or host_overloaded(load1, ncpu, cfg)


def set_retry_limit(attempt: RetryAttempt, retry_arg: Optional[str], resource_kind: Optional[str], declared_kind: Optional[str]) -> None:
    if retry_arg is None:
        attempt.limit = 2 if resource_kind in ("test", "typecheck", "lint", "browser") or declared_kind in ("gate", "preland", "release", "hotfix") else 1
    else:
        try:
            attempt.limit = int(retry_arg)
            if attempt.limit not in (0, 1, 2):
                raise ValueError()
        except ValueError:
            raise SystemExit("[heavy] --retry-infra must be 0, 1, or 2")
    if attempt.single_attempt or attempt.ssh_retry:
        attempt.limit = attempt.index


def wait_execution_memory(header: Mapping[str, object], linux: bool, linux_memory: Callable[[], Sequence[object]], execution_memory_ready: Callable[..., tuple[bool, object]], log: Callable[[str], object]) -> None:
    memory_guard_floor = header.get("memory_guard_floor", 0 if header.get("owned_storage") else None)
    if memory_guard_floor is not None:
        announced, previous_swap = False, None
        policy = header.get("memory_guard_warning_policy")
        while True:
            try:
                if linux:
                    level, free = [int(cast(float, value)) for value in linux_memory()[:2]]
                else:
                    pressure = subprocess.run(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level", "kern.memorystatus_level"], capture_output=True, text=True, timeout=5, check=True)
                    level, free = [int(value) for value in pressure.stdout.split()]
                ready, previous_swap = execution_memory_ready(level, free, memory_guard_floor, policy, previous_swap)
            except (OSError, ValueError, TypeError, OverflowError, subprocess.SubprocessError):
                ready, previous_swap = False, None
            if ready:
                if announced:
                    log("memory pressure cleared before execution")
                break
            if not announced:
                log("waiting for memory pressure to clear before execution")
                announced = True
            time.sleep(3)


def refuse_gate_start(job: str, rjson: str, directory: Optional[str], results: str, log: Callable[[str], object], cleanup: Optional[Callable[[], object]]) -> NoReturn:
    if directory:
        with open(os.path.join(directory, "phase"), "w") as phase_file:
            phase_file.write(GATE_WAIT_PHASE)
    log("host load no longer fits this gate placement; command was not started")
    if cleanup:
        log("docker cleanup: %s" % json.dumps(cleanup()))
    with open(os.path.join(results, job), "w") as stream:
        stream.write("98")
    with suppress(OSError):
        os.unlink(rjson)
    raise SystemExit(98)
