"""Measured-host admission and start receipts for gates whose caller owns retries."""
import json
import math
import os
from pathlib import Path
import re
import subprocess
import time


GATE_ADMISSION_MARK = "# Gate admission helper embedded by Heavy."
GATE_START_FIELDS = ("host_start_load1", "host_start_ncpu", "ran_on_loaded_host")
GATE_WAIT_PHASE = "healthy-host-wait"
PROBE_FRESH_COLLAPSE_S = 3
GATE_OPTIONS = {"--single-attempt": "single_attempt", "--healthy-host": "healthy_host",
                "--gate-wait-seconds": "wait_seconds"}


def embed_gate_admission(source):
    if source.count(GATE_ADMISSION_MARK) != 1:
        raise ValueError("expected one gate admission helper marker")
    return source.replace(GATE_ADMISSION_MARK, Path(__file__).read_text(), 1)


class HealthyPlacementChanged(Exception):
    """The host declined this placement before the command started."""


class GateOptions:
    def __init__(self, invocation_at):
        self.invocation_at = invocation_at
        self.single_attempt = self.healthy_host = False
        self.wait_seconds = self.wait_until = None

    def parse(self, flag, args):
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

    def validate(self, unmanaged):
        if self.wait_seconds is not None:
            if not self.single_attempt:
                raise SystemExit("[heavy] --gate-wait-seconds requires --single-attempt")
            self.wait_until = float(os.environ.get("HEAVY_REEXEC_QUEUED_AT") or self.invocation_at) + self.wait_seconds
        if self.fleet_only and unmanaged:
            raise SystemExit("[heavy] gate host selection requires a measured fleet host through the queue")

    @property
    def fleet_only(self):
        return self.healthy_host or self.wait_until is not None

    def remote_header(self):
        return dict(single_attempt=self.single_attempt, healthy_host=self.healthy_host,
                    report_gate_start=self.fleet_only or self.single_attempt)

    def set_wait_remaining(self, header):
        if self.wait_until is not None:
            header["gate_wait_seconds_left"] = max(0.0, self.wait_until - time.time())

    def check_remote_result(self, completed, phase, rc, host, note):
        if self.fleet_only and completed and rc == 98 and phase == GATE_WAIT_PHASE:
            note("healthy host placement changed on %s; returning to the queue before command start" % host, {})
            os.environ["HEAVY_REEXEC_QUEUED_AT"] = os.environ.get("HEAVY_REEXEC_QUEUED_AT") or str(self.invocation_at)
            raise HealthyPlacementChanged()


def gate_wait_reached(job):
    until = job.get("gate_wait_until")
    return until is not None and time.time() >= until


def healthy_load_sample(probe, max_age=PROBE_FRESH_COLLAPSE_S):
    p = probe or {}
    sample_at, cores = p.get("_probe_t"), p.get("ncpu")
    load = p.get("load_raw") or p.get("load") or ()
    if (type(sample_at) not in (int, float) or not 0 <= time.time() - sample_at <= max_age
            or type(cores) is not int or cores <= 0 or not load
            or type(load[0]) not in (int, float) or not math.isfinite(load[0]) or load[0] < 0):
        return None
    return load[0], cores


def healthy_load_refusal(sample, below_cores=True):
    if sample is None:
        return "healthy host: one-minute load or CPU count unavailable or stale"
    load, cores = sample
    if below_cores and load >= cores:
        return "healthy host: load1 %.2f >= %d CPUs" % (load, cores)
    return None


def fleet_gate(job):
    return job.get("healthy_host") or job.get("gate_wait_until") is not None


def rank_gate_hosts(job, candidates, probes, incapable, order, cfg, wait_reached):
    below_cores = job.get("healthy_host") and not wait_reached
    if not (below_cores or wait_reached):
        return False
    ratios = {}
    max_age = float(cfg.get("probe_cache_s", 12))
    for item in candidates[:]:
        name = item[1]
        sample = healthy_load_sample(probes.get(name), max_age)
        if refusal := healthy_load_refusal(sample, below_cores):
            candidates.remove(item)
            incapable[name] = refusal
        else:
            load, cores = sample
            ratios[name] = load / cores
    candidates.sort(key=lambda item: (ratios[item[1]], order(item)))
    return bool(ratios)


def gate_poll_delay(job, wait_reached, delay):
    until = job.get("gate_wait_until")
    if until is not None and not wait_reached:
        return min(delay, max(0, until - time.time()))
    return delay


def gate_reservation_probe(job, name, cfg, checked_probe, cached_probe, admit_on_cpu):
    load_probe = cached_probe(name, cfg, fresh=True)
    below_cores = job.get("healthy_host") and not gate_wait_reached(job)
    if refusal := healthy_load_refusal(healthy_load_sample(load_probe), below_cores):
        job.setdefault("reservation_refusals", {})[name] = refusal
        return None, False
    return checked_probe if checked_probe is not None else admit_on_cpu(name, load_probe, cfg), True


def starting_load_fields(sample):
    load, cores = sample
    return dict(host_load1=load, host_ncpu=cores, host_load_max=load)


def copy_ready_sample(options, host, local_host, cfg, probe):
    if options.single_attempt and host != local_host:
        return healthy_load_sample(probe(host, cfg, fresh=True))
    return None


def read_gate_start_load(status):
    sample = status.get("gate_start_load")
    if isinstance(sample, dict) and all(key in sample for key in GATE_START_FIELDS):
        return {key: sample[key] for key in GATE_START_FIELDS}
    return {}


def report_gate_start(backend, header, status, facts, receipt, say):
    start_load = read_gate_start_load(status)
    caller_rec = getattr(backend, "caller_rec", None)
    if caller_rec is not None:
        caller_rec.update(start_load)
    sample = (facts["host_load1"], facts["host_ncpu"]) if facts["host_ncpu"] else None
    receipt(header["job_id"], backend.name, remote_base=backend.base, starting_load=sample, gate_start=start_load)
    loaded = start_load.get("ran_on_loaded_host")
    say("healthy host started job=%s host=%s ran_on_loaded_host=%s load1=%s ncpu=%s" %
        (header["job_id"], backend.name, str(loaded).lower() if loaded is not None else "unknown",
         start_load.get("host_start_load1", "unknown"), start_load.get("host_start_ncpu", "unknown")))
    return True


def gate_start_sample(host_cores):
    try:
        load, cores = os.getloadavg()[0], host_cores()
    except (AttributeError, OSError):
        return None
    if not 0 <= load < math.inf or cores <= 0:
        return None
    return dict(host_start_load1=load, host_start_ncpu=cores, ran_on_loaded_host=load >= cores)


def gate_start_blocked(header, until, sample):
    healthy = header.get("healthy_host")
    if sample is None:
        return healthy or until is not None
    return healthy and (until is None or time.monotonic() < until) and sample["ran_on_loaded_host"]


class RemoteGateStart:
    def __init__(self, header, sample, refuse):
        remaining = header.get("gate_wait_seconds_left")
        self.until = time.monotonic() + remaining if remaining is not None else None
        self.header, self.sample, self.refuse = header, sample, refuse
        self.track = header.get("report_gate_start")

    def before_prepare(self):
        if self.track and (self.header.get("healthy_host") or self.until is not None):
            if gate_start_blocked(self.header, self.until, self.sample()):
                self.refuse(False)

    def before_command(self, directory):
        if self.track:
            sample = self.sample()
            if gate_start_blocked(self.header, self.until, sample):
                self.refuse(True)
            if sample is not None and directory:
                with open(os.path.join(directory, "gate-start-load"), "w") as stream:
                    json.dump(sample, stream)
        elif directory:
            self.write_execution(directory)

    def after_command_start(self, directory):
        if self.track and directory:
            self.write_execution(directory)

    @staticmethod
    def write_execution(directory):
        with open(os.path.join(directory, "phase"), "w") as stream:
            stream.write("execution")


def idle_order(probes, cfg, local_host, pro_running, admission_jobs, item):
    capacity, name = item
    probe = probes.get(name) or {}
    if name == local_host:
        cores, running = os.cpu_count() or 1, len(pro_running())
    else:
        cores = probe.get("ncpu") or (cfg.get("machines") or {}).get(name, {}).get("cores", 10)
        running = len(admission_jobs(name, probe))
    return (-round(capacity * cores, 2), running, name)


def job_cores(job, asked):
    """The cores a job can keep busy: its measured CPU peak, else its measured mean, else the cores it asked for."""
    for value in ((job.get("peak") or {}).get("cpus"), job.get("cpu_mean"), asked):
        if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value > 0:
            return float(value)
    return 1.0


def speed_order(order, speeds, cores, item):
    """Rank a host by the work it gives this job: the idle cores the job can use there (at most `cores`) times the
    host's speed (placement.History.host_speeds; 1.0 for a host with no history). Among hosts that give the same,
    the order is idle_order's: most idle cores, fewest jobs, name. So hosts of one speed rank as before, and a host
    that runs this job three times faster takes it until fewer than a third of the job's cores are idle there."""
    idle, running, name = order(item)
    speed = speeds.get(name, 1.0)
    return (-round(min(-idle, cores) * speed, 2), idle, running, name)


def speed_note(name, speeds, among=None):
    """What the placement line says about a host's speed: nothing while every host is as fast. `among` names the
    hosts this job could go to, so a browser job is not compared with a host that has no browser."""
    if among is not None:
        speeds = {host: speed for host, speed in speeds.items() if host in among}
    fastest = max(speeds.values(), default=1.0)
    speed = speeds.get(name, 1.0)
    if len(speeds) < 2 or fastest <= 0 or all(abs(value - speed) < 0.05 for value in speeds.values()):
        return ""
    slower = sorted((other, value) for other, value in speeds.items() if value < speed - 0.05)
    if not slower:
        return ", %.1fx slower than %s on this job" % (fastest / speed, max(speeds, key=speeds.get)) if speed > 0 else ""
    return ", " + ", ".join("%.1fx as fast as %s" % (speed / value, other) for other, value in slower if value > 0) + " on this job"


def seed_transport_load(backend, facts, host_overloaded):
    start = getattr(backend, "caller_rec", None) or {}
    if start.get("host_load1") is not None:
        sample = start["host_load1"], start["host_ncpu"]
        facts.update(starting_load_fields(sample), host_overload=host_overloaded(*sample, backend.cfg))


def update_transport_load(status, facts, cfg, host_overloaded):
    if status.get("host_load1") is not None:
        try:
            load1, ncpu = float(status["host_load1"]), int(status.get("host_ncpu") or 0) or None
            facts.update(host_load1=round(load1, 2), host_ncpu=ncpu,
                         host_load_max=round(max(load1, facts["host_load_max"] or 0.0), 2))
            facts["host_overload"] = facts["host_overload"] or host_overloaded(load1, ncpu, cfg)
        except (TypeError, ValueError):
            pass


def set_retry_limit(attempt, retry_arg, resource_kind, declared_kind):
    if retry_arg is None:
        attempt["limit"] = 2 if resource_kind in ("test", "typecheck", "lint", "browser") or declared_kind in ("gate", "preland", "release", "hotfix") else 1
    else:
        try:
            attempt["limit"] = int(retry_arg)
            if attempt["limit"] not in (0, 1, 2):
                raise ValueError()
        except ValueError:
            raise SystemExit("[heavy] --retry-infra must be 0, 1, or 2")
    if any(attempt.get(key) for key in ("single_attempt", "slow_host_retried", "ssh_retry")):
        attempt["limit"] = attempt["index"]


def wait_execution_memory(header, linux, linux_memory, execution_memory_ready, log):
    memory_guard_floor = header.get("memory_guard_floor", 0 if header.get("owned_storage") else None)
    if memory_guard_floor is not None:
        announced = False
        previous_swap = None
        policy = header.get("memory_guard_warning_policy")
        while True:
            try:
                if linux:
                    level, free = [int(value) for value in linux_memory()[:2]]
                else:
                    pressure = subprocess.run(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level", "kern.memorystatus_level"], capture_output=True, text=True, timeout=5, check=True)
                    level, free = [int(value) for value in pressure.stdout.split()]
                ready, previous_swap = execution_memory_ready(level, free, memory_guard_floor, policy, previous_swap)
            except (OSError, ValueError, TypeError, OverflowError, subprocess.SubprocessError):
                ready = False
                previous_swap = None
            if ready:
                if announced:
                    log("memory pressure cleared before execution")
                break
            if not announced:
                log("waiting for memory pressure to clear before execution")
                announced = True
            time.sleep(3)


def refuse_gate_start(job, rjson, directory, results, log, cleanup):
    if directory:
        with open(os.path.join(directory, "phase"), "w") as phase_file:
            phase_file.write(GATE_WAIT_PHASE)
    log("host load no longer fits this gate placement; command was not started")
    if cleanup:
        log("docker cleanup: %s" % json.dumps(cleanup()))
    with open(os.path.join(results, job), "w") as stream:
        stream.write("98")
    try:
        os.unlink(rjson)
    except OSError:
        pass
    raise SystemExit(98)
