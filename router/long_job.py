"""Apply the lane limit to observed command time and report slow host setup."""
import datetime
import json
import math
import os
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from typing import Optional, Protocol, TypedDict, cast, final

from remote import command_timing

LONG_JOB_EXIT = 80
SETUP_NAMES = {
    "copy_in_s": "copy-in",
    "dependency_setup_s": "dependency preparation",
    "service_start_s": "service start",
    "runner_setup_s": "runner preparation",
}
Record = dict[str, object]


Rule = TypedDict("Rule", {"lane": str, "max_run_s": float, "mode": str})


class Backend(Protocol):
    capped_s: Optional[float]


def long_job_message(rule: Rule, enforced: bool) -> str:
    minutes = rule["max_run_s"] / 60.0
    head = ("ended at %g min" % minutes) if enforced else ("has run %g min" % minutes)
    suffix = "; exit %d" % LONG_JOB_EXIT if enforced else ""
    lane, limit = rule["lane"], rule["max_run_s"]
    return (f"[heavy] this {lane}-lane command {head} (lanes.{lane}.max_run_s {limit:g}). "
            "Preserve the release gate and its evidence; ask the CI maintainers to review the measured limit "
            f"before another run{suffix}.\n")


def stderr(line: str) -> None:
    with suppress(OSError, ValueError):
        sys.stderr.write(line)
        sys.stderr.flush()


def _seconds(value: object) -> Optional[float]:
    """A finite number of seconds (an int or a float, not a bool), else None."""
    return value if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) else None


@final
class Watch:
    """rule: a lane limit (heavy.long_job_rule) with mode "warn" or "enforce"; its "allow_long" False ignores
    COMPUTE_LONG. queue_event and cancel may be None."""

    def __init__(self, rule: Optional[Rule], rec: Record, job_id: str, host: str, log_path: str,
                 now_iso: Callable[[], str], queue_event: Optional[Callable[[str, Record], object]],
                 cancel: Optional[Callable[[str], object]] = None) -> None:
        self.rule, self.rec, self.job_id, self.host = rule, rec, job_id, host
        self.log_path, self.now_iso, self.queue_event, self.cancel = log_path, now_iso, queue_event, cancel
        self.reason = ((os.environ.get("COMPUTE_LONG") or "").strip() or None
                       if rule and rule.get("allow_long", True) else None)
        self.fired = self.enforced = self.setup_warned = self.reconnecting = self.sampled = False
        self.command_s = self.remote_command_s = self.reconnect_command_s = self.setup_s = 0.0
        self.controller_phases: dict[str, float] = {}
        self.remote_phases: dict[str, float] = {}
        self.setup_phases: dict[str, float] = {}
        self.event = self.event_at = None

    def pause(self) -> None:
        self.reconnecting = True

    def observe(self, sample: object, check_command: bool = True) -> None:
        if not isinstance(sample, dict):
            return
        fields = cast("Mapping[str, object]", sample)
        self.sampled = True
        seconds = _seconds(fields.get("command_s"))
        if seconds is not None and seconds >= self.remote_command_s:
            delta = seconds - self.remote_command_s
            if self.reconnecting:
                self.reconnect_command_s += delta
            else:
                self.command_s += delta
            self.remote_command_s = seconds
        self.reconnecting = False
        phases = fields.get("setup_phases")
        if isinstance(phases, dict):
            self.remote_phases = {key: phase_s for key, value in cast("Mapping[str, object]", phases).items()
                                  if key in SETUP_NAMES and (phase_s := _seconds(value)) is not None and phase_s >= 0}
        self.update_record()
        if not self.rule:
            return
        self.check_setup(self.rule)
        if check_command and not self.fired and self.command_s >= self.rule["max_run_s"]:
            self.fire(self.rule, bool(fields.get("running", False)))

    def update_record(self) -> None:
        setup = dict(self.controller_phases)
        for name, value in self.remote_phases.items():
            setup[name] = setup.get(name, 0) + value
        self.setup_s = round(sum(setup.values()), 3)
        self.setup_phases = {name: round(value, 3) for name, value in setup.items()}
        self.rec.update(command_s=round(self.command_s, 3), setup_s=self.setup_s, setup_phases=self.setup_phases,
                        reconnect_command_s=round(self.reconnect_command_s, 3))

    def check_setup(self, rule: Rule) -> None:
        if self.setup_warned or self.setup_s <= rule["max_run_s"]:
            return
        phase = max(self.setup_phases, key=lambda name: self.setup_phases[name])
        label, seconds = SETUP_NAMES[phase], self.setup_phases[phase]
        if seconds <= rule["max_run_s"]:
            label, seconds = "host setup (main phase %s)" % label, self.setup_s
        stderr(f"[heavy] {label} took {seconds:g} s on {self.host}; this is the host, not your command\n")
        self.setup_warned = True

    def record(self, rule: Rule, event: str, at: str) -> None:
        row = {key: self.rec.get(key) for key in ("project", "repo", "task", *command_timing.JOB_TIMING_FIELDS)}
        row.update(ts=at, job=self.job_id, host=self.host, ev=event, lane=rule["lane"], limit_s=rule["max_run_s"],
                   mode=rule["mode"], run_s=round(self.command_s, 1), reason=self.reason if self.fired else None,
                   cmd=str(self.rec.get("cmd") or "")[:200])
        with suppress(OSError, TypeError, ValueError), open(self.log_path, "a") as stream:
            stream.write(json.dumps(row) + "\n")

    def fire(self, rule: Rule, running: bool) -> None:
        self.fired = True
        self.enforced = not self.reason and rule["mode"] == "enforce"
        self.event = "long_allowed" if self.reason else "long_enforced" if self.enforced else "long"
        self.event_at = self.now_iso()
        self.record(rule, self.event, self.event_at)
        if self.reason:
            return
        stderr(long_job_message(rule, self.enforced))
        if self.queue_event:
            with suppress(Exception):
                self.queue_event("long", {"job": self.job_id, "host": self.host, "lane": rule["lane"],
                                          "limit_s": rule["max_run_s"], "mode": rule["mode"],
                                          "project": str(self.rec.get("project") or "")[-60:]})
        if self.enforced and running and self.cancel:
            with suppress(Exception):
                self.cancel(self.job_id)

    def stop(self, rc: Optional[int]) -> Optional[int]:
        if self.rule or self.sampled:
            self.update_record()
        if self.rule:
            self.check_setup(self.rule)
            self.rec["long"] = dict(limit_s=self.rule["max_run_s"], mode=self.rule["mode"], fired=self.fired,
                                    enforced=self.enforced, reason=self.reason)
            if self.event or self.setup_warned:
                self.record(self.rule, self.event or "slow_setup", self.event_at or self.now_iso())
        return LONG_JOB_EXIT if self.enforced else rc


def wait_pro_copy(backend: Backend, proc: subprocess.Popen[bytes], cap: Optional[float], state: Mapping[str, int],
                  path: str, warn: Callable[[str], object]) -> int:
    watch = cast("Optional[Watch]", getattr(backend, "long_watch", None))
    started = time.monotonic()
    try:
        while True:
            try:
                code = proc.wait(timeout=1)
            except subprocess.TimeoutExpired:
                if watch:
                    watch.observe(command_timing.command_timing_sample(path))
                if cap and backend.capped_s is None and time.monotonic() - started > float(cap):
                    warn("safety cap: still running after %ds in the Pro copy; stopping it (pro.safety_cap_s)" % cap)
                    backend.capped_s = cap
                    if proc.stdin:
                        with suppress(Exception):
                            proc.stdin.close()
            else:
                if watch:
                    watch.observe(command_timing.command_timing_sample(path, finished=True), check_command=not state["sig"])
                return 128 + state["sig"] if state["sig"] else code
    finally:
        with suppress(OSError):
            os.unlink(path)


def long_report(args: Sequence[str], path: str) -> int:
    day = args[0] if args else datetime.date.today().isoformat()
    rows: dict[object, dict[object, Record]] = {}
    with suppress(OSError), open(path) as stream:
        for line in stream:
            try:
                row = cast(Record, json.loads(line))
            except ValueError:
                continue
            if not str(row.get("ts") or "").startswith(day):
                continue
            key = row.get("repo") or row.get("project") or "?"
            rows.setdefault(key, {})[row.get("job")] = row
    out = [f"long jobs {day} (limit lanes.<lane>.max_run_s)"]
    for key in sorted(rows, key=lambda k: -len(rows[k])):
        items = list(rows[key].values())
        out.append("%s: %d job(s), %d with --long" % (key, len(items), sum(1 for row in items if row.get("reason"))))
        for row in items[:20]:
            command, setup = row.get("command_s"), row.get("setup_s")
            timing = f" [command {command:g} s, setup {setup:g} s]" if command is not None and setup is not None else ""
            host = f" on {row['host']}" if row.get("host") else ""
            reason = f" (reason: {row['reason']})" if row.get("reason") else ""
            out.append(f"  {row.get('job')} {row.get('ev')}{host} {row.get('task') or ''} "
                       + f"{str(row.get('cmd') or '')[:100]}{timing}{reason}")
    print("\n".join(out))
    return 0
