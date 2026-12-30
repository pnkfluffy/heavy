"""heavy's job record. Job is the placement facts of the job that heavy places (heavy._GATE_JOB). An empty Job means
heavy only reports (status). Job stays a dict: the CIQ client, the admission modules and the remote gate read and
write its keys. heavy reads it through the typed facts below, so a misspelt fact is an AttributeError, not a
silent None. close_row and timing_row are the jobs.log and jobs-timing.log rows of one finished record.
Python 3.9, standard library only."""
from __future__ import annotations

from collections.abc import Mapping, MutableMapping
from typing import Literal, cast

from remote.command_timing import JOB_TIMING_FIELDS

HostFacts = Literal["copyin_avoid", "mem_fp_by_host", "mem_peak_by_host", "reservation_refusals", "router_guards",
                    "storage_base_dirs", "ciq_checked_probes", "ciq_memory_turns", "ciq_placement_turns"]
Record = Mapping[str, object]


class Flag:
    """A fact read as a bool: an absent key is False."""

    def __init__(self, key: str) -> None:
        self.key: str = key

    def __get__(self, job: Job, owner: type[Job]) -> bool:
        return bool(job.get(self.key))


class Text:
    """A fact read as text: an absent key, or a value that is not text, is None."""

    def __init__(self, key: str) -> None:
        self.key: str = key

    def __get__(self, job: Job, owner: type[Job]) -> str | None:
        value = job.get(self.key)
        return value if isinstance(value, str) else None


class Job(dict[str, object]):
    id: Text = Text("job")
    kind: Text = Text("kind")
    task: Text = Text("task")
    node_pin: Text = Text("node_pin")
    dry: Flag = Flag("dry")
    preland: Flag = Flag("preland")
    hotfix: Flag = Flag("hotfix")
    release: Flag = Flag("release")
    seedable: Flag = Flag("seedable")
    needs_docker: Flag = Flag("needs_docker")
    merge_batch_managed: Flag = Flag("merge_batch_managed")
    git_bases: Flag = Flag("git_bases")
    outside_ok: Flag = Flag("outside_ok")
    healthy_host: Flag = Flag("healthy_host")
    strict_pin: Flag = Flag("strict_pin")
    small_copy: Flag = Flag("small_copy")
    shared_services: Flag = Flag("shared_services")
    lane: Flag = Flag("lane")
    no_host_fail: Flag = Flag("no_host_fail")

    def of_host(self, facts: HostFacts, host: str) -> object:
        """The fact of host in one per-host table, or None."""
        table = self.get(facts)
        return cast("Mapping[str, object]", table).get(host) if isinstance(table, dict) else None

    def for_host(self, facts: HostFacts, host: str) -> object:
        """The fact of host in one per-host table, else its "*" fact (every host), when either is set."""
        return self.of_host(facts, host) or self.of_host(facts, "*")

    def overlay_for(self, wt_name: object) -> object:
        """The overlay rule of this job when wt_name is its per-job overlay copy (ovl-...), else None."""
        return self.get("overlay") if str(wt_name or "").startswith("ovl-") else None

    def note_host(self, facts: HostFacts, host: str, value: object) -> None:
        cast("dict[str, object]", self.setdefault(facts, {}))[host] = value

    def has_host(self, facts: HostFacts, host: str) -> bool:
        """True when host is in one per-host table or host list."""
        return host in cast("list[str]", self.get(facts) or ())


TIMING_FIELDS = (
    ("ts", "ts"), ("job", "job"), ("host", "host"), ("kind", "kind"), ("project", "project"), ("job_id", "job_id"),
    ("worker", "worker"), ("class", "class"), ("suite", "suite"), ("preland", "preland"), ("wait_s", "queued_s"),
    ("run_s", "duration_s"), ("sync_s", "sync_s"), ("exit", "exit"), ("reason", "reason"), ("busy", "busy"),
    ("burst", "burst"), ("busy_parts", "busy_parts"), ("seed", "seed"), ("disk_need_gb", "disk_need_gb"),
    ("disk_gb", "disk_gb"), ("cmd", "cmd"), ("task", "task"), ("expected_cost", "expected_cost"),
    ("resources", "resources"), ("placement", "placement"), ("placement_reason", "placement_reason"),
    ("resource_kind", "resource_kind"), ("reservation_cpus", "reservation_cpus"),
    ("cpu_reservation_source", "cpu_reservation_source"))
TIMING_COPIED = ("command_family", "workload", "test_timeout_files", "execution_timeout", "mac_disk_profile",
                 "merge_batch", "test_files", "test_failed_files", "host_load_max", "host_ncpu", "host_overload",
                 *JOB_TIMING_FIELDS)
TIMING_OUTSIDE = ("phases", "machine", "warm", "seed", "resources")
TIMING_PEAK = ("repo", "signature_family", "signature_task_shape", "signature_size", "peak_reservation_cpus",
               "peak_reservation_source", "peak_reservation_samples", "cpu_family_p90", "cpu_family_p90_pooled",
               "vitest_workers", "tiny", "short", "short_kind", "mem_ask_gb", "mem_ask_source",
               "mem_ask_samples")


def close_row(rec: MutableMapping[str, object]) -> None:
    """The defaults of a finished attempt (its class and reason), and a disk reroute named first in the reason."""
    if "attempt" in rec:
        rec.setdefault("attempt_class", "success" if rec.get("exit") == 0 else "command")
        rec.setdefault("attempt_reason", "completed" if rec.get("exit") == 0 else rec.get("warning") or "command failed")
    reason = cast(str, rec.get("reason") or "")
    if rec.get("disk_reroute") and not reason.startswith("disk-reroute"):
        rec["reason"] = f"{rec['disk_reroute']}; {reason}"


def timing_row(rec: Record, plug: str) -> dict[str, object]:
    """The jobs-timing.log row of rec: the fixed fields (None when absent), then the copied fields that rec has.
    The outside-run fields carry the plug name (`<plug>_phases`). TypeError when cmd is not text."""
    row = {name: rec.get(key) for name, key in TIMING_FIELDS}
    row["reason"] = rec.get("reason") or ""
    row["cmd"] = cast(str, rec.get("cmd") or "")[:160]
    copied = (*TIMING_COPIED, *(f"{plug}_{name}" for name in TIMING_OUTSIDE), *TIMING_PEAK)
    row.update((key, rec[key]) for key in copied if key in rec)
    if "signature_repo" in rec:
        row["repo"] = rec["signature_repo"]
    return row
