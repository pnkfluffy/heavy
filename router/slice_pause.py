#!/usr/bin/python3
"""Read cgroup v2 freeze state for agent-run.slice and optionally pause it with a reason and automatic end.

The truth of a pause is always cgroup.events (`frozen 1`), never a flag or note file. An optional JSON note
beside agent-runs.jsonl records the human reason, start time and planned end when this helper freezes the slice;
when the cgroup is not frozen, the note counts for nothing. Python 3.9, standard library only.
"""
from __future__ import annotations

import argparse
from collections.abc import Sequence
import concurrent.futures
from contextlib import suppress
import json
import math
import os
import pwd
import re
import signal
import subprocess
import sys
import time
from typing import NamedTuple, Optional, cast

SLICE = "agent-run.slice"
CGROUP_ROOT = "/sys/fs/cgroup"
PROC_ROOT = "/proc"
NOTE_NAME = "agent-run-pause.json"
RESUME_UNIT = "agent-run-resume"
REASON_MAX = 160
SSH_BIN = "/usr/bin/ssh"
SSH_END_ATTEMPTS = 3
SSH_END_WAIT_S = 1.0
HOST_CHECK_TIMEOUT_S = 5.0
UNIT_S = {"": 1.0, "s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}
DURATION_PART = re.compile(r"(\d+(?:\.\d+)?)([smhd]?)")


class PauseNote(NamedTuple):
    since: Optional[float] = None
    until: Optional[float] = None
    reason: Optional[str] = None
    cgroup: Optional[str] = None
    unit: Optional[str] = None


class PauseState(NamedTuple):
    cgroup: str
    since: Optional[float] = None
    until: Optional[float] = None
    reason: Optional[str] = None


def default_data_dir() -> str:
    env = os.environ.get("AGENT_SHIM_DATA")
    if env:
        return env
    return os.path.join(pwd.getpwuid(os.getuid()).pw_dir, ".local", "share", "compute-router")


def note_path(data_dir: Optional[str] = None) -> str:
    return os.path.join(data_dir or default_data_dir(), NOTE_NAME)


def slice_cgroup(uid: Optional[int] = None, slice_name: str = SLICE) -> str:
    """The systemd user cgroup path of slice_name (e.g. .../agent.slice/agent-run.slice)."""
    user_id = os.getuid() if uid is None else uid
    stem = slice_name[:-6] if slice_name.endswith(".slice") else slice_name
    parts = [part for part in stem.split("-") if part]
    tree = "/".join("-".join(parts[:idx + 1]) + ".slice" for idx in range(len(parts)))
    return f"/user.slice/user-{user_id}.slice/user@{user_id}.service/{tree}"


def cgroup_frozen(cgroup: str, root: Optional[str] = None) -> bool:
    """True iff cgroup's kernel cgroup.events reports `frozen 1`."""
    if not cgroup:
        return False
    events = os.path.join(CGROUP_ROOT if root is None else root, cgroup.lstrip("/"), "cgroup.events")
    with suppress(OSError), open(events, encoding="utf-8", errors="replace") as stream:
        return any(line.strip() == "frozen 1" for line in stream)
    return False


def pid_cgroup(pid: object, pid_start: object = None, proc: Optional[str] = None) -> Optional[str]:
    """The cgroup v2 path of pid from /proc/<pid>/cgroup, checking pid_start when given."""
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return None
    proc_root = PROC_ROOT if proc is None else proc
    if pid_start is not None:
        matched = False
        with suppress(OSError, ValueError, IndexError), open(
            os.path.join(proc_root, str(pid), "stat"), encoding="utf-8", errors="replace"
        ) as stream:
            matched = int(stream.read().rsplit(")", 1)[1].split()[19]) == pid_start
        if not matched:
            return None
    with suppress(OSError), open(
        os.path.join(proc_root, str(pid), "cgroup"), encoding="utf-8", errors="replace"
    ) as stream:
        for line in stream:
            if line.startswith("0::"):
                path = line[3:].strip()
                return path or None
    return None


def run_cgroup(cgroup: object, pid: object = None, pid_start: object = None,
               proc: Optional[str] = None) -> Optional[str]:
    if isinstance(cgroup, str) and cgroup:
        return cgroup
    return pid_cgroup(pid, pid_start, proc)


def run_frozen(cgroup: object, pid: object = None, pid_start: object = None,
               root: Optional[str] = None, proc: Optional[str] = None) -> bool:
    cg = run_cgroup(cgroup, pid, pid_start, proc)
    return bool(cg and cgroup_frozen(cg, root))


def _pos_float(value: object) -> Optional[float]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    num = float(value)
    return num if math.isfinite(num) and num > 0 else None


def _clean_text(value: object) -> Optional[str]:
    if not isinstance(value, str):
        return None
    cleaned = " ".join(value.split())[:REASON_MAX]
    return cleaned or None


def read_note(path: Optional[str] = None) -> Optional[PauseNote]:
    """Read optional pause metadata from path. Never treats the note as proof of a freeze."""
    target = path or note_path()
    with suppress(OSError, ValueError), open(target, encoding="utf-8") as stream:
        raw = cast(object, json.load(stream))
        if not isinstance(raw, dict):
            return None
        row = cast("dict[str, object]", raw)
        return PauseNote(
            since=_pos_float(row.get("since")),
            until=_pos_float(row.get("until")),
            reason=_clean_text(row.get("reason")),
            cgroup=cg if isinstance(cg := row.get("cgroup"), str) and cg else None,
            unit=unit if isinstance(unit := row.get("unit"), str) and unit else None,
        )
    return None


def _note_matches(note: PauseNote, target: str) -> bool:
    if not note.cgroup:
        return True
    base = note.cgroup.rstrip("/")
    return target == base or target.startswith(base + "/")


def pause_state(cgroup: Optional[str] = None, *, note: Optional[str] = None,
                root: Optional[str] = None) -> Optional[PauseState]:
    """Current PauseState when cgroup.events reports `frozen 1`, else None."""
    target = cgroup or slice_cgroup()
    if not cgroup_frozen(target, root):
        return None
    meta = read_note(note)
    if meta and _note_matches(meta, target):
        return PauseState(target, meta.since, meta.until, meta.reason)
    return PauseState(target)


def _hm(stamp: float) -> str:
    return time.strftime("%H:%M", time.localtime(stamp))


def _ts(stamp: Optional[float]) -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S %Z", time.localtime(stamp)) if stamp is not None else "unknown"


def format_pause(state: PauseState, slice_name: str = SLICE) -> str:
    parts: list[str] = []
    if state.since is not None:
        parts.append("since " + _hm(state.since))
    if state.reason:
        parts.append(state.reason)
    if state.until is not None:
        parts.append("until " + _hm(state.until))
    detail = f" ({', '.join(parts)})" if parts else ""
    return f"{slice_name} is paused{detail}"


def format_status(state: Optional[PauseState], slice_name: str = SLICE) -> str:
    if state is None:
        return f"{slice_name} is active"
    return "\n".join((
        f"{slice_name} is paused",
        f"since: {_ts(state.since)}",
        f"reason: {state.reason or 'none'}",
        f"end: {_ts(state.until)}",
    ))


def parse_duration(spec: str) -> float:
    """Parse a positive duration such as '50m', '1h30m', '900', or '45s' into seconds."""
    text = spec.strip().lower()
    if not text:
        raise ValueError("duration must not be empty")
    total, pos = 0.0, 0
    for match in DURATION_PART.finditer(text):
        if match.start() != pos:
            raise ValueError(f"invalid duration: {spec!r}")
        total += float(match.group(1)) * UNIT_S[match.group(2)]
        pos = match.end()
    if pos != len(text) or not math.isfinite(total) or total < 1:
        raise ValueError(f"invalid duration: {spec!r}")
    return total


def _write_note(path: str, payload: dict[str, object]) -> None:
    os.makedirs(os.path.dirname(path) or ".", mode=0o700, exist_ok=True)
    tmp = f"{path}.{os.getpid()}.tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(payload, stream, sort_keys=True)
            stream.write("\n")
        os.replace(tmp, path)
    finally:
        with suppress(OSError):
            os.unlink(tmp)


def _run_ctl(argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(argv, stdin=subprocess.DEVNULL, capture_output=True, text=True)


def _kill_pid(pid: int) -> None:
    with suppress(OSError):
        os.kill(pid, signal.SIGTERM)


def _ssh_options(argv: Sequence[str]) -> tuple[bool, Optional[str], Optional[str]]:
    has_m, cm, cp = False, None, None
    idx = 1
    while idx < len(argv):
        tok = argv[idx]
        if tok == "-M":
            has_m = True
        elif tok == "-o" and idx + 1 < len(argv):
            idx += 1
            key, _, val = argv[idx].partition("=")
            if key.lower() == "controlmaster":
                cm = val.lower()
            elif key.lower() == "controlpath":
                cp = val.lower()
        elif tok.startswith("-o") and len(tok) > 2:
            key, _, val = tok[2:].partition("=")
            if key.lower() == "controlmaster":
                cm = val.lower()
            elif key.lower() == "controlpath":
                cp = val.lower()
        idx += 1
    return has_m, cm, cp


def is_ssh_master(argv: Sequence[str]) -> bool:
    """True for a shared OpenSSH ControlMaster (mux title `ssh: ...` or `ssh` with -M/ControlMaster/ControlPath)."""
    if not argv:
        return False
    if argv[0].startswith("ssh:"):
        return True
    if os.path.basename(argv[0]) != "ssh":
        return False
    has_m, cm, cp = _ssh_options(argv)
    if cm == "no" or cp == "none":
        return False
    return has_m or cm in ("yes", "auto", "ask", "autoask") or bool(cp)


def _cgroup_pids(cgroup: str, root: Optional[str] = None) -> list[int]:
    base = os.path.join(CGROUP_ROOT if root is None else root, cgroup.lstrip("/"))
    if not os.path.isdir(base):
        return []
    pids: set[int] = set()
    for folder, _, files in os.walk(base):
        if "cgroup.procs" not in files:
            continue
        procs_file = os.path.join(folder, "cgroup.procs")
        with suppress(OSError), open(procs_file, encoding="utf-8", errors="replace") as stream:
            for line in stream:
                text = line.strip()
                if text.isdigit() and int(text) > 0:
                    pids.add(int(text))
    return sorted(pids)


def _read_cmdline(pid: int, proc: Optional[str] = None) -> list[str]:
    proc_root = PROC_ROOT if proc is None else proc
    with suppress(OSError), open(os.path.join(proc_root, str(pid), "cmdline"), "rb") as stream:
        return [tok.decode("utf-8", "replace") for tok in stream.read().split(b"\x00") if tok]
    return []


def group_ssh_masters(cgroup: str, *, root: Optional[str] = None, proc: Optional[str] = None) -> list[tuple[int, str]]:
    """Shared SSH ControlMaster processes currently inside cgroup or any descendant group."""
    found: list[tuple[int, str]] = []
    for pid in _cgroup_pids(cgroup, root=root):
        argv = _read_cmdline(pid, proc=proc)
        if is_ssh_master(argv):
            found.append((pid, " ".join(argv)[:140]))
    return found


def end_group_ssh_masters(cgroup: str, *, root: Optional[str] = None, proc: Optional[str] = None) -> bool:
    """End shared SSH masters in cgroup before freezing; return False if any remain."""
    for _ in range(SSH_END_ATTEMPTS):
        found = group_ssh_masters(cgroup, root=root, proc=proc)
        if not found:
            return True
        sys.stderr.write(f"slice_pause: ending SSH master(s) in {cgroup}:\n")
        for pid, text in found:
            sys.stderr.write(f"  {pid} {text}\n")
            _kill_pid(pid)
        time.sleep(SSH_END_WAIT_S)
    if group_ssh_masters(cgroup, root=root, proc=proc):
        sys.stderr.write(f"slice_pause: shared SSH master(s) still in {cgroup}; not paused\n")
        return False
    return True


def mac_hosts() -> list[tuple[str, str]]:
    """Enabled macOS machines from fleet config as (machine_name, ssh_host)."""
    here = os.path.dirname(os.path.realpath(__file__))
    if here not in sys.path:
        sys.path.insert(0, here)
    import fleet_config
    loaded = fleet_config.load()
    return [(m.name, m.ssh_host) for m in sorted(loaded.machines.values(), key=lambda x: (x.priority, x.name))
            if m.enabled and m.platform == "darwin"]


def _probe_host(name: str, ssh_host: str, timeout: float = HOST_CHECK_TIMEOUT_S) -> tuple[str, Optional[str]]:
    ssh_cfg = os.path.join(pwd.getpwuid(os.getuid()).pw_dir, ".ssh", "config")
    cmd = [SSH_BIN]
    if os.path.isfile(ssh_cfg):
        cmd += ["-F", ssh_cfg]
    cmd += [
        "-o", "BatchMode=yes",
        "-o", f"ConnectTimeout={int(timeout)}",
        "-o", "ServerAliveInterval=5",
        "-o", "ServerAliveCountMax=2",
        ssh_host, "true",
    ]
    try:
        res = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=timeout + 3)
    except subprocess.TimeoutExpired:
        return name, f"timed out after {int(timeout + 3)}s"
    except OSError as error:
        return name, str(error)[:120]
    if res.returncode == 0:
        return name, None
    return name, (res.stderr.strip() or f"exit {res.returncode}")[:120]


def check_macs(hosts: Optional[Sequence[tuple[str, str]]] = None) -> list[tuple[str, str]]:
    """Verify every enabled Mac host answers over SSH; return [(name, error)] for any that fail."""
    targets = list(mac_hosts() if hosts is None else hosts)
    if not targets:
        return []
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(targets)) as pool:
        futures = [pool.submit(_probe_host, name, ssh_host) for name, ssh_host in targets]
        results = [future.result() for future in futures]
    return [(name, err) for name, err in results if err is not None]


def _timer_unit(unit: str) -> str:
    safe = re.sub(r"[^a-zA-Z0-9_.-]+", "-", unit.removesuffix(".slice")).strip("-") or "slice"
    return RESUME_UNIT if unit == SLICE else f"{RESUME_UNIT}-{safe}"


def pause_slice(seconds: float, reason: str, *, unit: str = SLICE,
                note: Optional[str] = None, now: Optional[float] = None) -> int:
    """End shared SSH masters in unit, freeze it with an auto-thaw timer, and verify Macs still answer."""
    cg = slice_cgroup(slice_name=unit)
    if not end_group_ssh_masters(cg):
        return 1
    at = time.time() if now is None else now
    until = at + seconds
    target_note = note or note_path()
    timer = _timer_unit(unit)
    _run_ctl(["systemctl", "--user", "stop", timer + ".timer"])
    _run_ctl(["systemctl", "--user", "reset-failed", timer + ".service", timer + ".timer"])
    resume_cmd = [sys.executable, "-B", os.path.realpath(__file__), "resume", "--unit", unit, "--note", target_note]
    sched = _run_ctl([
        "systemd-run", "--user", "--unit", timer, f"--on-active={int(math.ceil(seconds))}s",
        "--timer-property=AccuracySec=1s", "--", *resume_cmd,
    ])
    if sched.returncode != 0:
        sys.stderr.write(f"slice_pause: could not schedule automatic resume: {sched.stderr.strip()}\n")
        return sched.returncode or 1
    _write_note(target_note, {
        "unit": unit, "cgroup": cg, "since": round(at, 3),
        "until": round(until, 3), "reason": _clean_text(reason), "timer": timer + ".timer",
    })
    froze = _run_ctl(["systemctl", "--user", "freeze", unit])
    if froze.returncode != 0:
        _run_ctl(["systemctl", "--user", "stop", timer + ".timer"])
        with suppress(OSError):
            os.unlink(target_note)
        sys.stderr.write(f"slice_pause: could not freeze {unit}: {froze.stderr.strip()}\n")
        return froze.returncode or 1
    failed = check_macs()
    if failed:
        resume_slice(unit=unit, note=target_note)
        detail = ", ".join(f"{name}: {err}" for name, err in failed)
        sys.stderr.write(f"slice_pause: Mac host(s) did not answer after freeze ({detail}); thawed {unit} at once\n")
        return 1
    state = PauseState(cg, at, until, _clean_text(reason))
    print(format_pause(state, unit))
    return 0


def resume_slice(*, unit: str = SLICE, note: Optional[str] = None) -> int:
    """Thaw unit, cancel any pending auto-resume timer, and remove the pause note."""
    target_note = note or note_path()
    timer = _timer_unit(unit)
    thawed = _run_ctl(["systemctl", "--user", "thaw", unit])
    _run_ctl(["systemctl", "--user", "stop", timer + ".timer"])
    with suppress(OSError):
        os.unlink(target_note)
    if thawed.returncode != 0:
        sys.stderr.write(f"slice_pause: could not thaw {unit}: {thawed.stderr.strip()}\n")
        return thawed.returncode or 1
    print(f"{unit} resumed")
    return 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="slice_pause",
        description="Pause or resume agent-run.slice with a reason and automatic end.",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_pause = sub.add_parser("pause", help="Freeze the slice and schedule an automatic thaw.")
    p_pause.add_argument("--for", dest="duration", required=True, help="How long to pause (e.g. 50m, 1h, 1200).")
    p_pause.add_argument("--reason", default="", help="Human reason shown on Factory and by Heavy.")
    p_pause.add_argument("--unit", default=SLICE, help=f"Systemd user slice to freeze (default: {SLICE}).")
    p_pause.add_argument("--note", default=None, help="Override pause metadata file path.")
    p_resume = sub.add_parser("resume", help="Thaw the slice and clear its pause note and timer.")
    p_resume.add_argument("--unit", default=SLICE, help=f"Systemd user slice to thaw (default: {SLICE}).")
    p_resume.add_argument("--note", default=None, help="Override pause metadata file path.")
    p_status = sub.add_parser("status", help="Show the real cgroup freeze state.")
    p_status.add_argument("--unit", default=SLICE, help=f"Systemd user slice to inspect (default: {SLICE}).")
    p_status.add_argument("--note", default=None, help="Override pause metadata file path.")
    p_status.add_argument("--json", action="store_true", dest="as_json", help="Print JSON.")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.cmd == "pause":
        try:
            seconds = parse_duration(str(args.duration))
        except ValueError as error:
            sys.stderr.write(f"slice_pause: {error}\n")
            return 2
        return pause_slice(seconds, str(args.reason), unit=str(args.unit), note=cast("Optional[str]", args.note))
    if args.cmd == "resume":
        return resume_slice(unit=str(args.unit), note=cast("Optional[str]", args.note))
    state = pause_state(slice_cgroup(slice_name=str(args.unit)), note=cast("Optional[str]", args.note))
    if args.as_json:
        out: dict[str, object] = {"unit": str(args.unit), "paused": state is not None}
        if state is not None:
            out.update(cgroup=state.cgroup, since=state.since, until=state.until, end=state.until, reason=state.reason)
        print(json.dumps(out))
    else:
        print(format_status(state, str(args.unit)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
