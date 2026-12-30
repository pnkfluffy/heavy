"""Capture the submitter and its worker identity before Heavy places the run."""
from __future__ import annotations

import os
import re
import subprocess
import sys
from collections.abc import Mapping, Sequence

from site_names import T

Process = tuple[int, int, bool]


def own_cgroup() -> str | None:
    try:
        with open("/proc/self/cgroup") as stream:
            return next((line[3:].strip() for line in stream if line.startswith("0::")), None)
    except OSError:
        return None


def _worker_identity(cgroup: Sequence[str]) -> dict[str, str | int]:
    try:
        prefix = re.escape(T("{agent}"))
    except (OSError, ValueError):
        return {}
    pattern = re.compile(prefix + r"-w([0-9]+)-j([0-9]+)-[0-9a-f]{8}\.scope")
    for unit in reversed(cgroup):
        if match := pattern.fullmatch(unit):
            return dict(caller_scope=unit, caller_worker=int(match[1]), caller_task=int(match[2]))
    return {}


def _command_output(argv: Sequence[str]) -> str:
    try:
        return subprocess.check_output(argv, stderr=subprocess.DEVNULL, text=True, errors="replace", timeout=1)
    except (OSError, subprocess.SubprocessError):
        return ""


def this_process() -> Process:
    """(process ID, parent process ID, whether stdin, stdout or stderr is a terminal): what caller_identity() reads
    of the process it names."""
    return os.getpid(), os.getppid(), any(os.isatty(fd) for fd in (0, 1, 2))


def _darwin_origin(own: int, caller: int, tty: bool) -> str | None:
    parents: dict[str, tuple[str, str]] = {}
    for line in _command_output(["/bin/ps", "-axww", "-o", "pid=,ppid=,comm="]).splitlines():
        if len(fields := line.split(None, 2)) == 3:
            pid, parent, command = fields
            parents[pid] = parent, os.path.basename(command)
    pid = str(caller)
    command = parents.get(pid, ("", ""))[1]
    shells = {"bash", "dash", "fish", "ksh", "sh", "tcsh", "zsh"}
    if tty and (not command or command.lstrip("-") in shells):
        return "shell"
    labels: dict[str, str] = {}
    for line in _command_output(["/bin/launchctl", "list"]).splitlines():
        if len(fields := line.split()) == 3 and fields[0].isdigit() and not re.match(r"0x[0-9a-f]+\.anonymous\.", fields[2]):
            labels[fields[0]] = fields[2]
    if str(own) in labels:
        return labels[str(own)]
    seen = {"1"}
    while pid in parents and pid not in seen:
        if pid in labels:
            return labels[pid]
        seen.add(pid)
        pid = parents[pid][0]
    return command or None


def gate_repo(env: Mapping[str, str]) -> str | None:
    slug = env.get("HEAVY_GATE_REPO", "")
    return slug if re.fullmatch(r"[a-zA-Z0-9_.-]+/[a-zA-Z0-9_.-]+", slug) else None


def _origin(cgroup: Sequence[str], env: Mapping[str, str], process: Process) -> str:
    project = env.get("LAND_PROJECT", "")
    if re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", project):
        return "land-" + project
    if gate_repo(env):
        return "cr-pr-gate"
    darwin = sys.platform == "darwin"
    if darwin:
        if origin := _darwin_origin(*process):
            return origin
    else:
        for unit in reversed(cgroup):
            if unit.endswith((".service", ".scope")) and not re.fullmatch(r"user@\d+\.service", unit):
                return "shell" if process[2] and re.fullmatch(r"session-\d+\.scope", unit) else unit
    if env.get("HEAVY_LAND"):
        return "land"
    return "shell" if not darwin and process[2] else "unknown"


def caller_identity(process: Process | None = None) -> dict[str, str | int]:
    """process: this_process() of the process to name, default this one. The cgroup is read here, so a caller
    that passes another process's must share its cgroup."""
    cgroup = (own_cgroup() or "").split("/")
    return dict(caller_origin=_origin(cgroup, os.environ, process or this_process()), **_worker_identity(cgroup))
