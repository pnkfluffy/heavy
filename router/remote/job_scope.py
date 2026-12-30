"""Kernel-scope containment, the client lease clock, held status replies and the end-of-job facts of one remote job."""
import fcntl
import json
import os
import re
import signal
import subprocess
import sys
import time
from collections.abc import Iterable, Mapping
from contextlib import suppress
from pathlib import Path
from typing import IO, Callable, Optional, TextIO, Union, cast, final


JOB_SCOPE_ANCHOR = 'if "JobScope" not in globals():'
CGROUP_ROOT = "/sys/fs/cgroup"
GATE = """import json, os, signal, sys
line = sys.stdin.buffer.readline()
if not line.endswith(b"\\n"):
    os._exit(125)
for name in ("SIGPIPE", "SIGXFZ", "SIGXFSZ"):
    if hasattr(signal, name):
        signal.signal(getattr(signal, name), signal.SIG_DFL)
os.dup2(os.open(os.devnull, os.O_RDONLY), 0)
try:
    os.execvpe(sys.argv[1], sys.argv[1:], json.loads(line))
except OSError as error:
    sys.stderr.write("heavy: cannot run %s: %s\\n" % (sys.argv[1], error))
    os._exit(127)
"""
LEASE_EXPIRED, CANCELLED, RUNNER_KILLED = "lease_expired", "cancelled", "runner_killed"
RUNNER_ERROR = "runner_error"
CONTAINED, GROUP_ENDED = "cgroup", "group"


def embed_job_scope(source: str) -> str:
    if JOB_SCOPE_ANCHOR not in source:
        return source
    return source.replace(JOB_SCOPE_ANCHOR, Path(__file__).read_text() + "\n\n" + JOB_SCOPE_ANCHOR, 1)


def write_fact(directory: str, name: str, text: str) -> None:
    temporary = os.path.join(directory, name + ".new")
    with open(temporary, "w") as stream:
        stream.write(text)
    os.replace(temporary, os.path.join(directory, name))


def read_fact(directory: str, name: str) -> str:
    try:
        with open(os.path.join(directory, name)) as stream:
            return stream.read().strip()
    except OSError:
        return ""


def end_facts(directory: str, state: object) -> dict[str, object]:
    """What the status reply of a finished job says about its end. `containment` is "cgroup" only when the kernel
    reported the job's scope empty after the kill, else "unproven". `group_ended` is true when the job's process
    groups were seen gone, which a process that left them does not disprove. `exit_reason` is there when the exit
    is not the command's own."""
    if state != "finished":
        return {}
    proof = read_fact(directory, "containment")
    facts: dict[str, object] = {"containment": CONTAINED if proof == CONTAINED else "unproven",
             "group_ended": proof in (CONTAINED, GROUP_ENDED)}
    if reason := read_fact(directory, "stop-reason"):
        facts["exit_reason"] = reason
    return facts


def lease_clock() -> float:
    """Seconds on a host clock that no wall-clock step moves and that keeps counting while the host sleeps."""
    return time.clock_gettime(cast(int, getattr(time, "CLOCK_BOOTTIME", time.CLOCK_MONOTONIC)))


@final
class LeaseWatch:
    """The client lease of a detached job, timed from the changes this process saw in the lease file.
    A renewal is a change of the file's (mtime, inode); its age is measured on lease_clock, never against the
    wall clock, so a stepped host clock neither shortens nor extends the lease. A missing file is an expired lease."""

    def __init__(self, path: str, lease_s: float, clock: Callable[[], float] = lease_clock) -> None:
        self.path, self.lease_s, self.clock = path, lease_s, clock
        self.seen = self.signature()
        self.renewed = clock()

    def signature(self) -> Optional[tuple[int, int]]:
        with suppress(OSError):
            status = os.stat(self.path)
            return status.st_mtime_ns, status.st_ino
        return None

    def expired(self) -> bool:
        now, current = self.clock(), self.signature()
        if current is None:
            return True
        if current != self.seen:
            self.seen, self.renewed = current, now
        return now - self.renewed > self.lease_s


def lease_or_cancel(directory: str, lease_s: float, poll_s: float = 0.2) -> bool:
    """Block until the client lease runs out (True, after writing the stop reason) or a cancel marker appears (False)."""
    watch = LeaseWatch(os.path.join(directory, "lease"), lease_s)
    while True:
        if watch.expired():
            write_fact(directory, "stop-reason", LEASE_EXPIRED)
            return True
        if os.path.exists(os.path.join(directory, "cancel")):
            return False
        time.sleep(poll_s)


def own_cgroup(pid: Union[int, str] = "self") -> str:
    with open("/proc/%s/cgroup" % pid) as stream:
        for line in stream:
            if line.startswith("0::"):
                return line[3:].strip()
    raise OSError("no cgroup v2 membership")


def systemd_scope(unit: str, pid: int, wait_s: float) -> Optional[str]:
    """A transient scope of this user's systemd manager around pid. -> its cgroup directory, or None when there is
    no manager to ask or it refused. Raises OSError when the manager took the request and the scope did not show in
    wait_s: it may still come, so the caller must not put pid anywhere else."""
    runtime = os.environ.get("XDG_RUNTIME_DIR") or "/run/user/%d" % os.getuid()
    if not os.environ.get("DBUS_SESSION_BUS_ADDRESS") and not os.path.exists(os.path.join(runtime, "bus")):
        return None
    deadline = time.monotonic() + wait_s
    try:
        asked = subprocess.run(
            ["busctl", "--user", "call", "org.freedesktop.systemd1", "/org/freedesktop/systemd1",
             "org.freedesktop.systemd1.Manager", "StartTransientUnit", "ssa(sv)a(sa(sv))", unit, "fail",
             "2", "PIDs", "au", "1", str(pid), "CollectMode", "s", "inactive-or-failed", "0"],
            env=dict(os.environ, XDG_RUNTIME_DIR=runtime), stdin=subprocess.DEVNULL, capture_output=True, timeout=wait_s)
    except FileNotFoundError:
        return None
    if asked.returncode:
        return None
    while time.monotonic() < deadline:
        cgroup = own_cgroup(pid)
        if cgroup.endswith("/" + unit):
            return CGROUP_ROOT + cgroup
        time.sleep(0.005)
    raise OSError("the user manager made no scope in %.0f s" % wait_s)


def delegated_scope(unit: str, pid: int) -> str:
    """A child of this process's own cgroup around pid, where that cgroup is delegated to the user."""
    path = os.path.join(CGROUP_ROOT + own_cgroup(), unit)
    os.mkdir(path)
    try:
        with open(os.path.join(path, "cgroup.procs"), "w") as stream:
            stream.write(str(pid))
    except OSError:
        os.rmdir(path)
        raise
    return path


def enter_scope(unit: str, pid: int, wait_s: float = 5.0) -> str:
    """Move pid into a new cgroup v2 scope named unit and return the scope's directory. Raises OSError when no
    scope can be made or the kernel offers no cgroup.kill for it."""
    path = systemd_scope(unit, pid, wait_s) or delegated_scope(unit, pid)
    if not os.path.exists(os.path.join(path, "cgroup.kill")):
        raise OSError("no cgroup.kill in %s" % path)
    return path


def end_groups(groups: Iterable[int], wait_s: float = 2.0) -> bool:
    """SIGKILL each process group until none has a member. False when one still has after wait_s."""
    deadline = time.monotonic() + wait_s
    while True:
        left = False
        for group in groups:
            try:
                os.killpg(group, signal.SIGKILL)
                left = True
            except ProcessLookupError:
                pass
            except OSError:
                left = True
        if not left:
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.05)


@final
class JobScope:
    """One job's command inside its own cgroup, so that the kernel can end it and prove the end.

    `path` is the scope's directory once the command is inside it; without one `why` says what is missing, kill()
    is False and nothing here calls the job contained. A process forked inside the scope stays in it through setsid
    and double forks; only a process that moves itself to another cgroup with the user's own rights leaves it.
    The command starts behind a gate that waits for adopt(), so no child exists before the move. The gate execs the
    command with exactly the environment adopt() sends and the default signal dispositions."""

    def __init__(self, job: object, enabled: object, directory: Optional[str] = None, enter: Callable[[str, int], str] = enter_scope) -> None:
        self.unit = "crjob-%s.scope" % re.sub(r"[^A-Za-z0-9_.-]", "_", str(job))
        self.directory, self.enter, self.path = directory, enter, None
        if not enabled:
            self.why = "job containment is off"
        elif not sys.platform.startswith("linux"):
            self.why = "no kernel scope on %s" % sys.platform
        else:
            self.why = None
        self.gated = self.why is None

    @classmethod
    def recorded(cls, directory: str) -> "JobScope":
        """The scope that the runner of a detached job recorded in its job folder."""
        scope = cls(os.path.basename(directory), False, directory)
        scope.path = read_fact(directory, "scope") or None
        return scope

    @property
    def stdin(self) -> int:
        return subprocess.PIPE if self.gated else subprocess.DEVNULL

    def gate(self, argv: list[str]) -> list[str]:
        return [sys.executable, "-I", "-S", "-c", GATE, *argv] if self.gated else argv

    def note(self, name: str, text: str) -> None:
        if self.directory:
            with suppress(OSError):
                write_fact(self.directory, name, text)

    def adopt(self, process: "subprocess.Popen[bytes]", env: Optional[Mapping[str, str]]) -> None:
        """Record the command's process group, move the gated command into its scope and let it start."""
        self.note("group", str(process.pid))
        if not self.gated:
            return
        try:
            self.path = self.enter(self.unit, process.pid)
            self.note("scope", self.path)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            self.path, self.why = None, "no cgroup scope: %s" % error
        stdin = cast(IO[bytes], process.stdin)
        with suppress(OSError):
            stdin.write(json.dumps(dict(os.environ) if env is None else env).encode() + b"\n")
            stdin.close()

    def cancelled(self) -> None:
        self.note("stop-reason", CANCELLED)

    def kill(self, wait_s: float = 5.0) -> bool:
        """Kill every process in the scope and below it. True only when the kernel then reports the scope
        unpopulated, or the emptied scope is gone."""
        if not self.path:
            return False
        deadline = time.monotonic() + wait_s
        try:
            with open(os.path.join(self.path, "cgroup.kill"), "w") as stream:
                stream.write("1")
            while True:
                with open(os.path.join(self.path, "cgroup.events")) as stream:
                    if "populated 0" in stream.read().splitlines():
                        break
                if time.monotonic() >= deadline:
                    return False
                time.sleep(0.02)
        except FileNotFoundError:
            return not os.path.isdir(self.path)
        except OSError:
            return False
        with suppress(OSError):
            if os.path.dirname(self.path) == CGROUP_ROOT + own_cgroup():
                for folder, _, _ in os.walk(self.path, topdown=False):
                    os.rmdir(folder)
        return True

    def end(self, sweep: Callable[[], Mapping[str, object]]) -> Mapping[str, object]:
        """End the scope, then run the caller's process sweep, and leave the containment fact for status replies:
        "cgroup" when the scope was emptied and the sweep left nothing, "group" when only the sweep says so."""
        emptied = self.kill()
        swept = sweep()
        clean = not swept.get("error") and not swept.get("left")
        self.note("containment", CONTAINED if emptied and clean else GROUP_ENDED if clean
                  else "unproven: %s" % (self.why or "processes left after the kill"))
        return swept


def runner_failed(directory: str) -> None:
    if not read_fact(directory, "stop-reason"):
        write_fact(directory, "stop-reason", RUNNER_ERROR)


def runner_ended(directory: str, runner: int, status: int) -> None:
    """Before publishing an exit, end any groups left by a killed or failed runner."""
    with suppress(OSError, ValueError):
        emptied = JobScope.recorded(directory).kill()
        if status >= 0 and read_fact(directory, "stop-reason") != RUNNER_ERROR:
            return
        if not read_fact(directory, "stop-reason"):
            write_fact(directory, "stop-reason", RUNNER_KILLED)
        gone = end_groups([runner] + [int(group) for group in read_fact(directory, "group").split()])
        write_fact(directory, "containment", CONTAINED if emptied and gone else GROUP_ENDED if gone
                   else "unproven: process groups left after the runner was killed" if status < 0
                   else "unproven: process groups left after the runner failed")


def hold_supervisor(directory: str) -> TextIO:
    """Taken by the supervisor for its whole life: the kernel drops this lock when the process ends, so a reused
    process ID never reads as a live supervisor."""
    stream = open(os.path.join(directory, "alive"), "a")
    fcntl.flock(stream, fcntl.LOCK_EX)
    return stream


def supervisor_alive(directory: str) -> bool:
    """True while the supervisor that wrote its pid here holds its lock. Read this before the exit file: a
    supervisor seen alive that ends afterwards has written its exit."""
    if not os.path.exists(os.path.join(directory, "pid")):
        return False
    with open(os.path.join(directory, "alive"), "a") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
    return False


HOLD_POLL_S, HOLD_OUTPUT_S, HOLD_SETTLE_S, HOLD_MAX_S = 0.02, 1.0, 0.25, 30.0
CHUNK_BYTES = 256 * 1024


def disk_probe_reply(request: Mapping[str, object]) -> dict[str, object]:
    """Run the client's disk probe command here, so its reading rides on a reply the client already waits for.
    Only a successful run is sent; without one the client probes over SSH as before."""
    if not isinstance(command := request.get("disk_probe"), str) or not command:
        return {}
    try:
        done = subprocess.run(["/bin/sh", "-c", command], stdin=subprocess.DEVNULL, capture_output=True,
                              text=True, timeout=10)
    except (OSError, subprocess.SubprocessError):
        return {}
    if done.returncode:
        return {}
    return {"disk_probe": {"returncode": 0, "stdout": done.stdout[-4096:], "stderr": done.stderr[-1024:]}}


def hold_marks(directory: str, wake_phase: object) -> tuple[bool, str, bool, bool]:
    """The facts a client acts on as soon as they change: reaching wake_phase, a nested request and the hung marks."""
    return (bool(wake_phase) and read_fact(directory, "phase") == wake_phase, read_fact(directory, "nested-heavy/active"),
            os.path.exists(os.path.join(directory, "hung-warning")), os.path.exists(os.path.join(directory, "hung-event")))


def hold_until_change(directory: str, offset: int, wait_s: float, wake_phase: object = None, marks: Optional[tuple[bool, str, bool, bool]] = None) -> None:
    """Return when the job has an exit, its supervisor is gone, its log grew past `offset`, a hold mark changed, or
    after wait_s. New output waits HOLD_OUTPUT_S from the start of the hold and HOLD_SETTLE_S from when it was seen,
    so a chatty job gets one reply a second and a last line just before the exit comes with the exit."""
    started, seen = time.monotonic(), None
    deadline, marks = started + wait_s, hold_marks(directory, wake_phase) if marks is None else marks
    while True:
        if os.path.exists(os.path.join(directory, "exit")) or (
                os.path.exists(os.path.join(directory, "pid")) and not supervisor_alive(directory)):
            return
        try:
            grown = os.stat(os.path.join(directory, "log")).st_size - offset
        except OSError:
            grown = 0
        now = time.monotonic()
        seen = seen if seen is not None or grown <= 0 else now
        if seen is not None and (min(now - started - HOLD_OUTPUT_S, now - seen - HOLD_SETTLE_S) >= 0
                                 or grown >= CHUNK_BYTES):
            return
        if now >= deadline or hold_marks(directory, wake_phase) != marks:
            return
        time.sleep(min(HOLD_POLL_S, deadline - now))


def stream_proofs(reply_to: Callable[[Mapping[str, object]], dict[str, object]]) -> None:
    """Exit on stalled pipe I/O, even a partial line. Leave the alarm off while holding collection locks."""
    signal.signal(signal.SIGALRM, signal.SIG_DFL)
    while True:
        signal.alarm(30)
        line = sys.stdin.readline()
        if not line.endswith("\n"):
            return
        request = json.loads(line)
        if request["action"] not in ("proof_list", "proof_read"):
            raise ValueError("expected a proof request")
        signal.alarm(0)
        reply = reply_to(request)
        signal.alarm(30)
        print(json.dumps(reply), flush=True)
        del reply


def held_reply(request: Mapping[str, object], reply_to: Callable[[Mapping[str, object]], dict[str, object]], directory_of: Callable[[str], str], base: str) -> dict[str, object]:
    """Answer a detached request through reply_to. A start or status request with `wait_s` on a running job is held
    (hold_until_change) and then answered from its offset; the reply's `wait_s` is the time held and tells the client
    that this runner holds. A finished reply to a request with `collect` adds the job's resources and disk probe."""
    wait_s = request.get("wait_s")
    if request.get("action") not in ("start", "status") or type(wait_s) not in (int, float):
        return reply_to(request)
    started = time.monotonic()
    job = cast(str, request.get("job") or cast("Mapping[str, object]", request["header"])["job_id"])
    marks = hold_marks(directory_of(job), request.get("wake_phase"))
    reply = reply_to(request)
    if reply.get("state") in ("starting", "running") and not reply.get("more"):
        offset = cast(int, request.get("offset", 0))
        hold_until_change(directory_of(job), offset, min(max(0.0, cast(float, wait_s)), HOLD_MAX_S), request.get("wake_phase"), marks)
        reply = reply_to(dict(action="status", job=job, offset=offset))
    reply["wait_s"] = round(time.monotonic() - started, 3)
    if reply.get("state") == "finished" and not reply.get("more") and isinstance(collect := request.get("collect"), dict):
        reply.update(disk_probe_reply(cast("dict[str, object]", collect)))
        with suppress(OSError, ValueError), open(os.path.join(base, "results", job + ".resources.json")) as stream:
            reply["resources"] = json.load(stream)
    return reply
