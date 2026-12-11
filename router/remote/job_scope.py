"""Kernel-scope containment, the client lease clock and the end-of-job facts of one remote job."""
import fcntl
import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path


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
LEASE_EXPIRED, CANCELLED, RUNNER_KILLED, RUNNER_ERROR = "lease_expired", "cancelled", "runner_killed", "runner_error"
CONTAINED, GROUP_ENDED = "cgroup", "group"


def embed_job_scope(source):
    if JOB_SCOPE_ANCHOR not in source:
        return source
    return source.replace(JOB_SCOPE_ANCHOR, Path(__file__).read_text() + "\n\n" + JOB_SCOPE_ANCHOR, 1)


def write_fact(directory, name, text):
    temporary = os.path.join(directory, name + ".new")
    with open(temporary, "w") as stream:
        stream.write(text)
    os.replace(temporary, os.path.join(directory, name))


def read_fact(directory, name):
    try:
        with open(os.path.join(directory, name)) as stream:
            return stream.read().strip()
    except OSError:
        return ""


def end_facts(directory, state):
    """What the status reply of a finished job says about its end. `containment` is "cgroup" only when the kernel
    reported the job's scope empty after the kill, else "unproven". `group_ended` is true when the job's process
    groups were seen gone, which a process that left them does not disprove. `exit_reason` is there when the exit
    is not the command's own."""
    if state != "finished":
        return {}
    proof = read_fact(directory, "containment")
    facts = {"containment": CONTAINED if proof == CONTAINED else "unproven",
             "group_ended": proof in (CONTAINED, GROUP_ENDED)}
    reason = read_fact(directory, "stop-reason")
    if reason:
        facts["exit_reason"] = reason
    return facts


def lease_clock():
    """Seconds on a host clock that no wall-clock step moves and that keeps counting while the host sleeps."""
    return time.clock_gettime(getattr(time, "CLOCK_BOOTTIME", time.CLOCK_MONOTONIC))


class LeaseWatch:
    """The client lease of a detached job, timed from the changes this process saw in the lease file.
    A renewal is a change of the file's (mtime, inode); its age is measured on lease_clock, never against the
    wall clock, so a stepped host clock neither shortens nor extends the lease. A missing file is an expired lease."""

    def __init__(self, path, lease_s, clock=lease_clock):
        self.path, self.lease_s, self.clock = path, lease_s, clock
        self.seen = self.signature()
        self.renewed = clock()

    def signature(self):
        try:
            status = os.stat(self.path)
        except OSError:
            return None
        return status.st_mtime_ns, status.st_ino

    def expired(self):
        now, current = self.clock(), self.signature()
        if current is None:
            return True
        if current != self.seen:
            self.seen, self.renewed = current, now
        return now - self.renewed > self.lease_s


def lease_or_cancel(directory, lease_s, poll_s=0.2):
    """Block until the client lease runs out (True, after writing the stop reason) or a cancel marker appears (False)."""
    watch = LeaseWatch(os.path.join(directory, "lease"), lease_s)
    while True:
        if watch.expired():
            write_fact(directory, "stop-reason", LEASE_EXPIRED)
            return True
        if os.path.exists(os.path.join(directory, "cancel")):
            return False
        time.sleep(poll_s)


def own_cgroup(pid="self"):
    with open("/proc/%s/cgroup" % pid) as stream:
        for line in stream:
            if line.startswith("0::"):
                return line[3:].strip()
    raise OSError("no cgroup v2 membership")


def systemd_scope(unit, pid, wait_s):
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


def delegated_scope(unit, pid):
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


def enter_scope(unit, pid, wait_s=5.0):
    """Move pid into a new cgroup v2 scope named unit and return the scope's directory. Raises OSError when no
    scope can be made or the kernel offers no cgroup.kill for it."""
    path = systemd_scope(unit, pid, wait_s) or delegated_scope(unit, pid)
    if not os.path.exists(os.path.join(path, "cgroup.kill")):
        raise OSError("no cgroup.kill in %s" % path)
    return path


def end_groups(groups, wait_s=2.0):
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


class JobScope:
    """One job's command inside its own cgroup, so that the kernel can end it and prove the end.

    `path` is the scope's directory once the command is inside it; without one `why` says what is missing, kill()
    is False and nothing here calls the job contained. A process forked inside the scope stays in it through setsid
    and double forks; only a process that moves itself to another cgroup with the user's own rights leaves it.
    The command starts behind a gate that waits for adopt(), so no child exists before the move. The gate execs the
    command with exactly the environment adopt() sends and the default signal dispositions."""

    def __init__(self, job, enabled, directory=None, enter=enter_scope):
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
    def recorded(cls, directory):
        """The scope that the runner of a detached job recorded in its job folder."""
        scope = cls(os.path.basename(directory), False, directory)
        scope.path = read_fact(directory, "scope") or None
        return scope

    @property
    def stdin(self):
        return subprocess.PIPE if self.gated else subprocess.DEVNULL

    def gate(self, argv):
        return [sys.executable, "-I", "-S", "-c", GATE, *argv] if self.gated else argv

    def note(self, name, text):
        if self.directory:
            try:
                write_fact(self.directory, name, text)
            except OSError:
                pass

    def adopt(self, process, env):
        """Record the command's process group, move the gated command into its scope and let it start."""
        self.note("group", str(process.pid))
        if not self.gated:
            return
        try:
            self.path = self.enter(self.unit, process.pid)
            self.note("scope", self.path)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            self.path, self.why = None, "no cgroup scope: %s" % error
        try:
            process.stdin.write(json.dumps(dict(os.environ) if env is None else env).encode() + b"\n")
            process.stdin.close()
        except OSError:
            pass

    def cancelled(self):
        self.note("stop-reason", CANCELLED)

    def kill(self, wait_s=5.0):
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
        try:
            if os.path.dirname(self.path) == CGROUP_ROOT + own_cgroup():
                for folder, _, _ in os.walk(self.path, topdown=False):
                    os.rmdir(folder)
        except OSError:
            pass
        return True

    def end(self, sweep):
        """End the scope, then run the caller's process sweep, and leave the containment fact for status replies:
        "cgroup" when the scope was emptied and the sweep left nothing, "group" when only the sweep says so."""
        emptied = self.kill()
        swept = sweep()
        clean = not swept.get("error") and not swept.get("left")
        self.note("containment", CONTAINED if emptied and clean else GROUP_ENDED if clean
                  else "unproven: %s" % (self.why or "processes left after the kill"))
        return swept


def runner_failed(directory):
    """The runner's own end on an error of Heavy (not of the command): the stop reason says so to the caller."""
    if not read_fact(directory, "stop-reason"):
        write_fact(directory, "stop-reason", RUNNER_ERROR)


def runner_ended(directory, runner, status):
    """The supervisor's step between its runner's end and the exit file. A runner that was killed, or that failed
    on an error of Heavy (runner_failed), did not end the job itself, so the recorded scope and the process groups of
    the runner and of the command are killed here. A killed runner's death becomes the stop reason. The containment
    fact then says what was seen gone."""
    try:
        emptied = JobScope.recorded(directory).kill()
        if status >= 0 and read_fact(directory, "stop-reason") != RUNNER_ERROR:
            return
        if not read_fact(directory, "stop-reason"):
            write_fact(directory, "stop-reason", RUNNER_KILLED)
        gone = end_groups([runner] + [int(group) for group in read_fact(directory, "group").split()])
        write_fact(directory, "containment", CONTAINED if emptied and gone else GROUP_ENDED if gone
                   else "unproven: process groups left after the runner ended")
    except (OSError, ValueError):
        pass


def hold_supervisor(directory):
    """Taken by the supervisor for its whole life: the kernel drops this lock when the process ends, so a reused
    process ID never reads as a live supervisor."""
    stream = open(os.path.join(directory, "alive"), "a")
    fcntl.flock(stream, fcntl.LOCK_EX)
    return stream


def supervisor_alive(directory):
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
