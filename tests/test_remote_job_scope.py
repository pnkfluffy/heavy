"""The remote runner's side of cancellation: kernel-scope containment, the client lease clock, the reason of a
runner-side kill and supervisor liveness, on the installed runner with real processes."""
import importlib.util
import json
import os
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
import warnings
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "router"))
sys.path.insert(0, str(ROOT / "tests"))
import installed_runner
from remote import job_scope

RUNNER = {}


def setUpModule():
    """One job host for the module: the installed runner in a temporary folder. Requests go through its
    detached_reply; its supervisors and runners are real processes started from the installed file. The jobs of
    every test start here, together, so that the module waits for them once."""
    folder = RUNNER["folder"] = tempfile.mkdtemp(prefix="job-scope-")
    path = os.path.join(folder, "cr_remote.py")
    installed_runner.install(path)
    os.mkdir(os.path.join(folder, "roots"))
    RUNNER["environ"] = mock.patch.dict(os.environ, CR_REMOTE_BASE=os.path.join(folder, "data"),
                                        CR_JOB_ROOT_BASE=os.path.join(folder, "roots"))
    RUNNER["environ"].start()
    spec = importlib.util.spec_from_file_location("installed_cr_remote", path)
    RUNNER["module"] = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(RUNNER["module"])
    RUNNER["module"].ensure_dirs()
    warnings.simplefilter("ignore", ResourceWarning)
    contained = {"job_containment": {"enabled": True}}
    start("cancelled", daemonizing("cancelled"), **contained)
    start("ended", "(%s); sleep 0.5; exit 7" % daemon("ended"), **contained)
    start("uncontained", "exit 3", job_containment={"enabled": False})
    start("orphan", looping("orphan"), lease_s=LEASE_S)
    start("abandoned", daemonizing("abandoned"), owned_storage=True,
          memory_guard_floor=None, **contained)     # owned_storage waits while the host is short of memory
    start("crashed", daemonizing("crashed"), **contained)
    start("crashed-open", looping("crashed-open"), job_containment={"enabled": False})
    start("trapped", "trap 'exit 0' TERM; " + looping("trapped"), **contained)
    RUNNER["orphan_wrote"] = wait_writes("orphan")
    ask("status", "orphan")
    lease = os.path.join(directory("orphan"), "lease")
    RUNNER["orphan_renewed"] = time.time()
    os.utime(lease, (time.time() + 40, time.time() + 40))


def tearDownModule():
    subprocess.run(["pkill", "-9", "-f", RUNNER["folder"]], capture_output=True)
    for record in Path(RUNNER["folder"], "data", "owners").glob("*.json"):
        shutil.rmtree(json.loads(record.read_text()).get("root") or record, ignore_errors=True)
    shutil.rmtree(RUNNER["folder"], ignore_errors=True)
    RUNNER["environ"].stop()


LEASE_S = 2.5


def job_id(name):
    """Job ids name systemd units that outlive this folder, so each run uses its own."""
    return "%s-%d" % (name, os.getpid())


def directory(name):
    return os.path.join(RUNNER["folder"], "data", "jobs", job_id(name) + ".remote")


def ask(action, name, **more):
    return RUNNER["module"].detached_reply(dict(action=action, job=job_id(name), **more))


def start(name, command, **header):
    header = dict({"job_id": job_id(name), "wt_name": "wt-" + name, "manifest_len": 0, "rel_cwd": ".",
                   "no_install": True, "cpus": 1, "argv": ["/bin/sh", "-c", command], "env": {}}, **header)
    return ask("start", name, header=header, manifest="")


def wait(job, state="finished", action="status", timeout=20):
    deadline = time.monotonic() + timeout
    while True:
        reply = ask(action, job)
        if reply["state"] == state or time.monotonic() > deadline:
            return reply
        time.sleep(0.05)


def marker(name):
    return os.path.join(RUNNER["folder"], "marker-" + name)


def writes(name):
    try:
        return len(Path(marker(name)).read_text().split())
    except OSError:
        return 0


def wait_writes(name, count=2, timeout=20):
    deadline = time.monotonic() + timeout
    while writes(name) < count and time.monotonic() < deadline:
        time.sleep(0.05)
    return writes(name) >= count


def still_writing(name, window=0.5):
    before = writes(name)
    time.sleep(window)
    return writes(name) > before


def looping(name):
    return "while :; do echo x >> %s; sleep 0.1; done" % marker(name)


DAEMONIZE = ("import os, sys; os.chdir('/'); os.fork() and os._exit(0); os.setsid(); os.fork() and os._exit(0); "
             "os.execv('/bin/sh', ['/bin/sh', '-c', sys.argv[1]])")


def daemon(name):
    """Double-fork a setsid worker with no tie to the job: cwd /, no open file in the copy, its own session."""
    return "%s </dev/null >/dev/null 2>&1" % shlex.join([sys.executable, "-c", DAEMONIZE, looping(name + "-worker")])


def daemonizing(name):
    return "(%s); %s" % (daemon(name), looping(name))


MAKERS = {"systemd": lambda unit, pid: job_scope.systemd_scope(unit, pid, 5.0), "delegated": job_scope.delegated_scope}


def usable_scopes():
    """The ways this process can make and kill a cgroup v2 scope here, out of MAKERS."""
    usable = set()
    if not sys.platform.startswith("linux"):
        return usable
    for name, make in MAKERS.items():
        child = subprocess.Popen(["/bin/sleep", "30"])
        try:
            scope = job_scope.JobScope("probe", False)
            scope.path = make("crjob-probe-%d-%s.scope" % (os.getpid(), name), child.pid)
            if scope.kill():
                usable.add(name)
        except (OSError, subprocess.SubprocessError):
            pass
        finally:
            child.kill()
            child.wait()
    return usable


SCOPES = usable_scopes()
SCOPE = bool(SCOPES)


class KernelScope(unittest.TestCase):
    @unittest.skipUnless(SCOPE, "no usable cgroup v2 scope for this user")
    def test_cancel_kills_a_setsid_double_fork_and_proves_it_by_the_empty_scope(self):
        self.assertTrue(wait_writes("cancelled-worker"), "the daemonized worker never started")
        reply = wait("cancelled", action="cancel")
        self.assertEqual(reply["state"], "finished", reply)
        self.assertFalse(still_writing("cancelled-worker"), "the setsid worker outlived the cancelled job")
        self.assertFalse(still_writing("cancelled", 0.2))
        self.assertEqual((reply["containment"], reply["group_ended"], reply["exit_reason"]), ("cgroup", True, "cancelled"))
        scope = Path(directory("cancelled"), "scope").read_text()
        self.assertIn("crjob-%s.scope" % job_id("cancelled"), scope)
        self.assertTrue(not os.path.isdir(scope) or not Path(scope, "cgroup.procs").read_text().split())

    @unittest.skipUnless(SCOPE, "no usable cgroup v2 scope for this user")
    def test_a_job_that_ends_by_itself_takes_its_daemon_with_it(self):
        reply = wait("ended")
        self.assertEqual((reply["state"], reply["exit"], reply["containment"]), ("finished", 7, "cgroup"))
        self.assertNotIn("exit_reason", reply)
        self.assertTrue(writes("ended-worker"), "the daemonized worker never started")
        self.assertFalse(still_writing("ended-worker"))

    def test_each_way_to_make_a_scope_holds_a_setsid_double_fork(self):
        for name in sorted(SCOPES):
            with self.subTest(scope=name):
                scope = job_scope.JobScope(job_id("direct-" + name), True, enter=MAKERS[name])
                child = subprocess.Popen(scope.gate(["/bin/sh", "-c", daemonizing("direct-" + name)]),
                                         stdin=scope.stdin, start_new_session=True)
                try:
                    scope.adopt(child, None)
                    self.assertTrue(scope.path, scope.why)
                    self.assertTrue(wait_writes("direct-%s-worker" % name))
                    self.assertTrue(scope.kill())
                    self.assertFalse(still_writing("direct-%s-worker" % name, 0.3))
                    self.assertLess(child.wait(timeout=5), 0)
                    self.assertTrue(scope.kill(), "an emptied scope stays proven")
                finally:
                    if child.poll() is None:
                        child.kill()
                        child.wait()

    def test_a_job_without_containment_reports_nothing_as_seen_gone(self):
        reply = wait("uncontained")
        self.assertEqual((reply["state"], reply["exit"]), ("finished", 3))
        self.assertEqual((reply["containment"], reply["group_ended"]), ("unproven", False))
        self.assertNotIn("exit_reason", reply)

    def test_a_cancel_that_the_command_traps_is_still_not_the_commands_exit(self):
        self.assertTrue(wait_writes("trapped"))
        reply = wait("trapped", action="cancel")
        self.assertEqual((reply["state"], reply["exit"], reply["exit_reason"]), ("finished", 0, "cancelled"))

    @unittest.skipUnless(sys.platform.startswith("linux"), "the gate runs only where a kernel scope can exist")
    def test_the_gate_hands_the_command_its_exact_environment_and_default_signals(self):
        env = {"PATH": "/usr/bin:/bin", "SHLVL": "1", "dotted.name": "a", "npm_config_//registry/:_authToken": "b",
               "dash-name": "c d", "EMPTY": ""}

        def refuse(unit, pid):
            raise OSError("no manager")
        scope = job_scope.JobScope("gated", True, enter=refuse)
        for show in (["/usr/bin/env", "-0"], ["/usr/bin/grep", "SigIgn", "/proc/self/status"], ["/bin/readlink", "/proc/self/fd/0"]):
            with self.subTest(show=show):
                plain = subprocess.run(show, env=env, stdin=subprocess.DEVNULL, capture_output=True)
                child = subprocess.Popen(scope.gate(show), env=env, stdin=scope.stdin, stdout=subprocess.PIPE)
                scope.adopt(child, env)
                gated = child.communicate(timeout=10)[0]
                self.assertEqual((child.returncode, gated), (0, plain.stdout))
                if show[0] == "/usr/bin/env":
                    self.assertIn(b"npm_config_//registry/:_authToken=b\0", gated)
        missing = subprocess.Popen(scope.gate(["/no/such/command"]), env=env, stdin=scope.stdin,
                                   stderr=subprocess.PIPE)
        scope.adopt(missing, env)
        self.assertEqual((missing.wait(timeout=10), b"cannot run /no/such/command" in missing.stderr.read()), (127, True))
        missing.stderr.close()

    def test_a_scope_that_cannot_be_made_runs_the_command_and_claims_nothing(self):
        def refuse(unit, pid):
            raise OSError("no manager")
        with tempfile.TemporaryDirectory() as directory:
            scope = job_scope.JobScope("J4", True, directory, enter=refuse)
            if not scope.gated:
                self.assertIn("no kernel scope", scope.why)
            child = subprocess.Popen(scope.gate(["/bin/sh", "-c", "exit 5"]), stdin=scope.stdin)
            scope.adopt(child, None)
            self.assertEqual(child.wait(timeout=10), 5)
            self.assertIsNone(scope.path)
            self.assertFalse(scope.kill())
            scope.end(lambda: {"ended": []})
            self.assertEqual(job_scope.end_facts(directory, "finished"), {"containment": "unproven", "group_ended": True})
            self.assertEqual(Path(directory, "group").read_text(), str(child.pid))

    def test_processes_left_by_the_sweep_keep_containment_unproven(self):
        with tempfile.TemporaryDirectory() as directory:
            scope = job_scope.JobScope("J5", False, directory)
            scope.end(lambda: {"ended": [1], "left": [1]})
            self.assertEqual(job_scope.end_facts(directory, "finished"), {"containment": "unproven", "group_ended": False})
            self.assertTrue(Path(directory, "containment").read_text().startswith("unproven: "))
            self.assertEqual(job_scope.end_facts(directory, "running"), {})


class Lease(unittest.TestCase):
    def test_a_wall_clock_step_neither_extends_nor_shortens_the_lease(self):
        with tempfile.TemporaryDirectory() as folder:
            lease = Path(folder, "lease")
            lease.touch()
            ticks = [100.0]
            watch = job_scope.LeaseWatch(str(lease), 60, clock=lambda: ticks[0])
            os.utime(lease, (time.time() + 4000, time.time() + 4000))
            ticks[0] = 130.0
            self.assertFalse(watch.expired(), "a renewal stamped in the future is a renewal")
            ticks[0] = 191.0
            self.assertTrue(watch.expired(), "61 s after the last observed renewal, whatever its mtime says")
            os.utime(lease, (time.time() - 9000, time.time() - 9000))
            self.assertFalse(watch.expired(), "a renewal stamped in the past is still a renewal")
            lease.unlink()
            self.assertTrue(watch.expired(), "a missing lease file is an expired lease")

    def test_an_orphan_dies_a_lease_after_its_last_renewal_even_with_a_future_lease_mtime(self):
        """setUpModule renewed the orphan's lease once and then stamped the lease file 40 s into the future, which
        is what a 40 s backward step of the host's wall clock leaves behind."""
        self.assertTrue(RUNNER["orphan_wrote"], "the job was gone before its command wrote")
        ended = os.path.join(directory("orphan"), "exit")
        while not os.path.exists(ended) and time.time() - RUNNER["orphan_renewed"] < LEASE_S + 10:
            time.sleep(0.05)
        self.assertTrue(os.path.exists(ended), "the orphan outlived its lease by the clock step")
        self.assertLess(os.stat(ended).st_mtime - RUNNER["orphan_renewed"], LEASE_S + 5)
        self.assertFalse(still_writing("orphan", 0.3))
        reply = ask("cancel", "orphan")
        self.assertEqual((reply["state"], reply["exit"]), ("finished", 137))
        self.assertEqual(reply["exit_reason"], "lease_expired")

    def test_a_cancel_request_does_not_renew_the_lease(self):
        folder = directory("held")
        os.makedirs(folder)
        Path(folder, "pid").write_text(str(os.getpid()))
        holder = job_scope.hold_supervisor(folder)
        self.addCleanup(holder.close)
        self.assertEqual(ask("status", "held")["state"], "running")
        lease = os.path.join(folder, "lease")
        os.utime(lease, (1000, 1000))
        self.assertEqual(ask("cancel", "held")["state"], "running")
        self.assertEqual(os.stat(lease).st_mtime, 1000)
        self.assertEqual(ask("status", "held")["state"], "running")
        self.assertGreater(os.stat(lease).st_mtime, 1000)


class Supervisor(unittest.TestCase):
    def kill_runner(self, job):
        supervisor = Path(directory(job), "pid").read_text()
        runner = subprocess.run(["pgrep", "-P", supervisor], capture_output=True, text=True).stdout.split()
        self.assertEqual(len(runner), 1, runner)
        os.kill(int(runner[0]), signal.SIGKILL)
        reply = wait(job, timeout=10)
        self.assertEqual((reply["state"], reply["exit"], reply["exit_reason"]), ("finished", 137, "runner_killed"))
        return reply

    def test_a_killed_runner_takes_the_command_group_with_it_and_is_not_the_command_exit(self):
        self.assertTrue(wait_writes("crashed-open"))
        reply = self.kill_runner("crashed-open")
        self.assertFalse(still_writing("crashed-open"), "the command outlived its killed runner")
        self.assertEqual((reply["containment"], reply["group_ended"]), ("unproven", True))

    @unittest.skipUnless(SCOPE, "no usable cgroup v2 scope for this user")
    def test_a_killed_runner_takes_its_scope_with_it(self):
        self.assertTrue(wait_writes("crashed-worker"), "the daemonized worker never started")
        reply = self.kill_runner("crashed")
        self.assertFalse(still_writing("crashed-worker"), "the setsid worker outlived its killed runner")
        self.assertFalse(still_writing("crashed", 0.2))
        self.assertEqual(reply["containment"], "cgroup")

    def test_a_reused_supervisor_pid_does_not_read_as_a_running_job(self):
        folder = directory("reused")
        os.makedirs(folder)
        Path(folder, "pid").write_text(str(os.getpid()))
        self.assertEqual(ask("status", "reused")["state"], "missing")

    def test_a_cancel_after_the_supervisor_and_the_runner_died_ends_what_they_left(self):
        self.assertTrue(wait_writes("abandoned-worker"), "the daemonized worker never started")
        with open(os.path.join(RUNNER["folder"], "data", "owners", job_id("abandoned") + ".json")) as stream:
            owner = json.load(stream)
        os.kill(int(Path(directory("abandoned"), "pid").read_text()), signal.SIGKILL)
        self.assertEqual(wait("abandoned", state="missing", timeout=5)["state"], "missing")
        os.kill(owner["runner_pid"], signal.SIGKILL)
        reply = wait("abandoned", action="cancel", timeout=10)
        self.assertEqual((reply["state"], reply.get("cancellation_confirmed")), ("finished", True))
        self.assertFalse(still_writing("abandoned", 0.3))
        self.assertEqual((reply["containment"], reply["group_ended"]), ("cgroup" if SCOPE else "unproven", True))
        if SCOPE:
            self.assertFalse(still_writing("abandoned-worker"), "the setsid worker outlived the cancel")


if __name__ == "__main__":
    unittest.main()
