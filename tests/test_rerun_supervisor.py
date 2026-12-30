"""the rerun supervisor as real processes. The caller (rerun.spawn) starts the real supervisor
(rerun.supervisor_main); the rerun's heavy client is a stand-in process that takes a host, runs and ends as each
test says, and calls the real rerun.watch_supervisor like heavy.main does. The supervisor's cancel_remote is
recorded, not run. PATH shims for ssh, scp, sftp and rsync fail the test on any transport call."""
import glob
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest

ROUTER = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "router")
sys.path.insert(0, ROUTER)
import rerun  # noqa: E402

CLIENT = r'''
import json, os, signal, sys, time
sys.path.insert(0, os.environ["ROUTER"])
import rerun
rerun.watch_supervisor(os.environ)
signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
with open(os.environ["CLIENT_PID"] + ".new", "w") as stream:
    stream.write(str(os.getpid()))
os.replace(os.environ["CLIENT_PID"] + ".new", os.environ["CLIENT_PID"])
path = os.environ["HEAVY_ATTEMPT_FILE"]
rerun.io_state.write_json(path, {"schema": 1, "job": "R1", "host": None})
time.sleep(float(os.environ["HOST_AFTER"]))
while os.environ.get("GATE") and not os.path.exists(os.environ["GATE"]):
    time.sleep(0.01)
if os.environ.get("NEED_TREE") and not os.path.isdir(os.environ["NEED_TREE"]):
    sys.exit(1)                    # heavy cannot sync a folder that is gone
json.dump({"job": "R1", "host": "mac-b"}, open(path, "w"))
time.sleep(float(os.environ["RUN"]))
if "TREE" in os.environ:
    row = {"job": "R1", "host": "mac-b", "exit": 0, "command_exit": 0, "command_ended": True, "attempt_class": "success"}
    if os.environ["TREE"]:
        row["tree"] = {"id": os.environ["TREE"]}
    with open(os.environ["JOBS"], "a") as stream:
        stream.write(json.dumps(row) + "\n")
if os.environ["RESULT"]:
    with open(os.environ["RESULTS"], "w") as stream:
        stream.write(json.dumps({"job": "R1", "file": "tests/b.test.mjs", "outcome": os.environ["RESULT"]}) + "\n")
json.dump({"job": "R1", "host": "mac-b", "terminal": True, "exit": int(os.environ["EXIT"]), "command_s": 0.1}, open(path, "w"))
'''
SUPERVISOR = r'''
import sys
sys.path.insert(0, %r)
import rerun
rerun.cancel_remote = lambda host, job: open(%r, "a").write("%%s %%s\n" %% (host, job))
run_child = rerun.run_child
rerun.run_child = lambda *a, **k: run_child(*a, **dict(k, poll_s=0.05))
sys.exit(rerun.supervisor_main())
'''


def read_pid(path):
    with open(path) as stream:
        return int(stream.read())


def alive(pid):
    state = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    return bool(state) and not state.startswith("Z")


class Supervisor(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.mkdtemp(prefix="rerun-supervisor-")
        self.addCleanup(subprocess.run, ["rm", "-rf", self.folder])
        shims = os.path.join(self.folder, "shims")
        os.makedirs(shims)
        self.transport = os.path.join(self.folder, "transport-calls")
        for name in ("ssh", "scp", "sftp", "rsync"):
            with open(os.path.join(shims, name), "w") as stream:
                stream.write('#!/bin/sh\necho "%s $*" >> %s\nexit 1\n' % (name, self.transport))
            os.chmod(os.path.join(shims, name), 0o755)
        self.cancels = os.path.join(self.folder, "cancels")
        self.client_pid = os.path.join(self.folder, "client.pid")
        self.env = dict(os.environ, PATH=shims + os.pathsep + os.environ.get("PATH", ""), ROUTER=ROUTER,
                        CLIENT_PID=self.client_pid, HOST_AFTER="0", RUN="0", EXIT="0", RESULT="pass",
                        JOBS=os.path.join(self.folder, "jobs.log"))
        self.env.pop("HEAVY_RERUN", None)
        self.children = []

    def tearDown(self):
        for child in self.children:
            if child.poll() is None:
                child.kill()
                child.wait()
            for stream in (child.stdin, child.stdout):
                if stream and not stream.closed:
                    stream.close()
        if os.path.exists(self.client_pid):
            try:
                os.kill(read_pid(self.client_pid), signal.SIGKILL)
            except (OSError, ValueError):
                pass
        if os.path.exists(self.transport):
            with open(self.transport) as stream:
                self.fail("a transport call: " + stream.read()[:600])

    def spec(self, deadline_s=20.0, mode="shadow"):
        first = rerun.First(job="J1", host="mac-a", exit=1, argv=("node", "--test", "tests/b.test.mjs"), kind="test",
                            lane="batch", project="proj-a", wall_s=1.0, infra=False, mac=True)
        plan = rerun.Plan(units=(rerun.Unit("tests/b.test.mjs", "node-test", None),), argv=["node", "--test", "tests/b.test.mjs"],
                          env={}, avoid="mac-a", budget_s=1.0, wait_s=1.0, deadline_s=deadline_s, narrowed=True, mac_only=True)
        return {"first": rerun.asdict(first), "plan": rerun.asdict(plan), "facts": {"repo": "r", "tree": "t", "task": "k"},
                "mode": mode, "cwd": self.folder, "log": os.path.join(self.folder, "data", "reruns.jsonl"),
                "results": os.path.join(self.folder, "data", "test-results.jsonl"), "jobs": self.env["JOBS"],
                "attached": mode == "on", "argv": [sys.executable, "-B", "-c", CLIENT]}

    def spawn(self, spec, **env):
        def popen(argv, **kwargs):
            child = subprocess.Popen([sys.executable, "-B", "-c", SUPERVISOR % (ROUTER, self.cancels)], **kwargs)
            self.children.append(child)
            return child
        started = time.monotonic()
        child = rerun.start(os.path.join(self.folder, "data"), spec, dict(self.env, RESULTS=spec["results"], **env), popen=popen)
        return child, time.monotonic() - started

    def lines(self, count=1, wait_s=30.0, ended=None):
        """The reruns.jsonl lines once the supervisors in ended (all by default) have exited, so none can write
        again, and count lines are there (a rerun writes all of its lines at once)."""
        path, end = os.path.join(self.folder, "data", "reruns.jsonl"), time.monotonic() + wait_s
        for child in self.children if ended is None else ended:
            try:
                child.wait(timeout=max(0.0, end - time.monotonic()))
            except subprocess.TimeoutExpired:
                break
        while time.monotonic() < end and len(self.read(path)) < count:
            time.sleep(0.02)
        return self.read(path)

    @staticmethod
    def read(path):
        if not os.path.exists(path):
            return []
        with open(path) as stream:
            return [json.loads(line) for line in stream]

    def slots(self):
        """The record of each slot ("" for a free one)."""
        out = []
        for index in range(rerun.SLOTS):
            path = os.path.join(self.folder, "data", "rerun-slots", "slot-%d" % index)
            out.append(open(path).read() if os.path.exists(path) else "")
        return out

    def client(self):
        end = time.monotonic() + 10
        while time.monotonic() < end and not os.path.exists(self.client_pid):
            time.sleep(0.05)
        return read_pid(self.client_pid)

    def gone(self, pid, wait_s=20.0):
        end = time.monotonic() + wait_s
        while time.monotonic() < end and alive(pid):
            time.sleep(0.1)
        return not alive(pid)

    def wait_host(self, wait_s=20.0):
        """Until the rerun's client has written its host to the attempt file."""
        pattern, end = os.path.join(self.folder, "data", "tmp", "heavy-rerun-*", "attempt.json"), time.monotonic() + wait_s
        while time.monotonic() < end and not any(rerun.io_state.read_object(path).get("host") for path in glob.glob(pattern)):
            time.sleep(0.02)

    def test_the_caller_returns_at_once_and_the_rerun_logs_its_end_later(self):
        gate = os.path.join(self.folder, "gate")
        child, took = self.spawn(self.spec(), GATE=gate)
        self.assertLess(took, 3.0, "the caller waits only for the supervisor's start line")
        self.assertNotEqual(os.getpgid(child.pid), os.getpgrp(), "the supervisor has its own session")
        self.assertFalse(os.path.exists(os.path.join(self.folder, "data", "reruns.jsonl")))
        open(gate, "w").close()
        line, = self.lines()
        self.assertEqual((line["ending"], line["verdict"], line["rerun"]["host"], line["skipped"]), ("pass", "green", "mac-b", None))
        self.assertNotIn("child", line)
        self.assertFalse(os.listdir(os.path.join(self.folder, "data", "tmp")), "the supervisor removes its folder")

    def test_a_rerun_with_no_host_by_its_deadline_logs_no_host(self):
        self.spawn(self.spec(deadline_s=1.5), HOST_AFTER="60")
        line, = self.lines()
        self.assertEqual((line["ending"], line["skipped"], line["rerun"]), ("no-host", "no-host", None))
        self.assertEqual((line.get("child"), line["verdict"]), ("R1", "red"))
        self.assertTrue(self.gone(self.client()))

    def test_a_rerun_past_its_deadline_is_stopped_and_logs_timeout(self):
        self.spawn(self.spec(deadline_s=1.5), RUN="60")
        line, = self.lines()
        self.assertEqual((line["ending"], line["skipped"], line["verdict"], line["rerun"]["host"]),
                         ("timeout", "budget", "red", "mac-b"))
        self.assertTrue(self.gone(self.client()))

    def test_a_rerun_that_synced_another_work_tree_decides_nothing(self):
        self.spawn(self.spec(), TREE="t")
        self.assertEqual(self.lines()[0]["ending"], "pass")
        os.remove(os.path.join(self.folder, "data", "reruns.jsonl"))
        self.spawn(self.spec(), TREE="changed-after-the-caller-ended")
        line, = self.lines()
        self.assertEqual((line["ending"], line["skipped"], line["verdict"], line["rerun"]["host"]),
                         ("tree-changed", "tree-changed", "red", "mac-b"))

    def test_an_attached_zero_exit_without_results_keeps_the_failure(self):
        child, _ = self.spawn(self.spec(mode="on"), RESULT="", TREE="t")
        self.assertEqual(json.loads(child.stdout.readline())["verdict"], "red")
        line, = self.lines()
        self.assertEqual((line["ending"], line["verdict"], line["rerun"]["outcome"]), ("fail", "red", None))

    def test_attached_pass_requires_the_rerun_job_even_without_a_tree(self):
        spec = self.spec(mode="on")
        with open(spec["jobs"], "w") as stream:
            stream.write(json.dumps({"job": "other", "tree": {"id": "t"}}) + "\n")
        for count, tree in enumerate(("t", None), 1):
            with self.subTest(tree=tree):
                spec["facts"]["tree"] = tree
                child, _ = self.spawn(spec)
                result = json.loads(child.stdout.readline())
                self.assertEqual(result["record"]["outcome"], "error")
                self.assertEqual(self.lines(count)[-1]["verdict"], "red")

    def test_attached_pass_requires_the_final_job_to_confirm_success(self):
        spec = self.spec(mode="on")
        row = {"job": "R1", "host": "mac-b", "tree": {"id": "t"}, "command_ended": True,
               "attempt_class": "success", "command_exit": 0, "exit": 0}
        invalid = ({"host": "other"}, {"command_exit": 1}, {"command_ended": False}, {"attempt_class": "infra"},
                   {"exit": 1}, {"retrying": True}, {"exit": False}, {"command_exit": False}, {"tree": []})
        for count, change in enumerate(invalid, 1):
            with self.subTest(change=change):
                with open(spec["jobs"], "w") as stream:
                    stream.write(json.dumps(row) + "\n" + json.dumps(dict(row, **change)) + "\n")
                child, _ = self.spawn(spec)
                self.assertEqual(json.loads(child.stdout.readline())["record"]["outcome"], "error")
                self.assertEqual(self.lines(count)[-1]["verdict"], "red")

    def test_attached_archive_pass_with_a_complete_job_and_no_tree_ids(self):
        spec = self.spec(mode="on")
        spec["facts"]["tree"] = None
        child, _ = self.spawn(spec, TREE="")
        self.assertEqual(json.loads(child.stdout.readline())["verdict"], "green")
        self.assertEqual(self.lines()[0]["verdict"], "green")

    def test_a_failed_rerun_logs_fail(self):
        self.spawn(self.spec(), EXIT="1", RESULT="fail")
        line, = self.lines()
        self.assertEqual((line["ending"], line["verdict"], line["rerun"]["outcome"]), ("fail", "red", "fail"))

    def test_sigterm_to_the_supervisor_stops_the_client_and_logs_killed(self):
        child, _ = self.spawn(self.spec(), RUN="60")
        pid = self.client()
        self.wait_host()
        child.send_signal(signal.SIGTERM)
        line, = self.lines()
        self.assertEqual((line["ending"], line["skipped"], line["rerun"]["host"]), ("killed", "killed", "mac-b"))
        self.assertTrue(self.gone(pid))

    def test_sigkill_of_the_client_logs_killed_and_cancels_its_remote_job(self):
        self.spawn(self.spec(), RUN="60")
        pid = self.client()
        self.wait_host()
        os.kill(pid, signal.SIGKILL)
        line, = self.lines()
        self.assertEqual((line["ending"], line["skipped"]), ("killed", "killed"), line)
        with open(self.cancels) as stream:
            self.assertEqual(stream.read(), "mac-b R1\n", "the runner is asked to cancel the job at once")

    def test_sigkill_of_the_supervisor_stops_the_client_which_logs_killed_once(self):
        child, _ = self.spawn(self.spec(), RUN="60")
        pid = self.client()
        self.wait_host()
        child.kill()
        self.assertTrue(self.gone(pid), "the client sees EOF on stdin and stops itself")
        line, = self.lines()
        self.assertEqual((line["ending"], line["skipped"]), ("killed", "killed"), line)

    def test_at_most_four_reruns_run_at_once_and_one_more_is_a_busy_line(self):
        running = [self.spawn(self.spec(), RUN="60")[0] for _ in range(rerun.SLOTS)]
        self.assertEqual((rerun.SLOTS, all(running)), (4, True))
        self.assertIsNone(self.spawn(self.spec(), RUN="60")[0])
        line, = self.lines(ended=[])
        self.assertEqual((line["ending"], line["skipped"], line["rerun"]), ("busy", "busy", None))
        running[0].send_signal(signal.SIGTERM)
        self.assertEqual([line["ending"] for line in self.lines(2, ended=running[:1])], ["busy", "killed"])
        again = self.spawn(self.spec())[0]
        self.assertIsNotNone(again, "the slot of an ended rerun is free again")
        self.assertEqual(self.lines(3, ended=[again])[-1]["ending"], "pass")

    def kill_all(self, child, client):
        """A reboot or an OOM kill of the cgroup: every process ends by SIGKILL at once, so none writes a line."""
        for pid in (child.pid, client):
            os.kill(pid, signal.SIGSTOP)
        for pid in (client, child.pid):
            os.kill(pid, signal.SIGKILL)
        child.wait()
        self.assertTrue(self.gone(client))

    def test_a_rerun_killed_with_all_its_processes_is_a_lost_line_at_the_next_start(self):
        child, _ = self.spawn(self.spec(), RUN="60")
        client = self.client()
        self.wait_host()
        self.kill_all(child, client)
        self.assertEqual((self.lines(0), sum(bool(slot) for slot in self.slots())), ([], 1))
        os.remove(self.client_pid)
        self.spawn(self.spec())
        lost, done = self.lines(2)
        self.assertEqual((lost["ending"], lost["skipped"], lost["unit"], done["ending"]),
                         ("lost", "lost", "tests/b.test.mjs", "pass"))
        self.assertIn("its supervisor ended with no line; the rerun started", lost["detail"])
        self.assertEqual((os.listdir(os.path.join(self.folder, "data", "tmp")), self.slots()), ([], [""] * rerun.SLOTS))

    def test_a_supervisor_stopped_until_its_client_ended_and_then_killed_is_a_lost_line(self):
        gate = os.path.join(self.folder, "gate")
        child, _ = self.spawn(self.spec(), GATE=gate)
        client = self.client()
        os.kill(child.pid, signal.SIGSTOP)
        open(gate, "w").close()
        self.assertTrue(self.gone(client), "the client ends on its own")
        child.kill()
        child.wait()
        self.assertEqual(self.lines(0), [])
        self.spawn(self.spec())
        self.assertEqual([line["ending"] for line in self.lines(2)], ["lost", "pass"])

    def test_sigterm_to_the_supervisor_and_the_client_at_once_logs_killed(self):
        child, _ = self.spawn(self.spec(), RUN="60")
        client = self.client()
        self.wait_host()
        os.kill(client, signal.SIGTERM)
        child.send_signal(signal.SIGTERM)
        line, = self.lines()
        self.assertEqual((line["ending"], line["skipped"]), ("killed", "killed"), line)

    def test_a_client_that_a_signal_ends_before_the_supervisor_sees_its_own_logs_killed(self):
        child, _ = self.spawn(self.spec(), RUN="60")
        client = self.client()
        self.wait_host()
        os.kill(client, signal.SIGTERM)
        line, = self.lines()
        self.assertEqual((line["ending"], line["skipped"]), ("killed", "killed"), line)
        self.assertEqual(child.wait(timeout=30), 0)

    def test_a_caller_folder_gone_before_the_client_starts_is_tree_gone(self):
        spec = dict(self.spec(), cwd=os.path.join(self.folder, "removed-checkout"))
        self.assertIsNotNone(self.spawn(spec)[0])
        line, = self.lines()
        self.assertEqual((line["ending"], line["skipped"], line["rerun"]), ("tree-gone", "tree-gone", None))
        self.assertNotIn("child", line)
        self.assertFalse(os.path.exists(self.client_pid), "no client started")

    def test_a_caller_folder_removed_while_the_client_runs_is_tree_gone(self):
        tree = os.path.join(self.folder, "checkout")
        os.makedirs(tree)
        gate = os.path.join(self.folder, "gate")
        self.spawn(dict(self.spec(), cwd=tree), GATE=gate, NEED_TREE=tree)
        self.client()
        subprocess.run(["rm", "-rf", tree], check=True)
        open(gate, "w").close()
        line, = self.lines()
        self.assertEqual((line["ending"], line["skipped"], line["rerun"], line.get("child")),
                         ("tree-gone", "tree-gone", None, "R1"))

    def test_an_unexpected_fault_in_the_supervisor_is_an_error_line(self):
        self.spawn(dict(self.spec(), argv=[os.path.join(self.folder, "no-such-client")]))
        line, = self.lines()
        self.assertEqual((line["ending"], line["skipped"]), ("error", "error"))
        self.assertIn("FileNotFoundError", line["detail"])
        self.assertEqual((os.listdir(os.path.join(self.folder, "data", "tmp")), self.slots()), ([], [""] * rerun.SLOTS))

    def test_an_attached_supervisor_returns_the_verdict_and_stops_on_eof(self):
        child, _ = self.spawn(self.spec(mode="on"), TREE="t")
        result = json.loads(child.stdout.readline())
        self.assertEqual((result["verdict"], result["record"]["hosts"]), ("green", ["mac-a", "mac-b"]))
        os.remove(os.path.join(self.folder, "data", "reruns.jsonl"))
        os.remove(self.client_pid)
        child, _ = self.spawn(self.spec(mode="on"), RUN="60")
        pid = self.client()
        child.stdin.close()                               # the caller died or was stopped
        result = json.loads(child.stdout.readline())
        self.assertEqual((result["verdict"], result["record"]["outcome"]), (None, "killed"))
        self.assertTrue(self.gone(pid))
        line, = self.lines(ended=[child])
        self.assertEqual(line["ending"], "killed")

    def test_a_supervisor_that_does_not_start_is_a_detach_line_and_frees_its_slot(self):
        def popen(argv, **kwargs):
            return subprocess.Popen([sys.executable, "-c", "import sys; sys.stdin.read(); sys.exit(3)"], **kwargs)
        self.assertIsNone(rerun.start(os.path.join(self.folder, "data"), self.spec(), self.env, popen=popen))
        line, = self.lines()
        self.assertEqual(line["ending"], "detach")
        self.assertIn("the supervisor did not start", line["detail"])
        self.assertEqual(self.slots(), [""] * rerun.SLOTS)
        self.assertFalse(os.listdir(os.path.join(self.folder, "data", "tmp")))


class Launch(unittest.TestCase):
    """rerun.launch: no rerun after a caller signal, and a logged detach skip when the supervisor cannot start."""
    def heavy(self, folder):
        events = []

        class Ciq:
            @staticmethod
            def _drop(failed=True):
                events.append("ciq-drop")
        h = type("H", (), {"_RERUN_SEED": {"job": "J1"}, "ciq_client": Ciq, "DATA": os.path.join(folder, "data"),
                           "say": staticmethod(events.append),
                           "warn": staticmethod(lambda text: events.append("warn " + text))})
        return h, events

    def pending(self, folder):
        spec = Supervisor.spec(type("S", (), {"folder": folder, "env": {"JOBS": os.path.join(folder, "jobs.log")}})(), mode="shadow")
        rerun._PENDING[:] = [("J1", spec, {})]
        return spec

    def test_a_stopped_caller_starts_no_rerun(self):
        with tempfile.TemporaryDirectory() as folder:
            self.pending(folder)
            h, events = self.heavy(folder)
            self.assertEqual(rerun.launch(h, 143, 15), 143)
            self.assertEqual((events, rerun._PENDING), ([], []))

    def test_a_supervisor_that_cannot_start_is_a_logged_detach_skip(self):
        with tempfile.TemporaryDirectory() as folder:
            spec = self.pending(folder)
            h, events = self.heavy(folder)
            failing = lambda *a, **k: (_ for _ in ()).throw(OSError("the supervisor did not start (exit 3)"))
            original, rerun.spawn = rerun.spawn, failing
            try:
                self.assertEqual(rerun.launch(h, 1, None), 1)
            finally:
                rerun.spawn = original
            with open(spec["log"]) as stream:
                line, = [json.loads(row) for row in stream]
            self.assertEqual((line["skipped"], line["ending"], line["detail"]),
                             ("detach", "detach", "the supervisor did not start (exit 3)"))
            self.assertEqual(events, ["ciq-drop"], "the first job left CIQ before the start was tried")


    def test_a_fault_in_the_launch_keeps_the_exit_code(self):
        with tempfile.TemporaryDirectory() as folder:
            self.pending(folder)
            h, events = self.heavy(folder)
            original, rerun.spawn = rerun.spawn, lambda *a, **k: (_ for _ in ()).throw(ValueError("bad spec"))
            try:
                self.assertEqual(rerun.launch(h, 1, None), 1)
            finally:
                rerun.spawn = original
            self.assertEqual(events, ["ciq-drop", "warn rerun skipped: ValueError"])


if __name__ == "__main__":
    unittest.main()
