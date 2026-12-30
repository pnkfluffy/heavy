"""`cr_remote.py sample` prints valid lines and ends when its reader closes."""
import json
import os
import re
import runpy
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest import mock
import os as _os, sys as _sys  # noqa: E401
_sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__)))
from installed_runner import SOURCE, heavy  # noqa: E402

FIELDS = ("op", "host", "cores", "cpu_busy", "cpu_now", "mem_gb", "mem_free_gb", "pressure", "swapout_rate",
          "disk_free_gb", "jobs")


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


class Sample(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.mkdtemp(prefix="sample-test-")
        self.base = os.path.join(self.folder, "base")
        for name in ("bin", "running"):
            os.makedirs(os.path.join(self.base, name))
        self.script = os.path.join(self.base, "bin", "cr_remote.py")
        self.install()
        self.children = []

    def tearDown(self):
        for child in self.children:
            if child.poll() is None:
                child.kill()
                child.wait()
            for stream in (child.stdin, child.stdout, child.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass
        shutil.rmtree(self.folder, ignore_errors=True)

    def install(self, budget=None):
        text = heavy.runner_body(SOURCE)
        if budget is not None:
            old = "SAMPLE_WRITE_BUDGET_S = 10.0"
            self.assertEqual(text.count(old), 1)
            text = text.replace(old, "SAMPLE_WRITE_BUDGET_S = %r" % budget)
        stage = self.script + ".stage"
        with open(stage, "w") as stream:
            stream.write(text)
        os.replace(stage, self.script)                 # as heavy's push_runner: a new file renamed over the old one

    def record(self, name, pid, phase="run", start=None, cls="compute"):
        with open(os.path.join(self.base, "running", name + ".json"), "w") as stream:
            json.dump({"job": name, "pid": pid, "phase": phase, "start": start or time.time() - 5, "class": cls,
                       "cpus": 2, "cmd": "x" * 200}, stream)

    def start(self, *extra, stdout=subprocess.PIPE):
        child = subprocess.Popen([sys.executable, self.script, "sample", "--every", "0.2"] + list(extra),
                                 stdin=subprocess.PIPE, stdout=stdout, stderr=subprocess.PIPE)
        self.children.append(child)
        return child

    def ends(self, child, seconds):
        try:
            child.wait(seconds)
        except subprocess.TimeoutExpired:
            self.fail("the sample loop did not end in %s s" % seconds)
        return child.returncode

    def test_prints_valid_lines_with_the_job_records(self):
        self.record("live", os.getpid(), "run", 1000.0)
        self.record("prep", os.getpid(), "prepare", 2000.0, "browser")
        dead = subprocess.Popen(["/usr/bin/true"])
        dead.wait()
        self.record("dead", dead.pid)
        out = subprocess.run([sys.executable, self.script, "sample", "--every", "0.5", "--count", "3",
                              "--stdin-timeout", "0"], capture_output=True, text=True, timeout=30, check=True).stdout
        lines = [json.loads(line) for line in out.splitlines()]
        self.assertEqual(len(lines), 3)
        for line in lines:
            for field in FIELDS:
                self.assertIn(field, line)
            self.assertEqual(line["op"], "sample")
            self.assertEqual(line["cores"], os.cpu_count())
            self.assertGreater(line["mem_gb"], 1)
            self.assertTrue(0 <= line["mem_free_gb"] <= line["mem_gb"])
            self.assertIn(line["pressure"], ("normal", "warn", "critical"))
            self.assertGreater(line["disk_free_gb"], 0)
            self.assertGreaterEqual(line["cpu_busy"], 0)
            if line["cpu_now"] is not None:
                self.assertGreaterEqual(line["cpu_now"], 0)
                self.assertLessEqual(line["cpu_now"], line["cores"] + 0.01)
            jobs = {job["id"]: job for job in line["jobs"]}
            self.assertEqual(sorted(jobs), ["live", "prep"])
            self.assertEqual((jobs["live"]["phase"], jobs["live"]["start"]), ("run", 1000.0))
            self.assertEqual((jobs["prep"]["phase"], jobs["prep"]["start"], jobs["prep"]["class"]), ("prepare", 2000.0, "browser"))
            self.assertIsInstance(jobs["live"]["cpu"], float)
            self.assertGreater(jobs["live"]["mem_gb"], 0)
        self.assertTrue(any(line["cpu_now"] is not None for line in lines), "expected at least one CPU reading")
        self.assertIsNotNone(lines[0]["swapout_rate"])
        # the loop's own cost: CPU seconds (children included) and seconds since its start, both growing
        self.assertTrue(0 < lines[0]["self_cpu_s"] <= lines[2]["self_cpu_s"])
        self.assertTrue(0 < lines[0]["self_s"] < lines[2]["self_s"] < 10)
        self.assertLess(lines[2]["self_cpu_s"], lines[2]["self_s"] + 5)
        self.assertLess(lines[1]["t"] - lines[0]["t"], 1.5)
        # the sampler only reads: the record of the dead job stays for the probe to remove
        self.assertTrue(os.path.exists(os.path.join(self.base, "running", "dead.json")))

    @unittest.skipUnless(sys.platform == "darwin", "macOS only (vm_stat, sysctl, libproc, APFS)")
    def test_counters_match_vm_stat_and_sysctl(self):
        import importlib.util
        spec = importlib.util.spec_from_file_location("cr_remote_sample_test", self.script)
        remote = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(remote)
        counters = remote.HostCounters()
        before = counters.swapouts()
        vm = subprocess.run(["/usr/bin/vm_stat"], capture_output=True, text=True, check=True).stdout
        after = counters.swapouts()
        printed = int(re.search(r"^Swapouts:\s*(\d+)", vm, re.M).group(1))
        self.assertTrue(before <= printed <= after, (before, printed, after))
        memsize = int(subprocess.run(["/usr/sbin/sysctl", "-n", "hw.memsize"], capture_output=True, text=True).stdout)
        self.assertEqual(counters.sysctl("hw.memsize"), memsize)
        level = int(subprocess.run(["/usr/sbin/sysctl", "-n", "kern.memorystatus_level"], capture_output=True, text=True).stdout)
        self.assertLessEqual(abs(counters.sysctl("kern.memorystatus_level") - level), 5)
        self.assertIn(counters.sysctl("kern.memorystatus_vm_pressure_level"), (1, 2, 4))
        ticks = counters.cpu_ticks()
        self.assertEqual(len(ticks), 4)
        self.assertGreater(sum(ticks), 0)

    def test_ends_on_stdin_eof(self):
        child = self.start()
        self.assertTrue(child.stdout.readline())
        child.stdin.close()
        self.assertEqual(self.ends(child, 3), 0)

    def test_ends_when_its_output_pipe_closes(self):
        child = self.start()
        self.assertTrue(child.stdout.readline())
        child.stdout.close()
        self.assertEqual(self.ends(child, 3), 0)

    def test_ends_when_nobody_reads_its_output(self):
        self.install(budget=1.0)
        for n in range(150):                              # long lines: the pipe fills in a few lines
            self.record("job-%03d" % n, os.getpid())
        child = self.start()
        self.assertEqual(self.ends(child, 30), 0)

    def test_ends_when_no_input_comes(self):
        child = self.start("--stdin-timeout", "1")
        self.assertEqual(self.ends(child, 5), 4)
        self.assertIn(b"no input", child.stderr.read())

    def test_input_keeps_it_alive(self):
        child = self.start("--stdin-timeout", "1")
        for _ in range(8):
            child.stdin.write(b"\n")
            child.stdin.flush()
            time.sleep(0.4)
        self.assertIsNone(child.poll())
        child.stdin.close()
        self.ends(child, 3)

    def test_heartbeat_queued_during_slow_sample_keeps_it_alive(self):
        command = runpy.run_path(self.script)["cmd_sample"]
        now = 0.0
        read_fd, heartbeat = os.pipe()
        read = os.read
        select = command.__globals__["select"].select

        def poll(_readers, _writers, _errors, wait):
            nonlocal now
            ready, _, _ = select([read_fd], [], [], 0)
            if not ready:
                now += wait
            return ([0] if ready else [], [], [])

        def sample(_counters, _state):
            nonlocal now
            if now < 1:
                os.write(heartbeat, b"\n")
                now += 31
            return {}

        try:
            with mock.patch.dict(command.__globals__, {
                    "HostCounters": lambda: None,
                    "time": SimpleNamespace(monotonic=lambda: now),
                    "select": SimpleNamespace(select=poll), "host_sample": sample,
                    "bounded": mock.Mock(return_value=(None, None))}), \
                    mock.patch.object(sys, "argv", [self.script, "sample", "--every", "0.2", "--count", "2"]), \
                    mock.patch.object(os, "read", side_effect=lambda _fd, size: read(read_fd, size)) as receive:
                command()
                receive.assert_called_once_with(0, 4096)
        finally:
            os.close(read_fd)
            os.close(heartbeat)

    def test_ends_when_heavy_installs_a_new_script(self):
        child = self.start()
        self.assertTrue(child.stdout.readline())
        self.install()
        self.assertEqual(self.ends(child, 3), 3)
        self.assertIn(b"was replaced", child.stderr.read())

    def test_ends_when_its_parent_dies(self):
        # The parent holds stdin open and dies; the stdin pipe of the test stays open, so only the parent check acts.
        read_end, write_end = os.pipe()
        pid_file = os.path.join(self.folder, "pid")
        sample_file = os.path.join(self.folder, "samples")
        with open(sample_file, "wb") as output:
            parent = subprocess.Popen([sys.executable, "-c", (
                "import signal, subprocess, sys\n"
                "child = subprocess.Popen([sys.executable, %r, 'sample', '--every', '0.2',"
                " '--stdin-timeout', '180'], stdin=%d, stderr=subprocess.DEVNULL)\n"
                "with open(%r, 'w') as stream:\n"
                "    stream.write(str(child.pid))\n"
                "signal.pause()\n") % (self.script, read_end, pid_file)],
                pass_fds=(read_end,), stdout=output)
        self.children.append(parent)
        os.close(read_end)
        try:
            end = time.monotonic() + 60
            while True:
                if os.path.exists(pid_file):
                    with open(pid_file) as stream:
                        pid_text = stream.read()
                    if pid_text:
                        break
                self.assertLess(time.monotonic(), end, "parent did not report the sampler PID")
                time.sleep(0.1)
            pid = int(pid_text)
            # The first sample proves the sampler has captured its parent's PID.
            while not os.path.getsize(sample_file):
                self.assertLess(time.monotonic(), end, "sampler did not start")
                time.sleep(0.1)
            self.assertTrue(alive(pid))
            parent.send_signal(signal.SIGKILL)
            parent.wait(timeout=60)
            end = time.monotonic() + 60
            while alive(pid) and time.monotonic() < end:
                time.sleep(0.1)
            self.assertFalse(alive(pid))
        finally:
            os.close(write_end)

    def test_five_reader_restarts_leave_no_old_loop(self):
        # A queue restart drops both pipe ends without a word; each old loop ends, so at most one copy stays.
        pids = []
        for _ in range(5):
            child = self.start()
            self.assertTrue(child.stdout.readline())
            pids.append(child)
            child.stdin.close()
            child.stdout.close()
        for child in pids:
            self.ends(child, 3)
        self.assertEqual([child.poll() is None for child in pids], [False] * 5)


if __name__ == "__main__":
    unittest.main()
