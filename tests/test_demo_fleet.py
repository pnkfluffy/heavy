"""examples/demo/fleet.sh as a stranger runs it: 2 hosts simulated on this machine, offline, in an empty home."""
import os
import re
import shutil
import signal
import subprocess
import tempfile
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class FleetDemo(unittest.TestCase):
    def test_two_runs_at_once_pick_the_idle_host_both_times_and_leave_no_file(self):
        with tempfile.TemporaryDirectory() as home, tempfile.TemporaryDirectory() as tmp:
            env = {"HOME": home, "TMPDIR": tmp, "PATH": os.environ["PATH"], "LANG": "C.UTF-8",
                   "COMPUTE_ROUTING_CONFIG": os.path.join(home, "nowhere.json"), "HEAVY_STATE_DIR": home}
            runs = [subprocess.Popen(["sh", os.path.join(ROOT, "examples", "demo", "fleet.sh")], cwd=home, env=env,
                                     stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for _ in range(2)]
            for run in runs:
                out, err = run.communicate(timeout=180)
                self.assertEqual((run.returncode, err), (0, ""), out)
                lines = out.splitlines()
                self.assertLessEqual(len(lines), 25, out)
                self.assertIn("simulated on this machine. Nothing leaves it", lines[0])
                self.assertEqual([line.split()[0] for line in lines if re.match(r"mini-[ab] \(", line)],
                                 ["mini-b", "mini-a"], out)
                self.assertEqual(re.findall(r"Heavy picks (mini-[ab])", out), ["mini-b", "mini-a"])
                self.assertIn("  heavy host add mini me@mini.local", lines)
                self.assertIn("The hosts as `heavy host add` saves them, an SSH name and an OS each: mini-a and "
                              "mini-b.", lines)
                self.assertIn("Simulated: what Heavy's probe reports for mini-a and mini-b (cores, load, memory, "
                              "disk).", lines)
                self.assertNotRegex(out, r"gate passed|batch passed|[{}]|\d\d:\d\d:\d\d")
            self.assertEqual((os.listdir(home), os.listdir(tmp)), ([], []))

    def test_an_interrupt_under_dash_removes_the_temporary_folder(self):
        with tempfile.TemporaryDirectory() as home, tempfile.TemporaryDirectory() as tmp:
            env = {"HOME": home, "TMPDIR": tmp, "PATH": os.environ["PATH"], "LANG": "C.UTF-8",
                   "COMPUTE_ROUTING_CONFIG": os.path.join(home, "nowhere.json"), "HEAVY_STATE_DIR": home}
            run = subprocess.Popen([shutil.which("dash") or "sh", os.path.join(ROOT, "examples", "demo", "fleet.sh")],
                                   cwd=home, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            deadline = time.monotonic() + 60
            while not os.listdir(tmp) and run.poll() is None and time.monotonic() < deadline:
                time.sleep(0.01)
            run.send_signal(signal.SIGTERM)
            run.wait(timeout=180)
            while os.listdir(tmp) and time.monotonic() < deadline:
                time.sleep(0.1)
            self.assertEqual(os.listdir(tmp), [])


if __name__ == "__main__":
    unittest.main()
