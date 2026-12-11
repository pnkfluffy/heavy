"""examples/demo/fleet.sh as a stranger runs it: the real `heavy where` picks one of two simulated hosts by idle CPU,
the pick moves when the load moves, and `--needs` sends the job to the one host with the capability. No ssh or rsync
runs, HOME and TMPDIR are left as they were, and the checkout gets no new file."""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEMO = os.path.join(ROOT, "examples", "demo")
PICKS = ["b (compute class, heavy kind, 2 cpus: measured idle 6.00 cores)",
         "a (compute class, heavy kind, 2 cpus: measured idle 7.00 cores)",
         "a (compute class, heavy kind, 2 cpus: measured idle 2.00 cores)"]
IDLE_CALLER = """
import os, sys
sys.path.insert(0, sys.argv[1])
import fleet
os.cpu_count = lambda: 64
os.getloadavg = lambda: (0.0, 0.0, 0.0)
simulate = fleet.simulate
def idle_caller(heavy, busy, java_host):
    simulate(heavy, busy, java_host)
    heavy.pro_busy = lambda cfg: (1.0, 1.0, 1.0)
    heavy.measured_pro = lambda cfg: 1.0
fleet.simulate = idle_caller
sys.exit(fleet.main(sys.argv[2:]))
"""
FAKE = "#!/bin/sh\nprintf '%s %s\\n' \"$(basename \"$0\")\" \"$*\" >> \"$FLEET_CALLS\"\necho \"fake $0 called\" >&2\nexit 97\n"


def tree_status():
    run = subprocess.run(["git", "-C", ROOT, "status", "--porcelain", "--untracked-files=all", "--ignored"],
                         capture_output=True, text=True)
    return run.stdout if run.returncode == 0 else None


def listing(folder):
    return sorted(os.path.relpath(os.path.join(base, name), folder)
                  for base, dirs, files in os.walk(folder) for name in dirs + files)


class FleetDemoTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.mkdtemp(prefix="fleet-demo-test-")
        self.addCleanup(shutil.rmtree, work)
        self.home, self.tmp, self.bin = (os.path.join(work, name) for name in ("home", "tmp", "bin"))
        self.calls = os.path.join(work, "calls.log")
        for folder in (self.home, self.tmp, self.bin):
            os.mkdir(folder)
        with open(os.path.join(self.home, ".profile"), "w") as stream:
            stream.write("true\n")
        for name in ("ssh", "scp", "sftp", "rsync"):
            path = os.path.join(self.bin, name)
            with open(path, "w") as stream:
                stream.write(FAKE)
            os.chmod(path, 0o755)
        self.env = {"HOME": self.home, "TMPDIR": self.tmp, "PATH": self.bin + ":/usr/bin:/bin", "LANG": "C.UTF-8",
                    "FLEET_CALLS": self.calls}
        if os.environ.get("PYTHONPATH"):
            self.env["PYTHONPATH"] = os.environ["PYTHONPATH"]

    def demo(self):
        return subprocess.run(["/bin/sh", os.path.join(DEMO, "fleet.sh")], cwd=self.tmp, env=self.env,
                              capture_output=True, text=True, timeout=120)

    def test_heavy_where_picks_by_idle_cpu_then_by_capability(self):
        status, home = tree_status(), listing(self.home)
        result = self.demo()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        out = result.stdout.splitlines()
        self.assertLessEqual(len(out), 12, result.stdout)
        self.assertIn("simulated", out[1])
        self.assertEqual([line.strip() for line in out if line.startswith("   ")], PICKS)
        self.assertFalse(any("busy%" in line or "caller-copy" in line for line in out), result.stdout)
        self.assertTrue(out[-1].startswith("Next: "), out[-1])
        self.assertFalse(os.path.exists(self.calls), "ssh, scp, sftp or rsync ran")
        self.assertEqual(listing(self.home), home)
        self.assertEqual(listing(self.tmp), [])
        self.assertEqual(tree_status(), status)

    def where(self, *args, caller=None):
        with tempfile.TemporaryDirectory(dir=self.tmp) as folder:
            argv = ["-c", caller, DEMO] if caller else [os.path.join(DEMO, "fleet.py")]
            run = subprocess.run([sys.executable, "-B", *argv, os.path.join(folder, "x"), *args],
                                 env=self.env, capture_output=True, text=True, timeout=120)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertFalse(os.path.exists(self.calls))
        return run.stdout.splitlines()

    def test_the_java_host_decides_when_the_idle_host_lacks_java(self):
        out = self.where("6", "2", "b", "where", "--needs", "java", "make", "test")
        self.assertEqual(out[-1], "b (compute class, heavy kind, 2 cpus: measured idle 6.00 cores)")

    def test_an_idle_64_core_caller_never_takes_the_pick(self):
        steps = (("6", "2", "a", "where", "make", "test"), ("1", "7", "a", "where", "make", "test"),
                 ("6", "2", "a", "where", "--needs", "java", "make", "test"))
        for step, pick in zip(steps, PICKS):
            out = self.where(*step, caller=IDLE_CALLER)
            self.assertIn("not Pro: no COMPUTE_PRO_OK=1", out)
            self.assertIn("busy%: a ", out[-2])
            self.assertTrue(out[-2].endswith(", caller-copy 1"), out[-2])
            self.assertEqual(out[-1], pick)

    def test_the_demo_refuses_ssh_rsync_a_network_connection_and_the_real_heavy_config(self):
        probe = """
import json, os, pwd, socket, subprocess, sys
real = pwd.getpwuid(os.getuid()).pw_dir
sys.path.insert(0, sys.argv[1])
import fleet
fleet.sandbox(sys.argv[2])
attempts = {
    "ssh": lambda: subprocess.run(["ssh", "a.invalid", "true"]),
    "rsync in a shell": lambda: subprocess.run("cd / && rsync -a x y", shell=True),
    "config": lambda: open(os.path.join(real, ".config", "compute", "system.json")),
    "network": lambda: socket.create_connection(("127.0.0.1", 9), timeout=1),
}
refused = []
for name, attempt in attempts.items():
    try:
        attempt()
    except PermissionError:
        refused.append(name)
print(json.dumps({"refused": refused, "home": pwd.getpwuid(os.getuid()).pw_dir, "count": len(fleet.refused)}))
"""
        with tempfile.TemporaryDirectory(dir=self.tmp) as folder:
            env = {key: value for key, value in self.env.items() if key != "PYTHONPATH"}
            run = subprocess.run([sys.executable, "-B", "-c", probe, DEMO, os.path.join(folder, "x")], env=env,
                                 capture_output=True, text=True, timeout=60)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            seen = json.loads(run.stdout)
            self.assertEqual(seen["home"], os.path.join(folder, "x", "home"))
        self.assertEqual(seen["refused"], ["ssh", "rsync in a shell", "config", "network"])
        self.assertEqual(seen["count"], 4)
        self.assertFalse(os.path.exists(self.calls))


if __name__ == "__main__":
    unittest.main()
