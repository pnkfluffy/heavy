"""This machine stays a job host in a fleet: a system.json host row with "local": true runs its jobs here, with no SSH.

Each test copies the code to a folder with an empty HEAVY_HOME and runs the real `heavy` there, in its own process.
tests/sitecustomize.py blocks every SSH launch of the suite and of its Python children, so a job that runs proves
that heavy used no SSH. A job copy needs rsync 3.1 or later on this machine, the check of `heavy host add`; without
it the tests that copy a job are skipped."""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import onboard

NO_RSYNC = onboard.local_rsync_fix()
HEAVY = """import os, pwd, runpy, sys
home = os.environ["HEAVY_HOME"]
row = pwd.getpwuid(os.getuid())
pwd.getpwuid = lambda uid: pwd.struct_passwd((*row[:5], home, row[6]))
sys.argv.pop(0)
sys.path[0] = os.path.dirname(sys.argv[0])
if sys.argv[1] in ("help", "status"):
    # Startup handles help and invalid configuration only when run as __main__.
    runpy.run_path(sys.argv[0], run_name="__main__")

import heavy

def probe(self):
    # The real probe also installs the runner needed for job copies.
    if not os.path.isfile(self.runner_path) and not self.push_runner():
        return None
    return dict(ncpu=8, load=[0, 0, 0], cpu_busy=0, mem_free_pct=90, mem_used_pct=10,
                mem_available_gb=24, disk_free_gb=250, running=[], jobs_writable=True, tools=[])

heavy.LocalBackend.probe = probe
heavy.mini_disk_state = lambda *a, **kw: dict(
    ok=True, known=True, home_free_gb=250, pressure_level=1, swapout_rate=0, swap_rate=0)
heavy.pro_busy = lambda cfg: heavy.busy_of(0, 8, 90, cpu_pct=0)
sys.exit(heavy.cli())
"""


class LocalHostJob(unittest.TestCase):
    def setUp(self):
        work = tempfile.mkdtemp(prefix="local-host-")
        self.addCleanup(shutil.rmtree, work, True)
        self.tree, self.home, self.repo = (os.path.join(work, name) for name in ("tree", "home", "app"))
        ignore = shutil.ignore_patterns("__pycache__", "site.json", "routing.json", "system.json")
        for part in ("router", "config"):
            shutil.copytree(os.path.join(ROOT, part), os.path.join(self.tree, part), symlinks=True, ignore=ignore)
        self.system = os.path.join(self.home, ".config", "compute", "system.json")
        os.makedirs(os.path.dirname(self.system))
        self.hosts({"local": {"local": True}})
        os.makedirs(self.repo)
        with open(os.path.join(self.repo, "tracked.txt"), "w") as stream:
            stream.write("tracked content\n")
        for argv in (["init", "-q"], ["add", "."], ["-c", "user.name=t", "-c", "user.email=t@example.invalid",
                                                    "commit", "-qm", "init"]):
            subprocess.run(["git", *argv], cwd=self.repo, check=True, capture_output=True)
        self.env = {key: value for key, value in os.environ.items() if not key.startswith(("COMPUTE_", "HEAVY_"))}
        self.env["HEAVY_HOME"] = self.home

    def hosts(self, hosts):
        with open(self.system, "w", encoding="utf-8") as stream:
            json.dump({"version": 1, "hosts": hosts}, stream)

    def heavy(self, *args):
        return subprocess.run([sys.executable, "-c", HEAVY, os.path.join(self.tree, "router", "heavy.py"), *args],
                              cwd=self.repo, env=self.env, capture_output=True, text=True, timeout=300)

    def test_a_local_row_cannot_also_name_an_ssh_host(self):
        self.hosts({"local": {"local": True, "ssh": "unreachable.invalid"}})
        result = self.heavy("status")
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertIn("takes no ssh address", result.stderr)

    def test_where_picks_this_machine(self):
        result = self.heavy("where", "make", "test")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertRegex(result.stdout, r"(?m)^local \(", result.stdout + result.stderr)

    @unittest.skipIf(NO_RSYNC, "a job copy needs rsync 3.1 or later here, as `heavy host add` says: %s" % NO_RSYNC)
    def test_a_job_runs_here_with_its_output_and_exit_code(self):
        result = self.heavy("sh", "-c", "cat tracked.txt; exit 3")
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        self.assertIn("tracked content", result.stdout)
        self.assertIn("-> local ", result.stderr)

    @unittest.skipIf(NO_RSYNC, "a job copy needs rsync 3.1 or later here, as `heavy host add` says: %s" % NO_RSYNC)
    def test_default_output_keeps_the_internal_notes_for_verbose(self):
        internal = ("COMPUTE_PRO_OK", "not Pro", "peak reservation", "commit-git")
        for args in (("where", "make", "test"), ("sh", "-c", "true")):
            with self.subTest(args=args):
                result = self.heavy(*args)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                for words in internal:
                    self.assertNotIn(words, result.stdout + result.stderr)
        result = self.heavy("where", "-v", "make", "test")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("peak reservation", result.stdout + result.stderr)

    def test_help_names_the_system_file_and_no_owner_machine(self):
        result = self.heavy("help", "all")
        self.assertEqual(result.returncode, 0, result.stderr)
        for words in ("routing.json", "Mac capacity", "the mini", "COMPUTE_PRO_OK"):
            self.assertNotIn(words, result.stdout)
        self.assertIn("system.json", result.stdout)
        self.assertRegex(result.stdout, r"(?m)^ +-v +")

    def test_status_shows_this_machine_as_a_local_host(self):
        result = self.heavy("status")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertRegex(result.stdout, r"(?m)^local +local +\d")


if __name__ == "__main__":
    unittest.main()
