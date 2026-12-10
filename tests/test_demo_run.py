"""`sh examples/demo/run.sh` as a stranger runs it first: after `gate passed` it shows the ci-cd/gate status that the
PR gate would post and the host of 2 that Heavy's placement would pick, says that nothing was posted and nothing left
this machine, and stays short. examples/demo/preview.py makes the 2 lines from Heavy's own code."""
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEMO = os.path.join(ROOT, "examples", "demo")
STATUS = '   On a GitHub PR, the PR gate would post: ci-cd/gate success "PR 1: smoke pass"'
PLACED = "   With 2 hosts (simulated busy cores: mini-a 6 of 8, mini-b 1 of 8), smoke would run on mini-b."
FLIPPED = r'''import sys
sys.path.insert(0, sys.argv[1])
import preview
preview.BUSY = {"mini-a": 1, "mini-b": 6}
preview.main(sys.argv[2])
'''


class DemoRunTest(unittest.TestCase):
    def setUp(self):
        self.home = tempfile.mkdtemp(prefix="demo-run-")
        self.addCleanup(shutil.rmtree, self.home)
        self.env = {key: value for key, value in os.environ.items() if not key.startswith(("COMPUTE_", "HEAVY_"))}
        self.env["HOME"] = self.home

    def run_demo(self, *args):
        result = subprocess.run(["sh", os.path.join(DEMO, "run.sh"), *args], env=self.env, capture_output=True,
                                text=True, timeout=120)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result

    def test_after_gate_passed_the_demo_shows_the_pr_status_and_the_host_and_that_nothing_left(self):
        result = self.run_demo()
        lines = result.stdout.splitlines()
        self.assertEqual(result.stderr, "")
        self.assertLessEqual(len(lines), 12, lines)
        after = lines.index("gate passed")
        self.assertEqual(lines[after + 1:after + 3], [STATUS, PLACED])
        self.assertEqual(lines[after + 3], "5. Run the batch on this machine: sh check.sh batch")
        self.assertIn("Nothing was posted and nothing left this machine.", lines[-2])
        self.assertEqual(os.listdir(self.home), [])

    def test_the_json_mode_prints_no_preview(self):
        self.assertNotIn("would", self.run_demo("--json").stdout)

    def test_the_host_comes_from_the_placement_and_follows_the_load(self):
        result = subprocess.run([sys.executable, "-c", FLIPPED, DEMO, DEMO], cwd=ROOT, env=self.env,
                                capture_output=True, text=True, timeout=120)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(result.stdout.splitlines()[-1],
                         "   With 2 hosts (simulated busy cores: mini-a 1 of 8, mini-b 6 of 8), smoke would run on mini-a.")


if __name__ == "__main__":
    unittest.main()
