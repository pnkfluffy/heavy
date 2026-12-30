"""bin/heavy runs this checkout's heavy before anything is installed: from any folder, and through links to it."""
import os
import subprocess
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))
LAUNCHER = os.path.join(ROOT, "bin", "heavy")


def heavy(program, cwd, option="--help"):
    env = dict(os.environ, COMPUTE_SITE_CONFIG=os.path.join(ROOT, "config", "site.example.json"))
    run = subprocess.run([program, option], cwd=cwd, env=env, capture_output=True, text=True, timeout=120)
    return run.returncode, run.stdout, run.stderr


@unittest.skipUnless(os.path.isfile(LAUNCHER), "bin/heavy is at the top of the published tree only")
class BinHeavy(unittest.TestCase):
    def test_every_way_to_call_bin_heavy_runs_this_checkout(self):
        expected = heavy(os.path.join(ROOT, "router", "heavy.py"), ROOT)
        self.assertIn("usage: heavy", expected[1], expected)
        with tempfile.TemporaryDirectory() as folder:
            elsewhere = os.path.realpath(folder)
            absolute, relative = (os.path.join(elsewhere, name) for name in ("absolute", "relative"))
            os.symlink(LAUNCHER, absolute)
            os.symlink(os.path.relpath(LAUNCHER, elsewhere), relative)
            second = os.path.join(elsewhere, "second")
            os.symlink("relative", second)
            for program, cwd in (("./bin/heavy", ROOT), (LAUNCHER, elsewhere), (absolute, "/"), (relative, "/"),
                                 (second, "/")):
                with self.subTest(program):
                    self.assertEqual(heavy(program, cwd), expected)

    def test_a_refused_option_keeps_its_exit_code(self):
        self.assertEqual(heavy(LAUNCHER, "/", "--no-such-option")[0], 1)


if __name__ == "__main__":
    unittest.main()
