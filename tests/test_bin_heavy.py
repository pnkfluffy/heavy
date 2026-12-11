"""bin/heavy runs this checkout's heavy before anything is installed: from any folder, through a relative or an
absolute path, and through a second link to it.

Every call reads the site template of this checkout through COMPUTE_SITE_CONFIG, as tests/run.sh sets it, so the
result is the same on a machine with a Heavy config in its home, alone or in the suite."""
import os
import subprocess
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))
LAUNCHER = os.path.join(ROOT, "bin", "heavy")
TEMPLATE_SITE = os.path.join(ROOT, "config", "site.example.json")


def version(command, cwd):
    env = dict(os.environ, COMPUTE_SITE_CONFIG=TEMPLATE_SITE)
    run = subprocess.run(command, cwd=cwd, env=env, capture_output=True, text=True, timeout=120)
    return run.returncode, run.stdout, run.stderr


class BinHeavy(unittest.TestCase):
    def test_bin_heavy_prints_the_version_of_router_heavy_py_from_any_folder(self):
        expected = version([os.path.join(ROOT, "router", "heavy.py"), "--version"], ROOT)
        self.assertEqual(expected[0], 0, expected)
        self.assertTrue(expected[1].startswith("heavy "), expected)
        with tempfile.TemporaryDirectory() as folder:
            elsewhere = os.path.realpath(folder)
            link = os.path.join(elsewhere, "heavy")
            os.symlink(LAUNCHER, link)
            calls = {"relative, from the checkout": (["./bin/heavy", "--version"], ROOT),
                     "relative, from another folder": ([os.path.relpath(LAUNCHER, elsewhere), "--version"], elsewhere),
                     "absolute, from another folder": ([LAUNCHER, "--version"], elsewhere),
                     "a second link, from another folder": ([link, "--version"], elsewhere)}
            for name, (command, cwd) in calls.items():
                with self.subTest(name):
                    self.assertEqual(version(command, cwd), expected)


if __name__ == "__main__":
    unittest.main()
