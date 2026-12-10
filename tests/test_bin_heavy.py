"""bin/heavy runs this checkout's heavy before anything is installed: from any folder, through a relative or an
absolute path, and through a second link to it."""
import os
import subprocess
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))
LAUNCHER = os.path.join(ROOT, "bin", "heavy")


def version(command, cwd):
    run = subprocess.run(command, cwd=cwd, capture_output=True, text=True, timeout=120)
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
