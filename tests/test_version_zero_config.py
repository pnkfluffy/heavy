"""`heavy --version` needs no config: `router/heavy.py` and the launcher `router/cli/heavy.py` print the version
line and exit 0 when the site settings that Heavy finds cannot be read or validated.

Each call names its site file through COMPUTE_SITE_CONFIG, the first file Heavy looks for, so the result does not
depend on the home of the machine that runs the suite."""
import os
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))
HEAVY = os.path.join(ROOT, "router", "heavy.py")
BROKEN_SITES = {"not JSON": "not json\n",
                "a JSON object without the site keys": '{"hosts": {}}\n',
                "an empty file": ""}


def run(args, site):
    env = dict(os.environ, COMPUTE_SITE_CONFIG=site)
    return subprocess.run([HEAVY, *args], cwd=ROOT, env=env, capture_output=True, text=True, timeout=120)


class VersionNeedsNoConfig(unittest.TestCase):
    def expected(self):
        with open(os.path.join(ROOT, "VERSION"), encoding="utf-8") as stream:
            return " ".join(["heavy"] + [word[:12] for word in stream.read().split()]) + "\n"

    def test_version_prints_the_version_line_with_a_site_file_that_heavy_cannot_read(self):
        with tempfile.TemporaryDirectory() as folder:
            for name, text in BROKEN_SITES.items():
                site = os.path.join(folder, "site.json")
                with open(site, "w", encoding="utf-8") as stream:
                    stream.write(text)
                with self.subTest(name):
                    result = run(["--version"], site)
                    self.assertEqual((result.returncode, result.stdout, result.stderr), (0, self.expected(), ""))

    def test_a_program_that_imports_heavy_still_prints_the_version_line(self):
        launcher = os.path.join(ROOT, "router", "cli", "heavy.py")
        env = dict(os.environ, COMPUTE_SITE_CONFIG=os.path.join(ROOT, "config", "site.example.json"))
        result = subprocess.run([sys.executable, launcher, "heavy", "--version"], cwd=ROOT, env=env,
                                capture_output=True, text=True, timeout=120)
        self.assertEqual((result.returncode, result.stdout), (0, self.expected()), result.stderr)

    def test_the_launcher_prints_the_version_line_with_a_site_file_that_heavy_cannot_read(self):
        launcher = os.path.join(ROOT, "router", "cli", "heavy.py")
        with tempfile.TemporaryDirectory() as folder:
            for name, text in BROKEN_SITES.items():
                site = os.path.join(folder, "site.json")
                with open(site, "w", encoding="utf-8") as stream:
                    stream.write(text)
                with self.subTest(name):
                    env = dict(os.environ, COMPUTE_SITE_CONFIG=site)
                    result = subprocess.run([sys.executable, launcher, "heavy", "--version"], cwd=ROOT, env=env,
                                            capture_output=True, text=True, timeout=120)
                    self.assertEqual((result.returncode, result.stdout, result.stderr), (0, self.expected(), ""))

    def test_the_broken_site_file_still_stops_a_command_that_needs_config(self):
        with tempfile.TemporaryDirectory() as folder:
            site = os.path.join(folder, "site.json")
            with open(site, "w", encoding="utf-8") as stream:
                stream.write(BROKEN_SITES["not JSON"])
            result = run(["status"], site)
            self.assertNotEqual(result.returncode, 0)
            self.assertNotEqual(result.stderr, "")


if __name__ == "__main__":
    unittest.main()
