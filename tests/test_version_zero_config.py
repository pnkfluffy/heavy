"""`heavy --version` needs no config: it prints the version line and exits 0 when the site settings that Heavy
finds cannot be read or validated.

Each call names its site file through COMPUTE_SITE_CONFIG, the first file Heavy looks for, so the result does not
depend on the home of the machine that runs the suite."""
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))
HEAVY = os.path.join(ROOT, "router", "heavy.py")
BROKEN_SITES = {"not JSON": "not json\n",
                "a JSON object without the site keys": '{"hosts": {}}\n',
                "an empty file": ""}


def version_line(root):
    """The --version line of the checkout at root: the release in VERSION, then the exact commit when root is a Git
    work tree (the tag it follows when the clone has tags)."""
    with open(os.path.join(root, "VERSION"), encoding="utf-8") as stream:
        release = stream.read().strip()
    if not os.path.exists(os.path.join(root, ".git")):
        return "heavy %s\n" % release
    described = git(root, "describe", "--tags", "--match", "v[0-9]*", "--always", "--dirty", "--abbrev=12")
    return "heavy %s (%s)\n" % (release, described) if described else "heavy %s\n" % release


def git(root, *args):
    """The output of a git command in root, or "" when git cannot read it (a copy with a partial .git)."""
    run = subprocess.run(["git", "-C", root, *args], capture_output=True, text=True)
    return run.stdout.strip() if run.returncode == 0 else ""


def run(args, site):
    env = dict(os.environ, COMPUTE_SITE_CONFIG=site)
    return subprocess.run([HEAVY, *args], cwd=ROOT, env=env, capture_output=True, text=True, timeout=120)


class VersionIsTheRealRelease(unittest.TestCase):
    def test_the_version_names_a_release_and_the_commit_of_this_checkout(self):
        with open(os.path.join(ROOT, "VERSION"), encoding="utf-8") as stream:
            self.assertRegex(stream.read(), r"^\d+\.\d+\.\d+\n$")
        line = run(["--version"], os.path.join(ROOT, "config", "site.example.json")).stdout
        head = git(ROOT, "rev-parse", "HEAD") if os.path.exists(os.path.join(ROOT, ".git")) else ""
        if head and git(ROOT, "describe", "--always"):
            self.assertRegex(line, r"^heavy \d+\.\d+\.\d+ \((v\d+\.\d+\.\d+-\d+-g)?%s(-dirty)?\)\n$" % head[:12])

    def test_a_copy_without_git_prints_the_release_alone(self):
        with tempfile.TemporaryDirectory() as folder:
            shutil.copytree(os.path.join(ROOT, "router"), os.path.join(folder, "router"),
                            ignore=shutil.ignore_patterns("__pycache__"))
            shutil.copyfile(os.path.join(ROOT, "VERSION"), os.path.join(folder, "VERSION"))
            result = subprocess.run([sys.executable, os.path.join(folder, "router", "heavy.py"), "--version"],
                                    cwd=folder, capture_output=True, text=True, timeout=120)
            self.assertEqual((result.returncode, result.stdout, result.stderr), (0, version_line(folder), ""))


class VersionNeedsNoConfig(unittest.TestCase):
    def expected(self):
        return version_line(ROOT)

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
