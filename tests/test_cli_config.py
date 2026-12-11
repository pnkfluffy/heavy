import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class CliConfig(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cls.tree = Path(temp.name) / "tree"
        for part in ("bin", "router", "config", "gh-tools", "pipeline"):
            shutil.copytree(ROOT / part, cls.tree / part, symlinks=True,
                            ignore=shutil.ignore_patterns("__pycache__", "routing.json", "site.json", "system.json"))
        shutil.copyfile(ROOT / "VERSION", cls.tree / "VERSION")

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)
        self.config = self.home / ".config" / "compute"
        self.config.mkdir(parents=True)
        self.passwd_home = self.home / "passwd-home"
        self.passwd_home.mkdir()
        (self.home / "sitecustomize.py").write_text(
            "import os, pwd\n"
            "lookup = pwd.getpwuid\n"
            "def getpwuid(uid):\n"
            "    row = lookup(uid)\n"
            "    return pwd.struct_passwd((*row[:5], os.environ['TEST_PASSWD_HOME'], row[6]))\n"
            "pwd.getpwuid = getpwuid\n")
        self.env = {key: value for key, value in os.environ.items() if not key.startswith(("COMPUTE_", "HEAVY_"))}
        self.env.update(HOME=str(self.home), HEAVY_HOME=str(self.home), TEST_PASSWD_HOME=str(self.passwd_home),
                        PYTHONPATH=str(self.home), PYTHONDONTWRITEBYTECODE="1")

    def run_cli(self, *args, entry="bin/heavy"):
        return self.run_python(self.tree / entry, *args)

    def run_python(self, *args):
        return subprocess.run([sys.executable, *args], env=self.env, cwd=self.home,
                              capture_output=True, text=True, timeout=30)

    def install_account_fleet(self):
        config = self.passwd_home / ".config" / "compute"
        config.mkdir(parents=True)
        (config / "routing.json").write_text('{"machines":{"account-fleet":{"backend":"ssh"}}}')
        return config

    def check_account_fleet(self, result):
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(result.stdout, 'machines.account-fleet.backend = "ssh"\n')

    def test_account_fleet_survives_a_different_home(self):
        self.install_account_fleet()
        del self.env["HEAVY_HOME"]
        self.check_account_fleet(self.run_cli("config", "show", "machines"))

    def test_account_fleet_survives_the_gate_child_home(self):
        config = self.install_account_fleet()
        site = json.loads((self.tree / "config" / "site.example.json").read_text())
        site["enrolled"] = {}
        site["hosts"]["agent_home"] = "account-fleet"
        site["paths"]["gate_home"] = "gate-home"
        (config / "site.json").write_text(json.dumps(site))
        (self.passwd_home / "gate-home").mkdir()
        del self.env["HEAVY_HOME"]
        self.env.update(HOME=str(self.passwd_home), PR_GATE_REPO="")
        result = self.run_python("-c", """
import os, subprocess, sys
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, sys.argv[1])
import pr_gate

def tick(**kwargs):
    env = pr_gate.Gate.submission_env(SimpleNamespace(slug="test/repo"), None)
    assert env["HOME"] == sys.argv[2], env["HOME"]
    child = subprocess.run([sys.executable, sys.argv[3], "config", "show", "machines"], env=env)
    raise SystemExit(child.returncode)

with patch.object(pr_gate.Gate, "__new__", return_value=SimpleNamespace(tick=tick)):
    pr_gate.main(["tick"])
""", self.tree / "gh-tools", self.passwd_home / "gate-home", self.tree / "bin" / "heavy")
        self.check_account_fleet(result)

    def test_empty_home_and_empty_override_use_the_account_fleet(self):
        self.install_account_fleet()
        del self.env["HEAVY_HOME"]
        for home, override in (("", None), (str(self.home), ""), (str(self.home), "  ")):
            with self.subTest(home=home, override=override):
                self.env["HOME"] = home
                if override is not None:
                    self.env["HEAVY_HOME"] = override
                self.check_account_fleet(self.run_cli("config", "show", "machines"))

    def check_error(self, result, *parts):
        self.assertNotEqual(result.returncode, 0, result.stdout)
        lines = result.stderr.splitlines()
        self.assertEqual(len(lines), 2, result.stderr)
        self.assertTrue(lines[0].startswith("[heavy] "), lines)
        for part in parts:
            self.assertIn(part, lines[0])
        self.assertTrue(lines[1].startswith("fix: "), lines)
        self.assertNotIn("Traceback", result.stderr)

    def test_fleet_commands_report_config_errors_in_two_lines(self):
        cases = (("system.json", '{"version":1,"hosts":{},"unexpected":true}', "unknown key"),
                 ("system.json", '{"version":1,"hosts":[]}', "/hosts"),
                 ("system.json", "{", "line 1"),
                 ("site.json", "{", "line 1"),
                 ("routing.json", "{", "line 1"))
        for name, data, problem in cases:
            path = self.config / name
            path.write_text(data)
            try:
                for entry in ("bin/heavy", "router/heavy.py", "router/cli/heavy.py"):
                    with self.subTest(entry=entry, name=name, problem=problem):
                        self.check_error(self.run_cli("true", entry=entry), name, problem)
            finally:
                path.unlink()

    def test_version_and_help_work_with_no_config_or_a_broken_config(self):
        version = (self.tree / "VERSION").read_text().split()
        expected = " ".join(["heavy"] + [word[:12] for word in version]) + "\n"
        for data in (None, "{", '{"version":1,"hosts":{},"unexpected":true}'):
            if data is not None:
                (self.config / "system.json").write_text(data)
            for entry in ("bin/heavy", "router/cli/heavy.py"):
                with self.subTest(entry=entry, config=data):
                    result = self.run_cli("--version", entry=entry)
                    self.assertEqual((result.returncode, result.stdout, result.stderr), (0, expected, ""))
                    result = self.run_cli("--help", entry=entry)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertIn("usage: heavy", result.stdout)

    def test_host_add_refuses_an_invalid_system_file_without_overwriting_it(self):
        path = self.config / "system.json"
        data = '{"version":1,"hosts":{},"unexpected":true}'
        path.write_text(data)
        help_result = self.run_cli("host", "add", "--help")
        self.assertEqual(help_result.returncode, 0, help_result.stderr)
        self.check_error(self.run_cli("host", "add"), "system.json", "unknown key")
        self.assertEqual(path.read_text(), data)
        self.assertFalse((self.config / "local-only.json").exists())

    def test_host_add_uses_heavy_home_and_works_with_an_unrelated_broken_site(self):
        passwd_config = self.passwd_home / ".config" / "compute"
        passwd_config.mkdir(parents=True)
        sentinel = passwd_config / "system.json"
        sentinel.write_text("{")
        self.env.update(HOME=str(self.passwd_home), HEAVY_HOME="  ./../" + self.home.name + "  ")
        (self.config / "site.json").write_text("{")
        result = self.run_cli("host", "add")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(json.loads((self.config / "local-only.json").read_text())["mode"], "local-only")
        self.assertEqual({p for p in self.passwd_home.rglob("*") if p.is_file()}, {sentinel})
        self.assertEqual(sentinel.read_text(), "{")

    def test_gate_reports_bad_project_config_with_a_fix(self):
        (self.home / ".ci").mkdir()
        (self.home / ".ci" / "factory.json").write_text("{")
        self.check_error(self.run_cli("gate"), "factory.json")

    def test_config_check_reports_syntax_and_validation_errors_with_a_fix(self):
        path = self.home / "routing.json"
        for data, problem, code in (("{", "line 1", 2),
                                    ('{"machines":[]}', "machines is not a map", 1)):
            with self.subTest(problem=problem):
                path.write_text(data)
                result = self.run_cli("config-check", path)
                self.assertEqual(result.returncode, code, result.stderr)
                self.assertEqual(result.stdout, "")
                self.check_error(result, "routing.json", problem)
