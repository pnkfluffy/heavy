"""The README's own-repository path as a stranger runs it: the commands of "Gate your own repository", "Run any
command on this machine", "Add another machine and gate PRs" and "Gate a GitHub PR", in a copy of this tree with no
config/site.json, config/routing.json or config/system.json and a passwd home with no ~/.config/compute.

`heavy` on the PATH is a stand-in that runs router/heavy.py with the passwd home of the test, a stand-in ssh that
answers the host checks of `heavy host add`, and jobs placed with probes on this machine. `heavy gate` runs for
real. `heavy <cmd>` runs as `heavy where <cmd>`: the test places the job and starts nothing. gh, node and git push
are stand-ins; the lines that set up Git credentials are left out, and so is the `export PATH` part of the link
line, which would put the linked router/heavy.py before the stand-in.
"""
import json
import os
import re
import shutil
import subprocess
import tempfile
import textwrap
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
README = os.path.join(ROOT, "README.md")
LOCAL_CONFIG = ("config/site.json", "config/routing.json", "config/system.json")
SKIPPED = ("gh auth ", "git push")
PATH_EXPORT = ' && export PATH="$HOME/.local/bin:$PATH"'
OWN, HERE, MORE, PR = ("## Gate your own repository", "## Run any command on this machine",
                       "## Add another machine and gate PRs", "### Gate a GitHub PR")
HEAVY = r'''#!/usr/bin/env python3
import os, pwd, subprocess, sys
from unittest import mock
home, tree, bin_dir = os.environ["QS_HOME"], os.environ["QS_TREE"], os.environ["QS_BIN"]
class P(object):
    pw_dir = home
    pw_name = "quickstart"
pwd.getpwuid = lambda uid: P
sys.path.insert(0, os.path.join(tree, "router"))
args = sys.argv[1:]
if args[:2] in (["host", "add"], ["project", "add"]):
    import no_hosts, onboard
    onboard.SSH, onboard.RSYNC = os.path.join(bin_dir, "fake-ssh"), os.path.join(bin_dir, "rsync")
    sys.exit(onboard.main(args, no_hosts.state(os.path.dirname(onboard.SYSTEM), os.path.isfile(onboard.SYSTEM))))
if args[:1] == ["gate"]:
    import local_gate
    sys.exit(local_gate.main(args[1:]))
sys.argv = ["heavy", "where", *args]
import heavy
probe = {"tools": [], "ncpu": 2, "load": [0, 0, 0], "mem_free_pct": 80, "mem_used_pct": 20, "cpu_busy": 0,
         "platform": "linux", "running": []}
healthy = ("synthetic 419430400 209715200 209715200 50% /\nSWAP total = 0.00M  used = 0.00M  free = 0.00M\n"
           "PRESSURE 1\nSwapins: 0.\nSwapouts: 0.\n")
def here(self, command, timeout=20, **kw):
    if command.startswith("/bin/df -Pk ~"):  # the disk and memory probe: 200 GB free, no swap or pressure
        return subprocess.CompletedProcess(command, 0, healthy, "")
    return subprocess.run(["/bin/sh", "-c", command], capture_output=True, text=True, timeout=timeout)
with mock.patch.object(heavy.SSHBackend, "probe", return_value=probe), mock.patch.object(heavy.SSHBackend, "_ssh", here):
    raise SystemExit(heavy.main())
'''
SSH = """#!/bin/sh
case "$*" in
  *mini*) printf 'Darwin\\n' ;;
  *) printf 'Linux\\n' ;;
esac
printf 'python3=yes\\ngit=yes\\nrsync  version 3.2.7  protocol version 31\\n'
"""
STUBS = {
    "fake-ssh": SSH,
    "rsync": "#!/bin/sh\necho 'rsync  version 3.2.7  protocol version 31'\n",
    "node": "#!/bin/sh\necho v22.11.0\n",
    "gh": """#!/bin/sh
case "$*" in
  "api user --jq .login") echo octo ;;
  "api repos/octo/myapp --jq .default_branch") echo main ;;
  "api repos/octo/myapp --jq .id") echo 4242 ;;
  *) echo "unexpected gh $*" >&2; exit 1 ;;
esac
""",
}


def block(text, start):
    """The shell lines of the first sh block after start."""
    found = re.search(r"```sh\n(.*?)\n\s*```", text[text.index(start):], re.S).group(1)
    return [line.replace(PATH_EXPORT, "") for line in textwrap.dedent(found).splitlines()
            if not any(line.startswith(skip) for skip in SKIPPED)]


@unittest.skipUnless(os.path.isfile(README), "README.md is at the top of the published tree only")
class ReadmeQuickStartTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.mkdtemp(prefix="readme-quickstart-")
        self.addCleanup(shutil.rmtree, work)
        self.tree, self.home, self.bin = (os.path.join(work, name) for name in ("tree", "home", "bin"))
        shutil.copytree(ROOT, self.tree, symlinks=True,
                        ignore=shutil.ignore_patterns(".git", "__pycache__", "node_modules"))
        for rel in LOCAL_CONFIG:
            path = os.path.join(self.tree, rel)
            if os.path.exists(path):
                os.remove(path)
        os.makedirs(os.path.join(self.home, ".ssh"))
        open(os.path.join(self.home, ".ssh", "config"), "w").close()
        os.mkdir(self.bin)
        for name, text in dict(STUBS, heavy=HEAVY).items():
            with open(os.path.join(self.bin, name), "w", encoding="utf-8") as stream:
                stream.write(text)
            os.chmod(os.path.join(self.bin, name), 0o755)
        app = os.path.join(self.home, "code", "myapp")
        os.makedirs(app)
        with open(os.path.join(app, "package.json"), "w") as stream:
            stream.write('{"scripts": {"test": "node test.js"}}\n')
        with open(os.path.join(app, "package-lock.json"), "w") as stream:
            stream.write("{}\n")
        for argv in (["init", "-q", "-b", "main"], ["remote", "add", "origin", "https://github.com/octo/myapp.git"],
                     ["-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-q", "--allow-empty",
                      "-m", "start"]):
            subprocess.run(["git", "-C", app, *argv], check=True)
        with open(README, encoding="utf-8") as stream:
            self.readme = stream.read()
        self.env = {"HOME": self.home, "PATH": self.bin + os.pathsep + os.environ.get("PATH", os.defpath),
                    "LANG": "C.UTF-8", "PYTHONDONTWRITEBYTECODE": "1", "QS_HOME": self.home, "QS_TREE": self.tree,
                    "QS_BIN": self.bin, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.invalid",
                    "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.invalid"}
        if os.environ.get("PYTHONPATH"):
            self.env["PYTHONPATH"] = os.environ["PYTHONPATH"]

    def sh(self, lines):
        return subprocess.run(["/bin/sh", "-eu", "-c", "\n".join(lines)], cwd=self.tree, env=self.env,
                              capture_output=True, text=True, timeout=180)

    def system(self):
        with open(os.path.join(self.home, ".config", "compute", "system.json"), encoding="utf-8") as stream:
            return json.load(stream)

    def link(self):
        """The line that puts `heavy` on the PATH: the first command of the own-repository block."""
        return [line for line in block(self.readme, OWN) if not line.startswith("#")][:1]

    def test_the_own_repository_block_links_heavy_and_gates_the_checkout(self):
        app = os.path.join(self.home, "code", "myapp")
        with open(os.path.join(app, "Makefile"), "w", encoding="utf-8") as stream:
            stream.write("test:\n\t@echo tests ok\n")
        self.assertIn(PATH_EXPORT, self.readme)
        result = self.sh(block(self.readme, OWN))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue(os.path.islink(os.path.join(self.home, ".local/bin/heavy")))
        with open(os.path.join(app, ".ci", "factory.json"), encoding="utf-8") as stream:
            self.assertEqual(json.load(stream)["gate"]["checks"], [{"id": "test", "run": ["make", "test"]}])
        shown = re.search(r"```text\n(.*?)\n```", self.readme[self.readme.index(OWN):], re.S).group(1)
        self.assertIn("gate green: 1 check passed", shown)
        self.assertIn(re.sub(r"\d+\.\d s", "N s", shown), re.sub(r"\d+\.\d s", "N s", result.stdout))

    def test_the_run_any_command_block_adds_this_machine_and_places_a_job(self):
        result = self.sh(self.link() + block(self.readme, HERE))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.system(), {"version": 1, "hosts": {"local": {"ssh": "localhost", "os": "linux"}}})
        self.assertRegex(result.stdout.splitlines()[-1], r"^local \(")
        self.assertTrue(os.path.islink(os.path.join(self.home, ".local/bin/heavy")))

    def test_the_add_another_machine_block_adds_two_hosts_and_places_a_job(self):
        result = self.sh(self.link() + block(self.readme, HERE) + block(self.readme, MORE))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.system(), {"version": 1, "hosts": {
            "local": {"ssh": "localhost", "os": "linux"}, "mini": {"ssh": "me@mini.local", "os": "darwin"}}})
        self.assertRegex(result.stdout.splitlines()[-1], r"^(local|mini) \(")

    def test_the_gate_section_enrolls_the_repository_with_a_valid_starter(self):
        result = self.sh(self.link() + block(self.readme, HERE) + block(self.readme, MORE) + block(self.readme, PR))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        system = self.system()
        self.assertEqual(system["projects"], {"myapp": {"repo": "octo/myapp", "repo_id": 4242, "branch": "main"}})
        self.assertEqual((system["pushers"], system["gate_publisher"]), (["octo"], "octo"))
        app = os.path.join(self.home, "code", "myapp")
        check = subprocess.run(["python3", os.path.join(self.tree, "pipeline", "cli.py"), "validate", "--tree", app,
                                "--project", "myapp"], capture_output=True, text=True, timeout=60, env=self.env)
        self.assertEqual(check.returncode, 0, check.stdout + check.stderr)
        log = subprocess.run(["git", "-C", app, "show", "--stat", "--format=%s", "HEAD"], capture_output=True,
                             text=True, check=True).stdout
        self.assertIn("Add the Heavy gate", log)
        self.assertIn(".ci/factory.json", log)

    def test_the_gate_file_of_the_readme_passes_both_dry_runs(self):
        found = re.search(r"### Edit the gate file\n.*?```json\n(.*?)\n```", self.readme, re.S)
        app = os.path.join(self.home, "code", "myapp")
        os.makedirs(os.path.join(app, ".ci"))
        with open(os.path.join(app, ".ci", "factory.json"), "w", encoding="utf-8") as stream:
            stream.write(found.group(1))
        dry_runs = re.findall(r"`(python3 pipeline/cli\.py (?:validate|plan gate) --tree ~/code/myapp)`", self.readme)
        self.assertEqual(len(dry_runs), 2, dry_runs)
        result = self.sh(dry_runs)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("valid: ", result.stdout)
        self.assertEqual([step["run"] for step in json.loads(result.stdout[result.stdout.index("{"):])["steps"]],
                         [["make", "test"]])

    def test_the_ciq_step_names_the_routing_file_with_one_key(self):
        found = re.search(r"Then write `~/.config/compute/routing.json` with one key:\n\n```json\n(.*?)\n```",
                          self.readme, re.S)
        self.assertEqual(json.loads(found.group(1)), {"version": 1, "local_fallback": False})


if __name__ == "__main__":
    unittest.main()
