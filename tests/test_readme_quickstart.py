"""The README's own-repository path as a stranger runs it: the commands of "Your own repo", "Add machines" and
"Gate a GitHub PR", in a copy of this tree with no config/site.json, config/routing.json or config/system.json and
a passwd home with no ~/.config/compute.

`heavy` on the PATH is a stand-in that runs router/heavy.py with the passwd home of the test and a stand-in ssh that
answers the host checks of `heavy host add`. With no host added, and for `heavy gate`, it runs the command as heavy
does. With a fleet, `heavy <cmd>` runs as `heavy where <cmd>` with probes on this machine: the test places the job
and starts nothing. `./router/heavy.py install` runs as it is, with the passwd home of the test; `heavy` stays the
stand-in, first on the PATH. gh, node and git push are stand-ins; the lines that set up Git credentials are left out.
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
SITE = '''import os, pwd
real = pwd.getpwuid(os.getuid())
fake = pwd.struct_passwd((real.pw_name, "x", real.pw_uid, real.pw_gid, "", os.environ["QS_HOME"], "/bin/sh"))
pwd.getpwuid = lambda uid: fake
'''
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
import no_hosts, onboard
state = no_hosts.state(os.path.dirname(onboard.SYSTEM), os.path.isfile(onboard.SYSTEM))
if args[:2] in (["host", "add"], ["project", "add"]):
    onboard.SSH, onboard.RSYNC = os.path.join(bin_dir, "fake-ssh"), os.path.join(bin_dir, "rsync")
    sys.exit(onboard.main(args, state))
here = state != no_hosts.FLEET or args[:1] == ["gate"]
sys.argv = ["heavy", *args] if here or args[:1] == ["where"] else ["heavy", "where", *args]
import heavy
if here:
    sys.exit(heavy.cli())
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
    return [line for line in textwrap.dedent(found).splitlines() if not any(line.startswith(skip) for skip in SKIPPED)]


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
        with open(os.path.join(app, "Makefile"), "w") as stream:
            stream.write("test:\n\t@echo toy tests ok\n")
        for argv in (["init", "-q", "-b", "main"], ["remote", "add", "origin", "https://github.com/octo/myapp.git"],
                     ["add", "-A"], ["-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-q",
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

    def sh(self, lines, env=None):
        return subprocess.run(["/bin/sh", "-eu", "-c", "\n".join(lines)], cwd=self.tree, env=env or self.env,
                              capture_output=True, text=True, timeout=180)

    def system(self):
        with open(os.path.join(self.home, ".config", "compute", "system.json"), encoding="utf-8") as stream:
            return json.load(stream)

    def test_your_own_repo_runs_and_gates_with_no_host_added(self):
        lines = block(self.readme, "### Your own repo (2 minutes)")
        self.assertEqual(lines[0], "./router/heavy.py install")
        site = os.path.join(os.path.dirname(self.home), "site")
        os.mkdir(site)
        with open(os.path.join(site, "sitecustomize.py"), "w", encoding="utf-8") as stream:
            stream.write(SITE)
        path = os.pathsep.join(filter(None, (site, self.env.get("PYTHONPATH"))))
        result = self.sh(lines, dict(self.env, PYTHONPATH=path))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        link, bin_dir = os.path.join(self.home, ".local/bin/heavy"), os.path.join(self.home, ".local/bin")
        self.assertEqual(os.path.realpath(link), os.path.realpath(os.path.join(self.tree, "router", "heavy.py")))
        with open(os.path.join(self.home, ".profile"), encoding="utf-8") as stream:
            self.assertEqual(stream.read(), 'export PATH=%s:"$PATH"  # added by heavy install\n' % bin_dir)
        self.assertEqual(result.stderr.splitlines()[0], "")
        notice = result.stderr.splitlines()[1:]
        self.assertEqual(len(notice), 1)
        self.assertTrue(notice[0].startswith("[heavy] no host added: "), notice)
        out = result.stdout.splitlines()
        self.assertEqual(out[:5], [
            "linked %s -> %s" % (link, os.path.realpath(os.path.join(self.tree, "router", "heavy.py"))),
            "%s is not on your PATH: added it to %s for new shells" % (bin_dir, os.path.join(self.home, ".profile")),
            "for this shell: run this line too, as only a new shell reads %s" % os.path.join(self.home, ".profile"),
            'export PATH=%s:"$PATH"' % bin_dir, "toy tests ok"])
        preview = out.index("PR gate preview: a pull request of HEAD into main, checked on this machine with no GitHub "
                            "and no SSH host; nothing is posted")
        self.assertRegex(out[preview - 3], r"^gate green: 1 check passed in ")
        self.assertRegex(out[-4], r"^gate green: 1 check passed in ")
        self.assertEqual(out[-3], "would post: nothing yet: the PR gate reads .ci/factory.json from main, and main has "
                                  "none")
        self.assertTrue(out[-2].startswith('once it is on main, this result would post: ci-cd/gate success on the new '
                                           'tip of main: "main: test pass"'), out)
        out = out[4:preview]
        app = os.path.join(self.home, "code", "myapp")
        with open(os.path.join(app, ".ci", "factory.json"), encoding="utf-8") as stream:
            self.assertEqual(json.load(stream)["gate"]["checks"][0]["run"], ["make", "test"])
        self.assertFalse(os.path.exists(os.path.join(self.home, ".config", "compute")))
        shown = re.search(r"## Before you add a machine\n.*?```text\n(.*?)\n```", self.readme, re.S).group(1)
        self.assertEqual(shown.splitlines()[:4], ["$ heavy make test", notice[0], "toy tests ok", "$ heavy gate"])
        ran = [line for line in out if line.startswith(("[1/1]", "toy ", "gate "))][1:]
        self.assertEqual(shown.splitlines()[4:], [re.sub(r"in \d+\.\d s", "in 0.0 s", line) for line in ran])

    def test_add_machines_adds_two_hosts_and_places_a_job(self):
        result = self.sh(block(self.readme, "## Add machines (5 minutes)"))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.system(), {"version": 1, "hosts": {
            "local": {"ssh": "localhost", "os": "linux"}, "mini": {"ssh": "me@mini.local", "os": "darwin"}}})
        picks = [line for line in result.stdout.splitlines() if re.match(r"(local|mini) \(", line)]
        self.assertEqual(len(picks), 2, result.stdout)
        self.assertEqual(picks[0], picks[1])
        added = re.search(r"`heavy host add mini me@mini.local` prints:\n\n```text\n(.*?)\n```", self.readme, re.S)
        out = [line.replace(self.home, "~") for line in result.stdout.splitlines()]
        self.assertEqual(out[out.index(added.group(1).splitlines()[0]) + 1], added.group(1).splitlines()[1])
        shape = lambda line: re.sub(r"^\S+ \(|\d+(\.\d+)?", "N", line)
        where = re.search(r"`heavy where make test` ends with:\n\n```text\n(.*?)\n```", self.readme, re.S)
        busy = [line for line in out if line.startswith("busy%: ")]
        self.assertEqual([shape(line) for line in where.group(1).splitlines()], [shape(busy[0]), shape(picks[0])])

    def test_the_gate_section_enrolls_the_repository_with_a_valid_starter(self):
        result = self.sh(block(self.readme, "## Add machines (5 minutes)") + block(self.readme, "### Gate a GitHub PR"))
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

    def test_the_wire_your_own_repo_file_is_a_valid_gate(self):
        found = re.search(r"### Wire your own repo\n.*?```json\n(.*?)\n```", self.readme, re.S)
        app = os.path.join(self.home, "code", "myapp")
        os.makedirs(os.path.join(app, ".ci"))
        with open(os.path.join(app, ".ci", "factory.json"), "w", encoding="utf-8") as stream:
            stream.write(found.group(1))
        result = self.sh(block(self.readme, "Put your own test command in `run`"))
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
