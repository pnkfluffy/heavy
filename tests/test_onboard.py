"""heavy host add and heavy project add (router/onboard.py) on an account with no config.

ssh, rsync, gh and node are stand-in scripts in a temporary folder: the ssh stand-in logs its arguments and prints
the answer of the case, so no test reaches a host or GitHub.
"""
import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import onboard  # noqa: E402
import system_config  # noqa: E402

GOOD = "Linux\npython3=yes\ngit=yes\nrsync  version 3.2.7  protocol version 31\n"
SSH = """#!/bin/sh
printf '%s\\n' "$*" >> "$(dirname "$0")/ssh.log"
cat "$(dirname "$0")/answer"
exit "$(cat "$(dirname "$0")/code")"
"""
RSYNC = "#!/bin/sh\necho 'rsync  version 3.2.7  protocol version 31'\n"
GH = """#!/bin/sh
case "$*" in
  "api user --jq .login") echo octo ;;
  "api repos/octo/myapp --jq .default_branch") echo main ;;
  "api repos/octo/myapp --jq .id") echo 4242 ;;
  *) echo "unexpected gh $*" >&2; exit 1 ;;
esac
"""
NODE = "#!/bin/sh\necho v22.11.0\n"


@contextlib.contextmanager
def folder(path):
    before = os.getcwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(before)


def script(path, text):
    with open(path, "w", encoding="utf-8") as stream:
        stream.write(text)
    os.chmod(path, 0o755)


class Onboard(unittest.TestCase):
    def setUp(self):
        work = tempfile.mkdtemp(prefix="onboard-")
        self.addCleanup(shutil.rmtree, work)
        self.work, self.bin = work, os.path.join(work, "bin")
        os.mkdir(self.bin)
        self.system = os.path.join(work, "home", ".config", "compute", "system.json")
        ssh_config = os.path.join(work, "ssh_config")
        open(ssh_config, "w").close()
        script(os.path.join(work, "fake-ssh"), SSH)
        script(os.path.join(work, "rsync"), RSYNC)
        script(os.path.join(self.bin, "gh"), GH)
        self.answer(GOOD)
        for patch in (mock.patch.object(onboard, "SYSTEM", self.system), mock.patch.object(onboard, "SSH_CONFIG", ssh_config),
                      mock.patch.object(onboard, "SSH", os.path.join(work, "fake-ssh")),
                      mock.patch.object(onboard, "RSYNC", os.path.join(work, "rsync")),
                      mock.patch.object(onboard, "gate_site", lambda: os.path.join(os.path.dirname(self.system),
                                                                                    "site.json")),
                      mock.patch.dict(os.environ, PATH=self.bin + os.pathsep + os.environ["PATH"])):
            patch.start()
            self.addCleanup(patch.stop)

    def answer(self, text, code=0):
        with open(os.path.join(self.work, "answer"), "w") as stream:
            stream.write(text)
        with open(os.path.join(self.work, "code"), "w") as stream:
            stream.write(str(code))

    def heavy(self, *argv, cwd=None):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out), folder(cwd or self.work):
            code = onboard.main(list(argv))
        return code, out.getvalue()

    def written(self):
        with open(self.system, encoding="utf-8") as stream:
            return json.load(stream)

    def ssh_calls(self):
        with open(os.path.join(self.work, "ssh.log")) as stream:
            return stream.read().splitlines()


class HostAdd(Onboard):
    def test_no_argument_adds_this_machine_as_local_in_a_new_system_file(self):
        code, out = self.heavy("host", "add")
        self.assertEqual(code, 0, out)
        self.assertEqual(self.written(), {"version": 1, "hosts": {"local": {"ssh": "localhost", "os": "linux"}}})
        self.assertEqual(system_config.check(self.written()), [])
        self.assertIn("added host local", out)
        call = self.ssh_calls()[0]
        self.assertIn("-o BatchMode=yes", call)
        self.assertNotIn("StrictHostKeyChecking", call)
        self.assertIn(" localhost ", call)

    def test_the_same_row_again_is_already_added_and_writes_nothing(self):
        self.heavy("host", "add")
        before = os.stat(self.system).st_mtime_ns
        code, out = self.heavy("host", "add")
        self.assertEqual((code, out.splitlines()[0]), (0, 'already added: local ({"ssh": "localhost", "os": "linux"})'))
        self.assertEqual(os.stat(self.system).st_mtime_ns, before)
        self.assertEqual(len(self.ssh_calls()), 2)

    def test_another_row_for_the_same_name_needs_replace(self):
        self.heavy("host", "add")
        code, out = self.heavy("host", "add", "local", "me@box.local")
        self.assertEqual(code, 1)
        self.assertIn("local is a host with another row", out)
        self.assertEqual(self.written()["hosts"]["local"]["ssh"], "localhost")
        self.assertEqual(self.heavy("host", "add", "local", "me@box.local", "--replace")[0], 0)
        self.assertEqual(self.written()["hosts"]["local"]["ssh"], "me@box.local")

    def test_a_lan_host_joins_the_file_and_every_other_byte_stays(self):
        self.heavy("host", "add")
        with open(self.system, encoding="utf-8") as stream:
            first = stream.read()
        self.answer(GOOD.replace("Linux", "Darwin"))
        code, out = self.heavy("host", "add", "mini", "me@mini.local", "--offers", "browser")
        self.assertEqual(code, 0, out)
        self.assertEqual(self.written()["hosts"], {"local": {"ssh": "localhost", "os": "linux"},
                                                   "mini": {"ssh": "me@mini.local", "os": "darwin",
                                                            "offers": ["browser"]}})
        with open(self.system, encoding="utf-8") as stream:
            self.assertTrue(stream.read().startswith(first[:first.index("}")]))
        self.assertIn(" me@mini.local ", self.ssh_calls()[-1])

    def test_each_failed_check_prints_one_fix_line_and_nothing_is_written(self):
        self.answer("Linux\nrsync  version 3.0.9  protocol version 30\n")
        code, out = self.heavy("host", "add")
        self.assertEqual(code, 1)
        fixes = [line for line in out.splitlines() if line.startswith("fix: ")]
        self.assertEqual(len(fixes), 3, out)
        self.assertTrue(any("/usr/bin/python3" in line for line in fixes))
        self.assertTrue(any("Git" in line for line in fixes))
        self.assertTrue(any("rsync 3.1 or later" in line and "3.0.9" in line for line in fixes))
        self.assertFalse(os.path.exists(self.system))

    def test_an_ssh_that_needs_a_prompt_is_one_fix_line(self):
        self.answer("", 255)
        code, out = self.heavy("host", "add", "mini", "me@mini.local")
        self.assertEqual(code, 1)
        self.assertEqual(len([line for line in out.splitlines() if line.startswith("fix: ")]), 1, out)
        self.assertIn("ssh-copy-id me@mini.local", out)
        self.assertFalse(os.path.exists(self.system))

    def test_a_failed_add_on_a_machine_with_no_config_says_that_commands_already_run_here(self):
        self.answer("", 255)
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out), folder(self.work):
            code = onboard.main(["host", "add"], runs_here=True)
        self.assertEqual(code, 1)
        last = out.getvalue().splitlines()[-1]
        self.assertIn("`heavy <cmd>` already runs commands on this machine", last)
        self.assertTrue(last.endswith("examples/demo/run.sh"), last)
        self.assertNotIn("already runs", self.heavy("host", "add")[1])
        self.assertFalse(os.path.exists(self.system))

    def test_a_system_file_in_a_deployed_release_is_refused(self):
        release = os.path.join(self.work, "releases", "d" * 40)
        os.makedirs(os.path.join(release, "config"))
        open(os.path.join(release, "DEPLOY.json"), "w").close()
        target = os.path.join(release, "config", "system.json")
        with open(target, "w") as stream:
            json.dump({"version": 1, "hosts": {"box": {"ssh": "box"}}}, stream)
        os.makedirs(os.path.dirname(self.system))
        os.symlink(target, self.system)
        code, out = self.heavy("host", "add")
        self.assertEqual(code, 1)
        self.assertIn("is in the deployed release", out)
        self.assertFalse(os.path.exists(os.path.join(self.work, "ssh.log")))
        with open(target) as stream:
            self.assertEqual(json.load(stream)["hosts"], {"box": {"ssh": "box"}})


class ProjectAdd(Onboard):
    def setUp(self):
        super().setUp()
        self.repo = os.path.join(self.work, "myapp")
        os.mkdir(self.repo)
        for argv in (["init", "-q", "-b", "main"], ["remote", "add", "origin", "git@github.com:octo/myapp.git"]):
            subprocess.run(["git", "-C", self.repo, *argv], check=True)
        self.heavy("host", "add")

    def file(self, rel, text=None):
        path = os.path.join(self.repo, rel)
        if text is not None:
            with open(path, "w", encoding="utf-8") as stream:
                stream.write(text)
        with open(path, encoding="utf-8") as stream:
            return stream.read()

    def test_npm_test_gets_a_starter_that_the_engine_accepts_and_the_repository_is_enrolled(self):
        script(os.path.join(self.bin, "node"), NODE)
        self.file("package.json", '{"scripts": {"test": "node test.js"}}\n')
        self.file("package-lock.json", "{}\n")
        code, out = self.heavy("project", "add", "--", "npm", "test", cwd=self.repo)
        self.assertEqual(code, 0, out)
        self.assertEqual(json.loads(self.file(".ci/factory.json")),
                         {"version": 2, "type": "direct", "toolchain": {"install": ["npm", "ci"]},
                          "gate": {"checks": [{"id": "test", "run": ["npm", "test"]}]}})
        self.assertEqual(self.file(".node-version"), "22.11.0\n")
        system = self.written()
        self.assertEqual(system["projects"], {"myapp": {"repo": "octo/myapp", "repo_id": 4242, "branch": "main"}})
        self.assertEqual((system["pushers"], system["gate_publisher"]), (["octo"], "octo"))
        self.assertIn('pushers: ["octo"]', out)
        self.assertIn('gate_publisher: "octo"', out)
        self.assertEqual(system_config.check(system), [])

    def test_the_same_command_again_keeps_the_file_and_the_row(self):
        self.heavy("project", "add", "--", "sh", "-c", "true", cwd=self.repo)
        before = self.file(".ci/factory.json"), self.written()
        code, out = self.heavy("project", "add", "--", "sh", "-c", "exit 1", cwd=self.repo)
        self.assertEqual(code, 0, out)
        self.assertIn("kept ", out)
        self.assertIn("already enrolled: myapp", out)
        self.assertEqual((self.file(".ci/factory.json"), self.written()), before)

    def test_set_pushers_and_publisher_are_never_changed(self):
        system_config.write(self.system, [(("pushers",), ["alice", "gate-bot"])])
        code, out = self.heavy("project", "add", "octo/myapp", "--", "sh", "-c", "true", cwd=self.repo)
        self.assertEqual(code, 0, out)
        self.assertEqual(self.written()["pushers"], ["alice", "gate-bot"])
        self.assertNotIn("gate_publisher", self.written())
        self.assertNotIn("pushers:", out)

    def test_a_node_command_without_any_node_version_writes_nothing(self):
        script(os.path.join(self.bin, "node"), "#!/bin/sh\nexit 127\n")
        code, out = self.heavy("project", "add", "--", "npx", "vitest", cwd=self.repo)
        self.assertEqual(code, 1)
        self.assertIn("E-TOOLCHAIN", out)
        self.assertIn("fix: write the project's Node version to .node-version", out)
        self.assertFalse(os.path.exists(os.path.join(self.repo, ".ci")))
        self.assertNotIn("projects", self.written())

    def test_no_file_is_written_through_a_symbolic_link(self):
        outside = os.path.join(self.work, "outside")
        os.mkdir(outside)
        os.symlink(os.path.join(outside, "planted"), os.path.join(self.repo, ".node-version"))
        os.symlink(outside, os.path.join(self.repo, ".ci"))
        script(os.path.join(self.bin, "node"), NODE)
        self.file("package-lock.json", "{}\n")
        code, out = self.heavy("project", "add", "--replace", "--", "npm", "test", cwd=self.repo)
        self.assertEqual(code, 1)
        self.assertIn("is a symbolic link", out)
        self.assertEqual(os.listdir(outside), [])
        self.assertNotIn("projects", self.written())

    def test_only_a_github_origin_names_the_repository(self):
        for url, repo in (("git@github.com:octo/myapp.git", "octo/myapp"), ("https://github.com/octo/myapp", "octo/myapp"),
                          ("ssh://git@github.com/octo/myapp.git", "octo/myapp"),
                          ("ssh://notgithub.com/acme/app.git", None), ("https://evilgithub.com/acme/app", None),
                          ("https://gitlab.com/mirror/github.com/acme/app.git", None),
                          ("https://github.com/acme/app?x=1", None)):
            with self.subTest(url=url):
                subprocess.run(["git", "-C", self.repo, "remote", "set-url", "origin", url], check=True)
                if repo:
                    self.assertEqual(onboard.origin_repo(self.repo), repo)
                else:
                    self.assertRaises(onboard.Refused, onboard.origin_repo, self.repo)

    def test_a_site_file_that_the_gate_reads_elsewhere_is_refused(self):
        other = os.path.join(self.work, "checkout-config", "site.json")
        with mock.patch.object(onboard, "gate_site", lambda: other):
            code, out = self.heavy("project", "add", "--", "sh", "-c", "true", cwd=self.repo)
        self.assertEqual(code, 1)
        self.assertIn("the gate reads its settings from " + other, out)
        self.assertFalse(os.path.exists(os.path.join(self.repo, ".ci")))

    def test_without_a_system_file_it_says_to_add_a_host_first(self):
        os.remove(self.system)
        code, out = self.heavy("project", "add", cwd=self.repo)
        self.assertEqual(code, 1)
        self.assertIn("run `heavy host add` first", out)

    def test_without_a_system_file_a_command_writes_only_the_starter(self):
        os.remove(self.system)
        subprocess.run(["git", "-C", self.repo, "remote", "remove", "origin"], check=True)
        code, out = self.heavy("project", "add", "--", "sh", "-c", "true", cwd=self.repo)
        self.assertEqual(code, 0, out)
        self.assertEqual(json.loads(self.file(".ci/factory.json"))["gate"]["checks"][0]["run"], ["sh", "-c", "true"])
        self.assertIn("next: `heavy --local sh -c true` runs the check on this machine", out)
        self.assertIn("heavy host add", out)
        self.assertFalse(os.path.exists(self.system))

    def test_without_a_system_file_the_starter_names_the_project_and_the_engine_accepts_the_folder(self):
        os.remove(self.system)
        subprocess.run(["git", "-C", self.repo, "remote", "remove", "origin"], check=True)
        self.file("package.json", '{"scripts": {"test": "node test.js"}}\n')
        self.file(".node-version", "22\n")
        for command in (["sh", "-c", "true"], ["npm", "test"]):
            with self.subTest(command=command):
                code, out = self.heavy("project", "add", "--replace", "--", *command, cwd=self.repo)
                self.assertEqual(code, 0, out)
                self.assertEqual(json.loads(self.file(".ci/factory.json"))["project"], "myapp")
                for words in (["validate"], ["plan", "gate"]):
                    run = subprocess.run([sys.executable, onboard.CLI, *words, "--tree", self.repo],
                                         capture_output=True, text=True)
                    self.assertEqual(run.returncode, 0, run.stdout + run.stderr)


if __name__ == "__main__":
    unittest.main()
