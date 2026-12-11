"""heavy host add and heavy project add (router/onboard.py) on an account with no config.

ssh, rsync, gh and node are stand-in scripts in a temporary folder: the ssh stand-in logs its arguments and prints
the answer of the case, so no test reaches a host or GitHub.
"""
import contextlib
import io
import json
import os
import re
import shlex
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
        self.here(GOOD)
        script(os.path.join(work, "rsync"), RSYNC)
        script(os.path.join(self.bin, "gh"), GH)
        self.answer(GOOD)
        for patch in (mock.patch.object(onboard, "SYSTEM", self.system), mock.patch.object(onboard, "SSH_CONFIG", ssh_config),
                      mock.patch.object(onboard, "SSH", os.path.join(work, "fake-ssh")),
                      mock.patch.object(onboard, "RSYNC", os.path.join(work, "rsync")),
                      mock.patch.object(onboard.local_host, "argv", lambda home: [os.path.join(work, "fake-local")]),
                      mock.patch.object(onboard, "gate_site", lambda: os.path.join(os.path.dirname(self.system),
                                                                                    "site.json")),
                      mock.patch.dict(os.environ, PATH=self.bin + os.pathsep + os.environ["PATH"])):
            patch.start()
            self.addCleanup(patch.stop)

    def here(self, text):
        script(os.path.join(self.work, "fake-local"), "#!/bin/sh\ncat <<'EOF'\n%sEOF\n" % text)

    def answer(self, text, code=0):
        with open(os.path.join(self.work, "answer"), "w") as stream:
            stream.write(text)
        with open(os.path.join(self.work, "code"), "w") as stream:
            stream.write(str(code))

    def heavy(self, *argv, cwd=None, other_config=False):
        state = onboard.no_hosts.state(os.path.dirname(self.system), other_config or os.path.isfile(self.system))
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out), folder(cwd or self.work):
            code = onboard.main(list(argv), state)
        return code, out.getvalue()

    def local_only(self):
        return os.path.isfile(os.path.join(os.path.dirname(self.system), "local-only.json"))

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
        code, out = self.heavy("host", "add", "mini", "me@mini.local")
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
        self.assertFalse(self.local_only())

    def fix_for(self, stderr):
        script(os.path.join(self.work, "fake-ssh"), "#!/bin/sh\nprintf '%%s\\n' %s >&2\nexit 255\n" % shlex.quote(stderr))
        code, out = self.heavy("host", "add", "mini", "me@mini.local")
        self.assertEqual(code, 1, out)
        self.assertFalse(os.path.exists(self.system))
        fixes = [line for line in out.splitlines() if line.startswith("fix: ")]
        self.assertEqual(len(fixes), 1, out)
        return fixes[0]

    def test_a_refused_connection_points_at_the_ssh_server_port_and_firewall(self):
        fix = self.fix_for("ssh: connect to host 192.0.2.7 port 22: Connection refused")
        for words in ("Connection refused", "SSH server", "Remote Login", "openssh-server", "port", "firewall"):
            self.assertIn(words, fix)
        self.assertNotIn("host key", fix)
        self.assertNotIn("ssh-copy-id", fix)

    def test_an_unknown_host_key_still_says_to_accept_it(self):
        fix = self.fix_for("Host key verification failed.")
        self.assertIn("run `ssh me@mini.local` once to check and accept its host key", fix)
        self.assertNotIn("Remote Login", fix)

    def test_a_refused_key_says_to_copy_it(self):
        fix = self.fix_for("me@mini.local: Permission denied (publickey).")
        self.assertIn("ssh-copy-id me@mini.local", fix)
        self.assertNotIn("host key", fix)

    def test_an_unknown_name_or_a_silent_address_says_to_check_the_address(self):
        for stderr in ("ssh: Could not resolve hostname mini.local: Name or service not known",
                       "ssh: connect to host 192.0.2.7 port 22: Connection timed out",
                       "ssh: connect to host 192.0.2.7 port 22: No route to host"):
            with self.subTest(stderr=stderr):
                fix = self.fix_for(stderr)
                self.assertIn("address", fix)
                self.assertNotIn("host key", fix)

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


class LocalOnlyHost(Onboard):
    def test_no_argument_and_no_ssh_here_adds_this_machine_as_a_local_only_host(self):
        self.answer("", 255)
        code, out = self.heavy("host", "add")
        self.assertEqual(code, 0, out)
        self.assertTrue(self.local_only())
        self.assertFalse(os.path.exists(self.system))
        lines = out.splitlines()
        self.assertEqual(len(lines), 3, out)
        self.assertIn("local-only host: `heavy <cmd>` runs here directly as your user, with no SSH", lines[0])
        self.assertRegex(lines[1], r"^next: cd to your project, then run `heavy <your test command>`")
        self.assertIn("other machines and the PR gate need SSH: run `heavy host add` again", lines[2])
        self.assertNotIn("fix:", out)
        self.assertNotIn(".ssh", out)

    def test_a_reachable_machine_that_fails_a_tool_check_is_local_only_and_the_next_run_lists_each_fix(self):
        self.answer("Linux\nrsync  version 3.0.9  protocol version 30\n")
        code, out = self.heavy("host", "add")
        self.assertEqual(code, 0, out)
        self.assertTrue(self.local_only())
        self.assertNotIn("fix:", out)
        code, out = self.heavy("host", "add")
        self.assertEqual(code, 0, out)
        self.assertEqual(len([line for line in out.splitlines() if line.startswith("  fix: ")]), 3, out)

    def test_again_without_ssh_is_already_added_and_with_ssh_becomes_a_normal_host(self):
        self.answer("", 255)
        self.heavy("host", "add")
        code, out = self.heavy("host", "add")
        self.assertEqual((code, out.splitlines()[0]),
                         (0, "already added (local-only): `heavy <cmd>` runs here directly as your user, with no SSH"))
        self.assertEqual([line[:7] for line in out.splitlines()[2:]], ["  fix: "])
        self.assertIn("start the SSH server", out)
        self.assertTrue(self.local_only())
        self.answer(GOOD)
        code, out = self.heavy("host", "add")
        self.assertEqual(code, 0, out)
        self.assertEqual(self.written()["hosts"], {"local": {"ssh": "localhost", "os": "linux"}})
        self.assertIn("added host local", out)
        self.assertIn("local-only mode ended", out)
        self.assertFalse(self.local_only())
        self.assertEqual(self.heavy("host", "add")[1].splitlines()[0][:21], "already added: local ")

    def test_another_machine_over_ssh_takes_over_and_ends_local_only_mode(self):
        self.answer("", 255)
        self.heavy("host", "add")
        code, out = self.heavy("host", "add", "mini", "me@mini.local")
        self.assertEqual(code, 1)
        self.assertTrue(self.local_only())
        self.assertFalse(os.path.exists(self.system))
        self.answer(GOOD)
        code, out = self.heavy("host", "add", "mini", "me@mini.local")
        self.assertEqual(code, 0, out)
        self.assertEqual(self.written()["hosts"], {"local": {"local": True, "os": "linux"},
                                                   "mini": {"ssh": "me@mini.local", "os": "linux"}})
        self.assertEqual(system_config.check(self.written()), [])
        self.assertEqual(system_config.filled(self.written())["primary"]["host"], "mini")
        self.assertIn("this machine stays a job host as `local`, with no SSH", out)
        self.assertFalse(self.local_only())
        code, out = self.heavy("host", "add")
        self.assertEqual((code, out.splitlines()[0]), (0, 'already added: local ({"local": true, "os": "linux"})'))

    def test_the_first_host_over_ssh_keeps_this_machine_in_the_fleet(self):
        self.here(GOOD.replace("Linux", "Darwin"))
        code, out = self.heavy("host", "add", "mini", "me@mini.local")
        self.assertEqual(code, 0, out)
        self.assertEqual(self.written()["hosts"], {"local": {"local": True, "os": "darwin"},
                                                   "mini": {"ssh": "me@mini.local", "os": "linux"}})
        self.assertIn("this machine stays a job host as `local`, with no SSH", out)

    def test_this_machine_over_ssh_is_not_added_twice(self):
        code, out = self.heavy("host", "add", "box", "me@localhost")
        self.assertEqual(code, 0, out)
        self.assertEqual(self.written()["hosts"], {"box": {"ssh": "me@localhost", "os": "linux"}})

    def test_this_machine_that_cannot_run_a_command_says_so_without_ssh_words(self):
        script(os.path.join(self.work, "fake-local"), "#!/bin/sh\necho 'cd: no such folder' >&2\nexit 255\n")
        code, out = self.heavy("host", "add", "mini", "me@mini.local")
        self.assertEqual(code, 0, out)
        self.assertEqual(list(self.written()["hosts"]), ["mini"])
        line = next(line for line in out.splitlines() if line.startswith("this machine is not a job host"))
        self.assertIn("heavy cannot run a command here", line)
        self.assertIn("cd: no such folder", line)
        self.assertNotIn("ssh", line)

    def test_this_machine_stays_out_when_it_fails_a_check_and_says_why(self):
        self.here("Linux\ngit=yes\nrsync  version 3.2.7  protocol version 31\n")
        code, out = self.heavy("host", "add", "mini", "me@mini.local")
        self.assertEqual(code, 0, out)
        self.assertEqual(self.written()["hosts"], {"mini": {"ssh": "me@mini.local", "os": "linux"}})
        self.assertIn("this machine is not a job host: fix: install /usr/bin/python3", out)

    def test_with_a_fleet_or_an_option_a_failed_check_adds_nothing(self):
        self.answer("", 255)
        for argv, other_config in ((["host", "add"], True), (["host", "add", "--offers", "browser"], False),
                                   (["host", "add", "--replace"], False), (["host", "add", "local"], False)):
            with self.subTest(argv=argv, other_config=other_config):
                code, out = self.heavy(*argv, other_config=other_config)
                self.assertEqual(code, 1)
                self.assertIn("local not added: fix the lines above", out)
                self.assertFalse(self.local_only())
        self.answer(GOOD)
        self.heavy("host", "add")
        self.answer("", 255)
        code, out = self.heavy("host", "add")
        self.assertEqual(code, 1)
        self.assertIn("fix: `ssh localhost true` must work with no prompt", out.splitlines()[0])
        self.assertFalse(self.local_only())

    def test_with_no_fleet_heavy_runs_a_command_here_but_never_one_of_its_own_words(self):
        with open(os.path.join(ROOT, "router", "heavy.py"), encoding="utf-8") as stream:
            found = set(re.findall(r'args\[:[12]\] (?:==|in) \(?\["([a-z][a-z-]*)"', stream.read()))
        own = found - set(onboard.no_hosts.HEAVY_WORDS)
        self.assertGreaterEqual(own, {"log", "config", "status", "where", "long-report"})
        local_only, nothing = onboard.no_hosts.LOCAL_ONLY, onboard.no_hosts.NOTHING

        def started(args, state):
            with mock.patch.object(onboard.no_hosts.os, "execvpe") as run, contextlib.redirect_stdout(io.StringIO()), \
                    contextlib.redirect_stderr(io.StringIO()):
                onboard.no_hosts.main(args, state)
            return [call.args[1] for call in run.call_args_list]
        for state in (local_only, nothing):
            for word in sorted(own | {"help", "__grant-hold"}):
                with self.subTest(state=state, word=word):
                    self.assertEqual(started([word, "20"], state), [])
            with self.subTest(state=state):
                self.assertEqual(started(["-q", "-e", "A=b", "npm", "test"], state), [["npm", "test"]])
                self.assertEqual(started(["npm test && echo ok"], state), [["/bin/sh", "-c", "npm test && echo ok"]])
                self.assertEqual(started(["--host", "mini", "npm", "test"], state), [])
                self.assertEqual(started(["--local", "npm", "test"], state), [["npm", "test"]])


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
        self.assertEqual(out.splitlines()[-2:], [
            "next: `heavy gate` runs the gate of this checkout on this machine, now",
            "to gate PRs: GitHub, an SSH host (`heavy host add NAME USER@ADDR`), then `heavy project add` here"])
        self.assertFalse(os.path.exists(self.system))
        code, out = self.heavy("project", "add", "--", "sh", "-c", "true", cwd=self.repo, other_config=True)
        self.assertEqual(out.splitlines()[-2:], [
            "next: `heavy --local sh -c true` runs the check on this machine",
            "to gate pull requests: `heavy host add`, then `heavy project add` again in this checkout"])

    def test_the_starter_of_a_checkout_with_no_fleet_names_its_project_and_passes_validate_and_plan(self):
        os.remove(self.system)
        subprocess.run(["git", "-C", self.repo, "remote", "remove", "origin"], check=True)
        self.assertEqual(self.heavy("project", "add", "--", "make", "test", cwd=self.repo)[0], 0)
        self.assertEqual(json.loads(self.file(".ci/factory.json")),
                         {"version": 2, "project": "myapp", "type": "direct",
                          "gate": {"checks": [{"id": "test", "run": ["make", "test"]}]}})
        for words in (["validate"], ["plan", "gate"]):
            run = subprocess.run([sys.executable, onboard.CLI, *words, "--tree", self.repo], capture_output=True,
                                 text=True)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)

    def test_without_a_fleet_a_local_only_host_is_told_what_needs_ssh(self):
        os.remove(self.system)
        onboard.no_hosts.remember(os.path.dirname(self.system))
        code, out = self.heavy("project", "add", cwd=self.repo)
        self.assertEqual(code, 1)
        self.assertIn("this machine is a local-only host", out)
        self.assertIn("`heavy <cmd>` runs a command here", out)


if __name__ == "__main__":
    unittest.main()
