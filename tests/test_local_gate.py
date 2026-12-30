"""heavy gate (router/local_gate.py): the gate of a work tree, run on this machine.

Each test runs the command in its own process, with stdout and stderr captured apart, and reads what a user sees:
the lines, their order, the exit code and the files of the work tree. ThroughHeavy runs it through heavy's own
entry (heavy.cli) with an empty folder as the Heavy home, in each of the three account states.
"""
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ROUTER = os.path.join(ROOT, "router")
DEMO = os.path.join(ROOT, "examples", "demo")
GATE = "import sys; sys.path.insert(0, sys.argv[1]); import local_gate; sys.exit(local_gate.main(sys.argv[2:]))"
ENDED_GROUP_EPERM = """import os, signal
real = os.killpg


def killpg(pid, number):
    try:
        real(pid, number)
    except ProcessLookupError:
        pass
    if number == signal.SIGKILL:
        raise PermissionError(1, "Operation not permitted")


os.killpg = killpg
""" + GATE
HEAVY = """import os, pwd, sys
home = sys.argv[1]
row = pwd.getpwuid(os.getuid())
pwd.getpwuid = lambda uid: pwd.struct_passwd((*row[:5], home, row[6]))
os.environ["HEAVY_HOME"] = home
sys.path.insert(0, sys.argv[2])
import heavy
heavy.CONFIG = heavy.INSTALLED_CONFIG
heavy.CHECKOUT_CONFIG = os.path.join(home, "no-checkout", "routing.json")
sys.argv = ["heavy", *sys.argv[3:]]
sys.exit(heavy.cli())
"""

FLEET_HEAVY = HEAVY.replace("sys.exit(heavy.cli())", """heavy._main = lambda: print("the fleet router got: " + " ".join(sys.argv[1:])) or 98
sys.exit(heavy.cli())""")


def check(name, shell, **keys):
    return {"id": name, "run": ["sh", "-c", shell], **keys}


class Tree(unittest.TestCase):
    def setUp(self):
        self.work = os.path.realpath(tempfile.mkdtemp(prefix="local-gate-"))
        self.addCleanup(shutil.rmtree, self.work)
        self.config = os.path.join(self.work, ".ci", "factory.json")
        self.env = {**os.environ, "GIT_CEILING_DIRECTORIES": os.path.dirname(self.work)}

    def project(self, *checks, **top):
        os.makedirs(os.path.dirname(self.config), exist_ok=True)
        with open(self.config, "w", encoding="utf-8") as stream:
            json.dump({"version": 2, "project": "toy", "type": "direct", **top, "gate": {"checks": list(checks)}},
                      stream)

    def ran(self, command, code, cwd):
        run = subprocess.run(command, cwd=cwd or self.work, env=self.env, capture_output=True, text=True, timeout=120)
        self.assertEqual(run.returncode, code, run.stdout + run.stderr)
        return run

    def made(self, name):
        return os.path.exists(os.path.join(self.work, name))


class Gate(Tree):
    def gate(self, *argv, code=0, cwd=None):
        run = self.ran([sys.executable, "-c", GATE, ROUTER, *argv], code, cwd)
        self.assertEqual(run.stderr, "")
        return run.stdout.splitlines()

    def test_the_demo_project_is_green_with_a_header_its_step_one_verdict_and_the_next_step(self):
        lines = self.gate("--tree", DEMO)
        for words in ("project demo", "1 check", os.path.join(DEMO, ".ci", "factory.json"),
                      "on this machine directly as your user", "with no SSH or GitHub"):
            self.assertIn(words, lines[0])
        self.assertEqual(lines[1:3], ["[1/1] smoke: sh check.sh gate", "gate passed"])
        self.assertRegex(lines[3], r"^\[1/1\] smoke: passed in \d+\.\d s$")
        self.assertRegex(lines[4], r"^gate green: 1 check passed in \d+\.\d s$")
        self.assertEqual(lines[5:], [
            "next: to gate pull requests, commit .ci/factory.json; the PR gate needs GitHub and an SSH host",
            "add it: `heavy host add` (this machine) or `heavy host add NAME USER@ADDR`, then `heavy project add`"])
        self.assertLessEqual(max(map(len, lines[5:])), 100)

    def test_a_failed_check_makes_the_gate_red_and_is_named_and_the_checks_after_it_still_run(self):
        self.project(check("lint", "echo lint output; exit 3"), check("unit", "echo unit output"),
                     check("docs", "exit 1"))
        lines = self.gate(code=1)
        self.assertEqual(lines[1:3], ["[1/3] lint: sh -c 'echo lint output; exit 3'", "lint output"])
        self.assertRegex(lines[3], r"^\[1/3\] lint: FAILED \(exit 3\) in \d+\.\d s$")
        self.assertEqual(lines[5], "unit output")
        self.assertRegex(lines[6], r"^\[2/3\] unit: passed in ")
        self.assertRegex(lines[-1], r"^gate red: 2 of 3 checks failed in \d+\.\d s: lint, docs$")
        self.assertEqual([line for line in lines if line.startswith(("gate green", "next:"))], [])

    def test_a_check_runs_at_the_top_of_the_tree_with_its_env_and_its_stderr_in_order_on_stdout(self):
        self.project(check("streams", 'echo one; echo "$GREETING" >&2; echo three; pwd', env={"GREETING": "two"}))
        self.assertEqual(self.gate("--tree", self.work, cwd=ROOT)[2:6], ["one", "two", "three", self.work])

    def test_from_a_subfolder_the_uncommitted_file_at_the_git_top_level_is_the_gate(self):
        subprocess.run(["git", "init", "-q", self.work], check=True)
        self.project(check("where", "pwd"))
        deep = os.path.join(self.work, "src", "deep")
        os.makedirs(deep)
        lines = self.gate(cwd=deep)
        self.assertIn(" of %s, " % self.config, lines[0])
        self.assertEqual(lines[2], self.work)

    def test_with_no_project_file_two_lines_say_so_and_name_the_command_that_writes_one(self):
        said, hint = self.gate(code=2)
        self.assertIn("no .ci/factory.json in %s" % self.work, said)
        self.assertTrue(hint.startswith("next: "), hint)
        self.assertIn("`heavy project add -- <your test command>`", hint)

    def test_a_file_that_the_engine_or_the_pr_gate_refuses_runs_no_check_and_prints_the_problem(self):
        def error(code, path):
            run = self.ran([sys.executable, "-c", GATE, ROUTER], 2, None)
            problem, fix = run.stderr.splitlines()
            self.assertIn(self.config, problem)
            self.assertIn("%s %s:" % (code, path), problem)
            self.assertTrue(fix.startswith("fix: edit .ci/factory.json"), fix)
            self.assertEqual(run.stdout, "")

        self.project(check("unit", "touch ran"), version=3)
        error("E-VERSION", "/version")
        with open(self.config, "w", encoding="utf-8") as stream:
            stream.write("{")
        error("E-JSON", "/")
        self.project(check("unit", "touch ran"))
        with open(self.config, encoding="utf-8") as stream:
            data = json.load(stream)
        data["gate"]["smoke"] = check("smoke", "touch ran")
        with open(self.config, "w", encoding="utf-8") as stream:
            json.dump(data, stream)
        error("E-GATE", "/gate/smoke")
        self.assertFalse(self.made("ran"))

    def test_a_check_past_the_limit_is_stopped_with_all_that_it_started_and_fails(self):
        self.project(check("slow", "echo started; (trap '' TERM; sleep 3; touch survived) & wait"),
                     check("after", "echo after"))
        lines = self.gate("--limit", "1", code=1)
        self.assertEqual(lines[2], "started")
        self.assertRegex(lines[3], r"^\[1/2\] slow: FAILED: stopped at the limit after 1 s \(`heavy gate --limit ")
        self.assertIn("after", lines)
        self.assertRegex(lines[-1], r"^gate red: 1 of 2 checks failed .*: slow$")
        time.sleep(3.5)
        self.assertFalse(self.made("survived"))

    def interrupted(self, script, *interrupts):
        self.project(check("stubborn", "trap '' TERM; echo $$ > pid; sleep 30"))
        gate = subprocess.Popen([sys.executable, "-c", script, ROUTER], cwd=self.work, env=self.env,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.addCleanup(gate.communicate)
        self.addCleanup(gate.kill)
        pid_file = os.path.join(self.work, "pid")
        deadline = time.monotonic() + 30
        while not (os.path.exists(pid_file) and open(pid_file).read().strip()):
            self.assertLess(time.monotonic(), deadline, "the check never started")
            time.sleep(0.05)
        check_pid = open(pid_file).read().strip()
        for pause in interrupts:
            gate.send_signal(signal.SIGINT)
            time.sleep(pause)
        self.assertEqual(gate.wait(3), 130)
        state = subprocess.run(["ps", "-o", "stat=", "-p", check_pid], capture_output=True, text=True).stdout
        self.assertIn(state.strip()[:1], ("", "Z"), "the check is still alive: %s" % state)

    def test_a_second_interrupt_in_the_grace_kills_a_check_that_ignores_term_before_the_gate_exits(self):
        self.interrupted(GATE, 0.5, 0)

    def test_a_second_interrupt_just_after_the_term_still_kills_the_check_before_the_gate_exits(self):
        self.interrupted(GATE.replace("import local_gate;", "import local_gate, os, signal; term = os.killpg; "
                                      "os.killpg = lambda pid, number: (term(pid, number), number == signal.SIGTERM "
                                      "and signal.raise_signal(signal.SIGINT));"), 0)

    def test_interrupt_during_stop_reaps_the_child_before_propagating_the_exit(self):
        script = """
import os, signal, subprocess, sys
from unittest.mock import patch
sys.path.insert(0, sys.argv[1])
import local_gate

killpg = os.killpg
def interrupt(pid, sig):
    if sig == signal.SIGTERM:
        raise SystemExit(130)
    killpg(pid, sig)

with subprocess.Popen([sys.executable, "-c", "import signal; signal.pause()"], start_new_session=True) as child:
    with patch.object(os, "killpg", interrupt):
        try:
            local_gate.stop(child)
        except SystemExit as error:
            assert error.code == 130
        else:
            raise AssertionError("lost the interrupt")
    try:
        os.waitpid(child.pid, os.WNOHANG)
    except ChildProcessError:
        pass
    else:
        raise AssertionError("gate did not reap its check")
"""
        self.ran([sys.executable, "-c", script, ROUTER], 0, None)

    def test_an_interrupt_ends_with_130_where_an_ended_group_answers_eperm_as_on_macos(self):
        self.project(check("plain", "echo $$ > pid; exec sleep 30"))
        gate = subprocess.Popen([sys.executable, "-c", ENDED_GROUP_EPERM, ROUTER], cwd=self.work, env=self.env,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.addCleanup(gate.kill)
        deadline = time.monotonic() + 30
        while not os.path.exists(os.path.join(self.work, "pid")):
            self.assertLess(time.monotonic(), deadline, "the check never started")
            time.sleep(0.05)
        gate.send_signal(signal.SIGINT)
        err = gate.communicate(timeout=20)[1]
        self.assertEqual((gate.returncode, "Traceback" in err), (130, False), err)

    def test_a_nul_byte_in_a_check_runs_no_check_and_one_line_names_the_check(self):
        for bad in ({"run": ["touch", "ran\0"]}, {"run": ["touch", "ran"], "env": {"A": "x\0"}}):
            with self.subTest(bad=bad):
                self.project(check("first", "touch first"), {"id": "unit", **bad})
                self.assertEqual(self.gate(code=2), ["heavy gate: no check ran: check unit in %s holds a NUL byte, "
                                                     "which no command can take" % self.config])
                self.assertEqual(os.listdir(self.work), [".ci"])

    def test_a_check_that_passes_over_its_planned_seconds_is_not_stopped_and_says_so(self):
        self.project(check("slow", "sleep 1.2; touch done; echo finished", seconds=1))
        script = """import os, sys, types
sys.path.insert(0, sys.argv[1])
import local_gate
local_gate.time = types.SimpleNamespace(monotonic=lambda: 11.2 if os.path.exists("done") else 10.0)
sys.exit(local_gate.main([]))
"""
        run = self.ran([sys.executable, "-c", script, ROUTER], 0, None)
        self.assertEqual(run.stderr, "")
        lines = run.stdout.splitlines()
        self.assertIn("finished", lines)
        self.assertEqual(lines[3], "[1/1] slow: passed in 1.2 s, over its planned 1 s "
                                   "(gate.checks.seconds of this check in .ci/factory.json)")
        self.assertEqual(lines[4], "gate green: 1 check passed in 1.2 s")

    def test_a_command_that_is_not_installed_fails_its_check_with_exit_127(self):
        self.project({"id": "tool", "run": ["no-such-tool-of-the-gate-test"]})
        lines = self.gate(code=1)
        self.assertIn("cannot run no-such-tool-of-the-gate-test", lines[2])
        self.assertRegex(lines[3], r"^\[1/1\] tool: FAILED \(exit 127\)")

    def test_a_file_that_leaves_its_project_id_to_the_enrollment_runs_under_the_folder_name(self):
        os.makedirs(os.path.dirname(self.config))
        with open(self.config, "w", encoding="utf-8") as stream:
            json.dump({"version": 2, "type": "direct", "gate": {"checks": [check("unit", "true")]}}, stream)
        lines = self.gate()
        self.assertIn("project %s, " % os.path.basename(self.work), lines[0])
        self.assertRegex(lines[-3], r"^gate green: ")

    def test_help_is_a_short_usage_with_the_exit_codes(self):
        lines = self.gate("--help")
        self.assertIn("usage: heavy gate [--tree DIR] [--limit SECONDS]", lines)
        self.assertRegex(lines[-2], r"^exit codes: 0 gate green, 1 gate red, 2 no check ran")
        self.assertLessEqual(len(lines), 20)

    def test_an_empty_tree_or_a_limit_that_is_not_a_whole_number_above_zero_stops_with_one_line(self):
        self.project(check("unit", "touch ran"))
        cases = {("--tree", ""): "heavy gate: --tree needs a folder, not an empty value"}
        for limit in ("0", "-5", "x", "1.5", "", "\u00b2", "1e3"):
            cases[("--limit", limit)] = "heavy gate: --limit needs a whole number of seconds above 0, not %r" % limit
        for argv, said in cases.items():
            with self.subTest(argv=argv):
                run = self.ran([sys.executable, "-c", GATE, ROUTER, *argv], 2, None)
                self.assertEqual((run.stdout, run.stderr), ("", said + "\n"))
        self.assertFalse(self.made("ran"))

    def test_a_limit_that_int_reads_as_a_whole_number_above_zero_is_taken(self):
        self.project(check("unit", "true"))
        for limit in ("1_0", "+5", " 7 "):
            with self.subTest(limit=limit):
                self.assertRegex(self.gate("--limit", limit)[-3], r"^gate green: 1 check passed")


class ThroughHeavy(Tree):
    def setUp(self):
        super().setUp()
        self.home = os.path.join(self.work, "home")
        self.compute = os.path.join(self.home, ".config", "compute")
        os.makedirs(self.compute)
        self.env.pop("COMPUTE_ROUTING_CONFIG", None)

    def heavy(self, *argv, code=0, cwd=None):
        return self.ran([sys.executable, "-c", HEAVY, self.home, ROUTER, *argv], code, cwd).stdout

    def test_gate_runs_here_in_each_account_state_and_never_as_a_command_named_gate(self):
        tool = os.path.join(self.work, "bin", "gate")
        os.makedirs(os.path.dirname(tool))
        with open(tool, "w", encoding="utf-8") as stream:
            stream.write("#!/bin/sh\necho a command named gate ran\n")
        os.chmod(tool, 0o755)
        self.env["PATH"] = os.path.dirname(tool) + os.pathsep + self.env["PATH"]

        def green(state):
            with self.subTest(state=state):
                out = self.heavy("gate", "--tree", DEMO)
                self.assertRegex(out, r"(?m)^gate green: 1 check passed")
                self.assertNotIn("a command named gate ran", out)
        green("nothing added")
        self.assertIn("local-only host", self.heavy("host", "add"))
        self.assertIn("a command named gate ran", self.heavy("sh", "-c", "gate"))
        green("local-only host")
        with open(os.path.join(self.compute, "system.json"), "w", encoding="utf-8") as stream:
            json.dump({"version": 1, "hosts": {"box": {"ssh": "box.invalid"}}}, stream)
        green("fleet")

    def programs(self):
        tools = os.path.join(self.work, "bin")
        os.makedirs(tools)
        for name in ("host", "gate", "demo"):
            with open(os.path.join(tools, name), "w", encoding="utf-8") as stream:
                stream.write("#!/bin/sh\necho a command named %s ran\n" % name)
            os.chmod(os.path.join(tools, name), 0o755)
        self.env["PATH"] = tools + os.pathsep + self.env["PATH"]

    def test_with_no_config_heavy_words_after_its_leading_options_never_run_a_program_of_that_name(self):
        self.programs()
        for argv in (["host"], ["host", "x"], ["-e", "A=1", "host", "example.com"]):
            with self.subTest(argv=argv):
                host = self.ran([sys.executable, "-c", HEAVY, self.home, ROUTER, *argv], 2, None)
                self.assertEqual(host.stdout, "")
                self.assertTrue(host.stderr.startswith("usage: heavy host "), host.stderr)
        for argv in (["-q", "gate"], ["-q", "-q", "gate"], ["-e", "A=1", "gate"]):
            with self.subTest(argv=argv):
                self.assertRegex(self.heavy(*argv, "--tree", DEMO), r"(?m)^gate green: 1 check passed")
        for argv in (["--quiet", "demo"], ["-q", "-q", "demo"]):
            with self.subTest(argv=argv):
                demo = self.heavy(*argv)
                self.assertRegex(demo, r"(?m)^Done: Heavy checked, planned and ran both stages here")
                self.assertNotIn("a command named", demo)
        self.assertEqual(self.heavy("--local", "gate"), "a command named gate ran\n")

    def test_with_a_fleet_a_heavy_word_after_an_option_or_a_bare_noun_goes_to_the_fleet_as_before(self):
        self.programs()
        with open(os.path.join(self.compute, "system.json"), "w", encoding="utf-8") as stream:
            json.dump({"version": 1, "hosts": {"box": {"ssh": "box.invalid"}}}, stream)
        for argv in (("host", "-t", "mx", "example.com"), ("-q", "gate"), ("-e", "A=1", "demo")):
            with self.subTest(argv=argv):
                run = subprocess.run([sys.executable, "-c", FLEET_HEAVY, self.home, ROUTER, *argv], cwd=DEMO,
                                     env=self.env, capture_output=True, text=True, timeout=120)
                self.assertEqual((run.returncode, run.stdout), (98, "the fleet router got: %s\n" % " ".join(argv)),
                                 run.stderr)

    def test_after_project_add_writes_the_starter_heavy_gate_runs_it(self):
        subprocess.run(["git", "init", "-q", self.work], check=True)
        added = self.heavy("project", "add", "--", "sh", "-c", "echo toy tests ok")
        self.assertIn("next: `heavy gate` runs the gate of this checkout", added)
        lines = self.heavy("gate").splitlines()
        self.assertIn("toy tests ok", lines)
        self.assertRegex(lines[-3], r"^gate green: 1 check passed")

    def test_with_no_config_the_short_help_names_heavy_gate(self):
        self.assertRegex(self.heavy(), r"(?m)^  heavy gate  +run the gate checks of this checkout here")

    def test_with_a_fleet_the_short_help_and_help_all_name_heavy_gate(self):
        with open(os.path.join(self.compute, "system.json"), "w", encoding="utf-8") as stream:
            json.dump({"version": 1, "hosts": {"box": {"ssh": "box.invalid"}}}, stream)
        lines = self.heavy("--help").splitlines()
        self.assertEqual(self.heavy().splitlines(), lines)
        gate = lines.index("  heavy gate                      run the gate checks of this checkout here, now: no SSH, "
                           "no GitHub")
        self.assertTrue(lines[gate - 1].startswith("  heavy project add -- npm test "), lines[gate - 1])
        self.assertEqual(lines[gate + 1:gate + 3], ["", "More: heavy help all (every command and option), heavy "
                                                        "--version"])
        self.assertRegex(self.heavy("help", "all"), r"(?m)^       heavy gate \[--tree DIR\] \[--limit SECONDS\]  run ")


if __name__ == "__main__":
    unittest.main()
