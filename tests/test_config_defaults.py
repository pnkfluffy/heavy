"""Heavy with system.json only: no site.json, no routing.json and no COMPUTE_ variable.

MinimalFleet copies the code to a folder with an empty home and runs fleet_config check, heavy's routing config and
placement, heavy's first run, and the PR gate's settings there, each in its own process. The system file is in the
checkout's config/ or in ~/.config/compute/. SystemDefaults checks the built-in keys on synthetic files: a partial
routing.json keeps the never-sync lists, a host offer makes its class, and a set key keeps its value."""
import contextlib
import json
import os
import pty
import resource
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import system_config  # noqa: E402

NOTICE = "[heavy] `%s` ran here directly as your user, with no SSH (no host added: `heavy host add`)\n"
CATCH = """import os, signal, sys
for number in (signal.SIGINT, signal.SIGQUIT, signal.SIGTERM, signal.SIGUSR1, signal.SIGUSR2, signal.SIGALRM):
    signal.signal(number, lambda number, frame: (print(signal.Signals(number).name, flush=True), sys.exit(3)))
print("ready", flush=True)
if sys.argv[1:]:
    os.write(int(sys.argv[1]), b"r")
while True:
    signal.pause()
"""
COUNT = """import signal, time
got = []
signal.signal(signal.SIGINT, lambda number, frame: got.append(number))
print("ready", flush=True)
for _ in range(600):
    if got:
        break
    time.sleep(0.05)
time.sleep(1)
print("INT x%d" % len(got), flush=True)
"""
STATE = """import signal
print(sorted(signal.Signals(number).name for number in signal.pthread_sigmask(signal.SIG_BLOCK, [])),
      signal.getsignal(signal.SIGCHLD).name)
"""

RUN = r'''import json, os, sys
from unittest import mock
tree, home, what, up = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4:]
if what == "late":
    import subprocess
    number, ready, up, what = int(up[0]), int(up[1]), up[2:], "cli"

    class Started(subprocess.Popen):
        def __init__(self, *args, **options):
            super().__init__(*args, **options)
            os.read(ready, 1)
            os.kill(os.getpid(), number)
    subprocess.Popen = Started
sys.path.insert(0, os.path.join(tree, "router"))
import fleet_config, site_config
site_config.REAL_HOME = home
fleet_config.LIVE_DIR = os.path.join(home, ".config", "compute")
if what in ("check", "machines"):
    sys.exit(fleet_config.main([what]))
if what == "gate":
    sys.path.insert(0, os.path.join(tree, "gh-tools"))
    import pr_gate
    print(json.dumps({"repos": sorted(pr_gate.REPOS), "pushers": site_config.pushers(),
                      "controller": site_config.get("pipeline.controller"),
                      "projects": site_config.table("projects"), "origin": site_config.get("deploy.origin")}))
    print(site_config.gate_publisher())
    sys.exit(0)
import heavy
heavy.INSTALLED_CONFIG = os.path.join(fleet_config.LIVE_DIR, "routing.json")
heavy.CONFIG = os.environ.get("COMPUTE_ROUTING_CONFIG") or heavy.INSTALLED_CONFIG
heavy.CHECKOUT_CONFIG = os.path.join(tree, "config", "routing.json")
if what == "cli":
    sys.argv = ["heavy", *up]
    sys.exit(heavy.cli())
cls, up = up[0], up[1:]
cfg = heavy.load_cfg()
probe = {"tools": [], "ncpu": 10, "load": [0]}
quiet = dict(mini_start_slot_block=None, mini_memory_block=None, reexec_if_code_changed=None, config_changed_since=False,
             copy_slots_in_use=(0, 0, {}), host_excluded=False, host_preflight=(True, None), capability_block=None,
             measured_mini=.5, ciq_pass=None, ciq_note=None, queue_note=None, queue_sleep=None, ciq_sleep=None)
patches = {name: mock.Mock(return_value=value) for name, value in quiet.items()}
with mock.patch.multiple(heavy, ciq_client=None, admission_probe=lambda name, *a, **k: dict(probe) if name in up else None,
                         **patches), mock.patch.dict(heavy._GATE_JOB, job="job", seedable=True):
    host, why, _ = heavy.pick_measured(cls, cfg, None, (2, 1), [], lambda *a, **k: True, "medium", None)
print(json.dumps({"host": host, "why": why, "classes": cfg["classes"], "queue_optional": cfg["_queue_optional"],
                  "machines": cfg["machines"], "sync": cfg["sync"], "never_use_hosts": cfg.get("never_use_hosts", [])}))
'''
HOSTNAME = socket.gethostname().split(".")[0].lower()


def minimal(*names, **extra):
    """A system.json whose hosts have only an ssh address."""
    return dict({"version": 1, "hosts": {name: {"ssh": name + ".invalid"} for name in names}}, **extra)


class MinimalFleet(unittest.TestCase):
    def setUp(self):
        work = tempfile.mkdtemp(prefix="config-defaults-")
        self.addCleanup(shutil.rmtree, work)
        self.tree, self.home = os.path.join(work, "tree"), os.path.join(work, "home")
        ignore = shutil.ignore_patterns("__pycache__", "node_modules", "site.json", "routing.json", "system.json")
        for part in ("router", "gh-tools", "config", "pipeline"):
            shutil.copytree(os.path.join(ROOT, part), os.path.join(self.tree, part), symlinks=True, ignore=ignore)
        self.live = os.path.join(self.home, ".config", "compute")
        os.makedirs(self.live)
        self.script = os.path.join(work, "run.py")
        with open(self.script, "w", encoding="utf-8") as stream:
            stream.write(RUN)
        self.env = {key: value for key, value in os.environ.items() if not key.startswith("COMPUTE_")}

    def write(self, data, folder=None, name="system.json"):
        with open(os.path.join(folder or os.path.join(self.tree, "config"), name), "w", encoding="utf-8") as stream:
            json.dump(data, stream)

    def run_here(self, what, *args, code=0):
        result = subprocess.run([sys.executable, self.script, self.tree, self.home, what, *args], env=self.env,
                                capture_output=True, text=True, timeout=120)
        self.assertEqual(result.returncode, code, result.stdout + result.stderr)
        return result

    def placement(self, cls, *up):
        out = self.run_here("where", cls, *up).stdout
        return json.loads(out[out.index("{"):])

    def test_only_system_json_and_no_compute_variable(self):
        self.write(minimal("box"))
        self.assertEqual([name for name in sorted(os.listdir(os.path.join(self.tree, "config")))
                          if name in ("site.json", "routing.json", "system.json")], ["system.json"])
        self.assertEqual(os.listdir(self.live), [])
        self.assertFalse([key for key in self.env if key.startswith("COMPUTE_")])

    def test_fleet_check_passes_with_one_ssh_only_host(self):
        self.write(minimal("box"))
        self.assertIn("ok: 1 machines, 0 projects, 0 errors", self.run_here("check").stdout)
        self.assertRegex(self.run_here("machines").stdout, r"^box +\S+ +cores measure +mem measure ")

    def test_heavy_places_a_job_on_the_only_host_without_the_queue(self):
        self.write(minimal("box"))
        got = self.placement("compute", "box")
        self.assertEqual(got["host"], "box")
        self.assertTrue(got["queue_optional"])
        self.assertEqual({key: got["machines"]["box"].get(key) for key in ("ssh_host", "cores", "mem_gb", "base_dir")},
                         {"ssh_host": "box.invalid", "cores": None, "mem_gb": None, "base_dir": None})

    def test_the_system_file_in_the_live_folder_serves_without_a_checkout_copy(self):
        self.write(minimal("box", "box2"), self.live)
        self.assertIn("ok: 2 machines, 0 projects, 0 errors", self.run_here("check").stdout)
        self.assertEqual(self.placement("compute", "box2")["host"], "box2")

    def test_an_installed_system_file_wins_over_compute_routing_config(self):
        self.write(minimal("box"), self.live)
        other = os.path.join(self.home, "other")
        os.mkdir(other)
        self.write({"machines": {"other": {"ssh_host": "other.invalid", "cores": 2, "mem_gb": 4}},
                    "classes": {"compute": {"prefer": ["other"]}}}, other, "routing.json")
        self.env["COMPUTE_ROUTING_CONFIG"] = os.path.join(other, "routing.json")
        self.assertEqual(self.placement("compute", "box", "other")["host"], "box")
        self.assertRegex(self.run_here("machines").stdout, r"^box ")

    def test_an_installed_system_file_wins_over_a_checkout_routing_json(self):
        self.write(minimal("box"), self.live)
        self.write({"machines": {"other": {"ssh_host": "other.invalid", "cores": 2, "mem_gb": 4}},
                    "classes": {"compute": {"prefer": ["other"]}}}, name="routing.json")
        self.assertEqual(self.placement("compute", "box", "other")["host"], "box")
        self.assertIn("ok: 1 machines", self.run_here("check").stdout)

    def test_a_host_named_after_this_machine_takes_jobs(self):
        self.write(minimal(HOSTNAME))
        got = self.placement("compute", HOSTNAME)
        self.assertEqual(got["host"], HOSTNAME)
        self.assertNotIn(HOSTNAME, got["never_use_hosts"])

    def test_a_second_host_in_system_json_alone_is_routable(self):
        self.write(minimal("box", "box2"))
        self.assertIn("ok: 2 machines, 0 projects, 0 errors", self.run_here("check").stdout)
        got = self.placement("compute", "box2")
        self.assertEqual(got["host"], "box2")
        self.assertEqual({name: got["classes"][name]["prefer"] for name in ("compute", "generic")},
                         {"compute": ["box", "box2"], "generic": ["box", "box2"]})
        self.assertIn("no job host is reachable (checked: box, box2)", self.placement("compute")["why"])

    def test_a_browser_offer_gets_browser_jobs(self):
        system = minimal("box", "box2")
        system["hosts"]["box2"]["offers"] = ["browser"]
        self.write(system)
        got = self.placement("browser", "box", "box2")
        self.assertEqual((got["host"], got["classes"]["browser"]["prefer"]), ("box2", ["box2"]))

    def test_a_one_key_routing_json_keeps_the_never_sync_lists(self):
        self.write(minimal("box"))
        self.write({"version": 1, "local_fallback": False}, name="routing.json")
        builtin = system_config.read_json(os.path.join(ROOT, "config", "defaults.json"))["routing"]
        got = self.placement("compute", "box")
        self.assertEqual({key: got["sync"].get(key) for key in system_config.NEVER_SYNC},
                         {key: builtin["sync"][key] for key in system_config.NEVER_SYNC})
        self.assertIn(".env", got["sync"]["never_sync_globs"])
        self.assertFalse(got["queue_optional"])
        self.assertEqual(got["host"], "box")

    def test_without_any_config_a_command_runs_here_and_then_one_notice_line_on_stderr_names_its_program(self):
        ran = self.run_here("cli", "-e", "GREETING=hello", "sh", "-c", 'echo "$GREETING"; exit 3', code=3)
        self.assertEqual((ran.stdout, ran.stderr), ("hello\n", NOTICE % "sh"))
        merged = subprocess.run([sys.executable, self.script, self.tree, self.home, "cli", "echo out; echo err >&2"],
                                env=self.env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120)
        self.assertEqual(merged.stdout, "out\nerr\n" + NOTICE % "sh")
        screen, terminal = pty.openpty()
        self.addCleanup(os.close, screen)
        self.addCleanup(os.close, terminal)
        subprocess.run([sys.executable, self.script, self.tree, self.home, "cli", "echo", "hello"], env=self.env,
                       stdout=subprocess.PIPE, stderr=terminal, timeout=120, check=True)
        self.assertEqual(os.read(screen, 4096).decode().splitlines(), [(NOTICE % "echo").rstrip()])
        for options in (["-q"], ["--quiet"], ["--local"]):
            ran = self.run_here("cli", *options, "echo", "hello")
            self.assertEqual((ran.stdout, ran.stderr), ("hello\n", ""))
        missing = self.run_here("cli", "no-such-command-here", code=127)
        self.assertEqual((missing.stdout, missing.stderr), ("", "[heavy] cannot run no-such-command-here: No such file "
                                                                "or directory (`heavy help` lists heavy's own commands)\n"))
        self.assertEqual(self.run_here("cli", "sh", "-c", "kill -TERM $$", code=-signal.SIGTERM).stderr, "")
        stopped = subprocess.Popen([sys.executable, self.script, self.tree, self.home, "cli", "echo ready; sleep 60"],
                                   env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.assertEqual(stopped.stdout.readline(), "ready\n")
        stopped.terminate()
        self.assertEqual((stopped.wait(timeout=30), stopped.stdout.read(), stopped.stderr.read()),
                         (-signal.SIGTERM, "", ""))
        stopped.stdout.close()
        stopped.stderr.close()
        self.assertFalse(os.listdir(self.live))
        self.run_here("cli", "host", "add")
        ran = self.run_here("cli", "echo", "hello")
        self.assertEqual((ran.stdout, ran.stderr), ("hello\n", ""))

    def start(self, *command, what="cli", **options):
        """heavy with no config, running COMMAND in a session of its own (no terminal); its group dies at the end.
        WHAT "late" takes a signal number and a descriptor first: heavy reads one byte from that descriptor as soon
        as the command has started, and then sends itself that signal before it waits for the command."""
        run = subprocess.Popen([sys.executable, self.script, self.tree, self.home, what, *command], env=self.env,
                               start_new_session=True, **options)

        def end():
            with contextlib.suppress(ProcessLookupError):
                os.killpg(run.pid, signal.SIGKILL)
            for stream in (run.stdin, run.stdout, run.stderr):
                if stream:
                    stream.close()
            run.wait()
        self.addCleanup(end)
        return run

    def test_without_any_config_a_signal_sent_to_heavy_alone_reaches_the_command(self):
        program = os.path.basename(sys.executable)
        for number in (signal.SIGINT, signal.SIGQUIT, signal.SIGUSR1, signal.SIGUSR2, signal.SIGALRM):
            with self.subTest(signal=number.name):
                run = self.start(sys.executable, "-c", CATCH, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                 text=True)
                self.assertEqual(run.stdout.readline(), "ready\n")
                run.send_signal(number)
                self.assertEqual(run.communicate(timeout=30), (number.name + "\n", NOTICE % program))
                self.assertEqual(run.returncode, 3)

    def ctrl_c(self, *command, stdin=None):
        """(exit code, screen) of heavy with no config running COMMAND on a terminal of its own, after one Ctrl-C
        typed once the command printed ready. heavy is killed when the screen stays still for 60 seconds."""
        pid, screen = pty.fork()
        if pid == 0:
            try:
                if stdin:
                    os.dup2(os.open(stdin, os.O_RDONLY), 0)
                os.execve(sys.executable, [sys.executable, self.script, self.tree, self.home, "cli", *command],
                          self.env)
            finally:
                os._exit(127)
        self.addCleanup(os.close, screen)
        seen = b""
        while select.select([screen], [], [], 60)[0]:
            try:
                chunk = os.read(screen, 4096)
            except OSError:
                break
            if not chunk:
                break
            seen += chunk
            if seen.endswith(b"ready\r\n"):
                os.write(screen, b"\x03")
        else:
            os.kill(pid, signal.SIGKILL)
        return os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), seen

    def test_without_any_config_ctrl_c_at_the_terminal_reaches_the_command_once(self):
        for stdin in (None, os.devnull):
            with self.subTest(stdin=stdin or "terminal"):
                code, seen = self.ctrl_c(sys.executable, "-c", COUNT, stdin=stdin)
                self.assertEqual(code, 0, seen)
                self.assertIn(b"INT x1\r\n", seen)

    def test_without_any_config_ctrl_c_reaches_a_command_that_left_the_process_group_of_heavy(self):
        own_group = "import os\nos.setpgid(0, 0)\n" + CATCH
        code, seen = self.ctrl_c(sys.executable, "-c", own_group)
        self.assertEqual((code, b"SIGINT\r\n" in seen), (3, True), seen)
        if shutil.which("timeout"):
            self.assertIn(b"SIGINT\r\n", self.ctrl_c("timeout", "30", sys.executable, "-c", CATCH)[1])

    def test_without_any_config_a_signal_that_comes_while_the_command_starts_reaches_it(self):
        program = os.path.basename(sys.executable)
        for number in (signal.SIGINT, signal.SIGTERM):
            with self.subTest(signal=number.name):
                ready, started = os.pipe()
                self.addCleanup(os.close, ready)
                self.addCleanup(os.close, started)
                run = self.start(str(int(number)), str(ready), sys.executable, "-c", CATCH, str(started), what="late",
                                 pass_fds=(ready, started), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                self.assertEqual(run.communicate(timeout=60), ("ready\n%s\n" % number.name, NOTICE % program))
                self.assertEqual(run.returncode, 3)

    def test_without_any_config_heavy_under_a_caller_that_ignores_sigchld_exits_as_exec_would(self):
        def caller():
            signal.signal(signal.SIGCHLD, signal.SIG_IGN)
            signal.pthread_sigmask(signal.SIG_BLOCK, [signal.SIGUSR1])
        ran = self.start("sh", "-c", "exit 7", stderr=subprocess.PIPE, preexec_fn=caller)
        self.assertEqual((ran.wait(timeout=60), ran.stderr.read()), (7, (NOTICE % "sh").encode()))
        for options in ([], ["-q"]):
            with self.subTest(options=options):
                ran = self.start(*options, sys.executable, "-c", STATE, stdout=subprocess.PIPE,
                                 stderr=subprocess.DEVNULL, text=True, preexec_fn=caller)
                self.assertEqual(ran.communicate(timeout=60)[0], "['SIGUSR1'] SIG_IGN\n")

    def test_without_any_config_a_closed_stderr_keeps_the_exit_code_of_the_command(self):
        run = self.start("cat", stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        run.stderr.close()
        run.stdin.write(b"x")
        run.stdin.close()
        self.assertEqual(run.wait(timeout=60), 0)

    def test_without_any_config_heavy_started_with_stderr_closed_exits_with_the_code_of_the_command(self):
        run = self.start("echo out; exit 5", stdout=subprocess.PIPE, preexec_fn=lambda: os.close(2))
        self.assertEqual((run.communicate(timeout=60)[0], run.returncode), (b"out\n", 5))

    def test_without_any_config_the_command_inherits_the_open_file_descriptors_above_2(self):
        read, write = os.pipe()
        self.addCleanup(os.close, read)
        run = self.start(sys.executable, "-c", "import os; os.write(%d, b'inherited\\n')" % write, pass_fds=(write,),
                         stderr=subprocess.DEVNULL)
        os.close(write)
        self.assertEqual(run.wait(timeout=60), 0)
        self.assertEqual(os.read(read, 100), b"inherited\n")

    def test_without_any_config_a_command_that_dumps_core_ends_heavy_with_its_signal_and_no_second_core(self):
        hard = resource.getrlimit(resource.RLIMIT_CORE)[1]
        if hard == 0:
            self.skipTest("core dumps are off for this user")
        work = tempfile.mkdtemp(prefix="core-")
        self.addCleanup(shutil.rmtree, work)
        run = self.start("ulimit -c 0; kill -ABRT $$", cwd=work, stderr=subprocess.PIPE,
                         preexec_fn=lambda: resource.setrlimit(resource.RLIMIT_CORE, (hard, hard)))
        status = os.waitpid(run.pid, 0)[1]
        run.returncode = -signal.SIGABRT
        self.assertEqual((os.WIFSIGNALED(status) and os.WTERMSIG(status), os.WCOREDUMP(status), run.stderr.read()),
                         (signal.SIGABRT, False, b""))

    @unittest.skipUnless(sys.platform.startswith("linux"), "the command outlives a killed heavy where Linux has no "
                         "parent-death signal")
    def test_without_any_config_the_command_dies_with_a_killed_heavy(self):
        run = self.start("sh", "-c", "echo ready; exec sleep 60", stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        self.assertEqual(run.stdout.readline(), b"ready\n")
        run.kill()
        self.assertTrue(select.select([run.stdout], [], [], 30)[0], "the command still runs after heavy was killed")
        self.assertEqual(run.stdout.read(), b"")

    def test_without_any_config_a_word_that_needs_a_fleet_says_why_it_stopped_and_what_to_run_next(self):
        result = self.run_here("cli", "log", code=1)
        self.assertEqual(result.stdout, "")
        stopped, next_step = result.stderr.splitlines()
        self.assertRegex(stopped, r"^\[heavy\] stopped: no machine added yet \(.*system\.json is missing\)$")
        self.assertIn("`heavy host add`", next_step)
        self.assertIn("`heavy --local <cmd>`", next_step)
        self.assertIn("try the offline demo: sh ", next_step)
        self.assertTrue(next_step.endswith("examples/demo/run.sh"), next_step)
        self.assertIn("heavy demo", self.run_here("cli").stdout)
        self.assertIn("--single-attempt", self.run_here("cli", "help", "all").stdout)

    def test_without_any_config_local_status_and_where_work(self):
        ran = self.run_here("cli", "--local", "-e", "GREETING=hello", "sh", "-c", 'echo "$GREETING"; exit 3', code=3)
        self.assertEqual((ran.stdout, ran.stderr), ("hello\n", ""))
        self.assertEqual(self.run_here("cli", "--local", "-q", "true").stderr, "")
        self.assertEqual(self.run_here("cli", "--local", "no-such-command-here", code=127).stderr,
                         "[heavy] cannot run no-such-command-here: No such file or directory (`heavy help` lists "
                         "heavy's own commands)\n")
        for words in (["status"], ["where", "npm", "test"]):
            lines = self.run_here("cli", *words).stdout.splitlines()
            self.assertEqual(len(lines), 2, lines)
            self.assertIn("no host added", lines[0])
            self.assertIn("runs here directly as your user, with no SSH", lines[0])
            self.assertIn("add hosts: heavy host add", lines[1])
        self.assertIn("run it: heavy npm test ", lines[1])
        self.assertIn("on this machine until you add an SSH host: heavy <cmd...>", self.run_here("cli").stdout)
        self.assertFalse(os.path.exists(os.path.join(self.live, "system.json")))

    def test_host_add_with_no_ssh_here_makes_this_machine_a_local_only_host(self):
        added = self.run_here("cli", "host", "add")
        self.assertEqual(len(added.stdout.splitlines()), 3, added.stdout)
        self.assertIn("added this machine as a local-only host: `heavy <cmd>` runs here directly as your user, with no "
                      "SSH", added.stdout.splitlines()[0])
        self.assertNotIn("fix:", added.stdout + added.stderr)
        self.assertNotIn(".ssh", added.stdout + added.stderr)
        ran = self.run_here("cli", "-e", "GREETING=hello", "sh", "-c", 'echo "$GREETING"; exit 3', code=3)
        self.assertEqual((ran.stdout, ran.stderr), ("hello\n", ""))
        for options in (["-q"], ["--local"]):
            ran = self.run_here("cli", *options, "echo", "hello")
            self.assertEqual((ran.stdout, ran.stderr), ("hello\n", ""))
        for words in (["status"], ["where", "npm", "test"]):
            lines = self.run_here("cli", *words).stdout.splitlines()
            self.assertEqual(len(lines), 2, lines)
            self.assertIn("this machine is the only host", lines[0])
            self.assertIn("local-only", lines[0])
            self.assertIn("runs here directly as your user, with no SSH", lines[0])
        self.assertIn("run it: heavy npm test", lines[1])
        stopped = self.run_here("cli", "log", code=1).stderr.splitlines()
        self.assertIn("this needs an SSH host, and this machine is a local-only host", stopped[0])
        self.assertIn("`heavy host add` again", stopped[1])
        self.assertIn("heavy host add                  add this machine (local-only when no SSH server answers here)",
                      self.run_here("cli", "--help").stdout)
        self.assertEqual(self.run_here("cli").stdout.splitlines()[-1],
                         "Dashboard: python3 dashboard/factory/server.py --sample in the Heavy checkout (a recorded "
                         "sample fleet on http://127.0.0.1:43002/)")
        again = self.run_here("cli", "host", "add").stdout.splitlines()
        self.assertIn("already added (local-only): `heavy <cmd>` runs here directly as your user, with no SSH", again[0])
        self.assertIn("  fix: ", again[2])
        self.assertEqual(os.listdir(self.live), ["local-only.json"])
        self.assertFalse(os.path.exists(os.path.join(self.home, ".ssh")))

    def test_with_a_fleet_config_a_failed_host_add_adds_nothing_and_the_help_keeps_its_ssh_line(self):
        self.write(minimal("box"))
        failed = self.run_here("cli", "host", "add", code=1)
        self.assertIn("fix: ", failed.stdout)
        self.assertIn("local not added: fix the lines above", failed.stderr)
        self.assertEqual(os.listdir(self.live), [])
        self.assertIn("heavy host add                  add this machine (needs an SSH server here, Git and rsync)",
                      self.run_here("cli", "--help").stdout)
        self.assertIn("heavy npm test                  run any command on the best host: heavy <cmd...>",
                      self.run_here("cli", "--help").stdout)
        self.assertEqual(self.run_here("cli").stdout.splitlines()[-1],
                         "Dashboard: python3 dashboard/factory/server.py in the Heavy checkout (--port, default 43002)")

    def test_the_gate_reads_the_system_publisher_and_no_example_project(self):
        self.write(minimal("box", pushers=["octo", "cat"], gate_publisher="cat",
                           projects={"demo": {"repo": "octo/demo", "repo_id": 7, "branch": "main"}}))
        lines = self.run_here("gate").stdout.splitlines()
        got = json.loads(lines[0])
        self.assertEqual((got["repos"], got["pushers"], got["controller"], got["origin"], lines[1]),
                         (["octo/demo"], ["octo", "cat"], "box", "", "cat"))
        self.assertEqual({key: got["projects"][key] for key in system_config.SITE_EMPTY},
                         {key: [] for key in system_config.SITE_EMPTY})

    def test_without_gate_publisher_no_login_is_the_publisher(self):
        self.write(minimal("box", pushers=["octo"]))
        self.assertIn("gate_publisher must be", self.run_here("gate", code=1).stderr)


class SystemDefaults(unittest.TestCase):
    def folder(self, system, routing=None):
        folder = tempfile.mkdtemp(prefix="config-defaults-")
        self.addCleanup(shutil.rmtree, folder)
        for name, data in (("system.json", system), ("routing.json", routing)):
            if data is not None:
                with open(os.path.join(folder, name), "w", encoding="utf-8") as stream:
                    json.dump(data, stream)
        return os.path.join(folder, "routing.json")

    def test_an_ssh_only_host_is_valid_and_the_first_host_is_the_primary(self):
        self.assertEqual(system_config.check({"version": 1, "hosts": {"box": {"ssh": "localhost"}}}), [])
        system = system_config.filled(minimal("box", "box2"))
        self.assertEqual(system["primary"], {"host": "box", "ssh": "box.invalid", "hostnames": ["box"]})
        self.assertEqual((system["pushers"], system["projects"]), ([], {}))
        self.assertIn("the first one is the primary", " ".join(system_config.check({"version": 1, "hosts": {}})))

    def test_without_routing_json_each_host_is_its_own_callers_entry(self):
        got = system_config.read_routing(self.folder(minimal("box", "box2")))
        self.assertEqual({name: entry.get("self_host_ok") for name, entry in got["callers"]["hosts"].items()},
                         {"box": True, "box2": True})
        self.assertNotIn("disk_floor_gb", got["machines"]["box"])

    def test_a_partial_sync_block_gets_the_never_sync_lists_and_keeps_its_own(self):
        own = [".secret"]
        got = system_config.read_routing(self.folder(minimal("box"), {"sync": {"never_sync_globs": own}}))
        builtin = system_config.builtin_routing(minimal("box"))
        self.assertEqual(got["sync"]["never_sync_globs"], own)
        self.assertEqual(got["sync"]["never_sync_untracked_globs"], builtin["sync"]["never_sync_untracked_globs"])
        self.assertEqual(got["cpu_reservations"], builtin["cpu_reservations"])

    def test_a_routing_json_that_sets_a_key_keeps_its_value(self):
        routing = {"callers": {"hosts": {}}, "local_fallback": False, "classes": {"compute": {"prefer": ["lan2"]}}}
        got = system_config.read_routing(self.folder(minimal("box", "lan2"), routing))
        self.assertEqual(got["local_fallback"], False)
        self.assertNotIn("self_host_ok", got["callers"]["hosts"].get("lan2", {}))
        self.assertEqual(got["classes"]["compute"]["prefer"], ["lan2", "box"])

    def test_a_new_system_host_joins_the_classes_of_an_existing_routing_json(self):
        routing = {"classes": {"compute": {"prefer": ["demo-linux"]}, "generic": {"prefer": ["demo-linux"]}}}
        system = minimal("demo-linux", "lan2")
        system["hosts"]["lan2"]["offers"] = ["browser", "docker"]
        got = system_config.read_routing(self.folder(system, routing))
        self.assertEqual({name: got["classes"][name]["prefer"] for name in ("compute", "generic", "browser")},
                         {"compute": ["demo-linux", "lan2"], "generic": ["demo-linux", "lan2"], "browser": ["lan2"]})
        self.assertNotIn("docker", got["classes"])

    def test_a_null_sync_block_or_list_still_gets_the_never_sync_lists(self):
        builtin = system_config.builtin_routing(minimal("box"))["sync"]
        for sync in (None, [], "off", {"never_sync_globs": None}, {"never_sync_untracked_globs": None, "method": "x"}):
            with self.subTest(sync=sync):
                got = system_config.read_routing(self.folder(minimal("box"), {"version": 1, "sync": sync}))["sync"]
                for key in system_config.NEVER_SYNC:
                    self.assertEqual(got[key], builtin[key])
        got = system_config.read_routing(self.folder(minimal("box"), {"sync": {"method": "x", "never_sync_globs": []}}))
        self.assertEqual((got["sync"]["method"], got["sync"]["never_sync_globs"]), ("x", []))

    def test_no_routing_and_no_system_file_is_one_clear_error(self):
        with self.assertRaisesRegex(system_config.NoConfig, "no Heavy config: .*heavy host add"):
            system_config.read_routing(self.folder(None))


if __name__ == "__main__":
    unittest.main()
