"""Black-box pins of heavy's command line: (argv, environment) -> the subcommand run, the job facts that leave
_main, the error and the exit status. Each call stops at the first boundary that the command line reaches:
a subcommand, ref_job_begin (proof and ref jobs), agent_inplace.enter or .preview (every other job)."""
import dataclasses
import io
import os
import sys
import types
import typing
import unittest
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from unittest.mock import patch

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "router"))
import agent_inplace
import agent_placement
import config_show
import gate_capacity
import heavy_cli
import heavy

WORKER = heavy.AGENT_ENV["worker_id"]
TOOLS = {"cmd_long_report": "long-report", "cmd_config_check": "config-check", "cmd_seed_marker": "seed-marker",
         "cmd_status": "status", "cmd_log": "log", "cmd_mirrors": "mirrors", "cmd_grant_hold": "grant-hold",
         "cmd_pro_gc": "pro-gc", "cmd_pro_warm": "pro-warm", "cmd_ref_cleanup": "ref-cleanup"}
MODULES = {"config": config_show, "runner-inventory": types.ModuleType("runner_inventory"), "gate-capacity": gate_capacity}


class Stop(Exception):
    pass


def plain(value):
    if isinstance(value, (set, frozenset, tuple)):
        return sorted(value) if isinstance(value, (set, frozenset)) else list(value)
    return value


def call(argv, env=None, prog="heavy", routing_ignored=False):
    """Run heavy._main once. -> (status, facts, stderr): status is the return value, ("exit", message) for a
    SystemExit, "crash" for another exception, or the boundary that stopped the call."""
    facts, before = {}, dict(env or {})

    def tool(name):
        def run(*args):
            facts["tool"] = [name] + [plain(a) for a in args if not hasattr(a, "__dict__") and a != {}]
            raise Stop("tool")
        return run

    def job(stop):
        def run(module, cfg, args, options, inplace_job):
            extra = {k: v for k, v in inplace_job["gate_env"].items() if os.environ.get(k) != v}
            facts.update(argv=list(args), options=list(options), extra_env=extra, **{
                key: plain(inplace_job[key]) for key in ("lane", "os", "needs", "task", "kind", "cls", "probe",
                                                         "ignored", "shell", "cmd")})
            raise Stop(stop)
        return run

    def begin(cmdstr, opts, extra_env, pulls, dry, cfg):
        facts.update(cmd=cmdstr, extra_env=dict(extra_env), pulls=list(pulls), dry=dry,
                     opts={k: v for k, v in opts.items() if k != "remote_ref"})
        raise Stop("ref_job_begin")

    def audit(job_id, caller, task, project, ignored, kept, dry):
        facts["audit"] = dict(caller=caller, ignored=sorted(ignored), kept=sorted(kept))

    err, out = io.StringIO(), io.StringIO()
    with ExitStack() as stack:
        stack.enter_context(patch.dict(os.environ, before, clear=True))
        stack.enter_context(patch.object(sys, "argv", [prog] + list(argv)))
        for name, value in dict(AGENT_HOME_HOST="pin-home", QUIET=False, caller_name=lambda cfg=None: "pin-caller",
                                land_tool_lane=lambda cfg, ancestors=None: None, git_root=lambda path: None,
                                refresh_copy_hygiene=lambda cfg: None, refresh_seed_marker_policy=lambda cfg: None,
                                attempt_receipt=lambda *a, **k: None, log_caller_placement=audit,
                                routing_env_ignored=lambda: routing_ignored,
                                ref_job_begin=begin).items():
            stack.enter_context(patch.object(heavy, name, value))
        loaded = stack.enter_context(patch.object(heavy, "load_cfg", return_value={}))
        stack.enter_context(patch.object(heavy, "_INFRA_ATTEMPT", dataclasses.replace(heavy._INFRA_ATTEMPT, single_attempt=False)))
        stack.enter_context(patch.object(agent_inplace, "enter", job("enter")))
        stack.enter_context(patch.object(agent_inplace, "preview", job("preview")))
        for name, label in TOOLS.items():
            stack.enter_context(patch.object(heavy, name, tool(label)))
        stack.enter_context(patch.dict(sys.modules, runner_inventory=MODULES["runner-inventory"]))
        for label, module in MODULES.items():
            stack.enter_context(patch.object(module, "main", tool(label), create=True))
        stack.enter_context(redirect_stderr(err))
        stack.enter_context(redirect_stdout(out))
        try:
            status = heavy._main()
        except Stop as stop:
            status = str(stop)
        except SystemExit as stop:
            status = ("exit", stop.code)
        except Exception:
            status = "crash"
        facts.update(config_read=loaded.called, quiet=heavy.QUIET, single_attempt=heavy._INFRA_ATTEMPT.single_attempt,
                     **{name: os.environ.get(name) for name in ("COMPUTE_LANE", "COMPUTE_LONG")})
    facts["stdout"] = out.getvalue()[:40]
    return status, facts, err.getvalue()


class Subcommands(unittest.TestCase):
    """A word before any option names a subcommand; the five before the config read run without one."""

    def test_each_subcommand_reaches_its_handler(self):
        cases = [
            (["long-report", "--days", "2"], ["long-report", ["--days", "2"]], False),
            (["config-check", "routing.json"], ["config-check", ["routing.json"]], False),
            (["config", "show", "--json"], ["config", ["show", "--json"]], False),
            (["config", "sources"], ["config", ["sources"]], False),
            (["seed-marker", "status"], ["seed-marker", ["status"]], False),
            (["--runner-inventory", "--json"], ["runner-inventory", ["--json"]], True),
            (["gate-capacity", "x"], ["gate-capacity", ["x"]], True),
            (["status"], ["status"], True),
            (["status", "extra"], ["status"], True),
            (["log"], ["log", 20], True),
            (["log", "5"], ["log", 5], True),
            (["mirrors", "a", "b"], ["mirrors", ["a", "b"]], True),
            (["__grant-hold", "gtoken"], ["grant-hold", "gtoken"], True),
            (["__pro-gc"], ["pro-gc"], True),
            (["__pro-warm", "/r", "sub", '["a"]'], ["pro-warm", "/r", "sub", ["a"]], True),
            (["__pro-warm", "/r", "sub", '["a"]', "more"], ["pro-warm", "/r", "sub", ["a"]], True),
            (["__ref-cleanup"], ["ref-cleanup"], False),
        ]
        for argv, tool, config_read in cases:
            with self.subTest(argv=argv):
                status, facts, _ = call(argv)
                self.assertEqual(status, "tool")
                self.assertEqual(facts["tool"], tool)
                self.assertIs(facts["config_read"], config_read)

    def test_help_words_print_the_usage(self):
        for argv in (["-h"], ["--help"], ["help"], ["help", "me"]):
            with self.subTest(argv=argv):
                status, facts, _ = call(argv)
                self.assertEqual(status, 0)
                self.assertTrue(facts["stdout"].strip())
                self.assertFalse(facts["config_read"])

    def test_no_command_prints_the_usage_and_exits_2(self):
        for argv in ([], ["--"], ["--local", "--"], ["where"]):
            with self.subTest(argv=argv):
                status, facts, _ = call(argv)
                self.assertEqual(status, 2)
                self.assertTrue(facts["stdout"].strip())

    def test_a_subcommand_word_with_the_wrong_arity_is_a_job_command(self):
        for argv, command in ((["__grant-hold"], ["__grant-hold"]), (["__grant-hold", "a", "b"], ["__grant-hold", "a", "b"]),
                              (["__pro-warm", "a", "b"], ["__pro-warm", "a", "b"]), (["__ref-cleanup", "a"], ["__ref-cleanup", "a"]),
                              (["config"], ["config"]),
                              (["config", "edit"], ["config", "edit"]), (["where", "status"], ["status"]),
                              (["--", "status"], ["status"]), (["--local", "help"], ["help"])):
            with self.subTest(argv=argv):
                status, facts, _ = call(argv)
                self.assertIn(status, ("enter", "preview"))
                self.assertEqual(facts["argv"], command)

    def test_any_number_of_words_after_an_open_subcommand(self):
        self.assertEqual(heavy_cli.parse_command(["mirrors"] + ["x"] * 70000).kind, "tool")

    def test_log_needs_a_number(self):
        self.assertEqual(call(["log", "x"])[0], "crash")


class JobOptions(unittest.TestCase):
    """heavy [where] [OPTIONS] [--] CMD: the options end at `--` or at the first word that is no option."""

    def test_plain_command(self):
        status, facts, _ = call(["--", "/bin/true", "-x"])
        self.assertEqual(status, "enter")
        self.assertEqual((facts["argv"], facts["options"], facts["lane"], facts["os"], facts["needs"], facts["cls"]),
                         (["/bin/true", "-x"], ["--"], "work", None, [], "compute"))
        self.assertEqual((facts["task"], facts["kind"], facts["probe"], facts["ignored"], facts["extra_env"]),
                         (None, None, False, [], {}))

    def test_options_end_at_the_first_word(self):
        status, facts, _ = call(["--task", "t1", "make", "--host", "x"])
        self.assertEqual(status, "enter")
        self.assertEqual((facts["argv"], facts["options"], facts["task"]), (["make", "--host", "x"], ["--task", "t1"], "t1"))

    def test_where_is_a_dry_run(self):
        status, facts, _ = call(["where", "--os", "linux", "--", "true"])
        self.assertEqual(status, "preview")
        self.assertEqual((facts["argv"], facts["options"], facts["os"]), (["true"], ["where", "--os", "linux", "--"], "linux"))

    def test_shell_line(self):
        status, facts, _ = call(["--", "make a && make b"])
        self.assertEqual((status, facts["shell"], facts["cmd"]), ("enter", True, "make a && make b"))
        status, facts, _ = call(["--", "echo", "a b"])
        self.assertEqual((status, facts["shell"], facts["cmd"]), ("enter", False, "echo 'a b'"))

    def test_valued_options_and_the_last_one_wins(self):
        argv = ["--lane", "work", "--lane", "gate", "--os", " Darwin ", "--kind", "k1", "--kind", "test",
                "--task", "t1", "--needs", "docker, ,browser", "--requires", "git-lfs", "--class", "c1", "--class", "compute",
                "-e", "A=1", "-e", "B=x=y", "-e", "A=2", "--long", "why", "-q", "--", "/bin/true"]
        status, facts, _ = call(argv)
        self.assertEqual(status, "enter")
        self.assertEqual((facts["lane"], facts["os"], facts["kind"], facts["task"], facts["cls"]),
                         ("gate", "darwin", "test", "t1", "browser"))
        self.assertEqual(facts["needs"], ["browser", "docker", "git-lfs"])
        self.assertEqual(facts["extra_env"], {"A": "2", "B": "x=y"})
        self.assertEqual((facts["COMPUTE_LANE"], facts["COMPUTE_LONG"], facts["quiet"]), ("gate", "why", True))

    def test_quiet_long_form(self):
        self.assertTrue(call(["--quiet", "--", "true"])[1]["quiet"])
        self.assertFalse(call(["--", "true"])[1]["quiet"])

    def test_lane_flag_overrides_the_environment(self):
        status, facts, _ = call(["--lane", "gate", "--", "true"], {"COMPUTE_LANE": "work"})
        self.assertEqual((status, facts["lane"], facts["COMPUTE_LANE"]), ("enter", "gate", "gate"))
        status, facts, _ = call(["--", "true"], {"COMPUTE_LANE": "batch"})
        self.assertEqual((status, facts["lane"]), ("enter", "batch"))

    def test_real_main_demotes_before_queue_publication(self):
        task = "author-preflight-units-1-123"
        for kind in ("release", "hotfix"):
            with self.subTest(kind=kind):
                args = ["--kind", kind, "--", "true"]
                status, facts, _ = call(args)
                self.assertEqual((status, facts["lane"]), ("enter", kind))
                status, facts, _ = call(["--task", task, "--lane", "unknown", *args])
                self.assertEqual((status, facts["lane"], facts["COMPUTE_LANE"]), ("enter", "work", "work"))

    def test_worker_gate_uses_the_job_priority_and_keeps_the_original_gate_environment(self):
        env = {WORKER: "agent", "COMPUTE_LANE": "gate", "COMPUTE_PRIORITY": "release"}
        for flags, lane, live, original in (
            ([], "release", "gate", None),
            (["-e", "COMPUTE_PRIORITY=work"], "work", "work", "gate"),
            (["-e", "COMPUTE_PRIORITY=work", "--lane", "gate"], "gate", "gate", None),
        ):
            with self.subTest(flags=flags):
                status, facts, _ = call([*flags, "--", "true"], env)
                self.assertEqual((status, facts["lane"], facts["COMPUTE_LANE"]), ("enter", lane, live))
                self.assertEqual(facts["extra_env"].get("COMPUTE_LANE"), original)

    def test_environment_defaults(self):
        status, facts, _ = call(["--", "true"], {"COMPUTE_OS": " LINUX ", "HEAVY_PROBE_RUN": "1"})
        self.assertEqual((status, facts["os"], facts["probe"]), ("enter", "linux", True))
        status, facts, _ = call(["--os", "darwin", "--", "true"], {"COMPUTE_OS": "linux"})
        self.assertEqual(facts["os"], "darwin")
        self.assertTrue(call(["--probe-run", "--", "true"])[1]["probe"])

    def test_browser_program_names(self):
        for prog in ("pw", "browser"):
            with self.subTest(prog=prog):
                status, facts, _ = call(["--", "true"], prog=prog)
                self.assertEqual((status, facts["cls"]), ("enter", "browser"))
        self.assertEqual(call(["--class", "compute", "--", "true"], prog="pw")[1]["cls"], "compute")

    def test_gate_options(self):
        status, facts, _ = call(["--single-attempt", "--", "true"])
        self.assertEqual((status, facts["single_attempt"]), ("enter", True))
        status, facts, _ = call(["--single-attempt", "--gate-wait-seconds", "30", "--", "true"])
        self.assertEqual((status, facts["single_attempt"]), ("enter", True))

    def test_proof_and_ref_options_reach_the_ref_job(self):
        argv = ["--proof", "--proof-fresh", "--proof-max-age", "3600", "--ref", "HEAD~1", "--pull", "out/a",
                "--pull", "out/b", "--pull-changed", "--install-all", "--no-install", "--services", "postgres,,redis",
                "--services", "redis", "-e", "K=V", "--", "npm", "test"]
        status, facts, _ = call(argv)
        self.assertEqual(status, "ref_job_begin")
        self.assertEqual(facts["opts"], dict(ref="HEAD~1", proof=True, proof_fresh=True, proof_max_age="3600", local=False,
                                             forced_host=False, strict_host=False, services=True, install_all=True,
                                             pull_changed=True))
        self.assertEqual((facts["pulls"], facts["extra_env"], facts["dry"], facts["cmd"]),
                         (["out/a", "out/b"], {"K": "V"}, False, "npm test"))

    def test_local_proof(self):
        status, facts, _ = call(["--local", "--proof", "--", "true"])
        self.assertEqual((status, facts["opts"]["local"]), ("ref_job_begin", True))

    def test_where_proof_is_dry(self):
        status, facts, _ = call(["where", "--proof", "--", "true"])
        self.assertEqual((status, facts["dry"]), ("ref_job_begin", True))


class Placement(unittest.TestCase):
    """Host options and their environment twins, and the audit of what the router ignores."""

    def test_agent_pins_and_exclusions_are_ignored_in_the_work_lane(self):
        env = {WORKER: "w1"}
        status, facts, _ = call(["--host", "m1", "--strict-host", "--avoid-host", " m2 ", "--queue-deadline", "9",
                                 "--os", "darwin", "--", "true"], env)
        self.assertEqual(status, "enter")
        self.assertEqual(facts["audit"], dict(caller="agent", ignored=["--avoid-host", "--host", "--queue-deadline", "--strict-host"],
                                              kept=["--os darwin"]))
        self.assertEqual(facts["ignored"], ["--avoid-host", "--host", "--queue-deadline", "--strict-host"])

    def test_environment_placement_is_audited(self):
        env = {WORKER: "w1", "COMPUTE_STRICT_HOST": "1", "COMPUTE_AVOID_HOST": "m3", "COMPUTE_OS": "darwin",
               "COMPUTE_QUEUE_DEADLINE_S": "5"}
        status, facts, _ = call(["--", "true"], env)
        self.assertEqual(status, "enter")
        self.assertEqual(facts["audit"], dict(caller="agent", ignored=["COMPUTE_AVOID_HOSTS", "COMPUTE_QUEUE_DEADLINE_S",
                                                               "COMPUTE_STRICT_HOST"], kept=["COMPUTE_OS=darwin"]))

    def test_a_darwin_os_is_audited_even_when_a_later_os_wins(self):
        status, facts, _ = call(["--os", "darwin", "--os", "linux", "--avoid-host", "m1", "--", "true"], {WORKER: "w1"})
        self.assertEqual((status, facts["os"]), ("enter", "linux"))
        self.assertEqual(facts["audit"]["kept"], ["--os darwin"])

    def test_deadline_alone_is_audited_for_the_caller(self):
        status, facts, _ = call(["--queue-deadline", "9", "--", "true"])
        self.assertEqual((status, facts["audit"]), ("enter", dict(caller="caller", ignored=["--queue-deadline"], kept=[])))

    def test_an_ignored_routing_file_is_audited(self):
        status, facts, _ = call(["--", "true"], routing_ignored=True)
        self.assertEqual((status, facts["audit"]), ("enter", dict(caller="caller", ignored=["COMPUTE_ROUTING_CONFIG"], kept=[])))
        status, facts, _ = call(["--queue-deadline", "9", "--", "true"], routing_ignored=True)
        self.assertEqual(facts["audit"]["ignored"], ["--queue-deadline", "COMPUTE_ROUTING_CONFIG"])

    def test_strict_pin_from_a_service_to_the_agent_home_is_refused(self):
        status, _, err = call(["--host", "pin-home", "--strict-host", "--", "true"])
        self.assertEqual(status, heavy.PIN_RULE_EXIT)
        self.assertIn("strict pin to pin-home", err)

    def test_proof_shows_the_pin(self):
        status, facts, _ = call(["--host", "m1", "--strict-host", "--proof", "--", "true"])
        self.assertEqual((status, facts["opts"]["forced_host"], facts["opts"]["strict_host"]), ("ref_job_begin", "m1", True))
        status, facts, _ = call(["--host", "m1", "--proof", "--", "true"], {"COMPUTE_STRICT_HOST": "1"})
        self.assertEqual((facts["opts"]["forced_host"], facts["opts"]["strict_host"]), ("m1", True))


class Errors(unittest.TestCase):
    """What a wrong command line prints and its exit status. No job starts."""

    def assert_exit(self, argv, message, env=None):
        status, facts, _ = call(argv, env)
        self.assertEqual(status, ("exit", message))
        self.assertNotIn("argv", facts)

    def test_unknown_options(self):
        for flag in ("--bogus", "-x", "-", "--help", "-h", "--host=m1", "--runner-inventory"):
            with self.subTest(flag=flag):
                self.assert_exit(["--local", flag, "--", "true"], "[heavy] unknown option %s (see heavy --help)" % flag)
        self.assert_exit(["where", "--help"], "[heavy] unknown option --help (see heavy --help)")

    def test_an_option_without_its_value_fails_before_any_job(self):
        for flag in sorted(heavy_cli.VALUED - {"--git-base", "--gate-wait-seconds"}):
            with self.subTest(flag=flag):
                status, facts, _ = call(["--local", flag])
                self.assertTrue(status == "crash" or status[0] == "exit", status)
                self.assertNotIn("argv", facts)

    def test_git_base_without_a_ref(self):
        status, _, err = call(["--git-base"])
        self.assertEqual((status, err), (heavy.REF_JOB_USAGE_EXIT, "--git-base needs an origin tracking ref\n"))

    def test_env_option_needs_a_name_and_value(self):
        status, facts, _ = call(["-e", "NOVALUE", "--", "true"])
        self.assertTrue(status == "crash" or status[0] == "exit", status)
        self.assertNotIn("argv", facts)

    def test_gate_wait_seconds(self):
        self.assert_exit(["--gate-wait-seconds", "x", "--", "true"], "[heavy] --gate-wait-seconds needs a nonnegative integer")
        self.assert_exit(["--gate-wait-seconds"], "[heavy] --gate-wait-seconds needs a nonnegative integer")
        self.assert_exit(["--gate-wait-seconds", "5", "--", "true"], "[heavy] --gate-wait-seconds requires --single-attempt")
        self.assert_exit(["--gate-wait-seconds", "x", "--bogus"], "[heavy] --gate-wait-seconds needs a nonnegative integer")
        self.assert_exit(["--healthy-host", "--local", "--", "true"],
                         "[heavy] gate host selection requires a measured fleet host through the queue")

    def test_first_error_wins(self):
        self.assert_exit(["--bogus", "--gate-wait-seconds", "x"], "[heavy] unknown option --bogus (see heavy --help)")

    def test_option_conflicts(self):
        self.assert_exit(["--strict-host", "--", "true"], "[heavy] --strict-host requires --host")
        self.assert_exit(["--hold", "30", "--", "true"], "[heavy] --hold belongs to `heavy where`; run the job with --grant TOKEN")
        self.assert_exit(["--os", "windows", "--", "true"], "[heavy] --os / COMPUTE_OS must be darwin or linux")
        self.assert_exit(["--", "true"], "[heavy] --os / COMPUTE_OS must be darwin or linux", {"COMPUTE_OS": "bsd"})
        self.assert_exit(["--needs", "warp,docker", "--", "true"], "[heavy] unknown requirements: warp")
        self.assert_exit(["--pull", "/etc/x", "--", "true"], "[heavy] --pull paths must stay inside the worktree")
        self.assert_exit(["--pull", "a/../../x", "--", "true"], "[heavy] --pull paths must stay inside the worktree")
        self.assert_exit(["--lane", "slow", "--", "true"], "[heavy] " + heavy.queue_lane_problem("slow"))

    def test_remote_ref_usage(self):
        status, _, err = call(["--input", "a=b", "--", "true"])
        self.assertEqual((status, err), (heavy.RR_USAGE_EXIT, "heavy: --input needs --remote-ref\n"))
        status, _, err = call(["--git-state", "--", "true"])
        self.assertEqual((status, err), (heavy.RR_USAGE_EXIT, "heavy: --git-state needs --ref or --remote-ref\n"))
        status, _, err = call(["--remote-ref", "abc", "--ref", "HEAD", "--local", "--pull-changed", "--", "true"])
        self.assertEqual((status, err), (heavy.RR_USAGE_EXIT,
                                         "heavy: --remote-ref cannot be combined with --ref, --local, --pull-changed\n"))


class Table(unittest.TestCase):
    """heavy_cli's tables: every tool name has a word, and the valued options are the table's."""

    def test_every_tool_name_has_a_word_and_a_handler(self):
        names = {row[0] for row in heavy_cli.TOOLS.values()}
        self.assertEqual(names, set(typing.get_args(heavy_cli.ToolName)))
        self.assertEqual(names, set(TOOLS.values()) | set(MODULES) | {"help"})

    def test_valued_options(self):
        for flag in heavy_cli.VALUED:
            self.assertEqual(agent_placement.option_values([flag, "v", "--"]), {flag: ["v"]}, flag)
        self.assertEqual(agent_placement.option_values(["--single-attempt", "v"]), {"--single-attempt": [None]})
        self.assertEqual(heavy_cli.GATE_FLAGS, {"--single-attempt", "--healthy-host", "--gate-wait-seconds"})
        self.assertNotIn("--proof", heavy_cli.VALUED)

    def test_comma_lists(self):
        flags, command = heavy_cli.parse_flags(["--services", "a, ,b,", "--needs", " x , ,y", "--", "c"], {}, "heavy",
                                               lambda flag, words: True)
        self.assertEqual((flags.services, flags.needs, command), (("a", " ", "b"), frozenset({"x", "y"}), ["c"]))


if __name__ == "__main__":
    unittest.main()
