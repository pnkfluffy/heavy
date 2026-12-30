"""The one rerun rule (router/rerun.py): unit, narrowing, skips and verdict."""
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "router"))
import rerun  # noqa: E402
import test_results  # noqa: E402


def first(**over):
    base = dict(job="J1", host="mac-a", exit=1, argv=("node", "--test", "tests/a.test.mjs", "tests/b.test.mjs"),
                kind="test", lane="work", project="proj-a", wall_s=60.0, infra=False, mac=True)
    return rerun.First(**dict(base, **over))


def units(*names, runner="node-test", seconds=None):
    return tuple(rerun.Unit(name, runner, seconds) for name in names)


def failed(*names, runner="node-test", seconds=None):
    """The first run's records of failed files."""
    return [{"file": name, "runner": runner, "outcome": "fail", "seconds": seconds, "cases": None} for name in names]


def no_history(_name):
    return None


def passed(*names, runner):
    return [{"file": name, "runner": runner, "outcome": "pass", "seconds": None, "cases": None} for name in names]


def collect(text, command, code):
    collector = test_results.Collector()
    collector.feed(text.encode())
    return collector.results(command, code)


class Narrow(unittest.TestCase):
    def test_node_test_keeps_only_the_failed_files(self):
        argv = ["node", "--test", "--test-reporter", "tap", "tests/a.test.mjs", "./tests/b.test.mjs"]
        got = rerun.narrow(argv, units("tests/b.test.mjs"))
        self.assertEqual(got, (["node", "--test", "--test-reporter", "tap", "./tests/b.test.mjs"],
                               {"HEAVY_RERUN_UNITS": "tests/b.test.mjs"}, True))

    def test_vitest_keeps_only_the_failed_files(self):
        argv = ["npx", "vitest", "run", "--reporter", "default", "src/a.test.ts", "src/b.test.ts", "src/c.test.ts"]
        got, _, narrowed = rerun.narrow(argv, units("src/a.test.ts", "src/c.test.ts", runner="vitest"),
                                        passed("src/b.test.ts", runner="vitest"))
        self.assertEqual(got, ["npx", "vitest", "run", "--reporter", "default", "src/a.test.ts", "src/c.test.ts"])
        self.assertTrue(narrowed)

    def test_unittest_keeps_only_the_failed_modules(self):
        argv = ["/usr/bin/env", "PYTHONPATH=tests", "/usr/bin/python3", "-B", "-m", "unittest", "-v",
                "test_cleanup_disk", "test_job_scope", "tests.test_home"]
        got, _, narrowed = rerun.narrow(argv, units("test_job_scope.py", "tests/test_home.py", runner="unittest"),
                                        passed("test_cleanup_disk.py", runner="unittest"))
        self.assertEqual(got, ["/usr/bin/env", "PYTHONPATH=tests", "/usr/bin/python3", "-B", "-m", "unittest", "-v",
                               "test_job_scope", "tests.test_home"])
        self.assertTrue(narrowed)

    def test_a_file_without_a_record_stays_in_the_rerun(self):
        argv = ["npx", "vitest", "run", "src/a.test.ts", "src/b.test.ts", "src/c.test.ts"]
        got, _, narrowed = rerun.narrow(argv, units("src/a.test.ts", runner="vitest"), passed("src/b.test.ts", runner="vitest"))
        self.assertEqual((got, narrowed), (["npx", "vitest", "run", "src/a.test.ts", "src/c.test.ts"], False))

    def test_unittest_discover_is_not_narrowed(self):
        argv = ["python3", "-m", "unittest", "discover", "-s", "tests", "-p", "test_*.py"]
        self.assertEqual(rerun.narrow(argv, units("tests/test_x.py", runner="unittest")),
                         (argv, {"HEAVY_RERUN_UNITS": "tests/test_x.py"}, False))

    def test_a_wrapper_gets_the_units_in_the_environment(self):
        argv = ["/bin/sh", "-c", "node scripts/ci/kit/runner.mjs --shard 3"]
        got = rerun.narrow(argv, units("test/a.test.ts", "test/b.test.ts", runner="wrapper"))
        self.assertEqual(got, (argv, {"HEAVY_RERUN_UNITS": "test/a.test.ts\ntest/b.test.ts"}, False))

    def test_a_failed_file_the_argv_does_not_name_keeps_the_argv(self):
        argv = ["node", "--test", "tests/a.test.mjs"]
        self.assertEqual(rerun.narrow(argv, units("tests/other.test.mjs")),
                         (argv, {"HEAVY_RERUN_UNITS": "tests/other.test.mjs"}, False))


class Plan(unittest.TestCase):
    def test_node_test_keeps_the_crashed_file_when_a_spec_prints_a_core_footer(self):
        job = first(argv=("node", "--test", "tests/a-e2e.mjs", "tests/b-e2e.mjs"))
        results = collect("CORE PASS tests/a-e2e.mjs checks=3\n"
                          "not ok 2 - tests/b-e2e.mjs\n  ---\n"
                          "  location: 'file:///w/tests/b-e2e.mjs:1:1'\n"
                          "  error: 'crashed before its footer'\n", " ".join(job.argv), 1)
        self.assertEqual([(r["file"], r["runner"], r["outcome"]) for r in results],
                         [("tests/b-e2e.mjs", "node-test", "fail")])
        got = rerun.plan(job, results, no_history, {}, "shadow", 0)
        self.assertEqual((got.argv, got.env, got.narrowed),
                         (["node", "--test", "tests/b-e2e.mjs"],
                          {"HEAVY_RERUN_UNITS": "tests/b-e2e.mjs"}, True))

    def test_a_failed_file_gets_a_rerun_that_avoids_the_first_host(self):
        got = rerun.plan(first(), failed("tests/b.test.mjs"), lambda name: 4.0, {}, "shadow", 70)
        self.assertIsInstance(got, rerun.Plan)
        self.assertEqual((got.avoid, got.argv, got.narrowed, got.mac_only), ("mac-a", ["node", "--test", "tests/b.test.mjs"], True, True))
        self.assertEqual((got.budget_s, got.wait_s, got.deadline_s), (60.0, 120.0, 180.0))

    def test_unit_limit_applies_to_the_count_and_utf8_env_bytes(self):
        job = first(argv=("sh", "tests/runner.sh"))
        fifty = tuple(f"tests/{index}.mjs" for index in range(50))
        full_value = ("é" * 32767, "x")  # 64 KiB including the newline
        for names in (fifty, full_value):
            with self.subTest(allowed_count=len(names)):
                got = rerun.plan(job, failed(*names, runner="wrapper"), no_history, {}, "shadow", 0)
                self.assertEqual(got.env["HEAVY_RERUN_UNITS"], "\n".join(names))
        for names in (fifty + ("tests/extra.mjs",), (full_value[0], "xx")):
            with self.subTest(rejected_count=len(names)):
                got = rerun.plan(job, failed(*names, runner="wrapper"), no_history, {}, "shadow", 0)
                self.assertIs(type(got), rerun.Skip)
                self.assertEqual(got.reason, "unit-limit")

    def test_skip_reasons(self):
        passed = [dict(failed("tests/a.test.mjs")[0], outcome="pass")]
        cases = [("off", first(), failed("tests/b.test.mjs"), "off", 0),
                 ("not-test", first(kind="typecheck"), failed("tests/b.test.mjs"), "on", 0),
                 ("infra", first(infra=True), failed("tests/b.test.mjs"), "on", 0),
                 ("no-units", first(), passed, "on", 0)]
        for reason, job, results, mode, elapsed in cases:
            with self.subTest(reason=reason):
                self.assertEqual(rerun.plan(job, results, no_history, {}, mode, elapsed), rerun.Skip(reason))

    def test_a_gate_rerun_must_fit_the_rest_of_the_300_s_budget(self):
        gate = first(lane="gate", kind=None, wall_s=200.0)
        self.assertEqual(rerun.plan(gate, failed("tests/b.test.mjs"), lambda name: 90.0, {}, "on", 250),
                         rerun.Skip("budget"))
        got = rerun.plan(gate, failed("tests/b.test.mjs"), lambda name: 30.0, {}, "on", 200)
        self.assertEqual((got.wait_s, got.deadline_s), (70.0, 100.0))

    def test_a_gate_or_preland_kind_gets_the_300_s_budget_in_every_lane(self):
        for lane in ("release", "hotfix", "revert"):
            for kind in ("gate", "preland"):
                with self.subTest(lane=lane, kind=kind):
                    got = rerun.plan(first(lane=lane, kind=kind, wall_s=250.0), failed("tests/b.test.mjs"),
                                     lambda name: 30.0, {}, "on", 260)
                    self.assertEqual((got.budget_s, got.deadline_s), (40.0, 40.0))

    def test_a_non_gate_rerun_must_fit_the_first_runs_wall_time(self):
        self.assertEqual(rerun.plan(first(wall_s=10.0), failed("tests/b.test.mjs"), lambda name: 11.0, {}, "on", 0),
                         rerun.Skip("budget"))

    def test_a_rerun_that_is_not_narrowed_is_budgeted_at_the_whole_runs_wall_time(self):
        wrapper = first(lane="gate", argv=("/bin/sh", "-c", "node runner.mjs"), wall_s=260.0)
        results = failed("test/a.test.ts", runner="wrapper", seconds=2.0)
        self.assertEqual(rerun.plan(wrapper, results, lambda name: 2.0, {}, "on", 50), rerun.Skip("budget"))
        got = rerun.plan(first(lane="gate", argv=wrapper.argv, wall_s=200.0), results, lambda name: 2.0, {}, "on", 50)
        self.assertEqual((got.narrowed, got.wait_s, got.deadline_s), (False, 50.0, 250.0))

    def test_a_failure_whose_output_names_no_failed_file_gets_no_rerun(self):
        """Only failed test units rerun, never a whole command (setup, lint, a crash)."""
        got = rerun.plan(first(argv=("make", "check")), [], no_history, {"rerun": {"prefer_wait_s": 30}}, "on", 0)
        self.assertEqual(got, rerun.Skip("no-units"))

    def test_a_passing_run_that_names_a_failed_file_gets_a_rerun(self):
        """A kit exits 0 after its own in-shard retry; the file failed once, so it is a unit."""
        wrapper = first(exit=0, argv=("bash", "scripts/ci/kit-part.sh", "1"))
        got = rerun.plan(wrapper, failed("test/fx/b.test.ts", runner="vitest"), no_history, {}, "shadow", 0)
        self.assertEqual((got.units, got.env), (units("test/fx/b.test.ts", runner="vitest"),
                                                {"HEAVY_RERUN_UNITS": "test/fx/b.test.ts"}))
        self.assertEqual(rerun.plan(wrapper, passed("test/fx/b.test.ts", runner="vitest"), no_history, {}, "shadow", 0),
                         rerun.Skip("no-units"))

    def test_mode_defaults_to_shadow_and_reads_the_project(self):
        cfg = {"rerun": {"mode": {"default": "shadow", "proj-a": "on", "proj-b": "bogus"}}}
        self.assertEqual([rerun.mode_for(cfg, p) for p in ("proj-a", "proj-b", "other")], ["on", "shadow", "shadow"])
        self.assertEqual(rerun.mode_for({}, "proj-a"), "shadow")


class PastTheRecordCap(unittest.TestCase):
    """The collector records at most 64 named node --test files. A file past the cap has no record, so it may have
    failed: the rerun keeps it, and it must pass for green."""
    files = ["tests/f%03d.test.mjs" % n for n in range(100)]

    def first_run(self):
        command = ["node", "--test"] + self.files
        text = "".join("not ok 1 - x\n  ---\n  location: '%s:1:1'\n" % f for f in ("tests/f001.test.mjs", "tests/f080.test.mjs"))
        return first(argv=tuple(command)), collect(text, " ".join(command), 1)

    def test_the_rerun_keeps_every_file_past_the_cap(self):
        job, results = self.first_run()
        self.assertEqual([r["file"] for r in results], ["tests/f001.test.mjs"])
        got = rerun.plan(job, results, lambda name: 1.0, {}, "shadow", 0)
        self.assertEqual(got.argv, ["node", "--test", "tests/f001.test.mjs"] + self.files[64:])
        self.assertFalse(got.narrowed)

    def test_units_passing_while_a_file_past_the_cap_fails_again_is_red(self):
        job, results = self.first_run()
        got = rerun.plan(job, results, lambda name: 1.0, {}, "shadow", 0)
        outcome = rerun.decide(got, rerun.Second("J2", "mac-b", 1, [{"file": "tests/f001.test.mjs", "outcome": "pass"}]))
        self.assertEqual((outcome.verdict, outcome.failed_elsewhere), ("red", True))
        line, = rerun.log_lines(job, {}, got, outcome, rerun.Second("J2", "mac-b", 1), "shadow", "T")
        self.assertEqual((line["rerun"]["outcome"], line["verdict"], line["ending"]), ("pass", "red", "fail"))


class Decide(unittest.TestCase):
    def plan(self, *names, runner="node-test", env=None):
        return rerun.Plan(units=units(*names, runner=runner), argv=[], env=env or {}, avoid="mac-a", budget_s=60,
                          wait_s=120, deadline_s=180, narrowed=False, mac_only=True)

    def test_every_failed_unit_passing_is_green(self):
        second = rerun.Second("J2", "mac-b", 0, [{"file": "tests/b.test.mjs", "outcome": "pass"}])
        got = rerun.decide(self.plan("tests/b.test.mjs"), second)
        self.assertEqual((got.verdict, got.rerun_host, got.same_host), ("green", "mac-b", False))

    def test_a_unit_failing_again_is_red_even_on_the_same_host(self):
        second = rerun.Second("J2", "mac-a", 1, [{"file": "tests/a.test.mjs", "outcome": "pass"},
                                                {"file": "tests/b.test.mjs", "outcome": "fail"}])
        got = rerun.decide(self.plan("tests/a.test.mjs", "tests/b.test.mjs"), second)
        self.assertEqual((got.verdict, got.same_host, got.per_unit["tests/a.test.mjs"]), ("red", True, "pass"))

    def test_only_one_explicit_pass_recovers_a_requested_unit(self):
        plan = self.plan("a")
        cases = [(0, [], None), (1, [], None), (0, ["skip"], "skip"), (0, ["timeout"], "timeout"),
                 (0, ["fail"], "fail"), (0, ["pass", "fail"], None), (0, ["fail", "pass"], None),
                 (0, ["skip", "pass"], None), (0, ["pass", "pass"], None)]
        for code, results, expected in cases:
            with self.subTest(code=code, results=results):
                second = rerun.Second("J2", "mac-b", code, [{"file": "a", "outcome": o} for o in results])
                got = rerun.decide(plan, second)
                line, = rerun.log_lines(first(), {}, plan, got, second, "on", "T")
                self.assertEqual((got.verdict, got.per_unit), ("red", {"a": expected}))
                self.assertEqual((line["rerun"]["outcome"], line["verdict"], line["ending"]), (expected, "red", "fail"))
                self.assertIn("0 of 1 failed files passed", rerun.summary(first(), got, "on"))

    def test_one_pass_cannot_cover_a_duplicate_request(self):
        plan = self.plan("a", "a")
        second = rerun.Second("J2", "mac-b", 0, passed("a", runner="node-test"))
        got = rerun.decide(plan, second)
        self.assertEqual((got.verdict, got.per_unit), ("red", {"a": None}))
        self.assertEqual([line["verdict"] for line in rerun.log_lines(first(), {}, plan, got, second, "on", "T")],
                         ["red", "red"])

    def test_an_unrequested_pass_cannot_fill_a_gap(self):
        plan = self.plan("a", "b")
        second = rerun.Second("J2", "mac-b", 0, passed("a", "c", runner="node-test"))
        got = rerun.decide(plan, second)
        self.assertEqual((got.verdict, got.per_unit), ("red", {"a": "pass", "b": None}))
        lines = rerun.log_lines(first(), {}, plan, got, second, "shadow", "T")
        self.assertEqual([(line["unit"], line["rerun"]["outcome"], line["verdict"], line["ending"]) for line in lines],
                         [("a", "pass", "green", "fail"), ("b", None, "red", "fail")])
        self.assertIn("1 of 2 failed files passed", rerun.summary(first(), got, "shadow"))

    def test_a_rerun_that_never_started_is_no_host(self):
        self.assertEqual(rerun.decide(self.plan("tests/b.test.mjs"), rerun.Second(None, None, None)), rerun.Skip("no-host"))
        self.assertEqual(rerun.decide(self.plan("tests/b.test.mjs"), None), rerun.Skip("no-host"))

    def test_a_rerun_stopped_at_its_deadline_or_killed_keeps_the_first_verdict(self):
        plan = self.plan("tests/b.test.mjs")
        cases = [(rerun.Second("J2", "mac-b", None, stop="timeout"), "budget", "timeout"),
                 (rerun.Second(None, None, None, stop="timeout"), "no-host", "no-host"),
                 (rerun.Second("J2", "mac-b", None, stop="killed"), "killed", "killed"),
                 (rerun.Second(None, None, None, stop="killed"), "killed", "killed"),
                 (rerun.Second("J2", "mac-b", None), "error", "error")]
        for second, reason, ending in cases:
            with self.subTest(ending=ending):
                got = rerun.decide(plan, second)
                self.assertEqual(got, rerun.Skip(reason))
                line, = rerun.log_lines(first(), {}, plan, got, second, "shadow", "T")
                self.assertEqual((line["skipped"], line["ending"], line["verdict"]), (reason, ending, "red"))
                self.assertEqual(line["rerun"] and line["rerun"]["outcome"], None)

    def test_a_wrapper_that_ran_only_the_named_units_counts_as_narrowed(self):
        env = {"HEAVY_RERUN_UNITS": "fault:11"}
        only = rerun.Second("J2", "mac-b", 0, [{"file": "fault:11", "outcome": "pass"}])
        everything = rerun.Second("J2", "mac-b", 0, [{"file": "fault:11", "outcome": "pass"},
                                                    {"file": "fault:12", "outcome": "pass"}])
        self.assertTrue(rerun.decide(self.plan("fault:11", runner="wrapper", env=env), only).narrowed)
        self.assertFalse(rerun.decide(self.plan("fault:11", runner="wrapper", env=env), everything).narrowed)


class LogLines(unittest.TestCase):
    def test_no_child_without_a_distinct_job_id(self):
        job = first()
        plan = rerun.plan(job, failed("tests/a.test.mjs"), no_history, {}, "shadow", 0)
        for value in (None, "", "  ", 123, job.job):
            with self.subTest(value=value):
                second = rerun.Second(value, None, None)
                line, = rerun.log_lines(job, {}, plan, rerun.decide(plan, second), second, "shadow", "T")
                self.assertNotIn("child", line)

    def test_one_line_per_unit_with_both_hosts_and_outcomes(self):
        job = first()
        plan = rerun.plan(job, failed("tests/a.test.mjs", "tests/b.test.mjs"), no_history, {}, "shadow", 0)
        second = rerun.Second("J2", "mac-b", 1, [{"file": "tests/a.test.mjs", "outcome": "pass"},
                                                {"file": "tests/b.test.mjs", "outcome": "fail"}], seconds=3.5, wait_s=4.1)
        outcome = rerun.decide(plan, second)
        lines = rerun.log_lines(job, {"repo": "r", "tree": "t", "task": "k"}, plan, outcome, second, "shadow", "T")
        self.assertEqual([(l["unit"], l["first"]["host"], l["rerun"]["host"], l["rerun"]["outcome"], l["verdict"])
                          for l in lines],
                         [("tests/a.test.mjs", "mac-a", "mac-b", "pass", "green"), ("tests/b.test.mjs", "mac-a", "mac-b", "fail", "red")])
        self.assertEqual({(l["mode"], l["narrowed"], l["rerun"]["same_host"], l["rerun"]["wait_s"], l["ending"]) for l in lines},
                         {("shadow", True, False, 4.1, "fail")})
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "data", "reruns.jsonl")
            rerun.append_log(path, lines)
            with open(path) as stream:
                self.assertEqual([json.loads(row)["unit"] for row in stream], ["tests/a.test.mjs", "tests/b.test.mjs"])

    def test_a_logged_skip_has_no_rerun_and_unlogged_skips_write_nothing(self):
        job = first()
        line, = rerun.log_lines(job, {}, rerun.Skip("budget"), None, None, "on", "T")
        self.assertEqual((line["skipped"], line["rerun"], line["verdict"]), ("budget", None, "red"))
        self.assertEqual(rerun.log_lines(job, {}, rerun.Skip("not-test"), None, None, "on", "T"), [])

    def test_the_stderr_line(self):
        outcome = rerun.Outcome("green", "mac-a", False, {"a": "pass", "b": "pass"}, True)
        self.assertEqual(rerun.summary(first(host="mac-b"), outcome, "on"), "[heavy] rerun on mac-a: 2 of 2 failed files passed; green")
        self.assertTrue(rerun.summary(first(), outcome, "shadow").endswith("; shadow: the exit code stays 1"))


class HeavyUnitLines(unittest.TestCase):
    def test_wrapper_lines_are_the_records(self):
        out = collect("HEAVY_UNIT pass core:tests/lobby.mjs 12.5\n ✓ src/a.test.ts (1 test) 3ms\n"
                      "HEAVY_UNIT fail fault:11\n", "node land/run.mjs", 1)
        self.assertEqual(out, [{"file": "core:tests/lobby.mjs", "runner": "wrapper", "cases": None, "outcome": "pass", "seconds": 12.5},
                               {"file": "fault:11", "runner": "wrapper", "cases": None, "outcome": "fail", "seconds": None}])
        self.assertEqual(rerun.failed_units(out), units("fault:11", runner="wrapper"))

    def test_a_line_that_only_mentions_heavy_unit_is_not_a_record(self):
        self.assertEqual(collect("echo HEAVY_UNIT pass x\nHEAVY_UNIT maybe x\n", "make", 0), [])


if __name__ == "__main__":
    unittest.main()
