"""VITEST_MAX_WORKERS for peak_admission.VITEST_CAPPED_PROJECT; the memory ask uses the real footprint."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "router"))
import heavy
import peak_admission
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


def caps(argv, env=None, repo=T("example__{app}"), workers=1, command=None, host=None):
    with mock.patch.object(peak_admission, "VITEST_WORKERS", workers):
        return peak_admission.apply_runner_caps(argv, False, command or " ".join(argv), env or {}, 4.0, 10,
                                                repo=repo, host=host)


class VitestWorkers(unittest.TestCase):
    def test_host_memory_sets_the_workers(self):
        run = lambda mem_gb, repo=T("example__{app}"): peak_admission.apply_runner_caps(
            ["npm", "test", "--", "--maxWorkers=2"], False, "npm test -- --maxWorkers=2", {}, 4.0, 10, repo=repo,
            host=T("{laptop}"), mem_gb=mem_gb)[1]
        self.assertEqual(run(16)["VITEST_MAX_WORKERS"], "3")
        self.assertEqual(run(24)["VITEST_MAX_WORKERS"], "4")
        self.assertEqual(run(36)["VITEST_MAX_WORKERS"], "6")
        self.assertEqual(run(128)["VITEST_MAX_WORKERS"], "6")
        self.assertEqual(run(4)["VITEST_MAX_WORKERS"], "1")
        for unknown in (None, "measure", "", -1):
            self.assertEqual(run(unknown)["VITEST_MAX_WORKERS"], "1", unknown)
        self.assertNotIn("VITEST_MAX_WORKERS", run(36, repo="example__other"))

    def test_a_gate_gets_its_charge_rounded_down_within_two_and_three(self):
        gate = lambda cpus: peak_admission.apply_runner_caps(
            ["npm", "test"], False, "npm test", {}, cpus, 10, repo=T("example__{app}"), host=T("{laptop}"), gate=True)[1]
        self.assertEqual([gate(cpus)["VITEST_MAX_WORKERS"] for cpus in (1.0, 2.9, 3.0, 5.0)], ["2", "2", "3", "3"])

    def test_the_capped_project_gets_the_value(self):
        for argv in (["npm", "test", "--", "--maxWorkers=2"], ["npx", "vitest", "run", "test/a.test.ts"], ["npm", "test"]):
            _, env, notes = caps(argv)
            self.assertEqual(env["VITEST_MAX_WORKERS"], "1", argv)
            self.assertIn("VITEST_MAX_WORKERS=1", notes)

    def test_a_script_of_the_capped_project_gets_the_value_too(self):
        # A project gate script starts vitest itself
        for argv in (["sh", ".gate-example/gate.sh"], ["env", "EXTRA=test/mcp/a.test.ts", "sh", ".gate-example/short.sh"],
                     ["python3", ".kitland-x/runner.py", "--remote", "."], ["node", "scripts/check-types.mjs"]):
            _, env, notes = caps(argv)
            self.assertEqual(env["VITEST_MAX_WORKERS"], "1", argv)
            self.assertEqual(notes, ["VITEST_MAX_WORKERS=1"], argv)
            self.assertNotIn("VITEST_MAX_THREADS", env)                      # only a command that names vitest
        with mock.patch.object(peak_admission, "VITEST_WORKERS", 2):
            _, env, _ = peak_admission.apply_runner_caps(None, True, "sh -c 'npm run typecheck; sh gate.sh'", {}, 4.0, 10,
                                                         repo=T("example__{app}"))
        self.assertEqual(env["VITEST_MAX_WORKERS"], "2")
        self.assertNotIn("VITEST_MAX_WORKERS", caps(["sh", "gate.sh"], repo=T("example__{web}"))[1])

    def test_agent_repo_test_shards_are_capped(self):
        run = lambda argv, env=None, cpus=5.9: peak_admission.apply_runner_caps(
            argv, False, " ".join(argv), env or {}, cpus, 10, repo=T("example__{agents-dev}"))
        _, env, notes = run(["/usr/bin/python3", "scripts/verify-local.py"])
        self.assertEqual(env[T("{AGENT}_TEST_PARTS")], "6")                               # the job's 5.9 CPUs, under 8
        self.assertIn(T("{AGENT}_TEST_PARTS=6"), notes)
        self.assertEqual(run(["python3", "scripts/test-shards.py", "run", "--suite", "test"], cpus=2.0)[1][T("{AGENT}_TEST_PARTS")],
                         str(peak_admission.worker_cap(2.0, 10)))
        self.assertEqual(run(["/usr/bin/python3", "scripts/verify-local.py"], env={T("{AGENT}_TEST_PARTS"): "2"})[1][T("{AGENT}_TEST_PARTS")], "2")
        self.assertEqual(run(["/usr/bin/python3", "scripts/verify-local.py"], cpus=9.5)[1][T("{AGENT}_TEST_PARTS")], "8")
        self.assertNotIn(T("{AGENT}_TEST_PARTS"), run(["/usr/bin/python3", "-m", "unittest", "tests.test_records"])[1])

    def test_the_older_names_follow_the_project_cap(self):
        _, env, notes = caps(["npx", "vitest", "run", "test/a.test.ts"])
        self.assertEqual((env["VITEST_MAX_WORKERS"], env["VITEST_MAX_THREADS"], env["VITEST_MAX_FORKS"]), ("1", "1", "1"))
        self.assertEqual(sorted(notes), ["VITEST_MAX_FORKS=1", "VITEST_MAX_THREADS=1", "VITEST_MAX_WORKERS=1"])
        _, env, _ = caps(["npx", "vitest", "run"], env={"VITEST_MAX_THREADS": "3"})              # a value of the caller stays
        self.assertEqual((env["VITEST_MAX_THREADS"], env["VITEST_MAX_FORKS"]), ("3", "1"))

    def test_other_projects_and_other_commands_get_none(self):
        self.assertNotIn("VITEST_MAX_WORKERS", caps(["npm", "test"], repo=T("example__{web}"))[1])
        self.assertNotIn("VITEST_MAX_WORKERS", caps(["npm", "test"], repo=None)[1])
        self.assertNotIn("VITEST_MAX_WORKERS", caps(["node", "scripts/check-types.mjs"], repo=T("example__{web}"))[1])
        self.assertNotIn("VITEST_MAX_WORKERS", caps(["./runner.sh", "generic", T("{app}")])[1])      # a GitHub runner job

    def test_a_lower_value_of_the_caller_stays_and_a_higher_one_is_lowered(self):
        self.assertEqual(caps(["npm", "test"], env={"VITEST_MAX_WORKERS": "1"}, workers=2)[1]["VITEST_MAX_WORKERS"], "1")
        self.assertEqual(caps(["npm", "test"], env={"VITEST_MAX_WORKERS": "6"}, workers=2)[1]["VITEST_MAX_WORKERS"], "2")
        self.assertEqual(caps(["npm", "test"], env={"VITEST_MAX_WORKERS": "x"}, workers=2)[1]["VITEST_MAX_WORKERS"], "2")

    def test_npm_unit_tests_receive_minimums_with_cpu_caps(self):
        for charge, cap in ((4.5, "5"), (5.9, "6")):
            _, env, _ = peak_admission.apply_runner_caps(
                None, True, "cd apps/e2e && npm run test:unit", {}, charge, 14)
            self.assertEqual(env, {"VITEST_MAX_THREADS": cap, "VITEST_MIN_THREADS": "1",
                                   "VITEST_MAX_FORKS": cap, "VITEST_MIN_FORKS": "1"})

    def test_minimums_follow_the_final_project_cap(self):
        caller = {"VITEST_MIN_THREADS": "2", "VITEST_MIN_FORKS": "5", "VITEST_MIN_WORKERS": "4"}
        _, env, _ = peak_admission.apply_runner_caps(["npm", "test"], False, "npm test", caller, 4.0, 10,
                                                     repo=T("example__{app}"), host=T("{mini2}"), mem_gb=16)
        self.assertEqual(env, {"VITEST_MAX_THREADS": "3", "VITEST_MIN_THREADS": "2",
                               "VITEST_MAX_FORKS": "3", "VITEST_MIN_FORKS": "3",
                               "VITEST_MAX_WORKERS": "3", "VITEST_MIN_WORKERS": "3"})


class MemoryAskField(unittest.TestCase):
    def test_the_memory_history_reads_the_two_sample_sum(self):
        # the sum predicts the memory-guard closures; the real footprint made the queue's memory line too weak
        sig = {"repo": "r", "class": "compute", "family": "npm test", "task_shape": "task-*"}
        rows = [{"ts": "2026-01-11T01:0%d:00" % n, "cmd": "npm test", "host": T("{mini2}"), "class": "compute", "repo": "r",
                 "signature_family": "npm test", "signature_task_shape": "task-*",
                 "resources": {"cpu_peak": 2.0, "memory_peak_gb": 8.4, "phys_footprint_peak_gb": 4.8}} for n in range(6)]
        gb, source, _ = heavy.memory_ask(rows, sig, "compute")
        self.assertEqual(source, "fine")
        self.assertAlmostEqual(gb, 8.4, places=3)


if __name__ == "__main__":
    unittest.main()
