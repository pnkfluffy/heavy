"""Black-box pins of the job record that heavy writes and of the placement facts it reads from _GATE_JOB, written
before both get one typed home. Each pin drives log_job or a placement helper and asserts what a reader sees: the
exact jobs.log and jobs-timing.log lines (keys, order, defaults, omissions) and the answers of the helpers."""
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy
import retry

BASE_TIMING_KEYS = [
    "ts", "job", "host", "kind", "project", "job_id", "worker", "class", "suite", "preland", "wait_s", "run_s",
    "sync_s", "exit", "reason", "busy", "burst", "busy_parts", "seed", "disk_need_gb", "disk_gb", "cmd", "task",
    "expected_cost", "resources", "placement", "placement_reason", "resource_kind", "reservation_cpus",
    "cpu_reservation_source",
]
OPTIONAL_TIMING_KEYS = [
    "command_family", "workload", "test_timeout_files", "execution_timeout", "mac_disk_profile", "merge_batch",
    "test_files", "test_failed_files", "host_load_max", "host_ncpu", "host_overload",
    "command_s", "setup_s", "setup_phases", "reconnect_command_s", "outside_phases", "outside_machine",
    "outside_warm", "outside_seed", "outside_resources", "repo", "signature_family", "signature_task_shape",
    "signature_size", "peak_reservation_cpus", "peak_reservation_source", "peak_reservation_samples",
    "cpu_family_p90", "cpu_family_p90_pooled", "vitest_workers", "tiny", "short", "short_kind",
    "mem_ask_gb", "mem_ask_source", "mem_ask_samples",
]


class Pending:
    def __init__(self, value):
        self.value, self.waits = value, []

    def result(self, wait):
        self.waits.append(wait)
        return self.value


class LogJob(unittest.TestCase):
    def setUp(self):
        folder = tempfile.mkdtemp()
        self.addCleanup(lambda: __import__("shutil").rmtree(folder, ignore_errors=True))
        self.log, self.timing = os.path.join(folder, "jobs.log"), os.path.join(folder, "jobs-timing.log")
        self.terminal = []
        for name, value in (("DATA", folder), ("LOG", self.log), ("TIMING_LOG", self.timing),
                            ("TEST_RESULTS_LOG", os.path.join(folder, "test-results.jsonl")),
                            ("_CALLER_IDENTITY", {"caller": "c1", "caller_hostname": "h1"}),
                            ("_INFRA_ATTEMPT", retry.Attempts()), ("_REF_JOB", {}), ("_OUTSIDE", {}),
                            ("attempt_terminal", lambda *args: self.terminal.append(args))):
            patcher = mock.patch.object(heavy, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        patcher = mock.patch.dict(heavy._GATE_JOB, {}, clear=True)
        patcher.start()
        self.addCleanup(patcher.stop)

    def lines(self, path):
        if not os.path.exists(path):
            return []
        with open(path) as stream:
            return stream.read().splitlines()

    def test_minimal_record_line_is_the_record_plus_the_caller_identity(self):
        heavy.log_job({"ts": "t0", "job": "j1", "host": "mini1", "exit": 0})
        self.assertEqual(self.lines(self.log),
                         ['{"ts": "t0", "job": "j1", "host": "mini1", "exit": 0, "caller": "c1", "caller_hostname": "h1"}'])

    def test_routed_reason_follows_the_identity(self):
        heavy._INFRA_ATTEMPT.routed_reason = "ssh failover"
        heavy.log_job({"job": "j1"})
        self.assertEqual(list(json.loads(self.lines(self.log)[0])), ["job", "caller", "caller_hostname", "routed_reason"])

    def test_attempt_defaults(self):
        cases = [({"exit": 0}, "success", "completed"), ({"exit": 3}, "command", "command failed"),
                 ({"exit": 3, "warning": "oom"}, "command", "oom"),
                 ({"exit": 3, "attempt_class": "infra", "attempt_reason": "ssh"}, "infra", "ssh")]
        for extra, cls, reason in cases:
            with self.subTest(extra=extra):
                if os.path.exists(self.log):
                    os.unlink(self.log)
                heavy.log_job(dict({"job": "j1", "attempt": 1}, **extra))
                row = json.loads(self.lines(self.log)[0])
                self.assertEqual((row["attempt_class"], row["attempt_reason"]), (cls, reason))
        os.unlink(self.log)
        heavy.log_job({"job": "j1", "exit": 3})
        self.assertNotIn("attempt_class", json.loads(self.lines(self.log)[0]))

    def test_disk_reroute_leads_the_reason_once(self):
        cases = [({"disk_reroute": "disk-reroute mini1", "reason": "slow"}, "disk-reroute mini1; slow"),
                 ({"disk_reroute": "disk-reroute mini1"}, "disk-reroute mini1; "),
                 ({"disk_reroute": "disk-reroute mini1", "reason": "disk-reroute x"}, "disk-reroute x")]
        for extra, reason in cases:
            with self.subTest(extra=extra):
                if os.path.exists(self.log):
                    os.unlink(self.log)
                heavy.log_job(dict({"job": "j1"}, **extra))
                self.assertEqual(json.loads(self.lines(self.log)[0])["reason"], reason)

    def test_pending_tree_of_the_same_job_is_resolved(self):
        pending = Pending({"id": "tree1"})
        heavy._GATE_JOB.update(job="j1", tree=pending)
        heavy.log_job({"job": "j1"})
        heavy.log_job({"job": "j2"})
        heavy.log_job({"job": "j1", "tree": {"id": "own"}})
        rows = [json.loads(line) for line in self.lines(self.log)]
        self.assertEqual([row.get("tree") for row in rows], [{"id": "tree1"}, None, {"id": "own"}])
        self.assertEqual(pending.waits, [5])

    def test_test_results_are_counted_not_logged(self):
        result = {"file": "a.test.js", "runner": "vitest", "outcome": "passed", "seconds": 1.5, "cases": 3}
        heavy.log_job({"job": "j1", "_test_results": [result]})
        row = json.loads(self.lines(self.log)[0])
        self.assertNotIn("_test_results", row)
        self.assertEqual(row["test_results"], 1)
        self.assertEqual(heavy._REF_JOB["last_results"], [result])
        self.assertEqual(heavy._REF_JOB["last_rec"]["test_results"], 1)

    def test_retrying_row_writes_jobs_log_only(self):
        heavy.log_job({"job": "j1", "retrying": True})
        self.assertEqual(len(self.lines(self.log)), 1)
        self.assertEqual((self.lines(self.timing), self.terminal), ([], []))

    def test_terminal_receipt_only_for_a_real_job(self):
        heavy.log_job({"job": "j1", "host": "mini1", "exit": 0})
        heavy.log_job({"job": "j2", "dry": True})
        heavy.log_job({"host": "mini1"})
        self.assertEqual([(job, host) for job, host, _ in self.terminal], [("j1", "mini1")])

    def test_minimal_timing_row(self):
        heavy.log_job({"ts": "t0", "job": "j1", "cmd": "x" * 200})
        row = json.loads(self.lines(self.timing)[0])
        self.assertEqual(list(row), BASE_TIMING_KEYS)
        self.assertEqual({key: value for key, value in row.items() if value is not None},
                         {"ts": "t0", "job": "j1", "reason": "", "cmd": "x" * 160})

    def test_timing_row_renames_and_copies(self):
        rec = {"queued_s": 4, "duration_s": 9, "reason": "slow", "cmd": None}
        heavy.log_job(dict(rec, job="j1"))
        row = json.loads(self.lines(self.timing)[0])
        self.assertEqual((row["wait_s"], row["run_s"], row["reason"], row["cmd"]), (4, 9, "slow", ""))
        self.assertNotIn("queued_s", row)

    def test_full_timing_row_order(self):
        rec = {"job": "j1", "phases": "not copied", "signature_repo": "cohort"}
        rec.update({key: key for key in OPTIONAL_TIMING_KEYS})
        heavy.log_job(rec)
        row = json.loads(self.lines(self.timing)[0])
        self.assertEqual(list(row), BASE_TIMING_KEYS + OPTIONAL_TIMING_KEYS)
        self.assertEqual(row["repo"], "cohort")
        self.assertEqual(row["outside_seed"], "outside_seed")
        self.assertEqual(json.loads(self.lines(self.log)[0])["phases"], "not copied")

    def test_outside_keys_follow_the_plug(self):
        plug = mock.Mock()
        plug.name = "plugx"
        heavy._OUTSIDE["plug"] = plug
        heavy.log_job({"job": "j1", "plugx_phases": {"run_s": 1}, "outside_phases": "other plug"})
        row = json.loads(self.lines(self.timing)[0])
        self.assertEqual(row["plugx_phases"], {"run_s": 1})
        self.assertNotIn("outside_phases", row)

    def test_bad_timing_input_skips_the_timing_row(self):
        heavy.log_job({"job": "j1", "cmd": 5})
        self.assertEqual((len(self.lines(self.log)), self.lines(self.timing)), (1, []))


class GateJobFacts(unittest.TestCase):
    def setUp(self):
        patcher = mock.patch.dict(heavy._GATE_JOB, {}, clear=True)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.cfg = {"machines": {"mini1": {"backend": "ssh", "host": "m1"}, "mac1": {"storage_budget": True}},
                    "disk_gate": {}}

    def test_empty_facts_mean_report_only(self):
        self.assertFalse(heavy._GATE_JOB)
        self.assertIsNone(heavy.memory_ask_inputs("mini1", {}, self.cfg, 10, 80))
        self.assertIsNone(heavy.copyin_avoided("mini1"))

    def test_facts_serialize_as_a_plain_object(self):
        heavy._GATE_JOB.update(job="j1", kind="heavy", capabilities=["docker"])
        self.assertEqual(json.loads(json.dumps(heavy._GATE_JOB)), {"job": "j1", "kind": "heavy", "capabilities": ["docker"]})
        self.assertEqual(dict(heavy._GATE_JOB, lane=True)["lane"], True)

    def test_storage_base_dir_of_the_selected_host(self):
        heavy._GATE_JOB["storage_base_dirs"] = {"mini1": "/Volumes/Data"}
        self.assertEqual(heavy.backend_for("mini1", self.cfg).base, "/Volumes/Data")

    def test_storage_rule_lane(self):
        with mock.patch.object(heavy.gate_paths, "rule", lambda machine, lane: lane), \
                mock.patch.dict(os.environ, {"COMPUTE_LANE": ""}):
            got = [heavy.gate_storage_rule({})]
            heavy._GATE_JOB["preland"] = True
            got.append(heavy.gate_storage_rule({}))
            heavy._GATE_JOB["release"] = True
            got.append(heavy.gate_storage_rule({}))
        self.assertEqual(got, ["work", "gate", "release"])

    def test_disk_need(self):
        with mock.patch.object(heavy, "need_gb", lambda kind, cfg: {"medium": 5, "heavy": 7}[kind]):
            self.assertEqual(heavy.job_disk_need(self.cfg), 5.0)
            heavy._GATE_JOB.update(kind="heavy", need_gb=3)
            self.assertEqual((heavy.job_disk_need(self.cfg), heavy.job_disk_need(self.cfg, "medium")), (3.0, 5.0))
            self.assertEqual(heavy.candidate_disk_need("mini1", self.cfg, 2.0), 2.0)
            heavy._GATE_JOB["mac_disk_allowance_gib"] = 1.25
            self.assertEqual(heavy.candidate_disk_need("mac1", self.cfg, 2.0), 1.25)

    def test_memory_ask(self):
        machine = {"mem_ask_admission": True, "mem_gb": 16}
        cfg = {"machines": {"mini1": machine}}
        heavy._GATE_JOB.update(job="j1", mem_gb=4, mem_fp_by_host={"*": 6})
        self.assertEqual(heavy.memory_ask_inputs("mini1", {}, cfg, 10, 80)["ask_gb"], 6)
        heavy._GATE_JOB["mem_fp_by_host"] = {"mini1": 9}
        self.assertEqual(heavy.memory_ask_inputs("mini1", {}, cfg, 10, 80)["reserved_gb"], 9)
        heavy._GATE_JOB.update(mem_fp_by_host=None, memory_floor_gb=12)
        got = heavy.memory_ask_inputs("mini1", {}, cfg, 10, 80)
        self.assertEqual((got["ask_gb"], got["reserved_gb"]), (12, 4))

    def test_overflow_for_a_preland_job(self):
        env = {"COMPUTE_OVERFLOW": "1"}
        self.assertFalse(heavy.overflow_requested(env, "medium", None, False))
        heavy._GATE_JOB["preland"] = True
        self.assertTrue(heavy.overflow_requested(env, "medium", None, False))

    def test_copy_in_avoid_window(self):
        with mock.patch.object(heavy.time, "time", return_value=1000.0):
            heavy.copyin_avoid_host("mini1", {"sync": {"copyin_avoid_s": 60}}, "rsync 30")
        self.assertEqual(heavy._GATE_JOB["copyin_avoid"], {"mini1": (1060.0, "rsync 30")})
        self.assertIn("for 20s more (rsync 30)", heavy.copyin_avoided("mini1", now=1040.0))
        self.assertIsNone(heavy.copyin_avoided("mini1", now=1060.0))
        self.assertIsNone(heavy.copyin_avoided("mini2", now=1040.0))

    def test_copy_reservation_released_once(self):
        backend = mock.Mock()
        heavy._GATE_JOB["copy_reservation"] = (backend, "j1", "wt", "/r")
        heavy.release_copy_reservation()
        heavy.release_copy_reservation()
        backend.storage.assert_called_once_with("j1", action="cancel-reserve", wt_name="wt", worktree="/r")
        self.assertNotIn("copy_reservation", heavy._GATE_JOB)

    def test_excluded_hosts(self):
        heavy._GATE_JOB.update(infra_failed_hosts={"host-a"}, avoid_hosts=["host-b"],
                               storage_reserve_failures={"mini1": {"a": heavy.STORAGE_RESERVE_ATTEMPTS}})
        self.assertEqual(heavy.job_excluded_hosts(), {"host-a": heavy.FAILED_HOST_REASON,
                                                      "mini1": heavy.gate_paths.RESERVE_HOST_REASON,
                                                      "host-b": heavy.AVOID_HOST_REASON})

    def test_final_check_note_names_the_job(self):
        folder = tempfile.mkdtemp()
        self.addCleanup(lambda: __import__("shutil").rmtree(folder, ignore_errors=True))
        heavy._GATE_JOB.update(job="j-final", named_lane="gate")
        with mock.patch.object(heavy, "DATA", folder), mock.patch.object(heavy, "_FINAL_NOTES", {}):
            heavy.final_check_note("mini1", "full")
        with open(os.path.join(folder, "queue.log")) as stream:
            self.assertIn("final check refused job=j-final host=mini1 lane=gate: full", stream.read())


if __name__ == "__main__":
    unittest.main()
