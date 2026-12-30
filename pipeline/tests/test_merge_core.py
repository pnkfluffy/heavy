"""The typed core of the PR gate and the merge batch: outcomes, verdicts and the heavy client's clock."""
from __future__ import annotations

import random
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

import merge_core
from merge_core import HeavyExit, Limits, Placed, Placement, SuiteFailed, SuiteInfra, SuitePassed, Waiting

SLEEP = [sys.executable, "-c", "import time; time.sleep(30)"]


def run(argv: list[str], placement: Placement | None, limits: Limits, stop: threading.Event | None = None) -> HeavyExit:
    seen = placement or Waiting("waiting", queued=False)
    with subprocess.Popen(argv) as process:
        return merge_core.run_heavy(process, lambda _pid: seen, limits, stop)


class Outcomes(unittest.TestCase):
    def test_a_gate_suite_is_read_from_the_heavy_client_exit(self) -> None:
        self.assertEqual(merge_core.exit_outcome(HeavyExit(0), 60), SuitePassed("passed"))
        self.assertEqual(merge_core.exit_outcome(HeavyExit(3), 60), SuiteFailed("failed", 3))
        self.assertEqual(merge_core.exit_outcome(HeavyExit(98), 60),
                         SuiteInfra("infra", "heavy_exit", "heavy infrastructure exit 98"))
        self.assertEqual(merge_core.exit_outcome(HeavyExit(None, "mac"), 60),
                         SuiteInfra("infra", "timeout", "timeout after 60 s on mac"))
        self.assertEqual(merge_core.exit_outcome(HeavyExit(None), 60), SuiteInfra("infra", "no_host", "no host"))

    def test_a_batch_suite_is_read_from_the_attempt_record(self) -> None:
        self.assertEqual(merge_core.attempt_outcome(0, None), SuitePassed("passed"))
        self.assertEqual(merge_core.attempt_outcome(1, None), SuiteFailed("failed", 1))
        self.assertEqual(merge_core.attempt_outcome(None, "timed out"), SuiteInfra("infra", "timeout", "timed out"))
        self.assertEqual(merge_core.attempt_outcome(0, "lost"), SuiteInfra("infra", "heavy_exit", "lost"))

    def test_each_outcome_has_one_stored_gate_verdict(self) -> None:
        outcomes = [merge_core.exit_outcome(HeavyExit(code, host), 1) for code, host in
                    ((0, None), (1, None), (75, None), (None, "mac"), (None, None))]
        self.assertEqual([merge_core.gate_verdict(outcome) for outcome in outcomes],
                         ["pass", "fail", "error", "timeout", "no_host"])


class Verdicts(unittest.TestCase):
    def state(self, *verdicts: object) -> str:
        return merge_core.commit_state(merge_core.fold(verdicts))

    def test_only_nonempty_all_pass_runs_can_turn_green(self) -> None:
        rng = random.Random(13606)
        for _ in range(128):
            rows = ["pass"] * rng.randrange(9)
            if rng.randrange(2):
                rows.insert(rng.randrange(len(rows) + 1), rng.choice(["fail", "error", "no_host", "timeout", "?", None]))
            self.assertEqual(self.state(*rows) == "success", bool(rows) and set(rows) == {"pass"}, rows)

    def test_the_worst_suite_decides_the_commit_state(self) -> None:
        self.assertEqual(self.state("pass", "pass"), "success")
        self.assertEqual(self.state("pass", "no_host"), "pending")
        self.assertEqual(self.state("no_host", "timeout"), "error")
        self.assertEqual(self.state("error", "fail"), "failure")

    def test_no_verdict_or_an_unknown_one_is_an_error(self) -> None:
        self.assertEqual(self.state(), "error")
        self.assertEqual(self.state("pass", "stopped"), "error")
        self.assertEqual(self.state("pass", None), "error")

    def test_a_flaky_batch_passes_but_keeps_its_verdict(self) -> None:
        self.assertEqual(merge_core.batch_verdict("flaky"), "flaky")
        self.assertEqual([merge_core.commit_state(merge_core.batch_verdict(name))
                          for name in ("green", "flaky", "red", "inherited")],
                         ["success", "success", "failure", "failure"])

    def test_a_status_call_cuts_its_description(self) -> None:
        call = merge_core.status_call("x/y", "a" * 40, "ci-cd/gate", "error", "d" * 141)
        self.assertEqual(call[-1], "description=" + "d" * 140)


class HeavyClock(unittest.TestCase):
    def test_retry_without_a_new_start_time_keeps_the_deadline_and_reports_the_current_host(self) -> None:
        process = mock.Mock(pid=123)
        process.poll.return_value = None
        process.wait.side_effect = [subprocess.TimeoutExpired("heavy", 4), subprocess.TimeoutExpired("heavy", 1), 0]
        hosts = iter(("first", "retry", "retry"))
        with mock.patch.object(merge_core.time, "monotonic", side_effect=[0, 10, 10, 14, 15]):
            result = merge_core.run_heavy(process, lambda _: Placed("placed", next(hosts), None), Limits(5, 4, 1))
        self.assertEqual(result, HeavyExit(None, "retry", 5))
        process.terminate.assert_called_once()

    def test_a_placed_job_ends_at_its_timeout_and_names_its_host(self) -> None:
        started = time.monotonic()
        self.assertEqual(run(SLEEP, Placed("placed", "mac", None), Limits(0.3, 0.05, 1)), HeavyExit(None, "mac", 0.3))
        self.assertLess(time.monotonic() - started, 10)

    def test_a_job_that_waits_for_a_host_ends_at_the_queue_limit(self) -> None:
        self.assertEqual(run(SLEEP, None, Limits(60, 0.05, 1, 0.3)), HeavyExit(None))

    def test_a_job_that_waits_without_a_queue_limit_finishes(self) -> None:
        self.assertEqual(run([sys.executable, "-c", "import time; time.sleep(0.3)"], None, Limits(0.1, 0.05, 1)),
                         HeavyExit(0))

    def test_a_placed_job_that_exits_reports_its_run_time(self) -> None:
        with subprocess.Popen([sys.executable, "-c", "import sys; sys.stdin.read(); sys.exit(4)"],
                              stdin=subprocess.PIPE) as process:
            def placement(_pid: int) -> Placement:
                process.communicate()
                return Placed("placed", "mac", time.time())
            result = merge_core.run_heavy(process, placement, Limits(60, 0.05, 1))
        self.assertEqual((result.returncode, result.host), (4, "mac"))
        self.assertIsNotNone(result.run_s)

    def test_a_stop_ends_the_client(self) -> None:
        stop = threading.Event()
        stop.set()
        self.assertEqual(run(SLEEP, None, Limits(60, 0.05, 1), stop), HeavyExit(None))


class Extract(unittest.TestCase):
    def test_each_tree_goes_to_its_folder_and_a_bad_tree_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, root = Path(tmp) / "repo", Path(tmp) / "out"
            git = ["git", "-C", str(repo)]
            subprocess.run(["git", "init", "-q", str(repo)], check=True)
            (repo / "a.txt").write_text("a\n")
            subprocess.run([*git, "add", "a.txt"], check=True)
            tree = subprocess.run([*git, "write-tree"], check=True, capture_output=True, text=True).stdout.strip()
            with merge_core.extracted(git, [(".", tree), (".side-src", tree)], root, "t-") as folder:
                self.assertEqual((folder / "a.txt").read_text(), "a\n")
                self.assertEqual((folder / ".side-src" / "a.txt").read_text(), "a\n")
            self.assertEqual(list(root.iterdir()), [])
            with self.assertRaises(subprocess.CalledProcessError), merge_core.extracted(git, [(".", "0" * 40)], root, "t-"):
                pass
            self.assertEqual(list(root.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
