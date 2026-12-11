"""Placement prefers the host where the job finishes sooner: a 2017 Intel host with 14 idle cores took every PR check
from a laptop that runs the same check three to five times faster with 13 idle cores, because hosts were ranked by
idle cores alone. A host's speed is learned from the passing runs of the same task on both hosts."""
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "router"))
import placement
from remote import gate_admission as gate

LINT = "make lint"
BUILD = "make build"


def run(index, task, host, seconds, command=LINT, repo="me__app", code=0):
    return {"job": "job-%d" % index, "ts": "2026-12-11T00:%02d:%02d+02:00" % (index // 60, index % 60), "cmd": command,
            "task": task, "exit": code, "host": host, "repo": repo, "duration_s": seconds}


def history(rows):
    return placement.History([placement._placement_row(row) for row in rows])


class HostSpeeds(unittest.TestCase):
    def test_the_faster_host_of_a_task_is_one_and_the_slower_its_share(self):
        rows = [run(i, "gate-lint", "mini", 28.0) for i in range(5)] + [run(10 + i, "gate-lint", "local", 7.0) for i in range(3)]
        self.assertEqual(history(rows).host_speeds("gate-lint", LINT, "me__app"), {"mini": 0.25, "local": 1.0})

    def test_a_host_with_too_few_runs_has_no_speed_yet(self):
        rows = [run(i, "gate-lint", "mini", 28.0) for i in range(5)] + [run(10 + i, "gate-lint", "local", 7.0) for i in range(2)]
        self.assertEqual(history(rows).host_speeds("gate-lint", LINT, "me__app"), {})

    def test_one_host_alone_has_nothing_to_be_compared_with(self):
        rows = [run(i, "gate-e2e", "browser-host", 26.0) for i in range(9)]
        self.assertEqual(history(rows).host_speeds("gate-e2e", LINT, "me__app"), {})

    def test_failed_runs_do_not_count(self):
        rows = [run(i, "gate-lint", "mini", 28.0) for i in range(5)] + [run(10 + i, "gate-lint", "local", 7.0) for i in range(3)]
        rows += [run(20 + i, "gate-lint", "mini", 1.0, code=1) for i in range(9)]
        self.assertEqual(history(rows).host_speeds("gate-lint", LINT, "me__app")["mini"], 0.25)

    def test_a_task_new_to_a_host_takes_the_mean_over_the_other_tasks(self):
        rows = [run(i, "gate-lint", "mini", 40.0) for i in range(3)] + [run(10 + i, "gate-lint", "local", 10.0) for i in range(3)]
        rows += [run(20 + i, "gate-build", "mini", 90.0, BUILD) for i in range(3)]
        rows += [run(30 + i, "gate-build", "local", 90.0, BUILD) for i in range(3)]
        # lint: mini a quarter of local; build: the same. The geometric mean of 0.25 and 1 is 0.5.
        self.assertEqual(history(rows).host_speeds("gate-test", "make test", "me__app"), {"mini": 0.5, "local": 1.0})

    def test_the_jobs_own_task_counts_over_the_mean(self):
        rows = [run(i, "gate-lint", "mini", 40.0) for i in range(3)] + [run(10 + i, "gate-lint", "local", 10.0) for i in range(3)]
        rows += [run(20 + i, "gate-build", "mini", 90.0, BUILD) for i in range(3)]
        rows += [run(30 + i, "gate-build", "local", 90.0, BUILD) for i in range(3)]
        self.assertEqual(history(rows).host_speeds("gate-build", BUILD, "me__app"), {"mini": 1.0, "local": 1.0})

    def test_another_repository_with_the_same_task_and_command_is_another_job(self):
        rows = [run(i, "gate-lint", "mini", 10.0, repo="me__small") for i in range(3)]
        rows += [run(10 + i, "gate-lint", "local", 100.0, repo="me__big") for i in range(3)]
        self.assertEqual(history(rows).host_speeds("gate-lint", LINT, "me__small"), {})

    def test_only_the_newest_runs_count_so_an_upgraded_host_is_fast_again(self):
        rows = [run(i, "gate-lint", "mini", 80.0) for i in range(40)] + [run(100 + i, "gate-lint", "mini", 10.0) for i in range(30)]
        rows += [run(200 + i, "gate-lint", "local", 10.0) for i in range(3)]
        self.assertEqual(history(rows).host_speeds("gate-lint", LINT, "me__app"), {"mini": 1.0, "local": 1.0})


def order(idle, jobs=None):
    """idle_order with its probes bound, for hosts with these idle cores."""
    return lambda item: (-idle[item[1]], (jobs or {}).get(item[1], 0), item[1])


def ranked(idle, speeds, cores, jobs=None):
    key = lambda item: gate.speed_order(order(idle, jobs), speeds, cores, item)
    return [name for _, name in sorted(((None, name) for name in idle), key=key)]


class SpeedOrder(unittest.TestCase):
    def test_without_speeds_the_order_is_the_idle_order(self):
        self.assertEqual(ranked({"mini": 14.08, "local": 12.96}, {}, 7.5), ["mini", "local"])
        self.assertEqual(ranked({"mini": 3.0, "local": 5.0}, {}, 7.5), ["local", "mini"])
        self.assertEqual(ranked({"b": 9.0, "a": 9.0}, {}, 2.0, {"a": 2, "b": 1}), ["b", "a"])

    def test_the_faster_host_takes_the_job_though_the_slower_has_more_idle_cores(self):
        self.assertEqual(ranked({"mini": 14.08, "local": 12.96}, {"mini": 0.3, "local": 1.0}, 7.5), ["local", "mini"])

    def test_a_busy_fast_host_gives_way_once_it_leaves_the_job_less_than_the_slow_one(self):
        speeds = {"mini": 0.3, "local": 1.0}
        self.assertEqual(ranked({"mini": 14.0, "local": 3.0}, speeds, 7.5), ["local", "mini"])    # 3.0 > 7.5 x 0.3
        self.assertEqual(ranked({"mini": 14.0, "local": 2.0}, speeds, 7.5), ["mini", "local"])    # 2.0 < 2.25

    def test_idle_cores_past_what_the_job_uses_do_not_count(self):
        self.assertEqual(ranked({"big": 60.0, "fast": 8.0}, {"big": 0.8, "fast": 1.0}, 4.0), ["fast", "big"])

    def test_a_host_with_no_history_ranks_as_the_fastest_so_it_is_measured(self):
        self.assertEqual(ranked({"mini": 14.0, "local": 12.0, "new": 12.5}, {"mini": 0.3, "local": 1.0}, 7.5),
                         ["new", "local", "mini"])

    def test_job_cores_reads_the_peak_then_the_mean_then_the_ask(self):
        self.assertEqual(gate.job_cores({"peak": {"cpus": 7.3}, "cpu_mean": 2.1}, 2), 7.3)
        self.assertEqual(gate.job_cores({"peak": None, "cpu_mean": 2.1}, 2), 2.1)
        self.assertEqual(gate.job_cores({"peak": {"cpus": None}}, 2), 2.0)
        self.assertEqual(gate.job_cores({}, 0), 1.0)
        self.assertEqual(gate.job_cores({"cpu_mean": float("nan")}, True), 1.0)

    def test_the_placement_line_names_the_speed_only_when_hosts_differ(self):
        self.assertEqual(gate.speed_note("local", {}), "")
        self.assertEqual(gate.speed_note("local", {"local": 1.0}), "")
        self.assertEqual(gate.speed_note("local", {"mini": 0.98, "local": 1.0}), "")
        self.assertEqual(gate.speed_note("local", {"mini": 0.25, "local": 1.0}), ", 4.0x as fast as mini on this job")
        self.assertEqual(gate.speed_note("mini", {"mini": 0.25, "local": 1.0}), ", 4.0x slower than local on this job")
        self.assertEqual(gate.speed_note("new", {"mini": 0.25, "local": 1.0}), ", 4.0x as fast as mini on this job")
        # Only the hosts the job could go to are compared: a browser job has one, and says nothing.
        self.assertEqual(gate.speed_note("browser-host", {"mini": 0.25, "local": 1.0}, {"browser-host"}), "")
        self.assertEqual(gate.speed_note("local", {"mini": 0.25, "local": 1.0, "third": 0.5}, {"local", "mini"}),
                         ", 4.0x as fast as mini on this job")


if __name__ == "__main__":
    unittest.main()
