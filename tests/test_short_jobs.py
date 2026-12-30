"""the short lane. A job whose own history runs under one minute may start on a
mini that the idle test or the load target refuses, while fewer than short.slots short jobs run there."""
import itertools
import json
import os
import sys
import tempfile
import unittest
from unittest.mock import patch

# This file is in tests/ and not in router/test/: deploy.py refuses a new file in a managed section after enrollment.
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "router"))
import heavy
import peak_admission
import placement
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

ON = {"max_run_s": 60, "max_cpus": 3.5, "min_samples": 5}


def settings(**short):
    return dict(peak_admission.SETTINGS, short=dict(peak_admission.SETTINGS["short"], **dict(ON, **short)))


def host(**extra):
    return dict({"name": T("{mini1}"), "cores": 10, "load1": 9.0, "load1_raw": 9.0, "idle_pct": 0, "pending": 0, "target": 12,
                 "browser_running": 0, "tiny_running": 0, "short_running": 0, "jobs": 6}, **extra)


def job(**extra):
    return dict({"cpus": 2.5, "class": "compute", "tiny": False, "strict_pin": False,
                 "short": True}, **extra)


def runs(seconds, task="t", cmd="npm test -- a.test.ts", exit_code=0):
    return [{"ts": "2026-01-11T00:00:%02d+00:00" % i, "job": "r%d" % i, "task": task, "cmd": cmd, "exit": exit_code,
             "duration_s": value} for i, value in enumerate(seconds)]


class Rule(unittest.TestCase):
    def info(self, rows, cpus=2.5, task="t", cmd="npm test -- a.test.ts", **peak):
        history = placement.History(rows)
        return peak_admission.short_info(history, task, cmd, dict({"cpus": cpus, "tiny": False}, **peak),
                                         settings())

    def unknown(self, rows, unknown_ok=True, on=True, cpus=2.5, **peak):
        history = placement.History(rows)
        return peak_admission.short_info(history, "t", "npm test -- a.test.ts",
                                         dict({"cpus": cpus, "tiny": False}, **peak),
                                         settings(unknown=on), unknown_ok=unknown_ok)

    def test_a_job_with_too_little_history_is_short_only_with_short_unknown(self):
        self.assertEqual(self.unknown([]), (True, None, 0))                       # no history at all
        self.assertEqual(self.unknown(runs([10, 20, 30])), (True, None, 3))       # 3 runs, none over 60 s
        self.assertEqual(self.unknown([], on=False), (False, None, 0))            # the setting is off (the default)
        self.assertEqual(self.info([]), (False, None, 0))
        self.assertEqual(self.unknown([], unknown_ok=False), (False, None, 0))    # a suite or a browser job
        self.assertFalse(self.unknown(runs([10, 300]))[0])                        # one run over the limit
        self.assertFalse(self.unknown([], cpus=4.0)[0])                           # asks over max_cpus
        self.assertFalse(self.unknown([], tiny=True)[0])
        self.assertFalse(self.unknown(runs([100, 120, 130, 140, 150, 160]))[0])   # a long history is not unknown
        self.assertEqual(self.unknown(runs([10, 12, 15, 20, 30, 40])), (True, 40, 6))   # a short history stays "history"
        for bad in ("yes", 1, None):                                              # only the value true turns it on
            self.assertFalse(peak_admission.short_info(placement.History([]), "t", "x", {"cpus": 2.5},
                                                       settings(unknown=bad), unknown_ok=True)[0])

    def test_a_job_with_its_own_short_history_is_short(self):
        short, p90, samples = self.info(runs([10, 12, 15, 20, 30, 40]))
        self.assertEqual((short, p90, samples), (True, 40, 6))

    def test_a_job_with_no_history_is_not_short(self):
        self.assertEqual(self.info([]), (False, None, 0))
        self.assertFalse(self.info(runs([10, 12, 15, 20]))[0])                  # 4 runs < min_samples 5
        self.assertFalse(self.info(runs([10] * 9, cmd="npm run build"))[0])      # another command shape

    def test_a_job_with_a_long_history_is_not_short(self):
        self.assertFalse(self.info(runs([10, 10, 10, 10, 10, 10, 10, 10, 61, 61]))[0])     # p90 = 61 s
        self.assertTrue(self.info(runs([10, 10, 10, 10, 10, 10, 10, 10, 10, 10, 200]))[0])  # p90 = 10 s

    def test_failed_runs_do_not_count(self):
        self.assertFalse(self.info(runs([10] * 9, exit_code=1))[0])

    def test_the_cpu_ask_and_the_other_lanes(self):
        rows = runs([10] * 6)
        self.assertTrue(self.info(rows, cpus=3.5)[0])
        self.assertFalse(self.info(rows, cpus=3.6)[0])
        self.assertFalse(self.info(rows, cpus=None)[0])
        self.assertFalse(self.info(rows, tiny=True)[0])

    def test_another_task_with_the_same_command_shape_counts(self):
        # History.estimate falls back from task + shape to shape; the short rule uses the same rows
        self.assertTrue(self.info(runs([10] * 6, task="other"), task="t")[0])

    def test_the_run_s_of_a_timing_record_counts(self):
        rows = [dict(row, run_s=row.pop("duration_s")) for row in runs([5] * 6)]
        self.assertTrue(self.info(rows)[0])


class Heavy(unittest.TestCase):
    def test_the_timing_record_has_the_short_field(self):
        with tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR")) as folder:
            log, timing = os.path.join(folder, "jobs.log"), os.path.join(folder, "jobs-timing.log")
            with patch.object(heavy, "DATA", folder), patch.object(heavy, "LOG", log), patch.object(heavy, "TIMING_LOG", timing):
                heavy.log_job({"ts": "x", "job": "a", "short": True})
                heavy.log_job({"ts": "x", "job": "b", "short": False})
            with open(timing) as stream:
                self.assertEqual([json.loads(line)["short"] for line in stream], [True, False])


if __name__ == "__main__":
    unittest.main()
