"""The memory ask is the p75 of the job family's measured memory peaks (at least 5 runs), else the
class default of the queue design 3.1; heavy writes it to _GATE_JOB["mem_gb"] and to the timing record."""
import json
import os
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "router"))
import heavy
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

SIG = {"repo": "r", "class": "compute", "family": "npm test", "task_shape": "task-*"}


def row(gb, family="npm test", host=T("{mini2}"), cpu=2.0, repo="r", cls="compute", ts="2026-01-11T01:00:00"):
    return {"ts": ts, "cmd": "npm test", "host": host, "class": cls, "repo": repo, "signature_family": family,
            "signature_task_shape": "task-*", "resources": {"cpu_peak": cpu, "memory_peak_gb": gb}}


class MemoryAsk(unittest.TestCase):
    def test_p75_of_five_runs_of_the_family(self):
        rows = [row(gb, ts="2026-01-11T01:0%d:00" % n) for n, gb in enumerate((1.0, 2.0, 3.0, 4.0, 5.0))]
        gb, source, samples = heavy.memory_ask(rows, SIG, "compute")
        self.assertAlmostEqual(gb, 4.0, places=3)          # nearest-rank p75 of 1..5 GB
        self.assertEqual((source, samples), ("fine", 5))

    def test_fewer_than_five_runs_give_the_class_default(self):
        rows = [row(8.0) for _ in range(4)]
        self.assertEqual(heavy.memory_ask(rows, SIG, "compute")[:2], (1.0, "class-default"))
        self.assertEqual(heavy.memory_ask(rows, dict(SIG, **{"class": "browser"}), "browser")[:2], (2.5, "class-default"))
        self.assertEqual(heavy.memory_ask([], None, "whole-host")[:2], (1.0, "class-default"))

    def test_only_the_rows_of_the_cpu_ask_count(self):
        heavy.peak_admission.LEASE_HOSTS.add("fake")       # an outside runner's rows are no host's history
        self.addCleanup(heavy.peak_admission.LEASE_HOSTS.discard, "fake")
        rows = [row(9.0, host="fake"), row(9.0, host=heavy.LOCAL_HOST), row(9.0, cpu=None), row(None), row(0.0)] * 3
        rows += [row(2.0) for _ in range(5)]
        rows.append(row(2.0, cpu=0.0))
        self.assertEqual(heavy.memory_ask(rows, SIG, "compute"), (2.0, "fine", 6))

    def test_another_family_does_not_count(self):
        rows = [dict(row(6.0, family="vitest"), signature_task_shape="other-*") for _ in range(6)]
        self.assertEqual(heavy.memory_ask(rows, SIG, "compute")[1], "class-default")
        rows = [row(6.0, family="vitest") for _ in range(6)]      # the same task shape: its bucket counts
        self.assertEqual(heavy.memory_ask(rows, SIG, "compute")[:2], (6.0, "task-shape"))

    def test_a_bad_row_never_raises(self):
        rows = [{"resources": {"memory_peak_gb": "x", "cpu_peak": 1}, "cmd": "npm test", "host": T("{mini3}")}]
        self.assertEqual(heavy.memory_ask(rows, SIG, "compute")[1], "class-default")
        self.assertEqual(heavy.memory_ask([None], SIG, "browser")[:2], (2.5, "class-default"))

    def test_the_timing_record_keeps_the_ask(self):
        with tempfile.TemporaryDirectory(prefix="memory-ask-") as folder:
            timing, log = os.path.join(folder, "timing.log"), os.path.join(folder, "jobs.log")
            rec = {"ts": "2026-01-11T07:00:00", "job": "j", "host": T("{mini3}"), "exit": 0, "mem_ask_gb": 2.25,
                   "mem_ask_source": "fine", "mem_ask_samples": 12}
            with patch.object(heavy, "TIMING_LOG", timing), patch.object(heavy, "LOG", log), patch.object(heavy, "DATA", folder):
                heavy.log_job(rec)
            with open(timing) as stream:
                line = json.loads(stream.read().splitlines()[-1])
        self.assertEqual((line["mem_ask_gb"], line["mem_ask_source"], line["mem_ask_samples"]), (2.25, "fine", 12))

    def test_main_writes_the_ask_next_to_the_peak(self):
        with open(heavy.__file__) as stream:
            text = stream.read()
        self.assertRegex(text, r'_GATE_JOB\.update\(peak=[^\n]+\n +mem_gb=mem_ask_gb,')


if __name__ == "__main__":
    unittest.main()
