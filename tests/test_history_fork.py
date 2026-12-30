"""Parse history in a child so waiting clients keep only the estimates."""
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


def rows(n=400):
    out = []
    for i in range(n):
        out.append({"ts": "2026-01-13T10:%02d:%02d+00:00" % (i // 60 % 60, i % 60), "job": "j%d" % i, "cmd": "npm test -- x",
                    "class": "compute", "kind": "test", "resource_kind": "test", "host": T("{mini1}"), "exit": 0, "duration_s": 30 + i % 7,
                    "repo": "r", "signature_family": "fam", "task": "t",
                    "resources": {"cpu_peak": 1.0 + i % 3, "memory_peak_gb": 2.0, "phys_footprint_peak_gb": 1.5}})
    return out


class HistoryFork(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.timing = os.path.join(self.tmp.name, "jobs-timing.log")
        with open(self.timing, "w") as stream:
            for row in rows():
                stream.write(json.dumps(row) + "\n")
        self.patches = [mock.patch.object(heavy, "TIMING_LOG", self.timing),
                        mock.patch.object(heavy, "LOG", os.path.join(self.tmp.name, "jobs.log"))]
        for p in self.patches:
            p.start()
        with open(os.path.join(ROOT, "config", "routing.json")) as stream:
            self.cfg = json.load(stream)
        self.args = ("test", "t", "npm test -- x", self.cfg, None, False, "compute", {}, False)

    def tearDown(self):
        for p in self.patches:
            p.stop()
        self.tmp.cleanup()

    def test_the_child_gives_the_same_numbers(self):
        inline = json.loads(json.dumps(heavy.history_plan_compute(*self.args)))
        forked = heavy.history_plan(*self.args)
        self.assertEqual(forked, inline)
        self.assertIn("mem_fp_by_host", forked)

    def test_switch_off_and_a_failing_child_compute_here(self):
        with mock.patch.dict(os.environ, {"HEAVY_HISTORY_FORK": "0"}):
            self.assertEqual(heavy.history_plan(*self.args)["cost_source"], heavy.history_plan_compute(*self.args)["cost_source"])
        with mock.patch.object(os, "fork", side_effect=OSError("no fork")):
            self.assertIn("cost", heavy.history_plan(*self.args))


if __name__ == "__main__":
    unittest.main()
