"""Require measured idle CPU for the peak reservation. Reuse family history for new projects."""
import json
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import peak_admission
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


def settings(**extra):
    return dict(peak_admission.SETTINGS, **extra)


def host(**extra):
    # The host has 1.2 idle cores, even though the load average is below the target.
    return dict({"name": T("{mini1}"), "cores": 10, "load1": 9.4, "load1_raw": 9.4, "idle_pct": 12, "pending": 0.0,
                 "target": 15, "browser_running": 0, "tiny_running": 0, "short_running": 0, "jobs": 6}, **extra)


def job(**extra):
    return dict({"cpus": 5.2, "class": "compute", "tiny": False, "strict_pin": False,
                 "short": False, "suite": True}, **extra)


class SuiteIdle(unittest.TestCase):
    def rows(self, repo, cls, family, peaks):
        return [{"ts": "2026-01-13T04:%02d:00+00:00" % i, "cmd": "python3 -m unittest", "host": T("{mini3}"), "class": cls,
                 "repo": repo, "signature_family": family, "resources": {"cpu_peak": p}} for i, p in enumerate(peaks)]

    def test_a_command_new_to_a_repo_is_charged_by_its_runs_elsewhere(self):
        family = 'v2:["python", "module:unittest"]'
        rows = self.rows("example__stage-score", "compute", family, [0.7, 0.8, 0.9, 0.75, 0.85, 0.8])
        history = peak_admission.PeakHistory(rows, peak_admission.SETTINGS)
        sig = {"repo": "compute-router-repo__src", "class": "generic", "family": family, "task_shape": None}
        s = peak_admission.SETTINGS
        cpus, source, n = peak_admission.reserve(history, sig, "test", "python3 -m unittest", s)
        self.assertEqual(source, "family")
        self.assertEqual(n, 6)
        self.assertLess(cpus, 1.2)                        # was the class default 3.5
        # a browser job keeps its own buckets and the class default
        cpus, source, _ = peak_admission.reserve(history, dict(sig, **{"class": "browser"}), "browser", "x", s)
        self.assertEqual(source, "class-default")




if __name__ == "__main__":
    unittest.main()
