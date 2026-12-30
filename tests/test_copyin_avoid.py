"""a copy-in that gave up on a host keeps the job off that host for a while, so the
re-pick takes the next host. Before: the host was skipped for one pass only (never for a seedable job)."""
import os
import sys
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy
import system_config
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


class CopyInAvoid(unittest.TestCase):
    def test_a_failed_host_is_avoided_for_the_window(self):
        with mock.patch.dict(heavy._GATE_JOB, {"job": "j"}, clear=True):
            self.assertIsNone(heavy.copyin_avoided(T("{mini3}")))
            heavy.copyin_avoid_host(T("{mini3}"), {"sync": {}}, RuntimeError(T("rsync to {mini3} failed (30): timeout")))
            now = heavy.time.time()
            why = heavy.copyin_avoided(T("{mini3}"), now + 10)
            self.assertIn("copy-in gave up here", why)
            self.assertIsNone(heavy.copyin_avoided(T("{mini2}"), now + 10))
            self.assertIsNone(heavy.copyin_avoided(T("{mini3}"), now + 601))
            heavy.copyin_avoid_host(T("{mini1}"), {"sync": {"copyin_avoid_s": 0}}, "x")      # 0 = off
            self.assertIsNone(heavy.copyin_avoided(T("{mini1}")))

    def test_pick_measured_and_the_failure_path_use_it(self):
        text = open(os.path.join(ROOT, "router", "heavy.py")).read()
        self.assertIn("avoided = None if hard_pin else copyin_avoided(name)", text)
        self.assertIn("copyin_avoid_host(host, cfg, e)", text)
        # the check comes before the seedable condition (a seedable job skipped `avoid` before)
        self.assertLess(text.index("avoided = None if hard_pin else copyin_avoided(name)"),
                        text.index('if reserve is not None and not hard_pin and name != LOCAL_HOST and not _GATE_JOB.seedable:'))



if __name__ == "__main__":
    unittest.main()
