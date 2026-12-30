"""The memory line heavy measures on each host (heavy.MEMORY_GUARD)."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "router"))
import heavy
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: config/names.json)

CFG = {"machines": {T("{linux1}"): {"cores": 28, "platform": "linux"}, T("{mini1}"): {"cores": 10}}}
BURST = {"pressure_level": 1, "swapout_rate": 90000, "swap_rate": 95000, "swap_used_gb": 9.0, "swap_free_gb": 2.0}
QUIET = {"pressure_level": 1, "swapout_rate": 0, "swap_rate": 0, "swap_used_gb": 1.0, "swap_free_gb": 30.0}


def guard(state, free=45, used=50, name=T("{mini1}")):
    return heavy.mini_memory_guard(name, {"mem_free_pct": free, "mem_used_pct": used}, CFG, dict(state))


class MemoryGuard(unittest.TestCase):
    def test_a_swap_out_burst_closes_the_host(self):
        ok, why = guard(BURST)
        self.assertFalse(ok)
        self.assertIn("swap-outs 90000 pages/min > 3000", why)

    def test_swap_ins_without_swap_outs_do_not_close_the_host(self):
        self.assertEqual(guard(dict(QUIET, swap_rate=40000, swapout_rate=100)), (True, ""))

    def test_the_free_floor_the_used_line_and_critical_pressure_close_the_host(self):
        self.assertIn("mem free 9% < 10%", guard(QUIET, free=9)[1])
        self.assertIn("used 86.0% (app + wired + compressor) > 85%", guard(QUIET, used=86)[1])
        self.assertIn("pressure critical", guard(dict(QUIET, pressure_level=4))[1])

    def test_swap_nearly_full_closes_the_host_only_while_it_swaps_out(self):
        self.assertIn("swap nearly full", guard(dict(QUIET, swap_free_gb=0.2, swapout_rate=10))[1])
        self.assertEqual(guard(dict(QUIET, swap_free_gb=0.2)), (True, ""))

    def test_a_pressure_warning_closes_linux_and_a_mac_only_below_thirty_percent_free(self):
        self.assertIn("Linux memory pressure", guard(dict(QUIET, pressure_level=2), name=T("{linux1}"))[1])
        self.assertEqual(guard(dict(QUIET, pressure_level=2), free=45), (True, ""))
        self.assertIn("macOS memory pressure warning", guard(dict(QUIET, pressure_level=2), free=29)[1])


if __name__ == "__main__":
    unittest.main()
