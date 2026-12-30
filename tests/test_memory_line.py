"""Identify the largest memory user and ignore old swap when deciding if a host has room."""
import json
import os
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
sys.path.insert(0, os.path.join(ROOT, "router", "remote"))
import heavy
import cr_remote
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

with open(os.path.join(ROOT, "config", "routing.json")) as _stream:
    LIVE = json.load(_stream)

GIB = 1073741824
PAGE = 16384


def vm_stat(anon_gb, wired_gb, comp_gb, swapouts):
    p = lambda gb: int(gb * GIB / PAGE)
    return ("Mach Virtual Memory Statistics: (page size of 16384 bytes)\n"
            "Pages free:                                   114154.\n"
            "Pages wired down:                             %d.\n"
            "Pages purgeable:                                 0.\n"
            "Anonymous pages:                              %d.\n"
            "Pages occupied by compressor:                 %d.\n"
            "Swapouts:                                   %d.\n" % (p(wired_gb), p(anon_gb), p(comp_gb), swapouts))


TOP = """Processes: 512 total
PID    COMMAND          MEM
COMMAND          MEM
com.apple.Virtua 9932M
node             1100M+
node             900M
chrome-headless- 800M-
chrome-headless- 700M
WindowServer     410M
"""


class Probe(unittest.TestCase):
    def test_parts_and_the_swap_out_rate_since_the_last_probe(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "swap.json")
            swap = "total = 8192.00M  used = 6656.00M  free = 1536.00M  (encrypted)"
            first = cr_remote.mem_parts(vm_stat(8.0, 2.0, 1.2, 1000), 16 * GIB, swap, now=1000.0, state_path=state)
            self.assertEqual(first["ram_pct"], 70.0)
            self.assertEqual(first["swap_gb"], 6.5)
            self.assertIsNone(first["swapout_rate"])
            self.assertAlmostEqual(first["physical_free_pct"], 10.8866, places=3)
            self.assertAlmostEqual(first["compressor_pct"], 7.5, places=3)
            quiet = cr_remote.mem_parts(vm_stat(8.0, 2.0, 1.2, 1000), 16 * GIB, swap, now=1060.0, state_path=state)
            self.assertEqual(quiet["swapout_rate"], 0)
            busy = cr_remote.mem_parts(vm_stat(8.0, 2.0, 1.2, 7000), 16 * GIB, swap, now=1120.0, state_path=state)
            self.assertEqual(busy["swapout_rate"], 6000)
            # a second caller a moment later keeps the rate
            self.assertEqual(cr_remote.mem_parts(vm_stat(8.0, 2.0, 1.2, 7001), 16 * GIB, swap, now=1121.0,
                                                 state_path=state)["swapout_rate"], 6000)

    def test_mac_ram_uses_occupied_compressor_pages_and_clamps_the_share(self):
        vm = vm_stat(8.0, 2.0, 1.2, 1000) + "Pages stored in compressor:               2621440.\n"
        self.assertEqual(cr_remote.mem_used_pct(vm, 16 * GIB), 70.0)
        self.assertEqual(cr_remote.mem_used_pct(vm_stat(14, 3, 2, 1000), 16 * GIB), 100.0)

    def test_holders_from_top_grouped_by_kind(self):
        top = cr_remote.mem_top(top_text=TOP)
        self.assertEqual(top[0], {"name": "Colima VM" if os.path.isdir(os.path.expanduser("~/.colima")) else "VM",
                                  "gb": 9.7, "n": 1})
        self.assertEqual(top[1], {"name": "node", "gb": 2.0, "n": 2})
        self.assertEqual(top[2], {"name": "Chrome", "gb": 1.5, "n": 2})


class Line(unittest.TestCase):
    TOP = [{"name": "Colima VM", "gb": 9.7, "n": 1}, {"name": "node", "gb": 2.0, "n": 2}]

    def probe(self, rate, used=112.0, ram=71.4, swap=6.5):
        return {"mem_used_pct": used, "mem_parts": {"ram_pct": ram, "swap_gb": swap, "swapout_rate": rate}, "mem_top": self.TOP}

    def test_old_swap_does_not_close_the_host(self):
        # Inactive swap raised total usage to 112 % while RAM usage stayed at 71 %.
        self.assertIsNone(heavy.memory_used_block(T("{mini1}"), self.probe(0), LIVE))

    def test_mini2_legacy_totals_use_ram_and_keep_swap_outs_as_a_separate_guard(self):
        for total in (123.4, 161.3):
            for rate in (None, 4000):
                probe = dict(self.probe(rate, used=total, ram=60.6, swap=1.2), mem_free_pct=39)
                self.assertIsNone(heavy.memory_used_block(T("{mini2}"), probe, LIVE))
        state = {"pressure_level": 1, "swapout_rate": 4000}
        ok, why = heavy.mini_memory_guard(T("{mini2}"), probe, LIVE, state=state)
        self.assertFalse(ok)
        self.assertIn("swap-outs 4000", why)

    def test_linux_demand_still_includes_swap_while_swapping(self):
        cfg = {"machines": {"linux": {"platform": "linux", "max_used_pct": 85}}}
        why = heavy.memory_used_block("linux", self.probe(4000), cfg)
        self.assertIn("used 112.0%", why)
        self.assertIn("swap 6.5 GB while swapping", why)

    def test_ram_alone_over_the_line_names_the_holder(self):
        why = heavy.memory_used_block(T("{mini2}"), self.probe(0, used=100.5, ram=100.5, swap=0.0), LIVE)
        self.assertEqual(why, "memory guard: used 100.0% (app + wired + compressor) > 85%; biggest: Colima VM 9.7 GB, node 2.0 GB (x2)")
        self.assertEqual(heavy.refused_line(T("{mini2}"), why).split()[2], "rule=memory")

    def test_legacy_probe_without_parts_clamps_the_old_total(self):
        why = heavy.memory_used_block(T("{mini1}"), {"mem_used_pct": 112.0}, LIVE)
        self.assertIn("used 100.0% (app + wired + compressor) > 85%", why)


if __name__ == "__main__":
    unittest.main()
