"""Agent's workers run on linux1 now (caller linux1): callers.hosts.linux1.self_host_ok lets that caller use linux1 as a job
host (user ci over ssh), and machines.laptop makes the laptop a job host for it.

This file is in tests/ and not in router/: deploy.py refuses a new file in a managed section after enrollment.
"""
import io
import json
import os
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "router", "remote"))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "router"))
import heavy
import system_config
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO_CONFIG = os.path.join(ROOT, "config", "routing.json")


class RealConfig(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        p = mock.patch.dict(os.environ, {}, clear=False)
        p.start()
        self.addCleanup(p.stop)

    def load(self, caller):
        os.environ["COMPUTE_CALLER"] = caller
        with mock.patch.object(heavy, "CONFIG", REPO_CONFIG), mock.patch.object(heavy, "INSTALLED_CONFIG", REPO_CONFIG):
            return heavy.load_cfg()

    def test_real_classes_narrow_for_a_strict_host_and_ignore_notes(self):
        classes = system_config.read_routing(REPO_CONFIG)['classes']
        self.assertTrue(classes)
        self.assertTrue(all(isinstance(value, dict) for value in classes.values()))
        for name in classes:
            narrowed = heavy.narrow_classes({**classes, '_note': 'not a class'}, {T('{mini3}'): {}})
            self.assertNotIn('_note', narrowed)
            self.assertEqual(narrowed[name]['prefer'], [T('{mini3}')])




if __name__ == "__main__":
    unittest.main()


class Headroom(unittest.TestCase):
    """the laptop caller is full 5 points before a mini (machines.<x>.headroom_pct)."""

    def config(self, headroom=None):
        mac = {"cores": 14, "target_load1_factor": 1.5}
        if headroom is not None:
            mac["headroom_pct"] = headroom
        return {"machines": {T("{laptop}"): mac, T("{mini2}"): {"cores": 10, "target_load1_factor": 1.5}}}

    def test_the_memory_floors_are_5_points_higher(self):
        cfg = self.config(5)
        state = {"pressure_level": 1}
        ok, why = heavy.mini_memory_guard(T("{laptop}"), {"mem_free_pct": 12}, cfg, state=state)
        self.assertFalse(ok)                                     # mini floor 10 % + 5
        self.assertIn("15", why)
        reason = {}
        with mock.patch.dict(heavy._GATE_JOB, {}, clear=True):
            self.assertIsNone(heavy.measured_mini(T("{laptop}"), {"load": [1.0], "ncpu": 14, "cpu_busy": 1.0, "mem_free_pct": 13},
                                                  cfg, reason=reason))
        self.assertIn("below 15.0%", reason["reason"])

    def test_bad_values_mean_no_headroom(self):
        for value in ("x", None, float("nan"), -3):
            cfg = self.config()
            cfg["machines"][T("{laptop}")]["headroom_pct"] = value
            self.assertEqual(heavy.host_headroom(T("{laptop}"), cfg), 0.0)
        cfg["machines"][T("{laptop}")]["headroom_pct"] = 80
        self.assertEqual(heavy.host_headroom(T("{laptop}"), cfg), 50.0)

    def test_warm_compressor_does_not_block_the_laptop(self):
        cfg = system_config.read_routing(REPO_CONFIG)
        probe = {"mem_free_pct": 55, "mem_used_pct": 45, "cpu_busy": 3.3, "ncpu": 14,
                 "mem_parts": {"physical_free_pct": 0.3, "compressor_pct": 100 * 10 / 36}}
        self.assertIsNone(heavy.memory_used_block(T("{laptop}"), probe, cfg))
        self.assertIn("> 85%", heavy.memory_used_block(T("{laptop}"), dict(probe, mem_used_pct=86), cfg))



LAPTOP_VM_STAT = """Mach Virtual Memory Statistics: (page size of 16384 bytes)
Pages free:                                     8805.
Pages wired down:                             297023.
Pages purgeable:                               22762.
Anonymous pages:                             1096416.
Pages occupied by compressor:                 179415.
"""





class HostUniverse(unittest.TestCase):
    def test_every_enabled_host_is_in_the_class_lists(self):
        # machines.laptop was enabled but not in classes.<cls>.prefer, so pick_measured never probed it
        cfg = system_config.read_routing(REPO_CONFIG)
        for name, machine in cfg["machines"].items():
            if not isinstance(machine, dict) or machine.get("enabled") is False:
                continue
            for cls in ("compute", "generic", "browser"):
                if cls == "browser" and "browser" not in machine.get("roles", []):
                    continue
                self.assertIn(name, cfg["classes"][cls]["prefer"], (name, cls))


class ScriptClass(unittest.TestCase):
    def test_a_node_script_that_drives_a_browser_is_browser(self):
        with tempfile.TemporaryDirectory() as root:
            os.makedirs(os.path.join(root, "tests"))
            with open(os.path.join(root, "tests", "cohort.mjs"), "w") as f:
                f.write("import { chromium } from 'playwright';\\nconst b = await chromium.launch();\\n")
            with open(os.path.join(root, "tests", "plain.mjs"), "w") as f:
                f.write("import assert from 'node:assert';\\n")
            self.assertEqual(heavy.classify_by_script("node tests/cohort.mjs", root), "browser")
            self.assertIsNone(heavy.classify_by_script("node tests/plain.mjs", root))
            self.assertIsNone(heavy.classify_by_script("node ../outside.mjs", root))
            self.assertEqual(heavy.classify_by_script("sh -c 'node --test tests/cohort.mjs && echo ok'", root), "browser")


