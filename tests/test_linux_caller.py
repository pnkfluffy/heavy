"""heavy on a Linux caller host. The caller lane is off whatever the config says,
and no macOS-only local call (sysctl, vm_stat, iostat, mach CPU ticks, APFS cp -c) is made. Import, `heavy where`
and admission work with a faked sys.platform.

This file is in tests/ and not in router/: deploy.py refuses a new file in a managed section after enrollment.
"""
import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy  # noqa: E402
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

REPO_CONFIG = os.path.join(ROOT, "config", "routing.json")
HEAVY = os.path.join(ROOT, "router", "heavy.py")


def no_subprocess(*args, **kw):
    raise AssertionError("a macOS command was run on Linux: %r" % (args[0] if args else kw.get("args"),))


class LinuxGuards(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        for p in (mock.patch.object(heavy.sys, "platform", "linux"), mock.patch.dict(os.environ, {}, clear=False),
                  mock.patch.object(heavy, "CACHE", self.tmp.name)):
            p.start()
            self.addCleanup(p.stop)
        os.environ.pop("COMPUTE_CALLER", None)


    def test_config_on_macos_is_unchanged(self):
        with mock.patch.object(heavy.sys, "platform", "darwin"):
            os.environ["COMPUTE_CALLER"] = T("{laptop}")
            with mock.patch.object(heavy, "CONFIG", REPO_CONFIG), mock.patch.object(heavy, "INSTALLED_CONFIG", REPO_CONFIG):
                cfg = heavy.load_cfg()
        with open(REPO_CONFIG) as f:
            self.assertEqual(cfg["local_lane"]["enabled"], json.load(f)["local_lane"]["enabled"])

    def test_local_probes_make_no_macos_call(self):
        with mock.patch.object(heavy.subprocess, "run", side_effect=no_subprocess), \
                mock.patch.object(heavy.subprocess, "Popen", side_effect=no_subprocess):
            self.assertIsNone(heavy._iostat_cpu())
            self.assertIsNone(heavy._pro_pressure_level())
            self.assertIsNone(heavy._host_cpu_ticks())
            self.assertIsNone(heavy._vm_swaps())
            self.assertEqual(heavy.pro_mem_avail_gb(), (None, None))
            cfg = {"busy": {"cache_s": 0}}
            busy = heavy.pro_busy(cfg)[0]                    # load1 / cores only
            self.assertIsInstance(busy, (int, float))
            self.assertIsNone(heavy.measured_pro(cfg))

    def test_pro_admit_and_warm_refuse(self):
        cfg = heavy.apply_platform({"local_lane": {"enabled": True, "copies": {"enabled": True}}, "local_fallback": True})
        self.assertEqual(cfg["local_lane"], {"enabled": False, "copies": {"enabled": False}})
        self.assertIs(cfg["local_fallback"], False)
        with mock.patch.object(heavy.subprocess, "run", side_effect=no_subprocess), \
                mock.patch.object(heavy.subprocess, "Popen", side_effect=no_subprocess), \
                mock.patch.object(heavy, "pro_gc_if_low", lambda cfg: None):
            ok, why = heavy.pro_admit("quick", cfg)
            self.assertFalse(ok)
            self.assertNotIn("warming", str(heavy.kick_pro_warm(self.tmp.name, ".", ["."], cfg)))




if __name__ == "__main__":
    unittest.main()
