"""the per-job memory asks take part in admission (trial host: machines.<x>.mem_ask_admission).

Before, only the 85 % line of measured use acted: several jobs placed in one minute each passed it and filled the
host together. Now: measured use + the asks of jobs still starting there + this job's ask must stay under the line."""
import os
import sys
import unittest
from unittest.mock import patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


def cfg(on=True):
    machine = {"mem_gb": 16, "max_used_pct": 85}
    if on:
        machine["mem_ask_admission"] = True
    return {"machines": {"testmini-fixture": machine}}


class MemoryAsks(unittest.TestCase):
    def setUp(self):
        self.saved = dict(heavy._GATE_JOB)
        heavy._GATE_JOB.clear()
        heavy._GATE_JOB.update(job="me-fixture", mem_gb=2.0)

    def tearDown(self):
        heavy._GATE_JOB.clear()
        heavy._GATE_JOB.update(self.saved)

    def probe(self, used, rows):
        return {"mem_used_pct": used, "running": rows}

    def test_report_defers_asks_and_keeps_the_final_memory_backstop(self):
        host = T("{laptop}")
        config = {"machines": {host: {"mem_gb": 36, "max_used_pct": 85, "mem_ask_admission": "shadow"}}}
        heavy._GATE_JOB.update(mem_gb=10, mem_fp_by_host={host: 5})
        rows = [{"job": "starting", "phase": "prepare", "mem_fp_gb": 8.01, "rss_measured_gb": 1, "mem_peak_s": 12}]
        sample = dict(self.probe(51.44, rows), ncpu=14, cpu_busy=4, mem_free_pct=50, memory_at=990)
        with patch.object(heavy, "mini_disk_state", return_value={}), \
                patch.object(heavy.headroom_runtime, "registrations", return_value=[]), \
                patch.object(heavy, "disk_gate", return_value=(True, "")):
            self.assertIsNotNone(heavy.measured_mini(host, sample, config))
            facts = heavy.ciq_host_probe(host, sample, config)["memory_asks"]
            self.assertTrue(facts["mode"])
            self.assertEqual((facts["ask_gb"], facts["reserved_gb"], facts["ram_gb"]), (5, 5, 36))
            self.assertEqual(facts["memory_at"], 990)
            self.assertEqual(facts["starts"], {"starting": {"ask_gb": 8.01, "run_at": None, "rss_gb": 1.0,
                                                            "peak_after_s": 12}})
            self.assertIsNone(heavy.mini_hard_block(host, sample, config))

    def test_only_on_a_trial_host(self):
        rows = [{"job": "a", "phase": "prepare", "mem_ask_gb": 8.0}]
        self.assertIsNone(heavy.memory_used_block("testmini-fixture", self.probe(60.0, rows), cfg(on=False)))

    def test_the_line_of_measured_use_still_comes_first(self):
        reason = heavy.memory_used_block("testmini-fixture", self.probe(90.0, []), cfg())
        self.assertTrue(reason.startswith("memory guard: used 90.0%"), reason)


class FewRunsCap(unittest.TestCase):
    def test_a_command_with_few_runs_asks_at_most_its_peak(self):
        rows = [{"ts": "2026-01-13T10:0%d:00+00:00" % i, "cmd": "node --test tests/x.mjs", "class": "browser", "host": T("{mini3}"),
                 "repo": "r", "signature_family": "fam", "resources": {"memory_peak_gb": p, "cpu_peak": 1.0}}
                for i, p in enumerate([0.4, 0.6])]
        sig = {"repo": "r", "class": "browser", "family": "fam", "task_shape": None}
        ask, source, n = heavy.memory_ask(rows, sig, "browser")
        self.assertEqual((ask, source, n), (0.85, "class-default+history-cap", 2))
        self.assertEqual(heavy.memory_ask([], sig, "browser")[1], "class-default")


class FootprintAsk(unittest.TestCase):
    """Base the memory request on the measured footprint per host."""

    def rows(self):
        out = []
        for i in range(10):
            for host, rss, fp in ((T("{mini2}"), 10.7, 6.0 if i else 6.4), (T("{laptop}"), 13.0, 7.5)):
                out.append({"ts": "2026-01-13T1%d:00:00+00:00" % (i % 10), "cmd": "npm test -- --shard=1/8", "class": "compute",
                            "host": host, "repo": T("example__{app}"), "signature_family": "inline:mkdir:2596d4b86a", "exit": 0,
                            "resources": {"memory_peak_gb": rss, "phys_footprint_peak_gb": fp, "cpu_peak": 2.0}})
        return out

    def test_the_asks_line_uses_the_footprint_by_host(self):
        sig = {"repo": T("example__{app}"), "class": "compute", "family": "inline:mkdir:2596d4b86a"}
        asks = heavy.memory_footprint_asks(self.rows(), sig)
        self.assertLessEqual(asks[T("{mini2}")], 6.4)
        self.assertEqual(asks[T("{laptop}")], 7.5)
        self.assertIn("*", asks)
        saved = dict(heavy._GATE_JOB)
        try:
            heavy._GATE_JOB.clear()
            heavy._GATE_JOB.update(job="me", mem_gb=10.9, mem_fp_by_host=asks)
            cfg = {"machines": {T("{mini2}"): {"mem_gb": 16, "mem_ask_admission": True}}}
            self.assertLessEqual(heavy.memory_ask_inputs(T("{mini2}"), {}, cfg, 52.7, 85.0)["ask_gb"], 6.4)
        finally:
            heavy._GATE_JOB.clear()
            heavy._GATE_JOB.update(saved)
        self.assertEqual(heavy.memory_footprint_asks([], sig), {})


class RecordField(unittest.TestCase):
    def test_runner_record_and_header_name_the_ask(self):
        with open(os.path.join(ROOT, "router", "remote", "cr_remote.py")) as stream:
            self.assertIn('"mem_ask_gb": header.get("mem_ask_gb")', stream.read())
        with open(os.path.join(ROOT, "router", "heavy.py")) as stream:
            text = stream.read()
        self.assertIn('header["mem_ask_gb"] = _GATE_JOB.get("mem_gb")', text)
        self.assertIn('mem_ask_gb=_GATE_JOB.get("mem_gb")', text)


if __name__ == "__main__":
    unittest.main()
