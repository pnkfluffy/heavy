"""Heavy accepts a CIQ turn after CIQ checks CPU and memory."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "router"))
import heavy
import peak_admission
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


class RecentCpu(unittest.TestCase):
    def setUp(self):
        self.cfg = json.loads((ROOT / "config/routing.json").read_text())
        history = tempfile.TemporaryDirectory()
        self.addCleanup(history.cleanup)
        for fixture in (patch.object(heavy, "TIMING_LOG", str(Path(history.name) / "jobs-timing.log")),
                        patch.object(heavy, "mini_disk_state", return_value={"ok": True, "home_free_gb": 99})):
            fixture.start()
            self.addCleanup(fixture.stop)

    def test_cpu_report_sends_measured_sample_without_per_job_estimates(self):
        probe = dict(ncpu=10, cpu_busy=6, cpu_at=980, _probe_t=982,
                     running=[dict(job="recent", start=900, cpu_family_p90=5, cpu_measured=2)])
        report = heavy.ciq_host_probe(T("{mini2}"), probe, self.cfg)
        self.assertEqual((report["cpu_busy"], report["cpu_at"]), (6, 980))
        self.assertNotIn("cpu_starts", report)

    def test_cpu_report_preserves_actual_load_for_queue_safety(self):
        host = T("{mini1}")
        settings = {"machines": {host: {"admit_on": "cpu"}}}
        probe = dict(ncpu=10, cpu_busy=9.26, cpu_at=980, load=[21.5, 17.0, 11.5])
        adjusted = heavy.admit_on_cpu(host, probe, settings)

        report = heavy.ciq_host_probe(host, adjusted, settings)
        self.assertEqual(report["load"], [21.5, 17.0, 11.5])
        self.assertEqual(report["cpu_busy"], 9.26)
        self.assertEqual(adjusted["load"][0], 9.26)
        self.assertEqual(heavy.ciq_host_probe(host, probe, settings)["load"], probe["load"])

    def test_work_startup_history_prefers_host_then_platform(self):
        signature = {"repo": T("{app}"), "class": "compute", "family": "lint-comments"}
        cfg = {"machines": {T("{linux1}"): {"platform": "linux"}, T("{mini1}"): {}, T("{mini2}"): {}, T("{laptop}"): {}, T("{mini3}"): {}}}
        counts = {T("{linux1}"): [1.71] * 30, T("{mini1}"): [0.98, 1.012, 1.35],
                  T("{mini2}"): [0.9, 1.062, 1.957], T("{laptop}"): [0]}

        def history(values):
            return [{"repo": T("{app}"), "class": "compute", "signature_family": "lint-comments",
                     "host": host, "resources": {"cpu_early_cores": cpu}}
                    for host, cores in values.items() for cpu in cores]

        pooled, by_host, memory = heavy.start_profiles(history(counts), signature, cfg)
        self.assertEqual(pooled, 1.71)
        self.assertEqual(by_host[T("{linux1}")], 1.71)
        self.assertEqual(by_host[T("{mini1}")], 1.012)
        self.assertEqual(by_host[T("{mini3}")], 1.012)
        self.assertEqual(memory, {})
        counts[T("{mini1}")].extend([0.75, 0.8, 0.85, 0.9, 0.95])
        _, by_host, _ = heavy.start_profiles(history(counts), signature, cfg)
        self.assertEqual(by_host[T("{mini1}")], 0.9)
        _, by_host, _ = heavy.start_profiles(history({T("{mini1}"): [1.355]}), signature, cfg)
        self.assertEqual(by_host, {})
        recent_linux = history({T("{mini1}"): [1.01] * 5, T("{linux1}"): [1.71] * 100})
        _, by_host, _ = heavy.start_profiles(recent_linux, signature, cfg)
        self.assertEqual(by_host, {T("{linux1}"): 1.71})

    def test_cpu_report_keeps_measured_usage_and_granted_cores_separate(self):
        probe = dict(ncpu=10, cpu_busy=9.2, cpu_at=980, running=[
            dict(job="shard", phase="run", start=970, started_at=920, cpu_measured=0.91, granted_cpus=4),
            dict(job="running-idle", phase="run", started_at=900, cpu_measured=0, peak_reservation_cpus=2.5, cpus=2),
            dict(job="preparing", phase="prepare", start=975, cpu_measured=0.2, cpus=1),
            dict(job="unmeasured", phase="run", start=970),
            dict(job="unknown-start", phase="run", cpus=8, cpu_measured=0.3),
        ])
        report = heavy.ciq_host_probe(T("{mini2}"), probe, self.cfg)
        self.assertEqual(report["cpu_jobs"], {"shard": 0.91, "running-idle": 0, "unknown-start": 0.3})
        self.assertEqual(report["cpu_grants"], {
            "shard": {"cpus": 4, "started": 970},
            "running-idle": {"cpus": 2.5, "started": 900},
            "preparing": {"cpus": 1, "started": 975},
        })
        self.assertEqual((report["cpu_busy"], report["cpu_at"]), (9.2, 980))

    def test_managed_mac_gate_cannot_bypass_ciq_placement(self):
        host = T("{mini2}")
        probe = dict(ncpu=10, cpu_busy=9.26, cpu_at=980)
        settings = self.cfg
        with patch.object(heavy, "_GATE_JOB", heavy.job_record.Job({"job": "gate", "named_lane": "gate"})), \
                patch.object(heavy, "ciq_required", return_value=False), \
                patch.object(heavy, "ciq_client") as client:
            for reply in (None, {"mode": "order", "turn": [host]}):
                with self.subTest(reply=reply):
                    client.report.return_value = reply
                    client.last_miss.return_value = {}
                    client.proto.return_value = 3          # a queue with CPU placement turns
                    candidates = [(0.074, host)]
                    heavy.ciq_pass("compute", None, False, True, 980, [4], candidates,
                                   {}, {}, [], {host: probe}, settings)
                    self.assertEqual(candidates, [])

    def test_ciq_turn_refuses_only_hard_facts_at_final_check(self):
        host = T("{mini3}")
        first_probe = {"ncpu": 10, "cpu_busy": 5.107, "mem_free_pct": 80, "mem_used_pct": 50, "cpu_at": 998}
        fresh_probe = dict(first_probe, cpu_busy=10, running=[
            {"job": "recent", "start": 999, "cpu_family_p90": 5.41, "cpu_measured": 0}])
        job = heavy.job_record.Job({"job": "granted", "named_lane": "work"})
        with tempfile.TemporaryDirectory() as folder, \
                patch.object(heavy, "LOCAL_RUN", folder), patch.object(heavy, "_GATE_JOB", job), \
                patch.object(heavy, "ciq_client") as client, \
                patch.object(heavy, "disk_gate", return_value=(True, "")), \
                patch.object(heavy, "mini_disk_state", return_value={}), \
                patch.object(heavy, "DATA", folder), \
                patch.object(heavy, "mini_start_slot_block", return_value=None), \
                patch.object(heavy, "host_excluded", return_value=False), \
                patch.object(heavy.time, "time", return_value=1000):
            client.take_turn.return_value = True
            client.report.return_value = {"mode": "order", "placement": True, "turn": [host], "memory_guard_checked": [host]}
            candidates = [(0.49, host)]
            heavy.ciq_pass("compute", None, False, True, 990, [1], candidates,
                           {}, {}, [], {host: first_probe}, self.cfg)
            self.assertEqual(len(candidates), 1)
            self.assertEqual(client.report.call_args.args[-1][host]["cpu_at"], 998)
            self.assertIn(["gt", 50, 85, "memory guard: used 50.0% (app + wired + compressor) > 85%"],
                          client.report.call_args.args[-1][host]["memory_guard"])
            registration = Path(folder) / "granted.json"
            for sample in (fresh_probe, dict(fresh_probe, cpu_busy=None, mem_used_pct=None)):
                self.assertTrue(heavy._try_reserve(host, self.cfg, str(registration), job, sample))
                self.assertEqual(json.loads(registration.read_text())["host"], host)
            self.assertTrue(heavy._try_reserve(host, self.cfg, str(registration), job,
                                               dict(fresh_probe, mem_used_pct=87.5)))
            slow_probe = dict(fresh_probe, disk_slow={"latency_ms": 30})
            self.assertFalse(heavy._try_reserve(host, self.cfg, str(registration), job, slow_probe))
            self.assertIn("disk", job["reservation_refusals"][host])
            job.pop("ciq_memory_turns")
            self.assertFalse(heavy._try_reserve(host, self.cfg, str(registration), job, dict(fresh_probe, mem_free_pct=0)))
            self.assertIn("memory", job["reservation_refusals"][host])

    def test_expired_managed_mac_turn_never_registers_the_start(self):
        host = T("{mini3}")
        probe = dict(ncpu=10, cpu_busy=2, mem_free_pct=75, mem_used_pct=61, _probe_t=999)
        job = heavy.job_record.Job({"job": "gate", "named_lane": "gate", "ciq_placement_turns": [host]})
        with tempfile.TemporaryDirectory() as folder, \
                patch.object(heavy, "LOCAL_RUN", folder), patch.object(heavy, "_GATE_JOB", job), \
                patch.object(heavy, "ciq_client") as client, \
                patch.object(heavy, "mini_hard_block", return_value=None), \
                patch.object(heavy, "mini_start_slot_block", return_value=None), \
                patch.object(heavy, "host_excluded", return_value=False):
            client.take_turn.return_value = False
            registration = Path(folder) / "gate.json"
            self.assertFalse(heavy._try_reserve(host, self.cfg, str(registration), job, probe))
            self.assertFalse(registration.exists())
            client.take_turn.assert_called_once_with(host)


    def test_vitest_projection_matches_effective_workers_and_declared_size(self):
        family = peak_admission.family_of("vitest run --project=workers")
        sig = {"repo": "project", "class": "compute", "family": family, "size": "declared-3"}
        job = dict(cmd="vitest run --project=workers", host=T("{mini2}"), repo="project", signature_family=family,
                   signature_size="declared-3", **{"class": "compute"})
        rows = [dict(job, runner_caps=["VITEST_MAX_WORKERS=1"], resources={"cpu_peak": 1.3}) for _ in range(10)]
        rows += [dict(job, vitest_workers=3, resources={"cpu_peak": 3.0}) for _ in range(10)]
        rows += [dict(job, vitest_workers=1, signature_size="declared-9", resources={"cpu_peak": 8.0}) for _ in range(10)]
        rows += [dict(job, vitest_workers=2, resources={"cpu_peak": 2.0}) for _ in range(9)]
        estimates = peak_admission.PeakHistory(rows).vitest_family_p90s(sig)
        self.assertEqual(estimates, {"1": 1.3, "3": 3.0})
        peak_info = {"signature": sig, "family_p90": 2.9, "vitest_family_p90s": estimates}
        with patch.object(heavy, "history_plan_compute", return_value={"peak_info": peak_info}):
            forecast = heavy.history_plan()["peak_info"]
        header, rec = {"cpu_family_p90": 2.9}, {}
        heavy.apply_vitest_cpu_peak(forecast, {"VITEST_MAX_WORKERS": "1"}, header, rec)
        self.assertEqual(header["cpu_family_p90"], 1.3)
        self.assertEqual(rec, {"vitest_workers": 1, "cpu_family_p90": 1.3, "cpu_family_p90_pooled": 2.9})
        rec.clear()
        heavy.apply_vitest_cpu_peak(forecast, {"VITEST_MAX_WORKERS": "2"}, header, rec)
        self.assertEqual(rec, {"vitest_workers": 2})
        self.assertEqual(peak_admission.PeakHistory(rows[:9]).vitest_family_p90s(sig), {})

    def test_p90_uses_measured_peaks_from_the_same_family(self):
        rows = [
            dict(cmd="some test", host=T("{mini2}"), repo="project", signature_family=family,
                 signature_task_shape="part", resources={"cpu_peak": peak}, **{"class": "compute"})
            for family, peaks in [("target", [1, 1, 2, 2, 4]), ("other", [9] * 10)]
            for peak in peaks
        ]
        history = peak_admission.PeakHistory(rows)
        signature = {"repo": "project", "class": "compute", "family": "target", "task_shape": "part"}
        self.assertEqual(history.family_p90(signature), 4)
        self.assertIsNone(history.family_p90(dict(signature, family="unknown")))
