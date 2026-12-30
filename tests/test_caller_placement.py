"""Product callers can describe requirements. The router controls placement."""
import dataclasses
from io import StringIO
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "router"))
import heavy
import system_config
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


class CallerPlacement(unittest.TestCase):
    def setUp(self):
        self.config = system_config.read_routing(str(ROOT / "config/routing.json"))



    def test_every_caller_uses_the_installed_config(self):
        with tempfile.TemporaryDirectory() as folder:
            live = Path(folder) / "live.json"
            private = Path(folder) / "private.json"
            live.write_text(json.dumps(self.config))
            private.write_text("{invalid private config")
            with patch.object(heavy, "CONFIG", str(private)), patch.object(heavy, "INSTALLED_CONFIG", str(live)), \
                    patch.object(heavy, "_ROUTING_ENV_WARNED", False), \
                    patch.object(heavy, "land_tool_lane", return_value=None), \
                    patch.object(heavy, "warn") as warn:
                self.assertEqual(heavy.site_routing_path(), str(live))
                self.assertEqual(heavy.load_cfg(), heavy.load_cfg())
            warn.assert_called_once()

    def test_linux_1_pins_of_an_agent_are_ignored(self):
        home_host = T("{linux1}")
        args = ["heavy", "--host", home_host, "--strict-host", "--grant", "g0000000000000000",
                "--proof", "--", "/bin/true"]
        with patch.dict(os.environ, {}, clear=True), patch.object(sys, "argv", args), \
                patch.object(heavy, "_INFRA_ATTEMPT", dataclasses.replace(heavy._INFRA_ATTEMPT, pin_notice_sent=False)), \
                patch.object(sys, "stderr", new_callable=StringIO) as stderr, \
                patch.object(heavy, "worker_identity", return_value="session:s1"), \
                patch.object(heavy, "load_cfg", return_value=self.config), \
                patch.object(heavy, "refresh_copy_hygiene"), patch.object(heavy, "land_tool_lane", return_value=None), \
                patch.object(heavy, "AGENT_HOME_HOST", home_host), \
                patch.object(heavy, "grant_redeem", return_value={"host": home_host}), \
                patch.object(heavy, "git_root", return_value=None), patch.object(heavy, "ref_job_begin", return_value=0) as begin:
            self.assertEqual(heavy._main(), 0)
            self.assertIs(begin.call_args.args[1]["forced_host"], False)
            self.assertFalse(begin.call_args.args[1]["strict_host"])
            notices = [line for line in stderr.getvalue().splitlines() if line.startswith("[heavy] host pin ignored:")]
            self.assertEqual(len(notices), 1, stderr.getvalue())
            self.assertIn("the router places agent and land-tool work", notices[0])

    def test_a_strict_linux_1_pin_of_an_unidentified_caller_is_refused(self):
        """linux1 takes no jobs and runs only agent work in place: a service's strict pin to it ends at once."""
        args = ["heavy", "--host", T("{linux1}"), "--strict-host", "--", "/bin/true"]
        with patch.object(sys, "argv", args), patch.object(heavy, "worker_identity", return_value=None), \
                patch.object(heavy, "load_cfg", return_value=self.config), \
                patch.object(heavy, "refresh_copy_hygiene"), patch.object(heavy, "land_tool_lane", return_value=None), \
                patch.object(heavy, "ref_job_begin") as begin:
            self.assertEqual(heavy._main(), heavy.PIN_RULE_EXIT)
        begin.assert_not_called()

    def test_logs_once_per_flag_and_records_darwin_as_kept(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(heavy, "DATA", folder):
            heavy.log_caller_placement("job", "agent", "check", T("{app}"),
                                       {"--host", "--strict-host", "--host"}, {"--os darwin"}, False)
            data = [json.loads(line) for line in (Path(folder) / "queue.log").read_text().splitlines()]
        self.assertEqual([(r["msg"], r["flag"]) for r in data],
                         [("caller placement ignored", "--host"), ("caller placement ignored", "--strict-host"),
                          ("caller placement kept", "--os darwin")])


    def test_live_code_watch_tracks_the_active_release(self):
        with tempfile.TemporaryDirectory() as folder:
            base = Path(folder)
            live = base / "live"
            live.mkdir()
            code = live / "heavy.py"
            old = base / "old.py"
            new = base / "new.py"
            old.write_text("old")
            new.write_text("new")
            code.symlink_to(old)
            watched = Path(heavy.router_code_dir(str(code), str(live))) / "heavy.py"
            code.unlink()
            code.symlink_to(new)
            self.assertEqual(watched.read_text(), "new")

    def test_capacity_shortage_waits_then_places_the_same_job(self):
        cfg = {"machines": {"mac": {"cores": 10}}, "classes": {"compute": {"prefer": ["mac"]}},
               "queue_poll_s": 0}
        probes = iter([{"ncpu": 10, "free_cpus": 1, "mem_free_pct": 50},
                       {"ncpu": 10, "free_cpus": 5, "mem_free_pct": 50}])
        samples, events = [], []

        def capacity(name, probe, cfg, **kwargs):
            samples.append(probe["free_cpus"])
            if probe["free_cpus"] >= 4:
                return probe["free_cpus"] / probe["ncpu"]
            kwargs["reason"]["reason"] = "1 core free; requires 4 cores"
            return None

        def reserve(name, cores):
            events.append(("reservation", name, cores))
            return True

        with patch.dict(heavy._GATE_JOB, {"job": "queued-job", "named_lane": "work"}, clear=True), \
                patch.multiple(heavy, reexec_if_code_changed=lambda: None, config_changed_since=lambda stamp: False,
                               copy_slots_in_use=lambda cfg: (0, 0, {}), copyin_avoided=lambda _name: None,
                               admission_probe=lambda *args: next(probes), mini_memory_guard=lambda *a, **k: (True, ""), host_preflight=lambda *args: (True, ""),
                               measured_mini=capacity, ciq_pass=lambda *args, **kwargs: None, mini_start_slot_block=lambda *a: None,
                               ciq_sleep=lambda _sec: events.append(("wait",)), ciq_note=lambda *args: None,
                               queue_note=lambda *args, **kwargs: None):
            host, _, cores = heavy.pick_measured("compute", cfg, None, [4], [], reserve, "medium", None)
        self.assertEqual((host, cores), ("mac", 4))
        self.assertEqual(samples, [1, 5])
        self.assertEqual(events, [("wait",), ("reservation", "mac", 4)])


    def test_impossible_platform_or_capability_is_explicit(self):
        cfg = {"machines": {"linux": {"platform": "linux", "roles": ["docker"]}}}
        check = heavy.configured_requirement_failure
        self.assertIn("darwin platform requirement", check(cfg, "darwin"))
        self.assertIn("browser capability requirement", check(cfg, "linux", "browser"))
        self.assertIsNone(check(dict(cfg, never_use_hosts=["linux"]), "linux", "docker"))



    def test_headed_session_request_cannot_use_linux_or_local_execution(self):
        for option, flags in (("--needs", ["--os", "linux"]), ("--requires", ["--local"])):
            args = ["heavy", "--lane", "work", option, "headed-session", *flags, "--", "/bin/true"]
            with patch.object(sys, "argv", args), patch.object(heavy, "load_cfg", return_value=self.config), \
                    patch.object(heavy, "refresh_copy_hygiene"), patch.object(heavy, "land_tool_lane", return_value=None):
                with self.assertRaisesRegex(SystemExit, "headed-session requires a managed Mac host"):
                    heavy._main()



    def test_cpu_uses_the_ten_second_counter_delta(self):
        previous = {"cpu_tick_history": [[10,[100,100,100,0]],[17,[160,105,105,0]]]}
        report = {"cpu_busy": 1, "ncpu": 10, "cpu_tick_sample": [20,[180,110,110,0]]}
        heavy.busy_over_recent_ticks(report, previous)
        self.assertAlmostEqual(report["cpu_busy"], 9)

    def test_fast_probes_keep_enough_history_for_a_ten_second_sample(self):
        previous = {}
        for index in range(201):
            report = {"cpu_busy": 10, "ncpu": 10,
                      "cpu_tick_sample": [index / 10.0, [6 * index, 0, 4 * index, 0]]}
            heavy.busy_over_recent_ticks(report, previous)
            previous = report
        self.assertEqual(report["cpu_tick_interval_s"], 10.0)
        self.assertAlmostEqual(report["cpu_busy"], 6.0)

    def test_shareable_cpu_uses_free_cores_and_job_count_not_peak_or_tiers(self):
        cfg = {"machines": {T("{mini2}"): {}, T("{mini3}"): {}, T("{mini1}"): {}},
               "classes": {"compute": {"prefer": [T("{mini2}"), T("{mini3}"), T("{mini1}")]}},
               "providers": {}}
        # mini3 and mini1 have equal free CPU. Mini1 has fewer running jobs.
        probes = {T("{mini2}"): {"ncpu": 10, "cpu_busy": 6, "mem_free_pct": 50},
                  T("{mini3}"): {"ncpu": 10, "cpu_busy": 3, "mem_free_pct": 50},
                  T("{mini1}"): {"ncpu": 14, "cpu_busy": 7, "mem_free_pct": 50}}
        with patch.dict(heavy._GATE_JOB, {"job": "cpu-batch", "named_lane": "batch"}, clear=True), \
                patch.multiple(heavy, admission_probe=lambda name, _cfg: probes[name], mini_memory_guard=lambda *a, **k: (True, ""),
                               measured_mini=lambda name, probe, _cfg, **kwargs: (probe["ncpu"] - probe["cpu_busy"]) / probe["ncpu"],
                               admission_jobs=lambda name, probe: [0, 1] if name == T("{mini3}") else [0],
                               ciq_pass=lambda *args, **kwargs: None, queue_note=lambda *args, **kwargs: None):
            host, reason, _ = heavy.pick_measured("compute", cfg, None, [9.5], [], None, "medium", None)
        self.assertEqual(host, T("{mini1}"))
        self.assertIn("measured idle 7.00 cores", reason)


    def test_builder_cannot_inherit_gate_priority(self):
        gate = heavy.agent_gate_is_work
        self.assertTrue(gate("worker:w1", "gate", "test", "review-fixes", None, False, False))
        self.assertTrue(gate("worker:w1", "", "test", "review-fixes", None, False, False))
        self.assertFalse(gate("worker:1", "gate", "gate", "checks", None, False, False))
        self.assertFalse(gate("worker:1", "gate", "test", "checks", ("gate", "/land.py"), False, False))
        self.assertFalse(gate("worker:1", "gate", "test", T("{web}-thin-main"), None, False, False))

    def test_explicit_gate_lane_is_kept_for_worker_tests(self):
        self.assertFalse(heavy.agent_gate_is_work("worker:1", "gate", "test", "checks", None, False, False,
                                                 lane_from_cli=True))
