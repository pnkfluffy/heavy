"""Contract checks for the land wrapper's measured-host admission."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

ROUTER = Path(__file__).resolve().parents[1] / "router"
sys.path.insert(0, str(ROUTER))
from remote import gate_admission as gate


class GateOptions(unittest.TestCase):
    def test_kit_spellings_are_advertised(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = dict(os.environ, COMPUTE_ROUTING_CONFIG=str(ROUTER.parent / "config" / "routing.example.json"),
                       HEAVY_STATE_DIR=tmp)
            out = subprocess.check_output([sys.executable, "-B", str(ROUTER / "heavy.py"), "help", "all"],
                                          text=True, env=env)
        for flag in ("--single-attempt", "--healthy-host", "--gate-wait-seconds"):
            self.assertIn(flag, out)

    def test_single_attempt_alone_preserves_normal_placement(self):
        options = gate.GateOptions(100)
        self.assertTrue(options.parse("--single-attempt", []))
        options.validate(unmanaged=False)
        self.assertFalse(options.fleet_only)
        self.assertEqual(options.remote_header(),
                         {"single_attempt": True, "healthy_host": False, "report_gate_start": True})

    def test_wait_budget_uses_original_queue_time_on_placement_retry(self):
        options = gate.GateOptions(100)
        args = ["15", "--", "argv"]
        self.assertTrue(options.parse("--gate-wait-seconds", args))
        self.assertEqual(args, ["--", "argv"])
        with self.assertRaisesRegex(SystemExit, "requires --single-attempt"):
            options.validate(unmanaged=False)
        options.parse("--single-attempt", [])
        options.parse("--healthy-host", [])
        with patch.dict(os.environ, {"HEAVY_REEXEC_QUEUED_AT": "90"}):
            options.validate(unmanaged=False)
            self.assertEqual(options.wait_until, 105)
        with patch.object(gate.time, "time", return_value=103):
            header = options.remote_header()
            options.set_wait_remaining(header)
        self.assertEqual(header["gate_wait_seconds_left"], 2)

    def test_placement_refusal_requeues_only_before_execution(self):
        options = gate.GateOptions(100)
        options.parse("--healthy-host", [])
        options.validate(unmanaged=False)
        note = Mock()
        options.check_remote_result(True, "execution", 98, "host", note)
        options.check_remote_result(False, gate.GATE_WAIT_PHASE, 98, "host", note)
        note.assert_not_called()
        with patch.dict(os.environ, clear=True):
            with self.assertRaises(gate.HealthyPlacementChanged):
                options.check_remote_result(True, gate.GATE_WAIT_PHASE, 98, "host", note)
            self.assertEqual(os.environ["HEAVY_REEXEC_QUEUED_AT"], "100")


class GateAdmission(unittest.TestCase):
    def test_load_ranking_releases_all_only_after_the_bound_and_never_uses_stale_probes(self):
        candidates = [(0.9, "near-limit"), (0.3, "quiet"), (1, "loaded"), (1, "stale")]
        probes = {
            "near-limit": {"_probe_t": 100, "ncpu": 10, "load_raw": [9], "load": [0]},
            "quiet": {"_probe_t": 100, "ncpu": 20, "load_raw": [10], "load": [0]},
            "loaded": {"_probe_t": 100, "ncpu": 10, "load_raw": [10], "load": [0]},
            "stale": {"_probe_t": 80, "ncpu": 10, "load_raw": [1], "load": [0]},
        }
        job = {"healthy_host": True, "gate_wait_until": 102}
        order = lambda item: -item[0]
        for now, ranked, refused in ((100, ["quiet", "near-limit"], {"loaded", "stale"}),
                                      (102, ["quiet", "near-limit", "loaded"], {"stale"})):
            with self.subTest(now=now), patch.object(gate.time, "time", return_value=now):
                eligible, incapable = candidates[:], {}
                elapsed = gate.gate_wait_reached(job)
                self.assertTrue(gate.rank_gate_hosts(job, eligible, probes, incapable, order, {}, elapsed))
                self.assertEqual([name for _, name in eligible], ranked)
                self.assertEqual(set(incapable), refused)
                self.assertEqual(gate.gate_poll_delay(job, elapsed, 10), 2 if now < 102 else 10)

    def test_fresh_load_check_cannot_grant_a_rejected_reservation(self):
        job = {"healthy_host": True}
        cached = Mock(return_value={"_probe_t": 100, "ncpu": 10, "load_raw": [10]})
        admit = Mock()
        with patch.object(gate.time, "time", return_value=100):
            self.assertEqual(gate.gate_reservation_probe(job, "busy", {}, {}, cached, admit), (None, False))
        self.assertIn("load1 10.00 >= 10 CPUs", job["reservation_refusals"]["busy"])
        cached.assert_called_once_with("busy", {}, fresh=True)
        admit.assert_not_called()


class RemoteStart(unittest.TestCase):
    def test_host_loading_between_prepare_and_spawn_assigns_no_execution_phase(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(gate.time, "monotonic", return_value=100):
            directory = Path(tmp)
            reg = directory / "registration"
            reg.touch()
            samples = iter([{"ran_on_loaded_host": False}, {"ran_on_loaded_host": True}])
            cleanup = Mock(return_value={})

            def refuse(started):
                gate.refuse_gate_start("job", reg, directory, directory, Mock(), cleanup if started else None)

            start = gate.RemoteGateStart({"report_gate_start": True, "healthy_host": True, "gate_wait_seconds_left": 5},
                                         lambda: next(samples), refuse)
            start.before_prepare()
            with self.assertRaises(SystemExit) as error:
                start.before_command(directory)
            self.assertEqual(error.exception.code, 98)
            self.assertEqual((directory / "phase").read_text(), "healthy-host-wait")
            self.assertFalse(reg.exists())
            self.assertFalse((directory / "gate-start-load").exists())
            cleanup.assert_called_once_with()

    def test_loaded_host_writes_start_sample_and_phase_after_spawn_when_bound_expires(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(gate.time, "monotonic", return_value=100):
            directory = Path(tmp)
            load = {"host_start_load1": 11, "host_start_ncpu": 10, "ran_on_loaded_host": True}
            refuse = Mock()
            start = gate.RemoteGateStart({"report_gate_start": True, "healthy_host": True, "gate_wait_seconds_left": 0},
                                         lambda: load, refuse)
            start.before_prepare()
            start.before_command(directory)
            self.assertFalse((directory / "phase").exists())
            self.assertEqual(json.loads((directory / "gate-start-load").read_text()), load)
            start.after_command_start(directory)
            self.assertEqual((directory / "phase").read_text(), "execution")
            refuse.assert_not_called()


if __name__ == "__main__":
    unittest.main()
