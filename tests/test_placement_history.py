import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "router"))
import heavy
import placement


COMMAND = "node --test tests/example.mjs"
REPO = "example/project"
HOST = "test-runner"


def receipt(index, peak=2.0, **fields):
    return {
        "job": f"job-{index}", "ts": f"2026-01-01T00:00:{index:02d}Z", "cmd": COMMAND, "task": "unit",
        "repo": REPO, "host": HOST, "exit": 0, "duration_s": index + 1, "resource_kind": "test",
        "class": "compute",
        "signature_family": heavy.peak_admission.family_of(COMMAND),
        "resources": dict(cpu=peak, cpu_peak=peak, cpus=peak, memory_gb=peak, memory_peak_gb=peak,
                          phys_footprint_peak_gb=peak, cpu_early_cores=peak,
                          memory_peak_observation_source="sampled-upper-bound",
                          memory_peak_observed_after_start_s=3,
                          mac_disk_phase=dict(source="statvfs_volume", copy_in_net_bytes=0,
                                              execution_net_bytes=2 << 30)),
        "unused": "x" * 195,
    } | fields


class PlacementHistoryCache(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.timing = self.directory / "jobs-timing.log"
        self.full = self.directory / "jobs.log"
        self.cache = self.directory / "placement-history.cache"
        patcher = patch.multiple(heavy, TIMING_LOG=str(self.timing), LOG=str(self.full),
                                 job_repo_key=lambda _: REPO, host_platform=lambda *_: "darwin")
        patcher.start()
        self.addCleanup(patcher.stop)
        self.cfg = dict(machines={HOST: dict(cores=12, storage_budget=40)},
                        cpu_reservations=dict(enabled=True, min_samples=1, history_n=20),
                        cleanup=dict(mac_job_family_allowance_enabled=True))
        self.timing.touch()
        self.full.touch()

    def append(self, path, *rows):
        with path.open("ab") as stream:
            for row in rows:
                stream.write(json.dumps(row).encode() + b"\n")

    def plan(self):
        return heavy.history_plan_compute("test", "unit", COMMAND, self.cfg, str(self.directory),
                                          True, "compute", {}, False)

    def parity(self):
        actual = self.plan()
        with patch.object(heavy, "read_history", side_effect=lambda paths, **_: placement.read_history(paths)):
            expected = self.plan()
        self.assertEqual(actual, expected)
        return actual

    def test_append_merges_fields_and_full_row_wins_after_checkpoint(self):
        self.append(self.timing, *(receipt(index) for index in range(1, 9)))
        self.append(self.full, *(receipt(index, peak=4.0) for index in range(1, 7)))
        initial = self.parity()
        self.assertEqual(initial["reservation"], 4.0)
        self.assertEqual(initial["mac_disk_profile"]["gib"], 2.0)
        self.assertTrue(self.cache.is_file())
        self.parity()
        self.append(self.timing, receipt(1, peak=50.0), receipt(9, peak=8.0))
        changed = self.parity()
        self.assertEqual(changed["reservation"], 8.0)
        self.append(self.full, dict(job="job-9", duration_s=24, unused="x" * (150 << 10)))
        self.assertEqual(changed["reservation"], self.parity()["reservation"])
        self.append(self.timing, receipt(10, peak=9.0))
        self.parity()
        self.assertEqual(self.parity()["mac_disk_profile"]["samples"], 10)

    def test_window_evicts_boundary_rows_and_restores_timing_fields(self):
        first = receipt(1, peak=22.0)
        self.append(self.timing, receipt(1, peak=2.0), receipt(2, peak=3.0))
        self.append(self.full, first, receipt(3, peak=4.0))
        with patch.object(placement, "HISTORY_TAIL_BYTES", self.full.stat().st_size):
            self.assertEqual(self.parity()["reservation"], 22.0)
            self.append(self.full, receipt(4, peak=5.0))
            self.assertEqual(self.parity()["reservation"], 5.0)
            self.parity()

    def test_rotation_truncation_rewrite_and_missing_source(self):
        self.append(self.timing, receipt(1))
        self.append(self.full, receipt(2, peak=7.0), receipt(3, peak=8.0))
        self.assertEqual(self.parity()["reservation"], 8.0)
        self.full.rename(self.directory / "rotated")
        self.append(self.full, receipt(4, peak=6.0), receipt(5, peak=5.0))
        self.assertEqual(self.parity()["reservation"], 6.0)
        self.full.write_bytes(b"")
        self.assertEqual(self.parity()["reservation"], 2.0)
        self.append(self.full, receipt(4, peak=6.0))
        self.assertEqual(self.parity()["reservation"], 6.0)
        previous = self.full.stat()
        self.full.write_bytes(self.full.read_bytes().replace(b"6.0", b"9.0"))
        os.utime(self.full, ns=(previous.st_atime_ns, previous.st_mtime_ns + 1_000_000))
        self.assertEqual(self.parity()["reservation"], 9.0)
        self.timing.unlink()
        self.parity()
        self.full.unlink()
        self.assertEqual(self.parity()["reservation_source"], "kind-default")

    def test_full_receipt_survives_removal_of_its_timing_receipt(self):
        self.append(self.timing, receipt(1, peak=2.0), receipt(2, peak=3.0))
        self.append(self.full, receipt(1, peak=7.0))
        self.assertEqual(self.parity()["reservation"], 7.0)
        self.timing.rename(self.directory / "old-timing")
        self.append(self.timing, receipt(2, peak=4.0))
        self.assertEqual(self.parity()["reservation"], 7.0)
        self.assertEqual(self.parity()["reservation"], 7.0)

    def test_corrupt_receipt_reference_rebuilds_affected_source(self):
        self.append(self.timing, receipt(1, peak=4.0))
        self.append(self.full, receipt(2, peak=7.0), receipt(3, peak=5.0))
        self.parity()
        snapshot = json.loads(self.cache.read_text())
        snapshot["sources"][3]["records"][0] = -1
        self.cache.write_text(json.dumps(snapshot))
        self.assertEqual(self.parity()["reservation"], 7.0)
        self.assertNotEqual(json.loads(self.cache.read_text())["sources"][3]["records"][0], -1)

    def test_partial_append_stays_out_of_snapshot_until_newline(self):
        self.append(self.full, receipt(1))
        self.assertEqual(self.parity()["reservation"], 2.0)
        stamp = self.cache.stat().st_mtime_ns
        row = json.dumps(receipt(2, peak=6.0)).encode()
        with self.full.open("ab") as stream:
            stream.write(row[:len(row) // 2])
        self.assertEqual(self.parity()["reservation"], 2.0)
        with self.full.open("ab") as stream:
            stream.write(row[len(row) // 2:])
        self.assertEqual(self.parity()["reservation"], 6.0)
        self.assertEqual(self.parity()["reservation"], 6.0)
        self.assertEqual(self.cache.stat().st_mtime_ns, stamp)
        with self.full.open("ab") as stream:
            stream.write(b"\nnot-json\n")
        self.assertEqual(self.parity()["reservation"], 6.0)

    def test_invalid_cache_is_rebuilt_and_write_failure_is_optional(self):
        self.append(self.full, receipt(1, peak=4.0))
        self.assertEqual(self.parity()["reservation"], 4.0)
        original = json.loads(self.cache.read_text())
        for contents in (b"invalid json", b"null", json.dumps(dict(original, version=0)).encode(),
                         json.dumps(dict(original, sources="broken")).encode()):
            with self.subTest(contents=contents[:40]):
                self.cache.write_bytes(contents)
                self.assertEqual(self.parity()["reservation"], 4.0)
                self.assertEqual(json.loads(self.cache.read_text())["version"], original["version"])
        self.cache.unlink()
        self.cache.mkdir()
        self.assertEqual(self.parity()["reservation"], 4.0)
        self.assertTrue(self.cache.is_dir())

    def test_checkpoint_offset_must_end_at_a_newline(self):
        self.append(self.full, receipt(1, peak=4.0), receipt(2, peak=5.0))
        self.parity()
        snapshot = json.loads(self.cache.read_text())
        saved = snapshot["sources"][3]
        offset = self.full.read_bytes().index(b"\n")
        saved.update(offset=offset, suffix=self.full.read_bytes()[offset - 64:offset].hex(), positions=[], records=[])
        self.cache.write_text(json.dumps(snapshot))
        self.assertEqual(self.parity()["reservation"], 5.0)
        self.assertGreater(json.loads(self.cache.read_text())["sources"][3]["offset"], offset)

    def test_legacy_keys_and_measurement_fallbacks(self):
        resources = dict(rss_peak_gb=3.0, cpu_peak=2.0, memory_peak_gb=1.5, cpu_early_cores=4.0)
        rows = [receipt(index, resource_kind=None, signature_family=None, resources=resources)
                for index in range(1, 8)]
        for row in rows:
            row.pop("job")
            row.pop("duration_s")
            row["run_s"] = 14
        self.append(self.timing, *rows, {"job": ["bad"]}, {"job": "no-command", "exit": 0})
        self.append(self.full, {"ts": rows[0]["ts"], "cmd": COMMAND, "cpus": 4.0}, {"job": "bad", "exit": 1})
        initial = self.parity()
        self.assertEqual(initial["cost"][3], 14)
        self.assertEqual(initial["cost"][0], 4.0)
        self.assertEqual(initial["mem_ask_gb"], 1.5)
        self.assertIsNone(initial["cpu_early"])
        self.assertEqual(self.parity(), initial)


if __name__ == "__main__":
    unittest.main()
