"""The typed job record (router/job_record.py): the facts heavy reads from the job it places, and the rows it logs."""
from __future__ import annotations

import json
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "router"))
from job_record import Job, close_row, timing_row


class Facts(unittest.TestCase):
    def test_absent_facts(self) -> None:
        job = Job()
        self.assertEqual((job.id, job.kind, job.dry, job.seedable), (None, None, False, False))
        self.assertIsNone(job.of_host("router_guards", "h1"))
        self.assertFalse(job.has_host("ciq_memory_turns", "h1"))
        self.assertFalse(job)

    def test_present_facts(self) -> None:
        job = Job(job="j1", kind=3, dry=1, ciq_memory_turns=["h1"], ciq_checked_probes={"h2": {}})
        self.assertEqual((job.id, job.kind, job.dry), ("j1", None, True))
        self.assertTrue(job.has_host("ciq_memory_turns", "h1"))
        self.assertTrue(job.has_host("ciq_checked_probes", "h2"))
        self.assertFalse(job.has_host("ciq_checked_probes", "h1"))

    def test_host_tables(self) -> None:
        job = Job(copyin_avoid=None)
        self.assertIsNone(job.of_host("copyin_avoid", "h1"))
        job = Job()
        job.note_host("router_guards", "h1", ["part cap"])
        job.note_host("router_guards", "h2", ["disk"])
        self.assertEqual(job["router_guards"], {"h1": ["part cap"], "h2": ["disk"]})
        self.assertEqual(job.of_host("router_guards", "h2"), ["disk"])

    def test_a_job_is_its_dict(self) -> None:
        job = Job(job="j1", lane=True)
        self.assertEqual(json.loads(json.dumps(job)), {"job": "j1", "lane": True})
        self.assertIs(type(dict(job, extra=1)), dict)


class Rows(unittest.TestCase):
    def test_close_row(self) -> None:
        rec: dict[str, object] = {"attempt": 2, "exit": 1, "disk_reroute": "disk-reroute h1", "reason": "slow"}
        close_row(rec)
        self.assertEqual(rec["attempt_class"], "command")
        self.assertEqual(rec["attempt_reason"], "command failed")
        self.assertEqual(rec["reason"], "disk-reroute h1; slow")

    def test_timing_row_plug_fields(self) -> None:
        row = timing_row({"job": "j1", "p1_warm": True, "outside_warm": False, "signature_repo": "r"}, "p1")
        self.assertEqual((row["p1_warm"], row["repo"], row["reason"], row["cmd"]), (True, "r", "", ""))
        self.assertNotIn("outside_warm", row)


if __name__ == "__main__":
    unittest.main()
