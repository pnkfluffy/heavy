"""acknowledged copy-back records move to collection-acks/done/, so the retry pass of each
cleanup.py --after-job reads only pending records (117,484 acknowledged files cost ~7 s of laptop CPU per run)."""
import json
import os
import shutil
import sys
import tempfile
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy  # noqa: E402
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


class Backend:
    name = T("{mini3}")
    def __init__(self, fail=False, reply=None):
        self.fail, self.reply, self.calls = fail, reply, []
    def storage(self, job_id, **kw):
        self.calls.append((job_id, kw))
        if self.fail:
            raise OSError("down")
        return self.reply if self.reply is not None else {"ok": True}


class AckDone(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, True)
        p = mock.patch.object(heavy, "DATA", self.tmp)
        p.start(); self.addCleanup(p.stop)
        self.acks = os.path.join(self.tmp, "collection-acks")

    def test_an_acknowledged_collection_moves_to_done(self):
        heavy.acknowledge_collection(Backend(), "job-a", 10, [])
        self.assertFalse(os.path.exists(os.path.join(self.acks, "job-a.json")))
        with open(os.path.join(self.acks, "done", "job-a.json")) as f:
            self.assertEqual(json.load(f)["state"], "acknowledged")

    def test_a_failed_acknowledgment_stays_pending_at_the_top_level(self):
        with mock.patch.object(heavy, "warn"):
            heavy.acknowledge_collection(Backend(fail=True), "job-b", 10, [])
        with open(os.path.join(self.acks, "job-b.json")) as f:
            self.assertEqual(json.load(f)["state"], "pending")

    def test_the_retry_pass_reads_only_top_level_records_and_moves_saved_ones(self):
        with mock.patch.object(heavy, "warn"):
            heavy.acknowledge_collection(Backend(fail=True), "job-c", 10, [])
            heavy.acknowledge_collection(Backend(fail=True), "job-d", 10, [])
        heavy.acknowledge_collection(Backend(), "job-e", 10, [])
        backend = Backend(reply={"acknowledgments": [{"job": "job-c", "action": "outputs-saved"}, {"job": "job-d", "action": "held"}]})
        with mock.patch.object(heavy, "backend_for", return_value=backend):
            heavy.retry_saved_collections(T("{mini3}"), {})
        sent = [row["job"] for row in backend.calls[0][1]["acknowledgments"]]
        self.assertEqual(sorted(sent), ["job-c", "job-d"])          # job-e (done/) is not read
        self.assertTrue(os.path.exists(os.path.join(self.acks, "done", "job-c.json")))
        self.assertTrue(os.path.exists(os.path.join(self.acks, "job-d.json")))

    def test_damaged_records_are_skipped_and_the_good_one_still_goes_out(self):
        with mock.patch.object(heavy, "warn"):
            heavy.acknowledge_collection(Backend(fail=True), "job-h", 10, [])
        damaged = {"broken": "{not json", "list": "[1, 2]", "number": "7", "no-job": json.dumps(
            {"host": T("{mini3}"), "state": "pending"}), "bad-time": json.dumps(
            {"host": T("{mini3}"), "state": "pending", "job": "job-x", "attempted_at": "soon"})}
        for name, text in damaged.items():
            with open(os.path.join(self.acks, name + ".json"), "w") as f:
                f.write(text)
        self.assertEqual([row[2]["job"] for row in heavy.pending_collections(T("{mini3}"))], ["job-h"])
        backend = Backend(reply={"acknowledgments": [{"job": "job-h", "action": "outputs-saved"}]})
        with mock.patch.object(heavy, "backend_for", return_value=backend):
            heavy.retry_saved_collections(T("{mini3}"), {})
        self.assertEqual([row["job"] for row in backend.calls[0][1]["acknowledgments"]], ["job-h"])

    def test_a_holding_runner_gets_the_acknowledgment_later_not_on_the_critical_path(self):
        backend = Backend()
        backend.m, backend.end_reply = {}, {"state": "finished", "wait_s": 0.4}
        self.assertEqual(heavy.acknowledge_collection(backend, "job-f", 10, []), {"job": "job-f", "action": "outputs-pending"})
        self.assertEqual(backend.calls, [])
        self.assertEqual([row[2]["job"] for row in heavy.pending_collections(T("{mini3}"))], ["job-f"])
        backend.m = {"cleanup_router_only": True}
        heavy.acknowledge_collection(backend, "job-g", 10, [])
        self.assertEqual([call[0] for call in backend.calls], ["job-g"], "no after-job pass would send it")


if __name__ == "__main__":
    unittest.main()
