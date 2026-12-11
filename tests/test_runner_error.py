"""A runner that fails on the job host is a Heavy failure, not a test failure.

The runner here is the real `cr_remote.py run` of a detached job whose job root cannot be made (the folder for job
roots is missing, as when /var/tmp is full or read-only). The caller must see a Heavy failure that names the cause,
and the copy reservation must be free for the next job."""
import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
sys.path.insert(0, os.path.join(ROOT, "router", "remote"))
import heavy
import cr_remote
from remote import job_scope

JOB = "20000101000000-0007"


class RunnerFailsBeforeTheCommand(unittest.TestCase):
    def setUp(self):
        self.base = tempfile.mkdtemp(prefix="runner-error-")
        self.addCleanup(shutil.rmtree, self.base, True)
        header = {"job_id": JOB, "wt_name": "w", "rel_cwd": ".", "argv": ["true"], "manifest_len": 0,
                  "owned_storage": True, "detached": True}
        stdin = io.TextIOWrapper(io.BytesIO(json.dumps(header).encode() + b"\n"))
        for patch in (mock.patch.object(cr_remote, "BASE", self.base), mock.patch.object(cr_remote, "LINUX", True),
                      mock.patch.object(cr_remote, "JOB_ROOT_BASE", os.path.join(self.base, "missing")),
                      mock.patch.object(sys, "stdin", stdin)):
            patch.start()
            self.addCleanup(patch.stop)
        cr_remote.ensure_dirs()
        self.directory = cr_remote.detached_dir(JOB)
        os.makedirs(self.directory)
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit) as end:
            cr_remote.cmd_run()
        self.code, self.stderr = end.exception.code, stderr.getvalue()

    def test_the_caller_reads_a_heavy_failure_with_its_cause(self):
        self.assertNotEqual(self.code, 0)
        facts = job_scope.end_facts(self.directory, "finished")
        reason = heavy.remote_infra_end({"exit_reason": facts.get("exit_reason")})
        self.assertIsNotNone(reason, facts)
        self.assertIn("not your tests", reason)
        self.assertIn("not your tests", self.stderr)
        self.assertIn("FileNotFoundError", self.stderr)
        self.assertNotIn("Traceback", self.stderr)

    def test_the_supervisor_proves_the_job_gone_so_the_caller_does_not_wait_for_its_lease(self):
        runner = subprocess.Popen([sys.executable, "-c", "pass"], start_new_session=True)
        runner.wait()
        job_scope.runner_ended(self.directory, runner.pid, 1)
        self.assertIsNotNone(heavy.prior_exit_state(job_scope.end_facts(self.directory, "finished")))

    def test_the_copy_reservation_is_free_for_the_next_job(self):
        with open(cr_remote.storage_path(JOB)) as stream:
            self.assertNotIn(json.load(stream)["state"], ("reserved", "running"))
        cr_remote.expire_copy_reservation(JOB, "w")
        self.assertEqual(os.listdir(os.path.join(self.base, "jobs")), [os.path.basename(self.directory)])


if __name__ == "__main__":
    unittest.main()
