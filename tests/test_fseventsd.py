"""job roots on the CI volume of a Mac (no fseventsd log there), and the
host sample reports fseventsd's RSS so the watcher can warn at 3 GB before the memory guard closes a host."""
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router", "remote"))
import cr_remote


class MacJobRoots(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, self.tmp, True)
        self.saved = (cr_remote.LINUX, cr_remote.JOB_ROOT_CONF, os.environ.pop("CR_JOB_ROOT_BASE", None))
        cr_remote.LINUX = False
        cr_remote.JOB_ROOT_CONF = os.path.join(self.tmp, "job-root-base")
        p = mock.patch.object(cr_remote, "job_root_fsync", lambda path: {"ok": True})   # tested in its own file
        p.start(); self.addCleanup(p.stop)

    def tearDown(self):
        cr_remote.LINUX, cr_remote.JOB_ROOT_CONF, env = self.saved
        if env is not None:
            os.environ["CR_JOB_ROOT_BASE"] = env

    def test_a_folder_on_the_ci_volume_is_used_when_it_has_room(self):
        folder = os.path.join(self.tmp, "jr"); os.makedirs(folder)
        open(cr_remote.JOB_ROOT_CONF, "w").write(folder + "\n")
        with mock.patch.object(cr_remote, "JOB_ROOT_MIN_FREE_GB", 0.0):
            self.assertEqual(cr_remote.configured_job_root_base(), folder)
        with mock.patch.object(cr_remote, "JOB_ROOT_MIN_FREE_GB", 1e9):
            self.assertIsNone(cr_remote.configured_job_root_base())          # too little free space: TMPDIR
        shutil.rmtree(folder)
        self.assertIsNone(cr_remote.configured_job_root_base())              # gone (volume not mounted): TMPDIR

    def test_no_file_keeps_tmpdir(self):
        self.assertIsNone(cr_remote.configured_job_root_base())


class FseventsdRss(unittest.TestCase):
    def test_reads_ps(self):
        # An unrelated process can have a non-UTF-8 name. Exercise the real subprocess decoder.
        table = (b" 11534336 /System/Library/Frameworks/CoreServices.framework/Versions/A/Frameworks/"
                 b"FSEvents.framework/Versions/A/Support/fseventsd\n 2048 /usr/libexec/caf\xe9\n")
        run = subprocess.run

        def fake_ps(_argv, **kwargs):
            return run([sys.executable, "-B", "-c", "import sys; sys.stdout.buffer.write(%r)" % table], **kwargs)

        with mock.patch.object(cr_remote, "LINUX", False), mock.patch.object(
                cr_remote.subprocess, "run", side_effect=fake_ps):
            self.assertEqual(cr_remote.fseventsd_gb(), 11.0)
        self.assertIsNone(cr_remote.fseventsd_gb(" 2048 /usr/libexec/other\n"))


if __name__ == "__main__":
    unittest.main()
