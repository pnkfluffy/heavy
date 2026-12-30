"""on a Linux host the job roots (TMPDIR, private caches) go on the disk
(/var/tmp), not on the /tmp tmpfs; a job's tmp and caches are emptied when it ends; heavy's disk gate on a Linux host
counts the job-root folder and /tmp by space and by inodes. linux1's tmpfs ran out of inodes (83 %, 89 ended roots)
and a App gate failed with ENOSPC on miniflare's mkdir.

This file is in tests/ and not in router/: deploy.py refuses a new file in a managed section after enrollment.
"""
import json
import os
import shutil
import socket
import sys
import tempfile
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
sys.path.insert(0, os.path.join(ROOT, "router", "remote"))
import heavy  # noqa: E402
import cr_remote  # noqa: E402

JOB = "20000101000000-0005"


class JobRootOnDisk(unittest.TestCase):
    def test_linux_job_root_is_on_the_disk_and_short(self):
        with mock.patch.object(cr_remote, "JOB_ROOT_BASE", "/var/tmp"), mock.patch.object(cr_remote, "LINUX", True):
            root = cr_remote.job_root(JOB)
            self.assertEqual(root, "/var/tmp/" + cr_remote.short_job_root_name(JOB))
            self.assertRegex(os.path.basename(root), r"^cj-[0-9a-f]{8}$")
            self.assertLessEqual(len(os.path.join(root, "tmp")), cr_remote.JOB_TMPDIR_MAX)
            self.assertIn("/var/tmp/crj-" + JOB, cr_remote.job_roots(JOB))      # roots of older releases
            self.assertIn(os.path.join(tempfile.gettempdir(), "compute-router-job-" + JOB), cr_remote.job_roots(JOB))
            self.assertIn("/var/tmp/compute-router-job-" + JOB, cr_remote.job_roots(JOB))
            self.assertEqual(cr_remote.job_tmpdir({"root": root}), os.path.join(root, "tmp"))

    def test_macos_keeps_the_temp_folder(self):
        with mock.patch.object(cr_remote, "JOB_ROOT_BASE", None), mock.patch.object(cr_remote, "LINUX", False):
            self.assertEqual(cr_remote.job_root(JOB), os.path.join(tempfile.gettempdir(), "compute-router-job-" + JOB))

    def test_a_new_job_root_is_made_in_the_disk_folder(self):
        base = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, base, True)
        roots = tempfile.mkdtemp(dir="/tmp"); self.addCleanup(shutil.rmtree, roots, True)
        os.makedirs(os.path.join(base, "owners")); os.makedirs(os.path.join(base, "jobs"))
        with mock.patch.object(cr_remote, "BASE", base), mock.patch.object(cr_remote, "JOB_ROOT_BASE", roots), \
                mock.patch.object(cr_remote, "LINUX", True), mock.patch.object(cr_remote, "contains_mount", lambda path: False), \
                mock.patch.object(cr_remote, "storage_path", lambda job: os.path.join(base, "owners", job + ".json")):
            record = cr_remote._begin_storage_locked({"job_id": JOB, "wt_name": "w"})
            name = cr_remote.short_job_root_name(JOB)
            self.assertEqual(record["root"], os.path.join(roots, name))
            with open(os.path.join(record["root"], cr_remote.JOB_ROOT_OWNER)) as stream:
                self.assertEqual(stream.read().strip(), JOB)
            self.assertEqual(cr_remote.short_root_job(record["root"]), JOB)
            temp = cr_remote.job_tmpdir(record)
            self.assertEqual(os.path.realpath(temp), os.path.realpath(roots) + "/" + name + "/tmp")
            singleton = os.path.join(temp, "org.chromium.Chromium.FG1234", "SingletonSocket")
            self.assertLess(len(os.fsencode(singleton)), 108)
            os.makedirs(os.path.dirname(singleton))
            with socket.socket(socket.AF_UNIX) as server:
                server.bind(singleton)
            cr_remote.finish_storage(record)
            self.assertEqual(os.listdir(temp), [])


class ChromiumSocketRoom(unittest.TestCase):
    """The longest Linux job TMPDIR leaves room for Chromium's SingletonSocket under a caller's folders."""
    NEST = "/project1-actions-4194304-99-99"      # a project batch folder with the largest Linux pid

    def test_the_default_tmpdir_has_a_pinned_maximum(self):
        self.assertEqual(cr_remote.UNIX_SOCKET_PATH_MAX, 107)
        self.assertEqual(cr_remote.JOB_TMPDIR_MAX, 24)
        with mock.patch.object(cr_remote, "JOB_ROOT_BASE", "/var/tmp"), mock.patch.object(cr_remote, "LINUX", True):
            for job in ("20260101085019-2bab", "29991231235959-ffff", JOB):
                temp = cr_remote.job_tmpdir({"root": cr_remote.job_root(job)})
                self.assertEqual(len(os.fsencode(temp)), 24)
                path = temp + self.NEST + cr_remote.CHROMIUM_SOCKET_TAIL
                self.assertLessEqual(len(os.fsencode(path)), cr_remote.UNIX_SOCKET_PATH_MAX)
        # A long TMPDIR /var/tmp/crj-<job>/tmp was 36 bytes and the socket path 108.
        old = "/var/tmp/crj-20260101085019-2bab/tmp/project1-actions-42739-0-0/org.chromium.Chromium.kA4EIr/SingletonSocket"
        self.assertEqual(len(old), 108)
        self.assertGreaterEqual(cr_remote.CALLER_TEMP_NEST_BYTES, len("/project1-actions-42739-0-0"))

    def test_a_long_configured_job_root_base_is_not_used(self):
        long_base = "/run/compute-router-job-roots-on-tmpfs"
        with mock.patch.object(cr_remote, "LINUX", True), mock.patch.object(cr_remote, "tmpfs_mount", lambda p: True), \
                mock.patch.object(cr_remote.os, "access", lambda p, m: True), \
                mock.patch("builtins.open", mock.mock_open(read_data=long_base + "\n")):
            self.assertEqual(cr_remote.configured_job_root_base(), "/var/tmp")
        with mock.patch.object(cr_remote, "LINUX", True), mock.patch.object(cr_remote, "tmpfs_mount", lambda p: True), \
                mock.patch.object(cr_remote.os, "access", lambda p, m: True), \
                mock.patch("builtins.open", mock.mock_open(read_data="/run/crj\n")):
            self.assertEqual(cr_remote.configured_job_root_base(), "/run/crj")

    @unittest.skipUnless(sys.platform.startswith("linux") and os.access("/var/tmp", os.W_OK), "needs a Linux /var/tmp")
    def test_chromium_can_bind_the_longest_socket_in_a_real_job_root(self):
        job = "20000101000000-%04x" % (os.getpid() & 0xffff)
        with mock.patch.object(cr_remote, "JOB_ROOT_BASE", "/var/tmp"), mock.patch.object(cr_remote, "LINUX", True):
            root = cr_remote.job_root(job)
        self.assertFalse(os.path.lexists(root))
        self.addCleanup(shutil.rmtree, root, True)
        nest = os.path.join(root, "tmp") + "/" + "n" * (cr_remote.CALLER_TEMP_NEST_BYTES - 1)
        folder = nest + "/org.chromium.Chromium.kA4EIr"
        os.makedirs(folder)
        path = folder + "/SingletonSocket"
        self.assertEqual(len(os.fsencode(path)), cr_remote.UNIX_SOCKET_PATH_MAX)
        with socket.socket(socket.AF_UNIX) as server:
            server.bind(path)
        with socket.socket(socket.AF_UNIX) as server, self.assertRaises(OSError):
            server.bind(path + "x")


class ShortRootReap(unittest.TestCase):
    def test_reap_finds_the_job_of_a_short_root_and_keeps_live_ones(self):
        base = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, base, True)
        with mock.patch.object(cr_remote, "LINUX", True), mock.patch.object(cr_remote, "BASE", base), \
                mock.patch.object(cr_remote, "contains_mount", return_value=False):
            done, live = "20000101000000-0006", "20000101000000-0007"
            for job in (done, live):
                root = os.path.join(base, cr_remote.short_job_root_name(job))
                os.makedirs(os.path.join(root, "tmp"))
                with open(os.path.join(root, cr_remote.JOB_ROOT_OWNER), "w") as stream:
                    stream.write(job + "\n")
                os.utime(os.path.join(root, "tmp"), (0, 0)); os.utime(os.path.join(root, cr_remote.JOB_ROOT_OWNER), (0, 0)); os.utime(root, (0, 0))
            os.makedirs(os.path.join(base, "owners"))
            with open(os.path.join(base, "owners", done + ".json"), "w") as stream:
                json.dump({"job": done, "state": "finished"}, stream)
            out = cr_remote.reap_job_roots({live}, dry=True, bases={base}, cwds=[])
        self.assertEqual([(r["job"], os.path.basename(r["root"])) for r in out],
                         [(done, cr_remote.short_job_root_name(done))])


class EmptyAtEnd(unittest.TestCase):
    def setUp(self):
        self.base = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, self.base, True)
        p = mock.patch.object(cr_remote, "JOB_ROOT_BASE", self.base); p.start(); self.addCleanup(p.stop)
        self.root = cr_remote.job_root(JOB)
        for sub in ("tmp/miniflare-x/do", "caches/node"):
            os.makedirs(os.path.join(self.root, sub))
        open(os.path.join(self.root, "tmp", "a.txt"), "w").write("x")
        self.outside = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, self.outside, True)
        open(os.path.join(self.outside, "keep"), "w").write("k")
        os.symlink(self.outside, os.path.join(self.root, "tmp", "link"))

    def test_tmp_and_caches_are_emptied_and_links_not_followed(self):
        emptied = cr_remote.empty_scratch({"job": JOB, "root": self.root})
        self.assertEqual(sorted(emptied), [os.path.join(self.root, "caches"), os.path.join(self.root, "tmp")])
        self.assertEqual(os.listdir(os.path.join(self.root, "tmp")), [])
        self.assertEqual(os.listdir(os.path.join(self.root, "caches")), [])
        self.assertTrue(os.path.exists(os.path.join(self.outside, "keep")))

    def test_a_live_process_group_keeps_the_scratch(self):
        self.assertEqual(cr_remote.empty_scratch({"job": JOB, "root": self.root, "pgid": os.getpgid(0)}), [])
        self.assertTrue(os.path.exists(os.path.join(self.root, "tmp", "a.txt")))

    def test_a_root_outside_the_job_roots_is_left_alone(self):
        self.assertEqual(cr_remote.empty_scratch({"job": JOB, "root": self.outside}), [])

    def test_finish_storage_empties_on_linux(self):
        with mock.patch.object(cr_remote, "LINUX", True), mock.patch.object(cr_remote, "save_storage", lambda r: None), \
                mock.patch.object(cr_remote, "contains_mount", lambda path: False):
            cr_remote.finish_storage({"job": JOB, "root": self.root})
        self.assertEqual(os.listdir(os.path.join(self.root, "tmp")), [])


class EmptyInRetirePass(unittest.TestCase):
    def test_a_finished_job_whose_group_lived_at_its_end_is_emptied_by_the_retire_pass(self):
        base = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, base, True)
        roots = tempfile.mkdtemp(dir="/tmp"); self.addCleanup(shutil.rmtree, roots, True)
        for sub in ("owners", "jobs", "locks", "storage-locks"):
            os.makedirs(os.path.join(base, sub), exist_ok=True)
        patches = [mock.patch.object(cr_remote, "BASE", base), mock.patch.object(cr_remote, "JOB_ROOT_BASE", roots),
                   mock.patch.object(cr_remote, "storage_path", lambda job: os.path.join(base, "owners", job + ".json")),
                   mock.patch.object(cr_remote, "running_jobs", lambda: []), mock.patch.object(cr_remote, "LINUX", True),
                   mock.patch.object(cr_remote, "contains_mount", lambda path: False)]
        for p in patches:
            p.start(); self.addCleanup(p.stop)
        record = cr_remote._begin_storage_locked({"job_id": JOB, "wt_name": "w"})
        os.makedirs(os.path.join(record["root"], "tmp", "miniflare-x"))
        record.update(state="finished", finished_at=__import__("time").time(), runner_pid=None, pgid=None)
        cr_remote.save_storage(record)
        result = cr_remote.retire_storage(JOB)
        self.assertEqual(result.get("reason"), "TTL not reached", result)
        self.assertEqual(os.listdir(os.path.join(record["root"], "tmp")), [])
        cr_remote.retire_short_tmp(record)


class DiskGate(unittest.TestCase):
    def test_lowest_space_counts(self):
        text = "/dev/a 900 1 500000000 1% /home\n/dev/a 900 1 500000000 1% /var/tmp\ntmpfs 30 1 2097152 3% /tmp\n"
        self.assertEqual(heavy.disk_free_from_df(text), 2.0)

    def test_few_free_inodes_mean_no_room(self):
        text = ("/dev/a 900 1 500000000 1% /home\ntmpfs 30 1 29000000 3% /tmp\nINODES\n"
                "/dev/a 6000000 100 5999900 1% /var/tmp\ntmpfs 1048576 990000 58576 95% /tmp\n")
        self.assertEqual(heavy.disk_free_from_df(text), 0.0)
        self.assertEqual(heavy.disk_free_from_df(text.replace("990000 58576", "500000 548576")), 27.7)


if __name__ == "__main__":
    unittest.main()
