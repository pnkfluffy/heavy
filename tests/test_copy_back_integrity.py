"""Copy-back into the caller's folder: real collect_outputs and real rsync, with a local shell in place of ssh.

Outputs never land through a link, a failed copy-back publishes nothing, a replaced caller entry is kept, and
copy-backs into one folder run one at a time."""
from contextlib import nullcontext
import errno
import os
import shutil
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy
import system_config


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as stream:
        stream.write(text)


def read(path):
    with open(path) as stream:
        return stream.read()


def job_id(offset_s=0):
    return time.strftime("%Y%m%d%H%M%S", time.localtime(time.time() + offset_s)) + "-abcd"


class CopyBack(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = os.path.realpath(tmp.name)
        self.home = self.path("home")
        self.root = self.path("caller")
        self.outside = self.path("OUTSIDE")
        self.remote = self.path("remote")
        self.rsh = os.path.join(self.tmp, "rsh")
        with open(self.rsh, "w") as stream:
            stream.write('#!/bin/sh\nshift\nexec /bin/sh -c "$*"\n')
        os.chmod(self.rsh, 0o755)
        for name, value in (("DATA", os.path.join(self.home, "data")), ("REAL_HOME", self.home),
                            ("PRO_BASE", self.remote), ("queue_note", lambda *a, **k: None)):
            patch = mock.patch.object(heavy, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        environment = mock.patch.dict(os.environ, {"TMPDIR": self.path("tmpdir"),
                                                   "HEAVY_OUTPUT_DIR": self.path("heavy-output")})
        environment.start()
        self.addCleanup(environment.stop)

    def path(self, name):
        path = os.path.join(self.tmp, name)
        os.makedirs(path, exist_ok=True)
        return path

    def ssh(self, name="mini", base=None):
        backend = heavy.SSHBackend.__new__(heavy.SSHBackend)
        backend.name, backend.cfg = name, {}
        backend.m = {"ssh_host": "localhost", "base_dir": base or self.remote}
        backend.ssh_base = lambda: [self.rsh]
        return backend

    def pro(self):
        backend = heavy.ProCopyBackend.__new__(heavy.ProCopyBackend)
        backend.name, backend.cfg = "pro", {}
        return backend

    def job_file(self, rel, text):
        write(os.path.join(self.remote, "wt", "copy1", rel), text)

    def collect(self, backend, pulls=(), env_pulls=(), changed=False, job=None):
        heavy.collect_outputs(backend, job or job_id(60), "copy1", self.root, list(pulls), list(env_pulls),
                              changed, False, reconcile=True)
        return backend.copy_result

    def caller_tree(self):
        found = []
        for directory, dirs, files in os.walk(self.root):
            for name in dirs + files:
                found.append(os.path.relpath(os.path.join(directory, name), self.root))
        return sorted(found)

    def test_a_pull_through_a_caller_link_writes_nothing_outside(self):
        self.job_file("out/x", "job output")
        os.symlink(self.outside, os.path.join(self.root, "out"))
        for backend in (self.ssh(), self.pro()):
            result = self.collect(backend, ["out/x"])
            self.assertEqual(os.listdir(self.outside), [])
            self.assertFalse(result["ok"])
            self.assertIn("symbolic link", result["reason"])
            self.assertEqual(self.caller_tree(), ["out"])

    def test_an_env_folder_swapped_for_a_link_during_the_run_gets_nothing(self):
        allowed = os.path.join(os.environ["HEAVY_OUTPUT_DIR"], "results")
        os.makedirs(allowed)
        job = job_id(60)
        _, env_pulls = heavy.translate_env_paths({"RESULTS_DIR": allowed}, self.root, job, {}, note=False)
        self.assertEqual(len(env_pulls), 1)
        os.rename(allowed, allowed + ".old")
        os.symlink(self.outside, allowed)
        write(os.path.join(self.remote, env_pulls[0][0], "junit.xml"), "job env output")
        for backend in (self.ssh(), self.pro()):
            result = self.collect(backend, env_pulls=env_pulls, job=job)
            self.assertEqual(os.listdir(self.outside), [])
            self.assertFalse(result["ok"])
            self.assertIn("symbolic link", result["reason"])

    def env_pulls(self, value, job):
        cwd = os.path.join(self.tmp, "real", "cwd")
        os.makedirs(cwd, exist_ok=True)
        caller = mock.patch.dict(heavy._REF_JOB, {"orig_cwd": cwd})
        caller.start()
        self.addCleanup(caller.stop)
        return heavy.translate_env_paths({"RESULTS_DIR": value}, self.root, job, {}, note=False)[1]

    def test_an_env_folder_reached_through_a_link_above_its_anchor_is_copied_back(self):
        os.symlink("real", os.path.join(self.tmp, "link"))
        value = os.path.join(self.tmp, "link", "cwd", "out")
        job = job_id(60)
        env_pulls = self.env_pulls(value, job)
        self.assertEqual(len(env_pulls), 1)
        write(os.path.join(self.remote, env_pulls[0][0], "junit.xml"), "job env output")
        for backend in (self.ssh(), self.pro()):
            with self.subTest(backend=backend.name):
                result = self.collect(backend, env_pulls=env_pulls, job=job)
                self.assertTrue(result["ok"], result)
                self.assertEqual(read(os.path.join(self.tmp, "real", "cwd", "out", "junit.xml")), "job env output")

    def test_an_env_path_through_a_link_below_its_anchor_is_refused_at_job_start(self):
        cwd = os.path.join(self.tmp, "real", "cwd")
        os.makedirs(os.path.join(cwd, "inside"))
        os.symlink("inside", os.path.join(cwd, "same"))
        os.symlink(self.outside, os.path.join(cwd, "away"))
        for name in ("same", "away"):
            with self.subTest(link=name):
                self.assertEqual(self.env_pulls(os.path.join(cwd, name, "out"), job_id(60)), [])
        self.assertEqual(os.listdir(self.outside), [])

    def test_a_caller_file_where_the_job_made_a_folder_is_kept(self):
        self.job_file("d/x", "job d/x")
        write(os.path.join(self.root, "d"), "caller file d")
        job = job_id(60)
        result = self.collect(self.ssh(), ["d"], job=job)
        self.assertTrue(result["ok"], result)
        self.assertEqual(read(os.path.join(self.root, "d", "x")), "job d/x")
        self.assertEqual(read(os.path.join(self.root, ".heavy-replaced-" + job, "d")), "caller file d")

    def test_a_caller_edit_made_during_the_run_is_kept_and_an_older_file_is_replaced(self):
        self.job_file("a", "job version of a")
        self.job_file("b", "job version of b")
        write(os.path.join(self.root, "a"), "caller edit during the run")
        write(os.path.join(self.root, "b"), "older caller b")
        started_before_the_edit = job_id(-60)
        os.utime(os.path.join(self.root, "b"), (1, 1))
        result = self.collect(self.pro(), ["a"], job=started_before_the_edit)
        self.assertTrue(result["ok"], result)
        self.assertEqual(read(os.path.join(self.root, "a")), "job version of a")
        self.assertEqual(read(os.path.join(self.root, ".heavy-replaced-" + started_before_the_edit, "a")),
                         "caller edit during the run")
        started_after_the_file = job_id(60)
        result = self.collect(self.pro(), ["b"], job=started_after_the_file)
        self.assertTrue(result["ok"], result)
        self.assertEqual(read(os.path.join(self.root, "b")), "job version of b")
        self.assertFalse(os.path.lexists(os.path.join(self.root, ".heavy-replaced-" + started_after_the_file)))

    def test_failed_file_publish_leaves_the_caller_edit_in_place(self):
        self.job_file("report.txt", "new report")
        path = os.path.join(self.root, "report.txt")
        write(path, "caller edit")
        job = job_id(-60)
        rename = os.rename

        def fail_publish(source, target, **kwargs):
            if source == "report.txt" and os.path.samestat(os.fstat(kwargs["dst_dir_fd"]), os.stat(self.root)):
                raise OSError("publish interrupted")
            return rename(source, target, **kwargs)

        with mock.patch.object(os, "rename", side_effect=fail_publish):
            result = self.collect(self.pro(), ["report.txt"], job=job)
        self.assertFalse(result["ok"])
        self.assertIn("publish interrupted", result["reason"])
        self.assertEqual(read(path), "caller edit")
        write(path, "next save")
        self.assertEqual(read(os.path.join(self.root, ".heavy-replaced-" + job, "report.txt")), "caller edit")

    def test_edited_files_publish_on_a_volume_without_hard_links(self):
        job = job_id(-60)
        self.job_file("a.txt", "new a")
        self.job_file("z.txt", "new z")
        path = os.path.join(self.root, "z.txt")
        write(path, "caller edit")
        with open(path, "a") as editor:
            with mock.patch.object(os, "link", side_effect=OSError(errno.EOPNOTSUPP, "no hard links")):
                result = self.collect(self.pro(), ["a.txt", "z.txt"], job=job)
            editor.write(" after publish")
        self.assertTrue(result["ok"], result)
        self.assertEqual(read(os.path.join(self.root, "a.txt")), "new a")
        self.assertEqual(read(path), "new z")
        self.assertEqual(read(os.path.join(self.root, ".heavy-replaced-" + job, "z.txt")), "caller edit after publish")

    def test_restore_never_overwrites_a_new_save_or_installs_partial_output(self):
        rename = os.rename

        def fail_publish(source, target, **kwargs):
            if os.path.samestat(os.fstat(kwargs["dst_dir_fd"]), os.stat(self.root)):
                if case == "save":
                    write(path, "new edit")
                raise OSError("publish interrupted")
            return rename(source, target, **kwargs)

        def fail_restore(source, restored):
            restored.write(b"partial")
            raise OSError(errno.ENOSPC, "volume full")

        for index, (case, fault) in enumerate((
            ("save", nullcontext()),
            ("volume full", mock.patch.object(shutil, "copyfileobj", fail_restore)),
            ("no hard links", mock.patch.object(os, "link", side_effect=OSError(errno.EOPNOTSUPP, "no hard links"))),
        )):
            with self.subTest(case=case):
                job = job_id(-60) + str(index)
                copy = heavy.copy_back.CopyBack(job, self.root, [])
                write(os.path.join(copy.place(self.root + "/")[0], "report"), "replacement")
                path = os.path.join(self.root, "report")
                write(path, "caller edit")
                reason = "publish interrupted" + ("" if case == "save" else ".*restore failed.*" + case)
                with mock.patch.object(os, "rename", side_effect=fail_publish), fault:
                    with self.assertRaisesRegex(OSError, reason):
                        copy.publish()
                if case == "save":
                    self.assertEqual(read(path), "new edit")
                else:
                    self.assertFalse(os.path.lexists(path))
                folder = os.path.join(self.root, ".heavy-replaced-" + job)
                self.assertEqual(os.listdir(folder), ["report"])
                self.assertEqual(read(os.path.join(folder, "report")), "caller edit")

    def test_a_failed_copy_back_publishes_nothing(self):
        self.job_file("report/summary.txt", "NEW summary")
        write(os.path.join(self.root, "report", "summary.txt"), "OLD summary")
        for backend in (self.ssh(), self.pro()):
            result = self.collect(backend, ["report", "coverage"])
            self.assertFalse(result["ok"])
            self.assertEqual(read(os.path.join(self.root, "report", "summary.txt")), "OLD summary")
            self.assertEqual(self.caller_tree(), ["report", "report/summary.txt"])

    def test_copy_backs_into_one_folder_run_one_at_a_time(self):
        self.job_file("p1/out.txt", "from job A")
        self.job_file("p2/out.txt", "from job A")
        other = self.path("remote-b")
        for rel in ("p1/out.txt", "p2/out.txt"):
            write(os.path.join(other, "wt", "copy1", rel), "from job B")
        events, release = [], threading.Event()
        real_pull = heavy.SSHBackend.pull

        def pull(backend, wt_name, rel, root):
            events.append(backend.name + ":" + rel)
            if backend.name == "A" and rel == "p1":
                release.wait(5)
            return real_pull(backend, wt_name, rel, root)

        first, second = self.ssh("A"), self.ssh("B", other)
        threads = [threading.Thread(target=self.collect, args=(backend, ["p1", "p2"])) for backend in (first, second)]
        with mock.patch.object(heavy.SSHBackend, "pull", pull):
            threads[0].start()
            while not events:
                time.sleep(0.01)
            threads[1].start()
            time.sleep(1)
            release.set()
            for thread in threads:
                thread.join(30)
        names = [event.split(":")[0] for event in events]
        self.assertEqual(names, sorted(names), events)
        self.assertEqual(set(names), {"A", "B"})
        self.assertTrue(first.copy_result["ok"] and second.copy_result["ok"])
        self.assertEqual({read(os.path.join(self.root, p, "out.txt")) for p in ("p1", "p2")}, {"from job B"})

    def test_empty_filtered_pull_changed_acknowledges_with_spaces_in_base_dir_and_nonempty_still_rejects(self):
        spaced = self.path("remote base")
        self.assertEqual(system_config.check({"version": 1, "hosts": {"mini": {"base_dir": spaced}}}), [])
        for label, payload in (("empty", b""), ("nul-only", b"\0\0")):
            with self.subTest(case=label):
                job = job_id(60)
                changed_path = os.path.join(spaced, "results", job + ".changed")
                os.makedirs(os.path.dirname(changed_path), exist_ok=True)
                with open(changed_path, "wb") as stream:
                    stream.write(payload)
                backend = self.ssh(base=spaced)
                backend.storage = mock.Mock(return_value={"action": "freed"})
                with mock.patch.object(heavy, "copyback_rsync", side_effect=AssertionError("unexpected rsync")) as rsync:
                    ack = heavy.collect_outputs(backend, job, "copy1", self.root, [], [], True, True,
                                                save_ack=True, reconcile=True)
                self.assertEqual(ack, {"action": "freed"})
                backend.storage.assert_called_once_with(job, copied_bytes=0, pulls=[])
                rsync.assert_not_called()
                self.assertEqual(backend.copy_result, {"ok": True, "reason": None, "done": 0, "total": 0})

        phase_job = job_id(60)
        phase_path = os.path.join(spaced, "results", phase_job + ".changed")
        with open(phase_path, "wb") as stream:
            stream.write(b"out.zip\0")
        phase_backend = self.ssh(base=spaced)
        phase_backend._copyback = {"phase": 0, "plain": False}
        with mock.patch.object(heavy, "copyback_rsync", side_effect=AssertionError("unexpected rsync")) as rsync:
            self.assertEqual(phase_backend.pull_changed(phase_job, "copy1", self.root), 0)
        rsync.assert_not_called()

        nonempty_job = job_id(60)
        nonempty_path = os.path.join(spaced, "results", nonempty_job + ".changed")
        with open(nonempty_path, "wb") as stream:
            stream.write(b"out.txt\0")
        nonempty_backend = self.ssh(base=spaced)
        nonempty_backend.storage = mock.Mock(return_value={"action": "freed"})
        with mock.patch.object(heavy, "copyback_rsync", side_effect=AssertionError("unexpected rsync")) as rsync:
            with self.assertRaisesRegex(ValueError, "remote path"):
                heavy.collect_outputs(nonempty_backend, nonempty_job, "copy1", self.root, [], [], True, True,
                                      save_ack=True, reconcile=True)
        rsync.assert_not_called()
        nonempty_backend.storage.assert_not_called()
        self.assertIsNone(getattr(nonempty_backend, "copy_result", None))


if __name__ == "__main__":
    unittest.main()
