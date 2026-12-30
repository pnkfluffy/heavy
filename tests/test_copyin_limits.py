"""Pack transfers must report progress and respect sync.copyin_idle_s on slow links."""
import os
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy


class Limits(unittest.TestCase):
    def test_same_host_copy_has_no_slot_and_remote_copy_still_does(self):
        host = heavy.AGENT_HOME_HOST
        cfg = {"sync": {"max_concurrent_per_host": 1, "adaptive_total": {"max_total": 0}}}
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(heavy, "CACHE", folder), \
                mock.patch.object(heavy, "caller_name", return_value=host):
            with heavy.sync_slot(host, cfg), heavy.sync_slot(host, cfg, max_wait=-1):
                self.assertFalse(os.path.exists(os.path.join(folder, "sync-%s-slot-0.lock" % host)))
            with heavy.sync_slot("remote", cfg):
                with self.assertRaises(heavy.SlotWaitTimeout), heavy.sync_slot("remote", cfg, max_wait=-1):
                    self.fail("a second remote copy acquired the only slot")

    def test_no_fixed_idle_limit_and_packs_print_progress(self):
        with open(os.path.join(ROOT, "router", "heavy.py")) as stream:
            text = stream.read()
        self.assertNotIn("idle_s=180", text)
        self.assertEqual(text.count("self.copy_in_rsync(cmd)"), 2)
        self.assertEqual(text.count('cmd = [RSYNC, "-W", "--info=progress2", "--timeout="'), 1)

    def test_ship_pack_and_git_history_use_copy_in_rsync_with_progress_and_slot_bounds(self):
        cfg = {"sync": {"copyin_idle_s": 180}, "seeds": {"slot_free_mb": 10, "pack_slot_wait_s": 5}}
        backend = heavy.SSHBackend("m1", {"ssh_host": "m1", "base_dir": "/srv/cr"}, cfg)
        seen = []

        def fake_rsync(cmd):
            seen.append(cmd)
            return subprocess.CompletedProcess(cmd, 0, "", "")

        with mock.patch.object(backend, "copy_in_rsync", side_effect=fake_rsync), \
                mock.patch.object(heavy, "record_copy_in") as recorded, \
                mock.patch.object(heavy, "sync_slot") as slot, \
                mock.patch.object(backend, "add_copy_in_phases") as phases:
            backend.ship_git_history("/tmp/a.pack", "wt1", 2_000_000)
            self.assertEqual(len(seen), 1)
            self.assertIn("--info=progress2", seen[0])
            self.assertIn("test ! -L", " ".join(seen[0]))
            slot.assert_not_called()
            phases.assert_not_called()
            recorded.assert_called_once()

            slot.return_value.__enter__.return_value = None
            slot.return_value.__exit__.return_value = False
            backend._ship_pack("/tmp/b.pack", "/srv/cr/mirrors/incoming", "/srv/cr/mirrors/incoming/j.pack",
                               20.0, heavy.seeds_cfg(cfg), say_label="remote-ref")
            self.assertEqual(len(seen), 2)
            self.assertIn("--info=progress2", seen[1])
            self.assertNotIn("test ! -L", " ".join(seen[1]))
            slot.assert_called_once()
            phases.assert_called_once()
            recorded.assert_called_once()

        failed = subprocess.CompletedProcess(["rsync"], 30, "", "timed out")
        with mock.patch.object(backend, "copy_in_rsync", return_value=failed), \
                mock.patch.object(heavy, "record_copy_in") as recorded:
            with self.assertRaisesRegex(RuntimeError, r"pinned Git history transfer failed \(30\): timed out"):
                backend.ship_git_history("/tmp/c.pack", "wt1", 1000)
            recorded.assert_not_called()

    def test_small_copy_tree_and_files_match_size_and_file_kind_rules(self):
        with tempfile.TemporaryDirectory() as root:
            with open(os.path.join(root, "a.txt"), "wb") as stream:
                stream.write(b"x" * 10)
            os.makedirs(os.path.join(root, ".git"))
            with open(os.path.join(root, ".git", "huge"), "wb") as stream:
                stream.write(b"y" * 100)
            os.symlink("a.txt", os.path.join(root, "link"))
            self.assertTrue(heavy.small_copy_tree(root, limit=10))
            self.assertFalse(heavy.small_copy_tree(root, limit=9))
            self.assertTrue(heavy.small_copy_files(root, ["a.txt", "link", "dir/"], limit=10))
            self.assertFalse(heavy.small_copy_files(root, ["a.txt"], limit=9))
            self.assertFalse(heavy.small_copy_files(root, ["missing.txt"], limit=100))
            fifo = os.path.join(root, "pipe")
            os.mkfifo(fifo)
            self.assertFalse(heavy.small_copy_tree(root, limit=100))
            self.assertFalse(heavy.small_copy_files(root, ["pipe"], limit=100))
            os.unlink(fifo)
            with mock.patch.object(heavy, "SMALL_COPY_MAX_ENTRIES", 1):
                self.assertFalse(heavy.small_copy_tree(root, limit=100))
        self.assertFalse(heavy.small_copy_tree("/nonexistent/small-copy-path"))

    def test_copy_in_rsync_passes_the_current_idle_limit(self):
        backend = mock.Mock(cfg={"sync": {"copyin_idle_s": 180}})
        command = ["rsync"]
        with mock.patch.object(heavy, "load_cfg", return_value={"sync": {"copyin_idle_s": 600}}):
            with mock.patch.object(heavy, "run_rsync_bounded") as run:
                self.assertIs(heavy.SSHBackend.copy_in_rsync(backend, command), run.return_value)
        run.assert_called_once_with(command, text=True, idle_s=600.0)

    def test_limits_are_read_fresh(self):
        with mock.patch.object(heavy, "load_cfg", lambda: {"sync": {"copyin_idle_s": 600, "rsync_io_timeout_s": 600}}):
            self.assertEqual(heavy.copyin_idle({"sync": {"copyin_idle_s": 180}}), 600.0)
            self.assertEqual(heavy.rsync_io_timeout({"sync": {"rsync_io_timeout_s": 120}}), 600)
        with mock.patch.object(heavy, "load_cfg", side_effect=OSError("no config")):
            self.assertEqual(heavy.copyin_idle({"sync": {"copyin_idle_s": 240}}), 240.0)

    def test_a_slow_copy_that_moves_bytes_passes_and_a_silent_one_ends(self):
        moving = [sys.executable, "-c", "import sys,time\nfor i in range(8):\n    print('%d%%' % i, flush=True); time.sleep(0.25)"]
        self.assertEqual(heavy.run_rsync_bounded(moving, text=True, idle_s=1.0).returncode, 0)   # 2 s total > 1 s limit
        silent = [sys.executable, "-c", "import time; time.sleep(3)"]
        self.assertEqual(heavy.run_rsync_bounded(silent, text=True, idle_s=1.0).returncode, 30)


class CopyInPath(unittest.TestCase):
    def test_the_home_host_copies_in_with_plain_rsync(self):
        home = mock.Mock(name="home")
        home.name, home.m = heavy.AGENT_HOME_HOST, {"max_concurrent_copyins": 3}
        self.assertEqual(heavy.SSHBackend.copy_in_rsync_path(home, "/a dir", protect=True),
                         "--rsync-path=test ! -L '/a dir' && mkdir -p '/a dir' && rsync")
        home.remote_command.assert_not_called()


if __name__ == "__main__":
    unittest.main()
