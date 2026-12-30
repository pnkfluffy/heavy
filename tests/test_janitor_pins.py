"""Black-box pins of the host cleanup passes, written before their duplicated delete and pass-lock code is shared.
Each pin runs the installed runner (cr_remote.py cleanup) or a cleanup.py pass script on a temporary base and
asserts the deletion records, what stays on disk, and the answer while another cleanup holds the pass lock."""
import fcntl
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cleanup
import installed_runner

OPTS = {"wt_idle_h": 0, "wt_min_idle_s": 1800, "nm_cap_gb": 8}
REQUEST = {"idle_h": 0, "wt_min_idle_s": 1800, "min_free_gb": 1000000, "reap_e2e": False, "reap_orphans": False,
           "reap_job_roots": False, "reap_docker_stale": False, "reap_nmcache": False, "purge_trash": False}
BUSY = "host cleanup already running"


class LocalBackend:
    def __init__(self, base):
        self.base, self.name, self.host = base, "test", ""
        self.runner_path = os.path.join(base, "bin", "cr_remote.py")
        self.cfg = {"machines": {"test": {"cleanup_wt_idle_cap_gib": 0}}}

    def ssh_base(self):
        return ["/bin/sh", "-c", "exec /usr/bin/python3 -", "sh"]


class CleanupPasses(unittest.TestCase):
    def setUp(self):
        self.base = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.base)
        for name in ("bin", "wt", "tmp", "running", "owners"):
            os.makedirs(os.path.join(self.base, name))
        installed_runner.install(os.path.join(self.base, "bin", "cr_remote.py"))

    def copy(self, name, seconds=7200):
        path = os.path.join(self.base, "wt", name)
        os.makedirs(os.path.join(path, ".heavy"))
        for rel, data in (("payload", b"x" * 8192), (".heavy/source", b"/source/" + name.encode()),
                          (".heavy/last_used", b"1")):
            with open(os.path.join(path, rel), "wb") as stream:
                stream.write(data)
        when = time.time() - seconds
        for folder, _, files in os.walk(path, topdown=False):
            for one in files:
                os.utime(os.path.join(folder, one), (when, when))
            os.utime(folder, (when, when))
        return path

    def runner(self, request):
        done = subprocess.run([sys.executable, os.path.join(self.base, "bin", "cr_remote.py"), "cleanup"],
                              input=json.dumps(request), capture_output=True, text=True, timeout=60)
        self.assertEqual(done.returncode, 0, done.stderr)
        return json.loads(done.stdout.strip().splitlines()[-1])

    def assert_copy_row(self, row, name):
        self.assertEqual((row["kind"], row["name"]), ("copy", name))
        self.assertIsInstance(row["reason"], str)
        self.assertGreater(row["bytes"], 0)
        self.assertEqual(row["gb"], round(row["bytes"] / 1e9, 2))

    def test_extra_pass_deletes_an_idle_copy(self):
        path = self.copy("old")
        result = cleanup.extra_pass(LocalBackend(self.base), False, set(), OPTS, set())
        self.assertEqual(len(result["deleted"]), 1, result)
        self.assert_copy_row(result["deleted"][0], "old")
        self.assertEqual(set(result["deleted"][0]) - {"kind", "name", "reason", "gb", "bytes"}, {"idle_h"})
        self.assertFalse(os.path.exists(path))

    def test_extra_pass_dry_run_lists_and_keeps(self):
        path = self.copy("old")
        result = cleanup.extra_pass(LocalBackend(self.base), True, set(), OPTS, set())
        self.assertEqual([row["name"] for row in result["deleted"]], ["old"], result)
        self.assertTrue(os.path.isdir(path))

    def test_runner_deletes_a_gone_copy(self):
        path = self.copy("gone-copy")
        result = self.runner(dict(REQUEST, dry=False, gone=["gone-copy"]))
        rows = [row for row in result["deleted"] if row["kind"] == "copy"]
        self.assertEqual(len(rows), 1, result)
        self.assert_copy_row(rows[0], "gone-copy")
        self.assertTrue(rows[0]["reason"].startswith("source worktree gone"), rows[0])
        self.assertFalse(os.path.exists(path))

    def test_runner_dry_run_lists_and_keeps(self):
        path = self.copy("gone-copy")
        result = self.runner(dict(REQUEST, dry=True, gone=["gone-copy"]))
        self.assertEqual([row["name"] for row in result["deleted"] if row["kind"] == "copy"], ["gone-copy"])
        self.assertTrue(os.path.isdir(path))

    def test_a_copy_swapped_for_a_folder_link_is_kept(self):
        sys.path.insert(0, os.path.join(self.base, "bin"))
        self.addCleanup(sys.path.remove, os.path.join(self.base, "bin"))
        import cr_remote
        target = os.path.join(self.base, "elsewhere")
        os.makedirs(target)
        link = os.path.join(self.base, "wt", "swapped")
        os.symlink(target, link)
        out = {"deleted": [], "errors": []}
        tools = cr_remote.CleanupTools(cr_remote.contains_mount, lambda paths, timeout: 4096, cr_remote.du_gb, cr_remote.rm_tree)
        with mock.patch.object(cr_remote, "BASE", self.base):
            cr_remote.CleanupPass(out["deleted"], out["errors"], {}, False, set(), time.time(), tools).delete(link, "idle", "copy")
        self.assertEqual(out["deleted"], [])
        self.assertTrue(os.path.islink(link) and os.path.isdir(target))

    def test_every_pass_skips_while_another_holds_the_pass_lock(self):
        path = self.copy("old")
        with open(os.path.join(self.base, "tmp", ".cleanup-pass.lock"), "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            runner = self.runner(dict(REQUEST, dry=False, gone=["old"]))
            extra = cleanup.extra_pass(LocalBackend(self.base), False, set(), OPTS, set())
        self.assertEqual((runner["skipped"], runner["deleted"]), (BUSY, []))
        self.assertEqual(set(runner), {"host", "skipped", "deleted"})
        self.assertEqual(extra, {"deleted": [], "errors": [BUSY]})
        self.assertTrue(os.path.isdir(path))


if __name__ == "__main__":
    unittest.main()
