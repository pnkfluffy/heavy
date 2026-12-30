"""Retire completed jobs on all platforms without spending the cleanup budget on missing roots."""
import fcntl
import io
import json
import os
import shutil
import sys
import tempfile
import time
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
sys.path.insert(0, os.path.join(ROOT, "router", "remote"))
import cr_remote  # noqa: E402
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


def make_root(base, job, age_s, files=("tmp/a.txt",)):
    root = os.path.join(base, "compute-router-job-" + job)
    for f in files:
        os.makedirs(os.path.dirname(os.path.join(root, f)), exist_ok=True)
        open(os.path.join(root, f), "w").write("x")
    old = time.time() - age_s
    for dirpath, dirnames, filenames in os.walk(root):
        for name in filenames + dirnames:
            os.utime(os.path.join(dirpath, name), (old, old))
        os.utime(dirpath, (old, old))
    return root


class Reaper(unittest.TestCase):
    def setUp(self):
        self.base = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, self.base, True)
        self.router = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, self.router, True)
        p = mock.patch.object(cr_remote, "BASE", self.router); p.start(); self.addCleanup(p.stop)
        os.makedirs(os.path.join(self.router, "owners"))

    def ended(self, *jobs):
        for job in jobs:
            with open(os.path.join(self.router, "owners", job + ".json"), "w") as stream:
                json.dump({"job": job, "state": "finished"}, stream)

    def test_only_idle_roots_of_no_live_job_without_a_process_go(self):
        idle = make_root(self.base, "20260101132858-eafa", 7200)
        live = make_root(self.base, "20260101065616-796a", 7200)
        fresh = make_root(self.base, "20260101072844-d5ef", 60)
        busy = make_root(self.base, "20260101120716-06b5", 7200)
        other = os.path.join(self.base, "not-a-root"); os.makedirs(other)
        self.ended("20260101132858-eafa", "20260101065616-796a", "20260101072844-d5ef", "20260101120716-06b5")
        got = cr_remote.reap_job_roots({"20260101065616-796a"}, now=time.time(), bases={self.base},
                                       cwds=[os.path.join(busy, "tmp")])
        self.assertEqual([r["job"] for r in got], ["20260101132858-eafa"])
        self.assertFalse(os.path.exists(idle))
        for keep in (live, fresh, busy, other):
            self.assertTrue(os.path.exists(keep), keep)
        lines = [json.loads(l) for l in open(os.path.join(self.router, "removed.log"))]
        self.assertEqual(lines[0]["job"], "20260101132858-eafa")

    def test_dry_run_and_failed_lsof_remove_nothing(self):
        idle = make_root(self.base, "20260101132858-eafa", 7200)
        self.ended("20260101132858-eafa")
        self.assertEqual(len(cr_remote.reap_job_roots(set(), dry=True, bases={self.base}, cwds=[])), 1)
        self.assertTrue(os.path.exists(idle))
        with mock.patch.object(cr_remote, "process_cwds", lambda: None):
            self.assertEqual(cr_remote.reap_job_roots(set(), bases={self.base}), [])
        self.assertTrue(os.path.exists(idle))

    def test_a_recent_file_deep_in_tmp_keeps_the_root(self):
        root = make_root(self.base, "20260101132858-eafa", 7200, files=("tmp/x/y.txt",))
        os.utime(os.path.join(root, "tmp", "x"), None)                     # changed now, two levels down
        self.assertEqual(cr_remote.reap_job_roots(set(), bases={self.base}, cwds=[]), [])

    def test_linux_reaper_keeps_live_compact_roots_and_removes_idle_ones(self):
        live_job, idle_job = "20260101065616-796a", "20260101132858-eafa"
        self.ended(live_job, idle_job)
        with mock.patch.object(cr_remote, "JOB_ROOT_BASE", self.base), mock.patch.object(cr_remote, "LINUX", True), \
                mock.patch.object(cr_remote, "contains_mount", lambda path: False):
            for job in (live_job, idle_job):
                folder = make_root(self.base, job, 7200, files=("tmp/a.txt", cr_remote.JOB_ROOT_OWNER))
                with open(os.path.join(folder, cr_remote.JOB_ROOT_OWNER), "w") as stream:
                    stream.write(job + "\n")         # begin_storage writes the job id into a cj- root
                os.utime(os.path.join(folder, cr_remote.JOB_ROOT_OWNER), (time.time() - 7200,) * 2)
                os.rename(folder, cr_remote.job_root(job))
            got = cr_remote.reap_job_roots({live_job}, bases={self.base}, cwds=[])
            self.assertEqual([row["job"] for row in got], [idle_job])
            self.assertTrue(os.path.isdir(cr_remote.job_root(live_job)))


class FinishOnEveryOS(unittest.TestCase):
    def test_finish_storage_empties_on_macos_too(self):
        base = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, base, True)
        job = "20260101132341-7256"
        with mock.patch.object(cr_remote, "JOB_ROOT_BASE", base), mock.patch.object(cr_remote, "LINUX", False), \
                mock.patch.object(cr_remote, "save_storage", lambda r: None), \
                mock.patch.object(cr_remote, "contains_mount", lambda path: False):
            root = cr_remote.job_root(job)
            os.makedirs(os.path.join(root, "tmp", "proof"))
            open(os.path.join(root, "tmp", "proof", "big"), "w").write("x")
            cr_remote.finish_storage({"job": job, "root": root})
            self.assertEqual(os.listdir(os.path.join(root, "tmp")), [])


class RetirePassSkipsRemoved(unittest.TestCase):
    def test_removed_records_do_not_use_the_budget(self):
        base = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, base, True)
        for sub in ("owners", "jobs"):
            os.makedirs(os.path.join(base, sub))
        for i in range(300):
            job = "20260112%06d-r%03d" % (150000 + i, i)
            json.dump({"job": job, "state": "removed"}, open(os.path.join(base, "owners", job + ".json"), "w"))
        due = "20260101083426-3ac7"
        json.dump({"job": due, "state": "finished", "outputs_saved": True, "finished_at": time.time() - 3600},
                  open(os.path.join(base, "owners", due + ".json"), "w"))
        seen = []
        with mock.patch.object(cr_remote, "BASE", base), \
                mock.patch.object(cr_remote, "retire_storage", lambda job, *a, **k: seen.append(job) or {"job": job, "action": "x"}), \
                mock.patch.object(cr_remote, "cache_maintenance", lambda dry: []):
            cr_remote.maintain_storage()
        self.assertEqual(seen, [due])


class MacArtifacts(unittest.TestCase):
    def test_finish_removes_private_npm_and_keeps_shared_dependency_cache(self):
        with tempfile.TemporaryDirectory() as base, mock.patch.object(cr_remote, "BASE", base):
            job = "20260101215451-39d7"
            cache = os.path.join(base, "job-caches", job)
            shared = os.path.join(base, "nmcache")
            os.makedirs(cache)
            os.mkdir(shared)
            os.mkdir(os.path.join(base, "owners"))
            info = os.lstat(cache)
            record = dict(job=job, state="running", private_npm=dict(path=cache, device=info.st_dev, inode=info.st_ino))
            with mock.patch.object(cr_remote, "contains_mount", return_value=False), \
                    mock.patch.object(cr_remote, "process_copy_paths", return_value=[]), \
                    mock.patch.object(cr_remote, "copy_has_process", return_value=True):
                self.assertFalse(cr_remote.remove_private_mac_npm(record))
            self.assertTrue(os.path.isdir(cache))

            def completed_job(context):
                lease = open(cr_remote.storage_path(job) + ".lock", "a")
                context.update(storage=record, storage_lease=lease)
                fcntl.flock(lease, fcntl.LOCK_SH)
                cr_remote.finish_storage(record)
                self.assertTrue(os.path.isdir(cache))

            with mock.patch.object(cr_remote, "LINUX", False), \
                    mock.patch.object(cr_remote, "run_job", side_effect=completed_job), \
                    mock.patch.object(cr_remote, "contains_mount", return_value=False), \
                    mock.patch.object(cr_remote, "process_copy_paths", return_value=[]), \
                    mock.patch.object(cr_remote, "copy_has_process", return_value=False):
                cr_remote.cmd_run()
            self.assertFalse(os.path.exists(cache))
            self.assertTrue(os.path.isdir(shared))

    def test_expires_terminal_artifacts_and_preserves_active_or_unknown_data(self):
        with tempfile.TemporaryDirectory() as base, mock.patch.object(cr_remote, "BASE", base), \
                mock.patch.object(cr_remote, "JOB_ROOT_BASE", base):
            for sub in ("job-caches", "results", "owners", "jobs"):
                os.mkdir(os.path.join(base, sub))
            now = time.time()
            ended, live, held = ("20260111150000-" + suffix for suffix in ("aaaa", "bbbb", "cccc"))
            for job, state in ((ended, "removed"), (live, "running"), (held, "removed")):
                cache = os.path.join(base, "job-caches", job)
                os.mkdir(cache)
                if job == held:
                    with open(os.path.join(cache, "unknown"), "w") as stream:
                        stream.write("not identified as a private npm cache")
                proof = os.path.join(base, "results", job + ".resources.json")
                with open(proof, "w") as stream:
                    stream.write("{}")
                owner = cr_remote.storage_path(job)
                with open(owner, "w") as stream:
                    json.dump(dict(job=job, state=state, finished_at=now - 8 * 86400), stream)
                for path in (cache, proof, owner):
                    os.utime(path, (now - 8 * 86400, now - 8 * 86400))
            with open(os.path.join(base, "results", "custom-proof"), "w") as stream:
                stream.write("keep")
            rule = dict(cache_h=24, results_h=168)
            with mock.patch.object(cr_remote, "process_copy_paths", return_value=[]):
                dry = cr_remote.reap_mac_job_artifacts(rule, set(), dry=True, now=now)
                self.assertTrue(os.path.exists(cr_remote.storage_path(ended)))
                actual = cr_remote.reap_mac_job_artifacts(rule, set(), now=now)
            self.assertEqual(dry["removed"], {"job-caches": 1, "results": 2})
            self.assertEqual(actual["removed"], {"job-caches": 1, "results": 2, "owners": 1})
            self.assertFalse(os.path.exists(cr_remote.storage_path(ended)))
            self.assertTrue(os.path.exists(cr_remote.storage_path(live)))
            self.assertTrue(os.path.exists(cr_remote.storage_path(held)))
            self.assertTrue(os.path.exists(os.path.join(base, "results", "custom-proof")))


class MacNodeReleasesStay(unittest.TestCase):
    def test_mac_cleanup_keeps_an_old_unpinned_unleased_release(self):
        with tempfile.TemporaryDirectory() as directory:
            base = os.path.realpath(directory)
            release = os.path.join(base, "node", "v20.20.2")
            os.makedirs(os.path.join(release, "bin"))
            with open(os.path.join(release, "bin", "node"), "w") as stream:
                stream.write("cache-only runtime")
            lease = os.path.join(base, "node", ".v20.20.2.lease")
            open(lease, "w").close()
            old = time.time() - 30 * 86400
            for path in (lease, os.path.join(release, "bin", "node"), os.path.join(release, "bin"), release):
                os.utime(path, (old, old))
            request = {"dry": False, "idle_h": 24, "min_free_gb": 0, "reap_e2e": False, "reap_orphans": False,
                       "reap_job_roots": False, "reap_docker_stale": False, "reap_job_temp": False,
                       "purge_trash": False, "router_trash_h": 1,
                       "node_runtime_retention": {"idle_h": 168, "keep": ["22.23.4", "26.13.0"]}}
            with mock.patch.object(cr_remote, "BASE", base), mock.patch.object(cr_remote, "LINUX", False), \
                 mock.patch.object(cr_remote, "running_jobs", return_value=[]), \
                 mock.patch.object(cr_remote, "contains_mount", return_value=False), \
                 mock.patch.object(cr_remote, "copy_has_process", return_value=False), \
                 mock.patch.object(sys, "stdout", new_callable=io.StringIO) as stdout:
                cr_remote.cmd_cleanup(request)
            result = json.loads(stdout.getvalue().strip().splitlines()[-1])
            self.assertTrue(os.path.isfile(os.path.join(release, "bin", "node")), result)


class MacToolStages(unittest.TestCase):
    def test_old_stages_are_reaped_with_locked_mounted_and_unrelated_entries_kept(self):
        with tempfile.TemporaryDirectory() as directory:
            base = os.path.realpath(directory)
            cache = os.path.join(base, "local-agent-cache")
            toolchain = os.path.join(base, cr_remote.SITE["runner_pool"]["toolchain_dir"])
            os.makedirs(cache)
            os.makedirs(toolchain)
            folders = [
                os.path.join(cache, ".download.OLD123"), os.path.join(cache, ".tool.MOUNT1"),
                os.path.join(cache, ".tool.FRESH1"), os.path.join(cache, "toolcache"),
                os.path.join(toolchain, ".stage.LOCKED"),
            ]
            now = time.time()
            for index, path in enumerate(folders):
                os.mkdir(path)
                if index != 2:
                    os.utime(path, (now - 90000, now - 90000))
            os.mkdir(os.path.join(toolchain, ".install-lock"))
            link = os.path.join(cache, ".tool.LINK01")
            os.symlink(folders[3], link)
            with mock.patch.object(cr_remote, "BASE", base), \
                 mock.patch.object(cr_remote.os.path, "expanduser", return_value=base), \
                 mock.patch.object(cr_remote, "contains_mount", side_effect=lambda path: path == folders[1]), \
                 mock.patch.object(cr_remote, "copy_has_process", return_value=False):
                dry = cr_remote.reap_mac_tool_stages(86400, dry=True, now=now)
                self.assertTrue(os.path.exists(folders[0]))
                actual = cr_remote.reap_mac_tool_stages(86400, now=now)
            self.assertEqual(actual, dry)
            self.assertEqual([row["path"] for row in actual["removed"]], [folders[0]])
            self.assertEqual(actual["held"], [toolchain])
            self.assertFalse(os.path.exists(folders[0]))
            for path in (*folders[1:], link):
                self.assertTrue(os.path.exists(path))


class MacAuditLogs(unittest.TestCase):
    def test_rotation_keeps_the_previous_stream_and_never_rotates_a_leased_log(self):
        with tempfile.TemporaryDirectory() as base:
            overlay = os.path.join(base, "overlay.jsonl")
            containment = os.path.join(base, "job-containment.jsonl")
            removed = os.path.join(base, "removed.log")
            with mock.patch.object(cr_remote, "BASE", base), \
                 mock.patch.object(cr_remote, "OVERLAY_LOG", overlay), \
                 mock.patch.object(cr_remote, "CONTAIN_LOG", containment), \
                 mock.patch.object(cr_remote, "LINUX", False), \
                 mock.patch.object(cr_remote, "contains_mount", return_value=False), \
                 mock.patch.object(cr_remote, "process_copy_paths", return_value=[]):
                for path in (overlay, containment):
                    with cr_remote.router_log_stream(path) as stream:
                        stream.write("first event\n")
                with cr_remote.router_log_stream(removed) as held:
                    held.write("busy event\n")
                    held.flush()
                    result = cr_remote.rotate_mac_audit_logs(5)
                    self.assertEqual([row["name"] for row in result["rotated"]],
                                     ["overlay.jsonl", "job-containment.jsonl"])
                    self.assertTrue(os.path.isfile(removed))
                self.assertTrue(os.path.isfile(containment + ".1"))
                with cr_remote.router_log_stream(overlay) as stream:
                    stream.write("next event\n")
                with open(overlay + ".1") as archive, open(overlay) as current:
                    self.assertEqual(archive.read(), "first event\n")
                    self.assertEqual(current.read(), "next event\n")


class MacNativeTemp(unittest.TestCase):
    def test_only_idle_native_job_temp_with_a_dead_owner_is_removed(self):
        with tempfile.TemporaryDirectory() as directory:
            base = os.path.realpath(directory)
            native = os.path.join(base, "native-jobs")
            os.mkdir(native)
            os.mkdir(os.path.join(base, "owners"))
            stale, alive, reserved = ("20260111150000-" + suffix for suffix in ("aaaa", "bbbb", "cccc"))
            paths = [os.path.join(native, "ovl-%s-1-%d" % (job, pid))
                     for job, pid in ((stale, 11), (alive, 12), (reserved, 13))]
            old = time.time() - 90000
            for path in paths:
                os.mkdir(path)
                os.utime(path, (old, old))
            with mock.patch.object(cr_remote, "BASE", base), \
                 mock.patch.object(cr_remote, "native_job_temp_root", return_value=native), \
                 mock.patch.object(cr_remote, "pid_alive", side_effect=lambda pid: pid == 12), \
                 mock.patch.object(cr_remote, "contains_mount", return_value=False), \
                 mock.patch.object(cr_remote, "copy_has_process", return_value=False):
                cr_remote.save_storage(dict(job=reserved, state="reserved", wt_name="ovl-" + reserved))
                plan = cr_remote.reap_job_temp(set(), dry=True, bases=set(), native_host=T("{mini3}"))
                self.assertTrue(os.path.isdir(paths[0]))
                self.assertEqual(plan, cr_remote.reap_job_temp(set(), bases=set(), native_host=T("{mini3}")))
            self.assertEqual([row["path"] for row in plan["deleted"]], paths[:1])
            self.assertFalse(os.path.exists(paths[0]))
            self.assertTrue(all(os.path.isdir(path) for path in paths[1:]))

    def test_native_fixture_retention_requires_its_shape_idle_age_and_no_holder(self):
        with tempfile.TemporaryDirectory() as directory:
            base = os.path.realpath(directory)
            now = time.time()
            layouts = {
                "journeys-head-OLD123": ("git-GIT123/.git/", "archive-ARC123/"),
                "save-errors-OLD123": ("worker.json", "home/", "out/entry.js"),
                "ci-evidence-OLD123": ("verify-local/", "pairing-ui/reproduction.json"),
                "ci-kit-compound-OLD123": ("repo/.git/", "repo/src/a.ts", "remote.git/HEAD"),
                "heavy-fixture-OLD123": (".git/", "test/example.test.ts", "state"),
                "publish-git-OLD123": ("origin/.git/", "checkout/.git/"),
                "publish-step-OLD123": ("run.sh", "output"),
                "feature-switches-OLD123": ("scripts/feature-switches-legacy.txt", "src/example.ts"),
                "tooling-timeout-step-OLD123": ("scenario.json", "npm"),
                "tooling-timeout-classifier-OLD123": ("result.json",),
                "ci-evidence-FRESH1": ("verify-local/", "pairing-ui/reproduction.json"),
                "ci-evidence-OPEN01": ("verify-local/", "pairing-ui/reproduction.json"),
                "ci-evidence-MOUNT1": ("verify-local/", "pairing-ui/reproduction.json"),
                "ci-evidence-OTHER1": ("unknown-output",),
                "journeys-head-LOCKED": ("git-GIT123/.git/index.lock", "archive-ARC123/"),
            }
            for name, markers in layouts.items():
                root = os.path.join(base, name)
                for relative in markers:
                    path = os.path.join(root, relative)
                    if relative.endswith("/"):
                        os.makedirs(path)
                    else:
                        os.makedirs(os.path.dirname(path), exist_ok=True)
                        with open(path, "w") as stream:
                            stream.write("fixture")
                old = now - (25 if "FRESH" in name else 49) * 3600
                for path, dirs, files in os.walk(root, topdown=False):
                    for file in files:
                        os.utime(os.path.join(path, file), (old, old))
                    os.utime(path, (old, old))
            link = os.path.join(base, "ci-evidence-LINK01")
            os.symlink(os.path.join(base, "ci-evidence-OTHER1"), link)
            with mock.patch.object(cr_remote, "native_job_temp_root", return_value=os.path.join(base, "jobs")), \
                 mock.patch.object(cr_remote, "copy_has_process", side_effect=lambda path: path.endswith("OPEN01")), \
                 mock.patch.object(cr_remote, "contains_mount", side_effect=lambda path: path.endswith("MOUNT1")):
                with mock.patch.object(cr_remote, "NATIVE_FIXTURE_CHECKS_PER_SWEEP", 2):
                    limited = cr_remote.reap_job_temp(set(), dry=True, now=now, bases=set(), native_host=T("{mini3}"))
                self.assertEqual(len(limited["deleted"]) + len(limited["kept_busy"]), 2)
                plan = cr_remote.reap_job_temp(set(), dry=True, now=now, bases=set(), native_host=T("{mini3}"))
                self.assertTrue(all(os.path.isdir(os.path.join(base, name)) for name in layouts))
                actual = cr_remote.reap_job_temp(set(), now=now, bases=set(), native_host=T("{mini3}"))
            self.assertEqual(plan, actual)
            expired = {name for name in layouts if name.endswith("OLD123")}
            self.assertEqual({os.path.basename(row["path"]) for row in actual["deleted"]}, expired)
            self.assertTrue(os.path.islink(link))
            self.assertTrue(all(os.path.isdir(os.path.join(base, name)) for name in set(layouts) - expired))


if __name__ == "__main__":
    unittest.main()
