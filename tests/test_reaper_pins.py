"""Black-box pins of the runner reapers, written before their loops share one core. Each pin builds a hostile router
base (old, fresh, live, busy, mounted, locked, linked and unknown entries), runs one reaper dry and for real, and
asserts what it reports and what stays on disk."""
import contextlib
import fcntl
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from collections.abc import Iterator
from typing import Optional
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router", "remote"))
sys.path.insert(0, os.path.join(ROOT, "router"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cleanup
import cr_remote
import installed_runner

OLD = 3 * 86400
JOB = "20000101000000-aaaa"
LIVE = "20000101000000-bbbb"
HELD = "20000101000000-cccc"


def write(path: str, data: bytes = b"x" * 4096) -> str:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as stream:
        stream.write(data)
    return path


def age(path: str, seconds: float) -> str:
    when = time.time() - seconds
    for folder, dirs, files in os.walk(path, topdown=False):
        for name in dirs + files:
            os.utime(os.path.join(folder, name), (when, when), follow_symlinks=False)
    os.utime(path, (when, when), follow_symlinks=False)
    return path


def tree(path: str, seconds: float = OLD) -> str:
    write(os.path.join(path, "payload"))
    return age(path, seconds)


class Base(unittest.TestCase):
    def setUp(self) -> None:
        self.base = os.path.realpath(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.base, ignore_errors=True)
        for name in ("owners", "running", "jobs", "tmp", "trash", "job-caches", "results"):
            os.makedirs(os.path.join(self.base, name))
        self.patch(cr_remote, "BASE", self.base)
        self.mounted = set()
        self.busy = set()
        self.patch(cr_remote, "contains_mount", lambda path: os.path.realpath(path) in self.mounted)
        self.patch(cr_remote, "copy_has_process", lambda path, _=None: os.path.realpath(path) in self.busy)

    def patch(self, target: object, name: str, value: object) -> None:
        patcher = mock.patch.object(target, name, value)
        patcher.start()
        self.addCleanup(patcher.stop)

    def owner(self, job: str, **record: object) -> None:
        with open(cr_remote.storage_path(job), "w") as stream:
            json.dump(dict(record, job=job), stream)

    def running(self, job: str) -> None:
        with open(os.path.join(self.base, "running", job + ".json"), "w") as stream:
            json.dump(dict(job=job, pid=os.getpid()), stream)

    @contextlib.contextmanager
    def locked(self, job: str) -> Iterator[None]:
        with open(cr_remote.storage_path(job) + ".lock", "a") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            yield

    def link(self, path: str, target: str) -> str:
        os.symlink(target, path)
        return path


class Incoming(Base):
    def setUp(self) -> None:
        super().setUp()
        self.incoming = os.path.join(self.base, "mirrors", "incoming")
        self.lsof = {}

    def entry(self, name: str, seconds: float = OLD) -> str:
        return age(write(os.path.join(self.incoming, name), b"pack" * 256), seconds)

    def reap(self, *, dry: bool = False) -> dict[str, object]:
        def run(argv: list[str], **_: object) -> mock.Mock:
            return mock.Mock(returncode=self.lsof.get(os.path.basename(argv[-1]), 1), stdout="", stderr="")
        with mock.patch.object(cr_remote.subprocess, "run", side_effect=run):
            return cr_remote.reap_incoming(86400, dry=dry)

    def test_old_closed_file_goes_and_dry_run_keeps_it(self) -> None:
        path = self.entry("old.pack")
        dry = self.reap(dry=True)
        self.assertTrue(os.path.isfile(path))
        real = self.reap()
        self.assertEqual(dry, real)
        self.assertEqual(real["errors"], [])
        self.assertEqual(real["deleted"], [{"kind": "incoming", "name": "old.pack", "reason": "incoming age",
                                            "gb": 0.0, "bytes": 1024}])
        self.assertFalse(os.path.exists(path))

    def test_fresh_open_active_live_linked_and_folder_entries_stay(self) -> None:
        kept = [self.entry("fresh.pack", 60), self.entry("open.pack"), self.entry(LIVE + "-1.pack"),
                self.entry(HELD + ".pack")]
        self.lsof["open.pack"] = 0
        self.owner(HELD, state="reserved")
        self.running(LIVE)
        target = self.entry("target.pack", 60)
        kept.append(self.link(os.path.join(self.incoming, "link.pack"), target))
        folder = tree(os.path.join(self.incoming, "folder"))
        result = self.reap()
        self.assertEqual(result, {"deleted": [], "errors": []})
        for path in (*kept, target, folder):
            self.assertTrue(os.path.lexists(path), path)

    def test_failed_open_file_check_keeps_the_file_and_reports_it(self) -> None:
        path = self.entry("unknown.pack")
        self.lsof["unknown.pack"] = 2
        result = self.reap()
        self.assertEqual(result["deleted"], [])
        self.assertEqual(len(result["errors"]), 1)
        self.assertIn(path, result["errors"][0])
        self.assertTrue(os.path.isfile(path))

    def test_ended_owner_does_not_hold_the_file(self) -> None:
        path = self.entry(JOB + "-1.pack")
        self.owner(JOB, state="removed", finished_at=time.time() - OLD)
        self.assertEqual([row["name"] for row in self.reap()["deleted"]], [JOB + "-1.pack"])
        self.assertFalse(os.path.exists(path))


class RouterTrash(Base):
    def reap(self, *, dry: bool = False) -> dict[str, object]:
        return cr_remote.reap_router_trash(3600, dry=dry)

    def test_old_trash_goes_and_dry_run_keeps_it(self) -> None:
        first = tree(os.path.join(self.base, "trash", "ci-1"))
        second = tree(os.path.join(self.base, "tmp", "trash-wt-9"))
        dry = self.reap(dry=True)
        self.assertTrue(os.path.isdir(first) and os.path.isdir(second))
        real = self.reap()
        self.assertEqual(dry, real)
        self.assertEqual(real, {"deleted": [
            {"kind": "router-trash", "name": "trash/ci-1", "reason": "router Trash age"},
            {"kind": "router-trash", "name": "tmp/trash-wt-9", "reason": "router Trash age"}], "errors": []})
        self.assertFalse(os.path.exists(first) or os.path.exists(second))

    def test_fresh_mounted_busy_linked_and_file_entries_stay(self) -> None:
        fresh = tree(os.path.join(self.base, "trash", "fresh"), 60)
        mounted = tree(os.path.join(self.base, "trash", "mounted"))
        busy = tree(os.path.join(self.base, "tmp", "trash-busy"))
        self.mounted.add(mounted)
        self.busy.add(busy)
        outside = tree(os.path.join(self.base, "outside"))
        link = self.link(os.path.join(self.base, "trash", "link"), outside)
        stray = age(write(os.path.join(self.base, "trash", "stray")), OLD)
        self.assertEqual(self.reap(), {"deleted": [], "errors": []})
        for path in (fresh, mounted, busy, link, stray, os.path.join(outside, "payload")):
            self.assertTrue(os.path.lexists(path), path)

    def test_linked_trash_root_is_not_followed(self) -> None:
        os.rmdir(os.path.join(self.base, "trash"))
        outside = os.path.join(self.base, "elsewhere")
        tree(os.path.join(outside, "victim"))
        self.link(os.path.join(self.base, "trash"), outside)
        self.assertEqual(self.reap(), {"deleted": [], "errors": []})
        self.assertTrue(os.path.isfile(os.path.join(outside, "victim", "payload")))


class ToolStages(Base):
    def setUp(self) -> None:
        super().setUp()
        self.cache = os.path.join(self.base, "local-agent-cache")
        os.makedirs(self.cache)
        self.patch(cr_remote.os.path, "expanduser", lambda _: self.base)

    def reap(self, *, dry: bool = False) -> dict[str, object]:
        return cr_remote.reap_mac_tool_stages(86400, dry=dry)

    def test_old_stage_goes_with_its_size_and_dry_run_keeps_it(self) -> None:
        stage = tree(os.path.join(self.cache, ".download.OLD123"))
        dry = self.reap(dry=True)
        self.assertTrue(os.path.isdir(stage))
        real = self.reap()
        self.assertEqual(dry, real)
        self.assertEqual([row["path"] for row in real["removed"]], [stage])
        self.assertGreater(real["removed"][0]["bytes"], 0)
        self.assertEqual((real["held"], real["errors"]), ([], []))
        self.assertFalse(os.path.exists(stage))

    def test_busy_unknown_size_and_other_names_stay(self) -> None:
        busy = tree(os.path.join(self.cache, ".tool.BUSY01"))
        unknown = tree(os.path.join(self.cache, ".tool.UNKNOW"))
        other = tree(os.path.join(self.cache, "toolcache"))
        self.busy.add(busy)
        real_size = cr_remote.size_bytes
        with mock.patch.object(cr_remote, "size_bytes",
                               lambda paths, timeout_s=30: None if paths == [unknown] else real_size(paths, timeout_s)):
            result = self.reap()
        self.assertEqual(result["removed"], [])
        for path in (busy, unknown, other):
            self.assertTrue(os.path.isdir(path), path)

    def test_an_install_lock_holds_the_whole_root(self) -> None:
        stage = tree(os.path.join(self.cache, ".tool.LOCKED"))
        os.mkdir(os.path.join(self.cache, ".node-v20.1.0.lock"))
        result = self.reap()
        self.assertEqual((result["removed"], result["held"]), ([], [self.cache]))
        self.assertTrue(os.path.isdir(stage))


class JobTemp(Base):
    def setUp(self) -> None:
        super().setUp()
        self.temp = os.path.join(self.base, "short")
        os.makedirs(self.temp)

    def temp_tree(self, job: str, seconds: float = OLD, marker: Optional[dict[str, object]] = None) -> str:
        path = os.path.join(self.temp, f"heavy-job-tmp-{job}-abc")
        write(os.path.join(path, ".heavy-temp-owner.json"),
              json.dumps(marker or dict(schema=1, job=job)).encode())
        return tree(path, seconds)

    def reap(self, live: tuple[str, ...] = (), *, dry: bool = False) -> dict[str, object]:
        return cr_remote.reap_job_temp(set(live), dry=dry, bases={self.temp})

    def test_old_marked_temp_goes_and_dry_run_keeps_it(self) -> None:
        path = self.temp_tree(JOB)
        dry = self.reap(dry=True)
        self.assertTrue(os.path.isdir(path))
        real = self.reap()
        self.assertEqual(dry, real)
        self.assertEqual((real["errors"], real["kept_busy"]), ([], []))
        self.assertEqual(len(real["deleted"]), 1)
        row = real["deleted"][0]
        self.assertEqual({key: row[key] for key in ("kind", "job", "path", "reason")},
                         {"kind": "heavy-job-temp", "job": JOB, "path": path,
                          "reason": "job temp idle >=24h; no live process"})
        self.assertGreater(row["bytes"], 0)
        self.assertFalse(os.path.exists(path))

    def test_live_fresh_unmarked_and_linked_temp_stays(self) -> None:
        live = self.temp_tree(LIVE)
        fresh = self.temp_tree(JOB, 60)
        forged = self.temp_tree(HELD, marker=dict(schema=1, job=JOB))
        outside = tree(os.path.join(self.base, "outside"))
        link = self.link(os.path.join(self.temp, f"heavy-job-tmp-{JOB}-lnk"), outside)
        result = self.reap(live=[LIVE])
        self.assertEqual(result, {"deleted": [], "errors": [], "kept_busy": []})
        for path in (live, fresh, forged, link, os.path.join(outside, "payload")):
            self.assertTrue(os.path.lexists(path), path)

    def test_busy_and_mounted_temp_is_kept_busy(self) -> None:
        busy = self.temp_tree(JOB)
        mounted = self.temp_tree(HELD)
        self.busy.add(busy)
        self.mounted.add(mounted)
        result = self.reap()
        self.assertEqual(result["deleted"], [])
        self.assertEqual(sorted(result["kept_busy"]), sorted([busy, mounted]))
        self.assertTrue(os.path.isdir(busy) and os.path.isdir(mounted))

    def test_unknown_size_is_an_error_and_the_temp_stays(self) -> None:
        path = self.temp_tree(JOB)
        with mock.patch.object(cr_remote, "size_bytes", return_value=None):
            result = self.reap()
        self.assertEqual(result["deleted"], [])
        self.assertEqual(len(result["errors"]), 1)
        self.assertIn(path, result["errors"][0])
        self.assertTrue(os.path.isdir(path))


class OldJobFolders(Base):
    def folder(self, job: str, seconds: float = OLD, suffix: str = "") -> str:
        return tree(os.path.join(self.base, "jobs", job + suffix), seconds)

    def reap(self, *, dry: bool = False, cwds: tuple[str, ...] = ()) -> dict[str, object]:
        return cr_remote.reap_old_job_folders(12 * 3600, dry=dry, cwds=list(cwds))

    def test_old_folder_goes_and_its_copy_flag_clears(self) -> None:
        path = self.folder(JOB)
        remote = self.folder(HELD, suffix=".remote")
        self.owner(JOB, state="finished", finished_at=time.time() - OLD, outputs_saved=False,
                   copy_outputs_pending=True)
        with mock.patch.object(cr_remote, "pending_copy_blocks_reserve", return_value=False):
            dry = self.reap(dry=True)
            self.assertTrue(os.path.isdir(path))
            real = self.reap()
        self.assertEqual(dry, real)
        self.assertEqual(real["errors"], [])
        self.assertEqual(sorted(row["name"] for row in real["deleted"]), sorted([JOB, HELD + ".remote"]))
        for row in real["deleted"]:
            self.assertEqual((row["kind"], row["reason"]), ("job-folder", "results age"))
            self.assertEqual(row["gb"], round(row["bytes"] / 1e9, 2))
        self.assertFalse(os.path.exists(path) or os.path.exists(remote))
        with open(cr_remote.storage_path(JOB)) as stream:
            self.assertFalse(json.load(stream)["copy_outputs_pending"])

    def test_live_running_cwd_fresh_recent_and_linked_folders_stay(self) -> None:
        live = self.folder(LIVE)
        self.running(LIVE)
        active = self.folder(HELD)
        self.owner(HELD, state="running")
        cwd = self.folder("20000101000000-dddd")
        fresh = self.folder("20000101000000-eeee", 60)
        recent = self.folder("20000101000000-ffff")
        self.owner("20000101000000-ffff", state="removed", finished_at=time.time() - 60)
        alive = self.folder("20000101000000-0000")
        self.owner("20000101000000-0000", state="removed", runner_pid=os.getpid())
        outside = tree(os.path.join(self.base, "outside"))
        link = self.link(os.path.join(self.base, "jobs", "20000101000000-1111"), outside)
        result = self.reap(cwds=[os.path.join(cwd, "sub")])
        self.assertEqual(result, {"deleted": [], "errors": []})
        for path in (live, active, cwd, fresh, recent, alive, link, os.path.join(outside, "payload")):
            self.assertTrue(os.path.lexists(path), path)

    def test_mounted_unknown_size_and_locked_folders_stay(self) -> None:
        mounted = self.folder(JOB)
        self.mounted.add(mounted)
        unknown = self.folder(HELD)
        with mock.patch.object(cr_remote, "size_bytes",
                               lambda paths, _=30: None if paths == [unknown] else 1):
            result = self.reap()
        self.assertEqual(result["deleted"], [])
        self.assertEqual(len(result["errors"]), 2)
        self.assertTrue(any(mounted in error for error in result["errors"]))
        self.assertTrue(any(unknown in error for error in result["errors"]))
        for path in (mounted, unknown):
            self.assertTrue(os.path.isdir(path), path)

    def test_a_folder_whose_owner_is_locked_stays(self) -> None:
        locked = self.folder(LIVE)
        with self.locked(LIVE):
            self.assertEqual(self.reap()["deleted"], [])
        self.assertTrue(os.path.isdir(locked))

    def test_no_process_scan_reaps_nothing(self) -> None:
        path = self.folder(JOB)
        with mock.patch.object(cr_remote, "process_cwds", return_value=None):
            self.assertEqual(cr_remote.reap_old_job_folders(12 * 3600),
                             {"deleted": [], "errors": ["process cwd scan unavailable"]})
        self.assertTrue(os.path.isdir(path))


class MacJobArtifacts(Base):
    RULE = {"cache_h": 24, "results_h": 24}

    def setUp(self) -> None:
        super().setUp()
        self.opened = []
        self.patch(cr_remote, "process_copy_paths", lambda _, **__: list(self.opened))

    def artifacts(self, job: str, state: str = "removed", seconds: float = OLD) -> tuple[str, str]:
        cache = os.path.join(self.base, "job-caches", job)
        os.mkdir(cache)
        proof = write(os.path.join(self.base, "results", job + ".resources.json"), b"{}")
        self.owner(job, state=state, finished_at=time.time() - seconds)
        for path in (cache, proof, cr_remote.storage_path(job)):
            age(path, seconds)
        return cache, proof

    def reap(self, live: tuple[str, ...] = (), *, dry: bool = False) -> dict[str, object]:
        return cr_remote.reap_mac_job_artifacts(self.RULE, set(live), dry=dry)

    def test_ended_job_artifacts_go_and_dry_run_keeps_them(self) -> None:
        cache, proof = self.artifacts(JOB)
        dry = self.reap(dry=True)
        self.assertEqual(dry["removed"], {"job-caches": 1, "results": 1})
        self.assertTrue(os.path.isdir(cache) and os.path.isfile(proof))
        real = self.reap()
        self.assertEqual(real["removed"], {"job-caches": 1, "results": 1, "owners": 1})
        self.assertEqual(real["errors"], [])
        self.assertGreater(real["bytes"], 0)
        self.assertFalse(os.path.exists(cache) or os.path.exists(proof))
        self.assertFalse(os.path.exists(cr_remote.storage_path(JOB)))

    def test_live_active_fresh_open_locked_and_linked_artifacts_stay(self) -> None:
        kept = [*self.artifacts(LIVE), *self.artifacts(HELD, state="running"),
                *self.artifacts("20000101000000-dddd", seconds=60)]
        opened = self.artifacts("20000101000000-eeee")
        self.opened.append(os.path.join(opened[0], "file"))
        self.opened.append(opened[1])
        kept.extend(opened)
        locked = self.artifacts("20000101000000-ffff")
        kept.extend(locked)
        outside = tree(os.path.join(self.base, "outside"))
        kept.append(self.link(os.path.join(self.base, "job-caches", "20000101000000-0000"), outside))
        with self.locked("20000101000000-ffff"):
            result = self.reap(live=[LIVE])
        self.assertEqual(result["removed"], {})
        for path in (*kept, os.path.join(outside, "payload")):
            self.assertTrue(os.path.lexists(path), path)

    def test_mac_result_retention_uses_exact_names_and_keeps_busy_owners(self) -> None:
        def result(job: str, suffix: str, seconds: float = OLD) -> str:
            return age(write(os.path.join(self.base, "results", job + suffix)), seconds)

        expired = [result(JOB, suffix) for suffix in (".git-state.json", ".hygiene-error.json", ".command-timing.json")]
        kept = [result(JOB, suffix) for suffix in ("", ".changed", ".git-state.json.bak", ".custom.json")]
        kept.extend([result(LIVE, ".git-state.json"), result(JOB, ".resources.json", 60)])
        self.owner(HELD, state="removed", finished_at=time.time() - OLD)
        owner = age(cr_remote.storage_path(HELD), OLD)
        opened = result(HELD, ".git-state.json")
        self.opened.append(opened)
        self.assertEqual(self.reap((LIVE,), dry=True)["removed"], {"results": 3})
        self.assertTrue(all(os.path.isfile(path) for path in expired))
        self.assertEqual(self.reap((LIVE,))["removed"], {"results": 3})
        for path in expired:
            self.assertFalse(os.path.exists(path), path)
        for path in [*kept, owner, opened]:
            self.assertTrue(os.path.isfile(path), path)
        self.opened.clear()
        self.assertEqual(self.reap((LIVE,))["removed"], {"results": 1, "owners": 1})


class JobRoots(Base):
    def setUp(self) -> None:
        super().setUp()
        self.roots = os.path.join(self.base, "roots")
        os.makedirs(self.roots)
        self.patch(cr_remote, "LINUX", value=False)

    def root(self, job: str, seconds: float = OLD) -> str:
        return tree(os.path.join(self.roots, "compute-router-job-" + job), seconds)

    def reap(self, live: tuple[str, ...] = (), *, dry: bool = False, cwds: tuple[str, ...] = ()) -> list[dict[str, object]]:
        return cr_remote.reap_job_roots(set(live), dry=dry, bases={self.roots}, cwds=list(cwds))

    def test_ended_idle_root_goes_and_is_logged(self) -> None:
        path = self.root(JOB)
        self.owner(JOB, state="removed")
        dry = self.reap(dry=True)
        self.assertEqual([(row["job"], row["root"]) for row in dry], [(JOB, path)])
        self.assertTrue(os.path.isdir(path))
        real = self.reap()
        self.assertEqual([(row["job"], row["root"]) for row in real], [(JOB, path)])
        self.assertIsInstance(real[0]["gb"], float)
        self.assertFalse(os.path.exists(path))
        with open(os.path.join(self.base, "removed.log")) as stream:
            logged = [json.loads(line) for line in stream]
        self.assertEqual([(row["job"], row["root"]) for row in logged], [(JOB, path)])

    def test_live_unended_fresh_cwd_mounted_and_linked_roots_stay(self) -> None:
        kept = [self.root(LIVE), self.root(HELD)]
        self.owner(LIVE, state="removed")
        self.owner(HELD, state="running")
        kept.append(self.root("20000101000000-dddd"))
        linked = "20000101000000-1111"
        for job in ("20000101000000-eeee", "20000101000000-ffff", "20000101000000-0000", linked):
            self.owner(job, state="removed")
        kept.append(self.root("20000101000000-eeee", 60))
        cwd = self.root("20000101000000-ffff")
        mounted = self.root("20000101000000-0000")
        self.mounted.add(mounted)
        outside = tree(os.path.join(self.base, "outside"))
        kept.extend([cwd, mounted, self.link(os.path.join(self.roots, "compute-router-job-" + linked), outside)])
        self.assertEqual(self.reap(live=[LIVE], cwds=[cwd]), [])
        for path in (*kept, os.path.join(outside, "payload")):
            self.assertTrue(os.path.lexists(path), path)


class CallerReceipts(Base):
    RULE = {"queue_h": 24, "receipt_h": 24}

    def receipt(self, relative: str, seconds: float = OLD) -> str:
        return age(write(os.path.join(self.base, relative), b"{}"), seconds)

    def reap(self, *, dry: bool = False) -> dict[str, object]:
        return cleanup.clean_legacy_caller_receipts(self.base, self.RULE, dry=dry)

    def test_dead_and_old_receipts_go_and_dry_run_keeps_them(self) -> None:
        paths = [self.receipt("queue-state/999999.json"), self.receipt(f"collection-acks/done/{JOB}.json"),
                 self.receipt(f"proof-manifests/{JOB}-reconcile.json")]

        def signal(pid: int, _: int) -> None:
            if pid == 999999:
                raise ProcessLookupError

        with mock.patch.object(cleanup.os, "kill", side_effect=signal):
            dry = self.reap(dry=True)
            self.assertTrue(all(os.path.isfile(path) for path in paths))
            real = self.reap()
        self.assertEqual(dry, real)
        self.assertEqual([(row["kind"], row["name"]) for row in real["deleted"]],
                         [("queue-state", "999999.json"), ("collection-acks/done", JOB + ".json"),
                          ("proof-manifests", JOB + "-reconcile.json")])
        self.assertTrue(all(row["bytes"] >= 0 for row in real["deleted"]))
        self.assertFalse(any(os.path.exists(path) for path in paths))

    def test_live_fresh_linked_and_unknown_receipts_stay(self) -> None:
        kept = [self.receipt(f"queue-state/{os.getpid()}.json"), self.receipt(f"proof-manifests/{JOB}.json", 60),
                self.receipt("proof-manifests/unknown.json"), self.receipt("collection-acks/done/unknown.txt")]
        target = self.receipt("elsewhere.json")
        kept.append(self.link(os.path.join(self.base, "collection-acks", "done", LIVE + ".json"), target))
        self.assertEqual(self.reap()["deleted"], [])
        for path in (*kept, target):
            self.assertTrue(os.path.lexists(path), path)


class ProbeOutputs(Base):
    def probe_run(self, name: str, receipt_seconds: Optional[float] = OLD) -> str:
        run = os.path.join(self.base, "gate-probes", "runs", cleanup.heavy.MINI_HOSTS[0], name * 32)
        os.makedirs(run)
        if receipt_seconds is not None:
            age(write(os.path.join(run, "probe-result.json"), b"{}"), receipt_seconds)
        return run

    def reap(self, *, dry: bool = False) -> dict[str, object]:
        with mock.patch.object(cleanup, "contains_mount", lambda path: os.path.realpath(path) in self.mounted), \
                mock.patch.object(cleanup, "process_copy_paths", return_value=[]):
            return cleanup.clean_legacy_probe_artifacts(self.base, 24, dry=dry)

    def test_closed_output_goes_and_dry_run_keeps_it(self) -> None:
        output = tree(os.path.join(self.probe_run("a"), "d" * 64))
        dry = self.reap(dry=True)
        self.assertTrue(os.path.isdir(output))
        real = self.reap()
        self.assertEqual(dry, real)
        self.assertEqual([(row["kind"], row["path"]) for row in real["deleted"]], [("closed-probe-output", output)])
        self.assertGreater(real["deleted"][0]["bytes"], 0)
        self.assertFalse(os.path.exists(output))

    def test_open_fresh_mounted_unknown_size_and_linked_outputs_stay(self) -> None:
        kept = [tree(os.path.join(self.probe_run("a", None), "d" * 64)), tree(os.path.join(self.probe_run("b", 60), "d" * 64)),
                tree(os.path.join(self.probe_run("c"), "d" * 64), 60)]
        mounted = tree(os.path.join(self.probe_run("e"), "d" * 64))
        self.mounted.add(mounted)
        unknown = tree(os.path.join(self.probe_run("f"), "d" * 64))
        outside = tree(os.path.join(self.base, "outside"))
        link = self.link(os.path.join(self.probe_run("0"), "d" * 64), outside)
        real_size = cleanup.size_bytes
        with mock.patch.object(cleanup, "size_bytes",
                               lambda paths, timeout_s=30: None if paths == [unknown] else real_size(paths, timeout_s)):
            self.assertEqual(self.reap()["deleted"], [])
        for path in (*kept, mounted, unknown, link, os.path.join(outside, "payload")):
            self.assertTrue(os.path.lexists(path), path)


class ProSeeds(Base):
    def setUp(self) -> None:
        super().setUp()
        self.tmp = os.path.join(self.base, "pro", "tmp")
        os.makedirs(self.tmp)
        self.lsof = {}
        self.live_work = set()
        heavy = cleanup.heavy
        self.patch(heavy, "PRO_BASE", os.path.join(self.base, "pro"))
        self.patch(heavy, "_pro_live_copies", lambda: set(self.live_work))
        self.patch(heavy, "_warm_holder", lambda: None)
        self.patch(heavy, "_pid_alive", lambda pid: pid == os.getpid())
        self.patch(cleanup, "contains_mount", lambda path: os.path.realpath(path) in self.mounted)
        real_run = cleanup.subprocess.run

        def run(argv: list[str], **kwargs: object) -> object:
            if argv[0] == "/usr/sbin/lsof":
                return mock.Mock(returncode=self.lsof.get(os.path.basename(argv[-1]), 1), stdout="", stderr="")
            return real_run(argv, **kwargs)

        self.patch(cleanup.subprocess, "run", run)

    def seed(self, name: str, seconds: float = OLD) -> str:
        return tree(os.path.join(self.tmp, name), seconds)

    def test_old_seed_goes_and_dry_run_keeps_it(self) -> None:
        path = self.seed("seed-old-10")
        dry = cleanup.clean_pro_seeds(24, dry=True)
        self.assertTrue(os.path.isdir(path))
        real = cleanup.clean_pro_seeds(24)
        self.assertEqual(dry, real)
        self.assertEqual([(row["kind"], row["path"]) for row in real["deleted"]], [("pro-seed", path)])
        self.assertGreater(real["deleted"][0]["bytes"], 0)
        self.assertEqual(real["errors"], [])
        self.assertFalse(os.path.exists(path))
        self.assertEqual([name for name in os.listdir(self.tmp) if name.startswith("trash-")], [])

    def test_fresh_live_open_mounted_failed_check_and_linked_seeds_stay(self) -> None:
        kept = [self.seed("seed-fresh-10", 60), self.seed(f"seed-live-{os.getpid()}"), self.seed("seed-open-11")]
        self.lsof["seed-open-11"] = 0
        mounted = self.seed("seed-mounted-12")
        self.mounted.add(mounted)
        unknown = self.seed("seed-unknown-13")
        self.lsof["seed-unknown-13"] = 2
        outside = tree(os.path.join(self.base, "outside"))
        link = self.link(os.path.join(self.tmp, "seed-link-14"), outside)
        result = cleanup.clean_pro_seeds(24)
        self.assertEqual(result["deleted"], [])
        self.assertEqual(len(result["errors"]), 2)
        self.assertTrue(any(mounted in error for error in result["errors"]))
        self.assertTrue(any(unknown in error for error in result["errors"]))
        for path in (*kept, mounted, unknown, link, os.path.join(outside, "payload")):
            self.assertTrue(os.path.lexists(path), path)

    def test_live_pro_work_holds_every_seed(self) -> None:
        path = self.seed("seed-old-10")
        self.live_work.add("copy")
        self.assertEqual(cleanup.clean_pro_seeds(24), {"deleted": [], "errors": [], "skipped": "Pro has live work"})
        self.assertTrue(os.path.isdir(path))


class SlotTrees(Base):
    def setUp(self) -> None:
        super().setUp()
        self.source = os.path.join(self.base, "slots", "source")
        self.patch(cleanup, "contains_mount", lambda path: os.path.realpath(path) in self.mounted)
        self.patch(cleanup, "copy_has_process", lambda path, _=None: os.path.realpath(path) in self.busy)
        self.patch(cleanup, "process_copy_paths", lambda _: [])

    def slots(self, count: int) -> list[str]:
        paths = []
        for number in range(count):
            path = tree(os.path.join(self.source, f"slot-{number}"), 1000 * (count - number))
            open(path + ".lock", "a").close()
            paths.append(path)
        return paths

    def test_slots_over_the_cap_go_oldest_first_and_dry_run_keeps_them(self) -> None:
        paths = self.slots(4)
        dry = cleanup.clean_slot_trees(os.path.join(self.base, "slots"), 2, dry=True)
        self.assertTrue(all(os.path.isdir(path) for path in paths))
        real = cleanup.clean_slot_trees(os.path.join(self.base, "slots"), 2)
        self.assertEqual(dry, real)
        self.assertEqual(sorted((row["kind"], row["path"]) for row in real["deleted"]),
                         [("slot-tree", paths[0]), ("slot-tree", paths[1])])
        self.assertTrue(all(row["bytes"] > 0 for row in real["deleted"]))
        self.assertEqual([os.path.isdir(path) for path in paths], [False, False, True, True])
        self.assertTrue(all(os.path.exists(path + ".lock") for path in paths))

    def test_mounted_and_busy_slots_over_the_cap_stay(self) -> None:
        paths = self.slots(3)
        self.mounted.add(paths[0])
        self.busy.add(paths[1])
        result = cleanup.clean_slot_trees(os.path.join(self.base, "slots"), 1)
        self.assertEqual(result["deleted"], [])
        self.assertEqual(len(result["errors"]), 1)
        self.assertIn(paths[0], result["errors"][0])
        self.assertTrue(all(os.path.isdir(path) for path in paths))


class CopyDelete(Base):
    def delete(self, path: str, kind: str, *, dry: bool = False) -> tuple[float, list[str]]:
        errors: list[str] = []
        tools = cr_remote.CleanupTools(lambda _: False, lambda *_: 4096, lambda _: 0.0, cr_remote.rm_tree)
        cleanup_pass = cr_remote.CleanupPass([], errors, {}, dry=dry, claims=set(), now=time.time(), tools=tools)
        freed = cleanup_pass.delete(path, "test", kind)
        return freed, errors

    def test_a_copy_that_became_a_file_stays_and_a_dry_run_plans_the_same(self) -> None:
        path = write(os.path.join(self.base, "wt", "web"))
        self.assertEqual(self.delete(path, "copy", dry=True), (0.0, [f"copy is no longer a folder: {path}"]))
        freed, errors = self.delete(path, "copy")
        self.assertEqual((freed, len(errors)), (0.0, 1))
        self.assertIn(path, errors[0])
        self.assertTrue(os.path.isfile(path))

    def test_a_link_or_a_stray_file_of_another_kind_goes(self) -> None:
        target = write(os.path.join(self.base, "target"))
        os.makedirs(os.path.join(self.base, "wt"), exist_ok=True)
        link = self.link(os.path.join(self.base, "wt", "linked"), target)
        stray = write(os.path.join(self.base, "nmcache", "stray"))
        self.assertEqual(self.delete(link, "copy")[1], [])
        self.assertEqual(self.delete(stray, "nmcache")[1], [])
        self.assertFalse(os.path.lexists(link) or os.path.lexists(stray))
        self.assertTrue(os.path.isfile(target))


class MalformedRecords(Base):
    def test_an_empty_or_null_owner_record_holds_the_job_folder_and_the_pass_goes_on(self) -> None:
        empty = tree(os.path.join(self.base, "jobs", JOB))
        null = tree(os.path.join(self.base, "jobs", LIVE))
        free = tree(os.path.join(self.base, "jobs", HELD))
        with open(cr_remote.storage_path(JOB), "w") as stream:
            stream.write("{}")
        with open(cr_remote.storage_path(LIVE), "w") as stream:
            stream.write("null")
        result = cr_remote.reap_old_job_folders(12 * 3600, cwds=[])
        self.assertEqual([row["name"] for row in result["deleted"]], [HELD])
        self.assertTrue(os.path.isdir(empty) and os.path.isdir(null))
        self.assertFalse(os.path.exists(free))

    def test_an_empty_owner_record_holds_an_incoming_file(self) -> None:
        path = age(write(os.path.join(self.base, "mirrors", "incoming", JOB + "-1.pack")), OLD)
        with open(cr_remote.storage_path(JOB), "w") as stream:
            stream.write("{}")
        with mock.patch.object(cr_remote.subprocess, "run", return_value=mock.Mock(returncode=1, stdout="", stderr="")):
            self.assertEqual(cr_remote.reap_incoming(86400)["deleted"], [])
        self.assertTrue(os.path.isfile(path))

    def test_a_negative_process_group_holds_the_job(self) -> None:
        self.assertTrue(cr_remote.group_alive(-5))
        self.assertFalse(cr_remote.group_alive(0))

    def test_a_linked_copy_keeps_its_dependency_cache_for_the_extra_pass(self) -> None:
        target = os.path.join(self.base, "elsewhere")
        write(os.path.join(target, "node_modules", ".heavy-hash"), b"a" * 20)
        os.makedirs(os.path.join(self.base, "wt"))
        self.link(os.path.join(self.base, "wt", "linked"), target)
        self.assertEqual(cr_remote.nm_hashes_in_use(), set())
        self.assertEqual(cr_remote.nm_hashes_in_use(links=True), {"a" * 20})

    def test_a_missing_lsof_is_reported_and_the_file_stays(self) -> None:
        path = age(write(os.path.join(self.base, "mirrors", "incoming", "old.pack")), OLD)
        with mock.patch.object(cr_remote, "LSOF", os.path.join(self.base, "no-lsof")):
            result = cr_remote.reap_incoming(86400)
        self.assertEqual(result["deleted"], [])
        self.assertEqual(len(result["errors"]), 1)
        self.assertIn(path, result["errors"][0])
        self.assertTrue(os.path.isfile(path))


class OwnerRecords(Base):
    def setUp(self) -> None:
        super().setUp()
        self.roots = os.path.join(self.base, "roots")
        os.makedirs(self.roots)
        self.patch(cr_remote, "JOB_ROOT_BASE", self.roots)
        self.patch(cr_remote, "cache_maintenance", lambda _: [])
        self.calls: list[tuple[str, bool, frozenset[str]]] = []

    def record(self, job: str, seconds: float, **fields: object) -> str:
        self.owner(job, root=cr_remote.job_root(job), **fields)
        return age(cr_remote.storage_path(job), seconds)

    def retire(self, job: str, *_: object, evict: bool = False, disks: Optional[set[str]] = None) -> dict[str, object]:
        self.calls.append((job, evict, frozenset(disks or ())))
        root = cr_remote.job_root(job)
        return {"job": job, "action": "removed", "paths": [root, os.path.join(self.base, "jobs", job)]}

    def maintain(self, *, dry: bool = False, need: float = 0, budgets: tuple[float, float] = (40, 40)) -> dict[str, object]:
        statvfs = mock.Mock(f_bavail=50, f_blocks=100, f_frsize=1 << 30)
        with mock.patch.object(cr_remote, "retire_storage", self.retire), \
                mock.patch.object(cr_remote.os, "statvfs", return_value=statvfs):
            return cr_remote.maintain_storage(dry, 24 * 3600, 0.10, need, 0, *budgets)

    def test_ended_records_go_only_when_old_and_without_artifacts(self) -> None:
        gone = [self.record(JOB, 2 * 86400, state="removed"), self.record(LIVE, 3 * 3600, state="reserved"),
                self.record("20000101000000-dddd", 3 * 3600, state="cancelled")]
        kept = [self.record(HELD, 2 * 86400, state="removed"), self.record("20000101000000-eeee", 3600, state="reserved"),
                self.record("20000101000000-ffff", 3 * 3600, state="cancelled"),
                self.record("20000101000000-0000", 3600 * 20, state="removed")]
        tree(os.path.join(self.base, "jobs", HELD))
        tree(cr_remote.job_root("20000101000000-ffff"))
        self.maintain(dry=True)
        self.assertTrue(all(os.path.exists(path) for path in gone + kept))
        self.maintain()
        self.assertEqual([os.path.exists(path) for path in gone], [False] * 3)
        self.assertEqual([os.path.exists(path) for path in kept], [True] * 4)
        self.assertEqual([call for call in self.calls if call[1]], [])

    def test_need_and_budget_evict_finished_jobs_oldest_and_saved_first(self) -> None:
        now = time.time()
        sizes = {"root": 1 << 30, "cache": 0, "outputs": 1 << 30}
        self.record(JOB, 60, state="finished", finished_at=now - 100, sizes=sizes)
        self.record(LIVE, 60, state="finished", finished_at=now - 900, sizes=sizes)
        self.record(HELD, 60, state="finished", finished_at=now - 50, outputs_saved=True, sizes=sizes)
        self.record("20000101000000-dddd", 60, state="running", sizes=sizes)
        self.maintain(need=5)
        evicted = [call for call in self.calls if call[1]]
        self.assertEqual([call[0] for call in evicted], [HELD, LIVE, JOB, HELD, LIVE, JOB])
        self.assertTrue(all(call[2] == {"internal"} for call in evicted))
        self.assertEqual([call[0] for call in self.calls if not call[1]], [HELD, LIVE, JOB, "20000101000000-dddd"])
        self.calls.clear()
        self.maintain(budgets=(1, 100))
        evicted = [call for call in self.calls if call[1]]
        self.assertEqual(evicted, [(job, True, frozenset({"internal"})) for job in (HELD, LIVE, JOB)])


class InstalledRunner(unittest.TestCase):
    """The single-file runner heavy installs (no cleanup_pass.py beside it) runs every reaper of a host cleanup."""

    def setUp(self) -> None:
        self.base = os.path.realpath(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.base, ignore_errors=True)
        for name in ("bin", "wt", "tmp", "trash", "running", "owners", "jobs", "mirrors/incoming"):
            os.makedirs(os.path.join(self.base, name))
        installed_runner.install(os.path.join(self.base, "bin", "cr_remote.py"))

    def cleanup(self, *, dry: bool) -> dict[str, list[dict[str, object]]]:
        request = {"dry": dry, "idle_h": 0, "min_free_gb": 0, "reap_e2e": False, "reap_orphans": False,
                   "reap_job_roots": False, "reap_docker_stale": False, "reap_nmcache": False, "purge_trash": False,
                   "reap_job_temp": False, "router_trash_h": 1, "incoming_max_h": 1, "results_max_h": 1,
                   "job_artifact_retention": {"cache_h": 1, "results_h": 1}}
        done = subprocess.run([sys.executable, os.path.join(self.base, "bin", "cr_remote.py"), "cleanup"],
                              input=json.dumps(request), capture_output=True, text=True, timeout=300,
                              env=dict(os.environ, CR_REMOTE_BASE=self.base))
        self.assertEqual(done.returncode, 0, done.stderr)
        return json.loads(done.stdout.strip().splitlines()[-1])

    def test_the_installed_runner_reaps_alone_and_a_dry_run_plans_the_same(self) -> None:
        self.assertEqual(os.listdir(os.path.join(self.base, "bin")), ["cr_remote.py"])
        old = [tree(os.path.join(self.base, "trash", "ci-1")), tree(os.path.join(self.base, "jobs", JOB)),
               age(write(os.path.join(self.base, "mirrors", "incoming", "old.pack")), OLD)]
        fresh = tree(os.path.join(self.base, "trash", "fresh"), 60)
        dry = self.cleanup(dry=True)
        self.assertTrue(all(os.path.lexists(path) for path in old))
        real = self.cleanup(dry=False)
        planned = sorted((row["kind"], row["name"]) for row in dry["deleted"])
        self.assertEqual(sorted((row["kind"], row["name"]) for row in real["deleted"]), planned)
        for kind, name in planned:
            self.assertFalse(os.path.lexists(os.path.join(self.base, {"router-trash": "", "job-folder": "jobs",
                                                                      "incoming": "mirrors/incoming"}[kind], name)))
        self.assertIn(("router-trash", "trash/ci-1"), planned)
        self.assertTrue(os.path.isdir(fresh))
        self.assertFalse(any("is not defined" in error for error in real["errors"]), real["errors"])


if __name__ == "__main__":
    unittest.main()
