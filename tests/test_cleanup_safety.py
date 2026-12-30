"""Cleanup never removes a release, copy, job root or slot that a live process still uses."""
import contextlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "router"))
import cleanup
import history_expiry
import release_cleanup
from remote import cr_remote

CLIENT = """
import sys
sys.dont_write_bytecode = True
sys.path.insert(0, sys.argv[1])
import heavy
print("ready", flush=True)
sys.stdin.readline()
import ssh_transport
print("imported", ssh_transport.__name__, flush=True)
"""


def age(path, seconds):
    when = time.time() - seconds
    for folder, dirs, files in os.walk(path):
        for name in dirs + files:
            os.utime(os.path.join(folder, name), (when, when), follow_symlinks=False)
    os.utime(path, (when, when), follow_symlinks=False)


def stop(process):
    if process.poll() is None:
        process.kill()
    process.communicate()


class Folder(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.tmp = Path(folder.name)


class MacJobFiles(Folder):
    def test_only_router_bytecode_and_old_configured_runner_logs(self) -> None:
        home = self.tmp.resolve() / "home"
        cache = home / "Library/Caches/com.apple.python"
        copies = cache / str(home).lstrip("/") / "compute-router.noindex"
        short = cache / "tmp/cr-1234abcd"
        job = cache / "private/var/folders/aa/user/T/compute-router-job-20260101140246-5eb9"
        runner = self.tmp.resolve() / "runner"
        diag = runner / "_diag"
        old = diag / "Worker_20261115-174807-utc.log"
        recent = diag / "Runner_20261115-174807-utc.log"
        now = 1800000000
        remove = [copies / "wt/module.pyc", short / "sub/task.pyc", job / "lib.pyc", old]
        keep = [copies / "wt/notes", copies / "wt/new.pyc", cache / "tmp/cr-personal/me.pyc", cache / "other/app.pyc",
                job.parent / "compute-router-job-personal/file.pyc", runner / ".runner", recent,
                diag / "personal.log", home / "_diag" / old.name]
        for path in remove + keep:
            path.parent.mkdir(parents=True, exist_ok=True)
            _ = path.write_bytes(b"data")
            os.utime(path, (now - 8 * 86400, now - 8 * 86400))
        os.utime(copies / "wt/new.pyc", (now - 86400, now - 86400))
        os.utime(recent, (now - 7 * 86400, now - 7 * 86400))
        (copies / "outside").symlink_to(cache / "other")
        (short / "link.pyc").symlink_to(keep[0])
        (cache / "tmp/cr-12345678").symlink_to(cache / "other")
        for dry in (True, False):
            sweep = cr_remote.CleanupPass([], [], {}, dry, set(), now, cr_remote.CLEANUP_TOOLS)
            sweep.mac_bytecode(str(home), "/private/var/folders/aa/user/T")
            sweep.mac_runner_logs(str(runner / "tmp/jobs"))
            self.assertEqual({row["path"] for row in sweep.deleted}, {str(p) for p in (copies, short, job, old)})
            self.assertTrue(all(row["bytes"] == 4 and row["reason"] for row in sweep.deleted))
            for path in remove:
                self.assertEqual(path.exists(), dry, path)
            for path in keep:
                self.assertEqual(path.read_bytes(), b"data")
            self.assertTrue((short / "link.pyc").is_symlink())


class MacMaintenance(Folder):
    def test_low_disk_trim_during_jobs_is_rate_limited_even_after_failure(self):
        home = self.tmp.resolve()
        disk = home / "datadisk"
        disk.touch()
        now = time.time()
        space = mock.Mock(f_bavail=30 * 10**9, f_frsize=1)
        req = {"docker_role": True, "trim_below_gb": 30}
        sweep = cr_remote.CleanupPass([], [], req, True, set(), now, cr_remote.CLEANUP_TOOLS)
        ok = subprocess.CompletedProcess([], 0, "/mnt/lima-colima: 4 KiB (4096 bytes) trimmed")
        failed = subprocess.CompletedProcess([], 1, "", "failed")
        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.multiple(cr_remote, BASE=str(home), LINUX=False))
            stack.enter_context(mock.patch.object(sys, "platform", "darwin"))
            stack.enter_context(mock.patch.object(cr_remote.os.path, "expanduser", return_value=str(disk)))
            stack.enter_context(mock.patch.object(cr_remote.os, "statvfs", return_value=space))
            stack.enter_context(mock.patch.object(cr_remote, "running_jobs", return_value=[{"job": "active"}]))
            prune = stack.enter_context(mock.patch.object(cr_remote, "weekly_mac_docker"))
            clock = stack.enter_context(mock.patch.object(time, "time", return_value=now))
            run = stack.enter_context(mock.patch.object(cr_remote.subprocess, "run", side_effect=[failed, ok]))
            self.assertEqual(cr_remote.mac_maintenance(sweep)["fstrim"]["status"], "skipped")
            # Projected free space after removing all eligible copies.
            space.f_bavail = 28_677_738_496
            output = io.StringIO()
            with mock.patch.multiple(cr_remote, BUNDLED=False, TREES_DIR=str(home / "trees"),
                                     OVERLAY_DIR=str(home / "overlay")), \
                 mock.patch.object(cr_remote, "process_copy_paths", return_value=[]), \
                 mock.patch.object(cr_remote, "claimed_copies", return_value=set()), \
                 contextlib.redirect_stdout(output):
                cr_remote.cmd_cleanup(dict(req, dry=True, mac_maintenance=True, reap_job_roots=False,
                                           reap_job_temp=False, reap_orphans=False, reap_job_scopes=False))
            result = json.loads(output.getvalue())
            self.assertEqual(result["errors"], [])
            event = result["mac_maintenance"]["fstrim"]
            self.assertEqual((event["trigger"], event["status"]), ("low-disk", "dry-run"))
            self.assertFalse(list(home.glob("fstrim-*")))
            run.assert_not_called()
            sweep.dry = False
            self.assertEqual(cr_remote.mac_maintenance(sweep)["fstrim"]["status"], "error")
            self.assertFalse((home / "fstrim-last").exists())
            clock.return_value = now + 6 * 3600 - 1
            self.assertNotIn("fstrim", cr_remote.mac_maintenance(sweep))
            clock.return_value += 1
            self.assertEqual(cr_remote.mac_maintenance(sweep)["fstrim"]["trimmed_bytes"], 4096)
            self.assertNotIn("fstrim", cr_remote.mac_maintenance(sweep))
            clock.return_value += 6 * 3600
            sweep.dry = True
            self.assertEqual(cr_remote.mac_maintenance(sweep)["fstrim"]["trigger"], "low-disk")
            req["trim_below_gb"] = 20
            self.assertNotIn("fstrim", cr_remote.mac_maintenance(sweep))
            self.assertEqual(run.call_count, 2)
            prune.assert_not_called()

    def test_weekly_trim_only_after_idle_recheck_and_success(self):
        home = self.tmp.resolve()
        gate = home / "gate"
        for root in (home, gate):
            for folder in ("running", "owners", "jobs"):
                (root / folder).mkdir(parents=True)
        disk = home / "datadisk"
        disk.touch()
        stamp = home / "fstrim-last"
        req = {"docker_role": True, "storage_bases": [str(gate)]}
        now = time.time()
        sweep = cr_remote.CleanupPass([], [], req, True, set(), now, cr_remote.CLEANUP_TOOLS)
        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.multiple(cr_remote, BASE=str(home), LINUX=False))
            stack.enter_context(mock.patch.object(sys, "platform", "darwin"))
            stack.enter_context(mock.patch.object(cr_remote.pwd, "getpwuid", return_value=mock.Mock(pw_dir=str(home))))
            stack.enter_context(mock.patch.object(cr_remote.os.path, "expanduser", return_value=str(disk)))
            stack.enter_context(mock.patch.object(cr_remote.os, "statvfs", return_value=mock.Mock(f_bavail=30, f_frsize=10**9)))
            stack.enter_context(mock.patch.object(cr_remote, "df_available", return_value=4096))
            stack.enter_context(mock.patch.object(cr_remote.subprocess, "check_output", return_value="/tmp"))
            run = stack.enter_context(mock.patch.object(cr_remote.subprocess, "run"))
            self.assertEqual(cr_remote.mac_maintenance(sweep)["fstrim"]["status"], "dry-run")
            self.assertFalse(list(home.glob("fstrim-last*")))
            sweep.dry = False
            owner = gate / "owners/job.json"
            owner.write_text(json.dumps(dict(job="job", state="reserved")))
            self.assertIn("skipped", cr_remote.mac_maintenance(sweep))
            owner.write_text(json.dumps(dict(job="job", state="finished", copy_outputs_pending=True)))
            lease = gate / "jobs/job.remote/lease"
            lease.parent.mkdir()
            lease.touch()
            self.assertIn("skipped", cr_remote.mac_maintenance(sweep))
            os.utime(lease, (1, 1))
            run.assert_not_called()
            job = home / "running/late.json"
            def arrive(*_args, **_kwargs):
                job.write_text("{}")
                return {"skipped": "already pruned this week"}
            with mock.patch.object(cr_remote, "weekly_mac_docker", side_effect=arrive):
                self.assertEqual(cr_remote.mac_maintenance(sweep)["fstrim"]["status"], "skipped")
            self.assertEqual(run.call_count, 0)
            self.assertFalse(stamp.exists())
            job.rename(home / "ended")
            ok = subprocess.CompletedProcess([], 0, "/mnt/lima-colima: 2 GiB (2147483648 bytes) trimmed")
            run.side_effect = [subprocess.CompletedProcess([], 1, "", "failed"), ok]
            self.assertEqual(cr_remote.mac_maintenance(sweep)["fstrim"]["status"], "error")
            self.assertFalse(stamp.exists())
            trimmed = cr_remote.mac_maintenance(sweep)["fstrim"]
            self.assertEqual((trimmed["status"], trimmed["trimmed_bytes"]), ("ok", 2**31))
            self.assertEqual(run.call_args.args[0], ["colima", "ssh", "--", "sudo", "-n", "fstrim", "-v", "/mnt/lima-colima"])
            last = float(stamp.read_text())
            with mock.patch.object(time, "time", return_value=last + 7 * 86400 - 1):
                self.assertNotIn("fstrim", cr_remote.mac_maintenance(sweep))
            with mock.patch.object(time, "time", return_value=last + 7 * 86400):
                self.assertEqual(cr_remote.maybe_fstrim(True, dry=True)["status"], "dry-run")
            self.assertEqual(run.call_count, 2)

    def test_low_disk_trim_completes_when_colima_startup_exceeds_ten_seconds(self):
        home = self.tmp.resolve()
        disk = home / "datadisk"
        disk.touch()
        now = time.time()
        space = mock.Mock(f_bavail=20 * 10**9, f_frsize=1)
        req = {"docker_role": True, "trim_below_gb": 30}
        sweep = cr_remote.CleanupPass([], [], req, False, set(), now, cr_remote.CLEANUP_TOOLS)
        slow_warning = "2026-12-28 09:06:48.239 system_profiler[1:2] Timed out waiting for the Activation Lock Capable check\n"
        state = {"running": True, "mode": "ok"}
        seen = []

        def slow_colima(argv, **kwargs):
            timeout = kwargs.get("timeout")
            seen.append((list(argv), timeout))
            # Simulate a Mac where every colima CLI invocation stalls ~10.5 s in system_profiler.
            if argv and argv[0] == "colima" and (timeout is None or timeout <= 10.5):
                raise subprocess.TimeoutExpired(argv, timeout)
            if argv[:2] == ["colima", "status"]:
                if state["running"]:
                    return subprocess.CompletedProcess(argv, 0, "", slow_warning + 'level=info msg="colima is running"\n')
                return subprocess.CompletedProcess(argv, 1, "", slow_warning + 'level=fatal msg="colima is not running"\n')
            if argv[:2] == ["colima", "ssh"]:
                if not state["running"]:
                    return subprocess.CompletedProcess(argv, 1, "", slow_warning + 'level=fatal msg="colima not running"\n')
                if state["mode"] == "timeout":
                    raise subprocess.TimeoutExpired(argv, timeout)
                if state["mode"] == "fail":
                    return subprocess.CompletedProcess(argv, 1, "", slow_warning + "fstrim: discard failed\n")
                return subprocess.CompletedProcess(
                    argv, 0, "/mnt/lima-colima: 3.6 GiB (3865470566 bytes) trimmed\n", slow_warning
                )
            raise AssertionError("unexpected command: %r" % (argv,))

        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.multiple(cr_remote, BASE=str(home), LINUX=False))
            stack.enter_context(mock.patch.object(sys, "platform", "darwin"))
            stack.enter_context(mock.patch.object(cr_remote.os.path, "expanduser", return_value=str(disk)))
            stack.enter_context(mock.patch.object(cr_remote.os, "statvfs", return_value=space))
            stack.enter_context(mock.patch.object(cr_remote, "running_jobs", return_value=[{"job": "active"}]))
            prune = stack.enter_context(mock.patch.object(cr_remote, "weekly_mac_docker"))
            clock = stack.enter_context(mock.patch.object(time, "time", return_value=now))
            stack.enter_context(mock.patch.object(cr_remote.subprocess, "run", side_effect=slow_colima))

            event = cr_remote.mac_maintenance(sweep)["fstrim"]
            self.assertEqual(event["status"], "ok", event)
            self.assertEqual(event["trigger"], "low-disk")
            self.assertEqual(event["trimmed_bytes"], 3865470566)
            self.assertTrue((home / "fstrim-last").exists())
            self.assertEqual(seen, [(["colima", "ssh", "--", "sudo", "-n", "fstrim", "-v", "/mnt/lima-colima"], 120)])

            # Stopped VM reports skipped without starting Colima and still consumes the 6-hour window.
            clock.return_value = now + 6 * 3600
            state["running"] = False
            stopped = cr_remote.mac_maintenance(sweep)["fstrim"]
            self.assertEqual(stopped["status"], "skipped")
            self.assertIn("colima is not running", stopped["error"])
            self.assertEqual(float((home / "fstrim-last").read_text()), now)
            self.assertNotIn("fstrim", cr_remote.mac_maintenance(sweep))
            self.assertFalse(any(argv[:2] == ["colima", "start"] for argv, _ in seen))

            # A real fstrim error or timeout still fails cleanly in bounded time.
            clock.return_value = now + 12 * 3600
            state.update(running=True, mode="fail")
            failed = cr_remote.mac_maintenance(sweep)["fstrim"]
            self.assertEqual(failed["status"], "error")
            self.assertIn("fstrim exited 1", failed["error"])

            clock.return_value = now + 18 * 3600
            state["mode"] = "timeout"
            timed_out = cr_remote.mac_maintenance(sweep)["fstrim"]
            self.assertEqual(timed_out["status"], "error")
            self.assertIn("timed out after 120 seconds", timed_out["error"])
            prune.assert_not_called()

    def test_slack_fstrim_limit_pause_stopped_timeout_budget_and_wrong_numbers(self):
        home = self.tmp.resolve()
        disk = home / "datadisk"
        disk.touch()
        fake_bin = home / "fake-bin"
        fake_bin.mkdir()
        sudo_log = home / "sudo-called"
        (fake_bin / "sudo").write_text("#!/bin/sh\necho \"$*\" >> \"%s\"\necho '/mnt/lima-colima: 7.5 GiB (8000000000 bytes) trimmed'\n" % sudo_log)
        (fake_bin / "sudo").chmod(0o755)
        df_bin = fake_bin / "df"
        now = 1_800_000_000.0
        space = mock.Mock(f_bavail=60 * 10**9, f_frsize=1)
        req = {"docker_role": True, "trim_below_gb": 30, "trim_slack_gb": 5}
        sweep = cr_remote.CleanupPass([], [], req, False, set(), now, cr_remote.CLEANUP_TOOLS)
        disk_st = {"alloc": 10 * 10**9, "logical": 32 * 10**9}
        orig_stat = os.stat
        orig_run = subprocess.run
        real_sh = "/bin/sh"
        seen_timeouts = []

        def fake_stat(path, *args, **kwargs):
            if os.fspath(path) == str(disk):
                return mock.Mock(st_blocks=disk_st["alloc"] // 512, st_size=disk_st["logical"])
            return orig_stat(path, *args, **kwargs)

        def set_df(body):
            df_bin.write_text("#!/bin/sh\n" + body + "\n")
            df_bin.chmod(0o755)

        def run_real_guest(argv, **kwargs):
            seen_timeouts.append(kwargs.get("timeout"))
            self.assertEqual(argv[:4], ["colima", "ssh", "--", "sh"])
            env = dict(os.environ, PATH=str(fake_bin) + ":" + os.environ.get("PATH", "/usr/bin:/bin"))
            return orig_run([real_sh, "-c", argv[5]], stdin=subprocess.DEVNULL, capture_output=True, text=True, env=env, timeout=10)

        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.multiple(cr_remote, BASE=str(home), LINUX=False))
            stack.enter_context(mock.patch.object(sys, "platform", "darwin"))
            stack.enter_context(mock.patch.object(cr_remote.os.path, "expanduser", return_value=str(disk)))
            stack.enter_context(mock.patch.object(cr_remote.os, "stat", side_effect=fake_stat))
            stack.enter_context(mock.patch.object(cr_remote.os, "statvfs", return_value=space))
            stack.enter_context(mock.patch.object(cr_remote, "running_jobs", return_value=[{"job": "active"}]))
            clock = stack.enter_context(mock.patch.object(time, "time", return_value=now))
            run_mock = stack.enter_context(mock.patch.object(cr_remote.subprocess, "run", side_effect=run_real_guest))

            # 1. Slack under limit (10 GB alloc - 7 GiB used = ~2.5 GB < 5 GB): no trim, sudo never called.
            (home / "fstrim-last").write_text(repr(now - 2 * 86400) + "\n")
            set_df("printf 'Filesystem 1024-blocks Used Available Capacity Mounted on\\n/dev/vdb1 30000000 7340032 21000000 25%% /mnt/lima-colima\\n'")
            self.assertNotIn("fstrim", cr_remote.mac_maintenance(sweep))
            self.assertFalse(sudo_log.exists())
            self.assertEqual(seen_timeouts[-1], cr_remote.SLACK_FSTRIM_TIMEOUT_S)

            # 2. Wrong / implausible guest numbers: sudo NEVER called, clear skipped log line.
            disk_st["alloc"] = 20 * 10**9
            bad_cases = [
                "exit 1",
                "printf 'Filesystem 1024-blocks Used Available Capacity Mounted on\\n/dev/vda1 30000000 1000000 28000000 4%% /\\n'",
                "printf 'Filesystem 1024-blocks Used Available Capacity Mounted on\\n/dev/vdb1 30000000 0 29000000 0%% /mnt/lima-colima\\n'",
                "printf 'Filesystem 1024-blocks Used Available Capacity Mounted on\\n/dev/vdb1 10000000 12000000 0 100%% /mnt/lima-colima\\n'",
                "printf 'Filesystem 1024-blocks Used Available Capacity Mounted on\\n/dev/vdb1 10000000 6000000 5000000 60%% /mnt/lima-colima\\n'",
                "printf 'Filesystem 1024-blocks Used Available Capacity Mounted on\\n/dev/vdb1 100000000 1000000 90000000 1%% /mnt/lima-colima\\n'",
            ]
            for df_body in bad_cases:
                set_df(df_body)
                ev = cr_remote.mac_maintenance(sweep)["fstrim"]
                self.assertEqual((ev["trigger"], ev["status"]), ("untrimmed", "skipped"), ev)
                self.assertIn("implausible guest disk numbers", ev["error"])
                self.assertFalse(sudo_log.exists(), df_body)

            # 3. Slack over limit while jobs active (20 GB alloc - 10 GiB used = ~9.26 GB >= 5 GB): trims online.
            set_df("printf 'Filesystem 1024-blocks Used Available Capacity Mounted on\\n/dev/vdb1 30000000 10485760 18000000 35%% /mnt/lima-colima\\n'")
            ok_ev = cr_remote.mac_maintenance(sweep)["fstrim"]
            self.assertEqual((ok_ev["trigger"], ok_ev["status"], ok_ev["trimmed_bytes"]), ("untrimmed", "ok", 8_000_000_000))
            self.assertGreaterEqual(ok_ev["slack_bytes"], 5 * 10**9)
            self.assertEqual(ok_ev["guest_used_bytes"], 10485760 * 1024)
            self.assertTrue(sudo_log.exists())

            # 4. 6-hour pause: skipped without SSH until 6 h elapsed.
            calls_before = run_mock.call_count
            clock.return_value = now + 6 * 3600 - 1
            self.assertNotIn("fstrim", cr_remote.mac_maintenance(sweep))
            self.assertEqual(run_mock.call_count, calls_before)

            # 5. Colima stopped: skipped without recording a 6-hour backoff stamp.
            clock.return_value = now + 6 * 3600
            run_mock.side_effect = [subprocess.CompletedProcess([], 1, "", "level=fatal msg=\"colima is not running\"\n")]
            stopped = cr_remote.mac_maintenance(sweep)["fstrim"]
            self.assertEqual(stopped["status"], "skipped")
            self.assertIn("colima is not running", stopped["error"])

            # 6. SSH hangs: hits hard 30 s timeout, logs error, records 6-hour backoff stamp, never raises.
            run_mock.side_effect = [subprocess.TimeoutExpired(["colima", "ssh"], 30)]
            hung = cr_remote.mac_maintenance(sweep)["fstrim"]
            self.assertEqual(hung["status"], "error")
            self.assertIn("timed out after 30s", hung["error"])
            clock.return_value += 60
            self.assertNotIn("fstrim", cr_remote.mac_maintenance(sweep))

            # 7. Remaining time budget respected: < 5 s skips without SSH; tight budget caps ssh timeout.
            clock.return_value = now + 12 * 3600
            sweep.deadline = time.monotonic() + 2
            calls_before = run_mock.call_count
            budget_skip = cr_remote.mac_maintenance(sweep)["fstrim"]
            self.assertEqual(budget_skip["status"], "skipped")
            self.assertIn("time budget", budget_skip["error"])
            self.assertEqual(run_mock.call_count, calls_before)

            sweep.deadline = time.monotonic() + 12
            seen_timeouts.clear()
            run_mock.side_effect = run_real_guest
            cr_remote.mac_maintenance(sweep)
            self.assertLessEqual(seen_timeouts[-1], 12)

    def test_running_low_disk_trim_does_not_block_job_start(self):
        home = self.tmp.resolve()
        base = home / "compute-router.noindex"
        disk = home / "datadisk"
        disk.touch()
        header = dict(job_id="gate", wt_name="gate", argv=["true"], rel_cwd=".", manifest_len=0,
                      owned_storage=True, preland=True, services=["db"])
        cleanup_req = dict(dry=False, mac_maintenance=True, docker_role=True, trim_below_gb=30,
                           reap_job_roots=False, reap_job_temp=False, reap_orphans=False,
                           reap_job_scopes=False, purge_trash=False, reap_e2e=False, reap_nmcache=False)
        started, release, registered = threading.Event(), threading.Event(), threading.Event()

        def slow_trim(argv, **kwargs):
            self.assertEqual(argv[:2], ["colima", "ssh"])
            started.set()
            release.wait(8)
            return subprocess.CompletedProcess(argv, 0, "/mnt/lima-colima: 4 KiB (4096 bytes) trimmed\n", "")

        def stop_after_registration(_header):
            registered.set()
            raise SystemExit(0)

        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.multiple(cr_remote, BASE=str(base), LINUX=False, BUNDLED=False,
                                                    TREES_DIR=str(base / "trees"), OVERLAY_DIR=str(base / "overlay")))
            stack.enter_context(mock.patch.object(sys, "platform", "darwin"))
            cr_remote.ensure_dirs()
            stack.enter_context(mock.patch.object(cr_remote.os.path, "expanduser", return_value=str(disk)))
            stack.enter_context(mock.patch.object(cr_remote.os, "statvfs", return_value=mock.Mock(f_bavail=20 * 10**9, f_frsize=1)))
            stack.enter_context(mock.patch.object(cr_remote, "process_copy_paths", return_value=[]))
            stack.enter_context(mock.patch.object(cr_remote, "claimed_copies", return_value=set()))
            stack.enter_context(mock.patch.object(cr_remote, "running_jobs", return_value=[{"job": "other"}]))
            stack.enter_context(mock.patch.object(cr_remote.subprocess, "run", side_effect=slow_trim))
            stack.enter_context(mock.patch.object(cr_remote, "begin_storage", side_effect=stop_after_registration))
            cleaner_out = io.StringIO()
            stdin = mock.Mock(read=mock.Mock(return_value=json.dumps(cleanup_req)),
                              buffer=io.BytesIO(json.dumps(header).encode()))
            stack.enter_context(mock.patch.object(sys, "stdin", stdin))
            def run_cleaner():
                with contextlib.redirect_stdout(cleaner_out):
                    cr_remote.cmd_cleanup_serialized()
            cleaner = threading.Thread(target=run_cleaner)
            job = threading.Thread(target=cr_remote.cmd_run)
            cleaner.start()
            try:
                self.assertTrue(started.wait(2))
                before = time.monotonic()
                job.start()
                self.assertTrue(registered.wait(2))
                elapsed = time.monotonic() - before
                self.assertLess(elapsed, 2)
                self.assertTrue(cleaner.is_alive())
                self.assertTrue((base / "running/gate.json").is_file())
            finally:
                release.set()
                cleaner.join(5)
                if job.ident:
                    job.join(5)
            self.assertFalse(cleaner.is_alive())
            result = json.loads(cleaner_out.getvalue())
            self.assertEqual(result["mac_maintenance"]["fstrim"]["status"], "ok")

    def test_gate_registers_within_two_seconds_during_maintenance(self):
        home = self.tmp.resolve()
        base = home / "compute-router.noindex"
        header = dict(job_id="gate", wt_name="gate", argv=["true"], rel_cwd=".", manifest_len=0,
                      owned_storage=True, preland=True, services=["db"])
        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.multiple(cr_remote, BASE=str(base), LINUX=False))
            stack.enter_context(mock.patch.object(cr_remote.pwd, "getpwuid", return_value=mock.Mock(pw_dir=str(home))))
            stack.enter_context(mock.patch.object(cr_remote.subprocess, "check_output", return_value="/tmp"))
            stack.enter_context(mock.patch.object(cr_remote, "df_available", return_value=100))
            cr_remote.ensure_dirs()
            endpoint = home / ".colima/default/docker.sock"
            endpoint.parent.mkdir(parents=True)
            endpoint.touch()
            stack.enter_context(mock.patch.object(cr_remote.stat, "S_ISSOCK", return_value=True))
            for phase in ("mac_bytecode", "builder_prune"):
                with self.subTest(phase=phase), contextlib.ExitStack() as case:
                    started, release, registered = threading.Event(), threading.Event(), threading.Event()
                    sweep = cr_remote.CleanupPass([], [], {}, False, set(), time.time(), cr_remote.CLEANUP_TOOLS)
                    def pause(*args):
                        started.set()
                        release.wait(8)
                        return {}
                    def engine(_socket, method, path, *_filters):
                        return pause() if method == "POST" and path == "/build/prune" else {}
                    def stop_after_registration(_header):
                        registered.set()
                        raise SystemExit(0)
                    case.enter_context(mock.patch.object(sweep, "mac_runner_logs"))
                    case.enter_context(mock.patch.object(sweep, "mac_bytecode", side_effect=pause if phase == "mac_bytecode" else None))
                    docker = case.enter_context(mock.patch.object(cr_remote, "mac_docker", side_effect=engine))
                    case.enter_context(mock.patch.object(cr_remote, "begin_storage", side_effect=stop_after_registration))
                    case.enter_context(mock.patch.object(sys, "stdin", mock.Mock(buffer=io.BytesIO(json.dumps(header).encode()))))
                    cleaner = threading.Thread(target=cr_remote.mac_maintenance, args=(sweep,))
                    job = threading.Thread(target=cr_remote.cmd_run)
                    cleaner.start()
                    try:
                        self.assertTrue(started.wait(2))
                        before = time.monotonic()
                        job.start()
                        self.assertTrue(registered.wait(2), phase)
                        elapsed = time.monotonic() - before
                        self.assertLess(elapsed, 2)
                        print("Gate registration during %s: %.6f s" % (phase, elapsed))
                        self.assertTrue(cleaner.is_alive())
                        self.assertTrue((base / "running/gate.json").is_file())
                    finally:
                        release.set()
                        cleaner.join(5)
                        if job.ident:
                            job.join(5)
                    self.assertFalse(cleaner.is_alive())
                    posts = [call.args[2] for call in docker.call_args_list if call.args[1] == "POST"]
                    self.assertEqual(posts, [] if phase == "mac_bytecode" else ["/build/prune"])
                    (base / "running/gate.json").rename(base / ("registered-" + phase))

    def test_idle_weekly_docker_prune_preserves_tags_and_volumes(self):
        home = self.tmp.resolve()
        (home / "Library/Caches").mkdir(parents=True)
        (home / "compute-router.noindex").mkdir()
        (home / "running").mkdir()
        endpoint = home / ".colima/default/docker.sock"
        endpoint.parent.mkdir(parents=True)
        now = time.time()
        calls = []
        tagged = home / "tagged"
        volume = home / "volume"
        for path in (tagged, volume, home / "dangling", home / "old"):
            path.write_text("keep")
        def engine(sock, method, path, filters=None):
            self.assertEqual(sock, str(endpoint))
            if method == "GET":
                if path == "/version":
                    return {}
                if path == "/images/json":
                    self.assertEqual(filters, {"dangling": ["true"]})
                    return [{"Id": "tagged", "RepoTags": ["me:v1"]}, {"Id": "dangling", "Size": 90}]
                self.assertEqual(path, "/system/df?type=build-cache")
                return {"BuildCache": [dict(ID=name, Size=50, InUse=busy, LastUsedAt=used)
                                       for name, busy, used in (("old", False, "2020-01-01T00:00:00Z"),
                                                               ("busy", True, "2020-01-01T00:00:00Z"),
                                                               ("new", False, "2099-01-01T00:00:00Z"))]}
            calls.append((method, path, filters))
            if path == "/images/prune" and filters == {"dangling": ["true"]}:
                (home / "dangling").unlink()
            elif path == "/build/prune" and filters == {"until": ["168h"]}:
                (home / "old").unlink()
            else:
                self.fail("unsafe Docker request")
        runner = home / "runner-local"
        other = home / "runner-other"
        for folder in (runner, other):
            (folder / "_diag").mkdir(parents=True)
            (folder / ".runner").touch()
            log = folder / "_diag/Runner_20261115-174807-utc.log"
            log.write_text("log")
            os.utime(log, (1, 1))
        req = {"native_temp_host": "local"}
        sweep = cr_remote.CleanupPass([], [], req, True, set(), now, cr_remote.CLEANUP_TOOLS)
        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.object(cr_remote, "BASE", str(home)))
            site = {"batch_runner_hosts": ["local", "other"], "batch_runner_jobs": str(home / "runner-%s/tmp/jobs")}
            stack.enter_context(mock.patch.object(cr_remote, "SITE", site))
            stack.enter_context(mock.patch.object(cr_remote, "LINUX", False))
            stack.enter_context(mock.patch.object(cr_remote.pwd, "getpwuid", return_value=mock.Mock(pw_dir=str(home))))
            stack.enter_context(mock.patch.object(cr_remote, "mac_docker", side_effect=engine))
            stack.enter_context(mock.patch.object(cr_remote, "claimed_copies", return_value=set()))
            jobs = stack.enter_context(mock.patch.object(cr_remote, "running_jobs", return_value=[{"job": "active"}]))
            stack.enter_context(mock.patch.object(cr_remote.subprocess, "check_output", return_value="/tmp"))
            stack.enter_context(mock.patch.object(cr_remote, "df_available", side_effect=[100, 110, 120, 120, 120, 125, 140, 200]))
            self.assertIn("skipped", cr_remote.mac_maintenance(sweep))
            jobs.return_value = []
            gate = home / "gate-base/running"
            gate.mkdir(parents=True)
            (gate / "job.json").write_text("{}")
            req["storage_bases"] = [str(gate.parent)]
            self.assertIn("skipped", cr_remote.mac_maintenance(sweep))
            req["storage_bases"] = []
            self.assertIn("skipped", cr_remote.weekly_mac_docker(str(home), False, now))
            stack.enter_context(mock.patch.object(cr_remote.stat, "S_ISSOCK", return_value=True))
            endpoint.touch()
            dry = cr_remote.mac_maintenance(sweep)
            self.assertEqual([(r["path"], r["bytes"]) for r in dry["docker"]["candidates"]],
                             [("docker://build-cache/old", 50), ("docker://images/dangling", 90)])
            self.assertFalse(calls)
            self.assertTrue((home / "old").exists() and (home / "dangling").exists())
            sweep.dry = False
            applied = cr_remote.mac_maintenance(sweep)
            self.assertEqual(applied["df_change_bytes"], {"bytecode": 5, "runner_logs": 15, "docker": 60})
            self.assertIn("skipped", cr_remote.weekly_mac_docker(str(home), False, now + 86400))
            self.assertEqual(len(calls), 2)
            self.assertFalse((runner / "_diag" / log.name).exists())
            self.assertEqual((other / "_diag" / log.name).read_text(), "log")
            self.assertFalse((home / "old").exists() or (home / "dangling").exists())
            self.assertEqual([tagged.read_text(), volume.read_text()], ["keep", "keep"])


class ReleaseLease(Folder):
    def test_cleanup_keeps_the_release_a_live_heavy_client_runs_from(self):
        stale = mock.patch.object(release_cleanup, "stale_start", return_value=0)
        stale.start()
        self.addCleanup(stale.stop)
        base = self.tmp / "repo"
        commits = [letter * 40 for letter in "abc"]
        shutil.copytree(ROOT / "router", base / "releases" / commits[0] / "router",
                        ignore=shutil.ignore_patterns("__pycache__", "test"))
        shutil.copytree(ROOT / "config", base / "releases" / commits[0] / "config")
        for commit in commits:
            release = base / "releases" / commit
            (release / "router").mkdir(parents=True, exist_ok=True)
            (release / "DEPLOY.json").write_text(json.dumps({"commit": commit, "live_hash": "0" * 64}))
        (base / "current").symlink_to("releases/" + commits[0])
        client = subprocess.Popen([sys.executable, "-B", "-c", CLIENT, str(base / "current" / "router")],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.addCleanup(stop, client)
        self.assertEqual(client.stdout.readline().strip(), "ready")
        (base / "current").unlink()
        (base / "current").symlink_to("releases/" + commits[2])
        (base / "previous").symlink_to("releases/" + commits[1])
        for hours, commit in ((96, commits[0]), (72, commits[1]), (72, commits[2])):
            age(base / "releases" / commit, hours * 3600)
        rule = {"keep": 2, "min_age_h": 24}
        with mock.patch.object(release_cleanup, "copy_has_process", return_value=False):
            result = release_cleanup.clean_releases(str(base), str(base / "src"), rule, verified_commits=commits)
        self.assertEqual(result["deleted"], [], result)
        self.assertEqual(result["errors"], [])
        self.assertIn({"commit": commits[0], "reason": "release in use by a live process"}, result["kept"])
        result = release_cleanup.clean_releases(str(base), str(base / "src"), rule, verified_commits=commits)
        self.assertEqual(result["deleted"], [], result)
        self.assertTrue((base / "releases" / commits[0] / "router" / "ssh_transport.py").is_file())
        client.stdin.write("go\n")
        client.stdin.flush()
        self.assertEqual(client.stdout.readline().strip(), "imported ssh_transport")
        self.assertEqual(client.wait(timeout=10), 0)

    def test_cleanup_removes_an_old_release_no_process_holds(self):
        base = self.tmp / "repo"
        commits = [letter * 40 for letter in "abc"]
        for commit in commits:
            release = base / "releases" / commit
            (release / "router").mkdir(parents=True)
            (release / "router" / "heavy.py").write_text("")
            (release / "DEPLOY.json").write_text(json.dumps({"commit": commit, "live_hash": "0" * 64}))
            age(release, 96 * 3600 if commit == commits[0] else 72 * 3600)
        (base / "current").symlink_to("releases/" + commits[2])
        (base / "previous").symlink_to("releases/" + commits[1])
        result = release_cleanup.clean_releases(str(base), str(base / "src"), {"keep": 2, "min_age_h": 24},
                                                verified_commits=commits)
        self.assertEqual([row["commit"] for row in result["deleted"]], [commits[0]], result)
        self.assertFalse((base / "releases" / commits[0]).exists())


class CopyRace(Folder):
    def setUp(self):
        super().setUp()
        self.base = self.tmp / "base"
        patch = mock.patch.object(cr_remote, "BASE", str(self.base))
        patch.start()
        self.addCleanup(patch.stop)
        cr_remote.ensure_dirs()

    def old_copy(self, name):
        wt = self.base / "wt" / name
        (wt / ".heavy").mkdir(parents=True)
        (wt / "src").mkdir()
        (wt / "src" / "index.ts").write_text("synced\n")
        (wt / ".heavy" / "source").write_text("/src/web")
        (wt / ".heavy" / "lock").touch()
        age(wt, 7200)
        return wt

    def test_runner_never_holds_the_lock_of_a_copy_cleanup_removed(self):
        wt = self.old_copy("web")
        state = {"calls": 0}
        real_contains_mount = cr_remote.contains_mount

        def waiter():
            try:
                state["lock"] = cr_remote.acquire_copy_lock(str(wt))
            except cr_remote.CopyBusy as error:
                state["busy"] = str(error)

        thread = threading.Thread(target=waiter, daemon=True)

        def contains_mount(path):
            state["calls"] += 1
            if state["calls"] == 2:
                thread.start()
                time.sleep(0.3)
            return real_contains_mount(path)

        with mock.patch.object(cr_remote, "contains_mount", side_effect=contains_mount):
            cr_remote.rm_tree(str(wt), min_idle_s=1800, claims_snapshot=cr_remote.claimed_copies())
        thread.join(10)
        self.assertFalse(wt.exists())
        lock = state.get("lock")
        if lock is not None:
            held = os.fstat(lock.fileno())
            lock.close()
            self.fail("runner holds a lock on a removed copy (st_nlink=%d)" % held.st_nlink)
        self.assertIn("HEAVY_COPY_BUSY", state.get("busy", ""))


class JobRoots(Folder):
    def setUp(self):
        super().setUp()
        self.shared = self.tmp / "var-tmp"
        self.shared.mkdir()
        self.bases = [str(self.tmp / name) for name in ("active", "gate")]
        patch = mock.patch.object(cr_remote, "JOB_ROOT_BASE", str(self.shared))
        patch.start()
        self.addCleanup(patch.stop)
        for base in self.bases:
            with mock.patch.object(cr_remote, "BASE", base):
                cr_remote.ensure_dirs()

    def start(self, base, job, **fields):
        with mock.patch.object(cr_remote, "BASE", base):
            record = cr_remote.begin_storage({"job_id": job, "wt_name": "web", "worktree": "/src/web"})
            if fields:
                record.update(fields)
                cr_remote.save_storage(record)
        age(record["root"], 7200)
        return record["root"]

    def reap(self, base, **kw):
        with mock.patch.object(cr_remote, "BASE", base):
            live = {j.get("job") for j in cr_remote.running_jobs(prune=False)}
            return cr_remote.reap_job_roots(live, idle_s=1800, bases={str(self.shared)}, cwds=[], **kw)

    def dead_pid(self):
        process = subprocess.Popen([sys.executable, "-c", ""])
        process.wait()
        return process.pid

    def test_root_is_kept_while_its_running_record_is_rewritten(self):
        job = "20260101163446-a01f"
        root = self.start(self.bases[0], job)
        Path(self.bases[0], "running", job + ".json").write_text("")
        self.assertEqual(self.reap(self.bases[0]), [])
        self.assertTrue(os.path.isdir(root))

    def test_live_root_of_another_base_is_kept_without_its_base(self):
        job = "20260101203703-e496"
        root = self.start(self.bases[1], job)
        self.assertEqual(self.reap(self.bases[0]), [])
        self.assertTrue(os.path.isdir(root))

    def test_live_root_of_another_listed_base_is_kept(self):
        job = "20260101022450-5b7e"
        root = self.start(self.bases[1], job)
        self.assertEqual(self.reap(self.bases[0], owner_bases=self.bases), [])
        self.assertTrue(os.path.isdir(root))

    def test_ended_root_of_another_listed_base_is_reaped(self):
        job = "20260101190804-fee2"
        root = self.start(self.bases[1], job, state="finished", runner_pid=self.dead_pid(), pgid=None)
        reaped = self.reap(self.bases[0], owner_bases=self.bases)
        self.assertEqual([row["job"] for row in reaped], [job])
        self.assertFalse(os.path.exists(root))

    def test_empty_scratch_skips_a_folder_holding_a_mount(self):
        job = "20260101105126-3bf7"
        root = self.start(self.bases[0], job)
        mounted = Path(root, "tmp", "mounted")
        mounted.mkdir()
        (mounted / "data").write_text("other file system\n")
        with mock.patch.object(cr_remote, "contains_mount",
                               side_effect=lambda path: (str(mounted) + "/").startswith(path.rstrip("/") + "/")):
            cr_remote.empty_scratch({"job": job, "root": root, "pgid": None})
        self.assertTrue((mounted / "data").is_file())


class SlotTrees(Folder):
    def test_slot_with_a_live_reader_is_kept_after_heavy_died(self):
        source = self.tmp / "trees" / "0123456789ab"
        for n in range(2):
            (source / ("slot-%d" % n) / "web" / "src").mkdir(parents=True)
            (source / ("slot-%d" % n) / "web" / "src" / "big.bin").write_text("x" * 4096)
            (source / ("slot-%d.lock" % n)).touch()
            age(source / ("slot-%d" % n), (2 - n) * 3600)
        reader = subprocess.Popen(["/bin/sleep", "60"], cwd=str(source / "slot-0" / "web"))
        self.addCleanup(stop, reader)
        result = cleanup.clean_slot_trees(str(self.tmp / "trees"), 1)
        self.assertEqual(result["deleted"], [], result)
        self.assertTrue((source / "slot-0" / "web" / "src" / "big.bin").is_file())
        stop(reader)
        result = cleanup.clean_slot_trees(str(self.tmp / "trees"), 1)
        self.assertEqual([row["path"] for row in result["deleted"]], [str(source / "slot-0")], result)

    def test_next_ref_run_does_not_take_over_a_slot_a_reader_still_uses(self):
        repo = self.tmp / "repo"
        repo.mkdir()
        git = ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false"]
        subprocess.run(git + ["init", "-q"], check=True)
        (repo / "a.txt").write_text("one\n")
        subprocess.run(git + ["add", "a.txt"], check=True)
        subprocess.run(git + ["commit", "-qm", "one"], check=True)
        commit = subprocess.run(git + ["rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
        config = self.tmp / "routing.json"
        config.write_text(json.dumps({"worktree_slots": {"max_slots": 2, "min_free_gb": 0}}))
        heavy = cleanup.heavy
        for name, value in {"DATA": str(self.tmp), "WORKTREE_SLOT_DIR": str(self.tmp / "trees"),
                            "INSTALLED_CONFIG": str(config), "WORKTREE_SLOT_WAIT_S": 0.05, "say": lambda msg: None}.items():
            patch = mock.patch.object(heavy, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        self.addCleanup(heavy._REF_JOB.clear)
        self.addCleanup(heavy.ref_release_checkout)
        heavy._REF_JOB.clear()
        heavy._REF_JOB["orig_cwd"] = os.getcwd()
        first = heavy.ref_checkout(str(repo), commit)
        heavy._REF_JOB.pop("checkout")["lock"].close()
        reader = subprocess.Popen(["/bin/sleep", "60"], cwd=first)
        self.addCleanup(stop, reader)
        second = heavy.ref_checkout(str(repo), commit)
        self.assertNotEqual(os.path.dirname(second), os.path.dirname(first))
        self.assertTrue(os.path.isfile(os.path.join(first, "a.txt")))


class CleanupSummaryReport(Folder):
    def run_main(self, host_results, *flags, machines=None, never_use_hosts=(), caller="caller",
                 legacy_owner="legacy", cleanup_opts=None, release_records=None, history_record=None,
                 caller_results=None, slot_result=None, seed_result=None, pro_gc_text=None,
                 receipt_result=None, probe_result=None):
        data = self.tmp / "share" / "compute-router"
        data.mkdir(parents=True, exist_ok=True)
        cfg = {
            "machines": machines or {"peer": {"backend": "ssh"}},
            "never_use_hosts": list(never_use_hosts),
            "cleanup": dict(cleanup_opts or {}),
        }
        if pro_gc_text is not None:
            cfg["local_lane"] = {"copies": {"warm_state_cap_gib": 10}}

        def fake_clean_host(name, *_args, **kwargs):
            key = (name, bool(kwargs.get("job_temp_only")))
            if key in host_results:
                return dict(host_results[key])
            return dict(host_results[name])

        def fake_clean_releases(_base, _repo, _rule, dry, kind):
            base = {"kind": kind, "dry": dry, "deleted": [], "kept": [], "errors": []}
            return dict(base, **(release_records or {}).get(kind, {}))

        def fake_history(_data, dry):
            base = {"kind": "history", "dry": dry, "days": 7, "deleted": [], "kept": [], "errors": [], "bytes": 0}
            return dict(base, **(history_record or {}))

        backend = mock.Mock()
        if caller_results is not None:
            backend._ssh.return_value = mock.Mock(returncode=0, stdout=json.dumps(caller_results), stderr="")

        def fake_pro_gc(_cfg, dry=False):
            print(pro_gc_text, file=sys.stderr)

        out = io.StringIO()
        log_path = data / "cleanup.log"
        patches = [
            mock.patch.multiple(
                cleanup.heavy,
                load_cfg=mock.Mock(return_value=cfg),
                DATA=str(data),
                REAL_HOME=str(self.tmp),
                LOG=str(data / "jobs.log"),
                TIMING_LOG=str(data / "jobs-timing.log"),
                WORKTREE_SLOT_DIR=str(self.tmp / "slots"),
                AGENT_HOME_HOST="caller",
                LEGACY_OWNER=legacy_owner,
                caller_name=mock.Mock(return_value=caller),
                mirror_refresh=mock.Mock(return_value=[]),
                backend_for=mock.Mock(return_value=backend),
                cmd_pro_gc=mock.Mock(side_effect=fake_pro_gc),
            ),
            mock.patch.multiple(
                cleanup,
                LOG=str(log_path),
                STAMP=str(data / "cleanup-last-%s"),
                clean_host=mock.Mock(side_effect=fake_clean_host),
                release_lane_held=mock.Mock(return_value=False),
                pro_busy=mock.Mock(return_value=set()),
                known_sources=mock.Mock(return_value={}),
                maintain_ownership=mock.Mock(),
                log_sysv_shm=mock.Mock(),
                skip_sysv_shm=mock.Mock(),
                log_fstrim=mock.Mock(),
                clean_slot_trees=mock.Mock(return_value=dict(slot_result or {"deleted": [], "errors": []})),
                clean_pro_seeds=mock.Mock(return_value=dict(seed_result or {"deleted": [], "errors": []})),
                clean_legacy_caller_receipts=mock.Mock(
                    return_value=dict(receipt_result or {"host": legacy_owner, "caller_receipts": True, "deleted": [], "errors": []})
                ),
                clean_legacy_probe_artifacts=mock.Mock(
                    return_value=dict(probe_result or {"host": legacy_owner, "caller_probes": True, "deleted": [], "errors": []})
                ),
            ),
            mock.patch.object(release_cleanup, "clean_releases", side_effect=fake_clean_releases),
            mock.patch.object(history_expiry, "expire", side_effect=fake_history),
            mock.patch.object(sys, "argv", ["cleanup.py", *flags]),
        ]
        with contextlib.ExitStack() as stack:
            for item in patches:
                stack.enter_context(item)
            stack.enter_context(contextlib.redirect_stdout(out))
            cleanup.main()
        rows = [json.loads(line) for line in log_path.read_text().splitlines()] if log_path.exists() else []
        return out.getvalue(), rows

    def host_record(self, **overrides):
        base = {
            "host": "peer",
            "df_free_gb_before": 40.0,
            "df_free_gb_after": 42.0,
            "deleted": [],
            "kept_busy": None,
            "remaining_copies": 2,
            "owners": {"wt1": "caller"},
            "caller": "caller",
            "foreign_gone_skipped": 0,
            "errors": [],
        }
        base.update(overrides)
        return base

    def test_dry_run_lists_storage_paths_without_claiming_space_freed(self):
        log = dict(kind="runner-log", path="/runner/_diag/Worker.log", bytes=72, reason="old log")
        cache = dict(kind="job-bytecode", path="/cache/tmp/cr-1234abcd", bytes=280, reason="job cache")
        image = dict(path="docker://images/abc", bytes=900, reason="dangling image")
        host = self.host_record(deleted=[log, cache], mac_maintenance={"docker": {"candidates": [image]}})
        text, _ = self.run_main({"peer": host}, "--dry-run")
        for row in (log, cache, image):
            self.assertIn("{path} ({bytes} bytes) {reason}".format(**row), text)
        self.assertNotIn("freed 2.0 GB", text)
        kit = dict(path="/kits/run1", bytes=123, reason="superseded")
        live = dict(path="/kits/run2", bytes=456, reason="live")
        plan = dict(kind="release-kits", host="agent", kept=[live], deleted=[kit], errors=[])
        self.assertEqual(list(cleanup.dry_run_details(plan)), [("keep", live), ("would slim", kit)])
        self.assertIn("1 would slim", cleanup.format_summary(plan, True))
        self.assertIn("1 slimmed", cleanup.format_summary(plan, False))

    def test_deleted_bytes_without_gb_renders_measured_gb_and_preserves_jsonl(self):
        deleted = [
            {"kind": "native-job-temp", "path": "/tmp/ovl-1", "bytes": 1_500_000_000,
             "reason": "job temp idle >=24h; no live process"},
            {"kind": "failed-output-copy", "name": "ovl-2", "bytes": 500_000_000,
             "reason": "superseded failed outputs (landed 123)"},
        ]
        text, rows = self.run_main({"peer": self.host_record(deleted=deleted)})
        peer_line = [line for line in text.splitlines() if line.startswith("peer")][0]
        self.assertIn("df free 40.0 -> 42.0 GB (freed 2.0 GB)", peer_line)
        self.assertIn("deleted 2 (job temp idle >=24h; no live process: 1, 1.5 GB; "
                      "superseded failed outputs (landed 123): 1, 0.5 GB)", peer_line)
        self.assertIn("copies left 2", peer_line)
        summary = [row for row in rows if row.get("summary")][0]
        self.assertEqual((summary["deleted"], summary["gb"], summary["df_free_gb_before"], summary["df_free_gb_after"]),
                         (2, 2.0, 40.0, 42.0))

    def test_unmeasured_deletions_do_not_guess_zero_gb(self):
        deleted = [
            {"kind": "router-trash", "name": "trash/old", "reason": "router Trash age"},
            {"kind": "runner-bundle", "name": "deadbeef", "reason": "unused for seven days"},
            {"kind": "copy", "name": "wt/a", "bytes": None, "gb": 0.0, "reason": "Mac storage budget"},
            {"kind": "copy", "name": "wt/b", "bytes": 1_200_000_000, "gb": 1.2, "reason": "Mac storage budget"},
        ]
        text, _ = self.run_main({"peer": self.host_record(deleted=deleted)})
        peer_line = [line for line in text.splitlines() if line.startswith("peer")][0]
        self.assertIn("router Trash age: 1, size unmeasured", peer_line)
        self.assertIn("unused for seven days: 1, size unmeasured", peer_line)
        self.assertIn("Mac storage budget: 2, 1.2 GB + 1 unmeasured", peer_line)
        self.assertNotIn("router Trash age: 1, 0.0 GB", peer_line)
        self.assertNotIn("unused for seven days: 1, 0.0 GB", peer_line)

    def test_drained_darwin_job_temp_only_success_and_error_report_cleanly(self):
        machines = {"drained": {"backend": "ssh", "platform": "darwin"}}
        success = {
            "host": "drained",
            "deleted": [
                {"kind": "job-temp", "path": "/tmp/heavy-job-tmp-1", "bytes": 1_500_000_000,
                 "reason": "job temp idle >=24h; no live process"},
                {"kind": "runner-bundle", "name": "deadbeef", "reason": "unused for seven days"},
            ],
            "errors": [],
            "kept_busy": [],
            "df_free_gb_before": 50.123,
            "df_free_gb_after": 51.623,
        }
        with self.subTest("with_deleted"):
            text, rows = self.run_main({("drained", True): success}, machines=machines, never_use_hosts=("drained",))
            line = [row for row in text.splitlines() if row.startswith("drained")][0]
            self.assertIn("df free 50.1 -> 51.6 GB (freed 1.5 GB)", line)
            self.assertIn("job temp idle >=24h; no live process: 1, 1.5 GB", line)
            self.assertIn("unused for seven days: 1, size unmeasured", line)
            self.assertNotIn("copies left", line)
            self.assertTrue(any(row.get("job_temp") == success for row in rows))

        with self.subTest("empty_deleted"):
            empty_success = dict(success, deleted=[], df_free_gb_after=50.123)
            text, _ = self.run_main({("drained", True): empty_success}, machines=machines, never_use_hosts=("drained",))
            line = [row for row in text.splitlines() if row.startswith("drained")][0]
            self.assertIn("df free 50.1 -> 50.1 GB (freed 0.0 GB); deleted 0 (-); kept busy none", line)
            self.assertNotIn("copies left", line)

        with self.subTest("parse_error"):
            failure = {"host": "drained", "errors": ["job temp sweep failed: ssh timeout"]}
            text, rows = self.run_main({("drained", True): failure}, machines=machines, never_use_hosts=("drained",))
            line = [row for row in text.splitlines() if row.startswith("drained")][0]
            self.assertEqual(line, "drained errors ['job temp sweep failed: ssh timeout']")
            self.assertTrue(any(row.get("job_temp") == failure for row in rows))

    def test_error_only_result_without_df_free_gb_before_preserves_errors(self):
        broken = {"host": "peer", "deleted": [], "errors": ["remote pass failed"]}
        text, _ = self.run_main({"peer": broken})
        line = [row for row in text.splitlines() if row.startswith("peer")][0]
        self.assertEqual(line, "peer    errors ['remote pass failed']")

    def test_host_summary_preserves_non_empty_errors(self):
        text, rows = self.run_main({"peer": self.host_record(errors=["mirror refresh: timeout"])})
        line = [row for row in text.splitlines() if row.startswith("peer")][0]
        self.assertIn("; errors ['mirror refresh: timeout']", line)
        summary = [row for row in rows if row.get("summary")][0]
        self.assertEqual(summary["error"], ["mirror refresh: timeout"])

    def test_restricted_storage_dry_run_after_job_and_json_modes(self):
        deleted = [
            {"kind": "native-job-temp", "path": "/tmp/ovl-9", "bytes": 300_000_000,
             "reason": "job temp idle >=24h; no live process"},
            {"kind": "router-trash", "name": "trash/a", "reason": "router Trash age"},
        ]
        restricted_flag = next(flag for flag in cleanup.KNOWN_FLAGS if flag.startswith("--storage-") and flag.endswith("-only"))
        host = self.host_record(deleted=deleted)
        text, _ = self.run_main({"peer": host}, "--quiet", restricted_flag)
        peer_line = [row for row in text.splitlines() if row.startswith("peer")][0]
        self.assertIn("job temp idle >=24h; no live process: 1, 0.3 GB", peer_line)
        self.assertIn("router Trash age: 1, size unmeasured", peer_line)

        dry_text, _ = self.run_main({"peer": host}, "--dry-run")
        self.assertIn(" [dry run]; deleted 2", dry_text)

        after_text, _ = self.run_main({"peer": host}, "--after-job")
        self.assertEqual(after_text, "")

        json_text, _ = self.run_main({"peer": host}, "--json")
        payload = json.loads(json_text)
        self.assertTrue(any(row.get("host") == "peer" and row.get("deleted") == deleted for row in payload))

    def test_caller_store_and_skip_lines_keep_expected_format(self):
        opts = {
            "router_releases": {"keep": 2, "min_age_h": 24},
            "worktree_idle_max_per_source": 4,
            "pro_seed_max_h": 24,
            "mac_router_storage": {"caller_receipts": {"queue_h": 24, "receipt_h": 168, "retired_probe_h": 168}},
        }
        text, _ = self.run_main(
            {"peer": {"host": "peer", "skipped": "host cleanup already running"}},
            "--dry-run",
            caller="legacy",
            legacy_owner="legacy",
            cleanup_opts=opts,
            release_records={"observer-releases": {"deleted": [{"commit": "a" * 40}]}},
            history_record={"deleted": [{"path": "/x"}], "bytes": 500_000_000, "skipped_logs": "log rotation in progress"},
            slot_result={"deleted": [{"path": "/s"}], "errors": []},
            seed_result={"deleted": [], "errors": ["seed busy"]},
            pro_gc_text=json.dumps({"removed": ["wt1"]}),
            receipt_result={"host": "legacy", "caller_receipts": True, "deleted": [{"name": "1.json"}], "errors": []},
            probe_result={"host": "legacy", "caller_probes": True, "deleted": [], "errors": []},
        )
        lines = text.splitlines()
        self.assertIn("legacy  router releases: 0 would remove; errors none", lines)
        self.assertIn("legacy  observer releases: 1 would remove; errors none", lines)
        self.assertIn("legacy  history over 7 d: 1 would remove, 0.50 GB; errors none; logs: log rotation in progress", lines)
        self.assertIn("legacy  slot trees: 1 would remove; errors none", lines)
        self.assertIn("legacy  Pro seeds: 0 would remove; errors ['seed busy']", lines)
        self.assertIn("legacy  caller cleanup: 1 would remove; ok", lines)
        self.assertIn("legacy  caller receipts: 1 would remove; errors none", lines)
        self.assertIn("legacy  caller probe output: 0 would remove; errors none", lines)
        self.assertIn("peer    host cleanup already running", lines)

    def test_malformed_results_and_bad_size_types_still_raise(self):
        with self.assertRaises(KeyError):
            self.run_main({"peer": {"host": "peer", "deleted": []}})
        with self.assertRaises(KeyError):
            self.run_main({"peer": self.host_record(deleted=[{"kind": "unknown"}])})
        with self.assertRaises(TypeError):
            self.run_main({"peer": self.host_record(deleted=[{"reason": "bad", "bytes": "oops"}])})
        with self.assertRaises(TypeError):
            self.run_main({"peer": self.host_record(deleted=[{"reason": "bad", "gb": "oops"}])})


class WtJobScratchAndCancelledOverlayTests(unittest.TestCase):
    def setUp(self):
        self.base = tempfile.mkdtemp(prefix="cr-wt-gaps-")
        self.addCleanup(shutil.rmtree, self.base, True)
        for sub in ("wt", "ovl", "trees", "nmcache", "mirrors", "owners", "running", "tmp", "jobs", "results"):
            os.makedirs(os.path.join(self.base, sub), exist_ok=True)
        self.old_base = cr_remote.BASE
        self.old_ovl = cr_remote.OVERLAY_DIR
        self.old_ovl_log = cr_remote.OVERLAY_LOG
        self.old_trees = cr_remote.TREES_DIR
        cr_remote.BASE = self.base
        cr_remote.OVERLAY_DIR = os.path.join(self.base, "ovl")
        cr_remote.OVERLAY_LOG = os.path.join(self.base, "overlay.jsonl")
        cr_remote.TREES_DIR = os.path.join(self.base, "trees")
        self.addCleanup(self._restore_base)

    def _restore_base(self):
        cr_remote.BASE = self.old_base
        cr_remote.OVERLAY_DIR = self.old_ovl
        cr_remote.OVERLAY_LOG = self.old_ovl_log
        cr_remote.TREES_DIR = self.old_trees

    def _age_tree(self, path, age_s):
        when = time.time() - age_s
        for root, dirs, files in os.walk(path, topdown=False):
            for name in files:
                os.utime(os.path.join(root, name), (when, when))
            for name in dirs:
                os.utime(os.path.join(root, name), (when, when))
        os.utime(path, (when, when))

    def _run_cmd_cleanup(self, req):
        buf = io.StringIO()
        with mock.patch.object(cr_remote, "process_copy_paths", return_value=[]), \
             mock.patch.object(cr_remote, "copy_has_process", return_value=False), \
             mock.patch.object(cr_remote, "contains_mount", return_value=False), \
             mock.patch.object(cr_remote, "free_gb", return_value=50.0), \
             mock.patch.object(cr_remote, "reap_orphans", return_value=[]), \
             mock.patch.object(cr_remote, "reap_job_pids", return_value=[]), \
             mock.patch.object(cr_remote, "reap_job_roots", return_value=[]), \
             mock.patch.object(cr_remote, "reap_job_temp", return_value={"deleted": [], "errors": [], "kept_busy": []}), \
             contextlib.redirect_stdout(buf):
            cr_remote.cmd_cleanup(req)
        return json.loads(buf.getvalue().strip().splitlines()[-1])

    def test_unit_batch_static_scratch_reaped_when_idle_and_kept_while_batch_runs(self):
        static = os.path.join(self.base, "wt", "unit-batch-static-q07da64_")
        os.makedirs(static)
        with open(os.path.join(static, "package.json"), "w") as stream:
            stream.write('{"name":"sample"}\n')
        self._age_tree(static, 3600)

        # Control 1: unrelated unknown folder stays untouched.
        unknown = os.path.join(self.base, "wt", "user-notes-folder")
        os.makedirs(unknown)
        with open(os.path.join(unknown, "package.json"), "w") as stream:
            stream.write('{"name":"keep"}\n')
        self._age_tree(unknown, 86400)

        req = {"owner": "caller1", "busy": [], "wt_min_idle_s": 1800,
               "wt_scratch_projects": ["app"], "unit_batch_prefix": "web-unit-batch-",
               "storage_budget": {"warm_gib": 10}, "min_free_gb": 30, "dry": False}

        # Control 2: active unit-batch job protects unit-batch-static-*.
        active_job = [{"job": "20260101100151-efda", "wt_name": "ovl-20260101100151-efda",
                       "task": "web-unit-batch-1", "pid": os.getpid()}]
        with mock.patch.object(cr_remote, "running_jobs", return_value=active_job):
            res_busy = self._run_cmd_cleanup(dict(req))
        self.assertTrue(os.path.isdir(static))
        self.assertIn("unit-batch-static-q07da64_", res_busy.get("kept_busy") or [])

        # Once the batch has ended and no process uses it, cmd_cleanup reaps it.
        with mock.patch.object(cr_remote, "running_jobs", return_value=[]):
            res_idle = self._run_cmd_cleanup(dict(req))
        self.assertFalse(os.path.exists(static))
        self.assertTrue(os.path.isdir(unknown))
        self.assertNotIn("unit-batch-static-q07da64_", res_idle.get("kept_unknown") or [])
        self.assertTrue(any(d.get("kind") == "unit-batch-static" and os.path.basename(d.get("path", "")) == "unit-batch-static-q07da64_"
                            for d in res_idle["deleted"]))

    def test_journeys_scratch_reaped_when_idle_and_protects_active_or_unexpected_entries(self):
        good = os.path.join(self.base, "wt", "app-journeys.2blIJT")
        for sub in ("home", "tmp", "results", "results-collision-1", "shots"):
            os.makedirs(os.path.join(good, sub))
        self._age_tree(good, 3600)

        # Control: unexpected extra file prevents deletion.
        unexpected = os.path.join(self.base, "wt", "app-journeys.999999")
        for sub in ("home", "tmp"):
            os.makedirs(os.path.join(unexpected, sub))
        with open(os.path.join(unexpected, "extra.txt"), "w") as stream:
            stream.write("keep")
        self._age_tree(unexpected, 86400)

        # Control: unlisted project stays untouched.
        other_proj = os.path.join(self.base, "wt", "other-journeys.abc123")
        for sub in ("home", "tmp"):
            os.makedirs(os.path.join(other_proj, sub))
        self._age_tree(other_proj, 86400)

        req = {"owner": "caller1", "busy": [], "wt_min_idle_s": 1800,
               "wt_scratch_projects": ["app"], "unit_batch_prefix": "web-unit-batch-",
               "storage_budget": {"warm_gib": 10}, "min_free_gb": 30, "dry": False}

        # Control: live journeys job protects the folder.
        live_journeys = [{"job": "20260101185557-af59", "wt_name": "ovl-20260101185557-af59",
                          "task": "app-journeys-daily", "pid": os.getpid()}]
        with mock.patch.object(cr_remote, "running_jobs", return_value=live_journeys):
            self._run_cmd_cleanup(dict(req))
        self.assertTrue(os.path.isdir(good))

        with mock.patch.object(cr_remote, "running_jobs", return_value=[]):
            res = self._run_cmd_cleanup(dict(req))
        self.assertFalse(os.path.exists(good))
        self.assertTrue(os.path.isdir(unexpected))
        self.assertTrue(os.path.isdir(other_proj))
        self.assertNotIn("app-journeys.2blIJT", res.get("kept_unknown") or [])
        self.assertTrue(any(d.get("kind") == "journeys-scratch" and os.path.basename(d.get("path", "")) == "app-journeys.2blIJT"
                            for d in res["deleted"]))

    def test_cancelled_caller_reserved_overlay_released_after_grace_and_live_or_foreign_kept(self):
        job = "20260101011918-7c40"
        name = "ovl-" + job
        dest = os.path.join(self.base, "wt", name)
        os.makedirs(dest)
        with open(os.path.join(dest, "file.txt"), "w") as stream:
            stream.write("data")
        owner_file = cr_remote.storage_path(job)
        cr_remote.save_storage({"job": job, "wt_name": name, "worktree": "/src", "state": "reserved", "owner_host": "caller1"})

        # Control 1: within 120s grace window, stay protected even if absent from caller_busy.
        self._age_tree(dest, 60)
        os.utime(owner_file, (time.time() - 60, time.time() - 60))
        with mock.patch.object(cr_remote, "running_jobs", return_value=[]):
            self._run_cmd_cleanup({"owner": "caller1", "busy": [], "storage_budget": {"warm_gib": 10}, "min_free_gb": 30, "dry": False})
        self.assertTrue(os.path.isdir(dest))

        # Age to 300s (well under 3600s COPY_IN_IDLE_S, past 120s dead-caller grace).
        self._age_tree(dest, 300)
        os.utime(owner_file, (time.time() - 300, time.time() - 300))

        # Control 2: live caller in req["busy"] keeps the copy.
        with mock.patch.object(cr_remote, "running_jobs", return_value=[]):
            self._run_cmd_cleanup({"owner": "caller1", "busy": [name], "storage_budget": {"warm_gib": 10}, "min_free_gb": 30, "dry": False})
        self.assertTrue(os.path.isdir(dest))

        # Control 3: foreign caller cannot expire caller1's reservation early.
        with mock.patch.object(cr_remote, "running_jobs", return_value=[]):
            self._run_cmd_cleanup({"owner": "caller2", "busy": [], "storage_budget": {"warm_gib": 10}, "min_free_gb": 30, "dry": False})
        self.assertTrue(os.path.isdir(dest))

        # Dead caller on owning host: released and marked cancelled.
        with mock.patch.object(cr_remote, "running_jobs", return_value=[]):
            res = self._run_cmd_cleanup({"owner": "caller1", "busy": [], "storage_budget": {"warm_gib": 10}, "min_free_gb": 30, "dry": False})
        self.assertFalse(os.path.exists(dest))
        with open(owner_file) as stream:
            rec = json.load(stream)
        self.assertEqual(rec["state"], "cancelled")
        self.assertTrue(any(row.get("copy") == name for row in (res.get("overlays") or {}).get("released") or []))

    def test_pro_busy_protects_overlay_by_job_id_and_permission_error(self):
        run_dir = tempfile.mkdtemp(prefix="cr-local-run-")
        self.addCleanup(shutil.rmtree, run_dir, True)
        with open(os.path.join(run_dir, "20260101011918-7c40.json"), "w") as stream:
            json.dump({"pid": 999999, "host": "mini1", "job": "20260101011918-7c40"}, stream)
        with mock.patch.object(cleanup.heavy, "LOCAL_RUN", run_dir), \
             mock.patch.object(cleanup.os, "kill", side_effect=PermissionError("alive other user")):
            busy = cleanup.pro_busy("mini1")
        self.assertIn("ovl-20260101011918-7c40", busy)

    def test_reserve_copy_storage_records_owner_host_and_dot_heavy_fallback_works(self):
        job = "20260101133446-ae89"
        name = "ovl-" + job
        with mock.patch.object(cr_remote, "running_jobs", return_value=[]), \
             mock.patch.object(cr_remote, "process_copy_paths", return_value=[]), \
             mock.patch.object(cr_remote, "copy_has_process", return_value=False):
            reply = cr_remote.reserve_copy_storage({
                "job": job, "wt_name": name, "worktree": "/src", "owner_host": "caller1",
                "copy_hygiene": {"mode": "shadow"}, "copy_policy_protocol": 1, "copy_busy": {"enabled": False},
            })
        self.assertEqual(reply["action"], "reserved")
        with open(cr_remote.storage_path(job)) as stream:
            rec = json.load(stream)
        self.assertEqual(rec["owner_host"], "caller1")

        # Fallback: legacy reservation without owner_host in JSON uses regular .heavy/owner_host.
        legacy_job = "20260101013930-827e"
        legacy_name = "ovl-" + legacy_job
        dest = os.path.join(self.base, "wt", legacy_name)
        os.makedirs(os.path.join(dest, ".heavy"))
        with open(os.path.join(dest, ".heavy", "owner_host"), "w") as stream:
            stream.write("caller1\n")
        owner_file = cr_remote.storage_path(legacy_job)
        cr_remote.save_storage({"job": legacy_job, "wt_name": legacy_name, "worktree": "/src", "state": "reserved"})
        self._age_tree(dest, 300)
        os.utime(owner_file, (time.time() - 300, time.time() - 300))
        with mock.patch.object(cr_remote, "LINUX", False), \
             mock.patch.object(cr_remote, "running_jobs", return_value=[]):
            self._run_cmd_cleanup({"owner": "caller1", "busy": [], "storage_budget": {"warm_gib": 10}, "min_free_gb": 30, "dry": False})
        self.assertFalse(os.path.exists(dest))

    def test_unit_batch_static_kept_when_fresh_or_process_open(self):
        static = os.path.join(self.base, "wt", "unit-batch-static-a1b2c3d4")
        os.makedirs(static)
        with open(os.path.join(static, "package.json"), "w") as stream:
            stream.write('{"name":"sample"}\n')
        req = {"owner": "caller1", "busy": [], "wt_min_idle_s": 1800,
               "wt_scratch_projects": ["app"], "unit_batch_prefix": "web-unit-batch-", "dry": False}
        # Fresh (< 1800s) -> kept.
        with mock.patch.object(cr_remote, "running_jobs", return_value=[]):
            self._run_cmd_cleanup(dict(req))
        self.assertTrue(os.path.isdir(static))
        # Old, but process open -> kept.
        self._age_tree(static, 3600)
        buf = io.StringIO()
        with mock.patch.object(cr_remote, "running_jobs", return_value=[]), \
             mock.patch.object(cr_remote, "process_copy_paths", return_value=[]), \
             mock.patch.object(cr_remote, "copy_has_process", return_value=True), \
             mock.patch.object(cr_remote, "contains_mount", return_value=False), \
             mock.patch.object(cr_remote, "free_gb", return_value=50.0), \
             mock.patch.object(cr_remote, "reap_orphans", return_value=[]), \
             mock.patch.object(cr_remote, "reap_job_pids", return_value=[]), \
             mock.patch.object(cr_remote, "reap_job_roots", return_value=[]), \
             mock.patch.object(cr_remote, "reap_job_temp", return_value={"deleted": [], "errors": [], "kept_busy": []}), \
             contextlib.redirect_stdout(buf):
            cr_remote.cmd_cleanup(dict(req))
        self.assertTrue(os.path.isdir(static))


if __name__ == "__main__":
    unittest.main()
