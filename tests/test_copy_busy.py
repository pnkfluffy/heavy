"""Bound the wait for a busy copy and reclaim abandoned copies under the copy lock."""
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
sys.path.insert(0, os.path.join(ROOT, "router", "remote"))
import copy_stage
import cr_remote as r

def read(path):
    with open(path) as stream:
        return stream.read()


LINUX_TOOLS = os.path.exists(r.LSOF) and os.path.exists("/usr/bin/pgrep")


class Fixture(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = self.tmp.name
        self.wt = os.path.join(self.base, "wt", "example-app-a1b2c3d4e5")
        os.makedirs(os.path.join(self.wt, ".heavy"))
        os.makedirs(os.path.join(self.base, "owners"))
        with open(os.path.join(self.wt, ".heavy", "source"), "w") as stream:
            stream.write("/src/example-app")
        self.lock_path = os.path.join(self.wt, ".heavy", "lock")
        open(self.lock_path, "a").close()                # a copy that runners used before
        for patch in (mock.patch.object(r, "BASE", self.base),
                      mock.patch.object(r, "COPY_BUSY_LOG", os.path.join(self.base, "copy-busy.jsonl")),
                      mock.patch.object(r, "CONTAIN_LOG", os.path.join(self.base, "job-containment.jsonl")),
                      mock.patch.object(r, "running_jobs", lambda prune=True: []),
                      mock.patch.object(r, "log", lambda *a: None),
                      mock.patch.object(r, "LSOF_CACHE_S", 0.0)):      # each check scans (the real-orphan sequences)
            patch.start()
            self.addCleanup(patch.stop)

    def rule(self, **over):
        return dict(r.copy_busy_rule({"copy_busy": {"enabled": True}}), **over)

    def logged(self):
        with open(r.COPY_BUSY_LOG) as stream:
            return [json.loads(line) for line in stream]

    def contain_logged(self):
        if not os.path.exists(r.CONTAIN_LOG):
            return []
        with open(r.CONTAIN_LOG) as stream:
            return [json.loads(line) for line in stream]


class Rule(unittest.TestCase):
    def test_defaults_override_and_off(self):
        self.assertEqual(r.copy_busy_rule(), dict(r.COPY_BUSY_DEFAULTS, enabled=False))   # off unless sent
        self.assertFalse(r.copy_busy_rule({"copy_busy": {}})["enabled"])
        self.assertTrue(r.copy_busy_rule({"copy_busy": {"enabled": True}})["enabled"])
        rule = r.copy_busy_rule({"copy_busy": {"max_wait_s": 60, "min_age_s": "x", "end_stale_after_s": -1}})
        self.assertEqual((rule["max_wait_s"], rule["min_age_s"], rule["end_stale_after_s"]), (60.0, 5.0, 10.0))
        self.assertFalse(r.copy_busy_rule({"copy_busy": {"enabled": False}})["enabled"])
        self.assertEqual(r.COPY_BUSY_EXIT, 75)

    def test_live_config_carries_the_rule_and_heavy_sends_it(self):
        with open(os.path.join(ROOT, "config", "routing.json")) as stream:
            cfg = json.load(stream)
        self.assertEqual(r.copy_busy_rule(cfg)["max_wait_s"], 180.0)
        heavy, cleanup = (read(os.path.join(ROOT, "router", name)) for name in ("heavy.py", "cleanup.py"))
        self.assertIn('copy_busy=cfg.get("copy_busy"))', heavy)
        self.assertIn('"copy_busy": cfg.get("copy_busy"),', heavy)
        self.assertIn('"copy_busy": cfg.get("copy_busy"),', cleanup)


class Sorting(Fixture):
    def test_only_processes_of_ended_jobs_are_stale(self):
        me = os.getpid()
        holders = {11: [self.lock_path], 12: [self.wt + "/a"], 13: [self.wt + "/b"], 14: [self.wt + "/c"],
                   15: [self.wt + "/d"], 16: ["<argv>"], 17: [self.wt + "/e"], me: [self.wt]}
        rows = {me: (1, me, 50, "python3 test"), 11: (1, 11, 900, "python3 cr_remote.py run"),
                12: (1, 12, 900, "/usr/bin/python3 /x/bin/cr_remote.py run"), 13: (1, 13, 900, "/usr/bin/rsync --server"),
                14: (1, 77, 900, "node --test git.check.mjs"), 15: (1, 15, 2, "node server.mjs"),
                16: (1, 16, 25000, "node fixtures/git/server.mjs"), 17: (1, 17, 22000, "node --test x")}
        with mock.patch.object(r, "running_jobs", lambda prune=True: [{"job": "J", "pid": 77, "phase": "run"}]):
            out = r.stale_copy_holders(self.wt, self.rule(), holders, rows)
        self.assertEqual(out["waiters"], [11])
        self.assertEqual(sorted(out["stale"]), [16, 17])
        self.assertEqual(out["kept"], {12: "runner", 13: "sync", 14: "running job group", 15: "younger than 5 s"})

    def test_a_copy_reserved_by_another_job_is_left_alone(self):
        with open(os.path.join(self.base, "owners", "B.json"), "w") as stream:
            json.dump({"job": "B", "wt_name": os.path.basename(self.wt), "state": "reserved"}, stream)
        with open(os.path.join(self.base, "owners", "A.json"), "w") as stream:
            json.dump({"job": "A", "wt_name": os.path.basename(self.wt), "state": "reserved"}, stream)
        out = r.stale_copy_holders(self.wt, self.rule(), {16: [self.wt]}, {16: (1, 16, 9000, "node server.mjs")}, job="A")
        self.assertEqual(out["stale"], {})
        self.assertIn("reserved by job B", out["kept"][16])
        # a running record is not a reservation: under the flock that job only waits
        with open(os.path.join(self.base, "owners", "B.json"), "w") as stream:
            json.dump({"job": "B", "wt_name": os.path.basename(self.wt), "state": "running", "runner_pid": 1}, stream)
        out = r.stale_copy_holders(self.wt, self.rule(), {16: [self.wt]}, {16: (1, 16, 9000, "node server.mjs")}, job="A")
        self.assertEqual(list(out["stale"]), [16])

    def test_only_pre_copy_open_fd_holder_is_spared_and_all_leftovers_still_end(self):
        taken = (time.time() - 42.0, time.monotonic() - 42.0)
        me = os.getpid()
        vm = ("/System/Library/Frameworks/Virtualization.framework/Versions/A/XPCServices/"
              "com.apple.Virtualization.VirtualMachine.xpc/Contents/MacOS/com.apple.Virtualization.VirtualMachine")
        rows = {
            me: (1, me, 50, "python3 test"),
            59291: (1, 59291, 250000, vm),                             # days old, open fd only -> SPARED
            601: (1, 601, 20, "python3 moved-fd.py"),                  # case 1: moved cwd, open fd, started after take -> END
            602: (1, 602, 35, "sleep 600"),                            # case 2: prep leftover, started after take -> END
            603: (1, 603, 15, "/sbin/ping -i 60 127.0.0.1"),           # case 3a: system path -> END
            604: (1, 604, 15, "/cache/ms-playwright/webkit/com.apple.WebKit.GPU.xpc/Contents/MacOS/WebKit.GPU"),  # case 3b -> END
            400: (1, 400, 7200, "/Applications/OldDaemon"),            # old daemon (not holding copy)
            605: (400, 605, 15, "sleep 600"),                          # case 4: child of old daemon -> END
            606: (1, 606, 250000, "node old-with-cwd.mjs"),            # old, but cwd in copy -> END
            607: (1, 607, 250000, "node old-with-txt.mjs"),            # old, but binary/txt in copy -> END
            608: (1, 608, 250000, "node old-with-mem.mjs"),            # old, but mmap/mem in copy -> END
            609: (1, 609, 250000, "node " + self.wt + "/srv.mjs"),     # old, but copy in argv/cmd -> END
            610: (1, 610, 12, "/usr/bin/du -sk /Users/me/compute-router.noindex"),  # short read-only du stays live rule -> END
        }
        holders = {
            59291: [("18", self.wt)],
            601: [("4", self.wt + "/held.log")],
            602: [("cwd", self.wt)],
            603: [("cwd", self.wt)],
            604: [("cwd", self.wt)],
            605: [("cwd", self.wt)],
            606: [("cwd", self.wt)],
            607: [("txt", self.wt + "/bin/tool")],
            608: [("mem", self.wt + "/mapped.bin")],
            609: [("4", self.wt + "/a")],
            610: [("4", self.wt + "/tests")],
        }
        out = r.stale_copy_holders(self.wt, self.rule(min_age_s=0), holders, rows, copy_taken=taken)
        self.assertEqual(sorted(out["stale"]), [601, 602, 603, 604, 605, 606, 607, 608, 609, 610])
        self.assertEqual(list(out["spared"]), [59291])
        self.assertIn("started before copy was taken", out["kept"][59291])

    def test_spared_holder_logs_once_routes_to_sibling_and_blocks_delete(self):
        r.record_copy_taken(self.wt)
        me = os.getpid()
        vm = ("/System/Library/Frameworks/Virtualization.framework/Versions/A/XPCServices/"
              "com.apple.Virtualization.VirtualMachine.xpc/Contents/MacOS/com.apple.Virtualization.VirtualMachine")
        rows = {me: (1, me, 50, "python3 test"), 59291: (1, 59291, 250000, vm),
                601: (1, 601, 10, "node fixtures/git/server.mjs")}
        holders = {59291: [("18", self.wt)], 601: [("cwd", self.wt)]}
        killed = []

        def fake_end(roots, _rows, term_wait_s=3.0):
            killed.extend(roots)
            for pid in roots:
                rows.pop(pid, None)
                holders.pop(pid, None)
            return []

        with mock.patch.object(r, "process_rows", lambda: dict(rows)), \
                mock.patch.object(r, "copy_holders", lambda _wt: dict(holders)), \
                mock.patch.object(r, "end_process_trees", side_effect=fake_end):
            reason = r.reserve_copy_holders(self.wt, self.rule(min_age_s=0), "NEW")
            self.assertEqual(killed, [601])
            self.assertIn("59291 started before copy was taken", reason)
            self.assertEqual(len(self.contain_logged()), 1)
            self.assertEqual(self.contain_logged()[0]["how"], "spared")
            self.assertEqual([e["pid"] for e in self.contain_logged()[0]["spared"]], [59291])
            self.assertEqual(r.reap_copy_holders(self.wt, self.rule(min_age_s=0)), [])
            self.assertEqual(len(self.contain_logged()), 2)
        with mock.patch.object(r, "copy_has_process", return_value=True):
            with self.assertRaisesRegex(RuntimeError, "live process"):
                r._rm_tree_locked(self.wt, min_idle_s=0)
        self.assertTrue(os.path.isdir(self.wt))

    def test_sequential_jobs_on_same_copy_and_unclear_start_times(self):
        # Old copy (5 days old) used by Job 1, then Job 2; VM restarted 5 min before Job 2.
        five_days_ago = time.time() - 5 * 86400
        os.utime(self.lock_path, (five_days_ago, five_days_ago))
        # Job 1 took the copy 2 hours ago and left an open-fd leftover started 10 s after Job 1 took it.
        t1_wall = time.time() - 7200
        with open(os.path.join(self.wt, ".heavy", "taken_at"), "w") as stream:
            json.dump({"wall": t1_wall}, stream)
        # Before Job 2 takes the copy, reservation/reaper sees Job 1's taken_at and ends Job 1's leftover.
        self.assertIsNone(r.spared_copy_holder_reason(self.wt, 7190, [("4", self.wt + "/a")]))
        # Job 2 now takes the clean copy -> updates taken_at.
        t2 = r.record_copy_taken(self.wt)
        # VM restarted 5 minutes before Job 2 (younger than the 5-day copy, but > 60 s older than Job 2) -> spared!
        self.assertIsNotNone(r.spared_copy_holder_reason(self.wt, 300, [("18", self.wt)]))
        # Whole-second / boundary margin: <= 60 s older than take -> live rule decides (None); > 60 s -> spared.
        now, mono = t2[0] + 40.0, t2[1] + 40.0
        self.assertIsNone(r.spared_copy_holder_reason(self.wt, 100.0, [("18", self.wt)], taken_at=t2, now=now, mono_now=mono))
        self.assertIsNotNone(r.spared_copy_holder_reason(self.wt, 101.0, [("18", self.wt)], taken_at=t2, now=now, mono_now=mono))
        # Backward wall-clock jump (120 s) with monotonic stamp: 20 s job leftover still ends; 3-day VM still spared.
        self.assertIsNone(r.spared_copy_holder_reason(self.wt, 20.0, [("4", self.wt)], taken_at=t2,
                                                      now=t2[0] - 100.0, mono_now=t2[1] + 20.0))
        self.assertIsNotNone(r.spared_copy_holder_reason(self.wt, 250000.0, [("18", self.wt)], taken_at=t2,
                                                         now=t2[0] - 100.0, mono_now=t2[1] + 20.0))
        # Backward wall-clock jump (5 s) without monotonic stamp: young leftover ends; old VM spared.
        self.assertIsNone(r.spared_copy_holder_reason(self.wt, 4.0, [("4", self.wt)], taken_at=now + 5.0, now=now))
        self.assertIsNotNone(r.spared_copy_holder_reason(self.wt, 250000.0, [("18", self.wt)], taken_at=now + 5.0, now=now))
        # Wildly future timestamp (> 60 s ahead, no mono) or missing timestamp -> unclear -> live rule decides.
        self.assertIsNone(r.spared_copy_holder_reason(self.wt, 250000.0, [("18", self.wt)], taken_at=now + 300.0, now=now))
        self.assertIsNone(r.spared_copy_holder_reason(self.wt, 250000.0, [("18", self.wt)], taken_at=(None, None), now=now))

    def test_reap_orphans_ends_cwd_leftovers_including_system_paths(self):
        r.record_copy_taken(self.wt)
        uid = os.getuid()
        ps_out = "\n".join([
            f"701 1 {uid} 05:00 /sbin/ping -i 60 127.0.0.1",
            f"702 1 {uid} 05:00 /cache/webkit/com.apple.WebKit.GPU.xpc/Contents/MacOS/WebKit.GPU",
            f"601 1 {uid} 05:00 node leaked.mjs",
        ]) + "\n"
        lsof_out = f"p701\nn{self.wt}\np702\nn{self.wt}\np601\nn{self.wt}\n"

        def fake_run(argv, **kw):
            if argv[0] == "/bin/ps":
                return mock.Mock(returncode=0, stdout=ps_out, stderr="")
            return mock.Mock(returncode=0, stdout=lsof_out, stderr="")

        with mock.patch.object(r.subprocess, "run", side_effect=fake_run):
            reaped = r.reap_orphans(busy=set(), live=set(), dry=True, min_age_s=120)
        self.assertEqual(sorted(item["pid"] for item in reaped), [601, 701, 702])

    def test_a_failed_scan_ends_nothing(self):
        with mock.patch.object(r, "copy_holders", return_value=None):
            self.assertIsNone(r.stale_copy_holders(self.wt))
            self.assertEqual(r.end_stale_copy_holders(self.wt), [])


@unittest.skipUnless(LINUX_TOOLS, "needs lsof and pgrep")
class RealOrphan(Fixture):
    """The mini2 shape: a detached server (own session, parent gone) with its cwd in the copy."""

    def orphan(self):
        # macOS has no setsid(1): a Python child calls setsid() itself; the shell exits, so its parent is gone
        detached = "'%s' -c 'import os, time; os.setsid(); time.sleep(600)' >/dev/null 2>&1 </dev/null & echo $!" % sys.executable
        out = subprocess.run(["/bin/sh", "-c", detached], cwd=self.wt, capture_output=True, text=True, check=True)
        pid = int(out.stdout.split()[-1])
        self.addCleanup(lambda: subprocess.run(["/bin/kill", "-9", str(pid)], capture_output=True))
        deadline = time.time() + 5
        while time.time() < deadline and not r.copy_has_process(self.wt):
            time.sleep(0.1)
        return pid

    def test_the_waiter_ends_the_orphan_and_gets_the_copy(self):
        pid = self.orphan()
        self.assertTrue(r.copy_has_process(self.wt))
        t0 = time.time()
        lock = r.acquire_copy_lock(self.wt, rule=self.rule(end_stale_after_s=0, min_age_s=0, max_wait_s=30), job="NEW")
        lock.close()
        self.assertLess(time.time() - t0, 20)
        self.assertFalse(r.pid_alive(pid))
        row = self.logged()[0]
        self.assertEqual((row["where"], row["job"], row["copy"], row["left"]), ("copy busy", "NEW", "example-app-a1b2c3d4e5", []))
        self.assertEqual([e["pid"] for e in row["ended"]], [pid])

    def test_the_reaper_ends_it_only_while_no_runner_holds_the_copy(self):
        pid = self.orphan()
        rule = self.rule(min_age_s=0)
        with open(self.lock_path, "a") as runner:
            fcntl.flock(runner, fcntl.LOCK_EX)          # a runner prepares or runs a job in the copy
            self.assertEqual(r.reap_copy_holders(self.wt, rule), [])
            self.assertTrue(r.pid_alive(pid))
        self.assertEqual([e["pid"] for e in r.reap_copy_holders(self.wt, rule, dry=True)], [pid])
        self.assertTrue(r.pid_alive(pid))
        self.assertEqual([e["pid"] for e in r.reap_copy_holders(self.wt, rule)], [pid])
        deadline = time.time() + 5
        while time.time() < deadline and r.pid_alive(pid):
            time.sleep(0.1)
        self.assertFalse(r.pid_alive(pid))

    def test_reservation_ends_the_orphan_and_keeps_the_copy(self):
        pid = self.orphan()
        self.assertIsNone(r.reserve_copy_holders(self.wt, self.rule(min_age_s=0), "NEW"))
        self.assertFalse(r.pid_alive(pid))

    def test_reservation_writes_nothing_into_a_copy_without_a_lock_file(self):
        pid = self.orphan()
        os.unlink(self.lock_path)
        self.assertIsNone(r.reserve_copy_holders(self.wt, self.rule(min_age_s=0), "NEW"))
        self.assertFalse(os.path.exists(self.lock_path))
        self.assertTrue(r.pid_alive(pid))

    def test_reservation_sends_a_copy_it_cannot_free_to_a_sibling(self):
        self.orphan()
        reason = r.reserve_copy_holders(self.wt, self.rule(min_age_s=3600), "NEW")   # too young to end
        self.assertIn("a process still uses the copy", reason)
        with open(self.lock_path, "a") as runner:
            fcntl.flock(runner, fcntl.LOCK_EX)
            self.assertIsNone(r.reserve_copy_holders(self.wt, self.rule(min_age_s=0), "NEW"))   # old behaviour

    def test_moved_open_file_leftover_started_after_copy_take_still_ends(self):
        """Case 1: a detached leftover that changed cwd to / and holds only an open file in wt still ends."""
        r.record_copy_taken(self.wt)
        target = os.path.join(self.wt, "held.txt")
        open(target, "w").close()
        detached = ("'%s' -c 'import os, time; os.setsid(); f = open(os.environ[\"HELD_TARGET\"]); "
                    "os.chdir(\"/\"); time.sleep(600)' >/dev/null 2>&1 </dev/null & echo $!") % sys.executable
        out = subprocess.run(["/bin/sh", "-c", detached], cwd="/",
                             env=dict(os.environ, HELD_TARGET=target),
                             capture_output=True, text=True, check=True)
        pid = int(out.stdout.split()[-1])
        self.addCleanup(lambda: subprocess.run(["/bin/kill", "-9", str(pid)], capture_output=True))
        deadline = time.time() + 5
        while time.time() < deadline and not r.copy_has_process(self.wt):
            time.sleep(0.1)
        self.assertTrue(r.copy_has_process(self.wt))
        held = r.stale_copy_holders(self.wt, self.rule(min_age_s=0))
        self.assertIn(pid, held["stale"])
        self.assertIsNone(r.reserve_copy_holders(self.wt, self.rule(min_age_s=0), "NEW"))
        deadline = time.time() + 5
        while time.time() < deadline and r.pid_alive(pid):
            time.sleep(0.1)
        self.assertFalse(r.pid_alive(pid))


class Bound(Fixture):
    def test_a_copy_that_stays_busy_ends_the_wait(self):
        with mock.patch.object(r, "process_copy_paths", return_value=[self.wt + "/x"]), \
                mock.patch.object(r, "copy_has_process", side_effect=lambda wt, paths=None: bool(paths)), \
                mock.patch.object(r, "end_stale_copy_holders", return_value=[]) as ended, \
                mock.patch.object(r, "stale_copy_holders", return_value={"stale": {}, "waiters": [], "kept": {5: "runner"}}), \
                mock.patch.object(r.time, "sleep", lambda s: None):
            t = [1000.0]
            def clock():
                t[0] += 1
                return t[0]
            with mock.patch.object(r.time, "time", clock):
                with self.assertRaises(r.CopyBusy) as caught:
                    r.acquire_copy_lock(self.wt, rule=self.rule(max_wait_s=30, end_stale_after_s=10))
        self.assertTrue(str(caught.exception).startswith("HEAVY_COPY_BUSY: copy example-app-a1b2c3d4e5 still busy after"))
        self.assertGreaterEqual(ended.call_count, 1)

    def test_waiters_do_not_make_each_other_wait_in_shadow(self):
        with mock.patch.object(r, "process_copy_paths", return_value=[self.lock_path]), \
                mock.patch.object(r, "copy_has_process", side_effect=lambda wt, paths=None: bool(paths)), \
                mock.patch.object(r.time, "sleep", side_effect=InterruptedError):
            r.acquire_copy_lock(self.wt, rule=self.rule()).close()   # shadow (ignore_waiters False), switch on
            with self.assertRaises(InterruptedError):     # enabled false: the old wait
                r.acquire_copy_lock(self.wt, rule=self.rule(enabled=False))
            with self.assertRaises(InterruptedError):     # no rule sent (older caller): the old wait
                r.acquire_copy_lock(self.wt)

    def test_the_run_ends_with_75_and_the_reaper_and_reservation_are_wired(self):
        source = read(r.__file__)
        body = source[source.index("        lf = acquire_copy_lock(wt,"):]
        self.assertLess(body.index("except CopyBusy as error:"), body.index("sys.exit(COPY_BUSY_EXIT)"))
        self.assertIn("ended = reap_copy_holders(wt, busy_rule, dry)", source)
        self.assertIn("held = reserve_copy_holders(wt, rule, req[\"job\"])", source)
        self.assertIn('raise RuntimeError("HEAVY_COPY_BUSY: %s: %s" % (req["wt_name"], held))', source)


if __name__ == "__main__":
    unittest.main()


class SharedScan(unittest.TestCase):
    """one lsof scan per host per LSOF_CACHE_S, shared by all runners."""
    def test_one_scan_serves_many_callers_and_excludes_are_applied_after(self):
        base = tempfile.mkdtemp(prefix="lsof-fixture-")
        self.addCleanup(shutil.rmtree, base, True)
        out = "p10\nfcwd\nn/b/wt/a\np11\nn/b/wt/a/.heavy/lock\np12\nn/elsewhere\n"
        calls = []

        def fake(argv, **kw):
            calls.append(argv)
            return mock.Mock(returncode=0, stdout=out, stderr="")
        with mock.patch.object(r, "BASE", base), mock.patch.object(r.subprocess, "run", fake):
            r.process_copy_paths(["/b/wt/a"], max_age_s=3)
            r.process_copy_paths(["/b/wt/a"], max_age_s=3)
            self.assertEqual(len(calls), 2)          # not a runner base (no wt/, tmp/): no shared file, no new folder
            self.assertEqual(os.listdir(base), [])
        os.makedirs(os.path.join(base, "wt"))
        os.makedirs(os.path.join(base, "tmp"))
        calls = []

        def fake(argv, **kw):
            calls.append(argv)
            return mock.Mock(returncode=0, stdout=out, stderr="")
        with mock.patch.object(r, "BASE", base), mock.patch.object(r.subprocess, "run", fake):
            self.assertEqual(r.process_copy_paths(["/b/wt/a"], max_age_s=3), ["/b/wt/a", "/b/wt/a/.heavy/lock"])
            self.assertEqual(r.process_copy_paths(["/b/wt/a"], exclude_pids=(10,), max_age_s=3), ["/b/wt/a/.heavy/lock"])
            self.assertEqual(len(calls), 1)                       # the second call used the shared scan
            r.process_copy_paths(["/b/wt/a"])
            self.assertEqual(len(calls), 2)                       # by default (a removal decision) a fresh scan
        source = read(os.path.join(ROOT, "router", "remote", "cr_remote.py"))
        self.assertIn("process_copy_paths([wt], exclude_pids=(os.getpid(),), max_age_s=LSOF_CACHE_S)   # polled", source)

    def test_a_writer_is_not_starved_by_overlapping_readers(self):
        """A waiting writer gets the lock once the readers in flight end, and a new reader waits behind it."""
        import fcntl, threading
        base = tempfile.mkdtemp(prefix="turn-fixture-")
        self.addCleanup(shutil.rmtree, base, True)
        mirror = os.path.join(base, "m.git")
        order, stop = [], threading.Event()
        def reader(i):
            while not stop.is_set():
                with open(mirror + ".lock", "a") as lock:
                    r.mirror_lock_take(lock, r.mirror_lock_turn(mirror), fcntl.LOCK_SH, time.monotonic() + 20, poll_s=0.01)
                    order.append("r")
                    time.sleep(0.05)               # two readers overlap: there is never a moment without LOCK_SH
        threads = [threading.Thread(target=reader, args=(i,), daemon=True) for i in range(2)]
        for t in threads:
            t.start()
            time.sleep(0.025)
        time.sleep(0.2)
        t0 = time.monotonic()
        with open(mirror + ".lock", "a") as lock:
            r.mirror_lock_take(lock, r.mirror_lock_turn(mirror), fcntl.LOCK_EX, time.monotonic() + 5, poll_s=0.01)
            waited = time.monotonic() - t0
            order.append("W")
        stop.set()
        for t in threads:
            t.join(5)
        self.assertLess(waited, 1.0)
        with open(mirror + ".lock", "a") as lock, open(mirror + ".turn", "a") as turn:
            fcntl.flock(turn, fcntl.LOCK_EX)           # a writer waits holding the turnstile: a reader times out
            with self.assertRaises(RuntimeError):
                with open(mirror + ".lock", "a") as other:
                    r.mirror_lock_take(other, mirror + ".turn", fcntl.LOCK_SH, time.monotonic() + 0.2, poll_s=0.01)

    def test_seed_checkouts_have_bounded_slots(self):
        base = tempfile.mkdtemp(prefix="slot-fixture-")
        self.addCleanup(shutil.rmtree, base, True)
        with mock.patch.object(copy_stage, "GIT_SEED_CHECKOUT_SLOTS", 2):
            with copy_stage.git_seed_checkout_slot(base, 5) as a, copy_stage.git_seed_checkout_slot(base, 5) as b:
                self.assertEqual(sorted((a, b)), [0, 1])
                with self.assertRaises(RuntimeError):
                    with copy_stage.git_seed_checkout_slot(base, 0.1):
                        pass
