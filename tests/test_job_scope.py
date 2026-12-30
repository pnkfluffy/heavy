"""Job end, cancellation, lease loss and reaping end every process of the job.

A child that starts its own session must exit too.
"""
import ctypes
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import nullcontext
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router", "remote"))
import cr_remote


class NodeHeap(unittest.TestCase):
    def test_capped_job_defaults_node_to_three_quarters_of_the_limit(self):
        env = {}
        cr_remote.default_node_heap(env, 4)
        self.assertEqual(env["NODE_OPTIONS"], "--max-old-space-size=3072")

        env["NODE_OPTIONS"] = '--require "./path with spaces.js"'
        cr_remote.default_node_heap(env, 19)
        self.assertEqual(env["NODE_OPTIONS"], '--max-old-space-size=14592 --require "./path with spaces.js"')

    def test_keeps_caller_heap_settings_and_malformed_options(self):
        for options in ("--max-old-space-size=8192 --enable-source-maps",
                        "--max_old_space_size 8192",
                        "--max-old-space-size-percentage=60",
                        '--require "invalid'):
            with self.subTest(options=options):
                env = {"NODE_OPTIONS": options}
                cr_remote.default_node_heap(env, 4)
                self.assertEqual(env["NODE_OPTIONS"], options)


class Kill(unittest.TestCase):
    def test_every_end_path_calls_it_behind_the_switch(self):
        source = open(cr_remote.__file__).read()
        self.assertIn('job_contain(job, wt, contain_roots(), why="job end", recorded=peak.recorded, pgid=p.pid,\n'
                      '                                      copy_taken=copy_taken)', source)
        self.assertIn('job_contain(job, wt, contain_roots(), why="lease expired", pgid=p.pid,\n'
                      '                                                      copy_taken=child.get("copy_taken"))', source)
        self.assertIn('job_contain(job, wt, contain_roots(), why="client gone or cancelled", pgid=p.pid,\n'
                      '                                              copy_taken=child.get("copy_taken"))', source)
        self.assertLess(source.index("copy_taken = record_copy_taken(wt)"), source.index("gate.before_prepare()"))
        self.assertIn('guarded("reaped_job_pids", "reap_job_pids", lambda: reap_job_pids(live, dry))', source)
        self.assertIn('contain = job_containment_rule(header)["enabled"]', source)
        self.assertIn('if job_containment_rule(req)["enabled"] and req.get("reap_job_scopes", True):', source)


class Ended(unittest.TestCase):
    def test_a_job_is_ended_only_with_its_exit_file_and_no_runner_record(self):
        with tempfile.TemporaryDirectory() as base:
            os.makedirs(os.path.join(base, "results"))
            with mock.patch.object(cr_remote, "BASE", base):
                with mock.patch.object(cr_remote, "running_jobs", lambda prune=True: []):
                    self.assertFalse(cr_remote.job_ended("J9"))
                    open(os.path.join(base, "results", "J9"), "w").write("0")
                    self.assertTrue(cr_remote.job_ended("J9"))
                with mock.patch.object(cr_remote, "running_jobs", lambda prune=True: [{"job": "J9"}]):
                    self.assertFalse(cr_remote.job_ended("J9"))


class Switch(unittest.TestCase):
    def test_off_unless_the_caller_sends_enabled_true(self):
        rule = cr_remote.job_containment_rule
        self.assertFalse(rule()["enabled"])
        self.assertFalse(rule({})["enabled"])
        self.assertFalse(rule({"job_containment": {}})["enabled"])
        self.assertFalse(rule({"job_containment": {"enabled": "yes"}})["enabled"])
        self.assertTrue(rule({"job_containment": {"enabled": True}})["enabled"])



class ProcessRows(unittest.TestCase):
    def test_reads_a_latin1_process_name(self):
        row = b"42 1 42 %d 00:05 caf\xe9\n" % os.getuid()
        run = subprocess.run

        def latin1_ps(_argv, **kwargs):
            return run([sys.executable, "-B", "-c", "import sys; sys.stdout.buffer.write(%r)" % row], **kwargs)

        with mock.patch.object(cr_remote.subprocess, "run", side_effect=latin1_ps):
            self.assertEqual(cr_remote.process_rows(), {42: (1, 42, 5, "caf\ufffd")})


@unittest.skipUnless(sys.platform == "darwin" and cr_remote.PID_RUSAGE is not None, "macOS containment")
class MacContainment(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="contain-fixture-")
        self.base = os.path.join(self.tmp, "base")
        os.makedirs(self.base)
        for patch in (mock.patch.object(cr_remote, "JOB_PIDS_DIR", os.path.join(self.base, "job-pids")),
                      mock.patch.object(cr_remote, "CONTAIN_LOG", os.path.join(self.base, "job-containment.jsonl")),
                      mock.patch.object(cr_remote, "running_jobs", lambda prune=True: []),
                      mock.patch.object(cr_remote, "job_ended", lambda job: True),
                      mock.patch.object(cr_remote, "log", lambda *a: None)):
            patch.start()
            self.addCleanup(patch.stop)

    def tearDown(self):
        import shutil
        shutil.rmtree(self.tmp, ignore_errors=True)

    @staticmethod
    def until(condition, wait_s=30.0):
        end = time.monotonic() + wait_s
        while time.monotonic() < end and not condition():
            time.sleep(0.02)

    @staticmethod
    def group_gone(pgid):
        try:
            os.killpg(pgid, 0)
        except ProcessLookupError:
            return True
        except PermissionError:
            pass
        return False

    def detached(self, cwd):
        """a grandchild in its own session whose parent is gone (the Web fault): sh exits at once."""
        import subprocess
        out = subprocess.run(["/bin/sh", "-c", 'cd "$1" && (sleep 600 </dev/null >/dev/null 2>&1 & echo $!)', "sh", cwd],
                             capture_output=True, text=True, start_new_session=True)
        pid = int(out.stdout.split()[-1])
        self.addCleanup(lambda: os.kill(pid, 9) if cr_remote.pid_alive(pid) else None)
        return pid

    def test_a_detached_process_in_the_job_root_is_ended(self):
        root = os.path.join(self.tmp, "jobroot")
        os.makedirs(root)
        pid = self.detached(root)
        out = cr_remote.job_contain("J1", roots=[root], why="job end")
        self.assertIn(pid, [e["pid"] for e in out["ended"]])
        self.assertFalse(cr_remote.pid_alive(pid))

    def test_recorded_pids_are_ended_only_with_the_same_start_time(self):
        elsewhere = os.path.join(self.tmp, "elsewhere")
        os.makedirs(elsewhere)
        pid = self.detached(elsewhere)
        identity = cr_remote.process_footprint(pid)[0]
        os.makedirs(cr_remote.JOB_PIDS_DIR)
        with open(cr_remote.job_pids_path("J2"), "w") as stream:
            stream.write("%d %d\n" % (pid, identity[1] + 1))          # the pid was reused: another process
        self.assertEqual(cr_remote.job_contain("J2", why="job end")["ended"], [])
        self.assertTrue(cr_remote.pid_alive(pid))
        with open(cr_remote.job_pids_path("J2"), "w") as stream:
            stream.write("%d %d\n" % identity)
        with mock.patch.object(cr_remote, "job_ended", lambda job: False):     # not ended: never reaped
            self.assertEqual(cr_remote.reap_job_pids(set(), dry=True), [])
        self.assertEqual(cr_remote.reap_job_pids({"OTHER"}, dry=True), [{"job": "J2", "ended": 1, "dry": True}])
        self.assertTrue(cr_remote.pid_alive(pid))                     # dry ends nothing
        self.assertEqual(cr_remote.reap_job_pids({"J2"}), [])         # a live job is left alone
        self.assertTrue(cr_remote.pid_alive(pid))
        self.assertEqual(cr_remote.reap_job_pids(set()), [{"job": "J2", "ended": 1, "dry": False}])
        self.assertFalse(cr_remote.pid_alive(pid))
        self.assertFalse(os.path.exists(cr_remote.job_pids_path("J2")))

    def test_a_tree_that_respawns_itself_when_its_parent_dies_is_ended(self):
        """A child forks a new copy of itself each time, and the parent exits (parent 1, same group)."""
        import subprocess
        root = os.path.join(self.tmp, "jobroot")
        os.makedirs(root)
        log = os.path.join(self.tmp, "pids")
        code = ("import os,sys,time\n"
                "log=sys.argv[1]\n"
                "while True:\n"
                "    pid=os.fork()\n"
                "    if pid: os._exit(0)\n"
                "    open(log,'a').write('%d\\n'%os.getpid())\n"
                "    time.sleep(0.2)\n")
        first = subprocess.Popen([sys.executable, "-c", code, log], cwd=root, start_new_session=True,
                                 stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        def logged():
            if not os.path.exists(log):
                return 0
            with open(log) as stream:
                return stream.read().count("\n")
        self.until(lambda: logged() > 2)
        first.wait(timeout=5)                         # the job's own process has ended; its group lives on
        out = cr_remote.job_contain("J4", roots=[root], why="job end", pgid=first.pid)
        self.assertTrue(out["ended"])
        self.until(lambda: self.group_gone(first.pid))
        with open(log) as stream:
            pids = [int(x) for x in stream.read().split()]
        self.assertGreater(len(pids), 2)
        alive = [pid for pid in pids if cr_remote.pid_alive(pid)]
        for pid in alive:
            os.kill(pid, 9)
        self.assertEqual(alive, [])

    def test_the_whole_process_group_ends_with_the_job(self):
        import subprocess
        leader = subprocess.Popen(["/bin/sh", "-c", "sleep 600 >/dev/null & sleep 600 >/dev/null & echo ready; wait"],
                                  start_new_session=True, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                  stderr=subprocess.DEVNULL)
        self.addCleanup(lambda: leader.poll() is None and leader.kill())
        self.addCleanup(leader.stdout.close)
        leader.stdout.readline()
        threading.Thread(target=leader.wait, daemon=True).start()
        out = cr_remote.job_contain("J5", why="job end", pgid=leader.pid)
        self.assertGreaterEqual(len(out["ended"]), 3)
        leader.wait(timeout=5)
        self.assertNotEqual(leader.returncode, 0)

    def test_the_sampler_records_members_with_their_start_time(self):
        import subprocess
        child = subprocess.Popen(["/bin/sleep", "30"], start_new_session=True)
        self.addCleanup(child.kill)
        peak = cr_remote.JobPeaks(child.pid)
        peak.pids_file = os.path.join(self.base, "job-pids", "J3")
        peak.sample()
        self.assertIn(cr_remote.process_footprint(child.pid)[0], cr_remote.read_job_pids(path=peak.pids_file))


class PidReuse(unittest.TestCase):
    """Cleanup must spare reused process IDs, SSH sessions, runners and other jobs."""
    ME = os.getpid()
    LOGIN = {ME: (900, 900, 60, "python3 -m unittest"), 900: (899, 899, 60, "sshd-session: me@notty")}
    OTHER_JOB = {53238: (53231, 53231, 3000, "sshd-session: me@notty"),
                 53244: (53238, 53244, 3000, "python3 /Users/me/.compute-router/runners/ab/cr_remote.py run"),
                 53679: (53244, 53679, 2900, "node guest-session.mjs"),
                 53700: (53679, 53679, 2800, "workerd serve"),
                 55786: (53244, 55786, 2000, "codex exec")}

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="pid-reuse-")
        self.addCleanup(__import__("shutil").rmtree, self.tmp, True)
        self.rows, self.live, self.others, self.signals = dict(self.LOGIN), set(), [], []
        self.elsewhere = {53231, 17003}
        for name, value in (("JOB_PIDS_DIR", os.path.join(self.tmp, "job-pids")),
                            ("CONTAIN_LOG", os.path.join(self.tmp, "job-containment.jsonl")),
                            ("process_rows", lambda: dict(self.rows)),
                            ("same_process", lambda pid, start: (pid, start) in self.live and pid in self.rows),
                            ("pid_alive", lambda pid: pid in self.rows or pid in self.elsewhere),
                            ("running_jobs", lambda prune=True: list(self.others)),
                            ("job_ended", lambda job: True),
                            ("log", lambda *a: None)):
            patch = mock.patch.object(cr_remote, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        for name in ("kill", "killpg"):
            patch = mock.patch.object(cr_remote.os, name, side_effect=lambda pid, sig, name=name: self.signal(name, pid, sig))
            patch.start()
            self.addCleanup(patch.stop)

    def signal(self, how, pid, sig):
        self.signals.append((how, pid, sig))
        if sig == cr_remote.signal.SIGKILL:
            for gone in [p for p, row in self.rows.items() if (row[1] if how == "killpg" else p) == pid]:
                self.rows.pop(gone)

    def hit(self):
        return sorted({pid for _, pid, _ in self.signals})

    def record(self, job, *identities):
        os.makedirs(cr_remote.JOB_PIDS_DIR, exist_ok=True)
        with open(cr_remote.job_pids_path(job), "a") as stream:
            stream.write("".join("%d %d\n" % identity for identity in identities))

    def test_a_recorded_pid_reused_as_a_daemon_group_is_never_hit(self):
        self.rows[42975] = (1, 42975, 300, "/usr/libexec/pkd")
        self.rows[44279] = (1, 44279, 300, "/System/Library/PrivateFrameworks/SetStoreUpdateService")
        self.record("J1", (42975, 111), (44279, 222))
        out = cr_remote.job_contain("J1", why="job end", recorded={(16213, 9)}, pgid=17003)
        self.assertEqual((out["ended"], self.hit()), ([], []))

    def test_a_reused_pid_that_is_an_sshd_session_group_with_another_live_job_is_never_hit(self):
        self.rows.update(self.OTHER_JOB)
        self.others = [{"job": "20260101131059-3039", "pid": 55786, "phase": "run"}]
        self.record("J2", (53231, 5), (53679, 6), (55786, 7), (53244, 8))
        out = cr_remote.job_contain("J2", why="job end", pgid=17003)
        self.assertEqual((out["ended"], self.hit()), ([], []))
        self.assertEqual(cr_remote.reap_job_pids(set()), [])
        self.assertEqual(self.hit(), [])

    def test_the_job_group_is_not_hit_when_another_process_now_holds_its_pid(self):
        self.rows.update({17003: (1, 17003, 5, "-zsh"), 17010: (17003, 17003, 4, "vim notes")})
        self.record("J3", (17003, 40))
        out = cr_remote.job_contain("J3", why="missing supervisor cancellation", pgid=17003)
        self.assertEqual((out["ended"], self.hit()), ([], []))

    def test_a_group_that_holds_a_runner_or_sshd_is_never_signalled_as_a_group(self):
        self.rows.update({3000: (1, 3000, 50, "node esbuild --service"),
                          3001: (3000, 3000, 50, "python3 /tmp/x/cr_remote.py status"),
                          3002: (3001, 3000, 50, "sleep 600"), 3003: (1, 3000, 50, "node vite.js")})
        self.live = {(3000, 1)}
        out = cr_remote.job_contain("J4", why="job end", recorded={(3000, 1)})
        self.assertEqual([(e["pid"], e["why"]) for e in out["ended"]],
                         [(3000, "recorded"), (3003, "job process group 3000")])
        self.assertNotIn("killpg", {how for how, _, _ in self.signals})
        self.assertEqual(sorted(self.rows), sorted([3001, 3002] + list(self.LOGIN)))

    def test_a_leaderless_group_on_a_stored_pgid_is_kept_on_a_later_cancel(self):
        self.elsewhere = set()
        self.rows.update({17050: (1, 17003, 30, "node dev-server.js"), 17051: (17050, 17003, 30, "esbuild")})
        out = cr_remote.job_contain("J9", why="missing supervisor cancellation", pgid=17003, since=time.time() - 3600)
        self.assertEqual((out["ended"], self.hit()), ([], []))

    def test_a_process_in_the_job_root_that_belongs_to_another_live_job_is_kept(self):
        self.rows.update(self.OTHER_JOB)
        self.rows.update({4000: (1, 4000, 100, "node leaked.js"), 55790: (1, 55786, 100, "esbuild --service")})
        self.others = [{"job": "20260101131059-3039", "pid": 55786, "phase": "run"}]
        root = os.path.join(self.tmp, "root")
        os.makedirs(root)
        holders = {53700: [root], 55786: [root], 55790: [root], 4000: [root]}
        with mock.patch.object(cr_remote, "copy_holders", lambda path: holders):
            out = cr_remote.job_contain("J5", roots=[root], why="job end")
        self.assertEqual([e["pid"] for e in out["ended"]], [4000])
        self.assertEqual(self.hit(), [4000])

    def test_the_job_leaks_are_still_ended(self):
        self.rows.update({2440: (1, 2435, 10, "node vite.js"), 2441: (2440, 2435, 10, "esbuild --service"),
                          3000: (1, 3000, 900, "esbuild --service=0.21"), 3001: (3000, 3000, 900, "esbuild worker"),
                          3005: (1, 3000, 900, "esbuild orphan"), 42975: (1, 42975, 300, "/usr/libexec/pkd")})
        self.live = {(3000, 1)}
        self.record("J6", (42975, 111), (2435, 2))
        out = cr_remote.job_contain("J6", why="job end", recorded={(3000, 1)}, pgid=2435)
        self.assertEqual(sorted((e["pid"], e["why"]) for e in out["ended"]),
                         [(2440, "job process group 2435"), (2441, "job process group 2435"), (3000, "recorded"),
                          (3001, "job process group 3000"), (3005, "job process group 3000")])
        self.assertEqual({pid for how, pid, _ in self.signals if how == "killpg"}, {2435, 3000})
        self.assertEqual(sorted(self.rows), sorted([42975] + list(self.LOGIN)))

    def test_a_live_job_group_led_by_this_runner_child_is_ended(self):
        self.rows.update({5000: (self.ME, 5000, 30, "node server.js"), 5001: (1, 5000, 30, "esbuild --service")})
        out = cr_remote.job_contain("J8", why="lease expired", pgid=5000)
        self.assertEqual(sorted(e["pid"] for e in out["ended"]), [5000, 5001])
        self.assertIn(("killpg", 5000, cr_remote.signal.SIGKILL), self.signals)

    def test_the_reaper_ends_only_recorded_processes_that_are_still_the_same(self):
        self.rows.update({42975: (1, 42975, 300, "/usr/libexec/pkd"), 3000: (1, 3000, 900, "esbuild --service"),
                          3005: (1, 3000, 900, "esbuild orphan")})
        self.live = {(3000, 1)}
        self.record("J7", (42975, 111), (3000, 1))
        self.assertEqual(cr_remote.reap_job_pids(set()), [{"job": "J7", "ended": 2, "dry": False}])
        self.assertEqual(sorted(self.rows), sorted([42975] + list(self.LOGIN)))
        self.assertNotIn(42975, self.hit())


class PreCopyOpenFdHolder(unittest.TestCase):
    """Spare a process that predates the copy by more than a minute and only holds file descriptors there."""
    VM_CMD = ("/System/Library/Frameworks/Virtualization.framework/Versions/A/XPCServices/"
              "com.apple.Virtualization.VirtualMachine.xpc/Contents/MacOS/com.apple.Virtualization.VirtualMachine")

    setUp = PidReuse.setUp
    signal = PidReuse.signal
    hit = PidReuse.hit
    LOGIN = PidReuse.LOGIN

    def make_copy(self, name, taken_age_s=42):
        wt = os.path.join(self.tmp, "wt", name)
        os.makedirs(os.path.join(wt, ".heavy"), exist_ok=True)
        open(os.path.join(wt, ".heavy", "lock"), "a").close()
        taken = (time.time() - taken_age_s, max(0.0, time.monotonic() - taken_age_s))
        with open(os.path.join(wt, ".heavy", "taken_at"), "w") as stream:
            json.dump({"wall": taken[0]}, stream)
        return wt, taken

    def contain_lines(self):
        with open(cr_remote.CONTAIN_LOG) as stream:
            return [json.loads(line) for line in stream]

    def test_colima_vm_holding_copy_via_virtiofs_is_spared_and_logged_once(self):
        # Open file (42 s job, 3-day-old VM holding open virtiofs fd on copy).
        # A call without copy timestamps must spare the older process.
        wt, taken = self.make_copy("example-app-a1b2c3d4e5", taken_age_s=42)
        self.rows[59291] = (1, 59291, 250000, self.VM_CMD)
        holders = {59291: [("18", wt)]}
        with mock.patch.object(cr_remote, "BASE", self.tmp), \
                mock.patch.object(cr_remote, "copy_holders", lambda path: holders if path == wt else {}):
            out = cr_remote.job_contain("20260101024855-4b67", wt=wt, why="job end", pgid=41906)
        self.assertEqual((out["ended"], self.hit()), ([], []))
        self.assertEqual([e["pid"] for e in out["spared"]], [59291])
        self.assertIn(59291, self.rows)
        lines = self.contain_lines()
        self.assertEqual(len(lines), 1)
        self.assertEqual((lines[0]["ended"], lines[0]["how"], lines[0]["copy"]), (0, "spared", "example-app-a1b2c3d4e5"))
        self.assertEqual([e["pid"] for e in lines[0]["spared"]], [59291])

        # Open file (6 s overlay job, VM holding open fd on copy) with explicit copy_taken.
        ovl, ovl_taken = self.make_copy("ovl-20260101184510-77f2", taken_age_s=6)
        self.rows[95148] = (1, 95148, 250000, self.VM_CMD)
        holders2 = {95148: [("19", ovl)]}
        with mock.patch.object(cr_remote, "BASE", self.tmp), \
                mock.patch.object(cr_remote, "copy_holders", lambda path: holders2 if path == ovl else {}):
            out2 = cr_remote.job_contain("20260101184510-77f2", wt=ovl, why="job end", pgid=36710,
                                         copy_taken=ovl_taken)
        self.assertEqual((out2["ended"], self.hit()), ([], []))
        self.assertIn(95148, self.rows)
        self.assertEqual(len(self.contain_lines()), 2)

    def test_cases_1_to_4_and_22_process_suite_all_end_while_vm_lives(self):
        wt, taken = self.make_copy("ovl-20260101174639-ae70", taken_age_s=45)
        root = os.path.join(self.tmp, "compute-router-job-20260101174639-ae70")
        os.makedirs(root)
        # End build and runtime processes left by the job.
        self.rows[400] = (1, 400, 7200, "/Applications/OldDaemon")  # older daemon (not in copy)
        copy_leftovers = {
            24557: (1, 24557, 25, "/Users/me/compute-router.noindex/node/v22/bin/node --test " + wt),
            24666: (1, 24666, 15, "node " + wt + "/node_modules/.bin/wrangler d1 execute app --local --yes"),
            24900: (1, 24900, 28, wt + "/node_modules/@esbuild/darwin-arm64/bin/esbuild --service=0.25"),
            24901: (1, 24901, 10, "python3 moved-fd.py"),                                # case 1: chdir(/), open fd
            24902: (1, 24902, 40, "sleep 600"),                                          # case 2: prep leftover (after take)
            24903: (1, 24903, 10, "/sbin/ping -i 60 127.0.0.1"),                         # case 3a: system path
            24904: (1, 24904, 10, "/cache/ms-playwright/webkit/com.apple.WebKit.GPU.xpc/Contents/MacOS/WebKit.GPU"),  # 3b
            24905: (400, 24905, 10, "sleep 600"),                                        # case 4: child of old daemon
        }
        root_leftovers = {
            24676: (1, 24676, 14, wt + "/node_modules/@cloudflare/workerd-darwin-arm64/bin/workerd serve"),
        }
        self.rows.update(copy_leftovers)
        self.rows.update(root_leftovers)
        self.rows[59291] = (1, 59291, 250000, self.VM_CMD)
        wt_holders = {pid: [("cwd", wt)] for pid in copy_leftovers}
        wt_holders[24900] = [("txt", wt + "/node_modules/@esbuild/darwin-arm64/bin/esbuild")]
        wt_holders[24901] = [("4", wt + "/held.log")]
        wt_holders[59291] = [("18", wt)]
        root_holders = {24676: [("1", root + "/tmp/server.log")]}
        expected = sorted(list(copy_leftovers) + list(root_leftovers))
        with mock.patch.object(cr_remote, "BASE", self.tmp), \
                mock.patch.object(cr_remote, "copy_holders", lambda path: wt_holders if path == wt else root_holders):
            out = cr_remote.job_contain("20260101174639-ae70", wt=wt, roots=[root], why="job end", copy_taken=taken)
        self.assertEqual(sorted(e["pid"] for e in out["ended"]), expected)
        self.assertIn(59291, self.rows)
        self.assertNotIn(59291, self.hit())
        self.assertIn(400, self.rows)
        lines = self.contain_lines()
        self.assertEqual(len(lines), 1)
        self.assertEqual(lines[0]["ended"], len(expected))
        self.assertEqual([e["pid"] for e in lines[0]["spared"]], [59291])


class OrphanedCommand(unittest.TestCase):
    """A cancel after the supervisor and the runner died runs in another process: the job's command still runs, now
    a child of init. Its group is ended when the command is as old as the owner record's pgid_at, and kept when that
    pid is a newer process."""
    def setUp(self):
        self.base = tempfile.mkdtemp(prefix="orphaned-")
        self.addCleanup(__import__("shutil").rmtree, self.base, True)
        for name, value in (("BASE", self.base), ("JOB_PIDS_DIR", os.path.join(self.base, "job-pids")),
                            ("CONTAIN_LOG", os.path.join(self.base, "job-containment.jsonl")),
                            ("ensure_dirs", lambda: None), ("log", lambda *a: None)):
            patch = mock.patch.object(cr_remote, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        os.makedirs(os.path.join(self.base, "owners"))
        code = "import os, sys, time; os.setsid(); os.fork() or time.sleep(600); time.sleep(600)"
        out = subprocess.run(["/bin/sh", "-c", '"$0" -c "$1" </dev/null >/dev/null 2>&1 & echo $!', sys.executable, code],
                             capture_output=True, text=True, check=True)
        self.leader = int(out.stdout.split()[-1])
        self.addCleanup(lambda: self.group_alive() and os.killpg(self.leader, 9))
        MacContainment.until(lambda: len(self.group()) == 2, 10)

    def group(self):
        return [pid for pid, row in (cr_remote.process_rows() or {}).items() if row[1] == self.leader]

    def group_alive(self):
        return not MacContainment.group_gone(self.leader)

    def cancel(self, pgid_at):
        with open(os.path.join(self.base, "owners", "J1.json"), "w") as stream:
            json.dump({"job": "J1", "root": os.path.join(self.base, "root"), "runner_pid": 999999999,
                       "pgid": self.leader, "pgid_at": pgid_at}, stream)
        out = __import__("io").StringIO()
        with mock.patch.object(sys, "stdin", __import__("io").StringIO(json.dumps({"action": "cancel", "job": "J1"}))), \
                __import__("contextlib").redirect_stdout(out):
            cr_remote.cmd_detached()
        return json.loads(out.getvalue())

    def test_the_orphaned_command_group_is_ended(self):
        self.assertNotEqual(cr_remote.process_rows()[self.leader][0], os.getpid())
        self.assertEqual(self.cancel(time.time())["state"], "finished")
        MacContainment.until(lambda: not self.group_alive(), 5)
        self.assertFalse(self.group_alive())

    def test_a_process_newer_than_the_record_keeps_its_group(self):
        self.assertEqual(self.cancel(time.time() - 3600)["state"], "finished")
        self.assertEqual(len(self.group()), 2)


OWN_BACKGROUND, HELD = 0x8000, 0x10000  # sys/proc_info.h PROC_FLAG_DARWINBG and PROC_FLAG_EXT_DARWINBG


def background(pid):
    """The macOS background policy of a live process: set by itself (OWN_BACKGROUND) or by another process (HELD).
    The `pri` of ps is no substitute: it is the scheduler's current value, which moves with CPU use and promotions."""
    info = (ctypes.c_uint32 * 16)()     # struct proc_bsdshortinfo; pbsi_flags is its ninth word
    if ctypes.CDLL("/usr/lib/libproc.dylib").proc_pidinfo(pid, 13, ctypes.c_uint64(0), info, 64) != 64:
        raise ProcessLookupError(pid)
    return info[8] & (OWN_BACKGROUND | HELD)


class CallHold(unittest.TestCase):
    """While this host's call signal is fresh, every sample of a running job keeps the job's processes at macOS
    background priority. The first sample after it, with a good process scan, restores them; later samples write
    nothing until the next hold. Nothing outside the job tree is touched."""
    LEADER = ("import subprocess, sys\n"
              "kids = [subprocess.Popen(['/bin/sleep', '60'])]\n"
              "for line in sys.stdin:\n"
              "    kids.append(subprocess.Popen(line.split() or ['/bin/sleep', '60'])); print(kids[-1].pid, flush=True)\n")

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="call-hold-")
        self.addCleanup(__import__("shutil").rmtree, self.tmp, True)
        self.signal = os.path.join(self.tmp, "signal")
        patch = mock.patch.dict(cr_remote.SITE, {"hold_file": {cr_remote.HOSTLABEL: self.signal}})
        patch.start()
        self.addCleanup(patch.stop)

    def touch(self, age_s=0.0):
        with open(self.signal, "wb") as stream:
            stream.write(b"not json")
        os.utime(self.signal, (time.time() - age_s,) * 2)

    def start(self, argv, group=False):
        """A child of this test; group: a job leader in its own session, ended with all its children."""
        process = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, start_new_session=group)

        def end():
            try:
                os.killpg(process.pid, 9) if group else process.kill()
            except ProcessLookupError:
                pass
            process.wait()
            process.stdout.close()
            process.stdin.close()
        self.addCleanup(end)
        return process

    def job(self, sample=None):
        """A running job tree (a leader in its own session with one child), sampled until the child shows."""
        leader = self.start([sys.executable, "-c", self.LEADER], group=True)
        peak = cr_remote.JobPeaks(leader.pid)
        for _ in range(50):
            (sample or self.sample)(peak)
            if len(peak.members) >= 2:
                break
            time.sleep(0.1)
        return leader, peak

    def child(self, leader, argv=""):
        leader.stdin.write(argv + "\n")
        leader.stdin.flush()
        return int(leader.stdout.readline())

    def sample(self, peak, scan_fails=False):
        """One sample with fake process identities (macOS proc_pid_rusage) and a recording setpriority."""
        calls = []
        libc = mock.Mock(setpriority=lambda which, pid, value: calls.append((which, pid, value)) or 0)
        footprint = lambda pid: ((pid, 7), (0.0, 0.0)) if cr_remote.pid_alive(pid) else None
        scan = mock.patch.object(cr_remote.subprocess, "run", side_effect=subprocess.TimeoutExpired(["/bin/ps"], 5))
        with mock.patch.object(cr_remote, "process_footprint", footprint), \
                mock.patch.object(cr_remote.ctypes, "CDLL", return_value=libc), scan if scan_fails else nullcontext():
            peak.sample()
        return calls

    def test_fresh_means_a_regular_file_with_an_mtime_less_than_30_s_from_now(self):
        cases = [("missing", None, False)] + [("age %s s" % age_s, age_s, held) for age_s, held in (
            (0, True), (29.5, True), (30, False), (600, False), (-29.5, True), (-30.5, False))]
        for name, age_s, held in cases:
            with self.subTest(name):
                if age_s is not None:
                    self.touch(age_s)
                leader, peak = self.job()
                calls = self.sample(peak)
                self.assertEqual({value for _, _, value in calls}, {0x1000} if held else set())
        os.remove(self.signal)
        for name, make in (("directory", os.mkdir), ("fifo", os.mkfifo)):
            with self.subTest(name):
                make(self.signal)
                self.assertEqual(self.sample(self.job()[1]), [])
                os.rmdir(self.signal) if name == "directory" else os.remove(self.signal)

    def test_only_the_listed_host_has_a_signal(self):
        self.touch()
        for site in ({"hold_file": {"another-host": self.signal}}, {"hold_file": {}}, {"hold_file": None},
                     {"hold_file": self.signal}, {}):
            with self.subTest(site=site), mock.patch.dict(cr_remote.SITE, site, clear=True):
                self.assertEqual(self.sample(self.job()[1]), [])
        with mock.patch.object(cr_remote, "HOSTLABEL", "another-host"):
            self.assertEqual(self.sample(self.job()[1]), [], "the router names this host another-host")
        with mock.patch.dict(cr_remote.SITE, {"hold_file": {"another-host": self.signal}}), \
                mock.patch.object(cr_remote, "HOSTLABEL", "another-host"):
            self.assertTrue(self.sample(self.job()[1]))

    def test_one_lstat_and_the_file_is_never_opened_or_followed(self):
        leader, peak = self.job()
        self.touch()
        os.chmod(self.signal, 0)
        seen = []

        def guard(real, allowed=False):
            def call(path, *args, **kwargs):
                seen.append((real.__name__, path))
                if path == self.signal and not allowed:
                    raise AssertionError("the signal file was opened")
                return real(path, *args, **kwargs)
            return call
        with mock.patch.object(cr_remote.os, "lstat", guard(os.lstat, True)), \
                mock.patch.object(cr_remote.os, "open", guard(os.open)), \
                mock.patch.object(cr_remote.os, "stat", guard(os.stat)), mock.patch("builtins.open", guard(open)):
            self.assertTrue(self.sample(peak))
        self.assertEqual([name for name, path in seen if path == self.signal], ["lstat"])
        target = os.path.join(self.tmp, "kept-fresh")
        open(target, "w").close()
        os.remove(self.signal)
        os.symlink(target, self.signal)
        self.assertEqual(self.sample(self.job()[1]), [], "a fresh link to a fresh file is not a signal")

    def test_samples_move_only_the_job_tree_and_restore_it(self):
        leader, peak = self.job()
        other = self.start(["/bin/sleep", "60"])
        self.assertEqual(self.sample(peak), [], "no signal: no change")
        for gone, age_s in (("removed", None), ("stale", 31)):
            with self.subTest(gone):
                self.touch()
                calls = self.sample(peak)
                tree = {pid for _, pid, _ in calls}
                self.assertEqual(set(calls), {(4, pid, 0x1000) for pid in tree})
                self.assertIn(leader.pid, tree)
                self.assertGreaterEqual(len(tree), 2)
                self.assertNotIn(other.pid, tree)
                born = self.child(leader)
                if age_s is None:
                    os.remove(self.signal)
                else:
                    self.touch(age_s)
                calls = self.sample(peak)
                restored = {pid for _, pid, _ in calls}
                self.assertEqual(set(calls), {(4, pid, 0) for pid in restored})
                self.assertTrue(tree | {born} <= restored, "a child born after the last held sample is restored")
                self.assertNotIn(other.pid, restored)

    def test_after_a_restore_later_samples_write_nothing_until_the_next_hold(self):
        leader, peak = self.job()
        self.touch()
        self.assertTrue(self.sample(peak))
        os.remove(self.signal)
        self.assertTrue(self.sample(peak))
        late = self.child(leader)
        for _ in range(3):
            self.assertEqual(self.sample(peak), [], "a child born after the restore is left alone")
        self.touch()
        calls = self.sample(peak)
        self.assertIn((4, late, 0x1000), calls, "the next hold works")
        os.remove(self.signal)
        self.assertIn((4, late, 0), self.sample(peak))
        self.assertEqual(self.sample(peak), [])

    def test_a_restore_with_a_failed_scan_stays_owed_until_a_good_scan(self):
        leader, peak = self.job()
        self.touch()
        tree = {pid for _, pid, _ in self.sample(peak)}
        born = self.child(leader)
        os.remove(self.signal)
        calls = self.sample(peak, scan_fails=True)
        self.assertEqual({value for _, _, value in calls}, {0})
        self.assertNotIn(born, {pid for _, pid, _ in calls}, "a failed scan does not see the new child")
        self.assertTrue(self.sample(peak, scan_fails=True), "a second failed scan still owes the restore")
        restored = {pid for _, pid, value in self.sample(peak) if value == 0}
        self.assertTrue(tree | {born} <= restored, "the next good scan restores the child that inherited the hold")
        self.assertEqual(self.sample(peak), [])

    @unittest.skipUnless(sys.platform == "darwin" and cr_remote.PID_RUSAGE is not None, "macOS priorities")
    def test_mac_job_processes_and_their_new_children_run_in_background_then_return(self):
        leader = self.start([sys.executable, "-c", self.LEADER], group=True)
        other = self.start(["/bin/sleep", "60"])
        own = self.child(leader, "/usr/sbin/taskpolicy -b /bin/sleep 60")
        peak = cr_remote.JobPeaks(leader.pid)
        for _ in range(50):
            peak.sample()
            if len(peak.members) >= 3 and background(own):
                break
            time.sleep(0.1)

        members = sorted(peak.members - {own})
        self.assertGreaterEqual(len(members), 2)
        for hold in (1, 2):
            with self.subTest(hold=hold):
                self.assertEqual({pid: background(pid) for pid in members}, dict.fromkeys(members, 0))
                self.assertEqual(background(own), OWN_BACKGROUND, "a job process that chose background itself")
                self.touch()
                peak.sample()
                self.assertEqual({pid: background(pid) for pid in members}, dict.fromkeys(members, HELD))
                born = self.child(leader)
                self.assertEqual(background(born), HELD, "a child started during the hold inherits background")
                self.assertEqual(background(other.pid), 0)
                os.remove(self.signal)
                peak.sample()
                self.assertEqual({pid: background(pid) for pid in members + [born]}, dict.fromkeys(members + [born], 0))
                self.assertEqual(background(own), OWN_BACKGROUND, "its own background choice is kept")
                late = self.child(leader)
                peak.sample()
                self.assertEqual(background(late), 0)
                members = sorted(peak.members - {own})


if __name__ == "__main__":
    unittest.main()
