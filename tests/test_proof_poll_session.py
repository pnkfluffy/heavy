"""The proof poll of a running job keeps one remote runner process and collects the same proofs as one call per poll.
A fake ssh on this machine starts the installed runner and logs each start."""
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import threading
import time
import types
import unittest
from unittest import mock

import installed_runner
import heavy
from remote import job_scope

JOB, COPY = "20261225000000-aaaa", "fixture-copy"
FAKE_SSH = """#!/bin/sh
for command; do :; done
echo "$command" >> '%(home)s/starts'
case "$command" in *proof-stream) [ ! -x '%(home)s/fault' ] || exec '%(home)s/fault' "$command" ;; esac
cd '%(home)s' && exec /bin/sh -c "$command"
"""


class Host(heavy.SSHBackend):
    def __init__(self, home, runner_text=None):
        super().__init__("fixture", {"base_dir": str(home / "base")}, {})
        self.home, self.ssh, self.timeouts = home, str(home / "fake-ssh"), []
        Path(self.ssh).write_text(FAKE_SSH % {"home": home})
        os.chmod(self.ssh, 0o755)
        self.tree = home / "base" / "wt" / COPY
        (self.tree / "proof").mkdir(parents=True)
        for folder, name, content in (("jobs/%s.remote" % JOB, "input", {"wt_name": COPY, "proof_pulls": ["proof"]}),
                                      ("owners", JOB + ".json", {"job": JOB, "wt_name": COPY, "state": "running"})):
            (home / "base" / folder).mkdir(parents=True)
            (home / "base" / folder / name).write_text(json.dumps(content) + "\n")
        self.runner = home / "cr_remote.py"
        installed_runner.install(self.runner)
        if runner_text:
            self.runner.write_text(runner_text(self.runner.read_text()))

    @property
    def runner_path(self):
        return str(self.runner)

    def ssh_options(self):
        return []

    def _ssh(self, command, timeout=20, mux=True, **kwargs):
        self.timeouts.append(timeout)
        return subprocess.run([self.ssh, self.host, command], capture_output=True, text=True, timeout=timeout, **kwargs)

    def starts(self):
        path = self.home / "starts"
        return [line.rsplit(" ", 1)[1] for line in path.read_text().splitlines()] if path.exists() else []

    def fault(self, script):
        path = self.home / "fault"
        path.write_text("#!/bin/sh\necho $$ > '%s/fault-pid'\n%s" % (self.home, script))
        path.chmod(0o755)


def without_stream(text):
    changed = text.replace('"proof-stream": cmd_proof_stream, ', "")
    assert changed != text and '"detached-stream": cmd_detached_stream' in changed
    return changed


class ProofPollSession(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.home = Path(folder.name)

    def host(self, runner_text=None):
        host = Host(self.home, runner_text)
        patch = mock.patch.object(heavy.ssh_transport, "SSH", host.ssh)
        patch.start()
        self.addCleanup(patch.stop)
        return host

    def monitor(self, host, name="stage"):
        stage = types.SimpleNamespace(directory=str(self.home / name), root=str(self.home / name / "root"))
        return heavy.MiniProofMonitor(host, JOB, stage)

    def finish(self, monitor):
        monitor.stop_event.set()
        monitor.start()
        return monitor.finish()

    def quick(self, monitor, seconds=.5):
        exchange = monitor.stream.exchange
        monitor.stream.exchange = lambda request, timeout: exchange(request, seconds)
        return monitor

    def assert_ended(self, pid):
        with self.assertRaises(ProcessLookupError):
            os.killpg(pid, 0)

    def collected(self, name="stage"):
        root = self.home / name / "root"
        files = {str(path.relative_to(root)): path.read_bytes() for path in root.rglob("*") if path.is_file()}
        return files, (self.home / name / "proof-stream" / "manifest.json").read_bytes()

    def test_proof_stream_rejects_job_control(self):
        reply = mock.Mock()
        for action in ("start", "status", "wait", "cancel"):
            source = io.StringIO(json.dumps({"action": action}) + "\n")
            with self.subTest(action), mock.patch.object(job_scope, "signal"), mock.patch("sys.stdin", source):
                with self.assertRaisesRegex(ValueError, "proof request"):
                    job_scope.stream_proofs(reply)
        reply.assert_not_called()

    def test_io_deadlines_leave_collection_uninterrupted_and_ignore_a_partial_last_line(self):
        events = []

        def reply(request):
            events.append(request["action"])
            return {}

        source = io.StringIO('{"action":"proof_list"}\n{"action":"proof_read"}\n{"action":"proof_list"}')
        with mock.patch.object(job_scope, "signal") as alarms, mock.patch("sys.stdin", source), \
                mock.patch("builtins.print") as output:
            alarms.alarm.side_effect = events.append
            output.side_effect = lambda line, flush: events.append(("output", flush))
            job_scope.stream_proofs(reply)
        alarms.signal.assert_called_once_with(alarms.SIGALRM, alarms.SIG_DFL)
        self.assertEqual(events, [30, 0, "proof_list", 30, ("output", True),
                                  30, 0, "proof_read", 30, ("output", True), 30])

    def test_thirty_polls_start_one_remote_process(self):
        host = self.host()
        (host.tree / "proof/a").write_text("one")
        monitor, polled = self.monitor(host), threading.Semaphore(0)
        sync = monitor.receiver.sync
        with mock.patch.object(monitor.stop_event, "wait"), \
                mock.patch.object(monitor.receiver, "sync", lambda: (sync(), polled.release())[0]):
            monitor.start()
            for _ in range(30):
                self.assertTrue(polled.acquire(timeout=20))
            result = monitor.finish()
        self.assertTrue(result["proof_complete"], result)
        self.assertEqual(host.starts(), ["proof-stream", "detached", "detached"])     # the last two are the final read

    def test_the_stream_and_the_single_calls_collect_the_same_proofs(self):
        host = self.host()
        stream, calls = self.monitor(host, "stream"), self.monitor(host, "calls")
        calls.streaming = False
        big, late, partial = b"b" * (5 << 20), host.tree / "proof/late", host.tree / "proof/partial"

        def cut_big():
            (host.tree / "proof/cut").write_bytes(big[:100])
        steps = [lambda: partial.write_bytes(b"half"), lambda: late.write_text("between two polls"),
                 lambda: partial.write_bytes(b"half and the rest"), lambda: (host.tree / "proof/big").write_bytes(big),
                 lambda: (host.tree / "proof/cut").write_bytes(big), cut_big, lambda: None]
        for step in steps:
            step()
            self.assertEqual(stream.receiver.sync(), calls.receiver.sync())
        self.assertEqual({**self.finish(stream), "proof_manifest": ""}, {**self.finish(calls), "proof_manifest": ""})
        self.assertEqual(self.collected("stream"), self.collected("calls"))
        files, manifest = self.collected("stream")
        self.assertEqual(files, {"proof/late": b"between two polls", "proof/partial": b"half and the rest",
                                 "proof/big": big, "proof/cut": big[:100]})
        self.assertEqual([row["size"] for row in json.loads(manifest)["snapshots"] if row["path"] == "proof/partial"], [4, 17])

    def test_a_lost_connection_loses_and_repeats_no_proof(self):
        for name, fault in (("killed", None), ("cut in a reply", "read line; printf '{\"files\": ['; exit 255")):
            with self.subTest(name), tempfile.TemporaryDirectory(dir=self.home) as folder:
                case = ProofPollSession()
                case.home, host = Path(folder), Host(Path(folder))
                with mock.patch.object(heavy.ssh_transport, "SSH", host.ssh):
                    monitor = case.monitor(host)
                    (host.tree / "proof/a").write_text("one")
                    (host.tree / "proof/big").write_bytes(b"b" * (5 << 20))
                    if fault:
                        host.fault(fault)
                        self.assertEqual(monitor.receiver.sync(), 1)
                        (case.home / "fault").unlink()
                    else:
                        self.assertEqual(monitor.receiver.sync(), 1)
                        monitor.stream.process.kill()
                    (host.tree / "proof/b").write_text("two")
                    self.assertEqual(monitor.receiver.sync(), 0)
                    self.assertTrue(case.finish(monitor)["proof_complete"])
                files, manifest = case.collected()
                self.assertEqual({path: len(data) for path, data in files.items()},
                                 {"proof/a": 3, "proof/b": 3, "proof/big": 5 << 20})
                self.assertEqual(sorted(row["path"] for row in json.loads(manifest)["snapshots"]),
                                 ["proof/a", "proof/b", "proof/big"])
                self.assertEqual(host.starts().count("proof-stream"), 1)

    def test_invalid_listing_retries_before_the_next_poll_overwrites_a_proof(self):
        host = self.host()
        host.fault("""while read line; do echo '{"files":"invalid","complete":true}'; done""")
        proof = host.tree / "proof/a"
        proof.write_text("first")
        monitor = self.monitor(host)

        def next_poll(timeout):
            if proof.read_text() == "first":
                proof.write_text("replacement")
            else:
                monitor.stop_event.set()

        with mock.patch.object(monitor.stop_event, "wait", next_poll):
            monitor.start()
            monitor.thread.join(20)
            self.assertFalse(monitor.thread.is_alive())
        self.assertTrue(monitor.finish()["proof_complete"])
        files, manifest = self.collected()
        self.assertEqual(files, {"proof/a": b"replacement"})
        self.assertEqual([s["size"] for s in json.loads(manifest)["snapshots"]], [5, 11])
        self.assertEqual(host.starts().count("proof-stream"), 1)

    def test_a_failing_session_costs_one_start(self):
        for name, runner_text, fault in (("refused", None, "exit 255"), ("old runner", without_stream, None)):
            with self.subTest(name), tempfile.TemporaryDirectory(dir=self.home) as folder:
                case = ProofPollSession()
                case.home, host = Path(folder), Host(Path(folder), runner_text)
                if fault:
                    host.fault(fault)
                with mock.patch.object(heavy.ssh_transport, "SSH", host.ssh):
                    monitor = case.monitor(host)
                    self.assertEqual([monitor.receiver.sync() for _ in range(5)], [0] * 5)
                    self.assertTrue(case.finish(monitor)["proof_complete"])
                self.assertEqual(host.starts(), ["proof-stream"] + ["detached"] * 7)

    def test_a_session_that_goes_silent_leaves_the_final_read_its_full_time(self):
        host = self.host()
        (host.tree / "proof/a").write_text("one")
        monitor = self.monitor(host)
        self.assertEqual(monitor.receiver.sync(), 0)
        stream = monitor.stream.process.pid
        os.killpg(stream, signal.SIGSTOP)
        (host.tree / "proof/last").write_text("two")
        started = time.monotonic()
        self.assertTrue(self.finish(monitor)["proof_complete"])
        self.assertLess(time.monotonic() - started, 12)
        self.assertEqual(set(host.timeouts), {20})
        self.assertEqual(set(self.collected()[0]), {"proof/a", "proof/last"})
        self.assert_ended(stream)

    def test_no_single_call_follows_a_silent_session_once_the_job_ended(self):
        host = self.host()
        host.fault("exec sleep 30")
        (host.tree / "proof/a").write_text("one")
        monitor = self.quick(self.monitor(host), 2)
        monitor.start()
        while not (self.home / "fault-pid").exists():
            time.sleep(.01)
        self.assertTrue(monitor.finish()["proof_complete"])
        self.assertEqual(host.starts(), ["proof-stream"] + ["detached"] * 3)      # the final read: list, read, list

    def test_a_session_that_closes_its_output_and_hangs_is_ended(self):
        host = self.host()
        host.fault("exec >&-; exec sleep 30")
        (host.tree / "proof/a").write_text("one")
        monitor = self.quick(self.monitor(host))
        self.assertEqual([monitor.receiver.sync() for _ in range(2)], [0, 0])
        self.assert_ended(int((self.home / "fault-pid").read_text()))
        self.assertTrue(self.finish(monitor)["proof_complete"])
        self.assertEqual(host.starts().count("proof-stream"), 1)

    def test_an_unexpected_error_in_the_poll_thread_closes_the_session(self):
        host = self.host()
        (host.tree / "proof/a").write_text("one")
        monitor = self.monitor(host)
        sync, pids, calls = monitor.receiver.sync, [], [0]

        def fail_second():
            calls[0] += 1
            if calls[0] == 1:
                result = sync()
                pids.append(monitor.stream.process.pid)
                return result
            raise KeyError("unexpected")

        with mock.patch.object(monitor.stop_event, "wait"), \
                mock.patch.object(monitor.receiver, "sync", fail_second), \
                mock.patch.object(threading, "excepthook", lambda args: None):
            monitor.start()
            monitor.thread.join(10)
        self.assertFalse(monitor.thread.is_alive())
        self.assertEqual(len(pids), 1)
        self.assert_ended(pids[0])
        self.assertTrue(monitor.finish()["proof_complete"])

    def test_a_late_poll_thread_closes_the_session_when_it_exits(self):
        host = self.host()
        (host.tree / "proof/a").write_text("one")
        monitor = self.monitor(host)
        sync, entered, release, pids = monitor.receiver.sync, threading.Event(), threading.Event(), []

        def slow_sync():
            result = sync()
            pids.append(monitor.stream.process.pid)
            entered.set()
            release.wait(10)
            return result

        real_join = monitor.thread.join
        with mock.patch.object(monitor.receiver, "sync", slow_sync):
            monitor.start()
            self.assertTrue(entered.wait(10))
            with mock.patch.object(monitor.thread, "join", lambda timeout=None: real_join(0.05)):
                monitor.finish()
            self.assertEqual(monitor.error, "proof receiver did not stop")
            release.set()
            real_join(10)
        self.assertFalse(monitor.thread.is_alive())
        self.assert_ended(pids[0])


if __name__ == "__main__":
    unittest.main()
