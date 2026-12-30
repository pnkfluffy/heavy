"""Black-box pins of SSHBackend._ssh and the file locks of the router, written before the SSH paths and the lock
helpers collapse. Each SSH pin drives _ssh with a fake ssh and asserts what a caller and the transport state see: the
ssh argv, the result, the probe-lane breaker and the deadline. Each lock pin drives a public caller while another
descriptor holds its lock file, or after the holder died or raised."""
from __future__ import annotations

import contextlib
import fcntl
import io
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import unittest
from collections.abc import Iterator
from typing import Callable, Union
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "router"))
import heavy
import infra_policy
import ssh_transport as transport

OPTIONS = ["-o", "BatchMode=yes"]
Reply = Union[tuple[int, bytes, bytes], str]


@contextlib.contextmanager
def held(path: str) -> Iterator[None]:
    with open(path, "a") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        yield


def read(path: str) -> str:
    with open(path) as stream:
        return stream.read()


def blocked_until_released(case: unittest.TestCase, path: str, action: Callable[[], object]) -> None:
    done = threading.Event()
    with held(path):
        worker = threading.Thread(target=lambda: (action(), done.set()), daemon=True)
        worker.start()
        case.assertFalse(done.wait(.3), "the caller waited for the lock")
    case.assertTrue(done.wait(10), "the caller ran once the lock was free")


class SSH(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.addCleanup(signal.signal, signal.SIGALRM, signal.getsignal(signal.SIGALRM))
        for target, name, value in ((transport, "ROOT", folder.name), (heavy, "LEGACY_OWNER", "legacy"),
                                    (transport.subprocess, "run", self.control), (heavy, "run_capture", self.capture),
                                    (transport, "session", self.cli_session)):
            patcher = mock.patch.object(target, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        patcher = mock.patch.dict(transport.HEALTHY_MASTERS, clear=True)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.sessions: list[dict[str, object]] = []
        self.reply: Reply = (0, b"out\n", b"")
        self.cli_out = bytearray()
        self.backend = heavy.SSHBackend("fixture", {}, {"ssh_transport": {"lane_max_sessions": 2}})
        self.backend.ssh_options = lambda: list(OPTIONS)

    def control(self, command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(command, 0, "", "Master running (pid=1)")

    def ssh(self, command: list[str], stdin: object = None, env: object = None) -> tuple[int, bytes, bytes]:
        if "-E" in command:
            index = command.index("-E")
            command = command[:index] + command[index + 2:]
        self.sessions.append(dict(argv=command, input=stdin, env=env))
        assert not isinstance(self.reply, str)
        return self.reply

    def cli_session(self, command: list[str]) -> int:
        if self.reply == "hang":
            raise transport.OperationExpired()
        rc, out, err = self.ssh(command)
        self.cli_out.extend(out)
        sys.stderr.buffer.write(err)
        return rc

    def capture(self, command: list[str], **kw: object) -> subprocess.CompletedProcess[object]:
        if command[1:2] and command[1].endswith("ssh_transport.py"):
            self.cli_out.clear()
            with io.TextIOWrapper(io.BytesIO(), write_through=True) as err, contextlib.redirect_stderr(err):
                rc = transport.main(command[1:])
                return subprocess.CompletedProcess(command, rc, self.cli_out.decode(), err.buffer.getvalue().decode())
        if self.reply == "hang":
            raise subprocess.TimeoutExpired(command, float(str(kw["timeout"])), b"", b"")
        if "ControlPath=none" in command:
            self.ssh(command, kw.get("input"), kw.get("env"))
            return subprocess.CompletedProcess(command, 0, "direct", "")
        rc, out, err = self.ssh(command, kw.get("input"), kw.get("env"))
        return subprocess.CompletedProcess(command, rc, out, err)

    def mux_path(self, lane: str | None) -> str:
        return "ControlPath=" + transport.paths("fixture", OPTIONS, lane)[0]

    def test_probe_without_the_mux_and_the_legacy_owner_probe_use_a_direct_connection(self) -> None:
        direct = [transport.SSH, "-o", "ControlMaster=no", "-o", "ControlPath=none"] + OPTIONS + ["fixture", "probe"]
        self.assertEqual(self.backend._ssh("probe", timeout=6, mux=False, lane="probe").stdout, "direct")
        legacy = heavy.SSHBackend("legacy", {"ssh_host": "fixture"}, {})
        legacy.ssh_options = lambda: list(OPTIONS)
        self.assertEqual(legacy._ssh("probe", lane="probe", input="x").stdout, "direct")
        self.assertEqual([s["argv"] for s in self.sessions], [direct, direct])
        self.assertEqual(self.sessions[1]["input"], "x")

    def test_mux_probe_runs_on_the_probe_lane_master_and_returns_text(self) -> None:
        self.reply = (3, b"probe-out\n", b"probe-err\n")
        result = self.backend._ssh("probe", timeout=6, lane="probe")
        self.assertEqual((result.returncode, result.stdout, result.stderr), (3, "probe-out\n", "probe-err\n"))
        argv = self.sessions[0]["argv"]
        self.assertIn(self.mux_path("probe"), argv)
        self.assertIn("ProxyCommand=/usr/bin/false", argv)
        self.assertEqual(argv[-2:], ["fixture", "probe"])

    def test_probe_failures_open_the_probe_lane_only(self) -> None:
        self.reply = (255, b"", b"")
        for _ in range(3):
            self.assertEqual(self.backend._ssh("probe", timeout=6, lane="probe").returncode, 255)
        self.assertTrue(transport.is_open("fixture", OPTIONS, "probe"))
        self.assertFalse(transport.is_open("fixture", OPTIONS, None))
        self.assertFalse(transport.is_open("fixture", OPTIONS, heavy.WORK_LANE))
        result = self.backend._ssh("probe", timeout=6, lane="probe")
        self.assertEqual((result.returncode, len(self.sessions)), (255, 3))
        self.assertIn("ssh transport unavailable for fixture", result.stderr)
        self.reply = (0, b"", b"")
        self.assertEqual(self.backend._ssh("job").returncode, 0)

    def test_a_hung_probe_is_a_timeout_exit_that_counts_on_the_probe_lane(self) -> None:
        self.reply = "hang"
        result = self.backend._ssh("probe", timeout=6, lane="probe")
        self.assertEqual(result.returncode, 255)
        self.assertIn("ssh connection timed out for fixture", result.stderr)
        _, prefix = transport.paths("fixture", OPTIONS, "probe")
        self.assertEqual(len(transport.read_state(prefix)["failures"]), 1)

    def test_probe_sessions_are_bounded_by_lane_max_sessions_within_the_deadline(self) -> None:
        _, prefix = transport.paths("fixture", OPTIONS, "probe")
        os.makedirs(os.path.dirname(prefix), exist_ok=True)
        with held(prefix + ".session.0"):
            self.assertEqual(self.backend._ssh("probe", timeout=6, lane="probe").returncode, 0)
            with held(prefix + ".session.1"):
                result = self.backend._ssh("probe", timeout=1.3, lane="probe")
        self.assertEqual(result.returncode, 255)
        self.assertIn("ssh local_wait timed out for fixture", result.stderr)
        self.assertEqual(len(self.sessions), 1)

    def test_job_commands_use_the_lane_master_and_pass_input_and_env(self) -> None:
        self.backend._ssh("job", input="λ", env={"A": "1"})
        self.backend._ssh("job", lane=heavy.WORK_LANE)
        first, second = self.sessions
        self.assertIn(self.mux_path(None), first["argv"])
        self.assertEqual((first["input"], first["env"]), ("λ".encode(), {"A": "1"}))
        self.assertIn(self.mux_path(heavy.WORK_LANE), second["argv"])
        self.assertIsNone(second["input"])

    def test_job_timeout_returns_exit_255_and_keeps_the_caller_running(self) -> None:
        self.reply = "hang"
        result = self.backend._ssh("job", timeout=3)
        self.assertEqual(result.returncode, 255)
        self.assertIn("ssh connection timed out for fixture", result.stderr)


class Locks(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.dir = folder.name
        self.path = os.path.join(self.dir, "health.json")
        self.store = infra_policy.HealthStore(self.path, threshold=1)

    def test_health_store_waits_for_the_lock_and_then_writes(self) -> None:
        blocked_until_released(self, self.path + ".lock", lambda: self.store.fail("h", "c", "disk"))
        self.assertEqual(self.store.drained("h", "c")["reason"], "disk")

    def test_a_lock_whose_holder_died_is_free(self) -> None:
        holder = subprocess.Popen([sys.executable, "-c", "import fcntl,sys,time; f=open(sys.argv[1],'a');"
                                   "fcntl.flock(f, fcntl.LOCK_EX); print(flush=True); time.sleep(60)",
                                   self.path + ".lock"], stdout=subprocess.PIPE)
        holder.stdout.readline()
        holder.kill()
        holder.wait()
        holder.stdout.close()
        self.assertTrue(self.store.fail("h", "c", "disk"))

    def test_an_error_under_the_lock_releases_it_and_writes_nothing(self) -> None:
        self.store.fail("h", "c", "disk")
        before = read(self.path)
        self.store.clock = mock.Mock(side_effect=RuntimeError("clock"))
        with self.assertRaises(RuntimeError):
            self.store.drained("h", "c")
        self.assertEqual(read(self.path), before)
        with open(self.path + ".lock", "a") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def test_heavy_appends_and_guard_updates_wait_for_the_lock(self) -> None:
        rows = os.path.join(self.dir, "slow.jsonl")
        open(rows, "w").close()
        blocked_until_released(self, rows, lambda: heavy.slow_box_append("m", "j", "slow", {}, path=rows, now=5))
        self.assertEqual(json.loads(read(rows))["machine"], "m")
        guard = os.path.join(self.dir, "guard.json")
        blocked_until_released(self, guard + ".lock",
                               lambda: heavy.gate_guard_update("pass", "j", "m", "", {"stop_after_infra": 3}, path=guard))
        self.assertEqual(json.loads(read(guard))["passed"], 1)

    def test_busy_try_locks_skip_their_work(self) -> None:
        tmp = os.path.join(self.dir, "pro", "tmp")
        os.makedirs(tmp)
        with mock.patch.object(heavy, "PRO_BASE", os.path.dirname(tmp)), \
                mock.patch.object(heavy, "kick_pro_gc") as kick, mock.patch.object(heavy, "pro_free_gb", return_value=0):
            with held(os.path.join(tmp, ".gc-schedule.lock")):
                heavy.pro_gc_before_placement({})
            kick.assert_not_called()
            with held(os.path.join(tmp, ".gc.lock")):
                self.assertEqual(heavy.cmd_pro_gc({}), 0)
            heavy.pro_gc_before_placement({})
            kick.assert_called_once()

    def test_copy_slot_status_counts_held_slot_files(self) -> None:
        cfg = {"sync": {"max_concurrent_per_host": 2}, "machines": {"m": {}}}
        with mock.patch.object(heavy, "CACHE", self.dir), held(os.path.join(self.dir, "sync-m-slot-1.lock")):
            open(os.path.join(self.dir, "sync-m-slot-0.lock"), "a").close()
            self.assertEqual(heavy.copy_slots_in_use(cfg)[2], {"m": (1, 2)})


if __name__ == "__main__":
    unittest.main()
