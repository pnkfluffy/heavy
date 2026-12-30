"""Black-box pins of heavy's retry paths and routing-config reads, written before they share one retry helper
and one typed routing view. Each pin drives a public seam (a backend method, collect_outputs, the infra attempt
budget, the re-exec context) with fake transports and asserts what a caller sees: the result, the exception,
the sleeps, the queue notes and the attempt record."""
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import fleet_config
import heavy
import retry
import site_config

JITTER = 0.25


def patch(case, target, name, value):
    patcher = mock.patch.object(target, name, value)
    patcher.start()
    case.addCleanup(patcher.stop)


def done(rc, stderr="", stdout=""):
    return subprocess.CompletedProcess(["ssh"], rc, stdout, stderr)


class Clock:
    """Fake sleep and jitter; collects the sleeps and the queue notes."""

    def __init__(self, case):
        self.sleeps, self.notes = [], []
        patch(case, heavy.time, "sleep", self.sleeps.append)
        patch(case, heavy.random, "uniform", lambda a, b: JITTER)
        patch(case, heavy, "queue_note", lambda msg, state, **k: self.notes.append(msg))


def attempts(**state):
    """Set the infra attempt budget of this process: index, limit and the flags a re-exec carries."""
    heavy._INFRA_ATTEMPT = retry.Attempts(**state)


def context():
    found = json.loads(heavy.infra_context())
    found["failed_hosts"] = sorted(found["failed_hosts"])
    found["failed_outside_machines"] = sorted(found["failed_outside_machines"])
    return found


class StartupSSH(unittest.TestCase):
    def setUp(self):
        self.clock = Clock(self)
        self.backend = heavy.SSHBackend("fixture", {}, {})
        self.calls = []

    def run_with(self, replies, operation="prepare-runner", timeout=60):
        def ssh(command, timeout, mux, **kw):
            self.calls.append(mux)
            reply = replies.pop(0)
            if isinstance(reply, BaseException):
                raise reply
            return reply
        self.backend._ssh = ssh
        return self.backend._startup_ssh("true", operation, timeout)

    def test_a_first_success_needs_no_retry(self):
        self.assertEqual(self.run_with([done(0, stdout="ok")]).stdout, "ok")
        self.assertEqual((self.calls, self.clock.sleeps, self.clock.notes), ([True], [], []))

    def test_a_reset_connection_retries_without_the_mux_and_reports_the_recovery(self):
        self.run_with([done(255, "ssh: connect to host x: Connection reset by peer"), done(0)])
        self.assertEqual(self.calls, [True, False])
        self.assertEqual(self.clock.sleeps, [0.5])
        self.assertEqual(self.clock.notes, [
            "ssh startup retry host=fixture operation=prepare-runner attempt=2/4 reason=ssh exit 255 backoff=0.5s",
            "ssh startup recovered host=fixture operation=prepare-runner attempts=2"])

    def test_a_refusal_before_auth_backs_off_by_the_table_plus_jitter(self):
        refused = "kex_exchange_identification: read: Connection reset by peer"
        with self.assertRaisesRegex(RuntimeError, r"^prepare-runner on fixture failed after 4 attempts in .*"
                                                  r"\(budget 60\.0s\): ssh exit 255 \(refused before auth\)$"):
            self.run_with([done(255, refused)] * 4, timeout=60.0)
        self.assertEqual(self.clock.sleeps, [1.25, 3.25, 6.25])
        self.assertEqual(self.clock.notes[0], "ssh startup retry host=fixture operation=prepare-runner attempt=2/4 "
                                              "reason=ssh exit 255 (refused before auth) backoff=1.2s")
        self.assertTrue(self.clock.notes[-1].startswith("ssh startup failed host=fixture operation=prepare-runner: "))

    def test_a_command_error_is_not_retried(self):
        with self.assertRaisesRegex(RuntimeError, r"^prepare-runner on fixture failed after 1 attempts .*: ssh exit 1$"):
            self.run_with([done(1, "boom")])
        self.assertEqual((self.calls, self.clock.sleeps), ([True], []))

    def test_a_timeout_is_retried_with_a_growing_wait(self):
        with self.assertRaisesRegex(RuntimeError, r"failed after 4 attempts .*: timeout$"):
            self.run_with([subprocess.TimeoutExpired("ssh", 1)] * 4)
        self.assertEqual(self.clock.sleeps, [0.5, 1.0, 1.5])

    def test_a_storage_reserve_refusal_is_the_answer(self):
        self.assertEqual(self.run_with([done(1, "floor")], "storage-reserve").returncode, 1)
        self.assertEqual(self.run_with([done(3, "HEAVY_GATE_STORAGE_FLOOR x")], "storage-reserve").returncode, 3)

    def test_a_storage_reserve_transport_error_names_its_code(self):
        with self.assertRaises(heavy.StorageReserveError) as caught:
            self.run_with([done(255, "Permission denied (publickey).")], "storage-reserve")
        self.assertEqual(caught.exception.code, "ssh_exit_255")
        self.assertIn("(budget 60.0s): ssh exit 255: Permission denied (publickey)[redacted]", str(caught.exception))
        with self.assertRaises(heavy.StorageReserveError) as caught:
            self.run_with([subprocess.TimeoutExpired("ssh", 1)] * 4, "storage-reserve")
        self.assertEqual(caught.exception.code, "ssh_timeout")


class CopyIn(unittest.TestCase):
    def setUp(self):
        self.clock = Clock(self)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = tmp.name
        with open(os.path.join(self.root, "a.txt"), "w") as stream:
            stream.write("a")
        self.backend = heavy.SSHBackend("fixture", {"base_dir": "/base"}, {})
        self.backend.last_seed = None
        self.backend.git_delta = None
        self.rsyncs = []
        for name, value in (("record_copy_in", lambda *a, **k: None), ("rsync_io_timeout", lambda cfg: 120),
                            ("_GATE_JOB", heavy.job_record.Job())):
            patch(self, heavy, name, value)

    def sync(self, codes, job=None):
        codes = list(codes)

        def rsync(command):
            self.rsyncs.append(command)
            rc = codes.pop(0)
            return done(rc, "rsync error: socket" if rc else "", "Total bytes sent: 1,000\n")
        self.backend.copy_in_rsync = rsync
        if job is not None:
            heavy._GATE_JOB.update(job)
        return self.backend.sync(self.root, ["a.txt"], "wt1")

    def test_a_transport_exit_is_retried_after_the_backoff(self):
        self.sync([255, 0])
        self.assertEqual(len(self.rsyncs), 2)
        self.assertEqual(self.clock.sleeps, [3 + JITTER])
        self.assertEqual(self.clock.notes, ["copy-in retry host=fixture attempt=1/4 exit=255 stderr=rsync error: socket"])

    def test_vanished_files_count_as_success(self):
        self.sync([24])
        self.assertEqual((len(self.rsyncs), self.clock.sleeps), (1, []))

    def test_a_command_error_fails_at_once(self):
        with self.assertRaisesRegex(RuntimeError, r"^rsync to fixture failed \(23\): rsync error: socket$"):
            self.sync([23])
        self.assertEqual(self.clock.notes, ["copy-in gave up host=fixture exit=23 stderr=rsync error: socket"])

    def test_four_transport_exits_give_up(self):
        with self.assertRaisesRegex(RuntimeError, r"rsync to fixture failed \(30\)"):
            self.sync([30] * 4)
        self.assertEqual(self.clock.sleeps, [3 + JITTER, 8 + JITTER, 20 + JITTER])
        self.assertEqual(self.clock.notes[-1], "copy-in gave up host=fixture attempt=4/4 exit=30 stderr=rsync error: socket")


class FakePuller:
    def __init__(self, codes):
        self.name, self.cfg, self.m = "mini", {}, {}
        self.codes, self.pulls = list(codes), 0

    def pull(self, wt_name, rel, root):
        self.pulls += 1
        rc = self.codes.pop(0)
        if rc == "raise":
            raise OSError("link down")
        return rc


class CopyBackRetry(unittest.TestCase):
    def setUp(self):
        self.clock = Clock(self)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = os.path.join(tmp.name, "caller")
        os.makedirs(self.root)
        for name, value in (("DATA", os.path.join(tmp.name, "data")), ("openrsync_client", lambda path: True),
                            ("warn", lambda msg: None)):
            patch(self, heavy, name, value)

    def collect(self, codes):
        backend = FakePuller(codes)
        heavy.collect_outputs(backend, "20260101000000-abcd", "wt1", self.root, ["out"], [], False, False)
        return backend

    def test_a_transport_exit_is_retried(self):
        backend = self.collect([255, 0])
        self.assertEqual(backend.pulls, 2)
        self.assertTrue(backend.copy_result["ok"])
        self.assertEqual(self.clock.sleeps, [3 + JITTER])
        self.assertEqual(self.clock.notes, ["copy-back retry host=mini job=20260101000000-abcd attempt=2/4 "
                                            "backoff=3.2s exit=255 stderr=[empty]"])

    def test_an_unreachable_host_is_a_transport_exit(self):
        backend = self.collect(["raise", 0])
        self.assertEqual(backend.pulls, 2)
        self.assertIn("exit=unavailable stderr=[redacted] [redacted]", self.clock.notes[0])

    def test_a_command_error_gives_up_at_once(self):
        backend = self.collect([23])
        self.assertEqual((backend.pulls, self.clock.sleeps), (1, []))
        self.assertEqual(backend.copy_result, {"ok": False, "reason": "copy-back exit 23", "done": 0, "total": 0})
        self.assertEqual(self.clock.notes, ["copy-back gave up host=mini job=20260101000000-abcd exit=23 stderr=[empty]"])

    def test_four_transport_exits_give_up(self):
        backend = self.collect([12] * 4)
        self.assertEqual(backend.pulls, 4)
        self.assertEqual(self.clock.sleeps, [3 + JITTER, 8 + JITTER, 20 + JITTER])
        self.assertFalse(backend.copy_result["ok"])


class Acknowledge(unittest.TestCase):
    def test_storage_is_asked_twice_then_retained(self):
        calls, warnings = [], []

        class Backend:
            name, m = "mini", {}

            def storage(self, job_id, **kw):
                calls.append(kw)
                raise OSError("down")
        with mock.patch.object(heavy, "warn", warnings.append):
            self.assertIsNone(heavy.acknowledge_collection(Backend(), "j1", 5, ["out"], save_ack=False))
        self.assertEqual(len(calls), 2)
        self.assertEqual(warnings, ["job storage retained: down"] * 2)

    def test_a_second_try_returns_the_answer(self):
        replies = [RuntimeError("busy"), {"action": "freed"}]

        class Backend:
            name, m = "mini", {}

            def storage(self, job_id, **kw):
                reply = replies.pop(0)
                if isinstance(reply, Exception):
                    raise reply
                return reply
        with mock.patch.object(heavy, "warn", lambda msg: None):
            self.assertEqual(heavy.acknowledge_collection(Backend(), "j1", 5, [], save_ack=False), {"action": "freed"})


class InfraAttempt(unittest.TestCase):
    def setUp(self):
        patch(self, heavy, "_INFRA_ATTEMPT", heavy._INFRA_ATTEMPT)
        self.logged = []
        patch(self, heavy, "log_job", lambda rec: self.logged.append(dict(rec)))
        self.stderr = io.StringIO()
        quiet = redirect_stderr(self.stderr)
        quiet.__enter__()
        self.addCleanup(quiet.__exit__, None, None, None)

    def test_a_retry_within_the_budget_records_and_raises(self):
        attempts(limit=1, root_job="root1")
        rec = {"class": "compute", "job": "j1"}
        with self.assertRaises(heavy.InfraRetry):
            heavy.retry_attempt(rec, {}, "h1", "copy-in failed", True)
        self.assertEqual(self.logged, [dict(rec)])
        self.assertEqual({k: rec[k] for k in ("host", "exit", "attempt_class", "attempt_reason", "attempt", "root_job",
                                              "retrying", "command_started")},
                         {"host": "h1", "exit": 98, "attempt_class": "infra", "attempt_reason": "copy-in failed",
                          "attempt": 1, "root_job": "root1", "retrying": True, "command_started": True})
        self.assertEqual(self.stderr.getvalue(), "[heavy] infra retry 1/1 after h1: compute (copy-in failed)\n")
        found = context()
        self.assertEqual((found["index"], found["failed_hosts"], found["last_failure"]["job"]), (1, ["h1"], "j1"))

    def test_a_spent_budget_returns_false_and_records_the_attempt(self):
        attempts(limit=1, index=1)
        rec = {"class": "compute"}
        self.assertFalse(heavy.retry_attempt(rec, {}, "h1", "why", False))
        self.assertEqual((rec["exit"], rec["attempt"], self.logged), (98, 2, []))

    def test_a_hard_pin_retries_only_on_its_host_or_a_named_placement(self):
        attempts(limit=2)
        self.assertFalse(heavy.retry_attempt({"class": "c", "hard_pin": True}, {}, "h1", "why", False))
        with self.assertRaises(heavy.InfraRetry):
            heavy.retry_attempt({"class": "c", "hard_pin": True}, {}, "h1", "why", False, same_host=True)
        self.assertEqual(context()["failed_hosts"], [])
        with self.assertRaises(heavy.InfraRetry):
            heavy.retry_attempt({"class": "c", "hard_pin": True, "retry_placement": "other_host"}, {}, "h2", "why", False)
        self.assertEqual(context()["failed_hosts"], ["h2"])

    def test_a_single_attempt_or_no_host_never_retries(self):
        attempts(limit=2, single_attempt=True)
        self.assertFalse(heavy.retry_attempt({"class": "c"}, {}, "h1", "why", False))
        attempts(limit=2)
        self.assertFalse(heavy.retry_attempt({"class": "c"}, {}, None, "why", False))

    def remote(self, transport_failed=True):
        backend = mock.Mock(transport_failed=transport_failed)
        backend.name = "h1"
        patch(self, heavy, "settle_prior_attempt", lambda be, job: (heavy.PRIOR_CONTAINED, 0))
        patch(self, heavy, "transport_fields", lambda be: {"ssh_reconnects": 1})
        return backend

    def test_ssh_loss_moves_once_to_another_host(self):
        attempts(limit=0, root_job="r")
        rec = {"class": "compute", "command_exit": 255}
        with self.assertRaises(heavy.InfraRetry):
            heavy.retry_remote_attempt(rec, {}, self.remote(), "j1", "ssh lost", True)
        receipt = {"job": "j1", "host": "h1", "reason": "ssh lost", "transport_exit": 255, "prior_exit_confirmed": True,
                   "prior_exit": "contained", "ssh_reconnects": 1}
        self.assertEqual((rec["ssh_retry"], rec["retry_placement"], rec["host_fault"]), (receipt, "other_host", True))
        self.assertEqual(context()["ssh_retry"], receipt)
        rec = {"class": "compute"}
        self.assertFalse(heavy.retry_remote_attempt(rec, {}, self.remote(), "j2", "ssh lost", True))
        self.assertEqual(rec["retry_blocked"], "SSH failover already used")

    def test_ssh_loss_with_a_single_attempt_is_blocked(self):
        attempts(limit=2, single_attempt=True)
        rec = {"class": "compute"}
        self.assertFalse(heavy.retry_remote_attempt(rec, {}, self.remote(), "j1", "ssh lost", True))
        self.assertEqual(rec["retry_blocked"], "single attempt requested")

    def test_another_infra_failure_uses_the_plain_budget(self):
        attempts(limit=1)
        with self.assertRaises(heavy.InfraRetry):
            heavy.retry_remote_attempt({"class": "c"}, {}, self.remote(transport_failed=False), "j1", "why", True)
        self.assertIsNone(context()["ssh_retry"])


class LeaseHandoff(unittest.TestCase):
    """A staging lease goes to the next process only with a used attempt: only that process adopts it."""

    def leases(self, **state):
        handle = open(os.devnull)
        self.addCleanup(handle.close)
        budget = mock.Mock(handles={"j1": handle})
        patch(self, heavy, "_STAGING_LEASES", [{"budget": budget, "job": "j1", "thread": None}])
        patch(self, heavy, "_INFRA_ATTEMPT", retry.Attempts(**state))
        return json.loads(heavy.infra_context())["leases"], os.get_inheritable(handle.fileno())

    def test_a_pin_notice_alone_passes_no_lease(self):
        self.assertEqual(self.leases(pin_notice_sent=True), ([], False))

    def test_a_used_attempt_passes_the_lease(self):
        leases, inheritable = self.leases(index=1)
        self.assertEqual(([lease["job"] for lease in leases], inheritable), (["j1"], True))


class ReexecContext(unittest.TestCase):
    """HEAVY_INFRA_CONTEXT, as a new heavy process reads it at import."""

    def restored(self, saved, **env):
        code = "import heavy; print(heavy.infra_context())"
        environment = {k: v for k, v in os.environ.items() if not k.startswith("HEAVY_") and not k.endswith("_REQUEUE")}
        environment.update(HEAVY_INFRA_CONTEXT=json.dumps(saved), **env)
        out = subprocess.run([sys.executable, "-c", code], cwd=os.path.join(ROOT, "router"), env=environment,
                             capture_output=True, text=True, check=True).stdout.splitlines()[0]
        found = json.loads(out)
        found["failed_hosts"] = sorted(found["failed_hosts"])
        return found

    SAVED = {"index": 2, "root_job": "root1", "failed_hosts": ["b", "a"], "failed_outside_machines": [],
             "last_failure": {"job": "j1"}, "ssh_retry": {"job": "j1"}, "routed_reason": "a gate option", "leases": [],
             "suite": [["a.test.ts"], ["--exclude", "a.test.ts"], ["npx", "vitest", "run", "a.test.ts"]]}

    def test_a_reexec_resumes_the_budget(self):
        found = self.restored(self.SAVED, HEAVY_REEXEC_COUNT="1")
        self.assertEqual(found, {"index": 2, "root_job": "root1", "leases": [], "failed_hosts": ["a", "b"],
                                 "failed_outside_machines": [], "last_failure": {"job": "j1"}, "last_stage": None,
                                 "ssh_retry": {"job": "j1"}, "routed_reason": "a gate option", "suite": self.SAVED["suite"]})

    def test_a_fresh_call_or_a_bad_index_starts_over(self):
        fresh = {"index": 0, "root_job": None, "leases": [], "failed_hosts": [], "failed_outside_machines": [],
                 "last_failure": None, "last_stage": None, "ssh_retry": None, "routed_reason": None, "suite": None}
        self.assertEqual(self.restored(self.SAVED), fresh)
        self.assertEqual(self.restored(dict(self.SAVED, index=5), HEAVY_REEXEC_COUNT="1"), fresh)
        self.assertEqual(self.restored(["not", "a", "dict"], HEAVY_REEXEC_COUNT="1"), fresh)

    def test_a_context_of_another_release_resumes_the_same_budget(self) -> None:
        """A re-exec can cross a deploy or a rollback: a key this release does not know is ignored and a key the
        other release did not write reads as unset."""
        budget = {"index": 2, "root_job": "root1", "failed_hosts": ["a", "b"], "failed_outside_machines": [],
                  "last_failure": {"job": "j1"}, "ssh_retry": {"job": "j1"}, "routed_reason": "a gate option"}
        other = dict(self.SAVED, home_retry=False, slow_host_retried=False, a_key_of_a_later_release={"x": 1})
        found = self.restored(other, HEAVY_REEXEC_COUNT="1")
        self.assertEqual({key: found[key] for key in budget}, budget)
        found = self.restored({"index": 1}, HEAVY_REEXEC_COUNT="1")
        self.assertEqual({key: found[key] for key in budget},
                         {"index": 1, "root_job": None, "failed_hosts": [], "failed_outside_machines": [],
                          "last_failure": None, "ssh_retry": None, "routed_reason": None})


class RoutingReads(unittest.TestCase):
    """The machine and section reads of the routing config that heavy repeats across its functions."""

    def test_platform_defaults_to_darwin_and_is_lowercase(self):
        for cfg in ({}, {"machines": None}, {"machines": {"m": None}}, {"machines": {"m": {}}},
                    {"machines": {"m": {"platform": ""}}}):
            self.assertEqual(heavy.host_platform("m", cfg), "darwin")
        self.assertEqual(heavy.host_platform("m", {"machines": {"m": {"platform": "Linux"}}}), "linux")

    def test_only_a_host_with_a_storage_budget_reserves_its_write_allowance(self):
        patch(self, heavy, "mac_write_allowance_default", lambda cfg: 7.0)
        self.assertEqual(heavy.host_disk_need("x", {"machines": {}}, 3.0), 3.0)
        self.assertEqual(heavy.host_disk_need("m", {"machines": {"m": {}}}, 3.0), 3.0)
        self.assertEqual(heavy.host_disk_need("m", {"machines": {"m": {"storage_budget": {"cap": 1}}}}, 3.0), 7.0)

    def test_repeated_keys_are_refused_by_every_loader(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "x.json")
            with open(path, "w") as stream:
                stream.write('{"a": 1, "a": 2}')
            with self.assertRaisesRegex(ValueError, 'repeated key "a"'):
                site_config.load(path)
            with self.assertRaisesRegex(fleet_config.ConfigError, r'x\.json: not valid JSON: repeated key "a"'):
                fleet_config._read(path)
            with open(path, "w") as stream:
                stream.write("[1]")
            with self.assertRaisesRegex(fleet_config.ConfigError, r"x\.json: must be a JSON object"):
                fleet_config._read(path)

    def test_the_fleet_resolves_host_defaults(self):
        fleet = fleet_config.load(routing={"machines": {"m1": {}, "m2": {"ssh_host": "m2.lan", "platform": "Linux",
                                                                         "enabled": False}},
                                           "host_tiers": [["m2"]]},
                                  site={"hosts": {"local_alias": "here"}, "enrolled": {}},
                                  defaults_data={"machine": {"platform": "darwin", "backend": "ssh"}, "lanes": []})
        m1, m2 = fleet.machine("m1"), fleet.machine("m2")
        self.assertEqual((m1.ssh_host, m1.platform, m1.backend, m1.priority, m1.enabled), ("m1", "darwin", "ssh", 1, True))
        self.assertEqual((m2.ssh_host, m2.platform, m2.priority, m2.enabled), ("m2.lan", "linux", 0, False))
        self.assertEqual(fleet.known_hosts(), {"m1", "m2", "here"})
        with self.assertRaisesRegex(fleet_config.UnknownName, 'unknown machine "x"; known machines: m1, m2'):
            fleet.machine("x")


if __name__ == "__main__":
    unittest.main()
