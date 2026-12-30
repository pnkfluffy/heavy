"""Heavy's side of a remote job that ended without a command exit: every such end is an infra fault, the receipt
says how the prior attempt was put out of the way, and nothing moves on while its lease can still be live."""
import json
import subprocess
import sys
import time
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "router"))
import heavy


def reply(**status):
    return subprocess.CompletedProcess([], 0, json.dumps(status), "")


LOST = subprocess.CompletedProcess([], 255, "", "Connection closed")


def backend(**cfg):
    return heavy.SSHBackend("fixture", {"base_dir": "/data/router", "runtime_dir": "runtime"}, dict(cfg))


def run(be, replies):
    with mock.patch.object(be, "_ssh", side_effect=replies) as ssh, mock.patch.object(heavy.time, "sleep"), \
            mock.patch.object(heavy, "queue_note"), mock.patch.object(heavy, "mark_down"):
        code = be.run({"job_id": "J1"}, b"")
    return code, [json.loads(call.kwargs["input"])["action"] for call in ssh.call_args_list]


class FakeClock:
    """Monotonic clock that advances only when heavy sleeps, removing wall-clock drift from fence tests."""

    def __init__(self, start=0.0):
        self.now = start

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += max(0.0, seconds)


class PriorHost:
    """A host whose last attempt ended in a transport fault; cancel replies come from `answers`, then None."""

    transport_failed = True
    transport_failure_reason = "remote reply unavailable after SSH reconnects"

    def __init__(self, prior_exit=None, lease_left_s=0.0, answers=(), clock=None):
        self.name = "fixture"
        self.prior_exit = prior_exit
        self.fence_until = (clock.monotonic() if clock is not None else time.monotonic()) + lease_left_s
        self.answers = list(answers)
        self.cancels = []

    def cancel_and_confirm(self, job_id, wait_s):
        self.cancels.append(wait_s)
        return self.answers.pop(0) if self.answers else None


class Failover(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        attempt = heavy.retry.Attempts(index=0, limit=2, root_job="J1")
        for patch in (mock.patch.object(heavy, "_INFRA_ATTEMPT", attempt),
                      mock.patch.object(heavy, "infra_health"), mock.patch.object(heavy, "log_job"),
                      mock.patch.object(heavy, "queue_note"), mock.patch.object(heavy, "FENCE_POLL_S", 0.05),
                      mock.patch.object(heavy.time, "monotonic", side_effect=self.clock.monotonic),
                      mock.patch.object(heavy.time, "sleep", side_effect=self.clock.sleep)):
            patch.start()
            self.addCleanup(patch.stop)

    def settle(self, host):
        rec = {"class": "compute", "command_exit": 255}
        started = self.clock.monotonic()
        try:
            retried = heavy.retry_remote_attempt(rec, {}, host, "J1", "SSH exit 255", True)
        except heavy.InfraRetry:
            retried = True
        return rec, retried, self.clock.monotonic() - started

    def test_an_unconfirmed_prior_exit_holds_the_failover_until_its_lease_must_have_expired(self):
        host = PriorHost(lease_left_s=0.6, clock=self.clock)
        rec, retried, waited = self.settle(host)
        self.assertTrue(retried)
        self.assertGreaterEqual(self.clock.monotonic(), host.fence_until)
        self.assertGreaterEqual(waited, 0.6, "the next attempt started while the prior lease could be live")
        self.assertGreater(len(host.cancels), 1, "the fence keeps asking for a cancel that would end it early")
        self.assertLessEqual(max(host.cancels), 1.0, "a cancel wait must not carry the hold past the lease")
        receipt = rec["ssh_retry"]
        self.assertFalse(receipt["prior_exit_confirmed"])
        self.assertEqual(receipt["prior_exit"], "fenced")
        self.assertGreaterEqual(receipt["fence_wait_s"], 0.5)

    def test_a_used_failover_still_cancels_and_fences_before_exit_98(self):
        heavy._INFRA_ATTEMPT.ssh_retry = {"job": "J0", "host": "first"}
        host = PriorHost(lease_left_s=0.6, clock=self.clock)
        rec, retried, waited = self.settle(host)
        self.assertFalse(retried)
        self.assertEqual(rec["retry_blocked"], "SSH failover already used")
        self.assertTrue(host.cancels, "exit 98 was returned without a cancel request")
        self.assertGreaterEqual(self.clock.monotonic(), host.fence_until)
        self.assertGreaterEqual(waited, 0.6, "exit 98 was returned while the remote lease could be live")
        self.assertEqual((rec["prior_exit"], rec["prior_exit_confirmed"]), ("fenced", False))

    def test_a_single_attempt_fences_before_exit_98(self):
        heavy._INFRA_ATTEMPT.single_attempt = True
        host = PriorHost(lease_left_s=0.4, clock=self.clock)
        rec, retried, waited = self.settle(host)
        self.assertFalse(retried)
        self.assertGreaterEqual(self.clock.monotonic(), host.fence_until)
        self.assertGreaterEqual(waited, 0.4)
        self.assertEqual(rec["prior_exit"], "fenced")

    def test_a_later_cancel_reply_ends_the_fence_early(self):
        for answer, confirmed in (("contained", True), ("group_ended", False)):
            with self.subTest(answer=answer):
                heavy._INFRA_ATTEMPT.index, heavy._INFRA_ATTEMPT.limit = 0, 2
                heavy._INFRA_ATTEMPT.failed_hosts, heavy._INFRA_ATTEMPT.ssh_retry = set(), None
                host = PriorHost(lease_left_s=60, answers=[None, None, answer], clock=self.clock)
                rec, retried, waited = self.settle(host)
                self.assertTrue(retried)
                self.assertLess(waited, 5)
                self.assertEqual(len(host.cancels), 3)
                self.assertEqual(rec["ssh_retry"]["prior_exit"], answer)
                self.assertIs(rec["ssh_retry"]["prior_exit_confirmed"], confirmed)
                self.assertNotIn("fence_wait_s", rec["ssh_retry"])

    def test_an_exit_seen_during_the_run_needs_no_cancel_and_no_wait(self):
        for prior, confirmed in (("contained", True), ("group_ended", False)):
            with self.subTest(prior=prior):
                heavy._INFRA_ATTEMPT.index, heavy._INFRA_ATTEMPT.limit = 0, 2
                heavy._INFRA_ATTEMPT.failed_hosts, heavy._INFRA_ATTEMPT.ssh_retry = set(), None
                host = PriorHost(prior_exit=prior, lease_left_s=60, clock=self.clock)
                rec, retried, waited = self.settle(host)
                self.assertTrue(retried)
                self.assertEqual(waited, 0.0)
                self.assertEqual(host.cancels, [])
                self.assertIs(rec["ssh_retry"]["prior_exit_confirmed"], confirmed)


class RunEnds(unittest.TestCase):
    def test_a_lost_reply_while_cancelling_is_a_transport_fault(self):
        be = backend(remote_reconnect_limit=1)
        code, actions = run(be, [reply(state="running"), LOST, reply(state="running"), LOST])
        self.assertEqual((code, actions[-1]), (255, "cancel"))
        self.assertTrue(be.transport_failed, "255 from a lost cancel exchange read as the command's exit")
        self.assertEqual(heavy.classify_infra("execution", code, "", be.transport_failed)[0], "infra")
        self.assertIsNone(be.prior_exit)

    def test_a_lease_expiry_kill_is_an_infra_fault_not_the_command_exit(self):
        be = backend()
        code, _ = run(be, [reply(state="running"), reply(state="finished", exit=137, exit_reason="lease_expired",
                                                         containment="unproven", group_ended=True)])
        self.assertEqual(code, 255)
        self.assertTrue(be.transport_failed, "the runner's lease kill read as the command's exit 137")
        self.assertEqual(be.transport_failure_reason, "remote client lease expired")
        self.assertEqual(be.prior_exit, "group_ended")

    def test_an_exit_that_the_runner_names_as_not_the_commands_own_is_an_infra_fault(self):
        for status, cause, prior in (
                (dict(exit=137, exit_reason="runner_killed", group_ended=True), "remote runner was killed", "group_ended"),
                (dict(exit=137, exit_reason="runner_killed"), "remote runner was killed", None),
                (dict(exit=0, exit_reason="cancelled", containment="cgroup", group_ended=True), "remote job cancelled",
                 "contained"),
                (dict(exit=1, exit_reason="later_reason"), "remote runner ended the job: later_reason", None)):
            with self.subTest(status=status):
                be = backend()
                code, _ = run(be, [reply(state="finished", **status)])
                self.assertEqual((code, be.transport_failed), (255, True))
                self.assertEqual((be.transport_failure_reason, be.prior_exit), (cause, prior))

    def test_a_recorded_exit_with_nothing_seen_gone_is_fenced_like_no_exit(self):
        be = backend()
        run(be, [reply(state="finished", exit=137, exit_reason="runner_killed", containment="unproven")])
        clock = FakeClock()
        be.fence_until = clock.monotonic() + 0.3
        rec = {"class": "compute", "command_exit": 255}
        started = clock.monotonic()
        with mock.patch.object(heavy, "_INFRA_ATTEMPT", heavy.retry.Attempts(index=0, limit=2, root_job="J1")), \
                mock.patch.object(heavy, "infra_health"), mock.patch.object(heavy, "log_job"), \
                mock.patch.object(heavy, "queue_note"), mock.patch.object(heavy, "FENCE_POLL_S", 0.05), \
                mock.patch.object(heavy.time, "monotonic", side_effect=clock.monotonic), \
                mock.patch.object(heavy.time, "sleep", side_effect=clock.sleep), \
                mock.patch.object(be, "cancel_and_confirm", return_value=None), self.assertRaises(heavy.InfraRetry):
            heavy.retry_remote_attempt(rec, {}, be, "J1", be.transport_failure_reason, True)
        self.assertGreaterEqual(clock.monotonic(), be.fence_until)
        self.assertGreaterEqual(clock.monotonic() - started, 0.3)
        self.assertEqual(rec["ssh_retry"]["prior_exit"], "fenced")

    def test_a_cancelled_job_is_confirmed_only_by_an_emptied_kernel_scope(self):
        for containment, prior in (("cgroup", "contained"), (None, "group_ended")):
            with self.subTest(containment=containment):
                be = backend(remote_reconnect_limit=1)
                finished = dict(state="finished", exit=137, exit_reason="cancelled", group_ended=True)
                if containment:
                    finished["containment"] = containment
                code, _ = run(be, [reply(state="running"), LOST, reply(state="running"), reply(**finished)])
                self.assertEqual(code, 255)
                self.assertTrue(be.transport_failed)
                rec = {"class": "compute", "command_exit": code}
                with mock.patch.object(heavy, "_INFRA_ATTEMPT", heavy.retry.Attempts(index=0, limit=2, root_job="J1")), \
                        mock.patch.object(heavy, "infra_health"), mock.patch.object(heavy, "log_job"), \
                        mock.patch.object(heavy, "queue_note"), mock.patch.object(be, "cancel_and_confirm") as cancel, \
                        self.assertRaises(heavy.InfraRetry):
                    heavy.retry_remote_attempt(rec, {}, be, "J1", be.transport_failure_reason, True)
                cancel.assert_not_called()
                self.assertIs(rec["ssh_retry"]["prior_exit_confirmed"], prior == "contained")
                self.assertEqual(rec["ssh_retry"]["prior_exit"], prior)

    def test_a_missing_supervisor_cancel_is_confirmed_only_with_the_scope_proof(self):
        for extra, prior in (({"containment": "cgroup"}, "contained"), ({}, "group_ended")):
            with self.subTest(extra=extra):
                be = backend()
                answer = reply(state="finished", exit=255, cancellation_confirmed=True, group_ended=True, **extra)
                with mock.patch.object(be, "_ssh", return_value=answer):
                    self.assertEqual(be.cancel_and_confirm("J1"), prior)

    def test_the_fence_ends_a_lease_and_a_margin_after_the_last_exchange(self):
        be = backend(remote_reconnect_s=100)
        before = time.monotonic()
        code, _ = run(be, [reply(state="running"), reply(state="missing")])
        self.assertEqual(code, 255)
        self.assertTrue(be.transport_failed)
        self.assertGreaterEqual(be.fence_until - before, 260 + heavy.LEASE_FENCE_MARGIN_S)
        self.assertLess(be.fence_until - time.monotonic(), 261 + heavy.LEASE_FENCE_MARGIN_S)

    def failover(self, be):
        rec = {"class": "compute", "command_exit": 255}
        started = time.monotonic()
        with mock.patch.object(heavy, "_INFRA_ATTEMPT", heavy.retry.Attempts(index=0, limit=2, root_job="J1")), \
                mock.patch.object(heavy, "infra_health"), mock.patch.object(heavy, "log_job"), \
                mock.patch.object(heavy, "queue_note"), mock.patch.object(heavy.time, "sleep", side_effect=self.held), \
                mock.patch.object(be, "cancel_and_confirm", return_value=None) as cancel, \
                self.assertRaises(heavy.InfraRetry):
            heavy.retry_remote_attempt(rec, {}, be, "J1", "transport failure", True)
        return rec["ssh_retry"], cancel.call_count, time.monotonic() - started

    def held(self, seconds):
        raise AssertionError("a start that launched nothing held the failover for %.0f s" % seconds)

    def test_a_first_start_the_runner_refused_fails_over_without_a_hold(self):
        refused = subprocess.CompletedProcess([], 1, "", "Traceback: manifest length mismatch")
        for name, answer in (("missing", reply(state="missing")), ("protocol error", refused)):
            with self.subTest(start=name):
                be = backend()
                code, actions = run(be, [answer])
                self.assertEqual((code, actions, be.transport_failed), (255, ["start"], True))
                receipt, cancels, waited = self.failover(be)
                self.assertLess(waited, 1, "a start that launched nothing held the failover for its lease")
                self.assertEqual(cancels, 0)
                self.assertEqual((receipt["prior_exit"], receipt["prior_exit_confirmed"]), ("not_started", True))
                self.assertNotIn("fence_wait_s", receipt)

    def test_a_start_retried_after_a_lost_reply_is_still_fenced(self):
        refused = subprocess.CompletedProcess([], 1, "", "Traceback")
        for name, answer in (("missing", reply(state="missing")), ("protocol error", refused)):
            with self.subTest(start=name):
                be = backend()
                code, actions = run(be, [LOST, answer])
                self.assertEqual((code, actions), (255, ["start", "start"]))
                self.assertIsNone(be.prior_exit, "the lost start may have launched the job")
                self.assertGreater(be.fence_until - time.monotonic(), 1000)

    def test_a_first_start_whose_ssh_client_was_killed_is_still_fenced(self):
        for rc in (137, 143):
            with self.subTest(rc=rc):
                be = backend()
                code, actions = run(be, [subprocess.CompletedProcess([], rc, "", "")])
                self.assertEqual((code, actions), (255, ["start"]))
                self.assertIsNone(be.prior_exit, "the request may have reached the runner before the kill")
                self.assertGreater(be.fence_until - time.monotonic(), 1000)

    def test_a_streamed_first_start_is_not_started_only_on_the_runners_own_error_exit(self):
        for rc, prior in ((1, "not_started"), (143, None)):
            with self.subTest(rc=rc):
                class Session:
                    def __init__(self, *args):
                        pass

                    def exchange(self, request, timeout):
                        raise heavy.ssh_transport.DetachedProtocolError("detached SSH exit %d" % rc, rc)

                    def close(self):
                        pass
                be = backend()
                with mock.patch.object(heavy, "LEGACY_OWNER", "fixture"), \
                        mock.patch.object(heavy.ssh_transport, "DetachedSession", Session):
                    code, actions = run(be, [])
                self.assertEqual((code, actions, be.prior_exit), (255, [], prior))

    def test_a_command_exit_is_still_the_command_exit(self):
        be = backend()
        code, _ = run(be, [reply(state="running"), reply(state="finished", exit=137, containment="cgroup")])
        self.assertEqual(code, 137)
        self.assertFalse(be.transport_failed)


if __name__ == "__main__":
    unittest.main()
