"""Between full passes the service asks `git ls-remote` every few seconds and passes at once when a head moved: the
repository that moved alone, with its probe taken before the pass, and every repository of a pass at the same time."""
import os
import signal
import threading
import time
import unittest
from unittest import mock

import test_pr_gate as base

pr_gate = base.pr_gate


class ProbeTest(unittest.TestCase):
    def setUp(self):
        self.addCleanup(signal.signal, signal.SIGTERM, signal.getsignal(signal.SIGTERM))
        patcher = mock.patch.object(pr_gate, 'log')
        patcher.start()
        self.addCleanup(patcher.stop)

    def gate(self, probes):
        gate = mock.Mock(slug='x/y')
        gate.busy.return_value = False
        gate.tick.return_value = 0
        gate.probe.side_effect = probes
        return gate

    def test_a_moved_head_ends_the_wait_long_before_the_interval(self):
        stopping = threading.Event()
        gate = self.gate(['a', 'a', 'a', 'b'])
        started = time.monotonic()
        self.assertEqual(pr_gate.wait_for_change([gate], 3600, 0.01, stopping, {}), [gate])
        self.assertLess(time.monotonic() - started, 5)
        self.assertEqual(gate.probe.call_count, 4)

    def test_only_the_repository_that_moved_is_named(self):
        still, moved = self.gate(['a'] * 1000), self.gate(['a', 'a', 'b'])
        still.slug, moved.slug = 'x/still', 'x/moved'
        self.assertEqual(pr_gate.wait_for_change([still, moved], 3600, 0.01, threading.Event(), {}), [moved])

    def test_a_push_during_the_pass_is_seen_by_the_first_probe_after_it(self):
        """The probe from before the pass is the baseline: taken after the pass, the push was the baseline and waited
        for the next full pass."""
        gate = self.gate(['after the push'] * 10)
        seen = {'x/y': 'before the pass'}
        self.assertEqual(pr_gate.wait_for_change([gate], 3600, 0.01, threading.Event(), seen), [gate])
        self.assertEqual(gate.probe.call_count, 1)

    def test_a_probe_that_failed_before_the_pass_is_recorded_at_the_next_answer(self):
        gate = self.gate([None, 'a', 'a', 'b'])
        seen = {'x/y': None}
        self.assertEqual(pr_gate.wait_for_change([gate], 3600, 0.01, threading.Event(), seen), [gate])
        self.assertEqual(gate.probe.call_count, 4, 'the first answer is where it is, not a move')

    def test_no_answer_never_counts_as_a_change(self):
        stopping = threading.Event()
        gate = self.gate(['a', None, OSError('network'), 'a'] + ['a'] * 1000)
        started = time.monotonic()
        self.assertFalse(pr_gate.wait_for_change([gate], 0.2, 0.01, stopping, {}))
        self.assertGreaterEqual(time.monotonic() - started, 0.2, 'it waited the whole interval')

    def test_sigterm_ends_the_wait(self):
        stopping = threading.Event()
        threading.Timer(0.05, stopping.set).start()
        self.assertTrue(pr_gate.wait_for_change([self.gate(['a'] * 1000)], 3600, 1, stopping, {}))

    def test_probe_zero_waits_the_interval_without_asking(self):
        stopping = threading.Event()
        gate = self.gate(['a'] * 10)
        self.assertEqual(pr_gate.wait_for_change([gate], 0.05, 0, stopping, {}), [])
        self.assertEqual(gate.probe.call_count, 0)

    def test_probe_asks_git_for_the_served_branches_and_pr_heads(self):
        calls = []

        def runner(cmd, **kwargs):
            calls.append(cmd)
            return mock.Mock(returncode=0, stdout='abc\trefs/heads/main\n')
        gate = mock.Mock(row={'branch': 'main', 'gate_branches': ['release']}, origin='https://github.com/x/y.git',
                         run_cmd=runner)
        self.assertEqual(pr_gate.Gate.probe(gate), 'abc\trefs/heads/main\n')
        self.assertEqual(calls, [['git', 'ls-remote', 'https://github.com/x/y.git', 'refs/heads/main',
                                  'refs/heads/release', 'refs/pull/*/head']])
        gate.run_cmd = lambda cmd, **kwargs: mock.Mock(returncode=128, stdout='')
        self.assertIsNone(pr_gate.Gate.probe(gate))
        gate.row = None
        self.assertIsNone(pr_gate.Gate.probe(gate))


class PassTest(unittest.TestCase):
    """serve: which repositories a pass visits, and when."""

    def setUp(self):
        self.addCleanup(signal.signal, signal.SIGTERM, signal.getsignal(signal.SIGTERM))
        for patcher in (mock.patch.object(pr_gate, 'log'), mock.patch.object(pr_gate, 'release_of', return_value='same')):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.passes = []        # the slug of each pass, in order

    def gate(self, slug, probes, on_tick=None):
        gate = mock.Mock(slug=slug)
        gate.busy.return_value = False
        answers = iter(probes)
        gate.probe.side_effect = lambda: next(answers, probes[-1])

        def tick():
            self.passes.append(slug)
            return on_tick() if on_tick else 0
        gate.tick.side_effect = tick
        return gate

    def stop_after(self, count):
        def tick():
            if len(self.passes) >= count:
                os.kill(os.getpid(), signal.SIGTERM)
            return 0
        return tick

    def test_a_moved_repository_gets_a_pass_alone(self):
        # a: before pass 1, then the same. b: before pass 1, the same once, then moved, then the same.
        first = self.gate('x/a', ['a1'], on_tick=self.stop_after(3))
        second = self.gate('x/b', ['b1', 'b1', 'b2', 'b2'], on_tick=self.stop_after(3))
        self.assertEqual(pr_gate.serve(3600, gates=[first, second], probe=0.01), 0)
        self.assertEqual(sorted(self.passes[:2]), ['x/a', 'x/b'], 'the first pass is a full one')
        self.assertEqual(self.passes[2:], ['x/b'], 'then only the repository that moved')

    def test_the_probe_is_taken_before_the_pass(self):
        order = []
        gate = self.gate('x/a', ['a1'], on_tick=lambda: os.kill(os.getpid(), signal.SIGTERM) or 0)
        gate.probe.side_effect = lambda: order.append('probe') or 'a1'
        tick = gate.tick.side_effect
        gate.tick.side_effect = lambda: order.append('pass') or tick()
        pr_gate.serve(3600, gates=[gate], probe=0.01)
        self.assertEqual(order[:2], ['probe', 'pass'])

    def test_a_full_pass_still_comes_each_interval(self):
        gate = self.gate('x/a', ['a1'], on_tick=self.stop_after(3))
        started = time.monotonic()
        pr_gate.serve(0.05, gates=[gate], probe=0.01)
        self.assertEqual(self.passes, ['x/a'] * 3)
        self.assertGreaterEqual(time.monotonic() - started, 0.1)

    def test_the_repositories_of_a_pass_run_at_the_same_time(self):
        """Each pass waits until the other one has started: one after the other, the first would wait forever."""
        both = threading.Barrier(2, timeout=10)

        def tick():
            both.wait()
            if len(self.passes) >= 2:
                os.kill(os.getpid(), signal.SIGTERM)
            return 0
        gates = [self.gate('x/a', ['a1'], on_tick=tick), self.gate('x/b', ['b1'], on_tick=tick)]
        self.assertEqual(pr_gate.serve(3600, gates=gates, probe=0.01), 0)
        self.assertEqual(sorted(self.passes), ['x/a', 'x/b'])

    def test_a_pass_that_fails_leaves_the_other_repositories_their_pass(self):
        def broken():
            raise RuntimeError('GitHub is down')
        gates = [self.gate('x/a', ['a1'], on_tick=broken),
                 self.gate('x/b', ['b1'], on_tick=lambda: os.kill(os.getpid(), signal.SIGTERM) or 0)]
        self.assertEqual(pr_gate.serve(3600, gates=gates, probe=0.01), 0)
        self.assertEqual(sorted(self.passes), ['x/a', 'x/b'])


class SkipLogTest(unittest.TestCase):
    """A pass comes every few seconds, and people read the log: it names a skipped PR once for each head and reason."""
    setUp = base.PrGateTest.setUp
    new_gate = base.PrGateTest.new_gate

    def test_a_skipped_pr_is_logged_once_and_again_when_its_head_changes(self):
        self.fx.open_pr(5, base.MAIN, {'proof.txt': 'off the list\n'}, pusher='mallory')
        with mock.patch.object(pr_gate, 'log') as log:
            for _ in range(3):
                self.gate.tick(wait=True)
            skips = [call for call in log.call_args_list if call.args[0].startswith('skip x/y PR #5')]
            self.assertEqual(len(skips), 1)
            self.fx.open_pr(5, base.MAIN, {'proof.txt': 'again\n'}, pusher='mallory')
            self.gate.tick(wait=True)
            self.gate.tick(wait=True)
            skips = [call for call in log.call_args_list if call.args[0].startswith('skip x/y PR #5')]
            self.assertEqual(len(skips), 2)


if __name__ == '__main__':
    unittest.main()
