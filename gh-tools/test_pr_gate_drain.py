"""SIGTERM (systemctl stop and restart) and a new release start no gate; the gates in flight post first (pr_gate.serve)."""
import os
import signal
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

import test_pr_gate as base
import test_pr_gate_stop as stop

pr_gate = base.pr_gate
MAIN = base.MAIN


class DrainTest(unittest.TestCase):
    def setUp(self):
        self.addCleanup(signal.signal, signal.SIGTERM, signal.getsignal(signal.SIGTERM))
        for patcher in (mock.patch.object(pr_gate, 'log'), mock.patch.object(pr_gate, 'DRAIN_POLL_S', 0.01)):
            patcher.start()
            self.addCleanup(patcher.stop)

    def fake_gate(self, busy_passes, on_tick=None):
        gate = mock.Mock(slug='x/y')
        state = {'busy': busy_passes}

        def busy():
            state['busy'] -= 1
            return state['busy'] >= 0
        gate.busy.side_effect = busy
        gate.tick.side_effect = on_tick or (lambda: 0)
        return gate, state

    def test_serve_gives_back_the_sigterm_handler_it_found(self):
        gate, _ = self.fake_gate(0)
        marker = lambda *_: None
        signal.signal(signal.SIGTERM, marker)
        with mock.patch.object(pr_gate, 'release_of', side_effect=['old', 'new']):
            self.assertEqual(pr_gate.serve(0, gates=[gate]), 0)
        self.assertIs(signal.getsignal(signal.SIGTERM), marker)
        gate.tick.side_effect = KeyboardInterrupt
        with mock.patch.object(pr_gate, 'release_of', return_value='same'), self.assertRaises(KeyboardInterrupt):
            pr_gate.serve(0, gates=[gate])
        self.assertIs(signal.getsignal(signal.SIGTERM), marker)

    def test_sigterm_starts_no_gate_and_exits_after_the_gates_in_flight(self):
        gate, state = self.fake_gate(3, on_tick=lambda: os.kill(os.getpid(), signal.SIGTERM) or 1)
        with mock.patch.object(pr_gate, 'release_of', return_value='same'):
            started = time.monotonic()
            self.assertEqual(pr_gate.serve(3600, gates=[gate]), 0)
        gate.tick.assert_called_once_with()
        self.assertEqual(state['busy'], -1, 'it exited only once busy() was False')
        self.assertLess(time.monotonic() - started, 30, 'SIGTERM ends the 3600 s wait between passes')

    def test_a_new_release_starts_no_gate_while_new_heads_keep_coming(self):
        gate, state = self.fake_gate(2, on_tick=lambda: 1)
        with mock.patch.object(pr_gate, 'release_of', side_effect=['old', 'new']):
            self.assertEqual(pr_gate.serve(0, gates=[gate]), 0)
        gate.tick.assert_called_once_with()
        self.assertEqual(state['busy'], -1)

    def test_the_wait_for_the_gates_in_flight_sleeps_between_looks(self):
        gate, _ = self.fake_gate(5, on_tick=lambda: os.kill(os.getpid(), signal.SIGTERM) or 1)
        with mock.patch.object(pr_gate, 'release_of', return_value='same'), \
                mock.patch.object(pr_gate.time, 'sleep') as sleep:
            pr_gate.serve(3600, gates=[gate])
        self.assertEqual(sleep.call_args_list, [mock.call(0.01)] * 5)

    def test_the_unit_signals_only_the_gate_process_and_waits_for_its_gates(self):
        unit = (Path(__file__).resolve().parents[1] / 'systemd' / 'cr-pr-gate.service').read_text()
        self.assertIn('\nKillMode=mixed\n', unit)
        self.assertIn('\nTimeoutStopSec=1800\n', unit)
        install = unit.split('# Install', 1)[1].split('[Unit]', 1)[0]
        self.assertIn('a link to the unit', install, 'a link, so a deploy changes the unit too')
        self.assertNotIn('cp systemd/', install, 'a hand copy drifts from the release')


class DrainRunsTest(unittest.TestCase):
    """The real gate: SIGTERM while a PR's suite client waits."""
    setUp = base.PrGateTest.setUp
    new_gate = base.PrGateTest.new_gate
    hold = stop.StaleTargetStopTest.hold
    release_all = stop.StaleTargetStopTest.release_all
    read = stop.StaleTargetStopTest.read
    wait_for = stop.StaleTargetStopTest.wait_for

    def test_sigterm_lets_the_pr_in_flight_post_and_gates_no_later_pr(self):
        self.addCleanup(signal.signal, signal.SIGTERM, signal.getsignal(signal.SIGTERM))
        self.hold()
        first = self.fx.open_pr(31, MAIN, {'HOLD': '', 'pr31.py': 'x = 1\n'})
        seen, draining, busy = {}, threading.Event(), self.gate.busy

        def busy_once_draining():
            draining.set()
            return busy()
        self.gate.busy = busy_once_draining

        def restart():
            try:
                seen['waiting'] = self.wait_for('waiting', 60)
                seen['later'] = self.fx.open_pr(32, MAIN, {'pr32.py': 'x = 1\n'})
            finally:
                os.kill(os.getpid(), signal.SIGTERM)
                draining.wait(60)
                seen['before the release'] = list(self.fx.states(first))
                (self.held / 'release').touch()
        helper = threading.Thread(target=restart)
        helper.start()
        with mock.patch.object(pr_gate, 'release_of', return_value='same'), \
                mock.patch.object(pr_gate, 'DRAIN_POLL_S', 0.01):
            self.assertEqual(pr_gate.serve(3600, gates=[self.gate]), 0)
        helper.join(30)
        self.assertTrue(seen.get('waiting'), 'the PR suite client waits')
        self.assertEqual(seen['before the release'], ['pending'], 'serve waited for the gate in flight')
        self.assertEqual(self.fx.states(first), ['pending', 'success'])
        self.assertEqual(self.read('stopped'), [], 'the suite client got no signal')
        self.assertEqual(self.fx.states(seen['later']), [])
        self.assertFalse(self.gate.busy())


if __name__ == '__main__':
    unittest.main()
