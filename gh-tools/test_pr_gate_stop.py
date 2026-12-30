import concurrent.futures
import json
import os
import time
import unittest
from pathlib import Path
from unittest import mock

import test_pr_gate as base

pr_gate = base.pr_gate

MAIN = base.MAIN


def a_later_second():
    """Git's clock one second on, for a commit that must differ from one with the same tree and parent."""
    when = '%d +0000' % (time.time() + 1)
    return mock.patch.dict(os.environ, {'GIT_AUTHOR_DATE': when, 'GIT_COMMITTER_DATE': when})


def settle(gate):
    """Wait for every gate the ticks started, so none still writes the state folder when the test removes it."""
    with gate.lock:
        futures = [waits.future for waits in gate.target_waits.values() if waits.future is not None]
    concurrent.futures.wait(futures, timeout=120)


# The first suite client of a tree with HOLD waits like a job that no host fits, until release or SIGTERM.
HOLDING_HEAVY = '''#!/bin/sh
while [ "$1" != "--" ]; do shift; done
shift
if [ -e HOLD ] && mkdir "$HOLD_DIR/held" 2>/dev/null; then
    trap 'echo "$HEAVY_GATE_PR" >> "$HOLD_DIR/stopped"; exit 143' TERM
    echo $$ >> "$HOLD_DIR/waiting"
    while [ ! -e "$HOLD_DIR/release" ]; do sleep 0.1; done
fi
exec "$@"
'''


class StaleTargetStopTest(unittest.TestCase):
    setUp = base.PrGateTest.setUp
    new_gate = base.PrGateTest.new_gate

    def hold(self):
        self.held = Path(self.tmp.name) / 'hold'
        self.held.mkdir()
        heavy = Path(self.tmp.name) / 'holding-heavy'
        heavy.write_text(HOLDING_HEAVY)
        heavy.chmod(0o755)
        for patcher in (mock.patch.object(pr_gate, 'HEAVY', str(heavy)),
                        mock.patch.dict(os.environ, {'HOLD_DIR': str(self.held)})):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.addCleanup(self.release_all)
        self.gate = self.new_gate(suite_runner=pr_gate.run_graceful)

    def release_all(self):
        (self.held / 'release').touch()
        for pid in self.read('waiting'):
            try:
                os.kill(int(pid), 9)
            except OSError:
                pass

    def read(self, name):
        path = self.held / name
        return path.read_text().split() if path.exists() else []

    def wait_for(self, name, seconds=10):
        deadline = time.monotonic() + seconds
        while not self.read(name) and time.monotonic() < deadline:
            time.sleep(0.05)
        return self.read(name)

    def start_held_pr(self, number):
        head = self.fx.open_pr(number, MAIN, {'HOLD': '', f'pr{number}.py': 'x = 1\n'})
        self.gate.tick()
        self.assertTrue(self.wait_for('waiting'), 'the PR suite client waits for a host')
        return head, base.gate_future(self.gate, head)

    def assert_no_late_status(self, head, old_gate):
        old_gate.result(timeout=30)
        self.assertNotIn('failure', self.fx.states(head))
        self.assertNotIn('error', self.fx.states(head))

    def test_a_new_pr_head_stops_the_old_heads_waiting_client(self):
        self.hold()
        old, old_gate = self.start_held_pr(21)
        client = int(self.read('waiting')[0])
        data = pr_gate.HEAVY_QUEUE_STATE.parent
        pr_gate.failure_records.record(data, dict(job="20261224000002-a2b3", pid=client, attempt_class="cancelled", exit=143))
        new = self.fx.open_pr(21, MAIN, {'pr21.py': 'x = 2\n'})
        self.gate.tick()
        self.assertEqual(self.wait_for('stopped'), ['21'], 'the old head client got SIGTERM')
        self.assert_no_late_status(old, old_gate)
        self.assertEqual(self.fx.states(old), ['pending'])
        with pr_gate.failure_records._journal(data) as db:
            row, = db.execute("SELECT body FROM failures").fetchone()
        self.assertEqual(json.loads(row)['class'], 'superseded')
        self.assertEqual(base.gate_future(self.gate, new).result(timeout=60), 'success')

    def test_a_closed_or_merged_pr_stops_its_waiting_client_and_posts_nothing(self):
        self.hold()
        head, old_gate = self.start_held_pr(22)
        del self.fx.prs[22]
        self.gate.tick()
        self.assertEqual(self.wait_for('stopped'), ['22'], 'the closed PR client got SIGTERM')
        self.assert_no_late_status(head, old_gate)
        self.assertEqual(self.fx.states(head), ['pending'])

    def test_a_retarget_stops_the_old_base_client_and_gates_the_new_base(self):
        ciq_base = self.fx.commit_tree(base.CIQ, self.fx.head(MAIN), {
            'test_ok.py': 'import unittest\nclass T(unittest.TestCase):\n    def test_ok(self): pass\n',
            base.PROJECT_FILE: base.project_file(base.CIQ, base.CIQ_CHECKS),
        })
        self.hold()
        head, old_gate = self.start_held_pr(23)
        self.fx.prs[23]['base']['ref'] = base.CIQ
        self.gate.tick()
        self.assertEqual(self.wait_for('stopped'), ['23'], 'the old base client got SIGTERM')
        self.assert_no_late_status(head, old_gate)
        self.assertIsNot(base.gate_future(self.gate, head), old_gate, 'the new base gate starts at once')
        self.assertEqual(base.gate_future(self.gate, head).result(timeout=60), 'success')
        row = self.gate.store.posted(head)
        self.assertEqual((row['state'], row['base_ref'], row['base']), ('success', base.CIQ, ciq_base))

    def test_a_run_shared_with_an_open_pr_keeps_running(self):
        self.hold()
        files = {'HOLD': '', 'shared.py': 'x = 1\n'}
        closed = self.fx.open_pr(24, MAIN, files)
        with a_later_second():      # a later commit time: another head with the same tree
            kept = self.fx.open_pr(25, MAIN, files)
        self.assertNotEqual(closed, kept)
        self.gate.tick()
        self.assertTrue(self.wait_for('waiting'))
        deadline = time.monotonic() + 10
        while not (self.fx.states(closed) and all(waits.ready for waits in self.gate.target_waits.values())) \
                and time.monotonic() < deadline:   # both gates have asked for the run
            time.sleep(0.05)
        closed_gate = base.gate_future(self.gate, closed)
        del self.fx.prs[24]
        self.gate.tick()
        (self.held / 'release').touch()
        kept_state = base.gate_future(self.gate, kept).result(timeout=60)
        closed_gate.result(timeout=30)
        settle(self.gate)
        self.assertEqual(self.read('stopped'), [], 'a change still waits for the shared run')
        self.assertEqual(kept_state, 'success')
        self.assertEqual(self.fx.states(closed), ['pending'])


if __name__ == '__main__':
    unittest.main()
