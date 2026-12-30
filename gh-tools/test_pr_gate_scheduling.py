import io
import json
import os
import subprocess
import unittest
from concurrent.futures import ThreadPoolExecutor
from queue import Queue
from threading import Event
from unittest import mock

import fast_tools
import gate_project
import test_pr_gate as base

fast_tools.install()


MAIN = base.MAIN
CIQ_TEST = 'import unittest\nclass T(unittest.TestCase):\n    def test_ok(self): pass\n'


def ciq_on_main(fx):
    """Move the queue branch onto main's tip; it keeps its own project file."""
    return fx.commit_tree(base.CIQ, fx.head(MAIN), {'test_ok.py': CIQ_TEST,
                                                    base.PROJECT_FILE: base.project_file(base.CIQ, base.CIQ_CHECKS)})


class GateSchedulingTest(unittest.TestCase):
    setUp = base.PrGateTest.setUp
    enroll = base.PrGateTest.enroll
    legacy_posted = base.PrGateTest.legacy_posted
    new_gate = base.PrGateTest.new_gate

    def test_waiting_callers_get_the_stored_error_when_a_suite_raises(self):
        started, release = Event(), Event()
        suite = gate_project.Suite('ciq', ('true',), None, {})

        def heavy(*args, **kwargs):
            started.set()
            release.wait(5)
            raise RuntimeError('suite crashed')

        with mock.patch.object(self.gate, 'heavy', side_effect=heavy) as run:
            first = self.gate.head_suite_pool.submit(self.gate.run_suite, suite, (('.', 't'),))
            try:
                self.assertTrue(started.wait(5))
                waiters = [self.gate.suite_pool.submit(self.gate.run_suite, suite, (('.', 't'),)) for _ in range(4)]
            finally:
                release.set()
            row = first.result(timeout=5)
            self.assertEqual(row['verdict'], 'error')
            self.assertIn('suite crashed', row['reason'])
            self.assertEqual(self.gate.store.suite(base.pr_gate.suite_key(suite, (('.', 't'),))), row)
            self.assertEqual([future.result(timeout=5) for future in waiters], [row] * len(waiters))
            run.assert_called_once()

    def test_superseded_heads_release_the_worker_and_drop_queued_suites(self):
        self.enroll()
        gate = self.gate
        gate.head_target_pool = ThreadPoolExecutor(1)
        gate.head_suite_pool = ThreadPoolExecutor(1)
        started, release, runs = Event(), Event(), Queue()
        heads = []

        def heavy(suite, inputs, attempt, pr_number, stop=None):
            runs.put((suite.id, inputs[0][1]))
            if (suite.id, inputs[0][1]) == ('router', trees[0]):
                started.set()
                release.wait()
            return {'verdict': 'pass'}

        trees = []
        with mock.patch.object(gate, 'heavy', side_effect=heavy):
            try:
                for number in range(3):
                    heads.append(self.fx.commit_tree(MAIN, self.fx.head(MAIN), {f'head{number}.txt': 'x\n'}))
                    trees.append(base.git(self.fx.origin, 'rev-parse', heads[-1] + '^{tree}'))
                    self.assertEqual(gate.tick(), 1)
                    if number == 0:
                        self.assertTrue(started.wait(5))
                old, middle, latest = heads
                for sha, replacement in ((old, middle), (middle, latest)):
                    self.assertEqual(base.gate_future(gate, sha).result(timeout=3), 'error')
                    self.assertIn('superseded by ' + replacement, gate.store.posted(sha)['description'])
                self.assertTrue(gate.busy())
            finally:
                release.set()
                gate.head_target_pool.shutdown()
                gate.head_suite_pool.shutdown()
        self.assertEqual(gate.store.posted(latest)['state'], 'success')
        self.assertEqual(list(runs.queue), [('router', trees[0])] + [
            (suite, trees[2]) for suite in ('router', 'router-mac', 'dashboard', 'export')])


class OnDemandGateTest(unittest.TestCase):
    setUp = base.PrGateTest.setUp
    enroll = base.PrGateTest.enroll
    legacy_posted = base.PrGateTest.legacy_posted
    new_gate = base.PrGateTest.new_gate

    def test_retargeting_a_green_pr_starts_a_gate_on_the_new_base(self):
        ciq_base = ciq_on_main(self.fx)
        head = self.fx.open_pr(9, MAIN, {'pr9.py': 'x = 3\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])

        self.fx.prs[9]['base']['ref'] = base.CIQ
        release = Event()
        with ThreadPoolExecutor(1) as pool, mock.patch.object(self.gate, 'target_pool', pool), \
                mock.patch.object(self.gate, 'heavy', wraps=self.gate.heavy) as heavy:
            pool.submit(release.wait)
            try:
                self.gate.tick()
                self.assertEqual(self.fx.states(head), ['pending', 'success', 'pending'])
            finally:
                release.set()
            base.gate_future(self.gate, head).result(timeout=10)
        self.assertTrue(any(call.args[3] == 9 for call in heavy.call_args_list))
        self.assertEqual(self.fx.states(head), ['pending', 'success', 'pending', 'success'])
        row = self.gate.store.posted(head)
        self.assertEqual((row['base_ref'], row['base']), (base.CIQ, ciq_base))

    def test_retargeting_keeps_pending_when_an_old_gate_finishes(self):
        ciq_base = ciq_on_main(self.fx)
        head = self.fx.open_pr(9, MAIN, {'pr9.py': 'x = 3\n'})
        started, release = Event(), Event()
        run = self.gate.heavy

        def hold_pr_suite(suite, inputs, attempt, pr_number, stop=None):
            if pr_number == 9:
                started.set()
                release.wait()
            return run(suite, inputs, attempt, pr_number, stop=stop)

        with mock.patch.object(self.gate, 'heavy', side_effect=hold_pr_suite):
            self.gate.tick(pr_number=9)
            try:
                self.assertTrue(started.wait(5))
                old = base.gate_future(self.gate, head)
                self.fx.prs[9]['base']['ref'] = base.CIQ
                self.gate.tick(pr_number=9)
                self.assertEqual(self.fx.states(head), ['pending', 'pending'])
            finally:
                release.set()
            old.result(timeout=10)
            base.gate_future(self.gate, head).result(timeout=10)
        self.assertEqual(self.fx.states(head), ['pending', 'pending', 'success'])
        row = self.gate.store.posted(head)
        self.assertEqual((row['base_ref'], row['base']), (base.CIQ, ciq_base))

    def test_migrated_pr_recheck_stays_stale_and_detects_retarget_after_restart(self):
        main_base = self.fx.head(MAIN)
        ciq_base = ciq_on_main(self.fx)
        head = self.fx.open_pr(9, MAIN, {'pr9.py': 'x = 3\n'})
        self.legacy_posted(head, {
            'state': 'rechecking', 'description': 'PR 9: router pass', 'base': main_base,
            'key': 'ciq:' + '0' * 40, 'at': '2026-01-27T07:00:00+00:00',
        })

        self.gate.tick(wait=True, pr_number=9)
        self.assertEqual(self.fx.states(head), [])
        row = self.gate.store.posted(head)
        self.assertEqual((row['state'], row['base_ref'], row.get('base')), ('success', MAIN, None))

        restarted = self.new_gate()
        self.fx.prs[9]['base']['ref'] = base.CIQ
        restarted.tick(wait=True, pr_number=9)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        row = restarted.store.posted(head)
        self.assertEqual((row['base_ref'], row['base']), (base.CIQ, ciq_base))

    def test_legacy_recheck_with_ambiguous_summary_gets_a_fresh_gate(self):
        ciq_base = ciq_on_main(self.fx)
        head = self.fx.open_pr(9, MAIN, {'pr9.py': 'x = 3\n'})
        self.fx.prs[9]['base']['ref'] = base.CIQ
        self.legacy_posted(head, {
            'state': 'rechecking', 'description': 'PR 9: ciq pass, router pass, changed-mac pass',
            'key': 'ciq:' + '0' * 40, 'at': '2026-01-27T07:00:00+00:00',
        })

        self.gate.tick(wait=True, pr_number=9)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertEqual(self.gate.store.posted(head)['base'], ciq_base)

    def test_main_head_stays_green_while_its_companion_is_rechecked(self):
        reported = []

        def observe(suite, inputs, attempt, pr_number, stop=None):
            if suite.id == 'export' and pr_number is None and inputs[0][1] == main_tree:
                reported.append(self.gate.store.posted(main)['state'])
            return run(suite, inputs, attempt, pr_number, stop=stop)

        self.gate.tick(wait=True)
        main = self.fx.head(MAIN)
        main_tree = base.git(self.fx.origin, 'rev-parse', main + '^{tree}')
        self.fx.commit_tree(base.CIQ, self.fx.head(base.CIQ), {'more.txt': 'x\n'})
        run = self.gate.heavy
        with mock.patch.object(self.gate, 'heavy', side_effect=observe):
            self.gate.tick(wait=True)
        self.assertIn('rechecking', reported)
        self.assertEqual(self.fx.states(main), ['pending', 'success'])
        self.assertEqual(self.gate.store.posted(main)['state'], 'success')

    def test_green_pr_rechecks_only_on_request_after_a_base_move(self):
        gate_module = base.pr_gate
        head = self.fx.open_pr(9, MAIN, {'router.py': 'x = 3\n'})
        self.gate.tick(wait=True)
        original = self.gate.store.posted(head)
        original_base = self.fx.head(MAIN)
        moved_base = self.fx.commit_tree(MAIN, original_base, {'other.py': 'y = 1\n'})
        with mock.patch.object(self.gate, 'heavy', wraps=self.gate.heavy) as heavy:
            self.gate.tick(wait=True)
            self.assertTrue(heavy.call_args_list, 'the new branch head still runs')
            self.assertFalse([call for call in heavy.call_args_list if call.args[3] == 9],
                             'a base move starts no PR suites')
        self.assertEqual(self.gate.store.posted(head), original)
        self.assertEqual(original['base'], original_base)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])

        out = io.StringIO()
        pr = self.fx.prs[9]
        pr['base']['sha'] = moved_base
        with mock.patch.object(gate_module, 'state_for_repo', return_value=self.state), \
                mock.patch.object(gate_module.site_config, 'gate_home', return_value=os.environ['HOME']), \
                mock.patch.object(gate_module.subprocess, 'run', side_effect=lambda *args, **kwargs:
                                  subprocess.CompletedProcess([], 0, json.dumps(pr), '')), mock.patch('sys.stdout', out):
            self.assertEqual(gate_module.main(['status', '9']), 0)
            report = json.loads(out.getvalue())
            self.assertEqual(report['posted']['base'], original['base'])
            self.assertTrue(report['stale'])
            pr['base']['sha'] = original_base
            out.seek(0)
            out.truncate()
            self.assertEqual(gate_module.main(['status', '9']), 0)
            self.assertFalse(json.loads(out.getvalue())['stale'])
            pr['base']['ref'] = base.CIQ
            out.seek(0)
            out.truncate()
            self.assertEqual(gate_module.main(['status', '9']), 0)
            self.assertTrue(json.loads(out.getvalue())['stale'])
            self.assertEqual(gate_module.main(['rerun', '9']), 0)
        pr['base'].update(ref=MAIN, sha=moved_base)
        with mock.patch.object(self.gate, 'heavy', wraps=self.gate.heavy) as heavy:
            self.gate.tick(wait=True)
            self.assertTrue(any(call.args[3] == 9 for call in heavy.call_args_list), 'the request starts PR suites')
        self.assertEqual(self.gate.store.posted(head)['base'], moved_base)
        self.assertEqual(self.fx.states(head), ['pending', 'success', 'pending', 'success'])

        newest_base = self.fx.commit_tree(MAIN, moved_base, {'tests/run.sh': 'exit 1\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.gate.store.posted(head)['base'], moved_base)
        (self.state / 'rerun' / head).write_text('now\n')
        self.gate.tick(wait=True)
        self.assertEqual(self.gate.store.posted(head)['base'], newest_base)
        self.assertEqual(self.fx.states(head)[-2:], ['pending', 'failure'])

        red = self.gate.store.posted(head)
        fixed_base = self.fx.commit_tree(MAIN, newest_base, {'tests/run.sh': 'exit 0\n', 'base.txt': 'fix\n'})
        with mock.patch.object(self.gate, 'heavy', wraps=self.gate.heavy) as heavy:
            self.gate.tick(wait=True)
            self.assertFalse([call for call in heavy.call_args_list if call.args[3] == 9],
                             'a base move starts no suites for a PR with a final failure')
        self.assertEqual(self.gate.store.posted(head), red)

        new_head = self.fx.open_pr(9, MAIN, {'router.py': 'x = 4\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.gate.store.posted(new_head)['base'], fixed_base)
        self.assertEqual(self.fx.states(new_head), ['pending', 'success'])
