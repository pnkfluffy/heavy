"""The Domain 3 invariants of the PR gate, each as the counterexample that once broke it (the formal audit).

W01 a cached verdict answers only for the same command; W02/S3 no gate posts success for a suite that never
finished, and a stale gate never becomes live again; W03 one commit has one stable status; W04 only enrolled branches
pushed by an allowed account run; W06/W08 one process owns a state folder.
"""
import concurrent.futures
import json
import subprocess
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

import gate_state
import test_pr_gate as base

pr_gate = base.pr_gate
MAIN, CIQ, PROJECT_FILE, project_file = base.MAIN, base.CIQ, base.PROJECT_FILE, base.project_file


def check(check_id, script, **extra):
    return {'id': check_id, 'run': ['/bin/sh', '-c', script], 'when': 'always', 'seconds': 30, **extra}


class InlinePool:
    """A pool whose worker runs the gate before submit() returns: the latest a gate thread can start."""

    def submit(self, fn, *args, **kwargs):
        future = concurrent.futures.Future()
        future.set_running_or_notify_cancel()
        try:
            future.set_result(fn(*args, **kwargs))
        except BaseException as error:  # noqa: BLE001
            future.set_exception(error)
        return future

    def shutdown(self):
        pass


class GateInvariantTest(unittest.TestCase):
    setUp = base.PrGateTest.setUp
    new_gate = base.PrGateTest.new_gate
    gate_on = base.PrGateTest.gate_on
    enroll = base.PrGateTest.enroll

    # W01 / R2
    def test_a_cached_pass_never_answers_for_a_changed_command(self):
        old = [check('router', 'exit 0'), base.MAIN_CHECKS[3]]
        new = [check('router', 'echo the new command fails; exit 1'), base.MAIN_CHECKS[3]]
        parent = self.gate_on(MAIN, old)
        head = self.fx.open_pr(70, MAIN, {PROJECT_FILE: project_file(MAIN, new)})
        self.gate.tick(wait=True, pr_number=70)
        self.assertEqual(self.fx.states(head)[-1], 'success', "the PR runs its base's command")
        time.sleep(1.1)     # a squash landing of the same change: the PR's merge tree, another commit
        landed = self.fx.commit_tree(MAIN, parent, {PROJECT_FILE: project_file(MAIN, new)})
        del self.fx.prs[70]
        self.gate.tick(wait=True)
        row = self.gate.store.posted(landed)
        self.assertEqual(row['state'], 'failure', row['description'])
        self.assertIn('router fail', row['description'])

    def test_every_suite_key_names_its_command_env_os_and_folders(self):
        inputs = (('.', 'a' * 40), ('.ciq-src', 'b' * 40))
        suite = pr_gate.gate_project.Suite('router', ('/bin/sh', 'tests/run.sh'), None, {})
        variants = [suite, suite._replace(argv=('/bin/sh', 'tests/run.sh', '--fast')),
                    suite._replace(env={'A': '1'}), suite._replace(env={'A': '2'}), suite._replace(os='darwin')]
        keys = {pr_gate.suite_key(one, inputs) for one in variants}
        keys.add(pr_gate.suite_key(suite, (('.', 'a' * 40), ('.other-src', 'b' * 40))))
        self.assertEqual(len(keys), len(variants) + 1)
        self.assertEqual(pr_gate.suite_key(suite._replace(env={'A': '1', 'B': '2'}), inputs),
                         pr_gate.suite_key(suite._replace(env={'B': '2', 'A': '1'}), inputs), 'env order is not identity')
        self.assertEqual(pr_gate.suite_trees(pr_gate.suite_key(suite, inputs)), 'a' * 40 + '+' + 'b' * 40)

    # W02 / S1
    def test_a_suite_verdict_outside_the_known_verdicts_never_posts_success(self):
        head = self.fx.open_pr(71, MAIN, {'x.py': 'x = 1\n'})
        for verdict in ('stopped', 'surprise', None):
            with self.subTest(verdict=verdict), mock.patch.object(
                    pr_gate.Gate, 'run_suite', lambda *args, **kwargs: {'verdict': verdict, 'log': 'x.log'}):
                pr_gate.forget(self.gate.store, head)
                self.gate.tick(wait=True, pr_number=71)
                self.assertEqual(self.gate.store.posted(head)['state'], 'error')
        self.assertNotIn('success', self.fx.states(head))

    def test_a_gate_that_starts_before_submit_returns_is_never_stopped_as_stale(self):
        held, release = Path(self.tmp.name) / 'HELD', threading.Event()

        def holding(argv, *, cwd, env, stdout, stderr, timeout, stop=None):
            if (Path(cwd) / 'HOLD').exists():
                held.touch()
                while not release.wait(0.02):
                    if stop is not None and stop.is_set():
                        return pr_gate.SuiteRun(None)
            return pr_gate.SuiteRun(subprocess.run(argv, cwd=cwd, env=env, stdout=stdout, stderr=stderr).returncode)

        files = {'HOLD': '', 'tests/run.sh': 'echo broken; exit 1\n', 'shared.py': 'x = 1\n'}
        self.fx.open_pr(24, MAIN, files)
        time.sleep(1.1)
        kept = self.fx.open_pr(25, MAIN, files)       # another head, the same merge tree: shared suite runs
        pr25 = self.fx.prs.pop(25)
        gate = self.new_gate(suite_runner=holding)
        gate.tick()
        deadline = time.monotonic() + 20
        while not held.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        self.fx.prs[25] = pr25
        del self.fx.prs[24]
        gate.target_pool = InlinePool()
        threading.Timer(3, release.set).start()
        gate.tick()
        row = gate.store.posted(kept)
        self.assertEqual(row['state'], 'failure', row['description'])
        self.assertNotIn('stopped', row['description'])

    # S3
    def test_a_reopened_pr_never_reuses_a_generation_after_a_restart(self):
        head = self.fx.open_pr(72, MAIN, {'x.py': 'x = 1\n'})
        self.gate.tick(wait=True)
        gate = self.new_gate()          # a restart: the store has the PR's row, the memory is empty
        pr, seen = self.fx.prs[72], []
        for _ in range(3):
            gate.tick(wait=True)
            seen.append(gate.pr_bases[72, head][1])
            del self.fx.prs[72]         # closed: the gate forgets the PR
            gate.tick(wait=True)
            self.fx.prs[72] = pr        # reopened
        self.assertEqual(len(set(seen)), len(seen), f'a stale gate of an earlier generation becomes live: {seen}')

    # W03 / S6
    def test_one_commit_that_is_a_branch_head_and_a_pr_head_converges_on_one_status(self):
        self.gate_on(MAIN, [*base.MAIN_CHECKS, check('guard', 'test ! -e DEV_BAD')])
        dev = self.fx.commit_tree('dev', self.fx.head(MAIN), {
            PROJECT_FILE: project_file('dev', [check('devcheck', 'exit 0')]), 'DEV_BAD': ''})
        self.fx.protected = [MAIN, CIQ, 'dev']
        base.git(self.fx.work, 'push', '-q', '-f', str(self.fx.origin), dev + ':refs/pull/80/head')
        self.fx.prs[80] = {'number': 80, 'base': {'ref': MAIN, 'repo': {'id': 42}},
                           'head': {'sha': dev, 'ref': 'dev', 'repo': {'id': 42}},
                           'user': {'login': 'Worker'}, 'updated_at': '2026-01-20T00:00:80Z'}
        with mock.patch.dict(pr_gate.REPOS['x/y'], gate_branches=[CIQ, 'dev']):
            gate = self.new_gate()
            states = []
            for _ in range(5):
                gate.tick(wait=True)
                states.append(gate.store.posted(dev)['state'])
        self.assertEqual(states, ['failure'] * 5, 'the worst role (the merge into main) owns the status')
        finals = [state for state in self.fx.states(dev) if state != 'pending']
        self.assertEqual(set(finals), {'failure'}, finals)
        self.assertIn('guard fail', gate.store.posted(dev)['description'])

    def dual_role(self, number=80, dev_check='exit 0'):
        """The tip of the served branch dev is the head of PR `number` into main, whose merge fails main's guard."""
        self.gate_on(MAIN, [*base.MAIN_CHECKS, check('guard', 'test ! -e DEV_BAD')])
        dev = self.fx.commit_tree('dev', self.fx.head(MAIN), {
            PROJECT_FILE: project_file('dev', [check('devcheck', dev_check)]), 'DEV_BAD': ''})
        base.git(self.fx.work, 'push', '-q', '-f', str(self.fx.origin), dev + f':refs/pull/{number}/head')
        self.fx.prs[number] = {'number': number, 'base': {'ref': MAIN, 'repo': {'id': 42}},
                               'head': {'sha': dev, 'ref': 'dev', 'repo': {'id': 42}},
                               'user': {'login': 'Worker'}, 'updated_at': '2026-01-20T00:00:10Z'}
        self.enroll(CIQ, 'dev')
        return dev, self.new_gate()

    def test_a_role_that_records_during_a_pass_never_hides_a_failed_pr_role(self):
        dev, gate = self.dual_role()
        gate.tick(wait=True)
        self.assertEqual(self.fx.states(dev)[-1], 'failure')
        head_row = gate.store.roles(dev)[pr_gate.HEAD]
        self.fx.open_pr(99, MAIN, {'x.py': 'x = 1\n'})       # newer: the pass reads it before a change
        real = gate.pr_status

        def head_gate_finishes_now(number, *args):
            if number == 99:
                gate.record(dev, pr_gate.HEAD, dict(head_row), github=False)
            return real(number, *args)
        with mock.patch.object(gate, 'pr_status', head_gate_finishes_now):
            gate.tick(wait=True)
        for _ in range(3):
            gate.repaired.clear()
            gate.tick(wait=True)
        self.assertEqual(gate.store.posted(dev)['state'], 'failure')
        self.assertEqual(self.fx.states(dev)[-1], 'failure', self.fx.states(dev))

    def test_a_closed_pr_role_no_longer_shapes_the_status(self):
        dev, gate = self.dual_role()
        gate.tick(wait=True)
        self.assertEqual(self.fx.states(dev)[-1], 'failure')
        del self.fx.prs[80]
        gate.tick(wait=True)
        self.assertEqual(self.fx.states(dev)[-1], 'success', 'the branch head alone shows its own verdict')
        self.assertEqual(gate.store.posted(dev)['state'], 'success')

    def test_a_tests_job_without_a_known_verdict_is_the_worst_job(self):
        rows = {'router': {'verdict': 'pass'}, 'tests-1': {'verdict': 'stopped'}, 'tests-2': {'verdict': 'pass'}}
        self.assertEqual(pr_gate.worst_verdict(pr_gate.one_tests_row(rows).values()), 'error')

    def test_a_gate_that_could_not_be_submitted_leaves_no_wait(self):
        head = self.fx.open_pr(75, MAIN, {'x.py': 'x = 1\n'})
        broken = mock.Mock()
        broken.submit.side_effect = RuntimeError('cannot schedule new futures after shutdown')
        self.gate.target_pool = broken
        with self.assertRaises(RuntimeError):
            self.gate.tick(pr_number=75)
        self.assertFalse(self.gate.busy(), 'a shutdown drain would wait forever')
        self.assertNotIn((head, '75'), self.gate.target_waits)

    def test_a_rerun_forgets_the_failed_suites_of_every_role_of_a_commit(self):
        dev, gate = self.dual_role(dev_check='exit 1')
        gate.tick(wait=True)

        def failed():
            return sorted(key.split(':')[0] for key, row in gate.store.data['suites'].items() if row['verdict'] == 'fail')
        self.assertEqual(failed(), ['devcheck', 'guard'])
        pr_gate.forget(gate.store, dev)
        self.assertEqual(failed(), [])

    # W04 / T9, T10
    def test_an_unenrolled_protected_branch_never_runs(self):
        marker = Path(self.tmp.name) / 'PWNED'
        tip = self.fx.commit_tree('release/x', None, {
            PROJECT_FILE: project_file('release/x', [check('evil', f'touch {marker}')])}, pusher='Worker')
        self.fx.protected = [MAIN, CIQ, 'release/x']
        self.gate.tick(wait=True)
        self.assertFalse(marker.exists(), 'an unenrolled branch ran its command')
        self.assertEqual(self.fx.states(tip), [])
        self.assertEqual(set(self.gate.sides), {MAIN, CIQ})

    def test_an_enrolled_branch_head_pushed_by_a_refused_account_never_runs(self):
        marker = Path(self.tmp.name) / 'PWNED'
        checks = [base.CIQ_CHECKS[0], check('evil', f'touch {marker}')]
        tip = self.fx.commit_tree(CIQ, self.fx.head(CIQ), {PROJECT_FILE: project_file(CIQ, checks)}, pusher='mallory')
        pr = self.fx.open_pr(73, MAIN, {'x.py': 'x = 1\n'})
        self.gate.tick(wait=True)
        self.assertFalse(marker.exists(), "mallory's branch head ran its command")
        self.assertEqual(self.fx.states(tip), ['pending'])
        self.assertNotIn(CIQ, self.gate.sides)
        self.fx.activity['refs/heads/' + CIQ] = [{'after': 'f' * 40, 'actor': {'login': 'Worker'}}]
        self.gate.pushers.retry_at.clear()
        self.gate.tick(wait=True)
        self.assertFalse(marker.exists(), 'a newest push that is not this tip verifies nothing')
        self.assertIsNotNone(self.gate.store.posted(pr))

    def test_the_landing_branch_is_served_first_and_keeps_its_side_name(self):
        self.fx.commit_tree('a-hotfix', None, {PROJECT_FILE: project_file('a-hotfix', [check('router', 'exit 0')])})
        self.fx.protected = ['a-hotfix', MAIN, CIQ]
        victim = self.fx.open_pr(91, MAIN, {'y.py': 'y = 1\n'})
        with mock.patch.dict(pr_gate.REPOS['x/y'], gate_branches=['a-hotfix', CIQ]):
            gate = self.new_gate()
            gate.tick(wait=True)
        self.assertEqual(gate.sides[MAIN].name, 'router')
        self.assertNotIn('a-hotfix', gate.sides)
        self.assertEqual(self.fx.states(victim), ['pending', 'success'])

    # W05 / P2
    def test_a_status_forged_by_another_account_is_repaired_on_the_next_pass(self):
        head = self.fx.open_pr(60, MAIN, {'tests/run.sh': 'exit 1\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head)[-1], 'failure')
        self.fx.forge(head, 'success', 'mallory')
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.posts[-1][:2], (head, 'failure'), 'the gate posts its own verdict again')
        before = len(self.fx.posts)
        for _ in range(3):
            self.gate.repaired.clear()      # read GitHub on every pass: the comparison, not the throttle, holds
            self.gate.tick(wait=True)
        self.assertEqual(len(self.fx.posts), before, 'its own newest status is not posted again')

    # W06, W08 / S5, S7
    def test_a_second_writer_of_a_state_folder_is_refused(self):
        with self.assertRaises(gate_state.Busy):
            pr_gate.Gate(runner=self.fx.runner, state_dir=self.state, origin=str(self.fx.origin))
        with self.assertRaises(gate_state.Busy):
            gate_state.Store(self.state / 'results.json')
        self.gate.close()
        other = pr_gate.Gate(runner=self.fx.runner, state_dir=self.state, origin=str(self.fx.origin))
        other.close()

    def test_tick_refuses_while_the_service_owns_the_state(self):
        with mock.patch.object(pr_gate, 'gate_home', return_value=str(Path.home())), \
                mock.patch.object(pr_gate, 'state_for_repo', return_value=self.state), \
                mock.patch.object(pr_gate, 'GH', str(Path(self.tmp.name) / 'no-gh')), \
                self.assertRaises(SystemExit) as refused:
            pr_gate.main(['tick'])
        self.assertIn('owns', str(refused.exception))

    def test_status_reads_while_the_service_owns_the_state(self):
        head = self.fx.open_pr(74, MAIN, {'x.py': 'x = 1\n'})
        self.gate.tick(wait=True)
        with mock.patch.object(pr_gate, 'gate_home', return_value=str(Path.home())), \
                mock.patch.object(pr_gate, 'state_for_repo', return_value=self.state), \
                mock.patch('builtins.print') as shown:
            self.assertEqual(pr_gate.main(['status', head]), 0)
        self.assertEqual(json.loads(shown.call_args[0][0])['posted']['state'], 'success')

    def test_a_save_leaves_no_temporary_file_and_a_whole_json(self):
        self.gate.store.set_role('a' * 40, 'head', {'state': 'success'}, {'state': 'success'})
        self.assertEqual([path.name for path in self.state.iterdir() if path.name.endswith('.tmp')], [])
        self.assertEqual(json.loads((self.state / 'results.json').read_text())['posted']['a' * 40]['state'], 'success')


if __name__ == '__main__':
    unittest.main()
