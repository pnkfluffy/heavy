import concurrent.futures
import json
import subprocess
import threading
import unittest
from unittest import mock

import test_pr_gate as base

pr_gate = base.pr_gate
MAIN, CIQ, PROJECT_FILE = base.MAIN, base.CIQ, base.PROJECT_FILE
PAIR = {'id': 'pair', 'run': ['/bin/sh', '-c', 'test ! -e half-a || test ! -e half-b'], 'when': 'always', 'seconds': 30}


def land_file(auto=True, checks=(base.MAIN_CHECKS[0], PAIR)):
    """The project file of main. PAIR fails only when both halves are in the tree: each alone is green, their merge
    is red."""
    cfg = json.loads(base.project_file(MAIN, list(checks)))
    cfg['repo'].update(merge='squash', **({'autoMerge': auto} if auto is not None else {}))
    return json.dumps(cfg) + '\n'


class LandFixture(base.Fixture):
    """Only status writes to fake GitHub are allowed. The receipt reader never sees a live database."""

    def __init__(self, root):
        super().__init__(root)
        self.receipt = str(self.root / 'receipt.py')
        self.answers = {}
        self.asks = []
        self.land_status = 'success'

    def open_pr(self, number, base_branch, files, **kwargs):
        head = super().open_pr(number, base_branch, files, **kwargs)
        self.prs[number].update(state='open', draft=False)
        return head

    def approve(self, number, **changes):
        bound = dict(repo='x/y', pr=number, target=MAIN, head=self.prs[number]['head']['sha'])
        self.answers[number] = (0, json.dumps(dict(decision='approved', bound={**bound, **changes})))

    def runner(self, argv, stop=None, **kwargs):
        if argv[0] == '/usr/bin/python3' and 'decide' in argv:
            self.asks.append(argv)
            if argv[:4] != ['/usr/bin/python3', '-B', self.receipt, 'decide']:
                raise AssertionError(argv)
            answer = self.answers.get(int(argv[argv.index('--pr') + 1]), (1, '{"decision":"none"}'))
            if isinstance(answer, Exception):
                raise answer
            return subprocess.CompletedProcess(argv, *answer, '')
        if argv[0] != 'gh':
            if 'push' in argv:
                raise AssertionError('the gate pushed: %r' % argv)
            return super().runner(argv, stop, **kwargs)
        args = argv[2:]
        if args[0] == '-X' and '/statuses/' not in args[2]:
            raise AssertionError('the gate wrote to GitHub: %r' % args)
        if args[0] != '-X' and '/commits/' in args[0] and '/statuses' in args[0]:
            rows = json.loads(super().runner(argv, stop, **kwargs).stdout)
            land = {'context': 'ci-cd/land', 'state': self.land_status, 'creator': {'login': base.PUBLISHER}}
            return subprocess.CompletedProcess(argv, 0, json.dumps([land, *rows]), '')
        return super().runner(argv, stop, **kwargs)


class LandTest(unittest.TestCase):
    new_gate = base.PrGateTest.new_gate
    description = base.PrGateTest.description

    def setUp(self):
        with mock.patch.object(base, 'Fixture', LandFixture):
            base.PrGateTest.setUp(self)
        self.logs = []
        patcher = mock.patch.object(pr_gate, 'log', self.logs.append)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.fx.commit_tree(MAIN, self.fx.head(MAIN), {PROJECT_FILE: land_file()})
        self.gate = self.new_gate(receipt=self.fx.receipt)

    def push_main(self, files):
        return self.fx.commit_tree(MAIN, self.fx.head(MAIN), files)

    def green(self, number, files, base_branch=MAIN):
        head = self.fx.open_pr(number, base_branch, files)
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head)[-1], 'success')
        return head

    def ready(self, number):
        return [line for line in self.logs if line.startswith('x/y PR #%d: ready to land ' % number)]

    def ready_line(self, number, head):
        """The ready line for head on the current main: the tree is the merge that the gate tested."""
        tree = base.git(self.fx.origin, 'merge-tree', '--write-tree', self.fx.head(MAIN), head).split()[0]
        return 'x/y PR #%d: ready to land %s, tree %s tested on main %s' % (
            number, head[:12], tree[:12], self.fx.head(MAIN)[:12])

    def test_an_approved_green_pr_is_ready_once_with_its_tested_tree_and_tip(self):
        head = self.green(61, {'half-a': 'a\n'})
        self.fx.approve(61)
        for _ in range(3):
            self.gate.tick(wait=True)
        self.assertEqual(self.ready(61), [self.ready_line(61, head)])
        self.assertEqual(self.fx.states(head), ['pending', 'success'])

    def test_a_green_on_an_older_tip_is_gated_on_the_new_tip_before_it_is_ready(self):
        head = self.green(62, {'half-a': 'a\n'})
        self.fx.approve(62)
        self.push_main({'other.txt': 'x\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.ready(62), [], 'not ready on a green from the older tip')
        self.assertEqual(self.fx.states(head), ['pending', 'success', 'pending', 'success'])
        self.gate.tick(wait=True)
        self.assertEqual(self.ready(62), [self.ready_line(62, head)])

    def test_a_stale_success_is_not_ready_while_the_gate_on_the_new_tip_has_not_posted(self):
        head = self.green(87, {'half-a': 'a\n'})
        self.fx.approve(87)
        self.push_main({'other.txt': 'x\n'})
        release, gate = threading.Event(), self.gate.gate

        def held(*args, **kwargs):
            release.wait(60)
            return gate(*args, **kwargs)
        with mock.patch.object(self.gate, 'gate', held):
            self.gate.tick()
            self.assertEqual(self.gate.role_row(head, '87')['state'], 'success', 'the old row is still there')
            self.assertEqual(self.ready(87), [])
            release.set()
            concurrent.futures.wait([waits.future for waits in self.gate.target_waits.values()], timeout=60)
        self.gate.tick(wait=True)
        self.assertEqual(self.ready(87), [self.ready_line(87, head)])

    def test_a_green_head_whose_merge_with_the_moved_tip_fails_is_never_ready(self):
        head = self.green(63, {'half-a': 'a\n'})
        self.fx.approve(63)
        self.push_main({'half-b': 'b\n'})
        for _ in range(3):
            self.gate.tick(wait=True)
        self.assertEqual(self.ready(63), [])
        self.assertEqual(self.fx.states(head), ['pending', 'success', 'pending', 'failure'])
        self.assertTrue(self.description(head).startswith(f'PR {63}: ') and 'pair fail' in self.description(head))

    def test_unapproved_held_draft_and_stacked_prs_are_never_ready_or_gated_again(self):
        heads = {number: self.green(number, {'f%d' % number: '\n'}) for number in (64, 65, 66)}
        self.fx.answers[65] = (1, '{"decision":"held"}')
        self.fx.approve(66)
        self.fx.prs[66]['draft'] = True
        stacked = self.green(68, {'g': '\n'}, CIQ)
        self.fx.approve(68)
        self.fx.asks.clear()
        before = {sha: self.fx.states(sha) for sha in [*heads.values(), stacked]}
        self.push_main({'other.txt': 'x\n'})
        for _ in range(2):
            self.gate.tick(wait=True)
        self.assertCountEqual([cmd[7] for cmd in self.fx.asks], ['64', '65'])
        self.assertFalse([line for line in self.logs if ': ready to land ' in line])
        self.assertEqual({sha: self.fx.states(sha) for sha in before}, before, 'no PR was gated again')

    def test_a_hold_after_ready_takes_the_pr_out_and_a_new_approval_brings_it_back(self):
        head = self.green(69, {'half-a': 'a\n'})
        self.fx.approve(69)
        self.gate.tick(wait=True)
        self.fx.answers[69] = (1, '{"decision":"held"}')
        self.gate.tick(wait=True)
        self.fx.approve(69)
        self.gate.tick(wait=True)
        self.assertEqual(self.ready(69), [self.ready_line(69, head)] * 2)

    def test_without_auto_merge_in_the_project_file_nothing_is_read_or_gated_again(self):
        for auto in (None, False):
            with self.subTest(auto=auto):
                number = 70 if auto is None else 71
                self.push_main({PROJECT_FILE: land_file(auto)})
                head = self.green(number, {'n%d' % number: '\n'})
                self.fx.approve(number)
                self.push_main({'other%d' % number: 'x\n'})
                self.fx.asks.clear()
                with mock.patch.object(self.gate, 'repair'):
                    self.gate.tick(wait=True)
                    self.gate.tick(wait=True)
                self.assertEqual((self.fx.asks, self.ready(number)), ([], []))
                self.assertEqual(self.fx.states(head), ['pending', 'success'])

    def test_an_approval_of_an_old_head_does_not_carry_to_a_new_head(self):
        old = self.green(72, {'half-a': 'a\n'})
        self.fx.approve(72)
        new, = base.fast_import(self.fx.origin, [('refs/pull/72/head', [old], {'more': '\n'}, 'more')])
        self.fx.prs[72]['head']['sha'] = self.fx.activity['refs/heads/pr-72'][0]['after'] = new
        for _ in range(3):
            self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(new), ['pending', 'success'])
        self.assertEqual(self.ready(72), [])

    def test_an_approved_pr_red_on_a_red_tip_is_ready_after_the_tip_is_fixed(self):
        head = self.green(83, {'half-a': 'a\n'})
        self.fx.approve(83)
        self.push_main({'half-b': 'b\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head)[-1], 'failure')
        self.push_main({'half-b': None})
        for _ in range(2):
            self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head), ['pending', 'success', 'pending', 'failure', 'pending', 'success'])
        self.assertEqual(self.ready(83), [self.ready_line(83, head)])

    def test_a_new_tip_commit_with_the_same_tree_needs_no_new_gate(self):
        head = self.green(84, {'half-a': 'a\n'})
        self.fx.approve(84)
        self.push_main({})
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertEqual(len(self.ready(84)), 1)

    def test_only_an_exact_bound_approves_even_with_a_publisher_land_success(self):
        head = self.green(1, {'a': 'a'})
        for change in (dict(repo='x/z'), dict(pr=2), dict(pr=True), dict(pr=1.0), dict(pr='1'),
                       dict(target='Main'), dict(head=head[:12]), dict(head='b' * 40), dict(extra=1)):
            with self.subTest(change=change):
                self.fx.approve(1, **change)
                self.gate.tick(wait=True)
                self.assertEqual(self.ready(1), [])
        self.fx.land_status = 'failure'
        self.fx.approve(1)
        self.gate.repaired.clear()
        self.gate.tick(wait=True)
        self.assertEqual(self.ready(1), [self.ready_line(1, head)])
        self.assertEqual(self.fx.asks, [['/usr/bin/python3', '-B', self.fx.receipt, 'decide', '--repo', 'x/y',
                                        '--pr', '1', '--target', MAIN, '--head', head]] * 11)

    def test_a_receipt_does_not_transfer_between_prs_on_one_head(self):
        head = self.fx.open_pr(85, MAIN, {'shared': 'x'})
        self.fx.open_pr(86, MAIN, {'other': 'x'})
        base.git(self.fx.origin, 'update-ref', 'refs/pull/86/head', head)
        self.fx.prs[86]['head']['sha'] = self.fx.activity['refs/heads/pr-86'][0]['after'] = head
        self.gate.tick(wait=True)
        self.fx.approve(85)
        self.fx.answers[86] = self.fx.answers[85]
        for _ in range(4):
            self.gate.tick(wait=True)
        self.assertEqual(self.ready(85), [self.ready_line(85, head)])
        self.assertEqual(self.ready(86), [])
        self.assertEqual([cmd[7] for cmd in self.fx.asks], ['85', '85', '86'] * 2)

    def test_revoked_or_unreadable_final_receipts_fail_closed_without_retry(self):
        head = self.green(90, {'a': 'x'})
        self.fx.approve(90)
        approved = self.fx.answers[90][1]
        real = self.gate.land
        for answer in [(code, approved) for code in (1, 2, 17)] + [
                (0, approved.replace('approved', state)) for state in ('disabled', 'none', 'pending', 'held', 'refused')
        ] + [(0, text) for text in ('', '[1]', 'null', '{', '{}', approved + approved,
                                    '{"decision":"held",' + approved[1:], '{"x":NaN,' + approved[1:],
                                    approved.replace(head, 'c' * 40), '{"decision":"approved"}')
             ] + [FileNotFoundError(), subprocess.TimeoutExpired('receipt', 1)]:
            with self.subTest(answer=answer):
                self.fx.asks.clear()
                self.fx.approve(90)

                def revoke(targets):
                    self.fx.answers[90] = answer
                    real(targets)
                with mock.patch.object(self.gate, 'land', revoke):
                    self.gate.tick(wait=True)
                self.assertEqual(self.ready(90), [])
                self.assertEqual(len(self.fx.asks), 2)
        self.fx.approve(90)
        self.gate.tick(wait=True)
        self.assertEqual(self.ready(90), [self.ready_line(90, head)])

    def test_one_candidate_per_pass_after_foreground_submission(self):
        for number in range(10, 18):
            self.fx.open_pr(number, MAIN, {str(number): 'x'})
        self.gate.tick(wait=True)
        fresh = [self.fx.open_pr(n, MAIN, {str(n): 'y'}) for n in (21, 22)]
        real = self.gate.run_cmd

        def unavailable(argv, **kwargs):
            if 'decide' in argv:
                for head in fresh:
                    base.gate_future(self.gate, head).result(timeout=30)
                    self.assertEqual(self.fx.states(head)[-1], 'success')
                self.assertEqual(kwargs['timeout'], 1)
            return real(argv, **kwargs)
        self.fx.answers[10] = subprocess.TimeoutExpired('receipt', 1)
        with mock.patch.object(self.gate, 'run_cmd', unavailable):
            self.assertEqual(self.gate.tick(wait=True), 2)
        self.assertEqual([cmd[7] for cmd in self.fx.asks], ['10'])
        self.gate.tick(wait=True)
        self.assertEqual([cmd[7] for cmd in self.fx.asks], ['10', '11'])

    def assert_rechecked_under_churn(self, push):
        for number in (10, 20, 30, 40):
            self.fx.open_pr(number, MAIN, {'half-a': 'a'} if number == 20 else {str(number): 'x'})
        self.gate.tick(wait=True)
        head = self.fx.prs[20]['head']['sha']
        self.fx.approve(20)
        self.push_main({'half-b': 'b'})
        for step in range(8):
            for number in (10, 40):
                if not push:
                    self.fx.prs[number]['draft'] = step % 4 == 1
                elif step % 4 == 1:
                    self.fx.open_pr(number, MAIN, {str(number): str(step)})
            self.fx.asks.clear()
            self.gate.tick(wait=True)
            self.assertEqual(len({cmd[7] for cmd in self.fx.asks}), 1)
            self.assertLessEqual(len(self.fx.asks), 2)
        self.assertEqual(self.fx.states(head), ['pending', 'success', 'pending', 'failure'])
        self.assertIn('pair fail', self.description(head))
        self.assertEqual(self.ready(20), [])

    def test_pushes_to_other_prs_cannot_starve_an_approved_pr(self):
        self.assert_rechecked_under_churn(push=True)

    def test_draft_changes_cannot_starve_an_approved_pr(self):
        self.assert_rechecked_under_churn(push=False)

    def test_new_arrivals_cannot_delay_the_next_turn_indefinitely(self):
        for number in (10, 20):
            self.fx.open_pr(number, MAIN, {str(number): 'x'})
        self.gate.tick(wait=True)
        for number in range(30, 36):
            self.fx.open_pr(number, MAIN, {str(number): 'x'})
            self.gate.tick(wait=True)
        self.assertGreaterEqual([cmd[7] for cmd in self.fx.asks].count('10'), 2)

    def test_one_pr_and_local_ticks_do_not_consult_the_receipt_or_recheck(self):
        head = self.green(78, {'half-a': 'a\n'})
        self.fx.approve(78)
        self.push_main({'half-b': 'b\n'})
        self.gate.tick(wait=True, pr_number=78)
        local = self.new_gate()
        local.tick(wait=True)
        with mock.patch.object(pr_gate, 'Gate', return_value=local) as make_gate, \
                mock.patch.object(pr_gate.site_config, 'gate_home', return_value=str(self.fx.root)), \
                mock.patch.dict(base.os.environ):
            self.assertEqual(pr_gate.main(['tick']), 0)
            make_gate.assert_called_once_with()
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertEqual((self.fx.asks, self.ready(78)), ([], []))

    def test_retarget_away_and_back_needs_a_new_success_on_main(self):
        head = self.green(92, {'f': 'a'})
        self.fx.approve(92)
        self.gate.tick(wait=True)
        self.assertEqual(len(self.ready(92)), 1)
        self.fx.prs[92]['base']['ref'] = CIQ
        self.fx.asks.clear()
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.asks, [])
        self.fx.prs[92]['base']['ref'] = MAIN
        self.gate.tick(wait=True)
        self.assertEqual(len(self.ready(92)), 1)
        self.gate.tick(wait=True)
        self.assertEqual(len(self.ready(92)), 2)

    def test_an_unapproved_pr_whose_first_gate_ends_before_land_is_not_ready(self):
        real = self.gate.land

        def late(targets):
            concurrent.futures.wait([w.future for w in self.gate.target_waits.values()], timeout=60)
            return real(targets)
        with mock.patch.object(self.gate, 'land', late):
            head = self.fx.open_pr(96, MAIN, {'q': '\n'})
            self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head)[-1], 'success')
        self.assertEqual(self.ready(96), [], 'no approval: never ready, even when its gate ends inside the pass')


if __name__ == '__main__':
    unittest.main()
