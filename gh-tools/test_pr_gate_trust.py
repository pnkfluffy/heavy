"""Who may run code on the gate hosts: the pinned repository ID and the account that pushed each PR head."""
import os
import subprocess
import unittest
from pathlib import Path
from unittest import mock

import fast_tools
import test_pr_gate as base

fast_tools.install()

MAIN = base.MAIN
pr_gate = base.pr_gate


class TrustTest(unittest.TestCase):
    setUp = base.PrGateTest.setUp
    new_gate = base.PrGateTest.new_gate

    def counting_gate(self):
        """A gate whose runner records each command it gives to Git or GitHub."""
        self.calls = []

        def runner(argv, **kwargs):
            self.calls.append(argv)
            return self.fx.runner(argv, **kwargs)
        return self.new_gate(runner=runner)

    def activity_calls(self, ref=''):
        return [argv for argv in self.calls if argv[0] == 'gh' and '/activity?' in argv[2] and ref in argv[2]]

    def fetched(self, gate, number):
        return gate.git('rev-parse', '--verify', f'refs/pull/{number}/head', check=False) is not None

    def test_a_new_repository_under_the_pinned_name_is_refused_before_any_fetch_or_status(self):
        self.fx.repo['id'] = 99
        head = self.fx.open_pr(1, MAIN, {'tests/run.sh': 'touch /tmp/never\n'})
        for side in ('base', 'head'):
            self.fx.prs[1][side]['repo']['id'] = 99
        gate = self.counting_gate()
        with mock.patch.object(pr_gate, 'log') as log:
            self.assertEqual(gate.tick(wait=True), 0)
        self.assertEqual([argv[2] for argv in self.calls], ['repos/x/y'])
        self.assertEqual(self.fx.posts, [])
        self.assertFalse(self.fx.states(head))
        log.assert_called_once_with('ERROR: skip repository x/y: GitHub repository ID 99 is not the pinned repo_id 42; '
                                    'no fetch and no status')

    def test_an_enrollment_row_without_a_valid_repo_id_is_refused(self):
        self.fx.open_pr(1, MAIN, {'proof.txt': 'pass\n'})
        with mock.patch.dict(pr_gate.REPOS['x/y'], repo_id=0), mock.patch.object(pr_gate, 'log') as log:
            self.assertEqual(self.counting_gate().tick(wait=True), 0)
        self.assertEqual(self.fx.posts, [])
        log.assert_called_once_with('ERROR: skip repository x/y: the enrollment has no repo_id for this repository; '
                                    'no fetch and no status')

    def test_a_refused_pusher_gets_one_pending_status_across_passes_and_restart(self):
        foreign = self.fx.open_pr(5, MAIN, {'proof.txt': 'off the list\n'}, pusher='mallory')
        own = self.fx.open_pr(6, MAIN, {'router.py': 'x = 1\n'})
        gate = self.counting_gate()
        with mock.patch.object(pr_gate, 'log') as log:
            gate.tick(wait=True)
        gate.tick(wait=True)
        gate = self.counting_gate()
        gate.tick(wait=True)
        self.assertFalse(self.fetched(gate, 5))
        self.assertEqual([(state, reason) for sha, state, reason in self.fx.posts if sha == foreign],
                         [('pending', 'Waiting for a verified push by an allowed account')])
        log.assert_any_call("skip x/y PR #5: pusher 'mallory' is not in the allow-list")
        self.assertEqual(self.fx.states(own), ['pending', 'success'])

    def test_tick_pr_does_not_post_a_status_to_another_skipped_head(self):
        target = self.fx.open_pr(5, MAIN, {'proof.txt': 'target\n'})
        other = self.fx.open_pr(6, MAIN, {'proof.txt': 'other\n'}, pusher='mallory')
        self.counting_gate().tick(wait=True, pr_number=5)
        self.assertEqual(self.fx.states(target), ['pending', 'success'])
        self.assertEqual(self.fx.states(other), [])

    def test_a_force_push_by_an_account_off_the_list_onto_an_allowed_branch_is_skipped(self):
        first = self.fx.open_pr(7, MAIN, {'proof.txt': 'pass\n'})
        gate = self.counting_gate()
        gate.tick(wait=True)
        self.assertEqual(self.fx.states(first), ['pending', 'success'])
        pushed = self.fx.commit_tree(None, self.fx.head(MAIN), {'tests/run.sh': 'touch PWNED\n'})
        base.git(self.fx.work, 'push', '-q', '-f', str(self.fx.origin), pushed + ':refs/pull/7/head')
        self.fx.prs[7]['head']['sha'] = pushed
        self.fx.activity['refs/heads/pr-7'].insert(0, {'after': pushed, 'activity_type': 'force_push',
                                                       'actor': {'login': 'mallory'}})
        heavy_runs = []
        gate.run_suite_cmd = lambda argv, **kwargs: heavy_runs.append(argv)
        with mock.patch.object(pr_gate, 'log') as log:
            gate.tick(wait=True)
        log.assert_any_call("skip x/y PR #7: pusher 'mallory' is not in the allow-list")
        self.assertEqual(self.fx.states(pushed), ['pending'])
        self.assertEqual(heavy_runs, [])

    def test_an_unknown_pusher_is_skipped_and_the_log_says_why(self):
        cases = {
            'no row': [],
            'a later push': [{'after': '0' * 40, 'actor': {'login': 'Worker'}}],
            'no actor': None,
        }
        for number, (case, rows) in enumerate(cases.items(), start=10):
            with self.subTest(case=case):
                head = self.fx.open_pr(number, MAIN, {f'p{number}.txt': 'x\n'})
                self.fx.activity[f'refs/heads/pr-{number}'] = rows if rows is not None else [{'after': head}]
        failing = self.fx.open_pr(13, MAIN, {'p13.txt': 'x\n'})

        def runner(argv, **kwargs):
            if argv[0] == 'gh' and argv[2].startswith('repos/x/y/activity?ref=refs%2Fheads%2Fpr-13'):
                return subprocess.CompletedProcess(argv, 1, '', 'HTTP 502')
            return self.fx.runner(argv, **kwargs)
        gate = self.new_gate(runner=runner)
        with mock.patch.object(pr_gate, 'log') as log:
            gate.tick(wait=True)
        lines = [call.args[0] for call in log.call_args_list if 'pusher' in call.args[0]]
        self.assertEqual(len(lines), 4, lines)
        for number in (10, 11, 12, 13):
            self.assertTrue(any(line.startswith(f'skip x/y PR #{number}: pusher unknown (') for line in lines), lines)
            self.assertFalse(self.fetched(gate, number))
        self.assertIn('HTTP 502', next(line for line in lines if '#13' in line))
        self.assertEqual(self.fx.states(failing), ['pending'])

    def test_one_activity_call_per_new_head_and_unknown_heads_wait_before_a_new_lookup(self):
        self.fx.open_pr(20, MAIN, {'proof.txt': 'pass\n'})
        unknown = self.fx.open_pr(21, MAIN, {'other.txt': 'x\n'})
        self.fx.activity['refs/heads/pr-21'] = []
        gate = self.counting_gate()
        clock = [1000.0]
        gate.pushers.clock = lambda: clock[0]
        for _ in range(3):
            gate.tick(wait=True)
        self.assertEqual(len(self.activity_calls('pr-')), 2)
        self.assertEqual(self.fx.states(unknown), ['pending'])
        self.fx.open_pr(20, MAIN, {'proof.txt': 'again\n'})
        gate.tick(wait=True)
        self.assertEqual(len(self.activity_calls('pr-')), 3)
        self.fx.activity['refs/heads/pr-21'] = [{'after': unknown, 'actor': {'login': 'worker'}}]
        clock[0] += 299
        gate.tick(wait=True)
        self.assertEqual(len(self.activity_calls('pr-')), 3)
        clock[0] += 1
        gate.tick(wait=True)
        self.assertEqual(len(self.activity_calls('pr-')), 4)
        self.assertEqual(self.fx.states(unknown), ['pending', 'pending', 'success'])
        self.assertEqual(len(self.activity_calls('refs%2Fheads%2Fmain')), 1, 'one lookup per branch tip')

    def test_the_site_pushers_decide_both_the_pusher_and_the_author(self):
        bot = self.fx.open_pr(8, MAIN, {'proof.txt': 'pass\n'}, pusher='release-bot')
        foreign_author = self.fx.open_pr(9, MAIN, {'other.txt': 'x\n'})
        self.fx.prs[9]['user']['login'] = 'mallory'
        with mock.patch.object(pr_gate.site_config, 'pushers', return_value=['worker', 'Release-Bot']):
            gate = self.counting_gate()
        with mock.patch.object(pr_gate, 'log') as log:
            gate.tick(wait=True)
        self.assertEqual(self.fx.states(bot), ['pending', 'success'])
        self.assertEqual(self.fx.states(foreign_author), [])
        self.assertFalse(self.fetched(gate, 9))
        log.assert_any_call("skip x/y PR #9: author 'mallory' is not in the allow-list")

    def test_heavy_submission_identifies_the_repository_and_optional_pr(self):
        other_root = Path(self.tmp.name) / 'other'
        other_root.mkdir()
        other = base.Fixture(other_root)
        other.repo['full_name'] = 'other/repo'
        with mock.patch.dict(pr_gate.REPOS, {'other/repo': {'project': 'fixture', 'repo_id': 42, 'branch': MAIN}}):
            for fixture in (self.fx, other):
                slug = fixture.repo['full_name']
                with self.subTest(repo=slug):
                    fixture.open_pr(13, MAIN, {'router.py': 'x = 7\n'})
                    calls = []

                    def submit(argv, *, env, **kwargs):
                        calls.append((env.get('HEAVY_GATE_REPO'), env.get('HEAVY_GATE_PR')))
                        return fixture.runner(argv, env=env, **kwargs)

                    gate = pr_gate.Gate(slug=slug, runner=fixture.runner, suite_runner=submit,
                                        state_dir=fixture.root / 'identity', origin=str(fixture.origin))
                    gate.tick(wait=True, pr_number=13)
                    self.assertEqual(set(calls), {(slug, '13')})
                    calls.clear()
                    with mock.patch.dict(os.environ, {'HEAVY_GATE_PR': '99'}):
                        gate.tick(wait=True)
                    self.assertEqual(set(calls), {(slug, None)})


if __name__ == '__main__':
    unittest.main()
