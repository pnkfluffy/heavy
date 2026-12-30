"""Regression tests for merge batches, bisect, wake limits and duplicate keys."""
import argparse
import itertools
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import unittest
from unittest import mock

import fast_tools
from engine import bisect, config
from engine.tree import FolderTree
import merge_batch
import recover
from tests import test_merge_batch as tmb

ROOT = Path(__file__).resolve().parents[2]


def a_later_second():
    """Git's clock one second on: a retry whose commits took their dates from the clock would make other commits."""
    when = '%d +0000' % (time.time() + 1)
    return mock.patch.dict(os.environ, {'GIT_AUTHOR_DATE': when, 'GIT_COMMITTER_DATE': when})


class FileHeavy(tmb.Heavy):
    """Heavy stand-in: suite `full` at a commit fails with the test ids of every fail-*.txt there. A line CRASH
    exits 1 and names no test; fix-*.txt hides those ids, unless an id starts with '!'. `infra_when` names log-name
    parts whose runs end on infrastructure."""

    def __init__(self, repo):
        super().__init__()
        self.repo, self.infra_when = repo, []

    def __call__(self, repo, argv, timeout, log):
        if argv[-1] != 'run.sh':
            return super().__call__(repo, argv, timeout, log)
        self.calls.append(argv)
        if any(part in log.name for part in self.infra_when):
            log.write_text('job cancelled\n')
            return None, 'job-%d' % len(self.calls), 'job cancelled'
        commit = argv[argv.index('--ref') + 1]
        names = fast_tools.shown(self.repo, commit, 'ls-tree', '--name-only', '{}')
        lines, fixed = [], set()
        for name in names:
            if name.endswith('.txt') and name.startswith(('fail-', 'fix-')):
                words = fast_tools.shown(self.repo, commit, 'show', '{}:' + name)
                (lines.extend(words) if name.startswith('fail-') else fixed.update(words))
        lines = [x.lstrip('!') for x in lines if x.startswith('!') or x not in fixed]
        tests = sorted({x for x in lines if x != 'CRASH'})
        text = ''.join('FAIL: %s (%s)\n' % (t.rsplit('.', 1)[1], t.rsplit('.', 1)[0]) for t in tests)
        log.write_text(text + ('Segmentation fault (core dumped)\n' if 'CRASH' in lines else ''))
        return (1 if lines else 0), 'job-%d' % len(self.calls), None


class FakeAPI:
    """GitHub REST behind merge_batch.GitHub.gh. A PR's head is the origin branch tip, as on GitHub. fail_create:
    'before' fails the create call; 'lost reply' creates the PR and loses the answer."""

    def __init__(self, origin):
        self.origin, self.prs, self.statuses, self.merged, self.fail_create = origin, {}, {}, [], None

    def head(self, branch):
        return subprocess.check_output(['git', '-C', str(self.origin), 'rev-parse', 'refs/heads/' + branch],
                                       text=True).strip()

    def __call__(self, *args):
        fields = dict(a.split('=', 1) for a in args if '=' in a and not a.startswith('repos/'))
        path = next(a for a in args if a.startswith('repos/'))
        if path.startswith('repos/o/r/pulls?'):
            branch = path.rsplit(':', 1)[1]
            return [{'number': n} for n, pr in self.prs.items() if pr['branch'] == branch and pr['state'] == 'open']
        if path == 'repos/o/r/pulls' and 'POST' in args:
            if self.fail_create == 'before':
                self.fail_create = None
                raise subprocess.CalledProcessError(1, 'gh api', 'HTTP 502')
            number = 11 + len(self.prs)
            self.prs[number] = {'branch': fields['head'], 'state': 'open'}
            if self.fail_create == 'lost reply':
                self.fail_create = None
                raise subprocess.CalledProcessError(1, 'gh api', 'timeout after the PR was created')
            return {'number': number}
        if path.endswith('/merge'):
            self.merged.append(fields['sha'])
            return {}
        if path.startswith('repos/o/r/pulls/'):
            pr = self.prs[int(path.rsplit('/', 1)[1])]
            return {'state': pr['state'], 'merged': False, 'head': {'sha': self.head(pr['branch'])}, 'mergeable': True}
        return {}

    def gate(self, sha):
        return self.statuses.get(sha, 'pending')


class Window(tmb.LiveRepo):
    def setUp(self):
        super().setUp()
        self.heavy = FileHeavy(self.repo)

    def use_factory(self, **revert):
        factory = json.loads(json.dumps(tmb.FACTORY))
        factory['revert'].update(revert)
        (self.repo / '.ci' / 'factory.json').write_text(json.dumps(factory))
        self.seed = self.commit('seed with this factory')
        return factory

    def land(self, number, files=None):
        (self.repo / ('change%d' % number)).write_text(str(number))
        for path, text in (files or {}).items():
            (self.repo / path).parent.mkdir(parents=True, exist_ok=True)
            (self.repo / path).write_text(text)
        self.git('add', '-A')
        return self.merge(number)

    def saved(self, tip):
        return json.loads((Path(self.project.state) / 'batches' / (tip + '.json')).read_text())

    def merges(self):
        return [call for call in self.forge.calls if call[0] == 'merge']


class Revert(Window):
    def test_w1_a_confirm_only_revert_is_never_merged_by_the_batch(self):
        self.use_factory(confirmOnly=[{'glob': 'billing/**', 'reason': 'billing: a person must confirm'}])
        self.land(1)
        self.land(2, {'billing/rates.py': 'x', 'fail-2.txt': 'test_a.A.test_a\n'})
        recovery = self.tick()['recovery']
        self.forge.gates[recovery['revert']['commit']] = 'success'
        self.tick()
        self.tick()
        self.assertEqual(self.merges(), [], 'a person merges a confirm-only revert')
        self.assertEqual((recovery['plan']['confirm'], recovery['revert']['merger']), (True, 'person'))
        self.assertEqual(merge_batch.handback_event(self.saved(self.git('rev-parse', 'main')))['event'], 'escalated')

    def test_w1_a_revert_without_the_batch_merger_is_left_to_a_person(self):
        self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        tip = self.git('rev-parse', 'main')
        record = self.tick()
        record['recovery']['revert'].pop('merger', None)
        merge_batch.save(Path(self.project.state) / 'batches' / (tip + '.json'), record)
        self.forge.gates[record['recovery']['revert']['commit']] = 'success'
        self.tick()
        self.assertEqual(self.merges(), [])

    def test_w2_the_culprit_cannot_switch_off_never_auto_for_its_own_revert(self):
        factory = self.use_factory(neverAuto=[{'glob': 'migrations/**', 'reason': 'a revert never undoes a migration'}])
        stripped = json.loads(json.dumps(factory))
        stripped['revert']['neverAuto'] = []
        self.land(1)
        self.land(2, {'migrations/0042_drop_users.sql': 'DROP TABLE users;', 'fail-2.txt': 'test_a.A.test_a\n',
                      '.ci/factory.json': json.dumps(stripped)})
        recovery = self.tick()['recovery']
        self.assertEqual((recovery['action'], recovery['plan']['code']), ('record', 'never-auto'))
        self.assertNotIn('pr', recovery.get('revert', {}))

    def test_w6_a_revert_that_leaves_the_red_suite_red_is_held(self):
        self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        self.land(2, {'fix-2.txt': 'test_a.A.test_a\n'})
        self.land(3, {'fail-3.txt': '!test_a.A.test_a\n'})
        recovery = self.tick()['recovery']
        self.assertEqual(recovery['revert']['outcome'][:len('held: full still fails')], 'held: full still fails')
        self.assertNotIn('pr', recovery['revert'])
        self.tick()
        self.assertEqual([call[0] for call in self.forge.calls if call[0] in ('push', 'pr', 'merge')], [])
        event = merge_batch.handback_event(self.saved(self.git('rev-parse', 'main')))
        self.assertEqual(event['event'], 'escalated')

    def test_w7_a_lost_github_reply_does_not_wedge_the_revert_pr(self):
        for mode in ('before', 'lost reply'):
            with self.subTest(mode=mode):
                self.setUp()
                self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
                api = FakeAPI(self.origin)
                forge = merge_batch.GitHub(self.repo, 'o/r')
                forge.gh, forge.gate = api, api.gate
                api.fail_create = mode
                with self.assertRaises(subprocess.CalledProcessError):
                    merge_batch.tick(self.project, 'main', self.seed, forge, attempt=self.heavy)
                with a_later_second():
                    record = merge_batch.tick(self.project, 'main', self.seed, forge, attempt=self.heavy)
                done = record['recovery']['revert']
                self.assertEqual(api.head(done['branch']), done['commit'], 'the PR head is the saved revert commit')
                api.statuses[done['commit']] = 'success'
                merge_batch.tick(self.project, 'main', self.seed, forge, attempt=self.heavy)
                self.assertEqual(api.merged, [done['commit']])

    def test_w7_the_revert_commit_is_the_same_on_every_run(self):
        self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        tip = self.git('rev-parse', 'main')
        culprit = tip
        tree = self.git('rev-parse', 'main^^{tree}')
        first = merge_batch.revert_commit(self.repo, culprit, tip, tree)
        with mock.patch.dict(os.environ, {'GIT_AUTHOR_DATE': '2001-01-01T00:00:00Z',
                                          'GIT_COMMITTER_DATE': '2001-01-01T00:00:00Z'}):
            self.assertEqual(merge_batch.revert_commit(self.repo, culprit, tip, tree), first)


class Verdicts(Window):
    def test_w3_a_new_failure_that_names_no_test_is_never_inherited(self):
        first_culprit = self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        self.assertEqual(self.tick()['recovery']['explained'], ['full::test_a.A.test_a'])
        self.land(2, {'fail-2.txt': 'CRASH\n'})
        self.assertEqual(self.tick()['verdict'], 'inherited', 'test_a is explained; the crash hides behind it here')
        self.git('revert', '--no-edit', '-m', '1', first_culprit)
        record = self.tick()
        self.assertEqual(record['verdict'], 'red', 'only the crash is left, and it names no test')
        self.assertIn('bisect', record['recovery'])

    def test_w3_a_suite_level_failure_explained_before_stays_inherited(self):
        self.land(1, {'fail-1.txt': 'CRASH\n'})
        self.assertEqual(self.tick()['recovery']['explained'], ['full'])
        self.land(2)
        self.assertEqual(self.tick()['verdict'], 'inherited')

    def test_w4_a_suite_level_culprit_does_not_hide_a_new_named_test(self):
        self.land(1, {'fail-1.txt': 'CRASH\n'})
        self.tick()
        self.land(2, {'fail-2.txt': 'test_b.B.test_b\n'})
        record = self.tick()
        self.assertEqual(record['verdict'], 'red')
        self.assertEqual(record['recovery']['confirm']['base']['full']['result'], 'passed')
        self.assertNotEqual(record['recovery']['verdict'], 'environment')
        self.assertIn('full::test_b.B.test_b', record['recovery']['bisect']['statuses'])

    def test_w8_a_dry_run_at_an_older_ref_leaves_the_live_records_alone(self):
        older = self.land(1)
        tip = self.land(2)
        self.assertEqual(self.tick()['verdict'], 'green')
        before = sorted((path.name, path.read_bytes()) for path in (Path(self.project.state) / 'batches').iterdir())
        time.sleep(0.01)
        merge_batch.tick(self.project, older, self.seed, merge_batch.DryForge(), attempt=self.heavy)
        after = sorted((path.name, path.read_bytes()) for path in (Path(self.project.state) / 'batches').iterdir())
        self.assertEqual(after, before)
        self.heavy.answers = {'full': [(1, None), (1, None)]}
        self.assertEqual(self.tick()['verdict'], 'covered')
        statuses = [call[2] for call in self.forge.calls if call[0] == 'status' and call[1] == tip]
        self.assertEqual(statuses, ['success'])
        self.assertEqual(self.verified(), tip)

    def test_w8_a_settled_green_record_is_never_run_again(self):
        older = self.land(1)
        tip = self.land(2)
        self.assertEqual(self.tick()['verdict'], 'green')
        newer = dict(self.saved(tip), tip=older, completedAt='9999-01-01T00:00:00+00:00')
        merge_batch.save(Path(self.project.state) / 'batches' / (older + '.json'), newer)
        self.heavy.answers = {'full': [(1, None), (1, None)]}
        self.assertEqual(self.tick()['verdict'], 'green')
        self.assertEqual(self.saved(tip)['verdict'], 'green')
        self.assertEqual([call[2] for call in self.forge.calls if call[0] == 'status' and call[1] == tip], ['success'])


class Wake(Window):
    def test_w5_a_confirm_on_infrastructure_keeps_the_wake_claim(self):
        self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        tip = self.git('rev-parse', 'main')
        self.heavy.infra_when = ['-confirm-']
        request = Path(self.project.state).parent / 'batch.request'
        request.write_text(json.dumps({'sha': tip, 'why': 'landing'}))
        args = argparse.Namespace(project='example', ref='main', initial_green=self.seed, dry_run=False, wake=request)
        real_tick, codes, sleeps = merge_batch.tick, [], []

        def sleep(seconds):
            sleeps.append(seconds)
            self.heavy.infra_when = []

        def run():
            codes.append(merge_batch.run_tick(args))
            return codes[-1]
        with mock.patch.object(merge_batch, 'gate_home', return_value=os.environ.get('HOME', '/')), \
                mock.patch.object(merge_batch.projects, 'load', return_value=self.project), \
                mock.patch.object(merge_batch, 'GitHub', return_value=self.forge), \
                mock.patch.object(merge_batch, 'tick', side_effect=lambda p, r, g, f: real_tick(
                    p, r, g, f, attempt=self.heavy)), \
                mock.patch('builtins.print'):
            merge_batch.serve_wake(request, run, sleep=sleep)
        self.assertEqual((codes[0], sleeps), (75, [merge_batch.WAKE_RETRY_S]))
        self.assertIn('confirm', self.saved(tip)['recovery'])
        self.assertEqual([call[1] for call in self.forge.calls if call[0] == 'status'], [tip])

    @unittest.skipUnless((ROOT / 'systemd' / 'heavy-merge-batch.service').is_file(), 'external unit not installed')
    def test_k4_the_wake_service_has_no_start_limit(self):
        unit = (ROOT / 'systemd' / 'heavy-merge-batch.service').read_text()
        section = re.search(r'^\[Unit\]\n(.*?)^\[', unit, re.M | re.S).group(1)
        self.assertIn('StartLimitIntervalSec=0', section.splitlines())


class LocalCrash(unittest.TestCase):
    def test_w9_a_run_that_died_after_its_push_is_handed_back_as_reverted(self):
        self.run_interrupted(after_move=False)

    def test_a_run_that_died_after_moving_the_local_branch_still_reports_the_revert(self):
        self.run_interrupted(after_move=True)

    def run_interrupted(self, after_move):
        root = Path(tempfile.mkdtemp(prefix='w9-'))
        self.addCleanup(subprocess.run, ['rm', '-rf', str(root)])
        repo, origin = root / 'repo', root / 'origin.git'
        env = dict(os.environ, GIT_AUTHOR_NAME='t', GIT_AUTHOR_EMAIL='t@example.invalid', GIT_COMMITTER_NAME='t',
                   GIT_COMMITTER_EMAIL='t@example.invalid')

        def g(*args, cwd=repo):
            return subprocess.check_output(['git', '-C', str(cwd), *args], text=True, env=env).strip()
        repo.mkdir()
        g('init', '-qb', 'main')
        factory = json.loads(json.dumps(tmb.FACTORY))
        for suite in factory['batch']['suites']:
            suite.pop('needs', None)
        (repo / '.ci').mkdir()
        (repo / '.ci' / 'factory.json').write_text(json.dumps(factory))
        (repo / 'run.sh').write_text('test ! -f broken\n')
        (repo / 'lint.sh').write_text('exit 0\n')
        g('add', '-A')
        g('commit', '-qm', 'seed')
        seed = g('rev-parse', 'HEAD')
        g('checkout', '-qb', 'pr1')
        (repo / 'broken').write_text('1')
        g('add', '-A')
        g('commit', '-qm', 'break')
        g('checkout', '-q', 'main')
        g('merge', '-q', '--no-ff', '-m', 'Merge pull request #1 from x/pr1', 'pr1')
        tip = g('rev-parse', 'HEAD')
        subprocess.check_call(['git', 'init', '-q', '--bare', str(origin)])
        g('remote', 'add', 'origin', str(origin))
        g('push', '-q', 'origin', 'main')
        parser = argparse.ArgumentParser()
        recover.arguments(parser)
        args = parser.parse_args(['--repo', str(repo), '--last-green', seed, '--state-file', str(root / 'state.json'),
                                  '--apply-revert', '--push', '--out', str(root / 'out')])
        sent, real_git = [], recover.git

        def crashing_git(where, *a, env=None):
            if a[:2] == ('merge', '--ff-only'):
                if after_move:
                    real_git(where, *a, env=env)
                raise SystemExit('killed after the local move' if after_move else 'killed after the push')
            return real_git(where, *a, env=env)
        def deliver(route, event, key, attempts):
            sent.append(event)
            return dict(status='delivered', at='2026-01-01', target='fixture', attempts=1, error=None)

        args.notify_adapter = 'stdout'
        with mock.patch.object(merge_batch, 'deliver', side_effect=deliver), \
                mock.patch('builtins.print'), mock.patch.dict(os.environ, env):
            with mock.patch.object(recover, 'git', crashing_git), self.assertRaises(SystemExit):
                recover.command(args)
            pushed = g('rev-parse', 'refs/heads/main', cwd=origin)
            self.assertNotEqual(pushed, tip)
            with a_later_second():
                self.assertEqual(recover.command(args), 3)
        self.assertEqual([e['event'] for e in sent], ['reverted'])
        self.assertEqual(sent[0]['revert_commit'], pushed)
        if after_move:
            self.assertNotIn('proof', sent[0])
        self.assertEqual(json.loads((root / 'state.json').read_text()), {'branch': 'main', 'green': pushed, 'pending': None})
        self.assertEqual((g('rev-parse', 'main'), g('rev-parse', 'refs/heads/main', cwd=origin)), (pushed, pushed))


class StrictConfig(unittest.TestCase):
    def test_c6_a_duplicate_key_fails_closed(self):
        factory = json.dumps(tmb.FACTORY)
        doubled = factory.replace('"run": ["/bin/sh", "run.sh"]', '"run": ["/bin/sh", "run.sh"], "run": ["true"]', 1)
        self.assertNotEqual(doubled, factory)
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder) / '.ci').mkdir()
            (Path(folder) / '.ci' / 'factory.json').write_text(doubled)
            cfg, problems = config.validate(FolderTree(folder))
        self.assertIsNone(cfg)
        self.assertTrue(problems and 'run' in json.dumps(problems), problems)


def drive(outcomes, parallel):
    """bisect.run as Batch.bisect drives it, on one key whose probe answers are `outcomes` (one per point)."""
    points = ['%040x' % (i + 1) for i in range(len(outcomes))]
    cache = [(points[-1], 'k', 'failed'), (points[0], 'k', 'passed')]
    state = bisect.run(bisect.initial_state(points, 0, ['k']),
                       lambda sha, keys: {key: outcomes[points.index(sha)] for key in keys}, cache=cache,
                       parallel=parallel)
    item = state['specs']['k']
    return int(item['culprit'], 16) - 1 if item['status'] == 'culprit' else None


class BisectInvariants(unittest.TestCase):
    """Check the properties needed to revert a change."""

    def test_b3_one_monotone_culprit_is_found_exactly(self):
        for points in range(2, 12):
            for first in range(1, points):
                for parallel in (1, 2, 3):
                    outcomes = ['passed'] * first + ['failed'] * (points - first)
                    self.assertEqual(drive(outcomes, parallel), first, (outcomes, parallel))

    def test_b2_a_named_culprit_failed_beside_a_parent_that_passed(self):
        for points in range(3, 9):
            for middle in itertools.product(('passed', 'failed'), repeat=points - 2):
                outcomes = ['passed', *middle, 'failed']
                for parallel in (1, 3):
                    found = drive(outcomes, parallel)
                    self.assertEqual((outcomes[found], outcomes[found - 1]), ('failed', 'passed'), outcomes)


if __name__ == '__main__':
    unittest.main()
