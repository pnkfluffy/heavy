"""history sync: redacted history records in a private Git repository (pipeline/history_sync.py, engine/history.py)."""
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

import fast_tools
from engine import history
from fast_tools import seed
import history_sync

fast_tools.install()

SCRIPT = Path(history_sync.__file__).resolve()
ROOT = SCRIPT.parents[1]
NOW = datetime(2026, 1, 8, 12, 0, tzinfo=timezone.utc)
TOPIC = '-100' + '0' * 10 + ':7'
GITHUB_TOKEN = 'gh' + 'p_' + 'Q7' * 18
AWS_KEY = 'AK' + 'IA' + 'Z' * 16
SLACK_TOKEN = 'xo' + 'xb-a1b2c3-d4e5f6'
API_KEY = 's' + 'k-' + 'live' * 6
JWT = 'ey' + 'JhbGciOiJIUzI1NiJ9.ey' + 'JzdWIiOiIxIn0.c2lnbmF0dXJl'
BOT_TOKEN = '123456789:' + 'B' * 35
PEM = '-----BEGIN ' + 'PRIVATE KEY-----\nMIIBVQIBADAN\n-----END ' + 'PRIVATE KEY-----'
URL_PASSWORD = 'hunter' + '2url'
ASSIGNED_SECRET = 'swordfish' + '42'
ENV_VALUE = 'prod' + '-cluster-9'
HOME_USER = 'ci' + 'owner'
IPV4 = '.'.join(['203', '0', '113', '77'])
IPV6 = '2001:db8:' + ':42'
USER_AT_HOST = 'deploy' + '@' + 'buildbox'
TAILNET_HOST = 'box.example.ts' + '.net'
LAN_HOST = 'nas.lan'
PLANTED = [GITHUB_TOKEN, AWS_KEY, SLACK_TOKEN, API_KEY, JWT, BOT_TOKEN, 'MIIBVQIBADAN', URL_PASSWORD, ASSIGNED_SECRET,
           ENV_VALUE, HOME_USER, IPV4, IPV6, USER_AT_HOST, TAILNET_HOST, LAN_HOST]
NOISY_LOG = '\n'.join([
    'token in output: ' + GITHUB_TOKEN, 'access key ' + AWS_KEY, 'chat ' + SLACK_TOKEN, 'key ' + API_KEY, 'jwt ' + JWT,
    'bot ' + BOT_TOKEN, PEM, 'Authorization: Bearer ' + ASSIGNED_SECRET, 'clone https://me:' + URL_PASSWORD + '@example.com/x',
    'db_password=' + ASSIGNED_SECRET, 'DEPLOY_TARGET=' + ENV_VALUE, 'at /Users/' + HOME_USER + '/work/x.py line 3',
    'connect ' + IPV4 + ' and [' + IPV6 + ']', 'ssh ' + USER_AT_HOST, 'host ' + TAILNET_HOST + ' and ' + LAN_HOST,
    'bisect key full::test_x.T.test_y at 00:33:08', 'FAIL: test_y (test_x.T)'])


def git(repo, *args, env=None):
    return subprocess.run(['git', '-C', str(repo), *args], check=True, capture_output=True, text=True,
                          env=env).stdout.strip()


def git_time(when):
    stamp = datetime.fromisoformat(when.replace('Z', '+00:00'))
    offset = int(stamp.utcoffset().total_seconds()) // 60
    return '%d %s%02d%02d' % (stamp.timestamp(), '-' if offset < 0 else '+', abs(offset) // 60, abs(offset) % 60)


def commits(repo, rows):
    """Commit the index once per (message, when, extra parents) row on HEAD, in one fast-import; the new shas."""
    found = subprocess.run(['git', '-C', str(repo), 'rev-parse', '--verify', '--quiet', 'HEAD'],
                           capture_output=True, text=True)
    parent = found.stdout.strip() if found.returncode == 0 else None
    tree = git(repo, 'write-tree')
    stream = []
    for mark, (message, when, extra) in enumerate(rows, 1):
        data = (message if message.endswith('\n') else message + '\n').encode()
        who = 'Dev <dev@example.invalid> ' + git_time(when)
        lines = ['commit HEAD', 'mark :%d' % mark, 'author ' + who, 'committer ' + who, 'data %d' % len(data)]
        links = (['from ' + parent] if parent else []) + ['merge ' + sha for sha in extra]
        stream.append('\n'.join(lines).encode() + b'\n' + data + '\n'.join(links + ['M 040000 %s ""' % tree, '']).encode())
        parent = ':%d' % mark
    with tempfile.TemporaryDirectory() as scratch:
        marks = Path(scratch) / 'marks'
        subprocess.run(['git', '-C', str(repo), 'fast-import', '--quiet', '--export-marks=' + str(marks)],
                       input=b''.join(stream), check=True, capture_output=True)
        shas = dict(line.split() for line in marks.read_text().splitlines())
    return [shas[':%d' % mark] for mark in range(1, len(rows) + 1)]


def drop_samples(repo):
    for sample in repo.glob('**/hooks/*.sample'):
        sample.unlink()
    return repo


def bare_seed(path):
    subprocess.run(['git', 'init', '--quiet', '--bare', str(path)], check=True)
    return drop_samples(path)


class Fixture(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name).resolve()
        self.checkout = self.root / 'app'
        self.state = self.root / 'state' / 'app'
        self.gate_dir = self.root / 'gate'
        self.remote = self.bare('remote.git')
        self.make_checkout()
        self.enroll()
        self.write_gate()
        self.write_batch()
        (self.root / 'deploys.log').write_text(
            '2026-01-05T04:49:44+0900 deploy release 4b8b1bda7 to ' + USER_AT_HOST + '\n'
            '2026-01-06 00:19:55 UTC deploy done DEPLOY_TARGET=' + ENV_VALUE + '\n'
            'no time on this line\n\n')
        (self.root / 'policy.json').write_text(json.dumps({'github_token': 'opaque', '_note': 'token=' + ASSIGNED_SECRET + ' from ' + IPV4, 'path': '/Users/' + HOME_USER + '/x',
                                                          'note': 'from ' + IPV4}))
        (self.root / 'linked.json').symlink_to(self.root / 'policy.json')
        self.gate_config = ['example/app']
        self.cfg = {'enabled': True, 'repository': str(self.remote), 'repository_id': 101, 'branch': 'main',
                    'include': ['landings', 'batches', 'deploys', 'state'], 'days': 7,
                    'work_dir': str(self.root / 'work'), 'gate_store': str(self.gate_dir / 'results.json'),
                    'deploy_log': str(self.root / 'deploys.log'),
                    'state_files': [str(self.root / '*.json')]}

    def bare(self, name):
        path = self.root / name
        shutil.copytree(seed('bare.git', bare_seed), path, symlinks=True)
        return path

    def commit(self, message, when, *parents_extra):
        return commits(self.checkout, [(message, when, parents_extra)])[0]

    @staticmethod
    def seed_checkout(path):
        path.mkdir()
        git(path, 'init', '--quiet', '-b', 'main')
        git(path, 'remote', 'add', 'origin', '.')
        (path / 'a.txt').write_text('a')
        git(path, 'add', 'a.txt')
        base, squash, head = commits(path, [('initial', '2025-12-20T10:00:00+00:00', ()),
                                            ('Add the report page (#12)', '2026-01-03T10:00:00+00:00', ()),
                                            ('feature work', '2026-01-03T12:00:00+00:00', ())])
        git(path, 'update-ref', 'HEAD', squash)
        rows = [('Merge pull request #%d from example/fix\n\nFix the export at /Users/%s' % (13, HOME_USER),
                 '2026-01-04T10:00:00+00:00', (head,)),
                ('Tidy docs', '2026-01-06T09:00:00+00:00', ()), ('Not closed yet (#15)', '2026-01-08T09:00:00+00:00', ())]
        shas = [base, squash, head, *commits(path, rows)]
        git(path, 'update-ref', 'refs/remotes/origin/main', 'HEAD')
        return drop_samples(path), shas

    def make_checkout(self):
        path, shas = seed('app', self.seed_checkout)
        shutil.copytree(path, self.checkout, symlinks=True)
        self.base, self.squash, self.head, self.merge, self.later, self.today = shas

    def enroll(self):
        site = json.loads((ROOT / 'config' / 'site.example.json').read_text())
        site['pipeline']['state_root'] = str(self.state.parent)
        site['enrolled'] = {'app': {'github': 'example/app', 'repo_id': 101, 'branch': 'main',
                                    'checkout': str(self.checkout)}}
        (self.root / 'site').mkdir()
        (self.root / 'site' / 'site.json').write_text(json.dumps(site))
        patched = mock.patch.dict(os.environ, {'COMPUTE_SITE_CONFIG': str(self.root / 'site' / 'site.json')})
        patched.start()
        self.addCleanup(patched.stop)
        patched = mock.patch.object(history, 'infra_patterns', return_value=history.infra_patterns())     # slow to load
        patched.start()
        self.addCleanup(patched.stop)

    def write_gate(self):
        logs = self.gate_dir / 'logs'
        logs.mkdir(parents=True)
        (logs / 'first.log').write_text('early lines\n' * 2000 + NOISY_LOG)
        (logs / 'fail.log').write_text(NOISY_LOG)
        self.gate = {
            'posted': {
                self.head: {'state': 'success', 'key': 'router:t1 export:public-tests+t1 selection:router',
                            'description': 'PR %d: green' % 13, 'at': '2026-01-04T09:00:00+00:00'},
                'f' * 40: {'state': 'failure', 'key': 'router:t0', 'description': 'PR %d: red' % 12,
                           'at': '2026-01-02T09:00:00+00:00'},
                'e' * 40: {'state': 'success', 'key': 'router:t2', 'description': 'PR %d: green' % 12,
                           'at': '2026-01-03T09:00:00+00:00'},
            },
            'suites': {
                'router:t1': {'verdict': 'pass', 'seconds': 30, 'attempts': 2, 'failed_first': [str(logs / 'first.log')],
                              'host': 'secret-host', 'job': 'job-x', 'log': str(logs / 'pass.log')},
                'export:public-tests+t1': {'verdict': 'pass', 'seconds': 50, 'attempts': 1},
                'router:t0': {'verdict': 'fail', 'seconds': 20, 'attempts': 2, 'log': str(logs / 'fail.log')},
                'router:t2#0123456789abcdef': {'verdict': 'pass', 'seconds': 25, 'attempts': 1},
            }}
        self.save_gate()

    def save_gate(self):
        (self.gate_dir / 'results.json').write_text(json.dumps(self.gate))

    def write_batch(self):
        (self.state / 'batches').mkdir(parents=True)
        (self.state / 'logs').mkdir()
        log = self.state / 'logs' / 'full-a2.log'
        log.write_text('setup\n' * 3000 + NOISY_LOG)
        tests = ['test_mod.T.test_%02d' % index for index in range(60)] + ['test_long.' + 'x' * 300]
        record = {'id': 'app-merge-' + self.merge, 'project': 'app', 'tip': self.merge, 'base': self.base,
                  'landings': 2, 'verdict': 'red', 'completedAt': '2026-01-04T11:00:00+00:00', 'flaky': [],
                  'rows': [{'spec': 'full', 'result': 'failed', 'tests': tests, 'logs': [str(log)], 'jobs': ['j1']},
                           {'spec': 'lint', 'result': 'passed', 'logs': [], 'jobs': ['j2']}],
                  'recovery': {'culprits': [{'sha': self.squash, 'pr': 12}], 'revert': {'pr': 14}}}
        (self.state / 'batches' / (self.merge + '.json')).write_text(json.dumps(record))

    def sync(self, **changes):
        options = {'visibility': lambda url: 101, 'gate_config': self.gate_config, 'home': str(self.root)}
        options.update(changes)
        with mock.patch('sys.stdout'), mock.patch('sys.stderr'):
            return history_sync.sync(self.cfg, NOW, **options)

    def remote_files(self, remote=None):
        remote = remote or self.remote
        rows = [row.split('\t', 1) for row in git(remote, 'ls-tree', '-r', '-z', 'main').split('\0') if row]
        blobs = subprocess.run(['git', '-C', str(remote), 'cat-file', '--batch'], check=True, capture_output=True,
                               input=b''.join(meta.split()[2].encode() + b'\n' for meta, _ in rows)).stdout
        files = {}
        for _, name in rows:
            header, blobs = blobs.split(b'\n', 1)
            size = int(header.split()[2])
            text = blobs[:size].decode().replace('\r\n', '\n').replace('\r', '\n')
            files[name], blobs = text.strip(), blobs[size + 1:]
        return files

    def lines(self, path):
        return [json.loads(line) for line in self.remote_files()[path].splitlines()]

    def last(self, path, record_id):
        return [item for item in self.lines(path) if item['id'] == record_id][-1]


class Sync(Fixture):
    def test_live_sync_reads_new_landings_from_the_source_branch(self):
        source = self.bare('app-source.git')
        git(self.checkout, 'push', '--quiet', str(source), 'HEAD:main')
        git(self.checkout, 'remote', 'set-url', 'origin', str(source))
        git(self.checkout, 'update-ref', 'refs/remotes/origin/main', self.merge)
        out = self.root / 'dry'
        self.assertEqual(self.sync(out=out), 0)
        self.assertEqual(git(self.checkout, 'rev-parse', 'origin/main'), self.merge)
        self.assertEqual(self.sync(), 0)
        path = 'history/app/2026-01-06.jsonl'
        self.assertIn(path, self.remote_files())
        self.assertEqual(self.last(path, 'landing:app:' + self.later)['title'], 'Tidy docs')
        self.assertEqual(git(self.checkout, 'rev-parse', 'HEAD'), self.today)

    def test_kit_landing_exports_the_matching_pr_title_and_merge_time(self):
        watcher = self.root / 'watcher' / 'settings.json'
        watcher.parent.mkdir()
        watcher.write_text(json.dumps({'ciKitProject': 'app'}))
        rows = [
            {'number': 13, 'mergeCommit': {'oid': self.merge},
             'title': 'PR title from GitHub', 'mergedAt': '2026-01-05T00:01:00Z', 'updatedAt': '2026-01-05T00:01:00Z'},
            {'number': 12, 'mergeCommit': {'oid': self.base},
             'title': 'Title from a different merge', 'mergedAt': '2026-01-03T11:00:00Z', 'updatedAt': '2026-01-03T11:00:00Z'},
        ]
        response = {'data': {'repository': {'pullRequests': {
            'nodes': rows, 'pageInfo': {'hasNextPage': False, 'endCursor': None},
        }}}}
        run = subprocess.run

        def github(command, *args, **kwargs):
            if command[:3] == ['gh', 'api', 'graphql']:
                return subprocess.CompletedProcess(command, 0, json.dumps(response), '')
            return run(command, *args, **kwargs)

        out = self.root / 'dry'
        with mock.patch.object(subprocess, 'run', side_effect=github), \
                mock.patch.object(history_sync, 'WATCHER_CONFIG', watcher):
            self.assertEqual(self.sync(out=out), 0)
        merge = next(json.loads(line) for line in (out / 'history/app/2026-01-04.jsonl').read_text().splitlines()
                     if json.loads(line)['id'] == 'landing:app:' + self.merge)
        self.assertEqual((merge['title'], merge['merged_at'], merge['at']),
                         ('PR title from GitHub', '2026-01-05T00:01:00Z', '2026-01-04T10:00:00Z'))
        squash = json.loads((out / 'history/app/2026-01-03.jsonl').read_text())
        self.assertEqual((squash['title'], squash['merged_at']), ('Add the report page', '2026-01-03T10:00:00Z'))

    def test_planted_values_never_reach_the_repository(self):
        self.assertEqual(self.sync(), 0)
        files = self.remote_files()
        text = '\n'.join(files.values())
        for value in PLANTED:
            self.assertNotIn(value, text)
        for commit in (self.squash, self.merge, self.base):
            self.assertIn(commit, text)
        self.assertIn('"merged_at":"2026-01-04T10:00:00Z"', text)
        self.assertNotIn('full::test_x.T.test_y at 00:33:08', text)
        self.assertIn('Fix the export at [home]', text)
        self.assertNotIn('secret-host', text)
        self.assertNotIn(str(self.root), text)
        self.assertEqual([match for content in files.values() for match in history.scan_file(content)], [])
        policy = json.loads(files['state/policy.json'])
        self.assertNotIn('github_token', policy)
        self.assertNotIn('path', policy)
        self.assertNotIn('_note', policy)
        self.assertEqual(sorted(name for name in files if name.startswith('state/')), ['state/policy.json'])

    def test_days_are_the_closed_utc_days_of_the_window(self):
        self.assertEqual(self.sync(), 0)
        files = self.remote_files()
        self.assertEqual(sorted(files), [
            'history/app/2026-01-03.jsonl', 'history/app/2026-01-04.jsonl', 'history/app/2026-01-06.jsonl',
            'history/deploys/2026-01-04.jsonl', 'history/deploys/2026-01-06.jsonl', 'state/policy.json'])
        stamp = int(datetime(2026, 1, 7, 23, 59, 59, tzinfo=timezone.utc).timestamp())
        self.assertEqual(git(self.remote, 'log', '-1', '--format=%s%n%an <%ae>%n%cn <%ce>%n%at %ct', 'main'),
                         'history: 2026-01-01..2026-01-07\nHistory Sync <history-sync@example.invalid>\n'
                         'History Sync <history-sync@example.invalid>\n%d %d' % (stamp, stamp))
        deploy = self.lines('history/deploys/2026-01-04.jsonl')[0]
        self.assertEqual((deploy['at'], deploy['release'], deploy['project']), ('2026-01-04T19:49:44Z', '4b8b1bda7', 'deploys'))
        self.assertEqual(deploy['event'], 'deploy')
        self.assertNotIn('text', deploy)

    def test_landings_find_their_gate_and_batch(self):
        self.assertEqual(self.sync(), 0)
        merge = self.last('history/app/2026-01-04.jsonl', 'landing:app:' + self.merge)
        self.assertEqual((merge['pr'], merge['title']), (13, 'Fix the export at [home]'))
        self.assertEqual(merge['gate']['verdict'], 'success')
        self.assertEqual(merge['gate']['seconds'], 50)
        self.assertEqual([(row['suite'], row['attempts']) for row in merge['gate']['suites']], [('router', 2), ('export', 1)])
        first, exported = merge['gate']['suites']
        path = self.gate_dir / 'logs' / 'first.log'
        self.assertEqual(first['log_ref'], {'file': 'first.log', 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()})
        self.assertEqual(first['failure_class'], 'red')
        self.assertNotIn('log_excerpt', first)
        self.assertNotIn('log_excerpt', exported)
        self.assertNotIn('log_ref', exported)
        self.assertEqual(merge['batch'], {'id': 'app-merge-' + self.merge, 'verdict': 'red', 'culprit': self.squash,
                                          'revert_pr': 14, 'flaky': [], 'seconds_from_merge': 3600})

        squash = self.last('history/app/2026-01-03.jsonl', 'landing:app:' + self.squash)
        self.assertEqual((squash['pr'], squash['title']), (12, 'Add the report page'))
        self.assertEqual(squash['gate']['verdict'], 'success')
        self.assertEqual(squash['gate']['suites'], [{'suite': 'router', 'verdict': 'pass', 'seconds': 25, 'attempts': 1}])
        self.assertEqual(squash['batch']['id'], 'app-merge-' + self.merge)

        later = self.last('history/app/2026-01-06.jsonl', 'landing:app:' + self.later)
        self.assertEqual((later['pr'], later['gate'], later['batch']), (None, None, None))
        self.assertNotIn('landing:app:' + self.today, json.dumps(self.remote_files()))

    def test_batch_record_caps_tests_and_omits_excerpt(self):
        self.assertEqual(self.sync(), 0)
        batch = self.last('history/app/2026-01-04.jsonl', 'batch:app:app-merge-' + self.merge)
        self.assertEqual((batch['verdict'], batch['culprit'], batch['revert_pr'], batch['landings']),
                         ('red', self.squash, 14, 2))
        full, lint = batch['runs']
        self.assertEqual(lint, {'spec': 'lint', 'result': 'passed'})
        self.assertEqual(len(full['tests']), history.TESTS_PER_RUN)
        self.assertTrue(all(len(name) <= 300 for name in full['tests']))
        self.assertEqual(full['failure_class'], 'red')
        path = self.state / 'logs' / 'full-a2.log'
        self.assertEqual(full['log_ref'], {'file': 'full-a2.log', 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()})
        self.assertNotIn('log_excerpt', full)

    def test_rerun_changes_nothing_and_a_fresh_work_dir_makes_the_same_commit(self):
        self.assertEqual(self.sync(), 0)
        first = git(self.remote, 'rev-parse', 'main')
        self.assertEqual(self.sync(), 0)
        self.cfg['work_dir'] = str(self.root / 'fresh')
        self.assertEqual(self.sync(), 0)
        self.assertEqual(git(self.remote, 'rev-list', '--count', 'main'), '1')
        self.assertEqual(git(self.remote, 'rev-parse', 'main'), first)

        other = self.bare('other.git')
        self.cfg.update(repository=str(other), work_dir=str(self.root / 'other-work'))
        self.assertEqual(self.sync(), 0)
        self.assertEqual(git(other, 'rev-parse', 'main'), first)

    def test_a_changed_record_appends_a_line_and_keeps_the_old_one(self):
        self.assertEqual(self.sync(), 0)
        self.gate['posted'][self.head]['state'] = 'failure'
        self.save_gate()
        self.assertEqual(self.sync(), 0)
        rows = [item for item in self.lines('history/app/2026-01-04.jsonl') if item['id'] == 'landing:app:' + self.merge]
        self.assertEqual([row['gate']['verdict'] for row in rows], ['success', 'failure'])
        self.assertEqual(git(self.remote, 'rev-list', '--count', 'main'), '2')

    def test_a_failed_earlier_run_leaves_nothing_behind(self):
        self.assertEqual(self.sync(), 0)
        tree = self.root / 'work' / 'repo'
        (tree / 'history' / 'app' / 'stray.jsonl').write_text('half written\n')
        git(tree, '-c', 'user.name=Dev', '-c', 'user.email=dev@example.invalid', 'commit', '--quiet', '--allow-empty',
            '-m', 'local only')
        self.assertEqual(self.sync(), 0)
        self.assertEqual(git(self.remote, 'rev-list', '--count', 'main'), '1')
        self.assertFalse((tree / 'history' / 'app' / 'stray.jsonl').exists())

    def test_failed_push_exits_non_zero(self):
        hook = self.remote / 'hooks' / 'pre-receive'
        hook.write_text('#!/bin/sh\nexit 1\n')
        hook.chmod(0o755)
        self.assertEqual(self.sync(), 1)

    def test_visibility_is_checked_before_clone_and_before_push(self):
        calls = []
        self.assertEqual(self.sync(visibility=lambda url: calls.append(url) or 101), 0)
        self.assertEqual(calls, [str(self.remote)] * 2)
        self.assertEqual(self.sync(visibility=lambda url: 'public'), history_sync.REFUSED)

    def test_dry_run_writes_a_local_repository_only(self):
        out = self.root / 'dry'
        self.cfg['enabled'] = False
        self.assertEqual(self.sync(out=out, visibility=lambda url: self.fail('no visibility check in a dry run')), 0)
        self.assertTrue((out / 'history' / 'app' / '2026-01-04.jsonl').is_file())
        self.assertEqual(git(out, 'remote'), '')
        self.assertFalse((self.root / 'work').exists())
        self.assertNotEqual(subprocess.run(['git', '-C', str(self.remote), 'rev-parse', '--verify', 'main'],
                                           capture_output=True).returncode, 0)


class Visibility(Fixture):
    def fake_gh(self, script):
        folder = self.root / 'bin'
        folder.mkdir(exist_ok=True)
        (folder / 'gh').write_text('#!/bin/sh\n' + script)
        (folder / 'gh').chmod(0o755)
        return mock.patch.dict(os.environ, {'PATH': '%s:%s' % (folder, os.environ['PATH'])})

    def test_refuses_anything_but_a_private_github_repository(self):
        answers = {
            'public': 'echo \'{"private": false, "visibility": "public"}\'',
            'internal': 'echo \'{"private": true, "visibility": "internal"}\'',
            'error': 'echo "HTTP 404" >&2; exit 1',
            'not json': 'echo "<html>"',
            'missing id': 'echo \'{"private": true, "visibility": "private"}\'',
            'boolean id': 'echo \'{"private": true, "visibility": "private", "id": true}\'',
        }
        self.cfg['repository'] = 'https://github.com/example/history.git'
        for name, script in answers.items():
            with self.subTest(name), self.fake_gh(script):
                self.assertIsNotNone(history_sync.github_visibility(self.cfg['repository']))
                self.assertEqual(self.sync(visibility=history_sync.github_visibility), history_sync.REFUSED)
                self.assertFalse((self.root / 'work').exists())
        with self.fake_gh('exit 0'):
            for url in ('', 'https://gitlab.com/example/history.git', str(self.remote), 'https://github.com/example'):
                self.assertIsNotNone(history_sync.github_visibility(url), url)

    def test_private_answer_passes_for_https_and_ssh_urls(self):
        with self.fake_gh('[ "$2" = repos/example/history ] || exit 1\necho \'{"private": true, "visibility": "private", "id": 101}\''):
            for url in ('https://github.com/example/history', 'https://github.com/example/history.git',
                        'git@github.com:example/history.git'):
                self.assertEqual(history_sync.github_visibility(url), 101, url)


class Engine(unittest.TestCase):
    def test_file_scan_reads_json_as_redaction_does(self):
        clean = json.dumps({'app:test/connect-status.test.ts': True, 'api_token': '[redacted]'}, indent=1)
        self.assertEqual(history.scan_file(clean), [])
        home = '/'.join(['', 'home', 'someone', 'x'])
        leaked = json.dumps({'api_token': 'plain'}) + '\n' + json.dumps({'path': home}) + '\n'
        self.assertEqual(sorted(name for name, _ in history.scan_file(leaked)), ['home-path', 'secret-key'])
        text = 'see %s\n' % '/'.join(['', 'Users', 'someone', 'x'])
        self.assertEqual([name for name, _ in history.scan_file(text)], ['home-path'])

    def test_day_file_skips_records_that_do_not_fit(self):
        records = [history.record('batch', 'app', 'b%d' % index, '2026-01-02T00:00:0%dZ' % index, 'merge-batch',
                                  runs=[{'spec': 'full', 'tests': ['x' * 200]}]) for index in range(3)]
        cap = (len(history.canonical(records[0])) + 1) * 2
        text, skipped = history.merge_day('', records, cap=cap)
        rows = [json.loads(line) for line in text.splitlines()]
        self.assertEqual(skipped, 1)
        self.assertEqual(rows, records[:2])
        self.assertTrue(all('log_excerpt' not in row['runs'][0] and 'excerpt_dropped' not in row for row in rows))
        self.assertEqual(history.merge_day(text, records, cap=cap), (text, 1))

    def test_deploy_events_only_export_fields_from_known_positions(self):
        at = datetime(2026, 1, 4, tzinfo=timezone.utc)
        line = '2026-01-04T00:00:00+0000 rollback 4b8b1bda7 (previous: releases/abcd123) opaque-detail'
        rollback = history.deploy(line, at)
        self.assertEqual({k: rollback[k] for k in ('event', 'release', 'previous_release', 'result')},
                         {'event': 'rollback', 'release': '4b8b1bda7', 'previous_release': 'abcd123', 'result': 'applied'})
        line = '2026-01-04 00:00:00 UTC status: router window w894 deploy-step END success token=opaque-detail'
        window = history.deploy(line, at)
        self.assertEqual((window['event'], window['window'], window['result']), ('window-end', 'w894', 'success'))
        note = history.deploy('2026-01-04 00:00:00 UTC opaque-detail 4b8b1bda7', at)
        for event in (rollback, window, note):
            self.assertNotIn('opaque-detail', history.canonical(event))
            self.assertNotIn('text', event)
        self.assertNotIn('release', note)

    def test_deploy_times_in_offset_utc_and_local_zone_forms(self):
        self.assertEqual(history.deploy_time('2026-01-14T04:49:44+0900 deploy'),
                         datetime(2026, 1, 13, 19, 49, 44, tzinfo=timezone.utc))
        self.assertEqual(history.deploy_time('2026-01-14 00:19:55 UTC deploy'),
                         datetime(2026, 1, 14, 0, 19, 55, tzinfo=timezone.utc))
        with mock.patch.dict(os.environ, {'TZ': 'XST-9'}):
            time.tzset()
            try:
                self.assertEqual(history.deploy_time('2026-01-14 00:19:55 XST deploy', time.tzname),
                                 datetime(2026, 1, 13, 15, 19, 55, tzinfo=timezone.utc))
            finally:
                os.environ.pop('TZ', None)
        time.tzset()
        self.assertIsNone(history.deploy_time('2026-01-14 00:19:55 QQQ deploy', ('XST',)))
        self.assertIsNone(history.deploy_time('deploy without a time'))


class Installer(unittest.TestCase):
    def test_copies_the_two_units_and_leaves_them_alone_on_a_rerun(self):
        with tempfile.TemporaryDirectory() as scratch:
            units = Path(scratch) / 'units'
            env = dict(os.environ, HISTORY_SYNC_UNIT_DIR=str(units))
            installer = [str(ROOT / 'pipeline' / 'install-history-sync.sh')]
            subprocess.run(installer, check=True, env=env)
            names = ['ci-pipeline-history-sync.service', 'ci-pipeline-history-sync.timer']
            self.assertEqual(sorted(path.name for path in units.iterdir()), names)
            for name in names:
                self.assertEqual((units / name).read_bytes(), (ROOT / 'systemd' / name).read_bytes())
                self.assertEqual((units / name).stat().st_mode & 0o777, 0o600)
            os.utime(units / names[0], (1000, 1000))
            subprocess.run(installer, check=True, env=env)
            self.assertEqual((units / names[0]).stat().st_mtime, 1000)


class OffByDefault(unittest.TestCase):
    def test_template_settings_run_nothing(self):
        with tempfile.TemporaryDirectory() as scratch:
            marker = Path(scratch) / 'git-ran'
            (Path(scratch) / 'git').write_text('#!/bin/sh\ntouch %s\n' % marker)
            (Path(scratch) / 'git').chmod(0o755)
            env = dict(os.environ, COMPUTE_SITE_CONFIG=str(ROOT / 'config' / 'site.example.json'), PATH=scratch)
            result = subprocess.run([sys.executable, '-B', str(SCRIPT), 'run'], capture_output=True, text=True, env=env)
            self.assertEqual((result.returncode, result.stdout.strip()), (0, 'history sync is off'), result.stderr)
            self.assertFalse(marker.exists())


if __name__ == '__main__':
    unittest.main()
