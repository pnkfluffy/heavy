"""Retention cannot race a deployment or retire evidence, fresh files or a live release."""
import contextlib
import fcntl
import io
import json
import os
from pathlib import Path
import sys
import subprocess
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'router'))
import cleanup
import release_cleanup as rc


class ReleaseRetention(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name) / 'repo'
        self.repo = Path(self.tmp.name) / 'git'
        subprocess.run(['git', 'init', '--bare', str(self.repo)], capture_output=True, check=True)
        blob = self.git(['hash-object', '-w', '--stdin'], 'original source\n')
        self.tree = self.git(['mktree'], '100644 blob ' + blob + '\trouter.py\n')
        (self.base / 'releases').mkdir(parents=True)
        self.now = time.time()
        self.releases = [self.release(n, 72 - n) for n in range(6)]
        (self.base / 'current').symlink_to('releases/' + self.releases[0].name)
        (self.base / 'previous').symlink_to('releases/' + self.releases[1].name)
        self.rule = {'keep': 2, 'min_age_h': 24}
        p = mock.patch.object(rc, 'contains_mount', return_value=False)
        p.start(); self.addCleanup(p.stop)
        p = mock.patch.object(rc, 'copy_has_process', return_value=False)
        p.start(); self.addCleanup(p.stop)

    def git(self, args, data=None):
        return subprocess.run(['git', '-C', str(self.repo), '-c', 'user.name=CI', '-c',
                               'user.email=ci@example.invalid'] + args, input=data, text=True,
                              capture_output=True, check=True).stdout.strip()

    def release(self, n, age):
        commit = self.git(['commit-tree', self.tree, '-m', 'release ' + str(n)])
        path = self.base / 'releases' / commit
        path.mkdir()
        (path / 'DEPLOY.json').write_text(json.dumps({'commit': path.name, 'live_hash': 'a' * 64}))
        (path / 'router.py').write_text('original source\n')
        self.age(path, age)
        return path

    def age(self, path, hours):
        when = self.now - hours * 3600
        for p in [*path.rglob('*'), path]:
            os.utime(p, (when, when), follow_symlinks=False)

    def run_pass(self, dry=False):
        return rc.clean_releases(str(self.base), str(self.repo), self.rule, dry, self.now)

    def test_retains_pointers_and_newest_and_removes_only_rebuildable_installs(self):
        result = self.run_pass()
        self.assertEqual(result['errors'], [])
        self.assertEqual({r['commit'] for r in result['deleted']}, {p.name for p in self.releases[2:4]})
        for row in result['deleted']:
            self.assertEqual(self.git(['show', row['commit'] + ':router.py']), 'original source')
            self.assertFalse((self.base / 'releases' / row['commit']).exists())
        for p in self.releases[:2] + self.releases[4:]:
            self.assertTrue(p.is_dir())
        self.assertEqual(self.run_pass()['deleted'], [])

    def test_dry_run_removes_nothing(self):
        self.assertEqual(len(self.run_pass(True)['deleted']), 2)
        self.assertTrue(all(p.exists() for p in self.releases))

    def test_lock_held_by_another_process_prevents_retirement_until_released(self):
        holder = subprocess.Popen(
            [sys.executable, '-c', 'import fcntl, sys\nf = open(sys.argv[1], "a")\nfcntl.flock(f, fcntl.LOCK_EX)\n'
             'print("held", flush=True)\nsys.stdin.read()', str(self.base / 'deploy.lock')],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        try:
            self.assertEqual(holder.stdout.readline().strip(), 'held')
            self.assertEqual(self.run_pass()['skipped'], 'deploy writer active')
            self.assertTrue(all(p.exists() for p in self.releases))
        finally:
            holder.stdin.close()
            holder.wait(10)
            holder.stdout.close()
        self.assertEqual(len(self.run_pass()['deleted']), 2)

    def test_idle_deploy_lock_file_allows_retirement(self):
        lock = self.base / 'deploy.lock'
        lock.touch()
        os.utime(lock, (self.now - 30 * 86400, self.now - 30 * 86400))
        result = self.run_pass()
        self.assertNotIn('skipped', result)
        self.assertEqual({r['commit'] for r in result['deleted']}, {p.name for p in self.releases[2:4]})
        self.assertTrue(lock.exists())

    def test_fail_closed_on_missing_or_external_rollback(self):
        (self.base / 'previous').unlink()
        self.assertTrue(self.run_pass()['errors'])
        (self.base / 'previous').symlink_to(self.tmp.name)
        self.assertTrue(self.run_pass()['errors'])
        self.assertTrue(all(p.exists() for p in self.releases))

    def test_keeps_live_unknown_evidence_and_deep_recent_files(self):
        for name in ['KEEP', 'results', 'proofs', '.git']:
            with self.subTest(name=name):
                p = self.releases[2]
                (p / name).mkdir()
                self.age(p, 70)
                self.assertNotIn(p.name, [r['commit'] for r in self.run_pass(True)['deleted']])
                (p / name).rmdir()
        p = self.releases[2]
        (p / 'nested').mkdir()
        (p / 'nested' / 'fresh').write_text('live')
        self.assertNotIn(p.name, [r['commit'] for r in self.run_pass(True)['deleted']])
        with mock.patch.object(rc, 'copy_has_process', return_value=True):
            self.assertEqual(self.run_pass()['deleted'], [])
        with mock.patch.object(rc, 'contains_mount', return_value=True):
            self.assertEqual(self.run_pass()['deleted'], [])

    def test_unknown_manifest_and_linked_store_are_preserved(self):
        (self.releases[2] / 'DEPLOY.json').write_text('{}')
        self.age(self.releases[2], 70)
        self.assertNotIn(self.releases[2].name, [r['commit'] for r in self.run_pass()['deleted']])
        other = Path(self.tmp.name) / 'other'
        other.mkdir()
        os.rename(self.base / 'releases', other / 'releases')
        (self.base / 'releases').symlink_to(other / 'releases')
        self.assertIn('linked', self.run_pass()['skipped'])

    def test_absent_source_commit_is_retained(self):
        self.repo = Path(self.tmp.name) / 'empty-git'
        subprocess.run(['git', 'init', '--bare', str(self.repo)], capture_output=True, check=True)
        result = self.run_pass()
        self.assertEqual(result['deleted'], [])
        self.assertTrue(all(p.exists() for p in self.releases))

    def test_named_evidence_and_invalid_pin_file_are_retained(self):
        self.rule['protected_commits'] = [self.releases[2].name]
        result = self.run_pass(True)
        self.assertNotIn(self.releases[2].name, [r['commit'] for r in result['deleted']])
        (self.base / 'release-evidence.json').write_text('["bad"]')
        result = self.run_pass()
        self.assertEqual(result['deleted'], [])
        self.assertTrue(result['errors'])

    def test_peer_removes_only_commits_verified_by_the_source_caller(self):
        result = rc.clean_releases(str(self.base), str(self.repo), self.rule, now=self.now, verified_commits=[])
        self.assertEqual(result['deleted'], [])
        result = rc.clean_releases(str(self.base), str(self.repo), self.rule, now=self.now,
                                   verified_commits=[self.releases[2].name])
        self.assertEqual([r['commit'] for r in result['deleted']], [self.releases[2].name])
        self.assertTrue(self.releases[3].exists())

    def test_source_caller_uses_git_objects_in_its_own_repo(self):
        self.git(['update-ref', 'refs/heads/source', self.releases[2].name])
        self.assertIn(self.releases[2].name, rc.known_commits(str(self.repo)))

    def test_standard_runtime_link_is_unlinked_without_touching_cache(self):
        cache = self.base.parent / 'compute-router' / 'toolchain' / 'cache'
        cache.mkdir(parents=True)
        (cache / 'keep').write_text('shared cache stays')
        link = self.releases[2] / 'router' / 'toolchain' / 'cache'
        link.parent.mkdir(parents=True)
        link.symlink_to(cache.resolve())
        self.age(self.releases[2], 70)
        result = self.run_pass()
        self.assertIn(self.releases[2].name, [r['commit'] for r in result['deleted']])
        self.assertEqual((cache / 'keep').read_text(), 'shared cache stays')

    def test_unknown_cache_link_target_is_retained(self):
        cache = Path(self.tmp.name) / 'owner-data'
        cache.mkdir()
        link = self.releases[2] / 'router' / 'toolchain' / 'cache'
        link.parent.mkdir(parents=True)
        link.symlink_to(cache.resolve())
        self.age(self.releases[2], 70)
        result = self.run_pass()
        self.assertNotIn(self.releases[2].name, [r['commit'] for r in result['deleted']])
        self.assertTrue(cache.exists())

    def test_links_tracked_inside_the_release_are_retired_with_it(self):
        release = self.releases[2]
        (release / '.agents' / 'skills' / 'verify').mkdir(parents=True)
        (release / '.claude' / 'skills').mkdir(parents=True)
        (release / '.claude' / 'skills' / 'verify').symlink_to('../../.agents/skills/verify')
        (release / 'units').mkdir()
        (release / 'units' / 'capture.conf').write_text('[Service]\n')
        (release / 'units' / 'drop.conf').symlink_to('capture.conf')
        self.age(release, 70)
        result = self.run_pass()
        self.assertIn(release.name, [r['commit'] for r in result['deleted']])
        self.assertFalse(release.exists())

    def test_links_that_leave_the_release_keep_it(self):
        outside = Path(self.tmp.name) / 'owner-data'
        outside.mkdir()
        (outside / 'keep').write_text('owner data\n')
        for name, target in (('escape', '../../../owner-data'), ('absolute', str(outside))):
            with self.subTest(name=name):
                link = self.releases[2] / name
                link.symlink_to(target)
                self.age(self.releases[2], 70)
                self.assertNotIn(self.releases[2].name, [r['commit'] for r in self.run_pass(True)['deleted']])
                link.unlink()
        self.assertEqual((outside / 'keep').read_text(), 'owner data\n')

    def test_a_chain_of_links_that_leaves_the_release_keeps_it(self):
        outside = Path(self.tmp.name) / 'outside'
        outside.mkdir()
        deep = self.releases[2] / 'a' / 'b' / 'c' / 'd'
        deep.mkdir(parents=True)
        (deep / 'x').symlink_to('../../../../q')
        (deep / 'chain').symlink_to('x/../../../../outside')
        self.age(self.releases[2], 70)
        self.assertNotIn(self.releases[2].name, [r['commit'] for r in self.run_pass(True)['deleted']])

    def test_second_process_check_catches_new_holder(self):
        with mock.patch.object(rc, 'copy_has_process', side_effect=[False, True, False, True]):
            result = self.run_pass()
        self.assertEqual(result['deleted'], [])
        self.assertTrue(all(p.exists() for p in self.releases))


class ObserverReleaseRetention(unittest.TestCase):
    """observer-releases/ follows the router rules under its own writer lock and its own pointer."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name) / 'repo'
        (self.base / 'observer-releases').mkdir(parents=True)
        (self.base / 'releases').mkdir()
        self.now = time.time()
        self.commits = [str(n) * 40 for n in range(6)]
        self.releases = [self.release(commit, 72 - 10 * n) for n, commit in enumerate(self.commits)]
        (self.base / 'observers-current').symlink_to('observer-releases/' + self.commits[0])
        self.router = self.base / 'releases' / ('f' * 40)
        self.router.mkdir()
        (self.router / 'DEPLOY.json').write_text(json.dumps({'commit': 'f' * 40, 'live_hash': 'a' * 64}))
        self.age(self.router, 90)
        self.rule = {'keep': 2, 'min_age_h': 24}
        p = mock.patch.object(rc, 'contains_mount', return_value=False)
        p.start(); self.addCleanup(p.stop)
        self.busy, self.process_check = set(), rc.copy_has_process
        p = mock.patch.object(rc, 'copy_has_process', side_effect=lambda path: path in self.busy)
        p.start(); self.addCleanup(p.stop)

    def release(self, commit, hours):
        path = self.base / 'observer-releases' / commit
        (path / 'watcher').mkdir(parents=True)
        (path / 'OBSERVER.json').write_text(json.dumps({'commit': commit, 'tree_hash': 'b' * 64}))
        (path / 'watcher' / 'goal_alerts.py').write_text('observer source\n')
        self.age(path, hours)
        return path

    def age(self, path, hours):
        when = self.now - hours * 3600
        for p in [*path.rglob('*'), path]:
            os.utime(p, (when, when), follow_symlinks=False)

    def run_pass(self, dry=False):
        return rc.clean_releases(str(self.base), str(self.base / 'src'), self.rule, dry, self.now,
                                 verified_commits=self.commits + ['f' * 40], kind='observer-releases')

    def test_keeps_the_pointer_target_and_the_newest_and_removes_old_observer_releases(self):
        result = self.run_pass()
        self.assertEqual((result['kind'], result['errors']), ('observer-releases', []))
        self.assertEqual({r['commit'] for r in result['deleted']}, set(self.commits[1:4]))
        self.assertEqual(result['protected'], sorted({self.commits[0], self.commits[4], self.commits[5]}))
        self.assertEqual([p.is_dir() for p in self.releases], [True, False, False, False, True, True])
        self.assertTrue(self.router.is_dir())
        self.assertEqual(self.run_pass()['deleted'], [])

    def test_dry_run_lists_bytes_and_removes_nothing(self):
        result = self.run_pass(True)
        self.assertEqual(len(result['deleted']), 3)
        self.assertTrue(all(row['bytes'] > 0 for row in result['deleted']))
        self.assertTrue(all(p.is_dir() for p in self.releases))

    def test_observers_lock_blocks_only_the_observer_store(self):
        with (self.base / 'observers.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self.assertEqual(self.run_pass()['skipped'], 'observers writer active')
            self.assertTrue(all(p.is_dir() for p in self.releases))
        with (self.base / 'deploy.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self.assertEqual(len(self.run_pass()['deleted']), 3)

    def test_a_running_observer_keeps_its_release(self):
        self.busy.add(os.path.realpath(self.releases[2]))
        result = self.run_pass()
        self.assertIn({'commit': self.commits[2], 'reason': 'process or failed use check'}, result['kept'])
        self.assertTrue(self.releases[2].is_dir())
        self.assertEqual({r['commit'] for r in result['deleted']}, {self.commits[1], self.commits[3]})

    def test_a_process_with_its_cwd_in_an_old_release_keeps_it(self):
        with mock.patch.object(rc, 'copy_has_process', self.process_check):
            sleeper = subprocess.Popen(['sleep', '60'], cwd=str(self.releases[3]))
            try:
                result = self.run_pass()
            finally:
                sleeper.kill()
                sleeper.wait(10)
        self.assertIn({'commit': self.commits[3], 'reason': 'process or failed use check'}, result['kept'])
        self.assertTrue(self.releases[3].is_dir())

    def through_pointer(self, moved_by, pad=''):
        """A process that runs a file through observers-current, then the pointer moves moved_by seconds later."""
        link = self.base / 'observers-current'
        client = subprocess.Popen([sys.executable, '-c', 'import sys, time; time.sleep(60)', pad,
                                   str(link) + '/watcher/launchd-watch.mjs'])
        self.addCleanup(client.wait, 10)
        self.addCleanup(client.kill)
        when = time.time() + moved_by
        os.utime(link, (when, when), follow_symlinks=False)

    def test_a_process_started_before_the_pointer_moved_keeps_every_release_built_before_it(self):
        self.through_pointer(10)
        result = self.run_pass()
        self.assertEqual((result['deleted'], result['errors']), ([], []))
        self.assertEqual(result['protected'], sorted(self.commits))
        self.assertTrue(all(p.is_dir() for p in self.releases))

    def test_an_exported_terminal_width_does_not_hide_a_process_started_before_the_pointer_moved(self):
        self.through_pointer(10, 'x' * 200)
        with mock.patch.dict(os.environ, {'COLUMNS': '120'}):
            result = self.run_pass()
        self.assertEqual((result['deleted'], result['errors']), ([], []))
        self.assertTrue(all(p.is_dir() for p in self.releases))

    def test_a_process_started_after_the_pointer_moved_protects_nothing_more(self):
        self.through_pointer(-10)
        self.assertEqual({r['commit'] for r in self.run_pass()['deleted']}, set(self.commits[1:4]))

    def test_a_missing_or_mismatched_marker_keeps_the_release(self):
        (self.releases[1] / 'OBSERVER.json').unlink()
        (self.releases[2] / 'OBSERVER.json').write_text(json.dumps({'commit': self.commits[3], 'tree_hash': 'b' * 64}))
        (self.releases[3] / 'OBSERVER.json').write_text(json.dumps({'commit': self.commits[3], 'live_hash': 'b' * 64}))
        for release in self.releases[1:4]:
            self.age(release, 70)
        self.assertEqual(self.run_pass()['deleted'], [])
        self.assertTrue(all(p.is_dir() for p in self.releases))

    def test_a_missing_or_foreign_pointer_removes_nothing(self):
        (self.base / 'observers-current').unlink()
        self.assertTrue(self.run_pass()['errors'])
        (self.base / 'observers-current').symlink_to('releases/' + 'f' * 40)
        self.assertTrue(self.run_pass()['errors'])
        self.assertTrue(all(p.is_dir() for p in self.releases))

    def test_the_router_pass_leaves_observer_releases_alone(self):
        (self.base / 'current').symlink_to('releases/' + 'f' * 40)
        (self.base / 'previous').symlink_to('releases/' + 'f' * 40)
        result = rc.clean_releases(str(self.base), str(self.base / 'src'), self.rule, False, self.now,
                                   verified_commits=self.commits)
        self.assertEqual((result['kind'], result['deleted'], result['errors']), ('router-releases', [], []))
        self.assertTrue(all(p.is_dir() for p in self.releases))


class CallerReleaseStore(unittest.TestCase):
    """The hourly pass retires the caller's own installed releases even when the caller runs no CI jobs."""

    def run_main(self, machines, *flags, records=None, report='--json'):
        cfg = {'machines': machines, 'never_use_hosts': ['caller'],
               'cleanup': {'router_releases': {'keep': 2, 'min_age_h': 24}}}
        stores = []

        def clean(base, repo, rule, dry, kind):
            stores.append(base)
            return dict({'kind': kind, 'dry': dry, 'deleted': [], 'kept': [], 'errors': []}, **(records or {}).get(kind, {}))
        host = {'host': 'peer', 'deleted': [], 'errors': [], 'df_free_gb_before': 1, 'df_free_gb_after': 1,
                'kept_busy': None, 'remaining_copies': 0}
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.multiple(cleanup.heavy, load_cfg=mock.Mock(return_value=cfg), DATA=os.path.join(tmp, 'share', 'compute-router'), REAL_HOME=tmp,
                                    LOG=os.path.join(tmp, 'jobs.log'), TIMING_LOG=os.path.join(tmp, 'jobs-timing.log'),
                                    AGENT_HOME_HOST='caller', LEGACY_OWNER='legacy',
                                    caller_name=mock.Mock(return_value='caller')), \
                mock.patch.object(cleanup, 'LOG', os.path.join(tmp, 'cleanup.log')), \
                mock.patch.object(cleanup, 'STAMP', os.path.join(tmp, 'stamp-%s')), \
                mock.patch.object(rc, 'clean_releases', side_effect=clean), \
                mock.patch.object(cleanup, 'clean_host', return_value=host), \
                mock.patch.object(cleanup, 'release_lane_held', return_value=False), \
                mock.patch.object(cleanup, 'pro_busy', return_value=set()), \
                mock.patch.multiple(cleanup, maintain_ownership=mock.DEFAULT, log_sysv_shm=mock.DEFAULT,
                                    log_fstrim=mock.DEFAULT, known_sources=mock.Mock(return_value={})), \
                mock.patch.object(cleanup.heavy, 'mirror_refresh', return_value=[]), \
                mock.patch.object(sys, 'argv', ['cleanup.py', *filter(None, [report]), *flags]), \
                contextlib.redirect_stdout(io.StringIO()) as out:
            cleanup.main()
            expected = os.path.join(tmp, '.local/share/compute-router-repo')
        return [store == expected for store in stores], json.loads(out.getvalue()) if report else out.getvalue()

    def test_caller_outside_the_ci_machines_still_cleans_its_releases(self):
        stores, results = self.run_main({'peer': {'backend': 'ssh'}})
        self.assertEqual(stores, [True, True])
        self.assertEqual([(r['host'], r['kind']) for r in results if r.get('kind', '').endswith('releases')],
                         [('caller', 'router-releases'), ('caller', 'observer-releases')])

    def test_the_text_report_names_each_release_store(self):
        gone = {'deleted': [{'commit': 'a' * 40}]}
        busy = dict(gone, skipped='lock busy')
        cases = [({'router-releases': gone, 'observer-releases': busy},
                  ['caller  router releases: 1 removed; errors none',
                   'caller  observer releases: 1 removed; errors none; lock busy']),
                 ({'router-releases': busy, 'observer-releases': gone},
                  ['caller  router releases: 1 removed; errors none; lock busy',
                   'caller  observer releases: 1 removed; errors none']),
                 ({}, ['caller  router releases: 0 removed; errors none',
                       'caller  observer releases: 0 removed; errors none'])]
        for records, expected in cases:
            with self.subTest(records=records):
                _, text = self.run_main({'peer': {'backend': 'ssh'}}, records=records, report=None)
                self.assertEqual([line for line in text.splitlines() if 'releases' in line], expected)

    def test_the_text_report_names_failed_release_stores(self):
        records = {kind: {'errors': ['ssh down']} for kind in rc.STORES}
        _, text = self.run_main({'peer': {'backend': 'ssh'}}, '--dry-run', records=records, report=None)
        lines = [line for line in text.splitlines() if 'releases' in line]
        self.assertEqual(lines, ["caller  router releases: 0 would remove; errors ['ssh down']",
                                 "caller  observer releases: 0 would remove; errors ['ssh down']"])

    def test_named_peer_host_leaves_the_caller_store_alone(self):
        stores, _ = self.run_main({'peer': {'backend': 'ssh'}}, '--host', 'peer')
        self.assertEqual(stores, [])


if __name__ == '__main__':
    unittest.main()
