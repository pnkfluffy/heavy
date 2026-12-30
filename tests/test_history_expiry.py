"""Seven-day expiry removes only closed router log generations and finished gate logs and work older than the cutoff.

Current logs, fresh files, results.json and gate work in use stay byte for byte, and a dry run changes nothing."""
import fcntl
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'router'))
import cleanup  # noqa: E402
import history_expiry as he  # noqa: E402

DAY = 86400


class HistoryExpiry(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.now = time.time()
        self.data, self.gate = root / 'share' / 'compute-router', root / 'share' / 'cr-pr-gate'
        self.lock = self.data / 'log-rotate.lock'
        old, new = time.strftime('%Y%m%dT%H%M%SZ', time.gmtime(self.now - 9 * DAY)), \
            time.strftime('%Y%m%dT%H%M%SZ', time.gmtime(self.now - 2 * DAY))
        self.expired = {
            self.file(self.data / 'jobs.log.1', 8),
            self.file(self.data / 'cleanup.log.1', 30),
            self.file(self.data / 'test-results.jsonl.1', 8),
            self.file(self.data / ('test-results.jsonl.' + old + '.gz'), 0),
            self.file(self.data / 'shadow-admission.jsonl', 23),
            self.file(self.data / 'shadow-admission.jsonl.1', 23),
            self.file(self.data / ('queue.log.' + old + '.gz'), 0),
            self.file(self.gate / 'logs' / 'router-old-a1.log', 8),
            self.tree(self.gate / 'work' / 'export-old-abc', 8),
            self.file(self.gate / 'repos' / 'owner' / 'repo' / 'logs' / 'x-old-a1.log', 10),
        }
        self.active = self.tree(self.gate / 'work' / 'router-running', 9)
        self.kept = {
            self.file(self.data / 'jobs.log', 20),
            self.file(self.data / 'queue.log', 20),
            self.file(self.data / 'cleanup.log', 20),
            self.file(self.data / 'test-results.jsonl', 20),
            self.file(self.data / 'jobs-timing.log.1', 1),
            self.file(self.data / ('jobs-timing.log.' + new + '.gz'), 0),
            self.file(self.data / ('queue.log.' + old), 0),
            self.file(self.data / 'other.jsonl.1', 30),
            self.file(self.data / 'other.jsonl', 30),
            self.file(self.data / 'home.jsonl', 13),
            self.file(self.data / ('test-results.jsonl.' + new + '.gz'), 0),
            self.file(self.gate / 'results.json', 30),
            self.file(self.gate / 'logs' / 'router-new-a1.log', 1),
            self.file(self.gate / 'logs' / 'notes.txt', 30),
            self.tree(self.gate / 'work' / 'export-fresh-def', 1),
            self.active,
        }
        for name, patch in (('contains_mount', lambda path: False),
                            ('copy_has_process', lambda path: path == str(self.active))):
            p = mock.patch.object(he, name, side_effect=patch)
            p.start()
            self.addCleanup(p.stop)

    def age(self, path, days):
        when = self.now - days * DAY
        os.utime(path, (when, when), follow_symlinks=False)

    def file(self, path, days):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'{"row": 1}\n' * 500)
        self.age(path, days)
        return str(path)

    def tree(self, path, days):
        (path / 'router').mkdir(parents=True)
        (path / 'router' / 'cleanup.py').write_text('archive of the tree\n')
        for item in (path / 'router' / 'cleanup.py', path / 'router'):
            self.age(item, 400)
        self.age(path, days)
        return str(path)

    def snapshot(self):
        return {str(p): (p.lstat().st_ino, p.lstat().st_size, p.lstat().st_mtime_ns)
                for p in Path(self.tmp.name).rglob('*')}

    def run_pass(self, dry):
        return he.expire(str(self.data), dry, self.now)

    def test_dry_run_reports_each_expired_entry_and_its_bytes_and_changes_nothing(self):
        before = self.snapshot()
        result = self.run_pass(True)
        self.assertEqual({row['path'] for row in result['deleted']}, self.expired)
        self.assertTrue(all(row['bytes'] > 0 for row in result['deleted']))
        self.assertEqual(result['bytes'], sum(row['bytes'] for row in result['deleted']))
        self.assertEqual([row['path'] for row in result['kept']], [self.active])
        self.assertEqual(result['errors'], [])
        self.assertEqual(self.snapshot(), before)
        self.assertFalse(self.lock.exists())

    def test_apply_removes_only_expired_entries_and_is_idempotent(self):
        dry = self.run_pass(True)
        kept = {path: os.lstat(path) for path in self.kept}
        result = self.run_pass(False)
        self.assertEqual(result['errors'], [])
        self.assertEqual(result['deleted'], dry['deleted'])
        self.assertFalse(any(os.path.lexists(path) for path in self.expired))
        for path, stat in kept.items():
            now = os.lstat(path)
            self.assertEqual((now.st_ino, now.st_size, now.st_mtime_ns), (stat.st_ino, stat.st_size, stat.st_mtime_ns), path)
        again = self.run_pass(False)
        self.assertEqual((again['deleted'], again['errors']), ([], []))

    def test_held_rotation_lock_keeps_log_generations_and_still_expires_gate_entries(self):
        self.data.mkdir(exist_ok=True)
        with open(self.lock, 'a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            result = self.run_pass(False)
        self.assertEqual(result['skipped_logs'], 'log rotation in progress')
        logs = [p for p in self.expired if p.startswith(str(self.data)) and 'shadow-admission' not in p]
        self.assertTrue(all(os.path.exists(p) for p in logs))
        self.assertEqual({row['kind'] for row in result['deleted']}, {'gate-log', 'gate-work', 'retired-log'})

    def test_cleanup_log_rotation_waits_for_the_same_lock(self):
        log = self.data / 'cleanup.log'
        cap = os.path.getsize(log) / 2 / 1048576
        with mock.patch.object(cleanup.heavy, 'DATA', str(self.data)), mock.patch.object(cleanup, 'LOG', str(log)):
            with open(self.lock, 'a') as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                cleanup.rotate_log({'cleanup': {'log_cap_mb': cap}})
                self.assertTrue(log.exists())
            cleanup.rotate_log({'cleanup': {'log_cap_mb': cap}})
        self.assertFalse(log.exists())
        self.assertAlmostEqual(os.path.getmtime(str(log) + '.1'), self.now - 20 * DAY, delta=1)

    def test_retired_logs_stay_until_their_last_line_is_seven_days_old(self):
        for name in ('shadow-admission.jsonl', 'shadow-admission.jsonl.1'):
            self.age(self.data / name, 6)
        result = self.run_pass(False)
        self.assertFalse(any(row['kind'] == 'retired-log' for row in result['deleted']))
        self.assertTrue((self.data / 'shadow-admission.jsonl').exists())
        self.assertTrue((self.data / 'shadow-admission.jsonl.1').exists())

    def test_a_linked_retired_log_is_not_followed(self):
        target = Path(self.file(Path(self.tmp.name) / 'elsewhere' / 'kept.jsonl', 30))
        os.unlink(self.data / 'shadow-admission.jsonl')
        (self.data / 'shadow-admission.jsonl').symlink_to(target)
        os.utime(self.data / 'shadow-admission.jsonl', (self.now - 30 * DAY,) * 2, follow_symlinks=False)
        result = self.run_pass(False)
        self.assertNotIn(str(self.data / 'shadow-admission.jsonl'), [row['path'] for row in result['deleted']])
        self.assertTrue(target.exists() and (self.data / 'shadow-admission.jsonl').is_symlink())

    def test_linked_gate_folders_are_not_followed(self):
        elsewhere = Path(self.tmp.name) / 'owner-data'
        self.tree(elsewhere / 'old-export', 30)
        (self.gate / 'repos' / 'owner' / 'linked').symlink_to(elsewhere, target_is_directory=True)
        (self.gate / 'work' / 'linked-export').symlink_to(elsewhere / 'old-export', target_is_directory=True)
        self.run_pass(False)
        self.assertTrue((elsewhere / 'old-export' / 'router' / 'cleanup.py').exists())


    def test_linked_repos_owner_and_root_are_not_followed(self):
        elsewhere = Path(self.tmp.name) / 'owner-data'
        victim = self.file(elsewhere / 'org' / 'repo' / 'logs' / 'victim-a1.log', 30)
        (self.gate / 'repos' / 'linked-owner').symlink_to(elsewhere / 'org', target_is_directory=True)
        self.run_pass(False)
        self.assertTrue(os.path.exists(victim))
        os.rename(self.gate / 'repos', self.gate / 'repos-real')
        (self.gate / 'repos').symlink_to(elsewhere, target_is_directory=True)
        self.run_pass(False)
        self.assertTrue(os.path.exists(victim))
        moved = Path(self.tmp.name) / 'gate-real'
        os.rename(self.gate, moved)
        self.gate.symlink_to(moved, target_is_directory=True)
        kept = self.file(moved / 'logs' / 'behind-link-a1.log', 30)
        self.assertEqual(self.run_pass(False)['deleted'], [])
        self.assertTrue(os.path.exists(kept))

    def test_one_unreadable_store_does_not_stop_the_others(self):
        self.file(self.data / 'jobs.log.00001399T000000Z.gz', 0)
        result = self.run_pass(False)
        self.assertTrue(any('jobs.log' in error for error in result['errors']))
        self.assertFalse(any(os.path.lexists(path) for path in self.expired if 'jobs.log' not in path))


class CleanupMainPaths(unittest.TestCase):
    """A cleanup.main run whose heavy.DATA points elsewhere (as every test that drives main does) never reaches the
    gate state or logs of the account home: the paths derive from heavy.DATA alone."""

    def test_redirected_data_expires_its_own_sibling_gate_state_only(self):
        import contextlib
        import io
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data, home_gate = root / 'share' / 'compute-router', root / 'home' / '.local' / 'share' / 'cr-pr-gate'
            data.mkdir(parents=True)
            old = time.time() - 30 * DAY
            for path in (home_gate / 'logs' / 'home-a1.log', root / 'share' / 'cr-pr-gate' / 'logs' / 'own-a1.log'):
                path.parent.mkdir(parents=True)
                path.write_text('log\n')
                os.utime(path, (old, old))
            cfg = {'machines': {'peer': {'backend': 'ssh'}}, 'never_use_hosts': ['peer']}
            with mock.patch.multiple(cleanup.heavy, DATA=str(data), REAL_HOME=str(root / 'home'),
                                     load_cfg=mock.Mock(return_value=cfg), caller_name=mock.Mock(return_value='caller')), \
                    mock.patch.object(cleanup, 'LOG', str(data / 'cleanup.log')), \
                    mock.patch.object(cleanup, 'clean_host', return_value={'deleted': []}), \
                    mock.patch.multiple(cleanup, maintain_ownership=mock.DEFAULT, known_sources=mock.DEFAULT), \
                    mock.patch.object(sys, 'argv', ['cleanup.py', '--json']), \
                    contextlib.redirect_stdout(io.StringIO()):
                cleanup.main()
            self.assertTrue((home_gate / 'logs' / 'home-a1.log').exists())
            self.assertFalse((root / 'share' / 'cr-pr-gate' / 'logs' / 'own-a1.log').exists())


if __name__ == '__main__':
    unittest.main()
