"""Rename rotation of jobs.log, jobs-timing.log and queue.log keeps every reader whole, and never truncates."""
import ast
import contextlib
import gzip
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'router'))
sys.path.insert(0, str(ROOT / 'dashboard' / 'factory'))
import attempts  # noqa: E402
import cleanup  # noqa: E402
import log_rotation  # noqa: E402
import placement  # noqa: E402

CAP, WINDOW = 64 << 10, 16 << 10
CFG = {'cleanup': {'jsonl_rotate_mb': CAP / 1048576, 'jsonl_archives': 2}}
LOG_NAMES = re.compile(r'\b(LOG|TIMING_LOG|HEAVY_LOG|JOBS_LOG)\b|jobs\.log|jobs-timing\.log|queue\.log')


def row(n):
    return json.dumps(dict(job='J%d' % n, ts='2026-12-04T00:%02d:%02d+00:00' % (n // 60 % 60, n % 60), cmd='make test',
                           worktree='/src/wt-%d' % n, exit=0, host='h', run_s=n, msg='queue n=%d' % n)).encode() + b'\n'


class Rotation(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        self.data = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.jobs, self.timing, self.queue = (self.data / name for name in ('jobs.log', 'jobs-timing.log', 'queue.log'))
        stack.enter_context(mock.patch.multiple(cleanup.heavy, DATA=str(self.data), LOG=str(self.jobs),
                                                TIMING_LOG=str(self.timing)))
        stack.enter_context(mock.patch.object(cleanup, 'LOG', str(self.data / 'cleanup.log')))
        self.rows = 0

    def fill(self, path, size):
        with open(path, 'ab') as stream:
            while stream.tell() < size:
                self.rows += 1
                stream.write(row(self.rows))

    def history(self, cache=None):
        return sorted(json.dumps(r, sort_keys=True) for r in placement.read_history(
            [str(self.timing), str(self.jobs)], WINDOW, cache_path=cache and str(cache),
            write_cache=cleanup.heavy.io_state.write_json))

    def every_source(self):
        return {cleanup.heavy.wt_name_for('/src/wt-%d' % n): '/src/wt-%d' % n for n in range(1, self.rows + 1)}

    def test_below_the_cap_nothing_moves(self):
        self.fill(self.jobs, CAP - 200)
        inode = self.jobs.stat().st_ino
        self.assertEqual(cleanup.prepare_data(CFG, False), [])
        self.assertEqual(self.jobs.stat().st_ino, inode)
        self.assertFalse(Path(str(self.jobs) + '.1').exists())

    def test_test_results_rotate_by_rename_in_the_data_folder_only(self):
        results, elsewhere = self.data / 'test-results.jsonl', self.data / 'live' / 'test-results.jsonl'
        elsewhere.parent.mkdir()
        self.fill(results, CAP + 1)
        self.fill(elsewhere, CAP + 1)
        first, inode = results.read_bytes(), results.stat().st_ino
        with mock.patch.object(cleanup.heavy, 'TEST_RESULTS_LOG', str(elsewhere)):
            events = cleanup.prepare_data(CFG, False)
        self.assertEqual([event['log'] for event in events], [str(results)])
        rotated = Path(str(results) + '.1')
        self.assertEqual((rotated.stat().st_ino, rotated.read_bytes()), (inode, first))
        self.assertFalse(results.exists())
        self.assertFalse(Path(str(elsewhere) + '.1').exists())

    def test_rotation_moves_whole_inodes_and_never_rewrites_bytes(self):
        self.fill(self.jobs, CAP + 1)
        first = self.jobs.read_bytes()
        with open(self.jobs, 'rb') as reader:
            pinned = os.fstat(reader.fileno())
            cleanup.prepare_data(CFG, False)
            self.assertEqual(reader.read(), first, 'an open reader still sees the whole file')
        rotated = Path(str(self.jobs) + '.1')
        self.assertTrue(os.path.samestat(rotated.stat(), pinned))
        self.assertFalse(self.jobs.exists(), 'the next append creates a new inode')
        self.fill(self.jobs, CAP + 1)
        second = self.jobs.read_bytes()
        cleanup.prepare_data(CFG, False)
        archive, = log_rotation.archives(str(self.jobs))
        self.assertTrue(archive.endswith('.gz'))
        self.assertEqual(gzip.decompress(Path(archive).read_bytes()), first)
        self.assertEqual(rotated.read_bytes(), second)

    def test_placement_reads_the_same_rows_across_rotation(self):
        self.fill(self.jobs, CAP + 1)
        self.fill(self.timing, CAP + 1)
        cache = self.data / 'placement-history.cache'
        before, cached = self.history(), self.history(cache)
        newest = log_rotation.newest(str(self.jobs), WINDOW)
        self.assertEqual(len(cleanup.prepare_data(CFG, False)), 2)
        self.assertEqual(self.history(cache), cached, 'warm cache')
        self.assertEqual(self.history(), before, 'cold read')
        self.assertEqual(log_rotation.newest(str(self.jobs), WINDOW), newest)
        for size in (2000, WINDOW // 2, WINDOW + 3000):
            self.fill(self.jobs, size)
            self.fill(self.timing, size)
            whole = self.data / 'whole.log'
            for name in ('jobs.log', 'jobs-timing.log'):
                whole.write_bytes((self.data / (name + '.1')).read_bytes() + (self.data / name).read_bytes())
                self.assertEqual(log_rotation.newest(str(self.data / name), WINDOW),
                                 log_rotation.newest(str(whole), WINDOW), (name, size))
            (self.data / 'cold.cache').unlink(missing_ok=True)
            self.assertEqual(self.history(cache), self.history(self.data / 'cold.cache'))

    def test_known_sources_keep_the_whole_history_and_late_writers(self):
        self.fill(self.jobs, CAP + 1)
        self.assertEqual(cleanup.known_sources(), self.every_source())
        late_writer = open(self.jobs, 'ab')
        self.addCleanup(late_writer.close)
        cleanup.prepare_data(CFG, False)
        self.assertEqual(cleanup.known_sources(), self.every_source(), 'jobs.log does not exist yet')
        self.rows += 1
        late_writer.write(row(self.rows))
        late_writer.close()
        self.fill(self.jobs, 1)
        self.assertEqual(cleanup.known_sources(), self.every_source())
        self.fill(self.jobs, CAP + 1)
        cleanup.prepare_data(CFG, False)
        self.fill(self.jobs, 1)
        self.assertEqual(cleanup.known_sources(), self.every_source())

    def rotate_while_polling(self, poll):
        self.fill(self.queue, CAP + 1)
        poll()
        late_writer = open(self.queue, 'ab')
        cleanup.prepare_data(CFG, False)
        self.rows += 1
        late_writer.write(row(self.rows))
        late_writer.close()
        self.fill(self.queue, 3000)
        poll()
        return ['J%d' % n for n in range(1, self.rows + 1)]

    def test_dashboard_tail_sees_each_line_once(self):
        tail, seen = attempts.Tail(self.queue, 1 << 30, rotated=True), []
        self.assertEqual(self.rotate_while_polling(lambda: seen.extend(r['job'] for r in tail.poll())), seen)


    def test_interrupted_runs_and_retention_converge(self):
        stamps = iter(range(1796342400, 1796342400 + 86400 * 10, 86400))
        for _ in range(4):
            self.fill(self.queue, CAP + 1)
            if Path(str(self.queue) + '.1').exists():
                os.utime(str(self.queue) + '.1', (next(stamps),) * 2)
            cleanup.prepare_data(CFG, False)
        dated = '%s.20261231T000000Z' % self.queue
        os.rename(str(self.queue) + '.1', dated)
        Path(dated + '.gz.tmp').write_bytes(b'partial gzip')
        self.fill(self.queue, CAP + 1)
        self.assertEqual(cleanup.prepare_data(CFG, False)[0]['archived'], None)
        kept = log_rotation.archives(str(self.queue))
        self.assertEqual(kept, sorted(kept))
        self.assertEqual(len(kept), 2)
        self.assertEqual(kept[-1], dated + '.gz')
        self.assertEqual(sorted(p.name for p in self.data.iterdir() if p.name.startswith('queue.log')),
                         sorted(['queue.log.1'] + [os.path.basename(name) for name in kept]))

    def test_a_running_rotation_holds_off_another(self):
        self.fill(self.jobs, CAP + 1)
        with open(self.data / 'log-rotate.lock', 'a') as held:
            cleanup.fcntl.flock(held, cleanup.fcntl.LOCK_EX)
            self.assertEqual(cleanup.prepare_data(CFG, False), [])
        self.assertTrue(self.jobs.exists())

    def test_no_code_opens_a_rotated_log_to_rewrite_it(self):
        offenders = []
        for folder in ('router', 'dashboard/factory', 'watcher', 'tools'):
            for path in sorted((ROOT / folder).glob('*.py')):
                for node in ast.walk(ast.parse(path.read_text(), str(path))):
                    if not isinstance(node, ast.Call) or not node.args:
                        continue
                    name = ast.unparse(node.func)
                    target = ast.unparse(node.args[0])
                    mode = node.args[1] if len(node.args) > 1 else next(
                        (k.value for k in node.keywords if k.arg == 'mode'), None)
                    mode = mode.value if isinstance(mode, ast.Constant) and isinstance(mode.value, str) else ''
                    rewrites = (name in ('open', 'io.open') and re.search(r'[wx+]', mode)
                                or name == 'os.open' and 'O_TRUNC' in ast.unparse(node)
                                or name in ('os.truncate', 'write_text', 'write_bytes') or name.endswith('.truncate'))
                    if rewrites and LOG_NAMES.search(target) and 'cleanup.log' not in target:
                        offenders.append('%s:%d %s' % (path.relative_to(ROOT), node.lineno, ast.unparse(node)))
        self.assertEqual(offenders, [], 'these logs are append-only; rotation renames them (router/log_rotation.py)')


if __name__ == '__main__':
    unittest.main()
