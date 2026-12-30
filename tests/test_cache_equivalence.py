"""A warm cache read of jobs.log, landings.jsonl or result.json equals a read with no cache, after any writer."""
import contextlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'router'))
sys.path.insert(0, str(ROOT / 'dashboard' / 'factory'))
import cleanup
import placement
import web_remote

COARSE_NS = 10 ** 18


def source_row(path):
    return json.dumps({'worktree': path}) + '\n'


def placement_row(job, cpu, pad=''):
    return json.dumps({'job': job, 'ts': 1, 'cmd': 'npm test' + pad, 'exit': 0, 'resources': {'cpu': cpu}}) + '\n'


def landing_row(n, **fields):
    return json.dumps(dict({'sha': '%040x' % n, 'job': 'job%d' % n, 'time': '2026-12-01T00:00:00Z'}, **fields)) + '\n'


class CacheEquivalence(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        self.data = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.log = self.data / 'jobs.log'
        stack.enter_context(mock.patch.multiple(cleanup.heavy, DATA=str(self.data), LOG=str(self.log)))

    def write(self, path, text, mode='w', coarse=False):
        ino = path.stat().st_ino if path.exists() else None
        with open(path, mode) as stream:
            stream.write(text)
        if ino is not None:
            self.assertEqual(path.stat().st_ino, ino, 'the writer keeps the inode')
        if coarse:
            os.utime(path, ns=(COARSE_NS, COARSE_NS))

    def edit_head(self, path, text):
        fd = os.open(path, os.O_RDWR)
        try:
            os.pwrite(fd, text.encode(), 0)
        finally:
            os.close(fd)

    def cold_sources(self):
        cache = self.data / 'known-sources.cache'
        saved = cache.read_bytes()
        cache.unlink()
        try:
            return cleanup.known_sources()
        finally:
            cache.write_bytes(saved)

    def test_known_sources_follow_a_same_inode_rewrite(self):
        self.write(self.log, source_row('/w/gone-project') + source_row('/w/b'))
        cleanup.known_sources()
        self.write(self.log, source_row('/w/newb-project') + source_row('/w/c') + source_row('/w/d'))
        self.assertEqual(cleanup.known_sources(), self.cold_sources())
        self.assertNotIn('/w/gone-project', cleanup.known_sources().values())

    def test_known_sources_follow_a_same_size_rewrite_under_a_coarse_clock(self):
        self.write(self.log, source_row('/w/aaaa'), coarse=True)
        cleanup.known_sources()
        self.write(self.log, source_row('/w/bbbb'), coarse=True)
        self.assertEqual(cleanup.known_sources(), self.cold_sources())

    def test_known_sources_reject_an_entry_whose_name_is_not_its_source(self):
        self.write(self.log, source_row('/w/a'))
        cleanup.known_sources()
        cache = self.data / 'known-sources.cache'
        snapshot = json.loads(cache.read_text())
        snapshot['map'] = {'victim-0123456789': '/nonexistent'}
        cache.write_text(json.dumps(snapshot))
        self.assertEqual(cleanup.known_sources(), {cleanup.heavy.wt_name_for('/w/a'): '/w/a'})

    def history(self, path, limit, cached):
        cache = self.data / 'placement-history.cache'
        rows = (placement.read_history([str(path)], limit, cache_path=str(cache),
                                       write_cache=cleanup.heavy.io_state.write_json) if cached
                else map(placement._placement_row, placement.read_history([str(path)], limit)))
        return sorted(json.dumps(row, sort_keys=True) for row in rows)

    def test_placement_sees_a_head_edit_after_growth(self):
        path = self.data / 'p.log'
        self.write(path, placement_row('j0', 0) + placement_row('j1', 1))
        self.history(path, 400, True)
        self.write(path, placement_row('j2', 2), 'a')
        self.history(path, 400, True)
        self.edit_head(path, placement_row('j0', 9))
        self.assertEqual(self.history(path, 400, True), self.history(path, 400, False))

    def test_placement_sees_a_growing_rewrite_that_keeps_the_checkpoint_suffix(self):
        path = self.data / 'p.log'
        tail = placement_row('tail-job', 1) * 2
        self.write(path, placement_row('old', 1) + tail)
        self.history(path, 0, True)
        self.write(path, placement_row('olX', 7) + tail + placement_row('extra', 1))
        self.assertEqual(self.history(path, 0, True), self.history(path, 0, False))

    def test_placement_cached_and_uncached_both_skip_a_deeply_nested_line(self):
        path = self.data / 'p.log'
        self.write(path, placement_row('a', 1) + '[' * 200000 + ']' * 200000 + '\n')
        self.assertEqual(self.history(path, 0, False), self.history(path, 0, True))
        self.assertEqual(len(self.history(path, 0, False)), 1)

    def landings(self, path, tail=None):
        tail = web_remote.LandingTail() if tail is None else tail
        tail.refresh(str(path))
        return tail.rows, tail.parents

    def test_landing_tail_follows_a_growing_same_inode_rewrite(self):
        path = self.data / 'landings.jsonl'
        self.write(path, landing_row(1))
        tail = web_remote.LandingTail()
        self.landings(path, tail)
        self.write(path, landing_row(2) + landing_row(3))
        self.assertEqual(self.landings(path, tail), self.landings(path))

    def test_landing_tail_follows_a_same_size_rewrite_under_a_coarse_clock(self):
        path = self.data / 'landings.jsonl'
        self.write(path, landing_row(1), coarse=True)
        tail = web_remote.LandingTail()
        self.landings(path, tail)
        self.write(path, landing_row(2), 'a', coarse=True)
        self.landings(path, tail)
        self.write(path, landing_row(4) + landing_row(5), coarse=True)
        self.assertEqual(self.landings(path, tail), self.landings(path))

    def test_one_bad_landing_row_does_not_take_down_the_tail(self):
        path = self.data / 'landings.jsonl'
        self.write(path, landing_row(1) + json.dumps({'sha': ['abc'], 'job': 'bad', 'parent_tip': 'f' * 40}) + '\n'
                   + landing_row(2, batch_observations={'b': 'not-a-dict'}) + '[' * 200000 + '\n')
        tail = web_remote.LandingTail()
        for n in range(3, 6):
            self.write(path, landing_row(n), 'a')
            rows, _ = self.landings(path, tail)
            self.assertEqual([row['job'] for row in rows], ['job1'] + ['job%d' % k for k in range(3, n + 1)])
        self.assertEqual(self.landings(path, tail), self.landings(path))

    def test_batch_result_follows_a_same_size_rewrite_under_a_coarse_clock(self):
        path = self.data / 'batches' / 'b1' / 'result.json'
        path.parent.mkdir(parents=True)
        receipt = lambda verdict: json.dumps({'sha': 's', 'verdict': verdict,
                                              'results': [{'spec': 'x', 'verdict': verdict}]})
        self.write(path, receipt('red  '), coarse=True)
        cache = web_remote.WebCache(str(self.data))
        cache.result('b1')
        self.write(path, receipt('green'), coarse=True)
        self.assertEqual(cache.result('b1').verdict, 'green')


if __name__ == '__main__':
    unittest.main()
