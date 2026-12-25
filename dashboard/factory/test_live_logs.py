import json
import os
import tempfile
import time
import unittest
from pathlib import Path

import live_logs

NAME = '20261210T101500-typecheck-abc1234-a1.log'


def events(raw):
    out = []
    for block in b''.join(raw).decode().split('\n\n'):
        if block.startswith('event: '):
            kind, data = block.split('\n', 1)
            out.append((kind[len('event: '):], json.loads(data[len('data: '):])))
    return out


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.t += s


class LiveLogsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root / 'logs').mkdir()

    def tearDown(self):
        self.tmp.cleanup()

    def test_parse_reads_check_and_attempt(self):
        self.assertEqual(live_logs.parse(NAME), {'stamp': '20261210T101500', 'check': 'typecheck', 'attempt': 1,
                                                 'started': time.mktime((2026, 12, 10, 10, 15, 0, 0, 0, -1))})
        self.assertEqual(live_logs.parse('20261210T101500-format-check-abc-a2.log')['check'], 'format-check')

    def test_listing_puts_live_logs_first_and_skips_other_files(self):
        old = self.root / 'logs' / '20261210T090000-lint-abc1234-a1.log'
        old.write_text('ok\n')
        os.utime(old, (1000, 1000))
        live = self.root / 'logs' / NAME
        live.write_text('running\n')
        os.utime(live, (1990, 1990))
        (self.root / 'logs' / 'notes.txt').write_text('x')
        other = self.root / 'repos' / 'acme' / 'web' / 'logs'
        other.mkdir(parents=True)
        (other / '20261210T080000-test-def5678-a2.log').write_text('')
        os.utime(other / '20261210T080000-test-def5678-a2.log', (900, 900))
        rows = live_logs.listing(self.root, now=2000)
        self.assertEqual([r['name'] for r in rows],
                         [NAME, '20261210T090000-lint-abc1234-a1.log', '20261210T080000-test-def5678-a2.log'])
        self.assertTrue(rows[0]['live'])
        self.assertFalse(rows[1]['live'])
        self.assertEqual(rows[2]['repo'], 'acme/web')

    def test_ended_reads_the_exit_code_heavy_wrote_last(self):
        log = self.root / 'logs' / NAME
        log.write_text('[ci] lint ok\n')
        self.assertIsNone(live_logs.ended(NAME, log.stat().st_size, self.root))            # still running
        log.write_text('x' * 5000 + '\n[heavy] mini exit 1 in 30.2s (job a)\n[heavy] retrying\n[ci] lint ok\n'
                       '[heavy] test exit 0; copy-back OK, 0/0 files\n[heavy] local exit 0 in 11.4s (job b)\n')
        self.assertEqual(live_logs.ended(NAME, log.stat().st_size, self.root), 0)           # the last line counts
        log.write_text('[heavy] mini exit 255 in 30.2s (job a)\n[heavy] trying another host\n')
        self.assertIsNone(live_logs.ended(NAME, log.stat().st_size, self.root))            # a first try: more follows
        log.write_text('the tests print [heavy] local exit 0 in the middle of a line\n[heavy] mac exit 137 in 2.0s\n')
        self.assertEqual(live_logs.ended(NAME, log.stat().st_size, self.root), 137)
        size = log.stat().st_size
        log.unlink()
        self.assertEqual(live_logs.ended(NAME, size, self.root), 137)                       # read once per size
        self.assertIsNone(live_logs.ended('20261210T101500-gone-abc-a1.log', 10, self.root))
        self.assertIsNone(live_logs.ended('../secret.log', 10, self.root))

    def test_find_takes_only_a_log_name_in_a_log_folder(self):
        (self.root / 'logs' / NAME).write_text('x')
        (self.root / 'secret.log').write_text('x')
        self.assertEqual(live_logs.find(NAME, self.root), self.root / 'logs' / NAME)
        for bad in ['../secret.log', '/etc/passwd', 'secret.log', NAME + '/x', '', None,
                    '20261210T101500-../../x-a1.log']:
            self.assertIsNone(live_logs.find(bad, self.root), bad)

    def test_find_refuses_a_symlink(self):
        target = self.root / 'secret.txt'
        target.write_text('x')
        (self.root / 'logs' / NAME).symlink_to(target)
        self.assertIsNone(live_logs.find(NAME, self.root))

    def test_stream_sends_the_log_then_new_whole_lines_then_ends_when_quiet(self):
        path = self.root / 'logs' / NAME
        path.write_bytes(b'line 1\n')
        clock, sent = Clock(), []
        writer = open(path, 'ab')

        def sleep(s):
            clock.sleep(s)
            if clock.t == 1.0:
                writer.write(b'line 2\npart')
                writer.flush()
            if clock.t == 2.0:
                writer.write(b'ial\n')
                writer.flush()

        live_logs.stream(path, sent.append, poll_s=0.5, heartbeat_s=100, idle_end_s=5, clock=clock, sleep=sleep)
        writer.close()
        got = events(sent)
        self.assertEqual(got[0], ('start', {'name': NAME, 'cut': False}))
        self.assertEqual([d for k, d in got if k == 'chunk'], ['line 1\n', 'line 2\n', 'partial\n'])
        self.assertEqual(got[-1][0], 'end')

    def test_stream_starts_at_a_whole_line_when_the_log_is_long(self):
        path = self.root / 'logs' / NAME
        path.write_bytes(b'x' * 100 + b'\n' + b'tail line\n' * (live_logs.TAIL_BYTES // 10))
        clock, sent = Clock(), []
        live_logs.stream(path, sent.append, idle_end_s=1, clock=clock, sleep=clock.sleep)
        got = events(sent)
        self.assertTrue(got[0][1]['cut'])
        self.assertTrue(got[1][1].startswith('tail line\n'))

    def test_stream_stops_when_the_browser_leaves(self):
        path = self.root / 'logs' / NAME
        path.write_bytes(b'a\n')
        clock = Clock()

        def gone(_):
            raise BrokenPipeError

        live_logs.stream(path, gone, idle_end_s=1000, clock=clock, sleep=clock.sleep)
        self.assertEqual(clock.t, 0.0)

    def test_stream_beats_while_quiet(self):
        path = self.root / 'logs' / NAME
        path.write_bytes(b'')
        clock, sent = Clock(), []
        live_logs.stream(path, sent.append, poll_s=1, heartbeat_s=3, idle_end_s=10, clock=clock, sleep=clock.sleep)
        self.assertEqual(sent.count(b': still here\n\n'), 3)


if __name__ == '__main__':
    unittest.main()
