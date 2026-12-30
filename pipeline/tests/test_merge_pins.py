"""Pins of what the merge batch shows and hands back: the ci-cd/batch status of each settled record, the handback
event of each recovery, the row of each suite outcome, and the status that a forge posts."""
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import merge_batch

EXAMPLE = Path(__file__).resolve().parents[2] / 'config' / 'site.example.json'
CULPRIT = {'sha': 'c' * 40, 'parent': 'b' * 40, 'pr': 7}
REVERT = 'd' * 40
REASONS = {'confirm': True, 'pathClass': {'reasons': ['touches deploy']}}


def red(recovery):
    return {'verdict': 'red', 'red': ['full', 'lint'], 'landings': 2, 'recovery': recovery}


def held(reason, confirmed=True):
    return red({'confirm': {'confirmed': confirmed}, 'bisect': {}, 'action': 'record', 'verdict': 'unresolved',
                'reason': reason, 'culprits': []})


def reverting(revert, plan=None, culprit=CULPRIT):
    return red({'confirm': {'confirmed': True}, 'bisect': {}, 'action': 'revert', 'verdict': 'culprit',
                'culprits': [culprit], 'plan': plan or {'action': 'revert'}, 'revert': revert})


LONG = 'cannot separate #7, #8; unresolved: ' + ', '.join('full::test_%d.T.test_%d not repeated' % (n, n)
                                                          for n in range(6))
CASES = [
    ('green', {'verdict': 'green', 'landings': 1}, ('success', 'green: 1 landing'), None),
    ('flaky', {'verdict': 'flaky', 'landings': 3, 'flaky': ['lint', 'full']},
     ('success', 'flaky lint, full: passed on retry, 3 landings'), None),
    ('inherited', {'verdict': 'inherited', 'landings': 2, 'inherited': ['full']},
     ('failure', 'red: the failures an earlier batch of this window explained (full)'), None),
    ('unconfirmed', held('not repeated on the confirm run', confirmed=False),
     ('failure', 'red full, lint, not repeated on the confirm run; no revert'),
     ('escalated', 'not repeated on the confirm run')),
    ('held', held('environment: fails at the base bbbbbbbbbbbb too, in this batch'),
     ('failure', 'red full, lint: environment: fails at the base bbbbbbbbbbbb too, in this batch; no revert'),
     ('escalated', 'environment: fails at the base bbbbbbbbbbbb too, in this batch')),
    ('held long', held(LONG), ('failure', ('red full, lint: %s; no revert' % LONG)[:140]), ('escalated', LONG)),
    ('revert pending', reverting({}), ('failure', 'red full, lint: culprit #7; revert PR pending'), None),
    ('revert open', reverting({'commit': REVERT, 'pr': 11}), ('failure', 'red full, lint: culprit #7; revert #11'),
     ('reverting', 'revert #11 is open; it merges when its ci-cd/gate is green')),
    ('confirm only', reverting({'commit': REVERT, 'pr': 11}, plan=REASONS),
     ('failure', 'red full, lint: culprit #7; revert #11'),
     ('escalated', 'confirm-only, a person merges revert #11: touches deploy')),
    ('merged', reverting({'commit': REVERT, 'pr': 11, 'outcome': 'merged'}),
     ('failure', 'red full, lint: culprit #7; revert #11 merged'), ('reverted', 'revert #11 merged')),
    ('landed', reverting({'commit': REVERT, 'outcome': 'landed on main'}, culprit=dict(CULPRIT, pr=None)),
     ('failure', 'red full, lint: culprit cccccccccccc; revert PR pending landed on main'),
     ('reverted', 'revert dddddddddddd landed on main')),
    ('closed', reverting({'commit': REVERT, 'pr': 11, 'outcome': 'closed: the batch at aaaaaaaaaaaa is green again'}),
     ('failure', 'red full, lint: culprit #7; revert #11 closed: the batch at aaaaaaaaaaaa is green again'), None),
    ('not opened', reverting({'outcome': 'not opened: the culprit is already reverted on main'}),
     ('failure', 'red full, lint: culprit #7; revert PR pending not opened: the culprit is already reverted on main'),
     None),
    ('not applied', reverting({'commit': REVERT, 'outcome': 'not applied'}),
     ('failure', 'red full, lint: culprit #7; revert PR pending not applied'),
     ('batch_red', 'run again with --apply-revert to revert it')),
    ('held revert', reverting({'commit': REVERT, 'pr': 11, 'outcome': 'held: its ci-cd/gate is failure'}),
     ('failure', 'red full, lint: culprit #7; revert #11 held: its ci-cd/gate is failure'),
     ('escalated', 'revert #11 held: its ci-cd/gate is failure')),
]


class Statuses(unittest.TestCase):
    def test_each_settled_record_has_one_status_and_at_most_one_handback(self):
        for name, record, status, event in CASES:
            with self.subTest(name):
                self.assertEqual(merge_batch.status_of(record), status)
                self.assertLessEqual(len(status[1]), 140)
                expected = None if event is None else {'event': event[0], 'key': '%s: %s' % event, 'reason': event[1]}
                self.assertEqual(merge_batch.handback_event(record), expected)

    def test_a_red_record_hands_back_nothing_before_its_bisect(self):
        record = reverting({'commit': REVERT, 'pr': 11})
        del record['recovery']['bisect']
        self.assertIsNone(merge_batch.handback_event(record))

    def test_the_dry_forge_records_the_status_it_would_post(self):
        forge = merge_batch.DryForge()
        self.assertFalse(forge.post_status('a' * 40, 'success', 'green: 1 landing'))
        self.assertEqual(forge.actions, [{'status': 'ci-cd/batch', 'sha': 'a' * 40, 'state': 'success',
                                          'description': 'green: 1 landing'}])

    def test_the_live_forge_posts_one_cut_status(self):
        forge = merge_batch.GitHub(Path('.'), 'x/y')
        with mock.patch.object(merge_batch.subprocess, 'check_output', return_value='{}') as call:
            self.assertTrue(forge.post_status('a' * 40, 'failure', 'x' * 200))
        call.assert_called_once_with(['gh', 'api', '-X', 'POST', 'repos/x/y/statuses/' + 'a' * 40, '-f',
                                      'state=failure', '-f', 'context=ci-cd/batch', '-f', 'description=' + 'x' * 140],
                                     text=True, timeout=120)


class SuiteRows(unittest.TestCase):
    SUITE = {'id': 'full', 'run': ['/bin/sh', 'run.sh'], 'timeoutSeconds': 600}

    def setUp(self):
        site = mock.patch.dict(os.environ, {'COMPUTE_SITE_CONFIG': str(EXAMPLE)})
        site.start()
        self.addCleanup(site.stop)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        (self.root / 'logs').mkdir()

    def row(self, *answers):
        queue = list(answers)

        def attempt(cwd, argv, timeout, log):
            code, infra, text = queue.pop(0)
            log.write_text(text)
            return code, 'job-%d' % (len(answers) - len(queue)), infra
        row = merge_batch.suite_row(self.root, self.SUITE, 'a' * 40, 'heavy-merge-x', self.root / 'logs', attempt)
        row.pop('seconds')
        row['logs'] = [Path(path).name for path in row['logs']]
        return row

    def test_each_outcome_gives_its_row(self):
        failed = 'FAIL: test_x (test_a.T)\n'
        logs = ['heavy-merge-x-full-a1.log', 'heavy-merge-x-full-a2.log']
        self.assertEqual(self.row((0, None, '')), {'spec': 'full', 'jobs': ['job-1'], 'logs': logs[:1], 'exit': 0,
                                                   'attempts': 1, 'result': 'passed'})
        self.assertEqual(self.row((1, None, failed), (0, None, '')),
                         {'spec': 'full', 'jobs': ['job-1', 'job-2'], 'logs': logs, 'exit': 0, 'attempts': 2,
                          'result': 'flaky'})
        self.assertEqual(self.row((1, None, failed), (1, None, failed)),
                         {'spec': 'full', 'jobs': ['job-1', 'job-2'], 'logs': logs, 'exit': 1, 'attempts': 2,
                          'result': 'failed', 'tests': ['test_a.T.test_x']})
        self.assertEqual(self.row((None, 'timed out after 600 s on its host', '')),
                         {'spec': 'full', 'jobs': ['job-1'], 'logs': logs[:1], 'exit': None, 'attempts': 1,
                          'result': 'infra', 'reason': 'timed out after 600 s on its host',
                          'reason_code': 'timeout-no-output', 'failure_class': 'timeout'})
        self.assertEqual(self.row((1, None, failed), (98, 'heavy exit 98 on mac', '')),
                         {'spec': 'full', 'jobs': ['job-1', 'job-2'], 'logs': logs, 'exit': 98, 'attempts': 2,
                          'result': 'infra', 'reason': 'heavy exit 98 on mac', 'reason_code': 'exit-98',
                          'failure_class': 'infra'})


if __name__ == '__main__':
    unittest.main()
