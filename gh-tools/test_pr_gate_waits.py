"""What the gate's history says about time: the wait before a gate started, and the checks a verdict only repeats."""
import datetime
import json
import os
import time
import unittest

import test_pr_gate as base

MAIN = base.MAIN
git = base.git


def stamp(seconds_ago):
    """GitHub's time for `seconds_ago` seconds before now."""
    at = datetime.datetime.fromtimestamp(time.time() - seconds_ago, datetime.timezone.utc)
    return at.strftime('%Y-%m-%dT%H:%M:%SZ')


class WaitsTest(unittest.TestCase):
    setUp = base.PrGateTest.setUp
    new_gate = base.PrGateTest.new_gate

    def history(self):
        return [json.loads(line) for line in (self.gate.state_dir / 'history.jsonl').read_text().splitlines()]

    def pushed(self, number, seconds_ago, opened=None):
        self.fx.activity['refs/heads/pr-%d' % number][0]['timestamp'] = stamp(seconds_ago)
        if opened is not None:
            self.fx.prs[number]['created_at'] = stamp(opened)

    def test_the_first_verdict_of_a_head_counts_its_wait_from_the_push(self):
        self.fx.open_pr(7, MAIN, {'router/x.py': 'x = 1\n'})
        self.pushed(7, 40, opened=3600)
        self.gate.tick(wait=True)
        [row] = [row for row in self.history() if row['pr'] == 7]
        self.assertGreaterEqual(row['wait_s'], 39)
        self.assertLess(row['wait_s'], 70)

    def test_a_pr_opened_after_its_push_counts_from_its_opening(self):
        self.fx.open_pr(7, MAIN, {'router/x.py': 'x = 1\n'})
        self.pushed(7, 900, opened=20)
        self.gate.tick(wait=True)
        [row] = [row for row in self.history() if row['pr'] == 7]
        self.assertGreaterEqual(row['wait_s'], 19)
        self.assertLess(row['wait_s'], 60)

    def test_a_push_that_github_does_not_date_has_no_wait(self):
        self.fx.open_pr(7, MAIN, {'router/x.py': 'x = 1\n'})
        self.gate.tick(wait=True)
        [row] = [row for row in self.history() if row['pr'] == 7]
        self.assertNotIn('wait_s', row)

    def test_a_branch_tip_has_no_wait(self):
        self.fx.open_pr(7, MAIN, {'router/x.py': 'x = 1\n'})
        self.pushed(7, 40)
        self.gate.tick(wait=True)
        rows = self.history()
        self.assertIn('wait_s', next(row for row in rows if row['pr'] == 7))
        self.assertFalse([row for row in rows if row['pr'] is None and 'wait_s' in row])

    def test_a_rerun_counts_its_wait_from_the_request(self):
        head = self.fx.open_pr(7, MAIN, {'dashboard/BAD': ''})
        self.pushed(7, 5000)
        self.gate.tick(wait=True)
        (self.state / 'rerun').mkdir()
        request = self.state / 'rerun' / head
        request.write_text('now\n')
        os.utime(request, (time.time() - 30, time.time() - 30))
        self.gate.tick(wait=True)
        first, second = [row for row in self.history() if row['pr'] == 7]
        self.assertGreaterEqual(first['wait_s'], 4999)
        self.assertGreaterEqual(second['wait_s'], 29)
        self.assertLess(second['wait_s'], 90)
        self.assertEqual(self.gate.rerun_at, {})

    def test_a_branch_tip_that_a_pr_tested_repeats_its_checks_as_reused(self):
        self.fx.open_pr(8, MAIN, {'router/x.py': 'x = 2\n', 'dashboard/x.html': 'x\n'})
        self.gate.tick(wait=True)
        merge = git(self.fx.origin, 'rev-parse', 'refs/pull/8/merge')
        git(self.fx.work, 'push', '-q', '-f', str(self.fx.origin), merge + ':refs/heads/main')
        del self.fx.prs[8]
        self.gate.tick(wait=True)
        ran = next(row for row in self.history() if row['pr'] == 8)
        kept = next(row for row in self.history() if row['pr'] is None and row['sha'] == merge[:12])
        self.assertFalse([name for name, check in ran['checks'].items() if check.get('reused')])
        self.assertEqual({name for name, check in kept['checks'].items() if check.get('reused')}, set(kept['checks']))
        self.assertEqual({name: check['log'] for name, check in kept['checks'].items()},
                         {name: check['log'] for name, check in ran['checks'].items() if name in kept['checks']})


if __name__ == '__main__':
    unittest.main()
