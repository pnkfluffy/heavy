"""The PR gate writes the merge batch's request file on a landing and on a settled batch revert PR gate."""
import json
import unittest

import test_pr_gate
from test_pr_gate import MAIN, MAIN_CHECKS, project_file

BATCH = {'suites': [{'id': 'full', 'run': ['/bin/sh', 'tests/run.sh'], 'timeoutSeconds': 600}]}


class Wake(unittest.TestCase):
    setUp, new_gate = test_pr_gate.PrGateTest.setUp, test_pr_gate.PrGateTest.new_gate

    def request(self):
        path = self.state / 'batch.request'
        return json.loads(path.read_text()) if path.exists() else None

    def land(self, batch=BATCH):
        return self.fx.commit_tree(MAIN, self.fx.head(MAIN), {
            test_pr_gate.PROJECT_FILE: project_file(MAIN, MAIN_CHECKS, **({'batch': batch} if batch else {})),
            'x.txt': self.fx.head(MAIN)})

    def take(self):
        (self.state / 'batch.request').unlink()

    def test_each_new_landing_tip_writes_one_request(self):
        tip = self.land()
        self.gate.tick(wait=True)
        self.assertEqual(self.request(), {'sha': tip, 'why': 'landing'})
        self.take()
        self.gate.tick(wait=True)
        self.assertIsNone(self.request(), 'an unchanged tip asks for no batch')
        tip = self.land()
        self.gate.tick(wait=True)
        self.assertEqual(self.request(), {'sha': tip, 'why': 'landing'})

    def test_a_new_queue_commit_wakes_the_same_router_tip_once(self):
        queue = test_pr_gate.CIQ
        tip = self.land({'suites': [dict(BATCH['suites'][0], trees={'.ciq-src': queue})]})
        self.gate.tick(wait=True)
        self.take()
        self.fx.commit_tree(queue, self.fx.head(queue), {'queue.py': 'x = 0'}, pusher='unlisted')
        self.gate.tick(wait=True)
        self.assertIsNone(self.request(), 'a refused branch cannot start a batch')
        self.fx.commit_tree(queue, self.fx.head(queue), {'queue.py': 'x = 1\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.request(), {'sha': tip, 'why': 'landing'})
        self.take()
        self.gate.tick(wait=True)
        self.assertIsNone(self.request())

    def test_a_landing_branch_without_batch_suites_writes_nothing(self):
        self.land(batch=None)
        self.gate.tick(wait=True)
        self.assertIsNone(self.request())

    def test_the_settled_gate_of_a_batch_revert_pr_writes_a_request(self):
        self.land()
        self.gate.tick(wait=True)
        self.take()
        head = self.fx.open_pr(7, MAIN, {'router.py': 'x = 2\n'})
        self.fx.prs[7]['head']['ref'] = 'revert/batch-0123456789ab'
        self.fx.activity['refs/heads/revert/batch-0123456789ab'] = self.fx.activity.pop('refs/heads/pr-7')
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head)[-1], 'success')
        self.assertEqual(self.request(), {'sha': head, 'why': 'revert gate success'})

    def test_another_pr_writes_nothing(self):
        self.land()
        self.gate.tick(wait=True)
        self.take()
        head = self.fx.open_pr(8, MAIN, {'router.py': 'x = 3\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head)[-1], 'success')
        self.assertIsNone(self.request())


if __name__ == '__main__':
    unittest.main()
