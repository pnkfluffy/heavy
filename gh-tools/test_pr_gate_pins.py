"""Pins of what the PR gate shows on GitHub: the exact `gh api` call of a ci-cd/gate status, and the state and
description of each suite outcome (pass, pass on retry, fail, Heavy infrastructure exit) and of a long report."""
import os
import unittest
from pathlib import Path
from unittest import mock

import test_pr_gate
from test_pr_gate import MAIN, pr_gate


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(GatePins(name) for name in sorted(vars(GatePins)) if name.startswith('test_'))


class GatePins(test_pr_gate.PrGateTest):
    def only(self, *checks):
        self.gate_on(MAIN, [{'when': 'always', 'seconds': 30, **check} for check in checks])

    def posted(self, sha):
        return [(state, description) for posted, state, description in self.fx.posts if posted == sha]

    def test_a_status_is_one_gh_api_post_of_the_ci_cd_gate_context(self):
        self.only({'id': 'router', 'run': ['/bin/sh', '-c', 'exit 0']})
        head = self.fx.open_pr(1, MAIN, {'a.py': 'a = 1\n'})
        calls = []

        def runner(argv, **kwargs):
            if argv[:3] == ['gh', 'api', '-X']:
                calls.append(argv)
            return self.fx.runner(argv, **kwargs)
        self.new_gate(runner=runner).tick(wait=True, pr_number=1)
        self.assertEqual(calls, [
            ['gh', 'api', '-X', 'POST', 'repos/x/y/statuses/' + head, '-f', 'state=pending', '-f',
             'context=ci-cd/gate', '-f', 'description=PR 1: suites running in Heavy'],
            ['gh', 'api', '-X', 'POST', 'repos/x/y/statuses/' + head, '-f', 'state=success', '-f',
             'context=ci-cd/gate', '-f', 'description=PR 1: router pass']])

    def test_a_suite_that_fails_once_then_passes_is_green_on_retry(self):
        marker = Path(self.tmp.name) / 'failed-once'
        self.only({'id': 'router', 'run': ['/bin/sh', '-c', 'test -e %s || { : > %s; exit 1; }' % (marker, marker)]})
        head = self.fx.open_pr(2, MAIN, {'a.py': 'a = 1\n'})
        self.gate.tick(wait=True, pr_number=2)
        self.assertEqual(self.posted(head), [('pending', 'PR 2: suites running in Heavy'),
                                             ('success', 'PR 2: router pass on retry')])

    def test_a_heavy_infrastructure_exit_is_an_error_after_three_attempts(self):
        self.only({'id': 'router', 'run': ['/bin/sh', '-c', 'exit 0']})
        head = self.fx.open_pr(3, MAIN, {'a.py': 'a = 1\n'})
        with mock.patch.dict(os.environ, {'HEAVY_FAKE_EXIT': '75'}):
            self.gate.tick(wait=True, pr_number=3)
        (_, pending), (state, description) = self.posted(head)
        self.assertEqual((pending, state), ('PR 3: suites running in Heavy', 'error'))
        self.assertRegex(description, r'^PR 3: router error \(log \d{8}T\d{6}-router-[0-9a-f]{12}(\.[0-9a-f]{7})*-a3\.log\) \[HV-103 Heavy error\]$')
        [row] = [row for key, row in self.gate.store.data['suites'].items() if key.startswith('router:')]
        self.assertEqual((row['verdict'], row['reason'], row['exit'], row['attempts']),
                         ('error', 'heavy infrastructure exit 75', 75, 3))

    def test_a_suite_that_fails_twice_is_a_failure_with_its_log(self):
        self.only({'id': 'router', 'run': ['/bin/sh', '-c', 'exit 1']})
        head = self.fx.open_pr(4, MAIN, {'a.py': 'a = 1\n'})
        self.gate.tick(wait=True, pr_number=4)
        state, description = self.posted(head)[-1]
        self.assertEqual(state, 'failure')
        self.assertRegex(description, r'^PR 4: router fail \(log \d{8}T\d{6}-router-[0-9a-f]{12}(\.[0-9a-f]{7})*-a2\.log\) \[HV-201\]$')

    def test_a_long_report_drops_the_log_names(self):
        ids = ['check-%s-with-a-long-name' % word for word in ('one', 'two', 'three', 'four')]
        self.only(*({'id': name, 'run': ['/bin/sh', '-c', 'exit 1']} for name in ids))
        head = self.fx.open_pr(5, MAIN, {'a.py': 'a = 1\n'})
        self.gate.tick(wait=True, pr_number=5)
        self.assertEqual(self.posted(head)[-1], ('failure', 'PR 5: ' + ', '.join(name + ' fail' for name in ids)))

    def test_dashboard_linux_only_skips_are_named_in_the_label(self):
        line = "test_page (t.Page) ... skipped 'Linux Chromium paths'"
        self.only({'id': 'dashboard', 'run': ['/bin/sh', '-c', 'echo "%s"; echo "%s"' % (line, line)]})
        head = self.fx.open_pr(6, MAIN, {'a.py': 'a = 1\n'})
        self.gate.tick(wait=True, pr_number=6)
        self.assertEqual(self.posted(head)[-1],
                         ('success', 'PR 6 (dashboard: 2 Linux-only tests skipped): dashboard pass'))

    def test_the_run_command_serves_with_its_interval_and_wake_file(self):
        with mock.patch.object(pr_gate.site_config, 'gate_home', return_value=os.environ['HOME']), \
                mock.patch.object(pr_gate, 'serve', return_value=0) as serve, mock.patch.dict(os.environ):
            self.assertEqual(pr_gate.main(['run', '--interval', '9', '--wake-file', '/tmp/w']), 0)
        serve.assert_called_once_with(9, wake_file=Path('/tmp/w'))


if __name__ == '__main__':
    unittest.main()
