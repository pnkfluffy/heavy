import tempfile
import unittest
from pathlib import Path

import gate_report


class Codes(unittest.TestCase):
    def test_each_verdict_has_its_code(self):
        self.assertIsNone(gate_report.code_of({'verdict': 'pass'}))
        self.assertEqual(gate_report.code_of({'verdict': 'pass', 'failed_first': 1}), 'HV-221')
        self.assertEqual(gate_report.code_of({'verdict': 'fail'}), 'HV-201')
        self.assertEqual(gate_report.code_of({'verdict': 'timeout'}), 'HV-211')
        self.assertEqual(gate_report.code_of({'verdict': 'no_host'}), 'HV-102')
        self.assertEqual(gate_report.code_of({'verdict': 'error', 'reason': 'setup: git archive failed'}), 'HV-101')
        self.assertEqual(gate_report.code_of({'verdict': 'error', 'reason': 'heavy infrastructure exit 98'}), 'HV-103')
        self.assertEqual(gate_report.code_of({'verdict': 'surprise'}), 'HV-103')

    def test_a_failure_of_the_change_comes_before_a_machine_problem(self):
        results = {'lint': {'verdict': 'no_host'}, 'test': {'verdict': 'fail'}, 'build': {'verdict': 'pass'}}
        self.assertEqual(gate_report.outcome(results), 'HV-201')
        self.assertEqual(gate_report.outcome({'lint': {'verdict': 'pass'}}), None)

    def test_the_code_goes_last_only_when_it_fits(self):
        self.assertEqual(gate_report.with_code('HV-201', 'PR 3: lint fail', 140), 'PR 3: lint fail [HV-201]')
        self.assertEqual(gate_report.with_code('HV-201', 'x' * 140, 140), 'x' * 140)
        self.assertEqual(gate_report.with_code(None, 'PR 3: passed', 140), 'PR 3: passed')


class Comment(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)

    def log(self, text):
        path = Path(self.folder.name) / 'a.log'
        path.write_text(text)
        return str(path)

    def test_the_comment_holds_the_end_of_each_failing_log(self):
        lines = ''.join(f'line {n}\n' for n in range(200))
        log = self.log('\x1b[31m/home/ci/app ' + lines + 'error: lint broke ``` here\n')
        body = gate_report.comment_body('PR 7', 'a' * 40, {
            'lint': {'verdict': 'fail', 'log': log, 'exit': 1, 'host': 'local', 'seconds': 12},
            'build': {'verdict': 'pass'},
            'test': {'verdict': 'pass', 'failed_first': 1}}, home='/home/ci')
        self.assertTrue(body.startswith(gate_report.MARKER))
        self.assertIn('HV-201', body)
        self.assertIn('**change**', body)
        self.assertIn('exit 1 · on local · 12 s', body)
        self.assertIn('error: lint broke', body)
        self.assertNotIn('line 0\n', body)
        self.assertNotIn('\x1b', body)
        self.assertIn('````text', body)     # longer than the ``` in the log
        self.assertIn('Passed on retry (flaky): test.', body)
        self.assertNotIn('<b>build</b>', body)

    def test_no_comment_when_everything_passed_and_a_missing_log_is_said(self):
        self.assertIsNone(gate_report.comment_body('PR 7', 'a' * 40, {'lint': {'verdict': 'pass'}}))
        body = gate_report.comment_body('PR 7', 'a' * 40, {'lint': {'verdict': 'no_host', 'reason': 'no host'}})
        self.assertIn('HV-102', body)
        self.assertIn('_no log was written_', body)
        self.assertIn('**CI**', body)

    def test_home_slash_is_not_replaced(self):
        self.assertEqual(gate_report.tail(self.log('/x/y\n'), home='/'), '/x/y')


if __name__ == '__main__':
    unittest.main()
