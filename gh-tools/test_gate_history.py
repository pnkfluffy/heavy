import json
import tempfile
import unittest
from pathlib import Path

import gate_history


class GateHistoryTest(unittest.TestCase):
    def test_an_entry_keeps_each_check_and_the_verdicts_code(self):
        results = {'lint': {'verdict': 'pass', 'seconds': 41.234},
                   'test': {'verdict': 'pass', 'seconds': 12, 'failed_first': True},
                   'build': {'verdict': 'fail', 'seconds': 80.0, 'log': '/x/logs/20261210T101500-build-abc-a1.log'}}
        row = gate_history.entry('PR 7', 7, 'a' * 40, 'failure', results, started=100.0, ended=290.04)
        self.assertEqual(row['code'], 'HV-201')
        self.assertEqual(row['title'], 'a check failed')
        self.assertEqual(row['wall_s'], 190.0)
        self.assertEqual(row['sha'], 'a' * 12)
        self.assertEqual(row['checks']['lint'], {'verdict': 'pass', 'seconds': 41.2, 'code': None, 'log': None})
        self.assertEqual(row['checks']['test']['code'], 'HV-221')
        self.assertEqual(row['checks']['build']['log'], '20261210T101500-build-abc-a1.log')

    def test_a_check_that_ran_on_a_host_carries_its_size(self):
        results = {'build': {'verdict': 'pass', 'seconds': 60, 'host': 'mini1', 'attempts': 2},
                   'lint': {'verdict': 'pass', 'seconds': 5, 'host': 'gone', 'host_class': 'linux'}}
        hosts = {'mini1': {'cores': 10, 'os': 'darwin'}}
        row = gate_history.entry('PR 7', 7, 'a' * 40, 'success', results, started=0.0, ended=70.0, hosts=hosts)
        self.assertEqual({k: row['checks']['build'][k] for k in ('host', 'os', 'cpus', 'attempts')},
                         {'host': 'mini1', 'os': 'darwin', 'cpus': 10, 'attempts': 2})
        self.assertEqual((row['checks']['lint']['os'], row['checks']['lint']['cpus']), ('linux', None))

    def test_an_entry_has_the_wait_before_the_gate_when_it_is_known(self):
        results = {'lint': {'verdict': 'pass', 'seconds': 5}}
        row = gate_history.entry('PR 7', 7, 'a' * 40, 'success', results, started=100.0, ended=130.0, asked=88.04)
        self.assertEqual((row['wait_s'], row['wall_s']), (12.0, 30.0))
        for asked in (None, 101.0, 100.0 - 8 * 86400, True, 'soon'):
            row = gate_history.entry('PR 7', 7, 'a' * 40, 'success', results, started=100.0, ended=130.0, asked=asked)
            self.assertNotIn('wait_s', row, asked)

    def test_a_check_that_ran_for_an_earlier_verdict_is_reused_and_a_run_has_its_seconds_on_the_host(self):
        results = {'lint': {'verdict': 'pass', 'seconds': 28, 'run_s': 21.44, 'epoch': 150.0},
                   'test': {'verdict': 'pass', 'seconds': 36, 'run_s': 30.0, 'epoch': 99.0}}
        row = gate_history.entry('main', None, 'a' * 40, 'success', results, started=100.0, ended=160.0)
        self.assertEqual(row['checks']['lint']['run_s'], 21.4)
        self.assertNotIn('reused', row['checks']['lint'])
        self.assertIs(row['checks']['test']['reused'], True)

    def test_measured_cores_takes_each_hosts_newest_count(self):
        import pr_gate
        with tempfile.TemporaryDirectory() as folder:
            log = Path(folder) / 'jobs.log'
            log.write_text('\n'.join(json.dumps(row) for row in (
                {'host': 'mac', 'host_ncpu': 8}, {'host': 'mini', 'host_ncpu': 4}, {'host': 'mac', 'host_ncpu': 10},
                {'host': 'mac'}, {'host': 'bad', 'host_ncpu': True})) + '\nnot json "host_ncpu"\n')
            self.assertEqual(pr_gate.measured_cores(log), {'mac': 10, 'mini': 4})

    def test_append_adds_lines_and_drops_the_older_half_past_the_limit(self):
        with tempfile.TemporaryDirectory() as folder:
            for n in range(10):
                gate_history.append(folder, {'n': n}, max_bytes=60)
            rows = [json.loads(line) for line in (Path(folder) / 'history.jsonl').read_text().splitlines()]
            self.assertEqual(rows[-1], {'n': 9})
            self.assertLess(len(rows), 10)
            self.assertEqual([r['n'] for r in rows], sorted(r['n'] for r in rows))


if __name__ == '__main__':
    unittest.main()
