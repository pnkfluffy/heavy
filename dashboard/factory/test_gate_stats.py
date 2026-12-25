import json
import os
import tempfile
import time
import unittest
from pathlib import Path

import gate_stats

DAY = gate_stats.DAY
NOW = 1_800_000_000.0


def row(at, state='success', code=None, wall=100.0, checks=None):
    return {'at': at, 'pr': 1, 'label': 'PR 1', 'sha': 'abc', 'state': state, 'code': code, 'title': code and 'x',
            'wall_s': wall, 'checks': checks or {'lint': {'verdict': 'pass', 'seconds': 10.0, 'code': None}}}


class GateStatsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):          # the days and hours are the machine's clock: one clock for every machine's run
        cls.zone = os.environ.get('TZ')
        os.environ['TZ'] = 'UTC'
        time.tzset()

    @classmethod
    def tearDownClass(cls):
        if cls.zone is None:
            del os.environ['TZ']
        else:
            os.environ['TZ'] = cls.zone
        time.tzset()

    def test_a_bar_per_calendar_day_ends_with_today(self):
        # NOW is 08:00 UTC: a verdict at 07:00 is today's, one at 23:00 yesterday's, though both are in the last 24 hours
        midnight = NOW - 8 * 3600
        rows = [row(NOW - 8 * DAY), row(NOW - 7 * DAY + 60), row(midnight - 3600), row(NOW - 3600), row(NOW - 60)]
        out = gate_stats.summary(rows, NOW, 7)
        self.assertEqual([d['at'] for d in out['daily']], [midnight - i * DAY for i in range(7, -1, -1)])
        self.assertEqual([d['passed'] for d in out['daily']], [1, 0, 0, 0, 0, 0, 1, 2])
        self.assertEqual(sum(d['passed'] for d in out['daily']), out['kpis'][0]['value'])
        self.assertEqual([d['before'] for d in out['daily']], [0, 0, 0, 0, 0, 0, 1, 0])   # 8 days ago: yesterday's weekday
        self.assertEqual(gate_stats.day_starts(NOW, NOW), [midnight])

    def test_kinds(self):
        self.assertEqual(gate_stats.kind(row(0)), 'passed')
        self.assertEqual(gate_stats.kind(row(0, code='HV-221')), 'retried')
        self.assertEqual(gate_stats.kind(row(0, 'failure', 'HV-201')), 'change')
        self.assertEqual(gate_stats.kind(row(0, 'error', 'HV-102')), 'ci')

    def test_summary_compares_the_period_with_the_one_before(self):
        rows = [row(NOW - 10 * DAY, wall=200.0), row(NOW - 9 * DAY, 'failure', 'HV-201', wall=200.0),
                row(NOW - 3 * DAY, wall=100.0), row(NOW - 2 * DAY, code='HV-221', wall=100.0),
                row(NOW - 1 * DAY, 'failure', 'HV-201', wall=100.0,
                    checks={'lint': {'verdict': 'pass', 'seconds': 10.0, 'code': None},
                            'test': {'verdict': 'fail', 'seconds': 30.0, 'code': 'HV-201'}})]
        out = gate_stats.summary(rows, NOW, 7)
        kpis = {k['id']: k for k in out['kpis']}
        self.assertEqual(kpis['verdicts']['value'], 3)
        self.assertEqual(kpis['verdicts']['change'], 50.0)
        self.assertEqual(kpis['pass_rate']['value'], 66.7)
        self.assertEqual(kpis['pass_rate']['change'], 16.7)
        self.assertEqual(kpis['median_s']['value'], 100.0)
        self.assertEqual(kpis['median_s']['change'], -50.0)
        self.assertEqual(kpis['flaky']['value'], 1)
        self.assertEqual(len(kpis['verdicts']['spark']), 7)
        self.assertEqual(sum(d['passed'] + d['retried'] + d['change'] + d['ci'] for d in out['daily']), 3)
        checks = {c['id']: c for c in out['checks']}
        self.assertEqual(checks['test']['pass_rate'], 0.0)
        self.assertEqual(checks['lint']['runs'], 3)
        self.assertEqual(sum(c['share'] for c in out['checks']), 100.0)
        self.assertEqual([(r['code'], r['count']) for r in out['reasons']], [('HV-201', 1), ('HV-221', 1)])
        self.assertEqual(out['reasons'][0]['checks'], {'test': 1})
        self.assertEqual(out['recent'][0]['kind'], 'change')

    def test_an_empty_history_gives_empty_numbers(self):
        out = gate_stats.summary([], NOW, 7)
        self.assertEqual(out['kpis'][0]['value'], 0)
        self.assertIsNone(out['kpis'][1]['value'])
        self.assertEqual(out['checks'], [])
        self.assertEqual(out['recent'], [])

    def test_read_takes_each_repositorys_history_and_skips_bad_lines(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / 'history.jsonl').write_text(json.dumps(row(NOW - 5)) + '\nnot json\n[1]\n')
            other = root / 'repos' / 'acme' / 'web'
            other.mkdir(parents=True)
            (other / 'history.jsonl').write_text(json.dumps(row(NOW - 1)) + '\n' + json.dumps(row(NOW - 99 * DAY)) + '\n')
            rows = gate_stats.read(root, since=NOW - DAY)
            self.assertEqual([r['repo'] for r in rows], ['', 'acme/web'])

    def test_answer_keeps_to_the_offered_periods(self):
        with tempfile.TemporaryDirectory() as folder:
            self.assertEqual(gate_stats.answer('days=30', folder, NOW)['days'], 30)
            self.assertEqual(gate_stats.answer('days=9', folder, NOW)['days'], 7)
            self.assertEqual(gate_stats.answer('days=x', folder, NOW)['days'], 7)

    def test_a_check_that_a_verdict_only_repeats_is_no_run(self):
        ran = {'lint': {'verdict': 'pass', 'seconds': 30.0, 'code': None, 'log': 'a-lint.log', 'host': 'mac'},
               'test': {'verdict': 'fail', 'seconds': 50.0, 'code': 'HV-201', 'log': 'a-test.log', 'host': 'mac'}}
        again = {name: dict(check) for name, check in ran.items()}       # an old line: the same logs, no mark
        marked = {'lint': {'verdict': 'pass', 'seconds': 30.0, 'code': None, 'log': 'b-lint.log', 'reused': True}}
        rows = [row(NOW - 3000, 'failure', 'HV-201', wall=60.0, checks=ran),
                row(NOW - 2000, 'failure', 'HV-201', wall=0.0, checks=again),
                row(NOW - 1000, wall=0.2, checks=marked)]
        out = gate_stats.summary(rows, NOW, 7)
        checks = {c['id']: c for c in out['checks']}
        self.assertEqual((checks['lint']['runs'], checks['test']['runs']), (1, 1))
        self.assertEqual(checks['test']['pass_rate'], 0.0)
        self.assertEqual(checks['lint']['seconds'] + checks['test']['seconds'], 80.0)
        kpis = {k['id']: k for k in out['kpis']}
        self.assertEqual(kpis['verdicts']['value'], 3)          # a repeated verdict is still a verdict
        self.assertEqual(kpis['median_s']['value'], 60.0)       # and takes no time to count
        self.assertEqual([r['ran'] for r in out['recent']], [False, False, True])
        self.assertEqual([r['at'] for r in out['timeline']], [NOW - 3000])
        self.assertEqual(out['machines']['hosts'], [{'host': 'mac', 'runs': 2, 'seconds': 80.0, 'share': 100.0, 'times': None}])

    def test_the_time_to_a_verdict_starts_at_the_push_when_the_gate_noted_it(self):
        rows = [dict(row(NOW - 300, wall=40.0), wait_s=20.0), dict(row(NOW - 200, wall=50.0), wait_s=6.0),
                dict(row(NOW - 100, wall=30.0), wait_s=4.0)]
        out = gate_stats.summary(rows, NOW, 7)
        self.assertEqual(out['timing'], {'ran': 3, 'measured': 3, 'from_push': True, 'median_s': 56.0, 'p90_s': 60.0, 'wait_median_s': 6.0,
                                         'wait_p90_s': 20.0, 'checks_median_s': 40.0})
        kpi = {k['id']: k for k in out['kpis']}['median_s']
        self.assertEqual((kpi['value'], kpi['note']), (56.0, 'Median, from push to status'))
        self.assertEqual(out['daily'][-1]['wait_median_s'], 6.0)
        self.assertEqual([(r['wait_s'], r['total_s']) for r in out['timeline']], [(20.0, 60.0), (6.0, 56.0), (4.0, 34.0)])
        old = gate_stats.summary([row(NOW - 300, wall=40.0), dict(row(NOW - 100, wall=30.0), wait_s=-3)], NOW, 7)
        self.assertEqual((old['timing']['measured'], old['timing']['from_push']), (0, False))
        few = gate_stats.summary([row(NOW - 300, wall=40.0), row(NOW - 200, wall=40.0), dict(row(NOW - 100, wall=30.0), wait_s=5.0)], NOW, 7)
        self.assertEqual((few['timing']['measured'], few['timing']['from_push']), (1, False))     # one in three is not the rule yet
        self.assertEqual({k['id']: k for k in old['kpis']}['median_s']['note'], "Median, from the gate's start to status")

    def test_machines_compares_each_checks_median_on_each_host(self):
        def ran(at, host, seconds, verdict='pass', check='build'):
            return row(at, checks={check: {'verdict': verdict, 'seconds': seconds, 'code': None, 'host': host,
                                           'log': f'{at}-{check}.log'}})
        rows = [ran(NOW - 900, 'mini', 60.0), ran(NOW - 800, 'mini', 66.0), ran(NOW - 700, 'mac', 20.0),
                ran(NOW - 600, 'mac', 22.0), ran(NOW - 500, 'mac', 500.0, 'fail'), ran(NOW - 400, 'mac', 5.0, check='lint'),
                row(NOW - 300)]
        out = gate_stats.summary(rows, NOW, 7)['machines']
        self.assertEqual([(h['host'], h['runs'], h['share']) for h in out['hosts']], [('mac', 4, 66.7), ('mini', 2, 33.3)])
        build, lint = out['checks']
        self.assertEqual((build['id'], build['repo']), ('build', ''))
        self.assertEqual([(h['host'], h['runs'], h['median_s'], h['times']) for h in build['hosts']],
                         [('mac', 2, 21.0, 1.0), ('mini', 2, 63.0, 3.0)])     # a failed run is no measure of speed
        self.assertEqual([(h['host'], h['times']) for h in lint['hosts']], [('mac', 1.0)])
        # one figure per machine, over the checks it shares with another: lint ran on one machine and says nothing
        self.assertEqual([(h['host'], h['times']) for h in out['hosts']], [('mac', 1.0), ('mini', 3.0)])
        alone = gate_stats.summary([ran(NOW - 400, 'mac', 5.0, check='lint')], NOW, 7)['machines']
        self.assertEqual([(h['host'], h['times']) for h in alone['hosts']], [('mac', None)])

    def test_one_repository_alone(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / 'history.jsonl').write_text(json.dumps(row(NOW - 5, wall=10.0)) + '\n')
            other = root / 'repos' / 'acme' / 'web'
            other.mkdir(parents=True)
            (other / 'history.jsonl').write_text(json.dumps(row(NOW - 1, 'failure', 'HV-201', wall=90.0)) + '\n'
                                                 + json.dumps(row(NOW - 2, wall=70.0)) + '\n')
            everything = gate_stats.answer('days=7', folder, NOW, default='acme/app')
            self.assertIsNone(everything['repo'])
            self.assertEqual(everything['repos'], [{'id': '.', 'label': 'acme/app', 'verdicts': 1},
                                                   {'id': 'acme/web', 'label': 'acme/web', 'verdicts': 2}])
            self.assertEqual(everything['kpis'][0]['value'], 3)
            web = gate_stats.answer('days=7&repo=acme%2Fweb', folder, NOW)
            self.assertEqual((web['repo'], web['kpis'][0]['value'], web['kpis'][1]['value']), ('acme/web', 2, 50.0))
            self.assertEqual(len(web['repos']), 2)      # the filter still offers the others
            first = gate_stats.answer('days=7&repo=.', folder, NOW)
            self.assertEqual((first['repo'], first['kpis'][0]['value'], first['repos'][0]['label']),
                             ('.', 1, 'default repository'))
            self.assertIsNone(gate_stats.answer('days=7&repo=gone', folder, NOW)['repo'])

    def test_log_verdicts(self):
        r = row(NOW, checks={'lint': {'verdict': 'fail', 'seconds': 1.0, 'code': 'HV-201', 'log': 'a.log'}})
        self.assertEqual(gate_stats.log_verdicts([r]), {'a.log': ('fail', 'HV-201')})


if __name__ == '__main__':
    unittest.main()
