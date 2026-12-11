import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

import host_probes
import shape


class HostProbesTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cache = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def put(self, name, entry):
        (self.cache / name).write_text(entry if isinstance(entry, str) else json.dumps(entry))

    def report(self, **changes):
        return dict({'ncpu': 16, 'cpu_now': 4.0, 'mem_used_pct': 41.3, 'mem_free_pct': 94, 'load': [8.96, 10.08, 9.8],
                     'disk_free_gb': 770.846203904, 'running': [{'job': 'j1'}]}, **changes)

    def test_the_newest_report_of_each_host_becomes_its_row_and_its_sample(self):
        self.put('probe-mac-aaaa1111.json', {'_t': 900.0, 'p': self.report(cpu_now=1.0)})
        self.put('probe-mac-bbbb2222.json', {'_t': 990.0, 'p': self.report()})
        self.put('probe-mac-browser-bbbb2222.json', {'_t': 995.0, 'p': self.report(running=[])})
        answer = host_probes.answer(self.cache, now=1000.0)
        self.assertEqual(answer['hosts']['mac'], {'age': 10.0, 'cores': 16, 'mem_free_pct': 59, 'running': 1,
                                                  'load': [8.96, 10.08, 9.8], 'disk_free_gb': 770.8})
        self.assertEqual(answer['samples']['mac'], {'fresh': True, 'age': 10.0, 'sample': {'cpu_now': 4.0, 'cores': 16}})
        self.assertEqual(answer['hosts']['mac-browser']['running'], 0)

    def test_a_host_that_did_not_answer_a_half_written_file_and_other_files_give_no_row(self):
        self.put('probe-mac-aaaa1111.json', {'_t': 990.0, 'p': self.report()})
        self.put('probe-mac-bbbb2222.json', {'_t': 999.0, 'retried': True})         # newest: the host was down
        self.put('probe-mini-aaaa1111.json', '{"_t": 99')
        self.put('probe-mini-cccc3333.json.refresh.lock', '')
        self.put('gate-mini-cccc3333.json', {'_t': 999.0, 'p': self.report()})
        self.assertEqual(host_probes.answer(self.cache, now=1000.0), {'hosts': {}, 'samples': {}})
        self.assertEqual(host_probes.answer(self.cache / 'missing', now=1000.0), {'hosts': {}, 'samples': {}})

    def test_an_old_report_is_not_fresh_and_a_report_without_cpu_has_no_sample(self):
        self.put('probe-mac-aaaa1111.json', {'_t': 800.0, 'p': self.report()})
        self.put('probe-mini-aaaa1111.json', {'_t': 990.0, 'p': self.report(cpu_now=None, mem_used_pct=None)})
        answer = host_probes.answer(self.cache, now=1000.0)
        self.assertFalse(answer['samples']['mac']['fresh'])
        self.assertNotIn('mini', answer['samples'])
        self.assertEqual(answer['hosts']['mini']['mem_free_pct'], 94)

    def test_the_factory_reads_a_host_as_online_with_its_cpu_and_memory(self):
        self.put('probe-mac-aaaa1111.json', {'_t': 990.0, 'p': self.report(running=[])})
        queue = dict({'at': 1000.0, 'running': [], 'waiting': []}, **host_probes.answer(self.cache, now=1000.0))
        state = shape.host_state('mac', queue, None, None, 1000.0)
        self.assertEqual((state['online'], state['cpu_pct'], state['mem_pct']), (True, 25, 41))
        self.assertEqual(state['why'], "the queue's probe answered 10 s ago")
        late = dict(queue, at=1200.0, **host_probes.answer(self.cache, now=1200.0))
        self.assertFalse(shape.host_state('mac', late, None, None, 1200.0)['online'])


class RefresherTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cache = Path(self.tmp.name)
        self.now = 1000.0
        self.runs, self.said = [], []
        self.result = SimpleNamespace(returncode=0)

    def tearDown(self):
        self.tmp.cleanup()

    def run_command(self, command, **options):
        self.runs.append((command, options.get('timeout')))
        if isinstance(self.result, Exception):
            raise self.result
        return self.result

    def refresher(self):
        return host_probes.Refresher(['python3', 'heavy.py', 'status'], self.cache, ['mac', 'mini'], every=20.0,
                                     run=self.run_command, clock=lambda: self.now, log=lambda *words: self.said.append(words))

    def put(self, host, at):
        (self.cache / ('probe-%s-aaaa1111.json' % host)).write_text(json.dumps({'_t': at, 'p': {'ncpu': 8}}))

    def test_nobody_watching_means_no_probe(self):
        refresher = self.refresher()
        self.assertFalse(refresher.step())
        refresher.watched()
        self.now += 60
        self.assertFalse(refresher.step())
        self.assertEqual(self.runs, [])

    def test_a_watched_dashboard_asks_when_a_report_is_old_or_missing_and_not_more_often_than_every(self):
        refresher = self.refresher()
        self.put('mac', 995.0)
        self.put('mini', 995.0)
        refresher.watched()
        self.assertFalse(refresher.step())                  # both reports are new
        self.put('mini', 970.0)
        self.assertTrue(refresher.step())
        self.assertEqual(self.runs, [(['python3', 'heavy.py', 'status'], 60.0)])
        self.assertFalse(refresher.step())                  # the host stays old (asleep): wait for `every`
        self.now += 21
        refresher.watched()
        self.assertTrue(refresher.step())
        (self.cache / 'probe-mini-aaaa1111.json').unlink()
        self.now += 21
        refresher.watched()
        self.put('mac', self.now)
        self.assertTrue(refresher.step())                   # a host with no report at all
        self.assertEqual(self.said, [])

    def test_a_failing_command_is_said_once_and_tried_again_after_the_backoff(self):
        refresher = self.refresher()
        refresher.watched()
        self.result = subprocess.TimeoutExpired('heavy', 60)
        self.assertTrue(refresher.step())
        self.now += 30
        refresher.watched()
        self.assertFalse(refresher.step())
        self.now += 100
        refresher.watched()
        self.result = SimpleNamespace(returncode=2)
        self.assertTrue(refresher.step())
        self.now += 130
        refresher.watched()
        self.result = SimpleNamespace(returncode=0)
        self.assertTrue(refresher.step())
        self.assertEqual([words[1] for words in self.said],
                         ['heavy.py status: TimeoutExpired', 'heavy.py status: exit 2', 'answering again'])


if __name__ == '__main__':
    unittest.main()
