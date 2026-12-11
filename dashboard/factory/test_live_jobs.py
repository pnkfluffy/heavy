import json
import tempfile
import unittest
from pathlib import Path

import live_jobs


class LiveJobsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = Path(self.tmp.name)
        (self.data / 'queue-state').mkdir()
        (self.data / 'running').mkdir()

    def tearDown(self):
        self.tmp.cleanup()

    def put(self, folder, name, obj):
        (self.data / folder / name).write_text(obj if isinstance(obj, str) else json.dumps(obj))

    def test_running_and_waiting_jobs_of_live_processes_become_a_ciq_answer(self):
        self.put('queue-state', '11.json', {'pid': 11, 'queued_at': 100.0, 'state': 'running', 'started_at': 130.0,
                                            'host': 'mac', 'job': 'j1', 'project': 'app', 'task': 'cr-pr-gate-lint',
                                            'pr': 140})
        self.put('running', 'j1.json', {'pid': 11, 'job': 'j1', 'cmd': 'make lint', 'class': 'compute',
                                         'lane': True, 'host': 'mac', 'cpus': 4, 'state': 'running'})
        self.put('queue-state', '12.json', {'pid': 12, 'queued_at': 150.0, 'state': 'queued'})
        self.put('queue-state', '13.json', {'pid': 13, 'queued_at': 150.0, 'state': 'queued'})     # ended
        self.put('queue-state', '14.json', '{"pid": 14, "queued')                                   # half written
        answer = live_jobs.status(self.data, now=160.0, alive=lambda pid: pid != 13)
        self.assertEqual(answer['source'], 'local')
        [run] = answer['running']
        self.assertEqual({k: run[k] for k in ('job', 'project', 'task', 'cmd', 'host', 'lane', 'pr', 'ran', 'waited', 'cpu')},
                         {'job': 'j1', 'project': 'app', 'task': 'cr-pr-gate-lint', 'cmd': 'make lint',
                          'host': 'mac', 'lane': 'gate', 'pr': 140, 'ran': 30.0, 'waited': 30.0, 'cpu': 4.0})
        [wait] = answer['waiting']
        self.assertEqual((wait['job'], wait['waited']), ('local-12', 10.0))

    def test_the_rows_pass_the_factorys_row_check(self):
        import job_identity
        self.put('queue-state', '11.json', {'pid': 11, 'queued_at': 1.0, 'state': 'running', 'started_at': 2.0})
        self.put('running', 'j.json', {'pid': 11, 'job': 'j', 'lane': False, 'cpus': 2})
        answer = live_jobs.status(self.data, now=3.0, alive=lambda pid: True)
        self.assertTrue(all(job_identity.queue_row_ok(row) for row in answer['running'] + answer['waiting']))

    def test_changed_sees_a_job_start_and_end(self):
        moved, stamp = live_jobs.changed(self.data)
        self.assertFalse(live_jobs.changed(self.data, stamp)[0])
        self.put('running', 'j.json', {'pid': 1})
        moved, stamp = live_jobs.changed(self.data, stamp)
        self.assertTrue(moved)
        (self.data / 'running' / 'j.json').unlink()
        self.assertTrue(live_jobs.changed(self.data, stamp)[0])


if __name__ == '__main__':
    unittest.main()
