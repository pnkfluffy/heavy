"""Write a terminal receipt on SSH loss before a caller can force the process to stop."""
import dataclasses
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'router'))
import heavy
from remote import cr_remote as remote
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


def reply(**status):
    return subprocess.CompletedProcess([], 0, json.dumps(status), '')


LOST = subprocess.CompletedProcess([], 255, '', 'Connection closed')


class CallerSignal(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='caller-end-')
        self.addCleanup(self.tmp.cleanup)
        self.attempt = os.path.join(self.tmp.name, 'attempt.json')
        Path(self.attempt).write_text(json.dumps({'schema': 1, 'job': '20260101104907-8903', 'host': T('{laptop}')}))
        for patch in (mock.patch.object(heavy, 'DATA', self.tmp.name),
                      mock.patch.object(heavy, 'LOG', os.path.join(self.tmp.name, 'jobs.log')),
                      mock.patch.object(heavy, 'TIMING_LOG', os.path.join(self.tmp.name, 'jobs-timing.log')),
                      mock.patch.object(heavy, 'queue_note'), mock.patch.object(heavy, 'mark_down'),
                      mock.patch.dict(os.environ, {'HEAVY_ATTEMPT_FILE': self.attempt})):
            patch.start()
            self.addCleanup(patch.stop)

    def test_sigterm_during_reconnect_backoff_writes_the_receipt_and_ends_at_once(self):
        be = heavy.SSHBackend(T('{mini2}'), {}, {})
        be.caller_rec = {'job': '20260101104907-8903', 'task': T('{agent}-gate'), 'lane': 'gate'}
        calls = []

        def ssh(command, **kwargs):
            calls.append((json.loads(kwargs['input'])['action'], kwargs['timeout']))
            if len(calls) == 1:
                return reply(state='running', host_load1=160.0, host_ncpu=14)
            return LOST
        timer = threading.Timer(1.2, os.kill, (os.getpid(), signal.SIGTERM))
        with mock.patch.object(be, '_ssh', side_effect=ssh):
            started = time.monotonic()
            timer.start()
            rc = be.run({'job_id': '20260101104907-8903'}, b'')
            elapsed = time.monotonic() - started
        self.assertEqual(rc, 128 + signal.SIGTERM)
        self.assertLess(elapsed - 1.2, 2.0)                  # before the caller can send SIGKILL
        self.assertEqual(calls[-1], ('cancel', 1.5))       # one short cancel try, no reconnect wait
        receipt = json.loads(Path(self.attempt).read_text())
        self.assertEqual((receipt['schema'], receipt['job'], receipt['host']), (1, '20260101104907-8903', T('{mini2}')))
        self.assertTrue(receipt['terminal'])
        self.assertEqual(receipt['exit'], 143)
        self.assertEqual(receipt['attempt_class'], 'infra')
        self.assertEqual(receipt['caller_signal'], 'SIGTERM')
        self.assertGreaterEqual(receipt['ssh_reconnects'], 1)
        self.assertTrue(receipt['host_overload'])
        self.assertGreaterEqual(receipt['reconnects'], 1)
        self.assertIs(receipt['hostLoad']['overloaded'], True)
        self.assertEqual((receipt['host_load1'], receipt['host_ncpu']), (160.0, 14))
        self.assertIn('SSH reconnects', receipt['attempt_reason'])
        rows = [json.loads(line) for line in Path(heavy.LOG).read_text().splitlines()]
        self.assertEqual(len(rows), 1)
        self.assertTrue(rows[0]['early_receipt'])
        self.assertEqual(rows[0]['task'], T('{agent}-gate'))
        self.assertEqual(be.caller_end['attempt_class'], 'infra')

    def test_a_quiet_healthy_host_is_a_caller_cancel_not_infra(self):
        out = heavy.caller_end_receipt({'job': '20260101081549-bbc5', 'host': T('{mini3}')}, signal.SIGTERM,
                                       {'ssh_reconnects': 0, 'host_load1': 3.0, 'host_ncpu': 10,
                                        'host_overload': False})
        self.assertEqual(out['attempt_class'], 'cancelled')
        self.assertEqual(out['attempt_reason'], 'caller signal SIGTERM')

    def test_load_alone_preserves_caller_cancel(self):
        out = heavy.caller_end_receipt({'job': '20260101104907-8903'}, signal.SIGTERM,
                                       {'host_load_max': 160.0, 'host_ncpu': 14, 'host_overload': True})
        self.assertEqual((out['attempt_class'], out['attempt_reason']), ('cancelled', 'caller signal SIGTERM'))
        self.assertTrue(json.loads(Path(self.attempt).read_text())['hostLoad']['overloaded'])

    def test_overload_threshold(self):
        self.assertTrue(heavy.host_overloaded(160, 14))
        self.assertFalse(heavy.host_overloaded(20, 14))
        self.assertFalse(heavy.host_overloaded(None, 14))
        self.assertTrue(heavy.host_overloaded(20, 14, {'remote_overload_load_per_cpu': 1.0}))

    def test_the_final_record_adds_terminal_fields_and_keeps_schema_1(self):
        heavy.log_job({'job': '20260101104907-8903', 'host': T('{laptop}'), 'exit': 98, 'attempt': 1,
                       'attempt_class': 'infra', 'attempt_reason': 'remote reply unavailable after SSH reconnects',
                       'ssh_reconnects': 21, 'ssh_unreachable_s': 600.0, 'host_overload': True})
        receipt = json.loads(Path(self.attempt).read_text())
        self.assertEqual(receipt['schema'], 1)
        self.assertEqual(receipt['host'], T('{laptop}'))
        self.assertEqual((receipt['exit'], receipt['attempt_class'], receipt['ssh_reconnects']), (98, 'infra', 21))
        self.assertTrue(receipt['terminal'])
        # the App land kit's names (gate-N-attempt.json)
        self.assertEqual(receipt['reconnects'], 21)
        self.assertIs(receipt['hostLoad']['overloaded'], True)

    def test_kit_names_count_the_ssh_failover_attempt_and_a_quiet_host(self):
        with mock.patch.object(heavy, '_INFRA_ATTEMPT', dataclasses.replace(
                heavy._INFRA_ATTEMPT, ssh_retry={'job': 'first', 'host': T('{laptop}'), 'ssh_reconnects': 4,
                                                 'host_overload': True})):
            heavy.log_job({'job': '20260101081549-bbc5', 'host': T('{mini3}'), 'exit': 0, 'attempt': 2,
                           'attempt_class': 'success', 'attempt_reason': 'completed', 'ssh_reconnects': 1})
        receipt = json.loads(Path(self.attempt).read_text())
        self.assertEqual(receipt['reconnects'], 5)
        self.assertIs(receipt['hostLoad']['overloaded'], True)
        heavy.log_job({'job': '20260101034543-2df2', 'host': T('{mini3}'), 'exit': 0, 'attempt': 1,
                       'attempt_class': 'success', 'attempt_reason': 'completed'})
        receipt = json.loads(Path(self.attempt).read_text())
        self.assertEqual((receipt['reconnects'], receipt['hostLoad']['overloaded']), (0, False))

    def test_only_confirmed_batch_ends_free_a_restored_turn(self):
        client = mock.Mock()
        batch = {'project': 'alpha', 'id': 'b1'}
        record = {'job': 'j', 'exit': 0, 'host': 'lease', 'merge_batch': batch}
        with mock.patch.object(heavy, 'ciq_client', client):
            for update in ({}, {'command_ended': False}, {'command_ended': True, 'retrying': True},
                           {'command_ended': True, 'merge_batch': None}):
                heavy.log_job(dict(record, **update))
            client.event.assert_not_called()
            heavy.log_job(dict(record, command_ended=True))
            client.event.assert_called_once_with('batch_finished', {'id': 'j', 'host': 'lease', 'pid': os.getpid(),
                                                                    'merge_batch': batch}, timeout=1.0)

    def test_a_retrying_record_leaves_the_attempt_file_to_the_next_attempt(self):
        heavy.log_job({'job': '20260101104907-8903', 'host': T('{laptop}'), 'exit': 98, 'retrying': True})
        self.assertNotIn('terminal', json.loads(Path(self.attempt).read_text()))


class SigkillAfterSigterm(unittest.TestCase):
    """Caller shutdown: SIGTERM, then SIGKILL 2 s later, while heavy waits on a blocked SSH call."""

    def test_the_receipt_survives_the_sigkill(self):
        with tempfile.TemporaryDirectory(prefix='caller-end-kill-') as folder:
            attempt = os.path.join(folder, 'attempt.json')
            script = textwrap.dedent(T('''
                import json, os, subprocess, sys, time
                sys.path.insert(0, %r)
                import heavy
                heavy.DATA = %r
                heavy.LOG = os.path.join(heavy.DATA, 'jobs.log')
                heavy.queue_note = lambda *a, **k: None
                calls = []
                def ssh(command, **kwargs):
                    calls.append(1)
                    if len(calls) == 1:
                        return subprocess.CompletedProcess([], 0, json.dumps(
                            {{'state': 'running', 'host_load1': 2.0, 'host_ncpu': 8}}), '')
                    if len(calls) == 2:
                        return subprocess.CompletedProcess([], 255, '', 'lost')
                    print('blocked', flush=True)
                    time.sleep(60)          # an SSH call that does not return before the SIGKILL
                be = heavy.SSHBackend('{mini2}', {{}}, {{}})
                be._ssh = ssh
                be.run({{'job_id': '20260101053738-1984'}}, b'')
            ''') % (str(ROOT / 'router'), folder))
            env = dict(os.environ, HEAVY_ATTEMPT_FILE=attempt)
            child = subprocess.Popen([sys.executable, '-c', script], env=env, stdout=subprocess.PIPE, text=True,
                                     start_new_session=True)
            try:
                self.assertEqual(child.stdout.readline().strip(), 'blocked')
                os.killpg(child.pid, signal.SIGTERM)
                time.sleep(2)
                os.killpg(child.pid, signal.SIGKILL)
                self.assertEqual(child.wait(timeout=10), -signal.SIGKILL)
            finally:
                if child.poll() is None:
                    child.kill()
                child.stdout.close()
            receipt = json.loads(Path(attempt).read_text())
            self.assertEqual(receipt['job'], '20260101053738-1984')
            self.assertTrue(receipt['terminal'])
            self.assertEqual((receipt['exit'], receipt['attempt_class'], receipt['caller_signal']),
                             (143, 'infra', 'SIGTERM'))
            self.assertEqual(receipt['ssh_reconnects'], 1)
            rows = [json.loads(line) for line in Path(folder, 'jobs.log').read_text().splitlines()]
            self.assertEqual([row['attempt_class'] for row in rows], ['infra'])


class RetryReceipt(unittest.TestCase):
    def test_the_ssh_loss_retry_receipt_has_the_reconnects(self):
        be = mock.Mock(name='backend')
        be.name = T('{laptop}')
        be.transport_failed = True
        be.prior_exit = 'contained'
        be.transport_facts = {'ssh_reconnects': 16, 'ssh_unreachable_s': 600.0, 'host_load1': 160.0,
                              'host_ncpu': 14, 'host_load_max': 166.3, 'host_overload': True}
        rec = {'class': 'compute', 'command_exit': 255}
        with mock.patch.object(heavy, '_INFRA_ATTEMPT', heavy.retry.Attempts(index=0, limit=2, root_job='J1')), \
                mock.patch.object(heavy, 'infra_health'), mock.patch.object(heavy, 'log_job'), \
                mock.patch.object(heavy, 'queue_note'):
            with self.assertRaises(heavy.InfraRetry):
                heavy.retry_remote_attempt(rec, {}, be, 'J1', 'SSH exit 255', True)
        self.assertEqual(rec['ssh_retry']['ssh_reconnects'], 16)
        self.assertTrue(rec['ssh_retry']['host_overload'])
        self.assertEqual(heavy.transport_fields(mock.Mock()), {})


class RemoteLoad(unittest.TestCase):
    def test_status_reply_carries_the_host_load(self):
        with tempfile.TemporaryDirectory() as folder:
            detached = Path(folder) / 'jobs' / 'J1.remote'
            detached.mkdir(parents=True)
            (detached / 'exit').write_text('0')
            with mock.patch.object(remote, 'BASE', folder):
                status = remote.detached_reply({'action': 'status', 'job': 'J1'})
        self.assertIsInstance(status['host_load1'], float)
        self.assertEqual(status['host_ncpu'], os.cpu_count())


if __name__ == '__main__':
    unittest.main()
