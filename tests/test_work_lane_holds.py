"""Many work-lane jobs of one caller on one host: held replies, a caller signal, and the OpenSSH session limit."""
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import fast_tools  # noqa: E402
from test_remote_protocol import LoopbackBackend, heavy  # noqa: E402

fast_tools.install()


class TransportLoopback(LoopbackBackend):
    def _ssh(self, cmd, timeout=20, mux=True, lane=None, **kwargs):
        return heavy.SSHBackend._ssh(self, cmd, timeout=timeout, mux=mux, lane=lane, **kwargs)

    def ssh_options(self):
        return []


def load_runner(path, base):
    with mock.patch.dict(os.environ, {'CR_REMOTE_BASE': str(base)}):
        spec = importlib.util.spec_from_file_location('work_lane_cr_remote', str(path))
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    module.ensure_dirs()
    return module


class WorkLaneHolds(unittest.TestCase):
    """Work-lane jobs of one caller on one host go through the real ssh_transport session slots; only the ssh client
    and its master are local stand-ins, and the sessions are counted per master."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.home = Path(folder.name)
        self.warnings, self.open, self.peak = [], {}, {}
        self.count_lock, self.held, self.most_held = threading.Lock(), set(), 0     # held: jobs in a held exchange
        self.jobs, self.settled = 0, threading.Event()
        self.signalled, self.cancel_arrived, self.held_at_cancel = threading.Event(), threading.Event(), []
        main, real_signal = threading.main_thread(), signal.signal

        def ssh(args, timeout=None, input=None, text=False, env=None, **_):
            control = next((arg for arg in args if arg.startswith('ControlPath=')), 'direct')
            detached = args[-1].endswith(' detached')
            request = json.loads(input) if detached else {}
            cancel = request.get('action') == 'cancel'
            held = 'wait_s' in request and (request.get('job') or request['header']['job_id'])
            with self.count_lock:
                self.open[control] = self.open.get(control, 0) + 1
                self.peak[control] = max(self.peak.get(control, 0), self.open[control])
                if cancel:
                    self.held_at_cancel.append(set(self.held))
                    self.cancel_arrived.set()
                if held:
                    self.held.add(held)
                    self.most_held = max(self.most_held, len(self.held))
                    if self.most_held == self.jobs:
                        self.settled.set()
            try:
                if detached:
                    reply = self.runner.held_reply(
                        request, self.runner.detached_reply, self.runner.detached_dir, self.runner.BASE)
                    return subprocess.CompletedProcess(args, 0, json.dumps(reply).encode() + b'\n', b'')
                return subprocess.run(['/bin/sh', '-c', args[-1]], cwd=self.home, input=input, capture_output=True,
                                      timeout=timeout)
            finally:
                with self.count_lock:
                    late = held and self.signalled.is_set()
                    if not late:
                        self.end_session(control, held)
                if late:        # a hold that ends by itself after the signal keeps its session until the cancel is here
                    self.cancel_arrived.wait(10)
                    with self.count_lock:
                        self.end_session(control, held)

        def handler(signum, action):
            return real_signal(signum, action) if threading.current_thread() is main else signal.SIG_DFL
        for patch in (mock.patch.dict(os.environ, {'CR_REMOTE_BASE': str(self.home / 'data')}),
                      mock.patch.object(heavy.ssh_transport, 'ROOT', str(self.home / 'transport')),
                      mock.patch.object(heavy.ssh_transport, 'master', return_value=1),
                      mock.patch.object(heavy, 'run_capture', side_effect=ssh),
                      mock.patch.object(signal, 'signal', side_effect=handler),
                      mock.patch.object(heavy, 'queue_note'),
                      mock.patch.object(heavy, 'caller_end_receipt', return_value={}),
                      mock.patch.object(heavy, 'warn', side_effect=self.warnings.append)):
            patch.start()
            self.addCleanup(patch.stop)
        be = self.backend()
        self.assertTrue(be.push_runner())
        self.runner = load_runner(self.home / be.runner_path, self.home / 'data')
        supervisors = []

        def track_popen(*args, **kwargs):
            proc = subprocess.Popen(*args, **kwargs)
            supervisors.append(proc)
            return proc

        self.runner.subprocess = types.SimpleNamespace(**{**vars(subprocess), 'Popen': track_popen})

        def reap():
            for proc in supervisors:
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)

        self.addCleanup(reap)
        node_bin = self.home / 'data' / 'node' / 'v22.23.4' / 'bin'
        node_bin.mkdir(parents=True, exist_ok=True)
        (node_bin / 'node').touch()

    def end_session(self, control, held):
        self.open[control] -= 1
        if held:
            self.held.discard(held)
            self.settled.set()

    def backend(self):
        backend = TransportLoopback(self.home, 'runtime', {"enabled": False, "floor_gb": 20},
                                    dict(mode="shadow", ignored="keep", git_state="off", runtime_stray_dirs=[".wrangler"]))
        backend.cfg['machines'] = {'fixture': {'platform': 'linux' if sys.platform.startswith('linux') else 'darwin'}}
        return backend

    def backends(self, count):
        """Built on this thread: a backend patches module globals while it computes its runner digest."""
        return [self.backend() for _ in range(count)]

    def run_job(self, backend, job, code):
        header = {'job_id': job, 'wt_name': 'w-' + job[-4:], 'rel_cwd': '.', 'default_node': '22.23.4',
                  'no_install': True, 'cpus': 1, 'queue_lane': 'work', 'argv': [sys.executable, '-c', code]}
        return backend.run(header, b'')

    def wait_for(self, paths, seconds):
        deadline = time.monotonic() + seconds
        while not all(path.exists() for path in paths) and time.monotonic() < deadline:
            time.sleep(0.05)
        return all(path.exists() for path in paths)

    def held_job(self, ready, release):
        """A job that writes `ready` and exits 0 after `release`; it also ends when the test folder is gone."""
        return ('import pathlib, time\nready = pathlib.Path(%r)\nready.touch()\n'
                'while ready.exists() and not pathlib.Path(%r).exists():\n    time.sleep(0.05)' % (str(ready), str(release)))

    def test_a_signal_cancels_a_work_job_while_three_others_hold_on_its_host(self):
        ready, release = self.home / 'ready', self.home / 'release'
        ready.mkdir()
        holders = ['20261209000000-bb%02d' % i for i in range(3)]
        with ThreadPoolExecutor(3) as pool:
            others = [pool.submit(self.run_job, backend, job, self.held_job(ready / job, release))
                      for job, backend in zip(holders, self.backends(3))]
            try:
                self.assertTrue(self.wait_for([ready / job for job in holders], 30), 'the three holders started')
                for attempt in range(3):
                    with self.subTest(attempt=attempt):
                        job = '20261209000000-cc%02d' % attempt
                        started = ready / job
                        self.warnings.clear()
                        self.signalled.clear()
                        self.cancel_arrived.clear()
                        self.held_at_cancel.clear()

                        def cancel():
                            deadline = time.monotonic() + 30
                            while not self.signalled.is_set() and time.monotonic() < deadline:
                                with self.count_lock:
                                    if started.exists() and self.held >= {job, *holders}:
                                        self.signalled.set()
                                time.sleep(0.01)
                            if self.signalled.is_set():
                                os.kill(os.getpid(), signal.SIGTERM)
                        sender = threading.Thread(target=cancel)
                        sender.start()
                        rc = self.run_job(self.backend(), job,
                                          'import pathlib, time; pathlib.Path(%r).touch(); time.sleep(60)' % str(started))
                        sender.join()
                        self.assertTrue(self.signalled.is_set(), 'the job and the three holders held when the signal went')
                        self.assertEqual(rc, 128 + signal.SIGTERM)
                        self.assertTrue(self.held_at_cancel and self.held_at_cancel[0] >= {job, *holders},
                                        'the cancel went out while all four holds were open')
                        self.assertEqual(self.warnings, [], 'the cancel got its reply')
                        exit_file = self.home / 'data' / 'jobs' / (job + '.remote') / 'exit'
                        self.assertTrue(self.wait_for([exit_file], 10), 'the cancel ended the remote job')
                        self.assertNotEqual(int(exit_file.read_text()), 0)
            finally:
                release.touch()
            self.assertEqual([other.result() for other in others], [0, 0, 0])

    def test_six_and_eleven_work_jobs_on_one_host_all_start_at_once(self):
        for count in (6, 11):
            with self.subTest(jobs=count):
                folder = self.home / ('barrier-%d' % count)
                folder.mkdir()
                release = folder / 'release'
                self.peak.clear()
                self.most_held, self.jobs = 0, count
                self.settled.clear()
                with ThreadPoolExecutor(count) as pool:
                    jobs = [pool.submit(self.run_job, backend, '20261209000001-d%d%02d' % (count % 10, i),
                                        self.held_job(folder / ('ready-%02d' % i), release))
                            for i, backend in enumerate(self.backends(count))]
                    for job in jobs:
                        job.add_done_callback(lambda _: self.settled.set())
                    try:
                        self.assertTrue(self.settled.wait(30), 'no session or job finished')
                        most_held = self.most_held
                        self.assertTrue(self.wait_for([folder / ('ready-%02d' % i) for i in range(count)], 8))
                    finally:
                        release.touch()
                    codes = [job.result() for job in jobs]
                self.assertEqual(most_held, count, 'every job had its session while the others held theirs')
                self.assertEqual(codes, [0] * count)
                self.assertNotIn('direct', self.peak)
                self.assertLessEqual(max(self.peak.values()), heavy.ssh_transport.SESSIONS_PER_CONNECTION,
                                     'every master stays below the OpenSSH MaxSessions default of 10')
                self.assertEqual(self.warnings, [])


if __name__ == "__main__":
    unittest.main()
