import contextlib
import fcntl
import io
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'router'))
import heavy
import ssh_transport as transport


class Transport(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        folder = stack.enter_context(tempfile.TemporaryDirectory())
        stack.enter_context(mock.patch.object(transport, 'ROOT', folder))
        stack.enter_context(mock.patch.object(transport, 'SYSTEMD_RUN', '/nonexistent/systemd-run'))
        stack.enter_context(mock.patch.dict(transport.HEALTHY_MASTERS, clear=True))
        stack.enter_context(mock.patch.object(transport.time, 'monotonic', lambda: self.now))
        stack.enter_context(mock.patch.object(transport.time, 'time', lambda: self.now))
        stack.enter_context(mock.patch.object(transport.subprocess, 'run', side_effect=self.ssh_control))
        self.now = 100
        self.control, _ = transport.paths('fixture', [], None)
        self.masters = {}
        self.addCleanup(self.stop_all_masters)
        self.master_up(101)
        self.check_s = .01
        self.stop_timeout = False
        self.reachable = True
        self.actions = []
        self.session_rc = 0
        self.session_timeout = False
        self.backend = heavy.SSHBackend('fixture', {}, {})
        self.backend.ssh_options = lambda: []

    def master_up(self, label, argv=None):
        listener = socket.socket(socket.AF_UNIX)
        listener.bind(self.control)
        listener.listen()
        cmd = argv or ['sleep', '60']
        self.masters[label] = (subprocess.Popen(cmd), listener)
        self.pid = label

    def master_down(self, keep_socket=False):
        process, listener = self.masters.pop(self.pid)
        process.kill()
        process.wait()
        listener.close()
        if not keep_socket:
            os.unlink(self.control)
        self.pid = None

    def stop_all_masters(self):
        for process, listener in list(self.masters.values()):
            process.kill()
            process.wait()
            listener.close()
        self.masters.clear()
        self.pid = None
        if os.path.lexists(self.control):
            os.unlink(self.control)

    def ssh_control(self, command, **kwargs):
        if '-O' in command:
            action = command[command.index('-O') + 1]
        else:
            self.assertIn('-M', command)
            action = 'start'
        self.actions.append(action)
        if action == 'check':
            self.now += min(self.check_s, kwargs['timeout'])
            if self.check_s > kwargs['timeout']:
                raise subprocess.TimeoutExpired(command, kwargs['timeout'])
            if self.pid is None or not os.path.lexists(self.control):
                return subprocess.CompletedProcess(command, 255, '', '')
            return subprocess.CompletedProcess(command, 0, '', f'Master running (pid={self.masters[self.pid][0].pid})')
        if action == 'stop':
            if self.stop_timeout:
                self.now += kwargs['timeout']
                raise subprocess.TimeoutExpired(command, kwargs['timeout'])
            self.master_down()
            return subprocess.CompletedProcess(command, 0)
        if self.reachable:
            self.master_up(102)
        self.check_s = .01
        return subprocess.CompletedProcess(command, 0 if self.reachable else 255, b'',
                                           b'' if self.reachable else b'No route to host\n')

    def ssh_session(self, command, **kwargs):
        self.assertEqual(command[0], transport.SSH)
        self.assertEqual(command[-2:], ['fixture', 'fixture-command'])
        self.actions.append(('session', self.pid))
        if self.pid is None or not os.path.lexists(self.control):
            log = command[command.index('-E') + 1]
            Path(log).write_text('Control socket connect(x): No such file or directory\r\n')
            return subprocess.CompletedProcess(command, 255, b'', b'')
        if self.session_timeout:
            raise subprocess.TimeoutExpired(command, kwargs['timeout'], b'partial', b'timeout detail\n')
        return subprocess.CompletedProcess(command, self.session_rc, kwargs['input'] or b'ok', b'')

    def call(self, **kwargs):
        with mock.patch.object(heavy, 'run_capture', side_effect=self.ssh_session):
            return self.backend._ssh('fixture-command', **kwargs)

    def test_slow_master_drains_and_the_command_uses_a_fresh_master(self):
        self.check_s = .51
        self.assertEqual(self.call(input='λ').stdout, 'λ')
        self.assertEqual(self.call().returncode, 0)
        self.assertEqual(self.actions, ['check', 'stop', 'start', 'check', ('session', 102), ('session', 102)])

    def test_prolonged_check_timeout_can_recycle_the_master(self):
        self.check_s = 4
        self.assertEqual(self.call().returncode, 0)
        self.assertEqual(self.actions, ['check', 'stop', 'start', 'check', ('session', 102)])

    def test_nine_operations_use_one_check_and_ttl_expiry_checks_again(self):
        for _ in range(9):
            self.assertEqual(self.call().stdout, 'ok')
        self.assertEqual(self.actions, ['check'] + [('session', 101)] * 9)
        self.now += 21
        self.assertEqual(self.call().returncode, 0)
        self.assertEqual(self.actions[-2:], ['check', ('session', 101)])

    def test_transport_failure_invalidates_cache_but_remote_exit_does_not(self):
        self.assertEqual(self.call().returncode, 0)
        self.session_rc = 1
        self.assertEqual(self.call().returncode, 1)
        self.session_rc = 255
        self.assertEqual(self.call().returncode, 255)
        self.session_rc = 0
        self.assertEqual(self.call().returncode, 0)
        self.assertEqual(self.actions, ['check', ('session', 101), ('session', 101),
                                        ('session', 101), 'check', ('session', 101)])

    def test_timeout_keeps_partial_output_and_invalidates_cache(self):
        self.session_timeout = True
        result = self.call()
        self.assertEqual(result.returncode, 255)
        self.assertEqual(result.stdout, 'partial')
        self.assertIn('timeout detail\nssh connection timed out', result.stderr)
        self.session_timeout = False
        self.assertEqual(self.call().returncode, 0)
        self.assertEqual(self.actions, ['check', ('session', 101), 'check', ('session', 101)])

    def test_slot_wait_fits_inside_the_operation_deadline(self):
        _, prefix = transport.paths('fixture', [], None)
        self.backend.cfg['ssh_transport'] = {'max_sessions': 1}
        with open(prefix + '.session.0', 'a') as occupied:
            fcntl.flock(occupied, fcntl.LOCK_EX)
            with mock.patch.object(transport.time, 'sleep', side_effect=self.advance):
                result = self.call(timeout=1.2)
        self.assertEqual(result.returncode, 255)
        self.assertIn('ssh local_wait timed out', result.stderr)
        self.assertEqual(self.actions, [])
        self.assertAlmostEqual(self.now, 100.2)

    def advance(self, seconds):
        self.now += seconds

    def test_cooldown_blocks_another_recycle_until_it_expires(self):
        self.check_s = .6
        self.assertEqual(self.call().returncode, 0)
        self.now += 21
        self.check_s = .6
        self.assertEqual(self.call().returncode, 0)
        self.assertEqual(self.actions.count('stop'), 1)
        self.now += 10
        self.assertEqual(self.call().returncode, 0)
        self.assertEqual(self.actions.count('stop'), 2)

    def test_unreachable_host_recycles_once_then_circuit_opens(self):
        self.check_s = .6
        self.reachable = False
        for _ in range(6):
            result = self.call()
            self.assertEqual(result.returncode, 255)
            self.assertIn('ssh transport unavailable', result.stderr)
        self.assertEqual(self.actions, ['check', 'stop', 'start', 'check', 'start', 'check', 'start'])

    def test_a_cached_master_that_crashed_is_not_reused(self):
        self.assertEqual(self.call().returncode, 0)
        transport.save_state(self.control + '.reset', {'time': self.now})
        self.master_down(keep_socket=True)
        self.assertEqual(self.call().returncode, 0)
        self.assertEqual(self.actions, ['check', ('session', 101), 'check', 'start', 'check', ('session', 102)])

    def test_a_cached_master_whose_socket_is_gone_is_not_reused(self):
        self.assertEqual(self.call().returncode, 0)
        transport.save_state(self.control + '.reset', {'time': self.now})
        os.unlink(self.control)
        self.assertEqual(self.call().returncode, 0)
        self.assertEqual(self.actions, ['check', ('session', 101), 'check', 'start', 'check', ('session', 102)])

    def test_a_master_started_here_is_cached_with_its_pid(self):
        self.check_s = .6
        self.assertEqual(self.call().returncode, 0)
        transport.save_state(self.control + '.reset', {'time': self.now})
        self.master_down(keep_socket=True)
        self.assertEqual(self.call().returncode, 0)
        self.assertEqual(self.actions, ['check', 'stop', 'start', 'check', ('session', 102),
                                        'check', 'start', 'check', ('session', 102)])

    def test_threshold_can_be_configured(self):
        self.backend.cfg['ssh_transport'] = {'master_slow_check_s': .8}
        self.check_s = .6
        self.assertEqual(self.call().returncode, 0)
        self.assertEqual(self.actions, ['check', ('session', 101)])

    def _master_argv(self, control=None, include_m=True):
        cmd = [sys.executable, '-c', 'import time; time.sleep(60)', '-o', 'ControlPath=' + (control or self.control)]
        if include_m:
            cmd.append('-M')
        return cmd

    def _events(self):
        path = Path(transport.ROOT) / 'events.jsonl'
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    @contextlib.contextmanager
    def _linux_frozen(self, proc, argv, frozen=True):
        with contextlib.ExitStack() as stack:
            if sys.platform.startswith('linux'):
                stack.enter_context(mock.patch.object(transport, '_cgroup_frozen', return_value=frozen))
            else:
                stack.enter_context(mock.patch.object(transport.sys, 'platform', 'linux'))
                stack.enter_context(mock.patch.object(
                    transport, 'process_info',
                    side_effect=lambda p: {'pid': p, 'start': '12345', 'frozen': frozen, 'argv': argv} if p == proc.pid else None))
            yield

    def test_hung_frozen_master_is_killed_and_replaced_with_event_log(self):
        self.master_down()
        argv = self._master_argv()
        self.master_up(101, argv=argv)
        proc = self.masters[101][0]
        with self._linux_frozen(proc, argv, frozen=True):
            self.assertEqual(self.call().returncode, 0)
            self.now += 21
            self.check_s = 4
            self.stop_timeout = True
            with mock.patch.object(transport.sys, 'platform', 'darwin'):
                self.assertFalse(transport.evict_master('fixture', self.control))
            result = self.call()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(proc.wait(timeout=3), -signal.SIGKILL)
        events = [row for row in self._events() if row['event'] == 'evict']
        self.assertEqual(len(events), 1)
        self.assertEqual((events[0]['action'], events[0]['why'], events[0]['master_pid']),
                         ('kill', 'frozen', proc.pid))

    def test_hung_living_or_sigstopped_master_is_not_killed_or_unlinked(self):
        for label, send_stop in (('running', False), ('sigstop', True)):
            with self.subTest(label=label):
                self.stop_all_masters()
                self.master_up(101, argv=self._master_argv())
                proc = self.masters[101][0]
                self.now += 60
                self.check_s = .01
                self.stop_timeout = False
                self.assertEqual(self.call().returncode, 0)
                if send_stop:
                    os.kill(proc.pid, signal.SIGSTOP)
                self.now += 21
                self.check_s = 4
                self.stop_timeout = True
                try:
                    result = self.call()
                    self.assertEqual(result.returncode, 255)
                    self.assertIn('ssh transport unavailable', result.stderr)
                    self.assertIsNone(proc.poll(), f'{label} master must never be killed')
                    self.assertTrue(os.path.lexists(self.control), f'{label} socket must never be unlinked')
                    self.assertEqual([row for row in self._events() if row['event'] == 'evict'], [])
                finally:
                    if send_stop and proc.poll() is None:
                        os.kill(proc.pid, signal.SIGCONT)

    def test_session_pooled_or_reused_pid_is_never_killed_or_unlinked(self):
        cases = [
            ('session-without-M', self._master_argv(include_m=False), None),
            ('pooled-socket', self._master_argv(control=self.control + '-1'), None),
            ('wrong-start-time', self._master_argv(), 'wrong-start'),
        ]
        for label, argv, override_start in cases:
            with self.subTest(label=label):
                self.stop_all_masters()
                self.master_up(101, argv=argv)
                proc = self.masters[101][0]
                self.now += 60
                self.check_s = .01
                self.stop_timeout = False
                self.assertEqual(self.call().returncode, 0)
                if override_start is not None:
                    transport.save_state(self.control + '.master', {'pid': proc.pid, 'start': override_start})
                self.now += 21
                self.check_s = 4
                self.stop_timeout = True
                with mock.patch.object(transport, '_cgroup_frozen', return_value=True):
                    result = self.call()
                self.assertEqual(result.returncode, 255)
                self.assertIsNone(proc.poll(), f'{label} must not be killed')
                self.assertTrue(os.path.lexists(self.control), f'{label} socket must not be unlinked')

    def test_short_caller_deadline_never_shortens_stop_or_evicts(self):
        self.master_down()
        self.master_up(101, argv=self._master_argv())
        proc = self.masters[101][0]
        self.assertEqual(self.call().returncode, 0)
        self.now += 21
        self.check_s = 4
        self.stop_timeout = True
        with mock.patch.object(transport, '_cgroup_frozen', return_value=True):
            result = self.call(timeout=4.5)
        self.assertEqual(result.returncode, 255)
        self.assertEqual(self.actions[-1], 'check', 'must not run a shortened stop when < 3 s remain')
        self.assertIsNone(proc.poll(), 'must not kill on a shortened deadline')
        self.assertTrue(os.path.lexists(self.control))

    def test_cgroup_frozen_checks_own_and_parent_cgroups(self):
        with tempfile.TemporaryDirectory() as fake_root:
            parent = Path(fake_root) / 'user.slice' / 'agent-run.slice'
            child = parent / 'job.scope'
            child.mkdir(parents=True)
            (parent / 'cgroup.events').write_text('populated 1\nfrozen 0\n')
            (child / 'cgroup.events').write_text('populated 1\nfrozen 0\n')
            real_join = os.path.join
            def patched_join(base, *parts):
                return real_join(fake_root, *parts) if base == '/sys/fs/cgroup' else real_join(base, *parts)
            with mock.patch.object(transport.os.path, 'join', side_effect=patched_join):
                self.assertFalse(transport._cgroup_frozen('/user.slice/agent-run.slice/job.scope'))
                (parent / 'cgroup.events').write_text('populated 1\nfrozen 1\n')
                self.assertTrue(transport._cgroup_frozen('/user.slice/agent-run.slice/job.scope'))
                (parent / 'cgroup.events').write_text('populated 1\nfrozen 0\n')
                (child / 'cgroup.events').write_text('populated 1\nfrozen 1\n')
                self.assertTrue(transport._cgroup_frozen('/user.slice/agent-run.slice/job.scope'))

    def test_master_scope_prefix_checks_systemd_private_and_bus(self):
        cmd = [sys.executable, '-o', 'ControlPath=' + self.control, '-M', '-N', '-f', 'fixture']
        with mock.patch.object(transport, 'SYSTEMD_RUN', '/usr/bin/systemd-run'):
            with mock.patch.object(transport.sys, 'platform', 'darwin'):
                self.assertEqual(transport.master_scope_prefix(cmd, self.control), [])
            with mock.patch.object(transport.sys, 'platform', 'linux'), \
                 mock.patch.dict(os.environ, {}, clear=True):
                self.assertEqual(transport.master_scope_prefix(cmd, self.control), [])
            with tempfile.TemporaryDirectory() as rt:
                private = Path(rt) / 'systemd' / 'private'
                private.parent.mkdir(parents=True)
                private.write_text('')
                with mock.patch.object(transport.sys, 'platform', 'linux'), \
                     mock.patch.object(transport.os.path, 'exists',
                                       side_effect=lambda p: p in (cmd[0], '/usr/bin/systemd-run', str(private))), \
                     mock.patch.dict(os.environ, {'XDG_RUNTIME_DIR': rt}, clear=True):
                    prefix = transport.master_scope_prefix(cmd, self.control)
                    self.assertEqual(prefix[:6], ['/usr/bin/systemd-run', '--user', '--scope', '--collect', '--quiet',
                                                  '--slice=' + transport.MASTER_SLICE])
                    self.assertEqual(prefix[-1], '--')


class ScopeStart(unittest.TestCase):
    """Real-process tests for systemd-run timeout, arbitrary error fallback, and no late second master."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.dir = Path(folder.name)
        self.root = self.dir / 'state'
        self.root.mkdir()
        self.control = str(self.root / 'cm-test')
        self.starts = self.dir / 'starts.log'
        self.fake_ssh = self.dir / 'fake-ssh'
        self.fake_ssh.write_text(
            '#!/bin/sh\n'
            'echo "$$" >> "$STARTS_LOG"\n'
            'if [ -n "$SSH_FAIL_MSG" ]; then\n'
            '  echo "$SSH_FAIL_MSG" >&2\n'
            '  exit 255\n'
            'fi\n'
            'if [ -n "$SCOPE_ONLY_DAEMON_FAIL" ] && [ -n "$IN_FAKE_SCOPE" ]; then\n'
            '  echo "daemon() failed: Resource temporarily unavailable" >&2\n'
            '  exit 255\n'
            'fi\n'
            'exit 0\n')
        self.fake_ssh.chmod(0o755)
        self.fake_systemd = self.dir / 'fake-systemd-run'
        self.fake_systemd.write_text(
            '#!/bin/sh\n'
            'while [ "$1" != "--" ] && [ $# -gt 0 ]; do shift; done\n'
            '[ "$1" = "--" ] && shift\n'
            'if [ -n "$SYSTEMD_SLEEP" ]; then\n'
            '  sleep "$SYSTEMD_SLEEP"\n'
            'fi\n'
            'if [ -n "$SYSTEMD_ERR" ]; then\n'
            '  echo "$SYSTEMD_ERR" >&2\n'
            '  exit 1\n'
            'fi\n'
            'IN_FAKE_SCOPE=1 exec "$@"\n')
        self.fake_systemd.chmod(0o755)
        for patcher in (
            mock.patch.object(transport, 'ROOT', str(self.root)),
            mock.patch.object(transport, 'SYSTEMD_RUN', str(self.fake_systemd)),
            mock.patch.object(transport.sys, 'platform', 'linux'),
            mock.patch.dict(os.environ, {'DBUS_SESSION_BUS_ADDRESS': 'unix:path=/tmp/fake',
                                         'STARTS_LOG': str(self.starts)}),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def _events(self):
        path = self.root / 'events.jsonl'
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def test_scope_timeout_kills_late_systemd_run_and_starts_only_one_master(self):
        stderr = io.TextIOWrapper(io.BytesIO(), encoding='utf-8', write_through=True)
        began = time.monotonic()
        with mock.patch.object(transport, 'MASTER_SCOPE_START_TIMEOUT_S', 0.4), \
             mock.patch.dict(os.environ, {'SYSTEMD_SLEEP': '1.2'}):
            ok = transport.start_master([str(self.fake_ssh)], 'fixture', None, stderr, control=self.control)
        took = time.monotonic() - began
        self.assertTrue(ok)
        self.assertLess(took, 1.0)
        time.sleep(1.0)
        self.assertEqual(len(self.starts.read_text().splitlines()), 1, 'late systemd-run must not start a second master')
        events = [row for row in self._events() if row['event'] == 'scope_fallback']
        self.assertEqual(len(events), 1)
        self.assertIn('timed out', events[0]['detail'])

    def test_scope_arbitrary_error_and_daemon_limit_fall_back_but_ssh_error_does_not(self):
        stderr = io.TextIOWrapper(io.BytesIO(), encoding='utf-8', write_through=True)
        with mock.patch.dict(os.environ, {'SYSTEMD_ERR': 'custom unexpected manager fault'}):
            self.assertTrue(transport.start_master([str(self.fake_ssh)], 'fixture', None, stderr, control=self.control))
        events = [row for row in self._events() if row['event'] == 'scope_fallback']
        self.assertEqual(len(events), 1)
        self.assertIn('custom unexpected manager fault', events[0]['detail'])
        self.assertEqual(len(self.starts.read_text().splitlines()), 1)

        self.starts.write_text('')
        with mock.patch.dict(os.environ, {'SCOPE_ONLY_DAEMON_FAIL': '1'}):
            self.assertTrue(transport.start_master([str(self.fake_ssh)], 'fixture', None, stderr, control=self.control))
        events = [row for row in self._events() if row['event'] == 'scope_fallback']
        self.assertEqual(len(events), 2)
        self.assertIn('daemon() failed', events[1]['detail'])
        self.assertEqual(len(self.starts.read_text().splitlines()), 2)

        self.starts.write_text('')
        err_buf = io.BytesIO()
        stderr2 = io.TextIOWrapper(err_buf, encoding='utf-8', write_through=True)
        with mock.patch.dict(os.environ, {'SSH_FAIL_MSG': 'No route to host'}):
            self.assertFalse(transport.start_master([str(self.fake_ssh)], 'fixture', None, stderr2, control=self.control))
        self.assertIn(b'No route to host', err_buf.getvalue())
        self.assertEqual(len(self.starts.read_text().splitlines()), 1, 'real ssh error must not retry')
        self.assertEqual(len([row for row in self._events() if row['event'] == 'scope_fallback']), 2)


class LaneBreaker(unittest.TestCase):
    """main() with operation_timeout_s: its timeouts must count on the lane it names only."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        fake = self.fake = Path(folder.name) / 'hanging-ssh'
        fake.write_text('#!/bin/sh\n'
                        'case " $* " in\n'
                        '  *" -O check "*) echo "Master running (pid=4242)" >&2; exit 0;;\n'
                        '  *" -M "*|*" -O "*) exit 0;;\n'
                        'esac\n'
                        'kill -ALRM $PPID\n'
                        'exec sleep 30\n')
        fake.chmod(0o755)
        root = Path(folder.name) / 'state'
        for patcher in (mock.patch.object(transport, 'SSH', str(fake)), mock.patch.object(transport, 'ROOT', str(root)),
                        mock.patch.dict(transport.HEALTHY_MASTERS, clear=True)):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.addCleanup(signal.signal, signal.SIGALRM, signal.getsignal(signal.SIGALRM))

    def test_probe_timeouts_leave_the_default_lane_open(self):
        options = ['-o', 'BatchMode=yes']
        settings = {'lane': 'probe', 'operation_timeout_s': 30, 'failure_limit': 3, 'master_slow_check_s': 30}
        argv = ['ssh_transport.py', 'fixture', json.dumps(options), json.dumps(settings), '--', 'fixture', 'true']
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual([transport.main(argv) for _ in range(3)], [255, 255, 255])
        _, default = transport.paths('fixture', options, None)
        self.assertEqual(transport.read_state(default), {})
        self.assertFalse(transport.is_open('fixture', options, None))
        self.assertTrue(transport.is_open('fixture', options, 'probe'))

    def test_a_timeout_during_the_new_master_check_ends_the_operation(self):
        self.fake.write_text('#!/bin/sh\n'
                             'case " $* " in\n'
                             '  *" -O check "*) [ -e "$0.up" ] && exec sleep 30; exit 255;;\n'
                             '  *" -M "*) : > "$0.up"; exit 0;;\n'
                             'esac\n'
                             'exec sleep 30\n')
        settings = {'lane': 'probe', 'operation_timeout_s': .3}
        argv = ['ssh_transport.py', 'fixture', '[]', json.dumps(settings), '--', 'fixture', 'true']
        started = time.monotonic()
        with contextlib.redirect_stderr(io.StringIO()) as stderr:
            self.assertEqual(transport.main(argv), 255)
        self.assertLess(time.monotonic() - started, 10)
        self.assertIn('timed out', stderr.getvalue())

    def test_start_master_detaches_proxy_command_from_caller_process_group(self):
        """ProxyJump children forked by ssh -M -N -f must not stay in the heavy process group."""
        with tempfile.TemporaryDirectory() as folder:
            record = Path(folder) / 'proxy.json'
            fake_ssh = Path(folder) / 'fake-ssh'
            fake_ssh.write_text(
                '#!/usr/bin/python3\n'
                'import json, os, subprocess, sys\n'
                'child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"],\n'
                '                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,\n'
                '                         stderr=subprocess.DEVNULL)\n'
                'with open(os.environ["PROXY_RECORD"], "w") as out:\n'
                '    json.dump({"pid": child.pid, "pgid": os.getpgid(child.pid)}, out)\n'
                'sys.exit(0)\n')
            fake_ssh.chmod(0o755)
            driver = (
                'import io, os, sys; sys.path.insert(0, sys.argv[1]); import ssh_transport\n'
                'ok = ssh_transport.start_master([sys.argv[2]], "fixture", None,\n'
                '                                io.TextIOWrapper(io.BytesIO(), write_through=True))\n'
                'sys.exit(0 if ok else 1)\n')
            env = dict(os.environ, PROXY_RECORD=str(record))
            heavy_proc = subprocess.Popen(
                [sys.executable, '-B', '-c', driver, str(Path(__file__).resolve().parents[1] / 'router'), str(fake_ssh)],
                env=env, start_new_session=True)
            self.assertEqual(heavy_proc.wait(timeout=10), 0)
            info = json.loads(record.read_text())
            def _reap(pid=info['pid']):
                with contextlib.suppress(ProcessLookupError):
                    os.kill(pid, signal.SIGKILL)
            self.addCleanup(_reap)
            self.assertNotEqual(info['pgid'], heavy_proc.pid)
            with self.assertRaises(ProcessLookupError):
                os.killpg(heavy_proc.pid, 0)


if __name__ == '__main__':
    unittest.main()
