"""deploy.py --hosts is one transaction over the fleet: a failure on any host leaves every node on the commit it ran
before the command. The fleet behind ssh is a model with scripted faults; main(), the pointer flips and the remote
command strings are the real code.
"""
import importlib.util
import io
import json
import os
import re
import subprocess
import sys
import tarfile
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('deploy_fleet_tests', ROOT / 'deploy.py')
deploy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deploy)

A, B, C = 'a' * 40, 'b' * 40, 'c' * 40
OUTCOMES = {
    'status': ['ok', 'unreachable'],
    'ship': ['ok', 'fail_after_read', 'fail_early', 'timeout'],
    'switch': ['ok', 'fail_clean', 'shim5', 'hup_after_flip', 'timeout_switched', 'timeout_unswitched'],
    'rollback': ['ok', 'fail', 'timeout', 'shim5'],
    'controller_rollback': ['ok', 'fail', 'shim5'],
}
SWITCH_EXIT = {'ok': 0, 'fail_clean': 1, 'shim5': 5, 'hup_after_flip': 255}
BASH_ENV = {'PATH': '/usr/bin:/bin'}
REAL_POPEN = subprocess.Popen


class Producer:
    """`git archive` of a commit that exists only in the model."""
    code = 0

    def __init__(self, *args, **kwargs):
        self.stdout = open(os.devnull, 'rb')

    def wait(self):
        return Producer.code


def completed(argv, code=0, out='', err=''):
    return subprocess.CompletedProcess(argv, code, out, err)


def scripted(faults):
    """-> pick(kind, node): the outcomes listed for (kind, node) in order, then 'ok'."""
    left = {key: list(value) for key, value in faults.items()}
    return lambda kind, node: left[kind, node].pop(0) if left.get((kind, node)) else 'ok'


class Run:
    """One `deploy.py --hosts` against the model. `remote` and the controller pointers outlive the run, so a second
    Run on the same `base` is a retry."""

    def __init__(self, base, names, commit, pick, remote, full_hash=lambda c: '0' * 64, controller_shim=False):
        self.names, self.commit, self.pick, self.remote = names, commit, pick, remote
        self.controller_shim = controller_shim
        self.calls, self.commands, self.timeouts, self.error, self.code = [], [], [], None, None
        self.start = dict({name: remote[name]['current'] for name in names}, controller=deploy.current_commit(base))
        hosts_file = base / 'system.json'
        hosts_file.write_text(json.dumps({'primary': {'host': 'controller', 'ssh': 'controller', 'hostnames': []},
                                          'hosts': {name: {'deploy': True, 'ssh': name} for name in names}}))

        def with_runner(name):
            real = getattr(deploy, name, None)
            return mock.patch.object(deploy, name, create=True,
                                     new=lambda *args, **kwargs: real(*args, **dict(kwargs, runner=self.runner)))
        patches = [with_runner('sync_hosts'), with_runner('host_records'),
                   mock.patch.multiple(deploy, HOSTS_FILE=hosts_file, deploy=self.local_deploy,
                                       rollback=self.local_rollback, controller_refusal=lambda *a, **k: None,
                                       git=lambda *a: '', resolve=lambda ref: commit, full_hash=full_hash),
                   mock.patch.object(subprocess, 'Popen', Producer),
                   mock.patch.object(sys, 'argv', ['deploy.py', '--hosts', ','.join(names)]),
                   mock.patch('sys.stdout', io.StringIO()), mock.patch('sys.stderr', io.StringIO())]
        for patch in patches:
            patch.start()
        try:
            self.code = deploy.main()
        except BaseException as error:  # noqa: BLE001 - what __main__ would see
            self.error, self.code = error, getattr(error, 'exit_code', 1)
        finally:
            for patch in reversed(patches):
                patch.stop()
        self.final = dict({name: remote[name]['current'] for name in names}, controller=deploy.current_commit())

    def local_deploy(self, args, commit):
        current = deploy.current_commit()
        if current != commit:
            deploy.set_pointer('previous', current)
            deploy.set_pointer('current', commit)
        if self.controller_shim:
            raise deploy.ShimRefreshError('agent shim refresh failed after switch to ' + commit)
        return 0

    def local_rollback(self, target):
        outcome = self.pick('controller_rollback', 'controller')
        self.calls.append(('controller_rollback', 'controller', outcome))
        if outcome == 'fail':
            raise deploy.DeployError('rollback refused')
        current = deploy.current_commit()
        deploy.set_pointer('current', target or deploy.previous_commit())
        deploy.set_pointer('previous', current)
        if outcome == 'shim5':
            raise deploy.ShimRefreshError('agent shim refresh failed after switch to ' + target)
        return 0

    def runner(self, argv, **kwargs):
        name, command = argv[-2], argv[-1]
        host = self.remote[name]
        kind = ('switch' if '--receive' in command else 'rollback' if '--rollback' in command
                else 'ship' if 'tar -xf' in command else 'status')
        outcome = self.pick(kind, name)
        self.calls.append((kind, name, outcome))
        self.timeouts.append((kind, kwargs.get('timeout')))
        self.commands.append(command)
        if outcome == 'timeout':
            if kind == 'ship':
                host['incoming'].add(incoming_folder(command))
            raise subprocess.TimeoutExpired(argv, 600)
        if kind == 'status':
            return completed(argv, 0, 'current %s\nprevious \n' % (host['current'] or '')) if outcome == 'ok' \
                else completed(argv, 255, '', 'ssh: connect to host: timed out')
        if kind == 'ship':
            folder = incoming_folder(command)
            if folder in host['incoming'] or outcome == 'fail_early':
                Producer.code = -13
                return completed(argv, 1, b'', b'mkdir: cannot create directory: File exists')
            Producer.code = 0
            host['incoming'].add(folder)
            return completed(argv, 0 if outcome == 'ok' else 2, b'', b'tar: Unexpected EOF in archive')
        if kind == 'switch':
            if outcome != 'fail_clean' and outcome != 'timeout_unswitched' and host['current'] != self.commit:
                host['current'] = self.commit
            if outcome in ('ok', 'shim5'):
                host['incoming'].discard(incoming_folder(command))
            if outcome.startswith('timeout'):
                raise subprocess.TimeoutExpired(argv, 600)
            return completed(argv, SWITCH_EXIT[outcome], 'received\n', 'deploy: agent shim refresh failed after switch\n')
        target = command.split()[-1]
        if outcome == 'fail' or host['current'] == target:
            return completed(argv, 1, '', 'deploy: rollback refused')
        host['current'] = target
        if outcome == 'shim5':
            return completed(argv, 5, '', 'deploy: agent shim refresh failed after switch to ' + target)
        return completed(argv, 0)

    def faulted(self, kind, node):
        return any(call[:2] == (kind, node) and call[2] != 'ok' for call in self.calls)

    def violations(self):
        """The fleet invariants of one finished run. A node may be off its start commit after a failure only when
        its own rollback step failed, and then the error names it."""
        out = []
        failed = self.error is not None or self.code != 0
        message = str(self.error or '')
        if self.code == 0 and any(value != self.commit for value in self.final.values()):
            out.append('success is not fleet-wide')
        if self.code == deploy.ShimRefreshError.exit_code and any(v != self.commit for v in self.final.values()):
            out.append('exit 5 with a node off the new commit')
        if self.error is not None and not isinstance(self.error, deploy.DeployError):
            out.append('escaped as ' + type(self.error).__name__)
        for node, value in self.final.items():
            if value not in (self.start[node], self.commit):
                out.append(node + ' moved to a commit that is neither its start nor the new one')
            if not failed or self.code == deploy.ShimRefreshError.exit_code or value == self.start[node]:
                continue
            kind = 'controller_rollback' if node == 'controller' else 'rollback'
            if not self.faulted(kind, node):
                out.append(node + ' left on ' + value[:4] + ' although its rollback step never failed')
            elif 'NOT RESTORED' not in message or node not in message.split('NOT RESTORED', 1)[1]:
                out.append(node + ' left on ' + value[:4] + ' and the error does not name it')
        return out


def incoming_folder(command):
    return re.search(r"[^ ']*/incoming/[0-9a-f]{40}[.0-9a-f]*", command).group()


class Sandbox(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.base = self.root / 'base'
        self.base.mkdir()
        for patch in (mock.patch.object(deploy, 'BASE', self.base),
                      mock.patch.object(deploy, 'TRASH', self.root / 'trash')):
            patch.start()
            self.addCleanup(patch.stop)

    def fleet(self, names, start=A, controller=(A, C)):
        deploy.set_pointer('current', controller[0])
        deploy.set_pointer('previous', controller[1])
        return {name: {'current': start, 'incoming': set()} for name in names}

    def run_fleet(self, faults, names=('h1', 'h2'), commit=B, start=A, controller=(A, C), remote=None, **kwargs):
        remote = remote if remote is not None else self.fleet(names, start, controller)
        return Run(self.base, list(names), commit, scripted(faults), remote, **kwargs)


class OneFault(Sandbox):
    def assert_restored(self, run, text):
        self.assertIsInstance(run.error, deploy.DeployError, run.calls)
        self.assertRegex(str(run.error), text)
        self.assertEqual(run.final, run.start, run.calls)
        self.assertEqual(run.violations(), [])

    def test_ship_cut_by_sigpipe_on_host_2_rolls_host_1_back(self):
        run = self.run_fleet({('ship', 'h2'): ['fail_early']})
        self.assert_restored(run, 'ship on h2 failed.*rolled back: h1 -> aaaaaaaaaaaa.*this host rolled back too')
        undo, = [command for command in run.commands if '--rollback' in command]
        self.assertIn('releases/%s/deploy.py --rollback %s' % (B, A), undo)

    def test_ssh_drop_after_the_remote_flip_rolls_that_host_back(self):
        run = self.run_fleet({('switch', 'h1'): ['hup_after_flip']})
        self.assert_restored(run, 'switch on h1 failed.*rolled back: h1 -> aaaaaaaaaaaa')

    def test_switch_that_failed_before_the_flip_needs_no_rollback(self):
        run = self.run_fleet({('switch', 'h2'): ['fail_clean']})
        self.assert_restored(run, 'switch on h2 failed')
        self.assertNotIn('rollback', [call[0] for call in run.calls if call[1] == 'h2'])

    def test_unreadable_host_refuses_before_anything_switches(self):
        run = self.run_fleet({('status', 'h1'): ['unreachable']})
        self.assert_restored(run, 'cannot read the release of host h1')
        self.assertEqual([call[0] for call in run.calls], ['status'])

    def test_host_without_a_current_release_is_a_first_install_not_a_failed_read(self):
        run = self.run_fleet({}, names=('h1',), start=None)
        self.assertEqual((run.code, run.final), (0, {'h1': B, 'controller': B}))

    def test_shim_failure_finishes_the_fleet_then_exits_5(self):
        run = self.run_fleet({('switch', 'h1'): ['shim5']})
        self.assertIsInstance(run.error, deploy.ShimRefreshError)
        self.assertRegex(str(run.error), 'host h1: agent shim refresh failed')
        self.assertEqual(run.final, {'h1': B, 'h2': B, 'controller': B})

    def test_controller_shim_failure_still_finishes_the_fleet_then_exits_5(self):
        run = self.run_fleet({}, controller_shim=True)
        self.assertIsInstance(run.error, deploy.ShimRefreshError)
        self.assertEqual(run.final, {'h1': B, 'h2': B, 'controller': B})
        self.assertEqual(run.violations(), [])

    def test_release_hash_failure_switches_nothing(self):
        def broken(commit):
            raise subprocess.CalledProcessError(2, ['/usr/bin/tar'])
        run = self.run_fleet({}, full_hash=broken)
        self.assertIsNotNone(run.error)
        self.assertEqual(run.final, run.start, run.calls)

    def test_a_remote_switch_and_its_undo_have_time_to_drain_every_plug(self):
        plugs = len([folder for folder in (ROOT / 'plugs').iterdir() if (folder / 'units').is_dir()])
        need = deploy.FLEET.STEP_TIMEOUT + deploy.PLUGS.DRAIN_S * plugs
        run = self.run_fleet({('switch', 'h2'): ['fail_clean']})
        waits = {kind: timeout for kind, timeout in run.timeouts if kind in ('switch', 'rollback')}
        self.assertEqual(set(waits), {'switch', 'rollback'}, run.calls)
        for kind, timeout in waits.items():
            self.assertGreaterEqual(timeout, need, kind)

    def test_shim_failure_then_a_later_host_failure_rolls_everything_back(self):
        run = self.run_fleet({('switch', 'h1'): ['shim5'], ('switch', 'h2'): ['fail_clean']})
        self.assert_restored(run, 'switch on h2 failed.*rolled back: h1 -> aaaaaaaaaaaa')

    def test_same_commit_retry_never_moves_the_controller(self):
        run = self.run_fleet({('switch', 'h1'): ['fail_clean']}, commit=A)
        self.assert_restored(run, 'switch on h1 failed')
        self.assertEqual(deploy.previous_commit(), C)
        self.assertNotIn('controller_rollback', [call[0] for call in run.calls])

    def test_timeout_is_a_host_failure_like_any_other(self):
        for kind, outcome in (('ship', 'timeout'), ('switch', 'timeout_switched'), ('switch', 'timeout_unswitched')):
            with self.subTest(kind=kind, outcome=outcome):
                run = self.run_fleet({(kind, 'h2'): [outcome]})
                self.assert_restored(run, kind + ' on h2 failed.*rolled back: h1 -> aaaaaaaaaaaa')

    def test_one_undo_timeout_does_not_stop_the_other_undos(self):
        run = self.run_fleet({('switch', 'h3'): ['fail_clean'], ('rollback', 'h1'): ['timeout']}, names=('h1', 'h2', 'h3'))
        self.assertIsInstance(run.error, deploy.DeployError)
        self.assertEqual(run.final, {'h1': B, 'h2': A, 'h3': A, 'controller': A})
        self.assertRegex(str(run.error), 'rolled back: h2 -> aaaaaaaaaaaa.*NOT RESTORED: h1 ')
        self.assertEqual(run.violations(), [])

    def test_controller_rollback_shim_failure_reports_restored_release(self):
        run = self.run_fleet({('ship', 'h2'): ['fail_early'], ('controller_rollback', 'controller'): ['shim5']})
        self.assert_restored(run, 'ship on h2 failed.*controller.*aaaaaaaaaaaa.*agent shim refresh failed')
        self.assertNotIn('NOT RESTORED', str(run.error))

    def test_remote_rollback_shim_failure_reports_restored_release(self):
        run = self.run_fleet({('ship', 'h2'): ['fail_early'], ('rollback', 'h1'): ['shim5']})
        self.assert_restored(run, 'ship on h2 failed.*rolled back: h1 -> aaaaaaaaaaaa.*agent shim refresh failed')
        self.assertNotIn('NOT RESTORED', str(run.error))

    def test_failed_controller_rollback_is_named(self):
        run = self.run_fleet({('switch', 'h1'): ['fail_clean'], ('controller_rollback', 'controller'): ['fail']})
        self.assertRegex(str(run.error), 'NOT RESTORED.*controller')
        self.assertEqual(run.violations(), [])

    def test_retry_after_a_failed_switch_can_ship_again(self):
        remote = self.fleet(('h1', 'h2'))
        first = self.run_fleet({('switch', 'h1'): ['fail_clean'], ('switch', 'h2'): ['timeout_unswitched']}, remote=remote)
        self.assertEqual(first.final, first.start)
        retry = self.run_fleet({}, remote=remote)
        self.assertEqual((retry.error, retry.code, retry.final), (None, 0, {'h1': B, 'h2': B, 'controller': B}))


class EveryFaultSequence(Sandbox):
    """Every outcome of every ssh step and of the controller rollback, in every order the real main() can reach."""

    def explore(self, names, commit, start):
        prefix, runs = [], 0
        while True:
            trace = []

            def pick(kind, node):
                index = prefix[len(trace)] if len(trace) < len(prefix) else 0
                trace.append((index, len(OUTCOMES[kind])))
                return OUTCOMES[kind][index]
            run = Run(self.base, names, commit, pick, self.fleet(names, start))
            runs += 1
            self.assertEqual(run.violations(), [], (commit[:4], start[:4], run.calls, run.final, str(run.error)))
            while trace and trace[-1][0] == trace[-1][1] - 1:
                trace.pop()
            if not trace:
                return runs
            prefix = [index for index, _ in trace[:-1]] + [trace[-1][0] + 1]

    def test_no_fault_sequence_splits_the_fleet(self):
        total = 0
        for commit, start in ((B, A), (A, A), (B, C), (B, B)):
            for count in (1, 2):
                total += self.explore(['h%d' % n for n in range(1, count + 1)], commit, start)
        self.assertGreater(total, 500)


class RemoteCommands(Sandbox):
    """The remote command strings, run by bash in a sandbox HOME."""
    HOST = {'name': 'h1', 'ssh': 'h1', 'python': sys.executable}

    def setUp(self):
        super().setUp()
        self.home = self.root / 'remote'
        self.home.mkdir()

    def bash(self, command, payload=None):
        process = REAL_POPEN(['/bin/bash', '-c', command], env=dict(BASH_ENV, HOME=str(self.home)),
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        out, err = process.communicate(payload, timeout=60)
        return completed(command, process.returncode, out, err)

    def sync(self, payload):
        """One real sync_hosts of B to h1; the ship command runs in bash with `payload` as the archive."""
        def runner(argv, **kwargs):
            command = argv[-1]
            if 'tar -xf' in command:
                return self.bash(command, payload)
            if '--receive' in command:
                return completed(argv, 0, 'received\n', '')
            return completed(argv, 0, 'current %s\nprevious \n' % A)
        with mock.patch.object(subprocess, 'Popen', Producer), mock.patch('sys.stdout', io.StringIO()):
            deploy.sync_hosts([self.HOST], B, False, runner=runner, live_hash='0' * 64)

    def test_undo_checks_the_switched_release_under_the_receivers_lock(self):
        folder = self.home / deploy.BASE_REL / 'releases' / B
        folder.mkdir(parents=True)
        (folder / 'deploy.py').write_text("""from contextlib import contextmanager
from pathlib import Path
root = Path(__file__).parent
DeployError = RuntimeError
@contextmanager
def writer_lock():
    (root / 'locked').touch()
    try:
        yield
    finally:
        (root / 'locked').unlink()
def current_commit():
    assert (root / 'locked').exists()
    return (root / 'current').read_text()
def rollback(target):
    assert (root / 'locked').exists()
    (root / 'current').write_text(target)
""")
        command = deploy.FLEET.rollback_command(self.HOST, B, A)[-1]
        current = folder / 'current'
        current.write_text(C)
        reply = self.bash(command)
        self.assertNotEqual(reply.returncode, 0)
        self.assertIn(b'current release changed', reply.stderr)
        self.assertEqual(current.read_text(), C)
        current.write_text(B)
        reply = self.bash(command)
        self.assertEqual(reply.returncode, 0, reply.stderr)
        self.assertEqual(current.read_text(), A)

    def test_cut_ship_leaves_nothing_and_the_retry_ships(self):
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode='w') as tar:
            for index in range(4):
                info = tarfile.TarInfo('router/f%d.py' % index)
                info.size = 20000
                tar.addfile(info, io.BytesIO(b'x' * 20000))
        whole = buffer.getvalue()
        Producer.code = 0
        with self.assertRaisesRegex(deploy.DeployError, 'ship on h1 failed'):
            self.sync(whole[:30000])
        incoming = self.home / deploy.BASE_REL / 'incoming'
        self.assertEqual(list(incoming.iterdir()), [])
        self.sync(whole)
        shipped, = incoming.iterdir()
        self.assertEqual(sorted(path.name for path in (shipped / 'router').iterdir()), ['f0.py', 'f1.py', 'f2.py', 'f3.py'])

    def test_settled_status_waits_for_a_switch_that_is_still_running(self):
        base = self.home / deploy.BASE_REL
        (base / 'releases' / A).mkdir(parents=True)
        os.symlink('releases/' + A, base / 'current')
        command = deploy.FLEET.status_command(self.HOST, settle=True)[-1]
        with mock.patch.object(deploy, 'BASE', base), deploy.writer_lock():
            reader = threading.Thread(target=lambda: results.append(self.bash(command)))
            results = []
            reader.start()
            reader.join(0.5)
            self.assertTrue(reader.is_alive(), 'the read did not wait for the writer lock')
        reader.join(30)
        self.assertEqual(results[0].stdout.decode().splitlines()[0], 'current ' + A)


class Boundary(Sandbox):
    def hosts(self, entry):
        path = self.root / 'system.json'
        path.write_text(json.dumps({'primary': {'host': 'controller', 'ssh': 'controller', 'hostnames': []},
                                    'hosts': {'h': dict(entry, deploy=True)}}))
        return deploy.load_hosts(['h'], path)

    def test_ssh_destination_cannot_be_an_option_or_carry_shell_text(self):
        for value in ('-oProxyCommand=touch /tmp/x', '-v', 'a b', 'a;b', 'a\n', '', 'h$(id)'):
            with self.subTest(value=value), self.assertRaises(deploy.DeployError):
                self.hosts({'ssh': value})
        self.assertEqual(self.hosts({'ssh': 'linux1-agent_2'})[0]['ssh'], 'linux1-agent_2')
        self.assertEqual(self.hosts({'ssh': 'linux1.example.invalid'})[0]['ssh'], 'linux1.example.invalid')

    def test_remote_pointer_text_that_is_not_a_commit_stops_the_deploy(self):
        sent = []

        def runner(argv, **kwargs):
            sent.append(argv[-1])
            return completed(argv, 0, 'current x;touch${IFS}/tmp/pwned\nprevious \n')
        with mock.patch.object(subprocess, 'Popen', Producer), mock.patch('sys.stdout', io.StringIO()):
            with self.assertRaisesRegex(deploy.DeployError, 'cannot read the release of host h1'):
                deploy.sync_hosts([{'name': 'h1', 'ssh': 'h1', 'python': 'python3'}], B, False, runner=runner,
                                  live_hash='0' * 64)
        self.assertEqual(len(sent), 1)

    def test_failed_receive_trashes_its_shipped_copy(self):
        tree = self.base / 'incoming' / (B + '.1')
        (tree / 'router').mkdir(parents=True)
        (tree / 'router' / 'file').write_text('x')
        with mock.patch.object(deploy, 'REPO', tree), \
                mock.patch.object(sys, 'argv', ['deploy.py', '--receive', B, '--live-hash', 'f' * 64]):
            with self.assertRaises(deploy.DeployError):
                deploy.main()
        self.assertFalse(tree.exists())
        self.assertEqual(len(list((self.root / 'trash').iterdir())), 1)

    def test_receive_sweeps_copies_that_a_killed_attempt_left_long_ago(self):
        incoming = self.base / 'incoming'
        for name in ('mine', 'killed-long-ago', 'in-flight'):
            (incoming / name).mkdir(parents=True)
        os.utime(incoming / 'killed-long-ago', (0, 0))
        deploy.trash_shipped_copy(incoming / 'mine')
        self.assertEqual([path.name for path in incoming.iterdir()], ['in-flight'])
        self.assertEqual(len(list((self.root / 'trash').iterdir())), 2)


if __name__ == '__main__':
    unittest.main()
