"""deploy.py puts the same release on a second host (linux1). The sender ships the
commit, the host checks the live hash, builds the same release and switches (tests/test_deploy_fleet.py covers the
failures across hosts). The mini runner's version depends only on the bytes of cr_remote.py, so two hosts with one
release never flip it.
"""
import contextlib
import importlib.util
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

ROOT = Path(__file__).resolve().parents[1]
SHIM_SOURCE = ROOT / 'router' / 'agent_shim.py'
spec = importlib.util.spec_from_file_location('deploy', ROOT / 'deploy.py')
deploy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deploy)
sys.path.insert(0, str(ROOT / 'router'))
import heavy  # noqa: E402

COMMIT_A, COMMIT_B = 'a' * 40, 'b' * 40
HOSTS = [{'name': T('{linux1}'), 'ssh': T('{linux1}'), 'python': '/usr/bin/python3'},
         {'name': 'two', 'ssh': 'two', 'python': '/usr/bin/python3'}]


def make_tree(path, text):
    for section in deploy.SECTIONS:
        (path / section).mkdir(parents=True)
        (path / section / 'file').write_text(section + text)
    if SHIM_SOURCE.is_file():
        shutil.copyfile(SHIM_SOURCE, path / 'router' / 'agent_shim.py')
    (path / 'deploy.py').write_text('# shipped\n')
    return path


class Result(object):
    def __init__(self, code=0, out='', err=''):
        self.returncode, self.stdout, self.stderr = code, out, err


class RemoteSection(unittest.TestCase):
    def test_controller_sends_exact_commit_and_section_without_shipping_again(self):
        calls = []
        def runner(argv, **kwargs):
            calls.append(argv)
            return Result(out='backup /source-backup\n')
        with mock.patch('sys.stdout'):
            self.assertEqual(deploy.enroll_hosts_section(HOSTS[:1], 'pipeline', COMMIT_A, True, runner), 0)
        self.assertEqual(len(calls), 1)
        self.assertIn('--receive-section pipeline --commit ' + COMMIT_A + ' --dry-run', calls[0][-1])

    def test_invalid_section_and_wrong_commit_fail_before_ssh(self):
        for section, commit in [('unknown', COMMIT_A), ('pipeline', 'HEAD')]:
            with self.assertRaises(deploy.DeployError):
                deploy.enroll_hosts_section(HOSTS[:1], section, commit, False, lambda *a, **k: self.fail('unexpected SSH'))

    def test_remote_failure_is_not_reported_as_enrolled(self):
        with self.assertRaises(deploy.DeployError):
            deploy.enroll_hosts_section(HOSTS[:1], 'pipeline', COMMIT_A, False, lambda *a, **k: Result(code=1, err='receiver refused'))


class Plan(unittest.TestCase):

    def test_hosts_file_entries(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'system.json'
            path.write_text(json.dumps({'primary': {'host': 'one', 'ssh': 'one-alias', 'hostnames': ['one']},
                                        'hosts': {'bad': {'deploy': True, 'ssh': ''}}}))
            hosts = deploy.load_hosts(['one'], path)
            self.assertEqual((hosts[0]['name'], hosts[0]['ssh'], hosts[0]['python']),
                             ('one', 'one-alias', '/usr/bin/python3'))
            for name, problem in (('bad', '"ssh" must be a host name'), ('missing', 'unknown deploy host')):
                with self.assertRaisesRegex(deploy.DeployError, problem):
                    deploy.load_hosts([name], path)
            path.write_text('[]')
            with self.assertRaisesRegex(deploy.DeployError, 'cannot read'):
                deploy.load_hosts(['one'], path)

    def test_dry_run_runs_nothing(self):
        def runner(*a, **k):
            raise AssertionError('dry run ran a command')
        with mock.patch('sys.stdout') as out:
            self.assertEqual(deploy.sync_hosts(HOSTS[:1], COMMIT_A, True, runner=runner, live_hash='0' * 64), {})
        text = ''.join(c.args[0] for c in out.write.call_args_list)
        self.assertIn('would ship', text)
        self.assertIn('would switch', text)
        self.assertIn('--receive ' + COMMIT_A, text)
        self.assertIn('COMPUTE_DEPLOY_BASE="$HOME"/.local/share/compute-router-repo', text)

    def test_paths_follow_the_passwd_home(self):
        import pwd
        home = Path(pwd.getpwuid(os.getuid()).pw_dir)
        with tempfile.TemporaryDirectory() as other, mock.patch.dict(os.environ, {'HOME': other}):
            fresh_spec = importlib.util.spec_from_file_location('deploy_other_home', ROOT / 'deploy.py')
            fresh = importlib.util.module_from_spec(fresh_spec)
            fresh_spec.loader.exec_module(fresh)          # $HOME points elsewhere (sudo, a job shell): no effect
        self.assertEqual(fresh.SECTIONS['router'], home / '.local/share/compute-router')


class Receive(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.base = root / 'base'
        self.base.mkdir()
        self.live = {key: root / 'home' / key for key in deploy.SECTIONS}
        for p in (mock.patch.object(deploy, 'BASE', self.base), mock.patch.object(deploy, 'SECTIONS', self.live),
                  mock.patch.object(deploy, 'TRASH', root / 'trash')):
            p.start()
            self.addCleanup(p.stop)

    def receive(self, commit, text):
        tree = make_tree(self.base / 'incoming' / commit, text)
        live_hash = deploy.release_hash(tree)
        with mock.patch.object(deploy, 'REPO', tree), mock.patch.object(deploy, 'release_links', return_value={}), \
                mock.patch('sys.stdout'):
            return deploy.receive(commit, live_hash)

    @unittest.skipUnless(SHIM_SOURCE.is_file(), 'requires the agent shim installer')
    def test_receive_refreshes_stale_shim_with_the_saved_paths(self):
        directory = self.live['router'] / 'agent-shims'
        router = self.base / 'custom router'
        shim = deploy.load_module('fixture_agent_shim', SHIM_SOURCE)
        with contextlib.redirect_stderr(io.StringIO()):
            shim.install(directory, router)
        launcher = directory / shim.LAUNCHER
        expected = launcher.read_bytes()
        assignments = f"AGENT_SHIM_DIR='{directory}'\nAGENT_SHIM_ROUTER='{router}'\n"
        stale = '#!/bin/sh\n' + assignments
        launcher.write_text(stale)
        with launcher.open() as old_launcher:
            self.assertEqual(self.receive(COMMIT_A, '1'), 0)
            self.assertIn(b'agent_shim_fallback=', launcher.read_bytes())
            self.assertEqual(launcher.read_bytes(), expected)
            self.assertEqual(old_launcher.read(), stale)
        for name in shim.NAMES:
            self.assertEqual(os.readlink(directory / name), shim.LAUNCHER, name)

        def entry_state():
            states = {}
            for path in directory.iterdir():
                stat = path.lstat()
                states[path.name] = (stat.st_ino, stat.st_mtime_ns)
            return states

        before = entry_state()
        self.assertEqual(self.receive(COMMIT_B, '2'), 0)
        self.assertEqual(entry_state(), before)
        self.assertEqual(launcher.read_bytes(), expected)

    @unittest.skipUnless(SHIM_SOURCE.is_file(), 'requires the agent shim installer')
    def test_receive_skips_unreadable_shim_arguments(self):
        directory = self.live['router'] / 'agent-shims'
        directory.mkdir(parents=True)
        launcher = directory / '.agent-shim'
        launcher.write_text("#!/bin/sh\nAGENT_SHIM_ROUTER='/unused'\n")
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            self.assertEqual(self.receive(COMMIT_A, '1'), 0)
        self.assertIn('agent shim refresh skipped', stderr.getvalue())
        self.assertEqual(len(stderr.getvalue().splitlines()), 1)
        self.assertEqual(launcher.read_text(), "#!/bin/sh\nAGENT_SHIM_ROUTER='/unused'\n")

    @unittest.skipUnless(SHIM_SOURCE.is_file(), 'requires the agent shim installer')
    def test_receive_shim_failure_keeps_the_switch_and_can_retry(self):
        self.assertEqual(self.receive(COMMIT_A, '1'), 0)
        directory = self.live['router'] / 'agent-shims'
        blocked = directory / 'agent-run'
        blocked.mkdir(parents=True)
        launcher = directory / '.agent-shim'
        launcher.write_text(f"AGENT_SHIM_DIR='{directory}'\nAGENT_SHIM_ROUTER='{self.live['router']}'\n")
        with self.assertRaisesRegex(deploy.ShimRefreshError, 'agent shim refresh failed after switch'):
            self.receive(COMMIT_B, '2')
        self.assertEqual(deploy.current_commit(), COMMIT_B)
        self.assertEqual(deploy.previous_commit(), COMMIT_A)
        self.assertEqual((self.live['router'] / 'file').read_text(), 'router2')
        blocked.rmdir()
        self.assertEqual(self.receive(COMMIT_B, '2'), 0)
        self.assertTrue(blocked.is_file())
        self.assertFalse((self.base / 'incoming' / COMMIT_B).exists())

    @unittest.skipUnless(SHIM_SOURCE.is_file(), 'requires the agent shim installer')
    def test_rollback_restores_the_target_launcher_with_the_saved_router_path(self):
        directory = self.live['router'] / 'agent-shims'
        router = self.live['router']
        shim = deploy.load_module('fixture_agent_shim', SHIM_SOURCE)
        with contextlib.redirect_stderr(io.StringIO()):
            shim.install(directory, router)
        launcher = directory / shim.LAUNCHER
        expected = launcher.read_bytes()
        self.assertEqual(self.receive(COMMIT_A, '1'), 0)
        tree = make_tree(self.base / 'incoming' / COMMIT_B, '2')
        installer = tree / 'router' / 'agent_shim.py'
        installer.write_text(installer.read_text().replace('agent_shim_fallback', 'next_fallback'))
        with mock.patch.object(deploy, 'release_links', return_value={}), mock.patch('sys.stdout'):
            with mock.patch.object(deploy, 'REPO', tree):
                self.assertEqual(deploy.receive(COMMIT_B, deploy.release_hash(tree)), 0)
            self.assertIn(b'next_fallback', launcher.read_bytes())
            self.assertEqual(deploy.rollback(COMMIT_A), 0)
        self.assertEqual(launcher.read_bytes(), expected)

    def test_first_install_then_switch(self):
        shims = self.live['router'] / 'agent-shims'
        self.assertFalse(shims.exists())
        self.assertEqual(self.receive(COMMIT_A, '1'), 0)
        self.assertFalse(shims.exists())
        self.assertEqual(len(list((self.base.parent / 'trash').glob('compute-deploy-incoming-*'))), 1)
        self.assertEqual(deploy.current_commit(), COMMIT_A)
        link = self.live['router'] / 'file'
        self.assertTrue(link.is_symlink())
        self.assertEqual(os.readlink(link), str(self.base / 'current' / 'router' / 'file'))
        self.assertEqual(link.read_text(), 'router1')
        self.assertFalse((self.live['pipeline'] / 'file').exists(), 'the pipeline is not enrolled on a new host')
        self.assertFalse((self.base / 'incoming' / COMMIT_A).exists())
        self.assertEqual(self.receive(COMMIT_B, '2'), 0)
        self.assertFalse(shims.exists())
        self.assertEqual(deploy.current_commit(), COMMIT_B)
        self.assertEqual(deploy.previous_commit(), COMMIT_A)
        self.assertEqual(link.read_text(), 'router2')
        with mock.patch('sys.stdout'), mock.patch.object(deploy, 'release_links', return_value={}):
            deploy.rollback(None)
        self.assertEqual(link.read_text(), 'router1')

    def test_receive_enrolls_a_new_managed_path(self):
        self.assertEqual(self.receive(COMMIT_A, '1'), 0)
        tree = make_tree(self.base / 'incoming' / COMMIT_B, '2')
        (tree / 'router' / 'added.py').write_text('new')
        live_hash = deploy.release_hash(tree)
        with mock.patch.object(deploy, 'REPO', tree), mock.patch.object(deploy, 'release_links', return_value={}), mock.patch('sys.stdout'):
            self.assertEqual(deploy.receive(COMMIT_B, live_hash), 0)
        self.assertTrue((self.live['router'] / 'added.py').is_symlink())
        self.assertEqual((self.live['router'] / 'added.py').read_text(), 'new')

    def test_receiver_binds_retirement_manifest_to_sender_and_recovers_on_failure(self):
        rel = 'router/retired.py'
        old = make_tree(self.base / 'incoming' / COMMIT_A, '1')
        (old / rel).write_text('VERSION = 1\n')
        with mock.patch.object(deploy, 'release_links', return_value={}), mock.patch('sys.stdout'):
            with mock.patch.object(deploy, 'REPO', old):
                self.assertEqual(deploy.receive(COMMIT_A, deploy.release_hash(old)), 0)
            tree = make_tree(self.base / 'incoming' / COMMIT_B, '2')
            link = self.live['router'] / 'retired.py'
            with mock.patch.object(deploy, 'REPO', tree):
                without_approval = deploy.release_hash(tree)
                with self.assertRaisesRegex(deploy.DeployError, 'explicit approval'):
                    deploy.receive(COMMIT_B, without_approval)
                (tree / deploy.RETIREMENTS).parent.mkdir()
                (tree / deploy.RETIREMENTS).write_text(json.dumps([rel]))
                live_hash = deploy.release_hash(tree)
                with self.assertRaisesRegex(deploy.DeployError, 'differs from the sender'):
                    deploy.receive(COMMIT_B, without_approval)
                with mock.patch.object(deploy, 'verify_live', side_effect=deploy.DeployError('verification failure')):
                    with self.assertRaisesRegex(deploy.DeployError, 'switched back'):
                        deploy.receive(COMMIT_B, live_hash)
                self.assertEqual(deploy.current_commit(), COMMIT_A)
                self.assertIsNone(deploy.previous_commit())
                self.assertTrue(link.is_symlink())
                self.assertEqual(link.read_text(), 'VERSION = 1\n')
                self.assertEqual(list(self.base.glob('enroll-backup-*-retired-paths/DEPLOY.json')), [])
                self.assertEqual(deploy.receive(COMMIT_B, live_hash), 0)
            self.assertFalse(os.path.lexists(link))
            receipt, = self.base.glob('enroll-backup-*-retired-paths/DEPLOY.json')
            self.assertEqual(json.loads(receipt.read_text())['removed'][0]['path'], rel)
            self.assertEqual(deploy.rollback(None), 0)
            self.assertEqual(link.read_text(), 'VERSION = 1\n')

    def test_bytecode_cache_is_not_a_release_file(self):
        self.assertEqual(self.receive(COMMIT_A, '1'), 0)
        cache = self.base / 'releases' / COMMIT_A / 'router' / '__pycache__'
        cache.mkdir(exist_ok=True)
        (cache / 'extra.pyc').write_bytes(b'x')
        self.assertEqual(self.receive(COMMIT_B, '2'), 0)
        self.assertEqual(deploy.previous_commit(), COMMIT_A)

    def test_wrong_hash_is_refused(self):
        tree = make_tree(self.base / 'incoming' / COMMIT_A, '1')
        with mock.patch.object(deploy, 'REPO', tree):
            with self.assertRaisesRegex(deploy.DeployError, 'differs from the sender'):
                deploy.receive(COMMIT_A, 'f' * 64)

    def test_live_file_in_the_way(self):
        (self.live['config']).mkdir(parents=True)
        (self.live['config'] / 'file').write_text('somebody else')
        with self.assertRaisesRegex(deploy.DeployError, 'differs from the release'):
            self.receive(COMMIT_A, '1')
        self.assertIsNone(deploy.current_commit())
        self.assertEqual((self.live['config'] / 'file').read_text(), 'somebody else')
        self.assertFalse((self.live['router'] / 'file').is_symlink())


class RunnerVersion(unittest.TestCase):
    """The probe pushes cr_remote.py when the mini's runner version differs from runner_version(). It is the sha1 of
    the file's bytes: two hosts on one release (two folders, two homes) give one version, so no flip."""

    def test_same_bytes_same_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            versions = set()
            for host in ('mac', T('{linux1}')):
                path = Path(tmp) / host / 'releases' / COMMIT_A / 'router' / 'remote' / 'cr_remote.py'
                path.parent.mkdir(parents=True)
                shutil.copy(ROOT / 'router' / 'remote' / 'cr_remote.py', path)
                with mock.patch.object(heavy, 'REMOTE_SCRIPT', str(path)):
                    versions.add(heavy.runner_version())
            self.assertEqual(len(versions), 1)
            path.write_text(path.read_text() + '\n# another release\n')
            with mock.patch.object(heavy, 'REMOTE_SCRIPT', str(path)):
                self.assertNotIn(heavy.runner_version(), versions)


if __name__ == '__main__':
    unittest.main()
