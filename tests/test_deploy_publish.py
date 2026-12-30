"""Verify when the controller publishes a release and how Git handles divergence."""
import contextlib
import importlib.util
import io
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


spec = importlib.util.spec_from_file_location('deploy', Path(__file__).resolve().parents[1] / 'deploy.py')
deploy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deploy)


class PublishCurrent(unittest.TestCase):
    def test_push_advances_main_and_refuses_to_rewind_it(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source, remote = root / 'source', root / 'remote'
            subprocess.run(['git', 'init', '-q', '--bare', str(remote)], check=True)
            subprocess.run(['git', 'init', '-q', str(source)], check=True)
            with mock.patch.multiple(deploy, REPO=source, CANONICAL_ORIGIN=str(remote)):
                deploy.git('remote', 'add', 'origin', str(remote))
                for message in ('base', 'candidate'):
                    deploy.git('-c', 'user.name=Fixture', '-c', 'user.email=ci@example.invalid',
                               'commit', '-qm', message, '--allow-empty')
                base, candidate = deploy.resolve('HEAD^'), deploy.resolve('HEAD')
                deploy.git('push', 'origin', base + ':refs/heads/main')
                with mock.patch.object(deploy, 'current_commit', return_value=candidate):
                    self.assertEqual(deploy.publish_current(), 0)
                    self.assertEqual(deploy.publish_current(), 0)
                with mock.patch.object(deploy, 'current_commit', return_value=base), contextlib.redirect_stderr(io.StringIO()):
                    self.assertEqual(deploy.publish_current(), 1)
                self.assertEqual(deploy.git('ls-remote', 'origin', 'refs/heads/main'),
                                 candidate + '\trefs/heads/main')

    def test_main_deploys_and_syncs_an_already_published_commit_under_lock(self):
        commit = 'a' * 40
        calls = []

        @contextlib.contextmanager
        def lock(*, dry_run=False):
            calls.append('lock')
            yield
            calls.append('unlock')

        def sync(*args, **kwargs):
            calls.append('receivers')

        def publish():
            calls.append('push')
            return 0

        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            (base / 'src' / '.git').mkdir(parents=True)
            with mock.patch.multiple(deploy, BASE=base, writer_lock=lock, sync_hosts=sync, publish_current=publish,
                                     host_records=lambda hosts: [], full_hash=lambda c: '0' * 64), \
                 mock.patch.object(deploy, 'controller_refusal', return_value=None), \
                 mock.patch.object(deploy, 'git', return_value=''), mock.patch.object(deploy, 'resolve', return_value=commit), \
                 mock.patch.object(deploy, 'load_hosts', return_value=[{}]), mock.patch.object(deploy, 'deploy', return_value=0):
                with mock.patch.object(sys, 'argv', ['deploy.py', '--hosts', T('{laptop}')]):
                    self.assertEqual(deploy.main(), 0)
                self.assertEqual(calls, ['lock', 'receivers', 'unlock'])
                calls.clear()
                with mock.patch.object(sys, 'argv', ['deploy.py', '--hosts', T('{laptop}'), '--dry-run']):
                    self.assertEqual(deploy.main(), 0)
                self.assertEqual(calls, ['lock', 'receivers', 'unlock'])
                calls.clear()
                with mock.patch.object(sys, 'argv', ['deploy.py', '--publish-current']):
                    self.assertEqual(deploy.main(), 0)
                self.assertEqual(calls, ['lock', 'push', 'unlock'])
