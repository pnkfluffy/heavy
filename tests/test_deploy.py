import importlib.util
from importlib.util import cache_from_source
import contextlib
import io
import json
import os
import shutil
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

spec = importlib.util.spec_from_file_location('deploy', Path(__file__).resolve().parents[1] / 'deploy.py')
deploy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deploy)

def pair_release(name):
    """The lines that the pair check reads from a release record."""
    return (Path(__file__).resolve().parent / 'data' / 'pair' / (name + '.txt')).read_text()




class DeployTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.tree = self.root / 'tree'
        self.live = {key: self.root / 'live' / key for key in ('router', 'config')}
        for target, value in (('BASE', self.root), ('SECTIONS', self.live)):
            patcher = patch.object(deploy, target, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        for key in self.live:
            (self.tree / key).mkdir(parents=True)
            self.live[key].mkdir(parents=True)
            (self.tree / key / 'file').write_bytes((key + '\n').encode())
            (self.live[key] / 'file').write_bytes((key + '\n').encode())

    def tearDown(self):
        self.tmp.cleanup()

    def test_detects_live_change_and_missing_file(self):
        before = deploy.verify_live(self.tree, self.live)
        self.assertEqual(len(before), 2)
        (self.live['router'] / 'file').write_text('changed')
        with self.assertRaisesRegex(deploy.DeployError, 'live differs from baseline'):
            deploy.verify_live(self.tree, self.live)
        (self.live['router'] / 'file').unlink()
        with self.assertRaisesRegex(deploy.DeployError, 'missing live file'):
            deploy.verify_live(self.tree, self.live)

    def test_requires_each_anchor_to_use_the_single_pointer(self):
        base = self.root / 'base'
        (base / 'releases' / 'version').mkdir(parents=True)
        (base / 'current').symlink_to('releases/version')
        with self.assertRaisesRegex(deploy.DeployError, 'not enrolled'):
            deploy.verify_anchors(self.tree, base, self.live)
        for key, directory in self.live.items():
            (directory / 'file').unlink()
            (directory / 'file').symlink_to(base / 'current' / key / 'file')
        deploy.verify_anchors(self.tree, base, self.live)
        (self.live['router'] / 'file').unlink()
        (self.live['router'] / 'file').symlink_to(base / 'releases/version/router/file')
        with self.assertRaisesRegex(deploy.DeployError, 'not enrolled'):
            deploy.verify_anchors(self.tree, base, self.live)

    def test_refuses_empty_groups_and_symlinks(self):
        (self.tree / 'config' / 'file').unlink()
        with self.assertRaisesRegex(deploy.DeployError, 'no files in config'):
            deploy.manifest(self.tree)
        (self.tree / 'config' / 'file').symlink_to(self.tree / 'router' / 'file')
        with self.assertRaisesRegex(deploy.DeployError, 'contains a symlink'):
            deploy.manifest(self.tree)

    def test_digest_depends_on_path_and_bytes(self):
        data = deploy.manifest(self.tree)
        original = deploy.digest(data)
        (self.tree / 'config' / 'file').write_text('changed')
        self.assertNotEqual(original, deploy.digest(deploy.manifest(self.tree)))

    def test_switch_and_rollback_in_an_enrolled_fixture(self):
        base = self.root / 'base'
        releases = base / 'releases'
        releases.mkdir(parents=True)
        old_commit, new_commit = 'a' * 40, 'b' * 40
        old_tree = releases / old_commit
        shutil.copytree(self.tree, old_tree)
        cache = self.live['router'] / 'toolchain' / 'cache'
        cache.mkdir(parents=True)
        (cache / 'sentinel').write_text('cached data')
        (old_tree / 'router/toolchain').mkdir()
        (old_tree / 'router/toolchain/cache').symlink_to(cache)
        runtime_links = {Path('router/toolchain/cache'): cache}
        next_tree = self.root / 'next'
        shutil.copytree(self.tree, next_tree)
        (next_tree / 'router' / 'file').write_text('new router')
        (base / 'current').symlink_to('releases/' + old_commit)
        for key, directory in self.live.items():
            (directory / 'file').unlink()
            (directory / 'file').symlink_to(base / 'current' / key / 'file')
        original_current = deploy.current_commit
        original_verify = deploy.verify_live
        original_anchors = deploy.verify_anchors
        def git(*args):
            if args[0] == 'merge-base':
                return args[1]
            return '' if args[0] == 'status' else args[-1].replace('^{commit}', '')
        def archive(commit, dest):
            shutil.copytree(self.tree if commit == old_commit else next_tree, dest)
        def run(commit, fail_post=False):
            checks = []
            def verify(tree, runtime_links=None):
                checks.append(tree)
                if fail_post and runtime_links is not None:
                    raise deploy.DeployError('simulated live drift')
                return original_verify(tree, self.live, runtime_links)
            with patch.object(deploy, 'BASE', base), patch.object(deploy, 'git', side_effect=git), \
                 patch.object(deploy, 'github_main_head', return_value=commit), \
                 patch.object(deploy, 'gate_state', return_value='success'), \
                 patch.object(deploy, 'archive', side_effect=archive), \
                 patch.object(deploy, 'current_commit', side_effect=lambda: original_current(base)), \
                 patch.object(deploy, 'verify_live', side_effect=verify), \
                 patch.object(deploy, 'verify_anchors', side_effect=lambda tree, runtime_links=None: original_anchors(tree, base, self.live, runtime_links)), \
                 patch.object(deploy.subprocess, 'run'), patch.dict(deploy.os.environ, {'TMPDIR': str(self.root)}), \
                 patch.object(deploy, 'HOSTS_FILE', self.root / 'no-system.json'), \
                 patch.object(deploy.sys, 'argv', ['deploy.py', '--commit', commit]), contextlib.redirect_stdout(io.StringIO()):
                return deploy.main()      # HOSTS_FILE: the fixture names no controller (the repo's file may)
        self.assertEqual(run(new_commit), 0)
        self.assertEqual(original_current(base), new_commit)
        self.assertEqual((self.live['router'] / 'file').read_text(), 'new router')
        release_cache = releases / new_commit / 'router/toolchain/cache'
        self.assertTrue(release_cache.is_symlink())
        self.assertEqual((release_cache / 'sentinel').read_text(), 'cached data')
        metadata = json.loads((releases / new_commit / 'DEPLOY.json').read_text())
        self.assertEqual(metadata['commit'], new_commit)
        self.assertEqual(metadata['live_hash'], deploy.digest(original_verify(next_tree, self.live)))
        (old_tree / 'DEPLOY.json').write_text(json.dumps({'commit': old_commit, 'live_hash': deploy.digest(deploy.manifest(old_tree, runtime_links))}))
        self.assertEqual(run(old_commit), 0)
        self.assertEqual(original_current(base), old_commit)
        self.assertEqual((self.live['router'] / 'file').read_text(), 'router\n')
        with self.assertRaisesRegex(deploy.DeployError, 'restored previous pointer'):
            run(new_commit, fail_post=True)
        self.assertEqual(original_current(base), old_commit)
        self.assertEqual((self.live['router'] / 'file').read_text(), 'router\n')

    def test_rejects_malformed_current_pointer(self):
        base = self.root / 'base'
        base.mkdir()
        self.assertIsNone(deploy.current_commit(base))
        (base / 'current').symlink_to('../somewhere')
        with self.assertRaisesRegex(deploy.DeployError, 'invalid current'):
            deploy.current_commit(base)

A, B, C, D = 'a' * 40, 'b' * 40, 'c' * 40, 'd' * 40
COMMIT_FILES = {
    'pipeline/cli.py': 'print("ci")\n',
    'deploy.py': 'print("deploy")\n',
    'tests/run.sh': '#!/bin/sh\n',
    'router/heavy.py': 'print("heavy")\n',
    'router/toolchain/profile.json': '{"profile": 1}\n',
    'config/routing.json': '{"route": 1}\n',
    'config/ops/a.json': '{"ops": 1}\n',
    'pipeline/engine/run.py': 'print("run")\n',
    'pipeline/owners.json': '{"owners": 1}\n',
}
SECTION = 'pipeline'
SECTION_FILES = ('pipeline/cli.py', 'pipeline/engine/run.py')
LIVE_EDIT = {'pipeline/cli.py': 'print("live")\n'}

class LifecycleTest(unittest.TestCase):
    def setUp(self):
        for target, value in (('gate_state', lambda commit, context: self.states.get((commit, context), 'success')),
                              ('EXCLUDE', {SECTION: ('owners.json',)})):
            patcher = patch.object(deploy, target, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.ciq = self.root / 'ciq' / 'current' / 'ciq.py'        # absent: the pair check has no CIQ to read
        pair = patch.object(deploy, 'CIQ_CURRENT', self.ciq)
        pair.start()
        self.addCleanup(pair.stop)
        self.base = self.root / 'base'
        self.base.mkdir()
        self.repo = self.base / 'src'
        self.live = {key: self.root / 'live' / key for key in deploy.SECTIONS}
        self.commits = {}
        self.head = A
        self.dirty = ''
        self.merge_base = None
        self.remote_main = None
        self.states, self.off_main = {}, set()
        self.heavy = []
        self.old_tools = []
        self.out = ''
        self.make_commit(A)
        for rel, text in self.managed(A, list(self.live), excluded=True).items():
            path = deploy.live_path(rel, self.live)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        (self.live['router'] / 'toolchain/cache').mkdir()
        shutil.copytree(self.commits[A], self.repo)

    def tearDown(self):
        self.tmp.cleanup()

    def test_dry_run_refuses_write_only_modes_before_activation(self):
        self.cli('--enroll')
        with patch.object(deploy, 'activate_plugs') as activate, patch.object(deploy, 'receive') as receive:
            for mode in [('--plugs',), ('--receive', A)]:
                with self.subTest(mode=mode), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    self.cli(*mode, '--dry-run')
            activate.assert_not_called()
            receive.assert_not_called()

    def test_receiver_section_stages_missing_source_only_at_exact_current_commit(self):
        self.assertEqual(self.cli('--enroll'), 0)
        agent = self.live['pipeline'] / 'cli.py'
        agent.unlink()
        with self.assertRaises(deploy.DeployError):
            self.cli('--receive-section', 'pipeline', '--commit', B)
        self.assertFalse(agent.exists())
        self.assertEqual(self.cli('--receive-section', 'pipeline', '--commit', A, '--dry-run'), 0)
        self.assertFalse(agent.exists())
        self.assertEqual(self.cli('--receive-section', 'pipeline', '--commit', A), 0)
        self.assertTrue(agent.is_symlink())
        self.assertEqual(agent.read_text(), COMMIT_FILES['pipeline/cli.py'])

    def test_section_enrollment_and_undo_preserve_unmanaged_state(self):
        self.assertEqual(self.cli('--enroll'), 0)
        agent = self.live['pipeline'] / 'cli.py'
        state = self.live['pipeline'] / 'state.json'
        state.write_text('owner state')
        self.assertEqual(self.cli('--enroll-section', 'pipeline'), 0)
        self.assertTrue(agent.is_symlink())
        self.assertEqual(agent.read_text(), COMMIT_FILES['pipeline/cli.py'])
        backup = [path for path in self.backups() if path.name.endswith('-pipeline')][-1]
        self.assertEqual(self.cli('--undo-enroll-section', 'pipeline', str(backup)), 0)
        self.assertFalse(agent.is_symlink())
        self.assertEqual(agent.read_text(), COMMIT_FILES['pipeline/cli.py'])
        self.assertEqual(state.read_text(), 'owner state')

    def make_commit(self, name, changes=None):
        data = dict(COMMIT_FILES)
        data.update(changes or {})
        tree = self.root / 'commits' / name
        for rel, text in data.items():
            if text is not None:
                (tree / rel).parent.mkdir(parents=True, exist_ok=True)
                (tree / rel).write_text(text)
        self.commits[name] = tree

    def managed(self, name, sections=None, excluded=False):
        tree = self.commits[name]
        sections = sections or deploy.enrolled(self.base)
        skip = set() if excluded else {key + '/' + rel for key, rels in deploy.EXCLUDE.items() for rel in rels}
        return {str(path.relative_to(tree)): path.read_text() for path in tree.rglob('*')
                if path.is_file() and path.relative_to(tree).parts[0] in sections and str(path.relative_to(tree)) not in skip}

    def git(self, *args):
        if args[0] == 'status':
            return self.dirty
        if args[0] == 'rev-parse':
            ref = args[-1].replace('^{commit}', '')
            return self.head if ref == 'HEAD' else ref
        if args[:2] == ('merge-base', '--is-ancestor'):
            if args[2] in self.off_main:
                raise deploy.subprocess.CalledProcessError(1, args)
            return ''
        if args[0] == 'merge-base':
            return self.merge_base or args[1]
        if args[0] == 'ls-remote':
            return (self.remote_main or self.head) + ' refs/heads/main'
        if args[0] == 'diff':
            return ' 1 file changed'
        raise AssertionError(args)

    def archive(self, commit, dest):
        shutil.copytree(self.commits[commit], dest)

    def cli(self, *argv):
        out = io.StringIO()
        try:
            with patch.object(deploy, 'BASE', self.base), patch.object(deploy, 'REPO', self.repo), \
                 patch.object(deploy, 'SECTIONS', self.live), patch.object(deploy, 'git', side_effect=self.git), \
                 patch.object(deploy, 'archive', side_effect=self.archive), \
                 patch.object(deploy.subprocess, 'run', side_effect=lambda *a, **k: self.heavy.append((a, k))), \
                 patch.dict(deploy.os.environ, {'TMPDIR': str(self.root)}), \
                 patch.object(deploy, 'HOSTS_FILE', self.root / 'no-system.json'), \
                 patch.object(deploy, 'old_tools', side_effect=lambda: self.old_tools), \
                 patch.object(deploy.sys, 'argv', ['deploy.py', *argv]), contextlib.redirect_stdout(out):
                return deploy.main()
        finally:
            self.out = out.getvalue()

    def path(self, rel):
        return deploy.live_path(rel, self.live)

    def replace_with_regular(self, rel, text):
        temp = self.path(rel).with_name('replacement.tmp')
        temp.write_text(text)
        os.replace(temp, self.path(rel))

    def assert_enrolled(self, commit):
        self.assertEqual(deploy.current_commit(self.base), commit)
        for rel, text in self.managed(commit).items():
            self.assertTrue(self.path(rel).is_symlink(), rel)
            self.assertEqual(os.readlink(self.path(rel)), str(self.base / 'current' / rel))
            self.assertEqual(self.path(rel).read_text(), text)

    def assert_regular(self, commit):
        for rel, text in self.managed(commit).items():
            self.assertFalse(self.path(rel).is_symlink(), rel)
            self.assertEqual(self.path(rel).read_text(), text)

    def backups(self):
        return sorted(self.base.glob('enroll-backup-*'))

    def assert_section_regular(self, commit, extra=None):
        for rel, text in self.managed(commit, ['pipeline']).items():
            self.assertFalse(self.path(rel).is_symlink(), rel)
            self.assertEqual(self.path(rel).read_text(), (extra or {}).get(rel, text), rel)
        self.assertFalse(self.path('pipeline/owners.json').is_symlink())

    def write_old_metadata(self, commit):
        """Give a release the DEPLOY.json of the tool before section tracking (router and config only)."""
        release = self.base / 'releases' / commit
        with patch.object(deploy, 'BASE', self.base), patch.object(deploy, 'SECTIONS', self.live):
            data = deploy.manifest(release, deploy.release_links(), ['router', 'config'])
        (release / 'DEPLOY.json').write_text(json.dumps({'commit': commit, 'live_hash': deploy.digest(data)}))

    def enroll_section(self):
        self.assertEqual(self.cli('--enroll-section', 'pipeline'), 0)
        return [path for path in self.backups() if path.name.endswith('-pipeline')][-1]

    def test_the_section_is_not_enrolled_by_default(self):
        self.assertEqual(deploy.enrolled(self.base), ['router', 'config'])
        self.assertIn('pipeline', deploy.SECTIONS)
        with patch.object(deploy, 'BASE', self.base), patch.object(deploy, 'SECTIONS', self.live):
            self.assertFalse(any(rel.startswith('pipeline/') for rel in deploy.manifest(self.commits[A])))
        self.assertEqual(self.cli('--enroll'), 0)
        self.assertTrue((self.base / 'releases' / A / 'pipeline/cli.py').is_file())
        self.assertEqual(self.cli('--status'), 0)
        self.assertIn('enrolled sections: router, config', self.out)
        self.assertIn('not enrolled: pipeline', self.out)
        self.make_commit(B, {'pipeline/cli.py': 'print("b")\n'})
        self.head = B
        self.assertEqual(self.cli(), 0)
        self.assert_enrolled(B)
        self.assert_section_regular(A)
        self.assertFalse(deploy.os.path.lexists(self.base / 'enrolled-sections.json'))

    def test_enroll_links_every_managed_file(self):
        routing = self.path('config/routing.json')
        os.chmod(routing, 0o640)
        os.utime(routing, (1000000, 1000000))
        self.assertEqual(self.cli('--enroll'), 0)
        self.assert_enrolled(A)
        self.assertEqual(self.heavy, [])
        release = self.base / 'releases' / A
        self.assertTrue((release / 'router/toolchain/cache').is_symlink())
        self.assertEqual(json.loads((release / 'DEPLOY.json').read_text())['commit'], A)
        [backup] = self.backups()
        saved = backup / 'config/routing.json'
        self.assertEqual(saved.read_text(), COMMIT_FILES['config/routing.json'])
        self.assertEqual(saved.stat().st_mode & 0o777, 0o640)
        self.assertEqual(saved.stat().st_mtime, 1000000)
        self.assertEqual(sorted(str(p.relative_to(backup)) for p in backup.rglob('*') if p.is_file()),
                         sorted(['ENROLL.json', *self.managed(A)]))
        self.assertIn('backup ' + str(backup), self.out)
        self.assertIn('files 4', self.out)
        self.assertIn('live hash ', self.out)
        with self.assertRaisesRegex(deploy.DeployError, 'already enrolled'):
            self.cli('--enroll')

    def interrupt_switch(self):
        self.cli('--enroll')
        (self.base / 'current').unlink()
        (self.base / 'current').symlink_to('releases/' + B)
        journal = self.base / 'switch-journal.json'
        journal.write_text(json.dumps(dict(commit=B, previous=A, old_previous=None, remove=[], parked=None,
                                           add=[], relink=[], backup=None, units=None)))
        return journal

    def test_receive_section_rechecks_the_release_after_recovery(self):
        self.interrupt_switch()
        agent = self.live['pipeline'] / 'cli.py'
        agent.unlink()
        with self.assertRaisesRegex(deploy.DeployError, 'exact current commit'):
            self.cli('--receive-section', 'pipeline', '--commit', B)
        self.assert_enrolled(A)
        self.assertFalse(os.path.lexists(agent))

    def test_dry_run_leaves_an_interrupted_switch_for_the_next_writer(self):
        journal = self.interrupt_switch()
        with self.assertRaisesRegex(deploy.DeployError, 'unfinished switch'):
            self.cli('--dry-run')
        self.assertEqual(os.readlink(self.base / 'current'), 'releases/' + B)
        self.assertTrue(journal.exists())

    def test_enroll_dry_run_writes_nothing_live(self):
        self.assertEqual(self.cli('--enroll', '--dry-run'), 0)
        self.assertEqual(self.out.count('would replace '), 4)
        self.assertFalse(deploy.os.path.lexists(self.base / 'current'))
        self.assertFalse((self.base / 'releases').exists())
        self.assertEqual(self.backups(), [])
        self.assert_regular(A)

    def test_enroll_refuses_old_git_and_rsync(self):
        versions = {'git': 'git version 2.39.5 (Apple Git-154)\n',
                    '/usr/bin/rsync': 'rsync  version 3.2.7  protocol version 31\n'}
        with patch.object(deploy.os.path, 'exists', return_value=False), patch.object(
                deploy.subprocess, 'run', side_effect=lambda argv, **_: Mock(stdout=versions.get(argv[0], ''))):
            self.assertEqual(deploy.old_tools(), ['git version 2.39 (needs 2.40 or later)'])
            versions['git'] = 'git version 2.43.0\n'
            versions['/usr/bin/rsync'] = 'openrsync: protocol version 29\nrsync version 2.6.9 compatible\n'
            self.assertEqual(deploy.old_tools(), ['/usr/bin/rsync version 2.6 (needs 3.1 or later)'])
            versions.clear()
            self.assertEqual(len(deploy.old_tools()), 2)
        self.old_tools = ['git version 2.39 (needs 2.40 or later)']
        with self.assertRaisesRegex(deploy.DeployError, r'enroll refuses old tools: git version 2\.39'):
            self.cli('--enroll', '--dry-run')
        self.assertFalse(deploy.os.path.lexists(self.base / 'current'))

    def test_enroll_refuses_drift_and_missing_tests(self):
        self.path('config/routing.json').write_text('{"route": 2}\n')
        with self.assertRaisesRegex(deploy.DeployError, r'live differs from commit .*config/routing.json \(differs\)'):
            self.cli('--enroll')
        self.assertFalse(deploy.os.path.lexists(self.base / 'current'))
        self.assertFalse(self.path('config/routing.json').is_symlink())
        self.path('config/routing.json').write_text(COMMIT_FILES['config/routing.json'])
        self.make_commit(B, {'tests/run.sh': None})
        self.head = B
        with self.assertRaisesRegex(deploy.DeployError, 'tests/run.sh'):
            self.cli('--enroll')
        self.assertFalse(deploy.os.path.lexists(self.base / 'current'))

    def test_enroll_failure_restores_everything(self):
        stats = {}
        for index, rel in enumerate(sorted(self.managed(A))):
            os.chmod(self.path(rel), 0o600 + index)
            os.utime(self.path(rel), (2000000 + index, 2000000 + index))
            stats[rel] = self.path(rel).stat()
        real = deploy.link_live
        calls = []
        def failing(rel, expected):
            calls.append(rel)
            if len(calls) == 3:
                raise deploy.DeployError('injected failure')
            return real(rel, expected)
        with patch.object(deploy, 'link_live', side_effect=failing):
            with self.assertRaisesRegex(deploy.DeployError, 'enroll failed: injected failure; restored 2 files'):
                self.cli('--enroll')
        self.assert_regular(A)
        for rel, before in stats.items():
            after = self.path(rel).stat()
            self.assertEqual((after.st_mode, after.st_mtime_ns), (before.st_mode, before.st_mtime_ns), rel)
        self.assertFalse(deploy.os.path.lexists(self.base / 'current'))
        self.assertTrue((self.base / 'releases' / A).is_dir())
        leftovers = [p for d in self.live.values() for p in d.rglob('.*')]
        self.assertEqual(leftovers, [])

    def test_undo_enroll_can_be_rerun(self):
        self.assertEqual(self.cli('--enroll'), 0)
        [backup] = self.backups()
        with patch.object(deploy, 'BASE', self.base), patch.object(deploy, 'SECTIONS', self.live):
            deploy.restore_file('config/routing.json', backup)
        self.assertEqual(self.cli('--undo-enroll', str(backup)), 0)
        self.assertIn('restored 3 files', self.out)
        self.assert_regular(A)
        self.assertFalse(deploy.os.path.lexists(self.base / 'current'))
        self.assertEqual(self.cli('--undo-enroll', str(backup)), 0)
        self.assertIn('restored 0 files', self.out)

    def test_unenroll(self):
        self.assertEqual(self.cli('--enroll'), 0)
        self.replace_with_regular('config/routing.json', COMMIT_FILES['config/routing.json'])
        self.assertEqual(self.cli('--unenroll'), 0)
        self.assert_regular(A)
        self.assertFalse(deploy.os.path.lexists(self.base / 'current'))
        self.assertIn('unenrolled 3 files', self.out)
        self.assertIn('already a regular file, left alone: config/routing.json', self.out)
        with self.assertRaisesRegex(deploy.DeployError, 'not enrolled'):
            self.cli('--unenroll')

    def test_deploy_records_previous_and_rollback_switches(self):
        with self.assertRaisesRegex(deploy.DeployError, 'not enrolled'):
            self.cli('--rollback')
        self.assertEqual(self.cli('--enroll'), 0)
        self.make_commit(B, {'router/heavy.py': 'print("heavy b")\n'})
        self.head = B
        self.assertEqual(self.cli(), 0)
        self.assertEqual(self.heavy, [])
        self.assert_enrolled(B)
        self.assertEqual(deploy.previous_commit(self.base), A)
        self.assertEqual(self.cli('--rollback'), 0)
        self.assert_enrolled(A)
        self.assertEqual(deploy.previous_commit(self.base), B)
        self.assertIn('rolled back to ' + A, self.out)
        self.assertIn('live hash ', self.out)
        self.assertEqual(self.cli('--rollback', B), 0)
        self.assert_enrolled(B)
        self.assertEqual(deploy.previous_commit(self.base), A)
        self.assertEqual(self.heavy, [])
        with self.assertRaisesRegex(deploy.DeployError, 'already current'):
            self.cli('--rollback', B)

    @unittest.skipUnless((deploy.REPO / 'router/agent_shim.py').is_file(), 'requires the agent shim installer')
    def test_deploy_refreshes_the_installed_launcher(self):
        self.assertEqual(self.cli('--enroll'), 0)
        directory = self.live['router'] / 'agent-shims'
        self.assertFalse(directory.exists())
        directory.mkdir()
        launcher = directory / '.agent-shim'
        launcher.write_text(f"AGENT_SHIM_DIR='{directory}'\nAGENT_SHIM_ROUTER='{self.live['router']}'\n")
        shim = Path(__file__).resolve().parents[1] / 'router' / 'agent_shim.py'
        self.make_commit(B, {'router/agent_shim.py': shim.read_text()})
        self.head = B
        self.assertEqual(self.cli(), 0)
        self.assert_enrolled(B)
        self.assertIn('agent_shim_fallback=', launcher.read_text())

    def test_enrolled_release_contains_router_bytecode(self):
        prefix = str(self.root / 'external-cache')
        with patch.object(deploy.sys, 'pycache_prefix', prefix):
            self.assertEqual(self.cli('--enroll'), 0)
            self.assertEqual(deploy.sys.pycache_prefix, prefix)
        source = self.base / 'current' / 'router' / 'heavy.py'
        with patch.object(deploy.sys, 'pycache_prefix', None):
            self.assertTrue(Path(cache_from_source(str(source))).is_file())
        self.assertFalse(Path(prefix).exists())
        self.assertFalse((self.live['router'] / '__pycache__').exists())

    def test_deploy_enrolls_new_section_files_and_rollback_preserves_links(self):
        self.assertEqual(self.cli('--enroll'), 0)
        self.enroll_section()
        extra = {'pipeline/ctl_compat.py': 'ok = True\n',
                 'pipeline/test_ctl_compat.py': '# test\n'}
        self.make_commit(B, extra)
        self.head = B
        self.assertEqual(self.cli(), 0)
        self.assert_enrolled(B)
        self.assertEqual(self.cli('--rollback'), 0)
        self.assert_enrolled(A)
        for rel in extra:
            self.assertFalse(os.path.lexists(self.path(rel)))
        backups = list(self.base.glob('enroll-backup-*-retired-paths'))
        self.assertEqual(len(backups), 1)
        self.assertTrue((backups[0] / 'pipeline/ctl_compat.py').is_symlink())

    def test_new_managed_path_never_overwrites_existing_file(self):
        self.assertEqual(self.cli('--enroll'), 0)
        self.enroll_section()
        rel = 'pipeline/ctl_compat.py'
        self.path(rel).write_text('owner file')
        self.make_commit(B, {rel: 'new content'})
        self.head = B
        with self.assertRaisesRegex(deploy.DeployError, 'new managed path already exists'):
            self.cli()
        self.assertEqual(self.path(rel).read_text(), 'owner file')
        self.assert_enrolled(A)

    def test_sync_uses_the_release_restored_by_the_writer_lock(self):
        self.cli('--enroll')
        (self.base / 'current').unlink()
        (self.base / 'current').symlink_to('releases/' + B)
        journal = self.base / 'switch-journal.json'
        journal.write_text(json.dumps(dict(commit=B, previous=A, old_previous=None, remove=[], parked=None,
                                           add=[], relink=[], backup=None, units=None)))
        with patch.object(deploy, 'load_hosts', return_value=['receiver']), patch.object(deploy, 'sync_hosts') as sync:
            self.assertEqual(self.cli('--sync-hosts', 'receiver'), 0)
        self.assertFalse(journal.exists())
        self.assert_enrolled(A)
        sync.assert_called_once_with(['receiver'], A, False)


    def test_retirement_is_explicit_and_records_each_parked_link(self):
        self.assertEqual(self.cli('--enroll'), 0)
        self.enroll_section()
        retired = ['config/retired.json', 'router/retired.py', 'pipeline/retired.service']
        self.make_commit(B, {rel: '{}\n' for rel in retired})
        self.head = B
        self.assertEqual(self.cli(), 0)
        self.make_commit(C, {deploy.RETIREMENTS: json.dumps(retired[:-1])})
        self.head = C
        with self.assertRaisesRegex(deploy.DeployError, 'explicit approval: pipeline/retired.service'):
            self.cli()
        self.assert_enrolled(B)
        manifest = self.commits[C] / deploy.RETIREMENTS
        manifest.write_text(json.dumps(retired))
        self.assertEqual(self.cli('--dry-run'), 0)
        self.assert_enrolled(B)
        for rel in retired:
            self.assertIn('would retire ' + rel, self.out)

        self.assertEqual(self.cli(), 0)
        receipt_path = Path(next(line.split(' ', 2)[2] for line in self.out.splitlines()
                                 if line.startswith('retirement receipt ')))
        receipt = json.loads(receipt_path.read_text())
        self.assertEqual(receipt, {'commit': C, 'previous': B, 'removed': [
            {'path': rel, 'sha256': deploy.sha(self.commits[B] / rel)} for rel in sorted(retired)]})
        for rel in retired:
            self.assertFalse(os.path.lexists(self.path(rel)))
            self.assertEqual(os.readlink(receipt_path.parent / rel), str(self.base / 'current' / rel))
        self.assertEqual(self.cli('--rollback'), 0)
        self.assert_enrolled(B)

    def test_retirement_refuses_non_enrolled_files_even_when_bytes_match(self):
        self.assertEqual(self.cli('--enroll'), 0)
        rel = 'router/retired.py'
        self.make_commit(B, {rel: 'VERSION = 1\n'})
        self.head = B
        self.assertEqual(self.cli(), 0)
        self.make_commit(C, {deploy.RETIREMENTS: json.dumps([rel])})
        self.head = C
        self.replace_with_regular(rel, 'VERSION = 1\n')
        with self.assertRaisesRegex(deploy.DeployError, 'requires the original enrolled link'):
            self.cli()
        self.assertFalse(self.path(rel).is_symlink())
        self.assertEqual(self.path(rel).read_text(), 'VERSION = 1\n')
        self.assertEqual(deploy.current_commit(self.base), B)

    def test_failed_switch_restores_retirement_and_both_pointers(self):
        self.assertEqual(self.cli('--enroll'), 0)
        rel = 'router/retired.py'
        added = 'router/new.py'
        self.make_commit(B, {rel: 'VERSION = 1\n'})
        self.head = B
        self.assertEqual(self.cli(), 0)
        self.make_commit(C, {deploy.RETIREMENTS: json.dumps([rel]), added: 'VERSION = 2\n'})
        self.head = C
        with patch.object(deploy, 'verify_anchors', side_effect=deploy.DeployError('simulated verification failure')):
            with self.assertRaisesRegex(deploy.DeployError, 'restored previous pointer'):
                self.cli()
        self.assert_enrolled(B)
        self.assertEqual(deploy.previous_commit(self.base), A)
        self.assertFalse(os.path.lexists(self.path(added)))
        self.assertEqual(list(self.base.glob('enroll-backup-*-retired-paths/DEPLOY.json')), [])
        self.assertEqual(self.cli(), 0)
        self.assert_enrolled(C)

    def test_retirement_manifest_refuses_globs_and_path_traversal(self):
        self.assertEqual(self.cli('--enroll'), 0)
        for rel in ('router/*.py', 'router/../config/example.json', '/router/file', 'router/'):
            with self.subTest(rel=rel):
                self.make_commit(B, {deploy.RETIREMENTS: json.dumps([rel])})
                self.head = B
                with self.assertRaisesRegex(deploy.DeployError, 'invalid or duplicate retirement path'):
                    self.cli()
                self.assert_enrolled(A)

    def test_rollback_refusals(self):
        self.assertEqual(self.cli('--enroll'), 0)
        self.make_commit(C, {'config/extra.json': '{}\n'})
        with patch.object(deploy, 'BASE', self.base), patch.object(deploy, 'SECTIONS', self.live):
            deploy.build_release(C, self.commits[C], self.base / 'releases')
        with self.assertRaisesRegex(deploy.DeployError, 'file set differs'):
            self.cli('--rollback', C)
        self.assert_enrolled(A)
        with self.assertRaisesRegex(deploy.DeployError, 'release not found'):
            self.cli('--rollback', D)
        self.make_commit(B, {'router/heavy.py': 'print("heavy b")\n'})
        self.head = B
        self.assertEqual(self.cli(), 0)
        self.replace_with_regular('config/routing.json', COMMIT_FILES['config/routing.json'])
        with self.assertRaisesRegex(deploy.DeployError, 'replaced by a regular file'):
            self.cli('--rollback')
        self.assertEqual(deploy.current_commit(self.base), B)
        link = self.path('config/routing.json').with_name('relink.tmp')
        link.symlink_to(self.base / 'current' / 'config/routing.json')
        os.replace(link, self.path('config/routing.json'))
        (self.base / 'releases' / A / 'router/heavy.py').write_text('tampered\n')
        with self.assertRaisesRegex(deploy.DeployError, 'does not match its contents'):
            self.cli('--rollback')
        self.assert_enrolled(B)


    def test_deploy_checks_changed_json_and_runs_no_command(self):
        self.assertEqual(self.cli('--enroll'), 0)
        self.make_commit(B, {'config/routing.json': '{"route": 2}\n', 'router/heavy.py': 'print("heavy b")\n'})
        self.head = B
        self.assertEqual(self.cli(), 0)
        self.assertEqual(self.heavy, [])
        self.assert_enrolled(B)
        self.make_commit(C, {'config/routing.json': '{"route": \n'})
        self.head = C
        with self.assertRaisesRegex(deploy.DeployError, 'invalid JSON in config/routing.json'):
            self.cli()
        self.assert_enrolled(B)

    def test_deploy_rejects_stale_candidate_before_switching(self):
        self.assertEqual(self.cli('--enroll'), 0)
        self.make_commit(B, {'config/routing.json': '{"route": 2}'})
        self.head = B
        self.merge_base = C
        with self.assertRaisesRegex(deploy.DeployError, 'not based on live release'):
            self.cli()
        self.assertEqual(deploy.current_commit(self.base), A)
        self.assertEqual(self.heavy, [])

    def test_a_green_batch_tip_deploys_once_github_main_contains_it_even_after_main_moved(self):
        self.assertEqual(self.cli('--enroll'), 0)
        self.make_commit(B, {'router/heavy.py': 'print("heavy b")\n'})
        self.remote_main, self.states[(B, deploy.GATE_CONTEXT)] = C, 'failure'
        self.off_main.add(B)
        with self.assertRaisesRegex(deploy.DeployError, 'is not on GitHub main'):
            self.cli('--commit', B)
        self.assert_enrolled(A)
        self.off_main.clear()
        self.assertEqual(self.cli('--commit', B), 0)
        self.assert_enrolled(B)

    def test_deploy_refuses_a_commit_without_ci_cd_batch_success(self):
        self.assertEqual(self.cli('--enroll'), 0)
        self.make_commit(B, {'router/heavy.py': 'print("heavy b")\n'})
        for state in ('pending', 'failure', 'error', None):
            with self.subTest(state=state):
                self.states[(B, deploy.BATCH_CONTEXT)] = state
                with self.assertRaisesRegex(deploy.DeployError, 'not green: ci-cd/batch is %s; wait for its merge batch'
                                            % (state or 'missing')):
                    self.cli('--commit', B)
                self.assert_enrolled(A)
        self.assertEqual(self.heavy, [])

    def test_status_exit_codes(self):
        self.assertEqual(self.cli('--status'), 3)
        self.assertIn('enrolled: no', self.out)
        self.path('config/routing.json').write_text('changed\n')
        self.assertEqual(self.cli('--status'), 3)
        self.assertIn('differs: config/routing.json', self.out)
        self.path('config/routing.json').write_text(COMMIT_FILES['config/routing.json'])
        self.assertEqual(self.cli('--enroll'), 0)
        self.assertEqual(self.cli('--status'), 0)
        self.assertIn('enrolled: yes', self.out)
        self.assertIn('repo head ' + A + ' equals the deployed commit', self.out)
        self.replace_with_regular('config/routing.json', COMMIT_FILES['config/routing.json'])
        self.path('router/heavy.py').unlink()
        self.assertEqual(self.cli('--status'), 4)
        self.assertIn('not enrolled (regular file): config/routing.json', self.out)
        self.assertIn('missing: router/heavy.py', self.out)
        self.assertNotIn('profile.json', self.out)

    def test_adopt_edit_through_link_then_deploy(self):
        self.assertEqual(self.cli('--enroll'), 0)
        self.path('config/routing.json').write_text('{"route": 9}\n')
        self.assertEqual(self.cli('--status'), 4)
        self.dirty = ' M config/routing.json'
        with self.assertRaisesRegex(deploy.DeployError, 'uncommitted'):
            self.cli('--adopt', 'config/routing.json')
        self.dirty = ''
        with self.assertRaisesRegex(deploy.DeployError, 'not a managed file'):
            self.cli('--adopt', 'pipeline/cli.py')
        self.assertEqual(self.cli('--adopt', 'config/routing.json'), 0)
        self.assertEqual((self.repo / 'config/routing.json').read_text(), '{"route": 9}\n')
        self.assertTrue(self.path('config/routing.json').is_symlink())
        self.assertIn('rollback to it will be refused', self.out)
        self.assertIn('1 file changed', self.out)
        self.make_commit(B, {'config/routing.json': '{"route": 9}\n'})
        self.head = B
        self.assertEqual(self.cli(), 0)
        self.assert_enrolled(B)
        self.assertEqual(self.cli('--status'), 0)
        with self.assertRaisesRegex(deploy.DeployError, 'does not match its contents'):
            self.cli('--rollback')

    def test_adopt_regular_file_then_deploy_reenrolls(self):
        self.assertEqual(self.cli('--enroll'), 0)
        self.replace_with_regular('config/routing.json', '{"route": 7}\n')
        self.assertEqual(self.cli('--adopt', 'config/routing.json'), 0)
        self.assertEqual((self.repo / 'config/routing.json').read_text(), '{"route": 7}\n')
        self.assertFalse(self.path('config/routing.json').is_symlink())
        self.assertIn('regular file (left in place', self.out)
        self.make_commit(B, {'router/heavy.py': 'print("heavy b")\n'})
        self.head = B
        with self.assertRaisesRegex(deploy.DeployError, 'matches neither'):
            self.cli()
        self.assertEqual(deploy.current_commit(self.base), A)
        self.make_commit(C, {'config/routing.json': '{"route": 7}\n'})
        self.head = C
        self.assertEqual(self.cli(), 0)
        self.assert_enrolled(C)
        self.assertIn('re-enrolled 1 regular files', self.out)
        backup = self.backups()[-1]
        self.assertEqual((backup / 'config/routing.json').read_text(), '{"route": 7}\n')

    def test_enroll_section_dry_run_writes_nothing(self):
        self.assertEqual(self.cli('--enroll'), 0)
        self.path('pipeline/cli.py').write_text(LIVE_EDIT['pipeline/cli.py'])
        self.assertEqual(self.cli('--enroll-section', 'pipeline', '--dry-run'), 0)
        self.assertEqual(self.out.count('would link '), 2)
        self.assertIn('cli.py -> ' + str(self.base / 'current/pipeline/cli.py') + ' (changes', self.out)
        self.assertIn('would change 1 of 2 files: pipeline/cli.py', self.out)
        self.assertIn('not managed, stays a regular file: ' + str(self.live['pipeline'] / 'owners.json'), self.out)
        self.assertIn('"router", "config", "pipeline"', self.out)
        self.assertFalse(deploy.os.path.lexists(self.base / 'enrolled-sections.json'))
        self.assertEqual([path for path in self.backups() if path.name.endswith('-pipeline')], [])
        self.assert_section_regular(A, LIVE_EDIT)

    def test_enroll_section_links_the_section_and_status_is_ok(self):
        self.assertEqual(self.cli('--enroll'), 0)
        self.path('pipeline/cli.py').write_text(LIVE_EDIT['pipeline/cli.py'])
        backup = self.enroll_section()
        self.assertEqual(json.loads((self.base / 'enrolled-sections.json').read_text()), ['router', 'config', 'pipeline'])
        for rel in SECTION_FILES:
            self.assertEqual(os.readlink(self.path(rel)), str(self.base / 'current' / rel))
            self.assertEqual(self.path(rel).read_text(), COMMIT_FILES[rel])
        self.assertFalse(self.path('pipeline/owners.json').is_symlink())
        self.assertEqual((backup / 'pipeline/cli.py').read_text(), LIVE_EDIT['pipeline/cli.py'])
        self.assertFalse((backup / 'pipeline/owners.json').exists())
        self.assertEqual(json.loads((backup / 'ENROLL.json').read_text()), {'commit': A, 'section': 'pipeline'})
        self.assertIn('back out: ', self.out)
        self.assertIn('--undo-enroll-section pipeline ' + str(backup), self.out)
        self.assertEqual(self.cli('--status'), 0)
        self.assertIn('enrolled sections: router, config, pipeline', self.out)
        self.assertIn('files: 6 (6 ok)', self.out)
        with self.assertRaisesRegex(deploy.DeployError, 'already enrolled'):
            self.cli('--enroll-section', 'pipeline')
        with self.assertRaisesRegex(deploy.DeployError, 'unknown section'):
            self.cli('--enroll-section', 'nothing')

    def test_enroll_section_refusals(self):
        with self.assertRaisesRegex(deploy.DeployError, 'needs a current release'):
            self.cli('--enroll-section', 'pipeline')
        self.assertEqual(self.cli('--enroll'), 0)
        self.write_old_metadata(A)
        with self.assertRaisesRegex(deploy.DeployError, 'built before the tool verified section pipeline; deploy first'):
            self.cli('--enroll-section', 'pipeline')
        self.make_commit(C, {'router/heavy.py': 'print("heavy c")\n'})
        self.head = C
        self.assertEqual(self.cli(), 0)
        self.path(SECTION_FILES[1]).unlink()
        with self.assertRaisesRegex(deploy.DeployError, 'run.py \\(missing'):
            self.cli('--enroll-section', 'pipeline')
        self.assertFalse(deploy.os.path.lexists(self.base / 'enrolled-sections.json'))
        self.assertFalse(self.path(SECTION_FILES[0]).is_symlink())

    def test_deploy_upgrades_old_release_metadata(self):
        self.assertEqual(self.cli('--enroll'), 0)
        self.write_old_metadata(A)
        self.assertEqual(self.cli('--status'), 0)
        self.make_commit(B, {'router/heavy.py': 'print("heavy b")\n'})
        self.head = B
        self.assertEqual(self.cli(), 0)
        self.assertEqual(self.cli('--rollback'), 0)
        self.assert_enrolled(A)
        self.head = A
        self.assertEqual(self.cli(), 0)
        self.assertEqual(json.loads((self.base / 'releases' / A / 'DEPLOY.json').read_text())['sections'],
                         list(self.live))
        self.assertEqual(self.cli('--enroll-section', 'pipeline'), 0)

    def test_enroll_section_failure_restores_everything(self):
        self.assertEqual(self.cli('--enroll'), 0)
        self.path('pipeline/cli.py').write_text(LIVE_EDIT['pipeline/cli.py'])
        real = deploy.link_live
        calls = []
        def failing(rel, expected, live=None):
            calls.append(rel)
            if len(calls) == 2:
                raise deploy.DeployError('injected failure')
            return real(rel, expected, live)
        with patch.object(deploy, 'link_live', side_effect=failing):
            with self.assertRaisesRegex(deploy.DeployError, 'enroll section failed: injected failure; restored 1 files'):
                self.cli('--enroll-section', 'pipeline')
        self.assert_section_regular(A, LIVE_EDIT)
        self.assertEqual(deploy.enrolled(self.base), ['router', 'config'])
        self.assert_enrolled(A)

    def test_undo_enroll_section_can_be_rerun(self):
        self.assertEqual(self.cli('--enroll'), 0)
        self.path('pipeline/cli.py').write_text(LIVE_EDIT['pipeline/cli.py'])
        backup = self.enroll_section()
        with self.assertRaisesRegex(deploy.DeployError, 'not a backup of section pipeline'):
            self.cli('--undo-enroll-section', 'pipeline', str(self.backups()[0]))
        self.assertEqual(self.cli('--undo-enroll-section', 'pipeline', str(backup)), 0)
        self.assertIn('restored 2 files of section pipeline', self.out)
        self.assert_section_regular(A, LIVE_EDIT)
        self.assertEqual(deploy.enrolled(self.base), ['router', 'config'])
        self.assert_enrolled(A)
        self.assertEqual(self.cli('--undo-enroll-section', 'pipeline', str(backup)), 0)
        self.assertIn('restored 0 files', self.out)
        self.assertEqual(self.cli('--status'), 0)
        self.assertIn('not enrolled: pipeline', self.out)

    def test_undo_enroll_and_unenroll_with_an_enrolled_section(self):
        self.assertEqual(self.cli('--enroll'), 0)
        [full] = self.backups()
        backup = self.enroll_section()
        with self.assertRaisesRegex(deploy.DeployError, 'enrolled after this backup; undo them first: .*--undo-enroll-section pipeline ' + str(backup)):
            self.cli('--undo-enroll', str(full))
        with self.assertRaisesRegex(deploy.DeployError, 'use --undo-enroll-section pipeline'):
            self.cli('--undo-enroll', str(backup))
        self.assert_enrolled(A)
        self.path(SECTION_FILES[0]).write_text(COMMIT_FILES[SECTION_FILES[0]] + '// live edit\n')
        self.assertEqual(self.cli('--status'), 4)
        self.assertIn('differs: ' + SECTION_FILES[0], self.out)
        self.assertEqual(self.cli('--adopt', SECTION_FILES[0]), 0)
        self.assertTrue((self.repo / SECTION_FILES[0]).read_text().endswith('// live edit\n'))
        (self.base / 'releases' / A / SECTION_FILES[0]).write_text(COMMIT_FILES[SECTION_FILES[0]])
        self.assertEqual(self.cli('--unenroll'), 0)
        self.assertIn('unenrolled 6 files', self.out)
        self.assertIn('enrolled sections stay recorded (router, config, pipeline)', self.out)
        self.assert_regular(A)
        self.assertFalse(self.path(SECTION_FILES[0]).is_symlink())
        self.assertEqual(self.cli('--enroll'), 0)
        self.assertIn('files 6', self.out)
        self.assert_enrolled(A)
        [again] = [path for path in self.backups() if path not in (full, backup)]
        self.assertEqual(json.loads((again / 'ENROLL.json').read_text())['sections'], ['router', 'config', 'pipeline'])


def github_statuses(posts):
    """`gh api` over the commit statuses `posts` ((login, context, state), oldest first) as GitHub serves them: the
    list endpoint newest first with each creator, the combined endpoint the newest per context with no creator."""
    def run(argv, **kwargs):
        newest = [{'context': context, 'state': state, 'creator': {'login': login}}
                  for login, context, state in reversed(posts)]
        if argv[2].split('?')[0].endswith('/statuses'):
            return deploy.subprocess.CompletedProcess(argv, 0, json.dumps(newest), '')
        first = {}
        for row in newest:
            first.setdefault(row['context'], dict(row, creator=None))
        return deploy.subprocess.CompletedProcess(argv, 0, json.dumps({'statuses': list(first.values())}), '')
    return patch.object(deploy.subprocess, 'run', side_effect=run)


class GateGreenTest(unittest.TestCase):
    """deploy.py refuses a main that the required pre-merge check did not pass. only a status that
    the site's gate_publisher posted counts; any account with write access can post the context."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        site = Path(folder.name) / 'site.json'
        site.write_text(json.dumps({'gate_publisher': 'Gate-Bot'}))
        env = patch.dict(os.environ, {'COMPUTE_SITE_CONFIG': str(site)})
        env.start()
        self.addCleanup(env.stop)

    def test_the_publisher_success_passes_in_any_letter_case(self):
        for context in (deploy.GATE_CONTEXT, deploy.BATCH_CONTEXT):
            with self.subTest(context=context), github_statuses([('gate-bot', context, 'success'), ('ci', 'other', 'failure')]):
                deploy.verify_green('a' * 40, context)

    def test_pending_failure_missing_and_another_login_refuse(self):
        for context in (deploy.GATE_CONTEXT, deploy.BATCH_CONTEXT):
            for posts, word in (([('gate-bot', context, 'pending')], 'pending'),
                                ([('gate-bot', context, 'failure'), ('mallory', context, 'success')], 'failure'),
                                ([('gate-bot', context, 'failure')], 'failure'),
                                ([('gate-bot', 'other', 'success')], 'missing'),
                                ([('mallory', context, 'success')], 'missing')):
                with self.subTest(context=context, posts=posts), github_statuses(posts), \
                        self.assertRaisesRegex(deploy.DeployError, 'not green: %s is %s' % (context, word)):
                    deploy.verify_green('b' * 40, context)

    def test_deploy_waits_for_the_status_that_the_merge_batch_posts(self):
        batch = (Path(deploy.__file__).resolve().parent / 'pipeline' / 'merge_batch.py').read_text()
        self.assertIn("STATUS = '%s'" % deploy.BATCH_CONTEXT, batch)

    def test_the_context_in_messages_is_the_one_read(self):
        self.assertEqual(deploy.GATE_CONTEXT, deploy.GATE_STATUS.CONTEXT)

    def test_unreadable_status_or_publisher_refuses(self):
        (Path(os.environ['COMPUTE_SITE_CONFIG'])).write_text('{}')
        with github_statuses([('gate-bot', deploy.GATE_CONTEXT, 'success')]), \
                self.assertRaisesRegex(deploy.DeployError, 'cannot read.*gate_publisher'):
            deploy.verify_green('c' * 40, deploy.BATCH_CONTEXT)

    def test_unreadable_status_refuses(self):
        with patch.object(deploy.subprocess, 'run', side_effect=deploy.subprocess.CalledProcessError(1, 'gh')), \
                self.assertRaisesRegex(deploy.DeployError, 'cannot read the ci-cd/batch status'):
            deploy.verify_green('c' * 40, deploy.BATCH_CONTEXT)

    def test_deploy_checks_before_archiving_and_dry_run_skips(self):
        args = deploy.argparse.Namespace(baseline=None, dry_run=False)
        with patch.object(deploy, 'current_commit', return_value='d' * 40), \
             patch.object(deploy, 'gate_state', return_value='pending'), \
             patch.object(deploy, 'verify_live_base') as base, self.assertRaisesRegex(deploy.DeployError, 'not green'):
            deploy.deploy(args, 'e' * 40)
        base.assert_not_called()
        args.dry_run = True
        with patch.object(deploy, 'current_commit', return_value='d' * 40), \
             patch.object(deploy, 'gate_state', side_effect=AssertionError('dry run must not ask')), \
             patch.object(deploy, 'verify_live_base', side_effect=deploy.DeployError('stop here')), \
             self.assertRaisesRegex(deploy.DeployError, 'stop here'):
            deploy.deploy(args, 'e' * 40)


if __name__ == '__main__':
    unittest.main()
