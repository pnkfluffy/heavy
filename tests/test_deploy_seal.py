"""The seal of a release (DEPLOY.json) covers what a host runs from releases/<commit>/: every source file, also
outside the linked sections (plugs/, dashboard/, deploy.py), and the bytecode that the build compiled."""
import contextlib
import json
import marshal
import os
import shutil
import subprocess
import sys
import unittest
from unittest import mock

from deploy_sandbox import ARGS, NEW, OLD, host, load_deploy, write_tree

deploy = load_deploy('deploy_seal_under_test')
C = 'c' * 40
FILES = {'router/heavy.py': 'X = 1\n', 'router/m.py': 'print("tested code")\n', 'config/routing.json': '{}\n',
         'pipeline/p.py': 'P = 1\n', 'dashboard/factory/server.py': 'print("tested dashboard")\n',
         'plugs/a/run.py': 'print("tested plug")\n', 'deploy.py': '# deploy\n'}
TAG = sys.implementation.cache_tag


def untested(release):
    return marshal.dumps(compile('print("UNTESTED bytecode")\n', str(release / 'router/m.py'), 'exec'))


def change_plug(release):
    (release / 'plugs/a/run.py').write_text('print("UNTESTED plug")\n')


def change_dashboard(release):
    (release / 'dashboard/factory/server.py').write_text('print("UNTESTED dashboard")\n')


def change_bytecode(release):
    cache = release / 'router/__pycache__' / ('m.%s.pyc' % TAG)
    cache.write_bytes(cache.read_bytes()[:16] + untested(release))


def add_bytecode_beside_source(release):
    (release / 'router/json.pyc').write_bytes(b'\0' * 16 + untested(release))


def add_bytecode_for_this_python(release):
    (release / 'router/__pycache__' / ('extra.%s.pyc' % TAG)).write_bytes(b'\0' * 16 + untested(release))


def imports_m(release):
    return subprocess.run([sys.executable, '-I', '-c', 'import sys; sys.path.insert(0, sys.argv[1]); import m',
                           str(release / 'router')], capture_output=True, text=True).stdout.strip()


class SealTest(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        self.box = stack.enter_context(host(deploy))
        self.tree = write_tree(self.box.root / 'tested', FILES)
        self.releases = self.box.base / 'releases'

    def build(self):
        return deploy.build_release(C, self.tree, self.releases)[0]

    def test_receiver_refuses_uncompilable_source_before_publishing_or_switching(self):
        self.box.enroll()
        shipped = write_tree(self.box.root / 'shipped', self.box.trees[NEW])
        (shipped / 'router/n.py').write_text('N =\n')
        with mock.patch.object(deploy, 'REPO', shipped):
            with self.assertRaisesRegex(OSError, 'compile'):
                self.box.run(deploy.receive, NEW, deploy.release_hash(shipped))
            self.assertFalse((self.releases / NEW).exists())
            self.assertEqual(self.box.state(), 'OLD-OK')
            write_tree(shipped, self.box.trees[NEW])
            self.assertEqual(self.box.run(deploy.receive, NEW, deploy.release_hash(shipped)), 0)
            self.assertEqual(self.box.state(), 'NEW-OK')

    def test_the_release_hash_that_a_receiving_host_checks_covers_every_source_file(self):
        tested = deploy.release_hash(self.tree)
        for rel in ('plugs/a/run.py', 'dashboard/factory/server.py', 'deploy.py', 'router/m.py'):
            with self.subTest(rel=rel):
                shipped = write_tree(self.box.root / 'shipped' / rel.replace('/', '-'), dict(FILES, **{rel: '# changed\n'}))
                self.assertNotEqual(deploy.release_hash(shipped), tested)
        cached = write_tree(self.box.root / 'shipped-cache', FILES)
        write_tree(cached, {'router/__pycache__/site_config.%s.pyc' % TAG: 'written when the shipped deploy.py ran'})
        self.assertEqual(deploy.release_hash(cached), tested)

    def test_a_release_whose_code_or_bytecode_changed_is_refused_for_rollback_and_for_reuse(self):
        for change in (change_plug, change_dashboard, change_bytecode, add_bytecode_beside_source,
                       add_bytecode_for_this_python):
            with self.subTest(change=change.__name__):
                shutil.rmtree(self.releases, ignore_errors=True)
                release = self.build()
                self.assertEqual(sorted(deploy.check_release(C)[1]), ['config/routing.json', 'router/heavy.py', 'router/m.py'])
                change(release)
                with self.assertRaises(deploy.DeployError):
                    deploy.check_release(C)
                with self.assertRaises(deploy.DeployError):
                    self.build()

    def test_the_cache_of_another_python_is_not_part_of_the_seal(self):
        release = self.build()
        (release / 'router/__pycache__/m.cpython-00.pyc').write_bytes(b'written by another interpreter at run time')
        (release / 'router/__pycache__' / ('m.%s.opt-1.pyc' % TAG)).write_bytes(b'written by python -O at run time')
        deploy.check_release(C)
        self.assertEqual(self.build(), release)

    def test_sealed_bytecode_follows_the_source_bytes_and_not_its_time(self):
        release = self.build()
        os.utime(release / 'router/m.py', (1, 1))
        self.assertEqual(imports_m(release), 'tested code')
        deploy.check_release(C)

    def as_before_the_seal(self, release, commit):
        """The DEPLOY.json and the bytecode of a release that the tool built before seal 2."""
        sections = list(deploy.SECTIONS)
        legacy = deploy.digest(deploy.manifest(release, deploy.release_links(), sections))
        (release / 'DEPLOY.json').write_text(json.dumps({'commit': commit, 'live_hash': legacy, 'sections': sections}) + '\n')

    def test_a_release_from_before_the_seal_is_sealed_again_from_its_tested_sources(self):
        release = self.build()
        self.as_before_the_seal(release, C)
        change_bytecode(release)
        deploy.check_release(C)
        self.assertEqual(self.build(), release)
        self.assertEqual(imports_m(release), 'tested code')
        change_bytecode(release)
        with self.assertRaises(deploy.DeployError):
            deploy.check_release(C)

    def test_a_release_from_before_the_seal_with_other_sources_is_not_reused(self):
        release = self.build()
        self.as_before_the_seal(release, C)
        change_plug(release)
        with self.assertRaisesRegex(deploy.DeployError, 'differ from commit'):
            self.build()

    def test_compilation_failure_leaves_the_old_release_metadata_unsealed(self):
        release = self.build()
        for tree in (self.tree, release):
            (tree / 'router/m.py').write_text('def broken(\n')
        self.as_before_the_seal(release, C)
        metadata = release / 'DEPLOY.json'
        original = metadata.read_bytes()
        with self.assertRaisesRegex(OSError, 'compile'):
            self.build()
        self.assertEqual(metadata.read_bytes(), original)


class RollbackToOlderSealTest(unittest.TestCase):
    def test_rollback_to_a_release_from_before_the_seal_still_works(self):
        with host(deploy) as box:
            box.enroll()
            SealTest.as_before_the_seal(self, box.base / 'releases' / OLD, OLD)
            box.run(deploy.deploy, ARGS, NEW)
            self.assertEqual(box.state(), 'NEW-OK')
            box.run(deploy.rollback, None)
            self.assertEqual(box.state(), 'OLD-OK')


if __name__ == '__main__':
    unittest.main()
