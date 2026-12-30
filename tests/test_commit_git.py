"""Required Git state is separate behaviour, OFF until product canary checks."""
import contextlib
import dataclasses
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'router'))
import fast_tools
import project_git
import heavy
from remote import cr_remote as r
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

fast_tools.install()
NO_LIVE_PROCESSES = dict(process_copy_paths=[], copy_has_process=False)    # tests/test_copy_busy.py runs the scan


def git(path, *args):
    return subprocess.run(['git', '-c', 'user.name=fixture', '-c', 'user.email=fixture@example.invalid',
                           '-C', str(path), *args], check=True, capture_output=True).stdout.decode().strip()


def files_under(path):
    """Job-visible file bytes, type and mode, without following links."""
    result = {}
    for directory, children, files in os.walk(path, followlinks=False):
        for name in children + files:
            p = Path(directory) / name
            rel = str(p.relative_to(path))
            if p.is_symlink():
                result[rel] = ('link', os.readlink(p))
            elif p.is_file():
                result[rel] = ('file', p.stat().st_mode & 0o777, p.read_bytes())
            else:
                result[rel] = ('dir', p.stat().st_mode & 0o777)
    return result


SEEDS = {}


def setUpModule():
    temp = tempfile.TemporaryDirectory()
    SEEDS['temp'] = temp
    base = Path(temp.name) / 'required'
    source = base / 'source'
    source.mkdir(parents=True)
    git(source, 'init', '-q')
    git(source, 'remote', 'add', 'origin', 'https://github.com/fixture/repo.git')
    (source / 'tests').mkdir()
    (source / 'tests/check.py').write_text('source\n')
    (source / '.gitignore').write_text('node_modules/\ndist/\n')
    (source / 'not-in-snapshot.txt').write_text('omitted\n')
    git(source, 'add', '-A')
    git(source, 'commit', '-qm', 'parent')
    parent = git(source, 'rev-parse', 'HEAD')
    (source / 'tests/check.py').write_text('job commit\n')
    git(source, 'commit', '-qam', 'job')
    (base / 'mirrors').mkdir()
    subprocess.run(['git', 'clone', '--bare', '-q', str(source), str(base / 'mirrors/fixture__repo.git')], check=True)
    SEEDS['required'] = base, parent, git(source, 'rev-parse', 'HEAD')
    caller = Path(temp.name) / 'cli/caller'
    caller.mkdir(parents=True)
    git(caller, 'init', '-q')
    git(caller, 'commit', '--allow-empty', '-qm', 'pinned checkout')
    origin = caller.parent / 'fixture/repo.git'
    origin.mkdir(parents=True)
    git(origin, 'init', '-q', '--bare')
    git(caller, 'remote', 'add', 'origin', str(origin))
    git(caller, 'push', 'origin', 'HEAD:refs/heads/' + ComparisonBaseCLI.branch,
        'HEAD:refs/heads/unrelated', 'HEAD:refs/tags/unrelated')
    git(caller, 'update-ref', '-d', ComparisonBaseCLI.tracking_ref)
    git(caller, 'update-ref', '-d', 'refs/remotes/origin/unrelated')
    SEEDS['cli'] = caller.parent, git(caller, 'rev-parse', 'HEAD')


def tearDownModule():
    SEEDS.pop('temp').cleanup()


def copy_seed(seed, base, config, old, new):
    """A private copy of a module seed, its Git config naming the copy's own paths."""
    shutil.copytree(seed, base, symlinks=True, dirs_exist_ok=True)
    path = base / config
    path.write_text(path.read_text().replace(str(old), str(new)))


class RequiredGit(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name)
        self.source = self.base / 'source'
        seed, self.parent, self.sha = SEEDS['required']
        self.mirror = self.base / 'mirrors/fixture__repo.git'
        copy_seed(seed, self.base, 'mirrors/fixture__repo.git/config', seed / 'source', self.source)
        self.wt = self.base / 'wt/copy'
        shutil.copytree(self.source, self.wt, ignore=shutil.ignore_patterns('.git'))
        (self.wt / '.heavy').mkdir()
        self.files = ['.gitignore', 'tests/check.py', 'not-in-snapshot.txt']
        self.manifest()
        (self.base / 'results').mkdir()
        self.header = dict(job_id='fixture-one', wt_name='copy', rel_cwd='.', targets=['.'],
                           copy_hygiene=dict(mode='off', ignored='shadow', git_state='required'),
                           commit_git=dict(commit=self.sha, mirror=self.mirror.name, snapshot=False))
        for patch in (mock.patch.object(r, 'BASE', str(self.base)), *(
                mock.patch.object(r, name, return_value=value) for name, value in NO_LIVE_PROCESSES.items())):
            patch.start()
            self.addCleanup(patch.stop)

    def manifest(self):
        (self.wt / '.heavy/manifest').write_text(json.dumps(dict(files=self.files)))

    def prepare(self):
        with contextlib.redirect_stderr(io.StringIO()):
            return r.prepare_commit_git(str(self.wt), self.header)

    def check_git(self):
        self.assertEqual(git(self.wt, 'rev-parse', 'HEAD'), self.sha)
        self.assertEqual(git(self.wt, 'status', '--porcelain'), '')
        self.assertEqual(git(self.wt, 'log', '-1', '--format=%H'), self.sha)
        self.assertIn('tests/check.py', git(self.wt, 'ls-files').splitlines())
        self.assertEqual(git(self.wt, 'diff', '--name-only', self.parent), 'tests/check.py')
        r.verify_commit_git(str(self.wt), self.header)

    def test_worktree_and_ref_copy_get_complete_git_in_shadow(self):
        self.prepare()
        self.check_git()
        self.assertIn('.git', r.owned_git_paths(str(self.wt)))
        r.finish_copy_git(str(self.wt), self.header)
        self.check_git()  # job end never removes the replacement

    def test_the_report_goes_to_the_results_file_and_not_to_the_job_output(self):
        output = io.StringIO()
        with contextlib.redirect_stderr(output):
            r.prepare_commit_git(str(self.wt), self.header)
        self.assertNotIn('commit-git', output.getvalue())
        report = json.loads((self.base / 'results' / 'fixture-one.git-state.json').read_text())
        self.assertEqual(report['commit'], self.sha)

    def test_pinned_copy_keeps_real_merge_base_with_a_shallow_seed(self):
        from git_seed_common import pinned_history

        git(self.source, 'checkout', '--detach', self.parent)
        (self.source / 'main-only.txt').write_text('main\n')
        git(self.source, 'add', 'main-only.txt')
        git(self.source, 'commit', '-qm', 'advance main')
        main = git(self.source, 'rev-parse', 'HEAD')
        git(self.source, 'update-ref', 'refs/remotes/origin/main', main)
        (self.source / 'feat-only.txt').write_text('feature tip\n')
        git(self.source, 'add', 'feat-only.txt')
        git(self.source, 'commit', '-qm', T('advance feat/{app}'))
        feat = git(self.source, 'rev-parse', 'HEAD')
        git(self.source, 'update-ref', 'refs/remotes/origin/release/canary', feat)
        expected_tree = git(self.source, 'merge-tree', '--write-tree', feat, self.sha)
        linked = self.base / 'linked'
        git(self.source, 'worktree', 'add', '--detach', str(linked), self.sha)

        shallow = self.mirror.with_name('shallow.git')
        git(self.mirror.parent, 'init', '--bare', '-q', str(shallow))
        git(shallow, 'fetch', '--depth=1', str(linked), self.sha)
        self.assertNotEqual(subprocess.run(
            ['git', '-C', str(shallow), 'cat-file', '-e', main], capture_output=True).returncode, 0)

        def source_git(*args, check=True, timeout=30, **kwargs):
            return subprocess.run(['git', '-C', str(linked), *args], capture_output=True,
                                  check=check, timeout=timeout, **kwargs)

        history, objects = pinned_history(self.sha, source_git, {
            'refs/remotes/origin/main': main, 'refs/remotes/origin/release/canary': feat,
        })
        pack = self.wt / '.heavy/git-history.pack'
        pack.write_bytes(source_git('pack-objects', '--stdout', input=b'\n'.join(objects) + b'\n').stdout)
        git(self.wt, 'init', '-q')
        self.assertNotEqual(subprocess.run(
            ['git', '-C', str(self.wt), 'rev-parse', '--verify', 'HEAD'], capture_output=True).returncode, 0)
        policy = dict(mode='off', ignored='shadow', git_state='off')
        (self.base / 'tmp').mkdir()
        (self.base / 'tmp/copy-policy.json').write_text(json.dumps(policy))
        self.header.update(wt_name='ovl-fixture-one', overlay={'enabled': True}, copy_hygiene=policy,
                           commit_git=dict(commit=self.sha, mirror=shallow.name, pinned=True, **history))
        r.apply_copy_hygiene_policy(self.header)
        self.prepare()
        self.check_git()
        self.assertEqual(git(self.wt, 'rev-parse', 'origin/main'), main)
        self.assertEqual(git(self.wt, 'merge-base', 'HEAD', 'origin/main'), self.parent)
        self.assertEqual(git(self.wt, 'diff-tree', '--no-commit-id', '--name-only', '-r', 'HEAD'), 'tests/check.py')
        self.assertEqual(git(self.wt, 'show', main + ':main-only.txt'), 'main')
        self.assertEqual(git(self.wt, 'rev-parse', 'origin/release/canary'), feat)
        self.assertEqual(git(self.wt, 'merge-base', 'HEAD', 'origin/release/canary'), self.parent)
        self.assertEqual(git(self.wt, 'merge-tree', '--write-tree', 'origin/release/canary', 'HEAD'), expected_tree)
        self.assertFalse(pack.exists())
        self.assertNotEqual(subprocess.run(
            ['git', '-C', str(shallow), 'cat-file', '-e', main], capture_output=True).returncode, 0)
        git(self.wt, 'update-ref', 'refs/remotes/origin/release/canary', self.parent)
        with self.assertRaisesRegex(RuntimeError, 'origin/release/canary verification failed'):
            r.verify_commit_git(str(self.wt), self.header)
        git(self.wt, 'update-ref', 'refs/remotes/origin/release/canary', feat)
        git(self.wt, 'update-ref', 'refs/remotes/origin/main', self.parent)
        with self.assertRaisesRegex(RuntimeError, 'origin/main verification failed'):
            r.verify_commit_git(str(self.wt), self.header)

    def test_snapshot_plain_file_fallback_without_seed_state(self):
        # A partial snapshot, no .git and NO .heavy/git-seed or git-index.
        (self.wt / 'not-in-snapshot.txt').unlink()
        (self.wt / '.heavy-seed.json').write_text(json.dumps(dict(worktree=str(self.source), commit=self.sha)))
        self.files = ['.gitignore', 'tests/check.py', '.heavy-seed.json']
        self.manifest()
        self.header['commit_git']['snapshot'] = True
        self.prepare()
        self.check_git()
        self.assertIn('not-in-snapshot.txt', git(self.wt, 'ls-files').splitlines())
        self.assertFalse((self.wt / 'not-in-snapshot.txt').exists())

    def test_missing_mirror_refuses_and_keeps_previous_git(self):
        git(self.wt, 'init', '-q')
        before = files_under(self.wt / '.git')
        self.header['commit_git']['mirror'] = 'missing.git'
        with self.assertRaisesRegex(RuntimeError, 'host mirror missing'):
            self.prepare()
        self.assertEqual(files_under(self.wt / '.git'), before)

    def test_missing_head_blob_refuses_before_replacement(self):
        git(self.wt,'init','-q')
        before=files_under(self.wt/'.git')
        oid=git(self.mirror,'rev-parse',self.sha+':tests/check.py')
        (self.mirror/'objects'/oid[:2]/oid[2:]).unlink()
        with self.assertRaisesRegex(RuntimeError,'tree/blob objects'):
            self.prepare()
        self.assertEqual(files_under(self.wt/'.git'),before)

    def test_missing_commit_refuses_and_keeps_previous_git(self):
        git(self.wt, 'init', '-q')
        before = files_under(self.wt / '.git')
        self.header['commit_git']['commit'] = '1' * 40
        with self.assertRaisesRegex(RuntimeError, 'unavailable from host mirror'):
            self.prepare()
        self.assertEqual(files_under(self.wt / '.git'), before)

    def test_job_git_is_replaced_only_after_replacement_is_verified(self):
        git(self.wt, 'init', '-q')
        (self.wt / '.git/info/exclude').write_text('tests/\n')
        git(self.wt, 'add', '-A')
        git(self.wt, 'commit', '-qm', 'wrong fixture')
        fixture_sha = git(self.wt, 'rev-parse', 'HEAD')
        self.assertNotEqual(fixture_sha, self.sha)
        self.prepare()
        self.check_git()
        self.assertFalse((self.wt / '.heavy/git-state-previous').exists())

    def test_dirty_commit_input_refuses_without_rewriting_it_or_old_git(self):
        git(self.wt, 'init', '-q')
        before = files_under(self.wt / '.git')
        (self.wt / 'tests/check.py').write_text('intended uncommitted change\n')
        with self.assertRaisesRegex(RuntimeError, 'dirty before execution'):
            self.prepare()
        self.assertEqual((self.wt / 'tests/check.py').read_text(), 'intended uncommitted change\n')
        self.assertEqual(files_under(self.wt / '.git'), before)
        self.assertNotEqual(subprocess.run(['git', '--git-dir=' + str(self.mirror), 'show-ref', '--verify',
                                           'refs/heavy-jobs/fixture-one'], capture_output=True).returncode, 0)

    def test_untracked_stray_is_not_hidden_by_old_git_excludes(self):
        git(self.wt, 'init', '-q')
        (self.wt / '.git/info/exclude').write_text('tests/\n')
        (self.wt / 'tests/earlier-job.py').write_text('stray')
        with self.assertRaisesRegex(RuntimeError, 'earlier-job.py'):
            self.prepare()
        self.assertTrue((self.wt / 'tests/earlier-job.py').exists())  # shadow removes nothing

    def test_remote_ref_without_manifest_uses_mirror_commit_and_declared_inputs(self):
        (self.wt / '.heavy/manifest').unlink()
        (self.wt / '.heavy/git-seed').write_text(json.dumps(dict(sha=self.sha, mirror=self.mirror.name)))
        (self.wt / 'input.json').write_text('declared input')
        self.header['remote_ref'] = dict(inputs=[dict(path='input.json')])
        self.prepare()
        self.check_git()

    def test_old_git_link_is_replaced_without_following_or_changing_target(self):
        outside = self.base / 'outside'
        outside.mkdir()
        (outside / 'keep').write_text('owner')
        (self.wt / '.git').symlink_to(outside, target_is_directory=True)
        self.prepare()
        self.check_git()
        self.assertEqual((outside / 'keep').read_text(), 'owner')
        self.assertFalse((self.wt / '.git').is_symlink())

    def test_sparse_snapshot_does_not_hide_undeclared_tracked_runtime_file(self):
        self.files.remove('not-in-snapshot.txt')
        self.manifest()
        self.header['commit_git']['snapshot'] = True
        with self.assertRaisesRegex(RuntimeError, 'undeclared tracked snapshot path'):
            self.prepare()

    def test_dependency_hook_cannot_change_index_without_refusal(self):
        self.prepare()
        (self.wt / 'tests/check.py').write_text('fixture')
        git(self.wt, 'add', 'tests/check.py')
        with self.assertRaisesRegex(RuntimeError, 'changed during dependency preparation'):
            r.verify_commit_git(str(self.wt), self.header)

    def test_linked_ref_worktree_descriptor_uses_its_common_repo(self):
        linked = self.base / 'linked-ref'
        git(self.source, 'worktree', 'add', '--detach', str(linked), self.sha)
        self.assertTrue((linked / '.git').is_file())
        cfg = dict(sync=dict(copy_hygiene=dict(git_state='required')))
        self.assertEqual(heavy.commit_git_request(cfg, str(linked), facts=dict(ref='HEAD',commit=self.sha)),
                         dict(commit=self.sha,mirror='fixture__repo.git',snapshot=False))

    def test_two_copies_have_private_indexes_while_sharing_one_mirror(self):
        from concurrent.futures import ThreadPoolExecutor
        second = self.base / 'wt/second'
        shutil.copytree(self.wt, second)
        (second / 'tests/check.py').write_text('source\n')
        header = dict(self.header,job_id='fixture-second',wt_name='second',
                      commit_git=dict(commit=self.parent,mirror=self.mirror.name,snapshot=False))
        with ThreadPoolExecutor(max_workers=2) as pool, contextlib.redirect_stderr(io.StringIO()):
            a = pool.submit(r.prepare_commit_git,str(self.wt),self.header)
            b = pool.submit(r.prepare_commit_git,str(second),header)
            a.result(); b.result()
        self.assertEqual(git(self.wt,'rev-parse','HEAD'),self.sha)
        self.assertEqual(git(second,'rev-parse','HEAD'),self.parent)
        self.assertEqual(git(self.wt,'status','--porcelain'),'')
        self.assertEqual(git(second,'status','--porcelain'),'')
        self.assertNotEqual((self.wt/'.git/index').stat().st_ino,(second/'.git/index').stat().st_ino)


    def test_unknown_commit_git_is_refused_instead_of_removed(self):
        git(self.wt,'init','-q')
        before=files_under(self.wt/'.git')
        self.header.pop('commit_git')
        self.header['copy_hygiene'].update(mode='enforce')
        with self.assertRaisesRegex(RuntimeError,'without a replacement'):
            r.copy_hygiene(str(self.wt),self.header)
        self.assertEqual(files_under(self.wt/'.git'),before)

    def test_named_origin_base_ref_and_its_pin_are_private_and_retired(self):
        name='refs/remotes/origin/feat/example'
        self.header['commit_git']['refs']={name:self.parent}
        self.prepare()
        self.assertEqual(git(self.wt,'rev-parse','origin/feat/example'),self.parent)
        self.assertEqual(git(self.wt,'diff','--name-only','origin/feat/example'),'tests/check.py')
        pins=git(self.mirror,'for-each-ref','--format=%(refname)','refs/heavy-jobs/').splitlines()
        self.assertEqual(len(pins),2)
        r.finish_copy_git(str(self.wt),self.header)
        self.assertEqual(git(self.mirror,'for-each-ref','--format=%(refname)','refs/heavy-jobs/'),'')
        self.check_git()

    def test_client_preserves_actual_named_origin_ref_values(self):
        name='refs/remotes/origin/feat/example'
        git(self.source,'update-ref',name,self.parent)
        cfg=dict(sync=dict(copy_hygiene=dict(git_state='required')))
        request=heavy.commit_git_request(cfg,str(self.source))
        self.assertEqual(request['refs'],{name:self.parent})
        self.assertNotEqual(request['refs'][name],request['commit'])

    def test_default_copy_scans_all_candidate_patches_against_registered_base(self):
        git(self.source, 'update-ref', 'refs/remotes/origin/release', self.parent)
        git(self.source, 'update-ref', 'refs/remotes/origin/main', self.sha)
        (self.source / 'temporary.txt').write_text('intermediate fixture\n')
        git(self.source, 'add', 'temporary.txt')
        git(self.source, 'commit', '-qm', 'add temporary fixture')
        intermediate = git(self.source, 'rev-parse', 'HEAD')
        git(self.source, 'rm', '-q', 'temporary.txt')
        git(self.source, 'commit', '-qm', 'remove temporary fixture')
        head = git(self.source, 'rev-parse', 'HEAD')
        cfg = {'project_base_branches': {'fixture__repo': 'release'}}
        self.assertEqual(heavy.default_job_git_revisions(str(self.source), cfg), (head, self.parent))
        self.header['copy_hygiene']['git_state'] = 'off'
        (self.base / 'tmp').mkdir()
        (self.base / 'tmp/copy-policy.json').write_text(json.dumps(self.header['copy_hygiene']))
        (self.wt / 'tests/check.py').write_text('dirty worktree input\n')

        def transfer(pack, _copy, _size):
            shutil.copyfile(pack, self.wt / '.heavy' / Path(pack).name)

        backend = heavy.SSHBackend('fixture', {}, {})
        for borrowed in (False, True):
            with self.subTest(borrowed=borrowed):
                if borrowed:
                    git(self.mirror, 'fetch', str(self.source), head)
                    backend.last_git_seed = dict(hit=True, commit=head[:12], mirror=self.mirror.stem)
                with mock.patch.object(backend, 'ship_git_history', side_effect=transfer):
                    self.header['commit_git'] = backend.stage_pinned_git(
                        str(self.source), 'copy', head, job_history=(self.parent, self.header['job_id']))
                r.apply_copy_hygiene_policy(self.header)
                self.prepare()
                self.assertEqual(git(self.wt, 'rev-parse', 'HEAD'), head)
                self.assertEqual(git(self.wt, 'merge-base', 'HEAD', self.parent), self.parent)
                self.assertEqual(git(self.wt, 'rev-parse', '--is-shallow-repository'), 'true')
                self.assertEqual(git(self.wt, 'rev-list', self.parent + '..HEAD').splitlines(),
                                 [head, intermediate, self.sha])
                patch = git(self.wt, 'log', '-p', self.parent + '..HEAD')
                self.assertIn('+intermediate fixture', patch)
                self.assertIn('-intermediate fixture', patch)
                self.assertEqual((self.wt / 'tests/check.py').read_text(), 'dirty worktree input\n')
                r.verify_commit_git(str(self.wt), self.header)
                r.finish_copy_git(str(self.wt), self.header)

    def test_default_shallow_copy_borrows_head_when_it_is_the_base(self):
        backend = heavy.SSHBackend('fixture', {}, {})
        backend.last_git_seed = dict(hit=True, commit=self.sha[:12], mirror=self.mirror.stem)
        with mock.patch.object(backend, 'ship_git_history') as transfer:
            self.header['commit_git'] = backend.stage_pinned_git(
                str(self.source), 'copy', self.sha, job_history=(self.sha, self.header['job_id']))
        transfer.assert_not_called()
        self.prepare()
        self.assertEqual(git(self.wt, 'rev-list', 'HEAD'), self.sha)
        self.assertEqual(git(self.wt, 'ls-files').splitlines(), sorted(self.files))

    def test_default_git_copy_respects_never_sync_policy_for_historical_paths(self):
        (self.source / '.env').write_text('example fixture\n')
        git(self.source, 'add', '.env')
        git(self.source, 'commit', '-qm', 'add excluded fixture')
        git(self.source, 'rm', '-q', '.env')
        git(self.source, 'commit', '-qm', 'remove excluded fixture')
        head = git(self.source, 'rev-parse', 'HEAD')
        backend = heavy.SSHBackend('fixture', {}, {'sync': {'never_sync_globs': ['.env']}})
        with mock.patch.object(backend, 'ship_git_history') as transfer:
            with self.assertRaisesRegex(heavy.RemoteRefRefused, 'git_history_excluded_path'):
                backend.stage_pinned_git(str(self.source), 'copy', head,
                                         job_history=(self.sha, self.header['job_id']))
        transfer.assert_not_called()

    def test_missing_named_ref_is_reported_without_inventing_a_base(self):
        self.header['commit_git']['refs']={'refs/remotes/origin/main':'1'*40}
        report=self.prepare()
        self.assertEqual(report['omitted_refs'],['refs/remotes/origin/main'])
        self.check_git()
        self.assertNotEqual(subprocess.run(['git','-C',str(self.wt),'rev-parse','--verify','origin/main'],capture_output=True).returncode,0)

    def test_copy_seed_ssh_connect_timeout_can_rejoin_the_queue(self):
        backend = heavy.SSHBackend('fixture', {}, {'seeds': {'enabled': True}})
        failed = subprocess.CompletedProcess([], 255, '', 'ssh: connect to host fixture port 22: Connection timed out')
        with mock.patch.object(backend, 'refresh_job_copy_policy'), \
                mock.patch.object(backend, 'uses_cheap_seed', return_value=True), \
                mock.patch.object(backend, '_ssh', return_value=failed):
            with self.assertRaises(RuntimeError) as failure:
                backend.git_seed(str(self.source), self.files, 'copy')
        self.assertNotIsInstance(failure.exception, heavy.RemoteRefRefused)
        self.assertIn('timed out', str(failure.exception))

    def test_off_descriptor_does_not_read_git_or_marker(self):
        with mock.patch.object(heavy, 'seed_marker', side_effect=AssertionError('OFF read source')):
            self.assertIsNone(heavy.commit_git_request({}, str(self.source)))

    def test_client_known_commit_descriptors_cover_every_kind(self):
        cfg = dict(sync=dict(copy_hygiene=dict(git_state='required')))
        for rr, facts in [(None, None), (dict(commit=self.sha), None), (None, dict(ref='HEAD', commit=self.sha))]:
            self.assertEqual(heavy.commit_git_request(cfg, str(self.source), rr, facts),
                             dict(commit=self.sha, mirror='fixture__repo.git', snapshot=False))
        import git_seed_common
        with mock.patch.dict(os.environ, {'HEAVY_STATE_DIR': str(self.base / 'state')}), \
                mock.patch.dict(git_seed_common.UNSIGNED_POLICY, mode='refuse'):
            (self.wt / '.heavy-seed.json').write_text(json.dumps(dict(worktree=str(self.source), commit=self.parent)))
            with self.assertRaisesRegex(RuntimeError, 'not signed by heavy'):      # a marker heavy did not write
                heavy.commit_git_request(cfg, str(self.wt))
            git_seed_common.write_seed_marker(str(self.wt), str(self.source), self.parent)
            self.assertEqual(heavy.commit_git_request(cfg, str(self.wt)),
                             dict(commit=self.parent, mirror='fixture__repo.git', snapshot=True))

    def test_remote_ref_checkout_repairs_tracked_file_and_retains_old_git_until_replacement(self):
        git(self.wt, 'init', '-q')
        before = files_under(self.wt / '.git')
        file = self.wt / 'tests/check.py'; old_stat = file.stat()
        file.write_text('bad commit\n')
        os.utime(file, ns=(old_stat.st_atime_ns, old_stat.st_mtime_ns))
        request = dict(action='checkout', key='fixture__repo', sha=self.sha, job='seed-fixture',
                       wt_name='copy', remote_ref=True, paths=None, commit_git=True,
                       copy_hygiene=dict(mode='off'))
        output = io.StringIO()
        with mock.patch.object(r.sys,'stdin',io.StringIO(json.dumps(request))), contextlib.redirect_stdout(output):
            r.cmd_git_seed()
        reply = json.loads(output.getvalue())
        self.assertEqual(reply['tree'],git(self.mirror,'rev-parse',self.sha+'^{tree}'))
        self.assertEqual(file.read_text(),'job commit\n')
        self.assertEqual(files_under(self.wt / '.git'),before)
        self.prepare()
        self.check_git()

    def test_strict_rr_exclusions_use_current_commit_manifest_before_cleanup(self):
        old='orphan/package-lock.json'
        self.files.append(old);self.manifest()
        (self.wt/'orphan').mkdir();(self.wt/old).write_text('{}')
        (self.wt/'orphan/node_modules').mkdir();(self.wt/'orphan/node_modules/probe').write_text('old')
        clean=r.rr_clean_copy
        def check_current(*args,**kwargs):
            self.assertNotIn(old,r.copy_manifest(str(self.wt)))
            return clean(*args,**kwargs)
        request=dict(action='checkout',key='fixture__repo',sha=self.sha,job='current-tree',wt_name='copy',remote_ref=True,
                     paths=None,commit_git=True,copy_policy_protocol=1,copy_hygiene=dict(mode='enforce',git_state='required'))
        with mock.patch.object(r.sys,'stdin',io.StringIO(json.dumps(request))),mock.patch.object(r,'rr_clean_copy',side_effect=check_current),contextlib.redirect_stdout(io.StringIO()):
            r.cmd_git_seed()
        self.assertNotIn(old,r.copy_manifest(str(self.wt)))

    def test_rr_preparation_does_not_remove_old_git_in_required_mode(self):
        git(self.wt, 'init', '-q')
        before = files_under(self.wt / '.git')
        r.rr_prepare_copy(str(self.wt), keep_git=True)
        self.assertEqual(files_under(self.wt / '.git'), before)

    def test_enforce_hygiene_preserves_old_git_until_replacement(self):
        git(self.wt, 'init', '-q')
        before = files_under(self.wt / '.git')
        (self.wt / 'tests/stray.py').write_text('stray')
        self.header['copy_hygiene'] = dict(mode='enforce', ignored='remove', git_state='required')
        with contextlib.redirect_stderr(io.StringIO()):
            r.copy_hygiene(str(self.wt), self.header)
        self.assertEqual(files_under(self.wt / '.git'), before)
        self.assertFalse((self.wt / 'tests/stray.py').exists())
        self.prepare()
        self.check_git()

    def test_replacement_rename_failure_restores_previous_git(self):
        git(self.wt, 'init', '-q')
        before = files_under(self.wt / '.git')
        rename = r.os.rename
        def fail_stage(source, dest):
            if source == str(self.wt / '.heavy/git-state-next'):
                raise OSError('simulated rename failure')
            return rename(source, dest)
        with mock.patch.object(r.os, 'rename', side_effect=fail_stage):
            with self.assertRaisesRegex(OSError, 'simulated rename failure'):
                self.prepare()
        self.assertEqual(files_under(self.wt / '.git'), before)


class RunnerCommitGit(unittest.TestCase):
    setUp = RequiredGit.setUp
    manifest = RequiredGit.manifest
    # Only the integration methods below belong to this class.
    def execute(self, request=None, manifest=True, expected=0, enforce=False,
                reject_stale_node=False, extra_code="", argv=None):
        code = "import subprocess; subprocess.run(['git','ls-files'],check=True); assert subprocess.check_output(['git','status','--porcelain'])==b''; assert subprocess.check_output(['git','log','-1','--format=%%H']).decode().strip()==%r; print('COMMIT-GIT-COMMAND-RAN')" % self.sha
        header = dict(self.header, host_name='fixture', argv=argv or [sys.executable, '-c', code + extra_code], shell=False,
                      no_install=True, cpus=1, services=[], env={}, default_node='22')
        header['class'] = 'compute'
        if enforce:
            header['copy_hygiene'] = dict(mode='enforce',ignored='remove',git_state='required')
        if request is not None:
            header['commit_git'] = request
        payload = json.dumps(dict(files=self.files)).encode() if manifest else b''
        header['manifest_len'] = len(payload)
        wrapper = "from remote import cr_remote as r; import sys; r.BASE=sys.argv[1]; r.read_node_spec=lambda *a:None; r.engines_node=lambda *a:'22'; r.resolve_node=lambda *a:'22'; r.ensure_node=lambda *a,cached_only=False:'/usr/bin'; r.cmd_run()"
        scans = ''.join('r.%s=lambda *a,**k:%r; ' % scan for scan in NO_LIVE_PROCESSES.items())
        wrapper = wrapper.replace("r.cmd_run()", scans + "r.cmd_run()")
        if reject_stale_node:
            wrapper = wrapper.replace("r.cmd_run()", "import os;r.read_node_spec=lambda root,cwd:(_ for _ in ()).throw(RuntimeError('stale Node spec read')) if os.path.exists(root+'/.nvmrc') else None;r.cmd_run()")
        env = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[1] / 'router'),
                   PYTHONPYCACHEPREFIX=str(Path(SEEDS['temp'].name) / 'pycache'))
        env.pop('PYTHONDONTWRITEBYTECODE', None)
        p = subprocess.Popen([sys.executable, '-c', wrapper, str(self.base)], stdin=subprocess.PIPE,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env)
        p.stdin.write(json.dumps(header).encode() + b'\n' + payload)
        p.stdin.flush()
        try:
            p.wait(timeout=45)
            out, err = p.stdout.read().decode(), p.stderr.read().decode()
        except BaseException:
            p.kill(); p.wait(); raise
        finally:
            p.stdin.close(); p.stdout.close(); p.stderr.close()
        self.assertEqual(p.returncode, expected, err)
        return out, err

    def test_explicit_git_state_resolves_head_in_every_hygiene_mode(self):
        self.header.pop('commit_git')
        self.header['git_state'] = dict(commit=self.sha)
        (self.wt / '.heavy/git-seed').write_text(json.dumps(dict(sha=self.sha, mirror=self.mirror.name)))
        self.header['copy_hygiene']['git_state'] = 'off'
        for mode in ('shadow', 'off', 'enforce'):
            with self.subTest(mode=mode):
                git(self.wt, 'init', '-q')
                (self.wt / '.git/HEAD').write_text('ref: refs/heads/unborn\n')
                self.header['copy_hygiene']['mode'] = mode
                out, _ = self.execute(argv=['git', '--no-pager', 'rev-parse', '--verify', 'HEAD'])
                self.assertIn(self.sha, out.splitlines())

    def test_explicit_git_state_missing_seed_refuses_before_command(self):
        self.header.pop('commit_git')
        self.header['git_state'] = dict(commit=self.sha)
        self.header['copy_hygiene']['git_state'] = 'off'
        out, err = self.execute(expected=97, argv=[sys.executable, '-c', "print('COMMAND-RAN')"])
        self.assertNotIn('COMMAND-RAN', out)
        self.assertIn('Git state needs a verified Git seed', err)

    def test_enforce_cleans_before_selecting_node_and_replaces_old_git(self):
        git(self.wt,'init','-q')
        (self.wt/'.nvmrc').write_text('stale earlier job')
        (self.wt/'tests/.wrangler/tmp').mkdir(parents=True)
        (self.wt/'tests/.wrangler/tmp/worker.js').write_text('old Worker')
        out,_=self.execute(enforce=True,reject_stale_node=True)
        self.assertIn('COMMIT-GIT-COMMAND-RAN',out)
        self.assertFalse((self.wt/'.nvmrc').exists())
        self.assertFalse((self.wt/'tests/.wrangler').exists())
        self.assertTrue((self.wt/'.git').is_dir())

    def test_snapshot_runner_fallback_starts_with_valid_git(self):
        (self.wt / 'not-in-snapshot.txt').unlink()
        (self.wt / '.heavy-seed.json').write_text(json.dumps(dict(worktree=str(self.source), commit=self.sha)))
        self.files = ['.gitignore', 'tests/check.py', '.heavy-seed.json']
        self.manifest()
        self.header['commit_git']['snapshot'] = True
        out, _ = self.execute()
        self.assertIn('COMMIT-GIT-COMMAND-RAN', out)
        self.assertTrue((self.wt / '.git').is_dir())

    def test_missing_mirror_does_not_start_command_even_in_shadow(self):
        request = dict(self.header['commit_git'], mirror='missing.git')
        out, err = self.execute(request=request, expected=97)
        self.assertNotIn('COMMIT-GIT-COMMAND-RAN', out)
        self.assertIn('commit Git state unavailable', err)

    def test_snapshot_missing_mirror_refuses_without_command(self):
        self.header['commit_git'].update(snapshot=True,mirror='missing.git')
        out, err = self.execute(expected=97)
        self.assertNotIn('COMMIT-GIT-COMMAND-RAN',out)
        self.assertIn('host mirror missing',err)

    def test_remote_ref_runner_has_git_without_manifest(self):
        (self.wt / '.heavy/manifest').unlink()
        (self.wt / '.heavy/git-seed').write_text(json.dumps(dict(sha=self.sha, mirror=self.mirror.name)))
        out, _ = self.execute(manifest=False)
        self.assertIn('COMMIT-GIT-COMMAND-RAN', out)

    def test_runner_exports_default_head_and_comparison_base(self):
        self.header['copy_hygiene']['git_state'] = 'off'
        backend = heavy.SSHBackend('fixture', {}, {})
        backend.last_git_seed = dict(hit=True, commit=self.sha[:12], mirror=self.mirror.stem)

        def transfer(pack, _copy, _size):
            shutil.copyfile(pack, self.wt / '.heavy' / Path(pack).name)

        with mock.patch.object(backend, 'ship_git_history', side_effect=transfer):
            request = backend.stage_pinned_git(
                str(self.source), 'copy', self.sha, job_history=(self.parent, self.header['job_id']))
        code = ("; import os; assert os.environ['CI_HEAD_SHA'] == %r; "
                "assert os.environ['CI_BASE_SHA'] == %r") % (self.sha, self.parent)
        out, _ = self.execute(request=request, extra_code=code)
        self.assertIn('COMMIT-GIT-COMMAND-RAN', out)

    def test_two_comparison_refs_resolve_in_plain_per_job_copy(self):
        refs = {'refs/remotes/origin/dev': self.parent, 'refs/remotes/origin/hillclimb-v2': self.sha}
        for name, oid in refs.items():
            git(self.source, 'update-ref', name, oid)
        self.header.update(wt_name='ovl-fixture-one', overlay=None)
        private = self.wt.with_name(self.header['wt_name'])
        self.wt.rename(private)
        self.wt = private
        policy = dict(mode='off', ignored='shadow', git_state='off')
        (self.base / 'tmp').mkdir()
        (self.base / 'tmp/copy-policy.json').write_text(json.dumps(policy))
        backend = heavy.SSHBackend('fixture', {}, {})
        backend.last_git_seed = dict(hit=True, commit=self.sha[:12], mirror=self.mirror.stem)
        with mock.patch.object(backend, 'ship_git_history',
                               side_effect=lambda pack, *_: shutil.copyfile(pack, self.wt / '.heavy/git-history.pack')):
            request = backend.stage_pinned_git(str(self.source), private.name, self.sha, refs)
        with self.assertRaisesRegex(RuntimeError, 'copy Git policy changed'):
            r.apply_copy_hygiene_policy(dict(self.header, commit_git=request, wt_name='ovl-another-job'))
        code = ("; assert subprocess.check_output(['git', 'rev-parse', 'origin/dev', 'origin/hillclimb-v2'])"
                ".decode().splitlines() == %r" % list(refs.values()))
        out, _ = self.execute(request=request, extra_code=code)
        self.assertIn('COMMIT-GIT-COMMAND-RAN', out)

    def test_comparison_refs_and_blobs_survive_full_copy_without_a_mirror(self):
        refs = {'refs/remotes/origin/dev': self.parent, 'refs/remotes/origin/hillclimb-v2': self.sha}
        for name, oid in refs.items():
            git(self.source, 'update-ref', name, oid)
        (self.source / 'tests/check.py').write_text('candidate without a mirror\n')
        git(self.source, 'commit', '-qam', 'candidate')
        self.sha = git(self.source, 'rev-parse', 'HEAD')
        (self.wt / 'tests/check.py').write_text('candidate without a mirror\n')
        self.header.update(wt_name='ovl-fixture-one', overlay=None)
        private = self.wt.with_name(self.header['wt_name'])
        self.wt.rename(private)
        self.wt = private
        shutil.rmtree(self.mirror)
        backend = heavy.SSHBackend('fixture', {}, {})
        backend.last_git_seed = dict(hit=False, reason='fatal: unable to read 99d02f28c8')
        with mock.patch.object(backend, 'ship_git_history',
                               side_effect=lambda pack, *_: shutil.copyfile(pack, self.wt / '.heavy/git-history.pack')):
            request = backend.stage_pinned_git(str(self.source), private.name, self.sha, refs)
        code = (f"; assert subprocess.check_output(['git', 'rev-parse', 'origin/dev', 'origin/hillclimb-v2'])"
                f".decode().splitlines() == {list(refs.values())!r}"
                f"; assert subprocess.check_output(['git', 'merge-base', 'HEAD', 'origin/dev']).decode().strip() == {self.parent!r}"
                "; assert subprocess.check_output(['git', 'show', 'HEAD:tests/check.py']) == b'candidate without a mirror\\n'"
                "; assert subprocess.check_output(['git', 'show', 'origin/dev:tests/check.py']) == b'source\\n'")
        out, _ = self.execute(request=request, extra_code=code)
        self.assertIn('COMMIT-GIT-COMMAND-RAN', out)

    def test_mirror_free_comparison_respects_copy_policy_in_history(self):
        denied = self.source / 'tests' / 'private.pem'
        denied.write_text('fixture\n')
        git(self.source, 'add', str(denied))
        git(self.source, 'commit', '-qm', 'excluded historical blob')
        base = git(self.source, 'rev-parse', 'HEAD')
        git(self.source, 'rm', '-q', str(denied))
        git(self.source, 'commit', '-qm', 'remove excluded file')
        head = git(self.source, 'rev-parse', 'HEAD')
        backend = heavy.SSHBackend('fixture', {}, {'sync': {'never_sync_globs': ['*.pem']}})
        with mock.patch.object(backend, 'ship_git_history') as ship:
            with self.assertRaisesRegex(heavy.RemoteRefRefused, rf"commit {base} tracks 'tests/private\.pem'.*\('\*\.pem'\)"):
                backend.stage_pinned_git(str(self.source), 'ovl-fixture-one', head,
                                         {'refs/remotes/origin/dev': base})
        ship.assert_not_called()

    def test_seeded_comparison_respects_copy_policy_in_history(self):
        denied = self.source / 'tests' / 'private.pem'
        denied.write_text('fixture\n')
        git(self.source, 'add', str(denied))
        git(self.source, 'commit', '-qm', 'excluded historical blob')
        base = git(self.source, 'rev-parse', 'HEAD')
        git(self.source, 'rm', '-q', str(denied))
        git(self.source, 'commit', '-qm', 'remove excluded file')
        head = git(self.source, 'rev-parse', 'HEAD')
        backend = heavy.SSHBackend('fixture', {}, {'sync': {'never_sync_globs': ['*.pem']}})
        backend.last_git_seed = dict(hit=True, commit=head[:12], mirror=self.mirror.stem)
        with mock.patch.object(backend, 'ship_git_history') as ship:
            with self.assertRaisesRegex(heavy.RemoteRefRefused, rf"commit {base} tracks 'tests/private\.pem'.*\('\*\.pem'\)"):
                backend.stage_pinned_git(str(self.source), 'ovl-fixture-one', head,
                                         {'refs/remotes/origin/dev': base})
        ship.assert_not_called()

    def test_git_seed_ships_no_commit_that_tracks_a_never_sync_file(self):
        (self.source / '.env').write_text('fixture\n')
        git(self.source, 'add', '.env')
        git(self.source, 'commit', '-qm', 'tracked excluded file')
        backend = heavy.SSHBackend('fixture', {}, {'sync': {'never_sync_globs': ['.env']}})
        stderr = io.StringIO()
        with mock.patch.object(backend, '_ssh', side_effect=AssertionError('seed contacted the runner')), \
                contextlib.redirect_stderr(stderr):
            self.assertIsNone(backend.git_seed(str(self.source), ['tests/check.py'], 'copy'))
        self.assertIn("git seed skipped on fixture: git_history_excluded_path: HEAD ", stderr.getvalue())
        self.assertIn("tracks '.env', which is on sync.never_sync_globs ('.env')", stderr.getvalue())

    def test_comparison_pack_refusal_reports_refs_before_execution(self):
        self.header.update(wt_name='ovl-fixture-one', overlay=None)
        private = self.wt.with_name(self.header['wt_name'])
        self.wt.rename(private)
        self.wt = private
        refs = {'refs/remotes/origin/dev': self.parent}
        request = dict(commit=self.sha, pinned=True, refs=refs, bases=[], shallow=[],
                       comparison_bases={'refs/remotes/origin/dev': [self.parent]})
        out, err = self.execute(request=request, expected=97)
        self.assertNotIn('COMMIT-GIT-COMMAND-RAN', out)
        self.assertIn('HEAVY_GIT_BASE_REFUSED: origin/dev:', err)
        self.assertIn('git-history.pack', err)

    def test_second_runner_job_replaces_the_first_jobs_fixture_commit(self):
        self.execute()
        git(self.wt, 'commit', '--allow-empty', '-qm', 'earlier job fixture')
        self.assertNotEqual(git(self.wt, 'rev-parse', 'HEAD'), self.sha)
        self.header['job_id'] = 'fixture-two'
        self.execute()
        self.assertEqual(git(self.wt, 'rev-parse', 'HEAD'), self.sha)


class ComparisonCopyPlacement(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        base = Path(temp.name)
        logs = mock.patch.multiple(heavy, DATA=str(base), LOG=str(base / 'jobs.log'),
                                   TIMING_LOG=str(base / 'jobs-timing.log'))
        logs.start()
        self.addCleanup(logs.stop)

    def test_explicit_git_state_refuses_full_copy_without_matching_seed(self):
        backend = heavy.SSHBackend('fixture', {}, {})
        backend.git_state_requested = True
        head = 'a' * 40
        for seed in (None, {'hit': True, 'commit': 'b' * 12}):
            with self.subTest(seed=seed), mock.patch.object(heavy, '_GATE_JOB', heavy.job_record.Job()), \
                    mock.patch.object(heavy, '_REF_JOB', {'facts': {'commit': head}}), \
                    mock.patch.object(backend, 'copy_in_rsync') as transfer:
                backend.last_git_seed = seed
                with self.assertRaisesRegex(heavy.RemoteRefRefused, 'no verified Git seed for ' + head):
                    backend.sync('/fixture', ['tracked.txt'], 'copy')
                transfer.assert_not_called()

    def test_comparison_refusal_retries_on_another_host_before_execution(self):
        state = heavy.retry.Attempts(root_job='first')
        rec = dict(job='first', hard_pin=False, **{'class': 'compute'})
        refusal = heavy.RemoteRefRefused('git_base_unavailable', 'origin/dev: pack is missing')
        with mock.patch.object(heavy, '_INFRA_ATTEMPT', state), mock.patch.object(heavy, 'log_job'), \
                contextlib.redirect_stderr(io.StringIO()) as stderr:
            with self.assertRaises(heavy.InfraRetry):
                heavy.retry_git_bases(rec, {}, 'fixture-a', refusal)
            self.assertEqual(heavy.retry_git_bases(rec, {}, 'fixture-b', refusal), 75)
        self.assertEqual(state.failed_hosts, {'fixture-a'})
        self.assertFalse(rec['command_ended'])
        self.assertIn('origin/dev: pack is missing', stderr.getvalue())

    def test_comparison_policy_refusal_never_retries_or_blames_a_ref(self):
        refusal = heavy.NeverSyncRefused('git_history_excluded_path', "HEAD fixture tracks '.env'")
        for bases, option in (({'refs/remotes/origin/main': 'base'}, '--git-base'), ({}, 'Git copy')):
            with self.subTest(option=option), mock.patch.object(heavy, 'retry_git_bases') as retry, \
                    mock.patch.object(heavy, 'log_job'), contextlib.redirect_stderr(io.StringIO()) as stderr:
                self.assertEqual(heavy.reject_copy_in({}, {}, 'fixture', refusal, bases), 75)
                retry.assert_not_called()
                self.assertIn(f'heavy: {option}: reason=git_history_excluded_path: HEAD', stderr.getvalue())
                self.assertNotIn('origin/main', stderr.getvalue())

    def test_comparison_storage_failure_requeues_with_code_before_sleep(self):
        generic = 'SSH storage reservation unavailable'
        cases = (
            (1, 'RuntimeError: HEAVY_GATE_STORAGE_FLOOR', 'storage reservation disk floor', 'HEAVY_GATE_STORAGE_FLOOR'),
            (1, 'RuntimeError: HEAVY_COPY_BUSY: copy: /fixture/private', 'copy-in reservation busy', 'HEAVY_COPY_BUSY'),
            (1, 'RuntimeError: fresh caller copy reservation protocol required; no copy input was written',
             generic, 'copy_reservation_protocol_required'),
            (1, 'RuntimeError: the same job already has a remote runner; refusing another sync',
             generic, 'copy_runner_already_active'),
            (1, 'RuntimeError: copy process guard unavailable; no copy input was written',
             generic, 'copy_process_guard_unavailable'),
            (1, 'RuntimeError: job ownership already exists (state /fixture/private)',
             generic, 'storage_job_already_owned'),
            (1, 'BlockingIOError: [Errno 11] Resource temporarily unavailable', generic, 'storage_runner_errno_11'),
            (1, 'RuntimeError: HEAVY_FIXTURE_SECRET: /fixture/private', generic, 'storage_runner_refused'),
            (255, 'fixture secret from /fixture/private', generic, 'ssh_exit_255'),
            (255, 'kex_exchange_identification: Connection closed by remote host', generic, 'ssh_preauth_refused'),
        )
        for status, stderr, prefix, code in cases:
            with self.subTest(code=code):
                self.assert_storage_requeue(f'{prefix}: {code}', status, stderr)
        self.assert_storage_requeue(f'{generic}: ssh_timeout',
                                    ssh_error=subprocess.TimeoutExpired(['/fixture/private'], 20))
        self.assert_storage_requeue(f'{generic}: storage_reserve_errno_13',
                                    ssh_error=PermissionError(13, 'denied', '/fixture/private'))
        self.assert_storage_requeue(f'{generic}: copy_policy_preflight_failed', probe=False)
        self.assert_storage_requeue(f'{generic}: gate_storage_wrong_disk', storage_rule={'base_dir': '/fixture/private'})

    def assert_storage_requeue(self, reason, status=0, stderr='', *, ssh_error=None, probe=True, storage_rule=None):
        cfg = {'machines': {'fixture': {'backend': 'ssh', 'base_dir': 'fixture'}}}
        backend = heavy.SSHBackend('fixture', cfg['machines']['fixture'], cfg)
        backend.copy_policy = {'mode': 'enforce'}
        result = subprocess.CompletedProcess([], status, '', stderr)
        actions = mock.Mock()
        select = mock.Mock(side_effect=[('fixture', 'admitted', 1), (None, 'waiting', 0)])
        with mock.patch.object(heavy, '_GATE_JOB', heavy.job_record.Job({'git_bases': True})), \
                mock.patch.object(heavy, 'gate_backend', return_value=backend), \
                mock.patch.object(heavy, 'gate_storage_rule', return_value=storage_rule), \
                mock.patch.object(backend, 'probe', return_value=probe), \
                mock.patch.object(backend, '_ssh', return_value=result, side_effect=ssh_error), \
                mock.patch.object(heavy.time, 'sleep'), \
                mock.patch.object(heavy, 'claim_wt', return_value='copy'), \
                mock.patch.object(heavy.io_state, 'write_json'), \
                mock.patch.object(heavy, 'release_copy_reservation'), \
                mock.patch.object(heavy, 'mark_down') as down, \
                mock.patch.object(heavy, 'ciq_client', actions.ciq), \
                mock.patch.object(heavy, 'queue_note'), \
                mock.patch.object(heavy, 'queue_sleep', actions.sleep):
            self.assertEqual(heavy.storage_ready(select, cfg, '/repo', 'job', None, {}),
                             (None, 'waiting', 0, None))
        self.assertEqual(actions.mock_calls, [mock.call.ciq.requeue(reason), mock.call.sleep(10)])
        down.assert_not_called()

    def test_comparison_job_reserves_its_own_copy_on_an_ordinary_ssh_host(self):
        cfg = {'machines': {'fixture': {'backend': 'ssh'}}}
        backend = mock.Mock(spec=heavy.SSHBackend)
        with mock.patch.object(heavy, '_GATE_JOB', heavy.job_record.Job({'git_bases': True})), \
                mock.patch.object(heavy, 'gate_backend', return_value=backend), \
                mock.patch.object(heavy, 'claim_wt', side_effect=lambda *a, fixed, **kw: fixed or 'shared-copy'):
            result = heavy.storage_ready(lambda: ('fixture', 'admitted', 1), cfg, '/repo', 'job', None, {})
        self.assertEqual(result, ('fixture', 'admitted', 1, 'ovl-job'))
        self.assertEqual(backend.storage.call_args.kwargs['wt_name'], 'ovl-job')


class ComparisonBaseCLI(unittest.TestCase):
    branch = 'feat/comparison-base'
    tracking_ref = 'refs/remotes/origin/' + branch
    missing_message = 'Git base ref unavailable in the caller: ' + tracking_ref + '; fetch that origin branch first'

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        base = Path(temp.name)
        logs = mock.patch.multiple(heavy, DATA=str(base), LOG=str(base / 'jobs.log'),
                                   TIMING_LOG=str(base / 'jobs-timing.log'))
        logs.start()
        self.addCleanup(logs.stop)
        self.source = base / 'caller'
        seed, self.head = SEEDS['cli']
        self.enrolled = {'fixture': {'github': 'fixture/repo', 'branch': self.branch}}
        self.origin = base / 'fixture/repo.git'
        copy_seed(seed, base, 'caller/.git/config', seed / 'fixture/repo.git', self.origin)

    def where(self, *options, command=('true',)):
        root = Path(__file__).resolve().parents[1]
        cfg = json.loads((root / 'config/routing.json').read_text())
        out, err = io.StringIO(), io.StringIO()
        self.gate_job = heavy.job_record.Job()
        cwd = os.getcwd()
        os.chdir(self.source)
        try:
            with mock.patch.object(sys, 'argv', ['heavy', 'where', *options, '--', *command]), \
                    mock.patch.dict(os.environ, COMPUTE_CALLER=heavy.LEGACY_OWNER), \
                    mock.patch.object(project_git.site_config, 'enrolled', return_value=self.enrolled), \
                    mock.patch.object(heavy, 'load_cfg', return_value=cfg), \
                    mock.patch.object(heavy, '_GATE_JOB', self.gate_job), \
                    mock.patch.object(heavy, '_REF_JOB', {}), \
                    mock.patch.object(heavy, '_INFRA_ATTEMPT', dataclasses.replace(heavy._INFRA_ATTEMPT, root_job=None)), \
                    mock.patch.object(heavy, 'storage_ready', return_value=('fixture', 'admitted', 2, None)), \
                    mock.patch.object(heavy, 'busy_snapshot', return_value=({}, None)), \
                    mock.patch.object(heavy, 'configured_requirement_failure', return_value=None), \
                    contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                code = heavy._main_routed()
        finally:
            os.chdir(cwd)
        return code, out.getvalue(), err.getvalue()

    def test_comparison_fetches_only_the_derived_branch(self):
        code, out, err = self.where()
        self.assertEqual(code, 0, err)
        self.assertTrue(out.splitlines()[-1].startswith('fixture ('), out)
        self.assertEqual(git(self.source, 'for-each-ref', '--format=%(refname)', 'refs/remotes', 'refs/tags'),
                         self.tracking_ref)
        self.assertEqual(git(self.source, 'rev-parse', self.tracking_ref), self.head)
        self.assertEqual(git(self.source, 'rev-parse', 'HEAD'), self.head)

    def test_comparison_explicit_missing_ref_still_exits_78(self):
        code, out, err = self.where('--ref', 'HEAD', '--git-base', 'origin/' + self.branch)
        self.assertEqual((code, out), (78, ''))
        self.assertIn(self.missing_message, err)
        self.assertEqual(git(self.source, 'for-each-ref', '--format=%(refname)', 'refs/remotes'), '')

    def test_comparison_unavailable_origin_preserves_where_result(self):
        git(self.source, 'remote', 'set-url', 'origin', str(self.origin) + '/fixture/repo.git')
        code, out, err = self.where()
        self.assertEqual(code, 0, err)
        self.assertTrue(out.splitlines()[-1].startswith('fixture ('), out)
        self.assertNotIn('continuing without', out)
        self.assertEqual(sum(self.tracking_ref in line and 'continuing without the comparison ref' in line
                             for line in err.splitlines()), 1, err)
        self.assertEqual(git(self.source, 'for-each-ref', '--format=%(refname)', 'refs/remotes'), '')

    def test_comparison_probe_run_carries_no_derived_base(self):
        git(self.source, 'commit', '--allow-empty', '-qm', 'advance the base')
        base = git(self.source, 'rev-parse', 'HEAD')
        git(self.source, 'push', 'origin', 'HEAD:refs/heads/' + self.branch)
        git(self.source, 'fetch', '-q', 'origin', '+refs/heads/' + self.branch + ':' + self.tracking_ref)
        git(self.source, 'checkout', '-q', '--detach', self.head)
        command = ('git', 'status')
        self.assertEqual(self.outside_git(command=command), ([self.tracking_ref], 'commit', self.head))
        self.assertEqual(self.gate_job['git_bases'][self.tracking_ref], base)
        code, out, err = self.where('--probe-run', command=command)
        self.assertEqual(code, 0, err)
        self.assertTrue(out.splitlines()[-1].startswith('fixture ('), out)
        self.assertNotIn('git_bases', self.gate_job)

    def outside_git(self, *options, command=('true',)):
        code, out, err = self.where(*options, command=command)
        self.assertEqual(code, 0, err)
        with mock.patch.object(heavy, '_GATE_JOB', self.gate_job):
            needs = heavy.outside_needs((2,))
        return sorted(self.gate_job.get('git_bases', {})), needs['git'], needs.get('commit')

    def test_comparison_linux_job_without_git_state_skips_the_derived_base(self):
        for options in (('--os', 'linux'), ('--os', 'linux', '--ref', 'HEAD')):
            with self.subTest(options=options):
                self.assertEqual(self.outside_git(*options), ([], 'none', None))
        self.assertEqual(git(self.source, 'for-each-ref', '--format=%(refname)', 'refs/remotes'), '')

    def test_comparison_linux_job_with_git_state_keeps_the_base(self):
        git(self.source, 'fetch', '-q', 'origin', '+refs/heads/' + self.branch + ':' + self.tracking_ref)
        for options in (('--os', 'linux', '--ref', 'HEAD', '--git-state'),
                        ('--os', 'linux', '--ref', 'HEAD', '--git-base', 'origin/' + self.branch),
                        ('--os', 'linux', '-e', 'COMPUTE_GIT_SYNC=1')):
            with self.subTest(options=options):
                self.assertEqual(self.outside_git(*options), ([self.tracking_ref], 'commit', self.head))

    def test_comparison_darwin_and_default_jobs_keep_the_derived_base_and_need_no_git_outside(self):
        for options in ((), ('--os', 'darwin')):
            with self.subTest(options=options):
                self.assertEqual(self.outside_git(*options), ([self.tracking_ref], 'none', None))

    def test_comparison_job_that_asks_for_git_state_needs_its_commit_outside(self):
        self.assertEqual(self.outside_git('--ref', 'HEAD'), ([self.tracking_ref], 'commit', self.head))
        git(self.source, 'fetch', '-q', 'origin', '+refs/heads/' + self.branch + ':' + self.tracking_ref)
        for options in (('--ref', 'HEAD', '--git-state'), ('--ref', 'HEAD', '--git-base', 'origin/' + self.branch),
                        ('-e', 'COMPUTE_GIT_SYNC=1')):
            with self.subTest(options=options):
                self.assertEqual(self.outside_git(*options), ([self.tracking_ref], 'commit', self.head))
        self.enrolled = {}
        self.assertEqual(self.outside_git('--ref', 'HEAD', '--git-state'), ([], 'commit', self.head))

    def test_comparison_command_that_names_git_needs_its_commit_outside(self):
        for command in (('git', 'status'), ('/bin/sh', '-c', 'cd sub && git log -1'),
                        ('git diff --name-only origin/main...HEAD | xargs -r echo',)):
            with self.subTest(command=command):
                self.assertEqual(self.outside_git(command=command), ([self.tracking_ref], 'commit', self.head))
        for command in (('python3', 'tools/mutator/probe.py', 'probe-out'), ('python3', 'tests/test_commit_git.py')):
            with self.subTest(command=command):
                self.assertEqual(self.outside_git(command=command), ([self.tracking_ref], 'none', None))


class PartialCloneAndPackLimit(unittest.TestCase):
    def make_partial_clone(self, root):
        origin = os.path.join(root, 'origin.git')
        seed = os.path.join(root, 'seed')
        partial = os.path.join(root, 'partial')
        subprocess.run(['git', 'init', '--bare', '-q', origin], check=True)
        subprocess.run(['git', '-C', origin, 'config', 'uploadpack.allowFilter', 'true'], check=True)
        subprocess.run(['git', 'clone', '-q', origin, seed], check=True)
        for name, text in (('a.txt', 'v1\n'), ('b.txt', 'b1\n')):
            with open(os.path.join(seed, name), 'w') as stream:
                stream.write(text)
        git(seed, 'add', '.')
        git(seed, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '-m', 'base')
        with open(os.path.join(seed, 'a.txt'), 'w') as stream:
            stream.write('v2\n')
        git(seed, 'add', 'a.txt')
        git(seed, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '-m', 'tip')
        git(seed, 'push', '-q', 'origin', 'HEAD:main')
        subprocess.run(['git', 'clone', '-q', '--filter=blob:none', 'file://' + origin, partial], check=True)
        git(partial, 'checkout', '-q', '-b', 'feat', 'origin/main')
        with open(os.path.join(partial, 'a.txt'), 'w') as stream:
            stream.write('v3\n')
        git(partial, 'add', 'a.txt')
        git(partial, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '-m', 'feat')
        return partial, git(partial, 'rev-parse', 'HEAD'), git(partial, 'rev-parse', 'origin/main~1')

    def test_partial_clone_refuses_at_once_without_retry_and_repair_command_fixes_it(self):
        with tempfile.TemporaryDirectory() as td:
            partial, head, base = self.make_partial_clone(td)
            # Point origin/main back one commit so a missing blob is in base..HEAD
            git(partial, 'update-ref', 'refs/remotes/origin/main', base)
            # Point origin URL at an unreachable location to verify Heavy never fetches silently
            orig_url = git(partial, 'remote', 'get-url', 'origin')
            git(partial, 'remote', 'set-url', 'origin', 'https://invalid.local/repo.git')
            backend = heavy.SSHBackend('fixture', {'ssh_host': 'fixture', 'base': '/remote'}, {})
            backend.last_git_seed = {'hit': True, 'commit': head[:12], 'mirror': 'org__fixture'}
            with self.assertRaises(heavy.NeverSyncRefused) as raised:
                backend.stage_pinned_git(partial, 'ovl-1', head, {'refs/remotes/origin/main': base})
            self.assertEqual(raised.exception.reason, 'git_partial_clone')
            self.assertIn('fetch --refetch --no-filter origin', raised.exception.detail)
            with mock.patch.object(heavy, 'retry_git_bases') as retry, mock.patch.object(heavy, 'log_job'), \
                    contextlib.redirect_stderr(io.StringIO()) as stderr:
                code = heavy.reject_copy_in({}, {}, 'fixture', raised.exception, {'refs/remotes/origin/main': base})
            self.assertEqual(code, 75)
            retry.assert_not_called()
            self.assertIn('fetch --refetch --no-filter origin', stderr.getvalue())

            # Stripped promisor config with remaining promisor packs still refuses without retry
            git(partial, 'config', '--unset', 'remote.origin.partialclonefilter')
            git(partial, 'config', '--unset', 'remote.origin.promisor')
            with self.assertRaises(heavy.NeverSyncRefused) as stripped:
                backend.stage_pinned_git(partial, 'ovl-2', head, {'refs/remotes/origin/main': base})
            self.assertEqual(stripped.exception.reason, 'git_partial_clone')
            self.assertIn('fetch --refetch --no-filter origin', stripped.exception.detail)

            # Running the exact repair command restores the missing objects so staging succeeds
            git(partial, 'remote', 'set-url', 'origin', orig_url)
            repair = heavy.git_seed_common.partial_clone_repair_command(partial)
            subprocess.run(['/bin/sh', '-c', repair], check=True, capture_output=True)
            git(partial, 'update-ref', 'refs/remotes/origin/main', base)
            with mock.patch.object(backend, 'ship_git_history') as ship:
                backend.stage_pinned_git(partial, 'ovl-3', head, {'refs/remotes/origin/main': base})
            ship.assert_called_once()

    def test_oversized_local_history_pack_refuses_at_once_without_retrying_other_hosts(self):
        with tempfile.TemporaryDirectory() as td:
            repo = os.path.join(td, 'repo')
            subprocess.run(['git', 'init', '-q', repo], check=True)
            with open(os.path.join(repo, 'big.txt'), 'w') as stream:
                stream.write('x' * 4096)
            git(repo, 'add', 'big.txt')
            git(repo, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '-m', 'init')
            head = git(repo, 'rev-parse', 'HEAD')
            backend = heavy.SSHBackend('fixture', {'ssh_host': 'fixture', 'base': '/remote'}, {})
            backend.last_git_seed = None
            with mock.patch.object(heavy, 'GIT_BUNDLE_MAX_BYTES', 16), \
                    self.assertRaises(heavy.NeverSyncRefused) as raised:
                backend.stage_pinned_git(repo, 'wt-1', head, job_history=(None, 'job-1'))
            self.assertEqual(raised.exception.reason, 'git_history_too_large')
            self.assertIn('exceeds', raised.exception.detail)
            with mock.patch.object(heavy, 'retry_git_bases') as retry, mock.patch.object(heavy, 'log_job'):
                self.assertEqual(heavy.reject_copy_in({}, {}, 'fixture', raised.exception, {}), 75)
            retry.assert_not_called()

    def test_partial_clone_refuses_before_placement_without_picking_a_host(self):
        with tempfile.TemporaryDirectory() as td:
            partial, _, base = self.make_partial_clone(td)
            git(partial, 'update-ref', 'refs/remotes/origin/main', base)
            git(partial, 'remote', 'set-url', 'origin', 'https://invalid.local/repo.git')
            log_path = os.path.join(td, 'jobs.log')
            cfg = {
                'machines': {'mac-a': {'ssh_host': 'mac-a', 'base': '/remote', 'os': 'darwin'}},
                'classes': {'compute': {'prefer': ['mac-a']}},
                'local_fallback': False,
                'local_lane': {'enabled': False},
            }
            old_cwd = os.getcwd()
            os.chdir(partial)
            try:
                with contextlib.ExitStack() as stack:
                    stack.enter_context(mock.patch.object(heavy, 'DATA', td))
                    stack.enter_context(mock.patch.object(heavy, 'LOG', log_path))
                    stack.enter_context(mock.patch.object(heavy, 'TIMING_LOG', os.path.join(td, 'timing.log')))
                    stack.enter_context(mock.patch.object(heavy, 'load_cfg', return_value=cfg))
                    inplace = stack.enter_context(mock.patch.object(heavy, 'agent_inplace'))
                    pick = stack.enter_context(mock.patch.object(heavy, 'pick_measured'))
                    for attr in ('queue_start', 'queue_stop', 'publish_queue_identity',
                                 'log_caller_placement', 'write_job_state', 'attempt_receipt'):
                        stack.enter_context(mock.patch.object(heavy, attr))
                    stack.enter_context(mock.patch.object(heavy, 'history_plan', return_value={
                        'cost': (1, 1, 10, 0.5), 'cost_source': {}, 'reservation': 1.0,
                        'reservation_source': 'default', 'reservation_samples': 0, 'peak_info': None,
                        'mem_signature': None, 'mem_ask_gb': 1.0, 'mem_ask_source': 'default',
                        'mem_ask_samples': 0, 'mem_fp_by_host': {}, 'notes': (),
                    }))
                    stack.enter_context(mock.patch.object(heavy.project_git, 'default_git_base', return_value='origin/main'))
                    stack.enter_context(mock.patch.object(heavy, '_GATE_JOB', heavy.job_record.Job()))
                    stack.enter_context(mock.patch.object(heavy, '_REF_JOB', {}))
                    stack.enter_context(mock.patch.object(heavy, '_INFRA_ATTEMPT', heavy.retry.Attempts()))
                    stack.enter_context(mock.patch.object(sys, 'argv', ['heavy', '--', 'true']))
                    stderr = stack.enter_context(contextlib.redirect_stderr(io.StringIO()))
                    inplace.enter.return_value = None
                    code = heavy._main()
            finally:
                os.chdir(old_cwd)
            self.assertEqual(code, 75, stderr.getvalue())
            pick.assert_not_called()
            self.assertIn('reason=git_partial_clone', stderr.getvalue())
            self.assertIn('fetch --refetch --no-filter origin', stderr.getvalue())
            with open(log_path) as stream:
                rows = [json.loads(line) for line in stream.read().splitlines() if line.strip()]
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]['exit'], 75)
            self.assertIn('fetch --refetch --no-filter origin', rows[0]['warning'])

if __name__ == '__main__':
    unittest.main()
