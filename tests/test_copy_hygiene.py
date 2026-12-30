"""Copy hygiene uses this job's manifest/commit, independent of the copy's index."""
import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'router'))
from remote import cr_remote as r
import heavy


def git(path, *args):
    return subprocess.run(['git','-c','user.name=test','-c','user.email=test@example.invalid','-C',str(path),*args],check=True,capture_output=True).stdout.decode().strip()


class CopyFixture(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name)
        self.wt = self.base / 'wt' / 'copy'
        (self.wt / '.heavy').mkdir(parents=True)
        (self.base / 'results').mkdir()
        self.patch = mock.patch.object(r, 'BASE', str(self.base))
        self.patch.start(); self.addCleanup(self.patch.stop)
        self.header = dict(job_id='one', wt_name='copy', targets=['.'], copy_hygiene=dict(mode='off', ignored='shadow'))
        self.files = ['.gitignore','tests/real.py','package-lock.json']
        self.write('.gitignore','dist/\ncoverage/\nnode_modules/\n')
        self.write('tests/real.py','source')
        self.write('package-lock.json','{"packages":{}}')
        self.manifest()

    def write(self, rel, content='old job'):
        p = self.wt / rel; p.parent.mkdir(parents=True,exist_ok=True); p.write_text(content)
        return p

    def manifest(self):
        self.write('.heavy/manifest',json.dumps(dict(files=self.files)))

    def run_hygiene(self, mode='off', ignored='shadow'):
        self.header['copy_hygiene'] = dict(mode=mode,ignored=ignored)
        with contextlib.redirect_stderr(io.StringIO()):
            return r.copy_hygiene(str(self.wt),self.header)

class Hygiene(CopyFixture):
    def test_retired_shadow_mode_scans_and_removes_nothing(self):
        self.write('tests/probe.py'); self.write('dist/bundle.js','12345')
        for mode in ('shadow', 'off'):
            self.assertIsNone(self.run_hygiene(mode))
        self.assertTrue((self.wt/'tests/probe.py').exists())
        self.assertTrue((self.wt/'dist/bundle.js').exists())
        self.assertFalse((self.base/'results'/'one.hygiene.json').exists())

    def test_enforce_uses_manifest_and_keeps_managed_dependencies(self):
        self.write('tests/probe.py'); self.write('node_modules/.heavy-hash')
        self.write('node_modules/.prisma/client.js'); self.write('dist/bundle.js')
        result = self.run_hygiene('enforce','keep')
        self.assertFalse((self.wt/'tests/probe.py').exists())
        self.assertTrue((self.wt/'tests/real.py').exists())
        self.assertTrue((self.wt/'node_modules/.prisma/client.js').exists())
        self.assertTrue((self.wt/'dist/bundle.js').exists())
        self.assertEqual(result['kept_overlap'],[])

    def test_enforce_can_remove_ignored_and_empty_parents(self):
        self.write('dist/sub/bundle.js'); self.write('new/deep/probe')
        self.run_hygiene('enforce','remove')
        self.assertFalse((self.wt/'dist').exists()); self.assertFalse((self.wt/'new').exists())

    def test_job_git_is_stray_and_owned_git_is_kept(self):
        git(self.wt,'init','-q')
        self.assertTrue(self.run_hygiene('enforce','remove')['unowned_git'])
        self.assertFalse((self.wt/'.git').exists())
        git(self.wt,'init','-q'); r.mark_owned_git(str(self.wt))
        self.assertFalse(self.run_hygiene('enforce','remove')['unowned_git'])
        self.assertTrue((self.wt/'.git/HEAD').exists())

    def test_replaced_owned_git_is_not_trusted(self):
        git(self.wt,'init','-q'); r.mark_owned_git(str(self.wt))
        (self.wt/'.git').rename(self.wt/'.heavy/old-git')
        git(self.wt,'init','-q')
        self.assertTrue(self.run_hygiene('enforce','remove')['unowned_git'])

    def test_cannot_follow_symlink_or_escape_copy(self):
        outside = self.base/'outside'; outside.mkdir(); (outside/'proof').write_text('keep')
        (self.wt/'probe').symlink_to(outside,target_is_directory=True)
        self.run_hygiene('enforce','remove')
        self.assertEqual((outside/'proof').read_text(),'keep')
        self.assertFalse((self.wt/'probe').exists())
        for path in ['../outside','/outside','x/../../outside','a//b']:
            with self.assertRaises(ValueError): r.copy_path(str(self.wt),path)
        (self.wt/'link').symlink_to(outside,target_is_directory=True)
        with self.assertRaises(ValueError): r.copy_path(str(self.wt),'link/proof')

    def test_current_remote_ref_inputs_stay_then_end_cleanup_removes_them(self):
        self.write('input.json'); self.write('dist/old-input.json')
        self.header['remote_ref'] = dict(inputs=[dict(path='input.json')])
        self.run_hygiene('enforce','remove')
        self.assertTrue((self.wt/'input.json').exists())
        self.assertFalse((self.wt/'dist/old-input.json').exists())
        r.cleanup_job_inputs(str(self.wt),self.header)
        self.assertFalse((self.wt/'input.json').exists())

    def test_shadow_input_cleanup_does_not_remove(self):
        self.write('input.json'); self.header['remote_ref']=dict(inputs=[dict(path='input.json')])
        r.cleanup_job_inputs(str(self.wt),self.header)
        self.assertTrue((self.wt/'input.json').exists())

    def test_remote_ref_without_manifest_uses_commits_tree_not_index(self):
        git(self.wt,'init','-q'); git(self.wt,'add','.gitignore','tests/real.py','package-lock.json'); git(self.wt,'commit','-qm','source')
        sha=git(self.wt,'rev-parse','HEAD')
        mirror=self.base/'mirrors'/'repo.git'; mirror.parent.mkdir()
        subprocess.run(['git','clone','--bare','-q',str(self.wt),str(mirror)],check=True)
        self.write('.heavy/git-seed',json.dumps(dict(sha=sha,mirror='repo.git')))
        (self.wt/'.heavy/manifest').unlink()
        self.write('tests/probe.py'); git(self.wt,'add','tests/probe.py')
        result=self.run_hygiene('enforce','remove')
        self.assertFalse((self.wt/'tests/probe.py').exists())
        self.assertTrue((self.wt/'tests/real.py').exists())
        self.assertEqual(result['kept_overlap'],[])

    def test_repo_ignore_rules_win_over_job_git_excludes(self):
        git(self.wt,'init','-q')
        self.write('.git/info/exclude','tests/\n')
        self.write('tests/probe.py')
        result=self.run_hygiene('enforce','keep')
        self.assertIn('tests',result['groups']['non_ignored'])

    def test_shared_generated_list_is_used_for_remote_ref_excludes(self):
        self.write('apps/api/package-lock.json','{}')
        self.write('apps/api/node_modules/.heavy-hash')
        excludes=r.copy_git_excludes(str(self.wt))
        self.assertIn('/apps/api/node_modules/',excludes)
        self.assertIn('/.heavy/',excludes)
        self.assertNotIn('/tests/',excludes)

    def test_ended_ignored_inputs_are_removed_even_when_ignored_outputs_stay(self):
        self.write('dist/ended-input.json')
        self.write('.heavy/remote-ref-inputs.json',json.dumps(['dist/ended-input.json']))
        self.run_hygiene('enforce','keep')
        self.assertFalse((self.wt/'dist/ended-input.json').exists())

    def test_job_input_replaced_by_directory_is_removed_at_job_end(self):
        self.write('input.json/created-file')
        self.header.update(copy_hygiene=dict(mode='enforce'),remote_ref=dict(inputs=[dict(path='input.json')]))
        r.cleanup_job_inputs(str(self.wt),self.header)
        self.assertFalse((self.wt/'input.json').exists())

    def test_bad_config_is_rejected(self):
        cfg=json.loads((Path(__file__).resolve().parents[1]/'config/routing.json').read_text())
        cfg['sync']['copy_hygiene']=dict(mode='enfore')
        self.assertTrue(any('copy_hygiene' in p for p in heavy.config_problems(cfg)))


class GitFixture(CopyFixture):
    def seeded(self):
        git(self.wt,'init','-q'); git(self.wt,'add','.gitignore','tests/real.py','package-lock.json'); git(self.wt,'commit','-qm','base')
        parent=git(self.wt,'rev-parse','HEAD')
        self.write('tests/real.py','new source'); git(self.wt,'commit','-qam','job')
        sha=git(self.wt,'rev-parse','HEAD')
        mirror=self.base/'mirrors'/'repo.git'; mirror.parent.mkdir()
        subprocess.run(['git','clone','--bare','-q',str(self.wt),str(mirror)],check=True)
        self.write('.heavy/git-seed',json.dumps(dict(sha=sha,mirror='repo.git')))
        self.header.update(git_state=dict(commit=sha),copy_hygiene=dict(mode='enforce',ignored='remove'))
        return parent,sha,mirror

class GitState(GitFixture):
    def test_remote_ref_git_check_works_without_job_git_init(self):
        parent,sha,mirror=self.seeded()
        # Reproduce a stale fixture index/HEAD, then remove it as an unowned stray.
        self.write('tests/probe.py'); git(self.wt,'add','tests/probe.py'); git(self.wt,'commit','-qm','fixture')
        (self.wt/'.heavy/manifest').unlink()
        self.run_hygiene('enforce','remove')
        self.assertFalse((self.wt/'.git').exists())
        with contextlib.redirect_stderr(io.StringIO()): info=r.prepare_copy_git(str(self.wt),self.header)
        self.assertEqual(git(self.wt,'rev-parse','HEAD'),sha)
        self.assertEqual(git(self.wt,'status','--porcelain'),'')
        self.assertEqual(git(self.wt,'log','-1','--format=%H'),sha)
        self.assertEqual(git(self.wt,'diff','--name-only',parent), 'tests/real.py')
        self.assertIn('tests/real.py',git(self.wt,'ls-files'))
        self.assertEqual(info['dirty_entries'],0)
        self.assertEqual(git(mirror,'worktree','list','--porcelain').splitlines(), [
            'worktree ' + str(mirror.resolve()), 'bare',
        ])
        self.assertIn('.git',r.owned_git_paths(str(self.wt)))
        self.assertEqual(git(mirror,'show-ref','--verify','refs/heavy-jobs/one').split()[0],sha)
        r.finish_copy_git(str(self.wt),self.header)
        self.assertEqual(subprocess.run(['git','--git-dir='+str(mirror),'show-ref','--verify','refs/heavy-jobs/one'],capture_output=True).returncode,128)

    def test_off_hygiene_without_a_git_request_leaves_existing_git(self):
        self.seeded()
        old = (self.wt / '.git/HEAD').read_bytes()
        self.header.pop('git_state')
        self.run_hygiene('off')
        self.assertEqual((self.wt / '.git/HEAD').read_bytes(), old)
        self.assertFalse((self.wt / '.heavy/git-owned.json').exists())

    def test_available_ancestors_are_not_hidden_by_mirror_shallow_snapshots(self):
        parent,sha,mirror=self.seeded()
        (mirror/'shallow').write_text(sha+'\n')
        self.run_hygiene('enforce','remove')
        with contextlib.redirect_stderr(io.StringIO()): r.prepare_copy_git(str(self.wt),self.header)
        self.assertEqual(git(self.wt,'rev-parse','HEAD^'),parent)
        self.assertEqual(git(self.wt,'diff','--name-only',parent),'tests/real.py')

    def test_dirty_tracked_file_is_refused_before_command(self):
        self.seeded(); self.run_hygiene('enforce','remove')
        self.write('tests/real.py','modified after checkout')
        with self.assertRaisesRegex(RuntimeError,'dirty before execution'):
            r.prepare_copy_git(str(self.wt),self.header)

class Runner(CopyFixture):
    def execute(self, job, code, remote_ref=None, *, mode='enforce', node_selection=False):
        header=dict(self.header,job_id=job,host_name='test',rel_cwd='.',argv=[sys.executable,'-c',code],shell=False,
                    class_='compute',no_install=True,cpus=1,services=[],env={},default_node='22')
        header['class']='compute'; header.pop('class_')
        header['copy_hygiene']=dict(mode=mode,ignored='remove')
        if remote_ref: header['remote_ref']=remote_ref
        manifest=json.dumps(dict(files=self.files)).encode()
        header['manifest_len']=len(manifest)
        wrapper = 'from remote import cr_remote as r; import sys; r.BASE=sys.argv[1]; '
        if not node_selection:
            wrapper += 'r.job_node_version=lambda *a:"22"; r.ensure_node=lambda *a,cached_only=False:"/usr/bin"; '
        wrapper += 'r.cmd_run()'
        env=dict(os.environ,PYTHONPATH=str(Path(__file__).resolve().parents[1]/'router'))
        p=subprocess.Popen([sys.executable,'-c',wrapper,str(self.base)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,env=env)
        p.stdin.write(json.dumps(header).encode()+b'\n'+manifest); p.stdin.flush()
        # Keep the heartbeat pipe open until execution ends, like the heavy client.
        try:
            p.wait(timeout=30)
            out=p.stdout.read(); err=p.stderr.read()
        except BaseException:
            p.kill(); p.wait(); raise
        finally:
            p.stdin.close(); p.stdout.close(); p.stderr.close()
        self.assertEqual(p.returncode,0,err.decode())
        return out.decode()

    def test_pull_changed_never_offers_a_partial_manifest(self):
        self.header['pull_changed'] = True
        for rel in self.files:
            os.utime(self.wt / rel, (1, 1))
        for count in (5000, 5001):
            with self.subTest(count=count):
                job = f'changed-{count}'
                command = f"from pathlib import Path\nfor i in range({count}): Path('out-' + str(i)).touch()"
                self.execute(job, command, mode='off')
                manifest = self.base / 'results' / (job + '.changed')
                if count == 5000:
                    self.assertEqual(set(manifest.read_text().split('\0')), {f'out-{i}' for i in range(count)})
                else:
                    self.assertFalse(manifest.exists(), 'a partial manifest would acknowledge unsaved outputs')
                    self.assertTrue((self.wt / f'out-{count - 1}').is_file())

    def test_node_selection_reads_the_current_manifest_without_enforce(self):
        self.write('.node-version', '22.23.4')
        self.files.append('.node-version')
        self.manifest()
        self.files.remove('.node-version')
        self.write('package.json', '{"engines":{"node":"26.x"}}')
        self.files.append('package.json')
        for version in ('22.23.4', '26.12.9', '26.13.0'):
            binary = self.base / 'node' / ('v' + version) / 'bin' / 'node'
            binary.parent.mkdir(parents=True)
            binary.write_text('#!/bin/sh\necho v' + version + '\n')
            binary.chmod(0o755)
        result = self.execute('node-selection', 'import subprocess; print(subprocess.check_output(["node", "-v"], text=True))',
                              mode='off', node_selection=True)
        self.assertIn('v26.13.0', result)
        self.assertFalse((self.wt / '.node-version').exists())

    def test_runner_bun_path_follows_each_jobs_manifest(self):
        bun_bin = self.base / 'bun' / 'v1.4.5' / 'bin'
        bun_bin.mkdir(parents=True)
        bun = bun_bin / 'bun'
        bun.write_text('#!/bin/sh\necho 1.4.5\n')
        bun.chmod(0o755)
        self.write('bun.lock')
        self.files.append('bun.lock')
        result = self.execute('with-bun', 'import subprocess; subprocess.run(["bun", "--version"], check=True)',
                              mode='off')
        self.assertIn('1.4.5', result)

        self.files.remove('bun.lock')
        result = self.execute('without-bun', 'import os; print(os.environ["PATH"])', mode='off')
        self.assertNotIn(str(bun_bin), result)
        self.assertFalse((self.wt / 'bun.lock').exists())

    def test_two_real_runner_jobs_cannot_inherit_runtime_probe(self):
        self.execute('first',"from pathlib import Path; Path('tests/probe.py').write_text('earlier job')")
        self.assertTrue((self.wt/'tests/probe.py').exists())
        self.execute('second',"from pathlib import Path; assert not Path('tests/probe.py').exists(); print('clean copy')")
        self.assertFalse((self.wt/'tests/probe.py').exists())

    def test_pull_clears_old_outputs_but_keeps_the_current_input_for_the_command(self):
        import hashlib
        self.header['proof_pulls'] = ['dist']
        for mode in ('off', 'enforce'):
            with self.subTest(mode=mode):
                self.write('dist/old.txt')
                self.write('dist/plan.txt', 'current')
                item = dict(path='dist/plan.txt', sha256=hashlib.sha256(b'current').hexdigest())
                output = self.execute('overlap-' + mode,
                                      "from pathlib import Path; print(Path('dist/plan.txt').read_text()); "
                                      "assert not Path('dist/old.txt').exists()", dict(inputs=[item]), mode=mode)
                self.assertIn('current', output)
                if mode == 'enforce':
                    self.assertFalse((self.wt / 'dist/plan.txt').exists())

    def test_runner_end_removes_declared_inputs_before_next_job(self):
        import hashlib
        self.write('input.json','job input')
        item=dict(path='input.json',sha256=hashlib.sha256(b'job input').hexdigest())
        self.execute('with-input',"from pathlib import Path; assert Path('input.json').read_text()=='job input'",dict(inputs=[item]))
        self.assertFalse((self.wt/'input.json').exists())

class Origin(GitFixture):
    def test_partial_symlink_index_is_created_by_heavy_and_fixed_for_commit_job(self):
        import base64
        parent,sha,mirror=self.seeded()
        link='.claude/skills/verify'
        (self.wt/Path(link).parent).mkdir(parents=True)
        (self.wt/link).symlink_to('../../tests')
        git(self.wt,'add',link); git(self.wt,'commit','-qm','symlink')
        sha=git(self.wt,'rev-parse','HEAD')
        subprocess.run(['git','--git-dir='+str(mirror),'fetch','-q',str(self.wt),sha],check=True,capture_output=True)
        self.header['git_state']['commit']=sha
        self.write('.heavy/git-seed',json.dumps(dict(sha=sha,mirror='repo.git')))
        (self.wt/'.git').rename(self.wt/'.heavy/original-git')
        self.files.append(link)
        payload=json.dumps(dict(files=self.files,symlinks={link:'../../tests'},symlink_index={link:base64.b64encode(b'../../tests').decode()}))
        r.apply_manifest(str(self.wt),payload)
        self.assertEqual(git(self.wt,'ls-files'),link)
        self.assertEqual(subprocess.run(['git','-C',str(self.wt),'rev-parse','--verify','HEAD'],capture_output=True).returncode,128)
        self.run_hygiene('enforce','remove')
        with contextlib.redirect_stderr(io.StringIO()): r.prepare_copy_git(str(self.wt),self.header)
        self.assertEqual(git(self.wt,'rev-parse','HEAD'),sha)
        self.assertEqual(git(self.wt,'status','--porcelain'),'')

    def test_caller_local_metadata_uses_alternates_without_object_copy(self):
        parent,sha,mirror=self.seeded()
        git(self.wt,'remote','add','origin','https://github.com/example/test.git')
        with mock.patch.object(heavy,'PRO_BASE',str(self.base/'pro')):
            backend=heavy.ProCopyBackend({})
            local=Path(backend.local_ref_mirror(str(self.wt),sha))
            self.assertEqual((local/'objects/info/alternates').read_text().strip(),os.path.realpath(self.wt/'.git/objects'))
            self.assertEqual(git(local,'cat-file','-t',sha),'commit')
            self.assertFalse(list((local/'objects/pack').iterdir()))


if __name__ == "__main__": unittest.main()
