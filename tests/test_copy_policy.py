"""Final kept roots, runtime state and stale caller policy, without live writes."""
import contextlib
import functools
import io
import json
from pathlib import Path
import subprocess
import sys
from unittest import mock
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'router'))
from remote import cr_remote as r
import heavy
from test_copy_hygiene import CopyFixture,git
from test_commit_git import files_under


class FinalHygiene(CopyFixture):
    def test_wrangler_is_removed_under_kept_dependencies_even_when_ignored_output_stays(self):
        self.write('node_modules/.heavy-hash')
        self.write('node_modules/pkg/keep.js','module')
        self.write('node_modules/pkg/.wrangler/state/db.sqlite','state')
        self.write('tests/.wrangler/tmp/old-worker.js','old')
        self.write('dist/.wrangler/state/kv.json','state')
        self.write('dist/keep.js','warm output')
        result=self.run_hygiene('enforce','keep')
        for path in ['node_modules/pkg/.wrangler','tests/.wrangler','dist/.wrangler']:
            self.assertFalse((self.wt/path).exists(),path)
        self.assertEqual((self.wt/'node_modules/pkg/keep.js').read_text(),'module')
        self.assertTrue((self.wt/'dist/keep.js').exists())
        self.assertIn('node_modules',result['kept'])
        self.assertEqual(result['kept_exceptions'],['.wrangler'])
        self.assertEqual(len(result['runtime_strays']),3)

    def test_runtime_cleanup_does_not_prune_empty_dependency_ancestor(self):
        self.write('node_modules/.heavy-hash')
        self.write('node_modules/pkg/.wrangler/tmp/worker.js')
        self.run_hygiene('enforce','keep')
        self.assertTrue((self.wt/'node_modules/pkg').is_dir())
        self.assertFalse((self.wt/'node_modules/pkg/.wrangler').exists())

    def test_runtime_symlink_is_unlinked_without_following_target(self):
        outside=self.base/'outside';outside.mkdir();(outside/'keep').write_text('owner')
        (self.wt/'tests/.wrangler').symlink_to(outside,target_is_directory=True)
        self.run_hygiene('enforce','keep')
        self.assertFalse((self.wt/'tests/.wrangler').exists())
        self.assertEqual((outside/'keep').read_text(),'owner')

    def test_manifest_file_in_runtime_fixture_is_current_input_not_old_state(self):
        self.files.append('tests/.wrangler/fixture.json');self.manifest()
        self.write('tests/.wrangler/fixture.json','declared source')
        self.write('tests/.wrangler/runtime.json','old state')
        self.run_hygiene('enforce','keep')
        self.assertEqual((self.wt/'tests/.wrangler/fixture.json').read_text(),'declared source')
        self.assertFalse((self.wt/'tests/.wrangler/runtime.json').exists())

    def test_stale_lock_cannot_bless_unverified_dependency_folder(self):
        self.header['install_all']=True
        self.write('orphan/package-lock.json','{}')
        self.write('orphan/node_modules/probe.js')
        self.run_hygiene('enforce','remove')
        self.assertFalse((self.wt/'orphan').exists())

    def test_missing_generated_path_does_not_protect_a_phantom_parent(self):
        self.header['post_install']={'orphan':[['echo','not used']]}
        self.write('orphan/probe')
        self.run_hygiene('enforce','remove')
        self.assertFalse((self.wt/'orphan').exists())

    def test_git_exclusions_include_planned_dirs_but_hygiene_does_not_keep_missing_ancestors(self):
        current=r.copy_manifest(str(self.wt))
        self.assertNotIn('node_modules',r.copy_generated_paths(str(self.wt),self.header,current))
        self.assertIn('node_modules',r.copy_generated_paths(str(self.wt),self.header,current,include_planned=True))

    def test_symlink_hash_marker_cannot_bless_a_dependency_tree(self):
        self.write('outside-hash','marker')
        self.write('orphan/node_modules/module.js')
        (self.wt/'orphan/node_modules/.heavy-hash').symlink_to(self.wt/'outside-hash')
        self.assertNotIn('orphan/node_modules',r.copy_generated_paths(str(self.wt),self.header,r.copy_manifest(str(self.wt))))

    def test_owned_root_git_stays_kept_for_legacy_shadow_job(self):
        git(self.wt,'init','-q');r.mark_owned_git(str(self.wt))
        self.assertIn('.git',r.copy_generated_paths(str(self.wt),self.header,r.copy_manifest(str(self.wt))))

    def test_runtime_end_cleanup_uses_live_guard_and_defers_surviving_worker(self):
        self.write('tests/.wrangler/tmp/probe')
        self.header['copy_hygiene']=dict(mode='enforce',ignored='keep')
        with mock.patch.object(r,'process_copy_paths',return_value=[]),mock.patch.object(r,'copy_has_process',return_value=True):
            r.cleanup_copy_runtime(str(self.wt),self.header)
        self.assertTrue((self.wt/'tests/.wrangler/tmp/probe').exists())
        with mock.patch.object(r,'process_copy_paths',return_value=[]),mock.patch.object(r,'copy_has_process',return_value=False):
            r.cleanup_copy_runtime(str(self.wt),self.header)
        self.assertFalse((self.wt/'tests/.wrangler').exists())

    def test_legacy_rr_excludes_still_include_missing_dependency_paths(self):
        self.write('.hidden/package-lock.json','{}')
        excludes=r.copy_git_excludes(str(self.wt),legacy_dependencies=True)
        self.assertIn('/node_modules/',excludes)
        self.assertIn('/.hidden/node_modules/',excludes)


class CurrentPolicy(CopyFixture):
    def cache(self,mode='enforce',git_state='required'):
        policy=dict(mode=mode,ignored='remove' if mode=='enforce' else 'shadow',git_state=git_state,runtime_stray_dirs=['.wrangler'])
        self.write('.heavy/proof','unchanged')
        (self.base/'tmp').mkdir(exist_ok=True)
        (self.base/'tmp/copy-policy.json').write_text(json.dumps(policy))
        return policy

    def test_host_cache_overrides_a_stale_shadow_header(self):
        policy=self.cache()
        header=dict(copy_policy_protocol=1,commit_git=dict(commit='a'*40),copy_hygiene=dict(mode='shadow'))
        r.apply_copy_hygiene_policy(header)
        self.assertEqual(header['copy_hygiene'],policy)

    def test_old_caller_is_refused_before_any_copy_change(self):
        self.cache();before=files_under(self.wt)
        with self.assertRaisesRegex(RuntimeError,'fresh caller Git descriptor'):
            r.apply_copy_hygiene_policy(dict(copy_hygiene=dict(mode='shadow')))
        self.assertEqual(files_under(self.wt),before)

    def test_old_checkout_is_refused_without_touching_existing_git(self):
        git(self.wt,'init','-q');self.cache()
        before=files_under(self.wt)
        request=dict(action='checkout',key='fixture__repo',sha='a'*40,wt_name='copy',remote_ref=True)
        with mock.patch.object(r.sys,'stdin',io.StringIO(json.dumps(request))):
            with self.assertRaisesRegex(RuntimeError,'old .git was not touched'):
                r.cmd_git_seed()
        self.assertEqual(files_under(self.wt),before)

    def test_off_policy_cannot_expose_a_stale_required_git_request(self):
        self.cache('shadow','off');before=files_under(self.wt)
        with self.assertRaisesRegex(RuntimeError,'policy changed'):
            r.apply_copy_hygiene_policy(dict(copy_policy_protocol=1,commit_git=dict(commit='a'*40)))
        self.assertEqual(files_under(self.wt),before)

    def test_current_global_key_refreshes_narrowed_config_without_other_changes(self):
        path=self.base/'installed-routing.json'
        policy=dict(mode='enforce',ignored='remove',git_state='required',runtime_stray_dirs=['.wrangler'])
        path.write_text(json.dumps(dict(sync=dict(copy_hygiene=policy),machines={})))
        cfg=dict(sync=dict(copy_hygiene=dict(mode='shadow'),total_mb_per_s=17),machines=dict(keep='narrowed'))
        with mock.patch.object(heavy,'INSTALLED_CONFIG',str(path)):
            heavy.refresh_copy_hygiene(cfg)
        self.assertEqual(cfg['sync']['copy_hygiene'],policy)
        self.assertEqual(cfg['sync']['total_mb_per_s'],17)
        self.assertEqual(cfg['machines'],dict(keep='narrowed'))

    def test_source_without_installed_config_uses_its_explicit_policy(self):
        with mock.patch.object(heavy,'INSTALLED_CONFIG',str(self.base/'absent')):
            policy=heavy.copy_hygiene_policy(dict(sync=dict(copy_hygiene=dict(mode='off'))))
        self.assertEqual(policy['mode'],'off')
        self.assertEqual(policy['git_state'],'off')

    def test_unsafe_runtime_config_cannot_disable_compulsory_wrangler_cleanup(self):
        cfg=dict(sync=dict(copy_hygiene=dict(runtime_stray_dirs=[])),machines={})
        self.assertTrue(any('runtime_stray_dirs' in p for p in heavy.config_problems(cfg)))


class CopyReservations(CopyFixture):
    cache = CurrentPolicy.cache

    def setUp(self):
        super().setUp()
        r.ensure_dirs()
        self.write('.heavy/source','fixture-source')
        logs = mock.patch.multiple(heavy, LOG=str(self.base / 'jobs.log'),
                                   TIMING_LOG=str(self.base / 'jobs-timing.log'))
        logs.start()
        self.addCleanup(logs.stop)
        for name,value in [('running_jobs',[]),('process_copy_paths',[]),('copy_has_process',False)]:
            patch=mock.patch.object(r,name,return_value=value);patch.start();self.addCleanup(patch.stop)
        self.cache()

    def request(self,job='one',name='copy'):
        return dict(job=job,wt_name=name,worktree='fixture-source',copy_policy_protocol=1,git_source_known=True)

    def test_two_simultaneous_callers_cannot_reserve_one_copy(self):
        from concurrent.futures import ThreadPoolExecutor
        def reserve(job):
            try:return r.reserve_copy_storage(self.request(job))['action']
            except RuntimeError as error:return str(error).split(':')[0]
        with ThreadPoolExecutor(max_workers=2) as pool:
            results=list(pool.map(reserve,['one','two']))
        self.assertCountEqual(results,['reserved','HEAVY_COPY_BUSY'])
        self.assertEqual(r.reserve_copy_storage(self.request('three','copy-s2'))['action'],'reserved')

    def test_finished_copy_with_uncollected_outputs_is_held_until_ack(self):
        r.save_storage(dict(job='one',wt_name='copy',state='finished',copy_outputs_pending=True))
        with self.assertRaisesRegex(RuntimeError,'HEAVY_COPY_BUSY'):
            r.reserve_copy_storage(self.request('two'))
        self.assertIn('copy',r.claimed_copies())
        r.save_storage(dict(job='one',wt_name='copy',state='finished',outputs_saved=True,copy_outputs_pending=True))
        self.assertEqual(r.reserve_copy_storage(self.request('two'))['action'],'reserved')

    def test_finished_no_pull_probe_does_not_hold_copy(self):
        r.save_storage(dict(job='one',wt_name='copy',state='finished',copy_outputs_pending=False))
        self.assertEqual(r.reserve_copy_storage(self.request('two'))['action'],'reserved')

    def test_shadow_keeps_copy_reservation_exclusive(self):
        self.cache('shadow', 'off')
        before = files_under(self.wt)
        self.assertEqual(r.reserve_copy_storage(self.request('one'))['action'], 'reserved')
        with self.assertRaisesRegex(RuntimeError, 'HEAVY_COPY_BUSY'):
            r.reserve_copy_storage(self.request('two'))
        self.assertEqual(files_under(self.wt), before)
        self.assertFalse(json.loads((self.base/'owners/one.json').read_text()).get('isolated_copy'))

    def test_unknown_source_existing_git_is_not_touched_and_needs_sibling(self):
        git(self.wt,'init','-q');before=files_under(self.wt)
        req=self.request();req['git_source_known']=False
        with self.assertRaisesRegex(RuntimeError,'HEAVY_COPY_BUSY'):
            r.reserve_copy_storage(req)
        self.assertEqual(files_under(self.wt),before)
        req['wt_name']='copy-s2'
        self.assertEqual(r.reserve_copy_storage(req)['action'],'reserved')

    def test_promoted_shadow_claim_is_refused_before_copy_mutation(self):
        r.save_storage(dict(job='one',wt_name='copy',state='reserved'))
        before=files_under(self.wt)
        header=dict(copy_policy_protocol=1,copy_hygiene=dict(git_state='required'),owned_storage=True,job_id='one',wt_name='copy')
        with self.assertRaisesRegex(RuntimeError,'HEAVY_COPY_RETRY'):
            r.apply_copy_hygiene_policy(header)
        self.assertEqual(files_under(self.wt),before)

    def test_queued_off_header_cannot_skip_required_descriptor(self):
        with self.assertRaisesRegex(RuntimeError,'fresh caller Git descriptor'):
            r.apply_copy_hygiene_policy(dict(copy_policy_protocol=1,copy_hygiene=dict(git_state='off')))

    def test_waiter_lock_fd_is_ignored_only_after_exclusive_flock(self):
        lock_path=str(self.wt/'.heavy/lock')
        with mock.patch.object(r,'process_copy_paths',return_value=[lock_path]),mock.patch.object(r,'copy_has_process',side_effect=lambda wt,paths:bool(paths)):
            with r.acquire_copy_lock(str(self.wt),ignore_waiters=True):pass
        with mock.patch.object(r,'process_copy_paths',return_value=[lock_path,str(self.wt/'tests/real.py')]),mock.patch.object(r,'copy_has_process',side_effect=lambda wt,paths:bool(paths)),mock.patch.object(r.time,'sleep',side_effect=InterruptedError):
            with self.assertRaises(InterruptedError):r.acquire_copy_lock(str(self.wt),ignore_waiters=True)

    def test_client_busy_refusal_is_preserved_without_remote_output(self):
        backend=heavy.SSHBackend('fixture',{'base_dir':'fixture'}, {})
        result=type('Result',(),dict(returncode=1,stderr='private\nHEAVY_COPY_BUSY: fixture\n',stdout=''))()
        with mock.patch.object(backend,'_ssh',return_value=result):
            with self.assertRaisesRegex(RuntimeError,'^HEAVY_COPY_BUSY: reserved name unavailable on fixture$'):
                backend.storage('one',action='reserve')

    def test_client_uses_a_sibling_for_uncollected_outputs(self):
        self.cache('shadow', 'off')
        r.save_storage(dict(job='older', wt_name='copy', state='finished', copy_outputs_pending=True))
        cfg = {'machines': {'fixture': {'base_dir': str(self.base)}},
               'sync': {'copy_hygiene': {'mode': 'shadow'}}}
        backend = heavy.SSHBackend('fixture', cfg['machines']['fixture'], cfg)

        def ssh(command, **kwargs):
            req = json.loads(kwargs['input'])
            if req['action'] == 'cancel-reserve':
                return subprocess.CompletedProcess(command, 0, '{}', '')
            with contextlib.redirect_stderr(io.StringIO()):
                try:
                    reservation = r.reserve_copy_storage(req)
                except RuntimeError as error:
                    stderr = f'unrelated stderr\nRuntimeError: {error}\n'
                    return subprocess.CompletedProcess(command, 1, '', stderr)
            return subprocess.CompletedProcess(command, 0, json.dumps(reservation), '')

        select = mock.Mock(side_effect=[('fixture', 'admitted', 1), (None, 'waiting', 0)])
        with mock.patch.multiple(heavy, _GATE_JOB=heavy.job_record.Job(), LOCAL_RUN=str(self.base / 'caller'),
                                 INSTALLED_CONFIG=str(self.base / 'absent')), \
                mock.patch.object(heavy, 'gate_backend', return_value=backend), \
                mock.patch.object(heavy, 'wt_name_for', return_value='copy'), \
                mock.patch.object(heavy, 'queue_note') as note, \
                mock.patch.object(heavy, 'mark_down') as down, \
                mock.patch.object(heavy, 'queue_sleep') as sleep, \
                mock.patch.object(heavy, 'ciq_client') as queue, \
                mock.patch.object(backend, '_ssh', side_effect=ssh):
            result = heavy.storage_ready(select, cfg, 'fixture-source', 'new', str(self.base / 'job.json'), {})
        with self.subTest('sibling reservation'):
            self.assertEqual(result, ('fixture', 'admitted', 1, 'copy-s2'))
            self.assertEqual(json.loads((self.base / 'owners/new.json').read_text())['wt_name'], 'copy-s2')
            self.assertEqual(json.loads((self.base / 'owners/older.json').read_text())['state'], 'finished')
            sleep.assert_not_called()
            queue.requeue.assert_not_called()
        with self.subTest('runner diagnostic'):
            diagnostic = repr(note.call_args_list)
            self.assertIn('HEAVY_COPY_BUSY: copy: another reserved/running/uncollected job', diagnostic)
            self.assertNotIn('unrelated stderr', diagnostic)
        with self.subTest('shared host health'):
            down.assert_not_called()

    def test_client_exhausts_each_hosts_reserve_budget_without_marking_either_down(self):
        names = ('fixture-a', 'fixture-b')
        machines = {name: {'base_dir': str(self.base)} for name in (*names, 'skip-command', 'never-use')}
        machines['skip-command']['skip_patterns'] = ['fixture-command']
        cfg = {'machines': machines, 'never_use_hosts': ['never-use'],
               'classes': {'compute': {'prefer': list(machines)}},
               'sync': {'copy_hygiene': {'mode': 'shadow'}}}
        backends = {name: heavy.SSHBackend(name, cfg['machines'][name], cfg) for name in names}
        rejected = 'RuntimeError: copy process guard unavailable; no copy input was written'
        other = 'RuntimeError: fresh caller copy reservation protocol required; no copy input was written'
        attempts = []

        def ssh(host, command, **kwargs):
            if json.loads(kwargs['input'])['action'] == 'cancel-reserve':
                return subprocess.CompletedProcess(command, 0, '{}', '')
            attempts.append(host)
            self.assertLessEqual(len(attempts), 10, 'caller kept reserving after ten failures')
            stderr = other if host == names[0] and len(attempts) in (2, 4) else rejected
            return subprocess.CompletedProcess(command, 1, '', stderr)

        def select():
            excluded = heavy.job_excluded_hosts()
            for name in names:
                if name not in excluded:
                    return name, 'admitted', 1
            return heavy.pick_measured('compute', cfg, None, (1,), [], mock.Mock(), 'test', None)

        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.multiple(heavy, _GATE_JOB=heavy.job_record.Job({'cmd': 'fixture-command'}),
                                                    LOCAL_RUN=str(self.base / 'caller'),
                                                    INSTALLED_CONFIG=str(self.base / 'absent')))
            stack.enter_context(mock.patch.object(heavy, 'gate_backend', side_effect=lambda name, cfg: backends[name]))
            stack.enter_context(mock.patch.object(heavy, 'config_changed_since', return_value=False))
            stack.enter_context(mock.patch.object(heavy, 'reexec_if_code_changed'))
            note = stack.enter_context(mock.patch.object(heavy, 'queue_note'))
            down = stack.enter_context(mock.patch.object(heavy, 'mark_down'))
            stack.enter_context(mock.patch.object(heavy, 'queue_sleep'))
            queue = stack.enter_context(mock.patch.object(heavy, 'ciq_client'))
            for name, backend in backends.items():
                stack.enter_context(mock.patch.object(backend, '_ssh', side_effect=functools.partial(ssh, name)))
            result = heavy.storage_ready(select, cfg, 'fixture-source', 'new', str(self.base / 'job.json'), {})
        self.assertEqual(result, (None, 'storage_reservation_failed: 4 attempts on fixture-a, fixture-b', 0, None))
        self.assertEqual(attempts, [names[0]] * 6 + [names[1]] * 4)
        self.assertEqual(queue.requeue.call_count, 10)
        self.assertIn('copy process guard unavailable; no copy input was written', repr(note.call_args_list))
        down.assert_not_called()

    def test_copy_policy_refresh_updates_only_git_proof_identity(self):
        cfg=dict(sync=dict(copy_hygiene=dict(mode='enforce',git_state='required')))
        env={'USER_VALUE':'keep'}
        with mock.patch.object(heavy,'INSTALLED_CONFIG',str(self.base/'absent')),mock.patch.dict(heavy._REF_JOB,dict(facts=dict(extra_env=dict(USER_VALUE='keep')))):
            heavy.refresh_git_identity(cfg,env)
            self.assertEqual(env,dict(USER_VALUE='keep',HEAVY_GIT_STATE='commit-required-v1'))
            self.assertEqual(heavy._REF_JOB['facts']['extra_env'],env)
            cfg['sync']['copy_hygiene']=dict(mode='shadow',git_state='off')
            heavy.refresh_git_identity(cfg,env)
            self.assertEqual(env,dict(USER_VALUE='keep'))
