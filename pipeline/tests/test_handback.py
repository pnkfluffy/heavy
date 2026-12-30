"""Live batches alert the project contact before confirmation. Old outcome receipts still work."""
import dataclasses
from datetime import datetime, timedelta, timezone
import importlib.util
import json
from pathlib import Path
import os
import shlex
import sys
import types
from unittest import mock

import fast_tools
import merge_batch
from tests import test_domain2

ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = ROOT / 'config' / 'site.example.json'
UNITS = ROOT / 'systemd'

HOOK = '''import json, sys
with open(sys.argv[1], "a") as out:
    out.write(json.dumps({"target": sys.argv[2], "text": sys.argv[3], "data": json.loads(sys.argv[4])}) + "\\n")
'''


class _HandbackBase(test_domain2.Window):
    def setUp(self):
        super().setUp()
        site = mock.patch.dict(os.environ, {'COMPUTE_SITE_CONFIG': str(EXAMPLE)})
        site.start()
        self.addCleanup(site.stop)
        root = Path(self.project.state).parent
        (root / 'hook.py').write_text(HOOK)
        self.sent_file = root / 'sent.jsonl'
        self.route = {'target': 'room-1', 'adapter': 'argv', 'timeout_s': 30,
                      'argv': [sys.executable, str(root / 'hook.py'), str(self.sent_file), '{target}', '{text}', '{json}']}
        self.project = dataclasses.replace(self.project, handback=self.route)

    def sent(self):
        return [json.loads(line) for line in self.sent_file.read_text().splitlines()] if self.sent_file.exists() else []


class Handback(_HandbackBase):
    def test_one_owner_before_confirmation_even_when_the_revert_lands(self):
        tip = self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        self.heavy.infra_when = ['-confirm-']
        self.assertIn('confirm', self.tick()['retry'])
        [sent] = self.sent()
        self.assertIn('Owner: Example', sent['text'])
        self.assertEqual((sent['target'], sent['data']['event'], sent['data']['culprit']), ('room-1', 'batch_red', None))
        self.assertEqual(self.saved(tip)['handback']['key'], sent['data']['batch'])
        self.heavy.infra_when.clear()
        revert = self.tick()['recovery']['revert']
        self.forge.gates[revert['commit']] = 'success'
        self.tick()
        self.assertEqual(self.saved(tip)['recovery']['revert']['outcome'], 'merged')
        self.assertEqual(self.sent(), [sent])

    def land_migration(self, key, sample):
        policy = self.use_factory(neverAuto=[{'glob': 'wrangler.toml#' + key, 'reason': 'preserve migrations'}])
        policy['repo']['merge'] = 'squash'
        (self.repo / '.ci/factory.json').write_text(json.dumps(policy))
        path = self.repo / 'wrangler.toml'
        path.write_text(sample.replace('v1', 'v0'))
        self.seed = self.commit_all('configure migration protection')
        path.write_text(sample)
        (self.repo / 'fail-1.txt').write_text('test_db.Migration.test_upgrade\n')
        return self.commit_all('schema change (#1)')

    def protected_change(self, key, sample):
        tip = self.land_migration(key, sample)
        record = self.tick()
        self.tick()
        self.assertEqual([call for call in self.kinds() if call in ('push', 'pr', 'merge')], [])
        self.assertEqual(record['recovery']['plan']['code'], 'never-auto')
        sent = self.sent()
        self.assertEqual([row['data']['event'] for row in sent], ['batch_red', 'escalated'])
        alert = sent[-1]
        self.assertEqual((alert['target'], alert['data']['culprit']), ('room-1', tip))
        self.assertIn('Automatic revert blocked', alert['text'])
        self.assertIn('wrangler.toml: preserve migrations', alert['text'])

    def test_protected_nested_migration(self):
        self.protected_change('env.prod.migrations', '[[env.prod.migrations]]\ntag = "v1"\n')

    def test_a_protected_culprit_resolves_only_when_undone_without_another_alert(self):
        tip = self.land_migration('migrations', 'migrations = [{tag="v1"}]\n')
        original = self.tick()
        self.assertEqual(original['recovery']['action'], 'record')
        alerts = self.sent()
        self.land(2)
        with mock.patch.object(self, 'heavy', return_value=(0, 'lucky', None)):
            self.assertEqual(self.tick()['verdict'], 'green')
        open_case = self.saved(tip)
        self.assertNotIn('resolvedBy', open_case['recovery'])
        self.git('revert', '--no-edit', tip)
        inverse = self.git('rev-parse', 'HEAD')
        self.tick()
        self.tick()
        saved = self.saved(tip)
        self.assertEqual(saved['recovery'].get('resolvedBy'), inverse)
        self.assertTrue(merge_batch.unresolved_culprit(open_case))
        self.assertFalse(merge_batch.unresolved_culprit(saved))
        self.assertEqual(saved['handback'], original['handback'])
        self.assertEqual(self.sent(), alerts)
        self.assertEqual(set(self.kinds()), {'status'})

    def test_protected_wildcard_migration(self):
        self.protected_change('env.*.migrations', '[[env.prod.migrations]]\ntag = "v1"\n')

    def test_an_undone_migration_with_no_receipt_does_not_alert_on_a_new_failure(self):
        tip = self.land_migration('migrations', 'migrations = [{tag="v1"}]\n')
        original = self.tick()
        before = len(self.sent())
        saved = self.saved(tip)
        del saved['handback']
        merge_batch.save(Path(self.project.state) / 'batches' / (tip + '.json'), saved)
        self.git('revert', '--no-edit', tip)
        self.land(2, {'fail-2.txt': 'test_b.B.test_b\n'})
        self.assertEqual(self.tick()['verdict'], 'red')
        self.assertNotIn(original['id'], [row['data']['batch'] for row in self.sent()[before:]])
        self.assertIsNone(merge_batch.handback_event(self.saved(tip)))

    def test_protected_multiline_migration(self):
        self.protected_change('migrations', 'migrations = [\n  {tag="v1"},\n]\n')

    def test_protected_top_level_migration_reports_why_the_revert_stopped(self):
        self.protected_change('migrations', 'migrations = [{tag="v1"}]\n')

    def test_saved_revert_of_a_protected_migration_cannot_merge_on_green(self):
        self.land_migration('env.*.migrations', '[[env.prod.migrations]]\ntag = "v1"\n')
        with mock.patch.object(merge_batch.revert, 'changed_keys', return_value=[]):
            opened = self.tick()['recovery']['revert']
        self.forge.gates[opened['commit']] = 'success'
        self.tick()
        self.assertNotIn('merge', self.kinds())
        self.assertIn('Automatic revert blocked', self.sent()[-1]['text'])

    def test_saved_revert_of_a_protected_migration_cannot_retry_a_push(self):
        self.land_migration('env.*.migrations', '[[env.prod.migrations]]\ntag = "v1"\n')
        self.forge.fail = 'push'
        with mock.patch.object(merge_batch.revert, 'changed_keys', return_value=[]):
            with self.assertRaises(merge_batch.subprocess.CalledProcessError):
                self.tick()
        self.tick()
        self.assertNotIn('push', self.kinds())
        self.assertIn('Automatic revert blocked', self.sent()[-1]['text'])

    def test_a_timeout_alerts_once_and_resumes_the_same_red_batch(self):
        self.land(1)
        tip = self.land(2, {'fail-2.txt': 'test_a.A.test_a\n'})
        with mock.patch.object(merge_batch.time, 'time', return_value=4e9):
            record = self.tick()
        first, second = self.sent()
        self.assertEqual([row['data']['event'] for row in (first, second)], ['batch_red', 'escalated'])
        reason = record['recovery']['reason']
        self.assertIn('search not finished, 2 of 2 changes left', reason)
        self.assertIn(reason, second['text'])
        self.assertEqual(record['handback']['key'], 'escalated: ' + reason, 'old readers use this same key')
        self.assertIn(f'--dry-run --project example --ref {tip} --initial-green {self.seed}', reason)
        self.assertEqual(record['status']['state'], 'failure')

        self.assertIn('retry', record)
        resumed = self.tick()
        self.assertEqual(resumed['recovery']['action'], 'revert')
        self.assertEqual(resumed['recovery']['culprits'][0]['sha'], tip)
        self.assertNotIn('retry', resumed)
        self.assertEqual(self.kinds().count('pr'), 1)
        self.tick()
        self.assertEqual([row['data']['event'] for row in self.sent()], ['batch_red', 'escalated', 'reverting'])

    def test_a_crash_after_assignment_sends_only_the_outcome_on_restart(self):
        self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        save = merge_batch.save

        def crash(path, record):
            if record.get('handback', {}).get('event') == 'batch_red':
                raise InterruptedError
            save(path, record)

        with mock.patch.object(merge_batch, 'save', crash), self.assertRaises(InterruptedError):
            self.tick()
        self.tick()
        self.assertEqual([row['data']['event'] for row in self.sent()], ['batch_red', 'reverting'])

    def test_a_lost_reply_does_not_repeat_the_assignment(self):
        self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        events = []

        def send(channel, text, target, settings):
            events.append(settings['data']['event'])
            raise merge_batch.subprocess.TimeoutExpired('fixture', 10)

        with mock.patch.dict(sys.modules, {'notify': types.SimpleNamespace(send=send)}):
            self.tick()
        self.assertEqual(events, ['batch_red', 'reverting'])

    def test_a_failed_assignment_is_reported_even_when_confirmation_stalls(self):
        self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        self.heavy.infra_when = ['-confirm-']
        send = mock.Mock(side_effect=[ConnectionRefusedError(), types.SimpleNamespace(delivered=True)])
        with mock.patch.dict(sys.modules, {'notify': types.SimpleNamespace(send=send)}):
            self.assertIn('confirm', self.tick()['retry'])
            self.land(2, {'fix-1.txt': 'test_a.A.test_a\n'})
            self.assertEqual(self.tick()['verdict'], 'green')
        self.assertEqual([call.args[3]['data']['event'] for call in send.call_args_list], ['batch_red', 'escalated'])

    def test_a_revert_that_landed_during_the_resumed_check_is_not_published(self):
        bad = self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        with mock.patch.object(merge_batch.time, 'time', return_value=4e9):
            self.assertIn('retry', self.tick())
        heavy = self.heavy

        def attempt(repo, argv, timeout, log):
            answer = heavy(repo, argv, timeout, log)
            if '-revert-' in log.name:
                self.git('revert', '--no-edit', '-m', '1', bad)
            return answer

        self.heavy = attempt
        self.tick()
        self.assertNotEqual(self.git('rev-parse', 'main'), bad)
        self.assertNotIn('push', self.kinds())

    def test_a_remote_repair_during_the_resumed_check_closes_its_revert_pr_after_fetch(self):
        bad = self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        self.git('push', '-q', 'origin', 'main')
        self.git('fetch', '-q', 'origin')
        with mock.patch.object(merge_batch.time, 'time', return_value=4e9):
            self.assertIn('retry', self.tick('origin/main'))
        self.git('revert', '--no-edit', '-m', '1', bad)
        repaired = self.git('rev-parse', 'HEAD')
        self.git('fetch', '-q', 'origin')
        heavy = self.heavy

        def attempt(repo, argv, timeout, log):
            answer = heavy(repo, argv, timeout, log)
            if '-revert-' in log.name:
                fast_tools.git(self.origin, 'fetch', '-q', str(self.repo), repaired + ':refs/heads/main')
                self.assertEqual(self.git('rev-parse', 'origin/main'), bad)
            return answer

        self.heavy = attempt
        first = self.tick('origin/main')
        self.assertEqual(self.kinds().count('pr'), 1)
        self.assertNotIn('merge', self.kinds())
        self.git('fetch', '-q', 'origin')
        after = self.tick('origin/main')
        self.assertEqual(after['verdict'], 'green')
        self.assertEqual(self.kinds().count('pr'), 1)
        self.assertEqual(self.kinds().count('close'), 1)
        self.assertNotIn('merge', self.kinds())
        self.assertIn('already reverted', self.saved(bad)['recovery']['revert']['outcome'])
        self.assertEqual(self.git('rev-parse', 'origin/main'), repaired)

    def test_a_damaged_or_legacy_timeout_does_not_get_a_new_budget(self):
        tip = self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        with mock.patch.object(merge_batch.time, 'time', return_value=4e9):
            self.tick()
        path = Path(self.project.state) / 'batches' / (tip + '.json')
        saved = self.saved(tip)
        calls = len(self.heavy.calls)
        for checkpoint in ({}, {'remaining': -1}, None):
            if checkpoint is None:
                saved['recovery'].pop('checkpoint', None)
            else:
                saved['recovery']['checkpoint'] = checkpoint
            merge_batch.save(path, saved)
            self.assertNotIn('retry', self.tick())
            self.assertEqual(len(self.heavy.calls), calls)
        self.land(2, {'fix-1.txt': 'test_a.A.test_a\n'})
        self.assertEqual([self.tick()['verdict'] for _ in range(2)], ['green', 'covered'])

    def test_completed_probes_survive_the_timeout_and_the_pair_must_still_fail(self):
        self.land(1)
        self.land(2, {'fail-2.txt': 'test_a.A.test_a\n'})
        self.land(3)
        probes, pairs = set(), set()

        def attempt(repo, argv, timeout, log):
            if '-probe-' in log.name:
                self.assertNotIn(log.name, probes)
                probes.add(log.name)
            if '-pair-' in log.name:
                pairs.add(argv[argv.index('--ref') + 1])
                log.write_text('ok\n')
                return 0, 'job-pair', None
            return original(repo, argv, timeout, log)

        self.heavy, original = attempt, self.heavy
        with mock.patch.object(merge_batch.time, 'time', side_effect=lambda: 4e9 if len(probes) == 3 else 1):
            paused = self.tick()
        self.assertIn('retry', paused)
        self.assertEqual(len(probes), 3)
        self.assertEqual(len(pairs), 0)
        result = self.tick()
        self.assertEqual(len(pairs), 2)
        self.assertIn('did not fail again', result['recovery']['reason'])
        self.assertEqual(result['recovery']['culprits'], [])
        self.assertNotIn('push', self.kinds())

    def test_only_recent_uncovered_reds_get_a_missing_alert(self):
        now = datetime.now(timezone.utc)
        tip = self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        with mock.patch.object(merge_batch.Batch, 'settle', side_effect=InterruptedError):
            with self.assertRaises(InterruptedError):
                self.tick()
        path = Path(self.project.state) / 'batches' / (tip + '.json')
        raw = self.saved(tip)
        self.heavy.infra_when = ['-confirm-']
        with mock.patch.object(merge_batch, 'datetime', wraps=datetime) as clock:
            clock.now.return_value = now
            for age in (7200, 7199):
                raw['completedAt'] = (now - timedelta(seconds=age)).isoformat()
                merge_batch.save(path, raw)
                self.assertIn('confirm', self.tick()['retry'])
                self.assertEqual(len(self.sent()), int(age < 7200))
            merge_batch.save(path, raw)
            self.land(2, {'fix-1.txt': 'test_a.A.test_a\n'})
            self.assertEqual(self.tick()['verdict'], 'green')
            self.assertEqual(self.tick()['verdict'], 'covered')
            self.assertEqual(len(self.sent()), 1)
            self.assertNotIn('handback', self.saved(tip))

    def test_failed_delivery_retries_after_search_and_limits_both_calls(self):
        self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        attempts = []

        def send(channel, text, target, settings):
            attempts.append((settings['timeout_s'], len(self.heavy.calls)))
            return types.SimpleNamespace(delivered=len(attempts) == 2, detail='timeout')

        with mock.patch.dict(sys.modules, {'notify': types.SimpleNamespace(send=send)}):
            result = self.tick()
        self.assertEqual(result['handback']['status'], 'delivered')
        self.assertEqual([seconds for seconds, _ in attempts], [10, 10])
        self.assertLess(attempts[0][1], attempts[1][1])
        self.assertEqual(attempts[1][1], len(self.heavy.calls))

    def legacy_tick(self):
        """Start with an old settled batch saved before its first outcome delivery."""
        with mock.patch.object(merge_batch.Batch, 'alert', return_value=None):
            self.tick()
        return self.tick()


    def test_a_revert_hands_back_its_culprit_pr_and_outcome(self):
        self.land(1)
        culprit = self.land(2, {'fail-2.txt': 'test_a.A.test_a\n'})
        tip = self.land(3)
        record = self.legacy_tick()
        revert = record['recovery']['revert']
        [opened] = self.sent()
        self.assertEqual((opened['target'], opened['data']['event'], opened['data']['culprit'], opened['data']['pr'],
                          opened['data']['revert_pr'], opened['data']['tip']), ('room-1', 'reverting', culprit, 2, 11, tip))
        self.assertIn('revert #11 is open', opened['text'])
        saved = self.saved(tip)['handback']
        self.assertEqual((saved['status'], saved['attempts'], saved['target'], saved['error'], saved['event']),
                         ('delivered', 1, 'room-1', None, 'reverting'))
        self.tick()
        self.assertEqual(len(self.sent()), 1, 'one handback per event')
        self.forge.gates[revert['commit']] = 'success'
        self.tick()
        merged = self.sent()[-1]
        self.assertEqual((merged['data']['event'], merged['data']['culprit'], merged['data']['revert_commit']),
                         ('reverted', culprit, revert['commit']))
        self.assertIn('revert #11 merged', merged['data']['reason'])
        self.assertEqual(self.saved(tip)['handback']['status'], 'delivered')

    def test_an_escalation_hands_back_why_a_person_must_act(self):
        self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        tip = self.land(2, {'fail-2.txt': 'test_b.B.test_b\n'})
        record = self.legacy_tick()
        self.assertEqual(record['recovery']['verdict'], 'two culprits')
        [sent] = self.sent()
        self.assertEqual((sent['data']['event'], sent['data']['tip']), ('escalated', tip))
        self.assertIn('cannot separate #1, #2', sent['data']['reason'])

    def test_a_confirm_only_revert_is_an_escalation(self):
        self.use_factory(confirmOnly=[{'glob': 'billing/**', 'reason': 'billing: a person must confirm'}])
        culprit = self.land(1, {'billing/rates.py': 'x', 'fail-1.txt': 'test_a.A.test_a\n'})
        self.legacy_tick()
        [sent] = self.sent()
        self.assertEqual((sent['data']['event'], sent['data']['culprit']), ('escalated', culprit))
        self.assertIn('confirm-only, a person merges revert #11', sent['data']['reason'])

    def test_a_failed_handback_is_kept_tried_again_and_never_blocks_the_revert(self):
        self.project = dataclasses.replace(self.project, handback={**self.route, 'argv': ['false']})
        tip = self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        record = self.legacy_tick()
        self.assertEqual(record['recovery']['revert']['pr'], 11, 'the revert PR opens anyway')
        self.assertIn('handback not delivered', record['retry'])
        saved = self.saved(tip)['handback']
        self.assertEqual((saved['status'], saved['attempts'], saved['error']), ('failed', 1, 'exit 1'))
        for _ in range(merge_batch.HANDBACK_TRIES + 2):
            self.tick()
        self.assertEqual(self.saved(tip)['handback']['attempts'], merge_batch.HANDBACK_TRIES)
        self.assertNotIn('retry', self.tick())
        self.project = dataclasses.replace(self.project, handback=self.route)
        self.forge.gates[record['recovery']['revert']['commit']] = 'success'
        self.tick()
        self.assertEqual([item['data']['event'] for item in self.sent()], ['reverted'], 'a new event is sent again')

    def test_a_project_without_a_handback_is_marked_unconfigured(self):
        self.project = dataclasses.replace(self.project, handback=None)
        tip = self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        self.assertNotIn('retry', self.tick())
        saved = self.saved(tip)['handback']
        self.assertEqual((saved['status'], saved['target'], saved['event']), ('unconfigured', None, 'reverting'))

    def test_a_green_batch_and_a_dry_run_hand_back_nothing(self):
        self.land(1)
        self.tick()
        self.land(2, {'fail-2.txt': 'test_a.A.test_a\n'})
        merge_batch.tick(self.project, 'main', self.seed, merge_batch.DryForge(), attempt=self.heavy)
        self.assertEqual(self.sent(), [])

    def test_the_text_is_three_plain_lines(self):
        data = {'event': 'escalated', 'project': 'p', 'branch': 'main', 'tip': 'a' * 40, 'failing_specs': ['full'],
                'culprit': 'b' * 40, 'culprit_subject': 'Merge `x`\nand more', 'pr': 7, 'revert_commit': None,
                'revert_pr': None, 'reason': 'x' * 900 + ' `y`'}
        text = merge_batch.summary(data)
        self.assertEqual(len(text.splitlines()), 3)
        self.assertNotIn('`', text)
        self.assertTrue(all(len(line) <= merge_batch.HANDBACK_LINE for line in text.splitlines()))
        self.assertTrue(text.startswith('heavy batch escalated: p main at aaaaaaaaaaaa'))


class ServiceDeliveryExit(_HandbackBase):
    """Integration with optional external batch units and their failure reporter."""

    UNIT_FILES = (
        ('heavy-merge-batch.service', None),
        ('heavy-merge-batch@.service', 'demo'),
    )

    def _red_window(self):
        """Three landings of which #2 is red: the newest one."""
        def steps():
            self.land(1)
            self.land(2, {'fail-2.txt': 'test_a.A.test_a\n'})
            return self.land(3)
        return self.reuse('red window', steps)

    def _instance(self, unit_file, project_id):
        return unit_file.replace('@.', f'@{project_id}.') if project_id else unit_file

    def _unit_contract(self, unit_file, instance, project_id, home):
        path = UNITS / unit_file
        if not path.is_file():
            return {'0', '3'}, ['--completed-red-exit', '--project', project_id or 'example', '--ref', 'main',
                                '--initial-green', self.seed, '--wake', str(home / 'batch.request')]
        text = path.read_text()
        service = [line.split('=', 1) for line in text.split('[Service]', 1)[1].splitlines()
                   if '=' in line and not line.startswith('#')]
        accepted = {tok for key, val in service if key == 'SuccessExitStatus' for tok in val.split()} | {'0'}
        words = shlex.split(dict(service)['ExecStart'])[3:]
        argv = [word.replace('%h', str(home)).replace('%i', project_id or '').replace('${HEAVY_BATCH_INITIAL_GREEN}', self.seed)
                for word in words]
        return accepted, argv

    def _load_report(self):
        path = UNITS / 'ci-unit-failed' / 'report.py'
        if not path.is_file():
            return None
        spec = importlib.util.spec_from_file_location('ci_unit_failed_handback_test', path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    def _run_service(self, unit_file, instance, project_id, notify_mode='deliver', use_unit_argv=True,
                     dry_run=False, post_ok=True, max_sleeps=8):
        root = Path(self.project.state).parent
        home = root / f'home-{instance.replace("@", "_")}'
        accepted, unit_argv = self._unit_contract(unit_file, instance, project_id, home)
        request = Path(unit_argv[unit_argv.index('--wake') + 1])
        request.parent.mkdir(parents=True, exist_ok=True)
        request.write_text(json.dumps({'sha': fast_tools.head(self.repo), 'why': 'landing'}))
        if use_unit_argv:
            argv = []
            i = 0
            while i < len(unit_argv):
                if unit_argv[i] == '--ref':
                    argv += ['--ref', 'main']
                    i += 2
                else:
                    argv.append(unit_argv[i])
                    i += 1
            if '--ref' not in argv:
                argv += ['--ref', 'main']
        else:
            argv = ['--project', self.project.name, '--ref', 'main', '--initial-green', self.seed]
        if dry_run:
            argv.append('--dry-run')
        sleeps, real_tick, real_serve = [], merge_batch.tick, merge_batch.serve_wake

        def fake_send(_kind, _text, _target, _settings):
            if notify_mode == 'raise':
                raise OSError('transport down')
            ok = notify_mode == 'deliver'
            return types.SimpleNamespace(delivered=ok, detail=None if ok else 'not delivered')

        def bounded_sleep(seconds):
            sleeps.append(seconds)
            if len(sleeps) > max_sleeps:
                raise AssertionError(f'wake loop exceeded {max_sleeps} pauses')

        forge = self.forge
        orig_post = forge.post_status
        if not post_ok:
            forge.post_status = lambda sha, state, desc: False
        try:
            with mock.patch.dict(sys.modules, {'notify': types.SimpleNamespace(send=fake_send)}), \
                    mock.patch.object(merge_batch, 'gate_home', return_value=str(home)), \
                    mock.patch.object(merge_batch.projects, 'load', return_value=self.project), \
                    mock.patch.object(merge_batch, 'GitHub', return_value=forge), \
                    mock.patch.object(merge_batch, 'tick',
                                      side_effect=lambda p, r, g, f, **kw: real_tick(p, r, g, f, attempt=self.heavy, **kw)), \
                    mock.patch.object(merge_batch, 'serve_wake',
                                      side_effect=lambda req, run: real_serve(req, run, sleep=bounded_sleep)), \
                    mock.patch('builtins.print'):
                rc = merge_batch.main(argv)
        finally:
            forge.post_status = orig_post
        left = [p.name for p in (request, request.with_name(request.name + '.taken')) if p.exists()]
        return rc, sleeps, left, accepted

    def _alert_for(self, report, instance, state_dir, runtime_dir, accepted, rc, inv_id, now_s):
        alerts = []
        if str(rc) in accepted:
            return 'success', alerts
        if report is None:
            return 'exit-code', [f'Exit status {rc} (exited)']
        with mock.patch.object(report, 'send', side_effect=lambda msg: alerts.append(msg) or True), \
                mock.patch.object(report.time, 'time', return_value=now_s):
            report.main(['alert', instance, str(runtime_dir), str(state_dir)],
                        {'MONITOR_UNIT': instance, 'MONITOR_INVOCATION_ID': inv_id,
                         'MONITOR_SERVICE_RESULT': 'exit-code', 'MONITOR_EXIT_CODE': 'exited',
                         'MONITOR_EXIT_STATUS': str(rc)})
        return 'exit-code', alerts

    def test_a_search_timeout_keeps_the_wake_and_resumes_without_the_infra_pause(self):
        tip = self._red_window()
        unit, project = self.UNIT_FILES[0]
        with mock.patch.object(merge_batch.time, 'time', return_value=4e9):
            rc, sleeps, left, _ = self._run_service(unit, self._instance(unit, project), project)
        self.assertEqual((rc, sleeps, left), (3, [], []))
        self.assertEqual(self.saved(tip)['recovery']['revert']['pr'], 11)
        self.assertEqual(self.kinds().count('pr'), 1)

    def test_delivered_red_and_inherited_exit_3_and_preserve_cooldown_on_both_units(self):
        report = self._load_report()
        for unit_file, project_id in self.UNIT_FILES:
            instance = self._instance(unit_file, project_id)
            with self.subTest(unit=instance):
                self.setUp()
                tip_red = self._red_window()
                state_dir = Path(self.project.state).parent / 'alert-state'
                runtime_dir = Path(self.project.state).parent / 'alert-runtime'
                state_dir.mkdir(exist_ok=True)
                runtime_dir.mkdir(exist_ok=True)
                rc_cli, _, _, _ = self._run_service(unit_file, instance, project_id, use_unit_argv=False)
                self.assertEqual(rc_cli, 1, 'default CLI without --completed-red-exit keeps exit 1')
                self.assertEqual(self.saved(tip_red)['handback']['status'], 'delivered')

                rc_red, sleeps, left, accepted = self._run_service(unit_file, instance, project_id)
                self.assertEqual((rc_red, sleeps, left), (3, [], []))
                res, alerts = self._alert_for(report, instance, state_dir, runtime_dir, accepted, rc_red, 'red-1', 1000)
                self.assertEqual((res, alerts), ('success', []))

                self.land(4)
                rc_inh, sleeps, left, _ = self._run_service(unit_file, instance, project_id)
                self.assertEqual((rc_inh, sleeps, left), (3, [], []))
                res, alerts = self._alert_for(report, instance, state_dir, runtime_dir, accepted, rc_inh, 'inh-1', 1100)
                self.assertEqual((res, alerts), ('success', []))

                rc_inh_cli, _, _, _ = self._run_service(unit_file, instance, project_id, use_unit_argv=False)
                self.assertEqual(rc_inh_cli, 1, 'default CLI keeps exit 1 for inherited')

                res_crash, crash_alerts = self._alert_for(report, instance, state_dir, runtime_dir, accepted, 1, 'crash-1', 1300)
                self.assertEqual((res_crash, len(crash_alerts)), ('exit-code', 1))
                self.assertIn('Exit status 1 (exited)', crash_alerts[0])

    def test_failed_and_unconfigured_handbacks_stay_exit_1_and_alert_on_both_units(self):
        report = self._load_report()
        modes = (
            ('fail', 'failed', merge_batch.HANDBACK_TRIES - 2),
            ('raise', 'failed', merge_batch.HANDBACK_TRIES - 2),
            ('unconfigured', 'unconfigured', 0),
        )
        for unit_file, project_id in self.UNIT_FILES:
            instance = self._instance(unit_file, project_id)
            # a unit gives only its argv and exit statuses, so the second one needs one failed handback, not each mode
            for mode, want_status, want_pauses in modes if project_id is None else modes[:1]:
                with self.subTest(unit=instance, mode=mode):
                    self.setUp()
                    if mode == 'unconfigured':
                        self.project = dataclasses.replace(self.project, handback=None)
                    tip_red = self._red_window()
                    state_dir = Path(self.project.state).parent / 'alert-state'
                    runtime_dir = Path(self.project.state).parent / 'alert-runtime'
                    state_dir.mkdir(exist_ok=True)
                    runtime_dir.mkdir(exist_ok=True)
                    rc, sleeps, left, accepted = self._run_service(
                        unit_file, instance, project_id, notify_mode='deliver' if mode == 'unconfigured' else mode)
                    self.assertEqual((rc, sleeps, left), (1, [merge_batch.WAKE_RETRY_S] * want_pauses, []))
                    self.assertEqual(self.saved(tip_red)['handback']['status'], want_status)
                    res, alerts = self._alert_for(report, instance, state_dir, runtime_dir, accepted, rc, 'b1-red', 1000)
                    self.assertEqual((res, len(alerts)), ('exit-code', 1))

                    self.land(4)
                    rc_inh, sleeps_inh, left_inh, _ = self._run_service(
                        unit_file, instance, project_id, notify_mode='deliver' if mode == 'unconfigured' else mode)
                    self.assertEqual((rc_inh, sleeps_inh, left_inh), (3, [], []))

    def test_older_delivery_failure_cannot_retry_a_new_green_or_inherited_batch(self):
        unit, project = self.UNIT_FILES[0]
        instance = self._instance(unit, project)
        tip = self.land(1, {'fail-1.txt': 'test_a.A.test_a\n'})
        self.project = dataclasses.replace(self.project, handback={**self.route, 'argv': ['false']})
        self.assertIn('handback not delivered', self.tick()['retry'])
        for number, files, verdict, code in [(2, {}, 'inherited', 3),
                                              (3, {'fix-1.txt': 'test_a.A.test_a\n'}, 'green', 0)]:
            new = self.land(number, files)
            rc, pauses, left, _ = self._run_service(unit, instance, project, notify_mode='fail')
            self.assertEqual(self.saved(new)['verdict'], verdict)
            self.assertEqual((rc, pauses, left), (code, [], []))
            self.assertEqual(self.saved(tip)['handback']['status'], 'failed')

    def test_status_failure_dry_run_and_old_revert_delivery(self):
        unit_file, project_id = self.UNIT_FILES[0]
        instance = self._instance(unit_file, project_id)
        self._red_window()
        rc_dry, _, _, _ = self._run_service(unit_file, instance, project_id, dry_run=True)
        self.assertEqual(rc_dry, 1, '--dry-run posts nothing and delivers nothing')

        rc_nostatus, _, _, _ = self._run_service(unit_file, instance, project_id, post_ok=False)
        self.assertEqual(rc_nostatus, 1, 'status posting failure must not exit 3')

        self.setUp()
        tip = self._red_window()
        rc1, _, _, _ = self._run_service(unit_file, instance, project_id, notify_mode='deliver')
        self.assertEqual(rc1, 3)
        self.land(4)
        rc_inh_nostatus, _, _, _ = self._run_service(unit_file, instance, project_id, post_ok=False)
        self.assertEqual(rc_inh_nostatus, 1, 'inherited status posting failure must not exit 3')

        # A pre-upgrade record still owes its final revert outcome.
        saved = self.saved(tip)
        saved['handback']['key'] = 'reverting: revert #11 is open'
        merge_batch.save(Path(self.project.state) / 'batches' / (tip + '.json'), saved)
        revert_commit = saved['recovery']['revert']['commit']
        self.forge.gates[revert_commit] = 'success'
        rc2, sleeps2, _, _ = self._run_service(unit_file, instance, project_id, notify_mode='fail')
        self.assertEqual((rc2, sleeps2), (3, []))
        self.assertEqual((self.saved(tip)['handback']['event'], self.saved(tip)['handback']['status']), ('reverted', 'failed'))

