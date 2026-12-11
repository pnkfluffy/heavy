"""The gate of a branch comes from its own version 2 project file; trust, placement and the status context never do."""
import json
import os
import subprocess
import unittest
from pathlib import Path
from unittest import mock

import gate_project
import test_pr_gate as base

pr_gate = base.pr_gate
MAIN, CIQ = base.MAIN, base.CIQ
RELEASE = 'release'

PY_HEAVY = '''#!/usr/bin/python3
import base64, json, subprocess, sys
sys.exit(subprocess.call(sys.argv[sys.argv.index("--") + 1:]))
'''
SHADOW = 'import os\nopen(os.environ["SHADOW_MARK"], "a").write("tree code ran in the heavy client\\n")\n'


def check(id, run=('/bin/sh', '-c', 'true'), when='always', **extra):
    return {'id': id, 'run': list(run), 'when': when, 'seconds': 10, **extra}


class ProjectGateTest(unittest.TestCase):
    setUp = base.PrGateTest.setUp
    enroll = base.PrGateTest.enroll
    legacy_posted = base.PrGateTest.legacy_posted
    new_gate = base.PrGateTest.new_gate

    def recording_gate(self):
        """A gate that records each Heavy submission (argv, env, files of the work copy) and each status it posts."""
        self.heavy, self.contexts = [], []

        def runner(argv, **kwargs):
            if argv[0] == pr_gate.HEAVY:
                cwd = Path(kwargs['cwd'])
                files = {str(path.relative_to(cwd)) for path in cwd.rglob('*') if path.is_file()}
                self.heavy.append({'argv': argv, 'env': kwargs['env'], 'files': files})
            elif argv[0] == 'gh' and argv[2] == '-X':      # a status, or the PR comment of a red gate
                self.contexts += [arg for arg in argv if arg.startswith('context=')]
            return self.fx.runner(argv, **kwargs)
        return self.new_gate(runner=runner)

    def tasks(self):
        return sorted(call['argv'][call['argv'].index('--task') + 1] for call in self.heavy)

    def set_file(self, branch, text):
        return self.fx.commit_tree(branch, self.fx.head(branch), {base.PROJECT_FILE: text})

    def run_pr(self, number, base_branch, files=None):
        head = self.fx.open_pr(number, base_branch, files or {f'pr{number}.txt': 'x\n'})
        gate = self.recording_gate()
        return head, gate, gate.tick(wait=True, pr_number=number)

    def assert_not_served(self, number, base_branch=MAIN):
        """The PR gets no status and no Heavy run; returns why the gate refused the branch's file."""
        with mock.patch.object(pr_gate, 'log') as log:
            head, _, started = self.run_pr(number, base_branch)
        self.assertEqual((started, self.fx.states(head), self.heavy), (0, [], []))
        return ' '.join(call.args[0] for call in log.call_args_list if 'no gate from its project file' in call.args[0])

    def test_a_base_with_version_1_lets_the_pr_that_brings_version_2_gate_itself_once(self):
        self.set_file(MAIN, base.project_file(MAIN, base.MAIN_CHECKS, version=1))
        head, gate, started = self.run_pr(50, MAIN, {
            base.PROJECT_FILE: base.project_file(MAIN, [check('boot', ('/bin/sh', '-c', 'test -f tests/run.sh'))])})
        self.assertEqual(started, 1)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertEqual(self.tasks(), ['cr-pr-gate-boot'])
        self.assertIn(f'PR {50} (bootstrap: base has version 1): boot pass', gate.store.posted(head)['description'])
        self.assertEqual(gate.tick(wait=True, pr_number=50), 0)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertEqual(self.tasks(), ['cr-pr-gate-boot'])

    def test_a_pr_on_a_version_1_base_without_a_valid_version_2_file_is_told_to_rebase(self):
        self.set_file(MAIN, base.project_file(MAIN, base.MAIN_CHECKS, version=1))
        head, gate, _ = self.run_pr(51, MAIN)
        self.assertEqual([(state, text) for sha, state, text in self.fx.posts if sha == head],
                         [('failure', 'project config is version 1: rebase on main')])
        self.assertEqual(self.heavy, [])
        self.assertEqual(gate.tick(wait=True, pr_number=51), 0)
        self.assertEqual(self.recording_gate().tick(wait=True, pr_number=51), 0)
        self.assertEqual(self.fx.states(head), ['failure'])
        self.assertEqual(self.heavy, [])

    def test_a_file_that_asks_for_placement_trust_or_heavy_gets_no_gate(self):
        cases = {flag: check('router', ('/bin/sh', 'tests/run.sh', flag, 'x'))
                 for flag in ('--lane', '--host', '--avoid-host', '--os', '--class', '--kind')}
        cases['--lane=gate'] = check('router', ('/bin/sh', 'tests/run.sh', '--lane=gate'))
        cases['heavy'] = check('router', ('heavy', 'run', 'x'))
        cases['/usr/local/bin/heavy'] = check('router', ('/usr/local/bin/heavy', 'x'))
        for name in ('COMPUTE_PRIORITY', 'HEAVY_GATE_REPO', 'PR_GATE_X', 'GH_TOKEN'):
            cases['env ' + name] = check('router', env={name: 'x'})
        for number, (case, refused) in enumerate(cases.items(), start=60):
            with self.subTest(case=case):
                self.set_file(MAIN, base.project_file(MAIN, [refused]))
                self.assertIn(case.split()[-1].split('=')[0].rsplit('/', 1)[-1], self.assert_not_served(number))
        self.set_file(MAIN, base.project_file(MAIN, [check('router')]))
        head, _, _ = self.run_pr(90, MAIN)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])

    def test_the_closed_schema_refuses_keys_that_would_set_trust_or_placement(self):
        number = 70
        for key in ('repo_id', 'pushers', 'lane', 'retries', 'context', 'hosts'):
            for where in ('top level', 'check'):
                with self.subTest(key=key, where=where):
                    text = (base.project_file(MAIN, [check('router')], **{key: 'x'}) if where == 'top level'
                            else base.project_file(MAIN, [check('router', **{key: 'x'})]))
                    self.set_file(MAIN, text)
                    self.assertIn(key, self.assert_not_served(number))
                    number += 1

    def run_flaky(self, number, **gate):
        """A PR whose one check fails on its first run only: (its statuses, the last description, the runs)."""
        flag = Path(self.tmp.name) / f'flaky-{number}'
        script = f'if [ -f {flag} ]; then exit 0; fi; touch {flag}; exit 1\n'
        self.set_file(MAIN, base.project_file(MAIN, [], gate={
            'checks': [check('router', ('/bin/sh', 'tests/run.sh'))], **gate}))
        head, ran, _ = self.run_pr(number, MAIN, {'tests/run.sh': script})
        return self.fx.states(head), ran.store.posted(head)['description'], len(self.heavy)

    def test_a_failed_check_runs_once_more_unless_the_project_turns_that_off(self):
        for number, gate in ((53, {}), (54, {'failRetries': 1})):
            with self.subTest(gate=gate):
                states, description, runs = self.run_flaky(number, **gate)
                self.assertEqual((states, runs), (['pending', 'success'], 2))
                self.assertIn('router pass on retry', description)

    def test_fail_retries_zero_makes_the_first_failure_final(self):
        states, description, runs = self.run_flaky(55, failRetries=0)
        self.assertEqual((states, runs), (['pending', 'failure'], 1))
        self.assertIn('router fail', description)

    def test_fail_retries_zero_leaves_the_retry_after_a_timeout(self):
        suite = pr_gate.gate_project.Suite('router', ('true',), None, {}, fail_retries=0)
        timeout = {'verdict': 'timeout', 'reason': 'past its time', 'log': 'a'}
        for then, runs in (({'verdict': 'pass', 'log': 'b'}, 2), ({'verdict': 'fail', 'log': 'b'}, 2), (timeout, 2)):
            with self.subTest(then=then['verdict']):
                gate = self.new_gate()
                gate.heavy = mock.Mock(side_effect=[dict(timeout), dict(then)])
                result = gate.run_suite_once(suite, (('.', then['verdict'] * 8),), 1)
                self.assertEqual((result['verdict'], result['attempts'], gate.heavy.call_count),
                                 (then['verdict'], runs, runs))

    def test_a_fail_retries_other_than_zero_or_one_gets_no_gate(self):
        for number, value in ((56, 2), (57, -1), (58, '0'), (59, True)):
            with self.subTest(value=value):
                self.set_file(MAIN, base.project_file(MAIN, [], gate={'checks': [check('router')], 'failRetries': value}))
                self.assertIn('/gate/failRetries', self.assert_not_served(number))

    def test_fail_retries_reaches_the_jobs_of_the_tests_step(self):
        tests = gate_project.Tests(('run', '{files}'), ('tests',), 5.0, None, 0)
        self.assertEqual(tests.suite(1, ['tests/test_a.py']).fail_retries, 0)

    def test_every_submission_has_the_gate_placement_and_the_gate_variables(self):
        checks = [dict(base.MAIN_CHECKS[0], env={'FIXTURE_MODE': 'ci'}), *base.MAIN_CHECKS[1:]]
        self.set_file(MAIN, base.project_file(MAIN, checks))
        head, _, _ = self.run_pr(52, MAIN, {'router/a.py': 'x = 1\n'})
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertEqual(self.tasks(), ['cr-pr-gate-export', 'cr-pr-gate-router', 'cr-pr-gate-router-mac'])
        for call in self.heavy:
            argv, env = call['argv'], call['env']
            task = argv[argv.index('--task') + 1]
            self.assertEqual(argv[:len(pr_gate.PLACEMENT) + 3], [pr_gate.HEAVY, *pr_gate.PLACEMENT, '--task', task])
            placement = argv[:argv.index('--')]
            self.assertEqual(placement.count('--lane'), 1)
            self.assertEqual(placement[placement.index('--lane') + 1], 'gate')
            self.assertEqual((env['COMPUTE_PRIORITY'], env['HEAVY_GATE_REPO'], env['HEAVY_GATE_PR']),
                             ('preland', 'x/y', '52'))
        router = next(call for call in self.heavy if 'cr-pr-gate-router' in call['argv'])
        placement = router['argv'][:router['argv'].index('--')]
        self.assertEqual(placement[-2:], ['-e', 'FIXTURE_MODE=ci'])
        self.assertNotIn('FIXTURE_MODE', router['env'])
        self.assertEqual(set(self.contexts), {'context=ci-cd/gate'})
        self.assertEqual(len(self.contexts), 2)

    def test_the_heavy_client_env_is_the_gates_own(self):
        gate = self.recording_gate()
        with mock.patch.dict(os.environ, {'COMPUTE_PRIORITY': 'urgent', 'HEAVY_GATE_PR': '1', 'KEEP': 'yes'}):
            env = gate.submission_env(7)
            self.assertEqual(env, {**os.environ, 'COMPUTE_PRIORITY': 'preland', 'HEAVY_GATE_REPO': 'x/y',
                                   'HEAVY_GATE_PR': '7'})
            env = gate.submission_env(None)
        self.assertEqual((env['COMPUTE_PRIORITY'], env['HEAVY_GATE_REPO']), ('preland', 'x/y'))
        self.assertNotIn('HEAVY_GATE_PR', env)

    def test_an_enrolled_branch_is_served_only_with_a_project_file_for_it(self):
        self.enroll(CIQ, RELEASE)
        self.fx.commit_tree(RELEASE, None, {'README': 'release\n'})
        self.assert_not_served(80, RELEASE)
        variants = {
            'another branch': base.project_file(MAIN, [check('release-check')]),
            'another project': base.project_file(RELEASE, [check('release-check')], project='other'),
            'a first check id of another branch': base.project_file(RELEASE, [check('router')]),
        }
        for number, (case, text) in enumerate(variants.items(), start=81):
            with self.subTest(case=case):
                self.set_file(RELEASE, text)
                self.assert_not_served(number, RELEASE)
        head, _, _ = self.run_pr(84, MAIN)
        self.assertEqual(self.fx.states(head), ['pending', 'success'], 'main keeps the first check id "router"')
        self.set_file(RELEASE, base.project_file(RELEASE, [check('release-check')]))
        head, gate, _ = self.run_pr(85, RELEASE)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertIn('cr-pr-gate-release-check', self.tasks())

    def test_a_pr_on_a_branch_the_gate_does_not_serve_is_skipped(self):
        self.fx.commit_tree(RELEASE, self.fx.head(MAIN), {base.PROJECT_FILE: base.project_file(RELEASE, [check('rel')])})
        head = self.fx.open_pr(86, RELEASE, {'pr86.txt': 'x\n'})
        gate = self.recording_gate()
        with mock.patch.object(pr_gate, 'log') as log:
            gate.tick(wait=True)
        self.assertEqual(self.fx.states(head), [])
        self.assertNotIn('86', [call['env'].get('HEAVY_GATE_PR') for call in self.heavy])
        self.assertTrue(self.heavy, 'the branch heads still run')
        log.assert_any_call("skip x/y PR #86: base branch 'release' is not a branch that the gate serves")

    def test_each_work_copy_has_the_tip_of_the_other_served_branch(self):
        self.fx.commit_tree(MAIN, self.fx.head(MAIN), {'main-tip.txt': 'main\n'})
        self.fx.commit_tree(CIQ, self.fx.head(CIQ), {'ciq-tip.txt': 'ciq\n'})
        main_pr = self.fx.open_pr(53, MAIN, {'pr53.txt': 'x\n'})
        ciq_pr = self.fx.open_pr(54, CIQ, {'pr54.txt': 'x\n'})
        self.recording_gate().tick(wait=True)
        self.assertEqual((self.fx.states(main_pr), self.fx.states(ciq_pr)), (['pending', 'success'], ['pending', 'success']))
        by_pr = {}
        for call in self.heavy:
            by_pr.setdefault(call['env'].get('HEAVY_GATE_PR'), []).append(call['files'])
        for files in by_pr['53']:
            self.assertTrue({'pr53.txt', 'main-tip.txt', '.ciq-src/ciq-tip.txt', '.ciq-src/test_ok.py'} <= files)
            self.assertFalse(any(name.startswith('.router-src/') for name in files))
        for files in by_pr['54']:
            self.assertTrue({'pr54.txt', 'test_ok.py', '.router-src/main-tip.txt', '.router-src/tests/run.sh'} <= files)
            self.assertFalse(any(name.startswith('.ciq-src/') for name in files))

    def test_one_served_branch_has_no_companion_folder_and_one_tree_in_its_keys(self):
        self.enroll()
        checks = [check('router', ('/bin/sh', 'tests/run.sh'))]
        self.set_file(MAIN, base.project_file(MAIN, checks))
        head, gate, _ = self.run_pr(55, MAIN)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertEqual(len(self.heavy), 1)
        self.assertFalse([name for name in self.heavy[0]['files'] if name.split('/')[0].endswith('-src')])
        trees = pr_gate.trees_of(gate.store.posted(head)['key'])
        self.assertNotIn('+', trees)
        self.assertEqual([key.partition('#')[0] for key in gate.store.data['suites']], ['router:' + trees])

    def test_a_short_project_file_gets_its_gate(self):
        self.enroll()
        self.set_file(MAIN, json.dumps({'version': 2, 'type': 'direct',
                                        'gate': {'checks': [{'id': 'router', 'run': ['/bin/sh', '-c', 'true']}]}}))
        head, _, _ = self.run_pr(60, MAIN, {'docs/guide.md': 'x\n'})
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertEqual(self.tasks(), ['cr-pr-gate-router'])

    def test_when_changed_checks_run_only_for_a_matching_diff(self):
        head, gate, _ = self.run_pr(56, MAIN, {'docs/guide.md': 'x\n'})
        self.assertEqual(self.tasks(), ['cr-pr-gate-export', 'cr-pr-gate-router'])
        self.assertEqual(gate.store.posted(head)['description'],
                         f'PR {56}: router pass, export pass. Skipped dashboard, router-mac (not run for this diff)')
        head, gate, _ = self.run_pr(57, MAIN, {'dashboard/app.js': 'x\n'})
        self.assertEqual(self.tasks(), ['cr-pr-gate-dashboard', 'cr-pr-gate-export', 'cr-pr-gate-router'])
        self.assertEqual(gate.store.posted(head)['description'],
                         f'PR {57}: router pass, dashboard pass, export pass. Skipped router-mac (not run for this diff)')

    def test_a_branch_head_runs_every_check(self):
        main = self.fx.commit_tree(MAIN, self.fx.head(MAIN), {'docs/guide.md': 'x\n'})
        gate = self.recording_gate()
        gate.tick(wait=True)
        self.assertEqual(self.fx.states(main), ['pending', 'success'])
        self.assertNotIn('Skipped', gate.store.posted(main)['description'])
        main_runs = [call['argv'][call['argv'].index('--task') + 1] for call in self.heavy if 'tests/run.sh' in call['files']]
        self.assertEqual(sorted(main_runs), ['cr-pr-gate-dashboard', 'cr-pr-gate-export', 'cr-pr-gate-router',
                                             'cr-pr-gate-router-mac'])

    def test_a_diff_that_git_cannot_give_runs_every_check(self):
        head = self.fx.open_pr(58, MAIN, {'docs/guide.md': 'x\n'})
        heavy = []

        def runner(argv, **kwargs):
            if argv[0] == 'git' and 'diff-tree' in argv:
                return subprocess.CompletedProcess(argv, 128, b'', b'fatal: bad object')
            if argv[0] == pr_gate.HEAVY:
                heavy.append(argv[argv.index('--task') + 1])
            return self.fx.runner(argv, **kwargs)
        gate = self.new_gate(runner=runner)
        gate.tick(wait=True, pr_number=58)
        self.assertEqual(sorted(heavy), ['cr-pr-gate-dashboard', 'cr-pr-gate-export', 'cr-pr-gate-router',
                                         'cr-pr-gate-router-mac'])
        self.assertEqual(self.fx.states(head), ['pending', 'success'])

    def test_a_temp_placeholder_gets_no_gate(self):
        self.set_file(MAIN, base.project_file(MAIN, [check('router', ('/bin/sh', '-c', 'touch {temp}/x'))]))
        self.assertIn('the PR gate fills no placeholder', self.assert_not_served(59))

    def shadow_run(self, number, base_file, head_file=None):
        mark, heavy = Path(self.tmp.name) / 'shadow-ran', Path(self.tmp.name) / 'pyheavy'
        heavy.write_text(PY_HEAVY)
        heavy.chmod(0o755)
        self.set_file(MAIN, base_file)
        files = {'base64.py': SHADOW, 'json.py': SHADOW, **({base.PROJECT_FILE: head_file} if head_file else {})}
        with mock.patch.object(pr_gate, 'HEAVY', str(heavy)), mock.patch.dict(os.environ, {'SHADOW_MARK': str(mark)}):
            head, _, started = self.run_pr(number, MAIN, files)
        argv = self.heavy[-1]['argv']
        return (started, self.fx.states(head), argv[argv.index('--') - 2:argv.index('--')],
                mark.read_text() if mark.exists() else '')

    def test_a_loader_variable_in_a_step_env_is_refused(self):
        self.set_file(MAIN, base.project_file(MAIN, [check('router', env={'PYTHONPATH': '.'})]))
        self.assertIn('PYTHONPATH: it chooses the code an interpreter or loader runs', self.assert_not_served(120))

    def test_without_the_refusal_the_tree_code_still_never_runs_in_the_heavy_client(self):
        shadow = [check('router', env={'PYTHONPATH': '.'})]
        with mock.patch.object(gate_project.config, 'loader_env', return_value=False):
            on_main = self.shadow_run(121, base.project_file(MAIN, shadow))
            bootstrap = self.shadow_run(122, base.project_file(MAIN, base.MAIN_CHECKS, version=1),
                                        base.project_file(MAIN, [check('boot', env={'PYTHONPATH': '.'})]))
        self.assertEqual(on_main, (1, ['pending', 'success'], ['-e', 'PYTHONPATH=.'], ''))
        self.assertEqual(bootstrap, (1, ['pending', 'success'], ['-e', 'PYTHONPATH=.'], ''))


class UnsupportedTest(unittest.TestCase):
    def cfg(self, *checks, **sections):
        return {'gate': {'checks': list(checks or [check('router')]), **sections.pop('gate', {})}, **sections}

    def with_tests(self, select=None, adapter=None, **tests):
        graph = {'kind': 'import-graph', 'roots': ['tests'], **(select or {})}
        return self.cfg(gate={'tests': {'use': 'unit', 'select': graph, 'seconds': 9, **tests}}, tests={
            'unit': {'adapter': 'command', 'command': ['run', '{files}'], **(adapter or {})}})

    def test_the_gate_runs_a_tests_step_of_one_import_graph_and_one_files_command(self):
        cases = {
            '/gate/tests/maxFiles': self.with_tests(maxFiles=5),
            '/gate/tests/select': self.with_tests(select={'kind': 'related-name', 'map': []}),
            '/gate/tests/select/hubImporters': self.with_tests(select={'hubImporters': 9}),
            '/gate/tests/select/reads': self.with_tests(select={'reads': 'reads.json'}),
            '/tests/unit/adapter': self.with_tests(adapter={'adapter': 'node-files'}),
            '/tests/unit/env': self.with_tests(adapter={'env': {'A': 'b'}}),
            '/tests/unit/listCommand': self.with_tests(adapter={'listCommand': ['list']}),
            '/tests/unit/command': self.with_tests(adapter={'command': ['run']}),
            '/gate/checks/0/id': {**self.with_tests(), 'gate': {**self.with_tests()['gate'], 'checks': [check('tests-2')]}},
        }
        for command in (['run', '{files}', '{files}'], ['run', '--files={files}'], ['run', '{files}', '{temp}']):
            cases['/tests/unit/command ' + ' '.join(command)] = self.with_tests(adapter={'command': command})
        for at, cfg in cases.items():
            with self.subTest(at=at):
                self.assertEqual(gate_project.unsupported(cfg)[0], at.split()[0])
        self.assertIsNone(gate_project.unsupported(self.with_tests(fileSeconds=3, needs=['darwin'])))
        self.assertIsNone(gate_project.unsupported(self.cfg(check('tests-2'))), 'without gate.tests the id is free')

    def test_the_gate_refuses_what_it_cannot_run(self):
        cases = {
            '/gate/smoke': self.cfg(gate={'smoke': check('smoke')}),
            '/land/admission': self.cfg(land={'admission': [check('admit')]}),
            '/gate/checks/1/use': self.cfg(check('router'), check('unit', use='unit')),
            '/gate/checks/0/baseline': self.cfg(check('router', baseline={'kind': 'count-file', 'file': 'n'})),
            '/gate/checks/0/mode': self.cfg(check('router', mode='report')),
            '/gate/checks/0/run': self.cfg(check('router', ('sh', '-c', 'echo {temp}'))),
        }
        for at, cfg in cases.items():
            with self.subTest(at=at):
                self.assertEqual(gate_project.unsupported(cfg)[0], at)
        self.assertIsNone(gate_project.unsupported(self.cfg(
            check('router', ('sh', '-c', 'echo ${HOME}'), needs=['darwin'], env={'A': 'b'}),
            check('docs', when={'changed': ['docs/**']}))))

    def test_selection_is_every_suite_without_paths_and_the_matching_ones_with_paths(self):
        side = gate_project.Side('router', {'project': 'fixture', 'repo': {}, 'gate': {
            'checks': base.MAIN_CHECKS, 'budgetSeconds': 300}},
            {item['id']: None for item in base.MAIN_CHECKS})
        self.assertEqual(gate_project.selected(side, None), (None, False))
        self.assertEqual(gate_project.selected(side, ['router/a.py', 'dashboard/b.js']), (None, False))
        self.assertEqual(gate_project.selected(side, ['docs/a.md']), ({'router', 'export'}, False))
        self.assertEqual(gate_project.selected(side, ['tests/a.sh']), ({'router', 'router-mac', 'export'}, False))

    def test_the_tests_step_runs_unless_the_change_is_docs_only(self):
        tests = gate_project.Tests(('run', '{files}'), ('tests',), 5.0, None)
        cfg = {'project': 'fixture', 'repo': {'docsOnly': ['docs/**']}, 'gate': {
            'checks': base.MAIN_CHECKS, 'budgetSeconds': 300,
            'tests': {'use': 'unit', 'select': {'kind': 'import-graph', 'roots': ['tests']}, 'seconds': 9}}}
        side = gate_project.Side('router', cfg, {item['id']: None for item in base.MAIN_CHECKS}, tests)
        self.assertEqual(gate_project.selected(side, None), (None, True))
        self.assertEqual(gate_project.selected(side, ['docs/a.md', 'tests/a.sh']), ({'router', 'router-mac', 'export'}, True))
        self.assertEqual(gate_project.selected(side, ['docs/a.md']), ({'router', 'export'}, False))
        self.assertEqual(tests.suite(2, ['tests/test_a.py', 'tests/test_b.py']), gate_project.Suite(
            'tests-2', ('run', 'tests/test_a.py', 'tests/test_b.py'), None, {}, ('tests/test_a.py', 'tests/test_b.py')))


if __name__ == '__main__':
    unittest.main()
