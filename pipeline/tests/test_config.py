"""S0: schema, semantic rules and dry plan of .ci/factory.json."""
import copy
import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from engine import config, plans, rules
from engine.schemacheck import Checker, SchemaError
from engine.tree import FolderTree, GitTree
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

DATA = Path(__file__).resolve().parent / 'data'
MINIMAL = DATA / 'minimal'
BASE = json.loads((MINIMAL / '.ci/factory.json').read_text())
CLI = DATA.parents[1] / 'cli.py'


def codes(problems):
    return sorted({p['code'] for p in problems})


class Fixture(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / 'tree'
        shutil.copytree(MINIMAL, self.root)
        self.tree = FolderTree(self.root)

    def tearDown(self):
        self.tmp.cleanup()

    def check(self, mutate=None, project=None):
        data = copy.deepcopy(BASE)
        if mutate:
            mutate(data)
        return config.validate(self.tree, project, text=json.dumps(data))[1]


class Valid(Fixture):
    def test_minimal_is_valid(self):
        cfg, problems = config.validate(self.tree, 'minimal')
        self.assertEqual(problems, [])
        self.assertEqual(cfg['project'], 'minimal')

    def test_git_tree_reads_the_commit(self):
        subprocess.run(['git', 'init', '-q', str(self.root)], check=True)
        subprocess.run(['git', '-C', str(self.root), 'add', '-A'], check=True)
        subprocess.run(['git', '-C', str(self.root), '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-qm', 'x'],
                       check=True)
        (self.root / 'scripts/smoke.mjs').unlink()     # the working tree differs; the commit has it
        self.assertEqual(config.validate(GitTree(self.root, 'HEAD'))[1], [])
        self.assertIn('E-PATH', codes(config.validate(self.tree)[1]))


class PythonToolchain(Fixture):
    @staticmethod
    def python_only(data):
        data['toolchain'] = {'python': '/usr/bin/python3'}
        data['tests']['vitest'] = {'adapter': 'command', 'command': ['/usr/bin/python3', '-m', 'unittest']}
        for check in data['gate']['checks'] + [data['gate']['smoke']]:
            check['run'] = ['/usr/bin/python3', '-m', 'unittest']

    def drop_tree_node(self):
        package = json.loads((self.root / 'package.json').read_text())
        package.pop('engines')
        (self.root / 'package.json').write_text(json.dumps(package))

    def test_python_project_needs_no_node_or_install(self):
        (self.root / 'package.json').unlink()
        (self.root / 'package-lock.json').unlink()
        self.assertEqual(self.check(self.python_only), [])

    def test_python_path_must_be_absolute(self):
        def mutate(data):
            self.python_only(data)
            data['toolchain']['python'] = 'bin/python3'
        self.assertEqual(codes(self.check(mutate)), ['E-SCHEMA'])

    def test_plain_node_check_needs_only_node(self):
        def mutate(data):
            self.python_only(data)
            data['gate']['checks'][0]['run'] = ['node', 'scripts/lint.mjs']
        self.drop_tree_node()
        self.assertEqual(self.check(mutate), [{
            'code': 'E-TOOLCHAIN', 'at': '/gate/checks/0',
            'message': 'typecheck needs a Node version in .node-version, .nvmrc or package.json engines.node',
        }])

    def test_toolchain_node_key_is_refused(self):
        self.assertEqual(codes(self.check(lambda d: d['toolchain'].update(node='22'))), ['E-SCHEMA'])

    def test_tree_node_version_satisfies_node(self):
        def mutate(data):
            self.python_only(data)
            data['gate']['checks'][0]['run'] = ['node', 'scripts/lint.mjs']
        self.drop_tree_node()
        for rel, text in (('.node-version', '26.13.0\n'), ('.nvmrc', 'v22\n')):
            with self.subTest(rel=rel):
                (self.root / rel).write_text(text)
                self.assertEqual(self.check(mutate), [])
                (self.root / rel).unlink()
        package = json.loads((self.root / 'package.json').read_text())
        (self.root / 'package.json').write_text(json.dumps(dict(package, engines={'node': '>=22'})))
        self.assertEqual(self.check(mutate), [])
        self.assertEqual(config.tree_node(self.tree), '>=22')

    def test_node_adapter_names_the_steps_that_use_it(self):
        def mutate(data):
            self.python_only(data)
            data['tests']['vitest'] = BASE['tests']['vitest']
        self.assertEqual(self.check(mutate), [
            {'code': 'E-TOOLCHAIN', 'at': '/batch/suites/0', 'message': 'tests needs /toolchain/install'},
            {'code': 'E-TOOLCHAIN', 'at': '/gate/tests', 'message': 'gate tests needs /toolchain/install'},
        ])

    def test_npm_check_names_both_requirements(self):
        def mutate(data):
            self.python_only(data)
            data['gate']['checks'][0]['run'] = ['npm', 'run', 'typecheck']
        self.drop_tree_node()
        problems = self.check(mutate)
        self.assertEqual([(p['at'], p['message']) for p in problems], [
            ('/gate/checks/0', 'typecheck needs /toolchain/install'),
            ('/gate/checks/0', 'typecheck needs a Node version in .node-version, .nvmrc or package.json engines.node'),
        ])

    def test_python_script_must_exist(self):
        def mutate(data):
            self.python_only(data)
            data['gate']['checks'][0]['run'] = ['/usr/bin/python3', 'scripts/missing.py']
        self.assertEqual(codes(self.check(mutate)), ['E-PATH'])


def without_node22(node):
    if isinstance(node, dict):
        return {key: [n for n in value if n != 'node22'] if key == 'needs' else without_node22(value)
                for key, value in node.items()}
    return [without_node22(item) for item in node] if isinstance(node, list) else node




class ConfigCommands(Fixture):
    def cli(self, command, *args):
        return subprocess.run(['/usr/bin/python3', str(CLI), command, '--tree', str(self.root), *args],
                              capture_output=True, text=True)

    def test_validate_config_exit_contract(self):
        result = self.cli('validate-config', '--project', 'minimal')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('valid:', result.stdout)
        (self.root / '.ci/factory.json').write_text('{')
        result = self.cli('validate-config')
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn('E-JSON /:', result.stdout)
        self.assertEqual(self.cli('validate').returncode, 2)


class WhatAFileCanSend(Fixture):
    """Every refusal names the key or the version; nothing a project file sends reaches placement, trust or secrets."""

    def problems(self, mutate=None, text=None):
        data = copy.deepcopy(BASE)
        if mutate:
            mutate(data)
        return [(p['code'], p['at'], p['message'])
                for p in config.validate(self.tree, text=json.dumps(data) if text is None else text)[1]]

    def test_version_1_is_the_one_cutover_line(self):
        self.assertEqual(self.problems(lambda d: d.update(version=1)),
                         [('E-VERSION', '/version', 'project config is version 1: rebase on main')])

    def test_unknown_versions_are_named(self):
        for version, shown in ((3, '3'), ('2', '"2"'), (None, 'null')):
            with self.subTest(version=version):
                self.assertEqual(self.problems(lambda d: d.update(version=version)), [
                    ('E-VERSION', '/version', '%s is not a known version; this factory reads version 2 only' % shown)])
        self.assertEqual(self.problems(lambda d: d.pop('version')), [
            ('E-VERSION', '/version', 'null is not a known version; this factory reads version 2 only')])

    def test_unknown_and_removed_keys_are_named(self):
        for mutate, at, key in (
                (lambda d: d.update(stages={'gate': 'live'}), '/', 'stages'),
                (lambda d: d.update(legacy={'kind': 'kit'}), '/', 'legacy'),
                (lambda d: d.update(github='o/r'), '/', 'github'),
                (lambda d: d['owner'].update(topic='ops-alerts'), '/owner', 'topic'),
                (lambda d: d['gate']['checks'][0].update(host='mini1'), '/gate/checks/0', 'host'),
                (lambda d: d['gate']['checks'][0].update(lane='gate'), '/gate/checks/0', 'lane'),
                (lambda d: d.update(secrets={'TOKEN': 'vault-name'}), '/', 'secrets')):
            with self.subTest(key=key):
                self.assertEqual(self.problems(mutate), [('E-SCHEMA', at, 'unknown key "%s"' % key)])

    def test_wrong_types_name_the_key(self):
        for mutate, at in ((lambda d: d['gate']['checks'][0].update(seconds='30'), '/gate/checks/0/seconds'),
                           (lambda d: d['gate']['checks'][0].update(needs='linux'), '/gate/checks/0/needs'),
                           (lambda d: d['owner'].update(name=7), '/owner/name')):
            with self.subTest(at=at):
                self.assertEqual([p[:2] for p in self.problems(mutate)], [('E-SCHEMA', at)])

    def test_a_host_name_is_not_a_need(self):
        self.assertEqual([p[:2] for p in self.problems(lambda d: d['gate']['checks'][0].update(needs=['mini1']))],
                         [('E-SCHEMA', '/gate/checks/0/needs/0')])

    def test_a_node22_need_is_refused(self):
        self.assertEqual([p[:2] for p in self.problems(lambda d: d['gate']['checks'][0].update(needs=['node22']))],
                         [('E-SCHEMA', '/gate/checks/0/needs/0')])

    def test_placement_flags_and_heavy_calls_are_forbidden(self):
        for run, index in ((['npm', 'run', 'typecheck', '--host=mini1'], 3), (['npm', 'run', 'typecheck', '--lane'], 3),
                           (['heavy', 'npm', 'test'], 0), (['env', 'COMPUTE_PRO_OK=1', 'npm', 'test'], 1),
                           (['env', 'HEAVY_HOST=mini1', 'npm', 'test'], 1)):
            with self.subTest(run=run):
                found = self.problems(lambda d: d['gate']['checks'][0].update(run=run))
                self.assertIn(('E-FORBIDDEN', '/gate/checks/0/run/%d' % index), [p[:2] for p in found])

    def test_a_step_env_cannot_reach_placement_trust_or_secrets(self):
        for name in ('COMPUTE_PRO_OK', 'HEAVY_LANE', 'PR_GATE_REPO', 'CI_PIPELINE_PROJECTS', 'LEASE1_LEASE', 'GH_TOKEN',
                     'GITHUB_TOKEN'):
            with self.subTest(name=name):
                found = self.problems(lambda d: d['gate']['checks'][0].update(env={name: '1'}))
                self.assertEqual([p[:2] for p in found], [('E-FORBIDDEN', '/gate/checks/0/env/' + name)])
                self.assertIn(name, found[0][2])
        self.assertEqual(self.problems(lambda d: d['gate']['checks'][0].update(env={'WRANGLER_SEND_METRICS': 'false'})), [])

    def test_a_step_env_cannot_choose_the_code_an_interpreter_or_loader_runs(self):
        for name in ('PATH', 'PYTHONPATH', 'PYTHONHOME', 'PYTHONSTARTUP', 'NODE_OPTIONS', 'BASH_ENV', 'ENV', 'IFS',
                     'LD_PRELOAD', 'LD_LIBRARY_PATH', 'DYLD_INSERT_LIBRARIES', 'DYLD_LIBRARY_PATH'):
            with self.subTest(name=name):
                found = self.problems(lambda d: d['gate']['checks'][0].update(env={name: '.'}))
                self.assertEqual(found, [('E-FORBIDDEN', '/gate/checks/0/env/' + name, name + ': it chooses the code '
                                          'an interpreter or loader runs; set it in run with /usr/bin/env')])
        self.assertEqual(self.problems(lambda d: d['gate']['checks'][0].update(
            run=['/usr/bin/env', 'PYTHONPATH=tests', '/usr/bin/python3', '-B', '-c', 'pass'])), [])

    def test_a_large_file_is_refused_before_it_is_parsed(self):
        text = json.dumps(BASE) + ' ' * (1 << 20)
        self.assertEqual(self.problems(text=text), [
            ('E-SIZE', '/', '.ci/factory.json is %d bytes; a project file is at most 262144 bytes' % len(text))])


class Schema(Fixture):
    @staticmethod
    def gate_facts(data):
        gate = data['gate']
        gate['related'] = {'maxDistance': 1, 'budgetSeconds': 77}
        gate['pathTests'] = [{'inputs': ['src/**'], 'tests': ['test/tooling/save-errors.test.ts']}]
        return gate

    def test_gate_facts_accept_the_repro_values(self):
        self.assertEqual(self.check(self.gate_facts), [])

    def test_gate_facts_accept_zero_distance_and_fractional_budget(self):
        def mutate(data):
            self.gate_facts(data)['related'].update(maxDistance=0, budgetSeconds=0.25)

        self.assertEqual(self.check(mutate), [])

    def test_gate_facts_reject_invalid_values(self):
        for path, value, message in (
            (('related',), [], 'must be object'),
            (('related', 'maxDistance'), True, 'must be integer'),
            (('related', 'maxDistance'), 1.5, 'must be integer'),
            (('related', 'maxDistance'), -1, 'must be at least 0'),
            (('related', 'budgetSeconds'), '77', 'must be number'),
            (('related', 'budgetSeconds'), False, 'must be number'),
            (('related', 'budgetSeconds'), 0, 'must be greater than 0'),
            (('related', 'budgetSeconds'), -0.25, 'must be greater than 0'),
            (('pathTests',), {}, 'must be array'),
            (('pathTests', 0), 'src/**', 'must be object'),
            (('pathTests', 0, 'inputs'), 'src/**', 'must be array'),
            (('pathTests', 0, 'tests'), [], 'needs at least 1 item'),
            (('pathTests', 0, 'tests', 0), 7, 'must be string'),
        ):
            with self.subTest(path=path, value=value):
                def mutate(data):
                    target = self.gate_facts(data)
                    for part in path[:-1]:
                        target = target[part]
                    target[path[-1]] = value

                problems = self.check(mutate)
                self.assertEqual([(p['code'], p['at']) for p in problems],
                                 [('E-SCHEMA', '/gate/' + '/'.join(map(str, path)))])
                self.assertIn(message, problems[0]['message'])

    def test_gate_facts_do_not_allow_unknown_keys(self):
        def mutate(data):
            self.gate_facts(data)['otherFact'] = True

        self.assertEqual(self.check(mutate), [
            {'code': 'E-SCHEMA', 'at': '/gate', 'message': 'unknown key "otherFact"'},
        ])

    def test_unknown_key_is_refused(self):
        problems = self.check(lambda d: d['gate'].update(hosts=[T('{mini3}')]))
        self.assertEqual(codes(problems), ['E-SCHEMA'])
        self.assertIn('unknown key "hosts"', problems[0]['message'])

    def test_unknown_key_in_a_check_is_refused(self):
        problems = self.check(lambda d: d['gate']['checks'][0].update(lane='gate'))
        self.assertEqual(codes(problems), ['E-SCHEMA'])

    def test_retry_count_has_no_key(self):
        self.assertEqual(codes(self.check(lambda d: d['batch']['suites'][0].update(retries=3))), ['E-SCHEMA'])

    def test_revert_mode_has_no_key(self):
        self.assertEqual(codes(self.check(lambda d: d['revert'].update(mode='fix-forward'))), ['E-SCHEMA'])

    def test_shell_string_is_refused(self):
        self.assertEqual(codes(self.check(lambda d: d['gate']['checks'][0].update(run='npm run typecheck'))),
                         ['E-SCHEMA'])

    def test_unknown_need_is_refused(self):
        self.assertEqual(codes(self.check(lambda d: d['gate']['checks'][0].update(needs=[T('{mini3}')]))), ['E-SCHEMA'])

    def test_topic_is_a_non_empty_string(self):
        self.assertEqual(codes(self.check(lambda d: d['owner'].update(topic=''))), ['E-SCHEMA'])
        self.assertEqual(codes(self.check(lambda d: d['owner'].update(topic=['x']))), ['E-SCHEMA'])

    def test_budget_over_owner_limit(self):
        self.assertEqual(codes(self.check(lambda d: d['gate'].update(budgetSeconds=301))), ['E-SCHEMA'])

    def test_fail_retries_is_zero_or_one(self):
        for value in (0, 1):
            self.assertEqual(self.check(lambda d: d['gate'].update(failRetries=value)), [])
        for value, message in ((2, 'must be at most 1'), (-1, 'must be at least 0'), (0.5, 'must be integer'),
                               (False, 'must be integer'), ('0', 'must be integer'), (None, 'must be integer')):
            with self.subTest(value=value):
                problem, = self.check(lambda d: d['gate'].update(failRetries=value))
                self.assertEqual((problem['code'], problem['at']), ('E-SCHEMA', '/gate/failRetries'))
                self.assertIn(message, problem['message'])

    def test_keys_no_engine_reads_are_refused(self):
        for at, mutate in (
            ('/repo', lambda d: d['repo'].update(identity='CI')),
            ('/gate', lambda d: d['gate'].update(landingSeconds=600)),
            ('/gate/tests', lambda d: d['gate']['tests'].update(timingSensitive=['test/slow*'])),
            ('/gate/tests/select', lambda d: d['gate']['tests'].update(select={'kind': 'command', 'run': ['ls']})),
            ('/gate/checks/0/when', lambda d: d['gate']['checks'][0].update(when={'scriptExists': 'typecheck'})),
            ('/flakes', lambda d: d['flakes'].update(hostFaultsFile='.ci/quarantine.json')),
            ('/release', lambda d: d['release'].update(driver='external', select='green-batch-head',
                                                       hooks={'preDeploy': []})),
        ):
            with self.subTest(at=at):
                problems = self.check(mutate)
                self.assertEqual(codes(problems), ['E-SCHEMA'])
                self.assertTrue(problems[0]['at'].startswith(at), problems)

    def test_bad_json(self):
        cfg, problems = config.validate(self.tree, text='{')
        self.assertIsNone(cfg)
        self.assertEqual(codes(problems), ['E-JSON'])

    def test_missing_file(self):
        (self.root / '.ci/factory.json').unlink()
        self.assertEqual(codes(config.validate(self.tree)[1]), ['E-MISSING'])

    def test_checker_refuses_unknown_keyword(self):
        with self.assertRaises(SchemaError):
            Checker({'type': 'object', 'dependentRequired': {}}).errors({})


class Lifecycle(Fixture):
    @staticmethod
    def declaration(data):
        data['lifecycle'] = {
            'trigger': {'paths': ['verification/tenant-lifecycle/**']},
            'suites': [
                {'id': 'tenant-lifecycle-rollback-liveness', 'run': ['sh', 'run.sh', ''],
                 'timeoutSeconds': 10320, 'cpus': 2, 'needs': ['java']},
                {'id': 'tenant-lifecycle-two-crashes', 'run': ['sh', 'run.sh'],
                 'timeoutSeconds': 4320, 'cpus': 2},
            ],
        }
        return data['lifecycle']

    def test_valid_declaration_does_not_change_gate_or_batch(self):
        data = copy.deepcopy(BASE)
        lifecycle = self.declaration(data)
        lifecycle['suites'][1]['needs'] = []
        cfg, problems = config.validate(self.tree, text=json.dumps(data))
        self.assertEqual(problems, [])
        self.assertEqual(cfg['lifecycle'], lifecycle)
        self.assertEqual(plans.gate(cfg), plans.gate(BASE))
        self.assertEqual(plans.batch(cfg), plans.batch(BASE))

    def test_invalid_shape_names_the_fault(self):
        for path, value, message in (
            (('trigger',), {}, 'needs key "paths"'),
            (('trigger', 'paths'), [], 'needs at least 1 item'),
            (('trigger', 'paths', 0), '', 'must not be empty'),
            (('trigger', 'unknown'), True, 'unknown key "unknown"'),
            (('suites',), [], 'needs at least 1 item'),
            (('suites', 0), {'id': 'suite', 'run': ['sh'], 'cpus': 1}, 'needs key "timeoutSeconds"'),
            (('suites', 0, 'id'), 1, 'must be string'),
            (('suites', 0, 'id'), 'a' * 64, 'does not match'),
            (('suites', 0, 'id'), 'suite\n', 'does not match'),
            (('suites', 0, 'run'), [], 'needs at least 1 item'),
            (('suites', 0, 'run', 0), False, 'must be string'),
            (('suites', 0, 'timeoutSeconds'), 0, 'must be at least 1'),
            (('suites', 0, 'cpus'), True, 'must be integer'),
            (('suites', 0, 'cpus'), 1.0, 'must be integer'),
            (('suites', 0, 'needs'), 'java', 'must be array'),
            (('suites', 0, 'needs'), ['java', 'java'], 'has a repeated item "java"'),
            (('suites', 0, 'needs', 0), 'unknown-capability', 'not "unknown-capability"'),
            (('suites', 0, 'unknown'), True, 'unknown key "unknown"'),
            (('unknown',), True, 'unknown key "unknown"'),
        ):
            with self.subTest(path=path, value=value):
                def mutate(data):
                    target = self.declaration(data)
                    for part in path[:-1]:
                        target = target[part]
                    target[path[-1]] = value

                problems = self.check(mutate)
                pointer = path[:-1] if path[-1] == 'unknown' else path
                self.assertEqual([(p['code'], p['at']) for p in problems],
                                 [('E-SCHEMA', '/'.join(('/lifecycle', *map(str, pointer))))])
                self.assertIn(message, problems[0]['message'])

    def test_suite_ids_are_unique_even_when_commands_differ(self):
        def mutate(data):
            first, second = self.declaration(data)['suites']
            second['id'] = first['id']

        problems = self.check(mutate)
        self.assertEqual([(p['code'], p['at']) for p in problems], [('E-ID', '/lifecycle/suites/1/id')])
        self.assertIn('/lifecycle/suites/0', problems[0]['message'])


class Semantic(Fixture):
    def test_gate_plan_over_budget(self):
        problems = self.check(lambda d: d['gate']['checks'][0].update(seconds=60))
        self.assertEqual(codes(problems), ['E-BUDGET'])
        self.assertIn('needs 140 s', problems[0]['message'])

    def test_admission_counts_toward_landing(self):
        def mutate(d):
            d['land'] = {'admission': [{'id': 'names', 'run': ['node', 'scripts/lint.mjs'], 'when': 'always',
                                        'seconds': 481}]}
        self.assertEqual(codes(self.check(mutate)), ['E-LANDING'])

    def test_missing_script(self):
        problems = self.check(lambda d: d['gate']['smoke'].update(run=['node', 'scripts/nope.mjs']))
        self.assertEqual(codes(problems), ['E-PATH'])

    def test_missing_npm_script(self):
        problems = self.check(lambda d: d['gate']['checks'][0].update(run=['npm', 'run', 'typecheck:gate']))
        self.assertEqual(codes(problems), ['E-SCRIPT'])

    def test_installed_paths_are_not_checked(self):
        self.assertEqual(self.check(lambda d: d['tests']['vitest'].update(
            command=['node', 'node_modules/other/cli.mjs'])), [])

    def test_unknown_adapter(self):
        self.assertEqual(codes(self.check(lambda d: d['batch']['suites'][0].update(use='jest'))), ['E-USE'])

    def test_check_needs_run_or_use(self):
        self.assertEqual(codes(self.check(lambda d: d['gate']['checks'][0].pop('run'))), ['E-SCHEMA'])

    def test_duplicate_id(self):
        self.assertEqual(codes(self.check(lambda d: d['gate']['checks'][1].update(id='typecheck'))), ['E-ID'])

    def test_placeholders(self):
        self.assertEqual(codes(self.check(lambda d: d['gate']['checks'][0].update(
            run=['npm', 'run', 'typecheck', '--', '{host}']))), ['E-PLACEHOLDER'])
        self.assertEqual(self.check(lambda d: d['gate']['checks'][0].update(
            run=['npm', 'run', 'typecheck', '--', '{base}..{head}'])), [])

    def test_placement_flags_are_refused(self):
        self.assertEqual(codes(self.check(lambda d: d['gate']['checks'][0].update(
            run=['npm', 'run', 'typecheck', '--', T('--avoid-host={laptop}')]))), ['E-FORBIDDEN'])
        self.assertEqual(codes(self.check(lambda d: d['gate']['checks'][0].update(
            run=['heavy', 'npm', 'test']))), ['E-FORBIDDEN'])

    def test_retired_keys_are_dropped_and_read_by_nothing(self):
        def retired(d):
            d['batch'].update(checks=[{'id': 'x', 'run': ['true'], 'when': 'always', 'seconds': 1}],
                              nightly=[{'id': 'n', 'run': ['true'], 'timeoutSeconds': 60,
                                        'window': {'tz': 'UTC', 'fromHour': 1, 'toHour': 2}}])
            for suite in d['batch']['suites']:
                suite.update(shards=2, select='full')
            d['revert']['gateProfile'] = ['nope']
        data = copy.deepcopy(BASE)
        retired(data)
        cfg, problems = config.validate(self.tree, text=json.dumps(data))
        self.assertEqual(problems, [])
        self.assertEqual(sorted(cfg['batch']), ['suites'])
        self.assertNotIn('gateProfile', cfg['revert'])
        self.assertFalse({'shards', 'select'} & set().union(*cfg['batch']['suites']))

    def test_deferred_check_cannot_stay_in_gate(self):
        self.assertEqual(codes(self.check(lambda d: d['gate'].update(defer=[{'id': 'lint', 'reason': 'slow'}]))),
                         ['E-DEFER'])

    def test_bad_glob(self):
        self.assertEqual(codes(self.check(lambda d: d['gate']['checks'][1].update(when={'changed': ['src/{a,b']}))),
                         ['E-GLOB'])

    def test_one_file_one_generator(self):
        def mutate(d):
            d['generated'] = [
                {'id': 'a', 'outputs': ['public/generated/', 'src/x.json'], 'generator': ['node', 'scripts/lint.mjs']},
                {'id': 'b', 'outputs': ['public/generated/'], 'generator': ['node', 'scripts/smoke.mjs']},
                {'id': 'c', 'outputs': ['src/x.json'], 'generator': ['node', 'scripts/smoke.mjs']},
            ]
        problems = self.check(mutate)
        self.assertEqual(codes(problems), ['E-OUTPUTS'])
        self.assertEqual(len(problems), 1)

    def test_release_driver_needs(self):
        problems = self.check(lambda d: d.update(release={'driver': 'cloudflare-worker', 'select': 'green-batch-head'}))
        self.assertEqual(codes(problems), ['E-RELEASE'])
        self.assertEqual(codes(self.check(lambda d: d['release'].update(select='green-batch-head'))), ['E-RELEASE'])

    def test_the_quarantine_file_is_optional(self):
        self.assertEqual(self.check(lambda d: d['flakes'].pop('quarantineFile')), [])

    def test_project_name_must_match_the_enrollment(self):
        self.assertEqual(codes(self.check(project='other')), ['E-PROJECT'])


class ProjectType(Fixture):
    def typed(self, kind, select=None, batch=True):
        def mutate(d):
            if kind:
                d['type'] = kind
            else:
                d.pop('type')
            if not batch:
                d.pop('batch')
            if select:
                d['release'] = {'driver': 'external', 'select': select}
        return [(p['code'], p['at']) for p in self.check(mutate)]

    def test_each_type_with_its_batch_and_release_is_valid(self):
        self.assertEqual(self.typed('batch'), [])
        self.assertEqual(self.typed('batch', 'green-batch-head'), [])
        self.assertEqual(self.typed('direct', batch=False), [])
        self.assertEqual(self.typed('direct', 'merge-head', batch=False), [])

    def test_a_direct_project_has_no_batch_and_no_green_batch_head(self):
        self.assertEqual(self.typed('direct'), [('E-TYPE', '/batch')])
        self.assertEqual(self.typed('direct', 'green-batch-head', batch=False), [('E-TYPE', '/release/select')])

    def test_a_batch_project_needs_suites_and_releases_the_green_batch_head(self):
        self.assertEqual(self.typed('batch', batch=False), [('E-TYPE', '/batch')])
        self.assertEqual(self.typed('batch', 'merge-head'), [('E-TYPE', '/release/select')])

    def test_a_project_file_names_its_type(self):
        self.assertEqual(self.typed(None, 'green-batch-head'), [('E-TYPE', '/type')])
        self.assertEqual(self.typed(None, 'merge-head', batch=False), [('E-TYPE', '/type')])

    def test_an_unknown_type_is_a_schema_error(self):
        self.assertEqual(self.typed('nightly'), [('E-SCHEMA', '/type')])

    def test_project_placement_facts(self):
        def facts(d):
            d['batch']['suites'][0].update(perHost=1, memGib=6)
            d['gate']['checks'][0]['memGib'] = 1.5
            d['capabilities'] = {'private-data': {'probe': ['/bin/sh', '-c', 'test -d "$HOME/private"']}}
        self.assertEqual(self.check(facts), [])
        for wrong, at in ((lambda d: d['batch']['suites'][0].update(perHost=0), '/batch/suites/0/perHost'),
                          (lambda d: d['batch']['suites'][0].update(memGib=0), '/batch/suites/0/memGib'),
                          (lambda d: d['gate']['checks'][0].update(memGib='6'), '/gate/checks/0/memGib'),
                          (lambda d: d.update(capabilities={'private-data': {}}), '/capabilities/private-data'),
                          (lambda d: d.update(capabilities={'Private': {'probe': ['true']}}), '/capabilities/Private')):
            problems = self.check(lambda d: (facts(d), wrong(d)))
            self.assertEqual({(p['code'], p['at']) for p in problems}, {('E-SCHEMA', at)}, problems)


class Plans(Fixture):
    def test_gate_plan_for_changed_files(self):
        plan = plans.gate(BASE, ['README.md'])
        self.assertEqual([s['id'] for s in plan['steps']], ['typecheck', 'tests', 'smoke'])
        plan = plans.gate(BASE, ['src/x.ts'])
        self.assertEqual([s['id'] for s in plan['steps']], ['typecheck', 'lint', 'tests', 'smoke'])
        self.assertTrue(plan['fits'])

    def test_docs_only_skips_tests_not_guards(self):
        plan = plans.gate(BASE, ['docs/a.md'])
        self.assertTrue(plan['docsOnly'])
        self.assertEqual([s['id'] for s in plan['steps']], ['typecheck', 'smoke'])

    def test_batch_plan_carries_engine_rules(self):
        plan = plans.batch(BASE)
        self.assertEqual(plan['inFlight'], 1)
        self.assertTrue(plan['atNewestTip'])
        self.assertEqual(plan['suites'], [{'id': 'tests', 'use': 'vitest', 'timeoutSeconds': 1200, 'needs': []}])


if __name__ == '__main__':
    unittest.main()
