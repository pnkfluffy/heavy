"""A short .ci/factory.json is a whole project file: the loader fills each key it leaves out with the documented
default or the enrollment, and a key a file sets keeps its value."""
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from engine import config, plans, projects
from engine.tree import FolderTree

ROOT = Path(__file__).resolve().parents[2]
GATE_ONLY = {'version': 2, 'type': 'direct', 'gate': {'checks': [{'id': 'test', 'run': ['npm', 'test']}]}}
BATCH = {
    'version': 2, 'project': 'starter', 'type': 'batch', 'repo': {'branch': 'main'},
    'gate': {'checks': [{'id': 'unit', 'run': ['sh', 'check.sh']}]},
    'batch': {'suites': [{'id': 'suite', 'run': ['sh', 'check.sh'], 'timeoutSeconds': 600}]},
}
SET_EVERY_DEFAULT = {
    'project': 'starter', 'release': {'driver': 'external', 'select': 'green-batch-head'},
    'repo': {'branch': 'main', 'merge': 'squash'},
    'gate': {'budgetSeconds': 120, 'checks': [{'id': 'unit', 'run': ['sh', 'check.sh'],
                                               'when': {'changed': ['src/**']}, 'seconds': 7}]},
}


def committed_files():
    return sorted({*ROOT.glob('.ci/factory.json'), *ROOT.glob('examples/*/.ci/factory.json'),
                   *ROOT.glob('pipeline/tests/data/*/.ci/factory.json')})


def kept(set_value, effective):
    """True when every value of set_value is in effective at the same path."""
    if isinstance(set_value, dict):
        return isinstance(effective, dict) and all(
            key in effective and kept(value, effective[key]) for key, value in set_value.items())
    if isinstance(set_value, list):
        return isinstance(effective, list) and len(set_value) == len(effective) and all(
            kept(a, b) for a, b in zip(set_value, effective))
    return set_value == effective


class ShortFile(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root / 'check.sh').write_text('exit 0\n')
        (self.root / 'package.json').write_text('{"scripts": {"test": "true"}, "engines": {"node": "22"}}\n')

    def tearDown(self):
        self.tmp.cleanup()

    def validate(self, data, project='starter', branch='main'):
        return config.validate(FolderTree(self.root), project, text=json.dumps(data), branch=branch)

    def test_a_file_without_project_or_repo_takes_the_enrollment_and_the_defaults(self):
        cfg, problems = self.validate({**GATE_ONLY, 'toolchain': {'install': ['npm', 'ci']}}, 'fixture')
        self.assertEqual(problems, [])
        self.assertEqual((cfg['project'], cfg['repo']), ('fixture', {'branch': 'main'}))
        self.assertEqual(cfg['release'], {'driver': 'none'})
        self.assertEqual(cfg['gate']['checks'], [{'id': 'test', 'run': ['npm', 'test'], 'when': 'always',
                                                  'seconds': 60}])
        gate = plans.gate(cfg, ['README.md'])
        self.assertEqual(([step['id'] for step in gate['steps']], gate['seconds'], gate['budgetSeconds'], gate['fits']),
                         (['test'], 60, 300, True))

    def test_the_npm_gate_only_file_still_needs_its_install_step(self):
        self.assertEqual([(p['code'], p['message']) for p in self.validate(GATE_ONLY, 'fixture')[1]],
                         [('E-TOOLCHAIN', 'test needs /toolchain/install')])

    def test_without_an_enrollment_a_file_names_its_project(self):
        self.assertEqual([(p['code'], p['at']) for p in self.validate(GATE_ONLY, None, None)[1]],
                         [('E-PROJECT', '/project')])

    def test_the_enrolled_project_read_takes_the_enrolled_branch(self):
        (self.root / '.ci').mkdir()
        (self.root / '.ci' / 'factory.json').write_text(json.dumps({**BATCH, 'repo': {}}))
        cfg = projects.read('starter', 'release', FolderTree(self.root))
        self.assertEqual(cfg['repo']['branch'], 'release')
        (self.root / '.ci' / 'factory.json').write_text(json.dumps(BATCH))
        with self.assertRaises(projects.ProjectError):
            projects.read('starter', 'release', FolderTree(self.root))

    def test_a_short_batch_file_plans_its_gate_and_its_batch(self):
        cfg, problems = self.validate(BATCH, None, None)
        self.assertEqual(problems, [])
        self.assertEqual(plans.gate(cfg)['seconds'], 60)
        self.assertEqual([(s['id'], s['timeoutSeconds']) for s in plans.batch(cfg)['suites']], [('suite', 600)])

    def test_the_cli_validates_and_plans_a_short_batch_file(self):
        (self.root / '.ci').mkdir()
        (self.root / '.ci' / 'factory.json').write_text(json.dumps(BATCH))
        cli = [sys.executable, str(ROOT / 'pipeline' / 'cli.py')]
        valid = subprocess.run([*cli, 'validate', '--tree', str(self.root), '--project', 'starter'],
                               capture_output=True, text=True)
        self.assertEqual(valid.returncode, 0, valid.stdout + valid.stderr)
        gate = subprocess.run([*cli, 'plan', 'gate', '--tree', str(self.root)], capture_output=True, text=True)
        self.assertEqual(json.loads(gate.stdout)['seconds'], 60, gate.stderr)

    def test_smoke_and_admission_checks_get_the_check_defaults(self):
        cfg, problems = self.validate({**BATCH, 'land': {'admission': [{'id': 'fmt', 'run': ['sh', 'check.sh']}]},
                                       'gate': {**BATCH['gate'], 'smoke': {'id': 'smoke', 'run': ['sh', 'check.sh']}}})
        self.assertEqual(problems, [])
        for check in (cfg['land']['admission'][0], cfg['gate']['smoke']):
            self.assertEqual((check['when'], check['seconds']), ('always', 60))

    def test_a_value_a_file_sets_wins_over_its_default_and_the_enrollment(self):
        cfg, problems = self.validate({**BATCH, **SET_EVERY_DEFAULT}, 'starter', 'main')
        self.assertEqual(problems, [])
        self.assertTrue(kept(SET_EVERY_DEFAULT, cfg), cfg)
        cfg, problems = self.validate(BATCH, None, 'release')
        self.assertEqual((problems, cfg['repo']['branch']), ([], 'main'))
        self.assertEqual([p['code'] for p in self.validate(BATCH, 'other')[1]], ['E-PROJECT'])


class CommittedFiles(unittest.TestCase):
    def test_every_committed_file_keeps_every_value_it_sets(self):
        files = committed_files()
        self.assertTrue(files)
        for path in files:
            with self.subTest(path=str(path.relative_to(ROOT))):
                data = config.without_retired(json.loads(path.read_text()))
                self.assertEqual(config.check_schema(data), [])
                self.assertTrue(kept(data, config.with_defaults(data, 'enrolled', 'enrolled-branch')))


if __name__ == '__main__':
    unittest.main()
