"""Check that the engine and project schema agree with the shared rules."""
import json
import unittest
from pathlib import Path

from engine import rules

SCHEMA = json.loads((Path(rules.__file__).parent / 'schema/factory.v2.schema.json').read_text())

PINNED = {
    'gate.maxBudgetSeconds': 300,
    'gate.maxLandingSeconds': 600,
    'gate.lightOnly': True,
    'batch.inFlight': 1,
    'batch.atNewestTip': True,
    'verdict.failedFileReruns': 1,
    'verdict.infraStartsRevert': False,
    'bisect.redAtCulprit': 2,
    'bisect.greenAtParent': 2,
    'bisect.sameOsClass': True,
    'revert.only': True,
    'revert.ladder': ['exact', 'set', 'restore'],
    'revert.setMaxMerges': 5,
    'revert.undoMigrations': False,
    'release.rollbackAcrossMigration': False,
    'release.select': ['green-batch-head', 'merge-head'],
    'schema.newKeyNeedsOwner': True,
    'config.needs': ['darwin', 'linux', 'browser', 'git', 'docker'],
    'config.forbiddenArgs': ['--lane', '--host', '--avoid-host', '--os', '--class', '--kind'],
    'config.forbiddenEnvPrefixes': ['COMPUTE_', 'HEAVY_', 'PR_GATE_', 'CI_PIPELINE_', 'LEASE1_', 'GH_', 'GITHUB_'],
    'config.loaderEnvNames': ['PATH', 'PYTHONPATH', 'PYTHONHOME', 'PYTHONSTARTUP', 'NODE_OPTIONS', 'BASH_ENV', 'ENV', 'IFS'],
    'config.loaderEnvPrefixes': ['LD_', 'DYLD_'],
    'notify.dedupMinutes': 30,
}


class Rules(unittest.TestCase):
    def test_pinned(self):
        self.assertEqual(rules.RULES, PINNED)

    def test_every_rule_names_its_source(self):
        data = json.loads(rules.RULES_FILE.read_text())
        for name, rule in data.items():
            if name.startswith('_'):
                continue
            self.assertTrue(rule.get('owner'), name)
            self.assertTrue(rule.get('rule'), name)
            self.assertTrue(rule.get('keys'), name)

    def test_schema_limits_follow_rules(self):
        gate = SCHEMA['properties']['gate']['properties']
        self.assertEqual(gate['budgetSeconds']['maximum'], rules.get('gate.maxBudgetSeconds'))
        self.assertEqual(SCHEMA['$defs']['needs']['items']['enum'], rules.get('config.needs'))
        self.assertEqual(SCHEMA['$defs']['release']['properties']['select']['enum'], rules.get('release.select'))

    def test_lifecycle_needs_are_the_defaults_needs(self):
        defaults = json.loads((Path(rules.__file__).parents[2] / 'config' / 'defaults.json').read_text())
        needs = SCHEMA['properties']['lifecycle']['properties']['suites']['items']['properties']['needs']
        self.assertEqual(needs['items']['enum'], defaults['needs'])


if __name__ == '__main__':
    unittest.main()
