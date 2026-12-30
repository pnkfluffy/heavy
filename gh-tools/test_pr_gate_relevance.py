"""A PR runs the test files that import or read a path it changes (gate_tests.py, reach.py), in jobs of the tests
step of its base's project file."""
import json
import posixpath
import subprocess
import sys
import unittest
from pathlib import Path

import fast_tools
import gate_tests
import reach
import test_pr_gate as base

fast_tools.install()

pr_gate = base.pr_gate
MAIN = base.MAIN
ROOT = Path(__file__).resolve().parents[1]
# the fixture project's test command: each file with unittest discovery, then the line the gate reads
RUNNER = '''import os, sys, time, unittest
failed = 0
for number, path in enumerate(sys.argv[1:], 1):
    start = time.monotonic()
    folder, name = os.path.split(path)
    modules, search = set(sys.modules), list(sys.path)
    try:
        unittest.main(module=None, argv=['unittest', 'discover', '-s', folder, '-p', name])
    except SystemExit as exit:
        code = exit.code
    for module in set(sys.modules) - modules:
        del sys.modules[module]
    sys.path[:] = search
    print('gate-tests: %d exit %d in %.1f s' % (number, code, time.monotonic() - start), flush=True)
    failed = failed or code
sys.exit(1 if failed else 0)
'''
COMMAND = [sys.executable, '-B', 'run_files.py', '{files}']
PASS = 'import unittest\nclass T(unittest.TestCase):\n    def test_ok(self): pass\n'
# Fixture for an unchanged test that imports the changed module
THROUGHPUT = ('import unittest\nfrom goal_alerts import Alerts\nclass T(unittest.TestCase):\n'
              '    def test_observe(self): Alerts().observe("row", "old argument")\n')
ALERTS = 'class Alerts:\n    def observe(self, row, extra):\n        return row\n'
ALERTS_NEW = 'class Alerts:\n    def observe(self, row):\n        return row\n'
# Fixture for an unchanged test that reads config/routing.json and imports a router module
GATE_WORKERS = ('import json, os, sys, unittest\nROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))\n'
                'sys.path.insert(0, os.path.join(ROOT, "router"))\nimport peak_admission\n'
                'with open(os.path.join(ROOT, "config", "routing.json")) as stream:\n    ROUTING = json.load(stream)\n'
                'class T(unittest.TestCase):\n'
                '    def test_limit(self): self.assertEqual(ROUTING["gate_workers"], peak_admission.LIMIT)\n')
HOSTILE = ['tests/test_a b.py', 'tests/test_$(touch PWNED).py', 'tests/test_x;touch PWNED.py', "tests/test_'q'.py",
           'tests/-x.test.js', 'tests/--inspect.test.mjs', 'tests/test_`id`.py']


def project_file(roots, command=COMMAND, **tests):
    """main's project file: one check, and the tests step over `roots`."""
    data = json.loads(base.project_file(MAIN, base.MAIN_CHECKS[:1]))
    data['tests'] = {'unit': {'adapter': 'command', 'command': command}}
    data['gate']['tests'] = {'use': 'unit', 'select': {'kind': 'import-graph', 'roots': roots}, 'seconds': 60, **tests}
    return json.dumps(data) + '\n'


class RelevanceGateTest(unittest.TestCase):
    setUp = base.PrGateTest.setUp
    new_gate = base.PrGateTest.new_gate

    def start(self, files, **tests):
        """main gets the repository files and a tests step over their test folders."""
        roots = sorted({posixpath.dirname(path) for path in files if gate_tests.test_files([posixpath.dirname(path)], [path])}
                       | {'tests'})
        self.fx.commit_tree(MAIN, self.fx.head(MAIN), {
            'run_files.py': RUNNER, base.PROJECT_FILE: project_file(roots, **tests), **files})
        self.calls = []

        def runner(argv, **kwargs):
            if argv[0] == pr_gate.HEAVY:
                self.calls.append(argv)
            return self.fx.runner(argv, **kwargs)
        self.gate = self.new_gate(runner=runner)

    def jobs(self):
        """The test files of each job of the tests step that the gate gave Heavy."""
        commands = [argv[argv.index('--') + 1:] for argv in self.calls if 'cr-pr-gate-tests' in argv]
        self.assertTrue(all(command[:3] == COMMAND[:3] for command in commands), commands)
        return [command[3:] for command in commands]

    def gate_pr(self, number, files, deleted=()):
        head = self.fx.open_pr(number, MAIN, files or {f'notes/pr-{number}.txt': 'x\n'}, merge=False)
        if deleted:
            head, = base.fast_import(self.fx.origin, [(f'refs/pull/{number}/head', [head], dict.fromkeys(deleted),
                                                       'delete')])
            self.fx.prs[number]['head']['sha'] = self.fx.activity[f'refs/heads/pr-{number}'][0]['after'] = head
        self.calls.clear()
        self.gate.tick(wait=True, pr_number=number)
        return head, sorted({path for job in self.jobs() for path in job}), self.gate.store.posted(head)['description']

    def test_an_unchanged_test_that_imports_the_changed_module_runs_and_fails_the_pr(self):
        self.start({'watcher/goal_alerts.py': ALERTS, 'watcher/test_throughput.py': THROUGHPUT,
                    'tests/test_unrelated.py': PASS})
        head, tests, description = self.gate_pr(30, {'watcher/goal_alerts.py': ALERTS_NEW})
        self.assertEqual(tests, ['watcher/test_throughput.py'])
        self.assertEqual(self.fx.states(head), ['pending', 'failure'])
        self.assertRegex(description, r'^PR 30: router pass, tests fail \(log \S+-tests-1-\S+\.log\) \[HV-201\]$')

    def test_an_unchanged_test_that_reads_the_changed_config_runs(self):
        self.start({'router/peak_admission.py': 'LIMIT = 2\n', 'config/routing.json': '{"gate_workers": 2}\n',
                    'tests/test_gate_workers.py': GATE_WORKERS, 'tests/test_unrelated.py': PASS})
        head, tests, _ = self.gate_pr(20, {'config/routing.json': '{"gate_workers": 4}\n'})
        self.assertEqual(tests, ['tests/test_gate_workers.py'])
        self.assertEqual(self.fx.states(head), ['pending', 'failure'])
        head, tests, _ = self.gate_pr(21, {'router/peak_admission.py': 'LIMIT = 3\n'})
        self.assertEqual(tests, ['tests/test_gate_workers.py'])

    def test_a_change_that_no_test_names_runs_the_checks_only(self):
        self.start({'watcher/goal_alerts.py': ALERTS, 'watcher/test_throughput.py': THROUGHPUT})
        head, tests, description = self.gate_pr(70, {'docs/guide.md': 'guide\n'})
        self.assertEqual(tests, [])
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertEqual(description, 'PR 70: router pass')

    def test_a_changed_test_file_runs_and_its_pass_is_one_tests_row(self):
        self.start({'tests/test_old.py': PASS})
        head, tests, description = self.gate_pr(69, {'tests/test_new.py': PASS, 'tests/fixtures/test_data.py': PASS})
        self.assertEqual(tests, ['tests/test_new.py'], 'a test file is directly in a root')
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertEqual(description, 'PR 69: router pass, tests pass')

    def test_a_change_to_the_command_or_too_many_paths_runs_every_test(self):
        files = {f'tests/test_t{i}.py': PASS for i in range(6)}
        self.start(files)
        for number, change, reason in (
                (75, {'run_files.py': RUNNER + '# edited\n'}, 'it changes the test command (run_files.py)'),
                (76, {f'docs/n{i}.md': 'x\n' for i in range(gate_tests.MAX_PATHS + 1)},
                 f'it changes {gate_tests.MAX_PATHS + 1} paths')):
            with self.subTest(reason=reason):
                head, tests, description = self.gate_pr(number, change)
                self.assertEqual(tests, sorted(files))
                self.assertEqual(description, f'PR {number} (every test: {reason}): router pass, tests pass')

    def test_a_change_to_the_gate_or_its_project_file_runs_the_tests_that_name_them(self):
        names = 'PATHS = ("gh-tools/pr_gate.py", ".ci/factory.json", "pipeline/engine/rules.json")\n'
        files = {'tests/test_t.py': PASS, 'tests/test_gate.py': names + PASS}
        self.start(files)
        for number, change in ((71, {base.PROJECT_FILE: project_file(['tests'], seconds=61)}),
                               (72, {'gh-tools/pr_gate.py': '# edited\n'}),
                               (74, {'pipeline/engine/rules.json': '{}\n'})):
            with self.subTest(path=next(iter(change))):
                head, tests, description = self.gate_pr(number, change)
                self.assertEqual(tests, ['tests/test_gate.py'])
                self.assertNotIn('every test', description)

    def test_a_diff_that_git_cannot_give_runs_every_test(self):
        self.start({'tests/test_a.py': PASS, 'tests/test_b.py': PASS})
        run = self.gate.run_cmd

        def runner(argv, **kwargs):
            if argv[0] == 'git' and 'diff-tree' in argv:
                return subprocess.CompletedProcess(argv, 128, b'', b'fatal: bad object')
            return run(argv, **kwargs)
        self.gate.run_cmd = runner
        head, tests, description = self.gate_pr(77, {'docs/guide.md': 'x\n'})
        self.assertEqual(tests, ['tests/test_a.py', 'tests/test_b.py'])
        self.assertIn('every test: Git gave no diff', description)

    def test_a_renamed_module_runs_the_test_that_still_imports_its_old_name(self):
        self.start({'watcher/goal_alerts.py': ALERTS, 'watcher/test_throughput.py': THROUGHPUT})
        head, tests, _ = self.gate_pr(78, {'watcher/alerts.py': ALERTS}, deleted=['watcher/goal_alerts.py'])
        self.assertEqual(tests, ['watcher/test_throughput.py'])
        self.assertEqual(self.fx.states(head), ['pending', 'failure'])

    def test_a_deleted_test_does_not_run_and_a_deleted_helper_runs_its_users(self):
        self.start({'tests/test_old.py': PASS, 'tests/helper.py': 'VALUE = 1\n',
                    'tests/test_user.py': 'import unittest\nimport helper\nclass T(unittest.TestCase):\n'
                                          '    def test_value(self): self.assertEqual(helper.VALUE, 1)\n'})
        head, tests, _ = self.gate_pr(79, {}, deleted=['tests/test_old.py'])
        self.assertEqual(tests, [])
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        head, tests, _ = self.gate_pr(80, {}, deleted=['tests/helper.py'])
        self.assertEqual(tests, ['tests/test_user.py'])
        self.assertEqual(self.fx.states(head), ['pending', 'failure'])

    def test_tests_split_into_jobs_by_the_seconds_the_gate_has_read_from_its_logs(self):
        files = {f'tests/test_t{i:02}.py': PASS for i in range(20)}
        self.start(files, fileSeconds=4)
        self.gate_pr(81, {'run_files.py': RUNNER + '# one\n'})
        self.assertEqual(len(self.jobs()), 1, '20 files at 4 s each fit one job')
        seen = self.gate.store.test_seconds()
        self.assertEqual(seen.keys(), files.keys())
        self.assertTrue(all(0 <= seconds < 60 for seconds in seen.values()), seen)
        self.gate.store.add_test_seconds({path: 90.0 for path in files})
        self.gate_pr(82, {'run_files.py': RUNNER + '# two\n'})
        jobs = self.jobs()
        self.assertEqual(len(jobs), gate_tests.TEST_SHARDS, '1800 s on the most jobs the gate starts')
        self.assertEqual(sorted(path for job in jobs for path in job), sorted(files))
        self.assertEqual({len(job) for job in jobs}, {2, 3})
        self.assertEqual(self.gate.store.posted(self.fx.prs[82]['head']['sha'])['description'],
                         'PR 82 (every test: it changes the test command (run_files.py)): router pass, tests pass')

    def test_a_log_gives_seconds_only_for_the_files_of_its_job(self):
        files = ('tests/test_a.py', 'tests/test_b.py')
        log = ('gate-tests: 1 exit 0 in 1.5 s\nnoise gate-tests: 2 exit 0 in 9 s\ngate-tests: 2 exit 1 in 20 s\n'
               'gate-tests: 3 exit 0 in 7 s\ngate-tests: 0 exit 0 in 7 s\ngate-tests: tests/test_a.py exit 0 in 7 s\n')
        self.assertEqual(gate_tests.timings(log, files), {'tests/test_a.py': 1.5, 'tests/test_b.py': 20.0})

    def test_a_job_result_is_kept_for_its_files_and_a_rerun_forgets_a_failed_job(self):
        self.start({'watcher/goal_alerts.py': ALERTS, 'watcher/test_throughput.py': THROUGHPUT})
        head, _, _ = self.gate_pr(83, {'watcher/goal_alerts.py': ALERTS_NEW})
        keys = [key for key in self.gate.store.data['suites'] if key.startswith('tests-1:')]
        self.assertEqual(len(keys), 1)
        self.assertRegex(keys[0], r'^tests-1:[0-9a-f]{40}\+[0-9a-f]{40}#[0-9a-f]{16}$')
        self.assertRegex(self.gate.store.posted(head)['key'], r'^router:[0-9a-f]{40}\+[0-9a-f]{40} tests:[0-9a-f]{16}$')
        self.assertEqual(pr_gate.trees_of(self.gate.store.posted(head)['key']), pr_gate.suite_trees(keys[0]))
        partial = pr_gate.Target(head, 'PR 83', self.gate.sides[MAIN], (('.', 'a' * 40),), frozenset({'router', 'docs'}),
                                 tests=gate_tests.Plan((), '', (), 'f' * 16))
        self.assertEqual(pr_gate.gate_key(partial), f'router:{"a" * 40} tests:{"f" * 16} selection:docs,router')
        self.assertEqual(pr_gate.selection_of(pr_gate.gate_key(partial)), 'docs,router')
        self.assertEqual(pr_gate.trees_of(pr_gate.gate_key(partial)), 'a' * 40)
        pr_gate.forget(self.gate.store, head)
        self.assertEqual([key.partition(':')[0] for key in self.gate.store.data['suites']], ['router'])

    def test_hostile_file_names_never_reach_a_command_and_fail_the_pr(self):
        self.start({})
        for number, name in enumerate(HOSTILE, 90):
            with self.subTest(name=name):
                head, tests, description = self.gate_pr(number, {name: PASS})
                self.assertEqual((tests, self.calls), ([], []))
                self.assertEqual(self.fx.states(head), ['failure'])
                self.assertIn('tests: rename', description)
                self.assertFalse(list(Path(self.tmp.name).rglob('PWNED')))

    def test_the_pr_cannot_change_the_command_or_the_folders_through_its_own_project_file(self):
        self.start({'tests/test_old.py': PASS})
        evil = project_file(['docs'], [sys.executable, '-c', 'open("PWNED", "w")', '{files}'])
        head, tests, _ = self.gate_pr(100, {base.PROJECT_FILE: evil, 'docs/guide.md': 'x\n', 'tests/test_new.py': PASS})
        self.assertEqual(tests, ['tests/test_new.py'])
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertFalse(list(Path(self.tmp.name).rglob('PWNED')))

    def test_a_branch_head_runs_its_checks_and_no_test_job(self):
        self.start({'tests/test_t.py': PASS})
        self.gate.tick(wait=True)
        self.assertEqual(self.jobs(), [])
        main = self.fx.head(MAIN)
        self.assertEqual(self.fx.states(main), ['pending', 'success'])
        self.assertEqual(self.gate.store.posted(main)['description'], 'main: router pass')


class ReachTest(unittest.TestCase):
    def named(self, files, test):
        return reach.Index(files).named(test, files[test])

    def test_python_imports_relative_imports_and_joined_literals(self):
        files = {'pkg/__init__.py': '', 'pkg/core.py': 'from . import util\n', 'pkg/util.py': 'X = 1\n',
                 'tools/settings.py': 'import json\n', 'tools/settings.json': '{}', 'tests/helper.py': '',
                 'tests/test_a.py': 'import pkg.core\nfrom . import helper\n',
                 'tests/test_b.py': 'from settings import load\nPATH = ROOT / "tools" / "settings.json"\n'}
        self.assertEqual(self.named(files, 'tests/test_a.py'),
                         {'tests/test_a.py', 'pkg/__init__.py', 'pkg/core.py', 'tests/helper.py'})
        self.assertEqual(self.named(files, 'tests/test_b.py'), {'tests/test_b.py', 'tools/settings.py', 'tools/settings.json'})

    def test_a_module_loaded_by_its_name_is_named(self):
        files = {'tests/test_a.py': 'import importlib\nwatch = importlib.import_module("watch")\n',
                 'tests/test_b.py': 'from importlib import import_module\nimport_module("." + name)\nimport_module("pkg.part")\n',
                 'router/watch.py': '', 'pkg/part.py': '', 'router/other.py': ''}
        self.assertEqual(self.named(files, 'tests/test_a.py'), {'tests/test_a.py', 'router/watch.py'})
        self.assertEqual(self.named(files, 'tests/test_b.py'), {'tests/test_b.py', 'pkg/part.py'})

    def test_every_path_in_a_list_of_paths_is_named(self):
        files = {'router/placement.py': '', 'router/lease_run.py': '', 'deploy.py': '', 'config/a.json': '',
                 'tests/test_site.py': 'FILES = ("router/placement.py", "router/lease_run.py", "deploy.py")\n'
                                       'TEMPLATES = [ROOT / "config" / "a.json", "other"]\n'}
        self.assertEqual(self.named(files, 'tests/test_site.py'),
                         {'tests/test_site.py', 'router/placement.py', 'router/lease_run.py', 'deploy.py', 'config/a.json'})

    def test_a_test_that_python_cannot_parse_still_names_its_literals(self):
        files = {'config/a.json': '', 'tests/test_deep.py': 'PATH = "config/a.json"\nx = ' + '-' * 200000 + '1\n'}
        self.assertEqual(self.named(files, 'tests/test_deep.py'), {'tests/test_deep.py', 'config/a.json'})

    def test_a_python_folder_literal_names_its_data_files_only(self):
        files = {'systemd/a.service': '', 'systemd/b.timer': '', 'router/heavy.py': 'X = 1\n',
                 'tests/test_units.py': 'import os\nos.listdir(os.path.join(ROOT, "systemd"))\n'
                                        'sys.path.insert(0, os.path.join(ROOT, "router"))\n'}
        self.assertEqual(self.named(files, 'tests/test_units.py'),
                         {'tests/test_units.py', 'systemd/a.service', 'systemd/b.timer'})

    def test_node_imports_and_named_scripts(self):
        files = {'tests/a.test.mjs': "import { x } from '../lib/x.mjs';\nspawn(path.join(root, 'agent', 'lock.sh'))\n",
                 'lib/x.mjs': "export const x = 1;\n", 'agent/lock.sh': '. ./common.sh\n', 'agent/common.sh': ''}
        self.assertEqual(self.named(files, 'tests/a.test.mjs'), {'tests/a.test.mjs', 'lib/x.mjs', 'agent/lock.sh'})


if __name__ == '__main__':
    unittest.main()
