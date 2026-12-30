"""An enrolled project: its row in the site file plus its own version 2 file, and the command that writes the row."""
import contextlib
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

import cli
from engine import projects

FILE = {
    'version': 2, 'project': 'app', 'type': 'direct', 'owner': {'name': 'App'},
    'repo': {'branch': 'main', 'intake': 'pull-request', 'merge': 'merge-commit'},
    'gate': {'checks': [{'id': 'unit', 'run': ['/bin/sh', 'gate.sh'], 'when': 'always', 'seconds': 30}]},
    'release': {'driver': 'none'},
}
D5 = 'E-VERSION /version: project config is version 1: rebase on main'


class Fixture(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name).resolve()
        self.repo = self.root / 'checkouts' / 'app'
        self.repo.mkdir(parents=True)
        self.git('init', '-qb', 'main')
        self.git('config', 'user.name', 'Test')
        self.git('config', 'user.email', 'test')
        (self.repo / 'gate.sh').write_text('exit 0\n')
        self.write(FILE)
        self.site = {'pipeline': {'checkouts': str(self.root / 'checkouts'), 'state_root': str(self.root / 'state')},
                     'enrolled': {'app': {'github': 'example/app', 'repo_id': 7, 'branch': 'main'}}}

    def git(self, *args):
        return subprocess.check_output(['git', '-C', str(self.repo), *args], text=True).strip()

    def write(self, data, publish=True):
        (self.repo / '.ci').mkdir(exist_ok=True)
        (self.repo / '.ci' / 'factory.json').write_text(json.dumps(data))
        self.git('add', '-A')
        self.git('commit', '-qm', 'project file')
        if publish:
            self.git('update-ref', 'refs/remotes/origin/main', 'HEAD')


class Load(Fixture):
    def refused(self, name='app'):
        with self.assertRaises(projects.ProjectError) as raised:
            projects.load(name, self.site)
        return [(p['code'], p['at']) for p in raised.exception.problems], str(raised.exception)

    def test_a_project_is_its_row_and_its_file_at_the_branch_on_origin(self):
        self.write({**FILE, 'owner': {'name': 'Not pushed'}}, publish=False)
        project = projects.load('app', self.site)
        self.assertEqual((project.name, project.github, project.repo_id, project.branch, project.gate, project.type),
                         ('app', 'example/app', 7, 'main', 'heavy', 'direct'))
        self.assertEqual((project.checkout, project.state), (str(self.repo), str(self.root / 'state' / 'app')))
        self.assertEqual((project.cfg['owner']['name'], project.cfg['gate']['budgetSeconds']), ('App', 300))
        self.assertEqual(projects.names(self.site), ['app'])

    def test_the_site_verified_ref_reaches_the_project(self):
        self.assertIsNone(projects.load('app', self.site).verified)
        self.site['enrolled']['app']['verified'] = 'refs/heads/verified'
        self.assertEqual(projects.load('app', self.site).verified, 'refs/heads/verified')

    def test_the_project_file_must_name_its_type_even_when_the_site_has_one(self):
        self.site['enrolled']['app']['type'] = 'direct'
        self.write({key: value for key, value in FILE.items() if key != 'type'})
        self.assertEqual(self.refused()[0], [('E-TYPE', '/type')])
        self.write({**FILE, 'type': 'batch', 'batch': {'suites': [{'id': 'all', 'run': ['/bin/sh', 'gate.sh'],
                                                                  'timeoutSeconds': 600}]}})
        self.assertEqual(projects.load('app', self.site).type, 'batch')

    def test_a_project_that_is_not_enrolled_is_refused_with_the_enrolled_names(self):
        problems, message = self.refused('other')
        self.assertEqual(problems, [('E-PROJECT', '/project')])
        self.assertIn('is not enrolled in the site file (enrolled: app)', message)

    def test_the_file_must_name_the_enrolled_project_and_branch(self):
        self.write({**FILE, 'project': 'other'})
        self.assertEqual(self.refused()[0], [('E-PROJECT', '/project')])
        self.write({**FILE, 'repo': {**FILE['repo'], 'branch': 'next'}})
        problems, message = self.refused()
        self.assertEqual(problems, [('E-PROJECT', '/repo/branch')])
        self.assertIn('is "next", the enrollment branch is "main"', message)

    def test_a_version_1_file_is_refused_with_the_one_line(self):
        self.write({**FILE, 'version': 1})
        self.assertEqual(self.refused()[1], 'project app: ' + D5)

    def test_a_missing_checkout_or_branch_is_refused(self):
        self.site['enrolled']['app']['branch'] = 'gone'
        self.assertEqual(self.refused()[0], [('E-TREE', '/')])
        self.site['enrolled']['app'].update(branch='main', checkout=str(self.root / 'nowhere'))
        self.assertEqual(self.refused()[0], [('E-TREE', '/')])

    def test_fetch_reads_the_file_that_origin_has_now(self):
        origin = self.root / 'origin.git'
        subprocess.check_call(['git', 'init', '-q', '--bare', str(origin)])
        self.write({**FILE, 'owner': {'name': 'Newer'}}, publish=False)
        self.git('push', '-q', str(origin), 'main')
        self.git('remote', 'add', 'origin', str(origin))
        self.assertEqual(projects.load('app', self.site).cfg['owner']['name'], 'App')
        self.assertEqual(projects.load('app', self.site, fetch=True).cfg['owner']['name'], 'Newer')


ONE_LINE = '''{
  "_doc": "kept as written:  two spaces, an é and a\\ttab",
  "pipeline": {"checkouts": "checkouts", "state_root": "state"},
  "enrolled": {"old": {"github": "example/old", "repo_id": 3, "branch": "main", "type": "direct", "resources": {"batch": {"priority": 6}}}},
  "pushers": ["someone"]
}
'''
PER_LINE = '''{
    "pipeline": {"checkouts": "checkouts", "state_root": "state"},
    "enrolled": {
        "old": {
            "github": "example/old",
            "repo_id": 3,
            "branch": "main"
        }
    },
    "pushers": ["someone"]
}
'''


class Enroll(Fixture):
    def setUp(self):
        super().setUp()
        self.file = self.root / 'site.json'
        self.file.write_text(ONE_LINE)

    def enroll(self, *args, repo='example/app'):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            code = cli.main(['enroll', repo, '--site', str(self.file), '--repo-id', '42', '--branch', 'main',
                             '--tree', str(self.repo), *args])
        return code, out.getvalue()

    def test_one_command_adds_the_row_and_keeps_every_other_byte(self):
        code, out = self.enroll()
        self.assertEqual(code, 0, out)
        row = '"app": {"github": "example/app", "repo_id": 42, "branch": "main"}'
        self.assertEqual(self.file.read_text(), ONE_LINE.replace('{"priority": 6}}}}', '{"priority": 6}}}, ' + row + '}'))
        self.assertIn('enrolled app in ' + str(self.file), out)
        self.assertEqual(json.loads(out[out.index('{'):]), {'app': {'github': 'example/app', 'repo_id': 42, 'branch': 'main'}})

    def test_a_row_is_written_as_its_neighbours_are(self):
        self.file.write_text(PER_LINE)
        self.assertEqual(self.enroll('--own-gate', '--checkout', '/srv/app')[0], 0)
        self.assertEqual(self.file.read_text(), PER_LINE.replace('''        }
    },''', '''        },
        "app": {
            "github": "example/app",
            "repo_id": 42,
            "branch": "main",
            "checkout": "/srv/app",
            "gate": "own"
        }
    },'''))
        self.file.write_text(PER_LINE[:PER_LINE.index('{', 80)] + '{},\n    "pushers": []\n}\n')
        self.assertEqual(self.enroll()[0], 0)
        self.assertEqual(json.loads(self.file.read_text())['enrolled'],
                         {'app': {'github': 'example/app', 'repo_id': 42, 'branch': 'main'}})

    def test_the_same_command_again_changes_nothing(self):
        self.enroll()
        before = self.file.read_text(), self.file.stat().st_mtime_ns
        code, out = self.enroll()
        self.assertEqual((code, out.splitlines()[0]), (0, 'already enrolled: app'))
        self.assertEqual((self.file.read_text(), self.file.stat().st_mtime_ns), before)

    def test_another_row_for_an_enrolled_project_needs_replace(self):
        self.enroll()
        before = self.file.read_text()
        code, out = self.enroll('--own-gate')
        self.assertEqual(code, 1)
        self.assertIn('app is enrolled with another row', out)
        self.assertEqual(self.file.read_text(), before)
        self.assertEqual(self.enroll('--own-gate', '--replace')[0], 0)
        self.assertEqual(json.loads(self.file.read_text())['enrolled']['app']['gate'], 'own')

    def test_replace_keeps_the_type_and_resources_the_site_set_on_the_row(self):
        self.write({**FILE, 'project': 'old'})
        self.assertEqual(self.enroll(repo='example/old')[0], 1)
        self.assertEqual(self.enroll('--replace', repo='example/old')[0], 0)
        self.assertEqual(json.loads(self.file.read_text())['enrolled']['old'],
                         {'github': 'example/old', 'repo_id': 42, 'branch': 'main', 'type': 'direct',
                          'resources': {'batch': {'priority': 6}}})

    def test_with_a_system_file_beside_the_site_file_the_row_goes_into_its_projects(self):
        system = json.loads((Path(__file__).resolve().parents[2] / 'config' / 'system.example.json').read_text())
        system['projects'] = {'old': {'repo': 'example/old', 'repo_id': 3, 'branch': 'main'}}
        (self.root / 'system.json').write_text(json.dumps(system, indent=2) + '\n')
        self.file.write_text('{"pipeline": {"checkouts": "checkouts", "state_root": "state"}}\n')
        code, out = self.enroll('--own-gate')
        self.assertEqual(code, 0, out)
        self.assertIn('enrolled app in ' + str(self.root / 'system.json'), out)
        self.assertEqual(json.loads((self.root / 'system.json').read_text())['projects'], {
            'old': {'repo': 'example/old', 'repo_id': 3, 'branch': 'main'},
            'app': {'repo': 'example/app', 'repo_id': 42, 'branch': 'main', 'gate': 'own'}})
        self.assertEqual(self.file.read_text(), '{"pipeline": {"checkouts": "checkouts", "state_root": "state"}}\n')
        self.assertEqual(self.enroll('--own-gate')[1].splitlines()[0], 'already enrolled: app')
        self.assertIn('Example/Old is already enrolled as old', self.enroll(repo='Example/Old')[1])

    def test_a_refused_project_file_writes_nothing(self):
        cases = (({**FILE, 'version': 1}, (), D5),
                 ({**FILE, 'stages': {}}, (), 'E-SCHEMA /: unknown key "stages"'),
                 ({**FILE, 'repo': {**FILE['repo'], 'branch': 'next'}}, (), 'E-PROJECT /repo/branch'),
                 (FILE, ('--project', 'other'), 'E-PROJECT /project'))
        for data, args, line in cases:
            with self.subTest(line=line):
                self.write(data)
                code, out = self.enroll(*args)
                self.assertEqual(code, 2)
                self.assertIn(line, out)
                self.assertEqual(self.file.read_text(), ONE_LINE)

    def test_a_site_file_in_a_deployed_release_is_refused(self):
        release = self.root / 'releases' / ('d' * 40)
        (release / 'config').mkdir(parents=True)
        (release / 'DEPLOY.json').write_text('{}\n')
        self.file = release / 'config' / 'site.json'
        self.file.write_text(ONE_LINE)
        link = self.root / 'live-site.json'
        link.symlink_to(self.file)
        for site in (self.file, link):
            with self.subTest(site=site.name):
                self.file = site
                code, out = self.enroll()
                self.assertEqual(code, 1)
                self.assertIn('is in the deployed release %s, which only a deploy changes' % release, out)
                self.assertEqual((release / 'config' / 'site.json').read_text(), ONE_LINE)

    def test_a_repository_enrolls_once(self):
        code, out = self.enroll(repo='Example/Old')
        self.assertEqual(code, 1)
        self.assertIn('Example/Old is already enrolled as old', out)
        self.assertEqual(self.file.read_text(), ONE_LINE)

    def test_without_a_tree_the_id_branch_and_file_come_from_github(self):
        files = {'.ci/factory.json': json.dumps(FILE), 'gate.sh': 'exit 0\n'}
        answers = {
            'repos/example/app --jq .default_branch': 'main\n',
            'repos/example/app --jq .id': '99\n',
            'repos/example/app/commits/heads/main --jq .sha': 'c' * 40 + '\n',
            'repos/example/app/git/trees/%s?recursive=1' % ('c' * 40):
                json.dumps({'tree': [{'path': path, 'type': 'blob'} for path in files] + [{'path': '.ci', 'type': 'tree'}]}),
        }

        def gh(argv, **_):
            if argv[2:4] == ['-H', 'Accept: application/vnd.github.raw+json']:
                path = argv[4].removeprefix('repos/example/app/contents/').removesuffix('?ref=' + 'c' * 40)
                return subprocess.CompletedProcess(argv, 0, files[path], '')
            return subprocess.CompletedProcess(argv, 0, answers[' '.join(argv[2:])], '')
        out = io.StringIO()
        with mock.patch('engine.tree.subprocess.run', gh), contextlib.redirect_stdout(out):
            self.assertEqual(cli.main(['enroll', 'example/app', '--site', str(self.file)]), 0)
        self.assertEqual(json.loads(self.file.read_text())['enrolled']['app'],
                         {'github': 'example/app', 'repo_id': 99, 'branch': 'main'})


if __name__ == '__main__':
    unittest.main()
