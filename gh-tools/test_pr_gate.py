import atexit
import errno
import importlib.util
import json
import os
import time
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
import urllib.parse
from concurrent.futures import Future
from pathlib import Path
from queue import Empty, Queue
from threading import Event
from unittest import mock
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: config/names.json)
import fast_tools
import peak_admission

fast_tools.install()

spec = importlib.util.spec_from_file_location('pr_gate', Path(__file__).resolve().parent / 'pr_gate.py')
pr_gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pr_gate)
fast_tools.reuse_git_reads(sys.modules['engine.tree'])

MAIN, CIQ = 'main', 'queue/ciq'
PROJECT_FILE = '.ci/factory.json'
# The fixture project: each branch carries its own gate. EXPORT_BAD in either tree fails that branch's export check.
MAIN_CHECKS = [
    {'id': 'router', 'run': ['/bin/sh', 'tests/run.sh'], 'when': 'always', 'seconds': 60},
    {'id': 'router-mac', 'run': ['/bin/sh', '-c', 'test ! -e MAC_BAD'], 'when': {'changed': ['router/**', 'tests/**']},
     'seconds': 60, 'needs': ['darwin']},
    {'id': 'dashboard', 'run': ['/bin/sh', '-c', 'test ! -e dashboard/BAD'], 'when': {'changed': ['dashboard/**']},
     'seconds': 30},
    {'id': 'export', 'run': ['/bin/sh', '-c', 'test -f tests/run.sh && test -f .ciq-src/test_ok.py'
                                              ' && ! test -e EXPORT_BAD && ! test -e .ciq-src/EXPORT_BAD'],
     'when': 'always', 'seconds': 30},
]
CIQ_CHECKS = [
    {'id': 'ciq', 'run': [sys.executable, '-m', 'unittest', 'discover', '-q'], 'when': 'always', 'seconds': 60},
    {'id': 'export', 'run': ['/bin/sh', '-c', 'test -f .router-src/tests/run.sh && test -f test_ok.py'
                                              ' && ! test -e EXPORT_BAD && ! test -e .router-src/EXPORT_BAD'],
     'when': 'always', 'seconds': 30},
]


PUBLISHER = 'gate-bot'
ENROLLED = {'project': 'fixture', 'repo_id': 42, 'branch': MAIN, 'gate_branches': [CIQ]}


def project_file(branch, checks, version=2, **extra):
    """The text of a project file whose gate has `checks`."""
    return json.dumps({'version': version, 'project': 'fixture', 'type': 'batch' if 'batch' in extra else 'direct',
                       'owner': {'name': 'Fixture'},
                       'repo': {'branch': branch, 'intake': 'pull-request', 'merge': 'merge-commit'},
                       'gate': {'checks': checks}, 'release': {'driver': 'none'}, **extra}) + '\n'


# the fake heavy runs the command after `--` in the archive, with each -e NAME=VALUE, and returns its exit;
# HEAVY_FAKE_EXIT overrides it
FAKE_HEAVY = '''#!/bin/sh
echo "[heavy] CPU placement job=fake-$$ lane=gate"
while [ "$1" != "--" ]; do
    if [ "$1" = "-e" ]; then export "$2"; shift; fi
    shift
done
shift
if [ -n "$HEAVY_FAKE_EXIT" ]; then exit "$HEAVY_FAKE_EXIT"; fi
if [ -n "$HEAVY_FAKE_QUEUE_S" ]; then sleep "$HEAVY_FAKE_QUEUE_S"; fi
if [ -n "$HEAVY_FAKE_QUEUE_STATE" ]; then
    /usr/bin/python3 -c 'import json, pathlib, sys, time
pid = int(sys.argv[1])
path = pathlib.Path(sys.argv[2]) / f"{pid}.json"
t = time.time()
path.with_suffix(".tmp").write_text(json.dumps(dict(pid=pid, queued_at=t, started_at=t, state="running", host="fixture-host")))
path.with_suffix(".tmp").replace(path)' "$$" "$HEAVY_FAKE_QUEUE_STATE"
fi
exec "$@"
'''


def git(cwd, *args):
    return subprocess.run(['git', '-C', str(cwd), *args], check=True, capture_output=True, text=True,
                          env=dict(os.environ, GIT_AUTHOR_NAME='t', GIT_AUTHOR_EMAIL='t@t', GIT_COMMITTER_NAME='t',
                                   GIT_COMMITTER_EMAIL='t@t')).stdout.strip()


def quoted(path):
    return '"%s"' % path.replace('\\', '\\\\').replace('"', '\\"')


def fast_import(repo, commits):
    """Write each (ref, parents, files, message) commit into repo with one git process and return their shas.

    A commit holds its first parent's tree with `files` written (a text) or deleted (None); parents may name an
    earlier commit as ':N' (1-based); a ref of None leaves the commit unreferenced. GIT_AUTHOR_DATE and
    GIT_COMMITTER_DATE set the dates as they do for git commit."""
    author, committer = (git(repo, 'var', 'GIT_%s_IDENT' % role) if 'GIT_%s_DATE' % role in os.environ
                         else 't <t@t> %d +0000' % time.time() for role in ('AUTHOR', 'COMMITTER'))
    stream = []
    for mark, (ref, parents, files, message) in enumerate(commits, 1):
        name = ref or 'refs/fixture/unreferenced'
        stream += ['commit %s' % name, 'mark :%d' % mark, 'author ' + author, 'committer ' + committer,
                   'data %d' % len(message.encode()), message]
        stream += ['%s %s' % (kind, parent) for kind, parent in zip(['from'] + ['merge'] * len(parents), parents)]
        for path, text in files.items():
            stream += ['D ' + quoted(path)] if text is None else [
                'M 100644 inline ' + quoted(path), 'data %d' % len(text.encode()), text]
        stream += ['get-mark :%d' % mark]
        if ref is None:
            stream += ['reset ' + name, 'from ' + '0' * 40]
    out = subprocess.run(['git', '-C', str(repo), 'fast-import', '--quiet', '--force'], check=True,
                         input=('\n'.join(stream) + '\n').encode(), capture_output=True).stdout
    return out.decode().split()


_seed = []


def seed():
    """origin.git with the first commits of main and the CIQ branch, and an empty work repository; built once."""
    if not _seed:
        folder = Path(tempfile.mkdtemp(prefix='pr-gate-seed.'))
        atexit.register(shutil.rmtree, folder, True)
        git(folder, 'init', '-q', '--template=', '--bare', 'origin.git')
        git(folder, 'init', '-q', '--template=', 'work')
        for config in (folder / 'origin.git' / 'config', folder / 'work' / '.git' / 'config'):
            with config.open('a') as stream:
                stream.write('[maintenance]\n\tauto = false\n[receive]\n\tautogc = false\n')
        fast_import(folder / 'origin.git', [
            ('refs/heads/' + MAIN, [], {'tests/run.sh': 'exit 0\n', PROJECT_FILE: project_file(MAIN, MAIN_CHECKS)}, 'c'),
            ('refs/heads/' + CIQ, [], {'test_ok.py': 'import unittest\nclass T(unittest.TestCase):\n'
                                                     '    def test_ok(self): pass\n',
                                       PROJECT_FILE: project_file(CIQ, CIQ_CHECKS)}, 'c')])
        _seed.append(folder)
    return _seed[0]


class Fixture:
    """A local origin with main, the CIQ branch and PR refs as GitHub keeps them, plus a fake GitHub API.

    Commits go straight into origin; work is a repository that borrows origin's objects."""

    def __init__(self, root):
        self.root = Path(root)
        self.origin = self.root / 'origin.git'
        self.work = self.root / 'work'
        shutil.copytree(seed() / 'origin.git', self.origin, symlinks=True)
        shutil.copytree(seed() / 'work', self.work, symlinks=True)
        (self.work / '.git/objects/info/alternates').write_text(str(self.origin.resolve() / 'objects') + '\n')
        self.prs = {}
        self.repo = {'id': 42, 'full_name': 'x/y', 'private': True}
        self.protected = [MAIN, CIQ]
        self.posts = []
        self.creators = {}      # index in posts -> the login that posted it; default the gate publisher
        self.mergeable = {}
        self.activity = {}      # branch ref -> repository activity rows, newest first
        self.pushers = {}       # branch -> who pushed its tip: the activity API names the origin tip by default
        self.pushers.update({MAIN: 'Worker', CIQ: 'Worker'})

    def commit_tree(self, branch, parent, files, pusher='Worker'):
        """A commit of `files` on `parent`; with a branch, pushed there by `pusher` (the activity API's actor)."""
        sha, = fast_import(self.origin, [('refs/heads/' + branch if branch else None, [parent] if parent else [],
                                          files, 'c')])
        if branch:
            self.pushers[branch] = pusher
        return sha

    def tip(self, ref):
        """The sha of an origin ref ('' without one); a loose ref file spares a git process."""
        try:
            return (self.origin / ref).read_text().strip()
        except OSError:
            return git(self.origin, 'for-each-ref', '--format=%(objectname)', ref)

    def head(self, branch):
        return self.tip('refs/heads/' + branch) or git(self.origin, 'rev-parse', 'refs/heads/' + branch)

    def open_pr(self, number, base, files, merge=True, pusher='Worker'):
        """The PR's head commit on the tip of `base` and, with `merge`, GitHub's test merge."""
        tip = self.head(base)
        commits = [('refs/pull/%d/head' % number, [tip], files, 'c')]
        if merge:
            commits.append(('refs/pull/%d/merge' % number, [tip, ':1'], files, 'merge'))
        head = fast_import(self.origin, commits)[0]
        self.activity['refs/heads/pr-%d' % number] = [{'after': head, 'actor': {'login': pusher}}]
        self.prs[number] = {'number': number, 'base': {'ref': base, 'repo': {'id': 42}},
                            'head': {'sha': head, 'ref': 'pr-%d' % number, 'repo': {'id': 42}},
                            'user': {'login': 'Worker'}, 'updated_at': '2026-01-20T00:00:%02dZ' % number}
        return head

    def runner(self, argv, stop=None, **kwargs):
        if argv[0] == 'gh':
            args = argv[2:]
            if args[0] == '-X':
                fields = dict(arg.split('=', 1) for arg in args[3:] if '=' in arg)
                self.posts.append((args[2].rsplit('/', 1)[1], fields['state'], fields['description']))
                return subprocess.CompletedProcess(argv, 0, '{}', '')
            path = args[0]
            repo_path = 'repos/' + self.repo['full_name']
            if path.startswith(repo_path + '/commits/') and '/statuses' in path:
                sha = path.split('/commits/', 1)[1].split('/', 1)[0]
                rows = [{'context': 'ci-cd/gate', 'state': state, 'description': detail,
                         'creator': {'login': self.creators.get(index, PUBLISHER)}}
                        for index, (posted, state, detail) in enumerate(self.posts) if posted == sha]
                return subprocess.CompletedProcess(argv, 0, json.dumps(rows[::-1][:100]), '')
            if path == repo_path:
                return subprocess.CompletedProcess(argv, 0, json.dumps(self.repo), '')
            if path.startswith(repo_path + '/activity?'):
                ref = urllib.parse.parse_qs(path.split('?', 1)[1])['ref'][0]
                rows = self.activity.get(ref)
                if rows is None:
                    tip = self.tip(ref)
                    rows = [{'after': tip, 'actor': {'login': self.pushers.get(ref[len('refs/heads/'):], 'Worker')}}] if tip else []
                return subprocess.CompletedProcess(argv, 0, json.dumps(rows[:1]), '')
            if path.startswith(repo_path + '/branches?protected=true'):
                return subprocess.CompletedProcess(argv, 0, json.dumps([{'name': name} for name in self.protected]), '')
            if path.startswith(repo_path + '/pulls?'):
                return subprocess.CompletedProcess(argv, 0, json.dumps(list(self.prs.values())), '')
            number = int(path.rsplit('/', 1)[1])
            row = dict(self.prs[number], mergeable=self.mergeable.get(number))
            return subprocess.CompletedProcess(argv, 0, json.dumps(row), '')
        return subprocess.run(argv, **kwargs)

    def forge(self, sha, state, login):
        """Another account with write access posts ci-cd/gate on sha."""
        self.creators[len(self.posts)] = login
        self.posts.append((sha, state, 'forged by ' + login))

    def states(self, sha):
        return [state for posted, state, _ in self.posts if posted == sha]


def gate_future(gate, sha):
    """The future of the newest gate of sha (any role)."""
    return next(waits.future for (posted, _), waits in reversed(gate.target_waits.items()) if posted == sha)


class PrGateTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.fx = Fixture(root)
        heavy = root / 'heavy'
        heavy.write_text(FAKE_HEAVY)
        heavy.chmod(0o755)
        queue_state = root / 'queue-state'
        queue_state.mkdir()
        for name, value in (('HEAVY_QUEUE_STATE', queue_state), ('SLUG', 'x/y'),
                            ('REPOS', {'x/y': ENROLLED}),
                            ('HEAVY', str(heavy)), ('GH', 'gh'),
                            ('log', lambda message: None)):
            patcher = mock.patch.object(pr_gate, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        for name, value in (('pushers', ['worker']), ('gate_publisher', PUBLISHER)):
            patcher = mock.patch.object(pr_gate.site_config, name, return_value=value)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.state = root / 'state'
        self.gate = self.new_gate()

    def new_gate(self, runner=None, **kwargs):
        """A restart: the old gate's process ends (one process owns a state folder), a new one takes it."""
        if getattr(self, 'gate', None) is not None:
            self.gate.close()
        self.gate = pr_gate.Gate(runner=runner or self.fx.runner, state_dir=self.state, origin=str(self.fx.origin),
                                 **kwargs)
        self.addCleanup(self.gate.close)
        return self.gate

    def legacy_posted(self, sha, row):
        """A results.json row from before the gate kept one row per role of a commit."""
        self.gate.store.data['posted'][sha] = row
        self.gate.store.save()

    def enroll(self, *branches):
        """The branches that the site enrolls for the gate beside main."""
        patcher = mock.patch.dict(ENROLLED, gate_branches=list(branches))
        patcher.start()
        self.addCleanup(patcher.stop)

    def gate_on(self, branch, checks, files=None):
        """Commit a project file with `checks` (and `files`) on the tip of `branch`."""
        return self.fx.commit_tree(branch, self.fx.head(branch),
                                   {PROJECT_FILE: project_file(branch, checks), **(files or {})})

    def description(self, sha):
        return self.gate.store.posted(sha)['description']

    def test_pr_with_skips_still_gates_every_suite_on_main_after_merge(self):
        dashboard = dict(MAIN_CHECKS[2], run=['/bin/sh', '-c', 'test ! -e docs/guide.md'])
        self.gate_on(MAIN, [*MAIN_CHECKS[:2], dashboard, MAIN_CHECKS[3]])
        head = self.fx.open_pr(38, MAIN, {'docs/guide.md': 'guide\n'})
        self.gate.tick(wait=True, pr_number=38)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertEqual(self.description(head),
                         f'PR {38}: router pass, export pass. Skipped dashboard, router-mac (not run for this diff)')

        git(self.fx.work, 'push', '-q', str(self.fx.origin), head + ':refs/heads/main')
        del self.fx.prs[38]
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head), ['pending', 'success', 'pending', 'failure'])
        description = self.description(head)
        self.assertTrue(description.startswith('main: router pass, router-mac pass, dashboard fail (log '), description)
        self.assertTrue(description.endswith('), export pass [HV-201]'), description)

    def test_pr_rename_out_of_router_still_gates_the_removed_router_path(self):
        base = self.fx.commit_tree(MAIN, self.fx.head(MAIN), {'router/guide.md': 'guide\n'})
        self.fx.open_pr(39, MAIN, {'docs/guide.md': 'guide\n'}, merge=False)
        head, = fast_import(self.fx.origin, [('refs/pull/39/head', [self.fx.prs[39]['head']['sha']],
                                              {'router/guide.md': None}, 'move guide to docs')])
        self.fx.prs[39]['head']['sha'] = self.fx.activity['refs/heads/pr-39'][0]['after'] = head
        self.fx.commit_tree(MAIN, base, {'unmapped-base-only.py': 'x = 1\n'})
        self.gate.tick(wait=True, pr_number=39)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertEqual(self.description(head),
                         f'PR {39}: router pass, router-mac pass, export pass. Skipped dashboard (not run for this diff)')

    def test_selected_dashboard_failure_blocks_and_keeps_skip_reason(self):
        head = self.fx.open_pr(40, MAIN, {'dashboard/BAD': ''})
        self.gate.tick(wait=True, pr_number=40)
        self.assertEqual(self.fx.states(head), ['pending', 'failure'])
        self.assertEqual(self.description(head),
                         f'PR {40}: router pass, dashboard fail, export pass. Skipped router-mac (not run for this diff) [HV-201]')
        pr_gate.forget(self.gate.store, head)
        self.assertFalse([key for key in self.gate.store.data['suites'] if key.startswith('dashboard:')])

    def test_the_base_project_file_decides_the_suites(self):
        guard = {'id': 'export-guard', 'run': ['/bin/sh', '-c', 'test ! -e GUARD_BAD'], 'when': 'always', 'seconds': 45}
        self.gate_on(MAIN, [MAIN_CHECKS[0], MAIN_CHECKS[2], guard])
        head = self.fx.open_pr(44, MAIN, {'dashboard/page.html': 'x\n'})
        self.gate.tick(wait=True, pr_number=44)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertEqual(self.description(head), f'PR {44}: router pass, dashboard pass, export-guard pass')

        bad = self.fx.open_pr(45, MAIN, {'GUARD_BAD': '', 'dashboard/page.html': 'x\n'})
        self.gate.tick(wait=True, pr_number=45)
        self.assertEqual(self.fx.states(bad), ['pending', 'failure'])
        self.assertTrue(self.description(bad).startswith(f'PR {45}: router pass, dashboard pass, export-guard fail (log '))

        ciq = self.fx.open_pr(46, CIQ, {'ciq_more.py': 'x = 1\n'})
        self.gate.tick(wait=True, pr_number=46)
        self.assertEqual(self.fx.states(ciq), ['pending', 'success'])
        self.assertEqual(self.description(ciq), f'PR {46}: ciq pass, export pass')

    def test_tick_pr_posts_to_that_pr_only(self):
        target = self.fx.open_pr(41, MAIN, {'a.py': 'a = 1\n'})
        other = self.fx.open_pr(42, MAIN, {'b.py': 'b = 1\n'})
        with mock.patch.object(pr_gate.site_config, 'gate_home', return_value=os.environ['HOME']), \
                mock.patch.object(pr_gate, 'Gate', return_value=self.gate):
            self.assertEqual(pr_gate.main(['tick', '--pr', '41']), 0)
            for argv in (['tick', '41'], ['tick', '--pr'], ['tick', '--pr', '0'], ['tick', '--pr', '41', '42']):
                with self.assertRaises(SystemExit):
                    pr_gate.main(argv)
        self.assertEqual({sha for sha, _, _ in self.fx.posts}, {target})
        self.assertEqual(self.fx.states(target), ['pending', 'success'])
        self.assertEqual(self.fx.states(other), [])
        self.assertEqual(self.fx.states(self.fx.head(MAIN)), [])

    def test_green_pr_and_branch_heads_get_success(self):
        head = self.fx.open_pr(5, MAIN, {'router.py': 'x = 1\n'})
        with mock.patch.object(pr_gate, 'Gate', return_value=self.gate), mock.patch.dict(os.environ):
            self.assertEqual(pr_gate.main(['tick']), 0)
            self.assertEqual(self.fx.states(head), ['pending', 'success'])
            self.assertEqual(self.fx.states(self.fx.head(MAIN)), ['pending', 'success'])
            self.assertEqual(self.fx.states(self.fx.head(CIQ)), ['pending', 'success'])
            before = len(self.fx.posts)
            self.assertEqual(pr_gate.main(['tick']), 0)
        self.assertEqual(len(self.fx.posts), before, 'an unchanged tree must not run again')

    def test_router_native_failure_only_blocks_the_router(self):
        self.fx.commit_tree(MAIN, self.fx.head(MAIN), {'MAC_BAD': ''})
        router_pr = self.fx.open_pr(26, MAIN, {'router/heavy.py': 'x = 1\n'})
        ciq_pr = self.fx.open_pr(27, CIQ, {'ciq.py': 'x = 1\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(router_pr)[-1], 'failure')
        self.assertIn('router-mac fail', self.description(router_pr))
        self.assertEqual(self.fx.states(ciq_pr)[-1], 'success')

    def test_two_platforms_must_pass_on_the_pr_tree(self):
        script = 'test ! -e "break-$GATE_OS"'
        checks = [{'id': 'linux', 'run': ['/bin/sh', '-c', script], 'when': 'always', 'seconds': 30,
                   'needs': ['linux'], 'env': {'GATE_OS': 'linux'}},
                  {'id': 'mac', 'run': ['/bin/sh', '-c', script], 'when': 'always', 'seconds': 30,
                   'needs': ['darwin'], 'env': {'GATE_OS': 'darwin'}}]
        self.gate_on(MAIN, checks)
        ok = self.fx.open_pr(22, MAIN, {'proof.txt': 'pass\n'})
        linux_failure = self.fx.open_pr(23, MAIN, {'break-linux': ''})
        mac_failure = self.fx.open_pr(24, MAIN, {'break-darwin': ''})
        calls = []

        def runner(argv, **kwargs):
            if argv[0] == pr_gate.HEAVY:
                calls.append((argv, kwargs['env']))
            return self.fx.runner(argv, **kwargs)

        gate = self.new_gate(runner=runner)
        gate.tick(wait=True, pr_number=22)
        self.assertEqual(self.fx.posts, [(ok, 'pending', f'PR {22}: suites running in Heavy'),
                                         (ok, 'success', f'PR {22}: linux pass, mac pass')])
        self.assertIsNone(gate.git('rev-parse', '--verify', 'refs/pull/23/head', check=False))
        self.assertIsNone(gate.git('rev-parse', '--verify', 'refs/pull/24/head', check=False))

        gate.tick(wait=True, pr_number=23)
        gate.tick(wait=True, pr_number=24)
        for sha, number, failed in ((linux_failure, 23, 'linux'), (mac_failure, 24, 'mac')):
            self.assertEqual(self.fx.states(sha), ['pending', 'failure'])
            self.assertTrue(gate.store.posted(sha)['description'].startswith(f'PR {number}: '))
            self.assertIn(f'{failed} fail', gate.store.posted(sha)['description'])
        pr_gate.forget(gate.store, mac_failure)
        self.assertFalse([key for key, row in gate.store.data['suites'].items()
                          if key.startswith('mac:') and row['verdict'] == 'fail'])

        needs = {'linux': 'linux', 'mac': 'darwin'}
        for argv, env in calls:
            suite = argv[argv.index('--task') + 1].removeprefix('cr-pr-gate-')
            self.assertEqual(argv, [pr_gate.HEAVY, '--lane', 'gate', '--no-install', '--retry-infra', '1',
                                    '--kind', 'test', '--task', 'cr-pr-gate-' + suite, '--os', needs[suite],
                                    '-e', 'GATE_OS=' + needs[suite], '--', '/bin/sh', '-c', script])
            self.assertNotIn('GATE_OS', env)
            self.assertIn(env['HEAVY_GATE_PR'], {'22', '23', '24'})
        self.assertCountEqual([argv[argv.index('--task') + 1] for argv, _ in calls],
                              ['cr-pr-gate-linux', 'cr-pr-gate-mac'] * 4, 'a red suite runs twice')

    def test_service_polls_repos_separately_and_preserves_the_default_state(self):
        repos = {'x/y': {}, 'other/repo': {}}
        with mock.patch.object(pr_gate, 'REPOS', repos), mock.patch.object(pr_gate, 'DEFAULT_REPO', 'x/y'), \
                mock.patch.object(pr_gate, 'REPO_OVERRIDE', ''), mock.patch.object(pr_gate, 'STATE_DIR', self.state):
            self.gate.close()
            for slug, mirror in (('x/y', self.state / 'mirror.git'),
                                 ('other/repo', self.state / 'repos/other/repo/mirror.git')):
                gate = pr_gate.Gate(slug=slug)
                gate.close()
                self.assertEqual(gate.mirror, mirror)
            failed = mock.Mock(slug='x/y')
            failed.tick.side_effect = RuntimeError('repo unavailable')
            second = mock.Mock(slug='other/repo')
            failed.busy.return_value = second.busy.return_value = False
            with mock.patch.dict(os.environ, {'PR_GATE_RECEIPT': '/example/approval.py'}), \
                    mock.patch.object(pr_gate, 'Gate', side_effect=[failed, second]) as make_gate, \
                    mock.patch.object(pr_gate, 'release_of', side_effect=['old', 'new']):
                self.assertEqual(pr_gate.serve(60), 0)
            receipt = '/example/approval.py'
            self.assertEqual(make_gate.call_args_list, [mock.call(slug=slug, receipt=receipt) for slug in repos])
            failed.tick.assert_called_once_with()
            second.tick.assert_called_once_with()

    def test_unenrolled_repo_skips_before_contacting_github_or_git(self):
        runner = mock.Mock(side_effect=AssertionError('unenrolled repo ran a command'))
        with mock.patch.object(pr_gate, 'REPOS', {}), mock.patch.object(pr_gate, 'log') as log:
            gate = self.new_gate(runner=runner)
            self.assertEqual(gate.tick(wait=True), 0)
        runner.assert_not_called()
        log.assert_called_once_with('skip repository x/y: not enrolled for this gate')

    def test_configured_public_repo_runs_and_posts_status(self):
        self.fx.repo['private'] = False
        head = self.fx.open_pr(1, MAIN, {'proof.txt': 'pass\n'})
        self.gate.tick(wait=True, pr_number=1)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertIn('router pass', self.description(head))

    def test_fork_and_unknown_author_never_fetch_or_post(self):
        self.fx.repo['private'] = False
        fork = self.fx.open_pr(5, MAIN, {'tests/run.sh': 'exit 1\n'})
        self.fx.prs[5]['head']['repo']['id'] = 43
        unknown = self.fx.open_pr(6, MAIN, {'tests/run.sh': 'exit 2\n'})
        self.fx.prs[6]['user']['login'] = 'other'
        own = self.fx.open_pr(7, MAIN, {'router.py': 'x = 1\n'})
        with mock.patch.object(pr_gate, 'log') as log:
            self.gate.tick(wait=True)
        for number, sha in ((5, fork), (6, unknown)):
            self.assertIsNone(self.gate.git('rev-parse', '--verify', f'refs/pull/{number}/head', check=False))
            self.assertFalse(self.fx.states(sha))
        log.assert_any_call('skip x/y PR #5: head repository differs from the base repository or is unavailable')
        log.assert_any_call("skip x/y PR #6: author 'other' is not in the allow-list")
        self.assertEqual(self.fx.states(own), ['pending', 'success'])

    def test_failing_router_suite_blocks_the_pr(self):
        head = self.fx.open_pr(6, MAIN, {'tests/run.sh': 'echo broken; exit 1\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head), ['pending', 'failure'])
        description = [d for sha, _, d in self.fx.posts if sha == head][-1]
        self.assertIn('router fail', description)
        self.assertNotIn('ciq', description, "a main PR runs main's checks only")
        router_logs = sorted(p.name for p in (self.state / 'logs').iterdir() if '-router-' in p.name)
        self.assertTrue(any(name.endswith('-a2.log') for name in router_logs), 'a red suite runs twice')
        self.assertFalse(any(name.endswith('-a3.log') for name in router_logs))

    def test_export_runs_on_both_trees_and_blocks_either_side(self):
        good = self.fx.open_pr(18, MAIN, {'router.py': 'x = 8\n'})
        bad_main = self.fx.open_pr(19, MAIN, {'EXPORT_BAD': 'a private value\n'})
        bad_ciq = self.fx.open_pr(20, CIQ, {'EXPORT_BAD': 'a private value\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(good), ['pending', 'success'])
        self.assertIn('export pass', [d for sha, _, d in self.fx.posts if sha == good][-1])
        for head in (bad_main, bad_ciq):
            self.assertEqual(self.fx.states(head), ['pending', 'failure'])
            self.assertIn('export fail', [d for sha, _, d in self.fx.posts if sha == head][-1])
        self.assertEqual(self.fx.states(self.fx.head(MAIN)), ['pending', 'success'])
        logs = [p.name for p in (self.state / 'logs').iterdir() if '-export-' in p.name]
        self.assertTrue(logs)

    def test_an_export_rerun_forgets_the_failed_export(self):
        head = self.fx.open_pr(21, MAIN, {'EXPORT_BAD': 'x\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head)[-1], 'failure')
        pr_gate.forget(self.gate.store, head)
        self.assertFalse([k for k, v in self.gate.store.data['suites'].items()
                          if k.startswith('export:') and v.get('verdict') == 'fail'])

    def test_rerun_after_a_companion_change_checks_the_export(self):
        head = self.fx.open_pr(34, MAIN, {'router.py': 'x = 1\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head)[-1], 'success')
        self.fx.commit_tree(CIQ, self.fx.head(CIQ), {'EXPORT_BAD': 'fails the export\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head)[-1], 'success')
        (self.state / 'rerun').mkdir()
        (self.state / 'rerun' / head).write_text('now\n')
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head)[-1], 'failure')
        self.assertIn('export fail', self.description(head))

    def test_a_failed_suite_runs_once_more_and_a_flake_passes(self):
        flag = Path(self.tmp.name) / 'flaky-once'
        script = 'if [ -f %s ]; then exit 0; fi; touch %s; exit 1\n' % (flag, flag)
        head = self.fx.open_pr(15, MAIN, {'tests/run.sh': script})
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertIn('router pass on retry', [d for sha, _, d in self.fx.posts if sha == head][-1])
        logs = [p.name for p in (self.state / 'logs').iterdir() if '-router-' in p.name]
        self.assertTrue(any(name.endswith('-a2.log') for name in logs))

    def test_failing_ciq_suite_blocks_a_ciq_pr(self):
        head = self.fx.open_pr(7, CIQ, {'test_bad.py': 'import unittest\nclass T(unittest.TestCase):\n'
                                                       '    def test_bad(self): self.fail()\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head), ['pending', 'failure'])
        self.assertIn('ciq fail', [d for sha, _, d in self.fx.posts if sha == head][-1])

    def test_a_red_main_does_not_block_a_ciq_pr_but_blocks_main(self):
        self.fx.commit_tree(MAIN, self.fx.head(MAIN), {'tests/run.sh': 'exit 1\n'})
        head = self.fx.open_pr(16, CIQ, {'test_more.py': 'import unittest\nclass T(unittest.TestCase):\n'
                                                        '    def test_more(self): pass\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])
        self.assertEqual([d for sha, _, d in self.fx.posts if sha == head][-1], f'PR {16}: ciq pass, export pass')
        self.assertEqual(self.fx.states(self.fx.head(MAIN)), ['pending', 'failure'])
        self.assertEqual(self.fx.states(self.fx.head(CIQ)), ['pending', 'success'])
        before = len(self.fx.posts)
        self.fx.commit_tree(MAIN, self.fx.head(MAIN), {'tests/run.sh': 'exit 0\n'})
        self.gate.tick(wait=True)
        self.assertEqual(len(self.fx.posts), before + 2, 'only the new main head posts; the CIQ side keeps its status')

    def test_main_merge_tree_reuses_the_pr_result(self):
        head = self.fx.open_pr(8, MAIN, {'router/x.py': 'x = 2\n', 'dashboard/x.html': 'x\n'})
        self.gate.tick(wait=True)
        merge = git(self.fx.origin, 'rev-parse', 'refs/pull/8/merge')
        git(self.fx.work, 'push', '-q', '-f', str(self.fx.origin), merge + ':refs/heads/main')
        del self.fx.prs[8]
        tree = git(self.fx.origin, 'rev-parse', merge + '^{tree}')[:12]

        def main_logs():
            return {path.name: path.read_text() for path in (self.state / 'logs').iterdir()
                    if re.search(rf'-(?:router|router-mac|dashboard|export)-{tree}\.', path.name)}
        runs = main_logs()
        self.assertEqual(len(runs), 4)
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(merge), ['pending', 'success'])
        self.assertEqual(main_logs(), runs, 'same tree: no new suite run')
        self.assertEqual(self.fx.states(head), ['pending', 'success'])

    def test_no_github_test_merge_needed_and_a_conflict_fails(self):
        head = self.fx.open_pr(10, MAIN, {'router.py': 'x = 4\n'}, merge=False)
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head), ['pending', 'success'], 'own merge-tree, not refs/pull/N/merge')
        clash = self.fx.open_pr(17, MAIN, {'shared.py': 'mine\n'}, merge=False)
        self.fx.commit_tree(MAIN, self.fx.head(MAIN), {'shared.py': 'theirs\n'})
        self.gate.tick(wait=True)
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(clash), ['failure'])
        self.assertIn('merge conflict with main', [d for sha, _, d in self.fx.posts if sha == clash][-1])
        rejected = self.gate.store.posted(clash)
        resolved = self.fx.commit_tree(MAIN, self.fx.head(MAIN), {'shared.py': 'mine\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.gate.store.posted(clash), rejected)
        (self.state / 'rerun').mkdir()
        (self.state / 'rerun' / clash).write_text('now\n')
        self.gate.tick(wait=True)
        self.assertEqual(self.gate.store.posted(clash)['base'], resolved)
        self.assertEqual(self.fx.states(clash)[-2:], ['pending', 'success'])

    def test_infrastructure_errors_retry_then_error_and_rerun(self):
        head = self.fx.open_pr(11, MAIN, {'router.py': 'x = 5\n'})
        with mock.patch.dict(os.environ, {'HEAVY_FAKE_EXIT': '98'}):
            self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head)[-1], 'error')
        logs = [path.name for path in (self.state / 'logs').iterdir()]
        self.assertTrue(any('-router-' in name and name.endswith('-a3.log') for name in logs))
        self.assertTrue(any('-ciq-' in name and name.endswith('-a3.log') for name in logs))
        self.assertFalse([name for name in logs if name.endswith('-a4.log')], 'at most 3 attempts')
        old = self.gate.store.posted(head)
        moved = self.fx.commit_tree(MAIN, self.fx.head(MAIN), {'base.txt': 'move\n'})
        self.gate.tick(wait=True)
        self.assertEqual(self.gate.store.posted(head), old, 'a final error stays until a rerun')
        (self.state / 'rerun').mkdir()
        (self.state / 'rerun' / head).write_text('now\n')
        self.gate.tick(wait=True)
        self.assertEqual(self.fx.states(head)[-2:], ['pending', 'success'])
        self.assertEqual(self.gate.store.posted(head)['base'], moved)
        self.assertFalse((self.state / 'rerun' / head).exists())

    def slow_router(self, script):
        """A gate whose main router check runs `script` under a 1 s deadline; Heavy reports a host when a run starts.
        The pid of each run goes to pids, and every pid is killed at cleanup."""
        env_patch = mock.patch.dict(os.environ, {'HEAVY_FAKE_QUEUE_STATE': str(pr_gate.HEAVY_QUEUE_STATE)})
        env_patch.start()
        self.addCleanup(env_patch.stop)
        floor = mock.patch.object(pr_gate, 'SUITE_DEADLINE_FLOOR_S', 1)
        floor.start()
        self.addCleanup(floor.stop)
        pids = Path(self.tmp.name) / 'pids'
        self.gate_on(MAIN, [dict(MAIN_CHECKS[0], run=['/bin/sh', '-c', 'echo $$ >> %s; %s' % (pids, script)]),
                            *MAIN_CHECKS[1:]])

        def stop_sleepers():
            for pid in (pids.read_text().split() if pids.exists() else ()):
                try:
                    os.kill(int(pid), 9)
                except OSError:
                    pass
        self.addCleanup(stop_sleepers)
        return self.new_gate(suite_runner=pr_gate.run_graceful)

    def hanging_router(self, marker=None):
        """The router hangs on its first run; with `marker` it
        passes from the second run on."""
        if marker is None:
            return self.slow_router('exec sleep 60')
        return self.slow_router('if [ -e %s ]; then exit 0; fi; : > %s; exec sleep 60' % (marker, marker))

    def router_rows(self, gate):
        return [row for key, row in gate.store.data['suites'].items() if key.startswith('router:')]

    def test_queue_wait_does_not_spend_the_suite_deadline(self):
        gate = self.slow_router('exit 0')
        head = self.fx.open_pr(39, MAIN, {'router.py': 'x = 9\n'})
        with mock.patch.dict(os.environ, {'HEAVY_FAKE_QUEUE_S': '1.4'}):
            gate.tick(wait=True, pr_number=39)
        self.assertEqual(self.fx.states(head)[-1], 'success')

    def test_a_hung_suite_ends_at_its_deadline_records_timeout_and_runs_once_more(self):
        gate = self.hanging_router()
        head = self.fx.open_pr(13, MAIN, {'router.py': 'x = 7\n'})
        started = time.time()
        with mock.patch.object(pr_gate, 'SUITE_TERM_GRACE_S', 1):
            gate.tick(wait=True)
        self.assertLess(time.time() - started, 30)
        self.assertEqual(self.fx.states(head)[-1], 'error')
        self.assertIn('router timeout after 1 s on fixture-host', [d for sha, _, d in self.fx.posts if sha == head][-1])
        self.assertEqual({(row['verdict'], row['attempts'], row['reason']) for row in self.router_rows(gate)},
                         {('timeout', 2, 'timeout after 1 s on fixture-host')})          # the PR merge tree and the main head
        logs = sorted(path for path in (self.state / 'logs').iterdir()
                      if re.search(r'-router-[0-9a-f.]+-a\d\.log$', path.name))
        self.assertEqual(sorted({path.name[-7:] for path in logs}), ['-a1.log', '-a2.log'])
        self.assertIn('timeout after 1 s on fixture-host; the heavy client was ended', logs[-1].read_text())

    def test_a_suite_that_hung_once_passes_on_its_second_run(self):
        gate = self.hanging_router(Path(self.tmp.name) / 'hung-once')
        head = self.fx.open_pr(14, MAIN, {'router.py': 'x = 8\n'})
        with mock.patch.object(pr_gate, 'SUITE_TERM_GRACE_S', 1):
            gate.tick(wait=True)
        self.assertEqual(self.fx.states(head)[-1], 'success')
        rows = self.router_rows(gate)
        self.assertEqual({row['verdict'] for row in rows}, {'pass'})
        self.assertIn(2, [row['attempts'] for row in rows])           # the run that hung ran once more

    def test_queue_timeout_retries_and_posts_pending_no_host(self):
        gate = self.slow_router('exit 0')
        head = self.fx.open_pr(40, MAIN, {'router.py': 'x = 10\n'})
        with mock.patch.object(pr_gate, 'SUITE_QUEUE_LIMIT_S', 0.5), \
                mock.patch.dict(os.environ, {'HEAVY_FAKE_QUEUE_S': '3'}):
            gate.tick(wait=True, pr_number=40)
            self.assertEqual(gate.tick(wait=True, pr_number=40), 0)
        self.assertEqual(self.fx.states(head), ['pending', 'pending'])
        self.assertIn('router no host', gate.store.posted(head)['description'])
        self.assertEqual([(row['verdict'], row['attempts']) for row in self.router_rows(gate)], [('no_host', 3)])

    def test_the_deadline_is_three_times_the_median_run_time_above_the_floor(self):
        def deadline(seconds):
            gate = self.new_gate()
            gate.store.data['suites'] = {
                'router:%d' % i: {'verdict': 'pass', 'seconds': 9999, 'run_s': value, 'epoch': i}
                for i, value in enumerate(seconds)}
            gate.store.data['suites']['router:legacy'] = {'verdict': 'pass', 'seconds': 9999, 'epoch': 100}
            gate.store.data['suites']['router-mac:other'] = {'verdict': 'pass', 'run_s': 99999, 'epoch': 101}
            return gate.suite_deadline(suite('router'))
        self.assertEqual(deadline([]), pr_gate.SUITE_DEADLINE_FLOOR_S)
        self.assertEqual(deadline([100] * 20), pr_gate.SUITE_DEADLINE_FLOOR_S)
        self.assertEqual(deadline([5000] * 5 + [1400] * 10 + [1600] * 10), 4500)

    def test_run_graceful_sends_sigterm_then_sigkill(self):
        folder = Path(self.tmp.name)
        polite = ['/bin/sh', '-c', 'trap "echo term > %s; exit 0" TERM; while :; do sleep 0.1; done' % (folder / 'term')]
        stubborn = ['/bin/sh', '-c', 'trap "" TERM; while :; do sleep 0.1; done']
        started = time.monotonic()
        with mock.patch.object(pr_gate, 'SUITE_QUEUE_LIMIT_S', 0.5), mock.patch.object(pr_gate, 'SUITE_TERM_GRACE_S', 0.5):
            self.assertEqual(pr_gate.run_graceful(polite, timeout=5), pr_gate.merge_core.HeavyExit(None))
            self.assertEqual((folder / 'term').read_text().strip(), 'term')
            self.assertEqual(pr_gate.run_graceful(stubborn, timeout=5), pr_gate.merge_core.HeavyExit(None))
        self.assertLess(time.monotonic() - started, 10)
        self.assertEqual(pr_gate.run_graceful(['/bin/sh', '-c', 'exit 3'], timeout=5).returncode, 3)

    def test_results_survive_a_restart(self):
        head = self.fx.open_pr(12, MAIN, {'router.py': 'x = 6\n'})
        self.gate.tick(wait=True)
        posts = len(self.fx.posts)
        self.new_gate().tick(wait=True)
        self.assertEqual(len(self.fx.posts), posts)
        self.assertEqual(self.fx.states(head), ['pending', 'success'])

    def test_heavy_command_places_every_check_in_the_gate_lane(self):
        calls = []

        def runner(argv, **kwargs):
            if argv[0] == pr_gate.HEAVY:
                calls.append((argv, kwargs.get('env', {})))
            return self.fx.runner(argv, **kwargs)
        self.fx.open_pr(13, MAIN, {'router/x.py': 'x = 7\n'})
        with mock.patch.dict(os.environ, {'HEAVY_GATE_PR': '99'}):
            self.new_gate(runner=runner).tick(wait=True)
        runs = {}
        for check in MAIN_CHECKS + CIQ_CHECKS:
            runs.setdefault(check['id'], []).append(check['run'])
        for argv, env in calls:
            suite = argv[argv.index('--task') + 1].removeprefix('cr-pr-gate-')
            tail = argv.index('--')
            self.assertEqual(argv[:tail], [pr_gate.HEAVY, '--lane', 'gate', '--no-install', '--retry-infra', '1',
                                           '--kind', 'test', '--task', 'cr-pr-gate-' + suite,
                                           *(['--os', 'darwin'] if suite == 'router-mac' else [])])
            self.assertIn(argv[tail + 1:], runs[suite])
            self.assertEqual(env['HEAVY_GATE_REPO'], 'x/y')
            self.assertEqual(env['COMPUTE_PRIORITY'], 'preland')
        self.assertEqual({argv[argv.index('--task') + 1] for argv, _ in calls},
                         {'cr-pr-gate-' + name for name in runs})
        self.assertEqual(sorted(env.get('HEAVY_GATE_PR', '') for _, env in calls),
                         [''] * 6 + ['13'] * 3, 'the PR runs router, router-mac and export; a head names no PR')

    def fill(self, pool):
        release, started = Event(), Queue()
        self.addCleanup(release.set)

        def occupy():
            started.put(None)
            release.wait()

        for _ in range(pool._max_workers):
            pool.submit(occupy)
        for _ in range(pool._max_workers):
            started.get(timeout=5)

    def test_a_new_branch_head_is_gated_while_the_pr_pools_are_full(self):
        self.fill(self.gate.target_pool)
        self.fill(self.gate.suite_pool)
        heads = Queue()
        with mock.patch.object(self.gate, 'gate', side_effect=lambda target, *rest, **kwargs: heads.put(target.label)):
            self.gate.tick()
            self.assertEqual({heads.get(timeout=5), heads.get(timeout=5)}, {MAIN, CIQ})
        with mock.patch.object(self.gate, 'heavy', return_value={'verdict': 'pass'}):
            future = self.gate.suite_future(suite('router'), (('.', 'head-tree'),), None)
            self.assertEqual(future.result(timeout=5)['verdict'], 'pass')

    def test_a_head_runs_a_suite_that_a_pr_has_queued_and_heavy_runs_it_once(self):
        self.fill(self.gate.suite_pool)
        runs = []

        def heavy(suite, inputs, attempt, pr_number, stop=None):
            runs.append(pr_number)
            return {'verdict': 'pass'}

        inputs = (('.', 'ciq-head-tree'),)
        with mock.patch.object(self.gate, 'heavy', side_effect=heavy):
            queued = self.gate.suite_future(suite('ciq'), inputs, 7)
            head = self.gate.suite_future(suite('ciq'), inputs, None)
            self.assertIsNot(head, queued)
            self.assertEqual(head.result(timeout=5)['verdict'], 'pass')
            self.assertFalse(queued.done())
            self.assertEqual(runs, [None])

    def test_a_second_run_of_a_running_suite_waits_for_it(self):
        started, release, runs = Event(), Event(), []

        def heavy(suite, inputs, attempt, pr_number, stop=None):
            runs.append(pr_number)
            started.set()
            release.wait(5)
            return {'verdict': 'pass'}

        inputs = (('.', 't'),)
        with mock.patch.object(self.gate, 'heavy', side_effect=heavy):
            first = self.gate.suite_future(suite('ciq'), inputs, None)
            started.wait(5)
            second = self.gate.suite_pool.submit(self.gate.run_suite, suite('ciq'), inputs, 7)
            release.set()
            self.assertEqual(second.result(timeout=5), first.result(timeout=5))
        self.assertEqual(runs, [None])


def suite(name):
    return pr_gate.gate_project.Suite(name, ('/bin/sh', '-c', 'true'), None, {})




class GateDelivery(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        suite = pr_gate.gate_project.Suite('router', ('check',), None, {})
        side = pr_gate.gate_project.Side('router', {}, {'router': suite})
        base = pr_gate.PRBase(7, MAIN, 'b' * 40, 1)
        self.target = pr_gate.Target('a' * 40, 'PR 7', side, (('.', 'c' * 40),), None, 7, base)
        self.gate = self.open_gate('state')
        self.gate.pr_bases[7, self.target.sha] = (MAIN, 1)
        self.log = self.root / 'check.log'

    def open_gate(self, folder):
        gate = pr_gate.Gate(slug='x/y', state_dir=self.root / folder, runner=mock.Mock())
        self.addCleanup(gate.close)
        gate.gh = mock.Mock(return_value=[])
        return gate

    def check(self, verdict, **fields):
        result = Future()
        result.set_result(dict(verdict=verdict, log=str(self.log), **fields))
        self.gate.suite_future = mock.Mock(return_value=result)

    def test_outcome_reasons_use_the_worst_verdict_and_hide_setup_details(self):
        for verdict, reason, label in [('error', 'setup: private note', 'HV-101 setup failed'),
                                       ('no_host', 'no host', 'HV-102'),
                                       ('timeout', 'timeout after 5 s', 'HV-211'),
                                       ('fail', 'exit 1', 'HV-201')]:
            with self.subTest(verdict=verdict):
                results = {'router': dict(verdict=verdict, reason=reason), 'docs': dict(verdict='pass')}
                detail = pr_gate.describe('PR 7', results, {})
                self.assertTrue(detail.endswith(f'[{label}]'), detail)
                self.assertNotIn('private note', detail)
        results['docs'] = dict(verdict='error', reason='setup: private note')
        self.assertTrue(pr_gate.describe('PR 7', results, {}).endswith('[HV-201]'))

    def test_private_log_text_never_goes_to_github(self):
        email = 'reader+orders' + '@' + 'example.org'
        self.log.write_text(f'{email}\nprivate order note\n')
        self.check('fail')
        with mock.patch.object(pr_gate.site_config, 'gate_comments', return_value=True, create=True), \
                mock.patch.object(pr_gate.site_config, 'gate_publisher', return_value=PUBLISHER):
            self.assertEqual(self.gate.gate(self.target), 'failure')
        calls = str(self.gate.gh.call_args_list)
        self.assertNotIn(email, calls)
        self.assertNotIn('private order note', calls)
        self.assertNotIn('/comments', calls)

    def test_new_green_head_cannot_receive_a_stale_failure_comment(self):
        old = self.target
        new = old._replace(sha='d' * 40, base=old.base._replace(generation=2), inputs=(('.', 'e' * 40),))

        def advance():
            self.gate.pr_bases = {(7, new.sha): (MAIN, 2)}
            self.check('pass')
            self.gate.gate(new)

        def github(*args):
            if '/comments?' in args[0] and (7, old.sha) in self.gate.pr_bases:
                advance()
            return []

        self.gate.gh.side_effect = github
        self.check('fail')
        with mock.patch.object(pr_gate.site_config, 'gate_comments', return_value=True, create=True), \
                mock.patch.object(pr_gate.site_config, 'gate_publisher', return_value=PUBLISHER):
            self.gate.gate(old)
            if (7, old.sha) in self.gate.pr_bases:
                advance()
        self.assertEqual(self.gate.store.posted(new.sha)['state'], 'success')
        self.assertFalse(any(args[0] == '-X' and '/comments' in args[2] for args, _ in self.gate.gh.call_args_list))

    def test_verdict_survives_restart_with_two_free_blocks(self):
        write = pr_gate.merge_core.write_atomic

        def limited(path, data, **kwargs):
            blocks = sum((p.stat().st_size + 4095) // 4096 for p in Path(path).parent.iterdir())
            if blocks + (len(data) + 4095) // 4096 > 2:
                raise OSError(errno.ENOSPC, 'two free blocks')
            return write(path, data, **kwargs)

        for verdict, state in [('pass', 'success'), ('fail', 'failure')]:
            with self.subTest(verdict=verdict):
                self.gate = self.open_gate(verdict)
                self.gate.pr_bases[7, self.target.sha] = (MAIN, 1)
                self.check(verdict)
                with mock.patch.object(pr_gate.merge_core, 'write_atomic', limited):
                    self.gate.gate(self.target)
                self.assertIn('state=' + state, self.gate.gh.call_args.args)
                self.gate.close()
                reopened = self.open_gate(verdict)
                self.assertEqual(reopened.store.posted(self.target.sha)['state'], state)

    def test_short_append_then_recovery_leaves_no_damaged_history(self):
        write = os.write
        self.check('fail')
        with mock.patch.object(os, 'write', lambda fd, data: write(fd, data[:48])):
            self.gate.gate(self.target)
        self.check('pass')
        self.gate.gate(self.target)
        history = self.gate.state_dir / 'history.jsonl'
        if history.exists():
            for line in history.read_text().splitlines():
                json.loads(line)
        self.gate.close()
        self.assertEqual(self.open_gate('state').store.posted(self.target.sha)['state'], 'success')

    def test_retry_keeps_legacy_recheck_description(self):
        self.check('pass', failed_first=['fail'])
        self.gate.gate(self.target)
        self.assertEqual(self.gate.store.posted(self.target.sha)['description'], 'PR 7: router pass on retry')


if __name__ == '__main__':
    unittest.main()
