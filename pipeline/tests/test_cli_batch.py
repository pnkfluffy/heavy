"""`cli.py batch` end to end on temporary Git repositories: green, a planted red that is bisected and reverted, a
revert that conflicts, and the argv handback with its JSON and environment."""
import http.server
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

PIPELINE = Path(__file__).resolve().parents[1]
ROOT = PIPELINE.parent
FACTORY = {
    'version': 2, 'project': 'demo', 'type': 'batch', 'owner': {'name': 'Demo'},
    'repo': {'branch': 'main', 'intake': 'pull-request', 'merge': 'merge-commit'},
    'gate': {'budgetSeconds': 10,
             'checks': [{'id': 'smoke', 'run': ['sh', 'check.sh'], 'when': 'always', 'seconds': 1}]},
    'batch': {'suites': [{'id': 'suite', 'run': ['sh', 'check.sh'], 'timeoutSeconds': 60}]},
    'flakes': {'quarantineFile': '.ci/quarantine.json'}, 'release': {'driver': 'none'},
}
MINIMAL = {
    'version': 2, 'project': 'demo', 'type': 'batch', 'repo': {'branch': 'main'},
    'gate': {'checks': [{'id': 'smoke', 'run': ['sh', 'check.sh']}]},
    'batch': {'suites': [{'id': 'suite', 'run': ['sh', 'check.sh'], 'timeoutSeconds': 60}]},
}
HOOK = '''import json, os, sys
with open(sys.argv[1], "w") as out:
    json.dump({"json": json.loads(sys.argv[2]), "text": sys.argv[3],
               "env": {k: v for k, v in os.environ.items() if k.startswith("HEAVY_")}}, out)
'''
TREE = (ROOT / 'router' / 'notify.py').is_file() and (ROOT / 'examples' / 'demo').is_dir()
ENV = dict(os.environ, GIT_AUTHOR_NAME='t', GIT_AUTHOR_EMAIL='t@example.invalid', GIT_COMMITTER_NAME='t',
           GIT_COMMITTER_EMAIL='t@example.invalid', COMPUTE_SITE_CONFIG=str(ROOT / 'config' / 'site.example.json'))


@unittest.skipUnless(TREE, 'a live engine section has no router or examples folder')
class Batch(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
        self.remote = self.home / 'remote.git'
        self.repo = self.home / 'repo'
        self.git(self.home, 'init', '-q', '--bare', '-b', 'main', str(self.remote))
        self.git(self.home, 'clone', '-q', str(self.remote), str(self.repo))
        self.write('.ci/factory.json', json.dumps(FACTORY, indent=2))
        self.write('.ci/quarantine.json', '{"version": 1, "entries": []}\n')
        self.write('check.sh', 'if grep -q bad value; then echo "value is bad"; exit 1; fi\necho ok\n')
        self.write('value', 'good\n')
        self.git(self.repo, 'checkout', '-q', '-b', 'main')
        self.commit('base')
        self.base = self.head()
        (self.home / 'hook.py').write_text(HOOK)
        self.handback = self.home / 'handback.json'
        self.state = self.home / 'state.json'

    def tearDown(self):
        self.tmp.cleanup()

    def git(self, where, *args):
        return subprocess.run(['git', '-C', str(where), *args], check=True, capture_output=True, text=True,
                              env=ENV).stdout.strip()

    def write(self, rel, text):
        (self.repo / rel).parent.mkdir(parents=True, exist_ok=True)
        (self.repo / rel).write_text(text)

    def commit(self, message):
        self.git(self.repo, 'add', '-A')
        self.git(self.repo, 'commit', '-qm', message)

    def head(self, ref='HEAD'):
        return self.git(self.repo, 'rev-parse', ref)

    def land(self, number, rel, text):
        """One pull request: a branch with one commit, merged into main with a merge commit."""
        self.git(self.repo, 'checkout', '-q', '-b', 'pr%d' % number, 'main')
        self.write(rel, text)
        self.commit('change %s' % rel)
        self.git(self.repo, 'checkout', '-q', 'main')
        self.git(self.repo, 'merge', '-q', '--no-ff', '-m', 'Merge pull request #%d from t/pr%d' % (number, number),
                 'pr%d' % number)
        return self.head()

    def batch(self, *extra, pythonpath=None, env=None):
        argv = [sys.executable, str(PIPELINE / 'cli.py'), 'batch', '--repo', str(self.repo), '--branch', 'main',
                '--state-file', str(self.state), '--out', str(self.home / 'out'),
                '--hook-cmd', '%s %s %s {json} {text}' % (sys.executable, self.home / 'hook.py', self.handback),
                *extra]
        env = dict(env or ENV, PATH='%s%s%s' % (self.home / 'bin', os.pathsep, ENV.get('PATH', '')))
        if pythonpath:
            env['PYTHONPATH'] = str(pythonpath)
        return subprocess.run(argv, capture_output=True, text=True, env=env, timeout=300)

    def sent(self):
        return json.loads(self.handback.read_text())

    def test_green_records_the_tip_and_sends_nothing(self):
        first = self.batch()
        self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
        self.assertEqual(json.loads(self.state.read_text())['green'], self.base)
        self.land(1, 'a.txt', 'a\n')
        tip = self.land(2, 'b.txt', 'b\n')
        result = self.batch('--apply-revert')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(json.loads(self.state.read_text())['green'], tip)
        self.assertFalse(self.handback.exists())
        self.assertEqual(self.head('main'), tip)
        again = self.batch()
        self.assertEqual(again.returncode, 0)
        self.assertIn('nothing new', again.stdout)

    def test_planted_red_is_bisected_reverted_pushed_and_handed_back(self):
        self.git(self.repo, 'push', '-q', 'origin', 'main')
        self.state.write_text(json.dumps({'green': self.base}))
        self.land(1, 'a.txt', 'a\n')
        culprit = self.land(2, 'value', 'bad\n')
        self.land(3, 'b.txt', 'b\n')
        tip = self.land(4, 'c.txt', 'c\n')
        self.git(self.repo, 'push', '-q', 'origin', 'main')
        result = self.batch('--apply-revert', '--push')
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        revert = self.head('main')
        self.assertNotEqual(revert, tip)
        self.assertEqual(self.git(self.repo, 'rev-parse', revert + '^'), tip)
        self.assertEqual(self.git(self.remote, 'rev-parse', 'main'), revert)
        self.assertEqual(self.git(self.repo, 'show', revert + ':value'), 'good')
        self.assertEqual(self.git(self.repo, 'show', revert + ':c.txt'), 'c')
        self.assertEqual(json.loads(self.state.read_text())['green'], revert)
        sent = self.sent()
        event = sent['json']
        self.assertEqual((event['event'], event['culprit'], event['revert_commit'], event['failing_specs'],
                          event['pr'], event['pushed'], event['tip']),
                         ('reverted', culprit, revert, ['suite'], 2, True, tip))
        self.assertEqual((sent['env']['HEAVY_EVENT'], sent['env']['HEAVY_CULPRIT'], sent['env']['HEAVY_REVERT_COMMIT'],
                          sent['env']['HEAVY_FAILING_SPECS'], sent['env']['HEAVY_PR']),
                         ('reverted', culprit, revert, 'suite', '2'))
        self.assertEqual(json.loads(sent['env']['HEAVY_EVENT_JSON']), event)
        self.assertIn('culprit: %s' % culprit[:12], sent['text'])
        report = json.loads(Path(event['proof']).read_text())
        recovery = report['proof_detail']['recovery']
        self.assertEqual((recovery['bisect']['statuses'], recovery['culprits'][0]['sha']), ({'suite': 'culprit'}, culprit))
        self.assertEqual(recovery['revert']['checked'], ['suite'])

    def test_without_apply_revert_the_red_is_handed_back_and_nothing_moves(self):
        culprit = self.land(1, 'value', 'bad\n')
        tip = self.land(2, 'a.txt', 'a\n')
        result = self.batch('--last-green', self.base)
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        event = self.sent()['json']
        self.assertEqual((event['event'], event['culprit'], event['revert_commit']), ('batch_red', culprit, None))
        self.assertEqual(self.head('main'), tip)
        self.assertEqual(json.loads(self.state.read_text()), {'branch': 'main', 'green': self.base, 'pending': None})

    def test_a_conflicting_revert_escalates_and_pushes_nothing(self):
        self.git(self.repo, 'push', '-q', 'origin', 'main')
        culprit = self.land(1, 'value', 'bad one\n')
        tip = self.land(2, 'value', 'bad two\n')
        self.git(self.repo, 'push', '-q', 'origin', 'main')
        result = self.batch('--last-green', self.base, '--apply-revert', '--push')
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        event = self.sent()['json']
        self.assertEqual((event['event'], event['culprit'], event['revert_commit'], event['pushed']),
                         ('escalated', culprit, None, False))
        self.assertIn('the exact revert conflicts in value', event['reason'])
        self.assertEqual((self.head('main'), self.git(self.remote, 'rev-parse', 'main')), (tip, tip))

    def test_a_direct_push_culprit_escalates(self):
        self.write('value', 'bad\n')
        self.commit('direct push')
        culprit = self.head()
        tip = self.land(1, 'a.txt', 'a\n')
        result = self.batch('--apply-revert')
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        event = self.sent()['json']
        self.assertEqual((event['event'], event['culprit']), ('escalated', culprit))
        self.assertIn('is not a two-parent merge', event['reason'])
        self.assertEqual(self.head('main'), tip)

    def test_a_wrong_last_green_never_lands_a_red_revert(self):
        self.write('value', 'bad\n')
        self.commit('direct push')
        wrong = self.head()
        tip = self.land(1, 'a.txt', 'a\n')
        result = self.batch('--last-green', wrong, '--apply-revert')
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        event = self.sent()['json']
        self.assertEqual(event['event'], 'escalated')
        self.assertIn('fails at the base %s too' % wrong[:12], event['reason'])
        self.assertEqual(self.head('main'), tip)

    def test_stdout_handback_carries_the_event(self):
        culprit = self.land(1, 'value', 'bad\n')
        result = self.batch('--last-green', self.base, '--hook-cmd', '', '--notify-adapter', 'stdout')
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        line = json.loads(result.stdout.strip().splitlines()[-1])
        self.assertEqual((line['channel'], line['target'], line['data']['event'], line['data']['culprit']),
                         ('event', 'main', 'batch_red', culprit))

    def test_webhook_handback_posts_the_event(self):
        bodies = []

        class Hook(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                bodies.append(json.loads(self.rfile.read(int(self.headers['Content-Length']))))
                self.send_response(204)
                self.end_headers()

            def log_message(self, *args):
                return None

        server = http.server.HTTPServer(('127.0.0.1', 0), Hook)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        culprit = self.land(1, 'value', 'bad\n')
        result = self.batch('--last-green', self.base, '--hook-cmd', '',
                            '--hook-url', 'http://127.0.0.1:%d/hook' % server.server_port)
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        self.assertEqual((bodies[0]['data']['event'], bodies[0]['data']['culprit']), ('batch_red', culprit))
        self.assertIn('heavy batch batch_red', bodies[0]['text'])

    def test_the_example_hooks_get_the_event(self):
        tools = self.home / 'bin'
        tools.mkdir()
        for name in ('claude', 'codex', 'gh'):
            (tools / name).write_text('#!/bin/sh\nprintf "%%s\\n" "$@" > "%s/%s.args"\n' % (self.home, name))
            (tools / name).chmod(0o755)
        culprit = self.land(7, 'value', 'bad\n')
        env = dict(ENV, PYTHON=sys.executable, PATH='%s%s%s' % (tools, os.pathsep, ENV.get('PATH', '')))
        for name in ('claude', 'codex', 'gh'):
            result = subprocess.run(
                ['/bin/sh', str(ROOT / 'examples' / 'demo' / 'hooks.sh'), name, '--repo', str(self.repo),
                 '--branch', 'main', '--state-file', str(self.state), '--out', str(self.home / 'out'),
                 '--last-green', self.base], capture_output=True, text=True, env=env, timeout=300)
            self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        claude = (self.home / 'claude.args').read_text().splitlines()
        self.assertEqual(claude[0], '-p')
        self.assertEqual(json.loads(claude[1].split('EVENT: ', 1)[1])['culprit'], culprit)
        codex = (self.home / 'codex.args').read_text().splitlines()
        self.assertEqual(codex[0], 'exec')
        self.assertEqual(json.loads(codex[1].split('EVENT: ', 1)[1])['culprit'], culprit)
        gh = (self.home / 'gh.args').read_text()
        self.assertTrue(gh.startswith('pr\ncomment\n7\n--body\nheavy batch batch_red'), gh)
        self.assertIn('culprit: ' + culprit[:12], gh)

    def test_a_python_module_adapter_gets_the_event(self):
        modules = self.home / 'modules'
        modules.mkdir()
        (modules / 'handback_probe.py').write_text(
            'import json\n\n\ndef send(channel, text, target, settings):\n'
            '    with open(%r, "w") as out:\n'
            '        json.dump({"json": settings["data"], "text": text, "env": settings["env"]}, out)\n'
            '    return True\n' % str(self.handback))
        culprit = self.land(1, 'value', 'bad\n')
        result = self.batch('--last-green', self.base, '--hook-cmd', '', '--notify-adapter', 'handback_probe',
                            pythonpath=modules)
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        sent = self.sent()
        self.assertEqual((sent['json']['event'], sent['json']['culprit'], sent['env']['HEAVY_CULPRIT']),
                         ('batch_red', culprit, culprit))

    def test_push_needs_the_remote_at_the_tested_tip(self):
        self.git(self.repo, 'push', '-q', 'origin', 'main')
        self.land(1, 'local-only.txt', 'local\n')
        self.land(2, 'value', 'bad\n')
        tip = self.head('main')
        result = self.batch('--last-green', self.base, '--apply-revert', '--push')
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        event = self.sent()['json']
        self.assertEqual((event['event'], event['pushed']), ('escalated', False))
        self.assertIn('is not at the tested tip', event['reason'])
        self.assertEqual((self.git(self.remote, 'rev-parse', 'main'), self.head('main')), (self.base, tip))

    def test_a_dirty_checkout_escalates_before_the_push_and_a_retry_lands(self):
        self.git(self.repo, 'push', '-q', 'origin', 'main')
        self.land(1, 'value', 'bad\n')
        tip = self.land(2, 'a.txt', 'a\n')
        self.git(self.repo, 'push', '-q', 'origin', 'main')
        (self.repo / 'value').write_text('bad\nlocal edit\n')
        result = self.batch('--last-green', self.base, '--apply-revert', '--push')
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        event = self.sent()['json']
        self.assertEqual((event['event'], event['pushed']), ('escalated', False))
        self.assertIn('uncommitted changes', event['reason'])
        self.assertEqual((self.git(self.remote, 'rev-parse', 'main'), self.head('main')), (tip, tip))
        self.git(self.repo, 'checkout', '--', 'value')
        again = self.batch('--last-green', self.base, '--apply-revert', '--push')
        self.assertEqual(again.returncode, 3, again.stdout + again.stderr)
        event = self.sent()['json']
        self.assertEqual((event['event'], event['pushed']), ('reverted', True))
        self.assertEqual((self.git(self.remote, 'rev-parse', 'main'), self.head('main')),
                         (event['revert_commit'], event['revert_commit']))

    def test_a_landed_push_is_reverted_even_when_the_checkout_cannot_move(self):
        self.write('extra.txt', 'x\n')
        self.commit('extra')
        green = self.head()
        self.git(self.repo, 'checkout', '-q', '-b', 'pr1', 'main')
        self.write('value', 'bad\n')
        (self.repo / 'extra.txt').unlink()
        self.commit('break and drop extra')
        self.git(self.repo, 'checkout', '-q', 'main')
        self.git(self.repo, 'merge', '-q', '--no-ff', '-m', 'Merge pull request #1 from t/pr1', 'pr1')
        tip = self.head()
        self.git(self.repo, 'push', '-q', 'origin', 'main')
        self.write('extra.txt', 'untracked\n')
        result = self.batch('--last-green', green, '--apply-revert', '--push')
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        event = self.sent()['json']
        self.assertEqual((event['event'], event['pushed']), ('reverted', True))
        self.assertIn('run git pull --ff-only', event['reason'])
        self.assertEqual((self.git(self.remote, 'rev-parse', 'main'), self.head('main')), (event['revert_commit'], tip))
        self.assertEqual(json.loads(self.state.read_text())['green'], event['revert_commit'])
        again = self.batch('--apply-revert', '--push')
        self.assertEqual(again.returncode, 0, again.stdout + again.stderr)
        self.assertIn('is behind the last green commit', again.stdout)

    def test_an_undelivered_handback_is_kept_and_sent_by_the_next_run(self):
        self.land(1, 'value', 'bad\n')
        self.land(2, 'a.txt', 'a\n')
        failed = self.batch('--last-green', self.base, '--apply-revert', '--hook-cmd', 'false')
        self.assertEqual(failed.returncode, 1, failed.stdout + failed.stderr)
        revert = self.head('main')
        state = json.loads(self.state.read_text())
        self.assertEqual((state['green'], state['pending']['event'], state['pending']['revert_commit']),
                         (revert, 'reverted', revert))
        self.assertFalse(self.handback.exists())
        retry = self.batch('--apply-revert')
        self.assertEqual(retry.returncode, 3, retry.stdout + retry.stderr)
        self.assertIn('re-sending the reverted handback', retry.stdout)
        self.assertEqual((self.sent()['json']['event'], self.sent()['json']['revert_commit']), ('reverted', revert))
        self.assertEqual(json.loads(self.state.read_text()), {'branch': 'main', 'green': revert, 'pending': None})
        self.handback.unlink()
        last = self.batch('--apply-revert')
        self.assertEqual(last.returncode, 0, last.stdout + last.stderr)
        self.assertIn('nothing new', last.stdout)
        self.assertFalse(self.handback.exists())

    def test_a_suite_added_in_the_window_is_absent_before_it(self):
        self.land(1, 'a.txt', 'a\n')
        self.git(self.repo, 'checkout', '-q', '-b', 'pr2', 'main')
        cfg = json.loads(json.dumps(FACTORY))
        cfg['batch']['suites'].append({'id': 'new', 'run': ['sh', 'new.sh'], 'timeoutSeconds': 60})
        self.write('.ci/factory.json', json.dumps(cfg, indent=2))
        self.write('new.sh', 'exit 1\n')
        self.commit('add a red suite')
        self.git(self.repo, 'checkout', '-q', 'main')
        self.git(self.repo, 'merge', '-q', '--no-ff', '-m', 'Merge pull request #2 from t/pr2', 'pr2')
        real = self.head()
        self.land(3, 'b.txt', 'b\n')
        result = self.batch('--last-green', self.base)
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        event = self.sent()['json']
        self.assertEqual((event['event'], event['culprit'], event['pr'], event['failing_specs']),
                         ('batch_red', real, 2, ['new']))

    def test_a_git_error_in_the_recovery_is_escalated_and_handed_back(self):
        self.land(1, 'value', 'bad\n')
        tip = self.land(2, 'a.txt', 'a\n')
        (self.repo / '.git' / 'index.lock').write_text('')
        result = self.batch('--last-green', self.base, '--apply-revert')
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        event = self.sent()['json']
        self.assertEqual((event['event'], event['revert_commit']), ('escalated', None))
        self.assertIn('the local main did not move to the revert', event['reason'])
        self.assertTrue(Path(event['proof']).is_file())
        self.assertEqual(self.head('main'), tip)

    def test_a_hook_that_fails_exits_1(self):
        self.land(1, 'value', 'bad\n')
        result = self.batch('--last-green', self.base, '--hook-cmd', 'false')
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn('NOT delivered', result.stderr)

    def test_a_minimal_project_file_runs_the_batch_and_reverts_a_red(self):
        self.write('.ci/factory.json', json.dumps(MINIMAL))
        (self.repo / '.ci' / 'quarantine.json').unlink()
        self.commit('minimal project file')
        green = self.head()
        first = self.batch()
        self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
        self.assertEqual(json.loads(self.state.read_text())['green'], green)
        self.git(self.repo, 'checkout', '-qb', 'feature')
        self.write('value', 'bad\n')
        self.commit('break the check')
        self.git(self.repo, 'checkout', '-q', 'main')
        self.git(self.repo, 'merge', '--squash', 'feature')
        self.commit('squash feature')
        culprit = self.head()
        self.write('a.txt', 'a\n')
        self.commit('later change')
        tip = self.head()
        result = self.batch('--apply-revert')
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        event = self.sent()['json']
        self.assertEqual((event['event'], event['culprit'], event['failing_specs']), ('reverted', culprit, ['suite']))
        self.assertEqual(self.git(self.repo, 'rev-parse', 'main^'), tip)
        self.assertEqual(self.git(self.repo, 'show', 'main:value'), 'good')

    def test_explicit_rebase_refuses_to_revert_a_red_landing(self):
        factory = dict(MINIMAL, repo={'branch': 'main', 'merge': 'rebase'})
        self.write('.ci/factory.json', json.dumps(factory))
        self.commit('set rebase policy')
        green = self.head()
        self.write('value', 'bad\n')
        self.commit('break the check')
        culprit = self.head()
        result = self.batch('--last-green', green, '--apply-revert')
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        event = self.sent()['json']
        self.assertEqual((event['event'], event['culprit'], self.head('main')), ('escalated', culprit, culprit))
        self.assertIn('repo.merge', event['reason'])


@unittest.skipUnless(TREE, 'a live engine section has no router or examples folder')
class Demo(unittest.TestCase):
    def test_the_demo_reverts_its_planted_red_and_runs_the_hook(self):
        result = subprocess.run(['sh', str(ROOT / 'examples' / 'demo' / 'batch.sh')], capture_output=True, text=True,
                                timeout=300)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn('hook: event=reverted culprit=', result.stdout)
        self.assertIn('batch passed', result.stdout)


if __name__ == '__main__':
    unittest.main()
