"""the bisect search (engine/bisect.py) and the revert plan (engine/revert.py)."""
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from engine import bisect, revert

P = ['p%d' % i + '0' * 38 for i in range(8)]  # 8 first-parent points; P[0] green base, P[7] red tip


class Bisect(unittest.TestCase):
    def oracle(self, red_from, asked=None, flaky_at=None):
        def probe(sha, specs):
            if asked is not None:
                asked.append(sha)
            i = P.index(sha)
            return {s: ('flaky' if i == flaky_at else 'failed' if i >= red_from else 'passed') for s in specs}
        return probe

    def test_finds_the_culprit(self):
        for red_from in range(1, 8):
            state = bisect.run(bisect.initial_state(P, 0, ['a']), self.oracle(red_from), cache=[(P[0], 'a', 'passed')], parallel=2)
            self.assertEqual(state['specs']['a']['status'], 'culprit')
            self.assertEqual((state['specs']['a']['culprit'], state['specs']['a']['parent']), (P[red_from], P[red_from - 1]))
            self.assertEqual(bisect.culprits(state)[0]['specs'], ['a'])

    def test_red_at_the_green_base_is_pre_existing(self):
        state = bisect.run(bisect.initial_state(P, 0, ['a']), self.oracle(0))
        self.assertEqual(state['specs']['a']['status'], 'pre-existing')

    def test_a_window_base_that_fails_widens_to_the_green_base(self):
        state = bisect.run(bisect.initial_state(P, 4, ['a']), self.oracle(2), parallel=1)
        self.assertEqual(state['specs']['a']['culprit'], P[2])

    def test_flaky_in_the_window(self):
        state = bisect.run(bisect.initial_state(P, 0, ['a']), lambda sha, specs: {s: 'flaky' if sha == P[7] else 'passed' for s in specs},
                           cache=[(P[7], 'a', 'failed'), (P[7], 'a', 'passed')])
        self.assertEqual(state['specs']['a']['status'], 'flaky')

    def test_no_answer_is_infrastructure(self):
        state = bisect.run(bisect.initial_state(P, 0, ['a']), lambda sha, specs: None)
        self.assertEqual(state['specs']['a']['status'], 'infrastructure')

    def test_cache_saves_probes(self):
        asked = []
        cache = [(P[i], 'a', 'passed') for i in range(5)] + [(P[6], 'a', 'failed')]
        state = bisect.run(bisect.initial_state(P, 0, ['a']), self.oracle(5, asked), cache=cache)
        self.assertEqual((state['specs']['a']['culprit'], asked), (P[5], [P[5]]))

    def test_plan_round_spreads_probes(self):
        state = bisect.initial_state(P, 0, ['a'])
        state['specs']['a']['loKnown'] = True
        self.assertEqual([p['index'] for p in bisect.plan_round(state, 3)], [2, 4, 5])


class Revert(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.repo = Path(self.tmp.name)
        self.git('init', '-q', '-b', 'main')
        self.write('src/a.ts', 'a1\n')
        self.write('wrangler.jsonc', '{"name": "k", // c\n "migrations": [1]}\n')
        self.commit('base')

    def tearDown(self):
        self.tmp.cleanup()

    def git(self, *args):
        return subprocess.run(['git', '-C', str(self.repo), '-c', 'user.name=t', '-c', 'user.email=t@t', *args],
                              check=True, capture_output=True, text=True).stdout.strip()

    def write(self, rel, text):
        (self.repo / rel).parent.mkdir(parents=True, exist_ok=True)
        (self.repo / rel).write_text(text)

    def commit(self, message):
        self.git('add', '-A')
        self.git('commit', '-qm', message)
        return self.git('rev-parse', 'HEAD')

    def merge(self, branch, files, title):
        self.git('checkout', '-q', '-b', branch)
        for rel, text in files.items():
            self.write(rel, text)
        self.commit(title)
        self.git('checkout', '-q', 'main')
        self.git('merge', '-q', '--no-ff', '-m', 'Merge pull request #1 from ' + branch, branch)
        return self.git('rev-parse', 'HEAD')

    CFG = {'revert': {'neverAuto': [{'glob': '**/migrations/**', 'reason': 'migration'},
                                    {'glob': '**/wrangler.jsonc#migrations', 'reason': 'DO migration'}],
                      'confirmOnly': [{'glob': 'src/auth/**', 'reason': 'deep review'}]}}

    def test_exact_revert_tree_equals_git_revert(self):
        culprit = self.merge('f1', {'src/a.ts': 'a2\n'}, 'change a')
        self.write('src/b.ts', 'b\n')
        base = self.commit('later')
        plan = revert.plan(self.CFG, self.repo, culprit, base)
        self.git('revert', '--no-edit', '-m', '1', culprit)
        self.assertEqual((plan['action'], plan['rung']), ('revert', 'exact'))
        self.assertEqual(plan['tree'], self.git('rev-parse', 'HEAD^{tree}'))

    def test_conflict_names_the_set_rung(self):
        culprit = self.merge('f1', {'src/a.ts': 'a2\n'}, 'change a')
        self.write('src/a.ts', 'a3\n')
        base = self.commit('later edit of a')
        plan = revert.plan(self.CFG, self.repo, culprit, base)
        self.assertEqual((plan['rung'], plan['conflicts']), ('set', ['src/a.ts']))

    def test_never_auto_and_key_scoped_rules(self):
        culprit = self.merge('f1', {'db/migrations/1.sql': 'x\n'}, 'migration')
        self.assertEqual(revert.plan(self.CFG, self.repo, culprit, culprit)['code'], 'never-auto')
        culprit = self.merge('f2', {'wrangler.jsonc': '{"name": "k2", // c\n "migrations": [1]}\n'}, 'rename only')
        self.assertEqual(revert.plan(self.CFG, self.repo, culprit, culprit)['action'], 'revert')
        culprit = self.merge('f3', {'wrangler.jsonc': '{"name": "k2", "migrations": [1, 2]}\n'}, 'add migration')
        self.assertEqual(revert.plan(self.CFG, self.repo, culprit, culprit)['code'], 'never-auto')

    @unittest.skipIf(sys.version_info < (3, 11), 'no standard TOML parser')
    def test_protected_keys_compare_only_matching_entries(self):
        path = 'wrangler.toml'
        before = ('[env.dev]\nname = "worker"\n[[env.prod.migrations]]\ntag = "v1"\n'
                  '[[d1_databases]]\nmigrations_dir = "one"\n[[d1_databases]]\nmigrations_dir = "two"\n')
        self.write(path, before)
        self.commit('set up migrations')
        self.write(path, before.replace('worker', 'renamed').replace('two', 'three'))
        sha = self.commit('change only one migration setting')
        keys = ['env.*.migrations', 'env.prod.migrations', 'd1_databases.migrations_dir']
        self.assertEqual(revert.changed_keys(self.repo, sha, path, keys), ['d1_databases.migrations_dir'])

    def test_protected_json_keys_distinguish_environments_and_removed_entries(self):
        path = 'wrangler.jsonc'
        self.write(path, '{"env":{"dev":{"migrations":[1]}}}')
        self.commit('set up migrations')
        self.write(path, '{"env":{"prod":{"migrations":[1]}}}')
        sha = self.commit('move migrations')
        keys = ['env.*.migrations', 'env.dev.migrations', 'env.test.migrations']
        self.assertEqual(revert.changed_keys(self.repo, sha, path, keys), keys[:2])

    def test_protected_unreadable_toml_is_held(self):
        sha = self.merge('broken', {'wrangler.toml': 'migrations = ['}, 'incomplete config')
        policy = {'revert': {'neverAuto': [{'glob': 'wrangler.toml#env.*.migrations', 'reason': 'migration'}]}}
        self.assertEqual(revert.plan(policy, self.repo, sha, sha)['action'], 'escalate')

    def test_confirm_only_and_shape(self):
        culprit = self.merge('f1', {'src/auth/x.ts': 'x\n'}, 'auth')
        plan = revert.plan(self.CFG, self.repo, culprit, culprit)
        self.assertTrue(plan['confirm'])
        self.write('src/c.ts', 'c\n')
        single = self.commit('direct push')
        merges = dict(self.CFG, repo={'merge': 'merge-commit'})
        self.assertEqual(revert.plan(merges, self.repo, single, single)['code'], 'not-a-merge')
        undo = self.merge('ci-kit/revert-abcdef12', {'src/c.ts': 'c2\n'}, 'Revert x')
        self.assertEqual(revert.plan(self.CFG, self.repo, undo, undo)['code'], 'revert-of-revert')

    def test_a_squash_landing_is_reverted_when_the_repo_squashes(self):
        # Heavy's main is squash-merged; a one-parent landing was never reverted.
        squash = dict(self.CFG, repo={'merge': 'squash'})
        self.write('src/c.ts', 'c\n')
        single = self.commit('feat: c (#7)')
        self.write('src/d.ts', 'd\n')
        tip = self.commit('feat: d (#8)')
        plan = revert.plan(squash, self.repo, single, tip)
        self.assertEqual((plan['action'], plan['rung']), ('revert', 'exact'))
        files = revert.git(self.repo, 'ls-tree', '--name-only', '-r', plan['tree'], 'src').stdout.split()
        self.assertEqual(('src/c.ts' in files, 'src/d.ts' in files), (False, True))
        self.write('src/c.ts', '')
        undo = self.commit('revert: #7 (red batch x) (#9)')
        self.assertEqual(revert.plan(squash, self.repo, undo, undo)['code'], 'revert-of-revert')


if __name__ == '__main__':
    unittest.main()


class Window(unittest.TestCase):
    from engine import batch as _batch
    C = ['c%d' % i + '0' * 38 for i in range(10)]  # newest first: C[0] is the tip

    def w(self, verdicts):
        return self._batch.window(self.C, verdicts)

    def test_after_a_green_batch(self):
        out = self.w([{'tip': self.C[3], 'verdict': 'green', 'completedAt': '1'}])
        self.assertEqual((out['base'], out['landings']), (self.C[3], 3))

    def test_a_red_window_reaches_back_to_green(self):
        out = self.w([{'tip': self.C[2], 'verdict': 'red', 'completedAt': '2'}, {'tip': self.C[6], 'verdict': 'flaky', 'completedAt': '1'}])
        self.assertEqual((out['base'], out['landings'], out['last']), (self.C[6], 6, self.C[2]))

    def test_infra_is_not_a_base(self):
        out = self.w([{'tip': self.C[2], 'verdict': 'infrastructure', 'completedAt': '2'}])
        self.assertEqual(out['base'], self.C[-1])
