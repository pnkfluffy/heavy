"""The factory config boundary cannot be fooled: duplicate keys, a trailing newline, a path that leaves the tree and
a non-finite number are refused."""
import copy
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from engine import config
from engine.schemacheck import Checker
from engine.tree import FolderTree

DATA = Path(__file__).resolve().parent / 'data'
REPO = DATA.parents[2]
MINIMAL = DATA / 'minimal'
BASE = json.loads((MINIMAL / '.ci/factory.json').read_text())
PATH_ATTACKS = ('x\n/../../outside.json', 'x\n../y', '..', '../x', 'a/..', 'a/../../x', './../x', '/etc/passwd',
                'a\n', 'a\x00b', 'a\rb')


def corpus():
    """Every factory file in the repo that the schema accepts today."""
    files = [MINIMAL / '.ci/factory.json', REPO / '.ci/factory.json', REPO / 'examples/demo/.ci/factory.json']
    docs = [json.loads(path.read_text()) for path in files + sorted(DATA.glob('*.json')) if path.is_file()]
    return [doc for doc in docs if not config.check_schema(doc)]


def strings(node):
    if isinstance(node, str):
        yield node
    elif isinstance(node, dict):
        for key, value in node.items():
            yield key
            yield from strings(value)
    elif isinstance(node, list):
        for value in node:
            yield from strings(value)


def patterns(node):
    if isinstance(node, dict):
        if isinstance(node.get('pattern'), str):
            yield node['pattern']
        for value in node.values():
            yield from patterns(value)
    elif isinstance(node, list):
        for value in node:
            yield from patterns(value)


class Fixture(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / 'tree'
        shutil.copytree(MINIMAL, self.root)
        self.tree = FolderTree(self.root)

    def tearDown(self):
        self.tmp.cleanup()

    def problems(self, mutate):
        data = copy.deepcopy(BASE)
        mutate(data)
        return config.validate(self.tree, 'minimal', text=json.dumps(data))[1]


class DuplicateKeys(Fixture):
    def test_a_repeated_key_is_refused_wherever_it_is(self):
        text = json.dumps(BASE)
        for old, new in (('"id": "lint", "run": ["npm", "run", "lint"]',
                          '"id": "lint", "run": ["npm", "run", "lint"], "run": ["true"]'),
                         ('"version": 2', '"version": 2, "version": 2'),
                         ('"project": "minimal"', '"project": "other", "project": "minimal"')):
            self.assertIn(old, text)
            with self.subTest(new=new):
                cfg, problems = config.validate(self.tree, 'minimal', text=text.replace(old, new, 1))
                self.assertIsNone(cfg)
                self.assertEqual([p['code'] for p in problems], ['E-JSON'])
                self.assertIn('repeated key', problems[0]['message'])


class TrailingNewline(Fixture):
    def test_no_pattern_field_takes_a_trailing_newline(self):
        def twin(data):
            data['gate']['checks'].append(dict(data['gate']['checks'][0], id='typecheck\n', seconds=1))

        for name, mutate in (
                ('project', lambda d: d.update(project='minimal\n')),
                ('gate check id twin', twin),
                ('toolchain.python', lambda d: d.update(toolchain=dict(d.get('toolchain', {}), python='/usr/bin/python3\n'))),
                ('test adapter name', lambda d: d['tests'].update({'vitest\n': d['tests']['vitest']})),
                ('env name', lambda d: d['gate']['checks'][0].update(env={'FOO\n': 'x'})),
                ('generated id', lambda d: d.update(generated=[{'id': 'g\n', 'outputs': ['a'], 'generator': ['true']}])),
                ('lifecycle id', lambda d: d.update(lifecycle={'trigger': {'paths': ['x']}, 'suites': [
                    {'id': 's\n', 'run': ['true'], 'timeoutSeconds': 1, 'cpus': 1}]}))):
            with self.subTest(name):
                problems = self.problems(mutate)
                self.assertEqual({p['code'] for p in problems}, {'E-SCHEMA'}, problems)
                self.assertIn('does not match', problems[0]['message'])

    def test_dollar_is_the_end_of_the_string(self):
        checker = Checker({'type': 'string', 'pattern': '^a$'})
        self.assertEqual(checker.errors('a'), [])
        self.assertNotEqual(checker.errors('a\n'), [])
        self.assertEqual(Checker({'pattern': r'^a\$$'}).errors('a$'), [])
        self.assertEqual(Checker({'pattern': '^[$]$'}).errors('$'), [])
        self.assertNotEqual(Checker({'pattern': '^[$]$'}).errors('$\n'), [])

    def test_every_schema_pattern_matches_like_ecmascript(self):
        """JSON Schema patterns are ECMA-262 regexes: the checker agrees with node on every pattern and probe."""
        node = shutil.which('node')
        self.assertIsNotNone(node, 'the gate runs node; this oracle needs it')
        texts = set(PATH_ATTACKS)
        for doc in corpus():
            texts.update(strings(doc))
        probes = sorted({p for t in texts for p in (t, t + '\n', '\n' + t, t + '\r')})
        regexes = sorted(set(patterns(config.SCHEMA)))
        script = ('const [ps, ss] = JSON.parse(require("fs").readFileSync(0, "utf8"));'
                  'process.stdout.write(JSON.stringify(ps.map(p => { const r = new RegExp(p, "u");'
                  ' return ss.map(s => r.test(s)); })));')
        result = subprocess.run([node, '-e', script], input=json.dumps([regexes, probes]), capture_output=True,
                                text=True, check=True)
        checker = Checker(config.SCHEMA)
        wrong = [(p, s, js) for p, row in zip(regexes, json.loads(result.stdout)) for s, js in zip(probes, row)
                 if bool(checker.regex(p).search(s)) != js]
        self.assertEqual(wrong[:5], [])
        self.assertGreater(len(regexes) * len(probes), 1000)


class PathsStayInTheTree(Fixture):
    def test_path_fields_refuse_every_way_out(self):
        for field in (('flakes', 'quarantineFile'), ('toolchain', 'installKey')):
            for value in PATH_ATTACKS:
                with self.subTest(field=field, value=value):
                    def mutate(d):
                        section = d.setdefault(field[0], {})
                        section[field[1]] = [value] if field[1] == 'installKey' else value
                    self.assertIn('E-SCHEMA', {p['code'] for p in self.problems(mutate)})

    def test_a_path_the_schema_accepts_is_one_the_tree_reads(self):
        path = Checker(config.SCHEMA).resolve('#/$defs/path')
        checker = Checker(config.SCHEMA)
        root = os.path.realpath(self.root)
        for value in PATH_ATTACKS + ('.ci/quarantine.json', '-rf', 'a//b', '..x', 'x..', 'a/.../b'):
            with self.subTest(value=value):
                if checker.errors(value, path):
                    continue
                self.tree.exists(value)
                self.assertTrue(os.path.normpath(os.path.join(root, value)).startswith(root + os.sep))


class FiniteNumbers(Fixture):
    def test_infinity_and_nan_are_not_numbers(self):
        text = json.dumps(dict(BASE, gate=dict(BASE['gate'], related={'maxDistance': 1, 'budgetSeconds': 1})))
        for constant in ('Infinity', '-Infinity', 'NaN'):
            with self.subTest(constant):
                cfg, problems = config.validate(self.tree, 'minimal',
                                                text=text.replace('"budgetSeconds": 1}', '"budgetSeconds": %s}' % constant))
                self.assertIsNone(cfg)
                self.assertIn(problems[0]['code'], ('E-JSON', 'E-SCHEMA'))


if __name__ == '__main__':
    unittest.main()
