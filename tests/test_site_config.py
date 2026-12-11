"""Site settings (router/site_config.py): config/site.json and its template config/site.example.json."""
import json
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'router'))
import site_config  # noqa: E402
import system_config

SITE_FILE = ROOT / 'config' / 'site.json'
if not SITE_FILE.is_file():          # a checkout with the template only
    SITE_FILE = ROOT / 'config' / 'site.example.json'
SITE = system_config.read_site(str(SITE_FILE))
EXAMPLE = system_config.read_site(str(ROOT / 'config' / 'site.example.json'))


def leaves(node, prefix=''):
    out = {}
    for name, value in node.items():
        if name.startswith('_'):
            continue
        if isinstance(value, dict) and value and prefix + name not in site_config.TABLES:
            out.update(leaves(value, prefix + name + '.'))
        else:
            out[prefix + name] = value
    return out


def without_rows(data):
    """The settings without the enrollment rows and the name table (their keys are the site's own)."""
    return {key: value for key, value in data.items() if key not in ('enrolled', 'names')}


def closed(data):
    """The settings with outside_runners.plugs as one leaf: its keys are plug names, not settings."""
    return dict(data, outside_runners=dict(data['outside_runners'], plugs={}))


class Template(unittest.TestCase):
    def test_same_keys(self):
        self.assertEqual(site_config.keys(closed(without_rows(SITE))), site_config.keys(closed(without_rows(EXAMPLE))))
        for data in (SITE, EXAMPLE):
            self.assertTrue(site_config.enrolled(data))

    def test_queue_feed_startup_settings(self):
        for data in (SITE, EXAMPLE):
            self.assertTrue(data['paths'].get('watcher_live'), 'paths.watcher_live')
            self.assertIn('legacy_caller', data['hosts'])

    def test_job_477_keys(self):
        """The local agent's folder and the runner pool's names left heavy's code for site keys."""
        for data in (SITE, EXAMPLE):
            self.assertIsInstance(data['paths']['local_agent'], str)
            self.assertFalse(data['paths']['local_agent'].startswith('/'))
            for key in ('large_label', 'state_dir', 'toolchain_dir', 'container_label', 'container_prefix'):
                self.assertIsInstance(data['runner_pool'][key], str)
                self.assertFalse(data['runner_pool'][key].startswith('/'))
        self.assertEqual(EXAMPLE['paths']['local_agent'], '.local/share/ci-local-agent')
        self.assertEqual(EXAMPLE['runner_pool']['large_label'], 'runner-large')

    def test_same_types(self):
        site, example = leaves(closed(without_rows(SITE))), leaves(closed(without_rows(EXAMPLE)))
        nullable_roles = {'hosts.agent_home', 'hosts.legacy_caller', 'hosts.docker_watchdog',
                          'remote.legacy_caller'}
        for key in site:
            if key in nullable_roles:
                for data in (site, example):
                    self.assertIsInstance(data[key], (str, type(None)), key)
            else:
                self.assertIs(type(site[key]), type(example[key]), key)

    @unittest.skipIf(SITE == EXAMPLE, 'the site file is a copy of the template')
    def test_template_values_are_neutral(self):
        """No value of the site file appears in the template (deploy.state_guard and agent files keep shared names)."""
        shared = {'release-slo.jsonl', 'actions-agent/agent.mjs', 'watcher/launchd-watch.mjs', 'disk-policy.example.json'}
        # history_sync keeps the product defaults on this site (off, no repository); only state_files is its own.
        shared |= {value for key, value in leaves(EXAMPLE['history_sync'], 'history_sync.').items()
                   if key != 'history_sync.state_files' for value in (value if isinstance(value, list) else [value])
                   if isinstance(value, str)}
        site_values = set()
        for value in leaves(SITE).values():
            for item in value if isinstance(value, list) else [value]:
                if isinstance(item, str):
                    site_values.add(item)
        text = json.dumps(EXAMPLE)
        for value in sorted(site_values - shared):
            self.assertNotIn('"%s"' % value, text, value)

    def test_every_hosts_key_has_a_doc(self):
        hosts = EXAMPLE['hosts']
        self.assertEqual([key for key in hosts if not key.startswith('_') and not hosts.get('_doc_' + key)], [])

    def test_remote_copies_match(self):
        for data in (SITE, EXAMPLE):
            self.assertEqual(data['remote']['legacy_caller'], data['hosts']['legacy_caller'])
            self.assertEqual(data['remote']['e2e_db'], data['projects']['e2e_db'])


class Loader(unittest.TestCase):
    def test_env_file_first(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, 'site.json')
            Path(path).write_text(json.dumps({'hosts': {'agent_home': 'h1'}}))
            with mock.patch.dict(os.environ, {site_config.ENV: path}):
                self.assertEqual(site_config.source(), path)
                self.assertEqual(site_config.get('hosts.agent_home'), 'h1')

    def test_checkout_file(self):
        with mock.patch.dict(os.environ, {site_config.ENV: ''}):
            self.assertEqual(site_config.source(), str(SITE_FILE) if SITE_FILE.name == 'site.json'
                             else site_config.source())

    def test_an_edit_takes_effect_on_the_next_read(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, 'site.json')
            Path(path).write_text(json.dumps({'enrolled': {'a': 1, 'b': 2}}))
            with mock.patch.dict(os.environ, {site_config.ENV: path}):
                self.assertEqual(sorted(site_config.get('enrolled')), ['a', 'b'])
                Path(path).write_text(json.dumps({'enrolled': {'a': 1}}))
                self.assertEqual(sorted(site_config.get('enrolled')), ['a'])
                # Same size, different content: the new mtime alone must trigger the read.
                before = os.stat(path).st_mtime_ns
                Path(path).write_text(json.dumps({'enrolled': {'c': 1}}))
                os.utime(path, ns=(before + 10**9, before + 10**9))
                self.assertEqual(sorted(site_config.get('enrolled')), ['c'])
            site_config._CACHE.pop(path, None)

    def test_live_file_in_env_wins_over_the_release_and_home_is_never_read_without_it(self):
        with tempfile.TemporaryDirectory() as home:
            live = Path(home, '.config', 'compute', 'site.json')
            live.parent.mkdir(parents=True)
            live.write_text(json.dumps({'hosts': {'agent_home': 'live-host'}}))
            with mock.patch.object(site_config, 'REAL_HOME', home):
                with mock.patch.dict(os.environ, {site_config.ENV: ''}):
                    self.assertNotEqual(site_config.source(), str(live))
                    self.assertNotEqual(site_config.get('hosts.agent_home'), 'live-host')
                with mock.patch.dict(os.environ, {site_config.ENV: str(live)}):
                    self.assertEqual(site_config.get('hosts.agent_home'), 'live-host')
                    live.write_text(json.dumps({'hosts': {'agent_home': 'renamed-host'}}))
                    self.assertEqual(site_config.get('hosts.agent_home'), 'renamed-host')
            site_config._CACHE.pop(str(live), None)

    def test_missing_key_is_an_error(self):
        with self.assertRaises(KeyError):
            site_config.get('hosts.no_such_key')
        self.assertEqual(site_config.get('hosts.no_such_key', 'x'), 'x')

    def test_home_path(self):
        data = {'paths': {'a': 'rel/dir', 'b': '/abs/dir'}}
        self.assertEqual(site_config.home_path('paths.a', data=data), os.path.join(site_config.REAL_HOME, 'rel/dir'))
        self.assertEqual(site_config.home_path('paths.b', data=data), '/abs/dir')

    def test_template_fallback(self):
        """A tree with no site.json reads the template."""
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / 'router' / 'remote').mkdir(parents=True)
            (Path(tmp) / 'config').mkdir()
            module = Path(tmp) / 'router' / 'site_config.py'
            module.write_text((ROOT / 'router' / 'site_config.py').read_text())
            (Path(tmp) / 'router' / 'system_config.py').write_text((ROOT / 'router' / 'system_config.py').read_text())
            helper = 'router/remote/heavy_home.py'
            (Path(tmp) / helper).write_text((ROOT / helper).read_text())
            (Path(tmp) / 'config' / 'site.example.json').write_text(json.dumps(EXAMPLE))
            import importlib.util
            spec = importlib.util.spec_from_file_location('site_config_copy', module)
            copy = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(copy)
            with mock.patch.object(copy, 'REAL_HOME', tmp), mock.patch.dict(os.environ, {site_config.ENV: ''}):
                self.assertEqual(os.path.realpath(copy.source()),
                                 os.path.realpath(str(Path(tmp) / 'config' / 'site.example.json')))


class Runner(unittest.TestCase):
    def test_runner_has_site_values_embedded(self):
        import heavy
        with mock.patch.object(heavy, 'REMOTE_SCRIPT', str(ROOT / 'router' / 'remote' / 'cr_remote.py')):
            body = heavy.runner_body()
            version = heavy.runner_version()
        self.assertNotIn(heavy.RUNNER_SITE_MARK, body)
        line = next(line for line in body.splitlines() if line.startswith('SITE = {'))
        self.assertEqual(eval(line[len('SITE = '):]), site_config.remote_subset())
        self.assertIn('RUNNER_VERSION = "%s"' % version, body)

    def test_runner_mark_in_source(self):
        source = (ROOT / 'router' / 'remote' / 'cr_remote.py').read_text()
        import heavy
        self.assertEqual(source.count(heavy.RUNNER_SITE_MARK), 1)

    def test_local_runner_reads_site(self):
        sys.path.insert(0, str(ROOT / 'router' / 'remote'))
        import cr_remote
        self.assertEqual(cr_remote.SITE, site_config.remote_subset())


class NoSiteLiterals(unittest.TestCase):
    """The published code reads site values; it does not name them."""
    FILES = ('deploy.py', 'router/site_config.py', 'router/home_work.py', 'router/revert_priority.py',
             'router/unit_batch_admission.py', 'router/mini_watch.py', 'router/outside.py', 'router/outside_job.py',
             'router/placement.py', 'router/gate_capacity.py', 'router/runner_inventory.py')

    def test_no_site_values_in_code(self):
        import io
        import tokenize
        values = set()
        example = leaves(EXAMPLE)
        common = set(EXAMPLE['_export_keep_values'])     # values that are also plain words of the code
        for key, value in leaves(SITE).items():
            if (key.startswith('deploy.exclude') or key.startswith('deploy.state_guard') or example.get(key) == value
                    or key in common):
                continue
            if key.startswith('enrolled.') and key.endswith(('.branch', '.type', '.handback.adapter')):
                continue
            for item in value if isinstance(value, list) else [value]:
                if isinstance(item, str) and len(item) > 3:
                    values.add(item)
        for rel in self.FILES:
            if not (ROOT / rel).exists():
                continue        # the public export leaves the CloudVM modules out
            text = (ROOT / rel).read_text()
            for token in tokenize.generate_tokens(io.StringIO(text).readline):
                if token.type != tokenize.STRING:
                    continue
                for value in values:
                    self.assertFalse(re.search(r'\b%s\b' % re.escape(value), token.string), (rel, token.start, value))


if __name__ == '__main__':
    unittest.main()


class Enrollment(unittest.TestCase):
    """A project's whole site part is one row; every other registration value derives from it and the paths."""

    def data(self, **row):
        return dict(EXAMPLE, enrolled={'app': dict({'github': 'example/app', 'repo_id': 7, 'branch': 'main'}, **row)})

    def test_defaults_derive_from_the_site_paths(self):
        row = site_config.enrolled(self.data())['app']
        self.assertEqual(row['checkout'], os.path.join(site_config.home_path('pipeline.checkouts', EXAMPLE), 'app'))
        self.assertEqual(row['state'], os.path.join(site_config.home_path('pipeline.state_root', EXAMPLE), 'app'))
        self.assertEqual((row['gate'], row['type'], row['resources']), ('heavy', 'batch', {}))

    def test_a_project_type_is_batch_or_direct(self):
        self.assertEqual(site_config.enrolled(self.data(type='direct'))['app']['type'], 'direct')
        self.assertEqual(site_config.enrolled(self.data(type='batch'))['app']['type'], 'batch')

    @unittest.skipIf(SITE == EXAMPLE, 'the site file is a copy of the template')
    def test_this_site_types_every_project(self):
        from site_names import T
        rows = site_config.table('enrolled', data=SITE)
        self.assertEqual({name for name, row in rows.items() if 'type' not in row}, set())
        types = {name: row['type'] for name, row in site_config.enrolled(SITE).items()}
        self.assertEqual(types[T('{agent}')], 'direct')
        self.assertEqual({types[T('{app}')], types[T('{web}')]}, {'batch'})

    def test_gate_branches_are_the_only_other_branches_the_gate_serves(self):
        self.assertEqual(site_config.enrolled(self.data())['app']['gate_branches'], [])
        self.assertEqual(site_config.enrolled(self.data(gate_branches=['queue/x']))['app']['gate_branches'], ['queue/x'])
        for bad in ('queue/x', ['main'], ['x', 'x'], [''], [7]):
            with self.subTest(gate_branches=bad), self.assertRaisesRegex(ValueError, 'gate_branches'):
                site_config.enrolled(self.data(gate_branches=bad))

    def test_a_handback_is_kept_and_none_by_default(self):
        route = {'target': 'room', 'adapter': 'argv', 'argv': ['notify', '{text}'], 'reply': 'json-ok', 'timeout_s': 30}
        self.assertEqual(site_config.enrolled(self.data(handback=route))['app']['handback'], route)
        self.assertIsNone(site_config.enrolled(self.data())['app']['handback'])
        self.assertTrue(site_config.enrolled(EXAMPLE)['app']['handback']['target'])

    @unittest.skipIf(SITE == EXAMPLE, 'the site file is a copy of the template')
    def test_every_batch_project_of_this_site_has_a_handback(self):
        rows = site_config.enrolled(SITE)
        self.assertEqual(sorted(name for name, row in rows.items() if row['type'] == 'batch' and row['gate'] == 'heavy'
                                and not row['handback']), [])

    def test_a_verified_ref_is_kept_and_none_by_default(self):
        self.assertEqual(site_config.enrolled(self.data(verified='refs/heads/verified'))['app']['verified'],
                         'refs/heads/verified')
        self.assertIsNone(site_config.enrolled(self.data())['app']['verified'])
        branch = site_config.enrolled(self.data())['app']['branch']
        for bad in ('verified', 7, 'refs/tags/verified', 'refs/heads/' + branch):
            with self.subTest(verified=bad), self.assertRaisesRegex(ValueError, r'site enrolled\.app\.verified '):
                site_config.enrolled(self.data(verified=bad))
        with self.assertRaisesRegex(ValueError, r'site enrolled\.app\.verified '):
            site_config.enrolled(self.data(verified='refs/heads/queue/x', gate_branches=['queue/x']))

    def test_a_site_checkout_overrides_the_folder(self):
        self.assertEqual(site_config.enrolled(self.data(checkout='/srv/x'))['app']['checkout'], '/srv/x')

    def test_bad_rows_name_the_project_and_the_key(self):
        for row, key in (({'host': 'mini1'}, 'host'), ({'lane': 'gate'}, 'lane'), ({'stages': {}}, 'stages'),
                         ({'repo_id': '7'}, 'repo_id'), ({'repo_id': True}, 'repo_id'), ({'github': 'x'}, 'github'),
                         ({'gate': 'shadow'}, 'gate'), ({'type': 'merge'}, 'type'), ({'type': None}, 'type'), ({'resources': {'batch': {'hosts': ['mini1']}}}, 'resources'),
                         ({'resources': {'batch': {'priority': -1}}}, 'resources'),
                         ({'handback': 'chat'}, 'handback'), ({'handback': {'target': 'x', 'shell': 'sh'}}, 'handback'),
                         ({'handback': {'adapter': 'stdout'}}, r'handback\.target'),
                         ({'handback': {'target': 'x', 'adapter': 'argv'}}, r'handback\.argv'),
                         ({'handback': {'target': 'x', 'adapter': 'webhook', 'url': 'ftp://x'}}, r'handback\.url'),
                         ({'handback': {'target': 'x', 'timeout_s': 0}}, r'handback\.timeout_s')):
            with self.subTest(row=row):
                with self.assertRaisesRegex(ValueError, r'site enrolled\.app\.%s ' % key):
                    site_config.enrolled(self.data(**row))
        data = self.data()
        del data['enrolled']['app']['branch']
        with self.assertRaisesRegex(ValueError, r'site enrolled\.app\.branch is missing'):
            site_config.enrolled(data)

    def test_pushers_are_one_list(self):
        self.assertEqual(site_config.pushers(EXAMPLE), ['example'])
        with self.assertRaisesRegex(ValueError, 'pushers'):
            site_config.pushers(dict(EXAMPLE, pushers='example'))

    def test_the_gate_publisher_is_one_login(self):
        self.assertEqual(site_config.gate_publisher(EXAMPLE), 'example')
        for bad in ({}, {'gate_publisher': ''}, {'gate_publisher': ' example'}, {'gate_publisher': ['example']}):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, 'gate_publisher'):
                site_config.gate_publisher(dict({k: v for k, v in EXAMPLE.items() if k != 'gate_publisher'}, **bad))


class Names(unittest.TestCase):
    def test_cased_names_follow_their_lowercase_name_unless_listed(self):
        import site_names
        names = {'mini2': 'alpha', 'laptop': 'bravo', 'Laptop_brand': 'BraVo'}
        with mock.patch.object(site_names, 'table', return_value=names):
            self.assertEqual(site_names.T('{mini2} {Mini2} {MINI2} {Laptop_brand} {other} {Other} {OTHER} {mINI2}'),
                             'alpha Alpha ALPHA BraVo other Other OTHER mINI2')
            self.assertEqual(site_names.name('LAPTOP'), 'BRAVO')
            self.assertEqual(site_names.with_cases()['Laptop'], 'Bravo')
