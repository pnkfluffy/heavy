"""config/system.json (router/system_config.py): the closed schema, the keys it owns in routing.json and site.json,
and the readers that take them from it."""
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'router'))
import fleet_config
import site_config
import system_config

CONFIG = ROOT / 'config'
EXAMPLE = json.loads((CONFIG / 'system.example.json').read_text())
PAIRS = [(CONFIG / 'routing.example.json', CONFIG / 'site.example.json')]
if (CONFIG / 'system.json').is_file():
    PAIRS.append((CONFIG / 'routing.json', CONFIG / 'site.json'))
RETIRED_MACHINE_KEYS = {'ssh_host', 'cores', 'base_dir', 'disk_floor_gb'}


def write(folder, name, data):
    path = Path(folder) / name
    path.write_text(json.dumps(data))
    return str(path)


class Schema(unittest.TestCase):
    def test_committed_system_files_are_valid(self):
        for path in (CONFIG / 'system.example.json', CONFIG / 'system.json'):
            if path.is_file():
                self.assertEqual(system_config.check(json.loads(path.read_text())), [], path.name)

    def test_every_object_refuses_an_unknown_key(self):
        cases = {
            '/: unknown key "workshop"': dict(EXAMPLE, workshop={}),
            '/hosts/mini1: unknown key "roles"': dict(EXAMPLE, hosts=dict(EXAMPLE['hosts'], mini1=dict(
                EXAMPLE['hosts']['mini1'], roles=['compute']))),
            '/projects/app: unknown key "resources"': dict(EXAMPLE, projects={'app': dict(
                EXAMPLE['projects']['app'], resources={})}),
            '/plugs/demo: unknown key "funding"': dict(EXAMPLE, plugs={'demo': {
                'enabled': True, 'paid': False, 'funding': []}}),
            '/sync: unknown key "method"': dict(EXAMPLE, sync={'seed_marker_unsigned': 'commit', 'method': 'rsync'}),
        }
        for message, data in cases.items():
            with self.subTest(message):
                self.assertIn(message, system_config.check(data))

    def test_values_are_checked(self):
        cases = {
            '/hosts/mini1/cores: matches none of its allowed forms': ('hosts', 'mini1', 'cores', 'many'),
            '/sync/seed_marker_unsigned: must be one of "commit", "refuse"': ('sync', 'seed_marker_unsigned', 'yes'),
            '/agent_work/ci_lanes/0: must be one of "gate", "batch", "release", "hotfix", "revert"': (
                'agent_work', 'ci_lanes', ['work']),
            '/control_plane/cpu_weight: must be at least 1': ('control_plane', 'cpu_weight', 0),
        }
        for message, (*path, value) in cases.items():
            data = json.loads(json.dumps(EXAMPLE))
            node = data
            for part in path[:-1]:
                node = node[part]
            node[path[-1]] = value
            with self.subTest(message):
                self.assertIn(message, system_config.check(data))

    def test_a_paid_plug_needs_a_cap(self):
        data = dict(EXAMPLE, plugs={'demo': {'enabled': True, 'paid': True}})
        self.assertEqual(system_config.check(data), ['/plugs/demo: paid true needs max_running'])

    def test_the_schema_uses_only_keywords_the_checker_knows(self):
        schema = json.loads(Path(system_config.SCHEMA).read_text())
        self.assertEqual(system_config.errors(EXAMPLE, schema), [])
        with self.assertRaisesRegex(system_config.Invalid, 'unsupported keywords maxItems'):
            system_config.errors([], {'type': 'array', 'maxItems': 1})

    def test_load_refuses_a_repeated_key_and_names_the_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'system.json'
            path.write_text('{"version": 1, "version": 1}')
            with self.assertRaisesRegex(system_config.Invalid, 'system.json: not valid JSON: repeated key "version"'):
                system_config.load(str(path))


class Ownership(unittest.TestCase):
    def test_committed_routing_and_site_files_set_no_key_of_their_system_file(self):
        for routing, site in PAIRS:
            system = system_config.load(system_config.sibling(str(routing)))
            raw_routing, raw_site = json.loads(routing.read_text()), json.loads(site.read_text())
            self.assertEqual(system_config.overlaps(raw_routing, system_config.routing_leaves(system, raw_routing)), [],
                             routing.name)
            self.assertEqual(system_config.overlaps(raw_site, system_config.site_leaves(system)), [], site.name)

    def test_the_retired_keys_come_only_from_the_system_file(self):
        for routing, site in PAIRS:
            system = system_config.load(system_config.sibling(str(routing)))
            raw_routing, raw_site = json.loads(routing.read_text()), json.loads(site.read_text())
            self.assertNotIn('agent_home', raw_site['hosts'], site.name)
            self.assertEqual(site_config.load(str(site))['hosts']['agent_home'], system['primary']['host'], site.name)
            machines = system_config.read_routing(str(routing))['machines']
            for name, host in system['hosts'].items():
                with self.subTest(file=routing.name, machine=name):
                    self.assertEqual(set(raw_routing['machines'][name]) & RETIRED_MACHINE_KEYS, set())
                    self.assertEqual((machines[name]['ssh_host'], machines[name]['cores'],
                                      machines[name]['disk_floor_gb'], machines[name].get('base_dir')),
                                     (host.get('ssh', name), host['cores'], host['disk_floor_gb'], host.get('base_dir')))

    def test_every_routing_machine_is_a_system_host(self):
        for routing, _ in PAIRS:
            system = system_config.load(system_config.sibling(str(routing)))
            machines = {name for name in json.loads(routing.read_text())['machines'] if not name.startswith('_')}
            self.assertEqual(machines, set(system['hosts']), routing.name)

    def test_a_template_reads_the_system_template(self):
        self.assertEqual(system_config.sibling(str(CONFIG / 'site.example.json')), str(CONFIG / 'system.example.json'))
        site = site_config.load(str(CONFIG / 'site.example.json'))
        self.assertEqual(list(site_config.enrolled(site)), ['app'])
        self.assertEqual(site['hosts']['agent_home'], 'linux1')
        routing = system_config.read_routing(str(CONFIG / 'routing.example.json'))
        self.assertEqual(routing['machines']['linux1']['roles'], ['compute', 'generic', 'browser', 'docker'])
        self.assertEqual(routing['callers']['hosts']['linux1']['hostnames'], ['linux1'])


class Merge(unittest.TestCase):
    def folder(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        write(tmp.name, 'system.json', EXAMPLE)
        return tmp.name

    def test_a_file_without_a_system_file_beside_it_reads_as_written(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = write(tmp, 'routing.json', {'machines': {'a': {'cores': 2}}})
            self.assertEqual(system_config.read_routing(path), {'machines': {'a': {'cores': 2}}})

    def test_the_system_file_fills_what_the_routing_file_leaves_out(self):
        folder = self.folder()
        path = write(folder, 'routing.json', {'machines': {'mini1': {'backend': 'ssh'}},
                                               'callers': {'hosts': {'linux1': {'set': {}}}}, 'sync': {'method': 'x'}})
        routing = system_config.read_routing(path)
        self.assertEqual(routing['machines']['mini1'], {
            'backend': 'ssh', 'ssh_host': 'mini1.example.invalid', 'cores': 10, 'mem_gb': 16,
            'roles': ['compute', 'generic', 'browser'], 'disk_floor_gb': 30, 'platform': 'darwin',
            'base_dir': '/Users/ci/compute-router.noindex', 'tailscale_ip': '192.0.2.11'})
        self.assertEqual(sorted(routing['machines']), ['linux1', 'mini1', 'mini2', 'mini3'])
        self.assertEqual(routing['callers']['hosts']['linux1'], {'set': {}, 'hostnames': ['linux1']})
        self.assertEqual(routing['sync'], {'method': 'x', 'seed_marker_unsigned': 'refuse',
                                           **{key: routing['sync'][key] for key in system_config.NEVER_SYNC}})
        self.assertIn('.env', routing['sync']['never_sync_globs'])
        self.assertEqual(routing['agent_work'], EXAMPLE['agent_work'])
        self.assertEqual(routing['mini_alerts'], {'topic': 'ci-alerts'})

    def test_the_system_file_wins_over_a_key_it_owns(self):
        folder = self.folder()
        old = {'hosts': {'agent_home': 'old-home', 'minis': ['m']},
               'enrolled': {'old': {'github': 'o/old', 'repo_id': 9, 'branch': 'b'}}, 'pushers': ['old'],
               'outside_runners': {'plugs': {'demo': ['old-home']}, 'allow_paid': True, 'lease_id': 'x'}}
        site = site_config.load(write(folder, 'site.json', old))
        self.assertEqual(site['hosts'], {'agent_home': 'linux1', 'minis': ['m']})
        self.assertEqual(list(site['enrolled']), ['app'])
        self.assertEqual(site['pushers'], ['example'])
        self.assertEqual(site['outside_runners'], {'plugs': {}, 'allow_paid': False, 'lease_id': 'x'})
        routing = system_config.read_routing(write(folder, 'routing.json', {'machines': {'mini1': {'cores': 99}}}))
        self.assertEqual(routing['machines']['mini1']['cores'], 10)

    def test_a_site_file_takes_the_projects_plugs_and_seals(self):
        folder = self.folder()
        data = dict(EXAMPLE, plugs={'demo': {'enabled': True, 'paid': False}, 'off': {'enabled': False, 'paid': True,
                                                                                         'max_running': 1}},
                    kit_seals={'seals': {'a' * 64: 'b' * 64}, 'readerCode': {}})
        write(folder, 'system.json', data)
        site = site_config.load(write(folder, 'site.json', {'outside_runners': {'lease_id': 'x'}}))
        self.assertEqual(site['outside_runners'], {'lease_id': 'x', 'plugs': {'demo': ['linux1']}, 'allow_paid': False})
        self.assertEqual(site['enrolled']['app']['github'], 'example/app')
        self.assertEqual(site['kit_seals']['seals'], {'a' * 64: 'b' * 64})
        self.assertEqual(site['pushers'], ['example'])

    def test_an_edit_of_the_system_file_reaches_the_cached_site_settings(self):
        folder = self.folder()
        path = write(folder, 'site.json', {})
        self.assertEqual(site_config.load(path)['pushers'], ['example'])
        write(folder, 'system.json', dict(EXAMPLE, pushers=['someone-else']))
        os.utime(Path(folder) / 'system.json', ns=(1, 1))
        self.assertEqual(site_config.load(path)['pushers'], ['someone-else'])

    def test_replacing_settings_with_preserved_size_and_mtime_refreshes_both_readers(self):
        folder = self.folder()
        site = write(folder, 'site.json', {})
        path = Path(folder) / 'system.json'
        self.assertEqual(system_config.load(path)['pushers'], ['example'])
        self.assertEqual(site_config.load(site)['pushers'], ['example'])
        old = path.stat()
        updated = Path(write(folder, 'next.json', dict(EXAMPLE, pushers=['another'])))
        self.assertEqual(updated.stat().st_size, old.st_size)
        os.utime(updated, ns=(old.st_atime_ns, old.st_mtime_ns))
        updated.replace(path)
        for reader, file in ((system_config, path), (site_config, site)):
            with self.subTest(reader=reader.__name__):
                self.assertEqual(reader.load(file)['pushers'], ['another'])

    def test_an_invalid_system_file_stops_the_fleet_config(self):
        folder = self.folder()
        write(folder, 'system.json', dict(EXAMPLE, hosts={'mini1': {'cores': 1, 'mem_gb': 0}}))
        path = write(folder, 'routing.json', {})
        with mock.patch.object(fleet_config, 'routing_path', return_value=path), \
                self.assertRaisesRegex(fleet_config.ConfigError, '/hosts/mini1/mem_gb: matches none of its allowed forms'):
            fleet_config.load(site={'enrolled': {}})


class Deploy(unittest.TestCase):
    def test_the_primary_deploys_and_hosts_with_deploy_true_get_the_release(self):
        data = dict(EXAMPLE, hosts=dict(EXAMPLE['hosts'], mini2=dict(EXAMPLE['hosts']['mini2'], deploy=True)))
        self.assertEqual(system_config.deploy_hosts(data), {'controller': 'linux1', 'hosts': {
            'linux1': {'ssh': 'linux1.example.invalid', 'python': '/usr/bin/python3', 'hostnames': ['linux1']},
            'mini2': {'ssh': 'mini2.example.invalid', 'python': '/usr/bin/python3', 'hostnames': ['mini2']}}})

    def test_plug_limits(self):
        plug = {'enabled': True, 'paid': False, 'max_running': 3,
                'day_window': {'open_at': 1, 'close_under': 2, 'sample_max_age_s': 3}}
        self.assertEqual(system_config.plug_limits(dict(EXAMPLE, plugs={'demo': plug}), 'demo'), {
            'max_running': 3, 'day_starts': {'open_at': 1, 'close_under': 2, 'sample_max_age_s': 3}})
        self.assertIsNone(system_config.plug_limits(EXAMPLE, 'demo'))


if __name__ == '__main__':
    unittest.main()
