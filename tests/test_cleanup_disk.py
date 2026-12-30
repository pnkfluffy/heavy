"""Copy cap and recent-use protections for CI storage ."""
from concurrent.futures import ThreadPoolExecutor
import json
import subprocess
import fcntl
import os
from pathlib import Path
import shutil
import sys
import tempfile
import time
import threading
import unittest
from unittest import mock
import contextlib
import io

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, 'router'))
import cleanup
import os as _os, sys as _sys  # noqa: E401
_sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__)))
import installed_runner  # noqa: E402
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


class LocalBackend:
    def __init__(self, base):
        self.base, self.name, self.host = base, 'test', ''
        self.runner_path = os.path.join(base, 'bin', 'cr_remote.py')
        self.cfg = {'machines': {'test': {'cleanup_wt_idle_cap_gib': 0}}}

    def ssh_base(self):
        return ['/bin/sh', '-c', 'exec /usr/bin/python3 -', 'sh']


class KnownSources(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        folder = stack.enter_context(tempfile.TemporaryDirectory())
        self.log = Path(folder, "jobs.log")
        self.cache = Path(folder, "known-sources.cache")
        stack.enter_context(mock.patch.multiple(cleanup.heavy, DATA=folder, LOG=self.log))

    def append(self, data):
        with self.log.open("ab") as stream:
            stream.write(data)

    def row(self, source):
        return json.dumps({"worktree": source}, ensure_ascii=False).encode("utf-8") + b"\n"

    def check_parity(self):
        expected = {}
        for line in self.log.read_bytes().split(b"\n")[:-1]:
            try:
                row = json.loads(line.decode("utf-8"))
            except ValueError:
                continue
            if isinstance(row, dict) and isinstance(row.get("worktree"), str) and row["worktree"]:
                source = row["worktree"]
                expected[cleanup.heavy.wt_name_for(source)] = source
        self.assertEqual(cleanup.known_sources(), expected)
        return expected

    def test_full_scan_parity_through_log_changes(self):
        self.assertEqual(cleanup.known_sources(), {})
        self.log.write_bytes(self.row("/first"))
        self.check_parity()
        self.check_parity()
        self.append(b'bad json\nnull\n{"worktree": 123}\n' + self.row("/second"))
        self.check_parity()
        row = self.row("/worktree-é")
        split = row.index("é".encode("utf-8")) + 1
        self.append(row[:split])
        self.check_parity()
        self.append(row[split:-1])
        self.check_parity()
        self.append(b"\n")
        self.check_parity()
        old_size = self.log.stat().st_size
        self.log.rename(self.log.with_suffix(".old"))
        self.log.write_bytes(self.row("/rotated") * 20)
        self.assertGreater(self.log.stat().st_size, old_size)
        self.check_parity()
        self.log.write_bytes(self.row("/truncated"))
        self.check_parity()
        self.log.unlink()
        self.assertEqual(cleanup.known_sources(), {})

    def test_invalid_cache_rebuilds(self):
        self.log.write_bytes(self.row("/first"))
        expected = self.check_parity()
        valid = json.loads(self.cache.read_text())
        invalid = [b"{", b"[]", b"\xff"]
        for changes in ({"version": 0}, {"stamp": [valid["stamp"][0] + 1] + valid["stamp"][1:]}, {"offset": -1},
                        {"offset": 1}, {"offset": True}, {"map": {"invalid": []}}):
            invalid.append(json.dumps({**valid, **changes}).encode())
        for data in invalid:
            with self.subTest(data=data):
                self.cache.write_bytes(data)
                self.check_parity()
                self.assertEqual(json.loads(self.cache.read_text())["map"], expected)

    def test_failed_cache_replace_preserves_previous_cache(self):
        self.log.write_bytes(self.row("/first"))
        self.check_parity()
        saved = self.cache.read_bytes()
        self.append(self.row("/second"))
        with mock.patch.object(cleanup.os, "replace", side_effect=PermissionError):
            self.check_parity()
            self.assertEqual(self.cache.read_bytes(), saved)
            self.assertEqual(set(self.cache.parent.iterdir()), {self.log, self.cache})
        self.check_parity()

    def test_concurrent_cache_rebuilds(self):
        self.log.write_bytes(self.row("/first"))
        replace = os.replace
        ready = threading.Barrier(2, timeout=5)

        def replace_together(source, destination):
            ready.wait()
            replace(source, destination)

        with ThreadPoolExecutor(max_workers=2) as executor:
            with mock.patch.object(cleanup.os, "replace", side_effect=replace_together):
                results = list(executor.map(lambda _: cleanup.known_sources(), range(2)))
        expected = self.check_parity()
        self.assertEqual(results, [expected, expected])
        self.assertEqual(json.loads(self.cache.read_text())["map"], expected)
        self.assertEqual(set(self.cache.parent.iterdir()), {self.log, self.cache})


class CopyCap(unittest.TestCase):
    def setUp(self):
        self.base = tempfile.mkdtemp()
        for name in ('bin', 'wt', 'tmp', 'running', 'owners'):
            os.makedirs(os.path.join(self.base, name))
        installed_runner.install(os.path.join(self.base, 'bin', 'cr_remote.py'))
        patch = mock.patch.object(cleanup, 'LOG', os.path.join(self.base, 'cleanup.log'))
        patch.start()
        self.addCleanup(patch.stop)

    def tearDown(self):
        shutil.rmtree(self.base)

    def test_failed_copy_log_identifies_attempted_hosts_only(self):
        log = Path(self.base) / "fixture.log"
        row = dict(exit=98, warning="sync failed before execution", job="20261221010203-bbbb",
                   ts="2026-12-21T01:02:03+00:00", worktree="/work/cand", host="last",
                   sync_failed=[{"host": "first"}, {"host": "last"}])
        rows = [row, dict(row, host="missing", warning="copy-in source disappeared before execution",
                          worktree="/work/partial"), dict(row, finished_at=1, worktree="/work/done"), dict(row, exit=0, worktree="/work/pass"),
                dict(row, ts="2026-12-21", worktree="/work/noclock"), dict(row, job="../bad", worktree="/work/other")]
        log.write_text("sync failed before execution\n" + "\n".join(map(json.dumps, rows)))
        matches = cleanup.failed_copy_inputs(str(log))
        self.assertEqual(set(matches), {"first", "last", "missing"})
        self.assertEqual(list(matches["missing"]), [cleanup.heavy.wt_name_for("/work/partial")])
        self.assertEqual(matches["first"], matches["last"])
        self.assertEqual(list(matches["first"]), [cleanup.heavy.wt_name_for("/work/cand")])

    def test_hourly_target_is_independent_of_each_mini_admission_floor(self):
        # The public example does not configure storage budgets or hourly cleanup.
        floors = {"small": 12, "large": 30}
        cfg = {
            "machines": {host: {"platform": "darwin", "disk_floor_gb": floor, "storage_budget": {"warm_gib": 10}}
                         for host, floor in floors.items()},
            "cleanup": {"nm_cap_gb": 8, "mac_router_storage": {"target_free_gb": 30, "trash_h": 1}},
        }
        self.check_hourly_targets(cfg, floors.items())

    def check_hourly_targets(self, cfg, floors):
        for host, floor in floors:
            with self.subTest(host=host):
                self.assertEqual(cleanup.heavy.internal_disk_floor(host, cfg), floor)
                sample = {"ok": True, "home_free_gb": 23 * 1e9 / 2**30}
                with mock.patch.object(cleanup.heavy, "mini_disk_state", return_value=sample):
                    ok, _ = cleanup.heavy.disk_gate(host, cfg, need=5, reservations=False)
                    self.assertEqual(ok, floor == 12)
                request = self.hourly_request(host, cfg)
                self.assertAlmostEqual(request["min_free_gb"], max(30, floor * 2**30 / 1e9))
                self.assertEqual(request["busy"], ["waiting"])
                self.assertEqual(request["nm_cap_gb"], 8)
                self.assertTrue(request["mac_maintenance"])
                self.assertEqual(request["trim_below_gb"], 30)

    def test_slack_trim_config_and_public_default_off(self):
        host = "mini-docker"
        cfg = {
            "machines": {host: {"platform": "darwin", "roles": ["docker"], "storage_budget": {"warm_gib": 10}}},
            "cleanup": {"nm_cap_gb": 8, "mac_router_storage": {"target_free_gb": 30, "trash_h": 1}},
        }
        example = cleanup.heavy.site_config.load(os.path.join(ROOT, "config", "site.example.json"))
        enabled = dict(example, docker_cleanup={"trim_slack_gb": 5})
        with mock.patch.object(cleanup.heavy.site_config, "load", return_value=enabled):
            self.assertEqual(self.hourly_request(host, cfg).get("trim_slack_gb"), 5.0)
        omitted = {k: v for k, v in example.items() if k != "docker_cleanup"}
        for settings in (example, omitted):
            with mock.patch.object(cleanup.heavy.site_config, "load", return_value=settings):
                self.assertNotIn("trim_slack_gb", self.hourly_request(host, cfg))

    def hourly_request(self, host, cfg):
        backend = mock.Mock(base="/router", host=host, runner_path="/router/bin/cr_remote.py")
        backend._ssh.return_value = mock.Mock(returncode=0)
        backend.ssh_base.return_value = ["ssh"]
        backend.remote_command.return_value = "cleanup"
        with mock.patch.object(cleanup, "release_lane_held", return_value=False), \
             mock.patch.object(cleanup.heavy, "backend_for", return_value=backend), \
             mock.patch.object(cleanup.heavy, "caller_name", return_value=T('{linux1}')), \
             mock.patch.object(cleanup, "remote_names", return_value={}), \
             mock.patch.object(cleanup, "extra_pass", return_value={}), \
             mock.patch.object(cleanup.subprocess, "run", return_value=mock.Mock(stdout='{}')) as run:
            cleanup.clean_host(host, cfg, True, {}, {"waiting"}, cfg["cleanup"], restricted=True)
        return json.loads(run.call_args.kwargs["input"])


    def age_tree(self, path, seconds):
        when = time.time() - seconds
        for directory, dirs, files in os.walk(path, topdown=False):
            for name in files:
                os.utime(os.path.join(directory, name), (when, when))
            os.utime(directory, (when, when))

    def copy(self, name, seconds):
        p = os.path.join(self.base, 'wt', name)
        os.makedirs(os.path.join(p, '.heavy'))
        with open(os.path.join(p, 'payload'), 'wb') as f:
            f.write(b'x' * 8192)
        with open(os.path.join(p, '.heavy', 'source'), 'w') as f:
            f.write('/source/' + name)
        marker = os.path.join(p, '.heavy', 'last_used')
        with open(marker, 'w') as f:
            f.write('1')
        when = time.time() - seconds
        self.age_tree(p, seconds)
        return p

    def test_cap_evicts_oldest_and_keeps_recent_and_busy(self):
        self.copy('old', 7200)
        self.copy('recent', 600)
        self.copy('busy', 7200)
        result = cleanup.extra_pass(LocalBackend(self.base), False, {'busy'},
            {'wt_idle_h': 24, 'wt_min_idle_s': 1800, 'nm_cap_gb': 8}, set())
        self.assertEqual([row['name'] for row in result['deleted']], ['old'], result)
        self.assertTrue(os.path.isdir(os.path.join(self.base, 'wt', 'recent')))
        self.assertTrue(os.path.isdir(os.path.join(self.base, 'wt', 'busy')))

    def test_old_caller_cannot_disable_thirty_minute_freshness(self):
        from remote import cr_remote
        path = self.copy('recent-old-client', 600)
        with mock.patch.object(cr_remote, 'BASE', self.base):
            with self.assertRaisesRegex(RuntimeError, 'recently used'):
                cr_remote.rm_tree(path, min_idle_s=0)
        request = {'dry': False, 'gone': ['recent-old-client'], 'idle_h': 0,
                   'wt_min_idle_s': 0, 'min_free_gb': 1000000,
                   'reap_e2e': False, 'reap_orphans': False, 'reap_job_roots': False,
                   'reap_job_temp': False,
                   'reap_docker_stale': False, 'reap_nmcache': False, 'purge_trash': False}
        result = subprocess.run([sys.executable, os.path.join(self.base, 'bin', 'cr_remote.py'), 'cleanup'],
                                input=json.dumps(request), capture_output=True, text=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)['deleted'], [])
        self.assertTrue(os.path.isdir(path))

    def copy_passes(self):
        request = {'dry': False, 'idle_h': 0, 'wt_min_idle_s': 1800, 'min_free_gb': 1000000,
                   'reap_e2e': False, 'reap_orphans': False, 'reap_job_roots': False,
                   'reap_job_temp': False,
                   'reap_docker_stale': False, 'reap_nmcache': False, 'purge_trash': False}
        result = subprocess.run([sys.executable, os.path.join(self.base, 'bin', 'cr_remote.py'), 'cleanup'],
                                input=json.dumps(request), capture_output=True, text=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr)
        yield json.loads(result.stdout.strip().splitlines()[-1])
        opts = {'wt_idle_h': 0, 'wt_min_idle_s': 1800, 'nm_cap_gb': 8}
        backend = LocalBackend(self.base)
        yield cleanup.extra_pass(backend, False, set(), opts, set())

    def test_unknown_wt_folder_is_reported_and_retained_at_any_age(self):
        from remote import cr_remote
        name = 'workspace-scratch'
        path = os.path.join(self.base, 'wt', name)
        os.makedirs(os.path.join(path, 'nested'))
        with open(os.path.join(path, 'nested', 'recent.txt'), 'w') as f:
            f.write('job scratch data')
        when = time.time() - 600
        os.utime(os.path.join(path, 'nested', 'recent.txt'), (when, when))
        for age in (60, 90000):
            with self.subTest(age=age):
                when = time.time() - age
                os.utime(path, (when, when))
                for result in self.copy_passes():
                    self.assertEqual(result['deleted'], [], result)
                    unknown = [row['name'] if isinstance(row, dict) else row for row in result['kept_unknown']]
                    self.assertIn(name, unknown)
                with mock.patch.object(cr_remote, 'BASE', self.base):
                    with self.assertRaisesRegex(RuntimeError, 'unknown wt folder'):
                        cr_remote.rm_tree(path)
                self.assertTrue(os.path.isdir(path))

    def test_copy_with_recent_nested_file_is_not_idle(self):
        from remote import cr_remote
        path = self.copy('nested-change', 18000)
        os.makedirs(os.path.join(path, 'nested'))
        changed = os.path.join(path, 'nested', 'recent.txt')
        with open(changed, 'w') as f:
            f.write('job output')
        self.age_tree(path, 18000)
        when = time.time() - 600
        os.utime(changed, (when, when))
        for result in self.copy_passes():
            self.assertEqual(result['deleted'], [], result)
        with mock.patch.object(cr_remote, 'BASE', self.base):
            with self.assertRaisesRegex(RuntimeError, 'recently used'):
                cr_remote.rm_tree(path, min_idle_s=1800)
        self.assertTrue(os.path.isdir(path))

    def test_copy_with_untracked_live_process_is_not_idle(self):
        from remote import cr_remote
        path = self.copy('untracked-live', 90000)
        process = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(120)'], cwd=path)
        try:
            self.assertEqual(os.listdir(os.path.join(self.base, 'running')), [])
            self.assertEqual(os.listdir(os.path.join(self.base, 'owners')), [])
            for result in self.copy_passes():
                self.assertEqual(result['deleted'], [], result)
                busy = [row['name'] if isinstance(row, dict) else row for row in result['kept_busy']]
                self.assertIn('untracked-live', busy)
            with mock.patch.object(cr_remote, 'BASE', self.base):
                with self.assertRaisesRegex(RuntimeError, 'live process'):
                    cr_remote.rm_tree(path)
            self.assertTrue(os.path.isdir(path))
        finally:
            process.terminate()
            process.wait(timeout=10)

    def test_copy_with_external_cwd_and_open_file_is_not_idle(self):
        from remote import cr_remote
        path = self.copy('open-file', 18000)
        process = subprocess.Popen([sys.executable, '-u', '-'], cwd=self.base,
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        try:
            process.stdin.write("import time; f=open(%r); print('ready',flush=True); time.sleep(120)\n" % os.path.join(path, 'payload'))
            process.stdin.close()
            self.assertEqual(process.stdout.readline().strip(), 'ready')
            for result in self.copy_passes():
                self.assertEqual(result['deleted'], [], result)
            with mock.patch.object(cr_remote, 'BASE', self.base):
                with self.assertRaisesRegex(RuntimeError, 'live process'):
                    cr_remote.rm_tree(path)
        finally:
            process.terminate();process.wait(timeout=10);process.stdout.close()

    def test_copy_with_external_cwd_and_command_path_is_not_idle(self):
        from remote import cr_remote
        path = self.copy('command-path', 18000)
        script = os.path.join(path, 'worker.py')
        with open(script, 'w') as f:
            f.write("import time; print('ready',flush=True); time.sleep(120)\n")
        self.age_tree(path, 18000)
        process = subprocess.Popen([sys.executable, '-u', script], cwd=self.base,
                                   stdout=subprocess.PIPE, text=True)
        try:
            self.assertEqual(process.stdout.readline().strip(), 'ready')
            # An argument path protects the copy even without a recorded cwd or open file.
            with mock.patch.object(cr_remote, 'BASE', self.base), \
                 mock.patch.object(cr_remote, 'process_copy_paths', return_value=[]):
                with self.assertRaisesRegex(RuntimeError, 'live process'):
                    cr_remote.rm_tree(path)
            self.assertTrue(os.path.isdir(path))
        finally:
            process.terminate();process.wait(timeout=10);process.stdout.close()

    def test_copy_process_scan_does_not_stat_unrelated_paths(self):
        from remote import cr_remote
        path = self.copy('router-copy', 18000)
        excluded = T('/excluded-private/{web}-private/file')
        realpath = os.path.realpath
        def scoped_realpath(value):
            self.assertNotEqual(value, excluded)
            return realpath(value)
        def run(argv, **kwargs):
            return mock.Mock(returncode=0, stdout='n' + excluded + '\n', stderr='') if argv[0] == cr_remote.LSOF else mock.Mock(returncode=1, stdout='', stderr='')
        with mock.patch.object(cr_remote.os.path, 'realpath', side_effect=scoped_realpath), \
             mock.patch.object(cr_remote.subprocess, 'run', side_effect=run):
            self.assertFalse(cr_remote.copy_has_process(path))

    def test_untracked_process_and_unknown_folder_stay_busy_for_orphan_reaper(self):
        from remote import cr_remote
        path = self.copy('untracked-process', 18000)
        os.makedirs(os.path.join(self.base, 'wt', 'unknown-scratch'))
        request = {'dry': False, 'idle_h': 0, 'min_free_gb': 0, 'wt_min_idle_s': 1800,
                   'reap_orphans': True, 'reap_e2e': False, 'reap_job_roots': False,
                   'reap_job_temp': False,
                   'reap_docker_stale': False, 'reap_nmcache': False, 'purge_trash': False}
        with mock.patch.object(cr_remote, 'BASE', self.base), \
             mock.patch.object(cr_remote, 'process_copy_paths', return_value=[path]), \
             mock.patch.object(cr_remote, 'reap_orphans', return_value=[]) as reap, \
             mock.patch.object(sys, 'stdin', io.StringIO(json.dumps(request))), \
             contextlib.redirect_stdout(io.StringIO()):
            cr_remote.cmd_cleanup()
        self.assertTrue({'untracked-process', 'unknown-scratch'} <= reap.call_args.args[0])
        self.assertTrue(os.path.isdir(path))

    def test_linked_metadata_is_not_read_or_removed(self):
        from remote import cr_remote
        path = self.copy('linked-source', 18000)
        outside = os.path.join(self.base, 'excluded-marker')
        with open(outside, 'w') as f:
            f.write('excluded-content')
        marker = os.path.join(path, '.heavy', 'source')
        os.rename(marker, marker + '.saved')
        os.symlink(outside, marker)
        backend = mock.Mock(base=self.base)
        backend._ssh.side_effect = lambda command, **kwargs: subprocess.run(
            ['/bin/sh', '-c', command], capture_output=True, text=True, **kwargs)
        self.assertEqual(cleanup.remote_names(backend)['linked-source'][0], '')
        for result in self.copy_passes():
            self.assertEqual(result['deleted'], [], result)
        with mock.patch.object(cr_remote, 'BASE', self.base):
            with self.assertRaisesRegex(RuntimeError, 'unknown wt folder'):
                cr_remote.rm_tree(path)
        self.assertTrue(os.path.isdir(path))

    def test_copy_symlink_is_not_a_cleanup_candidate(self):
        outside = os.path.join(self.base, 'other')
        os.makedirs(outside)
        link = os.path.join(self.base, 'wt', 'link')
        os.symlink(outside, link)
        result = cleanup.extra_pass(LocalBackend(self.base), False, set(),
            {'wt_idle_h': 4, 'wt_min_idle_s': 1800, 'nm_cap_gb': 8}, set())
        self.assertEqual(result['deleted'], [], result)
        self.assertTrue(os.path.islink(link))
        self.assertTrue(os.path.isdir(outside))

    def test_copy_prerequisite_is_checked_at_removal(self):
        sys.path.insert(0, os.path.join(self.base, 'bin'))
        try:
            import cr_remote
            old_base, cr_remote.BASE = cr_remote.BASE, self.base
            try:
                path = self.copy('snapshot-dependent', 10000)
                required = os.path.join(self.base, 'required-snapshot')
                with self.assertRaises(RuntimeError):
                    cr_remote.rm_tree(path, min_idle_s=1800, prerequisite=required)
                self.assertTrue(os.path.isdir(path))
                os.mkdir(required)
                cr_remote.rm_tree(path, min_idle_s=1800, prerequisite=required)
                self.assertFalse(os.path.exists(path))
            finally:
                cr_remote.BASE = old_base
        finally:
            sys.path.pop(0)

    def test_old_reservation_remains_protected(self):
        sys.path.insert(0, os.path.join(self.base, 'bin'))
        try:
            import cr_remote
            old_base, cr_remote.BASE = cr_remote.BASE, self.base
            try:
                self.copy('reserved', 10000)
                path = os.path.join(self.base, 'owners', '20260101051935-4813.json')
                with open(path, 'w') as f:
                    json.dump({'job': '20260101051935-4813', 'wt_name': 'reserved', 'state': 'reserved'}, f)
                when = time.time() - 10000
                os.utime(path, (when, when))
                self.assertTrue(cr_remote.copy_claimed('reserved'))
                with self.assertRaises(RuntimeError):
                    cr_remote.rm_tree(os.path.join(self.base, 'wt', 'reserved'), min_idle_s=1800)
            finally:
                cr_remote.BASE = old_base
        finally:
            sys.path.pop(0)

    def test_reservation_and_final_removal_are_serialized(self):
        sys.path.insert(0, os.path.join(self.base, 'bin'))
        try:
            import cr_remote
            old_base, cr_remote.BASE = cr_remote.BASE, self.base
            try:
                path = self.copy('race', 10000)
                blocked = threading.Event()
                real_flock = fcntl.flock

                def observe_flock(stream, flags):
                    try:
                        return real_flock(stream, flags)
                    except BlockingIOError:
                        blocked.set()
                        raise

                with mock.patch.object(cr_remote, 'contains_mount', return_value=False), \
                        mock.patch.object(cr_remote, 'copy_has_process', return_value=False), \
                        mock.patch.object(fcntl, 'flock', side_effect=observe_flock), \
                        ThreadPoolExecutor(max_workers=1) as pool:
                    with cr_remote.copy_reservation_lock('race'):
                        removal = pool.submit(cr_remote.rm_tree, path, claims_snapshot=set())
                        self.assertTrue(blocked.wait(20), 'removal did not attempt the locked reservation')
                        with open(os.path.join(self.base, 'owners', '20260101022955-8850.json'), 'w') as f:
                            json.dump({'job': '20260101022955-8850', 'wt_name': 'race', 'state': 'reserved'}, f)
                    with self.assertRaisesRegex(RuntimeError, 'claimed by a job at delete time'):
                        removal.result()
                self.assertTrue(os.path.isdir(path))
            finally:
                cr_remote.BASE = old_base
        finally:
            sys.path.pop(0)

    def test_slot_limit_ignores_live_lock_and_removes_oldest_idle(self):
        source = os.path.join(self.base, 'slots', 'source')
        for number in range(4):
            path = os.path.join(source, 'slot-%d' % number)
            os.makedirs(path)
            with open(os.path.join(path, 'file'), 'w') as f:
                f.write('generated')
            when = time.time() - 100 * (4 - number)
            os.utime(path, (when, when))
        with open(os.path.join(source, 'slot-0.lock'), 'a') as live:
            fcntl.flock(live, fcntl.LOCK_EX | fcntl.LOCK_NB)
            preview = cleanup.clean_slot_trees(os.path.join(self.base, 'slots'), 2, dry=True)
            self.assertEqual([os.path.basename(x['path']) for x in preview['deleted']], ['slot-1'])
            self.assertTrue(os.path.isdir(os.path.join(source, 'slot-1')))
            result = cleanup.clean_slot_trees(os.path.join(self.base, 'slots'), 2)
            self.assertEqual(len(result['deleted']), 1, result)
            self.assertTrue(os.path.isdir(os.path.join(source, 'slot-0')))
            self.assertFalse(os.path.exists(os.path.join(source, 'slot-1')))
            self.assertTrue(os.path.exists(os.path.join(source, 'slot-1.lock')))

    def test_old_job_folder_respects_live_owner_and_process(self):
        sys.path.insert(0, os.path.join(self.base, 'bin'))
        try:
            import cr_remote
            old_base, cr_remote.BASE = cr_remote.BASE, self.base
            try:
                jobs = os.path.join(self.base, 'jobs')
                os.makedirs(jobs)
                ids = ['20260101051935-4813', '20260101064717-24f0', '20260101022955-8850']
                for job in ids:
                    folder = os.path.join(jobs, job)
                    os.makedirs(folder)
                    when = time.time() - 24 * 3600
                    os.utime(folder, (when, when))
                with open(os.path.join(self.base, 'owners', ids[1] + '.json'), 'w') as f:
                    json.dump({'job': ids[1], 'state': 'reserved'}, f)
                res = cr_remote.reap_old_job_folders(12 * 3600, dry=True,
                    cwds=[os.path.join(jobs, ids[2])])
                self.assertEqual([x['name'] for x in res['deleted']], [ids[0]], res)
                self.assertEqual(res['deleted'][0]['reason'], 'results age')
                res = cr_remote.reap_old_job_folders(12 * 3600, cwds=[os.path.join(jobs, ids[2])])
                self.assertEqual([x['name'] for x in res['deleted']], [ids[0]], res)
                self.assertTrue(os.path.isdir(os.path.join(jobs, ids[1])))
                self.assertTrue(os.path.isdir(os.path.join(jobs, ids[2])))
            finally:
                cr_remote.BASE = old_base
        finally:
            sys.path.pop(0)

    def test_old_incoming_keeps_open_or_active_transfers(self):
        sys.path.insert(0, os.path.join(self.base, 'bin'))
        try:
            import cr_remote
            old_base, cr_remote.BASE = cr_remote.BASE, self.base
            try:
                incoming = os.path.join(self.base, 'mirrors', 'incoming')
                os.makedirs(incoming)
                for name in ('old.pack', 'open.pack', '20260101064717-24f0-9.pack', 'new.pack'):
                    path = os.path.join(incoming, name)
                    with open(path, 'wb') as f:
                        f.write(b'pack')
                    when = time.time() - (60 if name == 'new.pack' else 90000)
                    os.utime(path, (when, when))
                with open(os.path.join(self.base, 'owners', '20260101064717-24f0.json'), 'w') as f:
                    json.dump({'job': '20260101064717-24f0', 'state': 'reserved'}, f)
                def lsof(argv, **kw):
                    return mock.Mock(returncode=0 if argv[-1].endswith('open.pack') else 1, stdout='', stderr='')
                with mock.patch.object(cr_remote.subprocess, 'run', side_effect=lsof):
                    result = cr_remote.reap_incoming(86400)
                self.assertEqual([x['name'] for x in result['deleted']], ['old.pack'], result)
                self.assertEqual(result['deleted'][0]['reason'], 'incoming age')
                self.assertTrue(os.path.isfile(os.path.join(incoming, 'open.pack')))
                self.assertTrue(os.path.isfile(os.path.join(incoming, '20260101064717-24f0-9.pack')))
            finally:
                cr_remote.BASE = old_base
        finally:
            sys.path.pop(0)

    def test_docker_dry_run_and_prune_do_not_touch_images_or_volumes(self):
        sys.path.insert(0, os.path.join(self.base, 'bin'))
        try:
            import cr_remote
            old_base, cr_remote.BASE = cr_remote.BASE, self.base
            calls = []
            def run(argv, **kw):
                calls.append(argv)
                if argv[1:3] == ['ps', '-a']:
                    out = 'abc\n'
                elif argv[1] == 'inspect':
                    out = 'abc 2000-01-01T00:00:00.000000000Z 12\n'
                elif argv[1:3] == ['buildx', 'du']:
                    out = '{"ID":"cache1","Reclaimable":true,"Size":"1MB"}\n'
                else:
                    out = 'done\n'
                return mock.Mock(stdout=out)
            try:
                with mock.patch.object(cr_remote, 'LINUX', True), mock.patch.object(cr_remote.subprocess, 'run', side_effect=run):
                    dry = cr_remote.prune_linux_docker(24, dry=True)
                    self.assertEqual(len(dry['containers']), 1)
                    self.assertEqual(len(dry['build_cache']), 1)
                    self.assertFalse(any('prune' in call for call in calls))
                    cr_remote.prune_linux_docker(24)
                prunes = [call[1:3] for call in calls if 'prune' in call]
                self.assertEqual(prunes, [['container', 'prune'], ['builder', 'prune']])
                self.assertTrue(all('image' not in call and 'volume' not in call for call in calls))
            finally:
                cr_remote.BASE = old_base
        finally:
            sys.path.pop(0)

    @unittest.skipUnless(sys.platform == "darwin", "macOS only (vm_stat, sysctl, libproc, APFS)")
    def test_pro_cap_keeps_recent_copy_and_does_not_expand_cache_prune(self):
        h = cleanup.heavy
        pro = os.path.join(self.base, 'pro')
        for directory in ('wt/old/.heavy', 'wt/recent/.heavy', 'nmcache/cached', 'tmp'):
            os.makedirs(os.path.join(pro, directory))
        for name, age in (('old', 7200), ('recent', 300)):
            path = os.path.join(pro, 'wt', name)
            with open(os.path.join(path, 'file'), 'wb') as f:
                f.write(b'x' * 8192)
            with open(os.path.join(path, '.heavy', 'lock'), 'w'):
                pass
            source = os.path.join(path, '.heavy', 'source')
            with open(source, 'w') as f:
                f.write('/source/' + name)
            marker = os.path.join(path, '.heavy', 'last_used')
            with open(marker, 'w') as f:
                f.write('1')
            when = time.time() - age
            os.utime(marker, (when, when))
            self.age_tree(path, age)
        with open(os.path.join(pro, 'nmcache', 'cached', 'file'), 'wb') as f:
            f.write(b'x' * 8192)
        cfg = {'local_lane': {'copies': {'cap_gb': 25, 'warm_state_cap_gib': 0, 'keep_per_repo': 20}},
               'cleanup': {'wt_min_idle_s': 1800}}
        with mock.patch.object(h, 'PRO_BASE', pro), mock.patch.object(h, 'LOCAL_RUN', os.path.join(self.base, 'running')), \
             mock.patch.object(h, '_pro_live_copies', return_value=set()), mock.patch.object(h, '_warm_holder', return_value=None), \
             mock.patch.object(h, 'pro_free_gb', return_value=1000), mock.patch.object(h, 'pro_gc_floor_gb', return_value=0):
            capture = io.StringIO()
            with contextlib.redirect_stderr(capture):
                h.cmd_pro_gc(cfg, dry=True)
            result = json.loads(capture.getvalue().splitlines()[-1])
            self.assertEqual(result['removed'], ['old'])
            self.assertTrue(os.path.isdir(os.path.join(pro, 'wt', 'old')))
            with contextlib.redirect_stderr(io.StringIO()):
                h.cmd_pro_gc(cfg)
            self.assertFalse(os.path.exists(os.path.join(pro, 'wt', 'old')))
            self.assertTrue(os.path.isdir(os.path.join(pro, 'wt', 'recent')))
            self.assertTrue(os.path.isdir(os.path.join(pro, 'nmcache', 'cached')))

    def test_pro_gc_keeps_unknown_folder_and_untracked_process(self):
        h = cleanup.heavy
        pro = os.path.join(self.base, 'pro')
        unknown = os.path.join(pro, 'wt', 'workspace-scratch')
        live = os.path.join(pro, 'wt', 'live-copy')
        os.makedirs(unknown)
        os.makedirs(os.path.join(live, '.heavy'))
        source = os.path.join(live, '.heavy', 'source')
        with open(source, 'w') as f:
            f.write('/source/live')
        when = time.time() - 90000
        os.utime(source, (when, when))
        os.utime(unknown, (when, when))
        process = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(120)'], cwd=live)
        try:
            cfg = {'local_lane': {'copies': {'cap_gb': 25, 'warm_state_cap_gib': 0, 'keep_per_repo': 0}},
                   'cleanup': {'wt_min_idle_s': 1800}}
            with mock.patch.object(h, 'PRO_BASE', pro), mock.patch.object(h, 'LOCAL_RUN', os.path.join(self.base, 'local-running')), \
                 mock.patch.object(h, '_pro_live_copies', return_value=set()), mock.patch.object(h, '_warm_holder', return_value=None), \
                 mock.patch.object(h, 'pro_free_gb', return_value=1000), mock.patch.object(h, 'pro_gc_floor_gb', return_value=0):
                capture = io.StringIO()
                with contextlib.redirect_stderr(capture):
                    h.cmd_pro_gc(cfg)
                result = json.loads(capture.getvalue().splitlines()[-1])
                self.assertEqual(result['removed'], [])
                self.assertIn('workspace-scratch', result['kept_unknown'])
                self.assertIn('live-copy', result['kept_process'])
                for path in (unknown, live):
                    with self.assertRaisesRegex(RuntimeError, 'unknown copy or live process'):
                        h._pro_rm(path)
                    self.assertTrue(os.path.isdir(path))
        finally:
            process.terminate()
            process.wait(timeout=10)

    def test_pro_seed_reaper_keeps_recent_and_open_trees(self):
        h = cleanup.heavy
        pro = os.path.join(self.base, 'pro')
        tmp = os.path.join(pro, 'tmp')
        os.makedirs(tmp)
        for name in ('seed-old-10', 'seed-open-11', 'seed-recent-12'):
            path = os.path.join(tmp, name)
            os.makedirs(path)
            when = time.time() - (100 if name == 'seed-recent-12' else 90000)
            os.utime(path, (when, when))
        real_run = cleanup.subprocess.run
        def run(argv, **kwargs):
            if argv[0] == '/usr/sbin/lsof':
                return mock.Mock(returncode=0 if argv[-1].endswith('seed-open-11') else 1, stdout='', stderr='')
            return real_run(argv, **kwargs)
        with mock.patch.object(h, 'PRO_BASE', pro), mock.patch.object(h, '_pro_live_copies', return_value=set()), \
             mock.patch.object(h, '_warm_holder', return_value=None), mock.patch.object(h, '_pid_alive', return_value=False), \
             mock.patch.object(cleanup.subprocess, 'run', side_effect=run):
            result = cleanup.clean_pro_seeds(24)
        self.assertEqual([os.path.basename(x['path']) for x in result['deleted']], ['seed-old-10'], result)
        self.assertTrue(os.path.isdir(os.path.join(tmp, 'seed-open-11')))
        self.assertTrue(os.path.isdir(os.path.join(tmp, 'seed-recent-12')))

    def test_mini2_cleanup_defers_for_release_and_stale_status(self):
        cfg = {'cleanup': {'release_lane_exclude_hosts': [T('{mini2}')]}, 'machines': {T('{mini2}'): {}}}
        status_path = os.path.join(self.base, '.local', 'share', 'ciq')
        os.makedirs(status_path)
        path = os.path.join(status_path, 'status.json')
        with mock.patch.object(cleanup.heavy, 'REAL_HOME', self.base), \
             mock.patch.object(cleanup.heavy, 'caller_name', return_value=cleanup.heavy.AGENT_HOME_HOST), \
             mock.patch.object(cleanup.subprocess, 'run') as ssh:
            with open(path, 'w') as f:
                json.dump({'at': time.time(), 'running': [{'host': T('{mini2}'), 'lane': 'release'}]}, f)
            self.assertTrue(cleanup.release_lane_held(T('{mini2}'), cfg))
            with open(path, 'w') as f:
                json.dump({'at': time.time(), 'running': []}, f)
            self.assertFalse(cleanup.release_lane_held(T('{mini2}'), cfg))
            ssh.assert_not_called()
            for rows in ([None], [{}], [{'host': T('{mini2}')}]):
                with open(path, 'w') as f:
                    json.dump({'at': time.time(), 'running': rows}, f)
                self.assertTrue(cleanup.release_lane_held(T('{mini2}'), cfg))
            with open(path, 'w') as f:
                json.dump({'at': time.time() - 120, 'running': []}, f)
            self.assertTrue(cleanup.release_lane_held(T('{mini2}'), cfg))
            cfg['machines'][T('{mini2}')]['jobs'] = {'lane_off': {'*': ['gate', 'work', 'batch', 'hotfix']}}
            self.assertTrue(cleanup.release_lane_held(T('{mini2}'), cfg))

    def test_host_cleanup_rechecks_release_after_probe(self):
        backend = mock.Mock()
        backend.base = '/router'
        backend.runner_path = '/router/bin/cr_remote.py'
        backend._ssh.return_value = mock.Mock(returncode=0, stdout='test-version')
        with mock.patch.object(cleanup, 'release_lane_held', side_effect=[False, True]), \
             mock.patch.object(cleanup.heavy, 'runner_version', return_value='test-version'), \
             mock.patch.object(cleanup.heavy, 'backend_for', return_value=backend), \
             mock.patch.object(cleanup.subprocess, 'run') as run:
            result = cleanup.clean_host(T('{mini2}'), {'machines': {T('{mini2}'): {}}}, True, {}, set(), {})
        self.assertIn('release', result['skipped'])
        run.assert_not_called()

    def test_mini1_cleanup_does_not_run_host_maintenance(self):
        cfg = {'machines': {T('{mini1}'): {'backend': 'ssh', 'guest': True, 'cleanup_router_only': True}},
               'cleanup': {}, 'never_use_hosts': []}
        result = {'host': T('{mini1}'), 'deleted': [], 'errors': [], 'df_free_gb_before': 1, 'df_free_gb_after': 1}
        with mock.patch.object(cleanup.heavy, 'load_cfg', return_value=cfg), \
             mock.patch.object(cleanup.heavy, 'DATA', self.base), \
             mock.patch.object(cleanup, 'STAMP', os.path.join(self.base, 'stamp-%s')), \
             mock.patch.object(cleanup, 'LOG', os.path.join(self.base, 'log')), \
             mock.patch.object(cleanup, 'known_sources', return_value={}), \
             mock.patch.object(cleanup, 'pro_busy', return_value=set()), \
             mock.patch.object(cleanup, 'clean_host', return_value=result), \
             mock.patch.object(cleanup, 'maintain_ownership') as maintain, \
             mock.patch.object(cleanup, 'log_fstrim') as trim, \
             mock.patch.object(cleanup, 'skip_sysv_shm'), \
             mock.patch.object(cleanup.heavy, 'mirror_refresh') as mirrors, \
             mock.patch.object(sys, 'argv', ['cleanup.py', '--host', T('{mini1}'), '--dry-run', '--json']), \
             contextlib.redirect_stdout(io.StringIO()):
            cleanup.main()
        maintain.assert_not_called()
        trim.assert_not_called()
        mirrors.assert_not_called()

    def test_storage_only_pass_excludes_unrelated_cleanup(self):
        be = mock.Mock(name='backend')
        be.base, be.host, be.name = '/router', 'host', T('{mini3}')
        be.runner_path = '/router/bin/cr_remote.py'
        be.remote_command = lambda action: '/usr/bin/python3 /router/bin/cr_remote.py ' + action
        be.probe.return_value = {'tools': ['docker']}
        be._ssh.return_value = mock.Mock(returncode=0, stdout='test-version')
        be.ssh_base.return_value = ['ssh']
        cfg = {'machines': {T('{mini3}'): {'roles': ['docker'], 'cleanup_wt_idle_h': 4, 'docker_start': ['colima', 'start']}},
               'capability_probes': {'private': {'cmd': 'private-data-probe'}}}
        seen = {}
        def run(argv, input=None, **kwargs):
            seen.update(json.loads(input))
            return mock.Mock(stdout=json.dumps({'deleted': [], 'errors': []}), stderr='', returncode=0)
        with mock.patch.object(cleanup.heavy, 'backend_for', return_value=be) as make_backend, \
             mock.patch.object(cleanup.heavy, 'runner_version', return_value='test-version'), \
             mock.patch.object(cleanup.heavy, 'caller_name', return_value=T('{laptop}')), \
             mock.patch.object(cleanup, 'remote_names', return_value={}), \
             mock.patch.object(cleanup, 'extra_pass', return_value={}) as extra, \
             mock.patch.object(cleanup.subprocess, 'run', side_effect=run):
            cleanup.clean_host(T('{mini3}'), cfg, True, {}, set(), {'wt_idle_h': 4, 'results_max_h': 12}, restricted=True)
        for key in ('reap_e2e', 'reap_orphans', 'reap_job_roots', 'reap_docker_stale', 'reap_nmcache', 'purge_trash'):
            self.assertFalse(seen[key], key)
        self.assertEqual(seen['gone'], [])
        self.assertEqual(seen['min_free_gb'], 0)
        self.assertTrue(extra.call_args.kwargs['restricted'])
        probe_cfg = make_backend.call_args.args[1]
        self.assertEqual(probe_cfg['capability_probes'], {})
        self.assertEqual(probe_cfg['machines'][T('{mini3}')]['docker_start'], [])
        self.assertIn('private', cfg['capability_probes'])
        be.probe.assert_not_called()
        be.push_runner.assert_not_called()

    def test_mini1_pressure_cleanup_uses_admission_floor(self):
        backend = mock.Mock()
        backend.host = T('{mini1}')
        backend.base = '/router'
        backend.runner_path = '/router/bin/cr_remote.py'
        backend.remote_command.side_effect = lambda action: '/usr/bin/python3 /router/bin/cr_remote.py ' + action
        backend._ssh.return_value = mock.Mock(returncode=0, stdout='test-version')
        backend.ssh_base.return_value = ['ssh']
        cfg = {'machines': {T('{mini1}'): {'cleanup_router_only': True, 'disk_floor_gb': 12}}}
        with mock.patch.object(cleanup.heavy, 'backend_for', return_value=backend), \
             mock.patch.object(cleanup.heavy, 'runner_version', return_value='test-version'), \
             mock.patch.object(cleanup.heavy, 'caller_name', return_value=T('{linux1}')), \
             mock.patch.object(cleanup, 'remote_names', return_value={}), \
             mock.patch.object(cleanup, 'extra_pass', return_value={}), \
             mock.patch.object(cleanup.subprocess, 'run', return_value=mock.Mock(stdout='{}')) as run:
            cleanup.clean_host(T('{mini1}'), cfg, True, {}, set(), {'min_free_gb': 50, 'results_max_h': 12})
        request = json.loads(run.call_args.kwargs['input'])
        self.assertEqual(request['min_free_gb'], 12)
        self.assertFalse(request['reap_job_roots'])

    def test_remote_cleanup_skips_when_other_caller_holds_host_lock(self):
        sys.path.insert(0, os.path.join(self.base, 'bin'))
        try:
            import cr_remote
            old_base, cr_remote.BASE = cr_remote.BASE, self.base
            try:
                lock_path = os.path.join(self.base, 'tmp', '.cleanup-pass.lock')
                with open(lock_path, 'a') as lease:
                    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    capture = io.StringIO()
                    with mock.patch.object(sys, 'stdin', io.StringIO('{}')), contextlib.redirect_stdout(capture):
                        cr_remote.cmd_cleanup_serialized()
                    result = json.loads(capture.getvalue())
                    self.assertEqual(result['skipped'], 'host cleanup already running')
                    self.assertEqual(result['deleted'], [])
            finally:
                cr_remote.BASE = old_base
        finally:
            sys.path.pop(0)

    def test_bind_mount_inside_copy_blocks_removal(self):
        from remote import cr_remote
        mountinfo = '22 1 0:42 /source /router/wt/copy/sub rw - ext4 /dev/x rw\n'
        with mock.patch.object(cr_remote, 'LINUX', True), \
             mock.patch('builtins.open', mock.mock_open(read_data=mountinfo)):
            self.assertTrue(cr_remote.contains_mount('/router/wt/copy'))
            self.assertFalse(cr_remote.contains_mount('/router/wt/other'))

    def test_owner_record_symlink_fails_closed(self):
        from remote import cr_remote
        with mock.patch.object(cr_remote, 'BASE', self.base):
            target = os.path.join(self.base, 'some-file')
            with open(target, 'w') as f:
                f.write('{}')
            os.symlink(target, os.path.join(self.base, 'owners', '20260101051935-4813.json'))
            with self.assertRaises((OSError, ValueError)):
                cr_remote.claimed_copies()


class CallerReceipts(unittest.TestCase):
    def test_only_dead_and_completed_receipts_expire(self):
        with tempfile.TemporaryDirectory() as data:
            stamp = time.time() - 8 * 86400
            job = "20260101122004-e2b9.json"
            files = ("queue-state/999999.json", "queue-state/%d.json" % os.getpid(),
                     "collection-acks/done/" + job, "collection-acks/" + job,
                     "proof-manifests/" + job)
            for name in files:
                path = os.path.join(data, name)
                os.makedirs(os.path.dirname(path), exist_ok=True)
                with open(path, "w") as stream:
                    stream.write("{}")
                os.utime(path, (stamp, stamp))

            def signal(pid, number):
                if pid == 999999:
                    raise ProcessLookupError

            with mock.patch.object(cleanup.os, "kill", side_effect=signal):
                rule = dict(queue_h=24, receipt_h=168)
                plan = cleanup.clean_legacy_caller_receipts(data, rule, dry=True)
                actual = cleanup.clean_legacy_caller_receipts(data, rule)
            self.assertEqual(plan, actual)
            self.assertEqual([row["kind"] for row in actual["deleted"]],
                             ["queue-state", "collection-acks/done", "proof-manifests"])
            self.assertTrue(os.path.isfile(os.path.join(data, files[1])))
            self.assertTrue(os.path.isfile(os.path.join(data, files[3])))

    def test_probe_retention_preserves_results_and_unfinished_runs(self):
        with tempfile.TemporaryDirectory() as data:
            root = os.path.join(os.path.realpath(data), "gate-probes")
            runs = os.path.join(root, "runs", T("{mini1}"))
            done, incomplete, mounted = [os.path.join(runs, char * 32) for char in ("a", "b", "c")]
            old = time.time() - 8 * 86400
            outputs = []
            for run in (done, incomplete, mounted):
                output = os.path.join(run, "d" * 64)
                os.makedirs(output)
                outputs.append(output)
                os.utime(output, (old, old))
                os.mkdir(os.path.join(run, "gh-config"))
                if run != incomplete:
                    receipt = os.path.join(run, "probe-result.json")
                    with open(receipt, "w") as stream:
                        stream.write("{}")
                    os.utime(receipt, (old, old))
            with open(os.path.join(root, "nightly.lock"), "a") as lock, \
                 mock.patch.object(cleanup, "contains_mount", side_effect=lambda path: path == outputs[2]), \
                 mock.patch.object(cleanup, "process_copy_paths", return_value=[]):
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                self.assertIn("held", cleanup.clean_legacy_probe_artifacts(data, 168))
                fcntl.flock(lock, fcntl.LOCK_UN)
                plan = cleanup.clean_legacy_probe_artifacts(data, 168, dry=True)
                self.assertTrue(os.path.isdir(outputs[0]))
                actual = cleanup.clean_legacy_probe_artifacts(data, 168)
            self.assertEqual(actual, plan)
            self.assertEqual([row["path"] for row in actual["deleted"]], outputs[:1])
            self.assertFalse(os.path.isdir(outputs[0]))
            self.assertTrue(os.path.isfile(os.path.join(done, "probe-result.json")))
            self.assertTrue(os.path.isdir(os.path.join(done, "gh-config")))
            self.assertTrue(all(os.path.isdir(path) for path in outputs[1:]))


if __name__ == '__main__':
    unittest.main()
