"""Internal entry path, unchanged data roots and proved missing-job cancellation."""
from concurrent.futures import ThreadPoolExecutor
import base64
import contextlib
import fcntl
import hashlib
import io
import json
import os
import shutil
import signal
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'router'))
import fast_tools
import heavy
from remote import cr_remote as remote, job_scope
import os as _os, sys as _sys  # noqa: E401
_sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__)))
import installed_runner  # noqa: E402
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


class LoopbackBackend(heavy.SSHBackend):
    def __init__(self, home, runtime, pressure, copy):
        machine = {"base_dir": str(home / "data"), "runtime_dir": runtime}
        super().__init__("fixture", machine, {"sync": {"copy_hygiene": copy}})
        self.home = home
        with mock.patch.object(heavy, "INSTALLED_CONFIG", str(home / "missing.json")), \
                mock.patch.object(heavy, "storage_pressure_policy", return_value=pressure):
            self.runner_bundle

    def _ssh(self, cmd, timeout=20, mux=True, **kwargs):
        kwargs.pop("lane", None)
        return subprocess.run(["/bin/sh", "-c", cmd], cwd=self.home, text=True, capture_output=True,
                              timeout=timeout, **kwargs)


class PartitionedBackend(heavy.SSHBackend):
    """Every ssh exchange meets a partitioned host: the client exits 255 with "Connection refused"."""

    def __init__(self, folder):
        super().__init__("partitioned", {"base_dir": "/data/router"}, {})
        self.client = Path(folder) / "partitioned-ssh"
        self.client.write_text("#!/bin/sh\necho 'ssh: connect to host partitioned port 22: Connection refused' >&2\n"
                               "exit 255\n")
        self.client.chmod(0o755)

    def _ssh(self, cmd, timeout=20, mux=True, lane=None, **kwargs):
        return subprocess.run([str(self.client), self.host, cmd], timeout=timeout, text=True, capture_output=True,
                              **kwargs)


class RunnerBundles(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.home = Path(folder.name)
        self.copy = dict(mode="shadow", ignored="keep", git_state="off", runtime_stray_dirs=[".wrangler"])
        self.pressure = {"enabled": False, "floor_gb": 20}
        self.runtime = "mac-runtime"
        self.live = LoopbackBackend(self.home, self.runtime, self.pressure, self.copy)
        source = self.home / "candidate.py"
        source.write_text(Path(heavy.REMOTE_SCRIPT).read_text() + "\n# candidate release\n")
        with mock.patch.object(heavy, "REMOTE_SCRIPT", str(source)):
            self.candidate = LoopbackBackend(self.home, self.runtime, {"enabled": False, "floor_gb": 50},
                                             dict(self.copy, ignored="remove"))

    def finished_status(self, command, job):
        exit_file = Path(self.live.base) / "jobs" / (job + ".remote") / "exit"
        deadline = time.monotonic() + 15
        while not exit_file.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        call = self.live._ssh(command, input=json.dumps({"action": "status", "job": job}))
        self.assertEqual(call.returncode, 0, call.stderr)
        return json.loads(call.stdout)

    def installed_files(self, backend):
        folder = (self.home / backend.runner_path).parent
        return {p.name: p.read_bytes() for p in folder.iterdir()}

    def test_admitted_copy_runs_after_git_policy_promotion(self):
        self.assertTrue(self.live.push_runner())
        source = self.home / "source"
        source.mkdir()
        git = ["git", "-C", str(source)]
        subprocess.run(git + ["init", "-q"], check=True)
        subprocess.run(git + ["-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid", "-c", "commit.gpgsign=false",
                              "commit", "--allow-empty", "-qm", "fixture"], check=True)
        subprocess.run(git + ["remote", "add", "origin", "https://github.com/fixture/protocol.git"], check=True)
        node_bin = Path(self.live.base) / "node" / "v22.23.4" / "bin"
        node_bin.mkdir(parents=True)
        (node_bin / "node").touch()
        config = self.home / "installed-routing.json"
        config.write_text(json.dumps({"sync": {"copy_hygiene": dict(self.copy, git_state="required")}}))

        with mock.patch.object(heavy, "INSTALLED_CONFIG", str(config)):
            self.live.refresh_job_copy_policy(str(source))
        header = {
            "job_id": "20260101150917-6e73", "wt_name": "policy-copy", "manifest_len": 0, "rel_cwd": ".",
            "default_node": "22.23.4", "no_install": True, "cpus": 1,
            "copy_policy_protocol": 1, "copy_hygiene": self.live.cfg["sync"]["copy_hygiene"],
            "argv": ["/bin/echo", "policy-copy-ran"],
        }
        if self.live.commit_git:
            header["commit_git"] = self.live.commit_git
        with subprocess.Popen(["/bin/sh", "-c", self.live.remote_command("run")], cwd=self.home, text=True,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
            try:
                process.stdin.write(json.dumps(header) + "\n")
                process.stdin.flush()
                self.assertEqual(process.wait(timeout=20), 0, process.stderr.read())
                self.assertIn("policy-copy-ran", process.stdout.read().splitlines())
            finally:
                if process.poll() is None:
                    process.kill()

    def test_runner_starts_jobs_with_defined_shell_environment(self):
        self.assertTrue(self.live.push_runner())
        base = Path(self.live.base)
        node_bin = base / "node" / "v22.23.4" / "bin"
        node_bin.mkdir(parents=True)
        (node_bin / "node").touch()
        job = "20260101000222-9675"
        header = {
            "job_id": job, "wt_name": "shell-env", "manifest_len": 0, "rel_cwd": ".",
            "default_node": "22.23.4", "no_install": True, "cpus": 4, "cpu_grant": 3.32,
            "command_timing": True,
            "argv": [sys.executable, "-c",
                     'import os; print("fixture-shell-env", os.environ.get("SHLVL"), '
                     '"BASH_ENV" in os.environ, "ENV" in os.environ); '
                     'print("fixture-heavy-cpus", os.environ.get("HEAVY_CPUS"))'],
        }
        command = self.live.remote_command("detached")
        transport_env = dict(os.environ, BASH_ENV="/missing/bash-env", ENV="/missing/env", SHLVL="9")
        start = self.live._ssh(command, env=transport_env, input=json.dumps({
            "action": "start", "job": job, "header": header, "manifest": "",
        }))
        self.assertEqual(start.returncode, 0, start.stderr)
        status = self.finished_status(command, job)
        output = base64.b64decode(status.get("output", "")).decode()
        self.assertEqual(status.get("exit"), 0, output)
        self.assertIn("fixture-shell-env 1 False False", output)
        self.assertIn("fixture-heavy-cpus 3", output)
        timing = status["command_timing"]
        self.assertFalse(timing["running"])
        self.assertGreater(timing["command_s"], 0)
        self.assertGreater(timing["setup_phases"]["dependency_setup_s"], 0)
        self.assertGreater(timing["setup_phases"]["service_start_s"], 0)
        again = self.live._ssh(command, input=json.dumps({"action": "status", "job": job}))
        self.assertEqual(json.loads(again.stdout)["command_timing"], timing)

    def test_candidate_install_does_not_change_live_detached_entry(self):
        self.assertTrue(self.live.push_runner())
        approved = self.installed_files(self.live)
        self.assertTrue(self.candidate.push_runner())
        self.assertNotEqual(self.live.runner_path, self.candidate.runner_path)
        self.assertEqual(self.installed_files(self.live), approved)
        self.assertNotEqual(approved["cr_remote.py"], self.installed_files(self.candidate)["cr_remote.py"])

        job = "20260101033858-6163"
        base = Path(self.live.base)
        node_bin = base / "node" / "v22.23.4" / "bin"
        node_bin.mkdir(parents=True)
        (node_bin / "node").touch()
        wt = base / "wt" / "approved"
        wt.mkdir(parents=True)
        header = {"job_id": job, "wt_name": wt.name, "manifest_len": 0, "rel_cwd": ".", "default_node": "22.23.4",
                  "argv": ["/bin/sh", "-c", 'ps -p "$PPID" -o command=']}
        command = self.live.remote_command("detached")
        start = self.live._ssh(command, input=json.dumps({"action": "start", "job": job,
                                                          "header": header, "manifest": ""}))
        self.assertEqual(start.returncode, 0, start.stderr)
        self.assertEqual(json.loads(start.stdout)["state"], "starting")
        status = self.finished_status(command, job)
        output = base64.b64decode(status.get("output", "")).decode()
        self.assertEqual(status.get("exit"), 0, output)
        self.assertIn(self.live.runner_path + " run", output)
        self.assertNotIn(self.candidate.runner_path, output)
        actual = self.live._ssh(self.live.remote_command("probe"), timeout=15)
        self.assertEqual(actual.returncode, 0, actual.stderr)
        probe = json.loads(actual.stdout.splitlines()[-1])
        self.assertEqual(probe["copy_hygiene_policy"], self.copy)
        self.assertEqual(probe["storage_pressure_policy"], self.pressure)
        self.assertEqual(probe["runner"], heavy.runner_version())

    def test_sampler_reports_the_selected_bundle(self):
        self.assertTrue(self.live.push_runner())
        self.assertTrue(self.candidate.push_runner())
        result = self.live._ssh(self.live.remote_command("sample --count 1 --every 0.2 --stdin-timeout 0"))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["runner"], heavy.runner_version())

    def test_parallel_installs_publish_complete_bundles_and_reuse_same_hash(self):
        barrier = threading.Barrier(3)

        def install(backend):
            barrier.wait(timeout=10)
            return backend.push_runner()

        with ThreadPoolExecutor(max_workers=3) as pool:
            attempts = [pool.submit(install, backend) for backend in (self.live, self.live, self.candidate)]
            self.assertTrue(all(attempt.result() for attempt in attempts))
        for backend in (self.live, self.candidate):
            files = self.installed_files(backend)
            self.assertEqual(set(files), {"cr_remote.py", "copy-policy.json", "pressure-policy.json"})
            payload = json.dumps({name: body.decode() for name, body in files.items()},
                                 sort_keys=True, separators=(",", ":"))
            self.assertEqual(hashlib.sha256(payload.encode()).hexdigest(), Path(backend.runner_path).parent.name)
        self.assertEqual({p.name for p in (self.home / self.runtime / "runners").iterdir()},
                         {self.live.runner_digest, self.candidate.runner_digest})

    def test_legacy_entry_and_policies_remain_usable(self):
        runtime = self.home / self.runtime
        legacy = runtime / "bin" / "cr_remote.py"
        legacy.parent.mkdir(parents=True)
        installed_runner.install(legacy)
        tmp = Path(self.live.base) / "tmp"
        tmp.mkdir(parents=True)
        (tmp / "pressure-policy.json").write_text('{"enabled": false, "floor_gb": 25}')
        (tmp / "copy-policy.json").write_text(json.dumps(dict(self.copy, ignored="shadow")))
        paths = [legacy, tmp / "pressure-policy.json", tmp / "copy-policy.json"]
        before = {p: (p.read_bytes(), p.stat().st_mtime_ns, p.stat().st_ino) for p in paths}
        self.assertTrue(self.candidate.push_runner())
        self.assertTrue(self.live.push_runner())
        self.assertEqual(before, {p: (p.read_bytes(), p.stat().st_mtime_ns, p.stat().st_ino) for p in paths})
        legacy_command = self.live.remote_command("probe").replace(self.live.runner_path, str(legacy))
        result = self.live._ssh(legacy_command, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)
        probe = json.loads(result.stdout.splitlines()[-1])
        self.assertEqual(probe["copy_hygiene_policy"]["ignored"], "shadow")
        self.assertEqual(probe["storage_pressure_policy"]["floor_gb"], 25)

    def test_activated_bundle_takes_over_legacy_pressure_watch(self):
        pressure = dict(enabled=True, floor_gb=0, copy_gb=0, default_need_gb=0, min_idle_s=1800)
        live = LoopbackBackend(self.home, self.runtime, pressure, self.copy)
        legacy = self.home / self.runtime / "bin" / "cr_remote.py"
        legacy.parent.mkdir(parents=True)
        installed_runner.install(legacy)
        tmp = Path(live.base) / "tmp"
        tmp.mkdir(parents=True)
        (tmp / "pressure-policy.json").write_text(json.dumps(pressure))
        status = tmp / "pressure-watch.json"
        self.assertTrue(live.push_runner())
        alias = self.home / "runtime-alias"
        alias.symlink_to(legacy.parent, target_is_directory=True)
        with subprocess.Popen([sys.executable, "-B", str(alias / legacy.name), "pressure-watch"],
                              env=dict(os.environ, CR_REMOTE_BASE=live.base)) as old:
            try:
                deadline = time.monotonic() + 10
                while not status.exists() and old.poll() is None and time.monotonic() < deadline:
                    time.sleep(0.05)
                self.assertEqual(json.loads(status.read_text())["pid"], old.pid)
                self.assertTrue(self.candidate.push_runner())
                candidate = self.candidate._ssh(self.candidate.remote_command("probe"))
                self.assertEqual(candidate.returncode, 0, candidate.stderr)
                self.assertIsNone(old.poll())
                active = live._ssh(live.remote_command("pressure-watch --activate --count 1"))
                self.assertEqual(active.returncode, 0, active.stderr)
                self.assertEqual(old.wait(timeout=2), -signal.SIGTERM)
                self.assertEqual(json.loads(status.read_text())["bundle"],
                                 str((self.home / live.runner_path).parent.resolve()))
            finally:
                if old.poll() is None:
                    old.terminate()

    def test_retention_keeps_recent_in_use_and_legacy_paths(self):
        self.assertTrue(self.live.push_runner())
        self.assertTrue(self.candidate.push_runner())
        parent = self.home / self.runtime / "runners"
        old = parent / self.candidate.runner_digest
        age = time.time() - remote.RUNNER_RETENTION_S - 60
        os.utime(old, (age, age))
        legacy = parent.parent / "bin"
        legacy.mkdir()
        os.utime(legacy, (age, age))
        fd = os.open(old, os.O_RDONLY)
        try:
            fcntl.flock(fd, fcntl.LOCK_SH)
            self.assertEqual(remote.reap_runner_bundles(parent, False)["removed"], [])
        finally:
            os.close(fd)
        self.assertEqual(remote.reap_runner_bundles(parent, True)["removed"], [old.name])
        self.assertTrue(old.is_dir())
        self.assertEqual(remote.reap_runner_bundles(parent, False)["removed"], [old.name])
        self.assertFalse(old.exists())
        self.assertTrue((parent / self.live.runner_digest).is_dir())
        self.assertTrue(legacy.is_dir())


class Protocol(unittest.TestCase):
    def backend(self):
        return heavy.SSHBackend(T('{mini2}'), {'base_dir': '/Volumes/CIVOL/router',
                                'runtime_dir': 'compute-router-runtime.noindex'}, {})

    def test_entry_path_does_not_traverse_the_data_volume(self):
        be = self.backend()
        path = 'compute-router-runtime.noindex/runners/' + be.runner_digest + '/cr_remote.py'
        self.assertEqual(be.runner_path, path)
        self.assertEqual(be.remote_command('detached'),
                         'CR_REMOTE_BASE=/Volumes/CIVOL/router /usr/bin/python3 -B ' + path + ' detached')
        linux = heavy.SSHBackend('linux', {'base_dir': '/data/router'}, {})
        self.assertEqual(linux.runner_path, '/data/router/runners/' + linux.runner_digest + '/cr_remote.py')

    def test_laptop_probe_uses_a_connection_without_a_job_master(self):
        cfg = {"machines": {T("{laptop}"): {"ssh_host": T("{laptop}")}}}
        backend = heavy.backend_for(T("{laptop}"), cfg)
        with mock.patch.object(heavy, "run_capture") as run:
            backend._ssh("probe", lane="probe")
        command = run.call_args.args[0]
        self.assertIn("ControlMaster=no", command)
        self.assertIn("ControlPath=none", command)
        self.assertEqual(command[-2:], [T("{laptop}"), "probe"])

    def test_failed_probe_retries_directly(self):
        be = self.backend()
        sample = {"runner": "test-runner", "cpu_now": 2, "cpu_busy": 3}
        failure = subprocess.CompletedProcess([], 255, "", "ssh disconnected")
        success = subprocess.CompletedProcess([], 0, json.dumps(sample), "")
        with mock.patch.object(heavy, "runner_version", return_value="test-runner"), \
                mock.patch.object(heavy.ssh_transport, "is_open", return_value=False), \
                mock.patch.object(heavy, "storage_pressure_policy", return_value={}), \
                mock.patch.object(heavy, "copy_policy_supported", return_value=False), \
                mock.patch.object(heavy.ssh_transport, "capture", return_value=failure) as mux, \
                mock.patch.object(heavy, "run_capture", return_value=success) as ssh:
            self.assertEqual(be.probe()["cpu_busy"], 2)
        self.assertEqual(mux.call_args.args[2]["lane"], "probe")
        self.assertLessEqual(mux.call_args.args[5], 6)
        self.assertEqual(ssh.call_args.args[0][0], "/usr/bin/ssh")
        self.assertIn("ControlPath=none", ssh.call_args.args[0])
        self.assertLessEqual(ssh.call_args.kwargs["timeout"], 6)

    def test_full_master_keeps_its_channels_and_retries_once_directly(self):
        transport = heavy.ssh_transport
        calls = []

        def session(command):
            calls.append(command)
            if 'ControlPath=none' in command:
                return 0
            Path(command[command.index('-E') + 1]).write_bytes(
                b'mux_client_request_session: session request failed: Session open refused by peer\n')
            return 255

        with mock.patch.object(transport, 'is_open', return_value=False), \
                mock.patch.object(transport, 'master', return_value=True), \
                mock.patch.object(transport, 'master_pid', return_value=1), \
                mock.patch.object(transport, 'recover') as recover, \
                mock.patch.object(transport, 'record') as record, \
                mock.patch.object(transport.os, 'makedirs'), \
                mock.patch.object(transport.locks, 'slot', return_value=contextlib.nullcontext(0)), \
                mock.patch.object(transport, 'session', side_effect=session):
            self.assertEqual(transport.run(T('{laptop}'), [], {}, [T('{laptop}'), 'true']), 0)
        self.assertEqual(len(calls), 2)
        self.assertIn('ControlPath=none', calls[1])
        self.assertEqual(calls[1][-2:], [T('{laptop}'), 'true'])
        recover.assert_not_called()
        record.assert_not_called()

    def test_eleven_concurrent_sessions_fit_below_the_server_limit(self):
        transport = heavy.ssh_transport
        host = 'fixture'
        channels = {}

        def session(command):
            control = next(option for option in command if option.startswith('ControlPath='))
            channels[control] = channels.get(control, 0) + 1
            if channels[control] > 10:
                Path(command[command.index('-E') + 1]).write_text(
                    'mux_client_request_session: session request failed: Session open refused by peer\n')
                return 255
            if sum(channels.values()) < 11:
                self.assertEqual(transport.run(host, [], {}, [host, 'true']), 0)
            return 0

        with tempfile.TemporaryDirectory() as folder, \
                mock.patch.object(transport, 'ROOT', folder), \
                mock.patch.object(transport, 'master', return_value=True), \
                mock.patch.object(transport, 'master_pid', return_value=1), \
                mock.patch.object(transport, 'session', side_effect=session):
            self.assertEqual(transport.run(host, [], {}, [host, 'true']), 0)
        self.assertNotIn('ControlPath=none', channels)
        self.assertEqual(sorted(channels.values()), [3, 8])

    def test_control_path_leaves_macos_socket_headroom(self):
        transport = heavy.ssh_transport
        root = '/Users/me/.local/share/compute-router/ssh'
        with mock.patch.object(transport, 'ROOT', root):
            control, _ = transport.paths('fixture', [], None)
        # macOS permits 103 bytes; reserve 8 after OpenSSH's 17-byte temp suffix
        # and the longest connection suffix (-2).
        self.assertLessEqual(len(control.encode()) + 17 + 2, 95)

    def test_refused_channel_logs_the_failed_fresh_route_and_error(self):
        transport = heavy.ssh_transport
        host = 'fixture'
        routes = {
            'direct': 'debug1: Connecting to fixture [192.0.2.41] port 22.\n',
            'proxy jump': (
                'debug1: Setting implicit ProxyCommand from ProxyJump: ssh -W \'[%h]:%p\' jump\n'
                'debug1: Executing proxy command: exec ssh -W \'[198.51.100.70]:22\' jump\n'),
        }
        for route, trace in routes.items():
            with self.subTest(route=route):
                def session(command):
                    if 'ControlPath=none' in command and route == 'proxy jump':
                        transport.sys.stderr.write('ssh: connect to host jump port 22: Connection refused\n')
                        diagnostic = trace + 'Connection closed by UNKNOWN port 65535\n'
                    elif 'ControlPath=none' in command:
                        diagnostic = trace + 'ssh: Connection refused\n'
                    else:
                        diagnostic = ('mux_client_request_session: session request failed: '
                                      'Session open refused by peer\n')
                    if '-E' in command:
                        Path(command[command.index('-E') + 1]).write_text(diagnostic)
                    else:
                        transport.sys.stderr.write(diagnostic)
                    return 255

                output = io.BytesIO()
                with tempfile.TemporaryDirectory() as folder, \
                        io.TextIOWrapper(output, write_through=True) as stderr, \
                        contextlib.redirect_stderr(stderr), \
                        mock.patch.object(transport, 'ROOT', folder), \
                        mock.patch.object(transport, 'master', return_value=True), \
                        mock.patch.object(transport, 'master_pid', return_value=1), \
                        mock.patch.object(transport, 'session', side_effect=session):
                    self.assertEqual(transport.run(host, [], {}, [host, 'true']), 255)
                    diagnostic = output.getvalue()
                reason = heavy.retry_stderr('ssh exit 255: ' + heavy.retry_stderr(diagnostic))
                self.assertIn('via ' + route, reason)
                self.assertNotRegex(reason, r'\[[0-9a-fA-F:.]{2,45}\]:[0-9]{1,5}')
                self.assertIn('Connection refused', reason)
                self.assertIn('Session open refused by peer', reason)
                self.assertNotIn('debug1', reason)
                self.assertNotIn('UNKNOWN', reason)

    def test_detached_stream_reuses_one_process_and_resumes_at_the_requested_offset(self):
        with tempfile.TemporaryDirectory() as folder:
            base = Path(folder)
            detached = base / 'jobs' / 'J1.remote'
            detached.mkdir(parents=True)
            (detached / 'exit').write_text('7')
            (detached / 'log').write_bytes(b'head' + b'x' * (256 * 1024) + b'tail')
            stream = heavy.ssh_transport.DetachedSession(T('{laptop}'), [], 'unused')
            # Both connections must see the same load reading for the full-reply comparison.
            stream.command = ['env', 'CR_REMOTE_BASE=' + folder, sys.executable, '-c',
                              'import os, runpy, sys\n'
                              'os.getloadavg = lambda: (1.0, 1.0, 1.0)\n'
                              'sys.argv = sys.argv[1:]\n'
                              'sys.path.insert(0, os.path.dirname(sys.argv[0]))\n'
                              'runpy.run_path(sys.argv[0], run_name="__main__")',
                              str(ROOT / 'router/remote/cr_remote.py'), 'detached-stream']
            request = {'action': 'status', 'job': 'J1', 'offset': 4}
            try:
                first = stream.exchange(request, timeout=60)
                first_process = stream.process
                self.assertTrue(first['more'])
                self.assertEqual(first['output_start'], 4)
                last = stream.exchange(dict(request, offset=first['offset']), timeout=60)
                self.assertIs(stream.process, first_process)
                self.assertEqual((last['state'], last['exit'], last['output']), ('finished', 7, 'dGFpbA=='))
                stream.close()
                again = stream.exchange(dict(request, offset=first['offset']), timeout=60)
                self.assertEqual(again, last)
                self.assertIsNot(stream.process, first_process)
            finally:
                stream.close()

    def test_detached_stream_identifies_an_older_runner(self):
        stream = heavy.ssh_transport.DetachedSession(T('{laptop}'), [], 'unused')
        stream.command = [sys.executable, '-c', "raise KeyError('detached-stream')"]
        with self.assertRaises(heavy.ssh_transport.DetachedStreamUnsupported):
            stream.exchange({'action': 'start'}, timeout=10)
        self.assertIsNone(stream.process)

    def test_detached_stream_reaps_a_stalled_connection(self):
        stream = heavy.ssh_transport.DetachedSession(T('{laptop}'), [], 'unused')
        stream.command = [sys.executable, '-c', 'import time; time.sleep(30)']
        with self.assertRaises(TimeoutError):
            stream.exchange({'action': 'status'}, timeout=.1)
        self.assertIsNone(stream.process)

    def test_laptop_job_resumes_a_stream_after_losing_ssh(self):
        backend = heavy.SSHBackend(T('{laptop}'), {}, {})
        replies = [{'state': 'running', 'offset': 9},
                   ConnectionError('lost stream'),
                   {'state': 'finished', 'exit': 7, 'offset': 9}]
        with mock.patch.object(heavy.ssh_transport, 'DetachedSession') as stream, \
                mock.patch.object(backend, '_ssh') as legacy, \
                mock.patch.object(heavy, 'time', fast_tools.SkippedTime()), mock.patch.object(heavy, 'queue_note'):
            stream.return_value.exchange.side_effect = replies
            self.assertEqual(backend.run({'job_id': 'J1'}, b''), 7)
        self.assertEqual([c.args[0]['action'] for c in stream.return_value.exchange.call_args_list],
                         ['start', 'status', 'status'])
        self.assertEqual([c.args[0].get('offset') for c in stream.return_value.exchange.call_args_list],
                         [None, 9, 9])
        stream.return_value.close.assert_called_once()
        legacy.assert_not_called()

    def test_laptop_job_uses_the_legacy_protocol_with_an_old_runner(self):
        backend = heavy.SSHBackend(T('{laptop}'), {}, {})
        reply = subprocess.CompletedProcess([], 0, json.dumps({'state': 'finished', 'exit': 7}), '')
        with mock.patch.object(heavy.ssh_transport, 'DetachedSession') as stream, \
                mock.patch.object(backend, '_ssh', return_value=reply) as legacy:
            stream.return_value.exchange.side_effect = heavy.ssh_transport.DetachedStreamUnsupported
            self.assertEqual(backend.run({'job_id': 'J1'}, b''), 7)
        self.assertEqual(json.loads(legacy.call_args.kwargs['input'])['action'], 'start')

    def test_cpu_sample_uses_a_clock_shared_by_runner_processes(self):
        ticks = [100, 50, 25, 0]
        with mock.patch.object(remote, "LINUX", False), mock.patch.object(remote, "HostCounters") as reader, \
                mock.patch.object(remote.time, "time", return_value=1700000123.0), \
                mock.patch.object(remote.time, "monotonic", return_value=1.2):
            reader.return_value.cpu_ticks.return_value = ticks
            self.assertEqual(remote.cpu_tick_sample(), [1700000123.0, ticks])


    def test_new_runner_keeps_data_base_when_imported_from_internal_disk(self):
        with tempfile.TemporaryDirectory() as folder:
            runtime = Path(folder) / 'internal/bin'
            runtime.mkdir(parents=True)
            installed_runner.install(runtime / 'cr_remote.py')
            data = Path(folder) / 'data'
            answer = subprocess.check_output([sys.executable, '-c',
                'import sys; sys.path.insert(0, sys.argv[1]); import cr_remote as r; print(r.BASE); print(r.JOB_ROOT_CONF)', str(runtime)],
                env=dict(os.environ, CR_REMOTE_BASE=str(data)), text=True)
            self.assertEqual(answer.splitlines(), [str(data), str(data / 'job-root-base')])

    def test_entry_repair_does_not_skip_cancellation(self):
        be = self.backend()
        ok = subprocess.CompletedProcess([], 0, json.dumps({'state': 'finished', 'group_ended': True}), '')
        bad = subprocess.CompletedProcess([], 2, '', 'missing script')
        with mock.patch.object(be, '_ssh', side_effect=[bad, ok]) as ssh, \
             mock.patch.object(be, 'push_runner', return_value=True) as push:
            self.assertEqual(be.cancel_and_confirm('J1'), 'group_ended')
        push.assert_called_once()
        self.assertEqual(ssh.call_count, 2)
        for call in ssh.call_args_list:
            self.assertEqual(json.loads(call.kwargs['input'])['action'], 'cancel')

    def test_failed_repair_keeps_retry_blocked(self):
        be = self.backend()
        with mock.patch.object(be, '_ssh', return_value=subprocess.CompletedProcess([], 2, '', 'missing')), \
             mock.patch.object(be, 'push_runner', return_value=False):
            self.assertFalse(be.cancel_and_confirm('J1'))

    def test_partition_during_runner_repair_fails_cancel_without_raising(self):
        clock = fast_tools.SkippedTime()
        with tempfile.TemporaryDirectory() as data, mock.patch.object(heavy, "DATA", data), \
                mock.patch.object(heavy, "time", clock), mock.patch.object(heavy.retry, "time", clock):
            be = PartitionedBackend(data)
            with self.assertRaisesRegex(RuntimeError, "prepare-runner on partitioned failed"):
                be.push_runner(timeout=4)
            self.assertTrue(clock.sleeps)
            self.assertLessEqual(sum(clock.sleeps), 4)
            self.assertFalse(be.cancel_and_confirm("J1"))
        self.assertTrue(be.cancel_runner_repaired)

    def missing_cancel(self, folder, contained):
        base = Path(folder)
        (base / 'owners').mkdir(exist_ok=True)
        (base / 'owners/J1.json').write_text(json.dumps({'job': 'J1', 'root': str(base / 'root'), 'pgid': 12345, 'runner_pid': 999999999}))
        out = io.StringIO()
        with mock.patch.object(remote, 'BASE', folder), \
             mock.patch.object(remote, 'ensure_dirs'), \
             mock.patch.object(remote, 'job_contain', return_value=contained) as contain, \
             mock.patch.object(sys, 'stdin', io.StringIO(json.dumps({'action': 'cancel', 'job': 'J1'}))), \
             contextlib.redirect_stdout(out):
            remote.cmd_detached()
        contain.assert_called_once()
        return json.loads(out.getvalue())

    def test_missing_supervisor_cannot_retry_while_the_runner_can_start_a_command(self):
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(remote.os, 'kill'):
            base = Path(folder)
            (base / 'owners').mkdir()
            (base / 'owners/J1.json').write_text(json.dumps({'job': 'J1', 'root': str(base), 'runner_pid': 42}))
            out = io.StringIO()
            with mock.patch.object(remote, 'BASE', folder), mock.patch.object(remote, 'ensure_dirs'), \
                 mock.patch.object(remote, 'job_contain') as contain, \
                 mock.patch.object(sys, 'stdin', io.StringIO(json.dumps({'action': 'cancel', 'job': 'J1'}))), \
                 contextlib.redirect_stdout(out):
                remote.cmd_detached()
            self.assertEqual(json.loads(out.getvalue())['state'], 'missing')
            contain.assert_not_called()

    @unittest.skipUnless(sys.platform == 'darwin', 'real Mac process containment')
    def test_missing_supervisor_cancel_ends_the_remaining_command_group(self):
        with tempfile.TemporaryDirectory() as folder:
            child = subprocess.Popen(['/bin/sleep', '60'], start_new_session=True)
            reaper = threading.Thread(target=child.wait, daemon=True)
            reaper.start()
            try:
                base = Path(folder)
                (base / 'owners').mkdir()
                (base / 'owners/J1.json').write_text(json.dumps({'job': 'J1', 'root': str(base / 'root'),
                    'runner_pid': 999999999, 'pgid': child.pid, 'pgid_at': time.time()}))
                out = io.StringIO()
                with mock.patch.object(remote, 'BASE', folder), \
                     mock.patch.object(remote, 'JOB_PIDS_DIR', str(base / 'job-pids')), \
                     mock.patch.object(remote, 'CONTAIN_LOG', str(base / 'containment.jsonl')), \
                     mock.patch.object(remote, 'ensure_dirs'), \
                     mock.patch.object(sys, 'stdin', io.StringIO(json.dumps({'action': 'cancel', 'job': 'J1'}))), \
                     contextlib.redirect_stdout(out):
                    remote.cmd_detached()
                self.assertEqual(json.loads(out.getvalue())['state'], 'finished')
                self.assertLess(child.wait(timeout=5), 0)
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait()

    def test_missing_supervisor_retry_requires_no_remaining_processes(self):
        for contained, state in [({'left': []}, 'finished'), ({'left': [11]}, 'missing'),
                                 ({'error': 'unknown'}, 'missing')]:
            with self.subTest(contained=contained), tempfile.TemporaryDirectory() as folder:
                self.assertEqual(self.missing_cancel(folder, contained)['state'], state)

    def test_user_command_255_is_not_a_transport_fault(self):
        be = self.backend()
        answer = subprocess.CompletedProcess([], 0, json.dumps({'state': 'finished', 'exit': 255}), '')
        with mock.patch.object(be, '_ssh', return_value=answer):
            self.assertEqual(be.run({'job_id': 'J1'}, b''), 255)
        self.assertFalse(be.transport_failed)

    def test_confirmed_job_exit_wins_if_reconnects_triggered_a_cancel_request(self):
        be = self.backend()
        be.cfg.update(remote_reconnect_limit=1)
        def reply(**status):
            return subprocess.CompletedProcess([], 0, json.dumps(status), '')
        lost = subprocess.CompletedProcess([], 255, '', 'Connection closed')
        replies = [reply(state='running'), lost, reply(state='running'),
                   reply(state='finished', exit=137, cancel_requested=False)]
        with mock.patch.object(be, '_ssh', side_effect=replies) as ssh, \
                mock.patch.object(heavy, 'time', fast_tools.SkippedTime()), mock.patch.object(heavy, 'queue_note'):
            self.assertEqual(be.run({'job_id': 'J1'}, b''), 137)
        self.assertEqual(json.loads(ssh.call_args.kwargs['input'])['action'], 'cancel')
        self.assertFalse(be.transport_failed)

    def test_cancelling_an_exited_job_does_not_create_a_cancel_marker(self):
        with tempfile.TemporaryDirectory() as folder:
            detached = Path(folder) / 'jobs' / 'J1.remote'
            detached.mkdir(parents=True)
            (detached / 'exit').write_text('137')
            with mock.patch.object(remote, 'BASE', folder):
                status = remote.detached_reply({'action': 'cancel', 'job': 'J1'})
            self.assertEqual(status['exit'], 137)
            self.assertFalse(status['cancel_requested'])
            self.assertFalse((detached / 'cancel').exists())

    def test_missing_exit_is_a_transport_fault(self):
        be = self.backend()
        answer = subprocess.CompletedProcess([], 0, json.dumps({'state': 'missing'}), '')
        with mock.patch.object(be, '_ssh', return_value=answer):
            self.assertEqual(be.run({'job_id': 'J1'}, b''), 255)
        self.assertTrue(be.transport_failed)


class Failover(unittest.TestCase):
    def setUp(self):
        self.state = heavy.retry.Attempts(index=0, limit=2, root_job='J1')
        self.patch = mock.patch.object(heavy, '_INFRA_ATTEMPT', self.state)
        self.patch.start()
        self.addCleanup(self.patch.stop)
        self.health = mock.Mock()
        self.be = mock.Mock(name='backend')
        self.be.name = T('{mini2}')
        self.be.transport_failed = True
        self.be.prior_exit = None
        self.be.fence_until = 0.0
        self.be.cancel_and_confirm.return_value = 'contained'
        for patch in (mock.patch.object(heavy, 'infra_health', return_value=self.health),
                      mock.patch.object(heavy, 'log_job'), mock.patch.object(heavy, 'queue_note')):
            patch.start()
            self.addCleanup(patch.stop)

    def test_protocol_fault_retries_once_and_excludes_the_failed_host(self):
        rec = {'class': 'compute'}
        with self.assertRaises(heavy.InfraRetry):
            heavy.retry_remote_attempt(rec, {}, self.be, 'J1', 'missing exit', True)
        self.assertEqual(heavy._INFRA_ATTEMPT.failed_hosts, {T('{mini2}')})
        self.assertEqual(heavy._INFRA_ATTEMPT.index, 1)
        self.assertEqual(heavy._INFRA_ATTEMPT.limit, 1)
        self.health.fail.assert_not_called()
        self.be.name = T('{mini3}')
        self.assertFalse(heavy.retry_remote_attempt({'class': 'compute'}, {}, self.be, 'J2', 'missing exit', True))
        self.assertEqual(heavy._INFRA_ATTEMPT.index, 1)

    def test_unreachable_host_gets_one_retry_with_an_unconfirmed_exit_receipt(self):
        self.be.cancel_and_confirm.return_value = None
        rec = {'class': 'compute', 'command_exit': 255}
        with self.assertRaises(heavy.InfraRetry):
            heavy.retry_remote_attempt(rec, {}, self.be, 'J1', 'SSH exit 255', True)
        self.assertTrue(rec['host_fault'])
        self.assertIsNone(rec['command_exit'])
        self.assertFalse(rec['command_ended'])
        self.assertEqual(rec['exit'], 98)
        self.assertEqual(rec['ssh_retry'], {
            'job': 'J1', 'host': T('{mini2}'), 'reason': 'SSH exit 255',
            'transport_exit': 255, 'prior_exit_confirmed': False, 'prior_exit': 'fenced', 'fence_wait_s': 0.0})
        self.health.fail.assert_not_called()
        self.assertEqual(heavy._INFRA_ATTEMPT.failed_hosts, {T('{mini2}')})

    def test_transport_failover_applies_to_every_lane_even_at_zero_retry_budget(self):
        for lane in ('work', 'batch', 'gate', 'hotfix', 'release', 'revert'):
            with self.subTest(lane=lane), mock.patch.object(
                    heavy, '_INFRA_ATTEMPT', heavy.retry.Attempts(index=0, limit=0, root_job='J1')):
                rec = {'class': 'compute', 'queue_lane': lane, 'hard_pin': True}
                with self.assertRaises(heavy.InfraRetry):
                    heavy.retry_remote_attempt(rec, {}, self.be, 'J1', 'missing exit', True)
                self.assertEqual(rec['retry_placement'], 'other_host')
                self.assertEqual(heavy._INFRA_ATTEMPT.failed_hosts, {T('{mini2}')})

    def test_a_confirmed_cancel_requires_no_second_cancel_call(self):
        self.be.prior_exit = 'contained'
        rec = {'class': 'compute'}
        with self.assertRaises(heavy.InfraRetry):
            heavy.retry_remote_attempt(rec, {}, self.be, 'J1', 'SSH transport failure', True)
        self.assertTrue(rec['ssh_retry']['prior_exit_confirmed'])
        self.be.cancel_and_confirm.assert_not_called()


class CountingLoopback(LoopbackBackend):
    def __init__(self, *args, fail_at=()):
        super().__init__(*args)
        self.calls, self.fail_at, self.at_call = [], set(fail_at), {}

    def _ssh(self, cmd, timeout=20, mux=True, **kwargs):
        self.calls.append(cmd)
        self.at_call.get(len(self.calls), lambda: None)()
        if len(self.calls) in self.fail_at:
            return subprocess.CompletedProcess(cmd, 255, '', 'Connection closed by remote host')
        return super()._ssh(cmd, timeout=timeout, mux=mux, **kwargs)

    def sessions(self, action):
        return sum(1 for cmd in self.calls if cmd.endswith(' ' + action))


class HeldStatus(unittest.TestCase):
    """New client and new runner: one held exchange per job change; new client and older runner: the 1 s poll."""
    PREPARE_NOTE = re.compile(r'^\[heavy@[^\]]+\] prepare took [0-9.]+s\n', re.M)

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.home = Path(folder.name)
        self.copy = dict(mode="shadow", ignored="keep", git_state="off", runtime_stray_dirs=[".wrangler"])
        self.clock = fast_tools.SkippedTime()
        for patch in (mock.patch.object(heavy, 'queue_note'), mock.patch.object(heavy, 'warn'),
                      mock.patch.object(heavy, 'time', self.clock),
                      mock.patch.object(heavy, 'caller_end_receipt', return_value={})):
            patch.start()
            self.addCleanup(patch.stop)

    def backend(self, old_runner=False, **kwargs):
        source = self.home / ('old-runner.py' if old_runner else 'runner.py')
        text = Path(heavy.REMOTE_SCRIPT).read_text()
        if old_runner:
            text = text.replace('held_reply(json.load(sys.stdin), detached_reply, detached_dir, BASE)',
                                'detached_reply(json.load(sys.stdin))').replace(
                'held_reply(json.loads(line), detached_reply, detached_dir, BASE)', 'detached_reply(json.loads(line))')
            self.assertFalse('held_reply(json' in text, 'the older runner answers every request at once')
        source.write_text(text)
        with mock.patch.object(heavy, 'REMOTE_SCRIPT', str(source)):
            backend = CountingLoopback(self.home, 'runtime-' + source.stem, {"enabled": False, "floor_gb": 20},
                                       self.copy, **kwargs)
        backend.cfg['machines'] = {'fixture': {'platform': 'linux' if sys.platform.startswith('linux') else 'darwin'}}
        self.assertTrue(backend.push_runner())
        node_bin = Path(backend.base) / 'node' / 'v22.23.4' / 'bin'
        node_bin.mkdir(parents=True, exist_ok=True)
        (node_bin / 'node').touch()
        backend.calls.clear()
        return backend

    def run_job(self, backend, job, code):
        header = {'job_id': job, 'wt_name': 'held-' + job[-4:], 'rel_cwd': '.', 'default_node': '22.23.4',
                  'no_install': True, 'cpus': 1, 'argv': [sys.executable, '-c', code]}
        out = io.BytesIO()
        with mock.patch.object(sys, 'stdout', io.TextIOWrapper(out)):
            started = self.clock.monotonic()
            rc = backend.run(header, b'')
            ended = self.clock.monotonic()
            output = out.getvalue().decode()
        exit_file = Path(backend.base) / 'jobs' / (job + '.remote') / 'exit'
        return rc, output, started, ended, exit_file

    def test_a_short_job_takes_one_held_session_and_returns_its_end_reads(self):
        backend = self.backend()
        rc, output, _, _, _ = self.run_job(
            backend, '20261209000000-aa01', 'import time; time.sleep(0.4); print("held-done")')
        notes = self.PREPARE_NOTE.findall(output)
        self.assertIn((rc, backend.sessions('detached')), [(0, 1), (0, 2)] if notes else [(0, 1)], backend.calls)
        self.assertEqual(self.PREPARE_NOTE.sub('', output), 'held-done\n')
        self.assertNotIn(1, self.clock.sleeps, 'a held reply needs no legacy poll')
        self.assertIn('wait_s', backend.end_reply)
        self.assertGreater(backend.end_resources('20261209000000-aa01')['wall_s'], 0.3)
        reading = heavy.probe_reading(backend.end_reply)
        self.assertRegex(reading.stdout.splitlines()[0], r'^\S+\s+\d+\s+\d+\s+\d+')
        self.assertEqual(len(backend.calls), backend.sessions('detached'), 'resources came with the finished reply')

    def test_an_older_runner_keeps_the_one_second_poll_and_the_separate_reads(self):
        backend = self.backend(old_runner=True)
        rc, output, _, _, _ = self.run_job(
            backend, '20261209000000-aa02', 'import time; time.sleep(0.4); print("old-done")')
        self.assertEqual(rc, 0)
        self.assertIn('old-done', output)
        self.assertGreaterEqual(backend.sessions('detached'), 2)
        self.assertEqual(self.clock.sleeps, [1] * (backend.sessions('detached') - 1), 'one second between polls')
        self.assertIsNone(heavy.probe_reading(backend.end_reply))
        self.assertGreater(backend.end_resources('20261209000000-aa02')['wall_s'], 0.3)
        self.assertTrue(backend.calls[-1].startswith('cat '), 'resources read over SSH')

    def test_a_streaming_job_gets_one_reply_per_output_batch(self):
        backend = self.backend()
        code = 'import time\nfor i in range(15):\n    print("line", i, flush=True); time.sleep(0.1)'
        rc, output, started, ended, _ = self.run_job(backend, '20261209000000-aa05', code)
        self.assertEqual(rc, 0)
        self.assertEqual(self.PREPARE_NOTE.sub('', output).splitlines(), ['line %d' % i for i in range(15)])
        self.assertLessEqual(backend.sessions('detached'), (ended - started) / job_scope.HOLD_OUTPUT_S + 1,
                             backend.calls)

    def test_a_caller_signal_during_a_hold_cancels_at_once(self):
        backend, signalled = self.backend(), []

        def end_caller():
            signalled.append(self.clock.monotonic())
            os.kill(os.getpid(), signal.SIGTERM)
        backend.at_call[2] = threading.Timer(0.2, end_caller).start
        rc, _, _, ended, exit_file = self.run_job(
            backend, '20261209000000-aa03', 'import time; print("up", flush=True); time.sleep(60)')
        self.assertEqual(rc, 128 + signal.SIGTERM)
        self.assertLess(ended - signalled[0], 4, 'cancelled long before the 10 s hold ended')
        self.assertTrue(exit_file.exists(), 'the cancel ended the remote job')
        self.assertEqual(signal.getsignal(signal.SIGTERM), signal.SIG_DFL)

    def test_a_caller_signal_during_a_held_stream_cancels_over_a_separate_exchange(self):
        backend = heavy.SSHBackend(T('{laptop}'), {}, {})
        released = threading.Event()

        def exchange(request, timeout):
            if request['action'] == 'start':
                return {'state': 'running', 'offset': 0, 'wait_s': 0.1}
            released.wait(30)
            return {'state': 'finished', 'exit': 0, 'offset': 0, 'wait_s': 5}
        cancelled = subprocess.CompletedProcess([], 0, json.dumps({'state': 'finished', 'exit': 143}), '')
        timer = threading.Timer(0.5, os.kill, (os.getpid(), signal.SIGTERM))
        with mock.patch.object(heavy.ssh_transport, 'DetachedSession') as stream, \
                mock.patch.object(backend, '_ssh', return_value=cancelled) as legacy:
            stream.return_value.exchange.side_effect = exchange
            started = time.monotonic()
            timer.start()
            rc = backend.run({'job_id': 'J1'}, b'')
            elapsed = time.monotonic() - started
            released.set()
        self.assertEqual(rc, 128 + signal.SIGTERM)
        self.assertLess(elapsed, 1.5, 'the cancel did not wait for the held stream')
        self.assertEqual(json.loads(legacy.call_args.kwargs['input'])['action'], 'cancel')
        stream.return_value.close.assert_called()

    def test_a_lost_connection_during_a_hold_reconnects_and_streams_once(self):
        backend = self.backend(fail_at=(2,))
        lost = self.home / 'lost'
        backend.at_call[2] = lost.touch
        code = ('import os, time; print("first", flush=True)\n'
                'while not os.path.exists(%r): time.sleep(0.02)\nprint("second")' % str(lost))
        rc, output, _, _, _ = self.run_job(backend, '20261209000000-aa04', code)
        self.assertEqual(rc, 0)
        self.assertEqual((output.count('first'), output.count('second')), (1, 1))
        self.assertEqual(backend.transport_facts['ssh_reconnects'], 1)

    def test_a_reserve_saves_the_pending_acknowledgments_before_it_reserves(self):
        backend, owners = self.backend(), Path(self.home / 'data' / 'owners')
        first, second = '20261209000000-aa06', '20261209000000-aa07'
        backend.storage(first, action='reserve', wt_name='held-aa06', worktree=str(self.home), copy_policy_protocol=1)
        self.run_job(backend, first, 'print("first")')
        self.assertFalse(json.loads((owners / (first + '.json')).read_text()).get('outputs_saved'))
        reply = backend.storage(second, action='reserve', wt_name='held-aa07', worktree=str(self.home),
                                copy_policy_protocol=1, acknowledgments=[{'job': first, 'copied_bytes': 0, 'pulls': []}])
        self.assertEqual(reply['acknowledgments'], [{'job': first, 'action': 'outputs-saved'}])
        self.assertTrue(json.loads((owners / (first + '.json')).read_text())['outputs_saved'])

    def test_hold_ends_by_the_long_job_limit(self):
        backend = self.backend()
        backend.long_watch = mock.Mock(rule={'max_run_s': 5}, fired=False, command_s=4.5)
        self.assertEqual(backend.hold_fields({})['wait_s'], 0.5)
        backend.long_watch.fired = True
        self.assertEqual(backend.hold_fields({})['wait_s'], heavy.REMOTE_HOLD_S)
        self.assertEqual(backend.hold_fields({'report_gate_start': True})['wake_phase'], 'execution')

    def hold(self, change, at):
        directory = self.home / 'jobs' / 'J1.remote'
        directory.mkdir(parents=True)
        (directory / 'pid').write_text(str(os.getpid()))
        (directory / 'log').write_bytes(b'')
        alive = job_scope.hold_supervisor(str(directory))
        self.addCleanup(alive.close)
        now = 0.0
        changed = None

        def advance(seconds):
            nonlocal now, changed
            self.assertGreater(seconds, 0)
            now += seconds
            if changed is None and now >= at:
                change(directory, alive)
                changed = now

        with mock.patch.object(job_scope, 'time') as clock:
            clock.monotonic.side_effect = lambda: now
            clock.sleep.side_effect = advance
            job_scope.hold_until_change(str(directory), 0, 5, 'execution')
        shutil.rmtree(self.home / 'jobs')
        self.assertIsNotNone(changed)
        return now, now - changed

    def test_hold_wakes_within_milliseconds_of_an_exit_a_phase_or_a_lost_supervisor(self):
        changes = {'exit': lambda d, a: (d / 'exit').write_text('0'),
                   'phase': lambda d, a: (d / 'phase').write_text('execution'),
                   'supervisor': lambda d, a: a.close()}
        for name, change in changes.items():
            with self.subTest(name):
                _, after = self.hold(change, 0.3)
                self.assertEqual(after, 0)

    def test_hold_batches_new_output_for_one_second(self):
        held, _ = self.hold(lambda d, a: (d / 'log').write_bytes(b'line\n'), 0.1)
        self.assertGreaterEqual(held, job_scope.HOLD_OUTPUT_S)
        self.assertLess(held, job_scope.HOLD_OUTPUT_S + 0.2)
        held, after = self.hold(lambda d, a: (d / 'log').write_bytes(b'line\n'), 1.2)
        self.assertGreaterEqual(held, 1.2 + job_scope.HOLD_SETTLE_S, 'a last line waits briefly for the exit')
        self.assertLess(after, job_scope.HOLD_SETTLE_S + 0.2)

    def test_a_request_without_wait_gets_the_reply_of_before(self):
        reply = {'state': 'running', 'output': '', 'offset': 0}
        answer = job_scope.held_reply({'action': 'status', 'job': 'J1'}, lambda request: dict(reply), str, str(self.home))
        self.assertEqual(answer, reply)


class DeadLanProbe(unittest.TestCase):
    """A `Match host ... exec` LAN probe that failed is paid once a minute, not on every ssh call."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.home = Path(folder.name)
        self.runs = self.home / 'runs'
        probe = 'echo x >> %s; exit %%d' % self.runs
        self.config = self.home / 'config'
        self.config.write_text(
            'Match host fixture exec "%s"\n  HostName 192.0.2.41\n\n' % (probe % 1) +
            'Match host other exec "%s"\n  HostName 192.0.2.42\n\n' % (probe % 1) +
            'Host fixture\n  HostName fallback.invalid\n')
        for patch in (mock.patch.object(heavy, 'SSH_CONFIG', str(self.config)),
                      mock.patch.object(heavy, 'CACHE', str(self.home / 'cache'))):
            patch.start()
            self.addCleanup(patch.stop)

    def test_a_failed_probe_is_skipped_and_ssh_takes_the_fallback(self):
        backend = heavy.SSHBackend('fixture', {}, {})
        first, second = backend.ssh_options(), backend.ssh_options()
        self.assertEqual(first, second, 'one stable config path for the transport key')
        self.assertEqual(self.runs.read_text().count('x'), 1, 'probed once, then reused')
        derived = Path(first[1]).read_text()
        self.assertIn('Match host fixture exec "/usr/bin/false"\n  HostName 192.0.2.41', derived)
        self.assertIn('Match host other exec "echo', derived, 'other hosts keep their probe')
        self.assertEqual(derived.replace('"/usr/bin/false"', '"%s"' % ('echo x >> %s; exit 1' % self.runs), 1),
                         self.config.read_text())
        with mock.patch.object(heavy.time, 'time', return_value=time.time() + 61):
            backend.ssh_options()
        self.assertEqual(self.runs.read_text().count('x'), 2, 'probed again after a minute')

    def test_a_passing_probe_stays_for_ssh_to_check(self):
        self.config.write_text(self.config.read_text().replace('exit 1', 'exit 0'))
        options = heavy.SSHBackend('fixture', {}, {}).ssh_options()
        self.assertEqual(Path(options[1]).read_text(), self.config.read_text())

    def test_a_config_without_probes_is_used_as_it_is(self):
        self.config.write_text('Host fixture\n  HostName fallback.invalid\n')
        self.assertEqual(heavy.SSHBackend('fixture', {}, {}).ssh_options()[:2], ['-F', str(self.config)])
        self.assertFalse((self.home / 'cache').exists())
