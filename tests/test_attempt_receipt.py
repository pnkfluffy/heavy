import contextlib
import dataclasses
import io
import json
import os
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(__file__)), "router"))
import heavy
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


class AttemptReceipt(unittest.TestCase):
    def test_caller_identity_in_attempt_queue_state_and_job_log(self):
        scope = T("{agent}-w501-j42-1234abcd.scope")
        expected = dict(caller_scope=scope, caller_worker=501, caller_task=42)
        for unit, identity in ((scope, expected), (scope + ".old", {}), ("other.scope", {})):
            with self.subTest(unit=unit), tempfile.TemporaryDirectory() as folder:
                path = os.path.join(folder, "attempt.json")
                job_log = os.path.join(folder, "jobs.log")
                state = os.path.join(folder, "queue-state", "%d.json" % os.getpid())
                stdout = io.StringIO()
                real_open = open

                def open_cgroup(filename, *args, **kwargs):
                    if filename == "/proc/self/cgroup":
                        return io.StringIO("0::/app.slice/" + unit + "\n")
                    return real_open(filename, *args, **kwargs)

                def routed():
                    def check(record):
                        self.assertEqual({key: record[key] for key in expected if key in record}, identity)
                        self.assertEqual(record["job"], "job")

                    heavy.attempt_receipt("job")
                    with open(path) as stream:
                        check(json.load(stream))
                    heavy.write_job_state("queued")
                    heavy.publish_queue_identity({"job": "job"})
                    heavy.write_job_state("running", T("{mini1}"))
                    with open(state) as stream:
                        check(json.load(stream))
                    heavy.log_job({"job": "job", "exit": 0, "host": T("{mini1}")})
                    with open(path) as stream:
                        check(json.load(stream))
                    with open(job_log) as stream:
                        check(json.load(stream))
                    with open(heavy.TIMING_LOG) as stream:
                        self.assertEqual(json.load(stream)["job"], "job")
                    return 0

                with mock.patch.dict(os.environ, {"HEAVY_ATTEMPT_FILE": path}), \
                        mock.patch.multiple(heavy, DATA=folder, LOG=job_log,
                                            TIMING_LOG=os.path.join(folder, "jobs-timing.log"), _REF_JOB={}), \
                        mock.patch("builtins.open", side_effect=open_cgroup), \
                        mock.patch.object(heavy, "_main_routed", side_effect=routed), \
                        mock.patch.object(heavy, "caller_tmp_setup"), mock.patch.object(heavy, "ensure_cache"), \
                        contextlib.redirect_stdout(stdout):
                    self.assertEqual(heavy.main(), 0)
                self.assertEqual(stdout.getvalue(), "")

    def test_origin_in_submit_and_run_receipts(self):
        for platform, cgroup, env, tty, labels, parent_table, expected in (
            ("linux", "/system.slice/cr-pr-gate.service/leaf", {}, False, "", "", "cr-pr-gate.service"),
            ("linux", "/user.slice/review-ctl@6.service", {}, False, "", "", "review-ctl@6.service"),
            ("linux", "/app.slice/project-batcher.service", {}, False, "", "", "project-batcher.service"),
            ("linux", "/app.slice/" + T("{agent}-w501-j42-1234abcd.scope"), {}, False, "", "",
             T("{agent}-w501-j42-1234abcd.scope")),
            ("linux", "/user.slice/session-3.scope", {}, True, "", "", "shell"),
            ("linux", "/", {}, False, "", "", "unknown"),
            ("linux", "/", {"HEAVY_LAND": "1"}, False, "", "", "land"),
            ("linux", "/", {"LAND_PROJECT": "example"}, False, "", "", "land-example"),
            ("linux", "/", {"HEAVY_GATE_REPO": "team/repo"}, False, "", "", "cr-pr-gate"),
            ("darwin", "", {}, False, "90 0 com.example.gate", "91 90 /bin/sh\n90 1 /bin/runner",
             "com.example.gate"),
            ("darwin", "", {}, False, f"{os.getpid()} 0 com.example.direct", "1 0 launchd",
             "com.example.direct"),
            ("darwin", "", {}, False, "91 0 0xdeadbeef.anonymous.runner", "91 1 /path/to/runner", "runner"),
            ("darwin", "", {}, True, "90 0 com.apple.Terminal", "91 90 /bin/zsh\n90 1 Terminal", "shell"),
        ):
            with self.subTest(platform=platform, expected=expected), tempfile.TemporaryDirectory() as folder:
                path = os.path.join(folder, "attempt.json")
                log = os.path.join(folder, "jobs.log")
                state = os.path.join(folder, "queue-state", "%d.json" % os.getpid())
                real_open = open

                def open_cgroup(filename, *args, **kwargs):
                    if filename == "/proc/self/cgroup":
                        return io.StringIO("0::" + cgroup + "\n")
                    return real_open(filename, *args, **kwargs)

                def process_output(argv, **kwargs):
                    return labels if argv[0] == "/bin/launchctl" else parent_table

                def routed():
                    heavy.write_job_state("queued")
                    heavy.publish_queue_identity({"job": "job"})
                    heavy.log_queue_identity("job", False, False)
                    heavy.attempt_receipt("job")
                    for receipt in (os.path.join(folder, "queue.log"), state, path):
                        with open(receipt) as stream:
                            self.assertEqual(json.load(stream).get("caller_origin"), expected)
                    heavy.log_job({"job": "job", "exit": 0})
                    for receipt in (log, path):
                        with open(receipt) as stream:
                            self.assertEqual(json.load(stream).get("caller_origin"), expected)
                    return 0

                with mock.patch.dict(os.environ, dict(env, HEAVY_ATTEMPT_FILE=path), clear=True), \
                        mock.patch.multiple(heavy, DATA=folder, LOG=log,
                                            TIMING_LOG=os.path.join(folder, "jobs-timing.log"), _REF_JOB={}), \
                        mock.patch.object(sys, "platform", platform), \
                        mock.patch.object(os, "getppid", return_value=91), \
                        mock.patch.object(os, "isatty", return_value=tty), \
                        mock.patch("subprocess.check_output", side_effect=process_output), \
                        mock.patch("builtins.open", side_effect=open_cgroup), \
                        mock.patch.object(heavy, "_main_routed", side_effect=routed), \
                        mock.patch.object(heavy, "caller_tmp_setup"), mock.patch.object(heavy, "ensure_cache"):
                    self.assertEqual(heavy.main(), 0)

    def test_queue_client_receives_the_captured_origin(self):
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with open(os.path.join(root, "config", "routing.json")) as stream:
            cfg = json.load(stream)
        queue = mock.Mock()

        def storage_ready(*args, **kwargs):
            heavy.ciq_pass("compute", None, False, None, 0, [2], [], {}, {}, [], {}, cfg={})
            return "fixture", "admitted", 2, None

        with tempfile.TemporaryDirectory() as folder, \
                mock.patch.object(sys, "argv", ["heavy", "where", "--", "true"]), \
                mock.patch.dict(os.environ, COMPUTE_CALLER=heavy.LEGACY_OWNER), \
                mock.patch.multiple(heavy, DATA=folder, LOG=os.path.join(folder, "jobs.log"),
                                    TIMING_LOG=os.path.join(folder, "jobs-timing.log"),
                                    LOCAL_RUN=folder, _GATE_JOB=heavy.job_record.Job(), _REF_JOB={}, ciq_client=queue), \
                mock.patch.object(heavy, "_INFRA_ATTEMPT", dataclasses.replace(heavy._INFRA_ATTEMPT, root_job=None)), \
                mock.patch.object(heavy, "load_cfg", return_value=cfg), \
                mock.patch.object(heavy, "caller_identity", return_value={"caller_origin": "review.service"}), \
                mock.patch.object(heavy, "ensure_cache"), mock.patch.object(heavy, "caller_tmp_setup"), \
                mock.patch.object(heavy, "storage_ready", side_effect=storage_ready), \
                mock.patch.object(heavy, "busy_snapshot", return_value=({}, None)), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(heavy.main(), 0)
        self.assertEqual(queue.report.call_args.args[0].get("caller_origin"), "review.service")

    def test_agent_extension_absent_routes_silently(self):
        stderr = io.StringIO()
        attempt = heavy.retry.Attempts()
        with mock.patch.dict(sys.modules, {"agent_run": None}), \
                mock.patch.object(heavy, "_INFRA_ATTEMPT", attempt), contextlib.redirect_stderr(stderr):
            self.assertIsNone(heavy.agent_inplace.enter(heavy, {}, [], [], {"root": None}))
        self.assertEqual(stderr.getvalue(), "")
        self.assertIsNone(attempt.routed_reason)

    def test_routed_reason_matches_the_decision_in_submit_and_run_receipts(self):
        call = heavy.agent_inplace.Call(lane="work", home=True, home_name=heavy.AGENT_HOME_HOST,
                                        host_os="linux", os="darwin", os_asked=True)
        reason = "asks for --os darwin; %s is linux" % call.home_name
        with tempfile.TemporaryDirectory() as folder:
            attempt = os.path.join(folder, "attempt.json")
            log = os.path.join(folder, "jobs.log")
            stderr = io.StringIO()
            extensions = {"agent_run": object(), "agent_shim": SimpleNamespace(load_config=dict)}
            with mock.patch.dict(sys.modules, extensions), \
                    mock.patch.dict(os.environ, {"HEAVY_ATTEMPT_FILE": attempt}), \
                    mock.patch.multiple(heavy, DATA=folder, LOG=log,
                                            TIMING_LOG=os.path.join(folder, "jobs-timing.log"), _REF_JOB={}, _INFRA_ATTEMPT=heavy.retry.Attempts()), \
                    mock.patch.object(heavy.agent_inplace, "facts", return_value=call), contextlib.redirect_stderr(stderr):
                heavy.agent_inplace.enter(heavy, {}, [], [], {"root": None})
                self.assertEqual(stderr.getvalue(), "[heavy] routed, not in place: %s\n" % reason)

                for index, job in enumerate(("first", "retry")):
                    heavy._INFRA_ATTEMPT.index = index
                    if index:
                        heavy.agent_inplace.enter(heavy, {}, [], [], {"root": None})
                    heavy.write_job_state("queued")
                    heavy.log_queue_identity(job, False, False)
                    heavy.attempt_receipt(job, T("{mini1}"))
                    with open(attempt) as stream:
                        self.assertEqual(json.load(stream)["routed_reason"], reason)
                    heavy.log_job({"job": job, "exit": 0})

                for path in (os.path.join(folder, "queue.log"), log):
                    with open(path) as stream:
                        self.assertEqual([json.loads(line)["routed_reason"] for line in stream], [reason, reason])
                with open(attempt) as stream:
                    record = json.load(stream)
                self.assertEqual(record["routed_reason"], reason)
                self.assertTrue(record["terminal"])

    def test_terminal_outside_resources_are_available_to_the_caller(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "attempt.json")
            with mock.patch.dict(os.environ, {"HEAVY_ATTEMPT_FILE": path}), \
                    mock.patch.dict(heavy._OUTSIDE, {"plug": heavy.outside.Plug("fake", "/nonexistent")}):
                heavy.attempt_receipt("first", "fake")
                facts = {"command_signal": 0, "cgroup_oom_kill_delta": 1, "disk_free_bytes": 2048}
                record = {}
                heavy.record_outside_facts(record, {"resources": facts, "machine": "box-1"})
                heavy.attempt_terminal("first", "fake", record)
                with open(path) as stream:
                    receipt = json.load(stream)
                self.assertEqual((receipt.get("outside_resources"), record["fake_machine"]), (facts, "box-1"))
                heavy.attempt_receipt("job", T("{mini1}"))
                with open(path) as stream:
                    self.assertNotIn("outside_resources", json.load(stream))

    def test_receipt_is_wired_before_mini_execution(self):
        with open(heavy.__file__) as stream:
            source = stream.read()
        self.assertLess(source.index('attempt_receipt(job_id, host, remote_base='), source.index('rc = be.run(header, manifest)'))
