"""lanes.<lane>.max_run_s limits a lane's command time. The live config limits only the release lane; the
work-lane warning is gone, and work jobs still record their command and setup time.

Warn mode reports the overrun and lets the job continue. Enforce mode cancels
the job and returns exit 80. The --long option records a reason for an exemption.
"""
import io
import json
import os
import sys
import subprocess
import tempfile
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

with open(os.path.join(ROOT, "config", "routing.json")) as _stream:
    LIVE = json.load(_stream)


def cfg(mode="warn", limit=600):
    c = json.loads(json.dumps(LIVE))
    c.setdefault("lanes", {})["work"] = dict(mode=mode, max_run_s=limit)      # a lane rule of the test, not the live config
    return c


def rec(**extra):
    out = {"cmd": "npm test", "project": T("example/{web}"), "repo": T("example__{web}"), "task": "task-1"}
    out.update(extra)
    return out


class Env(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.log = os.path.join(self.tmp.name, "long-jobs.jsonl")
        for p in (mock.patch.object(heavy, "LONG_JOBS_LOG", self.log),
                  mock.patch.object(heavy, "ciq_client", mock.Mock()),
                  mock.patch.dict(os.environ, {}, clear=False)):
            p.start()
            self.addCleanup(p.stop)
        for key in ("COMPUTE_LANE", "COMPUTE_LONG"):
            os.environ.pop(key, None)

    def lines(self):
        with open(self.log) as stream:
            return [json.loads(line) for line in stream]


class Rule(Env):
    def test_live_config_has_no_work_lane_limit(self):
        self.assertIsNone(heavy.long_job_rule(LIVE, rec()))
        self.assertEqual(heavy.long_job_rule(cfg(), rec()), {"max_run_s": 600.0, "mode": "warn", "lane": "work"})

    def test_a_work_job_without_a_limit_records_its_time_and_gets_no_warning(self):
        watch = heavy.long_job_watch(LIVE, rec(), "J0", T("{linux1}"))
        with mock.patch("sys.stderr", new_callable=io.StringIO) as err:
            watch.observe(dict(command_s=4000, running=True, setup_phases={"dependency_setup_s": 900}))
            self.assertEqual(watch.stop(0), 0)
        self.assertEqual(err.getvalue(), "")
        self.assertEqual((watch.rec["command_s"], watch.rec["setup_s"]), (4000, 900))
        self.assertNotIn("long", watch.rec)
        self.assertFalse(os.path.exists(self.log))

    def test_only_the_work_lane(self):
        self.assertIsNone(heavy.long_job_rule(cfg(), rec(preland=True)))
        self.assertIsNone(heavy.long_job_rule(cfg(), rec(named_lane="batch")))
        self.assertIsNone(heavy.long_job_rule(cfg(mode="off"), rec()))
        self.assertIsNone(heavy.long_job_rule(cfg(limit=0), rec()))


class Warn(Env):
    def test_warn_line_log_and_queue_event_and_the_job_goes_on(self):
        cancel = mock.Mock()
        watch = heavy.long_job_watch(cfg(), rec(), "J1", T("{linux1}"), cancel=cancel)
        with mock.patch("sys.stderr", new_callable=io.StringIO) as err:
            watch.observe(dict(command_s=600, running=True))
            watch.observe(dict(command_s=610, running=True))
        text = err.getvalue()
        self.assertEqual(text.count("[heavy]"), 1)
        self.assertIn("has run 10 min", text)
        self.assertEqual(watch.stop(0), 0)
        cancel.assert_not_called()
        self.assertEqual(self.lines()[-1]["ev"], "long")
        heavy.ciq_client.event.assert_called_once()
        self.assertEqual(heavy.ciq_client.event.call_args[0][0], "long")
        self.assertTrue(watch.rec["long"]["fired"])

    def test_sample_at_the_limit_triggers_the_rule(self):
        watch = heavy.long_job_watch(cfg(limit=10), rec(), "J2", T("{linux1}"))
        watch.observe(dict(command_s=9))
        self.assertFalse(watch.fired)
        with mock.patch("sys.stderr", new_callable=io.StringIO):
            watch.observe(dict(command_s=10))
        self.assertTrue(watch.fired)
        self.assertEqual(watch.stop(1), 1)

    def test_a_short_job_gets_nothing(self):
        watch = heavy.long_job_watch(cfg(limit=60), rec(), "J3", T("{linux1}"))
        self.assertEqual(watch.stop(0), 0)
        self.assertFalse(watch.fired)
        self.assertFalse(os.path.exists(self.log))


class Enforce(Env):
    def test_enforce_cancels_and_exits_80(self):
        cancel = mock.Mock(return_value=True)
        watch = heavy.long_job_watch(cfg(mode="enforce"), rec(), "J4", T("{linux1}"), cancel=cancel)
        with mock.patch("sys.stderr", new_callable=io.StringIO) as err:
            watch.observe(dict(command_s=600, running=True))
        cancel.assert_called_once_with("J4")
        self.assertIn("ended at 10 min", err.getvalue())
        self.assertIn("exit 80", err.getvalue())
        self.assertEqual(watch.stop(143), heavy.LONG_JOB_EXIT)
        self.assertEqual(heavy.LONG_JOB_EXIT, 80)
        self.assertEqual(self.lines()[0]["ev"], "long_enforced")

    def test_long_flag_exempts_and_logs_the_reason(self):
        os.environ["COMPUTE_LONG"] = T("full {Web} browser proof for the release")
        cancel = mock.Mock()
        watch = heavy.long_job_watch(cfg(mode="enforce"), rec(), "J5", T("{linux1}"), cancel=cancel)
        with mock.patch("sys.stderr", new_callable=io.StringIO) as err:
            watch.observe(dict(command_s=600, running=True))
        self.assertEqual(err.getvalue(), "")
        cancel.assert_not_called()
        self.assertEqual(watch.stop(0), 0)
        row = self.lines()[0]
        self.assertEqual((row["ev"], row["reason"]), ("long_allowed", T("full {Web} browser proof for the release")))


class CommandClock(Env):
    def run_attempt(self, replies, mode="enforce"):
        record = rec()
        host = T("{linux1}")
        backend = heavy.SSHBackend(host, {"base_dir": "/fixture"}, {})
        cancel = mock.Mock()
        watch = heavy.long_job_watch(cfg(mode=mode, limit=10), record, "J1", host, cancel=cancel)
        backend.long_watch = watch
        ssh = [subprocess.CompletedProcess([], 0, json.dumps(reply), "") if reply else
               subprocess.CompletedProcess([], 255, "", "lost connection") for reply in replies]
        with mock.patch.object(backend, "_ssh", side_effect=ssh), mock.patch.object(backend, "remote_command"), \
                mock.patch.object(heavy.time, "sleep"), mock.patch.object(heavy, "queue_note"), \
                mock.patch("sys.stderr", new_callable=io.StringIO) as err:
            rc = watch.stop(backend.run({"job_id": "J1"}, b""))
        return rc, record, cancel, err.getvalue()

    def test_long_setup_short_command(self):
        def elapsed(seconds=None, running=False):
            return dict(command_s=seconds, running=running, setup_phases={"dependency_setup_s": 25})
        rc, record, cancel, warning = self.run_attempt([
            dict(state="running", command_timing=elapsed()),
            dict(state="running", command_timing=elapsed(1, True)),
            dict(state="finished", exit=0, command_timing=elapsed(2)),
        ])
        cancel.assert_not_called()
        self.assertEqual(rc, 0)
        self.assertFalse(record["long"]["fired"])
        self.assertEqual(record.get("command_s"), 2)
        self.assertEqual(record.get("setup_s"), 25)
        self.assertEqual(record.get("setup_phases"), {"dependency_setup_s": 25})
        self.assertEqual(warning.splitlines(), [
            "[heavy] dependency preparation took 25 s on %s; this is the host, not your command" % T("{linux1}")])
        with mock.patch("sys.stdout", new_callable=io.StringIO) as out:
            heavy.cmd_long_report([])
        self.assertIn("command 2 s, setup 25 s", out.getvalue())

    def test_long_command_keeps_enforcement_and_explicit_exemption(self):
        replies = [
            dict(state="running", command_timing=dict(command_s=1, running=True)),
            dict(state="running", command_timing=dict(command_s=11, running=True)),
            dict(state="finished", exit=0, command_timing=dict(command_s=12, running=False)),
        ]
        for reason, expected, event in ((None, 80, "long_enforced"), ("full proof", 0, "long_allowed")):
            with self.subTest(reason=reason):
                if reason:
                    os.environ["COMPUTE_LONG"] = reason
                rc, record, cancel, warning = self.run_attempt(replies)
                self.assertEqual(rc, expected)
                self.assertEqual(record.get("command_s"), 12)
                self.assertTrue(record["long"]["fired"])
                self.assertEqual(self.lines()[-1]["ev"], event)
                if reason:
                    cancel.assert_not_called()
                    self.assertEqual(warning, "")
                else:
                    cancel.assert_called_once_with("J1")
                    self.assertIn("exit 80", warning)

    def test_reconnect_does_not_charge_command_clock(self):
        replies = [
            dict(state="running", command_timing=dict(command_s=3, running=True)),
            None,
            dict(state="running", command_timing=dict(command_s=33, running=True)),
            dict(state="finished", exit=0, command_timing=dict(command_s=35, running=False)),
        ]
        rc, record, cancel, warning = self.run_attempt(replies)
        self.assertEqual(rc, 0)
        self.assertEqual(record.get("command_s"), 5)
        self.assertEqual(record.get("reconnect_command_s"), 30)
        self.assertFalse(record["long"]["fired"])
        cancel.assert_not_called()
        self.assertEqual(warning, "")


class Report(Env):
    def test_daily_list_per_project(self):
        with open(self.log, "w") as stream:
            for job, repo, reason in (("A", T("example__{app}"), None), ("B", T("example__{app}"), "x"),
                                      ("C", T("example__{web}"), None)):
                stream.write(json.dumps({"ts": "2026-01-14T05:00:00+00:00", "job": job, "repo": repo, "ev": "long",
                                         "reason": reason, "cmd": "npm test"}) + "\n")
            stream.write(json.dumps({"ts": "2026-01-13T05:00:00+00:00", "job": "D", "repo": "x", "ev": "long"}) + "\n")
        with mock.patch("sys.stdout", new_callable=io.StringIO) as out:
            self.assertEqual(heavy.cmd_long_report(["2026-01-14"]), 0)
        text = out.getvalue()
        self.assertIn(T("example__{app}: 2 job(s), 1 with --long"), text)
        self.assertIn(T("example__{web}: 1 job(s)"), text)
        self.assertNotIn(" D ", text)



if __name__ == "__main__":
    unittest.main()
