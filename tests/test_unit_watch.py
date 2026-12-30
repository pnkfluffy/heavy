"""Unit tests for router/unit_watch.py: event-driven user service alerting, quiet rules, and fault handling."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))

import io_state  # noqa: E402
import mini_watch  # noqa: E402
import unit_watch  # noqa: E402

CFG = {
    "enabled": True,
    "default_target": "chat:heavy",
    "owners": {
        "alpha-": "chat:alpha",
        "alpha-special.service": "chat:special",
        "beta-": "chat:beta",
    },
    "allowed_exits": {
        "batch.service": [3],
        "batch@.service": [3],
        "release-tick.service": [75],
    },
    "ignore": [
        "ci-unit-failed@*.service",
        "transient-*.service",
    ],
    "fail_hold_s": 300,
    "boot_grace_s": 900,
    "fail_burst_count": 3,
    "exit0_restart_count": 20,
    "fail_window_s": 3600,
    "recovery_hold_s": 900,
    "cooldown_s": 21600,
    "reminder_s": 86400,
    "oneshot_default_limit_s": 3600,
}


def unit_info(*, active="active", sub="running", file_state="enabled", kind="simple",
              result="success", exit_status=0, success_exits=(), invocation="",
              inactive_exit_ts=0.0, state_ts=0.0, timeout_start_s=None, runtime_max_s=None):
    return {
        "active": active, "sub": sub, "file_state": file_state, "kind": kind,
        "result": result, "exit_status": exit_status, "success_exits": list(success_exits),
        "invocation": invocation, "inactive_exit_ts": inactive_exit_ts, "state_ts": state_ts,
        "timeout_start_s": timeout_start_s, "runtime_max_s": runtime_max_s,
    }


def fail_events(unit, ts, inv, *, exit_status=1, exit_code="exited", result="exit-code"):
    return [
        {"ts": ts, "unit": unit, "inv": inv, "kind": "exit", "exit_code": exit_code, "exit_status": exit_status},
        {"ts": ts + 0.001, "unit": unit, "inv": inv, "kind": "failed", "result": result},
    ]


class OwnerAndParsing(unittest.TestCase):
    def test_longest_prefix_and_default_fallback(self):
        self.assertEqual(unit_watch.owner_of("alpha-worker.service", CFG), "chat:alpha")
        self.assertEqual(unit_watch.owner_of("alpha-special.service", CFG), "chat:special")
        self.assertEqual(unit_watch.owner_of("brand-new-service.service", CFG), "chat:heavy")
        cfg_no_default = {**CFG, "default_target": ""}
        self.assertEqual(unit_watch.owner_of("brand-new-service.service", cfg_no_default, "chat:fallback"), "chat:fallback")

    def test_duration_parser_and_no_log_quoting_helpers(self):
        self.assertEqual(unit_watch.parse_duration_s("30s"), 30.0)
        self.assertEqual(unit_watch.parse_duration_s("10min"), 600.0)
        self.assertEqual(unit_watch.parse_duration_s("2h"), 7200.0)
        self.assertEqual(unit_watch.parse_duration_s("1min 30s"), 90.0)
        self.assertIsNone(unit_watch.parse_duration_s("infinity"))
        self.assertIsNone(unit_watch.parse_duration_s(""))
        self.assertFalse(hasattr(unit_watch, "redact_secrets"))
        self.assertFalse(hasattr(unit_watch, "last_stderr_line"))


class EventDrivenDetection(unittest.TestCase):
    def test_catches_failures_between_ticks_and_formats_journalctl_hint(self):
        state = {}
        active_daemon = {"loop40.service": unit_info(active="active", sub="running", kind="simple")}
        sent = []
        for idx, ts in enumerate((1040, 1081, 1122)):
            tick_now = 1060 + idx * 60
            evs = fail_events("loop40.service", ts, f"inv-{idx}") + [
                {"ts": ts + 1, "unit": "loop40.service", "inv": f"inv-next-{idx}", "kind": "started"},
            ]
            sent.extend(unit_watch.evaluate(active_daemon, evs, state, dict(CFG, fail_window_s=600), tick_now, host="host-a"))
        self.assertEqual(len(sent), 1)
        self.assertEqual(sent[0][:2], ("chat:heavy", "failed"))
        self.assertIn("loop40.service", sent[0][2])
        self.assertIn("exit 1 (exit-code), 3x in 10m", sent[0][2])
        self.assertIn("first ", sent[0][2])
        self.assertIn("journalctl --user -u loop40.service -n 20", sent[0][2])
        self.assertNotIn("last:", sent[0][2])

    def test_oneshot_fails_and_restarts_before_tick_still_alerts_at_5_minutes_and_recovers_after_15m(self):
        state = {}
        activating = {"merge-batch.service": unit_info(active="activating", sub="start", kind="oneshot")}
        evs = fail_events("merge-batch.service", 1000, "inv-fail") + [
            {"ts": 1180, "unit": "merge-batch.service", "inv": "inv-retry", "kind": "starting"},
        ]
        self.assertEqual(unit_watch.evaluate(activating, evs, state, CFG, 1200, host="host-a"), [])
        sent = unit_watch.evaluate(activating, [], state, CFG, 1300, host="host-a")
        self.assertEqual(len(sent), 1)
        self.assertEqual(sent[0][:2], ("chat:heavy", "failed"))
        self.assertIn("exit 1 (exit-code), 1x in 60m", sent[0][2])

        inactive = {"merge-batch.service": unit_info(active="inactive", sub="dead", kind="oneshot")}
        self.assertEqual(unit_watch.evaluate(inactive, [{"ts": 1500, "unit": "merge-batch.service", "inv": "inv-retry", "kind": "finished"}],
                                             state, CFG, 1560, host="host-a"), [])
        rec = unit_watch.evaluate(inactive, [], state, CFG, 1900, host="host-a")
        self.assertEqual(len(rec), 1)
        self.assertEqual(rec[0][:2], ("chat:heavy", "recovered"))
        self.assertIn("ran clean", rec[0][2])

    def test_single_failure_recovered_within_5_min_stays_silent_and_counts_in_daily_summary(self):
        state = {}
        inactive = {"alpha-job.service": unit_info(active="inactive", sub="dead", kind="oneshot")}
        evs = fail_events("alpha-job.service", 100000, "inv-1") + [
            {"ts": 100120, "unit": "alpha-job.service", "inv": "inv-2", "kind": "finished"},
        ]
        self.assertEqual(unit_watch.evaluate(inactive, evs, state, CFG, 100180, host="host-a"), [])
        self.assertEqual(unit_watch.evaluate(inactive, [], state, CFG, 100500, host="host-a"), [])
        total_transient = sum(day.get("alpha-job.service", 0) for day in state["daily_transient"].values())
        self.assertEqual(total_transient, 1)

        evs2 = fail_events("alpha-job.service", 100600, "inv-3") + [
            {"ts": 100660, "unit": "alpha-job.service", "inv": "inv-4", "kind": "finished"},
        ] + fail_events("alpha-job.service", 101200, "inv-5") + [
            {"ts": 101260, "unit": "alpha-job.service", "inv": "inv-6", "kind": "finished"},
        ]
        sent = unit_watch.evaluate(inactive, evs2, state, CFG, 101300, host="host-a")
        self.assertEqual(len(sent), 1)
        self.assertIn("3x in 60m", sent[0][2])

    def test_daemon_single_crash_stays_silent_across_restart_delays_and_tick_phases(self):
        base = 100000.0
        for delay in (1, 10, 30, 70, 200):
            for phase in (0, 15, 40, 59):
                state = {}
                evs = fail_events("alpha-srv.service", base + 100, "d0") + [
                    {"ts": base + 100 + delay, "unit": "alpha-srv.service", "inv": "d1", "kind": "started"},
                ]
                idx, msgs = 0, []
                for minute in range(1, 20):
                    now = base + phase + 60 * minute
                    batch = []
                    while idx < len(evs) and evs[idx]["ts"] <= now:
                        batch.append(evs[idx])
                        idx += 1
                    running = now >= base + 100 + delay
                    info = unit_info(active="active" if running else "activating",
                                     sub="running" if running else "auto-restart", kind="simple")
                    msgs.extend(unit_watch.evaluate({"alpha-srv.service": info}, batch, state, CFG, now, host="host-a"))
                self.assertEqual(msgs, [], f"delay={delay} phase={phase}")
                total = sum(day.get("alpha-srv.service", 0) for day in state["daily_transient"].values())
                self.assertEqual(total, 1, f"delay={delay} phase={phase}")

    def test_exit0_restart_loop_alerts_at_20_restarts_and_ignores_12_restarts(self):
        state = {}
        active = {"alpha-batcher.service": unit_info(active="active", sub="running", kind="simple"),
                  "beta-spin.service": unit_info(active="active", sub="running", kind="simple")}
        evs = [{"ts": 2000 + i * 200, "unit": "alpha-batcher.service", "inv": f"b-{i}", "kind": "restart"} for i in range(12)]
        evs += [{"ts": 2000 + i * 5, "unit": "beta-spin.service", "inv": f"s-{i}", "kind": "restart"} for i in range(20)]
        sent = unit_watch.evaluate(active, evs, state, CFG, 4500, host="host-a")
        self.assertEqual(len(sent), 1)
        self.assertEqual(sent[0][:2], ("chat:beta", "failed"))
        self.assertIn("beta-spin.service: exit 0 restarts, 20x in 60m", sent[0][2])

    def test_stuck_oneshot_uses_declared_limit_or_60m_default(self):
        state = {}
        units = {
            "declared.service": unit_info(active="activating", sub="start", kind="oneshot",
                                          inactive_exit_ts=1000.0, timeout_start_s=600.0),
            "nodecl.service": unit_info(active="activating", sub="start", kind="oneshot",
                                        inactive_exit_ts=1000.0, timeout_start_s=None),
        }
        self.assertEqual(unit_watch.evaluate(units, [], state, CFG, 1500.0, host="host-a"), [])
        sent1 = unit_watch.evaluate(units, [], state, CFG, 1700.0, host="host-a")
        self.assertEqual(len(sent1), 1)
        self.assertIn("declared.service: stuck starting 11m (limit 10m)", sent1[0][2])
        self.assertNotIn("nodecl.service", sent1[0][2])

        sent2 = unit_watch.evaluate(units, [], state, CFG, 4700.0, host="host-a")
        self.assertEqual(len(sent2), 1)
        self.assertIn("nodecl.service: stuck starting 61m (limit 60m)", sent2[0][2])

    def test_intentional_stop_with_nonzero_exit_and_slow_stop_across_ticks_never_alerts(self):
        state = {}
        deactivating = {"alpha-app.service": unit_info(active="deactivating", sub="stop-sigterm", kind="simple", invocation="inv-stop")}
        failed_after_stop = {"alpha-app.service": unit_info(active="failed", sub="failed", kind="simple",
                                                            result="timeout", exit_status=9, invocation="inv-stop")}
        self.assertEqual(unit_watch.evaluate(deactivating, [{"ts": 5000, "unit": "alpha-app.service", "inv": "inv-stop", "kind": "stopping"}],
                                             state, CFG, 5060, host="host-a"), [])
        self.assertEqual(unit_watch.evaluate(deactivating, [], state, CFG, 5120, host="host-a"), [])
        end_evs = [
            {"ts": 5150, "unit": "alpha-app.service", "inv": "inv-stop", "kind": "exit", "exit_code": "killed", "exit_status": 9},
            {"ts": 5150.1, "unit": "alpha-app.service", "inv": "inv-stop", "kind": "failed", "result": "timeout"},
            {"ts": 5150.2, "unit": "alpha-app.service", "inv": "inv-stop", "kind": "stopped"},
        ]
        self.assertEqual(unit_watch.evaluate(failed_after_stop, end_evs, state, CFG, 5180, host="host-a"), [])
        self.assertEqual(unit_watch.evaluate(failed_after_stop, [], state, CFG, 5600, host="host-a"), [])

        new_fail = [{"ts": 5700, "unit": "alpha-app.service", "inv": "inv-new", "kind": "starting"}] + fail_events(
            "alpha-app.service", 5702, "inv-new", exit_status=2)
        failed_new = {"alpha-app.service": unit_info(active="failed", sub="failed", kind="simple",
                                                     result="exit-code", exit_status=2, invocation="inv-new", state_ts=5702)}
        self.assertEqual(unit_watch.evaluate(failed_new, new_fail, state, CFG, 5760, host="host-a"), [])
        sent = unit_watch.evaluate(failed_new, [], state, CFG, 6060, host="host-a")
        self.assertEqual(len(sent), 1)
        self.assertIn("exit 2 (exit-code)", sent[0][2])

    def test_events_older_than_60_minutes_are_ignored(self):
        state = {}
        active = {"alpha-old.service": unit_info(active="active", sub="running", kind="simple")}
        old_evs = fail_events("alpha-old.service", 1000.0, "old-1") + fail_events("alpha-old.service", 1010.0, "old-2") + fail_events("alpha-old.service", 1020.0, "old-3")
        old_evs += [{"ts": 1000.0 + i, "unit": "alpha-old.service", "inv": f"r-{i}", "kind": "restart"} for i in range(25)]
        sent = unit_watch.evaluate(active, old_evs, state, CFG, 100000.0, host="host-a")
        self.assertEqual(sent, [])
        self.assertEqual(state["units"], {})

    def test_allowed_exit_without_systemd_success_exit_status_never_alerts(self):
        state = {}
        inst = "batch" + "@" + "demo.service"
        units = {
            "release-tick.service": unit_info(active="failed", sub="failed", kind="oneshot",
                                              result="exit-code", exit_status=75, invocation="inv-75"),
            inst: unit_info(active="inactive", sub="dead", kind="oneshot",
                            result="success", exit_status=3, success_exits=[3], invocation="inv-3"),
        }
        evs = fail_events("release-tick.service", 6000, "inv-75", exit_status=75) + fail_events(inst, 6005, "inv-3", exit_status=3)
        self.assertEqual(unit_watch.evaluate(units, evs, state, CFG, 6600, host="host-a"), [])

    def test_six_hour_rate_limit_caps_flapping_unit_to_one_fail_and_one_recovery(self):
        state = {}
        unit = "alpha-flap.service"
        inactive = {unit: unit_info(active="inactive", sub="dead", kind="oneshot")}
        alerts = []
        ts = 10000
        for cycle in range(6):
            for k in range(3):
                evs = fail_events(unit, ts, f"f-{cycle}-{k}")
                alerts.extend(unit_watch.evaluate(inactive, evs, state, CFG, ts + 30, host="host-a"))
                ts += 60
            evs_ok = [{"ts": ts, "unit": unit, "inv": f"ok-{cycle}", "kind": "finished"}]
            alerts.extend(unit_watch.evaluate(inactive, evs_ok, state, CFG, ts + 960, host="host-a"))
            ts += 1800
        self.assertEqual([a[1] for a in alerts], ["failed", "recovered"])

    def test_boot_burst_first_10_minutes_groups_into_one_message_per_chat(self):
        state = {}
        boot = 10000.0
        units = {f"alpha-u{i:02d}.service": unit_info(active="failed", sub="failed", kind="oneshot",
                                                      result="exit-code", exit_status=1, invocation=f"a{i}", state_ts=boot + 50 * i + 20)
                 for i in range(10)}
        units["beta-one.service"] = unit_info(active="failed", sub="failed", kind="oneshot",
                                              result="exit-code", exit_status=1, invocation="b1", state_ts=boot + 400)
        units["transient-99.service"] = unit_info(active="failed", sub="failed", kind="oneshot",
                                                  result="exit-code", exit_status=1, invocation="t1", state_ts=boot + 20)
        self.assertGreaterEqual(unit_watch.site_config.get("unit_alerts")["boot_grace_s"], 900)
        for minute in range(1, 15):
            self.assertEqual(unit_watch.evaluate(units, [], state, CFG, boot + 60 * minute, boot_at=boot, host="host-a"), [])
        sent = unit_watch.evaluate(units, [], state, CFG, boot + 900, boot_at=boot, host="host-a")
        by_target = {t: (k, m) for t, k, m in sent}
        self.assertEqual(set(by_target), {"chat:alpha", "chat:beta"})
        self.assertIn("Services failed on host-a (10):", by_target["chat:alpha"][1])
        self.assertIn("Service failed on host-a:", by_target["chat:beta"][1])

    def test_48h_continuous_failures_send_one_alert_and_24h_reminders_grouped_per_chat(self):
        self.assertEqual(unit_watch.site_config.get("unit_alerts")["reminder_s"], 86400)
        state = {}
        base = 100000.0
        sent = []
        for minute in range(48 * 60 + 5):
            now = base + minute * 60
            units = {
                "alpha-one.service": unit_info(active="failed", sub="failed", kind="oneshot", result="exit-code", exit_status=1, invocation=f"a1-{minute}", state_ts=now - 5),
                "alpha-two.service": unit_info(active="failed", sub="failed", kind="oneshot", result="exit-code", exit_status=2, invocation=f"a2-{minute}", state_ts=now - 5),
                "beta-one.service": unit_info(active="failed", sub="failed", kind="oneshot", result="exit-code", exit_status=1, invocation=f"b1-{minute}", state_ts=now - 5),
            }
            evs = (fail_events("alpha-one.service", now - 5, f"a1-{minute}", exit_status=1)
                   + fail_events("alpha-two.service", now - 5, f"a2-{minute}", exit_status=2)
                   + fail_events("beta-one.service", now - 5, f"b1-{minute}", exit_status=1))
            for tgt, kind, txt in unit_watch.evaluate(units, evs, state, CFG, now, host="host-a"):
                sent.append((minute, tgt, kind, txt))
        alpha_msgs = [(m, k, txt) for m, t, k, txt in sent if t == "chat:alpha"]
        beta_msgs = [(m, k, txt) for m, t, k, txt in sent if t == "chat:beta"]
        self.assertEqual([(m, k) for m, k, _ in alpha_msgs], [(2, "failed"), (1442, "reminder"), (2882, "reminder")])
        self.assertEqual([(m, k) for m, k, _ in beta_msgs], [(2, "failed"), (1442, "reminder"), (2882, "reminder")])
        self.assertIn("Services still failing on host-a (2):", alpha_msgs[1][2])
        self.assertIn("1443 failures, since ", alpha_msgs[1][2])
        self.assertIn("journalctl --user -u alpha-one.service -n 20", alpha_msgs[1][2])
        self.assertIn("journalctl --user -u alpha-two.service -n 20", alpha_msgs[1][2])
        self.assertIn("2883 failures, since ", alpha_msgs[2][2])
        self.assertIn("Service still failing on host-a:", beta_msgs[1][2])

    def test_stuck_oneshot_sends_24h_reminders_until_clean_finish(self):
        state = {}
        base = 200000.0
        stuck = {"alpha-stuck.service": unit_info(active="activating", sub="start", kind="oneshot",
                                                  inactive_exit_ts=base, timeout_start_s=600.0)}
        sent = []
        for minute in (11, 600, 1450, 1451, 2891):
            now = base + minute * 60
            for _t, kind, txt in unit_watch.evaluate(stuck, [], state, CFG, now, host="host-a"):
                sent.append((minute, kind, txt))
        self.assertEqual([(m, k) for m, k, _ in sent], [(11, "failed"), (1451, "reminder"), (2891, "reminder")])
        self.assertIn("stuck starting 1451m (limit 10m), 1x, since ", sent[1][2])
        self.assertIn("journalctl --user -u alpha-stuck.service -n 20", sent[1][2])
        done = {"alpha-stuck.service": unit_info(active="inactive", sub="dead", kind="oneshot")}
        rec = unit_watch.evaluate(done, [{"ts": base + 2900 * 60, "unit": "alpha-stuck.service", "inv": "ok", "kind": "finished"}],
                                  state, CFG, base + 2901 * 60, host="host-a")
        self.assertEqual([k for _, k, _ in rec], ["recovered"])
        self.assertEqual(unit_watch.evaluate(done, [], state, CFG, base + 5000 * 60, host="host-a"), [])

    def test_recovery_after_23h_suppresses_24h_reminder(self):
        state = {}
        base = 300000.0
        sent = []
        for minute in range(23 * 60):
            now = base + minute * 60
            u = {"alpha-rec.service": unit_info(active="failed", sub="failed", kind="oneshot", result="exit-code", exit_status=1, invocation=f"r-{minute}", state_ts=now - 5)}
            sent.extend((minute, k) for _, k, _ in unit_watch.evaluate(u, fail_events("alpha-rec.service", now - 5, f"r-{minute}"), state, CFG, now, host="host-a"))
        ok_u = {"alpha-rec.service": unit_info(active="inactive", sub="dead", kind="oneshot")}
        for minute in range(23 * 60, 48 * 60 + 5, 15):
            now = base + minute * 60
            evs = [{"ts": now - 5, "unit": "alpha-rec.service", "inv": f"ok-{minute}", "kind": "finished"}] if minute == 23 * 60 else []
            sent.extend((minute, k) for _, k, _ in unit_watch.evaluate(ok_u, evs, state, CFG, now, host="host-a"))
        self.assertEqual(sent, [(2, "failed"), (23 * 60 + 15, "recovered")])

    def test_no_reminder_for_stopped_disabled_or_during_post_reboot_grace(self):
        state = {}
        base = 400000.0
        units = {
            "alpha-stop.service": unit_info(active="failed", sub="failed", kind="simple", result="exit-code", exit_status=1, invocation="s1", state_ts=base),
            "alpha-dis.service": unit_info(active="failed", sub="failed", kind="oneshot", result="exit-code", exit_status=1, invocation="d1", state_ts=base),
            "alpha-boot.service": unit_info(active="failed", sub="failed", kind="oneshot", result="exit-code", exit_status=1, invocation="b1", state_ts=base),
        }
        first = unit_watch.evaluate(units, [], state, CFG, base + 300, host="host-a")
        self.assertEqual(len(first), 1)
        later_units = {
            "alpha-stop.service": unit_info(active="inactive", sub="dead", kind="simple", file_state="enabled"),
            "alpha-dis.service": unit_info(active="failed", sub="failed", kind="oneshot", file_state="disabled", result="exit-code", exit_status=1, invocation="d1", state_ts=base),
            "alpha-boot.service": unit_info(active="failed", sub="failed", kind="oneshot", result="exit-code", exit_status=1, invocation="b1", state_ts=base),
        }
        reboot_at = base + 86400 + 240
        self.assertEqual(unit_watch.evaluate(later_units, [], state, CFG, base + 86400 + 300, boot_at=reboot_at, host="host-a"), [])
        self.assertEqual(unit_watch.evaluate(later_units, [], state, CFG, reboot_at + 899, boot_at=reboot_at, host="host-a"), [])
        rem = unit_watch.evaluate(later_units, [], state, CFG, reboot_at + 900, boot_at=reboot_at, host="host-a")
        self.assertEqual(len(rem), 1)
        self.assertEqual(rem[0][1], "reminder")
        self.assertIn("alpha-boot.service", rem[0][2])
        self.assertNotIn("alpha-stop.service", rem[0][2])
        self.assertNotIn("alpha-dis.service", rem[0][2])


class ResilienceAndCoupling(unittest.TestCase):
    def test_failed_systemctl_changes_no_record_and_raises_watch_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "unit-watch.json"
            original = {"cursor": "c1", "cursor_ts": 5000.0, "units": {"alpha.service": {"alerted": True}}}
            state_path.write_text(json.dumps(original))
            router_cfg = {"mini_alerts": {"topic": "chat:heavy"}}
            failed_proc = subprocess.CompletedProcess(["systemctl"], 1, stdout="", stderr="bus failed")
            with mock.patch.object(unit_watch.sys, "platform", "linux"), \
                    mock.patch.object(unit_watch.site_config, "get", return_value=CFG), \
                    mock.patch.object(unit_watch.subprocess, "run", return_value=failed_proc):
                with self.assertRaises(unit_watch.WatchError):
                    unit_watch.tick(router_cfg, state_path=str(state_path), now=5060.0)
            self.assertEqual(json.loads(state_path.read_text()), original)

    def test_read_journal_detects_deleted_and_future_cursor_and_tick_avoids_double_count(self):
        units = {"alpha-batcher.service": unit_info(active="active", sub="running")}
        entry = json.dumps({
            "__CURSOR": "cur-live", "__REALTIME_TIMESTAMP": str(int(9900 * 1e6)),
            "USER_UNIT": "alpha-batcher.service", "USER_INVOCATION_ID": "i1",
            "MESSAGE": "Scheduled restart job",
        })
        for probe_stdout in ("", json.dumps({"__CURSOR": "cur-different", "__REALTIME_TIMESTAMP": str(int(1000 * 1e6))})):
            calls = []
            def fake_run(argv, timeout):
                calls.append(argv)
                if "--cursor" in argv:
                    return probe_stdout
                return entry + "\n-- cursor: cur-live\n"
            with mock.patch.object(unit_watch, "_run_cmd", side_effect=fake_run):
                evs, newc, fb = unit_watch.read_journal("cur-missing", 6400.0, units)
            self.assertTrue(fb)
            self.assertEqual(newc, "cur-live")
            self.assertEqual(len(evs), 1)
            self.assertTrue(any("--since" in a for a in calls[-1]))

        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "unit-watch.json"
            restarts = [{"ts": 9000.0 + i * 60, "unit": "alpha-batcher.service", "inv": f"r{i}", "kind": "restart"} for i in range(9)]
            router_cfg = {"mini_alerts": {"topic": "chat:heavy"}}
            with mock.patch.object(unit_watch.sys, "platform", "linux"), \
                    mock.patch.object(unit_watch.site_config, "get", return_value=CFG), \
                    mock.patch.object(unit_watch, "discover_units", return_value=units), \
                    mock.patch.object(unit_watch, "read_journal", side_effect=[(restarts, "c1", False), (restarts, "c2", True)]), \
                    mock.patch.object(unit_watch.notify, "send", return_value=mock.Mock(delivered=True)):
                unit_watch.tick(router_cfg, state_path=str(state_path), now=10000.0)
                unit_watch.tick(router_cfg, state_path=str(state_path), now=10060.0)
            saved = io_state.read_object(str(state_path))
            self.assertEqual(len(saved["units"]["alpha-batcher.service"]["ok_restarts"]), 9)

    def test_corrupt_or_wrong_shape_state_rebuilds_from_60m_and_notifies_once(self):
        shapes = (
            "", "{bad", "null", '{"units": null}', '{"cursor": 123}',
            '{"cursor": "c", "cursor_ts": "abc", "units": {}}',
            '{"cursor": "c", "cursor_ts": 9900, "units": {"x.service": 5}}',
            '{"cursor": "c", "cursor_ts": 9900, "units": {"x.service": {"fails": null}}}',
            '{"cursor": "c", "cursor_ts": 9900, "units": {}, "daily_transient": []}',
        )
        for payload in shapes:
            with self.subTest(payload=payload), tempfile.TemporaryDirectory() as tmp:
                state_path = Path(tmp) / "unit-watch.json"
                state_path.write_text(payload)
                router_cfg = {"mini_alerts": {"topic": "chat:heavy"}}
                delivered = []
                with mock.patch.object(unit_watch.sys, "platform", "linux"), \
                        mock.patch.object(unit_watch.site_config, "get", return_value=CFG), \
                        mock.patch.object(unit_watch, "discover_units", return_value={}), \
                        mock.patch.object(unit_watch, "read_journal", return_value=([], "cur-new", False)) as rj, \
                        mock.patch.object(unit_watch.notify, "send", side_effect=lambda _k, txt, tgt, _c: delivered.append((tgt, txt)) or mock.Mock(delivered=True)):
                    unit_watch.tick(router_cfg, state_path=str(state_path), now=10000.0)
                    rj.assert_called_once_with("", 6400.0, {})
                    unit_watch.tick(router_cfg, state_path=str(state_path), now=10060.0)
                notices = [m for _, m in delivered if "rebuilt from last 60m" in m]
                self.assertEqual(len(notices), 1)
                saved = io_state.read_object(str(state_path))
                self.assertEqual(saved["cursor"], "cur-new")

    def test_unwritable_state_file_does_not_repeat_alerts(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "unit-watch.json"
            state_path.write_text(json.dumps({"cursor": "c0", "cursor_ts": 9940.0, "rebuild_notified": True, "units": {}}))
            failing = {"alpha-x.service": unit_info(active="failed", sub="failed", kind="oneshot",
                                                    result="exit-code", exit_status=1, invocation="i1", state_ts=1000.0)}
            router_cfg = {"mini_alerts": {"topic": "chat:heavy"}}
            delivered = []
            with mock.patch.object(unit_watch.sys, "platform", "linux"), \
                    mock.patch.object(unit_watch.site_config, "get", return_value=CFG), \
                    mock.patch.object(unit_watch, "discover_units", return_value=failing), \
                    mock.patch.object(unit_watch, "read_journal", return_value=([], "c1", False)), \
                    mock.patch.object(unit_watch.io_state, "write_json", side_effect=OSError(28, "No space left")), \
                    mock.patch.object(unit_watch.notify, "send", side_effect=lambda _k, txt, tgt, _c: delivered.append((tgt, txt)) or mock.Mock(delivered=True)):
                for step in range(5):
                    with self.assertRaises(OSError):
                        unit_watch.tick(router_cfg, state_path=str(state_path), now=10000.0 + 60 * step)
            self.assertEqual(delivered, [])

    def test_corrupt_or_non_object_mini_health_keeps_backup_resets_and_reports_once(self):
        for bad in ("", "{bad", "[1, 2]"):
            with self.subTest(bad=bad), tempfile.TemporaryDirectory() as tmp:
                health = Path(tmp) / "mini-health.json"
                backup = Path(tmp) / "mini-health.json.corrupt"
                health.write_text(bad)
                cfg = {"mini_alerts": {"enabled": True, "hosts": [], "topic": "chat:heavy"}, "machines": {}}
                delivered = []
                unit_called = []
                with mock.patch.object(mini_watch.heavy, "DATA", tmp), \
                        mock.patch.object(mini_watch.heavy, "load_cfg", return_value=cfg), \
                        mock.patch.object(mini_watch, "start_probe_recovery"), \
                        mock.patch.object(mini_watch.unit_watch, "tick", side_effect=lambda c, dry=False: unit_called.append(True) or []), \
                        mock.patch.object(mini_watch, "deliver_text", side_effect=lambda txt, _c, **_kw: delivered.append(txt) or True), \
                        mock.patch.object(mini_watch.sys, "argv", ["mini_watch.py"]), \
                        mock.patch("builtins.print"):
                    rcs = [mini_watch.main() for _ in range(5)]
                self.assertEqual(rcs, [1, 0, 0, 0, 0])
                self.assertEqual(len(unit_called), 5)
                self.assertEqual(len(delivered), 1)
                self.assertTrue(backup.exists())
                self.assertEqual(backup.read_text(), bad)
                self.assertIsInstance(json.loads(health.read_text()), dict)

    def test_unrelated_value_error_in_mini_watch_does_not_reset_mini_health(self):
        saved = {"host-a": {"down": True, "episode": 1000}}
        for where in ("tick", "health_tick"):
            with self.subTest(where=where), tempfile.TemporaryDirectory() as tmp:
                health = Path(tmp) / "mini-health.json"
                backup = Path(tmp) / "mini-health.json.corrupt"
                health.write_text(json.dumps(saved))
                cfg = {"mini_alerts": {"enabled": True, "hosts": [], "topic": "chat:heavy"}, "machines": {}}
                delivered = []
                with mock.patch.object(mini_watch.heavy, "DATA", tmp), \
                        mock.patch.object(mini_watch.heavy, "load_cfg", return_value=cfg), \
                        mock.patch.object(mini_watch, "start_probe_recovery"), \
                        mock.patch.object(mini_watch, where, side_effect=ValueError("unrelated parse error")), \
                        mock.patch.object(mini_watch.unit_watch, "tick", return_value=[]), \
                        mock.patch.object(mini_watch, "deliver_text", side_effect=lambda txt, _c, **_kw: delivered.append(txt) or True), \
                        mock.patch.object(mini_watch.sys, "argv", ["mini_watch.py"]), \
                        mock.patch("builtins.print"):
                    rcs = [mini_watch.main() for _ in range(3)]
                self.assertEqual(rcs, [1, 1, 1])
                self.assertEqual(len(delivered), 1)
                self.assertEqual(json.loads(health.read_text()), saved)
                self.assertFalse(backup.exists())

    def test_repeated_watcher_fault_reports_once_until_cleared(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = {"mini_alerts": {"enabled": True, "hosts": [], "topic": "chat:heavy"}, "machines": {}}
            delivered = []
            outcomes = [
                unit_watch.WatchError("systemctl timeout"),
                unit_watch.WatchError("systemctl timeout"),
                unit_watch.WatchError("systemctl timeout"),
                [],
                unit_watch.WatchError("systemctl timeout"),
            ]
            def fake_unit_tick(_c, dry=False):
                item = outcomes.pop(0)
                if isinstance(item, Exception):
                    raise item
                return item
            with mock.patch.object(mini_watch.heavy, "DATA", tmp), \
                    mock.patch.object(mini_watch.heavy, "load_cfg", return_value=cfg), \
                    mock.patch.object(mini_watch, "start_probe_recovery"), \
                    mock.patch.object(mini_watch, "tick", return_value=[]), \
                    mock.patch.object(mini_watch.unit_watch, "tick", side_effect=fake_unit_tick), \
                    mock.patch.object(mini_watch, "deliver_text", side_effect=lambda txt, _c, **_kw: delivered.append(txt) or True), \
                    mock.patch.object(mini_watch.sys, "argv", ["mini_watch.py"]), \
                    mock.patch("builtins.print"):
                rcs = [mini_watch.main() for _ in range(5)]
            self.assertEqual(rcs, [1, 1, 1, 0, 1])
            self.assertEqual(len(delivered), 2)

    def test_state_file_lost_rebuilds_and_resumes_24h_reminder_cadence(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "unit-watch.json"
            base = 500000.0
            failing = {"alpha-lost.service": unit_info(active="failed", sub="failed", kind="oneshot",
                                                       result="exit-code", exit_status=1, invocation="i1", state_ts=base)}
            router_cfg = {"mini_alerts": {"enabled": True, "topic": "chat:heavy"}}
            sent = []
            with mock.patch.object(unit_watch.sys, "platform", "linux"), \
                    mock.patch.object(unit_watch.site_config, "get", return_value=dict(CFG, boot_grace_s=0)), \
                    mock.patch.object(unit_watch, "discover_units", return_value=failing), \
                    mock.patch.object(unit_watch, "read_journal", return_value=([], "c1", False)), \
                    mock.patch.object(unit_watch.notify, "send", side_effect=lambda _k, txt, tgt, _c: sent.append((tgt, txt)) or mock.Mock(delivered=True)):
                unit_watch.tick(router_cfg, state_path=str(state_path), now=base + 300)
                unit_watch.tick(router_cfg, state_path=str(state_path), now=base + 300 + 86400)
                state_path.unlink()
                unit_watch.tick(router_cfg, state_path=str(state_path), now=base + 300 + 90000)
                unit_watch.tick(router_cfg, state_path=str(state_path), now=base + 300 + 90000 + 86340)
                unit_watch.tick(router_cfg, state_path=str(state_path), now=base + 300 + 90000 + 86400)
            kinds = ["notice" if "rebuilt" in txt else ("reminder" if "still failing" in txt else "failed") for _, txt in sent]
            self.assertEqual(kinds, ["notice", "failed", "reminder", "notice", "failed", "reminder"])

    def test_tick_skips_when_non_linux_or_mini_alerts_disabled(self):
        with mock.patch.object(unit_watch.site_config, "get", return_value=CFG), \
                mock.patch.object(unit_watch, "discover_units") as disc:
            with mock.patch.object(unit_watch.sys, "platform", "darwin"):
                self.assertEqual(unit_watch.tick({"mini_alerts": {"enabled": True, "topic": "chat:heavy"}}), [])
            with mock.patch.object(unit_watch.sys, "platform", "linux"):
                self.assertEqual(unit_watch.tick({"machines": {}}), [])
                self.assertEqual(unit_watch.tick({"mini_alerts": {"enabled": False, "topic": "chat:heavy"}}), [])
            disc.assert_not_called()

    def test_mark_alerted_prevents_duplicate_and_allows_recovery_after_15m(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = os.path.join(tmp, "unit-watch.json")
            unit_watch.mark_alerted("boot-check.service", "ciq-forward inactive", state_path=state_path, now=1000)
            state = io_state.read_object(state_path)
            failing = {"boot-check.service": unit_info(active="failed", sub="failed", kind="oneshot",
                                                       result="exit-code", exit_status=1, state_ts=1000.0)}
            self.assertEqual(unit_watch.evaluate(failing, [], state, CFG, 1500, host="host-a"), [])
            healthy = {"boot-check.service": unit_info(active="inactive", sub="dead", kind="oneshot",
                                                       result="success", exit_status=0)}
            rec = unit_watch.evaluate(healthy, [{"ts": 1600, "unit": "boot-check.service", "inv": "ok1", "kind": "finished"}],
                                      state, CFG, 1950, host="host-a")
            self.assertEqual(len(rec), 1)
            self.assertEqual(rec[0][:2], ("chat:heavy", "recovered"))


if __name__ == "__main__":
    unittest.main()
