"""Synthetic unit, security and HTTP tests for the Gate tab (gate_stats.py, live_gate.py, gate.html)."""
from __future__ import annotations

from datetime import datetime, timezone
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import sys
import tempfile
from threading import Barrier, Event, Thread
import time
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import gate_stats
import live_gate
import server

NOW = 1_800_000_000.0
DAY = gate_stats.DAY


def iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat().replace("+00:00", "Z")


class GateStatsTests(unittest.TestCase):
    def _reset_caches(self) -> None:
        if hasattr(gate_stats, "clear_caches"):
            gate_stats.clear_caches()
        for name in ("_GATE_CACHE", "_GATE_LAST_SEEN", "_GATE_INFLIGHT", "_GATE_BG_INFLIGHT"):
            store = getattr(server, name, None)
            if store is not None:
                store.clear()

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self._reset_caches()

    def tearDown(self) -> None:
        self._reset_caches()
        self.tmp.cleanup()

    def test_nearest_rank_percentiles_match_daily_report(self) -> None:
        # 10 values: p50 is 5th (index 4), p90 is 9th (index 8)
        values = [10.0, 20.0, 30.0, 40.0, 124.51, 150.0, 200.0, 250.0, 300.4, 400.0]
        res = gate_stats.summarize_times(values)
        self.assertEqual(res["p50_s"], 125)
        self.assertEqual(res["p90_s"], 300)
        self.assertEqual(res["attempts"], 10)
        self.assertEqual(res["over_300_s"], 2)
        self.assertEqual(res["over_300_pct"], 20.0)
        self.assertTrue(res["over"])  # raw p90 = 300.4 > 300

        empty = gate_stats.summarize_times([])
        self.assertIsNone(empty["p50_s"])
        self.assertEqual(empty["attempts"], 0)

    def test_app_web_agent_heavy_and_flakes_summarize_correctly(self) -> None:
        # 1. landing ledger + .baseline-gate-result.json
        app_ledger = self.root / "landing-ledger.jsonl"
        rec_ok = self.root / "rec-ok"
        rec_fail = self.root / "rec-fail"
        rec_ok.mkdir()
        rec_fail.mkdir()
        (rec_ok / ".baseline-gate-result.json").write_text(json.dumps({
            "verdict": "green", "budgetChargeSeconds": 95.4,
            "stepSeconds": {"typecheck": 20.0, "smoke": 75.4}, "redSteps": [],
        }))
        (rec_fail / ".baseline-gate-result.json").write_text(json.dumps({
            "verdict": "test", "budgetChargeSeconds": 120.0,
            "stepSeconds": {"typecheck": 20.0, "smoke": 100.0}, "redSteps": ["smoke"], "failedStage": "smoke",
        }))
        app_rows = [
            {"pr": 10, "dryRun": False, "requestedAt": iso(NOW - 3000), "gateFinishedAt": iso(NOW - 2900),
             "verdictClass": "green", "queueWaitSeconds": 5.0, "gateRounds": 1, "records": str(rec_ok)},
            {"pr": 11, "dryRun": False, "requestedAt": iso(NOW - 2000), "gateFinishedAt": iso(NOW - 1870),
             "verdictClass": "test", "queueWaitSeconds": 10.0, "gateRounds": 1, "records": str(rec_fail)},
            {"pr": 12, "dryRun": True, "requestedAt": iso(NOW - 1000), "gateFinishedAt": iso(NOW - 900),
             "verdictClass": "green", "queueWaitSeconds": 1.0, "records": str(rec_ok)},  # dryRun skipped
            {"pr": 13, "dryRun": False, "requestedAt": iso(NOW - 1500), "gateFinishedAt": iso(NOW - 1400),
             "verdictClass": "green", "queueWaitSeconds": 2.0, "records": str(self.root / "missing")},  # unpaired
        ]
        app_ledger.write_text("\n".join(json.dumps(r) for r in app_rows) + "\n")

        # 2. local land-invocations.jsonl + thin-gate/result.json
        web_ledger = self.root / "land-invocations.jsonl"
        proof = self.root / "web-proof"
        thin = proof / "attempt-1" / "thin-gate"
        thin.mkdir(parents=True)
        (thin / "result.json").write_text(json.dumps({
            "gate_kind": "thin", "sha": "abcdeff", "result": "pass",
            "admission_wait_seconds": 4.0, "run_seconds": 156.0, "flaky": [],
            "stages": [{"name": "npm run lint:fast", "exit": 0, "seconds": 12.5}],
        }))
        web_rows = [
            {"started_at": iso(NOW - 2500), "finished_at": iso(NOW - 2300), "sha": "abcdeff",
             "proof": str(proof), "attempts": [{"sha": "abcdeff", "finished_at": iso(NOW - 2340)}]},
        ]
        web_ledger.write_text("\n".join(json.dumps(r) for r in web_rows) + "\n")

        # 3. Paired jobs.log (typecheck + 2 shards complete, plus 1 incomplete launch)
        jobs_log = self.root / "jobs.log"
        t0 = NOW - 4000
        job_rows = [
            {"project": "gate_agent", "tree": {"head": "head111"}, "ts": t0, "finished_at": t0 + 30,
             "duration_s": 30.0, "cmd": "python3 scripts/check-types.py", "attempt_class": "success",
             "command_ended": True, "exit": 0},
            {"project": "gate_agent", "tree": {"head": "head111"}, "ts": t0 + 35, "finished_at": t0 + 235,
             "duration_s": 200.0, "cmd": "python3 scripts/verify-local.py --shard 1/2", "attempt_class": "success",
             "command_ended": True, "exit": 0},
            {"project": "gate_agent", "tree": {"head": "head111"}, "ts": t0 + 36, "finished_at": t0 + 250,
             "duration_s": 214.0, "cmd": "python3 scripts/verify-local.py --shard 2/2", "attempt_class": "success",
             "command_ended": True, "exit": 0},
            # Incomplete launch (missing shard 2/2)
            {"project": "gate_agent", "tree": {"head": "head222"}, "ts": t0 + 500, "finished_at": t0 + 600,
             "duration_s": 100.0, "cmd": "python3 scripts/verify-local.py --shard 1/2", "attempt_class": "success",
             "command_ended": True, "exit": 0},
            # 4. Heavy PR gate job row
            {"project": "heavy", "task": "cr-pr-gate-router", "pr": 42, "ts": NOW - 1200, "finished_at": NOW - 1140,
             "duration_s": 60.0, "attempt_class": "success", "command_ended": True, "exit": 0},
        ]
        jobs_log.write_text("\n".join(json.dumps(r) for r in job_rows) + "\n")

        # Heavy results.json with a flaky pass on retry
        gate_root = self.root / "gate"
        gate_root.mkdir()
        (gate_root / "results.json").write_text(json.dumps({
            "suites": {
                "router:abc": {"epoch": NOW - 1140, "verdict": "pass", "seconds": 60, "attempts": 1},
                "tests-1:abc": {"epoch": NOW - 1130, "verdict": "pass", "seconds": 90, "attempts": 2, "failed_first": ["a.log"]},
            },
        }))

        # Flake ledger (one open flaky spec, one infra-host-overload excluded)
        flake_ledger = self.root / "escape-ledger.json"
        flake_ledger.write_text(json.dumps({
            "rows": {
                "1": {"project": "app", "class": "flaky", "spec": "test/a.test.ts", "at": iso(NOW - 500)},
                "2": {"project": "app", "class": "flaky", "spec": "test/b.test.ts", "at": iso(NOW - 400),
                      "resolution": "infra-host-overload"},
            },
        }))

        journal_text = "\n".join([
            f"{iso(NOW - 1210)} example/router {'a' * 40} pending: PR 42: running",
            f"{iso(NOW - 1120)} example/router {'a' * 40} success: PR 42: router pass",
        ])
        sources = gate_stats.GateSources(
            app_id="app", web_id="web", agent_id="agent", heavy_id="heavy",
            app_ledger=app_ledger, web_ledger=web_ledger, jobs_log=jobs_log,
            gate_root=gate_root, gate_repo="example/router", flake_ledger=flake_ledger,
            project_names={"app": "App", "web": "Web", "agent": "Agent", "heavy": "Heavy"},
            project_colors={"app": "#4d98fe", "web": "#4cc38a", "agent": "#f5b83d", "heavy": "#ff5e57"},
            journal_reader=lambda _since: journal_text,
        )
        out = gate_stats.summary(sources, now=NOW, days=7)
        by_proj = {p["id"]: p for p in out["projects"]}
        self.assertEqual((by_proj["app"]["verdicts"], by_proj["app"]["pass_rate"], by_proj["app"]["unpaired"]), (2, 50.0, 1))
        self.assertEqual((by_proj["app"]["p50_s"], by_proj["app"]["p90_s"]), (100, 130))
        self.assertEqual((by_proj["web"]["verdicts"], by_proj["web"]["pass_rate"], by_proj["web"]["p50_s"]), (1, 100.0, 160))
        self.assertEqual((by_proj["agent"]["verdicts"], by_proj["agent"]["p50_s"], by_proj["agent"]["unpaired"]), (1, 250, 1))
        self.assertEqual((by_proj["heavy"]["verdicts"], by_proj["heavy"]["p50_s"]), (1, 80))
        self.assertEqual(out["unstable"]["open_specs"], 1)
        self.assertEqual(out["unstable"]["flips"], 2)  # 1 app flake + 1 heavy retry pass

        # Filter to one project
        only_app = gate_stats.summary(sources, now=NOW, days=7, project="app")
        self.assertEqual(only_app["project"], "app")
        self.assertEqual(only_app["kpis"][0]["value"], 2)
        self.assertEqual(only_app["unstable"]["open_specs"], 1)

    def test_public_history_jsonl_fallback_and_reused_dedup(self) -> None:
        gate_root = self.root / "gate"
        gate_root.mkdir()
        rows = [
            {"at": NOW - 600, "pr": 5, "label": "PR 5", "sha": "1234567", "state": "success", "code": "HV-221",
             "wall_s": 40.0, "wait_s": 5.0,
             "checks": {"lint": {"verdict": "pass", "seconds": 12.0, "log": "a-lint.log"}}},
            {"at": NOW - 300, "pr": 6, "label": "PR 6", "sha": "1234567", "state": "success", "code": None,
             "wall_s": 0.1,
             "checks": {"lint": {"verdict": "pass", "seconds": 12.0, "log": "a-lint.log"}}},  # reused log
        ]
        (gate_root / "history.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n")
        sources = gate_stats.GateSources(
            app_id="app", web_id="web", agent_id="agent", heavy_id="heavy",
            gate_root=gate_root, journal_reader=lambda _s: "",
        )
        out = gate_stats.summary(sources, now=NOW, days=7)
        self.assertEqual(out["kpis"][0]["value"], 1)
        self.assertEqual(out["timing"]["p50_s"], 45)
        self.assertEqual(out["unstable"]["flips"], 1)

    def test_symlinks_are_rejected_for_security(self) -> None:
        secret = self.root / "secret.json"
        secret.write_text('{"verdict":"green","budgetChargeSeconds":10}')
        link = self.root / "link.json"
        link.symlink_to(secret)
        self.assertIsNone(gate_stats.read_safe_json(link))

        hist_link = self.root / "history.jsonl"
        hist_link.symlink_to(secret)
        self.assertEqual(list(gate_stats.iter_rotated_jsonl(hist_link, 0.0, ("at",), ("at",))), [])

    def test_live_gate_works_with_and_without_ciq_and_refuses_symlinks(self) -> None:
        queue = {
            "running": [
                {"job": "j1", "task": "cr-pr-gate-router", "project": "heavy", "lane": "gate", "host": "mac-a", "ran": 18.2, "pr": 7},
                {"job": "j2", "task": "work-task", "project": "app", "lane": "work", "host": "mac-a", "ran": 5.0},
            ],
            "waiting": [
                {"job": "j3", "task": "cr-pr-gate-tests", "project": "heavy", "lane": "gate", "waited": 4.0, "pr": 7},
            ],
        }
        rows, src = live_gate.running_checks(queue, None, None, now=NOW)
        self.assertEqual(src, "ciq")
        self.assertEqual([(r["check"], r["state"]) for r in rows], [("router", "running"), ("tests", "waiting")])

        # Without ciq: read local Heavy queue-state + running (live PIDs only, skip symlinks)
        heavy_dir = self.root / "heavy"
        (heavy_dir / "queue-state").mkdir(parents=True)
        (heavy_dir / "running").mkdir(parents=True)
        (heavy_dir / "queue-state" / "11.json").write_text(json.dumps({
            "pid": 11, "queued_at": NOW - 25, "started_at": NOW - 20, "state": "running",
            "project": "heavy", "task": "cr-pr-gate-lint", "pr": 9,
        }))
        (heavy_dir / "running" / "j11.json").write_text(json.dumps({
            "pid": 11, "job": "j11", "lane": True, "host": "mac-a",
        }))
        (heavy_dir / "queue-state" / "12.json").write_text(json.dumps({
            "pid": 12, "queued_at": NOW - 10, "state": "running", "task": "cr-pr-gate-dead",
        }))
        secret = self.root / "outside.json"
        secret.write_text(json.dumps({"pid": 13, "state": "running", "task": "cr-pr-gate-leak"}))
        (heavy_dir / "queue-state" / "13.json").symlink_to(secret)
        rows2, src2 = live_gate.running_checks(None, heavy_dir, None, now=NOW, alive=lambda pid: pid != 12)
        self.assertEqual(src2, "local")
        self.assertEqual([(r["check"], r["pr"], r["ran_s"]) for r in rows2], [("lint", 9, 20.0)])

    def test_live_gate_excludes_non_gate_lanes_and_never_uses_paths_as_labels(self) -> None:
        queue = {
            "running": [
                # Real gate checks in lane='gate' across all 4 project shapes (including path tasks)
                {"job": "g1", "lane": "gate", "project": "heavy", "task": "cr-pr-gate-router", "host": "mac-a", "ran": 12.0, "pr": 5},
                {"job": "g2", "lane": "gate", "project": "gate_agent", "task": "/tmp/worktrees/task-a:.",
                 "cmd": "/usr/bin/python3 scripts/verify-local.py --shard 1/4", "host": "mac-b", "ran": 20.0},
                {"job": "g3", "lane": "gate", "project": "gate_app", "task": "/tmp/worktrees/task-b:.",
                 "cmd": "python3 .kit-run/runner.py --remote .kit-run", "host": "mac-c", "ran": 18.0},
                {"job": "g4", "lane": "gate", "project": "web", "task": "web-tip-gate",
                 "cmd": "python3 -c 'import sys'", "host": "mac-d", "ran": 15.0},
                # Non-gate lanes on gate_* projects MUST be excluded (fails on main!)
                {"job": "b1", "lane": "batch", "project": "gate_app", "task": "app-batch-1",
                 "cmd": "bash scripts/ci/kit-part.sh 1 .ci-kit/files.json", "host": "mac-a", "ran": 40.0},
                {"job": "b2", "lane": "batch", "project": "gate_app", "task": "app-batch-checks", "host": "mac-a", "ran": 35.0},
                {"job": "w1", "lane": "work", "project": "gate_app", "task": "/tmp/worktrees/task-c:.",
                 "cmd": "npx vitest run test/a.test.ts", "host": "mac-b", "ran": 50.0},
                {"job": "r1", "lane": "release", "project": "web", "task": "web-release", "host": "mac-c", "ran": 60.0},
            ],
            "waiting": [
                # Row without a lane still falls back to prefix matching, and strips path from label
                {"job": "nl1", "project": "gate_agent", "task": "/tmp/worktrees/task-d:.",
                 "cmd": "/usr/bin/python3 scripts/check-types.py", "waited": 3.0},
                {"job": "w2", "lane": "work", "project": "gate_app", "task": "cr-pr-gate-fake", "waited": 9.0},
            ],
        }
        rows, src = live_gate.running_checks(queue, None, None, now=NOW)
        self.assertEqual(src, "ciq")
        ids = [r["id"] for r in rows]
        self.assertEqual(set(ids), {"g1", "g2", "g3", "g4", "nl1"})
        by_id = {r["id"]: r for r in rows}
        self.assertEqual(by_id["g1"]["check"], "router")
        self.assertEqual(by_id["g2"]["check"], "verify-local.py")
        self.assertEqual(by_id["g3"]["check"], "runner.py")
        self.assertEqual(by_id["g4"]["check"], "web-tip-gate")
        self.assertEqual(by_id["nl1"]["check"], "check-types.py")
        for row in rows:
            self.assertNotIn("/", str(row["check"]))
            self.assertNotIn("\\", str(row["check"]))

    def test_gate_html_has_no_innerhtml_or_logs_links(self) -> None:
        html = (HERE / "gate.html").read_text(encoding="utf-8")
        kit = (HERE / "chart-kit.js").read_text(encoding="utf-8")
        for forbidden in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "/#logs", "/factory/logs"):
            self.assertNotIn(forbidden, html)
            self.assertNotIn(forbidden, kit)
        self.assertIn("mob-more", html)
        self.assertIn("Show all ", html)
        self.assertIn("MOBILE_NOW_LIMIT = 3", html)

    def test_check_shard_rollup_pools_runs_and_percentiles(self) -> None:
        # Shard durations chosen so pooled nearest-rank p50/p90 != mean of per-shard percentiles:
        # tests-1 has 1 fast run (10s), tests-2 has 9 slow runs (100..180s).
        # Mean of per-shard p50s = (10 + 140) / 2 = 75s; pooled p50 (5th of 10) = 130s; pooled p90 (9th of 10) = 170s.
        runs = [
            ("heavy", "tests-1", True, 10.0, None),
            ("heavy", "tests-2", True, 100.0, None),
            ("heavy", "tests-2", True, 110.0, None),
            ("heavy", "tests-2", True, 120.0, None),
            ("heavy", "tests-2", True, 130.0, None),
            ("heavy", "tests-2", True, 140.0, None),
            ("heavy", "tests-2", True, 150.0, None),
            ("heavy", "tests-2", True, 160.0, None),
            ("heavy", "tests-2", True, 170.0, None),
            ("heavy", "tests-2", False, 180.0, "fail"),
            ("heavy", "router", True, 15.0, None),
            ("agent", "verify-shard-1/3", True, 20.0, None),
            ("agent", "verify-shard-2/3", True, 200.0, None),
            ("agent", "verify-shard-2/3", True, 220.0, None),
            ("agent", "verify-shard-3/3", False, 260.0, "fail"),
            ("agent", "verify-shard-3/3", True, 300.0, None),
        ]
        by_key = {(c["project"], c["id"]): c for c in gate_stats._aggregate_checks(runs)}
        self.assertIn(("heavy", "tests"), by_key)
        self.assertNotIn(("heavy", "tests-1"), by_key)
        self.assertNotIn(("heavy", "tests-2"), by_key)
        heavy_tests = by_key[("heavy", "tests")]
        self.assertEqual(heavy_tests["runs"], 10)
        self.assertEqual(heavy_tests["pass_rate"], 90.0)
        self.assertEqual((heavy_tests["p50_s"], heavy_tests["p90_s"]), (130, 170))
        self.assertIn(("heavy", "router"), by_key)

        self.assertIn(("agent", "verify-shard"), by_key)
        self.assertNotIn(("agent", "verify-shard-1/3"), by_key)
        agent_verify = by_key[("agent", "verify-shard")]
        self.assertEqual(agent_verify["runs"], 5)
        self.assertEqual(agent_verify["pass_rate"], 80.0)
        # Pooled sorted: [20, 200, 220, 260, 300] -> p50 index 2 (220), p90 index 4 (300)
        self.assertEqual((agent_verify["p50_s"], agent_verify["p90_s"]), (220, 300))

    def test_gate_answer_single_flight_and_15s_ttl_ignores_stamp_churn(self) -> None:
        clock = [1000.0]
        calls = [0]
        entered = Event()
        release = Event()
        empty_sources = gate_stats.GateSources(
            app_id="app", web_id="web", agent_id="agent", heavy_id="heavy",
            gate_root=self.root / "absent", journal_reader=lambda _s: "",
        )

        def fake_summary(_sources: gate_stats.GateSources, **kwargs: object) -> dict[str, object]:
            calls[0] += 1
            entered.set()
            release.wait(timeout=5.0)
            return {
                "at": clock[0], "days": kwargs["days"], "project": kwargs["project"],
                "projects": [], "running": [], "running_source": "ciq",
                "kpis": [{"id": "verdicts", "value": calls[0]}],
            }

        server._GATE_CACHE.clear()
        server._GATE_INFLIGHT.clear()
        try:
            with patch.object(server, "GATE_CLOCK", side_effect=lambda: clock[0]), \
                    patch.object(server, "gate_sources", return_value=empty_sources), \
                    patch.object(server, "gate_running", return_value=([], "ciq")), \
                    patch.object(gate_stats, "summary", side_effect=fake_summary):
                # 8 concurrent callers for the same (days, project) must trigger only 1 summary compute (single flight)
                barrier = Barrier(8)
                results: list[dict[str, object]] = []

                def worker() -> None:
                    barrier.wait(timeout=5.0)
                    results.append(json.loads(server.gate_answer("days=7")))

                threads = [Thread(target=worker) for _ in range(8)]
                for t in threads:
                    t.start()
                self.assertTrue(entered.wait(timeout=5.0))
                release.set()
                for t in threads:
                    t.join(timeout=5.0)
                self.assertEqual(calls[0], 1)
                self.assertEqual(len(results), 8)
                self.assertTrue(all(r["kpis"][0]["value"] == 1 for r in results))

                # Repeated calls within 15 s (even if source files change every second) hit cache with 0 recomputes
                for offset in (1.0, 5.0, 14.9):
                    clock[0] = 1000.0 + offset
                    body = json.loads(server.gate_answer("days=7"))
                    self.assertEqual(body["kpis"][0]["value"], 1)
                self.assertEqual(calls[0], 1)

                # Different (days, project) key computes independently
                body_30 = json.loads(server.gate_answer("days=30"))
                self.assertEqual(body_30["kpis"][0]["value"], 2)
                self.assertEqual(calls[0], 2)

                # Past GATE_REFRESH_S: gate_answer MUST return immediately with the last cached result
                # and trigger a non-blocking background refresh (fails on main, which blocks synchronously).
                bg_entered = Event()
                bg_release = Event()

                def slow_refresh(_sources: gate_stats.GateSources, **kwargs: object) -> dict[str, object]:
                    calls[0] += 1
                    bg_entered.set()
                    bg_release.wait(timeout=5.0)
                    return {
                        "at": clock[0], "days": kwargs["days"], "project": kwargs["project"],
                        "projects": [], "running": [], "running_source": "ciq",
                        "kpis": [{"id": "verdicts", "value": calls[0]}],
                    }

                clock[0] = 1000.0 + server.GATE_REFRESH_S + 1.0
                with patch.object(gate_stats, "summary", side_effect=slow_refresh):
                    t0 = time.monotonic()
                    stale_body = json.loads(server.gate_answer("days=7"))
                    elapsed = time.monotonic() - t0
                    self.assertLess(elapsed, 0.5)
                    self.assertEqual(stale_body["kpis"][0]["value"], 1)
                    self.assertEqual(stale_body["at"], 1000.0)
                    self.assertTrue(bg_entered.wait(timeout=5.0))
                    bg_release.set()
                    deadline = time.monotonic() + 5.0
                    while time.monotonic() < deadline:
                        fresh = json.loads(server.gate_answer("days=7"))
                        if fresh["kpis"][0]["value"] == 3:
                            break
                        time.sleep(0.01)
                    self.assertEqual(fresh["kpis"][0]["value"], 3)
        finally:
            server._GATE_CACHE.clear()
            server._GATE_LAST_SEEN.clear()
            server._GATE_INFLIGHT.clear()
            server._GATE_BG_INFLIGHT.clear()

    def test_gate_refresh_step_only_refreshes_7d_and_recently_opened_windows(self) -> None:
        clock = [1000.0]
        computed_keys: list[tuple[int, str | None]] = []
        active_computes = [0]
        max_concurrent = [0]
        empty_sources = gate_stats.GateSources(
            app_id="app", web_id="web", agent_id="agent", heavy_id="heavy",
            gate_root=self.root / "absent", journal_reader=lambda _s: "",
        )

        def fake_summary(_sources: gate_stats.GateSources, **kwargs: object) -> dict[str, object]:
            active_computes[0] += 1
            max_concurrent[0] = max(max_concurrent[0], active_computes[0])
            computed_keys.append((kwargs["days"], kwargs["project"]))
            active_computes[0] -= 1
            return {
                "at": clock[0], "days": kwargs["days"], "project": kwargs["project"],
                "projects": [], "running": [], "running_source": "ciq", "kpis": [],
            }

        stamp = ["s0"]
        with patch.object(server, "GATE_CLOCK", side_effect=lambda: clock[0]), \
                patch.object(server, "gate_sources", return_value=empty_sources), \
                patch.object(server, "gate_running", return_value=([], "ciq")), \
                patch.object(gate_stats, "source_stamp", side_effect=lambda _s: stamp[0]), \
                patch.object(gate_stats, "summary", side_effect=fake_summary):
            # Initial refresh warms only (7, None)
            self.assertEqual(server.gate_refresh_step(mono=clock[0]), 1)
            self.assertEqual(computed_keys, [(7, None)])

            # User opens 30d at t=1005 -> (30, None) becomes active
            clock[0] = 1005.0
            server.gate_answer("days=30")
            self.assertEqual(computed_keys[-1], (30, None))

            # Advance 40 s with changed stamp -> refreshes both (7, None) and (30, None)
            computed_keys.clear()
            clock[0] = 1045.0
            stamp[0] = "s1"
            self.assertEqual(server.gate_refresh_step(mono=clock[0]), 2)
            self.assertEqual(set(computed_keys), {(7, None), (30, None)})

            # Advance past 10 minutes without anyone opening 30d -> (30, None) is pruned, only (7, None) refreshes
            computed_keys.clear()
            clock[0] = 1005.0 + server.GATE_ACTIVE_WINDOW_S + 35.0
            stamp[0] = "s2"
            self.assertEqual(server.gate_refresh_step(mono=clock[0]), 1)
            self.assertEqual(computed_keys, [(7, None)])
            self.assertNotIn((30, None), server._GATE_CACHE)
            self.assertEqual(max_concurrent[0], 1)

    def test_incremental_caches_match_cold_and_skip_rereading_evidence_and_rotated_log(self) -> None:
        app_ledger = self.root / "landing-ledger.jsonl"
        rotated_ledger = self.root / "landing-ledger.jsonl.1"
        rec1 = self.root / "rec1"
        rec2 = self.root / "rec2"
        rec1.mkdir()
        rec2.mkdir()
        p1 = rec1 / ".baseline-gate-result.json"
        p2 = rec2 / ".baseline-gate-result.json"
        p1.write_text(json.dumps({"verdict": "green", "budgetChargeSeconds": 50.0, "stepSeconds": {"smoke": 50.0}, "redSteps": []}))
        p2.write_text(json.dumps({"verdict": "green", "budgetChargeSeconds": 80.0, "stepSeconds": {"smoke": 80.0}, "redSteps": []}))
        rotated_ledger.write_text(json.dumps({
            "pr": 1, "dryRun": False, "requestedAt": iso(NOW - 3 * DAY), "gateFinishedAt": iso(NOW - 3 * DAY + 60),
            "verdictClass": "green", "queueWaitSeconds": 5.0, "gateRounds": 1, "records": str(rec1),
        }) + "\n")
        app_ledger.write_text(json.dumps({
            "pr": 2, "dryRun": False, "requestedAt": iso(NOW - 3600), "gateFinishedAt": iso(NOW - 3500),
            "verdictClass": "green", "queueWaitSeconds": 10.0, "gateRounds": 1, "records": str(rec2),
        }) + "\n")
        sources = gate_stats.GateSources(
            app_id="app", web_id="web", agent_id="agent", heavy_id="heavy",
            app_ledger=app_ledger, gate_root=self.root / "absent", journal_reader=lambda _s: "",
        )
        # Cold run populates caches
        cold1 = gate_stats.summary(sources, now=NOW, days=7)
        self.assertEqual(cold1["kpis"][0]["value"], 2)

        # Append a 3rd verdict to active ledger; rotated .1 and existing evidence p1/p2 must NOT be re-read
        rec3 = self.root / "rec3"
        rec3.mkdir()
        p3 = rec3 / ".baseline-gate-result.json"
        p3.write_text(json.dumps({"verdict": "green", "budgetChargeSeconds": 90.0, "stepSeconds": {"smoke": 90.0}, "redSteps": []}))
        with app_ledger.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps({
                "pr": 3, "dryRun": False, "requestedAt": iso(NOW - 1200), "gateFinishedAt": iso(NOW - 1100),
                "verdictClass": "green", "queueWaitSeconds": 10.0, "gateRounds": 1, "records": str(rec3),
            }) + "\n")

        orig_read_bytes = Path.read_bytes
        read_paths: list[str] = []

        def tracked_read_bytes(self_path: Path) -> bytes:
            read_paths.append(str(self_path))
            return orig_read_bytes(self_path)

        with patch.object(Path, "read_bytes", tracked_read_bytes):
            warm2 = gate_stats.summary(sources, now=NOW, days=7)
        self.assertNotIn(str(p1), read_paths)
        self.assertNotIn(str(p2), read_paths)
        self.assertIn(str(p3), read_paths)
        self.assertEqual(warm2["kpis"][0]["value"], 3)

        # Parity check: cold uncached summary must match warm incremental summary identically
        gate_stats.clear_caches()
        cold2 = gate_stats.summary(sources, now=NOW, days=7)
        self.assertEqual(warm2, cold2)

    def test_gate_live_stream_throttles_events_and_delivers_verdict_within_20s(self) -> None:
        empty_sources = gate_stats.GateSources(
            app_id="app", web_id="web", agent_id="agent", heavy_id="heavy",
            gate_root=self.root / "absent", journal_reader=lambda _s: "",
        )
        state = server._GateLiveState()
        stamp = ["s0"]
        gate_events_at: list[float] = []

        with patch.object(gate_stats, "source_stamp", side_effect=lambda _s: stamp[0]), \
                patch.object(server, "gate_running", return_value=([], "ciq")):
            # Initial tick records baseline stamp; never sends gate event on connect
            send_gate, _ = server._gate_live_step(empty_sources, state, 100.0, 15.0)
            self.assertFalse(send_gate)

            # Stamp churns every 1 s for 60 s -> at most 1 gate event per 15 s (4 events total)
            for sec in range(1, 61):
                stamp[0] = f"s{sec}"
                send_gate, _ = server._gate_live_step(empty_sources, state, 100.0 + sec, 15.0)
                if send_gate:
                    gate_events_at.append(100.0 + sec)
            self.assertEqual(gate_events_at, [115.0, 130.0, 145.0, 160.0])

            # Finished verdict arrives 1 s after the last event (t=161) and then files go quiet:
            # must still fire at t=175 (14 s after verdict, within 20 s) and not again after.
            stamp[0] = "verdict-done"
            fired: list[float] = []
            for sec in range(61, 100):
                send_gate, _ = server._gate_live_step(empty_sources, state, 100.0 + sec, 15.0)
                if send_gate:
                    fired.append(100.0 + sec)
            self.assertEqual(fired, [175.0])
            self.assertLessEqual(fired[0] - 161.0, 20.0)

    def test_http_routes_and_head_live_do_not_hang(self) -> None:
        empty_sources = gate_stats.GateSources(
            app_id="app", web_id="web", agent_id="agent", heavy_id="heavy",
            gate_root=self.root / "absent", journal_reader=lambda _s: "",
        )
        with patch.object(server, "gate_sources", return_value=empty_sources), \
                patch.object(server, "gate_running", return_value=([], "ciq")), \
                server.ThreadingHTTPServer(("127.0.0.1", 0), server.H) as httpd:
            thread = Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            try:
                for method, path, expected_ct in (
                    ("GET", "/gate", "text/html"),
                    ("GET", "/factory/ui.css", "text/css"),
                    ("GET", "/factory/chart-kit.js", "text/javascript"),
                    ("GET", "/factory/gate?days=7", "application/json"),
                    ("HEAD", "/factory/gate/live", "text/event-stream"),
                ):
                    conn = HTTPConnection(*httpd.server_address, timeout=5)
                    try:
                        conn.request(method, path)
                        resp = conn.getresponse()
                        body = resp.read()
                        self.assertEqual(resp.status, 200, (method, path))
                        self.assertIn(expected_ct, resp.getheader("Content-Type") or "")
                        if path.startswith("/factory/gate?"):
                            parsed = json.loads(body)
                            self.assertEqual(parsed["days"], 7)
                            self.assertEqual(parsed["projects"], [])
                    finally:
                        conn.close()
            finally:
                httpd.shutdown()


if __name__ == "__main__":
    unittest.main()
