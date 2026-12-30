import ast
import unittest
from pathlib import Path
from unittest.mock import patch

import attempts
import river

T0 = 100000.0


def job(k, ran_s, host="mini-1", lane="gate", **more):
    return dict({"k": k, "state": "running", "host": host, "ran_s": ran_s, "line": "acme-web", "lane": lane,
                 "station": "landing", "label": "unit tests " + k}, **more)


def agents(at, *runs):
    return {"at": at, "running": [{"run": run, "line": "acme-api", "job": "7", "label": "coding agent " + run,
                                   "host": "dev-box", "ran_s": ran} for run, ran in runs]}


def red(job_id):
    return attempts.collect([{"ts": T0, "job": job_id, "host": "mini-1", "exit": 1}], (), (), (), (), ())


CLEAN = attempts.collect((), (), (), (), (), ())


def by_key(payload):
    return {r["k"]: r for r in payload["runs"]}


class RunHistory(unittest.TestCase):
    def test_start_is_fixed_the_first_time_a_run_is_seen(self):
        runs = river.Runs()
        first = by_key(runs.update(T0, [job("a", 100, pr=7)], None, None, queue_at=T0 - 2))["a"]
        later = by_key(runs.update(T0 + 10, [job("a", 140)], None, None, queue_at=T0 + 9))["a"]
        self.assertEqual(first["started_at"], T0 - 102)
        self.assertEqual(later["started_at"], T0 - 102)
        self.assertEqual((later["status"], later["finished_at"], later["pr"]), ("running", None, 7))
        self.assertEqual({k: later[k] for k in ("host", "line", "lane", "station")},
                         {"host": "mini-1", "line": "acme-web", "lane": "gate", "station": "landing"})

    def test_a_run_ends_at_the_first_build_without_it(self):
        runs = river.Runs()
        runs.update(T0, [job("a", 60), job("b", 5)], None, None)
        out = by_key(runs.update(T0 + 5, [job("b", 10)], None, None))
        self.assertEqual((out["a"]["finished_at"], out["a"]["status"]), (T0 + 5, "ended"))
        self.assertEqual(out["b"]["status"], "running")
        again = by_key(runs.update(T0 + 9, [job("b", 14)], None, None))
        self.assertEqual(again["a"]["finished_at"], T0 + 5)

    def test_result_waits_for_the_attempt_health_then_settles(self):
        runs = river.Runs()
        runs.update(T0, [job("ok", 60), job("red", 60)], None, None)
        runs.update(T0 + 1, [], None, None)
        self.assertEqual({k: r["status"] for k, r in by_key(runs.update(T0 + 20, [], None, CLEAN)).items()},
                         {"ok": "ended", "red": "ended"})
        self.assertEqual({k: r["status"] for k, r in by_key(runs.update(T0 + 25, [], None, red("red"))).items()},
                         {"ok": "ended", "red": "fail"})
        self.assertEqual(by_key(runs.update(T0 + 90, [], None, None))["ok"]["status"], "ended")
        settled = by_key(runs.update(T0 + 95, [], None, CLEAN))
        self.assertEqual({k: r["status"] for k, r in settled.items()}, {"ok": "ok", "red": "fail"})

    def test_each_attempt_run_shows_its_own_result(self):
        runs = river.Runs()
        runs.update(T0, [job("root", 30)], None, None)
        runs.update(T0 + 1, [job("retry", 2)], None, None)
        runs.update(T0 + 2, [], None, None)
        retry = attempts.collect([{"ts": T0, "job": "retry", "root_job": "root", "exit": 3}], (), (), (), (), ())
        out = by_key(runs.update(T0 + 60, [], None, retry))
        self.assertEqual((out["root"]["status"], out["retry"]["status"]), ("ok", "fail"))

    def test_a_finished_run_shows_how_heavy_classed_its_end(self):
        ends = {"stopped": {"exit": 143, "attempt_class": "cancelled", "attempt_reason": "caller signal SIGTERM",
                            "caller_signal": "SIGTERM"},
                "refused": {"exit": 98, "attempt_class": "infra", "attempt_reason": "storage_reservation_failed"},
                "lost-link": {"exit": 130, "attempt_class": "infra", "attempt_reason": "caller signal SIGINT after 9 SSH reconnects"},
                "infra-code": {"exit": 98, "attempt_class": "command", "attempt_reason": "command failed"},
                "red": {"exit": 1, "attempt_class": "command", "attempt_reason": "command failed"},
                "old-log": {"exit": 2}}
        runs = river.Runs()
        runs.update(T0, [job(k, 60) for k in ends], None, None)
        health = attempts.collect([dict(end, ts=T0, job=k, host="mini-1") for k, end in ends.items()], (), (), (), (), ())
        out = by_key(runs.update(T0 + 5, [], None, health))
        self.assertEqual({k: r["status"] for k, r in out.items()},
                         {"stopped": "cancelled", "refused": "infra", "lost-link": "infra", "infra-code": "infra",
                          "red": "fail", "old-log": "fail"})
        self.assertEqual({k: out["stopped"][k] for k in ("exit", "signal", "attempt_class", "attempt_reason")},
                         {"exit": 143, "signal": "SIGTERM", "attempt_class": "cancelled", "attempt_reason": "caller signal SIGTERM"})
        self.assertEqual((out["infra-code"]["exit"], out["infra-code"]["attempt_class"]), (98, "command"))
        self.assertNotIn("attempt_class", out["old-log"])

    def test_the_end_of_a_run_reaches_the_page_without_paths_or_env_values(self):
        runs = river.Runs()
        runs.update(T0, [job("a", 60)], None, None)
        end = {"ts": T0, "job": "a", "host": "mini-1", "exit": 98, "attempt_class": "infra", "job_id": "43",
               "attempt_reason": "start refused: /var/lib/store/x is full", "duration_s": 61.5,
               "cmd": "TOKEN=hunter2 npm run gate -- --profile full"}
        out = by_key(runs.update(T0 + 5, [], None, attempts.collect([end], (), (), (), (), ())))["a"]
        self.assertEqual({k: out[k] for k in ("cmd", "attempt_reason", "caller_job", "duration_s")},
                         {"cmd": "npm run gate --", "attempt_reason": "start refused: … is full",
                          "caller_job": "43", "duration_s": 61.5})
        self.assertNotIn("hunter2", repr(out))

    def test_a_classed_end_stays_when_the_health_forgets_the_job(self):
        runs = river.Runs()
        runs.update(T0, [job("a", 60)], None, None)
        runs.update(T0 + 5, [], None, red("a"))
        self.assertEqual(by_key(runs.update(T0 + 90, [], None, CLEAN))["a"]["status"], "fail")

    def test_a_run_keeps_its_queue_start_usual_time_and_caller(self):
        runs = river.Runs()
        waited = job("waited", 100, waited_s=30, usual_s=420, caller="land gate")
        first = by_key(runs.update(T0, [waited, job("straight", 100, waited_s=0, caller="")], None, None))
        self.assertEqual((first["waited"]["started_at"], first["waited"]["queued_at"]), (T0 - 100, T0 - 130))
        self.assertEqual(first["straight"]["queued_at"], first["straight"]["started_at"])
        self.assertNotIn("caller", first["straight"])
        done = by_key(runs.update(T0 + 5, [], None, None))["waited"]
        self.assertEqual({k: done[k] for k in ("status", "queued_at", "waited_s", "usual_s", "caller")},
                         {"status": "ended", "queued_at": T0 - 130, "waited_s": 30, "usual_s": 420, "caller": "land gate"})

    def test_agent_runs_have_their_own_key_and_lane_and_no_result(self):
        runs = river.Runs()
        out = by_key(runs.update(T0, None, agents(T0 - 10, ("r1", 300)), CLEAN))
        self.assertEqual(out["agent:r1"]["started_at"], T0 - 310)
        self.assertEqual({k: out["agent:r1"][k] for k in ("lane", "station", "host", "line")},
                         {"lane": "agent", "station": "work", "host": "dev-box", "line": "acme-api"})
        runs.update(T0 + 1, None, agents(T0), CLEAN)
        done = by_key(runs.update(T0 + 600, None, agents(T0 + 590), CLEAN))["agent:r1"]
        self.assertEqual((done["finished_at"], done["status"]), (T0 + 1, "ended"))

    def test_an_unknown_input_leaves_its_runs_alone(self):
        runs = river.Runs()
        runs.update(T0, [job("a", 10)], agents(T0, ("r1", 10)), None)
        out = by_key(runs.update(T0 + 30, None, None, None))
        self.assertEqual({k: r["status"] for k, r in out.items()}, {"a": "running", "agent:r1": "running"})
        out = by_key(runs.update(T0 + 40, [], None, None))
        self.assertEqual({k: r["status"] for k, r in out.items()}, {"a": "ended", "agent:r1": "running"})

    def test_finished_runs_leave_after_the_window_running_runs_stay(self):
        runs = river.Runs()
        runs.update(T0, [job("old", 50), job("long", 7200)], None, None)
        runs.update(T0 + 1, [job("long", 7201)], None, None)
        self.assertEqual(set(by_key(runs.update(T0 + 3601, [job("long", 9000)], None, None))), {"old", "long"})
        self.assertEqual(set(by_key(runs.update(T0 + 3602, [job("long", 9000)], None, None))), {"long"})

    def test_finished_runs_are_capped_newest_first(self):
        runs = river.Runs(cap=3)
        for i in range(6):
            runs.update(T0 + 2 * i, [job("j%d" % i, 1)], None, None)
        out = by_key(runs.update(T0 + 20, [], None, None))
        self.assertEqual(set(out), {"j3", "j4", "j5"})

    def test_the_same_input_twice_changes_nothing(self):
        runs = river.Runs()
        runs.update(T0, [job("a", 10), job("b", 20)], agents(T0, ("r1", 5)), None)
        runs.update(T0 + 3, [job("b", 23)], agents(T0, ("r1", 5)), CLEAN)
        first = runs.update(T0 + 3, [job("b", 23)], agents(T0, ("r1", 5)), CLEAN)
        self.assertEqual(runs.update(T0 + 3, [job("b", 23)], agents(T0, ("r1", 5)), CLEAN), first)
        self.assertEqual([r["k"] for r in first["runs"]], ["b", "a", "agent:r1"])
        self.assertEqual(first["window_s"], 3600)

    def test_a_run_seen_again_runs_once(self):
        runs = river.Runs()
        runs.update(T0, [job("a", 10)], None, None)
        runs.update(T0 + 5, [], None, None)
        out = runs.update(T0 + 9, [job("a", 1)], None, None)
        self.assertEqual([(r["k"], r["status"], r["started_at"]) for r in out["runs"]], [("a", "running", T0 + 8)])

    def test_waiting_jobs_are_not_runs(self):
        out = river.Runs().update(T0, [dict(job("w", 0), state="waiting")], None, None)
        self.assertEqual(out["runs"], [])

    def test_sources_parse_as_python_3_9(self):
        for name in ("river.py", "attempts.py", "server.py", "test_river.py", "test_attempts.py",
                     "test_river_history.py"):
            ast.parse((Path(__file__).parent / name).read_text(), feature_version=(3, 9))


class ServerPayload(unittest.TestCase):
    def test_build_keeps_a_job_on_the_river_after_the_queue_lets_it_go(self):
        import server

        row = {"job": "20260101000000-aabb", "host": "mini-1", "ran": 120, "lane": "gate", "cmd": "make test"}

        def build(at, running):
            q = {"at": at, "hosts": {}, "samples": {}, "running": running, "waiting": []}
            with patch.dict(server.S, queue=q, queue_at=at), patch.object(server.time, "time", return_value=at):
                return by_key(server.build()["river"])

        with patch.object(server, "RIVER", river.Runs()), patch.object(server.FLOW, "update"), \
                patch.object(server, "read_json", return_value=None), patch.object(server.inplace, "latest", return_value=None):
            first = build(T0, [row])[row["job"]]
            second = build(T0 + 5, [])[row["job"]]
        self.assertEqual((first["started_at"], first["status"], first["host"]), (T0 - 120, "running", "mini-1"))
        self.assertEqual((second["started_at"], second["finished_at"], second["status"]), (T0 - 120, T0 + 5, "ended"))


if __name__ == "__main__":
    unittest.main()
