import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import attempts


NOW = 21600
HOST = "runner-a"
FIRST = "20260101000000-aabb"
SECOND = "20260101000001-ccdd"


def collect(heavy=(), queue=(), ciq=(), outbox=(), ledger=(), invocations=()):
    return attempts.collect(heavy, queue, ciq, outbox, ledger, invocations)


class AttemptHealth(unittest.TestCase):
    def test_failed_heavy_attempt_counts_on_new_job_and_old_host(self):
        health = collect(
            heavy=[{"ts": NOW - 360, "job": FIRST, "pid": 89, "host": HOST,
                    "retrying": True, "attempt_class": "infra", "attempt_reason": "lost runner or result",
                    "to_exec_s": 80, "queued_s": 20}],
            queue=[{"ts": NOW - 360, "pid": 89, "msg": f"admission identity job={FIRST}"},
                   {"ts": NOW - 40, "pid": 89, "msg": f"admission identity job={SECOND}"}],
            ciq=[{"t": NOW - 300, "ev": "start", "job": FIRST, "host": HOST},
                 {"t": NOW - 60, "ev": "end", "job": FIRST, "host": HOST, "ran": 240,
                  "failure_class": "infra"},
                 {"t": NOW - 40, "ev": "left", "job": FIRST}])
        self.assertEqual(health.job(SECOND), {"retries": 1, "kind": "infra", "reason": "lost runner or result"})
        hosts, summary = attempts.summarize(health, NOW, lambda host: host)
        self.assertEqual(hosts[HOST]["count"], 1)
        self.assertEqual(summary["wasted_job_minutes"], 3)
        self.assertEqual(hosts[HOST]["recent"][0]["label"], "Job aabb")

    def test_a_final_end_is_kept_when_another_attempt_re_enters_the_queue(self):
        red = {"ts": NOW - 30, "job": SECOND, "host": HOST, "exit": 1, "attempt_class": "command"}
        health = collect(
            heavy=[{"ts": NOW - 360, "job": FIRST, "pid": 89, "host": HOST, "retrying": True, "attempt_class": "infra",
                    "attempt_reason": "lost runner or result"}, red],
            queue=[{"ts": NOW - 360, "pid": 89, "msg": f"admission identity job={FIRST}"},
                   {"ts": NOW - 40, "pid": 89, "msg": f"admission identity job={SECOND}"}])
        self.assertEqual(health.end(SECOND), red)

    def test_ciq_requeues_count_distinct_attempts_and_timeouts_once(self):
        health = collect(ciq=[
            {"t": NOW - 312, "ev": "start", "job": FIRST, "host": HOST},
            {"t": NOW - 300, "ev": "requeue", "job": FIRST, "from": HOST},
            {"t": NOW - 240, "ev": "start", "job": FIRST, "host": HOST},
            {"t": NOW - 120, "ev": "requeue", "job": FIRST, "from": HOST, "why": "timeout"},
            {"t": NOW - 80, "ev": "start", "job": FIRST, "host": HOST},
            {"t": NOW - 20, "ev": "end", "job": FIRST, "host": HOST, "failure_class": "timeout"},
            {"t": NOW - 10, "ev": "end", "job": SECOND, "host": HOST, "failure_class": "test", "ran": 1000},
        ])
        self.assertEqual(health.job(FIRST)["retries"], 2)
        self.assertEqual(health.job(FIRST)["kind"], "timeout")
        self.assertIsNone(health.job(SECOND))
        hosts, summary = attempts.summarize(health, NOW, lambda host: host)
        self.assertEqual(hosts[HOST]["count"], 3)
        self.assertEqual(summary["wasted_job_minutes"], 3.2)

    def test_requeue_before_execution_has_no_runtime(self):
        health = collect(
            queue=[{"ts": NOW - 8, "msg": f"copy-in slot wait job={FIRST} host={HOST} released after timeout"}],
            ciq=[{"t": NOW - 200, "ev": "start", "job": FIRST, "host": HOST},
                 {"t": NOW - 1, "ev": "requeue", "job": FIRST, "from": HOST,
                  "why": f"back in the queue after {HOST}"}])
        self.assertEqual(health.job(FIRST), {"retries": 1, "kind": "timeout", "reason": "copy-in timed out"})
        hosts, summary = attempts.summarize(health, NOW, lambda host: host)
        self.assertEqual(hosts[HOST]["count"], 1)
        self.assertEqual(summary["wasted_job_minutes"], 0)

    def test_runtime_is_clipped_at_hour_and_preparation_is_excluded(self):
        health = collect(heavy=[
            {"ts": NOW - 4000, "finished_at": NOW - 3540, "job": FIRST, "host": HOST,
             "duration_s": 400, "execution_timeout": True, "exit": 98},
            {"ts": NOW - 80, "finished_at": NOW - 1, "job": SECOND, "host": HOST, "retrying": True,
             "command_started": False, "attempt_reason": "copy-in failed", "duration_s": 79},
        ])
        hosts, summary = attempts.summarize(health, NOW, lambda host: host)
        self.assertEqual(summary["wasted_job_minutes"], 1)
        self.assertEqual(hosts[HOST]["count"], 2)
        self.assertEqual(health.job(FIRST)["reason"], "attempt timed out")

    def test_heavy_last_failure_echo_does_not_count_the_timeout_twice(self):
        retried = {"ts": NOW - 120, "finished_at": NOW - 60, "job": FIRST, "host": HOST, "attempt": 1,
                   "capped_s": 60, "retrying": True, "exit": 98}
        health = collect(heavy=[retried, dict(retried, retrying=False)])
        hosts, summary = attempts.summarize(health, NOW, lambda host: host)
        self.assertEqual(hosts[HOST]["count"], 1)
        self.assertEqual(summary["wasted_job_minutes"], 1)

    def test_plain_test_failure_is_an_ended_job_without_an_attempt_badge(self):
        red = {"ts": NOW - 90, "finished_at": NOW - 30, "job": FIRST, "host": HOST, "exit": 1}
        self.assertIsNotNone(attempts.source_time("heavy", red))
        self.assertIsNone(attempts.source_time("heavy", dict(red, exit=0)))
        health = collect(heavy=[red, {"ts": NOW - 90, "job": SECOND, "host": HOST, "exit": 0}])
        self.assertIsNone(health.job(FIRST))
        self.assertEqual(health.end(FIRST), red)
        self.assertIsNone(health.end(SECOND))
        retried = collect(heavy=[{"ts": NOW - 90, "job": SECOND, "root_job": FIRST, "host": HOST, "exit": 2}])
        self.assertIsNone(retried.end(FIRST))
        self.assertEqual(retried.end(SECOND)["exit"], 2)
        passed_after_retry = collect(heavy=[{"ts": NOW - 90, "job": FIRST, "host": HOST, "exit": 1, "retrying": True},
                                           {"ts": NOW - 20, "job": FIRST, "host": HOST, "exit": 0}])
        self.assertIsNone(passed_after_retry.end(FIRST))

    def test_reconnect_alone_is_no_problem_and_cgroup_reason_is_safe(self):
        health = collect(
            heavy=[{"ts": NOW - 100, "job": SECOND, "host": HOST, "memory_cap_gib": 4,
                    "exit": 137, "attempt_reason": "failure at /private/access-token"}],
            queue=[{"ts": NOW - 30, "msg": f"ssh reconnect host={HOST} job={FIRST} attempt=1 reason=/private/token"}])
        self.assertIsNone(health.job(FIRST))        # a reconnect that lost no attempt is no problem
        self.assertEqual(health.job(SECOND)["reason"], "cgroup memory cap reached")
        self.assertEqual(attempts.summarize(health, NOW, lambda host: host)[1]["wasted_job_minutes"], 0)
        self.assertNotIn("/private", str(attempts.summarize(health, NOW, lambda host: host)))

    def test_ssh_connect_timeouts_are_infra_and_real_command_timeouts_stay_timeouts(self):
        seed = ("heavy: --remote-ref: reason=cheap_worktree_seed_failed detail=ssh connection timed out for "
                + HOST)
        health = collect(heavy=[
            {"ts": NOW - 400, "job": "retry", "host": HOST, "retrying": True, "attempt_reason": "SSH connection reset"},
            {"ts": NOW - 300, "finished_at": NOW - 290, "job": FIRST, "host": HOST, "exit": 75, "attempt_reason": seed},
            {"ts": NOW - 200, "finished_at": NOW - 190, "job": SECOND, "host": HOST, "exit": 255,
             "attempt_reason": f"ssh connection timed out for {HOST}"},
            {"ts": NOW - 100, "finished_at": NOW - 90, "job": "20260101000002-eeff", "host": HOST, "exit": 124},
        ])
        self.assertEqual(health.job(FIRST), {"retries": 0, "kind": "infra", "reason": "copy seed failed: SSH timed out"})
        self.assertEqual(health.job(SECOND), {"retries": 0, "kind": "infra", "reason": "SSH connect timed out"})
        self.assertEqual(health.job("retry"), {"retries": 1, "kind": "infra", "reason": "SSH connection interrupted"})
        self.assertEqual(health.job("20260101000002-eeff"),
                         {"retries": 0, "kind": "timeout", "reason": "attempt timed out"})

    def test_land_alerts_match_timed_ledger_and_host_wait_has_no_fake_runtime(self):
        health = collect(
            outbox=[{"at": NOW - 10, "kind": "cicd", "alert": "gate-budget", "pr": 5},
                    {"at": NOW - 12, "kind": "cicd", "key": "host-wait"}],
            ledger=[{"pr": 5, "outcome": "not-landed", "verdictClass": "budget",
                     "gateStartedAt": NOW - 132, "gateFinishedAt": NOW - 11,
                     "stageSeconds": {"queue": 61}}])
        self.assertEqual(health.job("pr:5")["reason"], "gate budget exceeded")
        self.assertEqual(health.job("land")["reason"], "waiting for a host")
        _, summary = attempts.summarize(health, NOW, lambda host: host)
        self.assertEqual(len(summary["landing"]), 2)
        self.assertEqual(summary["wasted_job_minutes"], 1)

    def test_landing_invocation_uses_failed_gate_attempt_and_keeps_code_red_out(self):
        health = collect(invocations=[{"job": 42, "started_at": NOW - 190, "finished_at": NOW - 10, "attempts": [
            {"result": "infra", "elapsed_seconds": 120, "host": HOST},
            {"result": "red", "elapsed_seconds": 60}]}])
        self.assertEqual(health.job("land-job:42")["retries"], 1)
        hosts, summary = attempts.summarize(health, NOW, lambda host: host)
        self.assertEqual(summary["wasted_job_minutes"], 2)
        self.assertEqual(hosts[HOST]["count"], 1)

    def test_tail_handles_partial_lines_rotation_and_missing_source(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "events.jsonl"
            tail = attempts.Tail(path, 1024, rotated=True)
            self.assertEqual(list(tail.poll()), [])
            path.write_text('{"n":1}\n{"n":')
            self.assertEqual(list(tail.poll()), [{"n": 1}])
            path.rename(path.with_suffix(".jsonl.1"))
            with path.with_suffix(".jsonl.1").open("a") as out:
                out.write('2}\n')
            path.write_text('invalid row\n{"n":3}\n')
            self.assertEqual(list(tail.poll()), [{"n": 2}, {"n": 3}])
            self.assertEqual(list(tail.poll()), [])


    def test_factory_attempts_follow_compressed_rolls(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "ciq.jsonl"

            def row(t, ev, **fields):
                return dict(t=t, ev=ev, job=FIRST, host=HOST, **fields)

            def lines(*rows):
                return "".join(json.dumps(entry) + "\n" for entry in rows).encode()

            path.with_name(path.name + ".1").write_bytes(lines(row(NOW - 90, "start")))
            path.with_name(f"{path.name}.0000000000000000000.gz").write_bytes(b"outside the window")
            for offset, data in (
                (70, row(NOW - 80, "requeue", why="timeout")),
                (40, row(NOW - 50, "start")),
            ):
                archive = path.with_name(f"{path.name}.{(NOW - offset) * 10**9:019}.gz")
                archive.write_bytes(gzip.compress(lines(data)))
            path.write_bytes(lines(row(NOW - 30, "requeue", why="timeout")))
            reader = attempts.Reader(dict.fromkeys(("heavy", "queue", "ciq", "outbox", "ledger", "invocations"))
                                     | {"ciq": path}, 1024)
            self.assertEqual(reader.poll(NOW + 1).job(FIRST)["retries"], 2)

            with path.open("ab") as stream:
                stream.write(lines(row(NOW - 20, "start")))
            archive = path.with_name(f"{path.name}.{(NOW - 10) * 10**9:019}")
            path.rename(archive)
            path.write_bytes(lines(row(NOW - 5, "end", failure_class="timeout", ran=15)))
            self.assertEqual(reader.poll(NOW + 1).job(FIRST)["retries"], 2)

            archive.with_suffix(archive.suffix + ".gz").write_bytes(gzip.compress(archive.read_bytes()))
            archive.unlink()
            self.assertEqual(reader.poll(NOW + 1).job(FIRST)["retries"], 2)
            self.assertEqual([at for at, _ in reader.rows["ciq"]],
                             [NOW - age for age in (90, 80, 50, 30, 20, 5)])
