"""Tests of the queue core and of the client over a real socket. Run: python3 -m unittest -v test_ciq"""
import os as _os
_os.environ.setdefault("COMPUTE_SITE_CONFIG", _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "testdata", "site.json"))
import asyncio
import json
import os
import re
import shlex, shutil
import socket, subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import ciq_site; ciq_site.isolate_tests()    # before the import of a queue module
import ciq
from ciq_site import T  # noqa: E402  (real names: the site file's names section)
import test_overflow as provider_fixture      # the neutral provider block and plugin answers (provider lease1)

P = provider_fixture.P


def install_provider(q, now, **plugin):
    """The neutral overflow provider block (test_overflow.BLOCK) with one plugin answer."""
    q.policy["overflow_providers"] = json.loads(json.dumps(provider_fixture.BLOCK))
    q.provider_update(P, provider_fixture.reading(**plugin), now)


def fit(**extra):
    return dict({"fit": True, "cpu": 2.0, "cores": 10, "mem": 60}, **extra)


def no(why="cpu", msg="CPU 9.0 + 3.0 > 10"):
    return {"fit": False, "why": why, "msg": msg, "cpu": 9.0, "cores": 10, "mem": 60}


class MergeBatch(unittest.TestCase):
    def setUp(self):
        self.q = ciq.Queue()
        self.q.policy["mode"] = "order"
        self.now = 1000.0

    def job(self, name, project, batch="batch-1", lane="batch", **extra):
        info = {"id": name, "lane": lane, "merge_batch": {"project": project, "id": batch, **extra}}
        return self.q.hello(info, self.now)[0]

    def report(self, job, host=None, **options):
        hosts = {host: fit()} if host else {}
        return self.q.report(job, hosts, self.now, **options)

    def advance(self, seconds=1):
        self.now += seconds

    def holders(self):
        """Projects with a merge-batch job that runs or has a host granted."""
        return {job.batch_key[0] for job in self.q.jobs.values() if job.batch_key and not job.dry
                and (job.state != "waiting" or job.batch_grant or job.turn)}

    def test_a_project_that_waits_for_a_mac_does_not_hold_the_turn(self):
        blocked = self.job("blocked", "alpha")
        self.assertEqual(self.q.report(blocked, {"host-a": no()}, self.now)["turn"], [])
        rival = self.job("rival", "beta")
        self.assertEqual(self.report(rival, "host-b")["turn"], ["host-b"])
        self.assertEqual(self.q.report(blocked, {"host-a": fit()}, self.now)["merge_batch_hold"],
                         "waits for the merge batch turn: beta runs")
        self.assertTrue(self.q.take_turn(rival, "host-b", self.now))
        self.assertEqual(self.q.status(self.now)["merge_batch"]["active_projects"], ["beta"])

    def test_the_turn_moves_at_the_last_running_batch_job_end_not_after_a_timer(self):
        first, last = self.job("first", "alpha"), self.job("last", "alpha")
        for job, host in ((first, "host-a"), (last, "host-b")):
            self.assertEqual(self.report(job, host)["turn"], [host])
            self.assertTrue(self.q.take_turn(job, host, self.now))
        unplaced = self.job("unplaced", "alpha")
        self.assertEqual(self.q.report(unplaced, {"host-c": no()}, self.now)["turn"], [])
        rival = self.job("rival", "beta")
        self.assertIn("merge_batch_hold", self.report(rival, "host-c"))
        self.q.gone(first, self.now)
        self.assertIn("merge_batch_hold", self.report(rival, "host-c"))
        self.q.gone(last, self.now)
        self.assertEqual(self.report(rival, "host-c")["turn"], ["host-c"])

    def test_two_projects_never_have_batch_jobs_granted_at_the_same_time(self):
        alpha = self.job("alpha", "alpha")
        beta = self.job("beta", "beta")
        steps = [(alpha, {"host-a": no()}), (beta, {"host-b": fit()}), (alpha, {"host-a": fit()}),
                 (beta, {"host-b": fit()}), (alpha, {"host-a": fit()})]
        for job, hosts in steps:
            self.q.report(job, hosts, self.now)
            self.assertLessEqual(len(self.holders()), 1)
            self.advance()
        self.assertEqual(self.holders(), {"beta"})
        self.assertTrue(self.q.take_turn(beta, "host-b", self.now))
        self.assertIn("merge_batch_hold", self.report(alpha, "host-a"))
        self.q.gone(beta, self.now)
        self.assertEqual(self.report(alpha, "host-a")["turn"], ["host-a"])
        self.assertEqual(self.holders(), {"alpha"})

        gamma = self.job("gamma", "gamma")
        self.assertIn("merge_batch_hold", self.report(gamma, "host-c"))
        gamma.batch_since = self.now        # a grant from before the one-project rule
        gamma.batch_grant.add("host-c")
        self.assertTrue(self.q.take_turn(alpha, "host-a", self.now))
        self.assertFalse(self.q.take_turn(gamma, "host-c", self.now))
        self.assertEqual([row["job"] for row in self.q.status(self.now)["running"]], ["alpha"])

    def test_max_parallel_projects_is_off_unless_an_integer_of_two_or_more(self):
        for merge_batch, running in (({}, 1), ({"max_parallel_projects": "2"}, 1), ({"max_parallel_projects": True}, 1),
                                     ({"max_parallel_projects": 0}, 1), ({"max_parallel_projects": 2}, 2)):
            with self.subTest(merge_batch=merge_batch):
                self.setUp()
                self.q.policy["merge_batch"] = merge_batch
                for name, project, batch in (("a", "alpha", "1"), ("d", "alpha", "2"), ("b", "beta", "1"), ("c", "gamma", "1")):
                    job = self.job(name, project, batch)
                    if self.report(job, "host-" + name)["turn"]:
                        self.assertTrue(self.q.take_turn(job, "host-" + name, self.now))
                    if name == "d":
                        job.batch_since, job.batch_grant = self.now, {"host-d"}
                        self.assertFalse(self.q.take(job, "host-d", self.now), "a second alpha batch")
                self.assertEqual([row["job"] for row in self.q.status(self.now)["running"]], ["a", "b"][:running])
                self.assertEqual(self.q.status(self.now)["merge_batch"]["max_parallel_projects"], running)

    def test_cpu_blocked_project_holds_no_turn_and_a_restart_keeps_the_running_one(self):
        web_jobs = ["web-%d" % i for i in range(3)]
        for name in web_jobs:
            job = self.q.hello({"id": name, "lane": "batch", "cpu": 9.42,
                                "merge_batch": {"project": "web", "id": "unit"}}, self.now)[0]
            self.assertFalse(self.q.report(job, {"mac-a": no()}, self.now)["turn"])
        self.advance(454)
        app = self.job("app", "app")
        self.assertEqual(self.report(app, "mac-b")["turn"], ["mac-b"])
        self.assertTrue(self.q.take_turn(app, "mac-b", self.now))
        self.advance(76)
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "state")
            self.q.state_dump(path, self.now)
            restarted = ciq.Queue(self.q.policy)
            self.assertEqual(restarted.state_load(path, self.now), 1)
        self.q = restarted
        for job in [self.job(name, "web", "unit") for name in web_jobs]:
            self.assertIn("merge_batch_hold", self.report(job, "mac-a"))
        self.assertEqual(self.q.status(self.now)["merge_batch"]["active_projects"], ["app"])

    def test_old_take_cannot_start_a_project_without_the_turn(self):
        first = self.job("first", "alpha")
        self.assertEqual(self.report(first, "host-a")["turn"], ["host-a"])
        self.assertTrue(self.q.take_turn(first, "host-a", self.now))
        second = self.job("second", "beta")
        self.assertIn("merge_batch_hold", self.report(second, "host-b"))
        self.q.take(second, "host-b", self.now)
        self.assertEqual([row["job"] for row in self.q.status(self.now)["running"]], ["first"])

    def test_an_untaken_mac_grant_ends_with_its_turn_and_a_late_take_starts_nothing(self):
        first = self.job("first", "alpha")
        rival = self.job("rival", "beta")
        self.assertEqual(self.report(first, "host-a")["turn"], ["host-a"])
        self.advance(2 * self.q.policy["fresh_s"] + 1)
        self.q.expire(self.now)
        self.assertEqual(self.report(rival, "host-b")["turn"], ["host-b"])
        self.assertFalse(self.q.take(first, "host-a", self.now))
        self.assertTrue(self.q.take(rival, "host-b", self.now))
        self.assertEqual([row["job"] for row in self.q.status(self.now)["running"]], ["rival"])

    def test_the_holders_next_batch_waits_for_its_running_batch(self):
        first = self.job("first", "alpha")
        self.assertEqual(self.report(first, "host-a")["turn"], ["host-a"])
        self.assertTrue(self.q.take_turn(first, "host-a", self.now))
        self.advance()
        later = self.job("later", "alpha", "batch-2")
        self.advance()
        rival = self.job("rival", "beta")
        self.assertEqual(self.report(later, "host-b")["merge_batch_hold"], "waits for the merge batch turn: alpha runs")
        self.assertIn("merge_batch_hold", self.report(rival, "host-d"))
        self.q.take(later, "host-b", self.now)
        sibling = self.job("sibling", "alpha")
        self.assertEqual(self.report(sibling, "host-c")["turn"], ["host-c"])
        self.assertTrue(self.q.take_turn(sibling, "host-c", self.now))
        self.q.gone(first, self.now)
        self.assertIn("merge_batch_hold", self.report(later, "host-b"))
        self.q.gone(sibling, self.now)
        self.assertIn("merge_batch_hold", self.report(later, "host-b"))
        self.assertEqual(self.report(rival, "host-d")["turn"], ["host-d"])
        self.assertTrue(self.q.take_turn(rival, "host-d", self.now))
        self.q.gone(rival, self.now)
        self.assertEqual(self.report(later, "host-b")["turn"], ["host-b"])

    def test_the_oldest_waiting_rival_is_next_and_the_first_batch_with_a_mac_starts(self):
        current = self.job("current", "gamma")
        self.assertEqual(self.report(current, "host-c")["turn"], ["host-c"])
        self.q.take(current, "host-c", self.now)
        self.advance()
        first = self.job("first", "alpha")
        self.advance()
        second = self.job("second", "beta")
        self.assertIn("merge_batch_hold", self.report(first, "host-a"))
        self.assertIn("merge_batch_hold", self.report(second, "host-b"))
        self.assertEqual(self.q.status(self.now)["merge_batch"]["next_project"], "alpha")
        self.q.gone(current, self.now)
        self.assertEqual(self.q.status(self.now)["merge_batch"]["startable_projects"], ["alpha"])
        self.assertEqual(self.q.report(first, {"host-a": no()}, self.now)["turn"], [])
        self.assertIn("merge_batch_hold", self.q.report(first, {"host-a": no()}, self.now))
        self.assertEqual(self.report(second, "host-b")["turn"], ["host-b"])
        self.assertIn("merge_batch_hold", self.report(first, "host-a"))
        self.q.take(second, "host-b", self.now)
        self.q.gone(second, self.now)
        self.assertEqual(self.report(first, "host-a")["turn"], ["host-a"])

    def test_ordinary_lanes_remain_eligible_and_shadow_mode_releases_the_cap(self):
        first = self.job("first", "alpha")
        self.assertEqual(self.report(first, "host-a")["turn"], ["host-a"])
        for lane in ("hotfix", "gate", "revert", "work"):
            job = self.job(lane, "beta", lane=lane)
            self.assertEqual(self.report(job, "host-" + lane)["turn"], ["host-" + lane])
        other = self.job("other", "beta")
        self.assertIn("merge_batch_hold", self.report(other, "host-b"))
        self.q.policy["mode"] = "shadow"
        self.assertEqual(self.report(other, "host-b")["turn"], ["host-b"])
        self.assertNotIn("merge_batch", self.q.status(self.now))

    def test_local_candidate_holds_slot_until_it_reports_unavailable(self):
        first = self.job("local", "alpha")
        self.assertTrue(self.report(first, merge_batch_local=True)["merge_batch_managed"])
        other = self.job("other", "beta")
        held = self.report(other, "host-b")
        self.assertIn("merge_batch_hold", held)
        self.assertIsNone(held["overflow_go"])
        self.report(first)
        self.assertEqual(self.report(other, "host-b")["turn"], ["host-b"])
        self.assertIn("merge_batch_hold", self.report(first, merge_batch_local=True))

    def test_one_project_at_a_time_and_a_dry_preview_never_reserves(self):
        preview, _ = self.q.hello({"id": "preview", "lane": "batch", "dry": True,
                                  "merge_batch": {"project": "gamma", "id": "batch-1"}}, self.now)
        self.assertEqual(self.report(preview, "host-c")["turn"], ["host-c"])
        state = self.q.status(self.now)["merge_batch"]
        self.assertEqual((state["max_parallel_projects"], state["mode"], state["active_projects"]), (1, "work_conserving", []))
        first = self.job("first", "alpha")
        self.assertEqual(self.report(first, "host-a")["turn"], ["host-a"])
        second = self.job("second", "beta")
        self.assertIn("merge_batch_hold", self.report(second, "host-b"))
        self.assertTrue(self.q.take_turn(first, "host-a", self.now))
        self.assertEqual(self.q.status(self.now)["merge_batch"]["active_projects"], ["alpha"])
        self.assertIn("merge_batch_hold", self.report(second, "host-b"))

    def test_an_untaken_local_grant_holds_the_turn_until_the_job_ends(self):
        first = self.job("first", "alpha")
        self.report(first, merge_batch_local=True)
        other = self.job("other", "beta")
        self.advance()
        self.assertIn("merge_batch_hold", self.report(other, "host-b"))
        self.advance(2 * self.q.policy["fresh_s"])
        self.q.expire(self.now)
        self.assertIn("merge_batch_hold", self.report(other, "host-b"))
        self.assertTrue(self.q.take(first, "local", self.now))
        self.assertIn("merge_batch_hold", self.report(other, "host-b"))
        self.q.gone(first, self.now)
        self.assertEqual(self.report(other, "host-b")["turn"], ["host-b"])

    def test_lost_grant_releases_the_turn_without_another_pass(self):
        first = self.job("first", "alpha")
        rival = self.job("rival", "beta")
        self.assertEqual(self.report(first, "host-a")["turn"], ["host-a"])
        self.advance(2 * self.q.policy["fresh_s"] + 1)
        self.q.lost(first, "host-a", "host full", self.now)
        self.assertEqual(self.report(rival, "host-b")["turn"], ["host-b"])

    def test_untaken_provider_grant_holds_the_turn_after_a_stale_report(self):
        install_provider(self.q, self.now, sample=(provider_fixture.A, 15, self.now), day=(30, self.now))
        first, _ = self.q.hello({"id": "first", "lane": "batch", "overflow_capable": [P],
                                 "shape": "o__r|t", "merge_batch": {"project": "alpha", "id": "batch-1"}}, self.now)
        rival = self.job("rival", "beta")
        self.assertFalse(self.q.report(first, {T("{mini2}"): no()}, self.now)["overflow_go"])
        self.advance(300)
        reply = self.q.report(first, {T("{mini2}"): no()}, self.now)
        self.assertTrue(reply["overflow_go"], reply["overflow_why"])
        self.assertEqual(reply["overflow_go"]["provider"], P)
        self.advance(2 * self.q.policy["fresh_s"] + 1)
        self.assertIn("merge_batch_hold", self.report(rival, "host-b"))
        self.assertTrue(self.q.take(first, None, self.now, provider=P))
        self.q.gone(first, self.now)
        self.assertEqual(self.report(rival, "host-b")["turn"], ["host-b"])

    def test_last_shard_hands_over_without_a_green_verdict(self):
        first = self.job("first", "app")
        last = self.job("last", "app")
        for job, host in ((first, "host-a"), (last, "host-d")):
            self.assertEqual(self.report(job, host)["turn"], [host])
            self.assertTrue(self.q.take_turn(job, host, self.now))
        self.advance()
        older = self.job("older", "web")
        self.advance()
        newer = self.job("newer", "gamma")
        self.assertIn("merge_batch_hold", self.report(newer, "host-c"))
        self.assertIn("merge_batch_hold", self.report(older, "host-b"))
        self.q.gone(first, self.now)
        self.assertIn("merge_batch_hold", self.report(older, "host-b"))
        self.q.gone(last, self.now)
        self.assertEqual(self.report(older, "host-b")["turn"], ["host-b"])
        self.assertIn("merge_batch_hold", self.report(newer, "host-c"))

    def test_restored_running_batch_counts_toward_the_limit(self):
        self.q.policy.update(sampler=True, minis=["host-a"])
        first = self.job("first", "alpha")
        self.assertEqual(self.report(first, "host-a")["turn"], ["host-a"])
        self.q.take(first, "host-a", self.now)
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "state")
            self.q.state_dump(path, self.now)
            new = ciq.Queue(self.q.policy)
            self.assertEqual(new.state_load(path, self.now), 1)
        self.q = new
        other = self.job("other", "beta")
        self.assertIn("merge_batch_hold", self.report(other, "host-b"))


class Placement(unittest.TestCase):
    def setUp(self):
        self.now = 1000000
        self.q = ciq.Queue()
        self.q.policy["mode"] = "order"
        self.q.policy["turns"]["backfill"] = True
        self.q.policy["sampler"] = False
        self.home = ciq.AGENT_HOME_HOST
        self.mac = T("{mini2}")

    def job(self, name, lane, cpu, age=0):
        job, _ = self.q.hello(dict(id=name, lane=lane, cpu=cpu, submitted_at=self.now - age), self.now)
        return job

    def report(self, job, now=None, **hosts):
        now = self.now if now is None else now
        return self.q.report(job, {host: fit(cpu=busy, cpu_at=now) for host, busy in hosts.items()},
                             now, cpu_gate=True)

    def test_late_is_visible_without_granting_room(self):
        job = self.job("work", "work", 3)
        self.assertTrue(self.report(job, **{self.mac: 9})["placement"])
        self.assertEqual(job.state, "waiting")
        self.assertEqual(job.turn, {})
        self.assertEqual(self.report(job, self.now + 299, **{self.mac: 9})["turn"], [])
        self.assertFalse(self.q.status(self.now + 299)["waiting"][0]["is_late"])
        self.assertEqual(self.report(job, self.now + 300, **{self.mac: 9})["turn"], [])
        status = self.q.status(self.now + 300)
        self.assertTrue(status["waiting"][0]["is_late"])
        self.assertEqual(status["counts"]["late"], 1)
        self.assertEqual(self.report(job, self.now + 350, **{self.mac: 0})["turn"], [self.mac])
        self.assertTrue(self.q.take_turn(job, self.mac, self.now + 350))
        self.assertEqual(self.q.status(self.now + 350)["counts"]["late"], 0)

    def test_home_pressure_applies_to_home_while_a_gate_needs_the_mac(self):
        job = self.job("work", "work", 3)
        gate = self.job("gate", "gate", 8)
        blocked = {"fit": False, "why": "home_pressure", "msg": "agents' memory full avg60 9.4% >= 2%"}
        self.assertEqual(self.report(gate, **{self.mac: 0})["turn"], [self.mac])
        hosts = {self.home: blocked, self.mac: fit(cpu=0, cpu_at=self.now)}
        reply = self.q.report(job, hosts, self.now, cpu_gate=True)
        self.assertTrue(reply["home_pressure"])
        self.assertEqual(reply["turn"], [])
        self.q.gone(gate, self.now)
        self.assertEqual(self.q.report(job, hosts, self.now, cpu_gate=True)["turn"], [self.mac])
        self.assertFalse(self.q.take_turn(job, self.home, self.now))

    def test_stale_mini1_cpu_does_not_attract_a_start(self):
        mini1 = T("{mini1}")
        job = self.job("gate", "gate", 2, age=600)
        hosts = {mini1: fit(cpu=0, cpu_at=self.now - ciq.PLACEMENT_WINDOW_S - 1),
                 self.mac: fit(cpu=10, cpu_at=self.now)}
        reply = self.q.report(job, hosts, self.now, cpu_gate=True)
        self.assertEqual(reply["turn"], [])
        self.assertIn("no fresh measurement", reply["deny"][mini1]["why"])
        self.assertTrue(self.q.status(self.now)["waiting"][0]["is_late"])

    def test_missing_and_paused_mini1_sampler_block_even_fresh_client_reports(self):
        log = []
        self.q.log = log.append
        mini1 = T("{mini1}")
        self.q.policy.update(minis=[mini1], sampler=True)
        job = self.job("gate", "gate", 2)
        self.assertEqual(self.report(job, **{mini1: 0})["turn"], [])
        self.q.sample_gap_tick(self.now)
        self.q.sample_gap_tick(self.now + 30)
        self.assertFalse([row for row in log if row["ev"] == "sampler_no_fresh_sample"])
        self.q.sample_gap_tick(self.now + 31)
        self.q.sample_gap_tick(self.now + 32)
        self.assertEqual([row["host"] for row in log if row["ev"] == "sampler_no_fresh_sample"], [mini1])
        self.q.sessions[mini1] = {"paused": True}
        self.q.samples[mini1] = (self.now + 32, dict(cores=10, cpu_busy=0))
        self.assertEqual(self.report(job, self.now + 32, **{mini1: 0})["turn"], [])
        self.q.sessions[mini1]["paused"] = False
        self.q.sample_gap_tick(self.now + 32)
        self.assertEqual(self.report(job, self.now + 32, **{mini1: 0})["turn"], [mini1])
        self.q.sessions[mini1]["paused"] = True
        self.assertTrue(self.q.take_turn(job, mini1, self.now + 33))

    def test_owner_load_pause_uses_a_fresh_client_probe(self):
        mini1 = T("{mini1}")
        self.q.policy.update(minis=[mini1], sampler=True)
        self.q.sessions[mini1] = {"paused": True, "paused_why": "other load"}
        self.q.samples[mini1] = (self.now - 5, dict(cores=10, cpu_busy=10))
        job = self.job("gate", "gate", 2)
        stale = fit(cpu=0, cpu_at=self.now - ciq.PLACEMENT_WINDOW_S - 1)
        reply = self.q.report(job, {mini1: stale}, self.now, cpu_gate=True)
        self.assertIn("no fresh measurement", reply["deny"][mini1]["why"])
        self.assertEqual(self.report(job, **{mini1: 9.7})["turn"], [])
        self.assertEqual(self.report(job, self.now + 1, **{mini1: 7.5})["turn"], [mini1])

    def test_old_running_grant_reverts_to_measured_cpu(self):
        running = self.job("running", "work", 8)
        self.assertEqual(self.report(running, **{self.mac: 0})["turn"], [self.mac])
        self.q.take(running, self.mac, self.now)
        waiting = self.job("waiting", "work", 4)
        self.assertEqual(self.report(waiting, self.now + 59, **{self.mac: 1})["turn"], [])
        self.assertEqual(self.report(waiting, self.now + 60, **{self.mac: 1})["turn"], [self.mac])

    def test_warmup_topup_does_not_double_count_measured_job_cpu(self):
        job = self.job("work", "work", 2)
        host = fit(cpu=8, cpu_at=self.now, cpu_jobs={"remote": 5},
                   cpu_grants={"remote": {"cpus": 5, "started": self.now - 1}})
        self.assertEqual(self.q.report(job, {self.mac: host}, self.now, cpu_gate=True)["turn"], [self.mac])

    def test_warmup_credits_busy_cpu_before_job_attribution(self):
        running = self.job("running", "work", 4)
        self.assertEqual(self.report(running, **{self.mac: 4})["turn"], [self.mac])
        self.assertTrue(self.q.take_turn(running, self.mac, self.now))
        waiting = self.job("waiting", "work", 2)
        self.assertEqual(self.report(waiting, self.now + 1, **{self.mac: 8})["turn"], [self.mac])

    def test_warmup_retains_grant_when_process_attribution_disappears(self):
        job = self.job("waiting", "work", 2)
        baseline = fit(cpu=8, cpu_at=self.now, cpu_jobs={"existing": 6})
        self.q.note_placement_sample(self.mac, baseline, self.now)
        now = self.now + 1
        host = fit(cpu=8, cpu_at=now, cpu_grants={"starting": {"cpus": 4, "started": self.now}})
        self.assertEqual(self.q.report(job, {self.mac: host}, now, cpu_gate=True)["turn"], [])

    def test_warmup_credits_unattributed_cpu_only_once_across_jobs(self):
        self.q.policy["placement"]["need_cap_by_lane"] = {"work": 1}
        job = self.job("waiting", "work", 1)
        self.q.note_placement_sample(self.mac, fit(cpu=4, cpu_at=self.now), self.now)
        now = self.now + 5
        grants = {name: {"cpus": 3, "started": self.now} for name in ("first", "second")}
        host = fit(cpu=7, cpu_at=now, cpu_grants=grants)
        self.assertEqual(self.q.report(job, {self.mac: host}, now, cpu_gate=True)["turn"], [])

    def test_warmup_does_not_credit_a_different_jobs_attributed_cpu(self):
        self.q.policy["placement"]["overcommit"] = 1.0
        job = self.job("waiting", "work", 2)
        baseline = fit(cpu=4, cpu_at=self.now, cpu_jobs={"existing": 2})
        self.q.note_placement_sample(self.mac, baseline, self.now)
        now = self.now + 5
        host = fit(cpu=8, cpu_at=now, cpu_jobs={"existing": 6},
                   cpu_grants={"starting": {"cpus": 4, "started": self.now}})
        self.assertEqual(self.q.report(job, {self.mac: host}, now, cpu_gate=True)["turn"], [])

    def test_overcommit_threshold(self):
        job = self.job("work", "work", 3)
        self.assertEqual(self.report(job, **{self.mac: 8.51})["turn"], [])
        self.assertEqual(self.report(job, self.now + 1, **{self.mac: 8.5})["turn"], [self.mac])
        self.q.policy["placement"]["overcommit"] = 1.0
        self.assertEqual(self.report(job, self.now + 2, **{self.mac: 8.5})["turn"], [])
        self.q.policy["placement"]["overcommit"] = 1.3
        self.assertEqual(self.report(job, self.now + 3, **{self.mac: 9.9})["turn"], [self.mac])

    def test_small_job_starts_at_half_a_core(self):
        job = self.job("work", "work", 1)
        self.assertEqual(self.report(job, **{self.mac: 9.51})["turn"], [])
        self.assertEqual(self.report(job, self.now + 1, **{self.mac: 9.5})["turn"], [self.mac])

    def test_need_cap_uses_the_lower_of_the_cap_and_ask(self):
        job = self.job("work", "work", 7.3)
        self.assertEqual(self.report(job, **{self.mac: 9})["turn"], [])
        self.q.policy["placement"]["need_cap_by_lane"] = {"work": 1}
        self.assertEqual(self.report(job, self.now + 1, **{self.mac: 9.01})["turn"], [])
        self.assertEqual(self.report(job, self.now + 2, **{self.mac: 9})["turn"], [self.mac])
        self.q.gone(job, self.now + 3)
        small = self.job("small", "work", 0.4)
        self.assertEqual(self.report(small, self.now + 4, **{self.mac: 9.6})["turn"], [self.mac])

    def test_zero_need_cap_still_requires_positive_room(self):
        self.q.policy["placement"]["need_cap_by_lane"] = {"work": 0}
        job = self.job("work", "work", 6.5)
        self.assertEqual(self.report(job, **{self.mac: 10})["turn"], [])
        self.assertEqual(self.report(job, self.now + 1, **{self.mac: 9.99})["turn"], [self.mac])

    def test_merge_path_lanes_without_caps_require_the_full_ask(self):
        self.q.policy["placement"]["overcommit"] = 1.3
        self.q.policy["placement"]["need_cap_by_lane"] = {"work": 2}
        for lane in ("hotfix", "revert", "gate", "batch", "release"):
            with self.subTest(lane=lane):
                job = self.job(lane, lane, 6.5)
                denied = self.report(job, **{self.mac: 4.55})
                self.assertIn("6.50 needed", denied["deny"][self.mac]["why"])
                self.q.gone(job, self.now)
        preland, _ = self.q.hello(dict(id="preland", lane="gate", cpu=6.5, preland=True), self.now)
        denied = self.report(preland, **{self.mac: 4.55})
        self.assertIn("6.50 needed", denied["deny"][self.mac]["why"])

    def test_explicit_caps_apply_to_gate_batch_and_preland(self):
        self.q.policy["placement"]["need_cap_by_lane"] = {"gate": 4.0, "batch": 6.0}
        for lane, preland, ask, need in (("gate", False, 6.381, 4.0), ("batch", False, 8.0, 6.0),
                                         ("gate", True, 6.381, 4.0), ("gate", False, 2.0, 2.0)):
            with self.subTest(lane=lane, preland=preland, ask=ask):
                now = self.now
                job, _ = self.q.hello(dict(id="job", lane=lane, cpu=ask, preland=preland), now)
                reply = self.report(job, now, **{self.mac: 10 - need + 0.01})
                self.assertIn("%.2f needed" % need, reply["deny"][self.mac]["why"])
                self.assertEqual(self.report(job, now + 60, **{self.mac: 10 - need})["turn"], [self.mac])
                self.q.gone(job, now + 61)
                self.now += 120

    def test_policy_checker_accepts_every_default_placement_lane(self):
        caps = {lane: 4.0 for lane in self.q.policy["lanes"]}
        self.assertEqual(ciq.ciq_rules.check_policy({"placement": {"need_cap_by_lane": caps}}), [])

    def test_merge_path_small_and_oversized_jobs_still_require_their_ask(self):
        small = self.job("small-gate", "gate", 1)
        self.assertEqual(self.report(small, **{self.mac: 9.5})["turn"], [])
        self.q.gone(small, self.now + 1)
        large = self.job("large-gate", "gate", 12)
        self.assertEqual(self.report(large, self.now + 60, **{self.mac: 0})["turn"], [])
        big_host = T("{laptop}")
        now = self.now + 61
        reply = self.q.report(large, {big_host: fit(cores=14, cpu=3, cpu_at=now)}, now, cpu_gate=True)
        self.assertEqual(reply["turn"], [])
        now += 60
        reply = self.q.report(large, {big_host: fit(cores=14, cpu=2, cpu_at=now)}, now, cpu_gate=True)
        self.assertEqual(reply["turn"], [big_host])

    def test_a_partial_policy_section_keeps_the_defaults(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "policy.json")
            with open(path, "w") as stream:
                json.dump({"placement": {"late_after_s": 100}, "hold": {"enabled": True}, "whole": {"hosts": ["mini1"]}}, stream)
            policy = ciq.load_policy(path)
            self.assertEqual((policy["placement"]["late_after_s"], policy["placement"]["warmup_s"]), (100, 60))
            self.assertNotIn("hold", policy)            # the deleted head-of-line hold: a live row does nothing
            self.assertNotIn("whole", policy)           # the deleted whole-host slot: a live row does nothing

    def test_warmup_consumes_the_overcommit_budget(self):
        first = self.job("first", "work", 1.2)
        self.assertEqual(self.report(first, **{self.mac: 9.9})["turn"], [self.mac])
        self.assertTrue(self.q.take_turn(first, self.mac, self.now))
        second = self.job("second", "work", 1.2)
        self.assertEqual(self.report(second, self.now + 1, **{self.mac: 9.9})["turn"], [])

    def test_only_head_can_start_an_oversized_job_on_an_empty_host(self):
        first = self.job("first", "work", 12)
        second = self.job("second", "work", 1)
        self.assertEqual(self.report(first, **{self.mac: 0})["turn"], [self.mac])
        self.assertEqual(self.report(second, **{self.mac: 0})["turn"], [])
        self.assertTrue(self.q.take_turn(first, self.mac, self.now))
        self.assertEqual(self.report(second, self.now + 1, **{self.mac: 0})["turn"], [])
        self.q.gone(first, self.now + 1)
        self.assertEqual(self.report(second, self.now + 1, **{self.mac: 0})["turn"], [self.mac])

    def test_expired_turn_cannot_spend_cpu_twice(self):
        first = self.job("first", "work", 8)
        second = self.job("second", "gate", 8)
        self.assertEqual(self.report(first, **{self.mac: 0})["turn"], [self.mac])
        self.assertEqual(self.report(second, self.now + 1, **{self.mac: 0})["turn"], [])
        self.assertEqual(self.report(second, self.now + 31, **{self.mac: 0})["turn"], [self.mac])
        self.assertTrue(self.q.take_turn(second, self.mac, self.now + 31))
        self.assertTrue(self.q.take_turn(second, self.mac, self.now + 32))
        self.assertFalse(self.q.take_turn(first, self.mac, self.now + 32))
        self.assertEqual([job.id for job in self.q.running_on(self.mac)], [second.id])

    def test_mini1_missed_turn_moves_to_next_job_without_a_retry(self):
        mini1 = T("{mini1}")
        self.q.policy["sampler_limits"] = {mini1: {"max_self_pct": 2}}
        first = self.job("first", "gate", 8)
        second = self.job("second", "work", 8)
        self.assertEqual(self.report(first, **{mini1: 0})["turn"], [mini1])
        self.assertEqual(self.report(second, self.now + 9, **{mini1: 0})["turn"], [])
        self.assertEqual(self.report(second, self.now + 10, **{mini1: 0})["turn"], [mini1])
        self.assertFalse(self.q.take_turn(first, mini1, self.now + 10))
        self.assertGreater(first.cool[mini1], self.now + 10)

    def test_cloudvm_eligible_job_gets_free_overflow_on_first_full_pass_after_its_lane_delay(self):
        install_provider(self.q, self.now)
        job, _ = self.q.hello({"id": "overflow", "lane": "work", "cpu": 2, "overflow_capable": [P],
                               "shape": "repo|family", "submitted_at": self.now - 10}, self.now)
        self.q.policy["placement"][P + "_overflow"] = False
        self.assertIsNone(self.report(job, **{self.mac: 10})["overflow_go"])
        del self.q.policy["placement"][P + "_overflow"]
        reply = self.report(job, **{self.mac: 10})
        self.assertFalse(reply["turn"])
        self.assertEqual((reply["overflow_go"]["provider"], reply["overflow_go"]["source"]["kind"]), (P, "included"))
        self.assertEqual(reply["overflow_go"]["source"]["receipt"]["price"], 0)

    def test_take_honors_reserved_cpu_after_the_sample_changes(self):
        job = self.job("work", "work", 2)
        self.assertEqual(self.report(job, **{self.mac: 0})["turn"], [self.mac])
        self.q.samples[self.mac] = (self.now + 1, dict(cores=10, cpu_busy=10))
        self.assertTrue(self.q.take_turn(job, self.mac, self.now + 2))
        self.assertEqual(job.turn, {})
        self.assertEqual(job.state, "running")

    def test_measured_turn_is_exclusive(self):
        first = self.job("first", "gate", 2)
        second = self.job("second", "gate", 2)
        self.assertEqual(self.report(first, **{self.mac: 0})["turn"], [self.mac])
        reply = self.report(second, self.now + 1, **{self.mac: 0})
        self.assertEqual(reply["turn"], [])
        self.assertEqual(reply["deny"][self.mac]["job"], first.id)
        self.assertFalse(self.q.take_turn(second, self.mac, self.now + 1))
        self.assertTrue(self.q.take_turn(first, self.mac, self.now + 1))
        self.assertEqual(self.report(second, self.now + 2, **{self.mac: 0})["turn"], [self.mac])

    def test_replay_overlapping_grants(self):
        self.now += 0.55
        mini1 = T("{mini1}")
        self.q.policy["placement"]["turn_ttl_s_by_host"] = {mini1: 30}
        first = self.job("first", "gate", 1.216)
        second = self.job("second", "gate", 1.216)
        self.assertEqual(self.report(first, **{mini1: 7.50})["turn"], [mini1])
        next_reply = self.report(second, self.now + 0.08, **{mini1: 7.50})
        stamp = self.now + 0.09
        self.q.samples[mini1] = (stamp, dict(cores=10, cpu_busy=7.58))
        self.assertTrue(self.q.take_turn(first, mini1, self.now + 0.23))
        self.assertEqual(next_reply["turn"], [])
        self.q.gone(first, self.now + 0.24)
        self.assertEqual(self.report(second, self.now + 0.25, **{mini1: 7.58})["turn"], [mini1])
        self.assertTrue(self.q.take_turn(second, mini1, self.now + 0.26))

    def test_waiting_turns_are_not_running_cpu_warmup(self):
        holder = self.job("holder", "gate", 2)
        self.assertEqual(self.report(holder, **{self.mac: 7})["turn"], [self.mac])
        waiting = self.job("waiting", "gate", 2)
        host = fit(cpu=7, cpu_at=self.now)
        room = self.q.placement_room(waiting, self.mac, host, self.now)
        self.assertEqual((room.measured, room.warmup, room.free), (7, 0, 3))

    def test_gate_can_take_room_when_an_older_gate_has_no_turn(self):
        holder = self.job("holder", "gate", 2, age=41 * 60)
        self.assertEqual(self.report(holder, **{self.mac: 7})["turn"], [self.mac])
        first = self.job("first", "gate", 2, age=40 * 60)
        self.assertEqual(self.report(first, **{self.mac: 7})["turn"], [])
        self.q.gone(holder, self.now + 1)
        second = self.job("second", "gate", 2)
        reply = self.report(second, self.now + 2, **{self.mac: 7})
        self.assertEqual(reply["turn"], [self.mac])
        self.assertEqual(self.report(first, self.now + 3, **{self.mac: 7})["deny"][self.mac]["rule"], "one_turn")

    def test_smoothed_cpu_and_zero_idle_still_gate_starts(self):
        job = self.job("gate", "gate", 4)
        self.assertEqual(self.report(job, **{self.mac: 9})["turn"], [])
        self.assertEqual(self.report(job, self.now + 10, **{self.mac: 7})["turn"], [])
        self.assertEqual(self.report(job, self.now + 50, **{self.mac: 4})["turn"], [self.mac])
        self.assertEqual(self.report(job, self.now + 55, **{self.mac: 10})["turn"], [])

    def test_gate_outranks_work_on_mac_and_home_work_still_starts(self):
        gate = self.job("gate", "gate", 4)
        work = self.job("work", "work", 4)
        self.report(gate, **{self.mac: 5})
        gate.turn.clear()
        reply = self.report(work, **{self.home: 8, self.mac: 5})      # home work starts at once
        self.assertEqual(reply["turn"], [self.home])
        self.assertEqual(reply["deny"][self.mac]["job"], gate.id)
        self.assertEqual(self.report(work, self.now + 50, **{self.home: 6, self.mac: 5})["turn"], [self.home])
        self.q.gone(gate, self.now + 50)
        self.assertEqual(self.report(work, self.now + 100, **{self.home: 10, self.mac: 5})["turn"], [self.home])
        self.assertTrue(self.q.take_turn(work, self.home, self.now + 100))


class SchedulerScoreboard(unittest.TestCase):
    def setUp(self):
        self.now = 36000
        self.logs = []
        self.q = ciq.Queue(log=self.logs.append)
        self.host = T("{mini3}")

    def job(self, name, at=None, **info):
        return self.q.hello(dict({"id": name, "lane": "gate"}, **info), self.now if at is None else at)[0]

    def hour(self, now):
        return self.q.status(now)["scoreboard"]["current_hour"]

    def test_sampled_idle_counts_each_host_once_and_excludes_unavailable_capacity(self):
        self.q.policy.update(mode="order", sampler=True, minis=[self.host])
        self.q.samples[self.host] = (self.now, {"cores": 10, "cpu_busy": 4, "load1": 15})
        for name in ("first", "second"):
            self.q.report(self.job(name), {self.host: fit(cpu=4, cpu_at=self.now)}, self.now, cpu_gate=True)
        self.q.scoreboard_tick(self.now)
        self.q.scoreboard_tick(self.now + 2)
        self.q.closed[self.host] = {"until": self.now + 10}
        self.q.scoreboard_tick(self.now + 4)
        self.q.sessions[self.host] = {"paused": True}
        self.q.scoreboard_tick(self.now + 6)
        self.q.sessions.pop(self.host)
        self.q.scoreboard_tick(self.now + 20)
        self.assertEqual(self.hour(self.now + 20)["hosts"], {self.host: {
            "cpu_observed_s": 4, "idle_with_waiters_core_s": 12,
            "load1_observed_s": 4, "load1_excess_core_s": 10,
            "cpu_busy_pct": 40, "load1_per_core": 1.5}})

    def test_fresh_report_covers_unsampled_host_and_keeps_unknown_load_unknown(self):
        now = self.now
        job = self.job("eligible")
        self.q.report(job, {self.host: fit(cpu=5, cpu_at=now)}, now)
        self.q.scoreboard_tick(now)
        self.q.scoreboard_tick(now + 2)
        row = self.hour(now + 2)["hosts"][self.host]
        self.assertEqual(row, {"cpu_observed_s": 2, "idle_with_waiters_core_s": 10,
                               "load1_observed_s": 0, "load1_excess_core_s": 0,
                               "cpu_busy_pct": 50, "load1_per_core": None})
        self.q.scoreboard_tick(now + 20)
        self.assertEqual(self.hour(now + 20)["hosts"][self.host], row)

    def test_normalized_load_shows_overload_with_cpu_busy_at_100_percent(self):
        import ciq_client
        now = self.now
        self.q.policy.update(mode="order", sampler=True, minis=[self.host])
        self.q.sessions[self.host] = {"paused": True, "paused_why": "other load"}
        self.q.samples[self.host] = (now - 3, {"cores": 10, "cpu_busy": 7, "load1": 12})
        job = self.job("waiting")
        probe = {"cpu_busy": 10, "ncpu": 10, "load_raw": [29, 25, 20], "_probe_t": now}
        with mock.patch.object(ciq_client, "_hello", return_value=True), mock.patch.object(ciq_client, "_mirror"), \
                mock.patch.object(ciq_client, "_call", return_value={"mode": "order"}) as call, \
                mock.patch.dict(ciq_client._S, {"missed": {}, "taken": None}):
            ciq_client.report({"job": job.id}, "compute", None, False, True, now, [1], [],
                              {self.host: "CPU busy"}, {}, [], {self.host: probe}, environ={})
        hosts = call.call_args.args[0]["hosts"]
        self.assertFalse(hosts[self.host]["fit"])
        self.assertNotIn("cpu_at", hosts[self.host])
        self.assertEqual(self.q.report(job, hosts, now, cpu_gate=True)["turn"], [])
        self.q.scoreboard_tick(now)
        self.q.scoreboard_tick(now + 2)
        status = self.q.status(now + 2)
        row = status["scoreboard"]["current_hour"]["hosts"][self.host]
        self.assertEqual((row["cpu_busy_pct"], row["load1_per_core"]), (100, 2.9))
        self.assertEqual(status["hosts"][self.host]["load1_per_core"], 2.9)

    def test_hourly_log_matches_status_and_keeps_wait_and_loss_definitions(self):
        start = self.now + 3550
        first = self.job("first", at=start, submitted_at=start - 310)
        second = self.job("second", at=start + 10, submitted_at=start - 310)
        dry = self.job("dry", at=start, submitted_at=start - 310, dry=True)
        self.q.lost(first, self.host, "final check", start + 11)
        self.q.lost(first, self.host, "final check", start + 12)
        self.q.lost(dry, self.host, "final check", start + 12)
        self.q.take(first, self.host, start + 20)
        self.q.take(dry, self.host, start + 30)
        self.q.scoreboard_tick(start + 50)
        self.q.scoreboard_tick(start + 52)
        self.q.gone(second, start + 55)
        score = self.q.status(start + 55)["scoreboard"]
        prev = score["previous_hour"]
        self.assertEqual(prev["wait_by_lane"], {"gate": {"starts": 1, "samples": 1, "p50_s": 330, "p90_s": 330, "late": 1}})
        self.assertEqual((prev["lost_turns"], prev["lost_log_events"], prev["late_job_minutes"]), (2, 1, 1))
        self.assertEqual(score["current_hour"]["late_job_minutes"], 0.083)
        self.assertEqual([row for row in self.logs if row["ev"] == "scheduler_scoreboard"], [
            {"ev": "scheduler_scoreboard", "t": start + 50, **prev}])

    def test_wait_percentiles_are_by_lane_and_requeues_count_only_the_new_late_wait(self):
        now = self.now
        self.q.scoreboard_tick(now)
        for i, waited in enumerate(range(10, 110, 10)):
            at = now + 100 + i
            job = self.job(str(i), at=at, submitted_at=at - waited)
            self.q.take(job, self.host, at)
        job = self.job("cloudvm", at=now + 310, lane="work", submitted_at=now)
        install_provider(self.q, now + 310)
        self.q.take(job, self.host, now + 312, provider=P)
        self.q.requeue(job, now + 360, "retry")
        self.q.take(job, self.host, now + 370)
        hour = self.hour(now + 370)
        self.assertEqual(hour["wait_by_lane"], {
            "gate": {"starts": 10, "samples": 10, "p50_s": 60, "p90_s": 100, "late": 0},
            "work": {"starts": 2, "samples": 2, "p50_s": 370, "p90_s": 370, "late": 2}})
        self.assertEqual(hour["late_job_minutes"], 0.2)


class Core(unittest.TestCase):
    def setUp(self):
        self.log = []
        self.q = ciq.Queue(log=self.log.append)
        self.q.policy["mode"] = "order"
        self.now = 1000000.0

    def job(self, name, lane="work", age=0.0, **extra):
        job, reply = self.q.hello(dict({"id": name, "lane": lane, "submitted_at": self.now - age}, **extra), self.now)
        self.assertTrue(reply["ok"])
        return job

    def test_new_mac_turn_prefers_lower_running_cpu_asks_per_core(self):
        mini, laptop = T("{mini1}"), T("{laptop}")
        self.q.take(self.job("mini-run", "gate", cpu=6), mini, self.now)
        self.q.take(self.job("laptop-run", "gate", cpu=7), laptop, self.now)
        self.now += 20
        hosts = {mini: fit(cpu=1, cpu_at=self.now), laptop: fit(cores=14, cpu=6, cpu_at=self.now)}

        held = self.job("held", "gate")
        self.assertEqual(self.q.report(held, {mini: hosts[mini]}, self.now, cpu_gate=True)["turn"], [mini])
        self.assertEqual(self.q.report(held, hosts, self.now, cpu_gate=True)["turn"], [mini])
        self.assertTrue(self.q.take_turn(held, mini, self.now))

        job = self.job("new", "gate")
        reply = self.q.report(job, hosts, self.now, cpu_gate=True)
        self.assertEqual(reply["deny"], {})
        self.assertEqual(reply["turn"], [laptop])

    def test_equal_asks_keep_the_existing_mac_order(self):
        """mini3 load1 21.9 and mini2 17.5, both at 100 % busy; the gate took mini3."""
        self.q.policy["turns"]["backfill"] = True
        self.q.samples.update(**{T('{mini3}'): (self.now, dict(t=self.now, cores=10, cpu_busy=9.99, load1=21.9))},
                              **{T('{mini2}'): (self.now, dict(t=self.now, cores=10, cpu_busy=9.99, load1=17.5))})
        hosts = {T("{mini3}"): fit(cpu=9.99, cpu_at=self.now), T("{mini2}"): fit(cpu=9.99, cpu_at=self.now),
                 T("{mini1}"): fit(cpu=9.99, cpu_at=self.now, load=[31.2, 20.0, 18.0])}
        gate = self.job("gate", "gate", cpu=5.7)
        self.assertEqual(self.q.report(gate, hosts, self.now)["turn"], [T("{mini2}")])
        # a grant that load1 does not show yet counts too
        self.q.take(gate, T("{mini2}"), self.now)
        second = self.job("second", "gate", cpu=5.7)
        self.assertEqual(self.q.report(second, {T("{mini3}"): hosts[T("{mini3}")], T("{mini2}"): hosts[T("{mini2}")]}, self.now + 1)["turn"],
                         [T("{mini3}")])

    def test_stale_load_does_not_affect_mac_turn_ranking(self):
        self.q.policy["turns"]["backfill"] = True
        self.q.samples[T("{laptop}")] = (self.now - 60, {"load1": 271.0})
        gate = self.job("waiting", "gate")
        hosts = {T("{laptop}"): fit(cores=14, cpu=6.09), T("{mini3}"): fit(cpu=3.1)}
        self.assertEqual(self.q.report(gate, hosts, self.now)["turn"], [T("{laptop}")])
        self.assertNotIn("load1", self.q.status(self.now)["hosts"][T("{laptop}")])

    def test_cpu_and_memory_guards_decide_before_a_turn(self):
        self.q.policy["turns"]["backfill"] = True
        job = self.job("waiting")
        why = "memory guard: used 87.5% > 85%"
        sample = fit(cpu=5.107, cpu_at=self.now, memory_guard=[["gt", 87.5, 85, why]])
        ready = fit(cpu=6, cpu_at=self.now, memory_guard=[["gt", 85, 85, why]])
        reply = self.q.report(job, {T("{mini3}"): sample, T("{mini2}"): ready}, self.now)
        self.assertEqual(reply["turn"], [T("{mini2}")])
        self.assertEqual(reply["memory_guard_checked"], [T("{mini2}")])
        self.assertEqual(reply["deny"][T("{mini3}")], {"kind": "mem", "job": None, "why": why, "rule": "mem_used"})
        self.assertFalse(self.q.can_fit(job, T("{mini3}"), self.now))
        self.assertNotIn(T("{mini3}"), self.q.room_hosts(job))

        bad = dict(ready, memory_guard=[["lt", None, 20, "memory measurement unavailable"]])
        reply = self.q.report(job, {T("{mini2}"): bad}, self.now + 1)
        self.assertEqual(reply["turn"], [])
        self.assertNotIn(T("{mini2}"), job.turn)

    def test_short_batch_does_not_reserve_running_cpu(self):
        host = T("{mini2}")
        short = self.job("short", "batch", short=True, cpu=3.2)
        self.q.report(short, {host: fit(cpu_at=self.now)}, self.now)
        self.q.take(short, host, self.now)
        work = self.job("work", cpu=3.2)
        busy = fit(cpu=9.2, cpu_at=self.now + 1, cpu_jobs={"short": 0.9})
        self.assertEqual(self.q.report(work, {host: busy}, self.now + 1)["turn"], [host])

    def test_legacy_peak_report_does_not_restore_the_projection(self):
        job = self.job("waiting")
        starts = {"old": {"start": self.now - 40, "peak": 24.497, "measured": 3}}
        reply = self.q.report(job, {T("{mini1}"): fit(cpu=5.107, cpu_starts=starts)}, self.now)
        self.assertEqual(reply["turn"], [T("{mini1}")])

    def test_disk_and_capability_refusals_do_not_count_as_room(self):
        job = self.job("mac-batch", lane="batch")
        mini3 = fit(cpu=1, disk_inputs=dict(free_gib=32.5, floor_gib=30, need_gib=5,
                                          default_gib=5, measured_at=self.now))
        hosts = {
            T("{mini3}"): mini3,
            ciq.AGENT_HOME_HOST: dict(fit=False, why="inel", msg=T("requirement {app}-batch-mac not offered")),
            T("{mini1}"): {"fit": False, "why": "cpu", "msg": "peak model", "cpu": 10, "cores": 10, "mem": 60},
        }
        reply = self.q.report(job, hosts, self.now)
        self.assertFalse(reply["turn"])
        self.assertEqual(reply["deny"][T("{mini3}")]["kind"], "disk")
        self.assertEqual(self.q.room_hosts(job), [])
        self.q.report(job, hosts, self.now + 10)
        room = self.q.room_status(self.now + 10)
        self.assertEqual(room["capacity_last_60m"], {"batch": {"disk": 10}})
        self.assertFalse(room["cause_last_60m"])
        self.assertNotIn("wait_room_s", room["last_60m"])
        result = self.q.report(job, dict(hosts, **{T('{mini1}'): fit(cpu=4, cpu_at=self.now + 11)}), self.now + 11)
        self.assertEqual(result["turn"], [T("{mini1}")])
        self.assertEqual(self.q.room_hosts(job), [T("{mini1}")])

    def test_same_sample_checks_mac_memory_and_disk_before_a_turn(self):
        self.q.policy["turns"]["backfill"] = True
        work = self.job("work")
        memory = [["gt", 90.6, 85, "memory guard"]]
        low_disk = [["lt", 29, 30, "disk internal 30-0-0.5=29<30GB"]]
        ready = fit(memory_guard=[["gt", 50, 85, "memory guard"]],
                    disk_guard=[["lt", 30, 30, "disk internal"]], sample_at=self.now, cpu_at=self.now)
        reply = self.q.report(work, {T("{mini1}"): ready, T("{laptop}"): dict(ready, memory_guard=memory),
                                     T("{mini3}"): dict(ready, disk_guard=low_disk)}, self.now, cpu_gate=True)
        self.assertEqual(reply["turn"], [T("{mini1}")])
        self.assertEqual(reply["host_snapshot_checked"], [T("{mini1}")])
        self.assertEqual(reply["deny"][T("{laptop}")]["kind"], "mem")
        self.assertEqual(reply["deny"][T("{mini3}")]["kind"], "disk")

    def test_a_newer_sampler_disk_reading_decides_the_disk_floor(self):
        host = T("{mini3}")
        job = self.job("candidate")
        inputs = {"free_gib": 36, "floor_gib": 30, "need_gib": 2,
                  "default_gib": 5, "measured_at": self.now - 1}
        self.q.samples[host] = (self.now, {"t": self.now, "disk_free_gb": 29 * 2**30 / 1e9})
        reply = self.q.report(job, {host: fit(disk_inputs=inputs)}, self.now)
        self.assertEqual(reply["turn"], [])
        self.assertEqual(reply["deny"][host]["rule"], "disk_floor")
        self.assertEqual(reply["deny"][host]["why"], "disk gate (CIQ): 29.00 free - 2.00 need < 30.00 GiB")
        self.q.samples[host][1]["disk_free_gb"] = 36 * 2**30 / 1e9
        self.assertEqual(self.q.report(job, {host: fit(disk_inputs=inputs)}, self.now + 1)["turn"], [host])

    def test_laptop_can_start_with_55_percent_free_and_a_warm_compressor(self):
        host = T("{laptop}")
        sample = {"mem_free_pct": 55, "physical_free_pct": 0.3, "compressor_pct": 100 * 10 / 36,
                  "t": self.now, "cores": 14, "cpu_busy": 3.3, "pressure": "normal"}
        self.q.samples[host] = self.now, sample
        job = self.job("job")
        report = fit(memory_guard=[["gt", 45, 85, "RAM line"]], cpu=3.3, cpu_at=self.now, cores=14)
        self.assertEqual(self.q.report(job, {host: report}, self.now)["turn"], [host])
        report["memory_guard"] = [["gt", 86, 85, "RAM line"]]
        self.assertEqual(self.q.report(job, {host: report}, self.now + 1)["deny"][host]["why"], "RAM line")

    def test_fresh_sampler_values_fill_an_unavailable_caller_probe_in_status(self):
        job = self.job("job")
        job.hosts = {T("{laptop}"): {"cpu": None, "cores": None, "mem": None, "fit": False}}
        job.report_at = self.now
        self.q.samples[T("{laptop}")] = (self.now - 1, {"cpu_busy": 7, "cores": 14, "mem_free_pct": 50})
        self.assertEqual(self.q.status(self.now)["hosts"][T("{laptop}")]["cpu_busy"], 7)
        self.assertIsNone(self.q.status(self.now + 20)["hosts"][T("{laptop}")]["cpu_busy"])

    def test_budgeted_host_needs_disk_reservation_even_before_first_budget_scan(self):
        host = T("{mini3}")
        job = self.job("work")
        self.q.samples[host] = (self.now, {"t": self.now, "disk_free_gb": 40*2**30/1e9,
                                          "storage_budget": {}})
        denied = self.q.report(job, {host: fit()}, self.now)["deny"][host]
        self.assertEqual(denied["kind"], "disk")
        self.assertIn("requires measured disk reservation", denied["why"])
        inputs = {"free_gib": 40, "floor_gib": 30, "need_gib": 5,
                  "default_gib": 5, "measured_at": self.now}
        self.assertEqual(self.q.report(job, {host: fit(disk_inputs=inputs)}, self.now)["turn"], [host])

    def test_disk_refused_work_does_not_block_smaller_gate_on_same_mac(self):
        self.q.policy["turns"]["backfill"] = True
        host = T("{mini2}")
        work = self.job("earlier-work", age=85)
        gate = self.job("later-gate", lane="gate")
        inputs = {"free_gib": 34, "floor_gib": 30, "default_gib": 5, "measured_at": self.now}
        earlier = fit(disk_inputs=dict(inputs, need_gib=5))
        smaller = fit(disk_inputs=dict(inputs, need_gib=0.5))
        denial = self.q.report(work, {host: earlier}, self.now)["deny"][host]
        self.assertEqual(denial["rule"], "disk_floor")
        self.assertEqual(self.q.report(gate, {host: smaller}, self.now + 1)["turn"], [host])

    def test_work_rejoins_order_when_new_disk_sample_allows_its_reservation(self):
        self.q.policy["turns"]["backfill"] = True
        host = T("{mini2}")
        gate = self.job("earlier-gate", lane="gate", age=85)
        work = self.job("later-work")
        inputs = {"free_gib": 34, "floor_gib": 30, "default_gib": 5, "measured_at": self.now}
        earlier = fit(cpu=9, disk_inputs=dict(inputs, need_gib=5))
        smaller = fit(cpu=9, disk_inputs=dict(inputs, need_gib=0.5))
        self.assertEqual(self.q.report(gate, {host: earlier}, self.now)["deny"][host]["kind"], "disk")
        self.q.samples[host] = (self.now + 1, {"t": self.now + 1, "disk_free_gb": 36 * 2**30 / 1e9})
        denial = self.q.report(work, {host: smaller}, self.now + 1)["deny"][host]
        self.assertEqual(denial["kind"], "order")
        self.assertEqual(denial["job"], gate.id)

    def test_stage_cpu_line_applies_to_placement_and_measured_room(self):
        host = T("{mini1}")
        self.q.policy["sampler"] = False
        job = self.job("stage", "gate", cpu_line_pct=75)
        report = fit(cpu=7.5, cpu_at=self.now)
        reply = self.q.report(job, {host: report}, self.now, cpu_gate=True)
        self.assertEqual(reply["deny"][host]["rule"], "cpu_busy")
        self.assertFalse(self.q.measured_room(job, host))
        reply = self.q.report(job, {host: dict(report, cpu=7.49)}, self.now + 1, cpu_gate=True)
        self.assertEqual(reply["turn"], [host])

    def test_a_cpu_line_over_100_is_ignored(self):
        self.assertIsNone(self.job("bad", "gate", cpu_line_pct=101).cpu_line_pct)

    def test_a_new_gate_goes_before_hour_old_work(self):
        work = self.job("work", "work", age=3600)
        gate = self.job("gate", "gate", age=0)
        self.q.report(work, {T("{mini2}"): fit()}, self.now)
        # one open turn per host: the gate waits until work's turn is taken or lost
        self.assertEqual(self.q.report(gate, {T("{mini2}"): fit()}, self.now)["deny"][T("{mini2}")]["kind"], "turn")
        self.q.lost(work, T("{mini2}"), "final check refused", self.now)
        reply = self.q.report(gate, {T("{mini2}"): fit()}, self.now)
        self.assertEqual(reply["turn"], [T("{mini2}")])
        reply = self.q.report(work, {T("{mini2}"): fit()}, self.now)
        self.assertEqual(reply["turn"], [])
        self.assertIn("gate", reply["deny"][T("{mini2}")]["why"])
        self.assertEqual(reply["poke"], ["gate"])

    def test_earlier_job_that_cannot_use_the_host_does_not_hold_it(self):
        # a blocked job must not hold all hosts
        hotfix = self.job("hotfix", "hotfix", age=100)
        work = self.job("work", "work", age=5)
        self.q.report(hotfix, {T("{mini2}"): no(), T("{mini3}"): no("class", "browser cap 3/3")}, self.now)
        reply = self.q.report(work, {T("{mini2}"): fit(), T("{mini3}"): fit()}, self.now)
        self.assertEqual(sorted(reply["turn"]), [T("{mini2}"), T("{mini3}")])

    def test_dead_client_frees_its_place_at_once(self):
        first = self.job("first", "gate", age=50)
        second = self.job("second", "work", age=1)
        self.q.report(first, {T("{mini2}"): fit()}, self.now)
        self.assertEqual(self.q.report(second, {T("{mini2}"): fit()}, self.now)["turn"], [])
        self.q.gone(first, self.now)
        self.assertEqual(self.q.report(second, {T("{mini2}"): fit()}, self.now)["turn"], [T("{mini2}")])

    def test_stale_report_does_not_hold_a_host(self):
        first = self.job("first", "gate", age=50)
        second = self.job("second", "work", age=1)
        self.q.report(first, {T("{mini2}"): fit()}, self.now)
        later = self.now + self.q.policy["fresh_s"] + 1
        self.assertEqual(self.q.report(second, {T("{mini2}"): fit()}, later)["turn"], [T("{mini2}")])

    def test_turn_not_taken_gets_a_cooldown(self):
        first = self.job("first", "gate", age=50)
        second = self.job("second", "work", age=1)
        t = self.now
        for _ in range(self.q.policy["failed_grants"]):
            self.assertEqual(self.q.report(first, {T("{mini2}"): fit()}, t)["turn"], [T("{mini2}")])
            t += self.q.policy["grant_s"] + 1
        self.q.report(first, {T("{mini2}"): fit()}, t)
        self.assertEqual(self.q.report(second, {T("{mini2}"): fit()}, t)["turn"], [T("{mini2}")])

    def test_lost_reserve_frees_the_host_for_the_next_job(self):
        first = self.job("first", "gate", age=50)
        second = self.job("second", "work", age=1)
        self.q.report(first, {T("{mini2}"): fit()}, self.now)
        self.q.lost(first, T("{mini2}"), "reservation refused", self.now)
        self.assertEqual(self.q.report(second, {T("{mini2}"): fit()}, self.now)["turn"], [T("{mini2}")])

    def test_running_job_does_not_block(self):
        first = self.job("first", "gate", age=50)
        second = self.job("second", "work", age=1)
        self.q.report(first, {T("{mini2}"): fit()}, self.now)
        self.q.take(first, T("{mini2}"), self.now)
        self.assertEqual(self.q.report(second, {T("{mini2}"): fit()}, self.now)["turn"], [T("{mini2}")])
        self.assertEqual(self.q.status(self.now)["counts"]["running"], 1)

    def test_dry_run_neither_blocks_nor_registers(self):
        dry = self.job("where", "gate", age=50, dry=True)
        work = self.job("work", "work", age=1)
        self.assertEqual(self.q.report(dry, {T("{mini2}"): fit()}, self.now)["turn"], [T("{mini2}")])
        self.assertEqual(self.q.report(work, {T("{mini2}"): fit()}, self.now)["turn"], [T("{mini2}")])
        self.assertEqual(self.q.status(self.now)["counts"]["waiting"], 1)

    def test_legacy_keep_setting_does_not_reserve_a_host_for_work(self):
        self.q.policy["keep"] = {"enabled": True}
        big = self.job("big", "work", age=700, cpu=8)
        job = self.job("a", "work", age=10, cpu=3)
        self.q.report(big, {T("{mini2}"): dict(no(), cpu=4.0)}, self.now)
        self.assertEqual(self.q.report(job, {T("{mini2}"): fit()}, self.now)["turn"], [T("{mini2}")])

    def test_room_that_an_earlier_job_takes_is_not_a_line(self):
        install_provider(self.q, self.now)
        first = self.job("first", "gate", age=200)
        job = self.job("a", "gate", age=100, overflow_capable=[P], shape="o__r|t")
        self.q.report(first, {T("{mini2}"): fit()}, self.now)
        reply = self.q.report(job, {T("{mini2}"): fit(), T("{mini3}"): no()}, self.now)
        self.assertEqual((reply["turn"], reply["overflow_go"]), ([], None))
        reply = self.q.report(job, {T("{mini3}"): no(), T("{mini1}"): no("mem")}, self.now)
        self.assertEqual(reply["overflow_go"]["provider"], P)
        self.q.take(job, P, self.now, provider=P)
        self.assertEqual(self.q.counts["spill_breaks"], 0)
        self.assertEqual([r for r in self.log if r["ev"] == P][-1]["minis"], {T("{mini3}"): "cpu", T("{mini1}"): "mem"})

    def test_client_sends_the_shape_of_the_job(self):
        import ciq_client
        info = lambda peak: ciq_client._info({"job": "j", "peak": peak, "cmd": "x"}, "compute", None, False, False, 1000.0, [2], {})
        self.assertEqual(info({"repo": None, "signature": {"task_shape": "thin-<n>", "family": "inline:x"}})["shape"], "|thin-<n>")
        self.assertEqual(info({"repo": "r", "signature": {"task_shape": None, "family": "v2:test"}})["shape"], "r|v2:test")
        self.assertEqual(info({})["shape"], "|")
        job = self.job("s", "gate", shape=info({"repo": "r", "signature": {"family": "v2:test"}})["shape"])
        self.assertEqual(job.shape, "r|v2:test")

    def test_wait_with_free_measured_cpu_is_counted_by_cause(self):
        gate = self.job("gate", "gate", cpu=6)
        full = {T("{mini2}"): dict(no(), cpu=9.0), T("{mini3}"): dict(no("mem", "memory guard"), cpu=2.0)}    # 1 idle; closed by memory
        room = {T("{mini2}"): dict(no(), cpu=6.0), T("{mini3}"): dict(no("mem", "memory guard"), cpu=2.0)}    # 4 idle cores, model refuses
        self.q.report(gate, full, self.now)
        self.q.report(gate, full, self.now + 10)
        self.assertEqual(gate.free_wait, 0)                               # no mini had 3 idle cores and was open
        self.q.report(gate, room, self.now + 20)
        self.q.report(gate, room, self.now + 30)
        self.q.report(gate, full, self.now + 40)
        self.assertEqual((gate.free_wait, gate.free_by), (20.0, {"model": 20.0}))
        self.q.report(gate, room, self.now + 200)                         # a long gap counts 30 s at most
        self.assertEqual(gate.free_wait, 50.0)
        small = self.job("small", "work", cpu=0.5)                        # the need is the ask when it is under 3
        self.q.report(small, {T("{mini2}"): dict(no(), cpu=9.0)}, self.now)
        self.q.report(small, {T("{mini2}"): dict(no(), cpu=9.0)}, self.now + 5)
        self.assertEqual(small.free_wait, 5.0)
        first = self.job("first", "gate", age=500, cpu=2)                 # an earlier job takes the room: cause order
        later = self.job("later", "work", age=100, cpu=2)
        self.q.report(first, {T("{mini2}"): fit(cpu=7.0)}, self.now)
        self.q.report(later, {T("{mini2}"): fit(cpu=7.0)}, self.now)
        self.q.report(later, {T("{mini2}"): fit(cpu=7.0)}, self.now + 4)
        self.assertEqual(later.free_by, {"order": 4.0})
        self.q.take(gate, T("{mini2}"), self.now + 201)
        self.assertEqual([r for r in self.log if r["ev"] == "start"][-1]["free_wait"], 50.0)

    # ---- short jobs  -------------------------------------------------------------------------
    def test_the_order_rule_still_applies_to_a_short_job(self):
        older = self.job("older", "gate", age=300, cpu=2)
        self.q.report(older, {T("{mini2}"): fit(cpu=9)}, self.now)
        short = self.job("short", "work", age=0, cpu=2, short=True)
        reply = self.q.report(short, {T("{mini2}"): fit(cpu=9)}, self.now)
        self.assertEqual((reply["turn"], reply["deny"][T("{mini2}")]["kind"]), ([], "order"))

    def test_only_a_true_short_value_makes_a_short_job(self):
        for value in (None, 1, "true", "yes", False):
            info = {"id": "j%s" % value, "lane": "work", "submitted_at": self.now}
            if value is not None:
                info["short"] = value
            self.assertFalse(self.q.hello(info, self.now)[0].short, value)
        import ciq_client
        info = lambda job: ciq_client._info(dict({"job": "j", "cmd": "x"}, **job), "compute", None, False, False, 1000.0, [2], {})
        self.assertFalse(info({})["short"])                                       # an older heavy sets nothing
        self.assertFalse(info({"short": 1})["short"])
        self.assertTrue(info({"short": True})["short"])

    def test_self_checks_count_a_start_out_of_order_and_a_spill_with_room(self):
        first = self.job("first", "gate", age=50)
        second = self.job("second", "work", age=1)
        self.q.report(first, {T("{mini2}"): fit()}, self.now)
        self.q.report(second, {T("{mini2}"): fit()}, self.now)
        second.turn.clear()
        self.q.take(second, T("{mini2}"), self.now)                      # the old code does this in shadow mode
        self.assertEqual(self.q.counts["order_breaks"], 1)
        spill = self.job("spill", "work", overflow_capable=[P])
        self.q.report(spill, {T("{mini2}"): fit()}, self.now)
        install_provider(self.q, self.now)
        self.q.take(spill, P, self.now, provider=P)
        self.assertEqual(self.q.counts["spill_breaks"], 1)
        self.q.take(first, T("{mini2}"), self.now)
        self.assertEqual(self.q.counts["order_breaks"], 1)

    def test_take_with_a_valid_turn_is_a_race_not_a_break(self):
        later = self.job("later", "work", age=1)
        self.assertEqual(self.q.report(later, {T("{mini2}"): fit(cpu=9)}, self.now)["turn"], [T("{mini2}")])
        earlier = self.job("earlier", "hotfix", age=50)                # it reports after the grant
        self.q.report(earlier, {T("{mini2}"): fit(cpu=9)}, self.now + 1)
        self.q.take(later, T("{mini2}"), self.now + 2)
        self.assertEqual((self.q.counts["order_breaks"], self.q.counts.get("order_races")), (0, 1))

    def test_rule_wait_is_time_with_measured_room_refused_by_a_rule(self):
        job = self.job("a", "work", cpu=2)
        rule = {"fit": False, "why": "policy", "msg": "waiting for preland priority (gate slot)", "cpu": 2.0, "cores": 10, "mem": 60}
        self.q.report(job, {T("{mini2}"): rule}, self.now)
        self.q.report(job, {T("{mini2}"): rule}, self.now + 100)
        self.q.report(job, {T("{mini2}"): dict(rule, cpu=9.5)}, self.now + 150)        # no measured room now
        self.q.report(job, {T("{mini2}"): fit()}, self.now + 200)
        self.q.take(job, T("{mini2}"), self.now + 200)
        start = [r for r in self.log if r["ev"] == "start"][0]
        self.assertEqual(start["rule_wait"], 150.0)

    def test_claimed_runner_is_due_at_once(self):
        late_work = self.job("late-work", "work", age=350)             # due 50 s ago
        runner = self.job("runner", "gate", age=0, urgent=True)        # due now
        gate = self.job("gate", "gate", age=0)                         # due in 60 s
        self.q.report(late_work, {T("{mini2}"): fit()}, self.now)
        self.assertEqual(self.q.report(runner, {T("{mini2}"): fit()}, self.now)["turn"], [])
        self.assertEqual(self.q.report(gate, {T("{mini2}"): fit()}, self.now)["turn"], [])
        self.q.take(late_work, T("{mini2}"), self.now)
        self.assertEqual(self.q.report(runner, {T("{mini2}"): fit()}, self.now)["turn"], [T("{mini2}")])
        self.assertEqual(self.q.report(gate, {T("{mini2}"): fit()}, self.now)["turn"], [])

    def test_wait_reason_is_logged_on_a_new_kind_then_one_a_minute(self):
        job = self.job("a", "work")
        for step, cpu in enumerate((9.0, 9.2, 9.4, 9.1)):
            self.q.report(job, {T("{mini2}"): no("cpu", "CPU %.1f + 3.0 > 10" % cpu)}, self.now + step * 10)
        self.assertEqual(len([r for r in self.log if r["ev"] == "wait"]), 1)
        self.q.report(job, {T("{mini2}"): no("mem", "memory free 8%")}, self.now + 45)
        self.assertEqual(len([r for r in self.log if r["ev"] == "wait"]), 2)
        self.q.report(job, {T("{mini2}"): no("mem", "memory free 7%")}, self.now + 110)
        self.assertEqual(len([r for r in self.log if r["ev"] == "wait"]), 3)
        self.assertEqual(job.last_why, T("{mini2}: memory free 7%"))

    def test_requeue_keeps_the_due_time(self):
        job = self.job("a", "work", age=400)
        due = job.due
        self.q.report(job, {T("{mini2}"): fit()}, self.now)
        self.q.take(job, T("{mini2}"), self.now)
        self.q.requeue(job, self.now + 20, "copy-in failed")
        self.assertEqual((job.state, job.due), ("waiting", due))

    def test_any_job_of_the_highest_fitting_lane_can_take_a_turn(self):
        # No live turn is left between reports in this test.
        import random
        rng = random.Random(7)
        jobs = [self.job("j%d" % i, rng.choice(list(self.q.policy["lanes"])), age=rng.uniform(0, 2000)) for i in range(30)]
        hosts = (T("{mini2}"), T("{mini3}"), T("{mini1}"))
        for step in range(200):
            now = self.now + step
            for job in jobs:
                self.q.report(job, {h: (fit(cpu=9) if rng.random() < 0.3 else no()) for h in hosts}, now)
                job.turn.clear()
            for host in hosts:
                fitting = sorted((j for j in jobs if j.hosts[host]["fit"]), key=self.q.order_key)
                if not fitting:
                    continue
                highest = self.q.lane_rank(fitting[0])
                for job in fitting:
                    reply = self.q.report(job, job.hosts, now)
                    job.turn.clear()
                    self.assertEqual(host in reply["turn"], self.q.lane_rank(job) == highest, (step, host, job.id))



class Backfill(unittest.TestCase):
    def setUp(self):
        Core.setUp(self)
        self.q.policy["turns"]["backfill"] = True

    job = Core.job

    def test_work_with_a_turn_on_the_freest_host_leaves_the_other_mac_open(self):
        work = self.job("work", "work")
        gate = self.job("gate", "gate")
        hosts = {T("{mini3}"): fit(cpu=4), T("{mini2}"): fit(cpu=2)}
        self.assertEqual(self.q.report(work, hosts, self.now)["turn"], [T("{mini2}")])
        gate_turn = self.q.report(gate, hosts, self.now + 1)
        self.assertEqual(gate_turn["turn"], [T("{mini3}")])
        self.assertEqual(gate_turn["deny"][T("{mini2}")]["job"], "work")
        self.assertEqual(self.q.report(work, {T("{mini3}"): fit(cpu=0), T("{mini2}"): fit(cpu=2)}, self.now + 2)["turn"],
                         [T("{mini2}")])

    def test_a_stale_turn_does_not_make_an_earlier_job_yield(self):
        head = self.job("revert", "gate", admission_class="revert")
        work = self.job("work", "work")
        hosts = {T("{mini3}"): fit(cpu=2), T("{mini2}"): fit(cpu=9)}
        self.assertEqual(self.q.report(head, hosts, self.now)["turn"], [T("{mini3}")])
        now = self.now + self.q.policy["grant_s"] + 1
        self.assertEqual(self.q.report(work, {T("{mini2}"): fit(cpu=9)}, now)["deny"][T("{mini2}")]["job"], head.id)

    def test_a_new_report_can_release_the_previous_host(self):
        work = self.job("work", "work")
        gate = self.job("gate", "gate")
        self.assertEqual(self.q.report(work, {T("{mini2}"): fit()}, self.now)["turn"], [T("{mini2}")])
        self.assertEqual(self.q.report(work, {T("{mini3}"): fit(), T("{mini2}"): no("disk")}, self.now + 1)["turn"],
                         [T("{mini3}")])
        self.assertNotIn(T("{mini2}"), work.turn)
        self.assertEqual(self.q.report(gate, {T("{mini2}"): fit()}, self.now + 2)["turn"], [T("{mini2}")])

class IncludedOverflow(unittest.TestCase):
    def setUp(self):
        self.log = []
        self.q = ciq.Queue(log=self.log.append)
        self.q.policy["mode"] = "order"
        self.now = 1000000.0

    def job(self, name, lane="work", age=0.0, **extra):
        return self.q.hello(dict({"id": name, "lane": lane, "submitted_at": self.now - age}, **extra), self.now)[0]

    def included_overflow(self):
        install_provider(self.q, self.now, sample=(provider_fixture.A, 15, self.now))
        return dict(provider_fixture.TARGETS)

    def test_included_overflow_uses_each_lane_target_and_waits_for_capacity(self):
        for lane, target in self.included_overflow().items():
            with self.subTest(lane=lane):
                job = self.job(lane, lane, overflow_capable=[P], shape="o__r|t")
                full = {T("{mini2}"): no(), T("{mini3}"): no("mem"), T("{mini1}"): no("inel")}
                if target:
                    self.assertIsNone(self.q.report(job, full, self.now + target - 1)["overflow_go"])
                for blocked in (dict(full, **{T("{mini3}"): fit()}), dict(full, **{T("{mini3}"): no("policy")}), dict(full, **{T("{mini3}"): no("down")})):
                    self.assertIsNone(self.q.report(job, blocked, self.now + target)["overflow_go"])
                reply = self.q.report(job, full, self.now + target)
                self.assertTrue(reply["overflow_go"], reply["overflow_why"])
                self.assertEqual((reply["overflow_go"]["provider"], reply["overflow_go"]["account"]), (P, provider_fixture.A))
                self.q.take(job, P, self.now + target, provider=P)
        self.assertFalse(self.q.counts["spill_breaks"])

    def test_included_overflow_fails_closed_on_wrong_or_stale_credit_and_checks_work_home(self):
        self.included_overflow()
        job = self.job("work", "work", age=10, overflow_capable=[P], shape="o__r|t")
        full = {T("{mini2}"): no(), T("{linux1}"): no("mem")}
        self.assertIsNone(self.q.report(job, {T("{mini2}"): no(), T("{linux1}"): fit()}, self.now)["overflow_go"])
        self.assertTrue(self.q.report(job, full, self.now)["overflow_go"])
        for sample in (("other", 10, self.now), (provider_fixture.A, 0, self.now), (provider_fixture.A, 1, self.now + 1),
                       (provider_fixture.A, 1, self.now - 366), None):
            self.q.provider_update(P, provider_fixture.reading(sample=sample), self.now)
            self.assertIsNone(self.q.report(job, full, self.now)["overflow_go"], sample)




@unittest.skipUnless(hasattr(socket, "SO_PEERCRED"), "Linux worker identity")
class WorkerDisconnect(unittest.TestCase):
    host = T("{mini2}")
    job = "20260101000000-aaaa"

    def setUp(self):
        self.log = []
        self.q = ciq.Queue(log=self.log.append)
        self.q.policy.update(mode="order", sampler=True, minis=[self.host])
        self.now = time.time()

    def disconnect(self, finished=False, take=True, retry=False, **changes):
        origin = "agent-w1-j2-aaaaaaaa.scope"
        hello = dict(op="hello", id=self.job, pid=os.getpid(), caller_origin=origin, lane="work")
        hello.update(changes)
        server = object.__new__(ciq.Server)
        server.queue, server.waiters, server.poked = self.q, {}, {}
        views = []
        server.write_status = lambda: views.append(self.q.status(time.time()))
        server.write_log = mock.Mock()

        async def client(sock):
            reader = asyncio.StreamReader()
            messages = [hello]
            if retry:
                messages.append({"op": "pass", "hosts": {self.host: fit()}})
            if take:
                messages.append(dict(op="take", host=self.host))
            if finished:
                messages.append(dict(op="disk_finished", host=self.host))
            for msg in messages:
                reader.feed_data(json.dumps(msg).encode() + b"\n")
            reader.feed_eof()
            writer = mock.Mock()
            writer.get_extra_info.return_value = sock
            writer.drain = mock.AsyncMock()
            await server.client(reader, writer)

        a, b = socket.socketpair()
        scope = mock.mock_open(read_data="0::/user.slice/" + origin + "\n")
        def proc(path, *args, **kwargs):
            return scope() if str(path).endswith("/cgroup") else open(path, *args, **kwargs)

        with a, b, mock.patch("ciq.open", proc, create=True):
            asyncio.run(client(a))
        self.now = time.time()
        return views

    def frame(self, seconds, listed=True):
        now = self.now + seconds
        rows = [{"id": self.job, "phase": "run", "start": self.now}] if listed else []
        self.q.samples[self.host] = (now, {"t": now, "jobs": rows, "cores": 8, "cpu_busy": 3})
        return [job.id for job in self.q.expire(now) or []]

    def test_queue_counts_the_group_even_if_the_leader_leaves_the_sample_during_cancel(self):
        self.disconnect()
        with mock.patch("ciq.worker_dead", return_value=True):
            self.assertEqual(self.frame(2), [])
            self.assertEqual(self.q.status(self.now + 2)["hosts"][self.host]["running"], 1)
            self.assertEqual(self.frame(14), [self.job])
            self.assertEqual(self.frame(16), [])
            self.assertEqual([r["job"] for r in self.q.status(self.now + 16)["running"]], [self.job])
            self.assertFalse(any(r["ev"] == "end" for r in self.log))
            self.assertEqual(self.frame(19, False), [])
            self.assertTrue(self.q.running_on(self.host))
            self.assertEqual(self.frame(31, False), [self.job])

    def test_an_empty_sample_between_take_and_start_keeps_the_slot(self):
        self.disconnect()
        self.assertEqual(self.frame(2, False), [])
        self.assertEqual(self.frame(35, False), [])
        self.assertEqual(self.frame(45), [])
        self.assertEqual(len(self.q.running_on(self.host)), 1)

    def test_caller_dies_during_launch_after_a_long_disconnect(self):
        self.disconnect()
        self.assertEqual(self.frame(40, False), [])
        with mock.patch("ciq.worker_dead", return_value=True):
            self.assertEqual(self.frame(42, False), [self.job])
            self.assertEqual(self.frame(44), [])
            self.assertTrue(self.q.running_on(self.host))

    def test_finished_command_releases_at_disconnect(self):
        self.disconnect(finished=True)
        self.assertFalse(self.q.running_on(self.host))

    def test_paused_sampler_sends_cancel_and_only_releases_on_runner_exit(self):
        self.disconnect()

        async def check(folder):
            path = os.path.join(folder, "routing.json")
            with open(path, "w") as stream:
                json.dump({"machines": {self.host: {"base_dir": folder}}}, stream)
            ssh = os.path.join(folder, "ssh")
            with open(ssh, "w") as stream:
                stream.write('#!/bin/sh\nfor arg do :; done\nexec /bin/sh -c "$arg"\n')
            os.chmod(ssh, 0o700)
            for sub in ("running", "bin", "jobs/" + self.job + ".remote"):
                os.makedirs(os.path.join(folder, sub))
            with open(os.path.join(folder, "bin/cr_remote.py"), "w") as stream:
                stream.write('import json, sys\nassert sys.argv[1] == "detached"\n'
                             'json.dump(json.load(sys.stdin), open(%r, "w"))\n' % os.path.join(folder, "request"))
            with open(os.path.join(folder, "running", self.job + ".json"), "w"):
                pass
            sampler = ciq.sampler.Sampler(self.q, self.log.append, path=path, ssh=ssh)
            with mock.patch("ciq.worker_dead", return_value=True):
                job, = self.q.expire(self.now + 15)
                sampler.cancel(job)
                await asyncio.gather(*sampler.cancellations)
                with open(os.path.join(folder, "request")) as stream:
                    self.assertEqual(json.load(stream), {"action": "cancel", "job": self.job})
                self.assertTrue(self.q.running_on(self.host))
                with open(os.path.join(folder, "jobs", self.job + ".remote", "exit"), "w"):
                    pass
                retry, = self.q.expire(self.now + 31)
                sampler.cancel(retry)
                await asyncio.gather(*sampler.cancellations)
                self.assertFalse(self.q.running_on(self.host))

        with tempfile.TemporaryDirectory() as folder, mock.patch.object(ciq.sampler, "own_connection", return_value=[]):
            asyncio.run(check(folder))

    def test_a_live_caller_can_lose_the_connection_and_reconnect(self):
        self.disconnect()
        self.assertEqual(self.frame(40), [])
        self.assertEqual(len(self.q.running_on(self.host)), 1)
        self.disconnect(take=False)
        self.assertEqual(self.frame(60), [])
        self.assertEqual([j.id for j in self.q.running_on(self.host)], [self.job])
        self.assertFalse(any(r["ev"] == "end" for r in self.log))
        self.assertEqual(self.q.counts["submitted"], 1)

    def test_a_forwarded_hello_cannot_claim_a_local_workers_job_by_pid(self):
        self.disconnect()
        self.disconnect(take=False, caller_origin="shell")
        self.assertEqual([j.id for j in self.q.running_on(self.host)], [self.job])

    def test_reconnecting_to_retry_admission_releases_the_old_slot(self):
        self.disconnect()
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "state.json")
            self.q.state_dump(path, self.now)
            self.q = ciq.Queue(self.q.policy)
            self.assertEqual(self.q.state_load(path, self.now), 1)
        views = self.disconnect(take=False, retry=True, overflow_capable=[P])
        self.assertFalse(self.q.running_on(self.host))
        self.assertEqual([row["overflow_capable"] for view in views for row in view["waiting"]], [[P]])
        self.assertEqual(self.q.counts["submitted"], 0)

    def test_restart_during_disconnect_still_requires_a_dead_caller(self):
        self.disconnect()
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "state.json")
            self.q.state_dump(path, self.now)
            self.q = ciq.Queue(self.q.policy)
            self.assertEqual(self.q.state_load(path, self.now + 1), 1)
        self.assertEqual(self.frame(3, False), [])
        self.assertEqual(self.frame(30), [])
        with mock.patch("ciq.worker_dead", return_value=True):
            self.assertEqual(self.frame(34), [self.job])

    def test_an_old_queue_record_or_another_host_cannot_authorize_cancel(self):
        self.disconnect()
        with tempfile.TemporaryDirectory() as folder, mock.patch("ciq.worker_dead", return_value=True):
            path = os.path.join(folder, "state.json")
            self.q.state_dump(path, self.now)
            with open(path) as stream:
                state = json.load(stream)
            for boot in (None, "another-boot"):
                row = state["running"][0]
                if boot is None:
                    row.pop("worker_identity")
                else:
                    row["worker_identity"] = [boot, 1234]
                with open(path, "w") as stream:
                    json.dump(state, stream)
                self.q = ciq.Queue(self.q.policy)
                self.assertEqual(self.q.state_load(path, self.now + 1), 1)
                self.assertEqual(self.frame(30), [])
                self.assertTrue(self.q.running_on(self.host))

    def test_unknown_process_state_never_cancels_or_holds_an_empty_mac_forever(self):
        self.disconnect()
        with mock.patch("ciq.open", side_effect=PermissionError, create=True):
            self.assertEqual(self.frame(20), [])
            self.assertTrue(self.q.running_on(self.host))
            self.assertEqual(self.frame(1850, False), [])
            self.assertFalse(self.q.running_on(self.host))

    def test_process_reusing_the_pid_does_not_own_the_job(self):
        self.disconnect()
        fields = [b"S"] + [b"0"] * 18 + [b"999999999999"]
        stat = b"12 (test ) command) " + b" ".join(fields)
        with mock.patch("ciq.open", mock.mock_open(read_data=stat), create=True):
            self.assertEqual(self.frame(20), [self.job])

    def test_only_local_worker_work_is_cancelled(self):
        project = "alpha"
        for changes in ({}, {"lane": "batch"}, {"lane": "release"}, {"kind": "release"}, {"preland": True}, {"lane": "gate"},
                        {"caller_origin": "land-alpha"}, {"caller_origin": "heavy-merge-batch.service"},
                        {"caller_origin": f"heavy-merge-batch@{project}.service"}, {"caller_origin": "cr-pr-gate"},
                        {"lane": "revert"}, {"lane": "hotfix"}, {"lane": "unknown"}, {"kind": "gate"},
                        {"merge_batch": {"project": project, "id": f"{project}-unit-batch-1"}},
                        {"caller_origin": "shell"}, {"pid": 1}, {"mirror": True}, {"rerun": "shadow"},
                        {"caller_origin": None}, {"caller_origin": "agent-w1-j2-ffffffff.scope"}):
            with self.subTest(changes=changes):
                self.setUp()
                self.disconnect(**changes)
                with mock.patch("ciq.worker_dead", return_value=True):
                    self.assertEqual(self.frame(20), [] if changes else [self.job])


class Wire(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ciq-test-"); self.addCleanup(shutil.rmtree, self.dir, True)
        with open(os.path.join(self.dir, "policy.json"), "w") as stream:
            json.dump({"mode": "order", "overflow": "queue", "sampler": False}, stream)
        self.env = dict(os.environ, CIQ_DIR=self.dir)
        self.server = subprocess.Popen([sys.executable, os.path.join(HERE, "ciq.py"), "serve"], env=self.env)
        deadline = time.time() + 10
        while not os.path.exists(os.path.join(self.dir, "ciq.sock")) and time.time() < deadline:
            time.sleep(0.05)

    def tearDown(self):
        self.server.terminate()
        self.server.wait(10)

    def client(self, script):
        code = "import os,sys,json,time\nsys.path.insert(0,%r)\nimport ciq_client as c\n%s" % (HERE, script)
        return subprocess.Popen([sys.executable, "-c", code], env=self.env, stdout=subprocess.PIPE, text=True)

    def status(self):
        out = subprocess.run([sys.executable, os.path.join(HERE, "ciq.py"), "status", "--json"], env=self.env, capture_output=True, text=True)
        return json.loads(out.stdout)

    def until(self, read, want, seconds=15.0):
        """Poll read() until it gives want, at most some seconds; -> the last value. The server learns of a closed
        connection, a hello or a take a moment after the client's call returns or its process ends; on a full mini
        that moment was longer than the fixed 0.3 s that these tests had."""
        deadline = time.time() + seconds
        value = read()
        while value != want and time.time() < deadline:
            time.sleep(0.05)
            value = read()
        return value

    def counts(self):
        counts = self.status()["counts"]
        return counts["waiting"], counts["running"]

    def events(self, *kinds):
        found = []
        with open(os.path.join(self.dir, "ciq.jsonl")) as stream:
            for line in stream:
                try:
                    kind = json.loads(line)["ev"]
                except ValueError:
                    continue                 # a line that the server has not finished
                if kind in kinds:
                    found.append(kind)
        return found

    REPORT = ("r=c.report({'job':%r,'preland':%s,'cmd':'x'},'compute',None,False,False,time.time()-%d,[2],"
              + T("[(0.7,'{mini2}')],{{}},{{}},[],{{'{mini2}':{{'cpu_busy':2.0,'ncpu':10,'mem_free_pct':60,'cpu_at':time.time()}}}})\n"))

    def test_a_client_event_is_written_to_the_log(self):
        done = self.client("print(c.event('proof_set', {'verdict': 'pass', 'shards': 8, 'starts': 11, 'wall_s': 1357, 'x': 'no', "
                           "'tree': 't' * 300}), c.event('other', {'a': 1}))")
        self.assertEqual(done.communicate(timeout=20)[0].split(), ["True", "False"])
        rows = []
        with open(os.path.join(self.dir, "ciq.jsonl")) as stream:
            for line in stream:
                row = json.loads(line)
                if row.get("ev") in ("proof_set", "other"):
                    rows.append(row)
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]["verdict"], rows[0]["shards"], rows[0]["starts"], rows[0]["wall_s"], len(rows[0]["tree"])),
                         ("pass", 8, 11, 1357, 200))
        self.assertNotIn("x", rows[0])
        self.assertEqual(self.counts(), (0, 0))

    def test_status_prints_merge_batch_turn_and_startable_projects(self):
        def connect(project, local):
            conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            self.addCleanup(conn.close)
            conn.settimeout(5)
            conn.connect(os.path.join(self.dir, "ciq.sock"))
            stream = conn.makefile("rwb")
            self.addCleanup(stream.close)
            stream.write((json.dumps({"op": "hello", "id": project, "lane": "batch",
                                      "merge_batch": {"project": project, "id": "batch-1"}}) + "\n").encode())
            stream.flush()
            self.assertTrue(json.loads(stream.readline())["ok"])
            stream.write((json.dumps({"op": "pass", "hosts": {}, "merge_batch_local": local}) + "\n").encode())
            stream.flush()
            return json.loads(stream.readline())

        self.assertNotIn("merge_batch_hold", connect("alpha", True))
        self.assertIn("merge_batch_hold", connect("beta", False))
        status = subprocess.run([sys.executable, os.path.join(HERE, "ciq.py"), "status"], env=self.env,
                                check=True, capture_output=True, text=True)
        self.assertIn("merge batch turn alpha | next beta | startable projects alpha", status.stdout)

    def test_legacy_home_fallback_bit_is_ignored_over_the_socket(self):
        script = (
            T("j={{'job':'io-work','home_fallback':True,'cmd':'x'}}\n"
            "for candidates, probes in (([(0.7,'{mini2}')], {{'{mini2}':{{'cpu_busy':2.0,'ncpu':10,'cpu_at':time.time()}}}}), ([], {{}})):\n"
            "  reply=c.report(j,'compute',None,False,False,time.time(),[2],candidates,{{}},{{}},[],probes)\n"
            "  print(json.dumps([reply['turn'], reply['home_fallback']]))\n")
        )
        done = self.client(script)
        lines = done.communicate(timeout=15)[0].splitlines()
        self.assertEqual([json.loads(row) for row in lines], [[[T("{mini2}")], False], [[], False]])

    def test_order_take_and_death_over_the_socket(self):
        gate = self.client(self.REPORT % ("gate", True, 0) + "print(json.dumps(r));sys.stdout.flush();time.sleep(30)")
        first = json.loads(gate.stdout.readline())
        self.assertEqual((first["mode"], first["turn"]), ("order", [T("{mini2}")]))
        work = self.client(self.REPORT % ("work", False, 5) + T("print(json.dumps(r));print(c.order(), c.deny_reason('{mini2}'));sys.stdout.flush();"
                           "print(c.wait(20));sys.stdout.flush();") + self.REPORT % ("work", False, 5) +
                           T("print(json.dumps(r));c.take('{mini2}');sys.stdout.flush();time.sleep(30)"))
        denied = json.loads(work.stdout.readline())
        self.assertEqual(denied["turn"], [])
        self.assertEqual(denied["deny"][T("{mini2}")]["job"], "gate")
        self.assertIn("gate", work.stdout.readline())
        self.assertEqual(self.until(lambda: self.counts()[0], 2), 2)
        started = time.time()
        gate.kill()
        gate.wait()
        self.assertEqual(work.stdout.readline().strip(), "True")           # woken by the death of the gate client
        self.assertLess(time.time() - started, 5)
        self.assertEqual(json.loads(work.stdout.readline())["turn"], [T("{mini2}")])
        self.assertEqual(self.until(self.counts, (0, 1)), (0, 1))
        work.kill()
        work.wait()
        self.assertEqual(self.until(lambda: self.counts()[1], 0), 0)
        want = ["submit", "submit", "left", "start", "end"]
        self.assertEqual(self.until(lambda: self.events("submit", "start", "left", "end"), want), want)

    def test_guarded_take_requires_a_turn_over_the_socket(self):
        script = self.REPORT % ("take-turn", False, 0) + T(
            "print(r['placement'], c.take_turn('{mini3}'), c.take_turn('{mini2}'))")
        client = self.client(script)
        self.assertEqual(client.communicate(timeout=20)[0].split(), ["True", "False", "True"])
        self.assertIn("start", self.until(lambda: self.events("start"), ["start"]))

    def test_storage_failure_requeues_with_its_cause(self):
        cause = "storage reservation disk floor"
        script = self.REPORT % ("cp", False, 0) + T("c.take('{mini2}')\n") + (
            f"getattr(c, 'requeue', lambda why: None)({cause!r})\nprint(True, flush=True)\ntime.sleep(3)")
        client = self.client(script)
        self.addCleanup(client.communicate, timeout=10)
        self.assertEqual(client.stdout.readline().strip(), "True")
        self.assertEqual(self.counts(), (1, 0))
        with open(os.path.join(self.dir, "ciq.jsonl")) as stream:
            rows = [json.loads(line) for line in stream]
        self.assertEqual([row["why"] for row in rows if row["ev"] == "requeue"], [cause])

    def test_first_call_of_order_says_hello(self):
        # heavy asks order() before its first pass; the job facts come from __main__._GATE_JOB
        script = ("_GATE_JOB={'job':'early','job_class':'browser','dry':%s,'cmd':'x'}\n"
                  "print(c.order());sys.stdout.flush();time.sleep(%d)")
        real = self.client(script % (False, 3))
        self.assertEqual(real.stdout.readline().strip(), "True")
        want = [("early", "browser")]
        self.assertEqual(self.until(lambda: [(w["job"], w["class"]) for w in self.status()["waiting"]], want), want)
        dry = self.client(script % (True, 0))
        self.assertEqual(dry.stdout.readline().strip(), "True")
        real.wait()

    def test_stage_resources_travel_in_hello(self):
        script = ("_GATE_JOB={'job':'stage','job_class':'compute','cmd':'x',"
                  "'stage_resources':{'cpu_line_pct':77}}\n"
                  "print(c.order());sys.stdout.flush();time.sleep(2)")
        client = self.client(script)
        self.assertEqual(client.stdout.readline().strip(), "True")
        with open(os.path.join(self.dir, "ciq.jsonl")) as stream:
            submit = next(row for line in stream if (row := json.loads(line))["ev"] == "submit")
        self.assertEqual(submit["cpu_line_pct"], 77)
        client.wait()

    def test_an_old_job_keeps_its_age_when_the_service_restarts(self):
        # the client says hello with a late time (as a client does after a restart); heavy's own file has the real one
        state = os.path.join(self.dir, "queue-state")
        os.mkdir(state)
        script = ("import os\n_GATE_JOB={'job':'old','job_class':'compute','dry':False,'cmd':'x'}\n"
                  "open(os.path.join(%r, str(os.getpid())+'.json'),'w').write(json.dumps({'pid':os.getpid(),'queued_at':time.time()-1800,'worker_limit_job':'old','state':'queued'}))\n"
                  "print(c.order());sys.stdout.flush();time.sleep(3)") % state
        self.server.terminate()
        self.server.wait(10)
        self.server = subprocess.Popen([sys.executable, os.path.join(HERE, "ciq.py"), "serve"], env=dict(self.env, CIQ_HEAVY_STATE=state))
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                self.status()
                break
            except (ValueError, OSError):
                time.sleep(0.1)
        client = self.client(script)
        self.assertEqual(client.stdout.readline().strip(), "True")
        self.assertEqual(self.until(lambda: len(self.status()["waiting"]), 1), 1)
        waited = self.status()["waiting"][0]["waited"]
        self.assertTrue(1790 <= waited <= 1830, waited)
        client.wait()

    def test_the_client_keeps_the_first_queue_time_of_a_job(self):
        script = ("j={'job':'j1','preland':False,'cmd':'x'}\n"
                  "a=c._info(j,'compute',None,False,False,1000.0,[2],os.environ)['submitted_at']\n"
                  "b=c._info(j,'compute',None,False,False,5000.0,[2],os.environ)['submitted_at']\n"
                  "print(a,b)")
        out = self.client(script).communicate()[0]
        self.assertEqual(out.strip(), "1000.0 1000.0")

    def test_client_fails_open_without_a_queue(self):
        self.server.terminate()
        self.server.wait(10)
        out = self.client(self.REPORT % ("solo", False, 0) + "print(r, c.order(), c.wait(1))").communicate()[0]
        self.assertEqual(out.strip(), "None False False")

    def test_off_file_turns_the_client_off(self):
        open(os.path.join(self.dir, "OFF"), "w").close()
        out = self.client(self.REPORT % ("solo", False, 0) + "print(r, c.order())").communicate()[0]
        self.assertEqual(out.strip(), "None False")

    def test_mode_switch_reaches_a_waiting_client(self):
        work = self.client(self.REPORT % ("work", False, 5) + "print(c.order());sys.stdout.flush();time.sleep(4);" +
                           self.REPORT % ("work", False, 5) + "print(c.order(), r['mode']);sys.stdout.flush()")
        self.assertEqual(work.stdout.readline().strip(), "True")
        subprocess.run([sys.executable, os.path.join(HERE, "ciq.py"), "mode", "shadow"], env=self.env, capture_output=True)
        self.assertEqual(work.stdout.readline().strip(), "False shadow")
        work.wait()


# A stand-in for ssh: it records its argv and pid, prints one sample line each 0.2 s, and ends as the remote loop does
# (on EOF of stdin). FAKE_SSH_LINES=n: it ends by itself after n lines (a session that ends). FAKE_SSH_SEQ: a JSON
# list of fields; line n gets item (n - 1) mod length.
FAKE_SSH = r'''import json, os, select, sys, time
folder = os.environ["FAKE_SSH_DIR"]
host = sys.argv[-2]
name = "%s.%d" % (host, os.getpid())
pending = os.path.join(os.path.dirname(folder), name + ".pending")
with open(pending, "w") as stream:
    json.dump(sys.argv[1:], stream)
os.replace(pending, os.path.join(folder, name))
left = int(os.environ.get("FAKE_SSH_LINES", "0"))
seq = json.loads(os.environ.get("FAKE_SSH_SEQ", "[{}]"))
lightweight = "lightweight=True" in sys.argv[-1]
n = 0
while True:
    n += 1
    line = {"op": "sample", "host": host, "n": n, "cores": 10, "cpu_busy": 1.5, "jobs": []}
    line.update(seq[(n - 1) % len(seq)])
    if lightweight:
        line.update(sample_mode="lightweight", load1=17.0, mem_gb=32, mem_free_gb=8)
        del line["jobs"]
    sys.stdout.write(json.dumps(line) + "\n")
    sys.stdout.flush()
    if left and n >= left:
        sys.exit(7)
    end = time.time() + 0.2
    while time.time() < end:
        if select.select([0], [], [], max(0, end - time.time()))[0] and not os.read(0, 4096):
            sys.exit(0)
'''


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


class WireSafety(unittest.TestCase):
    """Bad lines keep the client's job; the socket, its folder and the queue files are private to the service user."""

    setUp, tearDown, status, until, counts = Wire.setUp, Wire.tearDown, Wire.status, Wire.until, Wire.counts

    def raw(self):
        import socket
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(10)
        sock.connect(os.path.join(self.dir, "ciq.sock"))
        stream = sock.makefile("rwb")
        return sock, stream

    def call(self, stream, data):
        stream.write(data)
        stream.flush()
        return json.loads(stream.readline())

    def test_a_bad_line_gets_an_error_and_the_job_stays(self):
        sock, stream = self.raw()
        try:
            hello = self.call(stream, (json.dumps({"op": "hello", "job": "j1", "lane": "work", "cmd": "x"}) + "\n").encode())
            self.assertNotIn("error", hello)
            self.assertEqual(self.until(lambda: self.counts()[0], 1), 1)
            self.assertEqual(self.call(stream, b"[1, 2]\n"), {"error": "not a json object"})
            self.assertEqual(self.call(stream, b"\"text\"\n"), {"error": "not a json object"})
            self.assertEqual(self.call(stream, b"{broken\n"), {"error": "not json"})
            self.assertEqual(self.call(stream, b"x" * (3 << 20) + b"\n"), {"error": "line too long"})
            self.assertEqual(self.call(stream, b"y" * ((1 << 20) + 10) + b"\n"), {"error": "line too long"})
            self.assertEqual(self.counts()[0], 1)                               # the job of this connection stays
            self.assertEqual(self.call(stream, b'{"op":"version"}\n').keys(), {"commit", "proto"})   # the stream is in step
            self.assertEqual(self.counts()[0], 1)
        finally:
            stream.close()
            sock.close()
        self.assertEqual(self.until(lambda: self.counts()[0], 0), 0)            # the lease ends with the connection

    def test_the_queue_folder_and_files_are_private(self):
        import stat
        self.assertEqual(self.until(lambda: os.path.exists(os.path.join(self.dir, "status.json")) or None, True), True)
        self.assertEqual(stat.S_IMODE(os.stat(self.dir).st_mode), 0o700)
        for name in ("status.json", "ciq.jsonl"):
            self.assertEqual(stat.S_IMODE(os.stat(os.path.join(self.dir, name)).st_mode) & 0o077, 0, name)

    def test_a_wide_queue_folder_of_this_user_is_narrowed(self):
        import stat
        self.server.terminate()
        self.server.wait(10)
        os.chmod(self.dir, 0o755)
        self.server = subprocess.Popen([sys.executable, os.path.join(HERE, "ciq.py"), "serve"], env=self.env)
        self.assertEqual(self.until(lambda: stat.S_IMODE(os.stat(self.dir).st_mode), 0o700), 0o700)

    def test_a_socket_folder_that_others_may_write_is_refused(self):
        self.server.terminate()
        self.server.wait(10)
        wide = os.path.join(self.dir, "wide")
        os.mkdir(wide)
        os.chmod(wide, 0o777)
        done = subprocess.run([sys.executable, os.path.join(HERE, "ciq.py"), "serve"], capture_output=True, text=True,
                              env=dict(self.env, CIQ_SOCK=os.path.join(wide, "ciq.sock")), timeout=30)
        self.assertEqual(done.returncode, 4, done.stderr)
        self.assertIn("not safe", done.stderr)
        self.assertFalse(os.path.exists(os.path.join(wide, "ciq.sock")))


class PeerCheck(unittest.TestCase):
    def test_peer_uid_is_this_user_on_a_socket_pair(self):
        import socket
        a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            self.assertEqual(ciq.peer_uid(a), os.getuid())
        finally:
            a.close()
            b.close()

    def test_allowed_uids_are_own_root_and_configured(self):
        old = os.environ.pop("CIQ_PEER_UIDS", None)
        try:
            self.assertEqual(ciq.allowed_uids(), {os.getuid(), 0})
            os.environ["CIQ_PEER_UIDS"] = "501, x,1002"
            self.assertEqual(ciq.allowed_uids(), {os.getuid(), 0, 501, 1002})
        finally:
            os.environ.pop("CIQ_PEER_UIDS", None)
            if old is not None:
                os.environ["CIQ_PEER_UIDS"] = old
        self.assertNotIn(None, ciq.allowed_uids())             # a peer the system cannot name is refused

    def test_unsafe_socket_dir(self):
        folder = tempfile.mkdtemp(prefix="ciq-sockdir-"); self.addCleanup(shutil.rmtree, folder, True)
        self.assertIsNone(ciq.unsafe_socket_dir(folder))
        os.chmod(folder, 0o770)
        self.assertIn("group or others may write", ciq.unsafe_socket_dir(folder))
        os.chmod(folder, 0o700)
        link = folder + "-link"
        os.symlink(folder, link)
        self.assertEqual(ciq.unsafe_socket_dir(link), "not a folder")
        self.assertIsNotNone(ciq.unsafe_socket_dir(os.path.join(folder, "none")))
        os.unlink(link)


class MoveNames(unittest.TestCase):
    """An import never writes or reads outside its folders, whatever names the export file holds."""

    def setUp(self):
        import ciq_move
        self.m = ciq_move
        self.dir = tempfile.mkdtemp(prefix="ciq-move-names-"); self.addCleanup(shutil.rmtree, self.dir, True)
        self.base = os.path.join(self.dir, "base")
        self.source = os.path.join(self.dir, "source")
        os.makedirs(self.source)
        with open(os.path.join(self.source, "ciq.jsonl"), "w") as stream:
            stream.write("{}\n")

    def export(self, host="old-host", names=("ciq.jsonl",)):
        data = {"schema": self.m.SCHEMA, "at": time.time(), "final": True, "host": host,
                "state": {"running": []}, "closed": {}, "policy": {"mode": "order"}, "capabilities": {},
                "history": [{"name": name, "bytes": 3, "sha256": None} for name in names]}
        data["digest"] = self.m.digest_of(data)
        return data

    def test_inside(self):
        self.assertEqual(self.m.inside(self.source, "ciq.jsonl"), os.path.join(self.source, "ciq.jsonl"))
        for name in ("../x", "/etc/passwd", "..", ".", "", "a/b", None):
            self.assertIsNone(self.m.inside(self.source, name), name)
        os.symlink("/", os.path.join(self.source, "root-link"))
        self.assertIsNone(self.m.inside(self.source, "root-link"))

    def test_bad_names_are_refused_before_any_write(self):
        for data in (self.export(host="../../x"), self.export(host="/tmp/x"), self.export(host=".."),
                     self.export(names=("../../../etc/passwd",)), self.export(names=("ciq.jsonl/../x",)),
                     self.export(names=("other.log",))):
            self.assertIsNotNone(self.m.name_refusal(data))
            refusal = self.m.check_import(data, self.base, os.path.join(self.dir, "no.sock"), time.time())
            self.assertIsNotNone(refusal)
            with self.assertRaises(ValueError):
                self.m.do_import(data, self.base, time.time(), history_dir=self.source)
            self.assertFalse(os.path.exists(self.base))

    def test_a_good_export_imports_its_history(self):
        data = self.export()
        self.assertIsNone(self.m.check_import(data, self.base, os.path.join(self.dir, "no.sock"), time.time()))
        report = self.m.do_import(data, self.base, time.time(), history_dir=self.source)
        self.assertEqual([row["state"] for row in report["history"]], ["taken"])
        self.assertTrue(os.path.isfile(os.path.join(self.base, "history", "old-host", "ciq.jsonl")))


class Samples(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ciq-sampler-test-"); self.addCleanup(shutil.rmtree, self.dir, True)
        self.calls = os.path.join(self.dir, "calls")
        os.mkdir(self.calls)
        self.ssh = os.path.join(self.dir, "ssh")
        with open(self.ssh, "w") as stream:
            stream.write("#!%s\n%s" % (sys.executable, FAKE_SSH))
        os.chmod(self.ssh, 0o755)
        self.routing = os.path.join(self.dir, "routing.json")
        with open(self.routing, "w") as stream:
            json.dump({"machines": {"m1": {"ssh_host": "m1-host", "base_dir": "/Volumes/CIVOL/router"},
                                    "m2": {}, "bad": {}}, "never_use_hosts": ["bad"]}, stream)
        os.environ["FAKE_SSH_DIR"] = self.calls

    def tearDown(self):
        os.environ.pop("FAKE_SSH_LINES", None)
        os.environ.pop("FAKE_SSH_SEQ", None)

    LIMIT = {"max_self_pct": 2.0, "max_other_cpu": 4.0, "pause_s": 1.5, "every_s": 5}
    STOP_S = 20      # a sampler stop that takes longer fails the test instead of stalling the suite

    def limited(self, seq, seconds, limits=None, minis=("m1",), min_samples=None):
        """Run the sampler on fake minis for some seconds with mini1-style limits; return the queue, log and argv."""
        os.environ["FAKE_SSH_SEQ"] = json.dumps(seq)
        q = ciq.Queue()
        q.policy.update(sampler=True, minis=list(minis),
                        sampler_limits={"m1": dict(self.LIMIT)} if limits is None else limits)
        log, seen = [], []

        async def scenario():
            s = ciq.sampler.Sampler(q, log.append, path=self.routing, ssh=self.ssh); s.restart_s = 0.1
            s.sync(q.policy)
            end = time.monotonic() + seconds
            while time.monotonic() < end:
                await asyncio.sleep(0.1)
                seen.append((time.time(), q.status(time.time())["samples"]))
                if min_samples is not None and all(
                        mini in q.samples and q.samples[mini][1]["n"] >= min_samples for mini in minis):
                    break
            await asyncio.wait_for(s.stop(), self.STOP_S)

        asyncio.run(asyncio.wait_for(scenario(), seconds + self.STOP_S + 5))
        argv = {}
        for name in os.listdir(self.calls):
            with open(os.path.join(self.calls, name)) as stream:
                argv.setdefault(name.split(".")[0], []).append(json.load(stream))
        return q, log, seen, argv

    def test_cost_cap_keeps_fresh_lightweight_frames_instead_of_pausing(self):
        limits = {"m1": dict(self.LIMIT, pause_s=30, every_s=15)}
        q, log, seen, argv = self.limited([{"self_cpu_s": 4.14, "self_s": 61.0}], 5, limits=limits, min_samples=4)
        changes = [row for row in log if row["ev"] == "sampler_lightweight"]
        self.assertEqual([(row["mini"], row["why"], row["value"]) for row in changes], [("m1", "cost", 6.79)])
        self.assertFalse([row for row in log if row["ev"] == "sampler_backoff"])
        self.assertEqual(len(argv["m1-host"]), 2)
        self.assertTrue(all(call[-1].endswith("sample --every 15") for call in argv["m1-host"]))
        self.assertEqual(sum("lightweight=True" in call[-1] for call in argv["m1-host"]), 1)
        last = seen[-1][1]["m1"]
        self.assertTrue(last["fresh"])
        self.assertFalse(last["session"].get("paused"))
        self.assertEqual((last["session"]["mode"], last["session"]["every_s"]), ("lightweight", 15))
        frame = q.samples["m1"][1]
        self.assertEqual((frame["sample_mode"], frame["load1"], frame["cpu_busy"], frame["mem_free_gb"]),
                         ("lightweight", 17.0, 1.5, 8))
        self.assertGreaterEqual(frame["n"], 4)
        self.assertNotIn("jobs", frame)

    def test_lightweight_samples_retry_the_full_session_after_the_cost_cooldown(self):
        limits = {"m1": dict(self.LIMIT, pause_s=15, every_s=15)}
        with mock.patch.object(ciq.sampler, "time") as clock:
            clock.time.side_effect = lambda: 1015 if len(os.listdir(self.calls)) >= 2 else 1000
            _, log, _, argv = self.limited([{"self_cpu_s": 3.0, "self_s": 61.0}], 3, limits=limits)
        self.assertGreaterEqual(len(argv["m1-host"]), 3)
        self.assertEqual([row["why"] for row in log if row["ev"] == "sampler_end"][:2],
                         ["switch to lightweight sampler", "retry full sampler"])

    def test_lightweight_connection_failure_restarts_without_cost_pause(self):
        os.environ["FAKE_SSH_LINES"] = "1"
        limits = {"m1": dict(self.LIMIT, pause_s=30, every_s=15)}
        _, log, _, argv = self.limited([{"self_cpu_s": 3.0, "self_s": 61.0}], 2, limits=limits)
        endings = [row for row in log if row["ev"] == "sampler_end"]
        self.assertEqual(endings[0]["why"], "switch to lightweight sampler")
        self.assertEqual((endings[1]["rc"], endings[1]["why"]), (7, None))
        self.assertGreater(len(argv["m1-host"]), 2)
        self.assertTrue(all(call[-1].endswith("sample --every 15") for call in argv["m1-host"]))
        self.assertFalse([row for row in log if row["ev"] == "sampler_backoff"])

    def test_cost_cap_waits_for_60_s_of_a_session(self):
        q, log, seen, argv = self.limited([{"self_cpu_s": 3.0, "self_s": 59.0}], 1.5)
        self.assertEqual([r for r in log if r["ev"] == "sampler_backoff"], [])
        self.assertEqual(len(argv["m1-host"]), 1)

    def test_owner_load_pauses_after_five_samples_in_a_row(self):
        # cpu_busy 9 - heavy's jobs 2 + 1 = other 6 > 4 in each line: the fifth line ends the session
        q, log, seen, argv = self.limited([{"cpu_busy": 9.0, "jobs": [{"id": "a", "cpu": 2.0}, {"id": "b", "cpu": 1.0}]}], 3.0,
                                          limits={"m1": dict(self.LIMIT, pause_s=30)})
        backoff = [r for r in log if r["ev"] == "sampler_backoff"]
        self.assertEqual(len(backoff), 1)
        self.assertEqual((backoff[0]["why"], backoff[0]["value"]), ("other load", 6.0))
        self.assertEqual([r for r in log if r["ev"] == "sampler_end"][0]["lines"], 5)
        self.assertEqual(len(argv["m1-host"]), 1)                   # still in its pause
        self.assertEqual(seen[-1][1]["m1"]["session"]["paused_why"], "other load")

    def test_cached_owner_cpu_counts_once_toward_backoff(self):
        sampler = ciq.sampler.Sampler(ciq.Queue())
        state = {}
        sample = {"other_cpu": 6, "process_sample_at": 100}
        for _ in range(8):
            self.assertIsNone(sampler.over_limit(T("{mini3}"), self.LIMIT, sample, state))
        for at in (116, 132, 148):
            self.assertIsNone(sampler.over_limit(T("{mini3}"), self.LIMIT, dict(sample, process_sample_at=at), state))
        self.assertEqual(sampler.over_limit(T("{mini3}"), self.LIMIT, dict(sample, process_sample_at=164), state),
                         ("other load", 6))

    def test_owner_load_below_the_limit_once_starts_the_count_again(self):
        high = {"cpu_busy": 9.0, "jobs": []}
        q, log, seen, argv = self.limited([high, high, high, high, {"cpu_busy": 3.0, "jobs": []}], 2.5)
        self.assertEqual([r for r in log if r["ev"] == "sampler_backoff"], [])
        self.assertGreaterEqual(q.samples["m1"][1]["n"], 6)

    def test_a_mini_with_no_entry_has_no_limit(self):
        q, log, seen, argv = self.limited([{"cpu_busy": 9.0, "jobs": [], "self_cpu_s": 30.0, "self_s": 100.0}], 15.0,
                                          limits={"other": dict(self.LIMIT)}, minis=("m2",), min_samples=7)
        self.assertEqual([r for r in log if r["ev"] == "sampler_backoff"], [])
        self.assertEqual(len(argv["m2"]), 1)
        self.assertTrue(argv["m2"][0][-1].endswith("sample --every 2"))
        self.assertGreaterEqual(q.samples["m2"][1]["n"], 7)

    def pids(self):
        return [int(name.split(".")[-1]) for name in os.listdir(self.calls)]

    def test_a_sample_older_than_ten_seconds_is_no_sample(self):
        q = ciq.Queue()
        now = 1000000.0
        self.assertIsNone(q.sample(T("{mini3}"), now))
        q.samples[T("{mini3}")] = (now, {"op": "sample", "cpu_busy": 3.0})
        self.assertEqual(q.sample(T("{mini3}"), now + 10)["cpu_busy"], 3.0)
        self.assertIsNone(q.sample(T("{mini3}"), now + 10.5))
        q.policy["sampler"] = True
        rows = q.status(now + 11)["samples"]
        self.assertEqual(sorted(rows), [T("{mini1}"), T("{mini2}"), T("{mini3}")])
        self.assertEqual((rows[T("{mini3}")]["age"], rows[T("{mini3}")]["fresh"], rows[T("{mini3}")]["sample"]["cpu_busy"]), (11.0, False, 3.0))
        self.assertEqual((rows[T("{mini1}")]["age"], rows[T("{mini1}")]["fresh"]), (None, False))
        self.assertTrue(q.status(now + 2)["samples"][T("{mini3}")]["fresh"])

    def test_the_sampler_is_off_by_default(self):
        policy = ciq.load_policy(os.path.join(self.dir, "none.json"))
        self.assertFalse(policy["sampler"])
        self.assertEqual(policy["minis"], [T("{mini2}"), T("{mini3}"), T("{mini1}")])
        self.assertEqual(policy["fit"]["sample_max_age_s"], 10)
        self.assertEqual(ciq.sampler.Sampler(ciq.Queue()).wanted(policy), [])

    def test_the_command_runs_heavys_installed_runner(self):
        argv = ciq.sampler.command("m1", 2, self.routing, ssh="/usr/bin/ssh")
        self.assertEqual(argv[:3], ["/usr/bin/ssh", "-F", os.path.join(ciq.REAL_HOME, ".ssh", "config")])
        self.assertIn("BatchMode=yes", argv)
        self.assertEqual(argv[-2], "m1-host")
        self.assertEqual(argv[-3], "--")              # a host value is never read as an ssh option
        default = ciq.sampler.command("m2", 2, self.routing)
        self.assertEqual(default[-2], "m2")
        for host, ssh_argv, script in (("m1", argv, "/Volumes/CIVOL/router/bin/cr_remote.py"),
                                       ("m2", default, "compute-router.noindex/bin/cr_remote.py")):
            parts = shlex.split(ssh_argv[-1])
            self.assertEqual(parts[:3], ["/usr/bin/python3", "-B", "-c"])
            self.assertEqual(parts[4:], [script, "sample", "--every", "2"])
            self.assertTrue(parts[3].endswith("run_sampler(%r, 2, None, ())\n" % host))
        self.assertIsNone(ciq.sampler.command("bad", 2, self.routing))
        with mock.patch.object(ciq.sampler, "routing", return_value={"machines": {
                T("{mini3}"): {"base_dir": T("/Users/{mini3}/compute-router.noindex"),
                         "runtime_dir": "compute-router-runtime.noindex"}}}):
            command = ciq.sampler.command(T("{mini3}"), 2)[-1]
        parts = shlex.split(command)
        self.assertEqual(parts[:4], [T("CR_REMOTE_BASE=/Users/{mini3}/compute-router.noindex"), "/usr/bin/python3", "-B", "-c"])
        host = T("{mini3}")
        self.assertTrue(parts[4].endswith("run_sampler(%r, 2, %r, %r)\n" % (
            host, ciq.sampler.CI_DISK_DEVICES[host], ciq.sampler.EXTRA_MOUNTS.get(host, ()))))
        compile(parts[4], "<sampler SSH payload>", "exec")
        self.assertEqual(parts[5:], ["compute-router-runtime.noindex/bin/cr_remote.py", "sample", "--every", "2"])

    def test_a_session_that_ends_is_started_again_and_off_kills_it(self):
        os.environ["FAKE_SSH_LINES"] = "2"
        q, log = ciq.Queue(), []
        q.policy.update(sampler=True, minis=["m1"])

        async def scenario():
            ready = asyncio.Event()
            def sampled():
                if q.sessions["m1"]["starts"] == 2:
                    os.environ.pop("FAKE_SSH_LINES", None)  # The third session stays alive.
                if q.samples["m1"][1]["n"] >= 3:
                    ready.set()
            s = ciq.sampler.Sampler(q, log.append, path=self.routing, ssh=self.ssh, on_sample=sampled); s.restart_s = 0.3
            s.sync(q.policy)
            task = s.tasks["m1"]
            await asyncio.wait_for(ready.wait(), self.STOP_S)
            self.assertGreaterEqual(q.sessions["m1"]["starts"], 3)
            self.assertIsNotNone(q.sample("m1", time.time()))
            self.assertTrue(alive(q.sessions["m1"]["pid"]))
            q.policy["sampler"] = False
            s.sync(q.policy)
            await asyncio.wait({task}, timeout=self.STOP_S)
            self.assertTrue(task.cancelled())
            self.assertEqual((s.tasks, q.samples, q.sessions), ({}, {}, {}))
            self.assertEqual([pid for pid in self.pids() if alive(pid)], [])
        asyncio.run(scenario())
        ends = [r for r in log if r["ev"] == "sampler_end"]
        self.assertEqual((ends[0]["host"], ends[0]["rc"], ends[0]["lines"]), ("m1", 7, 2))

    def test_service_restarts_leave_one_session_per_mini_and_off_ends_them(self):
        policy = os.path.join(self.dir, "policy.json")
        with open(policy, "w") as stream:
            json.dump({"sampler": True, "minis": ["m1", "m2"]}, stream)
        env = dict(os.environ, CIQ_DIR=self.dir, CIQ_ROUTING=self.routing, CIQ_SAMPLER_SSH=self.ssh)
        server = None

        def status():
            out = subprocess.run([sys.executable, os.path.join(HERE, "ciq.py"), "status", "--json"], env=env,
                                 capture_output=True, text=True)
            return json.loads(out.stdout)

        def wait_for(test, seconds=15):
            end = time.time() + seconds
            while time.time() < end:
                try:
                    if test():
                        return True
                except (ValueError, OSError, KeyError, TypeError):
                    pass
                time.sleep(0.1)
            return False

        try:
            for restart in range(6):                       # the first start and 5 hard restarts (SIGKILL)
                if server is not None:
                    server.kill()
                    server.wait()
                server = subprocess.Popen([sys.executable, os.path.join(HERE, "ciq.py"), "serve"], env=env)
                self.assertTrue(wait_for(lambda: all(r["fresh"] for r in status()["samples"].values())
                                         and len(status()["samples"]) == 2), restart)
            self.assertTrue(wait_for(lambda: len([p for p in self.pids() if alive(p)]) == 2, 5))
            self.assertEqual(len(self.pids()), 12)
            rows = status()["samples"]
            self.assertLess(rows["m1"]["age"], 2)
            self.assertEqual(rows["m1"]["sample"]["host"], "m1-host")
            with open(os.path.join(self.dir, "status.json")) as stream:
                self.assertIn("m2", json.load(stream)["samples"])
            with open(policy, "w") as stream:
                json.dump({"sampler": False}, stream)
            self.assertTrue(wait_for(lambda: not [p for p in self.pids() if alive(p)], 10))
            self.assertEqual(status()["samples"], {})
        finally:
            if server is not None:
                server.terminate()
                server.wait(10)


class ClientFacts(unittest.TestCase):
    def setUp(self):
        self.log = []
        self.q = ciq.Queue(log=self.log.append)
        self.q.policy["mode"] = "order"
        self.now = 1000000.0

    def test_client_sends_the_memory_ask(self):
        import ciq_client
        info = ciq_client._info({"job": "j", "peak": {}, "cmd": "x", "mem_gb": 2.75}, "compute", None, False, False, 1000.0, [2], {})
        self.assertEqual(info["mem_gb"], 2.75)
        old = ciq_client._info({"job": "j", "peak": {}, "cmd": "x"}, "compute", None, False, False, 1000.0, [2], {})
        self.assertIsNone(old["mem_gb"])
        job, _ = self.q.hello(info, self.now)
        self.assertEqual(job.mem_gb, 2.75)
        self.assertEqual([r for r in self.log if r["ev"] == "submit"][-1]["mem_gb"], 2.75)

    def test_owner_load_uses_other_cpu_when_the_line_has_it(self):
        s = ciq.sampler.Sampler(ciq.Queue())
        limit, state = {"max_other_cpu": 4.0}, {}
        line = {"cpu_busy": 9.0, "other_cpu": 1.0, "jobs": [{"id": "a", "cpu": 2.0}]}
        for _ in range(6):
            self.assertIsNone(s.over_limit("m1", limit, line, state))
        line = {"cpu_busy": 9.0, "other_cpu": 4.5, "jobs": []}
        results = [s.over_limit("m1", limit, line, state) for _ in range(5)]
        self.assertEqual(results[-1], ("other load", 4.5))




class Room(unittest.TestCase):
    """room counters and the lane order."""

    job = Core.job

    def setUp(self):
        Core.setUp(self)

    def busy(self, cpu, why="cpu", cores=10, **extra):
        return dict({"fit": False, "why": why, "msg": "peak model", "cpu": cpu, "cores": cores, "mem": 60}, **extra)

    def test_wait_with_room_is_split_by_cause(self):
        # the seconds of wait_room_s by lane and cause in status.json room.cause_last_60m
        work = self.job("w1", "work", cpu=2.0)
        startup = self.busy(4.0, msg="peak model: accounted CPU 5.9 + pending 7.0 + reservation 2.0 = 14.9 > target 10.0")
        self.q.report(work, {T("{mini3}"): startup}, self.now)
        self.q.report(work, {T("{mini3}"): startup}, self.now + 10)                  # 10 s: only the start-up charges
        target = self.busy(4.0, msg="peak model: accounted CPU 9.0 + pending 0.0 + reservation 2.0 = 11.0 > target 10.0")
        self.q.report(work, {T("{mini3}"): target}, self.now + 15)                   # 5 s: running jobs' charges
        suite = self.busy(4.0, msg="peak model: suite needs its peak in measured idle CPU: idle 6.0 - start-up charges 3.0 < 4.0")
        self.q.report(work, {T("{mini3}"): suite}, self.now + 22)                    # 7 s: start-up charges again
        mem = {"fit": False, "why": "mem", "msg": "memory guard", "cpu": 1.0, "cores": 10, "mem": 99}
        self.q.report(work, {T("{mini3}"): mem}, self.now + 30)                      # no room: not counted
        room = self.q.status(self.now + 40)["room"]
        # the seconds between two passes belong to the earlier pass: 0-10 and 10-15 startup, 15-22 cpu_target,
        # 22-30 startup (the suite text), 30-31 none (memory at 30)
        self.assertEqual(room["cause_last_60m"]["work"], {"startup": 23.0, "cpu_target": 7.0})
        self.assertEqual(room["last_60m"]["wait_room_s_work"], 30.0)
        self.assertNotIn("cause|work|startup", room["last_60m"])
        self.assertEqual(work.room_by, {"startup": 23.0, "cpu_target": 7.0})

    def test_status_names_the_memory_line_of_a_host(self):
        # status.json hosts.<h>.memory_line = heavy's refusal text with the biggest holders
        text = "memory guard: used 100.5% (app + wired + compressor) > 85%; biggest: Colima VM 9.7 GB, node 2.0 GB (x2)"
        work = self.job("w1", "work", cpu=1.0)
        self.q.report(work, {T("{mini2}"): {"fit": False, "why": "mem", "msg": text, "cpu": 2.2, "cores": 10, "mem": 20},
                             T("{mini3}"): fit(cpu=3.0)}, self.now)
        hosts = self.q.status(self.now + 1)["hosts"]
        self.assertEqual(hosts[T("{mini2}")]["memory_line"], text)
        self.assertNotIn("memory_line", hosts[T("{mini3}")])
        self.q.report(work, {T("{mini2}"): fit(cpu=2.0)}, self.now + 100)          # the line is gone later
        self.assertNotIn("memory_line", self.q.status(self.now + 101)["hosts"][T("{mini2}")])

    def test_old_work_never_goes_before_a_waiting_batch_and_a_batch_never_before_a_gate(self):
        # one lane order on every host: work (due earlier by its submit time) yields to every waiting merge-path job
        # that fits the host
        work = self.job("work", "work", age=2000, cpu=1.0)
        sweep = self.job("sweep", "batch", age=0, cpu=1.0)
        self.assertLess(work.due, sweep.due)                               # by due time the work job is first
        self.q.report(sweep, {T("{mini3}"): fit(cpu=9.0)}, self.now)
        reply = self.q.report(work, {T("{mini3}"): fit(cpu=9.0), T("{mini2}"): fit(cpu=9.0)}, self.now + 1)
        self.assertEqual(reply["turn"], [T("{mini2}")])                            # mini2: no other job wants it
        self.assertEqual(reply["deny"][T("{mini3}")]["kind"], "order")
        self.assertIn("work jobs yield to batch jobs", reply["deny"][T("{mini3}")]["why"])
        self.assertEqual(self.q.report(sweep, {T("{mini3}"): fit(cpu=9.0)}, self.now + 2)["turn"], [T("{mini3}")])
        self.q.take(sweep, T("{mini3}"), self.now + 2)                                # its turn ends at the start
        self.q.take(work, T("{mini2}"), self.now + 2)
        later = self.job("later", "batch", age=1000, cpu=1.0)
        gate = self.job("gate", "gate", age=0, cpu=1.0)
        self.q.report(gate, {T("{mini1}"): fit(cpu=9.0)}, self.now + 3)
        reply = self.q.report(later, {T("{mini1}"): fit(cpu=9.0), T("{mini3}"): fit(cpu=9.0)}, self.now + 4)
        self.assertEqual(reply["turn"], [T("{mini3}")])
        self.assertIn("batch jobs yield to gate jobs", reply["deny"][T("{mini1}")]["why"])

    def test_capability_loss_for_the_watcher(self):
        # report sustained capability loss. status.json capability_loss lists
        # each capability a host had and lost, with the time since; it comes from the samples (cr_remote.sample_caps)
        def sample(t, caps):
            self.q.samples[T("{mini3}")] = (t, {"op": "sample", "cores": 10, "caps": caps})
        ok = {"ok": True, "age_s": 5, "error": None}
        sample(self.now, {"tool_docker": ok, "docker_live": ok, "gate_browser": ok})
        self.assertEqual(self.q.status(self.now)["capability_loss"], {})
        sample(self.now + 60, {"tool_docker": {"ok": False, "age_s": 3, "error": "docker: command not found"},
                               "docker_live": {"ok": False, "age_s": 3, "error": "docker info did not answer"},
                               "gate_browser": ok})
        self.q.status(self.now + 60)
        sample(self.now + 660, {"tool_docker": {"ok": False, "age_s": 3, "error": "docker: command not found"},
                                "gate_browser": ok})
        loss = self.q.status(self.now + 660)["capability_loss"][T("{mini3}")]
        self.assertEqual([(r["cap"], r["state"], r["for_s"]) for r in loss],
                         [("docker_live", "failing", 600), ("tool_docker", "failing", 600)])
        self.assertEqual(loss[1]["error"], "docker: command not found")
        self.assertEqual(loss[1]["last_ok"], round(self.now, 1))
        # a capability absent from a fresh list for 30 minutes is missing; one that never was ok is not listed
        sample(self.now + 2700, {"gate_browser": ok, "tool_java": {"ok": False, "age_s": 1, "error": "no java"}})
        loss = {r["cap"]: r for r in self.q.status(self.now + 2700)["capability_loss"][T("{mini3}")]}
        self.assertEqual(loss["tool_docker"]["state"], "failing")
        self.assertNotIn("tool_java", loss)
        # back: Docker answers again, the entries leave
        sample(self.now + 2760, {"tool_docker": ok, "docker_live": ok, "gate_browser": ok})
        self.assertEqual(self.q.status(self.now + 2760)["capability_loss"], {})
        # state survives a restart (capabilities.json)
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            self.q.caps_load(os.path.join(tmp, "caps.json"))
            sample(self.now + 2800, {"tool_docker": ok})
            self.q.status(self.now + 2800)
            self.q.caps_track(self.now + 2800)
            fresh = ciq.Queue(json.loads(json.dumps(self.q.policy)))
            fresh.caps_load(os.path.join(tmp, "caps.json"))
            self.assertTrue(fresh.caps[T("{mini3}")]["tool_docker"]["ok"])

    def test_a_lost_turn_is_not_wait_with_room_and_is_logged(self):
        work = self.job("w1", "work", cpu=1.0)
        self.q.report(work, {T("{laptop}"): fit(cpu=2.0, cores=14)}, self.now)              # turn on the laptop
        self.q.lost(work, T("{laptop}"), "idle 4% (0.6 cores) below need 1.0", self.now + 1)
        self.q.report(work, {T("{laptop}"): fit(cpu=2.0, cores=14)}, self.now + 11)         # 1-11 s: not counted
        room = self.q.status(self.now + 12)["room"]["last_60m"]
        self.assertNotIn("wait_room_s", room)
        self.assertEqual(room[T("lost_{laptop}")], 1)
        lost = [r for r in self.log if r.get("ev") == "lost"]
        self.assertEqual((lost[0]["host"], lost[0]["why"]), (T("{laptop}"), "idle 4% (0.6 cores) below need 1.0"))

    def test_counters_wait_with_room(self):
        # a work job waits 20 s while mini1 has 6 idle cores and refuses by the CPU model: wait with room
        waiter = self.job("w", "work", cpu=3.0)
        self.q.report(waiter, {T("{mini1}"): self.busy(4.0)}, self.now + 10)
        self.q.report(waiter, {T("{mini1}"): self.busy(4.0)}, self.now + 30)
        self.q.report(waiter, {T("{mini1}"): self.busy(9.0)}, self.now + 40)    # 30-40 s: room at 30 (the earlier pass)
        self.q.report(waiter, {T("{mini1}"): self.busy(9.0)}, self.now + 50)    # 40-50 s: no room at 40: not counted
        status = self.q.status(self.now + 51)
        self.assertEqual(status["room"]["last_60m"].get("wait_room_s"), 30.0)
        self.assertEqual(status["room"]["last_60m"].get("wait_room_s_work"), 30.0)
        self.assertEqual(status["room"]["waiting_with_room_now"], 0)


class WholeHostAsk(unittest.TestCase):
    """The whole-host slot is deleted. An older router still asks for a whole host: the queue answers
    clearly and places the job as any other job."""

    job = Core.job

    def setUp(self):
        Core.setUp(self)

    def run_on(self, name, host, lane="work", **extra):
        job = self.job(name, lane, age=0, **extra)
        self.q.take(job, host, self.now)
        return job

    def test_a_hello_that_asks_for_a_whole_host_gets_a_clear_answer_and_runs_as_a_normal_job(self):
        self.run_on("p0", T("{mini2}"), cpu=1.0)
        _, plain_reply = self.q.hello({"id": "plain", "lane": "hotfix", "submitted_at": self.now, "cpu": 1.0}, self.now)
        self.assertNotIn("note", plain_reply)
        for lane in ("hotfix", "revert", "gate", "batch", "work"):
            timing, reply = self.q.hello({"id": "t-" + lane, "lane": lane, "submitted_at": self.now, "cpu": 1.0,
                                          "whole": True, "timing": True}, self.now)
            self.assertTrue(reply["ok"], lane)
            self.assertEqual(reply.get("note"), "whole-host slot removed; job runs as a normal job", lane)
            self.assertEqual((timing.id, timing.lane), ("t-" + lane, lane))
            reply = self.q.report(timing, {T("{mini2}"): fit(cpu=1.0)}, self.now + 1)
            self.assertEqual((reply["turn"], reply["deny"]), ([T("{mini2}")], {}), lane)    # it shares a busy host
            self.assertTrue(self.q.take_turn(timing, T("{mini2}"), self.now + 1), lane)
            other = self.job("o-" + lane, "work", age=0, cpu=1.0)
            self.assertEqual(self.q.report(other, {T("{mini2}"): fit(cpu=2.0)}, self.now + 2)["turn"], [T("{mini2}")], lane)
            self.q.take(other, T("{mini2}"), self.now + 2)
        submits = [row for row in self.log if row["ev"] == "submit" and row["job"].startswith("t-")]
        self.assertEqual([("whole" in row, "timing" in row) for row in submits], [(False, False)] * 5)

    def test_client_notes_once_and_omits_whole_when_an_older_router_sets_timing_sensitive(self):
        import contextlib
        import io
        import ciq_client
        err = io.StringIO()
        with mock.patch.dict(ciq_client._S, since={}), contextlib.redirect_stderr(err):
            first = ciq_client._info({"job": "old-ts", "peak": {"timing_sensitive": True, "cpus": 4}, "cmd": "x"},
                                     "compute", None, False, False, 1000.0, [2], {})
            second = ciq_client._info({"job": "old-ts", "peak": {"timing_sensitive": True, "cpus": 4}, "cmd": "x"},
                                      "compute", None, False, False, 1000.0, [2], {})
        self.assertNotIn("whole", first)
        self.assertNotIn("timing", first)
        self.assertEqual(first, second)
        self.assertEqual(err.getvalue().splitlines(), ["[ciq] " + ciq_client.WHOLE_HOST_NOTE])

    def test_running_jobs_and_room_counters_survive_a_restart(self):
        import tempfile
        self.q.policy.update(sampler=True, minis=[T("{mini3}")])
        self.run_on("r1", T("{mini3}"), "hotfix", cpu=2.0, pid=4242)
        self.run_on("m1", T("{laptop}"), cpu=1.0)
        self.q.room_add(self.now, "wait_room_s", 120.0)
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "state.json")
            self.q.state_dump(path, self.now + 1)
            fresh = ciq.Queue(json.loads(json.dumps(self.q.policy)), log=self.log.append)
            self.assertEqual(fresh.state_load(path, self.now + 2), 1)
        self.assertEqual([j.id for j in fresh.running_on(T("{mini3}"))], ["r1"])
        self.assertEqual(fresh.running_on(T("{laptop}")), [])                      # unsampled: not restored
        self.assertEqual(fresh.status(self.now + 3)["room"]["last_60m"]["wait_room_s"], 120.0)
        fresh.samples[T("{mini3}")] = (self.now + 20, {"cores": 10, "jobs": [{"id": "r1"}]})
        fresh.expire(self.now + 20)
        self.assertIn("r1", fresh.jobs)
        fresh.samples[T("{mini3}")] = (self.now + 40, {"cores": 10, "jobs": []})                       # r1 has ended
        fresh.expire(self.now + 40)
        self.assertIn("r1", fresh.jobs)                                        # not before gone_after_s
        fresh.samples[T("{mini3}")] = (self.now + 60, {"cores": 10, "jobs": []})
        fresh.expire(self.now + 60)
        self.assertNotIn("r1", fresh.jobs)
        self.assertTrue(any(r.get("ev") == "end" and r.get("restored") for r in self.log))
        # a client of a restored job that says hello again replaces it (no "#n" id)
        again = ciq.Queue(json.loads(json.dumps(self.q.policy)))
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "state.json")
            self.q.state_saved = 0
            self.q.state_dump(path, self.now + 70)
            again.state_load(path, self.now + 71)
        job, _ = again.hello({"id": "r1", "pid": 4242, "lane": "work", "submitted_at": self.now}, self.now + 72)
        self.assertEqual(job.id, "r1")
        self.assertIsNone(job.restored)

class OneTurnPerHost(unittest.TestCase):
    """Issue one turn per host to avoid competing for its last free slot."""

    job = Core.job

    def setUp(self):
        Core.setUp(self)

    def test_a_second_job_waits_until_the_first_turn_is_taken_or_lost(self):
        a = self.job("a", "work", age=10, cpu=2.0)                          # b is earlier: a reports first
        b = self.job("b", "work", age=20, cpu=2.0)
        self.assertEqual(self.q.report(a, {T("{mini3}"): fit()}, self.now)["turn"], [T("{mini3}")])
        reply = self.q.report(b, {T("{mini3}"): fit(), T("{mini2}"): fit()}, self.now + 1)
        self.assertEqual(reply["turn"], [T("{mini2}")])                            # another host still gives a turn
        self.assertEqual(reply["deny"][T("{mini3}")]["kind"], "turn")
        self.assertIn("given to a", reply["deny"][T("{mini3}")]["why"])
        self.assertEqual(reply["poke"], ["a"])
        self.q.take(a, T("{mini3}"), self.now + 2)
        self.assertEqual(self.q.report(b, {T("{mini3}"): fit()}, self.now + 3)["turn"], [T("{mini3}")])
        c = self.job("c", "work", age=100, cpu=2.0)                          # even an earlier job waits
        self.assertEqual(self.q.report(c, {T("{mini3}"): fit()}, self.now + 4)["deny"][T("{mini3}")]["kind"], "turn")
        self.q.lost(b, T("{mini3}"), "accounted CPU 9 + pending 2 + reservation 2 = 13 > target 10", self.now + 5)
        self.assertEqual(self.q.report(c, {T("{mini3}"): fit()}, self.now + 6)["turn"], [T("{mini3}")])
        self.assertEqual(self.q.counts.get("order_breaks", 0), 0)

    def test_an_old_turn_does_not_hold_the_host_and_no_switch_turns_the_rule_off(self):
        a = self.job("a", "work", age=10, cpu=2.0)
        b = self.job("b", "work", age=20, cpu=2.0)
        self.q.report(a, {T("{mini3}"): fit()}, self.now)
        self.assertEqual(self.q.report(b, {T("{mini3}"): fit()}, self.now + 31)["turn"], [T("{mini3}")])   # grant_s 30
        self.setUp()
        self.q.policy["turns"] = {"one_per_host": False}
        a = self.job("a", "work", age=10, cpu=2.0)
        b = self.job("b", "work", age=20, cpu=2.0)
        self.q.report(a, {T("{mini3}"): fit()}, self.now)
        self.assertEqual(self.q.report(b, {T("{mini3}"): fit()}, self.now + 1)["turn"], [])


class CloseHost(unittest.TestCase):
    """`ciq close HOST --reason T [--for M]` / `ciq open HOST`: no new start on a host
    for any caller or lane (fseventsd and Docker VM restarts need a host with no queue job); running jobs untouched."""

    job = Core.job

    def setUp(self):
        Core.setUp(self)
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "closed.json")
        self.saved = ciq.CLOSED
        ciq.CLOSED = self.path

    def tearDown(self):
        ciq.CLOSED = self.saved
        self.tmp.cleanup()

    def test_close_and_open_by_the_cli_and_the_service_reads_it(self):
        import io
        from contextlib import redirect_stdout
        running = self.job("running", "work", cpu=1.0)
        self.q.report(running, {T("{mini2}"): fit()}, self.now)
        self.q.take(running, T("{mini2}"), self.now)
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(ciq.close_command(["close", T("{mini2}"), "--reason", "fseventsd restart", "--for", "45"]), 0)
        self.assertIn(T("closed {mini2} for new starts until"), out.getvalue())
        now = time.time()
        self.q.closed_load(self.path, now)
        self.assertTrue(self.q.is_closed(T("{mini2}"), now))
        for lane in ("gate", "hotfix", "work", "batch"):
            job = self.job("j-" + lane, lane, cpu=1.0, pin=T("{mini2}") if lane == "gate" else None)
            reply = self.q.report(job, {T("{mini2}"): fit(), T("{mini3}"): fit()}, now + 1)
            self.assertNotIn(T("{mini2}"), reply["turn"], lane)
            self.assertEqual(reply["deny"][T("{mini2}")]["kind"], "closed")
            self.assertIn("fseventsd restart", reply["deny"][T("{mini2}")]["why"])
        status = self.q.status(now + 2)["closed"][T("{mini2}")]
        self.assertEqual((status["reason"], status["running_queue_jobs"]), ("fseventsd restart", 1))
        self.assertEqual(self.q.jobs["running"].state, "running")              # running jobs are not touched
        with redirect_stdout(io.StringIO()):
            self.assertEqual(ciq.close_command(["open", T("{mini2}")]), 0)
        os.utime(self.path, ns=(time.time_ns() + 10 ** 9, time.time_ns() + 10 ** 9))
        self.q.closed_load(self.path, now + 3)
        self.assertFalse(self.q.is_closed(T("{mini2}"), now + 3))
        self.assertEqual([r["ev"] for r in self.log if r.get("ev") in ("close", "open")], ["close", "open"])
        hot = self.q.jobs["j-hotfix"]
        self.assertIn(T("{mini2}"), self.q.report(hot, {T("{mini2}"): fit()}, now + 4)["turn"])     # open again

    def test_two_overlapping_closes_preserve_both_holds(self):
        first, second = T("{mini2}"), T("{mini3}")
        write = ciq.ciq_move.write_json
        other = None

        def overlap(*args, **kwargs):
            nonlocal other
            other = subprocess.Popen([sys.executable, "-B", ciq.__file__, "close", second, "--reason", "maintenance"],
                                     env=dict(os.environ, CIQ_DIR=self.tmp.name))
            try:
                other.wait(timeout=1)
            except subprocess.TimeoutExpired:
                pass  # The second close can finish once this writer releases the map.
            write(*args, **kwargs)

        with mock.patch.object(ciq.ciq_move, "write_json", overlap):
            self.assertEqual(ciq.close_command(["close", first, "--reason", "restart"]), 0)
        self.assertEqual(other.wait(timeout=10), 0)
        now = time.time()
        self.q.closed_load(self.path, now)
        self.assertEqual({host: row["reason"] for host, row in self.q.closed_status(now).items()},
                         {first: "restart", second: "maintenance"})

    def test_a_close_ends_by_itself(self):
        self.q.closed = {T("{mini3}"): {"reason": "docker restart", "since": self.now, "until": self.now + 1800}}
        job = self.job("j", "work", cpu=1.0)
        self.assertEqual(self.q.report(job, {T("{mini3}"): fit()}, self.now + 10)["deny"][T("{mini3}")]["kind"], "closed")
        self.q.closed_load(self.path, self.now + 1801)
        self.assertEqual(self.q.report(job, {T("{mini3}"): fit()}, self.now + 1801)["turn"], [T("{mini3}")])
        self.assertEqual(self.q.closed_status(self.now + 1801), {})

    def test_bad_words_are_refused(self):
        import io
        from contextlib import redirect_stderr
        with redirect_stderr(io.StringIO()):
            self.assertEqual(ciq.close_command(["close", T("{mini2}")]), 2)                 # no reason
            self.assertEqual(ciq.close_command(["close", T("{mini2}"), "--reason", "x", "--for", "0"]), 2)
            self.assertEqual(ciq.close_command(["close"]), 2)


class HostWatch(unittest.TestCase):
    def test_fseventsd_warns_at_3_gb(self):
        q = ciq.Queue(log=lambda r: None)
        q.samples = {T("{mini3}"): (1000.0, {"fseventsd_gb": 11.0}), T("{mini2}"): (1000.0, {"fseventsd_gb": 0.4}),
                     T("{mini1}"): (500.0, {"fseventsd_gb": 9.0})}
        self.assertEqual(q.status(1010.0)["host_watch"], {T("{mini3}"): {"fseventsd_gb": 11.0, "warn": True},
                                                          T("{mini2}"): {"fseventsd_gb": 0.4, "warn": False}})


class LateAnswers(unittest.TestCase):
    """a pass with no answer in time is named for what it is (client), and counted in
    status.json `late_answers` (server), with the server's own slow answers and event-loop lag."""

    def test_client_names_a_pass_with_no_answer_and_waits_longer_for_the_next(self):
        import socket as socketlib
        folder = tempfile.mkdtemp(prefix="ciq-late-"); self.addCleanup(shutil.rmtree, folder, True)
        path = os.path.join(folder, "ciq.sock")
        # a queue that never answers: the one connection waits in the backlog (no accept thread to die on macOS)
        mute = socketlib.socket(socketlib.AF_UNIX, socketlib.SOCK_STREAM)
        self.addCleanup(mute.close)
        mute.bind(path)
        mute.listen(4)
        code = (T("import sys,time,json\nsys.path.insert(0,%r)\nimport ciq_client as c\n"
                "r=c.report({{'job':'j1','cmd':'x'}},'compute',None,False,False,time.time(),[1],[(0.7,'{mini2}')],{{}},{{}},[],{{}})\n"
                "m1=dict(c.last_miss())\n"
                "r2=c.report({{'job':'j1','cmd':'x'}},'compute',None,False,False,time.time(),[1],[(0.7,'{mini2}')],{{}},{{}},[],{{}})\n"
                "print(json.dumps([r,m1,r2,c.last_miss(),c._S['missed']]))\n") % HERE)
        # CIQ_REPLY_COLD_S=0: start at the floor of 2 s (a client that learned nothing starts at 10 s)
        out = subprocess.run([sys.executable, "-c", code], env=dict(os.environ, CIQ_DIR=folder, CIQ_REPLY_COLD_S="0"),
                             capture_output=True, text=True, timeout=30)
        r, first, r2, second, missed = json.loads(out.stdout)
        self.assertIsNone(r)
        self.assertEqual(first["why"], "no answer in 2s")
        self.assertGreaterEqual(first["s"], 1.9)
        self.assertIsNone(r2)
        # the connection stays for the late answer; the next pass waits two times as long (no 30 s
        # without a connection); the count has one key whatever the limit was
        self.assertEqual(second["why"], "no answer in 4s")
        self.assertEqual(missed, {"no answer": 2})

    def test_queue_counts_missed_passes_per_caller_and_slow_answers(self):
        q = ciq.Queue(log=lambda r: None)
        q.late_missed(T("{altbox_host}"), {"no answer in 2s": 1, "reconnect wait": 3}, 1000.0)
        q.late_missed(T("{altbox_host}"), {"no answer in 2s": 1}, 2000.0)
        q.late_missed(T("owners-{Laptop_brand}-Pro"), "junk", 2000.0)
        q.late_slow("pass", 0.2, 2000.0)
        q.late_slow("pass", 2.5, 2000.0)
        q.late_lag(1.4)
        late = q.status(4700.0)["late_answers"]
        self.assertEqual(late["reply_timeout_s"], 2.0)
        self.assertEqual(late["callers"], {T("{altbox_host}"): {"passes": 5, "by_why": {"no answer in 2s": 2, "reconnect wait": 3},
                                                              "last_hour": 1, "last_ago_s": 2700}})
        self.assertEqual((late["slow_ops"]["pass"]["over_05s"], late["slow_ops"]["pass"]["over_2s"]), (1, 1))
        self.assertEqual(late["loop_lag"], {"max_s": 1.4, "over_1s": 1, "over_2s": 0})


class StatusStdout(unittest.TestCase):
    """`ciq status` stdout keeps its old lines; the room line goes to stderr."""

    def test_room_line_is_on_stderr(self):
        import io
        from contextlib import redirect_stderr, redirect_stdout
        q = ciq.Queue(log=lambda r: None)
        status = q.status(1000.0)
        status["hosts"] = {T("{mini3}"): {"cpu_busy": 5, "cores": 10, "mem_free_pct": 50, "running": 1, "age": 1}}
        status["room"]["last_60m"] = {"wait_room_s": 2}
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            ciq.print_status(status)
        self.assertNotIn("HELD", out.getvalue())
        self.assertNotIn("last 60 min", out.getvalue())
        self.assertIn("wait with room 2s", err.getvalue())


class OverflowTrace(unittest.TestCase):
    """The queue records each overflow decision and its inputs; it changes no reply."""

    def setUp(self):
        self.log = []
        self.rows = []
        self.q = ciq.Queue(log=self.log.append)
        self.q.trace = self.rows.append
        self.q.policy["mode"] = "order"
        self.now = 1000000.0
        install_provider(self.q, self.now, sample=(provider_fixture.A, 15, self.now))

    def job(self, name, lane="work", age=0.0, q=None, **extra):
        q = q or self.q
        info = dict({"id": name, "lane": lane, "submitted_at": self.now - age, "overflow_capable": [P],
                     "shape": "o__r|t"}, **extra)
        return q.hello(info, self.now)[0]

    def decisions(self):
        return [row for row in self.log if row["ev"] == "overflow_decision"]

    def test_one_row_per_change_of_the_decision_not_per_pass(self):
        job = self.job("w")
        full = {T("{mini2}"): no(), T("{mini3}"): no("mem")}
        for step in range(5):
            self.q.report(job, full, self.now + step)            # not late for its lane yet (target 10 s)
        reply = self.q.report(job, full, self.now + 10)
        self.assertTrue(reply["overflow_go"], reply["overflow_why"])
        rows = self.decisions()
        self.assertEqual([(row["go"], row["why_class"]) for row in rows],
                         [(False, "not late for its lane yet"), (True, "late by Ns and no mini gives a turn")])
        self.assertEqual(rows[-1]["provider"], P)
        self.assertEqual(rows[-1]["funding"], "acme-included")
        self.assertEqual(rows[0]["facets"], {"eligible": True, "limit": None, "due_in_s": 10.0, "at_line": True})
        self.assertEqual(rows[0]["lane"], "work")
        self.assertEqual(len(rows[0]["inputs"]), 16)

    def test_pass_rows_hold_the_inputs_and_the_policy_once(self):
        job = self.job("w")
        full = {T("{mini2}"): no(), T("{mini3}"): no("mem")}
        for step in range(3):
            self.q.report(job, full, self.now + step)
        self.q.report(job, full, self.now + 10)
        self.assertEqual([row["ev"] for row in self.rows], ["overflow_policy", "overflow_pass", "overflow_pass"])
        policy, first, last = self.rows
        self.assertEqual(policy["policy"]["overflow_providers"]["order"], [P])
        self.assertEqual(policy["policy"]["overflow_plugins"][P]["funding"], provider_fixture.FUNDING)
        self.assertEqual(first["facts"]["policy"], policy["digest"])
        self.assertEqual(first["facts"]["hosts"], {T("{mini2}"): "cpu", T("{mini3}"): "mem"})
        self.assertEqual(first["facts"]["included"], [provider_fixture.A, 15, self.now])
        self.assertEqual(first["facts"]["capable"], [P])
        self.assertEqual(first["out"]["go"], False)
        self.assertEqual(last["out"]["go"], True)
        self.assertEqual(last["inputs"], first["inputs"])           # the same inputs; only the time made it late
        self.assertEqual([row["inputs"] for row in self.decisions()], [first["inputs"], last["inputs"]])
        self.q.policy["overflow_providers"]["providers"][P]["label"] = "Lease one"
        self.q.report(job, full, self.now + 11)
        self.assertEqual([row["ev"] for row in self.rows[-2:]], ["overflow_policy", "overflow_pass"])

    def test_every_lane_gets_a_row(self):
        for lane in ("hotfix", "revert", "work", "gate", "release", "batch"):
            self.q.report(self.job("j-" + lane, lane), {T("{mini2}"): no()}, self.now)
        self.assertEqual(sorted(row["lane"] for row in self.decisions()),
                         sorted(["hotfix", "revert", "work", "gate", "release", "batch"]))

    def test_replies_are_the_same_with_the_trace_off(self):
        other = ciq.Queue(log=lambda row: None)
        other.policy = json.loads(json.dumps(self.q.policy))
        other.policy["overflow_trace"] = {"enabled": False}
        other.plugins, other.windows = self.q.plugins, dict(self.q.windows)
        cases = [{T("{mini2}"): no(), T("{mini3}"): no("mem")}, {T("{mini2}"): fit()}, {T("{mini2}"): no("policy")}, {T("{mini2}"): no("down")}, {}]
        for queue in (self.q, other):
            replies = []
            for index, hosts in enumerate(cases):
                for lane in ("work", "gate", "batch"):
                    job = self.job("%s-%d" % (lane, index), lane, q=queue, age=index * 100)
                    replies.append(queue.report(job, hosts, self.now + 5))
                    replies.append(queue.report(job, hosts, self.now + 400))
            if queue is self.q:
                first = replies
        self.assertEqual(first, replies)
        self.assertTrue(self.decisions())
        self.assertFalse([row for row in self.log if row["ev"] == "overflow_trace_error"])

    def test_off_by_the_policy_key(self):
        self.q.policy["overflow_trace"] = {"enabled": False}
        self.q.report(self.job("w"), {T("{mini2}"): no()}, self.now)
        self.assertEqual((self.decisions(), self.rows), ([], []))
        self.q.policy["overflow_trace"] = {"enabled": True, "log": True, "passes": False}
        self.q.report(self.job("w2"), {T("{mini2}"): no()}, self.now)
        self.assertEqual((len(self.decisions()), self.rows), (1, []))

    def test_a_dry_job_writes_nothing(self):
        self.q.report(self.job("d", dry=True), {T("{mini2}"): no()}, self.now)
        self.assertEqual((self.decisions(), self.rows), ([], []))

    def test_a_trace_error_never_stops_a_pass(self):
        def broken(record):
            raise RuntimeError("disk")
        self.q.trace = broken
        reply = self.q.report(self.job("w", age=20), {T("{mini2}"): no()}, self.now)
        self.assertTrue(reply["overflow_go"])
        self.assertEqual([row["ev"] for row in self.log if row["ev"].startswith("overflow_trace")], ["overflow_trace_error"])

    def test_the_pass_file_keeps_two_capped_parts(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "passes.jsonl")
            server = mock.Mock()
            server.queue = self.q
            self.q.policy["overflow_trace"] = dict(self.q.policy["overflow_trace"], passes_max_mb=0.004)   # 2 KiB a part
            for index in range(40):
                ciq.Server.write_trace(server, {"t": index, "ev": "overflow_pass", "pad": "x" * 100}, path)
            self.assertLessEqual(os.path.getsize(path), 2200)
            self.assertTrue(os.path.exists(path + ".1"))
            with open(path) as stream:
                rows = [json.loads(line) for line in stream]
            self.assertEqual(rows[0]["ev"], "overflow_policy")
            self.assertEqual(rows[-1]["t"], 39)
            self.assertEqual(oct(os.stat(path).st_mode & 0o777), "0o600")


class DiskWindows(unittest.TestCase):
    def test_older_runner_without_the_sampler_hooks_runs_directly(self):
        with mock.patch.object(ciq.sampler.sys, "platform", "darwin"), \
             mock.patch.object(ciq.sampler.sys, "path", []), \
             mock.patch.object(ciq.sampler.sys, "argv", ["-c", "/remote/bin/cr_remote.py", "sample"]), \
             mock.patch.object(ciq.sampler.runpy, "run_path", return_value={}), \
             mock.patch.object(ciq.sampler.os, "execv", side_effect=SystemExit) as run:
            with self.assertRaises(SystemExit):
                ciq.sampler.run_sampler(T("{mini3}"))
        run.assert_called_once_with(sys.executable, [sys.executable, "/remote/bin/cr_remote.py", "sample"])

    def test_physical_store_and_driver_identity(self):
        self.assertEqual(ciq.sampler.physical_disk("   Part of Whole: disk5\n   APFS Physical Store: disk4s2"), "disk4")
        self.assertIsNone(ciq.sampler.physical_disk("   Part of Whole: disk5\n   File System Personality: APFS"))
        self.assertEqual(ciq.sampler.physical_disk("   Part of Whole: disk9\n   Type (Bundle): ExFAT"), "disk9")
        rows = ciq.sampler.io_counters('''+-o Device <class BridgeBlockStorageDriver, id 0xabc, registered>
  | {
  |   "Statistics" = {"Total Time (Read)"=75000,"Operations (Read)"=50,"Bytes (Write)"=900}
  | }
  +-o Media <class IOMedia, id 0xdef, registered>
      "BSD Name" = "disk4"
+-o Device <class OtherBlockStorageDriver, id 0x123, registered>
  | {
  |   "Statistics" = {"Operations (Read)"=4}
  | }
  +-o Media <class IOMedia, id 0x345, registered>
      "BSD Name" = "disk8"
''')
        self.assertEqual(rows, {"disk4": ciq.sampler.DeviceCounters("disk4", "0xabc", {"read": (50, 75000)}),
                                "disk8": ciq.sampler.DeviceCounters("disk8", "0x123", {})})

    def test_apfs_mounts_map_to_the_internal_driver(self):
        # Relevant lines from mount and diskutil info on an Apple Silicon Mac.
        root_mount = '/dev/disk3s3s1 on / (apfs, sealed, local, read-only, journaled)'
        data_mount = '/dev/disk3s1 on /System/Volumes/Data (apfs, local, journaled, nobrowse, protect, root data)'
        info = {
            "/dev/disk3s3s1": """
   Device Identifier:         disk3s3s1
   Device Node:               /dev/disk3s3s1
   Mounted:                   Yes
   Mount Point:               /
   APFS Container:            disk3
   APFS Physical Store:       disk0s2
""",
            "/dev/disk3s1": """
   Device Identifier:         disk3s1
   Device Node:               /dev/disk3s1
   Mounted:                   Yes
   Mount Point:               /System/Volumes/Data
   APFS Container:            disk3
   APFS Physical Store:       disk0s2
""",
        }
        mounts = {"internal": ciq.sampler.MOUNTS["internal"], "civol": ciq.sampler.MOUNTS["civol"]}
        for mount_output, device in ((root_mount + "\n" + data_mount, "/dev/disk3s1"),
                                     (root_mount, "/dev/disk3s3s1")):
            with self.subTest(device=device):
                command = mock.Mock(side_effect=[mount_output, info[device]])
                self.assertEqual(ciq.sampler.mounted_disks(mounts, command), {"internal": "disk0"})
                self.assertEqual(command.call_args_list, [mock.call("/sbin/mount"),
                                                         mock.call("/usr/sbin/diskutil", "info", device)])

    def test_ordinary_frames_reuse_ps_until_job_change_or_deadline(self):
        module = mock.Mock()
        rows = {1: (0, 1, 0, 0)}
        parse = mock.Mock(side_effect=[rows.copy(), rows.copy(), rows.copy()])
        jobs = [{"job": "job", "pid": 1}]
        running_jobs = mock.Mock(side_effect=[[], [], jobs, jobs, jobs])
        identify = mock.Mock(side_effect=[({}, set()), ({"job": {1}}, set()), ({"job": {1}}, set())])
        probe = ciq.sampler.ProcessSnapshot(module, running_jobs, identify, parse)
        ps = list(probe.PS)
        module.run.side_effect = [mock.Mock(stdout=label) for label in ("first", "second", "third")]
        with mock.patch.object(ciq.sampler.time, "monotonic", side_effect=[0, 2, 4, 17, 19]):
            for _ in range(5):
                active = probe.jobs(prune=False)
                processes = probe.parse(probe.run(ps).stdout)
                members, _ = probe.members(processes, active, "/runner")
                self.assertEqual(set(members), {job["job"] for job in active})
        self.assertEqual(module.run.call_count, 3)
        self.assertEqual(parse.call_args_list, [mock.call("first"), mock.call("second"), mock.call("third")])
        self.assertEqual(identify.call_count, 3)

    def test_ps_probe_error_expires_the_previous_snapshot(self):
        module = mock.Mock()
        module.run.side_effect = [mock.Mock(stdout="first"), OSError("ps failed"), mock.Mock(stdout="second")]
        probe = ciq.sampler.ProcessSnapshot(module, mock.Mock(), mock.Mock(), mock.Mock())
        with mock.patch.object(ciq.sampler.time, "monotonic", side_effect=[1, 16, 18]):
            self.assertEqual(probe.run(list(probe.PS)).stdout, "first")
            with self.assertRaisesRegex(OSError, "ps failed"):
                probe.run(list(probe.PS))
            self.assertIsNone(probe.at)
            self.assertEqual(probe.run(list(probe.PS)).stdout, "second")

    def test_disk_busy_uses_both_time_deltas_and_actual_interval(self):
        sampler = ciq.sampler
        for read_ns, write_ns, expected in (
                (1_500_000_000, 6_250_000_000, 50.0),
                (9_000_000_000, 9_000_000_000, 100.0),
                (0, 0, 0.0),
                (0, None, None)):
            with self.subTest(read_ns=read_ns, write_ns=write_ns):
                host = T("{mini1}")
                windows = sampler.Windows(host, 16_384)
                for i in range(5):
                    counters = {"read": (i, read_ns * i)}
                    if write_ns is not None:
                        counters["write"] = (i, write_ns * i)
                    at = i * 15.5
                    row = windows.update(sampler.Sample(at, {
                        "internal": sampler.DeviceCounters("disk0", "id", counters),
                    }, None), time_origin + at)
                    if i < 4:
                        self.assertIsNone(row["devices"]["internal"]["busy_pct"])
                self.assertEqual(row["devices"]["internal"]["busy_pct"], expected)
                stale = sampler.disk_status(host, row, time_origin + at + 31)
                self.assertIsNone(stale["devices"]["internal"]["busy_pct"])

    def test_two_nonoverlapping_windows_at_the_threshold(self):
        windows = ciq.sampler.Windows(T("{mini3}"), 16_384)
        for i in range(9):
            at = i * 15
            devices = {"civol": ciq.sampler.DeviceCounters("disk4", "id", {
                "read": (25 * i, 125_000_000 * i),
                "write": (25 * i, 42_300_000 * i)})}
            row = windows.update(ciq.sampler.Sample(at, devices, i * 960), time_origin + at)
            if i == 4 or i == 7:
                self.assertEqual(row["devices"]["civol"]["read"]["state"], "busy")
        self.assertEqual(row["swapin_mib_s"], 1)
        self.assertEqual(row["devices"]["civol"]["read"]["ops"], 100)
        self.assertEqual(row["devices"]["civol"]["read"]["state"], "waiting")
        self.assertEqual(row["devices"]["civol"]["write"]["state"], "busy")
        self.assertEqual(row["devices"]["internal"]["read"]["state"], ciq.sampler.NO_DATA)

    def test_sparse_and_idle_are_independent_of_latency_and_swap(self):
        windows = ciq.sampler.Windows(T("{mini1}"), 16_384)
        for i in range(5):
            devices = {"internal": ciq.sampler.DeviceCounters("disk0", "id", {
                "read": (24 * i, 240_000_000 * i), "write": (0, 0)})}
            row = windows.update(ciq.sampler.Sample(i * 15, devices, 0), time_origin + i * 15)
        self.assertEqual(row["devices"]["internal"]["read"]["state"], ciq.sampler.NO_DATA)
        self.assertEqual(row["devices"]["internal"]["read"]["mean_ms"], 10)
        self.assertEqual(row["devices"]["internal"]["write"]["state"], "idle")
        self.assertEqual(row["swapin_mib_s"], 0)

    def test_old_sparse_window_cannot_confirm_waiting(self):
        windows = ciq.sampler.Windows(T("{laptop}"), 16_384)
        for i, ops in enumerate((0, 24, 48, 72, 96, 121, 146, 171, 196)):
            devices = {"internal": ciq.sampler.DeviceCounters("disk0", "id", {"read": (ops, ops * 6_000_000)})}
            row = windows.update(ciq.sampler.Sample(i * 15, devices, 0), time_origin + i * 15)
        self.assertEqual(row["devices"]["internal"]["read"]["state"], "busy")

    def test_any_gap_device_replacement_or_counter_reset_invalidates_its_window(self):
        for defect in ("gap", "replacement", "reset", "missing"):
            with self.subTest(defect=defect):
                windows = ciq.sampler.Windows(T("{mini2}"), 16_384)
                for i in range(5):
                    at = i * 15 + (5 if i >= 2 and defect == "gap" else 0)
                    entry = "replacement" if i >= 2 and defect == "replacement" else "id"
                    ops = 1 if i == 2 and defect == "reset" else i * 25
                    devices = {"internal": ciq.sampler.DeviceCounters("disk0", entry, {
                        "read": (ops, i * 100_000_000), "write": (i, i * 100_000_000)})}
                    if i == 2 and defect == "missing":
                        devices = {}
                    row = windows.update(ciq.sampler.Sample(at, devices, 0), time_origin + at)
                self.assertEqual(row["devices"]["internal"]["read"]["state"], ciq.sampler.NO_DATA)
                self.assertIsNone(row["devices"]["internal"]["read"]["mean_ms"])
                self.assertIsNone(row["devices"]["internal"]["busy_pct"])

    def test_pressure_owner_uses_fresh_watcher_and_falls_back_when_unhealthy(self):
        sampler, maintenance, active = ciq.sampler, mock.Mock(), mock.Mock(return_value=True)
        with tempfile.TemporaryDirectory() as base:
            folder = os.path.join(base, "tmp")
            os.mkdir(folder)
            path = os.path.join(folder, "pressure-watch.json")
            bundle = os.path.join(base, "runners", "a" * 64)
            with open(os.path.join(folder, "pressure-watch-target"), "w") as stream:
                stream.write(bundle)
            receipt = {"at": 100, "runner": "a0b8feed0bf1", "free_gb": 0, "disk_slow": None}
            bundled = dict(receipt, runner="67f144db5eb6", bundle=bundle, pid=63877, free_gb=48.646930432)

            def save(value):
                with open(path, "w") as stream:
                    json.dump(value, stream)

            runner = {"BASE": base, "RUNNER_VERSION": receipt["runner"], "pressure_watch_active": active,
                      "maybe_storage_pressure": maintenance}
            sampler.prefer_pressure_watcher(runner)
            check = runner["maybe_storage_pressure"]
            prior_child = mock.Mock()
            prior_child.poll.side_effect = [None, 0]
            state = {"pressure_child": prior_child, "disk": 9}
            jobs = [{"job": "one"}]
            def assert_fallback():
                maintenance.reset_mock()
                check(state, jobs)
                self.assertEqual(state["ciq_pressure_owner"], "sampler")
                maintenance.assert_called_once_with(state, jobs)

            with mock.patch.object(sampler.time, "time", return_value=110):
                save(receipt)
                check(state, jobs)
                self.assertEqual(state["ciq_pressure_owner"], "watcher")
                self.assertIs(state["pressure_child"], prior_child)
                save(bundled)
                check(state, jobs)
                self.assertEqual(state["ciq_pressure_owner"], "watcher")
                self.assertNotIn("pressure_child", state)
                maintenance.assert_not_called()
                for changes in ({"at": 79}, {"at": 111}, {"at": 10**400}, {"runner": "old"},
                                {"disk_slow": "stat timeout"}, {"free_gb": None}):
                    with self.subTest(changes=changes):
                        save(dict(receipt, **changes))
                        assert_fallback()
                save(dict(bundled, bundle=bundle + "-superseded"))
                assert_fallback()
                active.return_value = False
                save(bundled)
                assert_fallback()
                with open(path, "w") as stream:
                    stream.write("[" * 2000)
                assert_fallback()

    def test_wrapper_exposes_maintenance_owner_and_preserves_storage_fields(self):
        def host_sample(counters, state):
            state["ciq_pressure_owner"] = "watcher"
            return {"disk_free_gb": 12, "disk_slow": None, "storage_budget": {"complete": True}}

        def cmd_sample():
            frames.append(cmd_sample.__globals__["host_sample"](None, {}))

        frames = []
        runner = {"host_sample": host_sample, "cmd_sample": cmd_sample}
        with mock.patch.dict(cmd_sample.__globals__, {"host_sample": host_sample}), \
             mock.patch.object(ciq.sampler.sys, "platform", "darwin"), \
             mock.patch.object(ciq.sampler.sys, "path", []), \
             mock.patch.object(ciq.sampler.sys, "argv", ["-c", "/remote/bin/cr_remote.py", "sample"]), \
             mock.patch.object(ciq.sampler.runpy, "run_path", return_value=runner), \
             mock.patch.object(ciq.sampler.threading, "Thread"):
            ciq.sampler.run_sampler(T("{mini1}"), 15)
        self.assertEqual(frames, [{"disk_free_gb": 12, "disk_slow": None, "storage_budget": {"complete": True},
                                   "storage_pressure_owner": "watcher"}])

    def test_wrapper_uses_fresh_cpu_when_ps_is_reused(self):
        snapshot = mock.Mock(at=None)

        def host_sample(counters, state):
            snapshot.at = 100
            return {"cpu_busy": 10, "cpu_ps": 10, "cpu_now": 2}

        def cmd_sample():
            sample = cmd_sample.__globals__["host_sample"]
            frames.extend([sample(None, {}), sample(None, {})])

        frames = []
        runner = {"host_sample": host_sample, "cmd_sample": cmd_sample}
        with mock.patch.dict(cmd_sample.__globals__, {"host_sample": host_sample}), \
             mock.patch.object(ciq.sampler.sys, "platform", "darwin"), \
             mock.patch.object(ciq.sampler.sys, "path", []), \
             mock.patch.object(ciq.sampler.sys, "argv", ["-c", "/remote/bin/cr_remote.py", "sample"]), \
             mock.patch.object(ciq.sampler.runpy, "run_path", return_value=runner), \
             mock.patch.object(ciq.sampler, "share_process_snapshot", return_value=snapshot), \
             mock.patch.object(ciq.sampler.threading, "Thread"):
            ciq.sampler.run_sampler(T("{mini3}"))
        self.assertEqual(frames, [
            {"cpu_busy": 10, "cpu_ps": 10, "cpu_now": 2, "process_sample_at": 100},
            {"cpu_busy": 2, "cpu_ps": 10, "cpu_now": 2, "process_sample_at": 100},
        ])

    def test_lightweight_wrapper_reports_host_counters_without_full_probes(self):
        frames = []
        counters = mock.Mock()
        counters.cpu_ticks.return_value = [110, 30, 450, 0]
        counters.swapouts.return_value = 77
        counters.sysctl.side_effect = {"kern.memorystatus_level": 25,
                                       "kern.memorystatus_vm_pressure_level": 2,
                                       "hw.memsize": 32 * 2**30}.__getitem__
        state = {"ticks": [100, 20, 400, 0], "swapouts": 67, "at": 30}

        def host_sample(counters, state):
            self.fail("lightweight sample invoked the full host probe")

        def cmd_sample():
            frames.append(cmd_sample.__globals__["host_sample"](counters, state))

        busy = mock.Mock(return_value=2.75)
        runner = {"cmd_sample": cmd_sample, "host_sample": host_sample, "busy_cores": busy, "host_cores": lambda: 10,
                  "HOSTLABEL": T("{mini1}"), "RUNNER_VERSION": "test", "PRESSURE_NAMES": {2: "warn"}}
        with mock.patch.dict(cmd_sample.__globals__, {"host_sample": host_sample}), \
             mock.patch.object(ciq.sampler.sys, "path", []), \
             mock.patch.object(ciq.sampler.sys, "argv", ["-c", "/remote/bin/cr_remote.py", "sample"]), \
             mock.patch.object(ciq.sampler.runpy, "run_path", return_value=runner), \
             mock.patch.object(ciq.sampler.time, "monotonic", return_value=45), \
             mock.patch.object(ciq.sampler.os, "getloadavg", return_value=(21.5, 17.0, 11.5)), \
             mock.patch.object(ciq.sampler.os, "cpu_count", return_value=10), \
             mock.patch.object(ciq.sampler.threading, "Thread") as disk_worker:
            ciq.sampler.run_sampler(T("{mini1}"), 15, lightweight=True)
        disk_worker.assert_not_called()
        busy.assert_called_once_with([100, 20, 400, 0], [110, 30, 450, 0], 10)
        self.assertEqual(len(frames), 1)
        frame = frames[0]
        self.assertEqual((frame["sample_mode"], frame["cpu_busy"], frame["load1"], frame["mem_gb"],
                          frame["mem_free_gb"], frame["pressure"], frame["swapout_rate"]),
                         ("lightweight", 2.75, 21.5, 32, 8, "warn", 40))
        self.assertEqual(set(frame) & {"jobs", "disk_latency", "caps"}, set())

    def test_wrapper_calls_existing_loop_and_adds_the_disk_result(self):
        def host_sample(counters, state):
            return {"cpu_busy": 3}

        original = host_sample

        def cmd_sample():
            samples.append(cmd_sample.__globals__["host_sample"](None, {}))

        class OldCounters:
            pass

        def collect(host, read_vm, publish):
            self.assertEqual(host, T("{mini3}"))
            self.assertIsNone(read_vm())
            publish({"swapin_mib_s": 0})

        samples = []
        runner = {"host_sample": original, "HostCounters": OldCounters, "cmd_sample": cmd_sample}
        with mock.patch.dict(cmd_sample.__globals__, {"host_sample": original}), \
             mock.patch.object(ciq.sampler.sys, "platform", "darwin"), mock.patch.object(ciq.sampler.sys, "path", []), \
             mock.patch.object(ciq.sampler.sys, "argv", ["-c", "/remote/bin/cr_remote.py", "sample"]), \
             mock.patch.object(ciq.sampler.runpy, "run_path", return_value=runner) as load, \
             mock.patch.object(ciq.sampler, "collect", side_effect=collect), \
             mock.patch.object(ciq.sampler.threading, "Thread", side_effect=lambda target, args, daemon:
                               mock.Mock(start=lambda: target(*args))):
            ciq.sampler.run_sampler(T("{mini3}"))
            load.assert_called_once_with("/remote/bin/cr_remote.py")
            self.assertEqual(sys.argv, ["/remote/bin/cr_remote.py", "sample"])
        self.assertEqual(samples, [{"cpu_busy": 3, "disk_latency": {"swapin_mib_s": 0}}])


time_origin = 1000000


class DiskAdmission(unittest.TestCase):
    def test_disk_latency_stays_in_status_and_does_not_block_a_turn(self):
        events = []
        queue = ciq.Queue(log=events.append)
        queue.policy.update(mode="order", overflow="queue")
        windows = ciq.sampler.Windows(T("{mini3}"), 16_384)
        for i in range(9):
            devices = {"civol": ciq.sampler.DeviceCounters("disk4", "id", {"read": (i * 25, i * 150_000_000)})}
            row = windows.update(ciq.sampler.Sample(i * 15, devices, 0), time_origin)
        queue.samples[T("{mini3}")] = (time_origin, {"disk_latency": row, "cpu_busy": 2, "cores": 10})
        report = {T("{mini3}"): {"fit": True, "cpu": 2.0, "cores": 10, "mem": 60}}
        job, _ = queue.hello({"id": "disk-test", "lane": "gate"}, time_origin)
        for now in (time_origin, time_origin + 1):
            answer = queue.report(job, report, now)
            self.assertEqual(answer["turn"], [T("{mini3}")])
            self.assertEqual(answer["deny"], {})
        self.assertFalse(any(e["ev"] == "disk_latency_shadow" for e in events))
        self.assertEqual(queue.status(time_origin)["disk_latency"][T("{mini3}")], row)

        stale = queue.status(time_origin + 31)["disk_latency"][T("{mini3}")]
        self.assertEqual(stale["devices"]["civol"]["read"]["state"], ciq.sampler.NO_DATA)
        self.assertIsNone(stale["devices"]["civol"]["read"]["mean_ms"])
        self.assertIsNone(stale["swapin_mib_s"])
        self.assertTrue(stale["stale"])
        job, _ = queue.hello({"id": "stale-test", "lane": "gate"}, time_origin + 31)
        queue.report(job, report, time_origin + 31)
        self.assertFalse(any(e["ev"] == "disk_latency_shadow" for e in events))


class NoProviderLiterals(unittest.TestCase):
    """Provider code and account names live in the plugin; core names them only through config.
    Pin: no provider or account literal in the core modules (code and comments)."""
    PATTERN = re.compile(r"(?i)cloudvm|contoso|\bpersonal\b")
    CORE = ("ciq.py", "overflow.py", "ciq_client.py", "ciq_rules.py", "ciq_feed.py",
            "ciq_audit.py", "ciq_compare.py", "ciq_move.py")

    def test_core_modules_have_none(self):
        found = []
        for name in self.CORE:
            path = os.path.join(HERE, name)
            if not os.path.exists(path):
                continue
            with open(path, encoding="utf-8") as stream:
                for number, line in enumerate(stream, 1):
                    if self.PATTERN.search(line):
                        found.append("%s:%d" % (name, number))
        self.assertEqual(found, [])

    def test_no_script_edits_heavy(self):
        """Keep the router implementation separate from queue scripts."""
        found = sorted(name for name in os.listdir(HERE) if name.endswith("_heavy.py"))
        self.assertEqual(found, [])

    def test_shipped_defaults_have_none(self):
        self.assertIsNone(self.PATTERN.search(json.dumps(ciq.DEFAULT_POLICY)))
        self.assertEqual(ciq.DEFAULT_POLICY["overflow_providers"], {})
        for key in ("overflow_clock", "overflow_delay_s"):
            self.assertNotIn(key, ciq.DEFAULT_POLICY)


if __name__ == "__main__":
    unittest.main()
