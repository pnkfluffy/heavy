import os as _os
_os.environ.setdefault("COMPUTE_SITE_CONFIG", _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "testdata", "site.json"))
import asyncio
import json
import os
from pathlib import Path
import socket
import tempfile
import unittest
from unittest import mock

import ciq_site; ciq_site.isolate_tests()    # before the import of a queue module
import ciq
import ciq_client
import test_ciq
from test_ciq import P, fit, no
from ciq_site import T  # noqa: E402  (real names: the site file's names section)


class MacTurnRanking(unittest.TestCase):
    job = test_ciq.Core.job

    def setUp(self):
        test_ciq.Core.setUp(self)
        self.q.policy["turns"]["backfill"] = True
        self.mini, self.laptop = T("{mini1}"), T("{laptop}")
        self.q.take(self.job("mini-job", "gate", cpu=2), self.mini, self.now)
        self.now += 120

    def pick(self, job, hosts):
        return self.q.report(job, hosts, self.now, cpu_gate=True)

    def test_ego_busy_laptop_yields_to_idle_mini(self):
        hosts = {self.mini: fit(cpu=2, cpu_at=self.now), self.laptop: fit(cores=14, cpu=11, cpu_at=self.now)}

        reply = self.pick(self.job("new", "gate", cpu=2), hosts)

        self.assertEqual(reply["deny"], {})
        self.assertEqual(reply["turn"], [self.mini])

    def test_ranking_uses_rolling_busy_from_fit_check(self):
        self.q.note_placement_sample(self.laptop, fit(cores=14, cpu=11, cpu_at=self.now - 6), self.now)
        hosts = {self.mini: fit(cpu=2, cpu_at=self.now), self.laptop: fit(cores=14, cpu=1, cpu_at=self.now)}

        reply = self.pick(self.job("new", "gate", cpu=2), hosts)

        self.assertEqual(reply["deny"], {})
        self.assertEqual(reply["turn"], [self.mini])

    def test_expired_reading_does_not_rank_laptop(self):
        self.q.note_placement_sample(self.laptop, fit(cores=14, cpu=11, cpu_at=self.now - 46), self.now - 46)
        hosts = {self.mini: fit(cpu=2, cpu_at=self.now), self.laptop: fit(cores=14, cpu=1, cpu_at=self.now)}

        reply = self.pick(self.job("new", "gate", cpu=2), hosts)

        self.assertEqual(reply["deny"], {})
        self.assertEqual(reply["turn"], [self.laptop])

    def test_legacy_report_ranks_fresh_cpu_only(self):
        hosts = {self.mini: fit(cpu=2, cpu_at=self.now), self.laptop: fit(cores=14, cpu=11, cpu_at=self.now)}
        fresh = self.job("fresh", "gate", cpu=2, dry=True)
        stale = self.job("stale", "gate", cpu=2, dry=True)

        self.assertEqual(self.q.report(fresh, hosts, self.now)["turn"], [self.mini])
        self.assertEqual(self.q.report(stale, hosts, self.now + 46)["turn"], [self.laptop])


class MacWorkOverflow(unittest.TestCase):
    job = test_ciq.Core.job

    def setUp(self):
        test_ciq.Core.setUp(self)

    def start(self, name, lane, host):
        job = self.job(name, lane)
        self.assertEqual(self.q.report(job, {host: fit()}, self.now)["turn"], [host])
        self.q.take(job, host, self.now)
        return job

    def test_old_work_on_a_mac_waits_for_a_new_gate_and_batch(self):
        work = self.job("work", age=3600)
        gate = self.job("gate", "gate")
        batch = self.job("batch", "batch")
        self.q.report(gate, {T("{mini1}"): fit(cpu=9)}, self.now)
        self.q.report(batch, {T("{mini1}"): fit(cpu=9)}, self.now)
        # after the gate's turn lapses (grant_s 30): one turn per host is not a setting
        reply = self.q.report(work, {T("{mini1}"): fit(cpu=9)}, self.now + 31)
        self.assertEqual((reply["turn"], reply["deny"][T("{mini1}")]["job"]), ([], gate.id))

    def test_no_mac_count_limit(self):
        for i in range(6):
            self.start("work-%s" % i, "work", T("{mini1}"))

    def test_legacy_work_home_request_gets_only_the_closure_status(self):
        server = mock.Mock(queue=self.q)
        request = b'{"op":"work_home","placement":true}\n'

        async def reply():
            reader = asyncio.StreamReader()
            reader.feed_data(request)
            reader.feed_eof()
            writer = mock.Mock(drain=mock.AsyncMock())
            await ciq.Server.client(server, reader, writer)
            return json.loads(writer.write.call_args.args[0])

        with (mock.patch.object(ciq, "peer_uid", return_value=_os.getuid()),
              mock.patch.object(ciq, "work_home_closed", side_effect=[False, True])):
            self.assertEqual(asyncio.run(reply()), {"closed": False})
            self.assertEqual(asyncio.run(reply()), {"closed": True})

    def test_mac_turn_ranking_excludes_guarded_laptop(self):
        mini, laptop = T("{mini1}"), T("{laptop}")
        self.q.take(self.job("running", cpu=6), mini, self.now)
        self.now += 20
        hosts = {mini: fit(cpu=1, cpu_at=self.now), laptop: fit(cores=14, cpu=6, cpu_at=self.now)}
        probe = self.job("open", dry=True)
        self.assertEqual(self.q.report(probe, hosts, self.now, cpu_gate=True)["turn"], [laptop])

        hosts[laptop]["memory_guard"] = [["gt", 90, 85, "memory guard"]]
        job = self.job("waiting")
        reply = self.q.report(job, hosts, self.now, cpu_gate=True)
        self.assertEqual(reply["deny"][laptop]["kind"], "mem")
        self.assertEqual(reply["turn"], [mini])
        self.q.gone(job, self.now)

        hosts[laptop].pop("memory_guard")
        self.q.closed[laptop] = {"until": self.now + 60}
        job = self.job("closed")
        reply = self.q.report(job, hosts, self.now, cpu_gate=True)
        self.assertEqual(reply["deny"][laptop]["kind"], "closed")
        self.assertEqual(reply["turn"], [mini])

    def test_work_admission_status_uses_active_overlay_and_one_boolean(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "overlay.json"
            self.assertFalse(ciq.work_home_closed(path))
            path.write_text(json.dumps({"enabled": True, "work_admission_state": "closed", "expires": "2099-01-01T00:00:00+00:00"}))
            self.assertTrue(ciq.work_home_closed(path))
            path.write_text(json.dumps({"enabled": True, "work_admission_state": "closed", "expires": "2020-01-01T00:00:00+00:00"}))
            self.assertFalse(ciq.work_home_closed(path))


class PriorityHold(unittest.TestCase):
    """Smaller jobs must leave room for a waiting gate."""
    job = test_ciq.Core.job

    def setUp(self):
        test_ciq.Core.setUp(self)

    def report(self, job, host, cores, free):
        return self.q.report(job, {host: fit(cores=cores, cpu=cores - free, cpu_at=self.now)}, self.now, cpu_gate=True)

    def test_a_gate_that_waits_for_cpu_holds_the_mac_from_work(self):
        for backfill in (False, True):
            for host, cores in ((T("{mini2}"), 10), (T("{laptop}"), 14)):
                with self.subTest(backfill=backfill, cores=cores):
                    self.setUp()
                    self.q.policy["turns"]["backfill"] = backfill
                    gate, work = self.job("gate", "gate", cpu=4), self.job("work", "work", cpu=2)
                    self.assertEqual(self.report(gate, host, cores, 3)["deny"][host]["kind"], "cpu")
                    for free in (2, 3.5, 4):
                        reply = self.report(work, host, cores, free)
                        deny = reply["deny"].get(host) or {}
                        self.assertEqual((reply["turn"], deny.get("kind"), deny.get("job")), ([], "order", "gate"), free)
                    self.assertEqual(self.report(gate, host, cores, 4)["turn"], [host])

    def test_work_starts_beside_a_waiting_gate_when_the_mac_holds_both(self):
        host = T("{mini2}")
        gate, work = self.job("gate", "gate", cpu=4), self.job("work", "work", cpu=2)
        self.assertEqual(self.report(gate, host, 10, 3)["deny"][host]["kind"], "cpu")
        self.assertEqual(self.report(work, host, 10, 6)["turn"], [host])

    def test_a_gate_that_needs_more_than_the_mac_has_never_holds_it(self):
        host = T("{mini2}")
        gate, work = self.job("gate", "gate", cpu=12), self.job("work", "work", cpu=2)
        self.assertEqual(self.report(gate, host, 10, 10)["deny"][host]["kind"], "cpu")
        self.assertEqual(self.report(work, host, 10, 3)["turn"], [host])


class HeldMergeBatchTurn(unittest.TestCase):
    """a batch job that waits for a Mac holds no merge batch turn."""
    setUp = test_ciq.MergeBatch.setUp
    job = test_ciq.MergeBatch.job
    report = test_ciq.MergeBatch.report
    advance = test_ciq.MergeBatch.advance

    def test_an_unreported_job_does_not_keep_the_turn_after_a_grant_is_withdrawn(self):
        """A waiting batch job with no report yet crashed the stale-turn refresh."""
        first = self.job("first", "alpha")
        self.assertEqual(self.report(first, "host-a")["turn"], ["host-a"])
        self.job("silent", "gamma")
        other = self.job("other", "beta")
        self.assertIn("merge_batch_hold", self.report(other, "host-b"))
        self.advance(2 * self.q.policy["fresh_s"] + 1)
        self.assertNotIn("merge_batch_hold", self.report(other, "host-b"), "the expired grant of first holds nothing")
        self.assertFalse(self.q.take_turn(first, "host-a", self.now))
        self.q.lost(first, "host-a", "expired", self.now)
        self.assertEqual(self.report(other, "host-b")["turn"], ["host-b"])


class DerivedHolder(unittest.TestCase):
    """the merge batch turn is derived from the jobs; no turn state outlives a job or a restart."""
    setUp = test_ciq.MergeBatch.setUp
    job = test_ciq.MergeBatch.job
    report = test_ciq.MergeBatch.report
    advance = test_ciq.MergeBatch.advance

    def test_a_restart_derives_the_same_holder_from_the_saved_jobs(self):
        self.q.policy.update(sampler=True, minis=["host-a"])
        first, second = self.job("first", "alpha"), self.job("second", "alpha")
        self.report(first, "host-a")
        self.q.take(first, "host-a", self.now)
        self.report(second, merge_batch_local=True)
        test_ciq.install_provider(self.q, self.now)
        self.q.take(second, None, self.now, provider=P)
        before = self.q.status(self.now)["merge_batch"]["active_projects"]
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "state")
            self.q.state_dump(path, self.now)
            self.q = ciq.Queue(self.q.policy)
            self.assertEqual(self.q.state_load(path, self.now), 2)
        self.assertEqual(self.q.status(self.now)["merge_batch"]["active_projects"], before)
        rival = self.job("rival", "beta")
        self.assertIn("merge_batch_hold", self.report(rival, "host-b"))
        for job in list(self.q.jobs.values()):
            if job.restored is not None:
                self.q.restored_drop(job, self.now, "client gone")
        self.assertEqual(self.report(rival, "host-b")["turn"], ["host-b"])

    def test_only_the_exiting_client_releases_an_unsampled_restored_batch(self):
        for provider in (None, P):
            with self.subTest(provider=provider), tempfile.TemporaryDirectory() as folder:
                self.setUp()
                if provider:
                    test_ciq.install_provider(self.q, self.now)
                batch = {"project": "alpha", "id": "b1"}
                info = {"id": "first", "pid": os.getpid(), "lane": "batch", "merge_batch": batch}
                first, _ = self.q.hello(info, self.now)
                self.report(first, merge_batch_local=True)
                host = provider or ciq_client.LOCAL_HOST
                self.assertTrue(self.q.take(first, host, self.now, provider=provider))
                state = os.path.join(folder, "state")
                self.q.state_dump(state, self.now)
                self.q = ciq.Queue(self.q.policy)
                self.assertEqual(self.q.state_load(state, self.now), 1)
                rival = self.job("rival", "beta")
                self.assertIn("merge_batch_hold", self.report(rival, "host-b"))
                done = dict(info, ev="batch_finished", host=host)
                for mismatch in ({"pid": None}, {"pid": True}, {"pid": os.getpid() + 1}, {"id": "other"},
                                 {"merge_batch": dict(batch, id="b2")}, {"host": "another"}):
                    self.assertFalse(self.q.client_event(dict(done, **mismatch), self.now))
                self.assertIn("merge_batch_hold", self.report(rival, "host-b"))
                self.assertTrue(self.q.client_event(done, self.now))
                self.assertFalse(self.q.client_event(done, self.now))
                self.assertEqual(self.report(rival, "host-b")["turn"], ["host-b"])

    def test_restored_provider_batch_counts_until_its_restore_limit(self):
        first = self.job("first", "alpha")
        self.report(first, "host-a")
        test_ciq.install_provider(self.q, self.now)
        self.q.take(first, None, self.now, provider=P)
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "state")
            self.q.state_dump(path, self.now)
            new = ciq.Queue(self.q.policy)
            self.assertEqual(new.state_load(path, self.now), 1)
        self.q = new
        other = self.job("other", "beta")
        self.assertIn("merge_batch_hold", self.report(other, "host-b"))
        self.advance(self.q.policy["restore"]["max_s"] + 1)
        self.q.expire(self.now)
        self.assertEqual(self.report(other, "host-b")["turn"], ["host-b"])

    def test_a_batch_has_one_turn_while_any_of_its_jobs_is_in_the_queue(self):
        log = []
        self.q.log = log.append
        first, second = self.job("first", "alpha"), self.job("second", "alpha")
        self.assertEqual(self.report(first, "host-a")["turn"], ["host-a"])
        self.q.take(first, "host-a", self.now)
        self.q.gone(first, self.now)
        self.advance()
        third = self.job("third", "alpha")
        for job, host in ((second, "host-b"), (third, "host-c")):
            self.assertEqual(self.report(job, host)["turn"], [host])
        self.q.gone(second, self.now)
        self.q.gone(third, self.now)
        self.advance()
        self.report(self.job("fourth", "alpha"), "host-c")
        self.assertEqual([(row["job"], row["t"]) for row in log if row["ev"] == "merge_batch_turn"],
                         [("first", 1000.0), ("fourth", 1002.0)])


class HungGrantedCaller(unittest.TestCase):
    """a caller that hangs after a Mac grant holds the merge batch turn only until its turn expires."""
    setUp = test_ciq.MergeBatch.setUp
    job = test_ciq.MergeBatch.job
    advance = test_ciq.MergeBatch.advance

    def report(self, job, host):
        return self.q.report(job, {host: fit(cpu=0, cpu_at=self.now)}, self.now, cpu_gate=True)

    def test_the_turn_moves_when_the_grant_expires_and_the_woken_caller_is_refused(self):
        hung, rival = self.job("hung", "alpha"), self.job("rival", "beta")
        self.assertEqual(self.report(hung, "host-a")["turn"], ["host-a"])
        self.assertIn("merge_batch_hold", self.report(rival, "host-b"))
        self.advance(self.q.policy["grant_s"])
        self.q.expire(self.now)
        self.assertIn("merge_batch_hold", self.report(rival, "host-b"))
        self.advance(1)
        self.q.expire(self.now)
        self.assertEqual(self.report(rival, "host-b")["turn"], ["host-b"])
        self.assertTrue(self.q.take_turn(rival, "host-b", self.now))
        self.assertFalse(self.q.take_turn(hung, "host-a", self.now))
        self.q.lost(hung, "host-a", "turn expired", self.now)
        self.assertEqual(self.report(hung, "host-a")["merge_batch_hold"], "waits for the merge batch turn: beta runs")
        self.assertEqual([row["job"] for row in self.q.status(self.now)["running"]], ["rival"])
        self.q.gone(rival, self.now)
        self.assertEqual(self.report(hung, "host-c")["turn"], ["host-c"])
        self.assertTrue(self.q.take_turn(hung, "host-c", self.now))


class HungOfferGrant(unittest.TestCase):
    """a local or lease offer (None in batch_grant) held the merge batch turn with nothing running and no
    limit. heavy with take_refusal starts no refused take, so its offer holds for grant_s; an older heavy keeps it."""
    setUp = test_ciq.MergeBatch.setUp
    TICK, RIVAL_EVERY = 2.0, 10.0

    def job(self, name, project, refusal=True):
        info = {"id": name, "lane": "batch", "merge_batch": {"project": project, "id": "b1"}, "take_refusal": refusal}
        return self.q.hello(info, self.now)[0]

    def run_until_rival_starts(self, holder, rival, holder_passes, limit_s=3600.0):
        """The queue's 2 s tick; the rival has a free Mac and passes every 10 s. -> (rival start s, idle hold s: until
        the first tick at which the holder, with nothing running, no longer holds the turn)."""
        start, idle = self.now, None
        while self.now - start < limit_s:
            self.now += self.TICK
            self.q.expire(self.now)
            if holder_passes and (self.now - start) % self.RIVAL_EVERY == 0:
                self.q.report(holder, {"host-a": no()}, self.now, merge_batch_local=True)
            if (self.now - start) % self.RIVAL_EVERY == 0:
                if self.q.report(rival, {"host-b": fit(cpu=0, cpu_at=self.now)}, self.now, cpu_gate=True)["turn"]:
                    self.assertTrue(self.q.take_turn(rival, "host-b", self.now))
                    return self.now - start, idle
            if idle is None and holder.batch_key not in self.q.batch_view(self.now).holders:
                idle = self.now - start
        return None, idle

    def test_the_offer_of_a_caller_that_hangs_or_keeps_failing_ends_after_grant_s(self):
        bound = self.q.policy["grant_s"] + self.TICK
        for passes in (False, True):
            with self.subTest(holder_passes=passes):
                self.setUp()
                holder, rival = self.job("holder", "alpha"), self.job("rival", "beta")
                self.assertNotIn("merge_batch_hold", self.q.report(holder, {"host-a": no()}, self.now, merge_batch_local=True))
                waited, idle = self.run_until_rival_starts(holder, rival, passes)
                self.assertEqual(idle, bound, "invariant (d): no idle hold over grant_s + one tick")
                self.assertLessEqual(waited, bound + self.RIVAL_EVERY)
                self.assertFalse(self.q.take(holder, "pro", self.now), "the late take is refused: beta runs")
                self.assertEqual([row["job"] for row in self.q.status(self.now)["running"]], ["rival"])
                self.assertIn("merge_batch_hold", self.q.report(holder, {}, self.now, merge_batch_local=True))
                self.q.gone(rival, self.now)
                self.assertNotIn("merge_batch_hold", self.q.report(holder, {}, self.now, merge_batch_local=True))
                self.assertTrue(self.q.take(holder, "pro", self.now), "a new offer after the rival's batch")

    def test_a_sibling_a_reconnect_or_a_requeue_does_not_renew_the_offer(self):
        """the offer clock belongs to the batch, not to one job of it."""
        for renew in ("sibling", "reconnect", "requeue"):
            with self.subTest(renew=renew):
                self.setUp()
                holder, rival = self.job("holder", "alpha"), self.job("rival", "beta")
                self.q.report(holder, {}, self.now, merge_batch_local=True)
                self.now += 20
                if renew == "requeue":
                    self.q.requeue(holder, self.now, "the take never reached the queue")
                else:
                    if renew == "reconnect":
                        self.q.gone(holder, self.now)
                    holder = self.job("holder-2", "alpha")
                self.q.report(holder, {}, self.now, merge_batch_local=True)
                self.now += self.q.policy["grant_s"] - 20 + self.TICK
                self.q.expire(self.now)
                self.assertEqual(self.q.report(rival, {"host-b": fit()}, self.now)["turn"], ["host-b"])

    def test_a_batch_keeps_its_turn_through_three_parts(self):
        first = self.job("part-1", "alpha")
        second = self.job("part-2", "alpha")
        third = self.job("part-3", "alpha")
        rival = self.job("rival", "beta")

        def rival_turn():
            return self.q.report(rival, {"host-b": fit()}, self.now)["turn"]

        self.q.report(first, {}, self.now, merge_batch_local=True)
        self.assertTrue(self.q.take(first, "pro", self.now))
        self.assertEqual(rival_turn(), [], "the first part is running")

        self.now += self.q.policy["grant_s"] + self.TICK
        self.q.report(second, {}, self.now, merge_batch_local=True)
        self.q.gone(first, self.now)
        self.now += self.TICK
        self.q.expire(self.now)
        self.assertEqual(rival_turn(), [], "the second part has a fresh offer")
        self.assertTrue(self.q.take(second, "pro", self.now))

        self.assertEqual(self.q.report(third, {"host-a": fit()}, self.now)["turn"], ["host-a"])
        self.q.gone(second, self.now)
        self.assertEqual(rival_turn(), [], "the third part has a Mac grant")
        self.assertTrue(self.q.take_turn(third, "host-a", self.now))
        self.assertEqual(rival_turn(), [], "the third part is running")

        self.q.gone(third, self.now)
        self.assertEqual(rival_turn(), ["host-b"])
        self.assertTrue(self.q.take_turn(rival, "host-b", self.now))

    def test_an_older_caller_keeps_its_offer_and_its_take(self):
        holder, rival = self.job("holder", "alpha", refusal=False), self.job("rival", "beta")
        self.q.report(holder, {"host-a": no()}, self.now, merge_batch_local=True)
        waited, _ = self.run_until_rival_starts(holder, rival, False, limit_s=600.0)
        self.assertIsNone(waited, "today's behaviour: the old router starts a refused take, so the offer stays")
        self.assertTrue(self.q.take(holder, "pro", self.now))

    def test_a_late_take_with_no_rival_turn_starts(self):
        holder = self.job("holder", "alpha")
        self.q.report(holder, {"host-a": no()}, self.now, merge_batch_local=True)
        self.now += 169                       # the slowest recorded lease claim after its last go pass
        self.q.expire(self.now)
        self.assertFalse(holder.batch_grant)
        self.assertTrue(self.q.take(holder, "pro", self.now))


class TakeAnswer(unittest.TestCase):
    """The client tells heavy the queue's answer to a plain take: False = refused, so heavy does not start."""

    def take(self, reply, info, sock=True, taken=None):
        import ciq_client
        state = dict(ciq_client._S, sock=object() if sock else None, taken=taken, info=info)
        with mock.patch.dict(ciq_client._S, state), mock.patch.object(ciq_client, "_call", return_value=reply), \
                mock.patch.object(ciq_client, "_mirror") as mirror:
            return ciq_client.take("pro"), ciq_client._S["taken"], mirror.called

    def test_the_answer_and_the_hello_field(self):
        import ciq_client
        batch = {"merge_batch": {"project": "alpha", "id": "b1"}, "take_refusal": True}
        self.assertEqual(self.take({"ok": True}, batch), (True, "pro", True))
        self.assertEqual(self.take({"ok": False}, batch), (False, None, False))
        self.assertEqual(self.take(None, batch), (False, "pro", True), "no answer: the next report requeues")
        self.assertEqual(self.take(None, {"merge_batch": batch["merge_batch"]}), (None, "pro", True))
        self.assertEqual(self.take(None, {"take_refusal": True}), (None, "pro", True))
        # a take that cannot be sent is no go for such a job (the queue may not know of the start)
        self.assertEqual(self.take({"ok": True}, batch, taken="pro"), (False, "pro", False))
        self.assertEqual(self.take({"ok": True}, batch, sock=False), (False, None, False))
        self.assertEqual(self.take({"ok": True}, {"merge_batch": batch["merge_batch"]}, sock=False), (None, None, False))
        self.assertIs(ciq_client._info({"take_refusal": True}, "compute", None, False, False, 0.0, (1, 1), {})["take_refusal"], True)
        self.assertIs(ciq_client._info({}, "compute", None, False, False, 0.0, (1, 1), {})["take_refusal"], False)


class CallerDeath(unittest.TestCase):
    """a caller that dies takes its turn with it (the socket closes, gone removes its job)."""
    setUp = test_ciq.Wire.setUp
    tearDown = test_ciq.Wire.tearDown
    until = test_ciq.Wire.until

    def test_a_caller_that_dies_releases_the_merge_batch_turn(self):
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

            def report():
                stream.write((json.dumps({"op": "pass", "hosts": {}, "merge_batch_local": local}) + "\n").encode())
                stream.flush()
                return json.loads(stream.readline())
            return conn, stream, report

        holder, holder_stream, holder_pass = connect("alpha", True)
        self.assertNotIn("merge_batch_hold", holder_pass())
        _, _, rival_pass = connect("beta", True)
        self.assertIn("merge_batch_hold", rival_pass())
        holder_stream.close()
        holder.close()
        self.assertIsNone(self.until(lambda: rival_pass().get("merge_batch_hold"), None))


# A failed test reruns once on another host: the queue half of the soft placement.
A, B = T("{mini3}"), T("{mini2}")
WAIT_S = 120.0


class Wake:
    def __init__(self, log, name):
        self.log, self.name = log, name

    def done(self):
        return self.name in self.log

    def set_result(self, value):
        self.log.append(self.name)


class SoftPlacement(unittest.TestCase):
    setUp = test_ciq.Core.setUp

    def job(self, name, lane="gate", age=0.0, **extra):
        return test_ciq.Core.job(self, name, lane, age, **extra)

    def rerun(self, name="rerun", lane="gate", rerun=True, **extra):
        return self.job(name, lane, prefer_not=[A], prefer_until=self.now + WAIT_S, rerun=rerun, **extra)

    def turns(self, job, hosts, seconds, step=10.0):
        """The turn of each pass from now to now + seconds, one pass every step seconds."""
        start, out = self.now, []
        while self.now - start <= seconds:
            out.append((self.now, self.q.report(job, hosts(), self.now)["turn"]))
            self.now += step
        return out

    def test_with_two_capable_hosts_the_rerun_never_gets_its_first_host_before_prefer_until(self):
        job = self.rerun()
        busy = self.turns(job, lambda: {A: fit(), B: no()}, WAIT_S - 20)
        self.assertEqual([turn for _, turn in busy], [[]] * len(busy))
        self.assertEqual(self.q.report(job, {A: fit(), B: fit()}, self.now)["turn"], [B])

    def test_a_host_the_rerun_waits_out_still_starts_other_jobs(self):
        job = self.rerun()
        self.assertEqual(self.q.report(job, {A: fit(), B: no()}, self.now)["turn"], [])
        other = self.job("other", "work", age=60)
        self.assertEqual(self.q.report(other, {A: fit()}, self.now)["turn"], [A])

    def test_with_one_capable_host_the_rerun_gets_it_at_once(self):
        for why in ("down", "inel"):
            self.setUp()
            job = self.rerun()
            self.assertEqual(self.q.report(job, {A: fit(), B: no(why, "probe")}, self.now)["turn"], [A])
        self.setUp()
        self.assertEqual(self.q.report(self.rerun(), {A: fit()}, self.now)["turn"], [A])

    def test_a_rerun_that_waited_gets_its_first_host_within_one_pass_after_prefer_until(self):
        job = self.rerun()
        at, turn = next((t, turn) for t, turn in self.turns(job, lambda: {A: fit(), B: no()}, WAIT_S + 10) if turn)
        self.assertEqual(turn, [A])
        self.assertLessEqual(at, job.prefer_until + 10.0)

    def test_an_on_rerun_wakes_first_in_its_lane_and_a_shadow_rerun_last_but_before_lower_lanes(self):
        self.q.policy["rerun_on"] = True
        names = ("hotfix", "rerun", "early", "shadow", "work")
        self.job("hotfix", "hotfix")
        self.job("early", "gate", age=50)
        self.rerun(rerun="on")
        self.job("shadow", "gate", age=100, rerun="shadow")
        self.job("work", "work", age=900)
        woken = []
        server = ciq.Server.__new__(ciq.Server)
        server.queue, server.poked = self.q, {}
        server.waiters = {name: Wake(woken, name) for name in names}
        self.q.policy["poke_first"] = len(names)
        server.poke_all()
        self.assertEqual(woken, list(names))

    def test_any_rerun_value_but_on_counts_as_shadow(self):
        self.q.policy["rerun_on"] = True
        real = self.job("real", "gate")
        for value in (True, "shadow", "yes", 1):
            self.assertTrue(self.q.goes_before(real, self.job("r-%s" % value, "gate", age=100, rerun=value)), value)
        self.assertTrue(self.q.goes_before(self.job("r-on", "gate", rerun="on"), real))

    def test_a_shadow_rerun_that_got_the_one_free_host_first_keeps_its_turn_and_a_real_gate_waits(self):
        """One turn per host holds for a rerun as for any job: never two starts from one turn."""
        real = self.job("real", "gate")
        self.assertEqual(self.q.report(real, {A: no()}, self.now)["turn"], [])
        shadow = self.job("shadow", "gate", rerun="shadow")
        self.assertEqual(self.q.report(shadow, {A: fit()}, self.now)["turn"], [A])
        reply = self.q.report(real, {A: fit()}, self.now + 0.1)
        self.assertEqual((reply["turn"], reply["deny"][A]["rule"], reply["deny"][A]["job"]), ([], "one_turn", "shadow"))
        self.assertFalse(self.q.take_turn(real, A, self.now + 0.2))
        self.assertTrue(self.q.take_turn(shadow, A, self.now + 0.3))
        self.assertEqual(self.running_on(A), ["shadow"])

    def running_on(self, host):
        return sorted(job.id for job in self.q.jobs.values() if job.state == "running" and job.host == host)

    def test_a_later_real_gate_cannot_start_beside_a_shadow_rerun_from_its_turn(self):
        """X has the turn on A; a later real gate reports A fit."""
        for extra in ({}, {"rerun": "shadow"}):
            self.setUp()
            x = self.job("x", "gate", age=100, **extra)
            self.assertEqual(self.q.report(x, {A: fit()}, self.now)["turn"], [A])
            real = self.job("real", "gate")
            got = self.q.report(real, {A: fit()}, self.now + 0.1)
            self.assertEqual((got["turn"], got["deny"][A]["rule"]), ([], "one_turn"), extra)
            self.assertFalse(self.q.take_turn(real, A, self.now + 0.2))
            self.assertTrue(self.q.take_turn(x, A, self.now + 0.3))
            self.assertEqual(self.running_on(A), ["x"], extra)

    def test_an_on_rerun_counts_only_when_the_queue_policy_enables_on(self):
        """Any client of the queue's uid can send rerun "on": without the policy it is a shadow rerun."""
        real = self.job("real", "gate")
        claimed = self.job("claimed", "gate", rerun="on")
        self.assertEqual(claimed.rerun, "shadow")
        self.assertTrue(self.q.goes_before(real, claimed), "no head of the lane for a claim")
        self.q.policy["rerun_on"] = True
        self.assertTrue(self.q.goes_before(self.job("on", "gate", rerun="on"), real))
        self.assertIs(ciq.DEFAULT_POLICY["rerun_on"], False)

    def test_a_shadow_rerun_waits_behind_a_real_gate_that_fits_the_one_free_host(self):
        other = self.job("other", "work")
        self.assertEqual(self.q.report(other, {A: fit()}, self.now)["turn"], [A])
        real = self.job("real", "gate")
        self.assertEqual(self.q.report(real, {A: fit()}, self.now)["deny"][A]["kind"], "turn")
        self.q.gone(other, self.now + 1)
        shadow = self.job("shadow", "gate", rerun="shadow")
        reply = self.q.report(shadow, {A: fit(cpu=9)}, self.now + 1)
        self.assertEqual((reply["turn"], reply["deny"][A]["job"]), ([], "real"))
        self.assertEqual(self.q.report(real, {A: fit(cpu=9)}, self.now + 2)["turn"], [A])

    def test_a_waiting_shadow_gate_never_holds_a_host_from_a_lower_lane_job(self):
        other = self.job("other", "work")
        self.assertEqual(self.q.report(other, {A: fit()}, self.now)["turn"], [A])
        shadow = self.job("shadow", "gate", rerun="shadow")
        self.assertEqual(self.q.report(shadow, {A: fit()}, self.now)["deny"][A]["kind"], "turn")
        self.q.gone(other, self.now + 1)
        self.assertEqual(self.q.report(self.job("work", "work"), {A: fit()}, self.now + 1)["turn"], [A])

    def test_jobs_without_the_keys_keep_todays_order_and_grants(self):
        info = ciq_client._info({"job": "j", "peak": {}, "cmd": "x"}, "compute", None, False, False, 1000.0, [2], {})
        self.assertFalse({"prefer_not", "prefer_until", "rerun"} & set(info))
        sent = ciq_client._info({"job": "j", "peak": {}, "cmd": "x", "prefer_not": [A], "prefer_until": 5.0,
                                 "rerun_of": "first"}, "compute", None, False, False, 1000.0, [2], {})
        self.assertEqual((sent["prefer_not"], sent["prefer_until"], sent["rerun"]), ([A], 5.0, "shadow"))
        late, early = self.job("late", age=0), self.job("early", age=30)
        self.assertEqual(sorted(self.q.report(late, {A: fit(), B: fit()}, self.now)["turn"]), sorted([A, B]))
        self.assertEqual({d["kind"] for d in self.q.report(early, {A: fit(), B: fit()}, self.now)["deny"].values()}, {"turn"})
        self.assertTrue(self.q.goes_before(early, late))
        submits = [row for row in self.log if row["ev"] == "submit"]
        self.assertFalse(any({"prefer_not", "prefer_until", "rerun"} & set(row) for row in submits))


class RerunMergeBatch(unittest.TestCase):
    setUp = test_ciq.MergeBatch.setUp
    job = test_ciq.MergeBatch.job
    report = test_ciq.MergeBatch.report

    def test_a_rerun_does_not_take_another_projects_merge_batch_turn(self):
        self.q.policy["rerun_on"] = True
        running = self.job("running", "alpha")
        self.assertEqual(self.report(running, "host-a")["turn"], ["host-a"])
        self.assertTrue(self.q.take_turn(running, "host-a", self.now))
        waiting = self.job("waiting", "alpha")
        info = {"id": "rerun", "lane": "batch", "merge_batch": {"project": "beta", "id": "batch-1"},
                "prefer_not": ["host-a"], "prefer_until": self.now + WAIT_S, "rerun": "on"}
        rerun = self.q.hello(info, self.now)[0]
        self.assertEqual(self.report(rerun, "host-b")["merge_batch_hold"], "waits for the merge batch turn: alpha runs")
        self.assertEqual(self.report(waiting, "host-b")["turn"], ["host-b"])
        self.assertEqual(self.q.status(self.now)["merge_batch"]["active_projects"], ["alpha"])

    def shadow(self, name, project):
        return self.q.hello({"id": name, "lane": "batch", "merge_batch": {"project": project, "id": "batch-1"},
                             "rerun": "shadow"}, self.now)[0]

    def test_a_shadow_rerun_holds_no_merge_batch_turn_while_it_waits_or_runs(self):
        shadow = self.shadow("shadow", "alpha")
        self.assertEqual(self.report(shadow, "host-a")["turn"], ["host-a"])
        self.assertTrue(self.q.take_turn(shadow, "host-a", self.now))
        self.assertEqual(self.q.status(self.now)["merge_batch"]["active_projects"], [], "a running shadow rerun holds no turn")
        rival = self.job("rival", "beta")
        self.assertEqual(self.report(rival, "host-b")["turn"], ["host-b"])
        self.assertTrue(self.q.take_turn(rival, "host-b", self.now))
        self.assertEqual(self.q.status(self.now)["merge_batch"]["active_projects"], ["beta"])

    def test_a_shadow_rerun_waits_while_another_project_has_the_turn(self):
        rival = self.job("rival", "beta")
        self.report(rival, "host-b")
        self.assertTrue(self.q.take_turn(rival, "host-b", self.now))
        later = self.shadow("later", "alpha")
        self.assertEqual(self.report(later, "host-a").get("merge_batch_hold"), "waits for the merge batch turn: beta runs")
        self.assertFalse(self.q.take(later, "host-a", self.now), "and cannot take a host past the turn")

    def test_a_shadow_rerun_of_the_holders_batch_runs_and_extends_nothing(self):
        first = self.job("first", "alpha")
        self.report(first, "host-a")
        self.assertTrue(self.q.take_turn(first, "host-a", self.now))
        shadow = self.shadow("shadow", "alpha")
        self.assertEqual(self.report(shadow, "host-c")["turn"], ["host-c"])
        self.assertTrue(self.q.take_turn(shadow, "host-c", self.now))
        rival = self.job("rival", "beta")
        self.q.gone(first, self.now)                  # the first job ends; its shadow rerun still runs
        self.assertEqual(self.report(rival, "host-b")["turn"], ["host-b"], "the turn moves at the first job's end")

    def test_the_client_sends_the_rerun_mode_and_no_merge_batch_for_a_shadow_rerun(self):
        batch = {"project": "alpha", "id": "batch-1"}
        def sent(**job):
            info = ciq_client._info(dict({"job": "j", "peak": {}, "cmd": "x", "merge_batch": batch}, **job),
                                    "compute", None, False, False, 1000.0, [2], {})
            return info.get("rerun"), info.get("merge_batch")
        self.assertEqual(sent(), (None, batch))
        self.assertEqual(sent(rerun_of="first", rerun_mode="on"), ("on", batch))
        for mode in ("shadow", None, "bogus"):
            self.assertEqual(sent(rerun_of="first", rerun_mode=mode), ("shadow", None), mode)


class RerunCapability(unittest.TestCase):
    """heavy starts a rerun only when the queue of its hello announced reruns."""
    setUp = test_ciq.Wire.setUp
    tearDown = test_ciq.Wire.tearDown
    client = test_ciq.Wire.client

    def test_the_hello_reply_announces_reruns_and_the_client_keeps_it_after_the_job(self):
        out, _ = self.client("print(c._hello({'id': 'j', 'lane': 'gate'}), c.rerun_ready()); c._drop(failed=False); "
                             "print(c.rerun_ready())").communicate(timeout=30)
        self.assertEqual(out.split(), ["True", "True", "True"])

    def test_a_queue_that_does_not_announce_reruns_is_not_ready(self):
        replies = iter([{"ok": True, "mode": "order", "proto": 3}])
        with mock.patch.object(ciq_client, "_call", lambda *a, **k: next(replies)), \
                mock.patch.object(ciq_client.socket.socket, "connect"), mock.patch.dict(ciq_client._S, sock=None, dead_at=0.0):
            self.assertTrue(ciq_client._hello({"id": "j", "lane": "gate"}))
            self.assertFalse(ciq_client.rerun_ready())


# ---- queue ordering and fairness -------------------------------

def measured(now, fit=True):
    if fit:
        return {"fit": True, "cpu": 0.0, "cores": 10, "mem": 60, "cpu_at": now}
    return {"fit": False, "why": "cpu", "msg": "CPU 9.0 + 3.0 > 10", "cpu": 9.0, "cores": 10, "mem": 60, "cpu_at": now}


class Batches(unittest.TestCase):
    def setUp(self):
        self.q = ciq.Queue()
        self.q.policy["mode"] = "order"
        self.hosts = (T("{mini1}"), T("{mini2}"))

    def batch(self, name, project, now, **extra):
        info = dict({"id": name, "lane": "batch", "cpu": 1, "merge_batch": {"project": project, "id": "b1"}}, **extra)
        return self.q.hello(info, now)[0]

    def report(self, job, now, fit=True):
        return self.q.report(job, {h: measured(now, fit) for h in self.hosts}, now, cpu_gate=True)

    def running_batches(self):
        return sorted({j.batch_key for j in self.q.jobs.values() if j.batch_key and j.state != "waiting"})


class DuplicateId(Batches):
    def test_a_repeated_id_never_replaces_a_running_job(self):
        t = 100000.0                                     # int(t * 1000) % 100000 == 0: the same suffix 100 s later
        waiting = self.batch("x", "alpha", t)
        filler = self.batch("f", "zeta", t)
        running = self.batch("x", "alpha", t)
        self.assertTrue(self.q.take_turn(running, self.report(running, t)["turn"][0], t))
        self.q.gone(filler, t + 1)
        again = self.batch("x", "alpha", t + 100)
        self.assertNotEqual(again.id, running.id)
        self.assertIs(self.q.jobs[running.id], running)
        for job in (again, waiting):
            self.q.gone(job, t + 100)
        rival = self.batch("B1", "beta", t + 100)
        self.assertIn("merge_batch_hold", self.report(rival, t + 100))
        self.assertEqual(self.running_batches(), [("alpha", "b1")])


class StaleTurn(Batches):
    def test_a_pass_with_no_fit_ends_the_jobs_turn(self):
        t = 100000.0
        a = self.batch("A1", "alpha", t)
        self.assertTrue(self.report(a, t)["turn"])
        self.report(a, t + 5, fit=False)
        self.assertEqual(a.turn, {})
        b = self.batch("B1", "beta", t + 100)
        self.assertTrue(self.report(b, t + 100)["turn"])
        self.assertIn("merge_batch_hold", self.report(a, t + 101), "one batch holds live turns at a time")

    def test_a_job_that_keeps_finding_no_fit_does_not_starve_a_rival(self):
        """A pass with no fit after a fit kept the old turn, so the rival never got one."""
        self.hosts = self.hosts[:1]
        t = 100000.0
        a = self.batch("A1", "alpha", t, submitted_at=t)
        self.report(a, t)
        b = self.batch("B1", "beta", t, submitted_at=t)
        self.report(b, t)
        for _ in range(3):
            t += 31
            self.q.expire(t)
        self.report(a, t)
        self.report(a, t, fit=False)
        granted = 0
        for _ in range(50):
            granted += bool(self.report(b, t)["turn"])
            for dt in (31, None, 31, 31, None):
                if dt is None:
                    self.report(a, t)
                else:
                    t += dt
                    self.q.expire(t)
            self.report(a, t, fit=False)
        self.assertGreater(granted, 0)


class Saves(unittest.TestCase):
    def setUp(self):
        box = tempfile.TemporaryDirectory()
        self.addCleanup(box.cleanup)
        self.path = os.path.join(box.name, "state.json")
        self.q = ciq.Queue()

    def test_a_clock_step_back_does_not_skip_saves(self):
        self.assertIs(self.q.state_dump(self.path, 10000.0), True)
        self.assertIs(self.q.state_dump(self.path, 10001.0), None, "the 5 s throttle")
        self.assertIs(self.q.state_dump(self.path, 10000.0 - 3600), True)
        self.assertIs(self.q.state_dump(self.path, 10000.0 - 3600, every_s=0.0), True)

    def test_a_failed_save_says_so(self):
        self.assertIs(self.q.state_dump(os.path.join(self.path, "no-dir", "state.json"), 10000.0), False)


class BatchTakeSave(unittest.TestCase):
    def take_over_the_socket(self, state):
        q = ciq.Queue()
        q.policy["mode"] = "order"
        host = T("{mini1}")
        server = mock.Mock(queue=q, waiters={}, poked={})
        lines = [{"op": "hello", "id": "A1", "lane": "batch", "cpu": 1, "merge_batch": {"project": "alpha", "id": "b1"}},
                 {"op": "pass", "hosts": {host: measured(ciq.time.time())}},
                 {"op": "take", "host": host, "require_turn": True}]

        async def replies():
            reader = asyncio.StreamReader()
            reader.feed_data(b"".join(json.dumps(line).encode() + b"\n" for line in lines))
            reader.feed_eof()
            writer = mock.Mock(drain=mock.AsyncMock())
            server.queue.gone = mock.Mock()              # keep the job after the connection ends
            await ciq.Server.client(server, reader, writer)
            return [json.loads(call.args[0]) for call in writer.write.call_args_list]

        with mock.patch.object(ciq, "peer_uid", return_value=os.getuid()), mock.patch.object(ciq, "STATE", state):
            out = asyncio.run(replies())
        return out[-1], q.jobs["A1"]

    def test_a_batch_take_whose_save_fails_is_refused_and_requeued(self):
        with tempfile.TemporaryDirectory() as box:
            reply, job = self.take_over_the_socket(os.path.join(box, "no-dir", "state.json"))
        self.assertEqual(reply, {"ok": False})
        self.assertEqual((job.state, job.host), ("waiting", None))

    def test_a_batch_take_whose_save_works_starts(self):
        with tempfile.TemporaryDirectory() as box:
            state = os.path.join(box, "state.json")
            reply, job = self.take_over_the_socket(state)
            with open(state) as stream:
                saved = [row["id"] for row in json.load(stream)["running"]]
        self.assertEqual(reply, {"ok": True})
        self.assertEqual((job.state, saved), ("running", ["A1"]))


class BadHello(unittest.TestCase):
    def test_non_finite_numbers_keep_status_working(self):
        q, now = ciq.Queue(), 100000.0
        for i, value in enumerate(("nan", "inf", "-inf", float("nan"), "lots", -5, True)):
            job = q.hello({"id": "j%d" % i, "lane": "gate", "submitted_at": value, "cpu": value}, now)[0]
            self.assertEqual((job.submitted, job.cpu), (now, 1.0), value)
        json.dumps(q.status(now + 1), allow_nan=False)
        q.expire(now + 2)

    def test_true_submitted_ignores_a_non_finite_claim(self):
        self.assertEqual(ciq.true_submitted({"submitted_at": "nan"}, 500.0), 500.0)
        self.assertEqual(ciq.true_submitted({"submitted_at": 400}, 500.0), 400.0)


class PolicyReload(unittest.TestCase):
    def setUp(self):
        box = tempfile.TemporaryDirectory()
        self.addCleanup(box.cleanup)
        self.dir = box.name
        self.path = os.path.join(self.dir, "policy.json")
        self.rows = []
        self.server = mock.Mock(queue=ciq.Queue(), policy_stamp=-1, write_log=self.rows.append)
        self.server.queue.jobs = {}
        patch = mock.patch.object(ciq, "POLICY", self.path)
        patch.start()
        self.addCleanup(patch.stop)

    def write(self, text):
        with open(self.path, "w") as stream:
            stream.write(text)
        os.utime(self.path, ns=(len(self.rows) + 1, len(self.rows) + 1))

    def reload(self):
        ciq.Server.reload_policy(self.server)
        return self.server.queue.policy["mode"]

    def test_an_unreadable_policy_keeps_the_last_good_one(self):
        self.write(json.dumps({"mode": "order", "fresh_s": 30}))
        self.assertEqual(self.reload(), "order")
        for text in ("{not json", "[1, 2]", ""):
            with self.subTest(text=text):
                self.write(text)
                self.assertEqual(self.reload(), "order")
                self.assertEqual(self.server.queue.policy["fresh_s"], 30)
                self.assertEqual((self.rows[-1]["ev"], self.rows[-1]["kept_mode"]), ("policy_error", "order"))

    def test_a_dangling_link_keeps_the_last_good_one(self):
        self.write(json.dumps({"mode": "order"}))
        self.reload()
        os.unlink(self.path)
        os.symlink(os.path.join(self.dir, "policies", "gone.json"), self.path)
        self.assertEqual(self.reload(), "order")
        self.assertEqual(self.rows[-1]["ev"], "policy_error")

    def test_no_file_gives_the_defaults(self):
        self.assertEqual(ciq.load_policy(self.path), ciq.DEFAULT_POLICY)

    def test_a_fixed_file_applies_again(self):
        self.write(json.dumps({"mode": "order"}))
        self.reload()
        self.write("{")
        self.reload()
        self.write(json.dumps({"mode": "off"}))
        self.assertEqual(self.reload(), "off")


class DeadPolicyKeys(unittest.TestCase):
    def test_the_merged_policy_has_no_deleted_top_key(self):
        with tempfile.TemporaryDirectory() as box:
            path = os.path.join(box, "policy.json")
            with open(path, "w") as stream:
                json.dump({"mode": "order", "hold": {"enabled": True}, "yield": {}, "cpu_placement": {},
                           "lease1_cost": {}, "lanes": {"gate": 30}}, stream)
            policy = ciq.load_policy(path)
        self.assertEqual([key for key in policy if ciq.ciq_rules.deleted_top_key(key)], [])
        self.assertEqual((policy["mode"], policy["lanes"]["gate"]), ("order", 30))

    def test_no_default_is_a_deleted_key(self):
        self.assertEqual(ciq.ciq_rules.policy_notes(ciq.DEFAULT_POLICY), [])


class WarmupCoversTheWindow(unittest.TestCase):
    """Keep the reservation until the sampling window reflects the new job's CPU load."""
    setUp, job, report = test_ciq.Placement.setUp, test_ciq.Placement.job, test_ciq.Placement.report

    def sample(self, start, stop, busy):
        for at in range(start, stop, 5):
            self.q.note_placement_sample(self.mac, fit(cpu=busy, cpu_at=at), at)

    def test_a_late_cpu_ramp_does_not_leave_extra_room_after_warmup(self):
        self.q.policy["placement"].update(warmup_s=15, overcommit=1.0)
        running = self.job("running", "gate", 6)
        self.assertEqual(self.report(running, **{self.mac: 0})["turn"], [self.mac])
        self.assertTrue(self.q.take_turn(running, self.mac, self.now))
        self.sample(self.now + 5, self.now + 15, 0)
        waiting = self.job("waiting", "gate", 5)
        self.assertEqual(self.report(waiting, self.now + 15, **{self.mac: 6})["turn"], [])
        self.assertEqual(self.report(waiting, self.now + 20, **{self.mac: 6})["turn"], [])

    def test_grant_counts_until_a_post_warmup_reading_arrives(self):
        self.q.policy["placement"].update(warmup_s=15, overcommit=1.0)
        running = self.job("running", "gate", 6)
        self.assertEqual(self.report(running, **{self.mac: 0})["turn"], [self.mac])
        self.assertTrue(self.q.take_turn(running, self.mac, self.now))
        waiting = self.job("waiting", "gate", 5)
        stale = fit(cpu=0, cpu_at=self.now + 10)
        self.assertEqual(self.q.report(waiting, {self.mac: stale}, self.now + 16, cpu_gate=True)["turn"], [])
        self.assertEqual(self.report(waiting, self.now + 20, **{self.mac: 1})["turn"], [self.mac])

    def test_a_job_counts_in_full_until_the_window_holds_only_readings_after_its_start(self):
        self.q.policy["placement"].update(warmup_s=15, overcommit=1.0)
        start = self.now
        self.sample(start - 40, start, 0)
        running = self.job("running", "gate", 6)
        self.assertEqual(self.report(running, start, **{self.mac: 0})["turn"], [self.mac])
        self.assertTrue(self.q.take_turn(running, self.mac, start))
        self.sample(start + 5, start + 20, 6)
        waiting = self.job("waiting", "gate", 5)
        reply = self.report(waiting, start + 20, **{self.mac: 6})
        self.assertEqual((reply["turn"], reply["deny"].get(self.mac, {}).get("kind")), ([], "cpu"))
        self.sample(start + 25, start + 70, 6)
        smaller = self.job("smaller", "gate", 4)
        self.assertEqual(self.report(smaller, start + 70, **{self.mac: 6})["turn"], [self.mac])


class OwnedFirstQueue(unittest.TestCase):
    """the queue's facts of the owned_first rule (caller task leases, home room, excluded hosts)."""
    NOW = 1000000.0
    FULL = {T("{mini1}"): no(), T("{mini2}"): no()}

    def setUp(self):
        self.q = ciq.Queue(log=lambda row: None)
        self.q.policy["mode"] = "order"
        test_ciq.install_provider(self.q, self.NOW)

    def job(self, name, lane="work", task=7, **extra):
        info = dict({"id": name, "lane": lane, "shape": "o__r|t", "overflow_capable": [P], "submitted_at": self.NOW - 90,
                     "caller_origin": "agent-w1-j%d-ab12cd34.scope" % task, "portable": True, "cpu": 2}, **extra)
        return self.q.hello(info, self.NOW)[0]

    def go(self, job, hosts=None):
        reply = self.q.report(job, self.FULL if hosts is None else hosts, self.NOW, cpu_gate=True)
        return reply["overflow_go"] is not None, reply["overflow_why"]

    def test_the_third_lease_of_one_task_waits_and_other_tasks_and_ci_lanes_do_not(self):
        for name in ("a", "b"):
            job = self.job(name)
            self.assertTrue(self.go(job)[0])
            self.assertTrue(self.q.take(job, P, self.NOW, provider=P))
        self.assertEqual(self.go(self.job("c")), (False, "Lease1 overflow already holds 2 leases of task 7 (per_task 2)"))
        self.assertTrue(self.go(self.job("other", task=8))[0])
        self.assertTrue(self.go(self.job("gate", "gate"))[0])

    def test_two_go_answers_not_yet_taken_count_too(self):
        self.assertTrue(self.go(self.job("a"))[0] and self.go(self.job("b"))[0])
        self.assertFalse(self.go(self.job("c"))[0])

    def test_home_room_keeps_portable_work_off_the_provider(self):
        self.q.home = [{"at": self.NOW - 20, "usage_s": 0.0, "busy": 0, "total": 0, "quota": 16.0, "mem_gb": 4.0,
                        "high_gb": 28.0, "cores": 32},
                       {"at": self.NOW - 1, "usage_s": 38.0, "busy": 100, "total": 1000, "quota": 16.0, "mem_gb": 4.0,
                        "high_gb": 28.0, "cores": 32}]
        self.assertEqual(self.go(self.job("w")), (False, "the home host has measured room for portable work"))
        self.assertTrue(self.go(self.job("pinned", portable=False))[0])
        self.assertTrue(self.go(self.job("release", "release", portable=True))[0])

    def test_a_job_whose_caller_excluded_every_host_waits_in_work_only(self):
        avoided = {T("{mini1}"): {"fit": False, "why": "avoid", "msg": "avoid-host: the caller asked for another host"}}
        self.assertFalse(self.go(self.job("w"), avoided)[0])
        self.assertTrue(self.go(self.job("g", "gate"), avoided)[0])
