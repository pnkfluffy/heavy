"""Heavy's job on an outside runner plug (router/outside_job.py, the plug path of router/heavy.py), against the fake
plug plugs/example/plug.py in script mode. No test opens the live plug folder, the live rest file or the queue."""
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "router"))
import outside  # noqa: E402
import outside_job  # noqa: E402

FAKEPLUG = os.path.join(os.path.dirname(HERE), "plugs", "example", "plug.py")
VALUED = frozenset(("--task", "--host", "-e"))


def end(**fields):
    base = dict(exit=0, stage="copy_back", infra=False, why="", copied=1, env_id="env-1", refused=None,
                out_overflow=False, facts={})
    return outside.End(**dict(base, **fields))


class FakePlugs:
    """Scripted fake plugs in one temporary plug folder. start(name) -> the outside.Plug; script(name, **plan) writes
    what the plug does next; requests(name) are the requests it got."""

    def __init__(self, test):
        self.root = tempfile.mkdtemp(prefix="oj-")
        test.addCleanup(shutil.rmtree, self.root, True)
        self.folder = os.path.join(self.root, "plugs")
        os.mkdir(self.folder, 0o700)
        self.rest_file = os.path.join(self.root, "rest.json")
        self.procs = []
        test.addCleanup(self.stop)

    def stop(self):
        for proc in self.procs:
            if proc.poll() is None:
                proc.kill()
            proc.wait()

    def path(self, name, kind):
        return os.path.join(self.root, "%s.%s" % (name, kind))

    def script(self, name, **plan):
        temporary = self.path(name, "script.tmp")
        with open(temporary, "w") as stream:
            json.dump(plan, stream)
        os.replace(temporary, self.path(name, "script"))

    def start(self, name, **plan):
        self.script(name, **plan)
        socket_path = os.path.join(self.folder, name + ".sock")
        self.procs.append(subprocess.Popen([sys.executable, FAKEPLUG, socket_path, "script", self.path(name, "log"), "0.2",
                                            self.path(name, "script")]))
        deadline = time.monotonic() + 5
        while not os.path.exists(socket_path):
            if time.monotonic() > deadline:
                raise AssertionError("fake plug %s did not start" % name)
            time.sleep(0.02)
        return outside.Plug(name, socket_path)

    def requests(self, name, op=None):
        try:
            with open(self.path(name, "log")) as stream:
                rows = [json.loads(line) for line in stream]
        except OSError:
            return []
        return [row["request"] for row in rows if "request" in row and (op is None or row["op"] == op)]


class RemovedOptions(unittest.TestCase):
    def test_each_removed_flag_and_variable_is_taken_out_and_named(self):
        for argv, environ, kept, names in (
                (["--provider", "x", "--", "true"], {}, ["--", "true"], ["--provider"]),
                (["--provider-size", "large", "-q", "true"], {}, ["-q", "true"], ["--provider-size"]),
                (["--abc-only", "--abc-size", "s", "npm", "test"], {}, ["npm", "test"], ["--abc-only", "--abc-size"]),
                (["where", "--provider", "x", "true"], {}, ["where", "true"], ["--provider"]),
                (["true"], {"COMPUTE_PROVIDER": "x", "COMPUTE_ABC_ONLY": "1", "COMPUTE_ABC_OK": "0", "COMPUTE_PRO_OK": "0"},
                 ["true"], ["COMPUTE_ABC_ONLY", "COMPUTE_PROVIDER"])):
            with self.subTest(argv=argv, environ=environ):
                self.assertEqual(outside_job.removed_options(argv, environ, VALUED), (kept, sorted(n for n in names if n.startswith("C")), names))

    def test_a_value_a_command_word_and_a_subcommand_are_not_options(self):
        for argv in (["--task", "--abc-only", "--", "true"], ["--", "tool", "--provider", "x"], ["tool", "--abc-size", "1"],
                     ["-e", "A=--provider", "true"], ["mirrors", "--provider-size", "large"], ["status"]):
            with self.subTest(argv=argv):
                self.assertEqual(outside_job.removed_options(argv, {"COMPUTE_PROVIDER": ""}, VALUED), (argv, [], []))

    def test_the_notice_is_one_line(self):
        text = outside_job.REMOVED_NOTICE % "--provider, COMPUTE_PROVIDER"
        self.assertEqual(text, "heavy: ignored removed option(s) --provider, COMPUTE_PROVIDER: outside runners start only on "
                               "a queue go; this job runs as a normal job")


class Go(unittest.TestCase):
    ORDER = {"mode": "order", "overflow": "queue"}

    def test_the_old_and_the_new_shape_name_a_plug_and_a_class(self):
        old = {"provider": "fake", "funding": "inc", "account": "a", "why": "full", "source": {"id": "inc-1", "kind": "included"}}
        self.assertEqual(outside_job.go(dict(self.ORDER, overflow_go=old)), ("fake", "inc-1"))
        self.assertEqual(outside_job.go(dict(self.ORDER, overflow_go={"plug": "fake", "class": "small", "why": "full"})), ("fake", "small"))
        both = dict(old, plug="other", **{"class": "small"})
        self.assertEqual(outside_job.go(dict(self.ORDER, overflow_go=both)), ("other", "small"))

    def test_anything_else_is_no_go(self):
        good = {"plug": "fake", "class": "small"}
        for placement in (None, {}, dict(self.ORDER), dict(self.ORDER, overflow_go=None), dict(self.ORDER, overflow_go="fake"),
                          dict(self.ORDER, overflow_go={"plug": "fake"}), dict(self.ORDER, overflow_go={"class": "small"}),
                          dict(self.ORDER, overflow_go={"plug": "Fake", "class": "small"}),
                          dict(self.ORDER, overflow_go={"plug": "../x", "class": "small"}),
                          dict(self.ORDER, overflow_go={"plug": "fake", "class": ""}),
                          dict(self.ORDER, overflow_go={"plug": "fake", "class": 3}),
                          dict(self.ORDER, overflow_go={"plug": "fake", "class": "a" * 42}),
                          dict(self.ORDER, overflow_go={"provider": "fake", "source": "inc-1"}),
                          dict(self.ORDER, overflow_go={"provider": "fake", "source": {"id": ["x"]}}),
                          {"mode": "advise", "overflow": "queue", "overflow_go": good},
                          {"mode": "order", "overflow": "client", "overflow_go": good}):
            with self.subTest(placement=placement):
                self.assertIsNone(outside_job.go(placement))


class Needs(unittest.TestCase):
    def test_the_object_has_the_contract_fields_and_no_local_only(self):
        found = outside_job.needs(os_filter="linux", cpus=4.0, mem_gib=6.5, capabilities={"java", "browser"}, browser=True,
                                  docker=False, services=False, timing_sensitive=False, whole_host=False, git="commit",
                                  commit="c" * 40, repo="acme/app", node="22", gate=True)
        self.assertEqual(found, {"os": "linux", "arch": None, "cpus": 4, "mem_gib": 6.5, "disk_gib": None,
                                 "capabilities": ["browser", "java"], "browser": True, "docker": False, "services": False,
                                 "secret_env": False, "timing_sensitive": False, "whole_host": False, "git": "commit",
                                 "commit": "c" * 40, "repo": "acme/app", "node": "22", "gate": True})
        self.assertEqual(json.loads(json.dumps(found)), found)
        empty = outside_job.needs(None, 0, None, None, False, False, False, False, False, "none", None, None, None, False)
        self.assertEqual((empty["os"], empty["cpus"], empty["mem_gib"], empty["capabilities"], empty["git"]), (None, 1, None, [], "none"))

    def test_the_caller_switch_is_named_after_the_plug(self):
        self.assertEqual(outside_job.switch("fake-1.b", "OVERFLOW"), "COMPUTE_FAKE_1_B_OVERFLOW")

    def test_a_secret_name_in_the_environment(self):
        self.assertTrue(outside_job.secret_environment({"NPM_TOKEN": "x"}))
        self.assertTrue(outside_job.secret_environment({"db_password": "x"}))
        self.assertFalse(outside_job.secret_environment({"CI": "1", "NODE_OPTIONS": "x"}))


class RefusalBackoff(unittest.TestCase):
    def test_transient_reasons_have_capped_backoff_through_fifty_refusals(self):
        environ = {}
        now = 1000.0
        reasons = ("12 jobs on Fake or with a Fake go (limit 12)", "claim refused: no_capacity",
                   "claim refused: lease_cleaning", "claim refused: router_http_429",
                   "claim refused: router_http_503", "claim refused: claim_timeout",
                   "start: claim refused: ci_snapshot_unavailable", "plug slow", "plug resting", "ciq_refused_take",
                   "start refused: root /job changed its mount during the check",
                   "start refused: file data is unreadable (EIO)", "the runner is busy")
        self.assertIsNone(outside_job.may_ask(environ, now, "fake"))
        for count in range(1, 51):
            why = reasons[(count - 1) % len(reasons)]
            with self.subTest(count=count, why=why):
                outside_job.count_refusal(environ, now, "fake", why)
                self.assertEqual(environ[outside_job.REFUSALS_ENV], str(count))
                now += 60 if count == 1 else 120
                self.assertEqual(outside_job.may_ask(environ, now - 1, "fake"), "retry_backoff")
                self.assertIsNone(outside_job.may_ask(environ, now, "fake"))
        self.assertEqual(set(environ), {"HEAVY_OUTSIDE_REFUSALS", "HEAVY_OUTSIDE_RETRY_NOT_BEFORE"})

    def test_re_exec_keeps_a_legacy_count_and_finite_deadline(self):
        carried = {"HEAVY_OUTSIDE_REFUSALS": "3", "HEAVY_OUTSIDE_RETRY_NOT_BEFORE": "500.0"}
        self.assertEqual(outside_job.may_ask(carried, 499.0, "fake"), "retry_backoff")
        self.assertIsNone(outside_job.may_ask(carried, 500.0, "fake"))
        outside_job.count_refusal(carried, 500.0, "fake", "claim refused: no_capacity")
        self.assertEqual(carried[outside_job.REFUSALS_ENV], "4")
        self.assertEqual(outside_job.may_ask(carried, 619.0, "fake"), "retry_backoff")
        self.assertIsNone(outside_job.may_ask(carried, 620.0, "fake"))

    def test_a_fresh_interpreter_uses_the_same_retry_clock(self):
        carried = {}
        now = outside_job.retry_clock()
        outside_job.count_refusal(carried, now, "fake", "claim refused: no_capacity")
        script = (
            "import json, os, outside_job\n"
            "now = outside_job.retry_clock()\n"
            "deadline = float(os.environ[outside_job.NOT_BEFORE_ENV])\n"
            "print(json.dumps([now, outside_job.may_ask(os.environ, now, 'fake'), "
            "outside_job.may_ask(os.environ, deadline, 'fake')]))\n"
        )
        child = subprocess.run([sys.executable, "-B", "-c", script], cwd=os.path.dirname(outside_job.__file__),
                               env=carried, capture_output=True, text=True, check=True)
        child_now, before, at_deadline = json.loads(child.stdout)
        self.assertLessEqual(now, child_now)
        self.assertLessEqual(child_now, outside_job.retry_clock())
        self.assertLess(child_now - now, 60)
        self.assertEqual((before, at_deadline), ("retry_backoff", None))

    def test_malformed_re_exec_marks_fail_closed(self):
        for key, values in (("HEAVY_OUTSIDE_REFUSALS", ("x", "-1")),
                            ("HEAVY_OUTSIDE_RETRY_NOT_BEFORE", ("soon", "nan", "inf", "-inf", "-1")),
                            ("HEAVY_OUTSIDE_REFUSED_fake", ("", "unexpected"))):
            for value in values:
                with self.subTest(key=key, value=value):
                    self.assertEqual(outside_job.may_ask({key: value}, 9e9, "fake"), "permanent_refusal")

    def test_a_permanent_refusal_stops_asking_only_that_plug(self):
        reasons = ("the runner is linux, the job needs darwin", "the runner has no Docker",
                   "the runner starts no services", "host capability: browser", "Node 24 missing from the runner profile",
                   "Node >=22.23.4 <23 missing from the runner profile",
                   "no Git mirror for the caller's tree (seed is off)", "lease_memory_too_small",
                   "unsupported_environment_path", "start: claim refused: browser_isolation_required",
                   "not eligible: macOS-only tool", "claim refused: not eligible: tool not on Fake: swift",
                   "start refused: argv", "argv must be a list of strings",
                   "claim refused: argv must be a list of strings")
        for why in reasons:
            with self.subTest(why=why):
                environ = {}
                outside_job.count_refusal(environ, 1000.0, "fake", why)
                carried = dict(environ)
                self.assertEqual(outside_job.may_ask(carried, 9e9, "fake"), "permanent_refusal")
                self.assertIsNone(outside_job.may_ask(carried, 9e9, "other"))


class RequeueBound(unittest.TestCase):
    def test_the_third_requeue_is_the_last(self):
        env = {}
        self.assertEqual([outside_job.count_requeue(env) for _ in range(4)], [False, False, True, True])
        self.assertEqual(env[outside_job.REQUEUES_ENV], "3")

    def test_a_count_that_is_no_number_reads_as_the_limit(self):
        for value in ("x", "-4", "1e3"):
            with self.subTest(value=value):
                self.assertTrue(outside_job.count_requeue({outside_job.REQUEUES_ENV: value}))


class Outcome(unittest.TestCase):
    def test_the_stage_rule_and_each_end(self):
        cases = (
            (end(stage="prepare", exit=98, infra=True, why="day window closed"), False, outside_job.REFUSED),
            (end(stage="prepare", exit=98, infra=True, why="paid run refused", facts={"cancel": "confirmed"}), False, outside_job.REFUSED),
            (end(stage="prepare", exit=98, infra=True), True, outside_job.REQUEUE),
            (end(stage="transfer_in", exit=98, infra=True, why="upload failed"), True, outside_job.REQUEUE),
            (end(stage="unpack", exit=98, infra=True, facts={"cancel": "unconfirmed"}), True, outside_job.REQUEUE),
            (end(stage="execution", exit=75, refused="remote_ref"), True, outside_job.REMOTE_REF),
            (end(stage="transfer_in", exit=75, refused="remote_ref", why="input sha256 mismatch"), True, outside_job.REMOTE_REF),
            (end(stage="prepare", exit=75, infra=True, refused="remote_ref"), False, outside_job.REMOTE_REF),
            (end(stage="copy_back", exit=0, infra=True, why="copy-back failed: denied path"), True, outside_job.COPY_BACK),
            (end(stage="execution", exit=98, infra=True, why="guest infrastructure", facts={"guest_infra": "slow box: 26 ms"}), True, outside_job.GUEST),
            (end(stage="execution", exit=98, infra=True, why="plug closed the run; cancel confirmed", facts={"cancel": "confirmed"}), True, outside_job.RETRY),
            (end(stage="execution", exit=98, infra=True, why="plug slow; cancel not confirmed", facts={"cancel": "unconfirmed"}), True, outside_job.INFRA),
            (end(stage="execution", exit=98, infra=True, why="OSError: reset"), True, outside_job.INFRA),
            (end(stage="copy_back", exit=98, infra=True, why="guest infrastructure", facts={"cancel": "unconfirmed"}), True, outside_job.INFRA),
            (end(stage="copy_back", exit=0, out_overflow=True), True, outside_job.OVERFLOW),
            (end(stage="execution", exit=124, facts={"timeout": True, "cancel": "confirmed"}), True, outside_job.FINAL),
            (end(stage="copy_back", exit=1), True, outside_job.FINAL),
            (end(), True, outside_job.FINAL),
        )
        for one, accepted, expected in cases:
            with self.subTest(end=one):
                self.assertEqual(outside_job.outcome(one, accepted), expected)

    def test_output_that_heavy_could_not_hold_is_an_overflow_whatever_the_plug_says(self):
        self.assertEqual(outside_job.outcome(end(), True, held_overflow=True), outside_job.OVERFLOW)
        self.assertEqual(outside_job.outcome(end(exit=1, stage="execution"), True, held_overflow=True), outside_job.OVERFLOW)
        self.assertEqual(outside_job.outcome(end(stage="transfer_in", exit=98, infra=True), True, held_overflow=True), outside_job.REQUEUE)

    def test_an_unconfirmed_cancel_is_read_from_the_facts(self):
        self.assertTrue(outside_job.cancel_unconfirmed(end(facts={"cancel": "unconfirmed"})))
        self.assertFalse(outside_job.cancel_unconfirmed(end(facts={"cancel": "confirmed"})))
        self.assertFalse(outside_job.cancel_unconfirmed(end()))

    def test_a_deadline_end_is_a_timeout_and_a_command_exit_124_is_not(self):
        self.assertTrue(outside_job.timed_out(end(exit=124, stage="execution", facts={"timeout": True})))
        self.assertTrue(outside_job.timed_out(end(exit=124, stage="execution", why="deadline_s 600 passed: the plug cancelled the command")))
        self.assertFalse(outside_job.timed_out(end(exit=124, stage="copy_back")))
        self.assertFalse(outside_job.timed_out(end(exit=98, infra=True, facts={"timeout": True})))


class HeldOutput(unittest.TestCase):
    def streams(self):
        return {1: io.StringIO(), 2: io.StringIO()}

    def test_held_output_reaches_the_streams_only_with_emit_and_in_order(self):
        with tempfile.TemporaryDirectory() as folder:
            streams = self.streams()
            out = outside_job.Output(os.path.join(folder, "held"))
            out.write(1, b"one\n", streams)
            out.write(2, b"warn\n", streams)
            out.write(1, b"two\n", streams)
            self.assertEqual((streams[1].getvalue(), streams[2].getvalue()), ("", ""))
            out.emit(streams)
            out.emit(streams)
            self.assertEqual((streams[1].getvalue(), streams[2].getvalue()), ("one\ntwo\n", "warn\n"))

    def test_live_output_is_written_at_once(self):
        streams = self.streams()
        out = outside_job.Output()
        out.write(1, b"now\n", streams)
        self.assertEqual(streams[1].getvalue(), "now\n")
        out.emit(streams)
        self.assertEqual(streams[1].getvalue(), "now\n")

    def test_output_over_the_cap_is_an_overflow_and_is_not_kept(self):
        with tempfile.TemporaryDirectory() as folder:
            streams = self.streams()
            out = outside_job.Output(os.path.join(folder, "held"), cap=6)
            out.write(1, b"1234", streams)
            out.write(1, b"5678", streams)
            out.write(1, b"9", streams)
            self.assertTrue(out.overflow)
            out.emit(streams)
            self.assertEqual(streams[1].getvalue(), "1234")


class Scripted(unittest.TestCase):
    """The fake plug's script mode through the client: what heavy's run path gets for each script."""

    NEEDS = outside_job.needs("linux", 2, None, [], False, False, False, False, False, "none", None, None, None, False)

    def setUp(self):
        self.plugs = FakePlugs(self)

    def run_job(self, plug, **more):
        offer = outside.offer(plug, {"job": "j-1", "lane": "work", "kind": "test", "project": "demo", "age_s": 1,
                                     "local_room": False}, self.NEEDS, rest_file=self.plugs.rest_file)
        self.assertTrue(offer.take, offer.why)
        events = []
        with tempfile.TemporaryDirectory() as root:
            run = outside_job.start_request("j-1", "J1", offer, self.NEEDS, root, [], [".env"], ".", ["true"], {}, {}, [],
                                            False, "22", None, None, None, None, 60, time.time())
            return offer, outside.start(plug, dict(run, **more), events.append, rest_file=self.plugs.rest_file), events

    def test_a_scripted_run_sends_the_contract_fields_and_the_ticket_of_its_offer(self):
        plug = self.plugs.start("fake", events=[{"ev": "phase", "name": "execution"}, {"ev": "out", "fd": 1, "text": "hi\n"}])
        offer, found, events = self.run_job(plug)
        self.assertEqual((found.exit, found.stage, found.infra), (0, "copy_back", False))
        self.assertEqual([event["ev"] for event in events], ["accepted", "phase", "out"])
        request = self.plugs.requests("fake", "start")[0]
        fields = ("job", "job_id", "ticket", "class", "require", "needs", "root", "files", "never_sync_globs", "rel_cwd", "argv",
                  "env", "env_paths", "pulls", "pull_changed", "default_node", "output_root", "output_env_paths", "remote_ref",
                  "git_commit", "git_refs", "git_index", "node_heap_gib", "deadline_s", "out_cap_bytes", "queued_at")
        self.assertEqual(sorted(set(request) - {"op", "v"}), sorted(fields))
        self.assertEqual((request["ticket"], request["class"], request["require"]), (offer.ticket, offer.cls, {"cost": "free"}))
        self.assertEqual(request["needs"], self.plugs.requests("fake", "offer")[0]["needs"])
        self.assertEqual(request["out_cap_bytes"], 64 << 20)

    def test_a_start_role_plug_refuses_the_start_as_an_answer(self):
        plug = self.plugs.start("fake", refuse="Fake plug on this host has no money state, so it starts nothing")
        _, found, events = self.run_job(plug)
        self.assertEqual((found.stage, events, outside_job.outcome(found, accepted=False)), ("prepare", [], outside_job.REFUSED))
        self.assertFalse(outside.resting(plug, self.plugs.rest_file))                # an answer: the plug does not rest

    def test_a_second_start_with_the_same_ticket_is_refused(self):
        plug = self.plugs.start("fake")
        offer, first, _ = self.run_job(plug)
        again = outside.start(plug, {"job": "j-1", "ticket": offer.ticket, "deadline_s": 60}, lambda event: None,
                              rest_file=self.plugs.rest_file)
        self.assertEqual((first.exit, again.stage, again.why), (0, "prepare", "start needs a live ticket from this plug's offer"))

    def test_a_closed_run_with_an_unconfirmed_cancel_is_final_infra(self):
        plug = self.plugs.start("fake", events=[{"ev": "phase", "name": "execution"}], close=True, confirmed=False)
        _, found, events = self.run_job(plug)
        self.assertEqual((found.stage, found.facts["cancel"], outside_job.outcome(found, True)), ("execution", "unconfirmed", outside_job.INFRA))

    def test_a_paid_accepted_ends_at_prepare_before_the_callback(self):
        plug = self.plugs.start("fake", cost="paid")
        _, found, events = self.run_job(plug)
        self.assertEqual((found.stage, events, outside_job.outcome(found, accepted=bool(events))), ("prepare", [], outside_job.REFUSED))

    def test_a_machine_name_with_a_nul_or_a_line_break_is_an_invalid_reply(self):
        for number, machine in enumerate(("m-1\nfake gate red final job=FORGED", "box\0-x", "m-1\r")):
            with self.subTest(machine=machine):
                plug = self.plugs.start("fake%d" % number, machine=machine, events=[{"ev": "phase", "name": "execution"}])
                _, found, events = self.run_job(plug)
                self.assertEqual((found.stage, found.infra, found.why, events), ("prepare", True, "plug reply invalid: accepted.machine", []))

    def test_an_end_with_a_fact_of_another_type_is_an_invalid_reply(self):
        good = {"machine": "m-1", "cpu_model": "x", "copy_in_s": 1.5, "warm": True, "seed": {}, "resources": {},
                "phases": {"command_s": 2}, "guest_infra": "slow box", "remote_ref": {"reason": "r"}}
        plug = self.plugs.start("fake", end={"facts": good})
        _, found, _ = self.run_job(plug)
        self.assertEqual((found.exit, found.infra, found.facts["phases"]), (0, False, {"command_s": 2}))
        for name, bad in (("phases", "xx"), ("phases", [["command_s", 1]]), ("phases", {"command_s": "1"}), ("machine", {"x": 1}),
                          ("machine", "m\n1"), ("warm", "yes"), ("seed", [1]), ("guest_infra", 5), ("cancel", "maybe"),
                          ("timeout", 1), ("copy_in_s", -1)):
            with self.subTest(name=name, bad=bad):
                self.plugs.script("fake", end={"facts": {name: bad}})
                _, found, _ = self.run_job(plug)
                self.assertTrue(found.infra)
                self.assertTrue(found.why.startswith("plug reply invalid: end.facts"), found.why)

    def test_an_abort_from_the_callback_closes_the_run(self):
        plug = self.plugs.start("fake", events=[{"ev": "beat"}] * 3)
        offer = outside.offer(plug, {"job": "j-2"}, self.NEEDS, rest_file=self.plugs.rest_file)

        def leave(event):
            raise outside_job.Abort("previously_failed_machine")
        with self.assertRaises(outside_job.Abort):
            outside.start(plug, {"job": "j-2", "ticket": offer.ticket, "deadline_s": 60}, leave, rest_file=self.plugs.rest_file)


class ClientHardening(unittest.TestCase):
    def test_f16_an_offer_never_shows_its_ticket(self):
        offer = outside.Offer(True, "", "free", 1.0, "small", 20.0, "secret-ticket-1")
        for text in (repr(offer), str(offer), "%s" % (offer,), "%r" % ([offer],), repr({"offer": offer})):
            self.assertNotIn("secret-ticket-1", text)
        self.assertIn("ticket=<set>", repr(offer))
        self.assertEqual(offer.ticket, "secret-ticket-1")

    def test_f12_a_bad_grace_sends_nothing(self):
        plug = outside.Plug("none", "/nonexistent/none.sock")
        for grace in (-1, float("nan"), float("inf"), "5", True):
            found = outside.start(plug, {"deadline_s": 60}, lambda event: None, grace_s=grace, rest_file="/nonexistent/rest.json")
            self.assertEqual((found.stage, found.infra, found.why), ("prepare", True, "start needs a finite grace_s that is not negative"), grace)


if __name__ == "__main__":
    unittest.main()
