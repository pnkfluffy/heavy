"""The outside runner contract: router/outside.py against the example plug plugs/example/plug.py.

Every case of tests/fixtures/outside-cases.json has one test_case_<id> here; a plug's own suite runs the same file
against its real plug code and pins the same sha256 (CASES_SHA256)."""
import contextlib
import hashlib
import io
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "router"))
import outside  # noqa: E402
import system_config

FAKEPLUG = os.path.join(os.path.dirname(HERE), "plugs", "example", "plug.py")
CASE_FILE = os.path.join(HERE, "fixtures", "outside-cases.json")
CASES_SHA256 = "522365dc3dafa8dacce74040acadb656d47bbd9665cb0ee1cc94aa8cc5819fdf"
JOB = {"job": "j-1", "lane": "work", "kind": "test", "project": "demo", "age_s": 30}
NEEDS = {"os": "linux", "arch": "x86_64", "cpus": 2, "mem_gib": 4, "disk_gib": 10, "capabilities": [],
         "browser": False, "docker": False, "services": [], "secret_env": [], "timing_sensitive": False,
         "whole_host": False, "git": "none", "commit": None, "repo": None, "node": None, "gate": False}
RUN = {"job": "j-1", "job_id": "j-1", "ticket": "t-none", "class": "small", "needs": NEEDS, "root": "/nonexistent",
       "files": [], "rel_cwd": ".", "argv": ["true"], "env": {}, "never_sync_globs": [".env", "*.pem"],
       "deadline_s": 60}


def wait_for(predicate, seconds=5.0):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return False


class Contract(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="op-")
        self.addCleanup(shutil.rmtree, self.root, True)
        self.folder = os.path.join(self.root, "plugs")
        os.mkdir(self.folder, 0o700)
        self.log = os.path.join(self.root, "log")
        self.rest_file = os.path.join(self.root, "rest.json")
        self.plug = outside.Plug("fake", os.path.join(self.folder, "fake.sock"))
        self.procs = []
        self.addCleanup(self.stop_all)

    def stop_all(self):
        for proc in self.procs:
            if proc.poll() is None:
                proc.kill()
            proc.wait()

    def spawn(self, mode):
        before = len(self.events("listening"))
        proc = subprocess.Popen([sys.executable, "-I", FAKEPLUG, self.plug.path, mode, self.log, "0.2"])
        self.procs.append(proc)
        self.assertTrue(wait_for(lambda: len(self.events("listening")) > before), "fake plug listens")
        return proc

    def events(self, name=None):
        try:
            with open(self.log) as handle:
                rows = [json.loads(line) for line in handle]
        except OSError:
            return []
        return [row for row in rows if name is None or name in (row.get("ev"), row.get("op"))]

    def offer(self, **kwargs):
        return outside.offer(self.plug, JOB, NEEDS, rest_file=self.rest_file, **kwargs)

    def quote(self, job=None, **kwargs):
        return outside.quote(self.plug, job or JOB, NEEDS, rest_file=self.rest_file, **kwargs)

    def start(self, run=None, **kwargs):
        kwargs.setdefault("first_event_s", 2.0)
        kwargs.setdefault("beat_s", 1.0)
        kwargs.setdefault("cancel_s", 2.0)
        seen = []
        end = outside.start(self.plug, run or RUN, seen.append, rest_file=self.rest_file, **kwargs)
        return end, seen

    def assert_answer(self, end, why):
        """A plug's end at prepare is an answer: back to the queue, and the plug does not rest."""
        self.assertEqual((end.stage, end.infra, end.why), ("prepare", True, why))
        self.assertFalse(outside.resting(self.plug, self.rest_file))

    # ---- the case file ---------------------------------------------------------------------------------------
    def test_every_case_has_a_test(self):
        with open(CASE_FILE) as handle:
            ids = {case["id"] for case in json.load(handle)["cases"]}
        tests = {name[len("test_case_"):] for name in dir(self) if name.startswith("test_case_")}
        self.assertEqual(ids, tests)

    def test_cases_checksum(self):
        with open(CASE_FILE, "rb") as handle:
            self.assertEqual(hashlib.sha256(handle.read()).hexdigest(), CASES_SHA256,
                             "outside-cases.json changed: update CASES_SHA256 here and in every plug's suite")

    # ---- a good plug -----------------------------------------------------------------------------------------
    def test_good_plug(self):
        self.spawn("ok")
        self.assertEqual(outside.plugs(self.folder, ["fake"]), [self.plug])
        self.assertEqual(outside.hello(self.plug).health, "ok")
        self.assertEqual(outside.status(self.plug)["busy"], 0)
        found = self.offer()
        self.assertEqual(found._replace(ticket=""), outside.Offer(True, "", "free", 30.0, "small", 20.0))
        self.assertTrue(found.ticket)
        end, seen = self.start()
        self.assertEqual((end.exit, end.stage, end.infra, end.copied, end.env_id), (0, "copy_back", False, 1, "env-1"))
        self.assertEqual([e["data"] for e in seen if e["ev"] == "out"], [b"hello\n"])
        self.assertEqual(self.events("start")[0]["request"]["require"], {"cost": "free"})

    def test_drain_stops_new_jobs_until_it_ends_and_an_old_plug_does_not_know_it(self):
        self.spawn("ok")
        self.assertEqual(outside.drain(self.plug, 60), 0)
        self.assertEqual((self.offer().take, self.offer().why), (False, "plug draining"))
        self.assertEqual(self.quote().why, "plug draining")
        end, _ = self.start()
        self.assert_answer(end, "plug draining")
        self.assertEqual(outside.status(self.plug)["busy"], 0)
        self.assertEqual(outside.drain(self.plug, 0), 0)
        self.assertTrue(self.offer().take)
        self.stop_all()
        self.spawn("old")
        self.assertIsNone(outside.drain(self.plug, 60))
        self.assertTrue(self.offer().take, "a plug without drain keeps taking jobs")

    def test_a_callers_site_file_cannot_register_a_plug(self):
        import site_config
        modules = os.path.join(self.root, "modules")
        os.makedirs(os.path.join(modules, "fake"))
        callers = os.path.join(self.root, "caller-site.json")
        with open(callers, "w") as handle:
            json.dump({"outside_runners": {"plugs": {"fake": ["here"]}}}, handle)
        with mock.patch.dict(os.environ, {site_config.ENV: callers}):
            self.assertEqual(site_config.source(), callers)
            self.assertNotEqual(site_config.source(caller=False), callers)
            self.assertEqual(outside.registered(site_config.load(callers), "here", modules), ["fake"],
                             "the file would register the plug if heavy read it")
            self.assertEqual(outside.registered(None, "here", modules),
                             outside.registered(site_config.load(site_config.source(caller=False)), "here", modules))
            self.assertNotIn("fake", outside.registered(None, "here", modules))
            self.spawn("ok")
            self.assertEqual(outside.plugs(self.folder), [], "a socket is there, and the caller's file names it: no plug")
        self.assertEqual(outside.plugs(self.folder, ["fake"]), [self.plug])

    # ---- the contract cases ----------------------------------------------------------------------------------
    def test_case_absent(self):
        self.assertEqual(outside.plugs(self.folder, ["fake"]), [])
        self.assertEqual(outside.plugs(os.path.join(self.root, "missing"), ["fake"]), [])
        self.assertEqual(self.offer(), outside.Offer(False, "plug absent", "free", 0.0, "", 0.0))
        self.assertFalse(outside.resting(self.plug, self.rest_file), "an absent plug is not a strike")
        end, _ = self.start()
        self.assertEqual((end.stage, end.infra, end.exit), ("prepare", True, outside.INFRA_EXIT))
        self.spawn("ok")
        os.chmod(self.folder, 0o755)
        self.assertEqual(outside.plugs(self.folder, ["fake"]), [], "a folder others can read is not used")
        os.chmod(self.folder, 0o700)
        os.symlink(self.plug.path, os.path.join(self.folder, "link.sock"))
        self.assertEqual(outside.plugs(self.folder, ["fake", "link"]), [self.plug], "a symlinked socket is not a plug")
        self.assertEqual(outside.plugs(self.folder, []), [], "a socket of a plug that is not registered is ignored")
        self.assertEqual(outside.plugs(self.folder, ["other"]), [])

    def test_case_slow(self):
        self.spawn("slow")
        for strike in range(outside.STRIKES):
            began = time.monotonic()
            self.assertEqual(self.offer().why, "plug slow")
            self.assertLess(time.monotonic() - began, 1.0)
        began = time.monotonic()
        self.assertEqual(self.offer().why, "plug resting")
        self.assertLess(time.monotonic() - began, 0.1)
        self.assertEqual(len(self.events("offer")), outside.STRIKES, "a resting plug is not asked")
        with self.assertRaises(outside.PlugError) as caught:
            outside.hello(self.plug, timeout_s=0.3)
        self.assertEqual(caught.exception.kind, "slow")

    def test_case_invalid_reply(self):
        self.spawn("invalid")
        found = self.offer()
        self.assertFalse(found.take)
        self.assertTrue(found.why.startswith("plug reply invalid"), found.why)

    def test_case_unknown_v(self):
        self.spawn("v2")
        found = self.offer()
        self.assertFalse(found.take)
        self.assertEqual(found.why, "plug reply invalid: v is 2")
        end, _ = self.start()
        self.assertEqual((end.stage, end.infra), ("prepare", True))
        self.assertTrue(outside.resting(self.plug, self.rest_file), "a broken start rests the plug")

    def test_case_paid_offer(self):
        self.spawn("paid")
        found = self.offer()
        self.assertFalse(found.take)
        self.assertTrue(found.why.startswith("paid offer refused"), found.why)
        self.assertEqual(self.offer(allow_paid=True).cost, "paid")
        end, _ = self.start()
        self.assertEqual((end.stage, end.infra, end.facts["cancel"]), ("prepare", True, "confirmed"))
        self.assertTrue(end.why.startswith("paid run refused"), end.why)
        self.assertEqual(len(self.events("released")), 1)
        self.assertEqual(self.events("start")[0]["request"]["require"], {"cost": "free"})

    def test_case_no_beat(self):
        self.spawn("silent")
        began = time.monotonic()
        end, seen = self.start(beat_s=0.5)
        self.assertGreaterEqual(time.monotonic() - began, 0.5)
        self.assertEqual((end.stage, end.infra, end.exit), ("transfer_in", True, outside.INFRA_EXIT))
        self.assertEqual(end.facts["cancel"], "confirmed")
        self.assertEqual([e["ev"] for e in seen], ["accepted", "phase"])

    def test_case_plug_restart(self):
        first = self.spawn("crash")
        replacement = []

        def restart(event):
            if event["ev"] == "phase" and event["name"] == "execution":
                first.wait(5)
                replacement.append(self.spawn("ok"))
        end = outside.start(self.plug, RUN, restart, first_event_s=2.0, beat_s=1.0, cancel_s=2.0,
                            rest_file=self.rest_file)
        self.assertEqual(len(replacement), 1, "a second plug process served the cancel")
        self.assertEqual((end.stage, end.infra, end.facts["cancel"]), ("execution", True, "unconfirmed"))
        self.assertEqual(len(self.events("cancel")), 1)

    def test_case_heavy_dies(self):
        self.spawn("hold")
        child = subprocess.Popen([sys.executable, "-I", "-c", (
            "import json, sys; sys.path.insert(0, sys.argv[1]); import outside; "
            "outside.start(outside.Plug('fake', sys.argv[2]), json.loads(sys.argv[3]), lambda e: None, "
            "rest_file=sys.argv[4])"), os.path.join(os.path.dirname(HERE), "router"), self.plug.path,
            json.dumps(RUN), self.rest_file])
        self.procs.append(child)
        self.assertTrue(wait_for(lambda: self.events("accepted")), "the run started")
        child.send_signal(signal.SIGKILL)
        child.wait()
        self.assertTrue(wait_for(lambda: self.events("released")), "the plug released the machine")
        self.assertEqual(self.events("released")[0]["lease"], self.events("accepted")[0]["lease"])

    def test_case_out_before_phase(self):
        self.spawn("outcrash")
        end, seen = self.start()
        self.assertEqual([e["ev"] for e in seen], ["accepted", "out"])
        self.assertEqual((end.stage, end.infra, end.facts["cancel"]), ("execution", True, "unconfirmed"))

    def test_case_slow_claim(self):
        self.spawn("slowclaim")
        end, _ = self.start(first_event_s=0.5, beat_s=0.5)
        self.assertEqual((end.exit, end.infra), (0, False))
        self.spawn("claimforever")
        began = time.monotonic()
        end, _ = self.start(first_event_s=0.5, beat_s=0.5, accept_max_s=1.0)
        self.assertEqual((end.stage, end.infra, end.why), ("prepare", True, "plug slow"))
        self.assertLess(time.monotonic() - began, 1.5)

    def test_case_no_ticket(self):
        self.spawn("noticket")
        self.assertEqual(self.offer(), outside.Offer(False, "plug reply invalid: offer.ticket", "free", 0.0, "", 0.0))
        self.spawn("ticket")
        self.assert_answer(self.start()[0], "start needs a live ticket from this plug's offer")
        run = dict(RUN, ticket=self.offer().ticket)
        self.assertEqual(self.start(run)[0].exit, 0)
        self.assert_answer(self.start(run)[0], "start needs a live ticket from this plug's offer")

    def test_case_ticket_money_no(self):
        self.spawn("refuse")
        self.assert_answer(self.start()[0], "Fake day window: 3 free day starts (closed; opens at 20)")

    def test_case_root_outside(self):
        self.spawn("refuse")
        run = dict(RUN, root="/elsewhere", output_root="/elsewhere/out")
        self.assert_answer(self.start(run)[0], "Fake day window: 3 free day starts (closed; opens at 20)")
        sent = self.events("start")[0]["request"]
        self.assertEqual((sent["root"], sent["output_root"]), ("/elsewhere", "/elsewhere/out"))

    def test_case_denied_file(self):
        self.spawn("ok")
        self.start()
        self.assertEqual(self.events("start")[0]["request"]["never_sync_globs"], [".env", "*.pem"])

    def test_case_deadline(self):
        self.spawn("beatforever")
        began = time.monotonic()
        end, _ = self.start(dict(RUN, deadline_s=0.5), beat_s=1.0)
        took = time.monotonic() - began
        self.assertEqual((end.exit, end.stage, end.infra, end.facts["timeout"], end.facts["cancel"]),
                         (outside.TIMEOUT_EXIT, "execution", False, True, "confirmed"))
        self.assertGreaterEqual(took, 1.0)
        self.assertLess(took, 1.0 + 2.0, "within deadline_s + the default grace (deadline_s) + cancel_s")
        for bad in (None, 0, -1, True, float("inf"), 10 ** 400):
            with self.subTest(deadline_s=bad):
                before = len(self.events("start"))
                end, _ = self.start(dict(RUN, deadline_s=bad))
                self.assertEqual((end.stage, end.why), ("prepare", "start needs a positive deadline_s"))
                self.assertEqual(len(self.events("start")), before, "nothing was sent")

    def test_case_cancel_unconfirmed(self):
        self.spawn("unconfirmed")
        end, _ = self.start(beat_s=0.5)
        self.assertEqual((end.exit, end.stage, end.infra, end.facts["cancel"]),
                         (outside.INFRA_EXIT, "execution", True, "unconfirmed"))
        self.assertFalse(outside.cancel(self.plug, "j-1", "no-such-lease", timeout_s=1.0))

    # ---- quote: the answer of offer, holding nothing ------------------------------------------------------
    def test_case_quote_yes(self):
        self.spawn("ok")
        self.assertEqual(self.quote(), outside.Quote(True, "", "free", 30.0, "small", 20.0))
        sent = self.events("quote")[0]["request"]
        self.assertEqual((sent["op"], sent["v"], sent["needs"]), ("quote", 1, NEEDS))

    def test_case_quote_no(self):
        self.spawn("refuse")
        self.assertEqual(self.quote(), outside.Quote(False, "Fake day window: 3 free day starts (closed; opens at 20)",
                                                     "free", 30.0, "", 20.0))
        self.assertEqual(self.quote().why, self.offer().why, "the why of offer for the same state")

    def test_case_quote_paid(self):
        self.spawn("paid")
        self.assertEqual(self.quote(), outside.Quote(False, "paid offer refused: outside_runners.allow_paid is false",
                                                     "free", 0.0, "", 0.0))
        self.assertEqual(self.quote(allow_paid=True)[:3], (True, "", "paid"))

    def test_case_quote_holds_nothing(self):
        self.spawn("cap1")
        before = outside.status(self.plug)
        for n in range(10):
            self.assertTrue(self.quote(dict(JOB, job="j-%d" % n)).take)
        after = outside.status(self.plug)
        self.assertEqual((after["busy"], after["starts_today"]), (before["busy"], before["starts_today"]))
        self.assertEqual(self.events("start"), [], "a quote starts nothing")

    def test_case_quote_then_offer(self):
        self.spawn("cap1")
        for n in range(100):
            self.assertTrue(self.quote(dict(JOB, job="q-%d" % n)).take)
        found = self.offer()
        self.assertTrue(found.take and found.ticket, found)
        self.assertEqual(outside.status(self.plug)["busy"], 1, "the take holds the one place")
        self.assertEqual(self.quote(dict(JOB, job="q-0")).why, "1 jobs on Fake (limit 1)")

    def test_case_quote_job_only(self):
        self.spawn("ok")
        self.quote(dict(JOB, holding=3, local_room=False, root="/srv/job", files=["a"], argv=["true"], env={"A": "1"},
                        ticket="t", output_root="/srv/job"))
        sent = self.events("quote")[0]["request"]
        self.assertEqual(set(sent), {"op", "v", "needs", "holding", "local_room"} | set(JOB))

    def test_case_quote_unknown_op(self):
        self.spawn("old")
        for _ in range(outside.STRIKES + 1):
            self.assertIsNone(self.quote())
        self.assertFalse(outside.resting(self.plug, self.rest_file), "an unknown op is not a strike")
        self.assertEqual(self.events("offer"), [], "no offer in its place")
        self.assertTrue(self.offer().take, "the old plug still answers offer")

    def test_case_beat_live(self):
        self.spawn("live")
        end, seen = self.start()
        self.assertEqual((end.exit, end.stage, end.infra), (0, "copy_back", False), "bad live values end no run")
        self.assertEqual([event["live"] for event in seen if event["ev"] == "beat"],
                         [{"cpu_pct": 42.5, "mem_pct": 25.0, "mem_used_gb": 4.0, "mem_limit_gb": 16.0, "cpus": 8},
                          {"mem_limit_gb": 16}, {}],
                         "only the valid numbers stay; a live that is not an object and a beat without live are not given")
        self.spawn("ok")
        end, seen = self.start()
        self.assertEqual((end.exit, [event["ev"] for event in seen if event["ev"] == "beat"]), (0, []),
                         "a plug that sends no live: its beats reach no caller, as before")


class Parts(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="op-")
        self.addCleanup(shutil.rmtree, self.root, True)
        self.rest_file = os.path.join(self.root, "state", "rest.json")
        self.plug = outside.Plug("fake", os.path.join(self.root, "fake.sock"))

    def test_strikes_expire(self):
        self.assertFalse(outside.strike(self.plug, self.rest_file, now=1000.0))
        self.assertFalse(outside.strike(self.plug, self.rest_file, now=1100.0))
        self.assertFalse(outside.strike(self.plug, self.rest_file, now=1000.0 + outside.STRIKE_WINDOW_S + 1))
        self.assertTrue(outside.strike(self.plug, self.rest_file, now=1000.0 + outside.STRIKE_WINDOW_S + 2))
        self.assertTrue(outside.resting(self.plug, self.rest_file, now=1400.0))
        self.assertFalse(outside.resting(self.plug, self.rest_file, now=1400.0 + outside.REST_S + 2))

    def test_rest_file_is_shared(self):
        outside.rest(self.plug, 60, self.rest_file, now=0.0)
        self.assertTrue(outside.resting(self.plug, self.rest_file, now=30.0))
        self.assertFalse(outside.resting(outside.Plug("other", "x"), self.rest_file, now=30.0))

    def test_only_a_plug_registered_for_this_host_is_listed(self):
        modules = os.path.join(self.root, "modules")
        for name in ("fake", "elsewhere", "Bad", "listless"):
            os.makedirs(os.path.join(modules, name))
        os.symlink(os.path.join(modules, "fake"), os.path.join(modules, "linked"))

        def names(plugs, host="here"):
            return outside.registered({"outside_runners": {"plugs": plugs}}, host, modules)
        self.assertEqual(names({"fake": ["here", "there"], "elsewhere": ["there"]}), ["fake"])
        self.assertEqual(names({"fake": ["here"]}, host="there"), [])
        self.assertEqual(names({"Bad": ["here"], "../x": ["here"], "a/b": ["here"], "": ["here"]}), [])
        self.assertEqual(names({"listless": "here", "fake": None}), [], "a host list must be a list")
        for site in ({}, {"outside_runners": {}}, {"outside_runners": {"plugs": []}}, {"outside_runners": {"plugs": None}}):
            self.assertEqual(outside.registered(site, "here", modules), [])
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            self.assertEqual(names({"nofolder": ["here"], "linked": ["here"]}), [])
            self.assertEqual(names({"nofolder": ["here"]}), [])
        self.assertEqual(stderr.getvalue().count("plug nofolder is registered"), 1, "named once per process")
        self.assertIn("plug linked is registered", stderr.getvalue())

    def test_this_host_is_the_caller_alias_of_the_routing_file_beside_the_site_file(self):
        short = socket.gethostname().split(".")[0].lower()
        with mock.patch.dict(os.environ):
            os.environ.pop("COMPUTE_CALLER", None)
            self.assertEqual(outside.this_host(os.path.join(self.root, "site.json")), short,
                             "no routing file: the short host name")
            folder = os.path.join(self.root, "config")
            os.mkdir(folder)
            site_file = os.path.join(folder, "site.json")
            with open(os.path.join(folder, "routing.json"), "w") as handle:
                json.dump({"callers": {"hosts": {"box-a": {"hostnames": [short.upper() + ".example"]},
                                                 "box-b": {"hostnames": ["other"]}}}}, handle)
            self.assertEqual(outside.this_host(site_file), "box-a")
            os.unlink(os.path.join(folder, "routing.json"))
            self.assertEqual(outside.this_host(site_file), "box-a", "read once per process")
            os.environ["COMPUTE_CALLER"] = "box-b"
            self.assertEqual(outside.this_host(site_file), "box-b")

    def test_the_committed_site_template_registers_no_plug(self):
        site = system_config.read_site(os.path.join(os.path.dirname(HERE), "config", "site.example.json"))
        self.assertEqual(site["outside_runners"]["plugs"], {})

    def test_paid_allowed_is_true_only_for_true(self):
        self.assertFalse(outside.paid_allowed({}))
        self.assertFalse(outside.paid_allowed({"outside_runners": {"allow_paid": "yes"}}))
        self.assertTrue(outside.paid_allowed({"outside_runners": {"allow_paid": True}}))

    def test_site_default_is_free_only(self):
        self.assertFalse(outside.paid_allowed())

    def test_a_callers_site_file_cannot_allow_paid_runs(self):
        """COMPUTE_SITE_CONFIG is the caller's: outside_runners is read only from the release or home site file."""
        from unittest import mock
        import site_config
        installed = site_config.load(next(path for path in site_config.candidates()[-3:] if os.path.isfile(path)))
        caller = os.path.join(self.root, "site.json")
        with open(caller, "w") as stream:
            json.dump(dict(installed, outside_runners={"allow_paid": True}), stream)
        with mock.patch.dict(os.environ, {site_config.ENV: caller}):
            self.assertEqual(site_config.source(), caller)
            self.assertEqual(outside.paid_allowed(), outside.paid_allowed(installed))

    def test_reply_fields_are_checked(self):
        good = {"take": True, "why": None, "cost": "free", "eta_s": 1, "class": "c", "valid_s": 5}
        self.assertEqual(outside._fields(good, outside.OFFER, "offer")["cost"], "free")
        for name, bad in (("take", 1), ("cost", "cheap"), ("eta_s", -1), ("valid_s", True), ("class", 3)):
            with self.subTest(name=name), self.assertRaises(outside.PlugError):
                outside._fields(dict(good, **{name: bad}), outside.OFFER, "offer")

    def test_end_exit_and_copied_are_checked(self):
        good = {"ev": "end", "exit": 0, "stage": "execution", "infra": False, "why": None, "copied": 0,
                "env_id": None, "refused": None, "out_overflow": False, "facts": {}}
        self.assertEqual(outside._event(dict(good, exit=255))["exit"], 255)
        for name, bad in (("exit", -7), ("exit", 256), ("copied", -3)):
            with self.subTest(name=name, value=bad), self.assertRaises(outside.PlugError):
                outside._event(dict(good, **{name: bad}))

    def test_offer_cache_is_bounded(self):
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.addCleanup(server.close)
        server.bind(self.plug.path)
        server.listen(1)

        def answer():
            conn, _ = server.accept()
            with conn:
                conn.recv(65536)
                conn.sendall(json.dumps({"v": 1, "take": True, "why": None, "cost": "free", "eta_s": 0,
                                         "class": "c", "valid_s": 86400, "ticket": "t"}).encode() + b"\n")
        import threading
        thread = threading.Thread(target=answer)
        thread.start()
        found = outside.offer(self.plug, JOB, NEEDS, rest_file=self.rest_file)
        thread.join()
        self.assertEqual(found.valid_s, outside.VALID_MAX_S)


if __name__ == "__main__":
    unittest.main()
