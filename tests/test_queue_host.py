"""the queue on another host than this caller (the move from the laptop to linux1).

- The laptop keeps the status.json that its queue wrote last. heavy must not read that old file as the queue's
  state: it asks the queue over the socket (the forward), as a caller with no file does.
- The watcher's log: a caller that is not the watcher's host reads the fresh tail that the queue's feed keeps.
- A caller that needs the queue's order (ciq_required) and gets no answer keeps waiting, with the client's own words
  for the limit that it used; stdout stays as it was.

This file is in tests/ and not in router/: deploy.py refuses a new file in a managed section after enrollment.
"""
import contextlib
import io
import json
import os
import shutil
import socket
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy  # noqa: E402
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


def answer_once(path, reply):
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(path)
    server.listen(1)

    def serve():
        try:
            conn, _ = server.accept()
            conn.recv(1024)
            conn.sendall((json.dumps(reply) + "\n").encode())
            conn.close()
        except OSError:
            pass
    threading.Thread(target=serve, daemon=True).start()
    return server


class NoProjectReserve(unittest.TestCase):
    """No per-project reserve in heavy. An outside start needs the queue's go that names the
    plug, so a reply without it gets no ask (it fails closed with the queue's own reason)."""

    def test_no_reserve_and_no_go_fails_closed(self):
        with open(heavy.__file__) as stream:
            source = stream.read()
        for gone in ("overflow_supply_available", "supply_unavailable_or_reserved", "another_mini_can_admit", "legacy_engine",
                     "provider_reason_shadow"):
            self.assertNotIn(gone, source)
        claim = source[source.index("def outside_claim("):source.index("def ciq_overflow_reason(")]
        # the refusal without a go sits before the first ask of a plug
        self.assertLess(claim.index('return ciq_overflow_reason() if placement else "overflow_needs_queue_order"'),
                        claim.index("outside.offer("))
        self.assertEqual(source.count("outside.offer("), 1)                 # the one place that asks a plug


class RequiredCallerWaits(unittest.TestCase):
    """What a caller with ciq_required does on a pass with no answer: no candidate, no lease, the job keeps waiting."""

    class Client(object):
        def __init__(self, miss):
            self.miss = miss

        def report(self, *args, **kw):
            return None

        def last_miss(self):
            return self.miss

        API = 2

        def overflow_reason(self):
            return "queue: minis not full"

    def run_pass(self, miss):
        candidates, reasons = [(0.5, T("{mini2}")), (0.4, T("{mini3}"))], {}
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(heavy, "ciq_client", self.Client(miss)), mock.patch.object(heavy, "_GATE_JOB", heavy.job_record.Job({"job": "j1"})), \
                mock.patch.dict(os.environ, {"CIQ_REQUIRED": "1"}), \
                mock.patch.dict(heavy.__dict__, {"_CIQ_CLOSED_NOTE": {}}), mock.patch.object(heavy, "queue_note", lambda text, state: err.write(text + "\n")), \
                contextlib.redirect_stdout(out):
            reply = heavy.ciq_pass("compute", None, False, object(), time.time(), [1], candidates, reasons, {}, [], {},
                                   cfg={"ciq_required": True})
        return reply, candidates, reasons, out.getvalue(), err.getvalue()

    def test_a_longer_limit_is_named_and_nothing_starts(self):
        reply, candidates, reasons, out, err = self.run_pass({"why": "no answer in 8s", "s": 8.0, "at": time.time()})
        self.assertIsNone(reply)
        self.assertEqual(candidates, [])                          # no host: the caller never admits by itself
        self.assertEqual(err.strip(), "queue did not answer this pass (no answer in 8s, 8.0 s); the job keeps waiting, do not resend")
        self.assertNotIn("no queue socket", err + "".join(reasons.values()))
        self.assertEqual(out, "")                                 # stdout is an interface: nothing new there

    def test_no_connection_is_named_too(self):
        _, candidates, reasons, out, err = self.run_pass({"why": "no connection", "s": 0.0, "at": time.time()})
        self.assertEqual(candidates, [])
        self.assertIn("queue did not answer this pass (no connection); the job keeps waiting", err)
        self.assertEqual(out, "")


    def test_the_waiting_line_names_the_silent_queue_and_not_the_hosts(self):
        """ciq.sock was lost and the waiting line had one refusal per host."""
        notes, passes = [], []
        client = self.Client({"why": "no connection", "s": 0.0, "at": time.time()})
        probe = {"jobs_writable": True, "tools": [], "ncpu": 10, "load": [0]}

        def sleep(seconds):
            passes.append(seconds)
            if len(passes) == 2:
                client.report = lambda *args, **kw: {"mode": "order", "turn": [], "placement": True}      # it answers again
                client.deny_reason = lambda name: "queue: an earlier job goes first"
            if len(passes) == 3:
                raise StopIteration

        cfg = {"classes": {"compute": {"prefer": ["mini1"]}}, "machines": {"mini1": {"cores": 10}}, "ciq_required": True, "queue_poll_s": 0}
        fakes = dict(ciq_client=client, _GATE_JOB=heavy.job_record.Job({"job": "j1"}), ciq_sleep=sleep,
                     queue_note=lambda text, *args, **kw: notes.append(text), admission_probe=lambda *args, **kw: dict(probe),
                     mini_start_slot_block=lambda *args, **kw: None, mini_memory_block=lambda *args, **kw: None,
                     disk_gate=lambda *args, **kw: (True, None), measured_mini=lambda *args, **kw: .5,
                     reexec_if_code_changed=lambda *args, **kw: None, config_changed_since=lambda *args, **kw: False,
                     copy_slots_in_use=lambda *args, **kw: (0, 0, {}), class_prefer=lambda *args, **kw: ["mini1"])
        with mock.patch.multiple(heavy, **fakes), mock.patch.dict(heavy.__dict__, CIQ_SILENT={}), \
                mock.patch.dict(os.environ, {}, clear=True), self.assertRaises(StopIteration):
            heavy.pick_measured("compute", cfg, None, (2, 1), [], lambda *args, **kw: True, "medium", None)
        waiting = [text for text in notes if "; waiting (" in text]
        self.assertEqual(len(waiting), 3, notes)
        for text in waiting[:2]:
            self.assertRegex(text, r"\Athe queue does not answer since [0-9]{2}:[0-9]{2} [^;]+; waiting \([0-9]+s\)\Z")
        self.assertIn("an earlier job goes first", waiting[2])


    def test_the_waiting_line_has_the_day_when_the_silence_began_before_today(self):
        for ago, form in ((0, r"\A[0-9]{2}:[0-9]{2} \S+\Z"), (26 * 3600, r"\A[0-9]{2} [A-Z][a-z]{2} [0-9]{2}:[0-9]{2} \S+\Z")):
            with mock.patch.dict(heavy.__dict__, CIQ_SILENT={"since": time.time() - ago}):
                self.assertRegex(heavy.ciq_silent_since(), form)


class OlderQueue(unittest.TestCase):
    """A queue below protocol 3 gives no CPU placement turns. heavy keeps the hosts of its turn list and refuses no host because the queue is older."""

    class Client(object):
        API = 2
        LOCAL_HOST = "pro"

        def __init__(self, proto, placement):
            self.number, self.placement = proto, placement
            if proto is None:
                self.proto = None                 # a client from before the protocol number has no proto()

        def proto(self):
            return self.number

        def report(self, *args, **kw):
            reply = {"mode": "order", "overflow": "queue", "turn": [T("{mini2}"), T("{mini3}")], "deny": {}}
            if self.placement is not None:
                reply["placement"] = self.placement
            return reply

        def why_of(self, text):
            return "cpu"

        def deny_reason(self, name):
            return "not this job's turn"

    def run_pass(self, client):
        candidates, reasons = [(0.5, T("{mini2}")), (0.4, T("{mini3}"))], {}
        cfg = {"machines": {T("{mini2}"): {}, T("{mini3}"): {}}}
        with mock.patch.object(heavy, "ciq_client", client), mock.patch.object(heavy, "_GATE_JOB", heavy.job_record.Job({"job": "j1"})), \
                mock.patch.object(heavy, "queue_note", lambda text, state: None):
            heavy.ciq_pass("compute", None, False, object(), time.time(), [1], candidates, reasons, {}, [], {}, cfg=cfg)
        return [name for _, name in candidates], reasons

    def test_the_macs_stay_candidates_below_protocol_3(self):
        for proto in (None, 2):
            with self.subTest(proto=proto):
                names, reasons = self.run_pass(self.Client(proto, None))
                self.assertEqual(names, [T("{mini2}"), T("{mini3}")])
                self.assertNotIn("host requires CIQ CPU placement", reasons.values())

    def test_protocol_3_without_a_placement_turn_still_keeps_the_managed_hosts_out(self):
        names, reasons = self.run_pass(self.Client(3, False))
        self.assertEqual(names, [])
        self.assertEqual(set(reasons.values()), {"host requires CIQ CPU placement"})


class MergeBatchTurnWait(unittest.TestCase):
    HOLD = "waits for the merge batch turn: alpha runs"

    class Client(OlderQueue.Client):
        def report(self, *args, **kw):
            return {"mode": "order", "overflow": "queue", "turn": [], "deny": {}, "merge_batch_managed": True,
                    "merge_batch_hold": MergeBatchTurnWait.HOLD}

    def test_every_host_gives_the_turn_wait_and_none_blames_cpu_placement(self):
        candidates = [(0.5, T("{mini2}")), (0.4, T("{mini3}")), (0.3, heavy.LOCAL_HOST)]
        reasons = {}
        cfg = {"machines": {T("{mini2}"): {}, T("{mini3}"): {}}}
        job = heavy.job_record.Job({"job": "j1", "merge_batch": {"project": "beta", "id": "unit-2", "recovery": False}})
        with mock.patch.object(heavy, "ciq_client", self.Client(3, None)), mock.patch.object(heavy, "_GATE_JOB", job), \
                mock.patch.object(heavy, "queue_note", lambda text, state: None):
            heavy.ciq_pass("compute", None, False, object(), time.time(), [1], candidates, reasons, {}, [], {}, cfg=cfg)
        self.assertEqual(candidates, [])
        self.assertEqual(reasons, {T("{mini2}"): self.HOLD, T("{mini3}"): self.HOLD, heavy.LOCAL_HOST: self.HOLD})


class StaleClientHeals(unittest.TestCase):
    """A heavy process that imported an old ciq_client (no take_turn) before a CIQ rollback and roll-forward heals
    itself and keeps its place; if it cannot, it stays queued, yields its turns and alerts once."""

    OLD = ("calls = []\n"
           "def _drop(failed=True):\n    calls.append('drop')\n"
           "def report(job, cls, forced, hard_pin, dry, started, want, candidates, *rest, **kw):\n"
           "    calls.append(('report', [name for _, name in candidates]))\n"
           "    return {'mode': 'order', 'overflow': 'queue', 'turn': [], 'deny': {}}\n"
           "def why_of(text):\n    return 'cpu'\n")
    NEW = OLD + "def take_turn(name):\n    return True\n"

    def setUp(self):
        self.folder = tempfile.mkdtemp(prefix="heavy-heal-")
        for name, text in (("old", self.OLD), ("new", self.NEW)):
            os.makedirs(os.path.join(self.folder, name))
            with open(os.path.join(self.folder, name, "ciq_client.py"), "w") as stream:
                stream.write(text)
        self.current = os.path.join(self.folder, "current")
        os.symlink("old", self.current)
        sys.path.insert(0, self.current)
        saved = sys.modules.pop("ciq_client", None)
        import ciq_client as old                 # the module this heavy process imported before the roll-forward
        self.old = old
        self.addCleanup(self.restore, saved)
        self.alerts = []
        for patcher in (mock.patch.object(heavy, "ciq_client", old), mock.patch.object(heavy, "_GATE_JOB", heavy.job_record.Job({"job": "j1"})),
                        mock.patch.object(heavy, "queue_note", lambda text, state: None),
                        mock.patch.object(heavy, "say", lambda text: None), mock.patch.object(heavy, "warn", lambda text: None),
                        mock.patch.object(heavy, "ciq_heal_alert", lambda text, cfg: self.alerts.append(text))):
            patcher.start()
            self.addCleanup(patcher.stop)

    def restore(self, saved):
        sys.path.remove(self.current)
        sys.modules.pop("ciq_client", None)
        if saved is not None:
            sys.modules["ciq_client"] = saved
        shutil.rmtree(self.folder, ignore_errors=True)

    def point_current_at(self, name):
        os.unlink(self.current)
        os.symlink(name, self.current)

    def offered(self):
        heavy._GATE_JOB["ciq_placement_turns"] = [T("{mini2}")]
        return heavy.take_placement_turn(T("{mini2}"))

    def test_the_attribute_error_heals_by_re_import_and_the_next_offer_starts(self):
        self.point_current_at("new")
        self.assertFalse(self.offered())                  # take_turn is missing: this offer is lost
        self.assertEqual(self.old.calls, ["drop"])        # the old module left the queue; the next hello keeps the place
        self.assertIsNot(heavy.ciq_client, self.old)
        self.assertTrue(self.offered())
        self.assertEqual(self.alerts, [])
        self.assertNotIn("pause_until", heavy._GATE_JOB["ciq_heal"])

    def test_an_unfixable_client_keeps_queueing_yields_its_turns_and_alerts_once(self):
        for _ in range(heavy.CIQ_HEAL_TRIES):
            self.assertFalse(self.offered())
            self.assertNotIn("pause_until", heavy._GATE_JOB["ciq_heal"])
        self.assertFalse(self.offered())
        candidates, reasons = [(0.5, T("{mini2}")), (0.4, T("{mini3}"))], {}
        heavy.ciq_pass("compute", None, False, object(), time.time(), [1], candidates, reasons, {}, [], {}, cfg={})
        self.assertEqual(candidates, [])
        self.assertEqual(heavy.ciq_client.calls[-1], ("report", []))       # still in the queue, with no fit to give
        self.assertIn("CIQ client cannot take a start (AttributeError", reasons[T("{mini2}")])
        self.assertEqual(len(self.alerts), 1)
        self.assertIn("heavy job j1 pid %d" % os.getpid(), self.alerts[0])
        self.assertFalse(self.offered())
        heavy.ciq_pass("compute", None, False, object(), time.time(), [1], [(0.5, T("{mini2}"))], {}, {}, [], {}, cfg={})
        self.assertEqual(len(self.alerts), 1)
        heavy._GATE_JOB["ciq_heal"]["pause_until"] = time.time() - 1
        candidates = [(0.5, T("{mini2}"))]
        heavy.ciq_pass("compute", None, False, object(), time.time(), [1], candidates, {}, {}, [], {}, cfg={})
        self.assertEqual(heavy.ciq_client.calls[-1], ("report", [T("{mini2}")]))   # after the pause it asks again

    def test_a_turn_lost_for_room_is_not_a_client_failure(self):
        sys.modules.pop("ciq_client", None)
        with mock.patch.object(heavy, "ciq_client", mock.Mock(take_turn=mock.Mock(return_value=False))):
            self.assertFalse(self.offered())
        self.assertNotIn("ciq_heal", heavy._GATE_JOB)


class StaleClientAlert(unittest.TestCase):
    def test_the_alert_goes_to_the_mini_alerts_topic_through_the_notify_adapter(self):
        import notify
        settings = {"topic": "alerts", "ctl_command": ["ctl", "events.post"]}
        sent = []
        with mock.patch.object(notify, "send", lambda *args: sent.append(args)), mock.patch.object(heavy, "warn", lambda text: None):
            heavy.ciq_heal_alert("one line", {"mini_alerts": settings})
        self.assertEqual(sent, [("event", "one line", "alerts", settings)])


if __name__ == "__main__":
    unittest.main()
