"""Tests of overflow.py (the provider overflow rule), the plugin loader, the queue's use of both,
wire API 2 and the equivalence replay.
Neutral names: provider `lease1`, account `acme`. Run: python3 -m unittest -v test_overflow"""
import os as _os
_os.environ.setdefault("COMPUTE_SITE_CONFIG", _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "testdata", "site.json"))
import http.server
import json
import os
import re
import shutil
import sys
import tempfile
import threading
import time
import unittest
import unittest.mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import ciq_site; ciq_site.isolate_tests()    # before the import of a queue module
import ciq
import ciq_client
import overflow
from ciq_site import T  # noqa: E402  (real names: the site file's names section)
overflow_plugin = overflow         # the plugin loader: the section "plugin loading (I/O)" of overflow.py

P, A = "lease1", "acme"
TARGETS = {"hotfix": 10, "gate": 60, "revert": 60, "release": 60, "work": 10, "batch": 300}
LINES = ["cpu", "mem", "disk", "class", "copy", "inel", "closed"]


def source(account=A, kind="included", max_age=365, price=0):
    return {"id": "%s-%s" % (account, kind), "account": account, "kind": kind, "claim": {"source_only": True},
            "receipt": {"price": price, "account": account, "funding": kind},
            "sample": {"fact": kind, "max_age_s": max_age, "need_gt": 0, "unit": "hours"}, "caps": {}}


FUNDING = [source()]
# the policy block
BLOCK = {
    "order": [P],
    "providers": {P: {
        "plugin": {"module": "lease1_provider", "path": "/nonexistent/lease1"}, "config": "/nonexistent/lease1.json",
        "label": "Lease1",
        "limits": {"day_starts": {"open_at": 20, "close_under": 10, "sample_max_age_s": 300}}}},
    "rules": [{"provider": P, "shapes": ["|"], "lanes": TARGETS, "when": {"local_refusals": LINES}}],
}


def block(funding=None, why=None, **changes):
    base = json.loads(json.dumps(BLOCK))
    base.update(changes)
    return overflow.in_force(base, {P: {"funding": FUNDING if funding is None else funding, "why": why}})


def facts(**extra):
    base = {"job": "j", "lane": "work", "shape": "o__r|t", "submitted": 1000.0, "due": 1300.0, "urgent": False,
            "capable": [P], "turn": [],
            "rule": False, "home_fallback": False, "usable": [], "has_hosts": True, "hosts": {"mini1": "cpu"},
            "included": [A, 5, 1000.0], "window": {"open": True, "why": "30 free day starts"}}
    base.update(extra)
    return base


def reading(sample=(A, 15, 1000000.0), day=(30, 1000000.0), funding=None, why=None):
    """One answer of the plugin (overflow_plugin.read)."""
    return {"funding": json.loads(json.dumps(FUNDING if funding is None else funding)) if why is None else None,
            "facts": {"included": list(sample) if sample else None}, "day_starts": day, "why": why}


def queue(now=1000000.0, **plugin):
    q = ciq.Queue(log=lambda row: None)
    q.policy["mode"] = "order"
    q.policy["overflow_providers"] = json.loads(json.dumps(BLOCK))
    q.provider_update(P, reading(**plugin), now)
    return q


def no(why="cpu"):
    return {"fit": False, "why": why, "msg": "x", "cpu": 9.0, "cores": 10, "mem": 60}


def fit(**extra):
    return dict({"fit": True, "cpu": 2.0, "cores": 10, "mem": 60}, **extra)


class Block(unittest.TestCase):
    def test_a_usable_block(self):
        self.assertIsNone(overflow.check_block(BLOCK))

    def test_fail_closed_shapes(self):
        cases = [
            (None, "no overflow provider configured"),
            ({}, "no overflow provider configured"),
            ({"_note": "x"}, "no overflow provider configured"),
            ({"engine": "providers", "shadow": True, "_note": "x"},
             "policy overflow_providers has the old shape (no providers and order)"),
            ({"providers": {}}, "policy overflow_providers needs providers and order"),
            (dict(BLOCK, order=[]), "no overflow provider configured"),
            (dict(BLOCK, order=["Bad id"]), "bad provider id in overflow_providers.order"),
            (dict(BLOCK, order=["other"]), "provider other of overflow_providers.order has no settings"),
            (dict(BLOCK, paid_starts="allowed"), 'overflow_providers.paid_starts must be "never"'),
            (dict(BLOCK, rules={}), "overflow_providers.rules must be a list"),
        ]
        for value, why in cases:
            self.assertEqual(overflow.check_block(value), why, value)

    def test_in_force_takes_the_plugin_funding_and_marks_an_unavailable_provider(self):
        got = block()
        self.assertEqual(got["providers"][P]["funding"], FUNDING)
        self.assertNotIn("unavailable", got["providers"][P])
        self.assertNotIn("funding", BLOCK["providers"][P])            # the policy block is not changed
        self.assertEqual(overflow.in_force(BLOCK, {})["providers"][P]["unavailable"], "no answer from the plugin yet")
        self.assertEqual(block(why="describe failed: KeyError")["providers"][P]["unavailable"],
                         "describe failed: KeyError")
        self.assertEqual(block(funding=[])["providers"][P]["unavailable"], "no funding source")
        self.assertEqual(block(funding=[{"id": "x"}])["providers"][P]["unavailable"], "a funding source has no id or account")
        self.assertEqual(block(funding=[dict(source(), sample=None)])["providers"][P]["unavailable"],
                         "funding source acme-included has no receipt check or sample")

    def test_a_source_that_may_cost_money_makes_the_whole_provider_unavailable(self):
        """The queue applies heavy's price rule (providers/plugin.check_funding): the receipt
        check of every source must ask a price that is exactly the number 0; otherwise the provider is unavailable
        (not only that source skipped), so no job gets a go that heavy would refuse."""
        free, paid = source(), dict(source(account="bcme"), id="bcme-included")
        paid["receipt"] = dict(paid["receipt"], price=0.0001)
        bad = []
        for price in (0.0001, "0", True, False, None, -1, "free"):
            one = source()
            one["receipt"] = dict(one["receipt"], price=price)
            bad.append(([one], "funding source acme-included may cost money"))
        no_receipt = {k: v for k, v in source().items() if k != "receipt"}
        bad += [([no_receipt], "funding source acme-included may cost money"),
                ([dict(source(), receipt="price 0")], "funding source acme-included has no receipt check or sample"),
                ([free, paid], "funding source bcme-included may cost money"),
                ([paid, free], "funding source bcme-included may cost money")]
        for funding, why in bad:
            got = block(funding=funding)["providers"][P]
            self.assertEqual(got.get("unavailable"), why, funding)
            self.assertEqual(got["funding"], [])
        for price in (0, 0.0):
            one = source()
            one["receipt"] = dict(one["receipt"], price=price)
            self.assertNotIn("unavailable", block(funding=[one])["providers"][P], price)

    def test_label(self):
        self.assertEqual(overflow.label(block(), P), "Lease1")
        self.assertEqual(overflow.label({"providers": {"two": {}}}, "two"), "Two")


REAL_HOME = __import__("pwd").getpwuid(os.getuid()).pw_dir        # a worker's $HOME may be another folder
LIVE_POLICY = os.environ.get("CIQ_POLICY", "")         # only by name: no test opens the folder of the live queue


class Translate(unittest.TestCase):
    """Reserved for site policy migration tests."""



class Branches(unittest.TestCase):
    """One test per branch of limit and go."""

    def setUp(self):
        self.block = block()
        self.now = 1100.0

    def decide(self, **extra):
        return overflow.decide(facts(**extra), self.block, self.now)

    def test_go_when_late_and_every_host_at_its_line(self):
        got = self.decide(hosts={"mini1": "cpu", "mini2": "mem", "mini3": "inel", "laptop": "closed"})
        self.assertEqual((got["go"], got["provider"], got["funding"], got["account"]), (True, P, "acme-included", A))
        self.assertEqual(got["why"], "late by 90s and no mini gives a turn")
        self.assertEqual(got["facets"], {"eligible": True, "limit": None, "due_in_s": -90.0, "at_line": True})

    def test_instant_capacity_overflow_requires_included_hours_and_keeps_limits(self):
        now = 1010.0
        wants = facts(local_capacity_wait=True, included=[A, 5, now])
        self.assertTrue(overflow.decide(wants, self.block, now)["go"])
        self.assertFalse(overflow.decide(dict(wants, usable=["mini1"]), self.block, now)["go"])
        self.assertFalse(overflow.decide(dict(wants, window={"open": False}), self.block, now)["go"])
        self.assertFalse(overflow.decide(dict(wants, capable=[]), self.block, now)["go"])
        other = block(funding=[source(kind="pack")])
        self.assertFalse(overflow.decide(dict(wants, pack=[A, 5, now]), other, now)["go"])

    def test_no_host_report_goes_at_the_lane_target(self):
        self.assertTrue(self.decide(hosts={}, has_hosts=False)["go"])

    def test_not_late(self):
        got = overflow.decide(facts(), self.block, 1005.0)
        self.assertEqual((got["go"], got["why"]), (False, "not late for its lane yet"))

    def test_each_lane_has_its_target(self):
        for lane, target in TARGETS.items():
            self.assertFalse(overflow.decide(facts(lane=lane), self.block, 1000.0 + target - 1)["go"], lane)
            self.assertTrue(overflow.decide(facts(lane=lane), self.block, 1000.0 + target)["go"], lane)

    def test_a_local_turn_a_rule_home_and_a_host_off_its_line(self):
        self.assertEqual(self.decide(turn=["mini2"])["why"], "a mini can take the job")
        self.assertEqual(self.decide(rule=True)["why"], "a refusal is a rule, not a full mini")
        self.assertEqual(self.decide(home_fallback=True)["why"], "eligible host capacity lines not confirmed")
        for reason in ("down", None, "?", "keep", "order"):
            self.assertEqual(self.decide(hosts={"mini1": "cpu", "mini2": reason})["why"],
                             "eligible host capacity lines not confirmed")

    def test_ineligible(self):
        self.assertEqual(self.decide(capable=[])["why"], "the job cannot run on Lease1")
        self.assertEqual(self.decide(capable=["other"])["why"], "the job cannot run on Lease1")

    def test_limits(self):
        cases = [
            ({"shape": "noshape"}, "Lease1 is not for this project or lane now"),
            ({"lane": "checks"}, "Lease1 is not for this project or lane now"),
            ({"included": None}, "Lease1 overflow needs fresh positive Acme included hours"),
            ({"included": [A, 0, 1000.0]}, "Lease1 overflow needs fresh positive Acme included hours"),
            ({"included": [A, 5, 1100.0 - 366]}, "Lease1 overflow needs fresh positive Acme included hours"),
            ({"included": [A, 5, 1101.0]}, "Lease1 overflow needs fresh positive Acme included hours"),
            ({"included": ["other", 5, 1000.0]}, "Lease1 overflow needs fresh positive Acme included hours"),
            ({"window": {"open": False, "why": "8 free day starts (closed; opens at 20)"}},
             "Lease1 day window: 8 free day starts (closed; opens at 20)"),
        ]
        for extra, text in cases:
            got = self.decide(**extra)
            self.assertEqual((got["go"], got["why"], got["facets"]["limit"]), (False, text, text), extra)
        got = overflow.decide(facts(), self.block, self.now, "shadow")
        self.assertEqual(got["why"], "Lease1 overflow needs queue order")

    def test_an_unavailable_plugin_gives_no_go(self):
        for why in ("plugin config ~/x.json cannot be read", "describe api is not 1", "no answer from the plugin yet"):
            got = overflow.decide(facts(), block(why=why), self.now)
            self.assertEqual((got["go"], got["why"]), (False, "Lease1 overflow plugin unavailable: " + why))
        got = overflow.decide(facts(), overflow.in_force(BLOCK, {}), self.now)
        self.assertEqual(got["why"], "Lease1 overflow plugin unavailable: no answer from the plugin yet")

    def test_only_a_free_source_funds(self):
        self.assertFalse(overflow.decide(facts(), block(funding=[source(price=0.5)]), self.now)["go"])

    def test_the_funding_list_is_walked_in_order(self):
        both = block(funding=[source(), source("acct-b", "pack", 600)])
        got = overflow.decide(facts(included=None, pack=["acct-b", 3, 1090.0]), both, self.now)
        self.assertEqual((got["go"], got["funding"], got["account"]), (True, "acct-b-pack", "acct-b"))
        got = overflow.decide(facts(pack=["acct-b", 3, 1090.0]), both, self.now)
        self.assertEqual(got["funding"], "acme-included")             # the first available source wins
        got = overflow.decide(facts(included=None, pack=["acct-b", 0, 1090.0]), both, self.now)
        self.assertEqual(got["why"], "Lease1 overflow needs fresh positive Acme included hours")

    def test_receipts_match_a_source_check(self):
        lease = "12345678-1234-4234-8234-123456789012"
        good = {"lease_id": lease, "account": A, "funding": "included", "next_start_dollars": 0}
        self.assertEqual(overflow.receipt(good, FUNDING), good)
        for bad in (dict(good, account="other"), dict(good, funding="pack"), dict(good, next_start_dollars=0.01),
                    dict(good, lease_id="x"), dict(good, next_start_dollars="0"), None):
            self.assertEqual(overflow.receipt(bad, FUNDING), {}, bad)
        self.assertEqual(overflow.receipt(good, [source(price=1)]), {})
        self.assertEqual(overflow.receipt(dict(good, lease_id="github:123"), FUNDING)["lease_id"], "github:123")


PLUGIN = '''
API = 1
CALLS = []
def describe(config):
    CALLS.append("describe")
    if config.get("boom"):
        raise RuntimeError("bad config")
    return {"api": config.get("api", 1), "kind": "lease", "label": "Lease1", "funding": config["funding"]}
def availability(config, now):
    if config.get("error"):
        return {"facts": {}, "day_starts": None, "error": config["error"]}
    return {"facts": {"included": config.get("sample")}, "day_starts": config.get("day"), "error": None}
'''


class Plugin(unittest.TestCase):
    """overflow_plugin.read: the module kind (v1 has no endpoint kind); every error = unavailable with a short reason."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.folder = os.path.join(self.tmp.name, "plugin")
        os.mkdir(self.folder)
        with open(os.path.join(self.folder, "lease1_provider.py"), "w") as stream:
            stream.write(PLUGIN)
        self.config_path = os.path.join(self.tmp.name, "lease1.json")
        self.write_config(funding=FUNDING, sample=[A, 12.5, 1000.0], day={"free": 30, "at": 999.0})
        self.settings = {"plugin": {"module": "lease1_provider", "path": self.folder}, "config": self.config_path}

    def tearDown(self):
        self.tmp.cleanup()

    def write_config(self, **config):
        with open(self.config_path, "w") as stream:
            json.dump(config, stream)

    def test_module_kind(self):
        got = overflow_plugin.read_plugin(self.settings, 1000.0)
        self.assertEqual(got, {"funding": FUNDING, "facts": {"included": [A, 12.5, 1000.0]}, "day_starts": (30, 999.0),
                               "why": None})
        self.assertNotIn("lease1_provider", sys.modules)      # imported from its folder only, under a private name

    def test_every_error_is_unavailable(self):
        cases = [
            (dict(self.settings, plugin={"module": "Lease1", "path": self.folder}), "bad plugin module name"),
            (dict(self.settings, plugin={"module": "missing", "path": self.folder}), "no plugin module missing in "),
            (dict(self.settings, plugin={"module": "lease1_provider"}), "plugin has no path"),
            (dict(self.settings, plugin={"module": "overflow", "path": HERE}), "plugin path is the queue's own folder"),
            (dict(self.settings, config=None), "no plugin config"),
            (dict(self.settings, config=self.config_path + ".none"), "plugin config "),
            ({"config": self.config_path}, "no plugin"),
            (None, "no provider settings"),
        ]
        for settings, why in cases:
            got = overflow_plugin.read_plugin(settings, 1000.0)
            self.assertEqual((got["funding"], got["facts"]), (None, {}), settings)
            self.assertTrue(got["why"].startswith(why), (got["why"], why))

    def test_bad_config_and_bad_answers(self):
        cases = [
            ({"funding": FUNDING, "api": 2}, "describe api is not 1"),
            ({"funding": FUNDING, "boom": True}, "describe failed: RuntimeError: bad config"),
            ({"funding": "x"}, "describe gave no funding list"),
            ({"funding": FUNDING, "error": "watch log missing"}, "availability: watch log missing"),
            ({"funding": FUNDING, "sample": [A, "5", 1.0]}, "availability gave a bad sample"),
            ({"funding": FUNDING, "day": {"free": 3}}, "availability gave bad day_starts"),
        ]
        for config, why in cases:
            self.write_config(**config)
            self.assertEqual(overflow_plugin.read_plugin(self.settings, 1000.0)["why"], why, config)
        with open(self.config_path, "w") as stream:
            stream.write("{not json")
        self.assertIn("is not JSON", overflow_plugin.read_plugin(self.settings, 1000.0)["why"])
        with open(self.config_path, "w") as stream:
            stream.write("[]")
        self.assertEqual(overflow_plugin.read_plugin(self.settings, 1000.0)["why"], "plugin config is not an object")

    def test_a_package_with_relative_imports(self):
        package = os.path.join(self.folder, "lease2_provider")
        os.mkdir(package)
        with open(os.path.join(package, "__init__.py"), "w") as stream:
            stream.write(PLUGIN.replace("def availability(config, now):", "from . import samples\ndef availability(config, now):"))
        with open(os.path.join(package, "samples.py"), "w") as stream:
            stream.write("X = 1\n")
        got = overflow_plugin.read_plugin(dict(self.settings, plugin={"module": "lease2_provider", "path": self.folder}), 1000.0)
        self.assertEqual((got["why"], got["funding"]), (None, FUNDING))
        self.assertNotIn("lease2_provider", sys.modules)

    def test_a_changed_module_is_loaded_again_and_a_wrong_api_fails(self):
        self.assertIsNone(overflow_plugin.read_plugin(self.settings, 1000.0)["why"])
        path = os.path.join(self.folder, "lease1_provider.py")
        with open(path, "w") as stream:
            stream.write(PLUGIN.replace("API = 1", "API = 2") + "\n# longer\n")
        self.assertEqual(overflow_plugin.read_plugin(self.settings, 1000.0)["why"], "plugin API is not 1")
        with open(path, "w") as stream:
            stream.write("raise ImportError('no such module: sibling')\n")
        self.assertEqual(overflow_plugin.read_plugin(self.settings, 1000.0)["why"],
                         "plugin import failed: ImportError: no such module: sibling")

    def test_an_endpoint_plugin_is_refused_in_v1(self):
        """v1 has module plugins only. An endpoint block is unavailable at
        once, with no network call (the endpoint kind needs a total deadline, loopback or a token and no redirects
        first: future work)."""
        with unittest.mock.patch("urllib.request.urlopen", side_effect=AssertionError("no network call")) as opened:
            for endpoint in ("http://127.0.0.1:1/base", "https://example.invalid/x", "file:///etc/passwd"):
                got = overflow_plugin.read_plugin({"plugin": {"endpoint": endpoint}, "config": self.config_path}, 10.0)
                self.assertEqual(got["why"], "endpoint plugins are not supported (v1: module plugins only)")
                self.assertEqual((got["funding"], got["facts"]), (None, {}))
            got = overflow_plugin.read_plugin(dict(self.settings, plugin=dict(self.settings["plugin"],
                                                                             endpoint="http://127.0.0.1:1")), 10.0)
            self.assertEqual(got["why"], "endpoint plugins are not supported (v1: module plugins only)")
            opened.assert_not_called()


class QueueUse(unittest.TestCase):
    """The queue with a provider block: replies (wire API 2), fail closed, starts, receipts, status."""
    NOW = 1000000.0

    def job(self, q, name="w", lane="work", age=20, **extra):
        info = dict({"id": name, "lane": lane, "shape": "o__r|t", "overflow_capable": [P],
                     "submitted_at": self.NOW - age}, **extra)
        return q.hello(info, self.NOW)[0]

    def test_a_go_names_its_source_and_the_reply_has_only_the_new_keys(self):
        q = queue()
        reply = q.report(self.job(q), {"mini1": no()}, self.NOW)
        self.assertEqual(reply["overflow_go"], {"provider": P, "funding": "acme-included", "account": A,
                                                "why": "late by 10s and no mini gives a turn", "source": FUNDING[0]})
        self.assertEqual(reply["overflow_why"], "late by 10s and no mini gives a turn")
        hello = q.hello({"id": "h", "lane": "work", "submitted_at": self.NOW}, self.NOW)[1]
        self.assertEqual((reply["overflow"], hello["overflow"], q.status(self.NOW)["overflow"]), ("queue",) * 3,
                         "heavy takes an overflow go only from a reply with overflow queue")
        for key in ("engine", "overflow_provider", "cloudvm", "cloudvm_why", "cloudvm_policy", "cloudvm_account"):
            self.assertNotIn(key, reply)
        reply = q.report(self.job(q, "fresh", age=0), {"mini1": no()}, self.NOW)
        self.assertEqual((reply["overflow_go"], reply["overflow_why"]), (None, "not late for its lane yet"))

    def test_cpu_gate_batch_delay_starts_at_rotation_turn(self):
        q = queue()
        blocked = {"mini1": no()}
        other = self.job(q, "other", "batch", merge_batch={"project": "alpha", "id": "other"}, overflow_capable=[])
        self.assertEqual(q.report(other, {"mini2": fit(cpu_at=self.NOW)}, self.NOW, cpu_gate=True)["turn"], ["mini2"])
        job = self.job(q, "waiting", "batch", age=0, merge_batch={"project": "beta", "id": "waiting"})
        self.assertIn("merge_batch_hold", q.report(job, blocked, self.NOW, cpu_gate=True))

        eligible_at = self.NOW + 400
        q.gone(other, eligible_at)
        q.provider_update(P, reading(sample=(A, 5, eligible_at), day=(30, eligible_at)), eligible_at)
        for now in (eligible_at, eligible_at + 299):
            reply = q.report(job, blocked, now, cpu_gate=True)
            self.assertEqual(reply["turn"], [])
            self.assertIsNone(reply["overflow_go"])
        reply = q.report(job, blocked, eligible_at + 300, cpu_gate=True)
        self.assertEqual((reply["overflow_go"]["provider"], reply["turn"]), (P, []))

    def test_cpu_gate_batch_takes_a_mac_that_frees_before_its_delay(self):
        q = queue()
        job = self.job(q, "waiting", "batch", age=0)
        reply = q.report(job, {"mini1": no()}, self.NOW, cpu_gate=True)
        self.assertIsNone(reply["overflow_go"])
        now = self.NOW + 120
        reply = q.report(job, {"mini1": fit(cpu_at=now)}, now, cpu_gate=True)
        self.assertEqual((reply["overflow_go"], reply["turn"]), (None, ["mini1"]))

    def test_cpu_gate_batch_uses_the_configured_delay_and_other_lanes_wait_their_own(self):
        q = queue()
        q.policy["overflow_providers"]["rules"][0]["lanes"]["batch"] = 120
        blocked = {"mini1": no()}
        batch = self.job(q, "batch", "batch", age=0)
        self.assertIsNone(q.report(batch, blocked, self.NOW + 119, cpu_gate=True)["overflow_go"])
        self.assertEqual(q.report(batch, blocked, self.NOW + 120, cpu_gate=True)["overflow_go"]["provider"], P)
        release = self.job(q, "release", "release", age=0)
        self.assertIsNone(q.report(release, blocked, self.NOW + 59, cpu_gate=True)["overflow_go"])
        self.assertEqual(q.report(release, blocked, self.NOW + 60, cpu_gate=True)["overflow_go"]["provider"], P)

    def test_an_old_client_without_the_new_keys_gets_no_go(self):
        q = queue()
        old = q.hello({"id": "old", "lane": "work", "shape": "o__r|t", P: True, "submitted_at": self.NOW - 20}, self.NOW)[0]
        self.assertEqual(old.capable, [])
        reply = q.report(old, {"mini1": no()}, self.NOW)
        self.assertEqual((reply["overflow_go"], reply["overflow_why"]), (None, "the job cannot run on Lease1"))

    def test_fail_closed_without_a_usable_block_or_plugin(self):
        for policy_block, why in (({}, "overflow unavailable: no overflow provider configured"),
                                  ({"engine": "providers", "shadow": True},
                                   "overflow unavailable: policy overflow_providers has the old shape (no providers and order)")):
            q = queue()
            q.policy["overflow_providers"] = policy_block
            reply = q.report(self.job(q), {"mini1": no()}, self.NOW)
            self.assertEqual((reply["overflow_go"], reply["overflow_why"]), (None, why))
            self.assertEqual(q.status(self.NOW)["overflow_providers"]["why"], why.split(": ", 1)[1])
        q = queue(why="plugin config ~/.config/x.json cannot be read")
        reply = q.report(self.job(q), {"mini1": no()}, self.NOW)
        self.assertEqual((reply["overflow_go"], reply["overflow_why"]),
                         (None, "Lease1 overflow plugin unavailable: plugin config ~/.config/x.json cannot be read"))
        q = ciq.Queue(log=lambda row: None)                       # the shipped default: no provider
        self.assertEqual(q.policy["overflow_providers"], {})
        self.assertIsNone(q.report(self.job(q), {"mini1": no()}, self.NOW)["overflow_go"])

    def test_a_lease_start_is_named_after_the_provider(self):
        rows = []
        q = queue()
        q.log = rows.append
        job = self.job(q)
        self.assertTrue(q.report(job, {"mini1": no()}, self.NOW)["overflow_go"])
        receipt = {"lease_id": "12345678-1234-4234-8234-123456789012", "account": A, "funding": "included",
                   "next_start_dollars": 0}
        q.take(job, P, self.NOW + 1, provider=q.take_provider({"host": P, "provider": P}), receipt=receipt)
        start = rows[-1]
        self.assertEqual((start["ev"], start["host"], job.state), (P, P, P))
        self.assertEqual({key: start[key] for key in receipt}, receipt)
        self.assertFalse(q.counts["spill_breaks"])
        counts = q.status(self.NOW + 2)["counts"]
        self.assertEqual((counts[P], counts["on_" + P], counts["running"]), (1, 1, 0))
        self.assertIsNone(q.take_provider({P: True}))
        self.assertIsNone(q.take_provider({"host": "mini1"}))
        mini = self.job(q, "m")
        q.report(mini, {"mini1": fit()}, self.NOW + 3)
        q.take(mini, "mini1", self.NOW + 4)
        self.assertEqual((rows[-1]["ev"], rows[-1]["host"]), ("start", "mini1"))

    def test_a_start_without_a_go_is_a_spill_break(self):
        q = queue()
        job = self.job(q, age=0)
        q.report(job, {"mini1": no()}, self.NOW)
        q.take(job, P, self.NOW, provider=P)
        self.assertEqual(q.counts["spill_breaks"], 1)

    def test_project_lease_receipts(self):
        rows = []
        q = queue()
        q.log = rows.append
        event = {"ev": P + "_project_lease", "project": "alpha", "source_seq": 1, "lease_id": "github:123",
                 "account": A, "funding": "included", "next_start_dollars": 0}
        self.assertTrue(q.client_event(event, self.NOW))
        self.assertTrue(q.client_event(event, self.NOW))                  # a repeat: ok, not logged again
        self.assertFalse(q.client_event(dict(event, source_seq=2, next_start_dollars=0.01), self.NOW))
        self.assertFalse(q.client_event(dict(event, source_seq=3, account="other"), self.NOW))
        self.assertFalse(q.client_event(dict(event, ev="other_project_lease"), self.NOW))
        leases = [row for row in rows if row["ev"] == P + "_project_lease"]
        self.assertEqual([(row["source_seq"], row["account"]) for row in leases], [(1, A)])

    def test_the_day_window_and_samples_come_from_the_plugin(self):
        rows = []
        q = queue(day=None)
        q.log = rows.append
        self.assertFalse(q.windows[P]["open"])
        for day, state in ((19, False), (20, True), (11, True), (9, False)):
            q.provider_update(P, reading(day=(day, self.NOW)), self.NOW)
            self.assertEqual(q.windows[P]["open"], state, day)
        self.assertEqual([row["open"] for row in rows if row["ev"] == P + "_window"], [True, False])
        q.provider_update(P, reading(sample=(A, 3, self.NOW + 5), day=(30, self.NOW)), self.NOW + 5)
        sample = [row for row in rows if row["ev"] == P + "_included"]
        self.assertEqual(sample[-1], {"t": self.NOW + 5, "ev": P + "_included", "account": A, "hours": 3,
                                      "observed": self.NOW + 5})
        status = q.status(self.NOW + 5)
        self.assertEqual(status[P + "_cost"]["window"]["open"], True)          # heavy's proof-set reads this
        self.assertEqual(status["overflow_providers"]["providers"][P]["funding"], ["acme-included"])
        q.provider_update(P, reading(why="availability: no log"), self.NOW + 6)
        self.assertEqual(rows[-1]["ev"], "overflow_plugin")
        self.assertEqual(q.status(self.NOW + 6)["overflow_providers"]["providers"][P]["why"], "availability: no log")

class ExplicitMoney(unittest.TestCase):
    """Explicit provider-only jobs and proof-set shards get the queue's money checks; each check
    is counted by class and path."""

    def test_explicit_limit(self):
        got = block()
        self.assertIsNone(overflow.explicit_limit(facts(), got, 1100.0))
        self.assertEqual(overflow.explicit_limit(facts(included=None), got, 1100.0),
                         "Lease1 overflow needs fresh positive Acme included hours")
        self.assertEqual(overflow.explicit_limit(facts(window={"open": False, "why": "3 free day starts"}), got, 1100.0),
                         "Lease1 day window: 3 free day starts")
        self.assertIsNone(overflow.explicit_limit(facts(lane="checks", shape="x"), got, 1100.0))
        self.assertEqual(overflow.explicit_limit(facts(), block(why="x"), 1100.0), "Lease1 overflow plugin unavailable: x")
        self.assertIsNone(overflow.explicit_limit(facts(), got, 1100.0, provider="unknown"))   # the first provider

    def test_the_op_refuses_in_every_policy_mode_logs_once_and_counts(self):
        """A money check always refuses (no shadow mode, no policy row); one row per job and text."""
        rows = []
        now = 1000000.0
        q = queue(sample=None)
        q.log = rows.append
        reply = q.explicit_check({"job": "k0"}, now)                                  # no policy row
        self.assertEqual((reply["mode"], reply["refuse"]), ("enforce", True))
        self.assertTrue(q.explicit_check({"job": "k00"}, now)["refuse"])
        for _ in range(3):
            reply = q.explicit_check({"job": "k5", "path": "explicit-only", "class": "explicit", "provider": P}, now)
        self.assertEqual((reply["mode"], reply["refuse"]), ("enforce", True))
        self.assertIn("included hours", reply["limit"])
        self.assertFalse([row for row in rows if row["ev"] == "explicit_money_shadow"])
        logged = [row for row in rows if row["ev"] == "explicit_money_refuse" and row["job"] == "k5"]
        self.assertEqual(len(logged), 1)
        self.assertEqual((logged[0]["class"], logged[0]["path"]), ("explicit", "explicit-only"))
        self.assertEqual(logged[0]["why"], "explicit overflow money: " + reply["limit"])
        q.provider_update(P, reading(sample=(A, 5, now)), now)
        passed = q.explicit_check({"job": "k6", "class": "proof_set", "path": "proof-set"}, now)
        self.assertEqual((passed["limit"], passed["refuse"]), (None, False))
        q.policy["overflow_providers"] = {}
        self.assertEqual(q.explicit_check({"job": "k7", "class": "Bad Class"}, now)["limit"],
                         "overflow unavailable: no overflow provider configured")
        q.policy["overflow_providers"] = json.loads(json.dumps(BLOCK))
        q.provider_update(P, reading(sample=None), now)
        self.assertTrue(q.explicit_check({"job": "k8"}, now)["refuse"])
        tally = q.status(now)["overflow_check"]
        self.assertEqual((tally["checks"], tally["would_refuse"]), (8, 7))
        self.assertEqual(tally["by_class"], {"unknown": {"checks": 4, "would_refuse": 4},
                                             "explicit": {"checks": 3, "would_refuse": 3},
                                             "proof_set": {"checks": 1, "would_refuse": 0}})
        self.assertEqual(tally["by_path"]["explicit-only"], {"checks": 3, "would_refuse": 3})
        self.assertEqual(ciq.Queue().status(now)["overflow_check"]["checks"], 0)


class Client(unittest.TestCase):
    """ciq_client, wire API 2."""

    def setUp(self):
        self.sent = []
        self.state = dict(ciq_client._S)
        ciq_client._S.update(sock=object(), taken=None, reply=None, mode="order", overflow="queue")

    def tearDown(self):
        ciq_client._S.clear()
        ciq_client._S.update(self.state)

    def call(self, message, timeout=None, measure=True):
        self.sent.append(message)
        return {"ok": True}

    def test_api_and_take(self):
        self.assertEqual(ciq_client.API, 2)
        with unittest.mock.patch.object(ciq_client, "_call", self.call), \
                unittest.mock.patch.object(ciq_client, "_mirror", lambda message: None):
            ciq_client.take(P, provider=P, receipt={"lease_id": "x"})
            ciq_client._S["taken"] = None
            ciq_client.take("mini1")
            ciq_client._S["taken"] = None
            ciq_client.take("mini2")
        self.assertEqual(self.sent, [{"op": "take", "host": P, "provider": P, "receipt": {"lease_id": "x"}},
                                     {"op": "take", "host": "mini1"}, {"op": "take", "host": "mini2"}])

    def test_the_overflow_answer(self):
        ciq_client._S["reply"] = {"overflow_go": {"provider": P}, "overflow_why": "late by 3s"}
        self.assertEqual(ciq_client.overflow_reason(), "queue: late by 3s")
        self.assertFalse(hasattr(ciq_client, "cloudvm_reason"))

    def test_the_report_keys(self):
        job = {"job": "j1", "overflow_capable": [P, 5, ""], "funding_protocol": True}
        info = ciq_client._info(job, "compute", None, False, False, 1000.0, (1,), {})
        self.assertEqual((info["overflow_capable"], info["funding_protocol"]), ([P], True), "a rolled-back queue needs it")
        self.assertNotIn("cloudvm", info)
        old = {"job": "j2", "cloudvm_client": object(), "cloudvm_included_protocol": True}       # an older heavy
        info = ciq_client._info(old, "compute", None, False, False, 1000.0, (1,), {})
        self.assertEqual(info["overflow_capable"], [])

    def test_overflow_check_sends_the_class_and_the_provider(self):
        import socket as socket_mod
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "q.sock")
            server = socket_mod.socket(socket_mod.AF_UNIX, socket_mod.SOCK_STREAM)
            server.bind(path)
            server.listen(1)
            got = []

            def answer():
                conn, _ = server.accept()
                with conn:
                    got.append(json.loads(conn.makefile().readline()))
                    conn.sendall(b'{"limit": null, "mode": "shadow", "refuse": false}\n')

            thread = threading.Thread(target=answer, daemon=True)
            thread.start()
            with unittest.mock.patch.object(ciq_client, "SOCK", path):
                reply = ciq_client.overflow_check("j1", "proof-set", timeout=2.0, job_class="proof_set", provider=P)
            thread.join(2)
            server.close()
        self.assertEqual(reply, {"limit": None, "mode": "shadow", "refuse": False})
        self.assertEqual(got, [{"op": "overflow_check", "job": "j1", "path": "proof-set", "class": "proof_set",
                                "provider": P}])

    def test_trickle_reply_stops_at_the_deadline(self):
        """overflow_check keeps one total deadline: a queue that sends its reply byte by byte cannot hold the caller."""
        import socket as socket_mod
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "q.sock")
            server = socket_mod.socket(socket_mod.AF_UNIX, socket_mod.SOCK_STREAM)
            server.bind(path)
            server.listen(1)
            stop = threading.Event()

            def trickle():
                conn, _ = server.accept()
                try:
                    while not stop.is_set():
                        conn.sendall(b" ")
                        time.sleep(0.1)
                except OSError:
                    pass
                finally:
                    conn.close()

            thread = threading.Thread(target=trickle, daemon=True)
            thread.start()
            try:
                with unittest.mock.patch.object(ciq_client, "SOCK", path):
                    start = time.monotonic()
                    self.assertIsNone(ciq_client.overflow_check("j1", "explicit-only", timeout=0.5))
                    self.assertLess(time.monotonic() - start, 1.5)
            finally:
                stop.set()
                server.close()
                thread.join(2)


# Recorded passes of the old trace (old key: the capable flag named after the provider id) and one of the new trace
# (`capable`); their answers were made by an earlier version of overflow.py.
class FakeQuotePlug:
    """A plug socket for the quote shadow: answers each request line by `answer(request)` (a reply dict, "never" = read
    and do not answer, or "slow" = answer after 1 s) and keeps every request it read."""

    def __init__(self, case, answer):
        self.folder = tempfile.mkdtemp(prefix="sp-")
        case.addCleanup(shutil.rmtree, self.folder, True)
        os.chmod(self.folder, 0o700)
        self.answer, self.requests = answer, []
        self.server = __import__("socket").socket(__import__("socket").AF_UNIX)
        self.server.bind(os.path.join(self.folder, "lease1.sock"))
        self.server.listen(64)
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        while True:
            conn, _ = self.server.accept()
            threading.Thread(target=self.one, args=(conn,), daemon=True).start()

    def one(self, conn):
        with conn:
            request = json.loads(conn.makefile("rb").readline())
            self.requests.append(request)
            reply = self.answer(request)
            if reply == "never":
                time.sleep(5)
                return
            if reply == "slow":
                time.sleep(1)
                reply = TAKE
            if reply == "trickle":
                for _ in range(2000):
                    try:
                        conn.sendall(b" ")
                    except OSError:
                        return
                    time.sleep(0.0003)
                return
            conn.sendall(json.dumps(dict(reply, v=1)).encode() + b"\n")


TAKE = {"take": True, "why": None, "cost": "free", "eta_s": 120, "class": "acme-included", "valid_s": 20}


def plug_no(why):
    return dict(TAKE, take=False, why=why, **{"class": None})


class QuoteShadow(unittest.TestCase):
    """The quote shadow: one quote per eligible job with no local turn, in a worker thread, never an
    offer; a row only on a difference; bounded with a slow, absent or old plug."""
    NOW = 1000000.0

    def setUp(self):
        import asyncio
        self.loop = asyncio.new_event_loop()
        self.addCleanup(self.loop.close)
        self.rows = []

    def queue(self, answer):
        plug = FakeQuotePlug(self, answer)
        q = queue()
        q.shadow = overflow.Shadow(folder=plug.folder, clock=lambda: self.NOW)
        return q, plug

    def job(self, q, name, hosts, **extra):
        info = dict({"id": name, "lane": "work", "shape": "o__r|t", "overflow_capable": [P],
                     "submitted_at": self.NOW - 20}, **extra)
        job = q.hello(info, self.NOW)[0]
        q.report(job, hosts, self.NOW)
        return job

    def batch(self, q):
        """One shadow batch: start it, let the worker finish, take its answers."""
        self.rows += q.shadow.tick(self.loop, q.jobs, q.provider_ids())
        if q.shadow.future is not None:
            self.loop.run_until_complete(q.shadow.future)
        self.rows += q.shadow.tick(self.loop, q.jobs, q.provider_ids())     # the answers; no new batch yet
        self.assertIsNone(q.shadow.future)
        q.shadow.started = 0.0

    def test_one_quote_per_eligible_job_with_no_local_turn_and_a_row_only_on_a_difference(self):
        q, plug = self.queue(lambda request: TAKE if request["job"] != "money-no" else
                             plug_no("Lease1 day window: 3 free day starts (closed; opens at 20)"))
        self.job(q, "agree", {"mini1": no()})
        self.job(q, "money-no", {"mini1": no()})
        self.job(q, "local", {"mini1": fit()})
        self.job(q, "incapable", {"mini1": no()}, overflow_capable=[])
        self.job(q, "dry", {"mini1": no()}, dry=True)
        self.batch(q)
        self.assertEqual(sorted(request["job"] for request in plug.requests), ["agree", "money-no"])
        self.assertEqual({request["op"] for request in plug.requests}, {"quote"}, "never an offer")
        self.assertEqual([(row["ev"], row["job"], row["go"], row["plug_go"]) for row in self.rows],
                         [("outside_shadow", "money-no", True, False)])
        self.assertEqual(self.rows[0]["plug_why"], "Lease1 day window: 3 free day starts (closed; opens at 20)")
        status = q.status(self.NOW)["outside_shadow"]
        self.assertEqual((status["asks"], status["take"], status["no"], status["differences"]), (2, 1, 1, 1))
        self.assertNotIn("held", status)
        self.assertNotIn("held", self.rows[0])
        self.batch(q)                                      # the same difference again: counted, logged once
        self.assertEqual(len(plug.requests), 4)
        self.assertEqual((len(self.rows), q.status(self.NOW)["outside_shadow"]["differences"]), (1, 2))
        self.assertEqual(q.report(q.jobs["agree"], {"mini1": no()}, self.NOW)["overflow_go"]["provider"], P,
                         "the shadow decides nothing")

    def test_quote_why_is_bounded_in_the_journal_and_status(self):
        why = "é" * 160
        q, _ = self.queue(lambda request: plug_no(why + " tail"))
        self.job(q, "w", {"mini1": no()})
        self.batch(q)
        self.assertEqual(len(self.rows[0]["plug_why"]), 160)
        self.assertEqual(self.rows[0]["plug_why"], why)
        by_class = q.status(self.NOW)["outside_shadow"]["by_class"]
        self.assertEqual(len(by_class), 1)
        self.assertTrue(next(iter(by_class)).endswith(why))

    def test_in_process_queue_does_not_ask_the_host_plug(self):
        plug = FakeQuotePlug(self, lambda request: TAKE)
        with unittest.mock.patch.dict(os.environ), unittest.mock.patch.object(overflow, "PLUG_FOLDER", plug.folder):
            os.environ.pop("CIQ_DIR", None)
            q = queue()
            q.shadow.clock = lambda: self.NOW
            self.job(q, "w", {"mini1": no()})
            self.batch(q)
        self.assertEqual(len(plug.requests), 0)

    def test_a_paid_take_is_a_no(self):
        q, plug = self.queue(lambda request: dict(TAKE, cost="paid"))
        self.job(q, "w", {"mini1": no()})
        self.batch(q)
        self.assertEqual(self.rows[0]["plug_why"], "paid offer refused: outside_runners.allow_paid is false")

    def test_a_plug_that_never_answers_costs_one_deadline_per_strike_then_rests(self):
        q, plug = self.queue(lambda request: "never")
        for index in range(6):
            self.job(q, "w%d" % index, {"mini1": no()})
        began = time.monotonic()
        rows = q.shadow.tick(self.loop, q.jobs, q.provider_ids())
        self.assertLess(time.monotonic() - began, 0.05, "the tick does not wait for the plug")
        self.loop.run_until_complete(q.shadow.future)
        self.assertLess(time.monotonic() - began, 3 * overflow.QUOTE_S + 0.5)
        q.shadow.started = 0.0
        rows += q.shadow.tick(self.loop, q.jobs, q.provider_ids())
        status = q.status(self.NOW)["outside_shadow"]
        self.assertEqual((rows, status["slow"], status["skipped"], len(plug.requests)), ([], 3, 3, 3))
        q.shadow.started = 0.0
        q.shadow.tick(self.loop, q.jobs, q.provider_ids())
        self.assertIsNone(q.shadow.future, "resting: no ask")
        self.assertGreaterEqual(q.status(self.NOW)["outside_shadow"]["resting"], 6)

    def test_a_plug_that_trickles_bytes_is_slow_at_the_deadline(self):
        q, plug = self.queue(lambda request: "trickle")
        self.job(q, "w", {"mini1": no()})
        began = time.monotonic()
        self.batch(q)
        self.assertLess(time.monotonic() - began, overflow.QUOTE_S + 0.3)
        self.assertEqual(q.status(self.NOW)["outside_shadow"]["slow"], 1)

    def test_holding_leaves_out_the_asked_job_and_a_slow_plug_rotates_the_asks(self):
        q, plug = self.queue(lambda request: TAKE)
        for name in ("a", "b", "c"):
            self.job(q, name, {"mini1": no()})       # each has a go now, so each holds a place for the queue
        self.batch(q)
        self.assertEqual(sorted((one["job"], one["holding"]) for one in plug.requests), [("a", 2), ("b", 2), ("c", 2)])
        q.shadow.first = 1
        del plug.requests[:]
        self.batch(q)
        self.assertEqual([one["job"] for one in plug.requests][:1], ["b"], "the next batch starts further on")

    def test_no_plug_is_no_ask_and_no_strike(self):
        q = queue()
        folder = tempfile.mkdtemp(prefix="sp-none-")
        self.addCleanup(shutil.rmtree, folder, True)
        q.shadow = overflow.Shadow(folder=folder, clock=lambda: self.NOW)
        self.job(q, "w", {"mini1": no()})
        self.assertEqual(q.shadow.tick(self.loop, q.jobs, q.provider_ids()), [])
        self.assertIsNone(q.shadow.future)
        self.assertEqual(q.status(self.NOW)["outside_shadow"]["absent"], 1)

    def test_invalid_replies(self):
        for reply in ({"take": True, "why": None, "cost": "cheap", "eta_s": 1, "class": "c", "valid_s": 20},
                      {"error": "request invalid: ValueError"}, {"take": "yes"}):
            q, plug = self.queue(lambda request, reply=reply: reply)
            self.job(q, "w", {"mini1": no()})
            self.batch(q)
            self.assertEqual(q.status(self.NOW)["outside_shadow"]["invalid"], 1, reply)

    def test_a_plug_without_quote_is_no_answer_no_strike_and_no_offer(self):
        q, plug = self.queue(lambda request: {"error": "unknown op 'quote'"})     # the installed plug's line
        for index in range(4):
            self.job(q, "w%d" % index, {"mini1": no()})
        for _ in range(2):
            self.batch(q)
        status = q.status(self.NOW)["outside_shadow"]
        self.assertEqual((status["unknown"], status["asks"], status["invalid"], status["slow"], status["skipped"]),
                         (8, 0, 0, 0, 0))
        self.assertEqual((self.rows, q.shadow.strikes, status["rest_until"]), ([], [], None))
        self.assertEqual({request["op"] for request in plug.requests}, {"quote"}, "no offer in its place")

    def test_a_take_without_a_ticket_is_an_answer(self):
        q, plug = self.queue(lambda request: TAKE)
        self.job(q, "w", {"mini1": no()})
        self.batch(q)
        status = q.status(self.NOW)["outside_shadow"]
        self.assertEqual((status["asks"], status["take"], status["invalid"]), (1, 1, 0))

    def test_a_queue_with_its_own_folder_asks_only_plugs_in_it(self):
        import subprocess
        folder = tempfile.mkdtemp(prefix="sp-dir-")
        self.addCleanup(shutil.rmtree, folder, True)
        out = subprocess.run([sys.executable, "-c", "import ciq; print(ciq.Queue(log=print).shadow.folder)"], cwd=HERE,
                             env=dict(os.environ, CIQ_DIR=folder), capture_output=True, text=True, timeout=60)
        self.assertEqual(out.stdout.strip(), os.path.join(folder, "plugs"), out.stderr)

    def test_the_split_answer_equals_the_queue_answer_on_the_recorded_passes(self):
        """decide() with the plug's money answer in place of the queue's own gives the recorded answers when the plug
        answers as the queue's money checks did."""
        force = overflow.in_force(BLOCK, {P: {"funding": FUNDING, "why": None}})
        for row in REPLAY_PASSES:
            one = replay_facts(row["facts"], P)
            money = overflow.explicit_limit(one, force, row["t"])
            got = overflow.decide(one, force, row["t"], money=money)
            self.assertEqual((got["go"], got["why"]), (row["out"]["go"], row["out"]["why"]), row["inputs"])


REPLAY_PASSES = [
    {"t":1795446030.0,"ev":"overflow_pass","v":1,"inputs":"i0","facts":{"job":"j0","lane":"work","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":True,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":[],"rule":False,"home_fallback":False,"usable":[],"has_hosts":True,"hosts":{"mini1":"cpu"},"included":["acme",5.0,1795446020.0],"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":True,"why":"late by 20s and no mini gives a turn","first":False,"limit":None,"provider":"lease1","funding":"acme-included","facets":{"eligible":True,"limit":None,"due_in_s":-20.0,"at_line":True}}},
    {"t":1795446005.0,"ev":"overflow_pass","v":1,"inputs":"i1","facts":{"job":"j1","lane":"work","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":True,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":[],"rule":False,"home_fallback":False,"usable":[],"has_hosts":True,"hosts":{"mini1":"cpu"},"included":["acme",5.0,1795446020.0],"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":False,"why":"Lease1 overflow needs fresh positive Acme included hours","first":False,"limit":"Lease1 overflow needs fresh positive Acme included hours","provider":None,"funding":None,"facets":{"eligible":True,"limit":"Lease1 overflow needs fresh positive Acme included hours","due_in_s":5.0,"at_line":True}}},
    {"t":1795446070.0,"ev":"overflow_pass","v":1,"inputs":"i2","facts":{"job":"j2","lane":"gate","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":True,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":[],"rule":False,"home_fallback":False,"usable":[],"has_hosts":True,"hosts":{"mini1":"cpu"},"included":["acme",5.0,1795446020.0],"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":True,"why":"late by 10s and no mini gives a turn","first":False,"limit":None,"provider":"lease1","funding":"acme-included","facets":{"eligible":True,"limit":None,"due_in_s":-10.0,"at_line":True}}},
    {"t":1795446070.0,"ev":"overflow_pass","v":1,"inputs":"i3","facts":{"job":"j3","lane":"work","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":True,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":["mini1"],"rule":False,"home_fallback":False,"usable":[],"has_hosts":True,"hosts":{"mini1":None},"included":["acme",5.0,1795446020.0],"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":False,"why":"a mini can take the job","first":False,"limit":None,"provider":None,"funding":None,"facets":{"eligible":True,"limit":None,"due_in_s":-60.0,"at_line":False}}},
    {"t":1795446070.0,"ev":"overflow_pass","v":1,"inputs":"i4","facts":{"job":"j4","lane":"work","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":True,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":[],"rule":True,"home_fallback":False,"usable":[],"has_hosts":True,"hosts":{"mini1":"policy"},"included":["acme",5.0,1795446020.0],"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":False,"why":"a refusal is a rule, not a full mini","first":False,"limit":None,"provider":None,"funding":None,"facets":{"eligible":True,"limit":None,"due_in_s":-60.0,"at_line":False}}},
    {"t":1795446070.0,"ev":"overflow_pass","v":1,"inputs":"i5","facts":{"job":"j5","lane":"work","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":True,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":[],"rule":False,"home_fallback":False,"usable":[],"has_hosts":True,"hosts":{"mini1":"down"},"included":["acme",5.0,1795446020.0],"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":False,"why":"eligible host capacity lines not confirmed","first":False,"limit":None,"provider":None,"funding":None,"facets":{"eligible":True,"limit":None,"due_in_s":-60.0,"at_line":False}}},
    {"t":1795446070.0,"ev":"overflow_pass","v":1,"inputs":"i6","facts":{"job":"j6","lane":"work","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":True,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":[],"rule":False,"home_fallback":True,"usable":[],"has_hosts":True,"hosts":{"mini1":"cpu"},"included":["acme",5.0,1795446020.0],"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":False,"why":"eligible host capacity lines not confirmed","first":False,"limit":None,"provider":None,"funding":None,"facets":{"eligible":True,"limit":None,"due_in_s":-60.0,"at_line":True}}},
    {"t":1795446070.0,"ev":"overflow_pass","v":1,"inputs":"i7","facts":{"job":"j7","lane":"work","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":False,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":[],"rule":False,"home_fallback":False,"usable":[],"has_hosts":True,"hosts":{"mini1":"cpu"},"included":["acme",5.0,1795446020.0],"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":False,"why":"the job cannot run on Lease1","first":False,"limit":None,"provider":None,"funding":None,"facets":{"eligible":False,"limit":None,"due_in_s":-60.0,"at_line":True}}},
    {"t":1795446070.0,"ev":"overflow_pass","v":1,"inputs":"i10","facts":{"job":"j10","lane":"work","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":True,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":[],"rule":False,"home_fallback":False,"usable":[],"has_hosts":True,"hosts":{"mini1":"cpu"},"included":None,"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":False,"why":"Lease1 overflow needs fresh positive Acme included hours","first":False,"limit":"Lease1 overflow needs fresh positive Acme included hours","provider":None,"funding":None,"facets":{"eligible":True,"limit":"Lease1 overflow needs fresh positive Acme included hours","due_in_s":-60.0,"at_line":True}}},
    {"t":1795446070.0,"ev":"overflow_pass","v":1,"inputs":"i11","facts":{"job":"j11","lane":"work","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":True,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":[],"rule":False,"home_fallback":False,"usable":[],"has_hosts":True,"hosts":{"mini1":"cpu"},"included":["acme",0,1795446000.0],"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":False,"why":"Lease1 overflow needs fresh positive Acme included hours","first":False,"limit":"Lease1 overflow needs fresh positive Acme included hours","provider":None,"funding":None,"facets":{"eligible":True,"limit":"Lease1 overflow needs fresh positive Acme included hours","due_in_s":-60.0,"at_line":True}}},
    {"t":1795446070.0,"ev":"overflow_pass","v":1,"inputs":"i12","facts":{"job":"j12","lane":"work","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":True,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":[],"rule":False,"home_fallback":False,"usable":[],"has_hosts":True,"hosts":{"mini1":"cpu"},"included":["other",5,1795446000.0],"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":False,"why":"Lease1 overflow needs fresh positive Acme included hours","first":False,"limit":"Lease1 overflow needs fresh positive Acme included hours","provider":None,"funding":None,"facets":{"eligible":True,"limit":"Lease1 overflow needs fresh positive Acme included hours","due_in_s":-60.0,"at_line":True}}},
    {"t":1795446070.0,"ev":"overflow_pass","v":1,"inputs":"i13","facts":{"job":"j13","lane":"work","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":True,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":[],"rule":False,"home_fallback":False,"usable":[],"has_hosts":True,"hosts":{"mini1":"cpu"},"included":["acme",5,1795445600.0],"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":False,"why":"Lease1 overflow needs fresh positive Acme included hours","first":False,"limit":"Lease1 overflow needs fresh positive Acme included hours","provider":None,"funding":None,"facets":{"eligible":True,"limit":"Lease1 overflow needs fresh positive Acme included hours","due_in_s":-60.0,"at_line":True}}},
    {"t":1795446070.0,"ev":"overflow_pass","v":1,"inputs":"i14","facts":{"job":"j14","lane":"work","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":True,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":[],"rule":False,"home_fallback":False,"usable":[],"has_hosts":True,"hosts":{"mini1":"cpu"},"included":["acme",5.0,1795446020.0],"window":{"open":False,"why":"3 free day starts (closed; opens at 20)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":False,"why":"Lease1 day window: 3 free day starts (closed; opens at 20)","first":False,"limit":"Lease1 day window: 3 free day starts (closed; opens at 20)","provider":None,"funding":None,"facets":{"eligible":True,"limit":"Lease1 day window: 3 free day starts (closed; opens at 20)","due_in_s":-60.0,"at_line":True}}},
    {"t":1795446070.0,"ev":"overflow_pass","v":1,"inputs":"i16","facts":{"job":"j16","lane":"checks","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":True,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":[],"rule":False,"home_fallback":False,"usable":[],"has_hosts":True,"hosts":{"mini1":"cpu"},"included":["acme",5.0,1795446020.0],"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":False,"why":"Lease1 is not for this project or lane now","first":False,"limit":"Lease1 is not for this project or lane now","provider":None,"funding":None,"facets":{"eligible":True,"limit":"Lease1 is not for this project or lane now","due_in_s":230.0,"at_line":True}}},
    {"t":1795446200.0,"ev":"overflow_pass","v":1,"inputs":"i18","facts":{"job":"j18","lane":"batch","shape":"org__alpha|alpha-batch-<n>","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":True,"whole":False,"protocol":True,"slow_vm_retry":True,"turn":["mini1"],"rule":False,"home_fallback":False,"usable":[],"has_hosts":True,"hosts":{"mini1":None},"included":["acme",5.0,1795446020.0],"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":False,"why":"a mini can take the job","first":False,"limit":None,"provider":None,"funding":None,"facets":{"eligible":True,"limit":None,"due_in_s":100.0,"at_line":False}}},
    {"t":1795446015.0,"ev":"overflow_pass","v":1,"inputs":"i20","facts":{"job":"j20","lane":"work","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":True,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":[],"rule":False,"home_fallback":False,"usable":[],"has_hosts":False,"hosts":{},"included":["acme",5.0,1795446020.0],"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":False,"why":"Lease1 overflow needs fresh positive Acme included hours","first":False,"limit":"Lease1 overflow needs fresh positive Acme included hours","provider":None,"funding":None,"facets":{"eligible":True,"limit":"Lease1 overflow needs fresh positive Acme included hours","due_in_s":-5.0,"at_line":True}}},
    {"t":1795446061.0,"ev":"overflow_pass","v":1,"inputs":"i21","facts":{"job":"j21","lane":"release","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"lease1":True,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":[],"rule":False,"home_fallback":False,"usable":[],"has_hosts":True,"hosts":{"mini1":"inel","mini2":"closed"},"included":["acme",5.0,1795446020.0],"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1"},"out":{"go":True,"why":"late by 1s and no mini gives a turn","first":False,"limit":None,"provider":"lease1","funding":"acme-included","facets":{"eligible":True,"limit":None,"due_in_s":-1.0,"at_line":True}}},
    {"t":1795446030.0,"ev":"overflow_pass","v":2,"inputs":"iv2","facts":{"job":"jv2","lane":"work","shape":"org__beta|unit","submitted":1795446000.0,"due":1795446300.0,"urgent":False,"today":None,"whole":False,"protocol":True,"slow_vm_retry":False,"turn":[],"rule":False,"home_fallback":False,"usable":[],"has_hosts":True,"hosts":{"mini1":"cpu"},"included":["acme",5.0,1795446020.0],"window":{"open":True,"why":"30 free day starts (open; closes under 10)"},"holders":[],"runs":None,"policy":"d1","capable":["lease1"]},"out":{"go":True,"why":"late by 20s and no mini gives a turn","first":False,"limit":None,"provider":"lease1","funding":"acme-included","facets":{"eligible":True,"limit":None,"due_in_s":-20.0,"at_line":True}}},
]


def replay_facts(facts, provider):
    """An old trace row names the capable flag after the provider id; the new trace has `capable`."""
    out = dict(facts)
    if "capable" not in out:
        out["capable"] = [provider] if out.get(provider) is True else []
    return out


def replay_answer(decision):
    facets = decision.get("facets") or {}
    return (bool(decision.get("go")), decision.get("provider"), decision.get("funding"), decision.get("why"),
            bool(facets.get("eligible")), facets.get("limit"),
            round(facets.get("due_in_s"), 1), facets.get("at_line"))


class Replay(unittest.TestCase):
    """Replay recorded decisions and compare each field with the expected result."""

    def test_the_recorded_passes_replay_without_a_difference(self):
        force = overflow.in_force(BLOCK, {P: {"funding": FUNDING, "why": None}})
        kinds = set()
        for row in REPLAY_PASSES:
            got = replay_answer(overflow.decide(replay_facts(row["facts"], P), force, row["t"]))
            self.assertEqual(got, replay_answer(row["out"]), row["inputs"])
            kinds.add(re.sub(r"[0-9][0-9.]*", "N", row["out"]["why"]))
        self.assertGreaterEqual(len(kinds), 8)

    def test_a_changed_rule_shows_a_difference(self):
        new_block = json.loads(json.dumps(BLOCK))
        new_block["rules"][0]["lanes"]["work"] = 11
        force = overflow.in_force(new_block, {P: {"funding": FUNDING, "why": None}})
        diffs = [row for row in REPLAY_PASSES
                 if replay_answer(overflow.decide(replay_facts(row["facts"], P), force, row["t"]))
                 != replay_answer(row["out"])]
        self.assertTrue(diffs)

    def test_old_facts_name_the_capable_flag_after_the_provider(self):
        self.assertEqual(replay_facts({P: True}, P)["capable"], [P])
        self.assertEqual(replay_facts({P: False}, P)["capable"], [])
        self.assertEqual(replay_facts({"capable": ["x"]}, P)["capable"], ["x"])


if __name__ == "__main__":
    unittest.main()
