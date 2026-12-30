import json
import os
import sys
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy  # noqa: E402
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

PART = T("suite gate: part cap {mini1} {app}-batch-* 3/3")


class Client(object):
    REPORT_KEYS = ("cpu_at", "memory_guard", "router_guards")

    def __init__(self, reply):
        self.reply, self.sent = reply, None

    def report(self, job, cls, forced, hard_pin, dry, started, want, candidates, reasons, incapable, slotless, probes):
        self.sent = probes
        return self.reply

    @staticmethod
    def why_of(text):
        return "class"

    def deny_reason(self, name):
        return "queue: an earlier job goes first"


class Modes(unittest.TestCase):
    def setUp(self):
        for patch in (mock.patch.object(heavy, "_GATE_JOB", heavy.job_record.Job({"job": "j1"})),
                      mock.patch.object(heavy, "queue_note", lambda *a, **k: None)):
            patch.start()
            self.addCleanup(patch.stop)

    def test_part_facts_share_heavys_prefix_lane_and_host_limit(self):
        host = T("{mini1}")
        cfg = {"part_caps": [{"task_prefix": "suite:sub:", "lanes": ["batch"], "per_host": 3,
                              "per_host_overrides": {host: "2"}},
                             {"task_prefix": "suite:", "lanes": ["batch"], "per_host": 1}]}
        task = "suite:sub:one"
        part = heavy.fleet_config.part_cap_facts(cfg, task, "batch")
        rule, cap = heavy.part_cap_limit(host, cfg, task=task, lane="batch")
        self.assertEqual(json.loads(json.dumps(part)),
                         {"groups": ["suite:sub:", "suite:"], "group": rule["task_prefix"], "default": 3,
                          "overrides": {host: cap}})
        self.assertEqual(cap, 2)
        self.assertEqual(heavy.fleet_config.part_cap_facts(cfg, task, "work"), {"groups": part["groups"]})
        self.assertEqual(heavy.part_cap_limit(host, cfg, task=task, lane="work"), (None, 0))
        self.assertIsNone(heavy.fleet_config.part_cap_facts(cfg, "other:suite:sub:one", "batch"))

    def test_the_part_cap_goes_to_ciq_as_a_router_guard(self):
        client = Client({"mode": "order", "turn": [T("{mini1}")], "router_guards": True})
        heavy._GATE_JOB["router_guards"] = {T("{mini1}"): [PART]}
        candidates, reasons = [(0.5, T("{mini1}"))], {T("{mini1}"): PART}
        with mock.patch.object(heavy, "ciq_client", client):
            reply = heavy.ciq_pass("compute", None, False, None, 0.0, (2, 1), candidates, reasons, {}, [],
                                   {T("{mini1}"): {"cpu_busy": 1.0, "ncpu": 10}}, cfg={})
            heavy.drop_router_guard_candidates(candidates, reasons, reply)
        self.assertEqual(client.sent[T("{mini1}")]["router_guards"], [{"why": "class", "msg": PART}])
        self.assertEqual(candidates, [(0.5, T("{mini1}"))])          # CIQ gave the turn: its rule decided

    def test_without_the_queue_decision_heavys_refusal_holds(self):
        heavy._GATE_JOB["router_guards"] = {T("{mini1}"): [PART]}
        for placement in (None, {"mode": "shadow"}, {"mode": "order"}):
            candidates, reasons = [(0.5, T("{mini1}")), (0.4, T("{mini3}"))], {}
            heavy.drop_router_guard_candidates(candidates, reasons, placement)
            self.assertEqual(candidates, [(0.4, T("{mini3}"))], placement)
            self.assertEqual(reasons[T("{mini1}")], PART)

    def test_memory_guard_refuses_usage_above_the_limit(self):
        host = T("{mini1}")
        cfg = {"machines": {host: {"max_used_pct": 85}}}
        self.assertIsNone(heavy.memory_used_block(host, {"mem_used_pct": 85}, cfg))
        self.assertEqual(heavy.memory_used_block(host, {"mem_used_pct": 87.5}, cfg),
                         "memory guard: used 87.5% (app + wired + compressor) > 85%")

    def test_an_old_client_keeps_the_old_path(self):
        class Old(Client):
            REPORT_KEYS = ("cpu_at",)
        with mock.patch.object(heavy, "ciq_client", Old({})):
            self.assertFalse(heavy.ciq_router_guards_supported())
        with mock.patch.object(heavy, "ciq_client", Client({})):
            self.assertTrue(heavy.ciq_router_guards_supported())


if __name__ == "__main__":
    unittest.main()
