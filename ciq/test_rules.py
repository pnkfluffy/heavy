"""The admission rule registry: every CIQ refusal has a registry rule, and every rule
enforces. Run: python3 -m unittest -v test_rules"""
import os as _os
_os.environ.setdefault("COMPUTE_SITE_CONFIG", _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "testdata", "site.json"))
import ast
import json
import os
import random
import sys
import tempfile
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import ciq_site; ciq_site.isolate_tests()    # before the import of a queue module
import ciq
import ciq_rules
from ciq_site import T  # noqa: E402  (real names: the site file's names section)


def fit(**extra):
    return dict({"fit": True, "cpu": 2.0, "cores": 10, "mem": 60}, **extra)


class Base(unittest.TestCase):
    def setUp(self):
        self.log = []
        self.q = ciq.Queue(log=self.log.append)
        self.q.policy["mode"] = "order"
        self.now = 1000000.0

    def job(self, name, lane="work", **extra):
        job, reply = self.q.hello(dict({"id": name, "lane": lane, "submitted_at": self.now}, **extra), self.now)
        self.assertTrue(reply["ok"])
        return job


class PartCap(Base):
    local = ciq_site.get("hosts.local_alias")
    host = T("{mini1}")
    alternate = T("{mini2}")
    group = "suite:"
    part = {"groups": [group], "group": group, "default": 1, "overrides": {}}

    def report(self, job, *hosts):
        return self.q.report(job, {host: fit(cpu_at=self.now) for host in hosts}, self.now)

    def assert_capped(self, reply, count="1/1"):
        denial = reply["deny"].get(self.host, {})
        self.assertEqual(denial.get("rule"), "suite_part_cap", reply)
        self.assertIn(count, denial["why"])
        self.assertNotIn(self.host, reply["turn"])

    def test_local_batch_respects_part_cap_until_late_take_is_requeued(self):
        batch = {"project": "alpha", "id": "b1"}
        first, second = [self.job(name, "batch", part=self.part, merge_batch=batch, take_refusal=True)
                         for name in ("first", "second")]
        for job in (first, second):
            self.q.report(job, {}, self.now, merge_batch_local=True)
        self.assertTrue(self.q.take(first, self.local, self.now))
        self.assertFalse(self.q.take(second, self.local, self.now))
        self.assertEqual(self.q.counts["order_breaks"], 0)
        self.q.requeue(first, self.now, "late answer")
        self.assertTrue(self.q.take(second, self.local, self.now))

    def test_reported_remote_start_counts_even_after_its_turn_expires(self):
        batch = {"project": "alpha", "id": "b1"}
        job = self.job("remote", "batch", merge_batch=batch, take_refusal=True)
        self.q.policy["failed_grants"] = 1
        self.assertIn(self.host, self.report(job, self.host)["turn"])
        late = self.now + self.q.policy["grant_s"] + 1
        self.q.expire_turns(late)
        self.assertNotIn(self.host, job.turn)
        self.assertTrue(self.q.take(job, self.host, late))
        self.assertEqual(job.state, "running")

    def test_local_batch_waits_out_cooldown(self):
        self.q.policy.update(failed_grants=2, cooldown_s=60)
        batch = {"project": "alpha", "id": "b1"}
        job = self.job("retry", "batch", merge_batch=batch, take_refusal=True)
        self.q.report(job, {}, self.now, merge_batch_local=True)
        for _ in range(self.q.policy["failed_grants"]):
            self.q.lost(job, self.local, "local reservation failed", self.now)
        self.assertFalse(self.q.take(job, self.local, self.now))
        for elapsed in range(5, self.q.policy["cooldown_s"], 5):
            self.assertFalse(self.q.take(job, self.local, self.now + elapsed))
            self.q.lost(job, self.local, "local take refused", self.now + elapsed)
        self.assertTrue(self.q.take(job, self.local, self.now + self.q.policy["cooldown_s"]))

    def test_running_part_blocks_then_releases_the_host(self):
        first = self.job("first", "batch", part=self.part)
        second = self.job("second", "batch", part=self.part)
        self.assertEqual(self.report(first, self.host)["turn"], [self.host])
        self.assertTrue(self.q.take_turn(first, self.host, self.now))
        self.assert_capped(self.report(second, self.host))
        self.q.gone(first, self.now)
        self.assertEqual(self.report(second, self.host)["turn"], [self.host])

    def test_live_turn_blocks_until_expiration(self):
        first = self.job("first", "batch", part=self.part)
        second = self.job("second", "batch", part=self.part)
        self.assertEqual(self.report(first, self.host)["turn"], [self.host])
        self.assert_capped(self.report(second, self.host))
        self.now += max(self.q.policy["grant_s"], self.q.short_turn_ttl(self.host) or 0) + 1
        self.assertEqual(self.report(second, self.host)["turn"], [self.host])

    def test_running_and_offered_parts_count_together(self):
        part = dict(self.part, overrides={self.host: 2})
        first, second, third = [self.job(name, "batch", part=part) for name in ("first", "second", "third")]
        self.assertEqual(self.report(first, self.host)["turn"], [self.host])
        self.assertTrue(self.q.take_turn(first, self.host, self.now))
        self.assertEqual(self.report(second, self.host)["turn"], [self.host])
        self.assert_capped(self.report(third, self.host), "2/2")

    def test_cross_lane_member_blocks_and_an_alternate_gets_the_offer(self):
        trace = []
        self.q.trace = trace.append
        first = self.job("first", "work", part={"groups": [self.group]})
        second = self.job("second", "batch", part=self.part)
        self.assertTrue(self.q.take(first, self.host, self.now))
        reply = self.report(second, self.host, self.alternate)
        self.assert_capped(reply)
        self.assertEqual(reply["turn"], [self.alternate])
        self.assertIn({self.host: "suite_part_cap"},
                      [row["hosts"] for row in self.log if row["ev"] == "rule_refuse" and row["job"] == second.id])
        self.assertEqual(trace[-1]["facts"]["hosts"][self.host], "part_cap")

    def test_missing_and_null_are_legacy_jobs(self):
        first = self.job("first", "work", part={"groups": [self.group]})
        self.assertTrue(self.q.take(first, self.host, self.now))
        for name, extra in (("missing", {}), ("null", {"part": None})):
            with self.subTest(name=name):
                job = self.job(name, "batch", **extra)
                self.assertEqual(self.report(job, self.host)["turn"], [self.host])
                self.q.gone(job, self.now)


class PairSlot(Base):
    host, alternate = T("{mini1}"), T("{mini2}")
    batch = {"project": "project", "id": "one"}
    part = {"groups": ["suite:"], "group": "suite:", "default": 2}

    def setUp(self):
        super().setUp()
        rule = {"task_prefix": "suite:", "pair_hosts": [self.host]}
        with mock.patch.object(ciq.sampler, "routing", return_value={"part_caps": [rule]}):
            self.q = ciq.Queue(log=self.log.append)
        self.q.policy["mode"] = "order"
        self.first = self.job("first", "batch", merge_batch=self.batch, part=self.part)
        self.assertEqual(self.report(self.first)["turn"], [self.host])
        self.assertTrue(self.q.take_turn(self.first, self.host, self.now))
        self.second = self.job("second", "batch", merge_batch=self.batch, part=self.part, cpu=6)

    def report(self, job, **extra):
        return self.q.report(job, {self.host: fit(cpu_at=self.now, **extra)}, self.now)

    def test_only_the_joining_part_and_priority_lanes_can_start(self):
        holder = self.job("holder", "gate")
        self.assertEqual(self.report(holder)["turn"], [self.host])
        self.assertEqual(self.report(self.second)["turn"], [])
        self.q.gone(holder, self.now)
        for lane in ("work", "batch", "release", "gate", "hotfix", "revert"):
            with self.subTest(lane=lane):
                job = self.job(lane, lane)
                reply = self.report(job)
                if lane in ("release", "batch", "work"):
                    self.assertEqual(reply["deny"][self.host]["rule"], "suite_part_cap")
                    self.assertEqual(reply["turn"], [])
                else:
                    self.assertEqual(reply["turn"], [self.host])
                self.q.gone(job, self.now)
        self.assertEqual(self.report(self.second)["turn"], [self.host])
        self.assertTrue(self.q.take_turn(self.second, self.host, self.now))

    def test_release_granted_before_the_sibling_reports_yields_at_take(self):
        guard = {"why": "class", "msg": "part cap %s suite:* 1/2, another job runs there" % self.host}
        self.assertEqual(self.report(self.second, router_guards=[guard])["turn"], [])
        release = self.job("release", "release", cpu=6)
        self.assertEqual(self.report(release)["turn"], [self.host])
        self.assertEqual(self.report(self.second)["turn"], [])
        self.assertFalse(self.q.take_turn(release, self.host, self.now))
        self.assertEqual(self.report(self.second)["turn"], [self.host])
        self.assertTrue(self.q.take_turn(self.second, self.host, self.now))

    def test_no_reservation_for_an_unusable_or_unrelated_part(self):
        release = self.job("release", "release")
        self.second.report_at = self.now
        self.second.hosts = {self.host: fit(), self.alternate: fit()}
        def refusal():
            return self.q.part_cap_refusal(release, self.host, self.now)
        self.assertIsNotNone(refusal())
        for field, value in (
                ("report_at", self.now - self.q.policy["fresh_s"] - 1),
                ("hosts", {self.host: fit(fit=False)}), ("hosts", {self.alternate: fit()}),
                ("hosts", {self.host: fit(placement_cpu=True, cpu=10, cpu_at=self.now)}),
                ("cool", {self.host: self.now + 10}), ("mem_denied", {self.host}),
                ("pin", self.alternate), ("turn", {self.alternate: self.now}),
                ("part", dict(self.part, overrides={self.host: 1})), ("part", {}),
                ("batch_key", ("project", "two")), ("batch_key", ("another", "one")),
                ("rerun", "shadow"), ("dry", True)):
            with self.subTest(field=field, value=value), mock.patch.object(self.second, field, value):
                self.assertIsNone(refusal())
        with mock.patch.object(self.second, "turn", {self.alternate: self.now}):
            self.q.closed[self.alternate] = {"until": self.now + 10}
            self.assertIsNotNone(refusal())
        with mock.patch.object(self.q, "pair_hosts", {"suite:": [self.alternate]}):
            self.assertIsNone(refusal())
        gate = self.job("gate", "gate")
        self.assertTrue(self.q.take(gate, self.host, self.now))
        self.assertIsNone(refusal())
        self.q.gone(gate, self.now)
        self.q.gone(self.second, self.now)
        self.assertEqual(self.report(release)["turn"], [self.host])


class Registry(Base):
    def test_every_refusal_of_a_pass_names_its_rule(self):
        why = "memory guard: used 87.5% (app + wired + compressor) > 85%"
        job = self.job("one")
        self.q.policy["sampler"] = False
        reply = self.q.report(job, {T("{mini3}"): fit(memory_guard=[["gt", 87.5, 85, why]]),
                                    T("{mini1}"): fit(cpu=10, cpu_at=self.now),
                                    T("{mini2}"): {"fit": False, "why": "disk", "msg": "disk internal 19-0-0.5=18<20GB"}},
                              self.now, cpu_gate=True)
        self.assertEqual(reply["deny"][T("{mini3}")]["rule"], "mem_used")
        self.assertEqual(reply["deny"][T("{mini1}")]["rule"], "cpu_busy")
        record = [row for row in self.log if row["ev"] == "rule_refuse"][-1]
        self.assertEqual(record["hosts"], {T("{mini3}"): "mem_used", T("{mini1}"): "cpu_busy", T("{mini2}"): "disk_floor"})

    def test_a_legacy_shadow_mode_does_not_disable_the_memory_guard(self):
        why = "memory guard: used 87.5% (app + wired + compressor) > 85%"
        self.q.policy["rules"] = {"mem_used": {"mode": "shadow", "_note": "test"}}
        job = self.job("one")
        report = {T("{mini3}"): fit(memory_guard=[["gt", 87.5, 85, why]])}
        reply = self.q.report(job, report, self.now)
        self.assertEqual(reply["turn"], [])
        self.assertEqual(reply["deny"][T("{mini3}")]["rule"], "mem_used")
        self.assertFalse(any(row["ev"] == "rule_shadow" for row in self.log))

    def test_registry_rules_have_every_field(self):
        self.assertEqual(ciq_rules.validate(), [])
        broken = [dict(ciq_rules.RULES[0], harm="")]
        self.assertIn((broken[0]["id"], "missing harm"), ciq_rules.validate(broken))

    def test_ciq_builds_no_refusal_outside_refuse(self):
        """Source check: a dict literal with the keys kind and why is a refusal; only ciq_rules.refuse builds one."""
        tree = ast.parse(open(os.path.join(HERE, "ciq.py")).read())
        found = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Dict):
                keys = {key.value for key in node.keys if isinstance(key, ast.Constant)}
                if {"kind", "why"} <= keys:
                    found.append(node.lineno)
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "dict":
                names = {kw.arg for kw in node.keywords}
                if "why" in names and node.args and getattr(node.args[0], "id", "") == "denial":
                    found.append(node.lineno)
        self.assertEqual(found, [], "refusals built outside Queue.refuse at ciq.py lines %s" % found)

    def test_texts_classify(self):
        cases = {
            "disk gate (CIQ): 31.94 free - 0.50 need < 32.00 GiB": ("disk_floor", False),
            "disk slow: read latency_ms 4200": ("disk_slow", False),
            "memory guard: mem free 8.0% < 10%": ("mem_pressure", False),
            "memory free 9.0% below 10.0%": ("mem_pressure", False),
            "disk internal 19-0-0.5=18<20GB": ("disk_floor", False),
            "disk gate (CIQ): 84.91 - 70.00 reserved - 5.00 need < 12.00 GiB": (None, None),     # deleted disk_reservation
            "memory guard: used 86.0% (app + wired + compressor) > 85%": ("mem_used", True),
            "memory guard: used 95.0% (app + wired + compressor) > 85%": ("mem_used", False),
            "memory guard: swap-outs 99022 pages/min > 3000": ("mem_pressure", False),
            "CPU placement: 0.00 free, 2.00 needed, 10.00 busy, 0.00 warmup": ("cpu_busy", False),
            "20260101021950-17d0 (work, due 394s earlier) goes first": ("queue_order", True),
            "host probe unavailable": ("probe_missing", None),
            "home probe unavailable": ("probe_missing", None),
            "tool missing: go": ("incompatible", False),
            "host-a: tool missing: node@22,git-lfs": ("incompatible", False),
            "host-a: requirement java,go not offered": ("incompatible", False),
            T("{linux1}: platform linux, job wants --os darwin"): ("incompatible", False),
            "platform linux, job wants --os darwin": ("incompatible", False),
            T("suite gate: part cap {mini1} /x/{web}:* 1/1"): ("suite_part_cap", None),
            "tool_java: exit 1": ("incompatible", False),
            "host-a: no docker or services jobs": ("incompatible", False),
            "host-a: headed-session capability not offered": ("incompatible", False),
            "host-a cannot run this job": ("incompatible", False),
            "host-a is in never_use_hosts": ("incompatible", False),
            T("{linux1}: command matches deny /Applications/"): ("incompatible", False),
            "asks for --os darwin": ("incompatible", False),
            T("asks for --os darwin; {linux1} is linux"): ("incompatible", False),
            "routing.json command_platforms needs darwin": ("incompatible", False),
            T("routing.json command_platforms needs darwin; {linux1} is linux"): ("incompatible", False),
            "needs docker": ("incompatible", False),
            T("needs docker; {linux1} does not have it"): ("incompatible", False),
            T("needs go; {linux1} has no such tool on PATH"): ("incompatible", False),
            "needs docker,app-batch-away-mini3,app-batch-mac": ("incompatible", False),
            "Node 22.22.1 missing from runner cache (installed: 22.22.2, 22.23.4)": ("incompatible", False),
            "app_batch_away_mini3: exit 1": ("incompatible", False),
            "avoid-host: the caller asked for another host": ("host_excluded", False),
            "infra retry: this job already failed on this host": ("host_excluded", False),
            "storage reservation: this job exhausted its attempts": ("host_excluded", False),
            "prefer-not: a rerun waits for another host first": ("prefer_other_host", True),
            "healthy host: load1 20.12 >= 10 CPUs": ("cpu_busy", False),
            "healthy host: one-minute load or CPU count unavailable or stale": ("probe_missing", None),
            T("{linux1} is 92% busy and it usually runs 34 s"): ("cpu_busy", False),
            "agent-run.slice has 2.0 of 16 cores free and it needs 4.0": ("cpu_busy", False),
            T("{linux1} is under pressure (load1 56 > 20) and it has no timing history"): ("cpu_busy", False),
            T("{linux1} is under pressure (agent-run.slice throttled in 100% of its periods > 10%) and it has no timing history"): ("cpu_busy", False),
            T("{linux1} is under pressure (MemAvailable 17.6 GiB < 20) and it has no timing history"): ("mem_pressure", False),
            "whole test suite": ("home_suite_offload", None),
        }
        for text, want in cases.items():
            self.assertEqual(ciq_rules.text_room(text), want, text)
        for text in ("a text no rule makes", "workshop: exit 1", "docker container still starting",
                     "runner role assignment pending", "platform: probe did not return",
                     "invented refusal: no rule makes this"):
            self.assertEqual(ciq_rules.classify(text), (None, None), text)

    def test_router_refusals_are_registered(self):
        """Every live router refusal constant and agent/gate refusal template classifies both live and after replay
        parts() splitting. Runs whenever the companion router tree (.router-src, ../router or CIQ_ROUTER_SRC) exists."""
        import importlib.util
        router_root = next((p for p in (
            os.environ.get("CIQ_ROUTER_SRC"),
            os.path.join(HERE, ".router-src"),
            os.path.dirname(HERE),
        ) if p and os.path.isfile(os.path.join(p, "router", "agent_placement.py"))), None)
        if not router_root:
            self.skipTest("no companion router tree (.router-src, ../router or CIQ_ROUTER_SRC)")
        texts = []
        for rel in ("router/heavy.py", "router/placement.py", "router/gate_paths.py"):
            with open(os.path.join(router_root, rel), encoding="utf-8") as stream:
                tree = ast.parse(stream.read())
            for node in tree.body:
                if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
                    for target in node.targets:
                        if isinstance(target, ast.Name) and target.id.endswith("_REASON"):
                            texts.append((f"{rel}:{target.id}", node.value.value))
        def load_mod(name, path):
            spec = importlib.util.spec_from_file_location(name, path)
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            return mod
        router_dir = os.path.join(router_root, "router")
        saved_path, saved_mods = list(sys.path), set(sys.modules)
        try:
            sys.path.insert(0, router_dir)
            gate_adm = load_mod("_ciq_test_gate_adm", os.path.join(router_dir, "remote", "gate_admission.py"))
            agent_pl = load_mod("_ciq_test_agent_pl", os.path.join(router_dir, "agent_placement.py"))
            placement_mod = load_mod("_ciq_test_placement", os.path.join(router_dir, "placement.py"))
            with mock.patch.object(placement_mod, "host_node_version", return_value=None):
                texts.append(("placement.node_requirement_block",
                              placement_mod.node_requirement_block("22.22.1", {"node_versions": ["22.22.2"]})))
                texts.append(("placement.node_requirement_block_none",
                              placement_mod.node_requirement_block("22.22.1", {})))
            for sample, label in ((None, "missing"), ((20.0, 10), "load1")):
                texts.append(("gate_admission:" + label, gate_adm.healthy_load_refusal(sample, True)))
            for flag, (_, reason) in sorted(agent_pl.ELSEWHERE.items()):
                texts.append(("agent_placement.ELSEWHERE:" + flag, reason))
            offload = agent_pl.Offload(0.75, 30.0, 16.0, agent_pl.Pressure(20.0, 20.0, 0.1))
            base = dict(lane="work", home=True, home_name="host-a", git=True, offload=offload)
            calls = [
                ("cap_missing", agent_pl.Call(**base, needs=frozenset(("docker",)))),
                ("cap_failed", agent_pl.Call(**base, needs=frozenset(("docker",)),
                                             capability_checks={"docker": agent_pl.CapabilityCheck.FAILED})),
                ("missing_tool", agent_pl.Call(**base, missing_tools=("go",))),
                ("os_asked", agent_pl.Call(**base, os="darwin", os_asked=True)),
                ("os_config", agent_pl.Call(**base, os="darwin", os_asked=False)),
                ("host_flag", agent_pl.Call(**base, options=("--host", "host-b"))),
                ("avoid_flag", agent_pl.Call(**base, options=("--avoid-host", "host-a"))),
                ("strict_env", agent_pl.Call(**base, env={"COMPUTE_STRICT_HOST": "1"})),
                ("project_off", agent_pl.Call(**base, project="demo", off=frozenset(("demo",)))),
                ("whole_suite", agent_pl.Call(**base, suite=object())),
                ("slice_room", agent_pl.Call(**base, room=agent_pl.Room(15.0, 4.0))),
                ("busy_usual", agent_pl.Call(**base, cpu_busy=0.92, usual=agent_pl.Usual(40.0, 1.0))),
                ("pressure_load1", agent_pl.Call(**base, pressure=agent_pl.Pressure(25.0, 30.0, 0.0))),
                ("pressure_mem", agent_pl.Call(**base, pressure=agent_pl.Pressure(5.0, 10.0, 0.0))),
                ("pressure_throttle", agent_pl.Call(**base, pressure=agent_pl.Pressure(5.0, 30.0, 0.5))),
            ]
            for label, call in calls:
                placed = agent_pl.decide(call)
                self.assertEqual(placed.kind, "routed", (label, placed))
                texts.append(("agent_placement:" + label, placed.reason))
        finally:
            sys.path[:] = saved_path
            for mod_name in set(sys.modules) - saved_mods:
                sys.modules.pop(mod_name, None)
        routing_path = os.path.join(router_root, "config", "routing.json")
        if os.path.isfile(routing_path):
            with open(routing_path, encoding="utf-8") as stream:
                probes = json.loads(stream.read()).get("capability_probes") or {}
            for name in sorted(probes):
                if name.startswith("tool_") or "_batch_away_" in name:
                    texts.append(("routing.json:" + name, f"{name}: exit 1"))
        for label, text in texts:
            rule_id = ciq_rules.classify(text)[0]
            self.assertIsNotNone(rule_id, f"unregistered router refusal ({label}): {text!r}")
            parts = ciq_rules.parts(f"host-a: {text}")
            self.assertTrue(parts, f"replay parts() dropped router refusal ({label}): {text!r}")
            for _, part in parts:
                self.assertEqual(ciq_rules.classify(part)[0], rule_id,
                                 f"replay parts() changed rule for {label}: {part!r}")

    def test_replay_counts_job_seconds_by_rule(self):
        rows = [
            {"t": 0, "ev": "wait", "job": "a", "why": T("{mini3}: memory guard: used 86.0% (app + wired + compressor) > 85%; "
                                                    "{mini1}: CPU placement: 0.00 free, 2.00 needed, 10.00 busy, 0.00 warmup")},
            {"t": 100, "ev": "wait", "job": "a", "why": T("{mini3}: something new")},
            {"t": 160, "ev": "start", "job": "a"},
        ]
        result = ciq_rules.replay(rows)
        self.assertEqual(result["rules"]["mem_used"]["with_room_s"], 100)
        self.assertEqual(result["rules"]["cpu_busy"]["job_s"], 100)
        self.assertEqual(result["rules"]["cpu_busy"]["with_room_s"], 0)
        self.assertEqual(result["with_room_s"], 100)
        self.assertEqual(result["unknown"], {"something new": 60})


class Meter(Base):
    def disk(self, free, need=5.0, floor=12.0):
        return {"free_gib": free, "floor_gib": floor, "need_gib": need, "default_gib": 5.0, "measured_at": self.now}

    def test_a_guard_refusal_under_the_capacity_line_counts_with_room(self):
        """heavy's 85 % memory guard refuses at 86 % used: under the 92 % capacity line the host has room."""
        why = "memory guard: used 86.0% (app + wired + compressor) > 85%"
        job = self.job("waiting")
        report = {T("{mini1}"): fit(cpu=2.0, cpu_at=self.now, memory_guard=[["gt", 86.0, 85, why]])}
        reply = self.q.report(job, report, self.now)
        self.assertEqual(reply["deny"][T("{mini1}")]["rule"], "mem_used")
        self.assertNotIn(T("{mini1}"), self.q.room_hosts(job))              # the old meter: no room
        self.assertTrue(self.q.measured_room(job, T("{mini1}"), "mem_used", reply["deny"][T("{mini1}")]))
        self.q.report(job, report, self.now + 20)
        rules = self.q.rules_status(self.now + 20)
        self.assertEqual(rules["by_rule"]["mem_used"]["with_room_s"], 20)
        self.assertEqual(rules["with_room_s"], 20)
        record = [row for row in self.log if row["ev"] == "rule_refuse"][-1]
        self.assertEqual(record["with_room"], [T("{mini1}")])

    def test_a_capacity_refusal_has_no_room(self):
        self.q.policy["sampler"] = False
        job = self.job("waiting")
        report = {T("{mini1}"): fit(cpu=10, cpu_at=self.now), T("{mini3}"): fit(cpu=2, cpu_at=self.now, disk_inputs=self.disk(14.0))}
        self.q.report(job, report, self.now, cpu_gate=True)
        report = {T("{mini1}"): fit(cpu=10, cpu_at=self.now + 10), T("{mini3}"): fit(cpu=2, cpu_at=self.now + 10, disk_inputs=self.disk(14.0))}
        self.q.report(job, report, self.now + 10, cpu_gate=True)
        rules = self.q.rules_status(self.now + 10)
        self.assertEqual(rules["by_rule"]["cpu_busy"], dict(rules["by_rule"]["cpu_busy"], job_s=10, with_room_s=0))
        self.assertEqual(rules["by_rule"]["disk_floor"]["with_room_s"], 0)
        self.assertEqual(rules["with_room_s"], 0)

    def test_the_85_percent_guard_has_room_under_the_capacity_line(self):
        job = self.job("waiting")
        report = {T("{mini3}"): {"fit": False, "why": "mem", "msg": "memory guard: used 86.0% (app + wired + compressor) > 85%"},
                  T("{mini1}"): {"fit": False, "why": "mem", "msg": "memory guard: used 96.0% (app + wired + compressor) > 85%"}}
        self.assertTrue(self.q.measured_room(job, T("{mini3}"), "mem_used") is False)   # no report yet
        self.q.report(job, report, self.now)
        self.assertTrue(self.q.measured_room(job, T("{mini3}"), "mem_used"))
        self.assertFalse(self.q.measured_room(job, T("{mini1}"), "mem_used"))

    def test_a_job_with_a_turn_books_no_room(self):
        job = self.job("waiting")
        self.q.report(job, {T("{mini1}"): fit(cpu_at=self.now), T("{mini3}"): fit(cpu=10, cpu_at=self.now)}, self.now)
        self.q.report(job, {T("{mini1}"): fit(cpu_at=self.now)}, self.now + 10)
        self.assertEqual(self.q.rules_status(self.now + 10)["with_room_s"], 0)


class Relaxations(Base):
    """the relaxations of the rules."""

    def disk(self, free, need=2.0, floor=30.0, at=None):
        return {"free_gib": free, "floor_gib": floor, "need_gib": need, "default_gib": 2.0,
                "measured_at": self.now if at is None else at}

    def run_on(self, host, name, at):
        other = self.job(name)
        self.q.report(other, {host: fit(cpu_at=at, disk_inputs=self.disk(200.0, need=5.0, at=at))}, at)
        self.q.take(other, host, at)
        return other

    def test_an_earlier_job_blocks_only_while_the_host_cannot_start_both(self):
        earlier = self.job("earlier", lane="gate", cpu=2.0)
        later = self.job("later", lane="batch", cpu=2.0)
        self.q.report(earlier, {T("{mini1}"): fit(cpu=2.0)}, self.now)
        self.assertEqual(self.q.report(later, {T("{mini1}"): fit(cpu=2.0)}, self.now + 1)["deny"][T("{mini1}")]["rule"],
                         "one_turn")          # the earlier job's live turn holds the host whatever the room
        later_at = self.now + 31              # grant_s 30: the earlier job waits without a turn
        self.assertEqual(self.q.report(later, {T("{mini1}"): fit(cpu=2.0)}, later_at + 1)["turn"], [T("{mini1}")])
        self.q.lost(later, T("{mini1}"), "test", later_at + 2)
        tight = fit(cpu=7.0)                 # 3 idle cores: not room for 2 + 2
        self.assertEqual(self.q.report(later, {T("{mini1}"): tight}, later_at + 3)["deny"][T("{mini1}")]["rule"], "queue_order")

    def test_turn_seconds_name_their_host(self):
        job = self.job("one")
        self.q.report(job, {T("{laptop}"): fit(cpu_at=self.now)}, self.now)
        self.q.report(job, {T("{laptop}"): fit(cpu_at=self.now + 20)}, self.now + 20)
        minute = int((self.now + 20) // 60)
        self.assertEqual(self.q.room[minute].get(T("turnhost|work|{laptop}")), 20.0)
        self.assertEqual(self.q.room[minute].get("cause|work|turn"), 20.0)


class OneTurnAlways(Base):
    """no setting or meter can stop the one-turn rule. Once the demoter
    shadowed queue_order and one turn per host went with it (no turn refusal for two hours)."""

    HOST = T("{mini3}")
    MODE_VALUES = ("enforce", "shadow", "act", "log", "off", None)

    def settings(self):
        for value in self.MODE_VALUES:
            for rule_id in ("queue_order", "one_turn"):
                yield rule_id, lambda q, r=rule_id, v=value: q.policy.setdefault("rules", {}).update({r: {"mode": v}})
        yield "old one_per_host", lambda q: q.policy["turns"].update(one_per_host=False)

    def second_waits(self, change, measured, order_shadow):
        self.setUp()
        change(self.q)
        if order_shadow:
            self.q.policy.setdefault("rules", {}).setdefault("queue_order", {"_note": "t"})["mode"] = "shadow"
        report = (lambda: {self.HOST: fit(cpu=0, cpu_at=self.now)}) if measured else (lambda: {self.HOST: fit(cpu=0)})
        first, second = self.job("first"), self.job("second")
        self.assertEqual(self.q.report(first, report(), self.now, cpu_gate=measured)["turn"], [self.HOST])
        reply = self.q.report(second, report(), self.now + 1, cpu_gate=measured)
        self.assertEqual(reply["turn"], [])
        self.assertEqual(reply["deny"][self.HOST]["job"], "first")
        self.assertFalse(self.q.take_turn(second, self.HOST, self.now + 1))
        self.assertTrue(self.q.take_turn(first, self.HOST, self.now + 2))
        self.assertEqual(self.q.report(second, report(), self.now + 3, cpu_gate=measured)["turn"], [self.HOST])

    def test_no_setting_or_meter_stops_the_one_turn_rule(self):
        for name, change in self.settings():
            for measured in (False, True):
                for order_shadow in (False, True):     # with queue_order in shadow lane order hides nothing
                    with self.subTest(setting=name, measured=measured, order_shadow=order_shadow):
                        self.second_waits(change, measured, order_shadow)

    def test_the_one_turn_texts_classify(self):
        self.assertEqual(ciq_rules.classify("turn on mini3 given to first 1s ago")[0], "one_turn")
        self.assertEqual(ciq_rules.classify("previous turn not taken; host cooling down")[0], "one_turn")



class RouterGuards(Base):
    """heavy sends its part cap refusal as a router guard; CIQ enforces it."""

    PART = {"why": "class", "msg": T("suite gate: part cap {mini1} {app}-batch-* 3/3")}

    def test_an_enforced_router_guard_refuses_as_before(self):
        job = self.job("one")
        reply = self.q.report(job, {T("{mini1}"): fit(cpu_at=self.now, router_guards=[self.PART])}, self.now)
        self.assertEqual(reply["turn"], [])
        self.assertIs(reply["router_guards"], True)
        self.assertEqual(job.hosts[T("{mini1}")], dict(job.hosts[T("{mini1}")], fit=False, why="class", msg=self.PART["msg"]))
        self.assertNotIn("router_guards", job.hosts[T("{mini1}")])
        record = [row for row in self.log if row["ev"] == "rule_refuse"][-1]
        self.assertEqual(record["hosts"], {T("{mini1}"): "suite_part_cap"})

    def test_the_same_pass_as_heavys_old_refusal(self):
        old, new = self.job("old"), self.job("new")
        before = self.q.report(old, {T("{mini1}"): {"fit": False, "why": "class", "msg": self.PART["msg"], "cpu": 2.0, "cores": 10,
                                              "mem": 60}}, self.now)
        after = self.q.report(new, {T("{mini1}"): fit(router_guards=[self.PART])}, self.now)
        self.assertEqual((before["turn"], before["deny"]), (after["turn"], after["deny"]))

    def test_legacy_shadow_setting_cannot_disable_the_part_cap(self):
        self.q.policy["rules"] = {"suite_part_cap": {"mode": "shadow"}}
        job = self.job("one")
        reply = self.q.report(job, {T("{mini1}"): fit(cpu_at=self.now, router_guards=[self.PART])}, self.now)
        self.assertEqual(reply["turn"], [])
        self.assertEqual(job.hosts[T("{mini1}")]["msg"], self.PART["msg"])

    def test_the_client_sends_the_router_guards(self):
        import ciq_client
        self.assertIn("router_guards", ciq_client.REPORT_KEYS)
        self.assertEqual(ciq_client.cpu_report({"cpu_at": 1, "router_guards": [self.PART]})["router_guards"], [self.PART])


# ---- smoothed cpu_busy line ----------------------------------------------------------------


class AuditCore(Base):
    """Check queue scheduling and reporting across projects."""
    hosts = (T("{mini1}"), T("{mini2}"))
    part = {"groups": ["suite:"], "group": "suite:", "default": 1, "overrides": {}}

    def batch(self, name, project, batch=None, **extra):
        return self.job(name, "batch", merge_batch={"project": project, "id": batch or name}, **extra)

    def report(self, job, fits=True, **options):
        row = fit(cpu_at=self.now) if fits else {"fit": False, "why": "cpu", "cpu": 9.0, "cores": 10}
        return self.q.report(job, {host: dict(row) for host in self.hosts}, self.now, cpu_gate=True, **options)

    def start(self, job):
        self.assertTrue(self.q.take_turn(job, self.report(job)["turn"][0], self.now))

    def hand_over(self, holder, rival, victim):
        """The rival's pass comes first after the holder's end."""
        self.q.gone(holder, self.now)
        first = self.report(rival)
        return first, self.report(victim)

    def test_a_late_batch_that_was_held_takes_the_turn_before_a_younger_batch(self):
        for name, projects in (("three projects", ("alpha", "beta", "gamma")), ("unit and core", ("p", "p", "p"))):
            with self.subTest(name):
                self.setUp()
                late = self.q.policy["lanes"]["batch"]
                holder = self.batch("holder", projects[0])
                self.start(holder)
                victim = self.batch("victim", projects[1])
                waits = []
                for lap in range(1, 6):
                    self.now += 590
                    self.assertIn("merge_batch_hold", self.report(victim))
                    rival = self.batch("rival-%d" % lap, projects[2])
                    self.report(rival)
                    self.now += 10
                    first, second = self.hand_over(holder, rival, victim)
                    if second["turn"]:
                        self.assertIn("merge_batch_hold", first)
                        break
                    waits.append(self.now - victim.submitted)
                    self.assertTrue(self.q.take_turn(rival, first["turn"][0], self.now))
                    holder = rival
                self.assertTrue(second["turn"], "no turn after %s s" % waits)
                self.assertTrue(all(wait <= late for wait in waits), waits)
                self.assertLessEqual(self.now - victim.submitted, late + 600)

    def test_a_late_batch_that_finds_no_mac_does_not_hold_the_turn(self):
        holder, victim, rival = self.batch("holder", "alpha"), self.batch("victim", "beta"), self.batch("rival", "gamma")
        self.start(holder)
        self.now += 2000
        self.report(victim)
        first, second = self.hand_over(holder, rival, victim)
        self.assertIn("merge_batch_hold", first)
        self.assertEqual(self.report(victim, fits=False)["turn"], [])
        self.assertEqual(len(self.report(rival)["turn"]), 1)

    def test_a_late_batch_that_stops_passing_blocks_no_longer_than_its_report_is_fresh(self):
        holder, victim, rival = self.batch("holder", "alpha"), self.batch("victim", "beta"), self.batch("rival", "gamma")
        self.start(holder)
        self.now += 2000
        self.report(victim)
        self.q.gone(holder, self.now)
        self.assertIn("merge_batch_hold", self.report(rival))
        self.now += 2 * self.q.policy["fresh_s"] + 1
        self.q.expire(self.now)
        self.assertEqual(len(self.report(rival)["turn"]), 1)

    def test_a_held_rival_gets_first_try_before_its_deadline(self):
        holder, victim, rival = self.batch("holder", "alpha"), self.batch("victim", "beta"), self.batch("rival", "gamma")
        self.start(holder)
        self.now += self.q.policy["lanes"]["batch"] - 1
        self.report(victim)
        first, second = self.hand_over(holder, rival, victim)
        self.assertIn("merge_batch_hold", first)
        self.assertTrue(second["turn"])

    def test_a_plain_take_over_the_part_cap_is_recorded_and_logged_as_a_break(self):
        host = self.hosts[0]
        first, second, third, fourth = (self.job("part-%d" % i, "gate", part=self.part) for i in range(4))
        self.assertTrue(self.q.take(first, host, self.now))
        self.assertEqual(self.q.counts["order_breaks"], 0)
        self.assertTrue(self.q.take(second, host, self.now))
        self.assertEqual((second.state, second.host, self.q.counts["order_breaks"]), ("running", host, 1))
        rows = [row for row in self.log if row["ev"] == "order_break"]
        self.assertEqual([(row["job"], row["rule"]) for row in rows], [(second.id, "suite_part_cap")])
        self.assertIn("2/1", self.q.report(third, {host: fit(cpu_at=self.now)}, self.now)["deny"][host]["why"])

    def test_a_turn_is_not_taken_when_a_plain_take_filled_the_part_cap(self):
        host = self.hosts[0]
        first, second = (self.job("part-%d" % i, "gate", part=self.part) for i in range(2))
        self.assertEqual(self.q.report(first, {host: fit(cpu_at=self.now)}, self.now)["turn"], [host])
        self.assertTrue(self.q.take(second, host, self.now))
        self.assertFalse(self.q.take_turn(first, host, self.now))
        self.assertEqual(first.state, "waiting")

    def test_a_part_cap_of_zero_is_no_cap_as_in_heavy(self):
        host = self.hosts[0]
        for name, part in (("default", dict(self.part, default=0)), ("override", dict(self.part, overrides={host: 0}))):
            with self.subTest(name):
                self.setUp()
                first, second = (self.job("part-%d" % i, "gate", part=part) for i in range(2))
                self.assertTrue(self.q.take(first, host, self.now))
                self.assertIsNone(self.q.part_cap_refusal(second, host, self.now))
                self.assertTrue(self.q.take(second, host, self.now))
                self.assertEqual(self.q.counts["order_breaks"], 0)

    def test_the_offer_of_a_batch_leaves_with_its_last_job(self):
        for index in range(20):
            job = self.batch("offer-%d" % index, "project-%d" % index, take_refusal=True)
            peer = self.batch("peer-%d" % index, "project-%d" % index, "offer-%d" % index, take_refusal=True)
            self.q.report(job, {}, self.now, cpu_gate=True, merge_batch_local=True)
            self.assertEqual(list(self.q.offers), [job.batch_key])
            self.now += self.q.policy["grant_s"] + 1
            self.q.expire(self.now)
            self.q.gone(job, self.now)
            self.q.expire(self.now)
            self.assertEqual(list(self.q.offers), [job.batch_key])
            self.q.gone(peer, self.now)
            self.q.expire(self.now)
            self.assertEqual(self.q.offers, {})

    def test_an_offer_younger_than_the_grant_time_outlives_its_batch(self):
        job = self.batch("offer", "alpha", take_refusal=True)
        self.q.report(job, {}, self.now, cpu_gate=True, merge_batch_local=True)
        self.q.gone(job, self.now + 20)
        self.q.expire(self.now + 20)
        self.assertEqual(self.q.offers, {job.batch_key: self.now})
        self.q.expire(self.now + self.q.policy["grant_s"] + 1)
        self.assertEqual(self.q.offers, {})

    def test_a_second_take_of_a_running_job_is_not_a_second_start(self):
        host, other = self.hosts
        job = self.job("once", "gate")
        self.assertTrue(self.q.take(job, host, self.now))
        self.assertTrue(self.q.take(job, host, self.now + 1))
        self.assertFalse(self.q.take(job, other, self.now + 2))
        self.assertEqual((job.host, job.started, self.q.counts["started"]), (host, self.now, 1))
        self.assertEqual([row["ev"] for row in self.log if row["ev"] == "start"], ["start"])
        self.assertEqual(sum(self.q.scheduler_hour(self.now).starts.values()), 1)

    def test_a_host_row_with_a_bad_number_is_dropped_and_the_pass_answers(self):
        host, other = self.hosts
        job = self.job("rows")
        for key, value in (("cores", "10"), ("cpu", "lots"), ("mem", [60]), ("cpu_at", {}), ("cores", float("nan")),
                           ("cpu", float("inf")), ("cpu", -1), ("cores", True)):
            for row in (fit(cpu_at=self.now), {"fit": False, "why": "policy", "cpu": 1.0, "cores": 10}):
                with self.subTest(key=key, value=value, fit=row["fit"]):
                    reply = self.q.report(job, {host: dict(row, **{key: value}), other: fit(cpu_at=self.now)}, self.now,
                                          cpu_gate=True)
                    self.assertEqual((reply["turn"], reply["deny"]), ([other], {}))
                    self.assertNotIn(host, job.hosts)
                    json.dumps(self.q.status(self.now), allow_nan=False)

    def test_no_host_row_makes_a_pass_or_the_status_raise(self):
        keys = ("fit", "why", "msg", "cpu", "cores", "mem", "cpu_at", "cpu_grants", "cpu_jobs", "disk_inputs", "load",
                "load_sample", "placement_cpu", "completed", "memory_guard", "disk_guard")
        values = ("10", "lots", [], {}, None, True, False, -1, float("nan"), float("inf"), [1], {"a": 1}, 5, 0, 2.5, "policy",
                  "cpu", [[]], {"free_gb": "x"}, 1e6)
        rng = random.Random(13132)
        jobs = [self.job("fuzz-%d" % i, lane, whole=lane == "hotfix") for i, lane in enumerate(("work", "gate", "hotfix"))]
        jobs.append(self.job("fuzz-batch", "batch", merge_batch={"project": "p", "id": "b"}))
        for step in range(400):
            hosts = {}
            for host in self.hosts + (ciq.AGENT_HOME_HOST,):
                row = fit(cpu_at=self.now) if rng.random() < 0.7 else {"fit": False, "why": "policy", "cpu": 1.0, "cores": 10}
                for _ in range(rng.randint(1, 3)):
                    row[rng.choice(keys)] = rng.choice(values)
                hosts[host] = row if rng.random() < 0.95 else rng.choice(values)
            self.q.policy["sampler"] = rng.random() < 0.3
            job = rng.choice(jobs)
            try:
                reply = self.q.report(job, hosts, self.now, cpu_gate=rng.random() < 0.8)
                json.dumps(reply, allow_nan=False)
                json.dumps(self.q.status(self.now), allow_nan=False)
                self.q.expire(self.now)
            except Exception as error:
                self.fail("step %d: %r for %r" % (step, error, hosts))
            if job.state != "waiting":
                self.q.requeue(job, self.now, "fuzz")
            self.now += rng.choice((1, 20, 50))


class Overload460Base(unittest.TestCase):
    def setUp(self):
        self.log = []
        self.q = ciq.Queue(log=self.log.append)
        self.q.policy["mode"] = "order"
        self.now = 1000000.0

    def job(self, name, lane="batch", **extra):
        job, _ = self.q.hello(dict({"id": name, "lane": lane, "submitted_at": self.now}, **extra), self.now)
        return job

    def sample(self, host, t, busy, load1=5.0, cores=10):
        self.q.samples[host] = (t, {"t": t, "cores": cores, "cpu_busy": busy, "load1": load1})


class SampleHistory(Overload460Base):
    def test_busy_follows_a_clock_step_back_without_replaying_the_old_window(self):
        host = T("{mini2}")
        self.sample(host, self.now, 2)
        self.sample(host, self.now - 50, 8)
        self.sample(host, self.now - 45, 7)
        _, readings = self.q.placement_readings(host, {}, self.now)
        self.assertEqual({at: row.busy for at, row in readings.items()}, {self.now - 45: 7})

    def test_the_sample_store_keeps_busy_history_and_drops_it_with_the_host(self):
        self.sample(T("{mini2}"), self.now - 2, 9.0)
        self.sample(T("{mini2}"), self.now - 2, 9.5)                # the same sample time again: not a new reading
        self.sample(T("{mini2}"), self.now, 10.0)
        readings = lambda since: [(row.at, row.busy) for row in self.q.samples.placement_readings(T("{mini2}"), since)]
        self.assertEqual(readings(self.now - 30), [(self.now - 2, 9.0), (self.now, 10.0)])
        self.q.samples.pop(T("{mini2}"), None)
        self.assertEqual(readings(0), [])


class SlowSampledHost(Overload460Base):
    def test_a_mini_with_its_own_period_keeps_its_sample_for_two_periods(self):
        self.q.policy["sampler_limits"] = {T("{mini1}"): {"every_s": 15, "max_self_pct": 2.0}}
        self.sample(T("{mini1}"), self.now - 20, 10.0, load1=55.0)
        self.sample(T("{mini2}"), self.now - 20, 10.0, load1=55.0)
        self.assertEqual(self.q.sample(T("{mini1}"), self.now)["load1"], 55.0)
        self.assertIsNone(self.q.sample(T("{mini2}"), self.now))
        self.assertEqual(self.q.measured_load(T("{mini1}"), fit(cpu=10.0, load=[10.0]), self.now)[2], "sample")
        self.assertIsNone(self.q.sample(T("{mini1}"), self.now + 15))      # 35 s > 2 x 15 s


# ---- seeded random walks over the real Queue -----------------------------------------------------------
# Seeded random walks over the real Queue. Each walk drives four
# clients of two merge batches through hello (with repeated ids), measured and unmeasured passes with and without a
# fit, takes, lost turns, clock ticks and disconnects, and checks after every step:
#
# - one merge batch runs at a time (MX-RUN), and the batch view has at most one holder (MX-VIEW);
# - at most one batch has a running job, an untaken grant or a live turn (MX-PERMIT);
# - a connected client's job is the one in the queue under its id (ID-UNIQ);
# - the 5 s state save of the tick ran within the last 5 s of the clock, also after the clock steps back (SAVED);
# - status answers, with finite numbers only (TOTAL-STATUS).
#
# The walks are deterministic (fixed seeds) and take about three seconds.

HOSTS = (T("{mini1}"), T("{mini2}"))
CLIENTS = (("x", "alpha"), ("x", "alpha"), ("x", "alpha"), ("y", "beta"))
TICKS = (1.0, 31.0, 95.0, 100.0, -3600.0)     # the last one: an NTP step back
WALKS, STEPS = 300, 60
PART = {"groups": ["walk:"], "group": "walk:", "default": 1, "overrides": {HOSTS[1]: 2}}


def host_report(now, kind):
    if kind == "fit":
        return {"fit": True, "cpu": 0.0, "cores": 10, "mem": 60, "cpu_at": now}
    if kind == "unmeasured":
        return {"fit": True, "cpu": 2.0, "cores": 10, "mem": 60}
    return {"fit": False, "why": "cpu", "msg": "CPU 9.0 + 3.0 > 10", "cpu": 9.0, "cores": 10, "mem": 60, "cpu_at": now}


class Walk:
    def __init__(self, seed, state):
        self.state = state
        self.rng = random.Random(seed)
        self.q = ciq.Queue()
        self.q.policy["mode"] = "order"
        self.q.policy["lanes"]["batch"] = 60     # a batch is late after 60 s, so the walk meets the late-batch turn
        self.now = 100000.0                      # int(now * 1000) % 100000 == 0: renamed ids repeat every 100 s
        self.starts, self.jumped = 0, False
        self.held = [None] * len(CLIENTS)        # when each client's last pass waited for another batch's turn
        self.jobs = [None] * len(CLIENTS)
        self.turns = [[] for _ in CLIENTS]       # the hosts of each client's last pass reply
        self.trace = []

    def enabled(self):
        ops = [("tick", None, dt) for dt in TICKS]
        for i, job in enumerate(self.jobs):
            if job is None:
                ops.append(("hello", i, None))
                continue
            ops += [("gone", i, None)] + [("pass", i, kind) for kind in ("fit", "nofit", "unmeasured", "local")]
            ops += [(kind, i, host) for host in self.turns[i] for kind in ("take_turn", "take", "lost")]
        return ops

    def step(self):
        kind, i, arg = op = self.rng.choice(self.enabled())
        q, now, job = self.q, self.now, self.jobs[i] if i is not None else None
        if kind == "tick":
            self.now += arg
            q.expire(self.now)
        elif kind == "hello":
            name, project = CLIENTS[i]
            self.jobs[i] = q.hello({"id": name, "lane": "batch", "cpu": 1, "submitted_at": now, "part": PART,
                                    "take_refusal": i % 2 == 1, "merge_batch": {"project": project, "id": "b1"}}, now)[0]
            op += (self.jobs[i].id,)
        elif kind == "pass":
            idle = not any(j.state != "waiting" or j.batch_grant or j.turn for j in q.jobs.values())
            held = [j for j, at in zip(self.jobs, self.held)
                    if at is not None and 0 <= now - at <= 2 * q.policy["fresh_s"]]
            rivals = [j for j in held if j.batch_key[0] != q.last_batch_project]
            priority = rivals or [j for j in held if now > j.due]
            reply = q.report(job, {h: host_report(now, arg) for h in HOSTS}, now, cpu_gate=True,
                             merge_batch_local=arg == "local")
            self.turns[i] = list(reply["turn"])
            if "merge_batch_hold" not in reply:
                self.held[i] = None
            elif self.held[i] is not None or q.batch_view(now).confirmed:
                self.held[i] = now
            self.jumped = bool(idle and priority and reply["turn"] and
                               min((j.submitted, j.batch_key) for j in priority)[1] != job.batch_key)
            op += (self.turns[i],)
        elif kind in ("take_turn", "take"):
            waiting = job.state == "waiting"
            op += ((q.take_turn if kind == "take_turn" else q.take)(job, arg, now),)
            self.starts += waiting and op[-1]
        elif kind == "lost":
            q.lost(job, arg, "lock refused", now)
            self.turns[i].remove(arg)
        else:
            q.gone(job, now)
            self.jobs[i], self.turns[i], self.held[i] = None, [], None
        self.trace.append("t+%.0f %s" % (self.now - 100000.0, op))
        q.state_dump(self.state, self.now)

    def broken(self):
        q, now = self.q, self.now
        members = [j for j in q.jobs.values() if q.batch_member(j) and not j.dry]
        running, keys = {j.batch_key for j in members if j.state != "waiting"}, {j.batch_key for j in members}
        permits = {j.batch_key for j in members
                   if j.state != "waiting" or j.batch_grant or any(q.turn_live(j, h, now) for h in j.turn)}
        view = q.batch_view(now)
        lost = [j.id for j in self.jobs if j is not None and q.jobs.get(j.id) is not j]
        json.dumps(q.status(now), allow_nan=False)
        over = sum(max(0, sum(j.host == h if j.state == "running" else q.turn_live(j, h, now) for j in members)
                       - PART["overrides"].get(h, PART["default"])) for h in HOSTS)
        problems = [("MX-RUN", running) if len(running) > 1 else None,
                    ("MX-PERMIT", permits) if len(permits) > 1 else None,
                    ("MX-VIEW", view.holders) if len(view.holders) > 1 else None,
                    ("ID-UNIQ", lost) if lost else None,
                    ("OFFER-GC", q.offers) if self.trace[-1].split()[1] == "('tick'," and any(
                        key not in keys and not 0 <= now - at <= q.policy["grant_s"] for key, at in q.offers.items()) else None,
                    ("HANDOFF", self.trace[-1]) if self.jumped else None,
                    ("START-ONCE", q.counts["started"]) if q.counts["started"] != self.starts else None,
                    ("PART-CAP", over) if over > q.counts["order_breaks"] + q.counts.get("order_races", 0) else None,
                    ("SAVED", now - q.state_saved) if not 0 <= now - q.state_saved < 5 else None]
        return [p for p in problems if p]


class StatusFile(unittest.TestCase):
    STEPS = (0, 0.25, 0.75, 1, 30, -0.25, -1, -3600)

    def test_a_dirty_status_is_on_disk_after_every_clock_step_but_at_most_once_a_second(self):
        box = tempfile.TemporaryDirectory()
        self.addCleanup(box.cleanup)
        path, coalesced, behind = box.name + "/status.json", 0, 0
        for seed in range(20):
            rng, now, written, shown = random.Random(seed), 1000000.0, None, None
            server = ciq.Server.__new__(ciq.Server)
            server.queue, server.status_at, server.status_dirty = ciq.Queue(), 0, True
            with mock.patch.multiple(ciq, STATE=box.name + "/state.json", STATUS=path), \
                    mock.patch.object(ciq.time, "time", lambda: now):
                for i in range(40):
                    now += rng.choice(self.STEPS) if i else 0
                    if rng.random() < 0.7:
                        server.queue.hello({"id": "j%d" % i, "lane": "work", "submitted_at": now}, now)
                        server.status_dirty = True
                    dirty, early = server.status_dirty, written is not None and 0 <= now - written < 1
                    server.write_status()
                    if dirty and not early:
                        behind += written is not None and now < written
                        written, shown = now, sorted(server.queue.jobs)
                    coalesced += dirty and early
                    with open(path) as stream:
                        status = json.load(stream)
                    at = "seed %d step %d now %r" % (seed, i, now)
                    self.assertEqual((status["at"], sorted(row["job"] for row in status["waiting"])), (written, shown), at)
                    self.assertEqual(server.status_dirty, dirty and early, at)
        self.assertTrue(coalesced and behind, "the walk meets both a write to hold back and a clock step back")


class QueueModel(unittest.TestCase):
    def test_one_batch_unique_ids_and_saves_on_every_walk(self):
        box = tempfile.TemporaryDirectory()
        self.addCleanup(box.cleanup)
        for seed in range(WALKS):
            walk = Walk(seed, box.name + "/state.json")
            for _ in range(STEPS):
                walk.step()
                problems = walk.broken()
                if problems:
                    self.fail("seed %d: %s after\n  %s" % (seed, problems, "\n  ".join(walk.trace)))


class TurnLapse(Base):
    """A turn that lapsed stays lapsed until its job's next pass, whatever the clock or grant_s does later."""
    host, short = T("{mini2}"), T("{mini1}")

    def ask(self, job, *hosts):
        return self.q.report(job, {host: fit(cpu_at=self.now) for host in hosts or (self.host,)}, self.now)["turn"]

    def tick(self, seconds):
        self.now += seconds
        self.q.expire(self.now)

    def test_a_lapsed_turn_of_a_silent_job_never_comes_back(self):
        def step_back():
            self.tick(-25)

        def longer_grant():
            self.q.policy["grant_s"] = 120
            self.tick(1)

        for change in (step_back, longer_grant):
            for ticks in (True, False):          # the lapse is seen by the tick, or first by the other job's pass
                with self.subTest(change=change.__name__, ticks=ticks):
                    self.setUp()
                    silent, other = self.job("silent"), self.job("other")
                    self.assertEqual(self.ask(silent), [self.host])
                    self.now += 41
                    if ticks:
                        self.tick(0)
                    self.assertEqual(self.ask(other), [self.host])
                    change()
                    self.assertFalse(self.q.take_turn(silent, self.host, self.now), "two jobs hold a turn on one host")
                    self.assertTrue(self.q.take_turn(other, self.host, self.now))
                    self.tick(-3600)
                    self.assertEqual((other.state, other.host), ("running", self.host))

    def test_a_clock_step_back_keeps_a_turn_for_grant_s_at_most(self):
        for taken in (True, False):
            with self.subTest(taken=taken):
                self.setUp()
                first, second = self.job("first"), self.job("second")
                self.assertEqual(self.ask(first), [self.host])
                self.tick(-3600)
                self.assertEqual(self.ask(second), [])
                if taken:
                    self.assertTrue(self.q.take_turn(first, self.host, self.now))
                else:
                    self.tick(self.q.policy["grant_s"] + 1)
                    self.assertEqual(self.ask(second), [self.host])

    def test_a_silent_job_gets_no_penalty_and_its_next_pass_counts_the_failed_grant(self):
        job = self.job("silent")
        for count in range(1, self.q.policy["failed_grants"] + 1):
            self.assertEqual(self.ask(job), [self.host])
            for _ in range(5):
                self.tick(20)
            self.assertEqual((job.failed.get(self.host, 0), job.cool), (count - 1, {}))
        self.assertEqual([row for row in self.log if row["ev"] in ("cooldown", "turn_expired")], [])
        self.ask(job)
        self.assertEqual(job.cool, {self.host: self.now + self.q.policy["cooldown_s"]})
        self.assertEqual([row["host"] for row in self.log if row["ev"] == "cooldown"], [self.host])

    def test_a_host_that_gets_a_short_turn_after_the_lapse_expires_it(self):
        job = self.job("silent")
        self.assertEqual(self.ask(job), [self.host])
        self.tick(41)
        self.q.policy["placement"] = dict(self.q.policy.get("placement") or {}, turn_ttl_s_by_host={self.host: 10})
        self.tick(1)
        self.assertEqual([row["host"] for row in self.log if row["ev"] == "turn_expired"], [self.host])

    def test_a_job_starts_after_cooldown_on_a_host_without_a_turn_limit(self):
        # Covers both the a change regression (period 20..25 s) and the older endless wait (period 2..19 s).
        for period, want in ((2, 60), (5, 60), (10, 60), (15, 60), (19, 76), (20, 60), (22, 66), (25, 75), (29, 87)):
            for lane, host in (("gate", self.host), ("work", ciq.AGENT_HOME_HOST)):
                with self.subTest(period=period, lane=lane, host=host):
                    self.setUp()
                    job = self.job("cool", lane)
                    for _ in range(self.q.policy["failed_grants"]):
                        self.ask(job, host)
                        self.q.lost(job, host, "final check", self.now)
                    t0, nxt, started = self.now, self.now + period, None
                    while self.now - t0 < 300:
                        self.tick(1)
                        if self.now >= nxt:
                            nxt += period
                            if host in self.ask(job, host) and self.q.take_turn(job, host, self.now):
                                started = int(self.now - t0)
                                break
                    self.assertEqual(started, want)

    def test_reporting_a_refused_take_as_lost_does_not_extend_cooldown(self):
        host = ciq.AGENT_HOME_HOST
        for lane in ("gate", "work"):
            with self.subTest(lane=lane):
                self.setUp()
                job = self.job("retry", lane)
                for _ in range(self.q.policy["failed_grants"]):
                    self.assertEqual(self.ask(job, host), [host])
                    self.q.lost(job, host, "final check", self.now)
                offers = []
                for elapsed in range(5, 65, 5):
                    self.tick(5)
                    reply = self.q.report(job, {host: fit(cpu_at=self.now)}, self.now, cpu_gate=True)
                    if host in reply["turn"]:
                        offers.append(elapsed)
                        if self.q.take_turn(job, host, self.now):
                            break
                        self.q.lost(job, host, "turn refused", self.now)
                self.assertEqual(job.state, "running")
                self.assertEqual(offers, [60])

    def test_every_walk_keeps_one_live_turn_per_host_and_none_comes_back(self):
        ticks = (1, 5, 11, 31, 95, -1, -14, -25, -3600)
        for seed in range(150):
            self.setUp()
            rng, trace, lapsed, age = random.Random(seed), [], set(), {}
            jobs = [self.job("j%d" % i, lane) for i, lane in enumerate(("gate", "work", "batch"))]
            for _ in range(40):
                kind, job, dt = rng.choice(("pass", "pass", "tick", "tick", "grant", "take")), rng.choice(jobs), 0
                host = rng.choice((self.host, self.short))
                trace.append((kind, job.id, host))
                if kind == "tick":
                    dt = rng.choice(ticks)
                    trace[-1] = (kind, dt)
                    self.tick(dt)
                elif kind == "grant":
                    self.q.policy["grant_s"] = rng.choice((30, 120))
                    trace[-1] = (kind, self.q.policy["grant_s"])
                    self.tick(0)                 # Server.tick reads the policy, then expires
                elif kind == "pass" and job.state == "waiting":
                    lapsed = {key for key in lapsed if key[0] is not job}
                    self.ask(job, *rng.sample((self.host, self.short), rng.randrange(1, 3)))
                elif kind == "take" and (job, host) in lapsed:
                    self.assertFalse(self.q.take_turn(job, host, self.now), (seed, trace))
                live = {(j, h) for j in jobs if j.state == "waiting" for h in j.turn if self.q.turn_live(j, h, self.now)}
                age = {key: 0 if dt < 0 else age.get(key, 0) + dt for key in live}
                self.assertEqual(live & lapsed, set(), "a lapsed turn is live again: seed %d %s" % (seed, trace))
                self.assertEqual(len({h for _, h in live}), len(live), "two turns on a host: seed %d %s" % (seed, trace))
                self.assertLessEqual(max(age.values(), default=0), 120, "a turn does not end: seed %d %s" % (seed, trace))
                lapsed |= {(j, h) for j in jobs for h in j.turn} - live

    def test_a_batch_offer_ends_in_grant_s_after_a_clock_step_back_and_never_revives(self):
        def make(name, project):
            job, _ = self.q.hello({"id": name, "lane": "batch", "take_refusal": True,
                                   "merge_batch": {"project": project, "id": "b1"}, "submitted_at": self.now}, self.now)
            return job

        def local_pass(job):
            return self.q.report(job, {}, self.now, merge_batch_local=True)

        self.setUp()
        self.q.policy["merge_batch"] = dict(self.q.policy.get("merge_batch") or {}, mode="strict", max_parallel_projects=1)
        first, rival = make("a", "alpha"), make("b", "beta")
        self.assertNotIn("merge_batch_hold", local_pass(first))
        self.assertIn(None, first.batch_grant)
        self.tick(-3600)
        self.assertIn(None, first.batch_grant)
        self.tick(self.q.policy["grant_s"] + 1)
        self.assertNotIn(None, first.batch_grant, "clock step back must not extend a batch offer past grant_s")
        self.assertNotIn("merge_batch_hold", local_pass(rival))

        for change in ("step_back", "longer_grant"):
            with self.subTest(change=change):
                self.setUp()
                self.q.policy["merge_batch"] = dict(self.q.policy.get("merge_batch") or {}, mode="strict", max_parallel_projects=1)
                first = make("a", "alpha")
                self.assertNotIn("merge_batch_hold", local_pass(first))
                self.tick(self.q.policy["grant_s"] + 11)
                self.assertNotIn(None, first.batch_grant)
                if change == "step_back":
                    self.tick(-25)
                else:
                    self.q.policy["grant_s"] = 120
                    self.tick(1)
                self.assertFalse(self.q.offer_holds(first, self.now), "a lapsed batch offer must not come back")
                local_pass(first)
                self.assertNotIn(None, first.batch_grant, "a lapsed batch offer must not re-acquire batch_grant")


class PartCapLabel(unittest.TestCase):
    def test_the_part_cap_of_a_suite_gate_is_a_class_wait_not_a_cpu_wait(self):
        import ciq_client
        self.assertEqual(ciq_client.why_of("suite gate: part cap %s suite:* 1/1" % T("{mini1}")), "class")
        self.assertEqual(ciq_client.why_of("CPU 9.0 + 3.0 > 10"), "cpu")


class CandidateDRetired(Overload460Base):
    host = T("{mini2}")

    def test_no_candidate_d_hooks_or_shadow_events_remain(self):
        import ciq_client
        for name in ("CPU_FILL", "CPU_FILL_ALT", "MEM_FILL", "SHOWN_SHARE", "SETTLE_S", "SET_UP_BOUND_S",
                     "SHADOW_EVERY_S", "BUSY_MEAN_S", "cpu_credit", "cpu_fit", "is_shown", "latch",
                     "sample_latches", "shadow_due", "shadow_guard", "shadow_rows"):
            self.assertFalse(hasattr(ciq_rules, name), name)
        info = ciq_client._info({"job": "j", "cmd": "x", "cpu_mean": 2.0, "reservation_cpus": 3.25},
                                "compute", None, False, False, 1000.0, [2], {})
        self.assertNotIn("cpu_mean", info)
        self.q.policy.update(sampler=True, minis=[self.host])
        self.q.samples[self.host] = (self.now, {"t": self.now, "cores": 10, "cpu_busy": 3.0, "load1": 1.0,
                                                "mem_gb": 16.0, "mem_free_gb": 12.0, "jobs": []})
        job = self.job("wide", "batch", cpu=8, cpu_mean=2.0, mem_gb=14.0)
        reply = self.q.report(job, {self.host: fit(cpu=3.0, cpu_at=self.now)}, self.now, cpu_gate=True)
        self.assertEqual(reply["deny"][self.host]["rule"], "cpu_busy")
        self.assertEqual([r for r in self.log if r.get("ev") in ("cpu_shadow", "mem_shadow", "cpu_shown", "cpu_shadow_error")], [])

    def test_legacy_state_with_cpu_mean_and_cpu_shown_loads_cleanly(self):
        path = os.path.join(tempfile.mkdtemp(), "state.json")
        with open(path, "w") as stream:
            json.dump({"at": self.now, "running": [{
                "id": "legacy-1", "client_id": "legacy-1", "pid": 42, "project": "p", "lane": "batch",
                "cls": "compute", "kind": "test", "cpu": 4.0, "cpu_mean": 2.5, "cpu_shown": True,
                "submitted": self.now - 10, "due": self.now + 60, "host": self.host,
                "started": self.now - 5, "state": "running", "room_wait": 0.0,
            }], "room": {}}, stream)
        self.q.policy.update(sampler=True, minis=[self.host])
        self.assertEqual(self.q.state_load(path, self.now), 1)
        self.assertEqual(self.q.jobs["legacy-1"].cpu, 4.0)
        self.assertFalse(hasattr(self.q.jobs["legacy-1"], "cpu_mean"))
        self.assertFalse(hasattr(self.q.jobs["legacy-1"], "cpu_shown"))


if __name__ == "__main__":
    unittest.main()
