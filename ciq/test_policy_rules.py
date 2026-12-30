"""Check queue policy rules against a fixture or an explicit CIQ_POLICY file.

Check a live copy with CIQ_POLICY=<path> python3 test_policy_rules.py.

The owned-first overflow rules
make an overflow provider overflow only in their lanes: (i) no go when the caller excluded every host that could run
the job, (ii) the lane delay on the measured path in every lane, (iii) the home host's measured room is local room
for portable jobs, (iv) a per-task lease cap and a reserve of the funding source for the other lanes. The other
lanes keep their answers.
"""
import os as _os
_os.environ.setdefault("COMPUTE_SITE_CONFIG", _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "testdata", "site.json"))
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
import unittest.mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ciq_site; ciq_site.isolate_tests()    # before the import of a queue module
import ciq
import ciq_client
import ciq_rules
import overflow
from test_overflow import A, P, TARGETS, BLOCK, FUNDING, block, facts, source

HERE = Path(__file__).resolve().parent
FIXTURE = HERE / ".ci" / "testdata" / "policy.json"
if not FIXTURE.is_file():
    FIXTURE = HERE / "testdata" / "policy.json"
POLICY = Path(os.environ.get("CIQ_POLICY", FIXTURE))


drift = ciq_rules.rule_drift


class PolicyRules(unittest.TestCase):
    def test_drift_finds_a_changed_key(self):
        policy = {"hold": {"lanes": ["hotfix", "gate"]},
                  "_rules": {"r": {"owner": "x", "rule": "y", "keys": {"hold.lanes": ["hotfix", "gate", "release"]}}}}
        self.assertEqual(drift(policy), [("r", "hold.lanes", ["hotfix", "gate", "release"], ["hotfix", "gate"])])
        policy["hold"]["lanes"].append("release")
        self.assertEqual(drift(policy), [])

    def test_live_policy_has_no_dead_key_and_no_rule_text_that_disagrees(self):
        policy = json.loads(POLICY.read_text(encoding="utf-8"))
        rules = policy.get("_rules") or {}
        overflow_rule = "overflow" if "overflow" in rules else "cloudvm"
        self.assertTrue(rules[overflow_rule].get("owner") and rules[overflow_rule].get("rule")
                        and rules[overflow_rule].get("keys"))
        self.assertEqual(ciq_rules.policy_notes(policy), [])
        self.assertNotIn("burst", policy)

    def test_rule_text_that_names_a_dead_key_or_another_value_is_named(self):
        policy = {"turns": {"backfill": False}, "hold": {"enabled": True},
                  "_rules": {"backfill": {"keys": {"turns.backfill": True}},
                             "hold": {"keys": {"hold.enabled": True}},
                             "missing": {"keys": {"lanes.gate": 60}}}}
        self.assertEqual(ciq_rules.policy_notes(policy), [
            "policy key hold is deleted: it does nothing; drop it",
            "_rules.hold names deleted keys hold.enabled: the code does not do what it says; drop it",
            "_rules.backfill says turns.backfill = true, the policy has false: the text disagrees with the policy",
            "_rules.missing says lanes.gate = 60, the policy has nothing: the text disagrees with the policy"])

    def test_dead_keys_under_any_provider_are_named(self):
        policy = {"overflow_providers": {"decider": "queue", "providers": {
            "a": {"cost": {}, "limits": {"max_running": 0, "day_starts": {}}}, "b": {"label": "B"}}}}
        self.assertEqual(ciq_rules.policy_notes(policy), [
            "policy key overflow_providers.decider is deleted: it does nothing; drop it",
            "policy key overflow_providers.providers.a.cost is deleted: it does nothing; drop it",
            "policy key overflow_providers.providers.a.limits.max_running is deleted: it does nothing; drop it"])

    def test_drift_compares_a_list_rule_as_a_whole(self):
        rule = [{"provider": "lease1", "shapes": ["|"], "lanes": {"gate": 60}},
                {"provider": "lease1", "shapes": ["x|y-"], "lanes": {"batch": 900}}]
        policy = {"overflow_providers": {"rules": json.loads(json.dumps(rule))},
                  "_rules": {"overflow": {"owner": "o", "rule": "r", "keys": {"overflow_providers.rules": rule}}}}
        self.assertEqual(drift(policy), [])
        policy["overflow_providers"]["rules"][1]["lanes"]["batch"] = 300
        self.assertEqual([row[:2] for row in drift(policy)], [("overflow", "overflow_providers.rules")])

    def test_live_overflow_rule_matches_the_rollout(self):
        """The live overflow rule (one provider, every lane with its start target; live-config pin).
        After the policy migration of the provider block; before it: the old block, which the migration
        turns into the same rule."""
        policy = json.loads(POLICY.read_text(encoding="utf-8"))
        lanes = {"hotfix": 10, "gate": 60, "revert": 60, "release": 60, "work": 10, "batch": 300}
        block = policy.get("overflow_providers") or {}
        if isinstance(block.get("providers"), dict):
            provider = block["order"][0]
            self.assertEqual(block["order"], [provider])
            self.assertEqual([(rule["provider"], rule["shapes"], rule["lanes"]) for rule in block["rules"]],
                             [(provider, ["|"], lanes)])
            settings = block["providers"][provider]
            self.assertTrue(settings["plugin"] and settings["config"])
            self.assertEqual(settings["limits"]["day_starts"], {"open_at": 20, "close_under": 10, "sample_max_age_s": 300})
            self.assertNotIn("funding", settings)
            self.assertEqual(policy["_rules"]["overflow"]["keys"]["overflow_providers.rules"], block["rules"])
            return
        old = [value for key, value in policy.items() if key.endswith("_cost") and isinstance(value, dict)]
        self.assertEqual(len(old), 1)
        self.assertEqual(old[0]["only"], [{"shapes": ["|"], "lanes": list(lanes)}])
        self.assertEqual(old[0]["included_plan"]["start_target_s"], lanes)


class RuleRegistry(unittest.TestCase):
    """every registry rule names its harm, signal, trigger and owner."""

    def test_the_registry_validates(self):
        self.assertEqual(ciq_rules.validate(), [])

    def test_a_rule_without_harm_fails(self):
        rule = dict(ciq_rules.RULES[0], id="test_rule", harm=None)
        self.assertIn(("test_rule", "missing harm"), ciq_rules.validate([rule]))
        for key in ("harm_signal", "trigger", "owner"):
            rule = dict(ciq_rules.RULES[0], id="test_rule", **{key: ""})
            self.assertIn(("test_rule", "missing " + key), ciq_rules.validate([rule]))

    def test_deleted_policy_keys_are_named_for_the_operator_to_drop(self):
        policy = {"whole": {"hosts": ["mini1"], "session_lanes": []}, "whole_max_busy": 2.0,
                  "_rules": {"keep_and_drain": {"keys": {}}}, "rules": {"mem_used": {"mode": "shadow"}}}
        self.assertEqual(ciq_rules.check_policy(policy), [])
        self.assertEqual(ciq_rules.policy_notes(policy), [
            "policy key rules is deleted: it does nothing; drop it",
            "policy key whole is deleted: it does nothing; drop it",
            "policy key whole_max_busy is deleted: it does nothing; drop it",
            "policy key _rules.keep_and_drain is deleted: it does nothing; drop it"])
        self.assertEqual(ciq_rules.policy_notes({"lanes": {}}), [])

    def test_placement_caps_validate_lane_names_and_values(self):
        field = "placement.need_cap_by_lane"
        valid = {"placement": {"need_cap_by_lane": {"gate": 4.0, "batch": 6.0, "work": 0}}}
        self.assertEqual(ciq_rules.check_policy(valid), [])
        invalid = {"placement": {"need_cap_by_lane": {"gte": 4.0, "batch": -1, "release": True}}}
        self.assertEqual({key for key, _ in ciq_rules.check_policy(invalid)},
                         {field + ".gte", field + ".batch", field + ".release"})
        self.assertEqual([key for key, _ in ciq_rules.check_policy({"placement": {"need_cap_by_lane": []}})],
                         [field])

    def test_live_policy_follows_the_registry(self):
        self.assertEqual(ciq_rules.check_policy(json.loads(POLICY.read_text(encoding="utf-8"))), [])


class PolicySource(unittest.TestCase):
    def test_host_policy_is_used_only_when_requested(self):
        with tempfile.TemporaryDirectory() as home:
            policy = Path(home) / ".local" / "share" / "ciq" / "policy.json"
            policy.parent.mkdir(parents=True)
            policy.write_text(json.dumps({"burst": {}}), encoding="utf-8")
            env = dict(os.environ, HOME=home)
            env.pop("CIQ_POLICY", None)
            command = [sys.executable, "-B", __file__, "PolicyRules", "RuleRegistry"]

            default = subprocess.run(command, env=env, capture_output=True, text=True, timeout=15)
            self.assertEqual(default.returncode, 0, default.stderr)
            self.assertNotIn("skipped", default.stderr)

            override = subprocess.run(command, env=dict(env, CIQ_POLICY=str(policy)),
                                      capture_output=True, text=True, timeout=15)
            self.assertEqual(override.returncode, 1, override.stderr)
            self.assertIn("FAIL: test_live_overflow_rule_matches_the_rollout", override.stderr)

            policy.unlink()
            default = subprocess.run(command, env=env, capture_output=True, text=True, timeout=15)
            self.assertEqual(default.returncode, 0, default.stderr)
            self.assertNotIn("skipped", default.stderr)


class ModeCommand(unittest.TestCase):
    """`ciq mode WORD` rewrites policy.json, unless it links to a managed policy."""

    def setUp(self):
        box = tempfile.TemporaryDirectory(prefix="ciq-mode-")
        self.addCleanup(box.cleanup)
        self.dir = box.name
        self.policy = os.path.join(self.dir, "policy.json")

    def mode(self, *words):
        return subprocess.run([sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)), "ciq.py"), "mode", *words], capture_output=True,
                              text=True, env=dict(os.environ, CIQ_DIR=self.dir, COMPUTE_SITE_CONFIG=os.environ["COMPUTE_SITE_CONFIG"]))

    def test_a_deployed_link_is_refused_and_left_alone(self):
        os.makedirs(os.path.join(self.dir, "policies"))
        target = os.path.join(self.dir, "policies", "abc123.json")
        with open(target, "w") as stream:
            json.dump({"mode": "order", "_rules": {}}, stream)
        os.symlink("policies/abc123.json", self.policy)
        with open(target, "rb") as stream:
            before = stream.read()
        done = self.mode("shadow")
        self.assertEqual((done.returncode, done.stdout), (3, ""), done.stderr)
        for text in ("REFUSED", "replace the link", "source policy",
                     "touch " + os.path.join(self.dir, "OFF")):
            self.assertIn(text, done.stderr)
        self.assertEqual(os.readlink(self.policy), "policies/abc123.json")
        with open(target, "rb") as stream:
            self.assertEqual(stream.read(), before)
        self.assertEqual(sorted(os.listdir(self.dir)), ["policies", "policy.json"])
        shown = self.mode()
        self.assertEqual((shown.returncode, shown.stdout), (0, "mode=order\n"), shown.stderr)

    def test_a_regular_file_is_rewritten(self):
        with open(self.policy, "w") as stream:
            json.dump({"mode": "order", "fresh_s": 30}, stream)
        done = self.mode("shadow")
        self.assertEqual((done.returncode, done.stdout), (0, "mode=shadow\n"), done.stderr)
        self.assertFalse(os.path.islink(self.policy))
        with open(self.policy) as stream:
            self.assertEqual(json.load(stream), {"mode": "shadow", "fresh_s": 30})

    def test_an_unknown_word_writes_nothing(self):
        with open(self.policy, "w") as stream:
            json.dump({"mode": "order"}, stream)
        done = self.mode("fast")
        self.assertEqual(done.returncode, 2, done.stderr)
        with open(self.policy) as stream:
            self.assertEqual(json.load(stream), {"mode": "order"})


CI_LANES = ("gate", "batch", "release", "revert")
NOW = 1000.0


def measured(**extra):
    """A pass of the measured path (cpu_gate): no local turn and no usable host."""
    return facts(**dict({"local_capacity_wait": True, "included": [A, 500, NOW], "submitted": NOW - 400}, **extra))


def owned(**rule):
    base = json.loads(json.dumps(BLOCK))
    base["providers"][P]["limits"]["owned_first"] = rule
    return overflow.in_force(base, {P: {"funding": FUNDING, "why": None}})


def answer(one, force=None, now=NOW):
    got = overflow.decide(one, force or block(), now)
    return got["go"], got["why"]


class CallerExcludedEveryHost(unittest.TestCase):
    AVOIDED = {"mini1": "avoid", "mini2": "avoid"}

    def test_a_work_job_whose_caller_excluded_every_host_gets_no_go(self):
        go, why = answer(measured(hosts=self.AVOIDED))
        self.assertFalse(go)
        self.assertEqual(why, "the caller excluded every host that can run the job: an excluded host is not a full host")

    def test_a_ci_job_whose_caller_excluded_every_host_keeps_its_go(self):
        for lane in CI_LANES:
            self.assertTrue(answer(measured(lane=lane, hosts=self.AVOIDED))[0], lane)

    def test_no_host_report_without_an_exclusion_keeps_its_go(self):
        for lane in ("work",) + CI_LANES:
            self.assertTrue(answer(measured(lane=lane, hosts={}, has_hosts=False))[0], lane)

    def test_one_full_host_beside_excluded_hosts_keeps_the_go(self):
        self.assertTrue(answer(measured(hosts={"mini1": "avoid", "mini2": "cpu"}))[0])

    def test_the_old_path_gives_no_go_either(self):
        got = overflow.decide(facts(hosts=self.AVOIDED), block(), 1100.0)
        self.assertEqual((got["go"], got["why"]), (False, answer(measured(hosts=self.AVOIDED))[1]))


class LaneDelayOnTheMeasuredPath(unittest.TestCase):
    def test_every_lane_waits_its_delay_before_a_go(self):
        for lane, delay in TARGETS.items():
            fresh = measured(lane=lane, submitted=NOW - delay + 1)
            self.assertEqual(answer(fresh), (False, "not late for its lane yet"), lane)
            self.assertEqual(answer(measured(lane=lane, submitted=NOW - delay)),
                             (True, "included capacity and no local room"), lane)

    def test_an_urgent_job_has_no_delay(self):
        for lane in TARGETS:
            self.assertTrue(answer(measured(lane=lane, submitted=NOW, urgent=True))[0], lane)

    def test_a_local_host_with_room_still_wins_after_the_delay(self):
        self.assertEqual(answer(measured(usable=["mini1"])), (False, "a local host has room"))

    def test_the_delay_comes_from_the_policy(self):
        force = json.loads(json.dumps(BLOCK))
        force["rules"][0]["lanes"]["work"] = 30
        force = overflow.in_force(force, {P: {"funding": FUNDING, "why": None}})
        self.assertFalse(answer(measured(submitted=NOW - 29), force)[0])
        self.assertTrue(answer(measured(submitted=NOW - 30), force)[0])


class HomeRoomIsLocalRoom(unittest.TestCase):
    WHY = "the home host has measured room for portable work"

    def test_portable_work_waits_while_the_home_host_has_room(self):
        self.assertEqual(answer(measured(portable=True, home_room=True)), (False, self.WHY))

    def test_a_pinned_job_or_a_home_host_without_room_or_reading_keeps_the_go(self):
        for extra in ({"portable": False, "home_room": True}, {"portable": True, "home_room": False},
                      {"portable": True, "home_room": None}, {}):
            self.assertTrue(answer(measured(**extra))[0], extra)

    def test_ci_lanes_ignore_the_home_host(self):
        for lane in CI_LANES:
            self.assertTrue(answer(measured(lane=lane, portable=True, home_room=True))[0], lane)


class PerTaskCap(unittest.TestCase):
    def test_a_task_holds_at_most_two_leases_in_the_work_lane_by_default(self):
        self.assertTrue(answer(measured(task=7, task_leases=1))[0])
        self.assertEqual(answer(measured(task=7, task_leases=2)),
                         (False, "Lease1 overflow already holds 2 leases of task 7 (per_task 2)"))

    def test_the_cap_comes_from_the_policy_and_null_turns_it_off(self):
        self.assertTrue(answer(measured(task=7, task_leases=2), owned(per_task=3))[0])
        self.assertFalse(answer(measured(task=7, task_leases=3), owned(per_task=3))[0])
        self.assertTrue(answer(measured(task=7, task_leases=40), owned(per_task=None))[0])

    def test_ci_lanes_have_no_task_cap(self):
        for lane in CI_LANES:
            self.assertTrue(answer(measured(lane=lane, task=7, task_leases=9))[0], lane)


class WorkReserve(unittest.TestCase):
    def test_work_stops_at_the_reserve_and_ci_lanes_keep_the_source_floor(self):
        force = owned(reserve=120)
        self.assertTrue(answer(measured(included=[A, 121, NOW]), force)[0])
        self.assertEqual(answer(measured(included=[A, 120, NOW]), force),
                         (False, "Lease1 overflow keeps 120 Acme included hours for the lanes outside work"))
        for lane in CI_LANES:
            self.assertTrue(answer(measured(lane=lane, included=[A, 100, NOW]), force)[0], lane)
            self.assertFalse(answer(measured(lane=lane, included=[A, 0, NOW]), force)[0], lane)

    def test_no_reserve_by_default(self):
        self.assertTrue(answer(measured(included=[A, 1, NOW]))[0])

    def test_the_reserve_is_above_the_source_floor(self):
        floor = dict(source(), sample=dict(source()["sample"], need_gt=24))
        force = json.loads(json.dumps(BLOCK))
        force["providers"][P]["limits"]["owned_first"] = {"reserve": 10}
        force = overflow.in_force(force, {P: {"funding": [floor], "why": None}})
        self.assertEqual(answer(measured(included=[A, 20, NOW]), force)[1],
                         "Lease1 overflow needs fresh positive Acme included hours")

    def test_an_explicit_provider_job_keeps_the_source_floor(self):
        self.assertIsNone(overflow.explicit_limit({"included": [A, 5, NOW], "window": {"open": True}}, owned(reserve=120), NOW))


class OwnedFirstBlock(unittest.TestCase):
    def check(self, rule):
        base = json.loads(json.dumps(BLOCK))
        base["providers"][P]["limits"]["owned_first"] = rule
        return overflow.check_block(base)

    def test_valid_blocks(self):
        for rule in ({}, {"lanes": ["work", "batch"], "per_task": 2, "reserve": 120, "_note": "x"},
                     {"per_task": None, "home_slice": "/sys/fs/cgroup/x.slice", "home_busy_max": 0.75}):
            self.assertIsNone(self.check(rule), rule)

    def test_a_limits_value_that_is_not_an_object_fails_closed_without_raising(self):
        for limits in ("x", 5, True, [1]):
            base = json.loads(json.dumps(BLOCK))
            base["providers"][P]["limits"] = limits
            self.assertEqual(overflow.check_block(base), "bad overflow_providers.providers.%s.limits" % P, limits)
            self.assertEqual(overflow.home_track([], base, NOW), [])

    def test_a_bad_value_fails_closed(self):
        for rule in ([], {"lanes": "work"}, {"lanes": [3]}, {"per_task": 0}, {"per_task": 1.5}, {"per_task": True},
                     {"reserve": -1}, {"reserve": "120"}, {"home_slice": 3}, {"home_busy_max": 0},
                     {"home_busy_max": 1.5}, {"cap": 2}):
            self.assertEqual(self.check(rule), "bad overflow_providers.providers.%s.limits.owned_first" % P, rule)

    def test_the_defaults(self):
        self.assertEqual(overflow.owned_first(block()), {"lanes": ["work"], "per_task": 2, "reserve": 0,
                                                         "home_slice": None, "home_busy_max": 0.75})


class CallerTask(unittest.TestCase):
    def test_the_task_of_an_agent_scope(self):
        self.assertEqual(overflow.caller_task("agent-w25-j139-a1b2c3d4.scope"), 139)
        for origin in (None, "shell", "cr-pr-gate", "land-web", "agent-w1-jx-a1b2c3d4.scope", 7):
            self.assertIsNone(overflow.caller_task(origin), origin)


class OwnedFacts(unittest.TestCase):
    ROOM = [{"at": NOW - 20, "usage_s": 0.0, "busy": 0, "total": 0, "quota": 16.0, "mem_gb": 4.0, "high_gb": 28.0,
             "cores": 32},
            {"at": NOW - 1, "usage_s": 40.0, "busy": 100, "total": 1000, "quota": 16.0, "mem_gb": 4.0, "high_gb": 28.0,
             "cores": 32}]

    def job(self, **extra):
        values = dict(lane="work", task=7, portable=True, cpu=2.0, mem_gb=1.0, hosts={}, state="waiting", go_at=None)
        values.update(extra)
        return type("Job", (), values)()

    def test_home_room_counts_unless_the_client_refused_the_home_host_for_another_cause(self):
        for row, room in ((None, True), ({"fit": False, "why": "cpu"}, True), ({"fit": True}, True),
                          ({"fit": False, "why": "avoid"}, None), ({"fit": False, "why": "policy"}, None),
                          ({"fit": False, "why": "closed"}, None)):
            job = self.job(hosts={} if row is None else {"home1": row})
            self.assertIs(overflow.owned_facts(job, [job], block(), self.ROOM, NOW, "home1")["home_room"], room, row)

    def test_task_leases_count_other_jobs_on_a_lease_or_with_a_fresh_go(self):
        job = self.job()
        others = [self.job(state=P), self.job(go_at=NOW - 10), self.job(go_at=NOW - overflow.HOLD_S - 1),
                  self.job(state=P, task=8), self.job(state="running")]
        got = overflow.owned_facts(job, [job] + others, block(), [], NOW)
        self.assertEqual((got["task"], got["task_leases"], got["home_room"]), (7, 2, None))
        self.assertEqual(overflow.owned_facts(self.job(lane="gate"), others, block(), [], NOW), {})


def reading(at, usage_s, busy, total, quota=16.0, mem_gb=10.0, high_gb=28.0, cores=32):
    return {"at": at, "usage_s": usage_s, "quota": quota, "mem_gb": mem_gb, "high_gb": high_gb, "busy": busy,
            "total": total, "cores": cores}


class HomeRoom(unittest.TestCase):
    IDLE = [reading(980.0, 100.0, 0, 0), reading(1000.0, 180.0, 6400, 64000)]

    def room(self, readings, cpu=4.0, mem_gb=2.0, now=NOW):
        return overflow.home_room(readings, cpu, mem_gb, 0.75, now)

    def test_room_when_the_host_is_quiet_and_the_slice_has_cpu_and_memory(self):
        self.assertIs(self.room(self.IDLE), True)

    def test_no_room_under_pressure_or_with_the_slice_full(self):
        busy = [self.IDLE[0], dict(self.IDLE[1], busy=48000)]
        self.assertIs(self.room(busy), False)
        self.assertIs(self.room([self.IDLE[0], dict(self.IDLE[1], usage_s=100.0 + 13 * 20)]), False)
        self.assertIs(self.room([self.IDLE[0], dict(self.IDLE[1], mem_gb=27.0)]), False)
        self.assertIs(self.room(self.IDLE, cpu=13.0), False)

    def test_no_limit_is_room_up_to_the_host(self):
        self.assertIs(self.room([dict(one, quota=None, high_gb=None) for one in self.IDLE]), True)

    def test_no_fact_without_two_fresh_readings(self):
        for readings in (None, [], self.IDLE[1:], [self.IDLE[1], self.IDLE[1]]):
            self.assertIsNone(self.room(readings), readings)
        self.assertIsNone(self.room(self.IDLE, now=NOW + overflow.HOME_FRESH_S + 1))


class HomeRead(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="home-slice-")
        self.addCleanup(shutil.rmtree, self.tmp)
        self.slice = os.path.join(self.tmp, "agent-run.slice")
        os.mkdir(self.slice)
        self.stat = os.path.join(self.tmp, "stat")
        for name, text in (("cpu.stat", "usage_usec 7000000\nuser_usec 1\n"), ("cpu.max", "1600000 100000\n"),
                           ("memory.current", "%d\n" % (12 << 30)), ("memory.high", "%d\n" % (28 << 30))):
            with open(os.path.join(self.slice, name), "w") as stream:
                stream.write(text)
        with open(self.stat, "w") as stream:
            stream.write("cpu  100 20 30 800 50 0 0 0 0 0\ncpu0 1 2 3 4\ncpu1 1 2 3 4\nintr 9\n")

    def test_one_reading(self):
        got = overflow.home_read(self.slice, NOW, self.stat)
        self.assertEqual(got, {"at": NOW, "usage_s": 7.0, "quota": 16.0, "mem_gb": 12.0, "high_gb": 28.0,
                               "busy": 150, "total": 1000, "cores": 2})

    def test_no_limit_and_a_missing_folder(self):
        for name in ("cpu.max", "memory.high"):
            with open(os.path.join(self.slice, name), "w") as stream:
                stream.write("max 100000\n" if name == "cpu.max" else "max\n")
        got = overflow.home_read(self.slice, NOW, self.stat)
        self.assertEqual((got["quota"], got["high_gb"]), (None, None))
        self.assertIsNone(overflow.home_read(os.path.join(self.tmp, "gone"), NOW, self.stat))

    def test_the_track_keeps_readings_of_the_window(self):
        policy = json.loads(json.dumps(BLOCK))
        policy["providers"][P]["limits"]["owned_first"] = {"home_slice": self.slice}
        self.assertEqual(overflow.home_track(None, BLOCK, NOW, self.stat), [])
        track = None
        for at in (NOW, NOW + 10, NOW + 20, NOW + 40):
            track = overflow.home_track(track, policy, at, self.stat)
        self.assertEqual([one["at"] for one in track], [NOW + 10, NOW + 20, NOW + 40])
        for bad in (None, {}, {"order": [P], "providers": []}, dict(policy, paid_starts="always")):
            self.assertEqual(overflow.home_track(track, bad, NOW + 42, self.stat), [], bad)


class ClientFacts(unittest.TestCase):
    def info(self, **job):
        return ciq_client._info(dict({"job": "j1"}, **job), "compute", None, False, False, 1000.0, (1,), {})

    def test_portable_means_no_platform_pin_container_or_requirement(self):
        self.assertTrue(self.info()["portable"])
        self.assertTrue(self.info(os="linux")["portable"])
        for job in ({"os": "darwin"}, {"needs_docker": True}, {"requirements": ["gui_session"]}, {"services": True},
                    {"shared_services": True}):
            self.assertFalse(self.info(**job)["portable"], job)
        browser = ciq_client._info({"job": "j1"}, "browser", None, False, False, 1000.0, (1,), {})
        self.assertFalse(browser["portable"])
        pinned = ciq_client._info({"job": "j1"}, "compute", "mini1", True, False, 1000.0, (1,), {})
        self.assertFalse(pinned["portable"])

    def test_a_host_the_caller_excluded_is_reported_as_avoid(self):
        sent = []
        state = dict(ciq_client._S)
        self.addCleanup(lambda: (ciq_client._S.clear(), ciq_client._S.update(state)))
        ciq_client._S.update(sock=object(), taken=None, reply=None, mode="order", overflow="queue")
        incapable = {"mini1": "avoid-host: the caller asked for another host", "mini2": "mini2: platform darwin",
                     "mini3": "infra retry: this job already failed on this host"}
        with unittest.mock.patch.object(ciq_client, "_hello", lambda info: True), \
                unittest.mock.patch.object(ciq_client, "requeue", lambda: None), \
                unittest.mock.patch.object(ciq_client, "_call", lambda message, **kw: sent.append(message) or {}), \
                unittest.mock.patch.object(ciq_client, "_mirror", lambda message: None):
            ciq_client.report({"job": "j1"}, "compute", None, False, False, 1000.0, (1,), [], {}, incapable, [], {})
        self.assertEqual(sent[0]["hosts"], {
            "mini1": {"fit": False, "why": "avoid", "msg": "avoid-host: the caller asked for another host"},
            "mini3": {"fit": False, "why": "inel", "msg": "infra retry: this job already failed on this host"}})


class FixtureOwnedFirst(unittest.TestCase):
    def test_the_policy_block_passes_check_block(self):
        with open(POLICY) as stream:
            block_of_policy = json.load(stream).get("overflow_providers")
        if block_of_policy:
            self.assertIsNone(overflow.check_block(block_of_policy))


def room(cores=10, cpu=1.0):
    return {"fit": True, "cores": cores, "cpu": cpu, "mem": 12.0}


class CoStreams(unittest.TestCase):
    """merge_batch.co_streams: UNIT and CORE of one Web turn run together, and never two projects."""

    def setUp(self):
        self.policy = ciq.load_policy("/nonexistent-policy-path")
        self.policy["mode"] = "order"
        self.q = ciq.Queue(self.policy)
        self.now = 1_800_000_000.0

    def job(self, jid, project, batch_id, lane="batch", cpu=2.0):
        info = {"id": jid, "lane": lane, "project": project, "cpu": cpu, "submitted_at": self.now}
        if lane == "batch" and batch_id is not None:
            info["merge_batch"] = {"project": project, "id": batch_id}
        return self.q.hello(info, self.now)[0]

    def report(self, job, *hosts):
        return self.q.report(job, {h: room() for h in hosts}, self.now)

    def test_web_unit_and_core_share_single_project_turn(self):
        unit = self.job("u1", "web", "web-unit-batch-111")
        core0 = self.job("c0", "web", "web-batch-tip-core-aaa")
        core1 = self.job("c1", "web", "web-batch-tip-core-aaa")
        app = self.job("k1", "app", "a" * 40)

        self.assertEqual(self.report(unit, "m1")["turn"], ["m1"])
        self.assertTrue(self.q.take_turn(unit, "m1", self.now))

        # CORE shards join Web's active turn on other Macs immediately.
        self.assertEqual(self.report(core0, "m2")["turn"], ["m2"])
        self.assertTrue(self.q.take_turn(core0, "m2", self.now))
        self.assertEqual(self.report(core1, "m3")["turn"], ["m3"])
        self.assertTrue(self.q.take_turn(core1, "m3", self.now))

        # Still strictly one active project: App waits.
        self.assertEqual(self.q.status(self.now)["merge_batch"]["active_projects"], ["web"])
        self.assertEqual(self.report(app, "m4")["merge_batch_hold"],
                         "waits for the merge batch turn: web runs")

    def test_web_unit_joins_active_core_turn_as_mac_opens(self):
        core = self.job("c0", "web", "web-batch-tip-core-aaa")
        unit = self.job("u1", "web", "web-unit-batch-111")

        self.assertEqual(self.report(core, "m1")["turn"], ["m1"])
        self.assertTrue(self.q.take_turn(core, "m1", self.now))
        self.assertEqual(self.report(unit, "m2")["turn"], ["m2"])
        self.assertTrue(self.q.take_turn(unit, "m2", self.now))
        self.assertEqual(sorted(r["job"] for r in self.q.status(self.now)["running"]), ["c0", "u1"])

    def test_unit_and_core_of_one_turn_never_share_a_host(self):
        for first, second in (("unit-batch-111", "batch-tip-core-aaa"), ("batch-tip-core-aaa", "unit-batch-111")):
            with self.subTest(first=first):
                self.q = ciq.Queue(self.policy)
                holder, joiner = self.job("j1", "web", "web-" + first), self.job("j2", "web", "web-" + second)
                self.assertEqual(self.report(holder, "m1")["turn"], ["m1"])
                reply = self.report(joiner, "m1")          # the holder has only a turn
                self.assertEqual((reply["turn"], reply["deny"]["m1"]["rule"]), ([], "suite_part_cap"))
                self.assertTrue(self.q.take_turn(holder, "m1", self.now))
                reply = self.report(joiner, "m1")          # the holder runs
                self.assertEqual((reply["turn"], reply["deny"]["m1"]["rule"]), ([], "suite_part_cap"))
                self.assertEqual(self.report(joiner, "m1", "m2")["turn"], ["m2"])

    def test_same_stream_second_batch_cannot_overlap_or_chain_to_starve_rival(self):
        unit1 = self.job("u1", "web", "web-unit-batch-111")
        core1 = self.job("c1", "web", "web-batch-tip-core-aaa")
        self.assertEqual(self.report(unit1, "m1")["turn"], ["m1"])
        self.assertTrue(self.q.take_turn(unit1, "m1", self.now))
        self.assertEqual(self.report(core1, "m2")["turn"], ["m2"])
        self.assertTrue(self.q.take_turn(core1, "m2", self.now))

        # A second CORE or second UNIT batch is denied while active.
        core2 = self.job("c2", "web", "web-batch-tip-core-bbb")
        unit2 = self.job("u2", "web", "web-unit-batch-222")
        self.assertIn("merge_batch_hold", self.report(core2, "m3"))
        self.assertIn("merge_batch_hold", self.report(unit2, "m4"))

        # Even after unit1 finishes while core1 is still running, unit2 MUST NOT chain onto the turn!
        self.now += 10
        app = self.job("k1", "app", "b" * 40)
        self.assertIn("merge_batch_hold", self.report(app, "m3"))
        self.q.gone(unit1, self.now)
        self.assertIn("merge_batch_hold", self.report(unit2, "m1"))
        # Same batch id (e.g. main UNIT after timing-once) MAY still continue in the same turn.
        unit1_main = self.job("u1b", "web", "web-unit-batch-111")
        self.assertEqual(self.report(unit1_main, "m1")["turn"], ["m1"])
        self.assertTrue(self.q.take_turn(unit1_main, "m1", self.now))

        # Once all jobs of Web's turn finish, turn_streams resets and App can take the turn.
        self.q.gone(core1, self.now)
        self.q.gone(unit1_main, self.now)
        self.assertEqual(self.report(app, "m3")["turn"], ["m3"])
        self.assertTrue(self.q.take_turn(app, "m3", self.now))
        self.assertIn("merge_batch_hold", self.report(unit2, "m1"))

    def test_next_unit_passes_first_after_core_ends_but_the_oldest_rival_starts(self):
        unit = self.job("unit", "web", "web-unit-batch-111")
        core = self.job("core", "web", "web-batch-tip-core-aaa")
        for job, host in ((unit, "m1"), (core, "m2")):
            self.assertEqual(self.report(job, host)["turn"], [host])
            self.assertTrue(self.q.take_turn(job, host, self.now))

        agent = self.job("first", "agent", "b1")
        self.now += 408
        app = self.job("second", "app", "b2")
        self.now += 306
        self.q.gone(unit, self.now)
        self.now += 21
        later = self.job("later", "web", "web-unit-batch-222")
        for job in (agent, app, later):
            self.assertIn("merge_batch_hold", self.report(job, "m1"))
        self.assertEqual(self.q.status(self.now)["merge_batch"]["next_project"], "agent")

        self.now += 52
        self.q.gone(core, self.now)
        self.assertIn("merge_batch_hold", self.report(later, "m2"))
        self.assertIn("merge_batch_hold", self.report(app, "m2"))
        self.assertEqual(self.report(agent, "m2")["turn"], ["m2"])
        self.assertTrue(self.q.take_turn(agent, "m2", self.now))

    def test_unconfigured_full_stream_does_not_co_admit(self):
        full = self.job("f1", "web", "web-batch-tip-full-all-1")
        unit = self.job("u1", "web", "web-unit-batch-111")
        self.assertEqual(self.report(full, "m1")["turn"], ["m1"])
        self.assertTrue(self.q.take_turn(full, "m1", self.now))
        self.assertIn("merge_batch_hold", self.report(unit, "m2"))
        self.q.gone(full, self.now)
        self.assertEqual(self.report(unit, "m2")["turn"], ["m2"])
        self.assertTrue(self.q.take_turn(unit, "m2", self.now))
        self.assertIn("merge_batch_hold", self.report(self.job("f2", "web", "web-batch-tip-full-all-2"), "m1"))

    def test_pr_gate_still_goes_before_web_batch_streams(self):
        unit = self.job("u1", "web", "web-unit-batch-111", cpu=6.0)
        core = self.job("c1", "web", "web-batch-tip-core-aaa", cpu=6.0)
        gate = self.job("g1", "app", None, lane="gate", cpu=6.0)

        self.assertEqual(self.report(unit, "m1")["turn"], ["m1"])
        self.assertTrue(self.q.take_turn(unit, "m1", self.now))
        # On m2 (10 cores, 1.0 busy -> 9.0 free < 6+6), gate must preempt CORE.
        self.assertEqual(self.report(gate, "m2")["turn"], ["m2"])
        reply = self.report(core, "m2")
        self.assertEqual(reply["turn"], [])
        self.assertEqual(reply["deny"]["m2"]["rule"], "queue_order")

    def test_policy_kill_switch_disables_co_streams(self):
        self.q.policy["merge_batch"]["co_streams"] = {}
        unit = self.job("u1", "web", "web-unit-batch-111")
        core = self.job("c1", "web", "web-batch-tip-core-aaa")
        self.assertEqual(self.report(unit, "m1")["turn"], ["m1"])
        self.assertTrue(self.q.take_turn(unit, "m1", self.now))
        self.assertEqual(self.report(core, "m2")["merge_batch_hold"],
                         "waits for the merge batch turn: web runs")

    def test_policy_file_with_empty_co_streams_turns_the_rule_off(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "policy.json")
            for text, admits in (('{"mode": "order", "merge_batch": {}}', True),
                                 ('{"mode": "order", "merge_batch": {"co_streams": {}}}', False)):
                with open(path, "w") as stream:
                    stream.write(text)
                self.q = ciq.Queue(ciq.load_policy(path))
                unit = self.job("u1", "web", "web-unit-batch-111")
                core = self.job("c1", "web", "web-batch-tip-core-aaa")
                self.assertEqual(self.report(unit, "m1")["turn"], ["m1"])
                self.assertTrue(self.q.take_turn(unit, "m1", self.now))
                self.assertEqual(self.report(core, "m2")["turn"], ["m2"] if admits else [])

    def test_two_batches_of_another_project_never_run_together(self):
        first, second = self.job("k1", "app", "a" * 40), self.job("k2", "app", "b" * 40)
        self.assertEqual(self.report(first, "m1")["turn"], ["m1"])
        self.assertTrue(self.q.take_turn(first, "m1", self.now))
        self.assertIn("merge_batch_hold", self.report(second, "m2"))

    def test_state_of_a_release_without_turn_streams_loads(self):
        unit = self.job("u1", "web", "web-unit-batch-111")
        self.report(unit, "m1")
        self.assertTrue(self.q.take_turn(unit, "m1", self.now))
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "state.json")
            self.q.state_dump(path, self.now)
            with open(path) as stream:
                state = json.load(stream)
            del state["turn_streams"]
            with open(path, "w") as stream:
                json.dump(state, stream)
            self.q = ciq.Queue(self.policy)
            self.assertEqual(self.q.state_load(path, self.now), 1)
        other = self.job("u2", "web", "web-unit-batch-222")
        self.assertIn("merge_batch_hold", self.report(other, "m2"))

    def test_restart_restores_claimed_turn_stream(self):
        unit1 = self.job("u1", "web", "web-unit-batch-111")
        self.assertEqual(self.report(unit1, "m1")["turn"], ["m1"])
        self.assertTrue(self.q.take_turn(unit1, "m1", self.now))
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "state.json")
            self.q.state_dump(path, self.now)
            restarted = ciq.Queue(self.policy)
            self.assertEqual(restarted.state_load(path, self.now), 1)
        core1 = restarted.hello({"id": "c1", "lane": "batch", "project": "web",
                                 "merge_batch": {"project": "web", "id": "web-batch-tip-core-aaa"},
                                 "submitted_at": self.now}, self.now)[0]
        unit2 = restarted.hello({"id": "u2", "lane": "batch", "project": "web",
                                 "merge_batch": {"project": "web", "id": "web-unit-batch-222"},
                                 "submitted_at": self.now}, self.now)[0]
        self.assertEqual(restarted.report(core1, {"m2": room()}, self.now)["turn"], ["m2"])
        self.assertIn("merge_batch_hold", restarted.report(unit2, {"m3": room()}, self.now))

    def test_restart_after_unit1_finishes_while_core1_runs_still_blocks_unit2_chaining(self):
        unit1 = self.job("u1", "web", "web-unit-batch-111")
        core1 = self.job("c1", "web", "web-batch-tip-core-aaa")
        self.assertEqual(self.report(unit1, "m1")["turn"], ["m1"])
        self.assertTrue(self.q.take_turn(unit1, "m1", self.now))
        self.assertEqual(self.report(core1, "m2")["turn"], ["m2"])
        self.assertTrue(self.q.take_turn(core1, "m2", self.now))

        self.now += 5
        app = self.job("k1", "app", "b" * 40)
        self.assertIn("merge_batch_hold", self.report(app, "m3"))

        # unit1 finishes while core1 continues running, then CIQ restarts.
        self.now += 5
        self.q.gone(unit1, self.now)
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "state.json")
            self.assertTrue(self.q.state_dump(path, self.now))
            restarted = ciq.Queue(self.policy)
            self.assertEqual(restarted.state_load(path, self.now), 1)

        k_re = restarted.hello({"id": "k1", "lane": "batch", "project": "app",
                                "merge_batch": {"project": "app", "id": "b" * 40},
                                "submitted_at": self.now - 5}, self.now)[0]
        unit2 = restarted.hello({"id": "u2", "lane": "batch", "project": "web",
                                 "merge_batch": {"project": "web", "id": "web-unit-batch-222"},
                                 "submitted_at": self.now}, self.now)[0]
        self.assertIn("merge_batch_hold", restarted.report(k_re, {"m3": room()}, self.now))
        # unit2 MUST still be blocked from chaining onto Web's turn after restart!
        self.assertIn("merge_batch_hold", restarted.report(unit2, {"m1": room()}, self.now))

        # Once restored core1 ends, turn_streams clears and App takes the turn.
        restarted.gone(restarted.jobs["c1"], self.now + 1)
        self.assertEqual(restarted.report(k_re, {"m3": room()}, self.now + 1)["turn"], ["m3"])
        self.assertTrue(restarted.take_turn(k_re, "m3", self.now + 1))
        self.assertIn("merge_batch_hold", restarted.report(unit2, {"m1": room()}, self.now + 1))

    def test_brand_new_core1_cannot_hijack_unconfirmed_late_unit1_reservation(self):
        agent = self.job("t1", "agent", "c" * 40)
        unit1 = self.job("u1", "web", "web-unit-batch-111")
        self.assertEqual(self.report(agent, "m1")["turn"], ["m1"])
        self.assertTrue(self.q.take_turn(agent, "m1", self.now))
        self.assertIn("merge_batch_hold", self.report(unit1, "m2"))

        # Older rival app arrives at t+500 while agent still runs.
        self.now += 500
        app = self.job("k1", "app", "d" * 40)
        self.assertIn("merge_batch_hold", self.report(app, "m2"))

        # Advance past unit1's batch due target (900s); refresh both waiters; agent finishes.
        self.now += 450
        self.assertIn("merge_batch_hold", self.report(unit1, "m2"))
        self.assertIn("merge_batch_hold", self.report(app, "m2"))
        self.q.gone(agent, self.now)

        # Brand-new core1 (not late) reports before unit1 fits or starts: MUST NOT hijack min(late)!
        self.now += 1
        core1 = self.job("c1", "web", "web-batch-tip-core-aaa")
        self.assertIn("merge_batch_hold", self.report(core1, "m2"))
        self.assertNotIn("web", self.q.turn_streams)

        # unit1 fails to fit any Mac -> reservation drops and waiting app gets the turn.
        self.now += 1
        self.assertEqual(self.q.report(unit1, {"m1": {"fit": False, "why": "cpu"}}, self.now)["turn"], [])
        self.now += 1
        self.assertEqual(self.report(app, "m1")["turn"], ["m1"])
        self.assertTrue(self.q.take_turn(app, "m1", self.now))
        self.assertIn("merge_batch_hold", self.report(core1, "m2"))


class StreamPreferHosts(unittest.TestCase):
    """merge_batch.stream_prefer_hosts: soft laptop preference for both web-unit-batch-* halves."""

    MINIS = tuple(h for h in ciq.ciq_site.get("hosts.minis") if h != "laptop")

    def setUp(self):
        self.policy = ciq.load_policy("/nonexistent-policy-path")
        self.policy["mode"] = "order"
        self.policy["placement"] = dict(
            self.policy.get("placement") or {},
            warmup_s=15,
            need_cap_by_lane={"batch": 4.0, "work": 2.0, "gate": 4.0, "release": 4.0, "hotfix": 4.0, "revert": 4.0},
        )
        self.q = ciq.Queue(self.policy)
        self.q.pair_hosts = {"web-batch-tip-": list(self.MINIS)}
        self.now = 1_800_000_000.0

    def job(self, jid, project="web", batch_id="web-unit-batch-111", lane="batch", cls="compute",
            cpu=9.8, pin=None, part=None):
        info = {"id": jid, "lane": lane, "class": cls, "project": project, "cpu": cpu, "submitted_at": self.now}
        if lane == "batch" and batch_id is not None:
            info["merge_batch"] = {"project": project, "id": batch_id}
        if pin is not None:
            info["pin"] = pin
        if part is not None:
            info["part"] = part
        return self.q.hello(info, self.now)[0]

    def probe(self, cores=10, cpu=0.5, mem=30.0):
        return {"fit": True, "cores": cores, "cpu": cpu, "mem": mem, "cpu_at": self.now}

    def report_fleet(self, job, hosts=None):
        if hosts is None:
            hosts = {**{m: self.probe(10, 0.5) for m in self.MINIS}, "laptop": self.probe(14, 2.0)}
        return self.q.report(job, hosts, self.now, cpu_gate=True)

    def test_both_unit_halves_prefer_laptop_and_leave_minis_for_five_core_parts(self):
        u1 = self.job("u1")
        u2 = self.job("u2")
        # Even when minis have lower CPU load than laptop, half 1 picks laptop.
        self.assertEqual(self.report_fleet(u1)["turn"], ["laptop"])
        # While u1 holds one_turn on laptop, concurrent half 2 waits one pass instead of taking a mini.
        self.assertEqual(self.report_fleet(u2)["turn"], [])
        self.assertTrue(self.q.take_turn(u1, "laptop", self.now))
        # Once u1 starts, u2 joins laptop immediately (14 - 2.0 busy - 4.0 warmup = 8.0 >= 4.0).
        self.now += 1.0
        self.assertEqual(self.report_fleet(u2)["turn"], ["laptop"])
        self.assertTrue(self.q.take_turn(u2, "laptop", self.now))

        # Five core parts can now start at once across the three free minis (2 + 2 + 1).
        part = {"default": 2, "group": "web-batch-tip-", "groups": ["web-batch-tip-"],
                "overrides": {"laptop": 2}}
        started_hosts = []
        for idx in range(5):
            c = self.job(f"c{idx}", batch_id="web-batch-tip-core-aaa", cls="browser", cpu=7.8, part=part)
            reply = self.report_fleet(c)
            self.assertEqual(len(reply["turn"]), 1, f"core part {idx} blocked: {reply}")
            host = reply["turn"][0]
            self.assertIn(host, self.MINIS)
            self.assertTrue(self.q.take_turn(c, host, self.now))
            started_hosts.append(host)
        self.assertEqual(len(started_hosts), 5)

    def test_laptop_offline_falls_back_to_separate_minis_without_waiting(self):
        u1 = self.job("u1")
        u2 = self.job("u2")
        minis = {
            **{m: self.probe(10, 0.5) for m in self.MINIS},
            "laptop": {"fit": False, "why": "down", "msg": "host probe unavailable"},
        }
        r1 = self.report_fleet(u1, minis)
        self.assertEqual(len(r1["turn"]), 1)
        h1 = r1["turn"][0]
        self.assertIn(h1, self.MINIS)
        self.assertTrue(self.q.take_turn(u1, h1, self.now))

        r2 = self.report_fleet(u2, minis)
        self.assertEqual(len(r2["turn"]), 1)
        h2 = r2["turn"][0]
        self.assertIn(h2, self.MINIS)
        self.assertNotEqual(h2, h1)

    def test_laptop_closed_mid_batch_falls_back_immediately(self):
        u1 = self.job("u1")
        u2 = self.job("u2")
        self.assertEqual(self.report_fleet(u1)["turn"], ["laptop"])
        self.assertTrue(self.q.take_turn(u1, "laptop", self.now))

        # laptop closes mid-batch after half 1 starts: half 2 takes a mini immediately on its first pass.
        self.q.closed["laptop"] = {"until": self.now + 600, "reason": "lid closed"}
        r2 = self.report_fleet(u2)
        self.assertEqual(len(r2["turn"]), 1)
        self.assertIn(r2["turn"][0], self.MINIS)

        # laptop closes even while half 1 still holds one_turn: half 2 does not wait, takes a mini immediately.
        self.q = ciq.Queue(self.policy)
        u3 = self.job("u3")
        u4 = self.job("u4")
        self.assertEqual(self.report_fleet(u3)["turn"], ["laptop"])
        self.q.closed["laptop"] = {"until": self.now + 600, "reason": "lid closed"}
        r4 = self.report_fleet(u4)
        self.assertEqual(len(r4["turn"]), 1)
        self.assertIn(r4["turn"][0], self.MINIS)

    def test_laptop_full_falls_back_immediately_without_waiting(self):
        u1 = self.job("u1")
        u2 = self.job("u2")
        busy_mb = {**{m: self.probe(10, 0.5) for m in self.MINIS}, "laptop": self.probe(14, 11.0)}
        r1 = self.report_fleet(u1, busy_mb)
        self.assertIn(r1["turn"][0], self.MINIS)

        # When laptop fits only one half (14 - 7.5 = 6.5 free: 6.5 - 4.0 < 4.0), half 2 does not wait on one_turn.
        tight_mb = {**{m: self.probe(10, 0.5) for m in self.MINIS}, "laptop": self.probe(14, 7.5)}
        self.q = ciq.Queue(self.policy)
        u1 = self.job("u1")
        u2 = self.job("u2")
        self.assertEqual(self.report_fleet(u1, tight_mb)["turn"], ["laptop"])
        r2 = self.report_fleet(u2, tight_mb)
        self.assertEqual(len(r2["turn"]), 1)
        self.assertIn(r2["turn"][0], self.MINIS)

    def test_browser_work_and_exclusive_host_jobs_keep_priority_on_laptop(self):
        # 1. Browser work running on laptop -> unit yields laptop to keep browser headroom clean.
        bw = self.job("bw", project="other", batch_id=None, lane="work", cls="browser", cpu=2.0)
        self.assertEqual(self.report_fleet(bw, {"laptop": self.probe(14, 1.0)})["turn"], ["laptop"])
        self.assertTrue(self.q.take_turn(bw, "laptop", self.now))
        u1 = self.job("u1")
        self.assertIn(self.report_fleet(u1)["turn"][0], self.MINIS)

        # 2. Host-exclusive GUI session job (only laptop offers capability) waiting -> unit yields laptop.
        self.q = ciq.Queue(self.policy)
        gui = self.job("gui1", project="other", batch_id=None, lane="work", cls="generic", cpu=2.0)
        gui_hosts = {
            **{m: {"fit": False, "why": "tool", "msg": "gui capability not offered"} for m in self.MINIS},
            "laptop": self.probe(14, 1.0),
        }
        self.q.report(gui, gui_hosts, self.now, cpu_gate=True)
        u2 = self.job("u2")
        self.assertIn(self.report_fleet(u2)["turn"][0], self.MINIS)

        # 3. Same-project core batch waiting (cls="browser") does NOT push unit off laptop.
        self.q = ciq.Queue(self.policy)
        c0 = self.job("c0", batch_id="web-batch-tip-core-aaa", cls="browser", cpu=7.8)
        self.q.report(c0, {self.MINIS[0]: self.probe(10, 0.5), "laptop": self.probe(14, 2.0)}, self.now, cpu_gate=True)
        u3 = self.job("u3")
        self.assertEqual(self.report_fleet(u3)["turn"], ["laptop"])

    def test_third_unit_job_does_not_stack_over_two_halves_on_laptop(self):
        u1, u2, u3 = self.job("u1"), self.job("u2"), self.job("u3")
        for u in (u1, u2):
            self.assertEqual(self.report_fleet(u)["turn"], ["laptop"])
            self.assertTrue(self.q.take_turn(u, "laptop", self.now))
            self.now += 1.0
        # After 2 halves run on laptop, a 3rd job uses a mini instead of stacking a 3rd unit job on 36 GB.
        self.now += 20.0
        r3 = self.report_fleet(u3)
        self.assertIn(r3["turn"][0], self.MINIS)

    def test_kill_switch_disables_preference(self):
        self.policy["merge_batch"]["stream_prefer_hosts"] = {}
        self.q = ciq.Queue(self.policy)
        u1 = self.job("u1")
        # With preference off, idle mini (0.5/10 = 0.05) beats busier laptop (2.0/14 = 0.143).
        self.assertIn(self.report_fleet(u1)["turn"][0], self.MINIS)


class FirstRun(unittest.TestCase):
    """The queue commands on a machine where no queue has run."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.home = Path(folder.name)
        self.env = {k: v for k, v in os.environ.items() if k != "CIQ_SOCK"}
        self.env["CIQ_DIR"] = str(self.home / "ciq")

    def ciq(self, *words):
        return subprocess.run([sys.executable, "-B", str(HERE / "ciq.py"), *words], env=self.env, capture_output=True,
                              text=True, timeout=60)

    def test_help_and_home_override(self):
        for arg in ("-h", "--help", "help"):
            result = self.ciq(arg)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("ciq.py status", result.stdout)
        self.env["HEAVY_HOME"] = str(self.home)
        result = subprocess.run([sys.executable, "-B", "-c", "import ciq_site; print(ciq_site.REAL_HOME)"],
                                cwd=HERE, env=self.env, text=True, capture_output=True, check=True)
        self.assertEqual(result.stdout.strip(), str(self.home))

    def test_status_says_that_no_queue_exists_and_a_stopped_queue_still_fails(self):
        fresh = self.ciq("status")
        self.assertEqual((fresh.returncode, fresh.stderr), (0, ""))
        self.assertIn("no ciq queue on this machine yet", fresh.stdout)
        self.assertEqual(self.ciq("status", "--json").returncode, 1)
        (self.home / "ciq").mkdir()
        stopped = self.ciq("status")
        self.assertEqual((stopped.returncode, stopped.stdout), (1, ""))
        self.assertIn("ciq is not running", stopped.stderr)

    def test_a_fleet_file_from_heavy_host_add_has_no_primary_host(self):
        site = self.home / "site.json"
        shutil.copyfile(HERE / "site.example.json", site)
        (self.home / "system.json").write_text('{"version": 1, "hosts": {"local": {"ssh": "localhost", "os": "linux"}}}')
        self.env["COMPUTE_SITE_CONFIG"] = str(site)
        done = self.ciq("status")
        self.assertEqual((done.returncode, done.stderr), (0, ""))


if __name__ == "__main__":
    unittest.main()
