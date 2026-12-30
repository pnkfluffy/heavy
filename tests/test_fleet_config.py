"""The typed config layer (router/fleet_config.py): defaults, validation, unknown names, per-stage resources, and the
guard that the published code holds no name of this installation's machines or projects."""
import ast
import copy
import io
import json
import os
import shutil
import sys
import tempfile
import tokenize
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))

import fleet_config  # noqa: E402
import system_config

DEFAULTS = fleet_config.defaults(os.path.join(ROOT, "config", "defaults.json"))


def installed(name):
    """config/<name>.json, else its published template config/<stem>.example.json (a public checkout)."""
    path = os.path.join(ROOT, "config", name + ".json")
    return path if os.path.isfile(path) else os.path.join(ROOT, "config", name + ".example.json")

# A fleet with none of this installation's names: two Linux boxes and one Mac, one project.
FAKE_ROUTING = {
    "machines": {
        "alpha": {"platform": "linux", "cores": 32, "mem_gb": 64, "roles": ["compute", "docker"],
                  "jobs": {"requirements_ok": ["browser"], "lane_off": {"*": ["release"]}}},
        "beta": {"platform": "linux", "cores": "measure", "mem_gb": "measure", "roles": ["compute"]},
        "gamma": {"cores": 8, "mem_gb": 16, "roles": ["compute", "browser"], "disk_floor_gb": 20, "max_used_pct": 85},
    },
    "host_tiers": [["alpha"], ["beta", "gamma"]],
    "classes": {"compute": {"prefer": ["alpha", "beta", "gamma"]}},
    "callers": {"hosts": {"alpha": {"hostnames": ["alpha"]}}},
}
FAKE_SITE = {"hosts": {"local_alias": "local", "agent_home": "alpha", "legacy_caller": "gamma", "minis": ["gamma"]},
             "pipeline": {"checkouts": "/srv", "state_root": "/srv/state"}, "enrolled": {}}
FAKE_PROJECT = {"github": "acme/shop", "repo_id": 1, "branch": "main",
                "resources": {"gate": {"cpu_ask": 4, "mem_ask_gib": 6, "mem_limit_gib": 12}}}


class QuickstartFleet(unittest.TestCase):
    def test_example_site_checks_with_one_machine(self):
        site = system_config.read_site(os.path.join(ROOT, "config", "site.example.json"))
        site["hosts"]["agent_home"] = "demo-linux"
        with tempfile.TemporaryDirectory() as folder:
            shutil.copy(Path(ROOT, "examples", "demo", "system.json"), Path(folder, "system.json"))
            routing = system_config.read_routing(os.path.join(folder, "routing.json"))
        fleet = fleet_config.load(routing=routing, site=site)
        self.assertEqual(fleet.check(), [])


def fake(**changes):
    routing = copy.deepcopy(FAKE_ROUTING)
    project = copy.deepcopy(FAKE_PROJECT)
    for key, value in changes.items():
        target, name = key.split("__", 1)
        (routing if target == "routing" else project)[name] = value
    site = dict(copy.deepcopy(FAKE_SITE), enrolled={"shop": project})
    return fleet_config.load(routing=routing, site=site, defaults_data=DEFAULTS), routing


class Defaults(unittest.TestCase):
    def test_every_field_has_a_default(self):
        machine_fields = set(fleet_config.Machine.__dataclass_fields__) - {"name", "offers", "caller", "lanes_off"}
        self.assertLessEqual(machine_fields - {"priority"}, set(DEFAULTS["machine"]))
        self.assertEqual(set(fleet_config.STAGE_FIELDS), {k for k in DEFAULTS["stage"] if not k.startswith("_")})
        self.assertEqual(set(DEFAULTS["lanes"]), {k for k in DEFAULTS["stages"] if not k.startswith("_")})

    def test_every_machine_field_has_a_doc(self):
        machine = DEFAULTS["machine"]
        self.assertEqual([key for key in machine if not key.startswith("_") and not machine.get("_doc_" + key)], [])
        self.assertEqual(set(machine["jobs"]), {"lane_off", "requirements_ok"})

    def test_defaults_match_the_code_fallbacks(self):
        import heavy
        self.assertEqual(heavy.host_platform("x", {"machines": {"x": {}}}), DEFAULTS["machine"]["platform"])
        self.assertEqual(DEFAULTS["machine"]["cores_when_unmeasured"], 10)        # heavy: machine.get("cores", 10)
        self.assertEqual(DEFAULTS["machine"]["backend"], "ssh")                  # heavy: machine.get("backend", "ssh")
        self.assertEqual(tuple(DEFAULTS["lanes"]), ("gate", "batch", "release", "work", "hotfix", "revert"))
        for lane in DEFAULTS["lanes"]:
            self.assertEqual(heavy.job_queue_lane({"named_lane": lane}), lane)

    def test_a_machine_with_only_a_name_gets_the_defaults(self):
        fleet, _ = fake(routing__machines={"solo": {}})
        m = fleet.machine("solo")
        self.assertEqual((m.ssh_host, m.platform, m.backend, m.cores, m.mem_gb, m.roles, m.enabled),
                         ("solo", "darwin", "ssh", "measure", "measure", [], True))


class FakeFleet(unittest.TestCase):
    """A fleet with other host names and a demo project work with config only."""

    def test_valid(self):
        fleet, _ = fake()
        self.assertEqual(fleet.check(), [])
        self.assertEqual(sorted(fleet.machines), ["alpha", "beta", "gamma"])
        self.assertEqual([fleet.machines[n].priority for n in ("alpha", "beta", "gamma")], [0, 1, 1])
        self.assertTrue(fleet.machine("alpha").caller)

    def test_project_view(self):
        fleet, _ = fake()
        p = fleet.project("shop")
        self.assertIs(fleet.project("acme/shop"), p)
        self.assertIs(fleet.project("acme__shop"), p)
        self.assertEqual((p.name, p.github, p.branch, p.repo_key), ("shop", "acme/shop", "main", "acme__shop"))
        self.assertEqual(fleet.stage("shop", "gate").cpu_ask, 4)
        self.assertEqual(fleet.stage("shop", "work"), fleet_config.Stage())

    def test_stage_machines(self):
        fleet, _ = fake()
        self.assertEqual(fleet.stage_machines("shop", "release"), ["beta", "gamma"])  # alpha: lane_off *
        self.assertEqual(fleet.stage_machines("shop", "work"), ["alpha", "beta", "gamma"])

    def test_apply_stages(self):
        fleet, routing = fake(project__github="Acme/Shop", project__branch="next")
        machines = copy.deepcopy(routing["machines"])
        out = fleet_config.apply_stages(routing, fleet)
        self.assertEqual(out["stage_resources"], {"Acme__Shop": {"gate": {"cpu_ask": 4, "mem_ask_gib": 6,
                                                                          "mem_limit_gib": 12}}})
        self.assertEqual((out["project_names"], out["project_base_branches"]),
                         ({"acme__shop": "shop"}, {"Acme__Shop": "next"}))
        self.assertEqual(out["machines"], machines)

    def test_queue_only_stage_resources(self):
        import heavy
        fleet, routing = fake()
        fleet.projects["shop"].resources["work"] = fleet_config.Stage(cpu_line_pct=82, priority=0)
        cfg = fleet_config.apply_stages(routing, fleet)
        self.assertEqual(heavy.stage_resources(cfg, {"repo_key": "acme__shop", "named_lane": "work"}),
                         {"cpu_line_pct": 82, "priority": 0})

    def test_heavy_reads_the_stage_table(self):
        import heavy
        fleet, routing = fake()
        cfg = fleet_config.apply_stages(routing, fleet)
        job = {"repo_key": "acme__shop", "named_lane": "gate"}
        stage = heavy.stage_resources(cfg, job)
        self.assertEqual(stage, {"cpu_ask": 4, "mem_ask_gib": 6, "mem_limit_gib": 12})
        self.assertEqual(heavy.stage_resources(cfg, dict(job, named_lane="batch")), {})
        self.assertEqual(heavy.stage_resources({}, job), {})

    def test_every_enrolled_project_has_the_merge_batch_task_names(self):
        fleet, routing = fake()
        rules = fleet_config.apply_stages(routing, fleet)["merge_batch_rules"]
        identify = fleet_config.merge_batch_identity
        commit, merge = "a" * 40, "shop-merge-" + "b" * 40
        for task in ("shop-batch-7", "shop-batch-checks"):
            self.assertEqual(identify(rules, "batch", task, "acme__shop", commit),
                             {"project": "shop", "id": commit, "recovery": False})
            self.assertIsNone(identify(rules, "batch", task, "acme__shop"))
        self.assertEqual(identify(rules, "batch", merge, "acme__shop"), {"project": "shop", "id": merge, "recovery": False})
        for task in ("shop-unit-batch-101", "shop-batch-tip-101"):
            for repo in (None, "acme__shop"):
                self.assertEqual(identify(rules, "batch", task, repo), {"project": "shop", "id": task, "recovery": False})
        self.assertIsNone(identify(rules, "batch", merge, None))
        self.assertIsNone(identify(rules, "batch", merge, "acme__elsewhere"))
        self.assertIsNone(identify(rules, "gate", merge, "acme__shop"))
        self.assertIsNone(identify(rules, "batch", merge + "-probe", "acme__shop"))
        self.assertIsNone(identify(rules, "batch", "other-merge-" + "b" * 40, "acme__shop"))

    def test_the_recovery_job_of_a_batch_keeps_the_batch_id(self):
        fleet, routing = fake()
        rules = fleet_config.apply_stages(routing, fleet)["merge_batch_rules"]
        identify = fleet_config.merge_batch_identity
        commit, merge = "a" * 40, "shop-merge-" + "b" * 40
        self.assertEqual(identify(rules, "batch", merge + "-recovery", "acme__shop"),
                         {"project": "shop", "id": merge, "recovery": True})
        self.assertEqual(identify(rules, "batch", "shop-batch-tip-3-recovery", None),
                         {"project": "shop", "id": "shop-batch-tip-3", "recovery": True})
        self.assertEqual(identify(rules, "batch", "shop-batch-7-recovery", "acme__shop", commit),
                         {"project": "shop", "id": commit, "recovery": True})

    def test_a_batch_tip_is_named_by_the_land_tools_batch_id(self):
        fleet, routing = fake()
        rules = fleet_config.apply_stages(routing, fleet)["merge_batch_rules"]
        identify = fleet_config.merge_batch_identity
        for batch in ("core-core-a1b2c3d4e5f6", "core-core-a1b2c3d4e5f6-bisect-b2c3d4e5f6a7-abcdefff-darwin", "1234567"):
            task = "shop-batch-tip-" + batch
            for repo in (None, "acme__shop"):
                self.assertEqual(identify(rules, "batch", task, repo), {"project": "shop", "id": task, "recovery": False})
            self.assertEqual(identify(rules, "batch", task + "-recovery", None),
                             {"project": "shop", "id": task, "recovery": True})
        for task in ("shop-batch-tip-", "shop-batch-tip-core--core", "shop-batch-tip-core_1", "shop-batch-tip-recovery",
                     "shop-unit-batch-core-1"):
            self.assertIsNone(identify(rules, "batch", task, None), task)

    def test_a_project_name_is_matched_as_text(self):
        fleet, routing = fake(project__github="acme/a.b")
        site = dict(fleet.site, enrolled={"a.b": fleet.site["enrolled"]["shop"]})
        rules = fleet_config.apply_stages(routing, fleet_config.load(routing=routing, site=site, defaults_data=DEFAULTS))[
            "merge_batch_rules"]
        task = "a.b-merge-" + "b" * 40
        self.assertEqual(fleet_config.merge_batch_identity(rules, "batch", task, "acme__a.b")["id"], task)
        self.assertIsNone(fleet_config.merge_batch_identity(rules, "batch", task.replace("a.b", "axb"), "acme__a.b"))


class ProviderAdmission(unittest.TestCase):
    def setUp(self):
        import heavy
        self.heavy = heavy
        override = patch.object(heavy, "outside_names", lambda: ["fake"])      # one installed plug, named fake
        override.start()
        self.addCleanup(override.stop)
        fixture, routing = fake(routing__outside_guard={"enabled": True})
        defaults = copy.deepcopy(DEFAULTS)
        defaults["project"]["provider_lanes"]["gate"] = {"state": "not_qualified"}
        defaults["project"]["provider_lanes"]["release"] = {"state": "off"}
        defaults["project"]["provider_lanes"]["work"] = {"state": "allowed", "qualification": {
            "state": "trial", "date": "2026-01-24", "evidence_path": "proof/trial.md"}}
        site = dict(fixture.site, enrolled={**fixture.site["enrolled"], "eval": dict(FAKE_PROJECT, github="sample/eval", repo_id=2)})
        fleet = fleet_config.load(routing=routing, site=site, defaults_data=defaults)
        self.cfg = fleet_config.apply_stages(routing, fleet)

    def denial(self, lane, repo="Acme__Shop", env=None):
        job = {"repo_key": repo, "named_lane": lane}
        return self.heavy.outside_refusal(self.cfg, job, env or {})

    def test_a_lane_that_is_not_qualified_is_refused_for_every_project(self):
        for repo in ("unknown__repo", "Acme__Shop", "sample__eval"):
            self.assertEqual(self.denial("gate", repo=repo), "unqualified")
        self.assertIsNone(self.denial("batch"))

    def test_fleet_lane_denial_applies_to_every_project(self):
        for repo in ("unknown__repo", "Acme__Shop", "sample__eval"):
            with self.subTest(repo=repo):
                self.assertEqual(self.denial("release", repo=repo), "project_lane_off")

    def test_legacy_override_is_a_veto_and_cannot_open_a_lane(self):
        self.assertIsNone(self.denial("batch", env={"COMPUTE_FAKE_OK": "0"}))
        self.assertEqual(self.denial("batch", env={"COMPUTE_OVERFLOW_OK": "0"}), "COMPUTE_OVERFLOW_OK=0")
        self.assertEqual(self.denial("gate", env={"COMPUTE_OVERFLOW_OK": "1"}), "unqualified")
        self.assertEqual(self.denial("batch", env={"HEAVY_OUTSIDE_OWNED_HOST_ONLY": "1"}), "owned_host_retry")
        self.assertEqual(self.denial("batch", env={"HEAVY_RERUN": "{}"}), "rerun_local_only")

    def test_trial_requires_guarded_overflow(self):
        job = {"repo_key": "acme__shop", "named_lane": "work"}
        self.assertIsNone(self.heavy.outside_refusal(self.cfg, job, {}))
        self.assertTrue(self.heavy.gate_guard_mode(self.cfg, job))
        self.cfg["outside_guard"]["enabled"] = False
        self.assertEqual(self.denial("work"), "qualification_requires_guard")

    def test_invalid_qualification_is_rejected(self):
        defaults = copy.deepcopy(DEFAULTS)
        defaults["project"]["provider_lanes"]["gate"] = {"state": "allowed", "qualification": {"state": "trial"}}
        routing = copy.deepcopy(FAKE_ROUTING)
        fleet = fleet_config.load(routing=routing, site=FAKE_SITE, defaults_data=defaults)
        with self.assertRaisesRegex(fleet_config.ConfigError, r"provider_lanes.gate.qualification.date"):
            fleet_config.apply_stages(routing, fleet)

    def test_default_policy_applies_without_project_overrides(self):
        defaults = copy.deepcopy(DEFAULTS)
        defaults["project"]["provider_lanes"]["gate"] = {"state": "off"}
        routing = copy.deepcopy(FAKE_ROUTING)
        fleet = fleet_config.load(routing=routing, site=FAKE_SITE, defaults_data=defaults)
        cfg = fleet_config.apply_stages(routing, fleet)
        self.assertEqual(fleet_config.provider_policy_for(cfg, fleet_config.OUTSIDE, "gate"), ("off", "legacy"))


class UnknownNames(unittest.TestCase):
    def test_unknown_machine(self):
        fleet, _ = fake()
        with self.assertRaises(fleet_config.UnknownName) as caught:
            fleet.machine("delta")
        self.assertIn('unknown machine "delta"; known machines: alpha, beta, gamma', str(caught.exception))

    def test_unknown_project_and_part(self):
        fleet, _ = fake()
        with self.assertRaisesRegex(fleet_config.UnknownName, 'unknown project "nope"; known projects: shop'):
            fleet.project("nope")
        with self.assertRaisesRegex(fleet_config.UnknownName, 'unknown pipeline part "deploy"'):
            fleet.stage("shop", "deploy")

    def test_unknown_names_in_host_lists(self):
        fleet, _ = fake(routing__host_tiers=[["alpha"], ["delta"]])
        self.assertEqual(fleet.check(), ['unknown machine "delta" in routing.json host_tiers; known: alpha, beta, '
                                         'gamma, local'])
        self.assertEqual(fleet.providers, (fleet_config.OUTSIDE,))            # one policy name; heavy names no plug

    def test_bad_resources(self):
        for resources, message in (({"gate": {"cpu_ask": -1}}, "positive numbers"), ({"gate": {"hosts": ["alpha"]}}, "positive numbers"),
                                   ({"deploy": {}}, "positive numbers")):
            with self.assertRaisesRegex(fleet_config.ConfigError, r"site enrolled\.shop\.resources maps .*" + message):
                fake(project__resources=resources)
        fleet, routing = fake(project__resources={"gate": {"cpu_line_pct": 150, "priority": 1.5}})
        errors = fleet.check()
        self.assertTrue(any("enrolled.shop.resources.gate.cpu_line_pct must be a percent" in e for e in errors), errors)
        self.assertTrue(any("priority must be an integer" in e for e in errors), errors)
        with self.assertRaisesRegex(fleet_config.ConfigError, "project stage resources or outside-runner policies are invalid"):
            fleet_config.apply_stages(routing, fleet)

    def test_a_site_file_without_the_enrollment_is_refused(self):
        with self.assertRaisesRegex(fleet_config.ConfigError, "site setting enrolled is missing"):
            fleet_config.load(routing=copy.deepcopy(FAKE_ROUTING), site={}, defaults_data=DEFAULTS)

    def test_bad_machine_fields(self):
        fleet, _ = fake(routing__machines={"alpha": {"platform": "plan9", "cores": 0, "roles": "compute"}})
        errors = fleet.check()
        self.assertTrue(any("platform must be one of darwin, linux" in e for e in errors), errors)
        self.assertTrue(any("cores must be a positive integer" in e for e in errors), errors)
        self.assertTrue(any("roles must be a list" in e for e in errors), errors)


class StrictValues(unittest.TestCase):
    """A value that only looks right is refused."""

    def test_every_numeric_machine_field_refuses_bool_and_infinity(self):
        for key in ("cores", "mem_gb", "disk_floor_gb", "max_used_pct", "priority"):
            for value in (True, False, float("inf"), float("nan")):
                with self.subTest(key=key, value=value):
                    fleet, _ = fake(routing__machines=dict(FAKE_ROUTING["machines"], alpha={key: value}))
                    self.assertTrue([e for e in fleet.check() if "machines.alpha.%s" % key in e], fleet.check())
        fleet, _ = fake(routing__machines=dict(FAKE_ROUTING["machines"], alpha={"max_used_pct": 85, "priority": 0}))
        self.assertEqual(fleet.check(), [])

    def test_a_bool_priority_is_not_a_tier(self):
        fleet, _ = fake(routing__machines=dict(FAKE_ROUTING["machines"], alpha={"priority": True}))
        self.assertIs(type(fleet.machines["alpha"].priority), int)

    def test_every_numeric_stage_field_refuses_bool_and_infinity(self):
        for key in fleet_config.STAGE_FIELDS:
            for value in (True, float("inf")):
                with self.subTest(key=key, value=value):
                    errors = []
                    fleet_config.check_stage({key: value}, "s", errors)
                    self.assertTrue(errors)
                    with self.assertRaisesRegex(fleet_config.ConfigError, "resources maps"):
                        fake(project__resources={"gate": {key: value}})

    def test_local_fallback_is_true_false_or_missing(self):
        for value in ("false", "no", 0, 1, None):
            with self.subTest(value=value):
                fleet, _ = fake(routing__local_fallback=value)
                self.assertIn("routing.json local_fallback must be true or false", fleet.check())
        for value in (True, False):
            self.assertEqual(fake(routing__local_fallback=value)[0].check(), [])
        self.assertEqual(fake()[0].check(), [])
        import heavy
        self.assertIs(heavy.local_fallback_on({}), False)
        self.assertIs(heavy.local_fallback_on({"local_fallback": "true"}), False)

    def test_one_repository_is_enrolled_once(self):
        shop = {"github": "acme/shop", "repo_id": 1, "branch": "main"}
        for first, second in ((shop, {"github": "Acme/Shop", "repo_id": 2, "branch": "release"}),
                              (shop, {"github": "acme/store", "repo_id": 1, "branch": "main"}),
                              ({"github": "a__b/c", "repo_id": 3, "branch": "main"},
                               {"github": "a/b__c", "repo_id": 4, "branch": "dev"})):
            with self.subTest(first=first["github"], second=second["github"]):
                site = dict(FAKE_SITE, enrolled={"one": first, "two": second})
                with self.assertRaisesRegex(fleet_config.ConfigError, "site enrolled.two .* enrolled.one"):
                    fleet_config.load(routing=copy.deepcopy(FAKE_ROUTING), site=site, defaults_data=DEFAULTS)

    def test_a_repeated_json_key_is_refused(self):
        import site_config
        import tempfile
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "settings.json")
            Path(path).write_text('{"enrolled": {"shop": {"github": "acme/shop"}, "shop": {"github": "x/y"}}}')
            with self.assertRaisesRegex(ValueError, 'repeated key "shop"'):
                site_config.load(path)
            Path(path).write_text('{"local_fallback": false, "local_fallback": true}')
            with self.assertRaisesRegex(fleet_config.ConfigError, 'repeated key "local_fallback"'):
                fleet_config._read(path)


class AgentWork(unittest.TestCase):
    CI = ["gate", "batch", "release", "hotfix", "revert"]
    REMOTE = ["os", "host", "capability", "copy"]

    def errors(self, section):
        return [e for e in fake(routing__agent_work=section)[0].check() if "agent_work" in e]

    def test_a_missing_section_gives_the_defaults(self):
        self.assertEqual(fleet_config.agent_work({}), {"ci_lanes": frozenset(self.CI), "remote_for": frozenset(self.REMOTE)})
        self.assertEqual((fleet_config.agent_offload({}), fleet_config.agent_scope({})),
                         (None, ((("MemorySwapMax", 0),), None)))
        self.assertEqual(fleet_config.agent_slice({}), ["MemorySwapMax=0"])
        self.assertEqual(fake()[0].check(), [])

    def test_scope_and_slice_swap_cap_defaults_and_overrides(self):
        self.assertEqual(fleet_config.agent_scope({"agent_work": {"scope": {"memory_max_gib": 24}}}),
                         ((("MemoryMax", 24 << 30), ("MemorySwapMax", 0)), None))
        self.assertEqual(fleet_config.agent_scope({"agent_work": {"scope": {"memory_max_gib": 24, "memory_swap_max_gib": 2}}}),
                         ((("MemoryMax", 24 << 30), ("MemorySwapMax", 2 << 30)), None))
        self.assertEqual(fleet_config.agent_slice({"agent_work": {"slice": {
            "cpu_weight": 20, "cpu_quota_percent": 1600, "memory_high_gib": 35.75, "memory_max_gib": 36, "memory_swap_max_gib": 0}}}),
            ["CPUWeight=20", "CPUQuota=1600%", "MemoryHigh=36608M", "MemoryMax=36G", "MemorySwapMax=0"])
        self.assertEqual(fleet_config.agent_slice({"agent_work": {"slice": {"memory_swap_max_gib": 0.5}}}),
                         ["MemorySwapMax=512M"])
        for bad in ({"cpu_weight": 0}, {"memory_max_gib": 0}, {"memory_swap_max_gib": -1}, {"bogus": 1}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                fleet_config.agent_slice({"agent_work": {"slice": bad}})

    def test_the_repo_config_and_the_example_carry_the_defaults(self):
        for path in (installed("routing"), os.path.join(ROOT, "config", "routing.example.json")):
            with self.subTest(path=path):
                routing = system_config.read_routing(path)
                self.assertIn("agent_work", routing)
                self.assertEqual(fleet_config.agent_work(routing), fleet_config.agent_work({}))

    def test_a_strict_policy_and_a_dropped_hotfix_are_valid(self):
        section = {"_doc": "note", "ci_lanes": ["gate", "batch", "release", "revert"], "remote_for": []}
        self.assertEqual(self.errors(section), [])
        self.assertEqual(fleet_config.agent_work({"agent_work": section}),
                         {"ci_lanes": frozenset(section["ci_lanes"]), "remote_for": frozenset()})

    def test_each_wrong_value_is_refused_with_the_allowed_names(self):
        for section, words in (
            ([], ("must be an object",)),
            ({"remote_fro": []}, ("remote_fro", "ci_lanes", "remote_for")),
            ({"remote_for": ["OS"]}, ("OS", "capability, copy, host, os")),
            ({"ci_lanes": self.CI + ["work"]}, ('"work"', "batch, gate, hotfix, release, revert")),
            ({"ci_lanes": ["batch", "release", "revert"]}, ("gate",)),
            ({"remote_for": "os"}, ("list of names",)),
            ({"ci_lanes": [1, "gate"]}, ("list of names",)),
            ({"remote_for": ["os", "os"]}, ("repeats", "os")),
        ):
            with self.subTest(section=section):
                errors = self.errors(section)
                self.assertEqual(len(errors), 1, errors)
                self.assertTrue(errors[0].startswith("routing.json agent_work"), errors)
                for word in words:
                    self.assertIn(word, errors[0])


class ThisInstallation(unittest.TestCase):
    """The committed config of this repo passes the check, and with no stage resources nothing changes."""

    def setUp(self):
        import site_config
        self.routing = json.load(open(installed("routing")))
        self.site = site_config.load(installed("site"))
        self.fleet = fleet_config.load(routing=self.routing, site=self.site, defaults_data=DEFAULTS)

    def test_check(self):
        self.assertEqual(self.fleet.check(), [])

    def test_every_lane_has_the_fleet_default_policy(self):
        cfg = fleet_config.apply_stages(self.routing, self.fleet)
        for provider in self.fleet.providers:
            for lane in self.fleet.lanes:
                with self.subTest(provider=provider, lane=lane):
                    self.assertEqual(DEFAULTS["project"]["provider_lanes"][lane],
                                     {"state": "allowed", "qualification": {"state": "legacy"}})
                    self.assertEqual(fleet_config.provider_policy_for(cfg, provider, lane), ("allowed", "legacy"))

    def test_example_config_check(self):
        import site_config
        routing = json.load(open(os.path.join(ROOT, "config", "routing.example.json")))
        site = site_config.load(os.path.join(ROOT, "config", "site.example.json"))
        self.assertEqual(fleet_config.load(routing=routing, site=site, defaults_data=DEFAULTS).check(), [])

    def test_rows_without_resources_add_only_derived_fleet_metadata(self):
        rows = {name: {key: value for key, value in row.items() if key != "resources"}
                for name, row in fleet_config.plain(self.site["enrolled"]).items()}
        fleet = fleet_config.load(routing=self.routing, site=dict(self.site, enrolled=rows), defaults_data=DEFAULTS)
        if fleet.stage_overrides():
            self.skipTest("this installation sets default stage resources")
        before = copy.deepcopy(self.routing)
        result = dict(fleet_config.apply_stages(self.routing, fleet))
        policy = result.pop("provider_project_policy")
        for provider in fleet.providers:
            self.assertEqual(policy[provider], {"lanes": DEFAULTS["project"]["provider_lanes"]})
        self.assertEqual(result.pop("project_base_branches"), {repo_key(row): row["branch"] for row in rows.values()})
        self.assertEqual(result.pop("project_names"), {repo_key(row).lower(): name for name, row in rows.items()})
        self.assertEqual({rule["project"] for rule in result.pop("merge_batch_rules")}, set(rows))
        self.assertEqual(result, before)


def repo_key(row):
    return fleet_config.repo_key(row["github"])


def code_strings(path):
    """Every string constant of a Python file, with its line."""
    with open(path, encoding="utf-8") as stream:
        text = stream.read()
    out = []
    for token in tokenize.generate_tokens(io.StringIO(text).readline):
        if token.type == tokenize.STRING:
            try:
                value = ast.literal_eval(token.string)
            except (ValueError, SyntaxError):
                continue
            if isinstance(value, str):
                out.append((token.start[0], value))
    return out


class NoInstallationNamesInCode(unittest.TestCase):
    """No string constant of the published router code is the name of a machine, caller, the local alias, a project
    or a project repository of this installation: the code asks the config for them. The names come from
    the config files, so this test names none."""

    @unittest.skipUnless(os.path.isfile(os.path.join(ROOT, "notes", "public_snapshot_files.json")), "no private notes")
    def test_published_router_code(self):
        site = system_config.read_site(installed("site"))
        routing = system_config.read_routing(installed("routing"))
        names = set(routing.get("machines") or {}) | set(((routing.get("callers") or {}).get("hosts") or {}))
        names.add(site["hosts"]["local_alias"])
        own = site["deploy"]["origin"].split("github.com/")[-1].rsplit(".git", 1)[0]   # this repository (the product)
        for name, row in fleet_config.plain(site["enrolled"]).items():
            if row["github"] != own:
                names |= {name, row["github"], repo_key(row)}
        # A name that is also a routing.json section is that section's key (cfg.get("<section>")), not a host.
        names -= set(routing)
        manifest = json.load(open(os.path.join(ROOT, "notes", "public_snapshot_files.json")))
        published = sorted(p for p in list(manifest["publish"]) + list(manifest["rewrite"])
                           if p.endswith(".py") and p.startswith(("router/", "tools/", "gh-tools/"))
                           and "/test" not in p and os.path.isfile(os.path.join(ROOT, p)))
        self.assertTrue(published)
        hits = ["%s:%d %r" % (rel, line, value) for rel in published for line, value in code_strings(os.path.join(ROOT, rel))
                if value in names]
        self.assertEqual(hits, [])


if __name__ == "__main__":
    unittest.main()


class NoNamesInPublishedFiles(unittest.TestCase):
    """Every published file outside config/ (code, tests, docs, pages), as written in the source and before any export
    rewrite, holds no match of the export's host and project deny patterns: these names live in config only
."""

    @unittest.skipUnless(os.path.isfile(os.path.join(ROOT, "notes", "export.json")), "no private notes")
    def test_unrewritten_published_files(self):
        import re
        deny = json.load(open(os.path.join(ROOT, "notes", "export.json")))["deny"]
        patterns = [re.compile(deny[k], re.I) for k in ("hosts/i", "projects/i")]
        manifest = json.load(open(os.path.join(ROOT, "notes", "public_snapshot_files.json")))
        files = []
        for entry in list(manifest["publish"]) + list(manifest["rewrite"]):
            path = os.path.join(ROOT, entry)
            if entry.endswith("/"):
                files += [os.path.relpath(os.path.join(d, f), ROOT) for d, _, fs in os.walk(path) for f in fs
                          if "__pycache__" not in d]
            elif os.path.isfile(path):
                files.append(entry)
        hits = []
        for rel in sorted(set(files)):
            if rel.startswith("config/"):
                continue
            try:
                text = open(os.path.join(ROOT, rel), encoding="utf-8").read()
            except (UnicodeDecodeError, OSError):
                continue
            for number, line in enumerate(text.splitlines(), 1):
                hits += ["%s:%d %s" % (rel, number, m.group(0)) for rx in patterns for m in rx.finditer(line)]
        self.assertEqual(hits[:20], [], "%d names outside config" % len(hits))
