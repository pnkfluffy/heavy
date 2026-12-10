"""Heavy with system.json only: no site.json, no routing.json and no COMPUTE_ variable.

MinimalFleet copies the code to a folder with an empty home and runs fleet_config check, heavy's routing config and
placement, heavy's first run, and the PR gate's settings there, each in its own process. The system file is in the
checkout's config/ or in ~/.config/compute/. SystemDefaults checks the built-in keys on synthetic files: a partial
routing.json keeps the never-sync lists, a host offer makes its class, and a set key keeps its value."""
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import system_config  # noqa: E402

RUN = r'''import json, os, sys
from unittest import mock
tree, home, what, up = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4:]
sys.path.insert(0, os.path.join(tree, "router"))
import fleet_config, site_config
site_config.REAL_HOME = home
fleet_config.LIVE_DIR = os.path.join(home, ".config", "compute")
if what in ("check", "machines"):
    sys.exit(fleet_config.main([what]))
if what == "gate":
    sys.path.insert(0, os.path.join(tree, "gh-tools"))
    import pr_gate
    print(json.dumps({"repos": sorted(pr_gate.REPOS), "pushers": site_config.pushers(),
                      "controller": site_config.get("pipeline.controller"),
                      "projects": site_config.table("projects"), "origin": site_config.get("deploy.origin")}))
    print(site_config.gate_publisher())
    sys.exit(0)
import heavy
heavy.INSTALLED_CONFIG = os.path.join(fleet_config.LIVE_DIR, "routing.json")
heavy.CONFIG = os.environ.get("COMPUTE_ROUTING_CONFIG") or heavy.INSTALLED_CONFIG
heavy.CHECKOUT_CONFIG = os.path.join(tree, "config", "routing.json")
if what in ("cli", "pw"):
    sys.argv = ["heavy" if what == "cli" else what, *up]
    sys.exit(heavy.cli())
cls, up = up[0], up[1:]
cfg = heavy.load_cfg()
probe = {"tools": [], "ncpu": 10, "load": [0]}
quiet = dict(mini_start_slot_block=None, mini_memory_block=None, reexec_if_code_changed=None, config_changed_since=False,
             copy_slots_in_use=(0, 0, {}), host_excluded=False, host_preflight=(True, None), capability_block=None,
             measured_mini=.5, ciq_pass=None, ciq_note=None, queue_note=None, queue_sleep=None, ciq_sleep=None)
patches = {name: mock.Mock(return_value=value) for name, value in quiet.items()}
with mock.patch.multiple(heavy, ciq_client=None, admission_probe=lambda name, *a, **k: dict(probe) if name in up else None,
                         **patches), mock.patch.dict(heavy._GATE_JOB, job="job", seedable=True):
    host, why, _ = heavy.pick_measured(cls, cfg, None, (2, 1), [], lambda *a, **k: True, "medium", None)
print(json.dumps({"host": host, "why": why, "classes": cfg["classes"], "queue_optional": cfg["_queue_optional"],
                  "machines": cfg["machines"], "sync": cfg["sync"], "never_use_hosts": cfg.get("never_use_hosts", [])}))
'''
HOSTNAME = socket.gethostname().split(".")[0].lower()


def minimal(*names, **extra):
    """A system.json whose hosts have only an ssh address."""
    return dict({"version": 1, "hosts": {name: {"ssh": name + ".invalid"} for name in names}}, **extra)


class MinimalFleet(unittest.TestCase):
    def setUp(self):
        work = tempfile.mkdtemp(prefix="config-defaults-")
        self.addCleanup(shutil.rmtree, work)
        self.tree, self.home = os.path.join(work, "tree"), os.path.join(work, "home")
        ignore = shutil.ignore_patterns("__pycache__", "node_modules", "site.json", "routing.json", "system.json")
        for part in ("router", "gh-tools", "config", "pipeline"):
            shutil.copytree(os.path.join(ROOT, part), os.path.join(self.tree, part), symlinks=True, ignore=ignore)
        self.live = os.path.join(self.home, ".config", "compute")
        os.makedirs(self.live)
        self.script = os.path.join(work, "run.py")
        with open(self.script, "w", encoding="utf-8") as stream:
            stream.write(RUN)
        self.env = {key: value for key, value in os.environ.items() if not key.startswith("COMPUTE_")}

    def write(self, data, folder=None, name="system.json"):
        with open(os.path.join(folder or os.path.join(self.tree, "config"), name), "w", encoding="utf-8") as stream:
            json.dump(data, stream)

    def run_here(self, what, *args, code=0):
        result = subprocess.run([sys.executable, self.script, self.tree, self.home, what, *args], env=self.env,
                                capture_output=True, text=True, timeout=120)
        if code is not None:
            self.assertEqual(result.returncode, code, result.stdout + result.stderr)
        return result

    def placement(self, cls, *up):
        out = self.run_here("where", cls, *up).stdout
        return json.loads(out[out.index("{"):])

    def test_only_system_json_and_no_compute_variable(self):
        self.write(minimal("box"))
        self.assertEqual([name for name in sorted(os.listdir(os.path.join(self.tree, "config")))
                          if name in ("site.json", "routing.json", "system.json")], ["system.json"])
        self.assertEqual(os.listdir(self.live), [])
        self.assertFalse([key for key in self.env if key.startswith("COMPUTE_")])

    def test_fleet_check_passes_with_one_ssh_only_host(self):
        self.write(minimal("box"))
        self.assertIn("ok: 1 machines, 0 projects, 0 errors", self.run_here("check").stdout)
        self.assertRegex(self.run_here("machines").stdout, r"^box +\S+ +cores measure +mem measure ")

    def test_heavy_places_a_job_on_the_only_host_without_the_queue(self):
        self.write(minimal("box"))
        got = self.placement("compute", "box")
        self.assertEqual(got["host"], "box")
        self.assertTrue(got["queue_optional"])
        self.assertEqual({key: got["machines"]["box"].get(key) for key in ("ssh_host", "cores", "mem_gb", "base_dir")},
                         {"ssh_host": "box.invalid", "cores": None, "mem_gb": None, "base_dir": None})

    def test_the_system_file_in_the_live_folder_serves_without_a_checkout_copy(self):
        self.write(minimal("box", "box2"), self.live)
        self.assertIn("ok: 2 machines, 0 projects, 0 errors", self.run_here("check").stdout)
        self.assertEqual(self.placement("compute", "box2")["host"], "box2")

    def test_an_installed_system_file_wins_over_compute_routing_config(self):
        self.write(minimal("box"), self.live)
        other = os.path.join(self.home, "other")
        os.mkdir(other)
        self.write({"machines": {"other": {"ssh_host": "other.invalid", "cores": 2, "mem_gb": 4}},
                    "classes": {"compute": {"prefer": ["other"]}}}, other, "routing.json")
        self.env["COMPUTE_ROUTING_CONFIG"] = os.path.join(other, "routing.json")
        self.assertEqual(self.placement("compute", "box", "other")["host"], "box")
        self.assertRegex(self.run_here("machines").stdout, r"^box ")

    def test_an_installed_system_file_wins_over_a_checkout_routing_json(self):
        self.write(minimal("box"), self.live)
        self.write({"machines": {"other": {"ssh_host": "other.invalid", "cores": 2, "mem_gb": 4}},
                    "classes": {"compute": {"prefer": ["other"]}}}, name="routing.json")
        self.assertEqual(self.placement("compute", "box", "other")["host"], "box")
        self.assertIn("ok: 1 machines", self.run_here("check").stdout)

    def test_a_host_named_after_this_machine_takes_jobs(self):
        self.write(minimal(HOSTNAME))
        got = self.placement("compute", HOSTNAME)
        self.assertEqual(got["host"], HOSTNAME)
        self.assertNotIn(HOSTNAME, got["never_use_hosts"])

    def test_a_second_host_in_system_json_alone_is_routable(self):
        self.write(minimal("box", "box2"))
        self.assertIn("ok: 2 machines, 0 projects, 0 errors", self.run_here("check").stdout)
        got = self.placement("compute", "box2")
        self.assertEqual(got["host"], "box2")
        self.assertEqual({name: got["classes"][name]["prefer"] for name in ("compute", "generic")},
                         {"compute": ["box", "box2"], "generic": ["box", "box2"]})
        self.assertIn("no job host is reachable (checked: box, box2)", self.placement("compute")["why"])

    def test_a_browser_offer_gets_browser_jobs(self):
        system = minimal("box", "box2")
        system["hosts"]["box2"]["offers"] = ["browser"]
        self.write(system)
        got = self.placement("browser", "box", "box2")
        self.assertEqual((got["host"], got["classes"]["browser"]["prefer"]), ("box2", ["box2"]))

    def test_a_one_key_routing_json_keeps_the_never_sync_lists(self):
        self.write(minimal("box"))
        self.write({"version": 1, "local_fallback": False}, name="routing.json")
        builtin = system_config.read_json(os.path.join(ROOT, "config", "defaults.json"))["routing"]
        got = self.placement("compute", "box")
        self.assertEqual({key: got["sync"].get(key) for key in system_config.NEVER_SYNC},
                         {key: builtin["sync"][key] for key in system_config.NEVER_SYNC})
        self.assertIn(".env", got["sync"]["never_sync_globs"])
        self.assertFalse(got["queue_optional"])
        self.assertEqual(got["host"], "box")

    def fake_commands(self, *names):
        """A PATH folder where each name is a program that leaves a mark; returns the folder of the marks."""
        bin_dir, marks = os.path.join(self.home, "bin"), os.path.join(self.home, "marks")
        os.makedirs(bin_dir)
        os.makedirs(marks)
        for name in names:
            path = os.path.join(bin_dir, name)
            with open(path, "w", encoding="utf-8") as stream:
                stream.write('#!/bin/sh\ntouch "%s/%s"\n' % (marks, name))
            os.chmod(path, 0o755)
        self.env["PATH"] = bin_dir + os.pathsep + self.env["PATH"]
        return marks

    def test_without_any_config_a_command_runs_on_this_machine_after_one_notice(self):
        ran = self.run_here("cli", "-e", "GREETING=hello", "sh", "-c", 'echo "$GREETING"; exit 3', code=3)
        self.assertEqual(ran.stdout, "hello\n")
        notice = ran.stderr.splitlines()
        self.assertEqual(len(notice), 1, notice)
        self.assertIn("no hosts yet: running here", notice[0])
        self.assertIn("`heavy host add`", notice[0])
        self.assertEqual(self.run_here("cli", "--local", "sh", "-c", "exit 3", code=3).stderr, ran.stderr)
        self.assertEqual(self.run_here("cli", "echo", "a  b").stdout, "a  b\n")
        self.assertFalse(os.path.exists(os.path.join(self.live, "system.json")))

    def test_without_any_config_only_q_silences_the_notice(self):
        for words in (["-q", "true"], ["--quiet", "true"], ["--local", "-q", "true"]):
            with self.subTest(words=words):
                self.assertEqual(self.run_here("cli", *words).stderr, "")
        self.assertIn("running here", self.run_here("cli", "true").stderr)

    def test_without_any_config_a_command_that_is_not_there_exits_127_and_names_heavy_help(self):
        missing = self.run_here("cli", "no-such-program-here", code=127)
        self.assertIn("cannot run no-such-program-here", missing.stderr)
        self.assertIn("heavy help", missing.stderr)

    def test_without_any_config_heavys_own_commands_are_not_run_as_programs(self):
        own = (["help"], ["help", "all"], ["status"], ["where", "npm", "test"], ["log"], ["log", "5"],
               ["config", "show"], ["config", "sources"], ["config-check"], ["long-report"], ["seed-marker"],
               ["mirrors"], ["gate-capacity"], ["host", "add", "--help"], ["project", "add"], ["demo"],
               ["runner-spec"], ["--version"], ["--help"], [])
        marks = self.fake_commands(*sorted({words[0] for words in own if words}), "npm")
        for words in own:
            with self.subTest(words=words):
                result = self.run_here("cli", *words, code=None)
                self.assertNotIn("running here", result.stderr)
                self.assertEqual(os.listdir(marks), [])
        self.run_here("cli", "npm", "test")
        self.assertEqual(os.listdir(marks), ["npm"])

    def test_without_any_config_an_option_that_needs_a_host_stops_and_runs_nothing(self):
        marks = self.fake_commands("job")
        for program, option in (("cli", ["--host", "box"]), ("cli", ["--lane", "gate"]), ("cli", ["--class", "browser"]),
                                ("cli", ["--strict-host"]), ("cli", ["--os", "darwin"]),
                                ("cli", ["--local", "--host", "box"]), ("pw", [])):
            with self.subTest(program=program, option=option):
                result = self.run_here(program, *option, "job", code=1)
                self.assertEqual(result.stdout, "")
                stopped, next_step = result.stderr.splitlines()
                self.assertRegex(stopped, r"^\[heavy\] stopped: no machine added yet \(.*system\.json is missing\)$")
                self.assertIn("`heavy host add`", next_step)
                self.assertIn("try the offline demo: sh ", next_step)
                self.assertTrue(next_step.endswith("examples/demo/run.sh"), next_step)
        self.assertEqual(os.listdir(marks), [])
        self.assertIn("running here", self.run_here("pw", "--local", "job").stderr)
        self.assertEqual(os.listdir(marks), ["job"])
        self.assertIn("heavy demo", self.run_here("cli").stdout)
        self.assertIn("--single-attempt", self.run_here("cli", "help", "all").stdout)

    def test_without_any_config_status_and_where_say_that_commands_run_here(self):
        for words in (["status"], ["where", "npm", "test"]):
            lines = self.run_here("cli", *words).stdout.splitlines()
            self.assertEqual(len(lines), 2, lines)
            self.assertIn("this machine", lines[0])
            self.assertIn("heavy host add", lines[1])
        self.assertIn("run it on this machine: heavy npm test ", lines[1])
        self.assertFalse(os.path.exists(os.path.join(self.live, "system.json")))

    def test_with_a_system_file_a_command_is_not_run_by_the_no_host_path(self):
        self.write(minimal("box"))
        marks = self.fake_commands("job")
        result = self.run_here("cli", "--host", "ghost", "job", code=None)
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("no hosts yet", result.stdout + result.stderr)
        self.assertEqual(os.listdir(marks), [])

    def test_the_gate_reads_the_system_publisher_and_no_example_project(self):
        self.write(minimal("box", pushers=["octo", "cat"], gate_publisher="cat",
                           projects={"demo": {"repo": "octo/demo", "repo_id": 7, "branch": "main"}}))
        lines = self.run_here("gate").stdout.splitlines()
        got = json.loads(lines[0])
        self.assertEqual((got["repos"], got["pushers"], got["controller"], got["origin"], lines[1]),
                         (["octo/demo"], ["octo", "cat"], "box", "", "cat"))
        self.assertEqual({key: got["projects"][key] for key in system_config.SITE_EMPTY},
                         {key: [] for key in system_config.SITE_EMPTY})

    def test_without_gate_publisher_no_login_is_the_publisher(self):
        self.write(minimal("box", pushers=["octo"]))
        self.assertIn("gate_publisher must be", self.run_here("gate", code=1).stderr)


class SystemDefaults(unittest.TestCase):
    def folder(self, system, routing=None):
        folder = tempfile.mkdtemp(prefix="config-defaults-")
        self.addCleanup(shutil.rmtree, folder)
        for name, data in (("system.json", system), ("routing.json", routing)):
            if data is not None:
                with open(os.path.join(folder, name), "w", encoding="utf-8") as stream:
                    json.dump(data, stream)
        return os.path.join(folder, "routing.json")

    def test_an_ssh_only_host_is_valid_and_the_first_host_is_the_primary(self):
        self.assertEqual(system_config.check({"version": 1, "hosts": {"box": {"ssh": "localhost"}}}), [])
        system = system_config.filled(minimal("box", "box2"))
        self.assertEqual(system["primary"], {"host": "box", "ssh": "box.invalid", "hostnames": ["box"]})
        self.assertEqual((system["pushers"], system["projects"]), ([], {}))
        self.assertIn("the first one is the primary", " ".join(system_config.check({"version": 1, "hosts": {}})))

    def test_without_routing_json_each_host_is_its_own_callers_entry(self):
        got = system_config.read_routing(self.folder(minimal("box", "box2")))
        self.assertEqual({name: entry.get("self_host_ok") for name, entry in got["callers"]["hosts"].items()},
                         {"box": True, "box2": True})
        self.assertNotIn("disk_floor_gb", got["machines"]["box"])

    def test_a_partial_sync_block_gets_the_never_sync_lists_and_keeps_its_own(self):
        own = [".secret"]
        got = system_config.read_routing(self.folder(minimal("box"), {"sync": {"never_sync_globs": own}}))
        builtin = system_config.builtin_routing(minimal("box"))
        self.assertEqual(got["sync"]["never_sync_globs"], own)
        self.assertEqual(got["sync"]["never_sync_untracked_globs"], builtin["sync"]["never_sync_untracked_globs"])
        self.assertEqual(got["cpu_reservations"], builtin["cpu_reservations"])

    def test_a_routing_json_that_sets_a_key_keeps_its_value(self):
        routing = {"callers": {"hosts": {}}, "local_fallback": False, "classes": {"compute": {"prefer": ["lan2"]}}}
        got = system_config.read_routing(self.folder(minimal("box", "lan2"), routing))
        self.assertEqual(got["local_fallback"], False)
        self.assertNotIn("self_host_ok", got["callers"]["hosts"].get("lan2", {}))
        self.assertEqual(got["classes"]["compute"]["prefer"], ["lan2", "box"])

    def test_a_new_system_host_joins_the_classes_of_an_existing_routing_json(self):
        routing = {"classes": {"compute": {"prefer": ["demo-linux"]}, "generic": {"prefer": ["demo-linux"]}}}
        system = minimal("demo-linux", "lan2")
        system["hosts"]["lan2"]["offers"] = ["browser", "docker"]
        got = system_config.read_routing(self.folder(system, routing))
        self.assertEqual({name: got["classes"][name]["prefer"] for name in ("compute", "generic", "browser")},
                         {"compute": ["demo-linux", "lan2"], "generic": ["demo-linux", "lan2"], "browser": ["lan2"]})
        self.assertNotIn("docker", got["classes"])

    def test_a_null_sync_block_or_list_still_gets_the_never_sync_lists(self):
        builtin = system_config.builtin_routing(minimal("box"))["sync"]
        for sync in (None, [], "off", {"never_sync_globs": None}, {"never_sync_untracked_globs": None, "method": "x"}):
            with self.subTest(sync=sync):
                got = system_config.read_routing(self.folder(minimal("box"), {"version": 1, "sync": sync}))["sync"]
                for key in system_config.NEVER_SYNC:
                    self.assertEqual(got[key], builtin[key])
        got = system_config.read_routing(self.folder(minimal("box"), {"sync": {"method": "x", "never_sync_globs": []}}))
        self.assertEqual((got["sync"]["method"], got["sync"]["never_sync_globs"]), ("x", []))

    def test_no_routing_and_no_system_file_is_one_clear_error(self):
        with self.assertRaisesRegex(system_config.NoConfig, "no Heavy config: .*heavy host add"):
            system_config.read_routing(self.folder(None))


if __name__ == "__main__":
    unittest.main()
