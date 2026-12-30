"""Frozen Factory page alerts in router/mini_watch.py and observer tolerant config loading."""
from contextlib import redirect_stderr
import http.client
import http.server
import importlib
import io
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import types
import unittest
from unittest import mock
import zoneinfo

zoneinfo.ZoneInfo("UTC")

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "router"))
heavy = importlib.import_module("heavy")
notify = importlib.import_module("notify")
site_config = importlib.import_module("site_config")
system_config = importlib.import_module("system_config")
mini_watch = importlib.import_module("mini_watch")

class _StubFactory:
    def __init__(self):
        self.payload = {"built_at": 1000.0, "served_at": 1000.0}
        self.status = 200
        self.cut = False
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                if parent.cut:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", "5000")
                    self.end_headers()
                    self.wfile.write(b'{"partial":1')
                    self.wfile.flush()
                    return
                body = json.dumps(parent.payload).encode()
                self.send_response(parent.status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                del args

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class FactoryPageWatch(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="factory-watch-"))
        self.addCleanup(shutil.rmtree, str(self.tmp), True)
        self.stub = _StubFactory()
        self.addCleanup(self.stub.close)
        self.sent, self.warnings, self.delivered = [], [], [True] * 20
        self.home = self.tmp / "home"
        self.unit = self.home / ".config/systemd/user/ci-factory-dashboard.service"
        self.unit.parent.mkdir(parents=True)
        self.unit.write_text(f"[Service]\nEnvironment=PORT={self.stub.port}\n", encoding="utf-8")
        self.state_path = self.tmp / "state/mini-health.json"
        self.cfg = {
            "machines": {},
            "callers": {"hosts": {"primary": {"hostnames": ["primary"]}}},
            "mini_alerts": {"enabled": True, "topic": "heavy-chat", "hosts": []},
        }
        real_get = site_config.get

        def fake_get(key, *default):
            if key == "alerts.time_zone":
                return "UTC"
            if key == "hosts.agent_home":
                return "primary"
            return real_get(key, *default)

        def fake_send(channel, text, target, settings=None):
            self.sent.append((channel, text, target))
            return types.SimpleNamespace(delivered=self.delivered.pop(0))

        for patch in (
            mock.patch.object(heavy, "DATA", str(self.tmp / "data")),
            mock.patch.object(heavy, "warn", self.warnings.append),
            mock.patch.object(heavy, "caller_name", lambda _cfg: "primary"),
            mock.patch.object(notify, "send", fake_send),
            mock.patch.object(site_config, "get", fake_get),
            mock.patch.object(site_config, "REAL_HOME", str(self.home)),
            mock.patch.object(mini_watch.sys, "platform", "linux"),
        ):
            patch.start()
            self.addCleanup(patch.stop)

    def tick(self, now, dry=False):
        return mini_watch.tick(self.cfg, state_path=str(self.state_path), now=now, dry=dry)

    def test_build_err_and_stale_data_alert_after_two_checks_and_recover(self):
        self.stub.payload = {"built_at": 1000.0, "served_at": 1001.0,
                             "build_err": {"at": 1001.0, "err": "Invalid: unknown key 'slice'"}}
        self.assertEqual(self.tick(1001.0), [])
        self.assertEqual(self.tick(1061.0), [("factory", "FACTORY_FROZEN")])
        self.assertEqual(self.sent[0][0], "event")
        self.assertEqual(self.sent[0][2], "heavy-chat")
        self.assertIn("build error", self.sent[0][1])
        self.assertEqual(self.tick(1121.0), [])
        self.stub.payload = {"built_at": 1180.0, "served_at": 1181.0}
        self.assertEqual(self.tick(1181.0), [("factory", "RECOVERED")])

        self.stub.payload = {"built_at": 1000.0, "served_at": 1300.0}
        self.assertEqual(self.tick(1300.0), [])
        self.assertEqual(self.tick(1301.0), [])
        self.assertEqual(self.tick(1361.0), [("factory", "FACTORY_FROZEN")])
        self.assertIn("6 min old", self.sent[2][1])
        self.stub.payload = {"built_at": 1480.0, "served_at": 1481.0}
        self.assertEqual(self.tick(1481.0), [("factory", "RECOVERED")])

    def test_incomplete_read_unanswered_page_and_isolation_of_other_checks(self):
        self.stub.cut = True
        ran = []
        with mock.patch.object(mini_watch, "health_tick", lambda *a: ran.append("mini") or []), \
                mock.patch.object(mini_watch, "disk_tick", lambda *a: ran.append("disk") or []):
            self.assertEqual(self.tick(2000.0), [])
            self.assertEqual(self.tick(2060.0), [("factory", "FACTORY_FROZEN")])
        self.assertEqual(ran, ["mini", "disk", "mini", "disk"])
        self.assertIn("IncompleteRead", self.sent[0][1])
        self.stub.cut = False
        self.stub.payload = {"built_at": 2115.0, "served_at": 2120.0}
        self.assertEqual(self.tick(2120.0), [("factory", "RECOVERED")])

        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        closed = sock.getsockname()[1]
        sock.close()
        self.unit.write_text(f"[Service]\nEnvironment=PORT={closed}\n", encoding="utf-8")
        self.assertEqual(self.tick(2200.0), [])
        self.assertEqual(self.tick(2260.0), [("factory", "FACTORY_FROZEN")])
        self.assertIn("did not answer", self.sent[2][1])

    def test_drop_in_override_systemd_env_and_three_minute_startup_grace(self):
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        closed = sock.getsockname()[1]
        sock.close()
        self.unit.write_text(f"[Service]\nEnvironment=PORT={closed}\n", encoding="utf-8")
        drop = self.unit.with_name(self.unit.name + ".d") / "10-port.conf"
        drop.parent.mkdir()
        drop.write_text(f"[Service]\nEnvironment=PORT={self.stub.port}\n", encoding="utf-8")
        self.stub.payload = {"built_at": 3000.0, "served_at": 3000.0}
        self.assertEqual(self.tick(3000.0), [])
        self.assertEqual(self.tick(3060.0), [])
        self.assertEqual(self.sent, [])

        show_out = f"ActiveState=active\nActiveEnterTimestamp=@5000\nEnvironment=OTHER=\"a b\" PORT={self.stub.port}\n"
        fake_pw = types.SimpleNamespace(pw_dir=str(self.home))
        self.stub.payload = {"served_at": 5060.0}
        with mock.patch.object(mini_watch.pwd, "getpwuid", lambda _uid: fake_pw), \
                mock.patch.object(mini_watch.subprocess, "run",
                                  return_value=subprocess.CompletedProcess([], 0, show_out, "")):
            self.assertEqual(self.tick(5060.0), [])
            self.assertEqual(self.tick(5120.0), [])
            self.assertEqual(self.sent, [])
            self.assertEqual(self.tick(5180.0), [])
            self.assertEqual(self.tick(5240.0), [("factory", "FACTORY_FROZEN")])
        self.assertEqual(len(self.sent), 1)

    def test_non_linux_or_other_caller_skips_factory_probe(self):
        with mock.patch.object(mini_watch.sys, "platform", "darwin"):
            self.assertEqual(mini_watch.factory_unit_info(self.cfg), (None, 0.0))
        with mock.patch.object(heavy, "caller_name", lambda _cfg: "other"):
            self.assertEqual(mini_watch.factory_unit_info(self.cfg), (None, 0.0))

    def test_tick_reads_fresh_time_for_docker_watchdog_after_ssh_probes(self):
        clock = [2000.0]

        def fake_health(cfg, alerts, states, now, dry):
            clock[0] = 2010.0
            return []

        status_reply = subprocess.CompletedProcess([], 0, json.dumps({"kind": "docker-unavailable", "time": 2005.0}), "")
        cfg = {
            "machines": {"dock": {}},
            "mini_alerts": {"enabled": True, "topic": "heavy-chat", "hosts": ["dock"], "disk_alerts": False},
        }
        with mock.patch.object(mini_watch.sys, "platform", "darwin"), \
                mock.patch.object(mini_watch, "DOCKER_WATCHDOG_HOST", "dock"), \
                mock.patch.object(mini_watch.time, "time", lambda: clock[0]), \
                mock.patch.object(mini_watch, "health_tick", fake_health), \
                mock.patch.object(heavy, "host_excluded", lambda _n, _c: False), \
                mock.patch.object(mini_watch.subprocess, "run", return_value=status_reply):
            events = mini_watch.tick(cfg, state_path=str(self.state_path), now=None)
        self.assertEqual(events, [("dock", "docker", "docker-unavailable")])
        self.assertEqual(len(self.sent), 1)


class ObserverConfigTolerance(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="obs-cfg-"))
        self.addCleanup(shutil.rmtree, str(self.tmp), True)
        self.addCleanup(site_config.allow_unknown, False)
        site_config.allow_unknown(False)
        site_config._LOGGED_UNKNOWN.clear()

    def _old_schema_and_new_system(self):
        schema = json.loads((ROOT / "config/system.schema.json").read_text(encoding="utf-8"))
        schema["properties"]["agent_work"]["properties"].pop("slice", None)
        schema["properties"]["agent_work"]["properties"]["scope"]["properties"].pop("memory_swap_max_gib", None)
        sys_new = {
            "version": 1,
            "primary": {"host": "p", "ssh": "p", "hostnames": ["p"]},
            "hosts": {"p": {"os": "linux"}},
            "agent_work": {
                "scope": {"cpu_quota_percent": 800, "memory_high_gib": 20, "memory_max_gib": 24, "memory_swap_max_gib": 0},
                "slice": {"cpu_weight": 20, "cpu_quota_percent": 1600, "memory_high_gib": 35.75, "memory_max_gib": 36, "memory_swap_max_gib": 0},
            },
            "projects": {"demo": {"repo": "example/demo", "repo_id": 1, "branch": "main"}},
        }
        return schema, sys_new

    def test_old_schema_new_config_strict_fails_observer_ignores_with_one_log(self):
        schema, sys_new = self._old_schema_and_new_system()
        schema_path = self.tmp / "system.schema.json"
        schema_path.write_text(json.dumps(schema), encoding="utf-8")
        sys_path = self.tmp / "system.json"
        sys_path.write_text(json.dumps(sys_new), encoding="utf-8")
        routing_path = self.tmp / "routing.json"
        routing_path.write_text("{}\n", encoding="utf-8")
        live_site = self.tmp / "site.live.json"
        site_example = json.loads((ROOT / "config/site.example.json").read_text(encoding="utf-8"))
        live_site.write_text(json.dumps(site_example), encoding="utf-8")

        sys_mod = site_config.system()
        with mock.patch.object(sys_mod, "SCHEMA", str(schema_path)), \
                mock.patch.dict(os.environ, {"COMPUTE_SITE_CONFIG": str(live_site)}):
            with self.assertRaises(sys_mod.Invalid):
                site_config.load()
            with self.assertRaises(sys_mod.Invalid):
                sys_mod.read_routing(str(routing_path))

            site_config.allow_unknown(True)
            err = io.StringIO()
            with redirect_stderr(err):
                loaded_site = site_config.load()
                loaded_site_2 = site_config.load()
                loaded_routing = sys_mod.read_routing(str(routing_path))
                enrolled = site_config.enrolled(loaded_site)
            self.assertEqual(loaded_site, loaded_site_2)
            self.assertIn("machines", loaded_routing)
            self.assertTrue(len(enrolled) >= 1)
            lines = [line for line in err.getvalue().splitlines() if "ignoring unknown keys" in line]
            self.assertEqual(len(lines), 1)
            self.assertIn("/agent_work/scope/memory_swap_max_gib", lines[0])
            self.assertIn("/agent_work/slice", lines[0])

    def test_removed_required_keys_wrong_types_and_missing_override_key_still_fail(self):
        sys_mod = site_config.system()
        site_config.allow_unknown(True)
        base = {"version": 1, "hosts": {"p": {"os": "linux"}},
                "projects": {"demo": {"repo": "example/demo", "repo_id": 1, "branch": "main", "future_flag": True}}}
        sys_path = self.tmp / "system.json"
        live_site = self.tmp / "site.live.json"
        site_data = json.loads((ROOT / "config/site.example.json").read_text(encoding="utf-8"))
        live_site.write_text(json.dumps(site_data), encoding="utf-8")

        sys_path.write_text(json.dumps(base), encoding="utf-8")
        err = io.StringIO()
        with mock.patch.dict(os.environ, {"COMPUTE_SITE_CONFIG": str(live_site)}), redirect_stderr(err):
            rows = site_config.enrolled()
        self.assertIn("demo", rows)
        self.assertIn("future_flag", err.getvalue())

        missing_hosts = dict(base)
        del missing_hosts["hosts"]
        sys_path.write_text(json.dumps(missing_hosts), encoding="utf-8")
        sys_mod._CACHE.clear()
        site_config._CACHE.clear()
        with mock.patch.dict(os.environ, {"COMPUTE_SITE_CONFIG": str(live_site)}):
            with self.assertRaises(sys_mod.Invalid):
                site_config.load()

        wrong_type = json.loads(json.dumps(base))
        wrong_type["hosts"]["p"]["enabled"] = "yes"
        sys_path.write_text(json.dumps(wrong_type), encoding="utf-8")
        sys_mod._CACHE.clear()
        site_config._CACHE.clear()
        with mock.patch.dict(os.environ, {"COMPUTE_SITE_CONFIG": str(live_site)}):
            with self.assertRaises(sys_mod.Invalid):
                site_config.load()

        sys_path.write_text(json.dumps(base), encoding="utf-8")
        broken_site = json.loads(json.dumps(site_data))
        del broken_site["paths"]["gate_home"]
        live_site.write_text(json.dumps(broken_site), encoding="utf-8")
        sys_mod._CACHE.clear()
        site_config._CACHE.clear()
        with mock.patch.dict(os.environ, {"COMPUTE_SITE_CONFIG": str(live_site)}):
            with self.assertRaises(KeyError):
                site_config.home_path("paths.gate_home")

        with self.assertRaises(system_config.Invalid):
            system_config.write(self.tmp / "strict.json", [(("unknown_key",), 1)])


if __name__ == "__main__":
    unittest.main()
