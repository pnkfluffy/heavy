"""`heavy config show [KEY]` prints the config that load_cfg returns, one leaf per line; `heavy config sources [KEY]`
also prints the one load_cfg layer each leaf came from."""
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import config_show
import heavy



class ConfigShow(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = tmp.name
        with open(os.path.join(ROOT, "config", "routing.json")) as stream:
            self.base = json.load(stream)
        self.host = sorted(self.base["machines"])[0]
        self.installed = self.write("installed.json", self.base)
        for name, value in (("INSTALLED_CONFIG", self.installed), ("CONFIG", self.installed), ("DATA", self.dir)):
            patch = mock.patch.object(heavy, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        caller = mock.patch.dict(os.environ, {"COMPUTE_CALLER": "config-show-test"})
        caller.start()
        self.addCleanup(caller.stop)

    def write(self, name, data):
        path = os.path.join(self.dir, name)
        with open(path, "w") as stream:
            json.dump(data, stream)
        return path

    def show(self, *args):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = config_show.main(heavy, list(args))
        return code, out.getvalue().splitlines()

    def rows(self, *args):
        code, lines = self.show("sources", *args)
        self.assertEqual(code, 0)
        rows = {}
        for line in lines:
            body, source = line.rsplit("  [", 1)
            path, value = body.split(" = ", 1)
            self.assertNotIn(path, rows, "one line per leaf")
            rows[path] = (json.loads(value), source[:-1])
        return rows

    def test_every_leaf_of_load_cfg_is_printed_once_with_one_source(self):
        rows = self.rows()
        effective = json.loads(json.dumps(heavy.load_cfg()))
        self.assertEqual({path: value for path, (value, _) in rows.items()}, config_show.leaves(effective))
        known = {self.installed, "callers overlay", "platform", "project stages"}
        self.assertEqual({source for _, source in rows.values()} - known, set())
        self.assertEqual(rows["probe_cache_s"][1], self.installed)

    def test_a_leaf_names_the_layer_that_set_it(self):
        site = json.loads(json.dumps(self.base))
        site["probe_cache_s"] = 77
        site.setdefault("local_lane", {})["enabled"] = True
        site["callers"] = {"hosts": {"config-show-test": {"set": {"queue_poll_s": 41}}}}
        self.write("installed.json", site)
        rows = self.rows()
        self.assertEqual(rows["probe_cache_s"], (77, self.installed))
        self.assertEqual(rows["queue_poll_s"], (41, "callers overlay"))
        self.assertEqual(rows["local_lane.enabled"], (True, self.installed) if heavy.is_mac() else (False, "platform"))
        self.assertTrue(any(source == "project stages" for _, source in rows.values()))

    def test_miss_suggests_a_key_without_dumping_settings(self):
        for command in ("show", "sources"):
            out, err = io.StringIO(), io.StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                code = config_show.main(heavy, [command, "probe_cahce_s"])
            self.assertEqual((code, out.getvalue()), (1, ""))
            self.assertIn("heavy config " + command + " probe_cache_s", err.getvalue())
            self.assertNotIn(" = ", err.getvalue())

    def test_key_keeps_one_path_and_the_exit_code_says_if_it_matched(self):
        code, lines = self.show("show", "sync")
        self.assertEqual(code, 0)
        self.assertTrue(lines)
        self.assertTrue(all(line.startswith("sync.") for line in lines))
        self.assertEqual(self.show("show", "no_such_key"), (1, []))
        self.assertEqual(self.show("show", "--source"), (2, []))
        self.assertEqual(self.show("show", "a", "b"), (2, []))
        self.assertEqual(self.show("list"), (2, []))


if __name__ == "__main__":
    unittest.main()
