"""the probe's disk-usage step returns at once; a detached run measures."""
import importlib.util
import json
import os
import shutil
import tempfile
import time
import unittest
import os as _os, sys as _sys  # noqa: E401
_sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__)))
from installed_runner import SOURCE, heavy  # noqa: E402


class BaseUsage(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.mkdtemp(prefix="base-usage-test-")
        base = os.path.join(self.folder, "base")
        os.makedirs(os.path.join(base, "bin"))
        os.makedirs(os.path.join(base, "wt", "tree"))
        os.makedirs(os.path.join(base, "not-a-router-dir"))
        with open(os.path.join(base, "wt", "tree", "file"), "w") as stream:
            stream.write("x" * 4096)
        script = os.path.join(base, "bin", "cr_remote.py")
        cache = os.path.join(self.folder, "usage.json")
        text = heavy.runner_body(SOURCE)
        old = 'BASE_USAGE_CACHE = os.path.join(SHORT_TMP_BASE, "cr-probe-base-usage-%d.json" % os.getuid())'
        self.assertEqual(text.count(old), 1)
        with open(script, "w") as stream:              # the detached run reads the same test cache path
            stream.write(text.replace(old, "BASE_USAGE_CACHE = %r" % cache))
        spec = importlib.util.spec_from_file_location("cr_remote_under_test", script)
        self.remote = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.remote)
        self.cache = cache

    def tearDown(self):
        time.sleep(0.5)
        shutil.rmtree(self.folder, ignore_errors=True)

    def wait_for_cache(self, newer_than=0.0, seconds=20):
        end = time.time() + seconds
        while time.time() < end:
            try:
                with open(self.cache) as stream:
                    data = json.load(stream)
                if data["t"] > newer_than:
                    return data
            except (OSError, ValueError):
                pass
            time.sleep(0.2)
        self.fail("the detached run wrote no result")

    def test_no_result_yet_returns_at_once_and_a_detached_run_measures(self):
        started = time.time()
        usage = self.remote.base_usage()
        self.assertLess(time.time() - started, 2.0)
        self.assertEqual(usage, {"trees": {}, "foreign": {}, "partial": True})
        data = self.wait_for_cache()
        self.assertIn("wt", data["usage"]["trees"])
        self.assertIn("not-a-router-dir", data["usage"]["foreign"])
        self.assertFalse(data["usage"]["partial"])
        self.assertEqual(self.remote.base_usage(), data["usage"])

    def test_old_result_is_returned_and_replaced(self):
        old = {"trees": {"wt": 9.9}, "foreign": {}, "partial": False}
        stamp = time.time() - self.remote.BASE_USAGE_TTL_S - 5
        with open(self.cache, "w") as stream:
            json.dump({"base": self.remote.BASE, "t": stamp, "usage": old}, stream)
        started = time.time()
        self.assertEqual(self.remote.base_usage(), old)
        self.assertLess(time.time() - started, 2.0)
        data = self.wait_for_cache(newer_than=stamp)
        self.assertNotEqual(data["usage"]["trees"].get("wt"), 9.9)

    def test_fresh_result_starts_no_run(self):
        fresh = {"trees": {"wt": 1.0}, "foreign": {}, "partial": False}
        with open(self.cache, "w") as stream:
            json.dump({"base": self.remote.BASE, "t": time.time(), "usage": fresh}, stream)
        self.assertEqual(self.remote.base_usage(), fresh)
        self.assertFalse(os.path.exists(self.cache + ".refresh"))

    def test_one_start_in_two_minutes(self):
        self.assertTrue(self.remote.start_base_usage_refresh())
        self.assertFalse(self.remote.start_base_usage_refresh())
        self.wait_for_cache()


if __name__ == "__main__":
    unittest.main()
