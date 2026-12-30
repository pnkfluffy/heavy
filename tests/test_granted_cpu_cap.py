"""Count active suites, gates, containers and the new job against the CPU cap."""
import os
import sys
import tempfile
import shutil
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
sys.path.insert(0, os.path.join(ROOT, "router", "remote"))
import heavy  # noqa: E402
import cr_remote  # noqa: E402
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

POOL = heavy.site_config.table("runner_pool")


class GrantedCap(unittest.TestCase):

    def test_the_host_counts_runner_containers_at_their_size(self):
        home = tempfile.mkdtemp(); self.addCleanup(shutil.rmtree, home, True)
        os.makedirs(os.path.join(home, POOL["state_dir"]))
        with open(os.path.join(home, POOL["state_dir"], "pool.conf"), "w") as stream:
            stream.write("POOL_MEM_KIB=46137344\nPOOL_LARGE_CPUS=4\n")
        with mock.patch.dict(os.environ, {"HOME": home}):
            self.assertEqual(cr_remote.granted_cpus({"cpus": 2, "cmd": T("./runner.sh browser {web} 64 heavy n {linux1} %s 8192" % POOL["large_label"])}), 4)
            self.assertEqual(cr_remote.granted_cpus({"cpus": 2, "cmd": T("./runner.sh generic {app} 64 heavy n {linux1} default-pr")}), 2)
            self.assertEqual(cr_remote.granted_cpus({"cpus": 6, "cmd": "npm test"}), 6)


if __name__ == "__main__":
    unittest.main()
