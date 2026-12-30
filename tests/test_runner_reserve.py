"""Leave room on the Linux host for a large runner when placing overflow jobs."""
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

# the reserve tests run the code path with a reserve of 4 CPUs and 8 GiB, and with the switch off
POOL = heavy.site_config.table("runner_pool")
RUNNER = T("./runner.sh generic {app} 64 heavy %sQJk4lY {linux1} %s 4608 5242880"
           % (POOL["container_prefix"], POOL["large_label"]))




class RefusedLine(unittest.TestCase):
    """a strict `heavy where` names the refusing rule and its numbers in one line."""

    CASES = (
        ("runner reserve: granted CPUs 16 + 3 + 4 kept for a runner > cap 22",
         "rule=runner_reserve granted=16 need=3 reserve=4 cap=22"),
        ("runner reserve: MemAvailable 24.0 - ask 1.0 - 8 kept for a runner < floor 16 GiB",
         "rule=runner_reserve_mem mem_available=24.0 need_mem=1.0 reserve_mem=8 floor=16"),
        ("granted CPUs 20 + 4 > cap 22", "rule=granted_cap granted=20 need=4 cap=22"),
        ("peak model: idle 2% (0.2 cores) below need 1.0", "rule=cpu_room idle_pct=2 room=0.2 need=1.0"),
        ("peak model: accounted CPU 15.6 + pending 3.6 + reservation 4.0 = 23.2 > target 22.0",
         "rule=cpu_room busy=15.6 pending=3.6 need=4.0 projected=23.2 target=22.0 room=2.8"),
        ("peak model: no real CPU idle", "rule=cpu_room room=0.0"),
        ("load1 7.3 + pending 8.6 >= target 15.0, idle 27% (strict pin, load gate)",
         "rule=cpu_room busy=7.3 pending=8.6 target=15.0 room=-0.9"),
        ("peak model: suite needs its peak in measured idle CPU: idle 1.2 - start-up charges 0.0 < 5.2",
         "rule=suite_idle idle=1.2 pending=0.0 need=5.2"),
        (T("{linux1}: gate lane of example__{app} not offered"), T("rule=lane_rule repo=example__{app}")),
        (T("{linux1}: repo example__x not offered"), "rule=repo_rule repo=example__x"),
        ("memory guard: used 86.4% (app + wired + compressor) > 85%", "rule=memory"),
        ("disk internal 34-30-1.8=2<20GB", "rule=disk"),
        (T("capability gate_{app}: probe pending"), "rule=capability"),
        ("host probe unavailable (unreachable or timed out)", "rule=probe_unknown"),
        ("queue: held for 20260113-a (gate)", "rule=queue"),
    )

    def test_each_rule(self):
        for reason, want in self.CASES:
            line = heavy.refused_line(T("{linux1}"), reason)
            self.assertTrue(line.startswith(T("refused host={linux1} ") + want + " why="), (reason, line))
            self.assertEqual(json.loads(line.split(" why=", 1)[1]), reason)

    def test_where_prints_the_lines_and_job_rules_are_recorded(self):
        text = open(os.path.join(ROOT, "router", "heavy.py")).read()
        self.assertIn("where_result(host, cls, kind, cpus, why,", text)   # reasons on stderr (test_where_stdout)
        self.assertIn('incapable[name] = rule_why', text)


class IdleNeedAll(unittest.TestCase):
    """on linux1 every job needs its charge in measured idle CPU of the budget."""

    def settings(self, **extra):
        import peak_admission
        return dict(peak_admission.SETTINGS, **extra)

    def host(self, idle_cores, pending=0.0):
        return {"name": T("{linux1}"), "cores": 22, "load1": 22 - idle_cores, "load1_raw": 25.0, "idle_pct": 100.0 * idle_cores / 22,
                "pending": pending, "target": 26.4, "browser_running": 0, "tiny_running": 0, "short_running": 0, "jobs": 9}

    def job(self, cpus=2.5, **extra):
        return dict({"cpus": cpus, "class": "compute", "tiny": False, "strict_pin": False,
                     "short": False, "suite": False, "runner": False}, **extra)






if __name__ == "__main__":
    unittest.main()
