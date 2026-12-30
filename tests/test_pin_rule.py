"""Web's batcher pinned `test:balance:nightly:e2e` to linux1 with
--strict-host; linux1 refuses it by rule (jobs.heavy runners_and_linux_only), so it waited its 3,600 s deadline and ended
as "linux1 unreachable". A strict pin that a standing rule refuses now says so on stderr and a real run ends at once
with exit 77; `heavy where` keeps its stdout (the result line stays last)."""
import json
import os
import sys
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

with open(os.path.join(ROOT, "config", "routing.json")) as _stream:
    LIVE = json.load(_stream)


class PinRule(unittest.TestCase):
    def job(self, **extra):
        return mock.patch.dict(heavy._GATE_JOB, dict({"cmd": "npm run test:balance:nightly:e2e", "job_class": "browser",
                                                      "os": None, "peak": {}}, **extra), clear=True)


    def test_no_refusal_for_an_allowed_pin(self):
        with self.job():
            self.assertIsNone(heavy.strict_pin_rule_refusal(T("{mini2}"), LIVE))
            self.assertIsNone(heavy.strict_pin_rule_refusal(None, LIVE))

    def test_the_wiring_ends_a_real_run_before_the_queue(self):
        with open(os.path.join(ROOT, "router", "heavy.py")) as stream:
            source = stream.read()
        check = source.index("    pin_rule = strict_pin_rule_refusal(forced_host if strict_host else None, cfg)")
        self.assertLess(check, source.index("        refused = {h: host_job_refusal(h, cfg) for h in fleet.section(cfg, \"machines\")}"))
        block = source[check:check + 900]
        self.assertIn("say(", block)                        # stderr
        self.assertIn("if not dry:", block)                 # `where` goes on and prints its result line
        self.assertIn("return PIN_RULE_EXIT", block)
        self.assertNotIn("print(", block)                   # nothing new on stdout


if __name__ == "__main__":
    unittest.main()
