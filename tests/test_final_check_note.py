"""Log refusals after a queue turn to queue.log without changing command output."""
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
import heavy
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


class FinalCheckNote(unittest.TestCase):
    def test_one_line_per_job_and_host_per_minute(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(heavy, "DATA", tmp), \
                mock.patch.dict(heavy._GATE_JOB, {"job": "j1", "preland": True}, clear=False):
            heavy._FINAL_NOTES.clear()
            out, err = io.StringIO(), io.StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                heavy.final_check_note(T("{laptop}"), "memory guard: used 86.0% (app + wired + compressor) > 85%")
                heavy.final_check_note(T("{laptop}"), "again")
                heavy.final_check_note(T("{mini3}"), "idle 4% (0.4 cores) below need 1.0")
            self.assertEqual((out.getvalue(), err.getvalue()), ("", ""))
            with open(os.path.join(tmp, "queue.log")) as stream:
                lines = [json.loads(l)["msg"] for l in stream]
            self.assertEqual(lines, [T("final check refused job=j1 host={laptop} lane=gate: memory guard: used 86.0% (app + wired + compressor) > 85%"),
                                     T("final check refused job=j1 host={mini3} lane=gate: idle 4% (0.4 cores) below need 1.0")])


if __name__ == "__main__":
    unittest.main()
