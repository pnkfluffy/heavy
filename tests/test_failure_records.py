"""Local failure history. No real runner, user data or output files."""
from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "router"))
import failure_records as journal
import heavy
import heavy_cli
import test_results


class FailureRecords(unittest.TestCase):
    type_error = "error TS%04d" % 1234

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.data = folder.name
        self.rec = dict(job="20261224000001-1a2b", exit=1, command_exit=1, project="sample/app",
                        tree={"id": "f" * 40}, worktree=self.data, command_ended=True)

    def read(self, *args):
        stream = io.StringIO()
        with mock.patch.object(heavy, "DATA", self.data), redirect_stdout(stream):
            code = heavy.run_tool(heavy_cli.Tool("tool", "log", ("--failures", *args)))
        self.assertEqual(code, 0)
        return [json.loads(line) for line in stream.getvalue().splitlines()]

    def test_first_in_stream_and_only_diagnostic_words_survive(self):
        root = Path(self.data)
        (root / "tests").mkdir()
        for name in ("test_z.py", "test_a.py"):
            (root / "tests" / name).touch()
        collector = test_results.Collector()
        collector.feed(b"test_b (tests.test_z.Case) ... FAIL\ntest_a (tests.test_a.Case) ... ERROR\n")
        results = collector.results(None, 1)
        self.assertEqual(results[0]["file"], "tests/test_a.py")
        # First failure has already scrolled out of the tail.
        text = "Authorization: Bearer SENSITIVE\n" * 2000 + "AssertionError: SENSITIVE\nFAIL SENSITIVE\n"
        evidence = ("command", collector.first_failure, journal.tail(text))
        rec = dict(self.rec, cmd="SENSITIVE", warning="SENSITIVE", _test_results=results, _failure_evidence=evidence)
        with mock.patch.multiple(heavy, DATA=self.data, LOG=str(root / "jobs"), TIMING_LOG=str(root / "timing"),
                                 TEST_RESULTS_LOG=str(root / "tests.log"), _REF_JOB={}, attempt_terminal=mock.Mock()):
            heavy.log_job(rec)
        self.assertNotIn("_failure_evidence", json.loads((root / "jobs").read_text()))
        row, = self.read(rec["job"])
        self.assertEqual((row["job"], row["project"], row["tree"]), (rec["job"], rec["project"], "f" * 40))
        self.assertEqual((row["class"], row["basis"], row["test"]), ("change", "inferred", "tests/test_z.py"))
        self.assertEqual(row["tail"], ["AssertionError", "FAIL"])
        self.assertNotIn("SENSITIVE", json.dumps(row))
        self.assertNotIn(b"SENSITIVE", (root / "failures.sqlite3").read_bytes())
        self.assertEqual(len(journal.tail("ERROR: SENSITIVE\n" * 1000)), 8)

    def test_first_failure_when_a_wrapper_has_no_file_summary(self):
        root = Path(self.data) / "tests"
        root.mkdir()
        for name in ("z.mjs", "a.mjs", "test_b.py", "b.test.ts"):
            (root / name).touch()
        for command, text, step, path in (
            ("node --test tests/a.mjs tests/z.mjs", "location: 'tests/z.mjs:9:4'\nlocation: 'tests/a.mjs:8:1'", "test", "tests/z.mjs"),
            ("python3 -m unittest", "FAIL: test_bad (tests.test_b.Case.test_bad)", "test", "tests/test_b.py"),
            ("vitest", " FAIL tests/b.test.ts > PRIVATE", "test", "tests/b.test.ts"),
            ("check", "HEAVY_UNIT fail fault:42", "fault:42", None),
            ("check", "HEAVY_UNIT fail smoke", "smoke", None),
            ("check", self.type_error + " PRIVATE", "typecheck", None),
        ):
            with self.subTest(command=command, text=text):
                collector = test_results.Collector()
                collector.feed(text.encode())
                results = collector.results(command, 1)
                journal.record(self.data, self.rec, results, ("command", collector.first_failure, journal.tail(text)))
                row, = self.read()
                self.assertEqual((row["step"], row["test"], row["class"]), (step, path, "change"))
                self.assertNotIn("PRIVATE", json.dumps(row))

    def test_only_the_stopped_gate_client_is_superseded(self):
        data = Path(self.data)
        journal.record(data, dict(self.rec, pid=17, attempt_class="cancelled"))
        journal.superseded(data, 17, 10 ** 10)
        journal.superseded(data, 18, 0)
        self.assertEqual(self.read()[0]["class"], "cancelled")
        journal.superseded(data, 17, 0)
        self.assertEqual(self.read()[0]["class"], "superseded")
        journal.record(data, dict(self.rec, pid=17, attempt_class="infra"))
        journal.superseded(data, 17, 0)
        self.assertEqual(self.read()[0]["class"], "machine")

    def test_untrusted_names_are_not_stored(self):
        for name in ("SENSITIVE", "test.py?SENSITIVE", "/SENSITIVE.py", "../SENSITIVE.py", "tests/SENSITIVE.py"):
            rec = dict(self.rec, tree={"id": "SENSITIVE"}, project="SENSITIVE=123")
            journal.record(self.data, rec, [dict(file=name, outcome="fail")])
            row, = self.read()
            self.assertEqual(row["step"], "test")
            self.assertNotIn("SENSITIVE", json.dumps(row))

    def test_terminal_evidence_and_duplicate_receipts(self):
        for fields, reason, step in (
            ({"attempt_class": "infra", "host_fault": True}, "machine", "transport"),
            ({"command_exit": 0, "copy_back": {"ok": False}}, "machine", "copy-back"),
            ({"attempt_class": "cancelled"}, "cancelled", "caller stopped"),
            ({"warning": "strict pin refused by rule: PRIVATE"}, "refused", "admission"),
            ({"remote_ref_reason": "bad"}, "refused", "input"),
            ({"oom_kill": 1}, "machine", "out of memory"),
            ({}, None, "command"),
        ):
            journal.record(self.data, dict(self.rec, **fields))
            row, = self.read()
            self.assertEqual((row["class"], row["step"]), (reason, step))
            self.assertEqual(row["command_exit"], fields.get("command_exit", 1))
        journal.confirmed_rerun(self.data, self.rec["job"])
        row, = self.read()
        self.assertEqual((row["class"], row["basis"], row["exit"]), ("flake", "rerun", 1))

    def test_terminal_machine_cause_beats_diagnostic_text(self):
        journal.record(self.data, dict(self.rec, attempt_class="infra"),
                       evidence=("command", None, ["AssertionError", self.type_error]))
        row, = self.read()
        self.assertEqual((row["class"], row["basis"]), ("machine", "observed"))

    def test_window_and_no_success_records(self):
        journal.record(self.data, dict(self.rec, exit=0))
        journal.record(self.data, dict(self.rec, dry=True))
        self.assertEqual(self.read(), [])
        with mock.patch.object(journal.time, "time", return_value=100):
            for i in range(21):
                journal.record(self.data, dict(self.rec, job="20261224000001-%04x" % i))
        with mock.patch.object(journal.time, "time", return_value=99 + 90 * 86400):
            self.assertEqual(len(self.read()), 20)
            self.assertEqual(len(self.read("--all")), 21)
        with mock.patch.object(journal.time, "time", return_value=100 + 90 * 86400):
            self.assertEqual(self.read("--all"), [])

    def test_storage_error_never_changes_verdict(self):
        (Path(self.data) / "failures.sqlite3").mkdir()
        with redirect_stderr(io.StringIO()) as errors:
            journal.record(self.data, self.rec)
        self.assertIn("could not store", errors.getvalue())
        self.assertEqual(self.rec["exit"], 1)
