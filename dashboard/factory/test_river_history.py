import json
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

import river

NOW = 2000000000.0
HOSTS = {"mini-1", "dev-box"}


def line_of(project, cmd, job):
    return "acme-api"


def job_row(k, finished_at, duration_s=60, host="mini-1", exit=0, **more):
    return dict({"job": k, "host": host, "finished_at": finished_at, "duration_s": duration_s, "exit": exit,
                 "cmd": "make test", "project": "acme-web", "task": "unit-" + k, "merge_batch": {}}, **more)


def start(run, t, host="dev-box", cmd="pytest -q"):
    return {"v": 1, "event": "start", "run": run, "t": t, "host": host, "cmd": cmd, "project": "acme-api", "job": "7"}


def end(run, t, wall_s=60, **more):
    return dict({"v": 1, "event": "end", "run": run, "t": t, "wall_s": wall_s}, **more)


class Files:
    def __init__(self, test):
        tmp = tempfile.TemporaryDirectory()
        test.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.jobs = (self.dir / "jobs.log", self.dir / "jobs.log.1")
        self.agent = (self.dir / "agent-runs.jsonl", self.dir / "agent-runs.jsonl.1")

    def write(self, path, rows):
        with open(path, "w") as f:
            for row in rows:
                f.write(json.dumps(row) + "\n")
        return self

    def history(self, before, span, now=NOW, hosts=HOSTS, **more):
        return river.history(before, span, now, self.jobs, self.agent, hosts, line_of, **more)


def keys(answer):
    return [r["k"] for r in answer["runs"]]


class LinesBackward(unittest.TestCase):
    def test_lines_come_newest_first_across_blocks_and_long_lines_are_skipped(self):
        files = Files(self)
        path = files.dir / "x.log"
        path.write_bytes(b"one\ntwo\n" + b"L" * 50 + b"\nthree\nfour")
        self.assertEqual(list(river.lines_backward(path, block=7, max_line=20)), [b"four", b"three", b"two", b"one"])
        self.assertEqual(list(river.lines_backward(path, block=64)), [b"four", b"three", b"L" * 50, b"two", b"one"])
        self.assertEqual(list(river.lines_backward(files.dir / "missing.log")), [])


class History(unittest.TestCase):
    def test_a_chunk_holds_the_runs_that_overlap_it(self):
        files = Files(self)
        files.write(files.jobs[0], [job_row("old", NOW - 9000), job_row("mid", NOW - 5000),
                                    job_row("edge", NOW - 3500, duration_s=200), job_row("new", NOW - 100, exit=1)])
        out = files.history(NOW - 3600, 3600)
        self.assertEqual((out["from_ts"], out["to_ts"]), (NOW - 7200, NOW - 3600))
        self.assertEqual(keys(out), ["mid", "edge"])
        latest = {r["k"]: r for r in files.history(NOW, 3600)["runs"]}
        self.assertEqual(set(latest), {"edge", "new"})
        fields = ("host", "lane", "station", "started_at", "finished_at", "status")
        self.assertEqual({k: latest["new"][k] for k in fields},
                         {"host": "mini-1", "lane": "work", "station": "work", "started_at": NOW - 160,
                          "finished_at": NOW - 100, "status": "fail"})
        self.assertEqual(latest["edge"]["status"], "ok")

    def test_the_lane_is_named_like_the_queue_names_it(self):
        files = Files(self)
        files.write(files.jobs[0], [job_row("hot", NOW - 10, hotfix=True), job_row("pre", NOW - 20, preland=True),
                                    job_row("bat", NOW - 30, merge_batch={"project": "acme-web", "id": "b1"}),
                                    job_row("rel", NOW - 40, named_lane="release"), job_row("plain", NOW - 50)])
        lanes = {r["k"]: r["lane"] for r in files.history(NOW, 3600)["runs"]}
        self.assertEqual(lanes, {"hot": "hotfix", "pre": "gate", "bat": "batch", "rel": "release", "plain": "work"})

    def test_the_window_never_reaches_past_24_hours(self):
        files = Files(self)
        files.write(files.jobs[1], [job_row("ancient", NOW - 90000), job_row("day", NOW - 86000)])
        files.write(files.jobs[0], [job_row("now", NOW - 10)])
        out = files.history(NOW - 80000, 14400)
        self.assertEqual((out["from_ts"], out["oldest_ts"], out["has_more"]), (NOW - 86400, NOW - 86400, False))
        self.assertEqual(keys(out), ["day"])
        gone = files.history(NOW - 86400, 3600)
        self.assertEqual((gone["runs"], gone["has_more"]), ([], False))

    def test_has_more_until_the_oldest_data(self):
        files = Files(self)
        files.write(files.jobs[0], [job_row("first", NOW - 18000), job_row("last", NOW - 10)])
        self.assertEqual(files.history(NOW, 3600)["oldest_ts"], NOW - 18000)
        self.assertTrue(files.history(NOW, 3600)["has_more"])
        self.assertTrue(files.history(NOW - 10800, 3600)["has_more"])
        last = files.history(NOW - 14400, 3600)
        self.assertEqual((keys(last), last["has_more"]), (["first"], False))

    def test_over_the_cap_the_newest_stay_and_the_next_chunk_goes_on(self):
        files = Files(self)
        files.write(files.jobs[0], [job_row("j%d" % i, NOW - 3000 + 100 * i) for i in range(10)])
        out = files.history(NOW, 3600, cap=4)
        self.assertEqual(keys(out), ["j6", "j7", "j8", "j9"])
        self.assertEqual((out["from_ts"], out["has_more"]), (NOW - 2400, True))
        rest = files.history(out["from_ts"], 3600)
        self.assertEqual(keys(rest), ["j0", "j1", "j2", "j3", "j4", "j5", "j6"])

    def test_a_run_logged_twice_or_in_both_files_shows_once(self):
        files = Files(self)
        files.write(files.jobs[1], [job_row("a", NOW - 200), job_row("b", NOW - 150)])
        files.write(files.jobs[0], [job_row("a", NOW - 100), job_row("b", NOW - 100)])
        self.assertEqual(keys(files.history(NOW, 3600)), ["a", "b"])

    def test_hosts_the_page_does_not_show_are_left_out(self):
        files = Files(self)
        files.write(files.jobs[0], [job_row("here", NOW - 10), job_row("away", NOW - 20, host="overflow-cloud")])
        files.write(files.agent[0], [start("r", NOW - 100, host="overflow-cloud"), end("r", NOW - 50)])
        self.assertEqual(keys(files.history(NOW, 3600)), ["here"])
        self.assertEqual(set(keys(files.history(NOW, 3600, hosts=HOSTS | {"overflow-cloud"}))),
                         {"here", "away", "agent:r"})

    def test_agent_runs_pair_their_start_and_end(self):
        files = Files(self)
        files.write(files.agent[1], [start("early", NOW - 4000)])
        files.write(files.agent[0], [start("done", NOW - 300), start("open", NOW - 200), end("done", NOW - 100),
                                     end("lost", NOW - 90), end("early", NOW - 3500)])
        runs = {r["k"]: r for r in files.history(NOW, 3600)["runs"]}
        self.assertEqual(set(runs), {"agent:done", "agent:early"})
        self.assertEqual(runs["agent:done"], {"k": "agent:done", "host": "dev-box", "line": "acme-api", "lane": "agent",
                                              "station": "work", "label": runs["agent:done"]["label"], "cmd": "pytest -q",
                                              "wall_s": 60, "started_at": NOW - 300, "finished_at": NOW - 100,
                                              "status": "ended"})
        self.assertEqual(runs["agent:early"]["started_at"], NOW - 4000)

    def test_an_agent_run_keeps_its_exit_signal_and_job_but_no_result(self):
        files = Files(self)
        files.write(files.agent[0], [dict(start("r", NOW - 300, cmd="KEY=hunter2 python3 -m pytest -q /srv/app/tests"),
                                          caller_task=42),
                                     end("r", NOW - 100, wall_s=200.5, exit=143, signal=15)])
        run = files.history(NOW, 3600)["runs"][0]
        self.assertEqual({k: run[k] for k in ("status", "exit", "signal", "wall_s", "caller_job", "cmd")},
                         {"status": "ended", "exit": 143, "signal": 15, "wall_s": 200.5, "caller_job": 42,
                          "cmd": "python3 -m pytest -q"})
        self.assertNotIn("hunter2", repr(run))

    def test_a_finished_job_shows_how_heavy_classed_its_end(self):
        files = Files(self)
        files.write(files.jobs[0], [
            job_row("passed", NOW - 600, attempt_class="success", attempt_reason="completed"),
            job_row("stopped", NOW - 500, exit=143, attempt_class="cancelled", attempt_reason="caller signal SIGTERM",
                    caller_signal="SIGTERM"),
            job_row("refused", NOW - 400, exit=98, attempt_class="infra", attempt_reason="storage_reservation_failed"),
            job_row("infra-code", NOW - 300, exit=98, attempt_class="command", attempt_reason="command failed"),
            job_row("red", NOW - 200, exit=1, attempt_class="command", attempt_reason="command failed"),
            job_row("old-log", NOW - 100, exit=1), job_row("old-pass", NOW - 50)])
        runs = {r["k"]: r for r in files.history(NOW, 3600)["runs"]}
        self.assertEqual({k: r["status"] for k, r in runs.items()},
                         {"passed": "ok", "stopped": "cancelled", "refused": "infra", "infra-code": "infra", "red": "fail",
                          "old-log": "fail", "old-pass": "ok"})
        self.assertEqual({k: runs["stopped"][k] for k in ("exit", "signal", "attempt_class", "attempt_reason")},
                         {"exit": 143, "signal": "SIGTERM", "attempt_class": "cancelled",
                          "attempt_reason": "caller signal SIGTERM"})
        self.assertEqual((runs["refused"]["exit"], runs["refused"]["attempt_reason"]), (98, "storage_reservation_failed"))

    def test_a_finished_job_keeps_its_queue_wait_usual_time_and_facts(self):
        files = Files(self)
        files.write(files.jobs[0], [
            job_row("waited", NOW - 100, duration_s=60, queued_s=132.46, job_id="43", pr=41,
                    cmd="TOKEN=hunter2 make test", attempt_reason="completed in /srv/checkouts/task-1/tree"),
            job_row("straight", NOW - 50, duration_s=10)])
        runs = {r["k"]: r for r in files.history(NOW, 3600, cmd_usual={"make test": (45.0, 12)})["runs"]}
        waited = runs["waited"]
        self.assertEqual((waited["started_at"], waited["queued_at"], waited["waited_s"]), (NOW - 160, NOW - 292, 132))
        self.assertEqual(runs["straight"]["queued_at"], runs["straight"]["started_at"])
        self.assertEqual({k: waited[k] for k in ("cmd", "exit", "caller_job", "duration_s", "attempt_reason")},
                         {"cmd": "make test", "exit": 0, "caller_job": "43", "duration_s": 60,
                          "attempt_reason": "completed in …"})
        self.assertEqual(runs["straight"]["usual_s"], 45)
        self.assertNotIn("hunter2", repr(waited))

    def test_missing_files_give_an_empty_answer(self):
        out = Files(self).history(NOW, 3600)
        self.assertEqual((out["runs"], out["has_more"], out["oldest_ts"]), ([], False, NOW))

    def test_the_reader_stops_at_the_start_of_the_window(self):
        files = Files(self)
        files.write(files.jobs[1], [job_row("r%d" % i, NOW - 90000 + i) for i in range(1000)])
        files.write(files.jobs[0], [job_row("r%d" % i, NOW - 60000 + i) for i in range(50000)]
                    + [job_row("hot%d" % i, NOW - 30 + i) for i in range(3)])
        read = []
        real = river.lines_backward

        def counted(path, *a, **kw):
            for line in real(path, *a, **kw):
                read.append(path)
                yield line

        with patch.object(river, "lines_backward", side_effect=counted):
            out = files.history(NOW, 3600)
        self.assertEqual(keys(out), ["hot0", "hot1", "hot2"])
        self.assertLessEqual(len(read), 4)
        self.assertNotIn(files.jobs[1], read)


class WarmStart(unittest.TestCase):
    def test_a_restarted_river_starts_with_the_last_hour(self):
        files = Files(self)
        files.write(files.jobs[0], [job_row("old", NOW - 5000), job_row("recent", NOW - 600)])
        files.write(files.agent[0], [start("r", NOW - 400), end("r", NOW - 300)])
        runs = river.Runs()
        self.assertEqual(runs.payload()["runs"], [])
        runs.warm(files.history(NOW - 3600, 7200)["runs"] + files.history(NOW, 3600)["runs"], NOW)
        out = {r["k"]: r for r in runs.payload()["runs"]}
        self.assertEqual(set(out), {"recent", "agent:r"})
        self.assertEqual((out["recent"]["status"], out["recent"]["finished_at"]), ("ok", NOW - 600))

    def test_a_known_run_keeps_its_row(self):
        runs = river.Runs()
        runs.update(NOW, [{"k": "a", "state": "running", "host": "mini-1", "ran_s": 5, "line": "acme-web",
                           "lane": "work", "station": "work", "label": "live"}], None, None)
        runs.warm([{"k": "a", "host": "mini-1", "line": "acme-web", "lane": "work", "station": "work",
                    "label": "old", "started_at": NOW - 90, "finished_at": NOW - 80, "status": "ok"}], NOW)
        self.assertEqual([(r["label"], r["status"]) for r in runs.payload()["runs"]], [("live", "running")])


class RiverEndpoint(unittest.TestCase):
    def setUp(self):
        import server

        self.server = server
        files = Files(self)
        now = time.time()
        files.write(files.jobs[0], [job_row("a", now - 100)])
        files.write(files.agent[0], [start("r", now - 400), end("r", now - 300)])
        hosts = [("mini-1", "Mini 1", None), ("dev-box", "Dev box", None)]
        patches = [patch.object(server, "HEAVY_LOG", str(files.jobs[0])),
                   patch.object(server.inplace, "PATH", files.agent[0]), patch.object(server, "HOSTS", hosts),
                   patch.object(server, "COORD_DB", None)]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        httpd = ThreadingHTTPServer(("127.0.0.1", 0), server.H)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)
        self.base = "http://127.0.0.1:%d/factory/river" % httpd.server_address[1]

    def get(self, query=""):
        try:
            with urllib.request.urlopen(self.base + query, timeout=5) as r:
                return r.status, r.headers["Content-Type"], json.loads(r.read())
        except urllib.error.HTTPError as e:
            with e:
                return e.code, e.headers["Content-Type"], json.loads(e.read())

    def test_the_answer_has_the_runs_of_the_last_hour(self):
        code, ctype, body = self.get()
        self.assertEqual((code, ctype), (200, "application/json"))
        self.assertEqual(set(body), {"runs", "from_ts", "to_ts", "oldest_ts", "has_more"})
        self.assertEqual(sorted(r["k"] for r in body["runs"]), ["a", "agent:r"])
        self.assertAlmostEqual(body["to_ts"] - body["from_ts"], 3600, delta=1)

    def test_the_span_is_clamped(self):
        before = time.time() - 60
        for span, want in (("10", 300), ("99999", 14400), ("1800", 1800)):
            code, _, body = self.get("?before=%f&span=%s" % (before, span))
            self.assertEqual(code, 200)
            self.assertAlmostEqual(body["to_ts"] - body["from_ts"], want, delta=0.01)

    def test_bad_queries_are_refused(self):
        for query in ("?before=abc", "?span=nan", "?span=-5", "?before=inf", "?before=%d" % (time.time() + 3600)):
            code, ctype, body = self.get(query)
            self.assertEqual((code, ctype), (400, "application/json"), query)
            self.assertIn("error", body)


if __name__ == "__main__":
    unittest.main()
