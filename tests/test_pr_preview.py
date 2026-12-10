"""heavy gate --pr-preview (router/pr_preview.py): the PR gate of HEAD, previewed on this machine.

Each test builds a real Git repository, runs the command in its own process through heavy's entry (heavy.cli) with
an empty folder as the passwd home, and reads what a user sees: the lines, the exit code and the files left behind.
"""
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ROUTER = os.path.join(ROOT, "router")
HEAVY = """import json, os, sys
home, trace = sys.argv[1], sys.argv[2]
def record(event, args):
    if event == "socket.connect" or event == "subprocess.Popen":
        with open(trace, "a") as stream:
            stream.write(json.dumps([event, [os.fsdecode(arg) for arg in args[1]] if event == "subprocess.Popen"
                                     else repr(args[1])]) + "\\n")
sys.addaudithook(record)
sys.path.insert(0, sys.argv[3])
import site_config
site_config.REAL_HOME = home
import heavy
heavy.INSTALLED_CONFIG = heavy.CONFIG = os.path.join(home, ".config", "compute", "routing.json")
heavy.CHECKOUT_CONFIG = os.path.join(home, "no-checkout", "routing.json")
sys.argv = ["heavy", *sys.argv[4:]]
sys.exit(heavy.cli())
"""


def check(name, shell, **keys):
    return {"id": name, "run": ["sh", "-c", shell], **keys}


class Preview(unittest.TestCase):
    def setUp(self):
        self.work = os.path.realpath(tempfile.mkdtemp(prefix="pr-preview-"))
        self.addCleanup(shutil.rmtree, self.work)
        self.repo, self.home, self.temp = (os.path.join(self.work, name) for name in ("repo", "home", "tmp"))
        for folder in (self.repo, self.home, self.temp):
            os.makedirs(folder)
        self.trace = os.path.join(self.work, "trace.jsonl")
        self.env = {**os.environ, "GIT_CEILING_DIRECTORIES": self.work, "TMPDIR": self.temp,
                    "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.invalid",
                    "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.invalid",
                    "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull}
        self.env.pop("COMPUTE_ROUTING_CONFIG", None)
        self.git("init", "-q", "-b", "main")

    def git(self, *args, cwd=None):
        return subprocess.run(["git", *args], cwd=cwd or self.repo, env=self.env, check=True, capture_output=True,
                              text=True).stdout.strip()

    def write(self, rel, text):
        path = os.path.join(self.repo, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as stream:
            stream.write(text)

    def project(self, *checks):
        self.write(".ci/factory.json", json.dumps({"version": 2, "project": "toy", "type": "direct",
                                                   "gate": {"checks": list(checks)}}))

    def commit(self, message="change"):
        self.git("add", "-A")
        self.git("commit", "-qm", message)
        return self.git("rev-parse", "HEAD")

    def command(self, *argv):
        return [sys.executable, "-c", HEAVY, self.home, self.trace, ROUTER, *argv]

    def preview(self, *argv, code=0):
        run = subprocess.run(self.command("gate", "--pr-preview", *argv), cwd=self.repo, env=self.env,
                             capture_output=True, text=True, timeout=120)
        self.assertEqual(run.returncode, code, run.stdout + run.stderr)
        self.assertEqual(run.stderr, "")
        self.assertNotIn("gate passed", run.stdout)
        self.assertEqual(os.listdir(self.temp), [], "the clean copy is removed")
        return run.stdout.splitlines()

    def mark(self, name):
        return "touch %s" % os.path.join(self.work, name)

    def made(self, name):
        return os.path.exists(os.path.join(self.work, name))


class OneBranch(Preview):
    def test_head_is_base_runs_every_check_on_a_clean_copy_and_prints_the_status_it_would_post(self):
        self.write("Makefile", "test:\n\t@echo toy tests ok\n")
        self.project({"id": "test", "run": ["make", "test"]}, check("lint", "true", when={"changed": ["src/**"]}))
        head = self.commit()
        lines = self.preview()
        self.assertTrue(lines[0].startswith("PR gate preview: "), lines[0])
        self.assertTrue(lines[0].endswith("nothing is posted"), lines[0])
        self.assertIn("into main", lines[0])
        self.assertTrue(lines[1].startswith("HEAD is main (%s): no pull request diff, so every check runs" % head[:12]))
        self.assertEqual(lines[2], "gate: 2 checks of .ci/factory.json at main, as the PR gate reads it")
        self.assertEqual(lines[3:5], ["[1/2] test: make test", "toy tests ok"])
        self.assertRegex(lines[-3], r"^gate green: 2 checks passed in \d+\.\d s$")
        self.assertEqual(lines[-2], 'would post: ci-cd/gate success on %s: "main: test pass, lint pass"' % head[:12])
        self.assertTrue(lines[-1].startswith("next: the PR gate itself runs on a host added over SSH"), lines[-1])
        for words in ("GitHub repository", "`gh`", "`heavy host add`", "`heavy project add`"):
            self.assertIn(words, lines[-1])
        self.assertFalse([line for line in lines if line.startswith("uncommitted")])

    def test_a_failed_check_runs_once_more_and_a_second_failure_makes_the_gate_red(self):
        self.project(check("unit", "echo unit output; exit 3"), check("lint", "true"))
        head = self.commit()
        lines = self.preview(code=1)
        self.assertEqual(lines.count("unit output"), 2)
        self.assertEqual(len([line for line in lines if line.startswith("[1/2] unit: FAILED (exit 3)")]), 2)
        self.assertIn("[1/2] unit: once more, as the PR gate runs a failed check", lines)
        self.assertRegex(lines[-2], r"^gate red: 1 of 2 checks failed in \d+\.\d s: unit$")
        self.assertEqual(lines[-1], 'would post: ci-cd/gate failure on %s: "main: unit fail (log <log file>), '
                                    'lint pass"' % head[:12])

    def test_a_check_that_passes_on_its_second_run_is_green_on_retry(self):
        count = os.path.join(self.work, "count")
        self.project(check("flaky", 'test -f %s || { touch %s; exit 1; }' % (count, count)))
        self.commit()
        lines = self.preview()
        self.assertIn("[1/1] flaky: once more, as the PR gate runs a failed check", lines)
        self.assertRegex(lines[-3], r"^gate green: 1 check passed ")
        self.assertTrue(lines[-2].endswith('"main: flaky pass on retry"'), lines[-2])

    def test_uncommitted_changes_get_one_line_and_stay_out_of_the_clean_copy(self):
        self.write("a.txt", "committed\n")
        self.project(check("unit", "grep -qx committed a.txt && test ! -e new.txt"))
        self.commit()
        self.write("a.txt", "edited\n")
        self.write("new.txt", "new\n")
        lines = self.preview()
        self.assertEqual(lines[1], "uncommitted changes are left out: a pull request has only commits "
                                   "(`git status` lists them)")
        self.assertRegex(lines[-3], r"^gate green: ")

    def test_after_project_add_with_nothing_committed_the_work_tree_file_runs_and_says_nothing_would_post(self):
        self.write("Makefile", "test:\n\t@echo toy tests ok\n")
        self.commit()
        subprocess.run(self.command("project", "add", "--", "make", "test"), cwd=self.repo, env=self.env, check=True,
                       capture_output=True)
        lines = self.preview()
        self.assertIn("uncommitted changes are left out", lines[1])
        self.assertEqual(lines[3], "gate: 1 check of .ci/factory.json in your work tree; it is not committed, and the "
                                   "PR gate reads only commits")
        self.assertIn("toy tests ok", lines)
        self.assertRegex(lines[-4], r"^gate green: 1 check passed")
        self.assertEqual(lines[-3:-1], ["would post: nothing yet: the PR gate reads .ci/factory.json from main, and "
                                        "main has none",
                                        'once it is on main, this result would post: ci-cd/gate success on the new '
                                        'tip of main: "main: test pass"'])
        self.assertNotIn("bootstrap", "\n".join(lines))

    def test_a_timeout_then_a_pass_posts_pass_as_the_pr_gate_does(self):
        mark = os.path.join(self.work, "timed-out")
        self.project(check("slow", "test -f %s || { touch %s; sleep 30; }" % (mark, mark)))
        self.commit()
        lines = self.preview("--limit", "1")
        self.assertIn("[1/1] slow: once more, as the PR gate runs a check again after its first timeout", lines)
        self.assertTrue(lines[-2].endswith('"main: slow pass"'), lines[-2])

    def test_a_failure_then_a_timeout_gets_a_third_run_as_in_the_pr_gate(self):
        runs = os.path.join(self.work, "runs")
        self.project(check("odd", 'echo x >> %s; case $(wc -l < %s) in *1) exit 1;; *2) sleep 30;; esac'
                     % (runs, runs)))
        self.commit()
        lines = self.preview("--limit", "1")
        self.assertEqual([line for line in lines if "once more" in line],
                         ["[1/1] odd: once more, as the PR gate runs a failed check",
                          "[1/1] odd: once more, as the PR gate runs a check again after its first timeout"])
        with open(runs, encoding="utf-8") as stream:
            self.assertEqual(len(stream.readlines()), 3)
        self.assertTrue(lines[-2].endswith('"main: odd pass on retry"'), lines[-2])

    def test_a_check_that_needs_another_os_is_named_and_left_out_not_failed(self):
        other = "linux" if sys.platform == "darwin" else "darwin"
        self.project(check("unit", "true"), check("mac", self.mark("mac-ran"), needs=[other]))
        head = self.commit()
        lines = self.preview()
        self.assertIn("not run here: mac needs %s, and this machine runs %s; the PR gate runs it on a %s host, so the "
                      "status below leaves it out" % (other, sys.platform, other), lines)
        self.assertFalse(self.made("mac-ran"))
        self.assertEqual(lines[-2], 'would post: ci-cd/gate success on %s: "main: unit pass"' % head[:12])

    def test_a_folder_that_a_check_leaves_read_only_is_removed_with_the_clean_copy(self):
        self.project(check("unit", "mkdir -p ro/sub && touch ro/sub/f && chmod 0 ro/sub && chmod 555 ro"))
        self.commit()
        self.assertRegex(self.preview()[-3], r"^gate green: ")

    def test_the_preview_leaves_the_index_of_the_repository_as_it_was(self):
        self.write("a.txt", "a\n")
        self.project(check("unit", "true"))
        self.commit()
        later = time.time() + 5
        os.utime(os.path.join(self.repo, "a.txt"), (later, later))
        index = os.path.join(self.repo, ".git", "index")
        with open(index, "rb") as stream:
            before = stream.read()
        self.preview()
        with open(index, "rb") as stream:
            self.assertEqual(stream.read(), before)

    def test_a_folder_that_is_not_there_ends_in_one_line_and_exit_2(self):
        lines = self.preview("--tree", os.path.join(self.work, "nonexistent"), code=2)
        self.assertEqual(lines, ["heavy gate --pr-preview: no check ran: cannot run git in %s: No such file or "
                                 "directory" % os.path.join(self.work, "nonexistent")])

    def test_safe_bare_repository_explicit_in_the_git_config_still_previews(self):
        config = os.path.join(self.work, "gitconfig")
        with open(config, "w", encoding="utf-8") as stream:
            stream.write("[safe]\n\tbareRepository = explicit\n")
        self.env["GIT_CONFIG_GLOBAL"] = config
        self.project(check("unit", "true"))
        self.commit()
        self.assertRegex(self.preview()[-3], r"^gate green: 1 check passed")
        self.git("checkout", "-q", "-b", "topic")
        self.write("b.txt", "b\n")
        self.commit()
        self.assertRegex(self.preview()[-3], r"^gate green: 1 check passed")

    def test_ctrl_c_stops_the_check_and_removes_the_clean_copy(self):
        self.project(check("slow", "%s; sleep 30" % self.mark("started")))
        self.commit()
        child = subprocess.Popen(self.command("gate", "--pr-preview"), cwd=self.repo, env=self.env,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        deadline = time.monotonic() + 60
        while not self.made("started") and time.monotonic() < deadline:
            time.sleep(0.1)
        self.assertEqual(len(os.listdir(self.temp)), 1)
        child.send_signal(signal.SIGINT)
        child.communicate(timeout=30)
        self.assertEqual(child.returncode, 128 + signal.SIGINT)
        self.assertEqual(os.listdir(self.temp), [])

    def test_no_network_no_gh_and_no_ssh_only_git_tar_and_the_checks(self):
        self.project(check("unit", "true"))
        self.commit()
        self.preview()
        with open(self.trace, encoding="utf-8") as stream:
            events = [json.loads(line) for line in stream]
        self.assertEqual([event for event, _ in events if event == "socket.connect"], [])
        programs = {os.path.basename(argv[0]) for event, argv in events}
        self.assertLessEqual(programs, {"git", "tar", "sh"})
        verbs = set()
        for _, argv in events:
            args = argv[1:]
            while argv[0] == "git" and args[0] in ("-C", "--git-dir"):
                args = args[2:]
            verbs.add(args[0] if argv[0] == "git" else None)
        self.assertFalse(verbs & {"fetch", "push", "pull", "clone", "ls-remote", "remote"}, verbs)

    def test_with_no_commit_or_an_unknown_base_no_check_runs(self):
        self.assertIn("has no Git commit", self.preview(code=2)[0])
        self.project(check("unit", self.mark("ran")))
        self.commit()
        lines = self.preview("--base", "no-such-branch", code=2)
        self.assertIn("no commit no-such-branch", lines[0])
        self.assertFalse(self.made("ran"))

    def test_a_nul_byte_in_a_check_runs_no_check_and_one_line_names_the_check(self):
        for bad in ({"run": ["touch", "ran\0"]}, {"run": ["touch", "ran"], "env": {"A": "x\0"}}):
            with self.subTest(bad=bad):
                self.project(check("first", self.mark("first-ran")), {"id": "unit", **bad})
                self.commit()
                self.assertEqual(self.preview(code=2)[-1], "heavy gate --pr-preview: no check ran: check unit of "
                                 ".ci/factory.json at main holds a NUL byte, which no command can take")
                self.assertFalse(self.made("first-ran"))

    def test_a_limit_that_is_not_a_whole_number_above_zero_stops_before_the_preview(self):
        self.project(check("unit", self.mark("ran")))
        self.commit()
        for limit in ("x", "0", "1.5"):
            with self.subTest(limit=limit):
                run = subprocess.run(self.command("gate", "--pr-preview", "--limit", limit), cwd=self.repo,
                                     env=self.env, capture_output=True, text=True)
                self.assertEqual((run.returncode, run.stdout, run.stderr), (2, "", "heavy gate: --limit needs a whole "
                                 "number of seconds above 0, not %r\n" % limit))
        self.assertRegex(self.preview("--limit", " 7 ")[-3], r"^gate green: 1 check passed")
        self.assertTrue(self.made("ran"))

    def test_help_and_the_short_help_of_a_machine_with_no_config_name_it_and_heavy_install(self):
        run = subprocess.run(self.command("gate", "--pr-preview", "--help"), env=self.env, capture_output=True,
                             text=True)
        self.assertIn("usage: heavy gate --pr-preview [--base REF] [--tree DIR] [--limit SECONDS]", run.stdout)
        out = subprocess.run(self.command("gate", "--help"), env=self.env, capture_output=True, text=True).stdout
        self.assertRegex(out, r"(?m)^ +heavy gate --pr-preview \[--base REF\]  ")
        out = subprocess.run(self.command("help", "all"), env=self.env, capture_output=True, text=True).stdout
        self.assertRegex(out, r"(?m)^ +heavy gate --pr-preview \[--base REF\]  ")
        self.assertRegex(out, r"(?m)^ +heavy install \[--force\] \[--no-profile\]  ")
        out = subprocess.run(self.command(), env=self.env, capture_output=True, text=True).stdout
        self.assertRegex(out, r"(?m)^  heavy gate --pr-preview  +preview the PR gate")
        self.assertRegex(out, r"(?m)^  heavy install  +link heavy into ~/.local/bin")

    def test_a_base_that_no_branch_names_is_said_in_the_first_line_and_a_detached_head_takes_its_branch(self):
        self.project(check("unit", "true"))
        first = self.commit()
        self.write("b.txt", "b\n")
        self.commit()
        lines = self.preview("--base", first)
        self.assertTrue(lines[0].endswith("no branch is at %s, so %s stands in for the base branch's name"
                                          % (first[:12], first)), lines[0])
        self.git("branch", "-m", "main", "trunk")
        self.git("checkout", "-q", "--detach")
        lines = self.preview()
        self.assertTrue(lines[0].startswith("PR gate preview: a pull request of HEAD into trunk, "), lines[0])
        self.assertTrue(lines[-2].endswith('"trunk: unit pass"'), lines[-2])


class States(Preview):
    """What the PR gate posts depends on the file at the base; the preview runs the checks in each state and says."""

    def branch(self, at_base, in_head):
        self.write("Makefile", "test:\n\t@echo toy tests ok\n")
        if at_base is not None:
            self.write(".ci/factory.json", json.dumps(at_base))
        self.commit("base")
        self.git("checkout", "-q", "-b", "feature")
        if in_head is None:
            self.project({"id": "test", "run": ["make", "test"]})
        else:
            self.write(".ci/factory.json", json.dumps(in_head))
        return self.commit("feature")

    def test_with_no_file_at_the_base_the_pr_gate_posts_nothing_and_the_preview_says_so(self):
        head = self.branch(None, None)
        lines = self.preview()
        self.assertIn("gate: 1 check of .ci/factory.json in HEAD", lines)
        self.assertIn("toy tests ok", lines)
        self.assertEqual(lines[-3:-1], ["would post: nothing yet: the PR gate reads .ci/factory.json from main, and "
                                        "main has none",
                                        'once it is on main, this result would post: ci-cd/gate success on %s: '
                                        '"PR N: test pass"' % head[:12]])
        self.assertNotIn("bootstrap", "\n".join(lines))

    def test_with_a_refused_file_at_the_base_the_pr_gate_posts_nothing_and_the_preview_says_why(self):
        head = self.branch({"version": 2, "project": "toy", "type": "direct", "gate": {"checks": []}}, None)
        lines = self.preview()
        self.assertTrue(lines[-3].startswith("would post: nothing yet: the PR gate reads .ci/factory.json from "
                                             "main, and refuses the one there (E-"), lines[-3])
        self.assertEqual(lines[-2], 'once it is on main, this result would post: ci-cd/gate success on %s: '
                                    '"PR N: test pass"' % head[:12])
        self.assertNotIn("bootstrap", "\n".join(lines))

    def test_with_version_1_at_the_base_the_version_2_file_in_head_gates_itself_as_a_bootstrap(self):
        head = self.branch({"version": 1}, None)
        lines = self.preview()
        self.assertIn("gate: 1 check of .ci/factory.json in HEAD, as the PR gate reads the pull request that brings "
                      "version 2", lines)
        self.assertEqual(lines[-2], 'would post: ci-cd/gate success on %s: "PR N (bootstrap: base has version 1): '
                                    'test pass"' % head[:12])

    def test_with_version_1_at_the_base_and_no_valid_file_in_head_the_pr_gate_posts_a_failure(self):
        head = self.branch({"version": 1}, {"version": 1, "changed": True})
        lines = self.preview(code=2)
        self.assertEqual(lines[-1], 'would post: ci-cd/gate failure on %s: "project config is version 1: rebase on '
                                    'main", as HEAD brings no valid version 2 file' % head[:12])
        self.assertNotIn("toy tests ok", lines)

class TwoBranches(Preview):
    def setUp(self):
        super().setUp()
        self.write("a.txt", "base\n")
        self.project(check("unit", "%s; test -f on-main.txt" % self.mark("unit-ran")),
                     check("docs", self.mark("docs-ran"), when={"changed": ["docs/**"]}),
                     check("web", "%s; test -f web/app.js" % self.mark("web-ran"), when={"changed": ["web/**"]}))
        self.commit("base")
        self.git("checkout", "-q", "-b", "feature")
        self.write("web/app.js", "app\n")
        self.feature = self.commit("feature")
        self.git("checkout", "-q", "main")
        self.write("on-main.txt", "later\n")
        self.base = self.commit("main moves on")
        self.git("checkout", "-q", "feature")

    def test_the_merge_diff_selects_a_subset_with_a_reason_per_check_and_the_checks_see_the_merge(self):
        lines = self.preview()
        self.assertIn("merge: HEAD (%s) into main (%s) in a clean copy: no conflict"
                      % (self.feature[:12], self.base[:12]), lines)
        self.assertIn("diff of the merge: 1 file; the PR gate's selection runs 2 of 3 checks", lines)
        self.assertIn("run unit: its `when` is always", lines)
        self.assertIn("skip docs: no file of the diff matches its `when`", lines)
        self.assertIn("run web: web/app.js matches its `when`", lines)
        self.assertTrue(self.made("unit-ran") and self.made("web-ran"))
        self.assertFalse(self.made("docs-ran"))
        self.assertEqual(lines[-2], 'would post: ci-cd/gate success on %s: "PR N: unit pass, web pass. Skipped docs '
                                    '(not run for this diff)"' % self.feature[:12])

    def test_a_merge_conflict_is_the_verdict_and_no_check_runs(self):
        self.write("a.txt", "feature\n")
        head = self.commit("feature edits a")
        self.git("checkout", "-q", "main")
        self.write("a.txt", "main\n")
        self.commit("main edits a")
        self.git("checkout", "-q", "feature")
        lines = self.preview(code=1)
        self.assertIn("merge: HEAD (%s) into main (" % head[:12], lines[1])
        self.assertTrue(lines[1].endswith(": merge conflict in a.txt"), lines[1])
        self.assertEqual(lines[2:], ["gate red: merge conflict with main",
                                     'would post: ci-cd/gate failure on %s: "merge conflict with main; update the PR"'
                                     % head[:12]])
        self.assertFalse(self.made("unit-ran"))

    def test_the_default_base_of_a_clone_is_origin_head_named_as_its_branch(self):
        clone = os.path.join(self.work, "clone")
        self.git("checkout", "-q", "main")
        self.git("clone", "-q", self.repo, clone)
        self.repo = clone
        self.git("checkout", "-q", "-b", "topic")
        self.write("docs/guide.md", "guide\n")
        self.commit("docs")
        lines = self.preview()
        self.assertIn("into main", lines[0])
        self.assertIn("run docs: docs/guide.md matches its `when`", lines)
        self.assertIn("skip web: no file of the diff matches its `when`", lines)

    def test_a_file_name_that_is_not_utf_8_in_the_merge_diff_ends_in_one_line_and_exit_2(self):
        blob = self.git("hash-object", "-w", "--stdin", "--path", "web/x.js")
        self.git("update-index", "--add", "--cacheinfo", "100644,%s,%s" % (blob, os.fsdecode(b"web/\xff.js")))
        self.git("commit", "-qm", "odd name")
        lines = self.preview(code=2)
        self.assertTrue(lines[-1].startswith("heavy gate --pr-preview: no check ran: "), lines[-1])
        self.assertTrue(lines[-1].endswith("not UTF-8, which the preview cannot match")
                        or "cannot copy the merge" in lines[-1], lines[-1])
        self.assertFalse(self.made("unit-ran"))

    def test_a_blobless_clone_that_lacks_a_file_of_the_merge_ends_in_one_line_and_exit_2(self):
        self.git("config", "uploadpack.allowFilter", "true")
        clone = os.path.join(self.work, "clone")
        self.git("clone", "-q", "--filter=blob:none", "file://" + self.repo, clone)
        self.repo = clone
        lines = self.preview("--base", "origin/main", code=2)
        self.assertTrue(lines[-1].startswith("heavy gate --pr-preview: no check ran: cannot copy the merge out of "
                                             "Git: "), lines[-1])
        self.assertFalse(self.made("unit-ran"))


if __name__ == "__main__":
    unittest.main()
