"""heavy gate --pr-preview: what the PR gate would do with a pull request of HEAD, previewed on this machine.

usage: heavy gate --pr-preview [--base REF] [--tree DIR] [--limit SECONDS]

  --base REF        the branch the pull request goes into (default: origin/HEAD, else main, else master, else the
                    current branch)
  --tree DIR        the repository (default: the Git top level of the current folder)
  --limit SECONDS   stop a check that runs longer (default 3600, the shortest limit of the PR gate)

The pull request is the commit HEAD. As the PR gate does, this merges HEAD into the base in a clean copy (the files
of the merge only: no uncommitted change, no ignored file such as node_modules), reads gate.checks of
.ci/factory.json at the base (else in HEAD, for the pull request that adds it, else in your work tree), selects the
checks whose `when` matches the diff of the merge with the PR gate's own code (every check when HEAD is the base),
runs a failed check once more, and prints the ci-cd/gate status it would post. The checks run here, directly as your
user, one after the other. Nothing is posted: no GitHub, no token, no SSH host, and no network call of its own. The
clean copy is removed at the end, also after Ctrl-C.

The PR gate does more, and this preview does none of it: it runs the tests step (gate.tests), places each check on a
host with Heavy, gives each check the tips of the other served branches, and reuses verdicts.

exit codes: 0 gate green, 1 gate red or a merge conflict, 2 no check ran (no commit, an unknown base, or no or a
refused .ci/factory.json)
"""
import os
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile

import local_gate
from local_gate import CONFIG, Step, count, say

sys.path.insert(0, local_gate.GH_TOOLS)
import gate_project
import gate_state
from engine import globs
from engine.tree import FolderTree, GitTree, TreeError

CONTEXT = "ci-cd/gate"
LOG = "<log file>"
BOOTSTRAP = " (bootstrap: base has version 1)"


def git(root, *args):
    return subprocess.run(["git", *args], cwd=root, capture_output=True, text=True)


def commit(root, ref):
    run = git(root, "rev-parse", "--verify", "-q", ref + "^{commit}")
    return run.stdout.strip() if run.returncode == 0 else None


def default_base(root):
    for ref in ("origin/HEAD", "main", "master"):
        if commit(root, ref):
            return ref
    return git(root, "symbolic-ref", "--short", "-q", "HEAD").stdout.strip() or "HEAD"


def branch_of(root, ref):
    """The branch name of a ref, as the PR gate names a base branch in a status: origin/main and main are main."""
    name = git(root, "rev-parse", "--abbrev-ref", ref).stdout.strip() or ref
    return name.split("/", 1)[1] if name.startswith("origin/") else name


def load(tree, folder, branch):
    side, problem = gate_project.side_of(tree, None, branch)
    if problem and problem["code"] == "E-PROJECT":
        side, problem = gate_project.side_of(tree, folder, branch)
    return side, problem


def gate_side(gitdir, root, copy, head, base, branch):
    """(side, where its file is, label suffix, problem): the file at the base, as the PR gate reads it; else the one
    in HEAD, as the PR gate reads the pull request that brings the first file; else the one in the work tree."""
    folder, refused = os.path.basename(root), None
    tried = ((base, ("at " + branch, ", as the PR gate reads it"), ""),
             (head, ("in HEAD", ", as the PR gate reads the pull request that adds it"), BOOTSTRAP))
    for at, where, suffix in tried[:1 if head == base else 2]:
        try:
            side, problem = load(GitTree(gitdir, at), folder, branch)
        except TreeError as error:
            side, problem = None, gate_project.config.problem("E-TREE", "/", str(error))
        if problem is None:
            return side, where, suffix, None
        if problem["code"] != "E-MISSING":
            refused = refused or (where, problem)
    if refused:
        return None, refused[0], "", refused[1]
    where = ("in your work tree", "; it is not committed, and the PR gate reads only commits")
    if not os.path.isfile(os.path.join(root, CONFIG)):
        return None, where, "", gate_project.config.problem("E-MISSING", "/", "%s is not in %s" % (CONFIG, root))
    os.makedirs(os.path.join(copy, ".ci"), exist_ok=True)
    shutil.copyfile(os.path.join(root, CONFIG), os.path.join(copy, CONFIG))
    side, problem = load(FolderTree(copy), folder, branch)
    return side, where, BOOTSTRAP, problem


def reason(check, paths):
    """Why the PR gate's selection runs a check for these paths, or None when it skips it."""
    if check["when"] == "always":
        return "its `when` is always"
    match = globs.matcher(check["when"]["changed"])
    hit = next((path for path in paths if match(path) or match(path + "/")), None)
    return hit and "%s matches its `when`" % hit


def verdict(result, limit):
    if result.timed_out:
        return {"verdict": "timeout", "reason": "timeout after %d s on this machine" % limit, "log": LOG}
    return {"verdict": "fail" if result.code else "pass", "log": LOG}


def select(gitdir, side, base, tree):
    """The check ids that the PR gate's selection runs for the diff of the merge (None: every check), each with its
    reason on a line."""
    checks = side.cfg["gate"]["checks"]
    changed = git(gitdir, "diff-tree", "--name-only", "--no-renames", "-r", "-z", base + "^{tree}", tree)
    paths = changed.stdout.split("\0")[:-1] if changed.returncode == 0 and changed.stdout.endswith("\0") else None
    chosen, tests = gate_project.selected(side, paths)
    if paths is None:
        say("diff of the merge: unknown, so every check runs, as in the PR gate")
    else:
        reasons = {check["id"]: reason(check, paths) for check in checks}
        say("diff of the merge: %d file%s; the PR gate's selection runs %d of %s" % (
            len(paths), "" if len(paths) == 1 else "s", len(chosen or checks), count(len(checks))))
        if not any(reasons.values()):
            say("no check's `when` matches the diff, so every check runs, as in the PR gate")
        for check in checks:
            say("%s %s: %s" % ("run" if chosen is None or check["id"] in chosen else "skip", check["id"],
                               reasons[check["id"]] or "no file of the diff matches its `when`"))
    if tests:
        say("not run here: the tests step (gate.tests), which picks its test files from the diff")
    return chosen


def preview(root, work, head, base, branch, limit):
    gitdir, copy = os.path.join(work, "git"), os.path.join(work, "copy")
    git(work, "init", "-q", "--bare", gitdir)
    objects = git(root, "rev-parse", "--path-format=absolute", "--git-path", "objects").stdout.strip()
    with open(os.path.join(gitdir, "objects", "info", "alternates"), "w", encoding="utf-8") as stream:
        stream.write(objects + "\n")
    short = "HEAD (%s) into %s (%s)" % (head[:12], branch, base[:12])
    if head == base:
        say("HEAD is %s (%s): no pull request diff, so every check runs on a clean copy of it, as the PR gate does "
            "for a branch tip" % (branch, head[:12]))
        tree = git(gitdir, "rev-parse", base + "^{tree}").stdout.strip()
    else:
        merged = git(gitdir, "merge-tree", "--write-tree", "--name-only", base, head)
        if merged.returncode == 1:
            files = merged.stdout.split("\n\n", 1)[0].splitlines()[1:]
            say("merge: %s: merge conflict in %s" % (short, ", ".join(dict.fromkeys(files))))
            say("gate red: merge conflict with %s" % branch)
            say('would post: %s failure on %s: "merge conflict with %s; update the PR"' % (CONTEXT, head[:12], branch))
            return 1
        if merged.returncode != 0:
            say("heavy gate --pr-preview: no check ran: git merge-tree failed: %s" % merged.stderr.strip())
            return 2
        tree = merged.stdout.split()[0]
        say("merge: %s in a clean copy: no conflict" % short)
    os.makedirs(copy)
    archive = subprocess.Popen(["git", "--git-dir", gitdir, "archive", tree], stdout=subprocess.PIPE)
    subprocess.run(["tar", "-x", "-C", copy], stdin=archive.stdout, check=True)
    archive.stdout.close()
    archive.wait()
    side, where, suffix, problem = gate_side(gitdir, root, copy, head, base, branch)
    if problem and problem["code"] == "E-MISSING":
        say("heavy gate --pr-preview: no check ran: no %s at %s, in HEAD or in %s" % (CONFIG, branch, root))
        say("next: `heavy project add -- <your test command>` writes a starter file")
        return 2
    if problem:
        say("heavy gate --pr-preview: no check ran: the PR gate refuses %s %s" % (CONFIG, where[0]))
        say("%s %s: %s" % (problem["code"], problem["at"], problem["message"]))
        return 2
    checks = side.cfg["gate"]["checks"]
    say("gate: %s of %s %s%s" % (count(len(checks)), CONFIG, *where))
    chosen, label = (None, branch) if head == base else (select(gitdir, side, base, tree), "PR N" + suffix)
    steps = [Step(check["id"], side.suites[check["id"]].argv, check["seconds"], side.suites[check["id"]].env)
             for check in checks if chosen is None or check["id"] in chosen]
    for step in steps:
        if "\0" in "".join((*step.argv, *step.env, *step.env.values())):
            say("heavy gate --pr-preview: no check ran: check %s of %s %s holds a NUL byte, which no command can take"
                % (step.id, CONFIG, where[0]))
            return 2
    results, took = {}, 0.0
    for index, step in enumerate(steps, 1):
        line = "[%d/%d] %s:" % (index, len(steps), step.id)
        say("%s %s" % (line, shlex.join(step.argv)))
        result = local_gate.run(step, copy, limit)
        took += result.seconds
        say("%s %s" % (line, result.line()))
        row = verdict(result, limit)
        if row["verdict"] != "pass":
            say("%s once more, as the PR gate runs a failed check" % line)
            result = local_gate.run(step, copy, limit)
            took += result.seconds
            say("%s %s" % (line, result.line()))
            row = dict(verdict(result, limit), failed_first=[LOG])
        results[step.id] = row
    state = gate_state.commit_state(gate_state.worst_verdict(results.values()))
    detail = gate_state.status_detail(label, results, side.suites.keys())[:gate_state.STATUS_LIMIT]
    failed = [name for name, row in results.items() if row["verdict"] != "pass"]
    if failed:
        say("gate red: %d of %s failed in %.1f s: %s" % (len(failed), count(len(results)), took, ", ".join(failed)))
    else:
        say("gate green: %s passed in %.1f s" % (count(len(results)), took))
    say('would post: %s %s on %s: "%s"' % (CONTEXT, state, head[:12], detail))
    if failed:
        return 1
    say("next: the PR gate itself runs on a host added over SSH and needs a GitHub repository and `gh`: "
        "`heavy host add`, then `heavy project add` in this checkout")
    return 0


def main(args):
    if args.help:
        print(__doc__.strip())
        return 0
    root = os.path.abspath(args.tree) if args.tree else local_gate.top(os.getcwd())
    head = commit(root, "HEAD")
    if head is None:
        say("heavy gate --pr-preview: %s has no Git commit, so there is no pull request to preview" % root)
        return 2
    name = args.base or default_base(root)
    base = commit(root, name)
    if base is None:
        say("heavy gate --pr-preview: no commit %s in %s (--base names the branch the pull request goes into)"
            % (name, root))
        return 2
    branch = branch_of(root, name)
    say("PR gate preview: a pull request of HEAD into %s, checked on this machine with no GitHub and no SSH host; "
        "nothing is posted" % branch)
    if git(root, "status", "--porcelain").stdout.strip():
        say("uncommitted changes are left out: a pull request has only commits (`git status` lists them)")
    for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(number, lambda number, frame: sys.exit(128 + number))
    work = tempfile.mkdtemp(prefix="heavy-pr-preview-")
    try:
        return preview(root, work, head, base, branch, args.limit)
    finally:
        shutil.rmtree(work, ignore_errors=True)
