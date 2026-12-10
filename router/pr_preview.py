"""heavy gate --pr-preview: what the PR gate would do with a pull request of HEAD, previewed on this machine.

usage: heavy gate --pr-preview [--base REF] [--tree DIR] [--limit SECONDS]

  --base REF        the branch the pull request goes into (default: origin/HEAD, else main, else master, else the
                    current branch)
  --tree DIR        the repository (default: the Git top level of the current folder)
  --limit SECONDS   stop a check that runs longer (default 3600, the shortest limit of the PR gate)

The pull request is the commit HEAD. As the PR gate does, this merges HEAD into the base in a clean copy (the files
of the merge only: no uncommitted change, no ignored file such as node_modules), reads gate.checks of
.ci/factory.json, selects the checks whose `when` matches the diff of the merge with the PR gate's own code (every
check when HEAD is the base), runs a check again after its first failure and after its first timeout (3 runs at
most, as in the PR gate), and prints the ci-cd/gate status it would post. The checks run here, directly as your
user, one after the other. Nothing is posted: no GitHub, no token, no SSH host, and no network call of its own. The
clean copy is removed at the end, also after Ctrl-C, or one line names it if it cannot be.

The PR gate reads the file at the base. With a version 1 file there, the pull request that brings version 2 gates
itself by its own file, under the label "bootstrap". With no file at the base, or one that it refuses, the PR gate
posts nothing for the pull request: the preview still runs the file in HEAD, else the one in your work tree, says
that nothing would post, and prints the status that this result would post once the file is on the base. A check
whose `needs` names another operating system does not run here: one line names it, and the PR gate runs it on a
host of that system. The status names the base by its branch, also for --base COMMIT or a detached HEAD at a
branch's tip; at a commit with no branch, the first line says which name stands in for it.

The PR gate does more, and this preview does none of it: it runs the tests step (gate.tests), places each check on a
host with Heavy, gives each check the tips of the other served branches, and reuses verdicts.

exit codes: 0 gate green, 1 gate red or a merge conflict, 2 no check ran (no commit, an unknown base, no or a
refused .ci/factory.json, or a Git call that failed)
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


class Failed(Exception):
    """A git or tar call that gave no answer the preview can use: no check runs, or no further check."""


def git(cwd, *args, check=False):
    try:
        run = subprocess.run(["git", *args], cwd=cwd, capture_output=True)
    except OSError as error:
        raise Failed("cannot run git in %s: %s" % (cwd, error.strerror))
    try:
        out = run.stdout.decode("utf-8")
    except UnicodeDecodeError:
        raise Failed("git %s printed a file name that is not UTF-8, which the preview cannot match" % args[0])
    err = run.stderr.decode("utf-8", "replace").strip()
    if check and run.returncode:
        raise Failed("git %s failed: %s" % (args[0], err.splitlines()[-1] if err else "exit %d" % run.returncode))
    return subprocess.CompletedProcess(run.args, run.returncode, out, err)


def commit(root, ref):
    run = git(root, "rev-parse", "--verify", "-q", ref + "^{commit}")
    return run.stdout.strip() if run.returncode == 0 else None


def default_base(root):
    for ref in ("origin/HEAD", "main", "master"):
        if commit(root, ref):
            return ref
    return git(root, "symbolic-ref", "--short", "-q", "HEAD").stdout.strip() or "HEAD"


def branch_of(root, ref, base):
    """The branch name of the base, as the PR gate names it in a status (origin/main and main are main): the branch
    that ref names, else a branch at the base commit; None when no branch is there."""
    full = git(root, "rev-parse", "--symbolic-full-name", ref).stdout.strip()
    names = [full] if full.startswith(("refs/heads/", "refs/remotes/")) else git(
        root, "for-each-ref", "--points-at", base, "--format=%(refname)", "refs/heads", "refs/remotes").stdout.split()
    for name in names:
        short = name.split("/", 2)[2] if name.startswith("refs/heads/") else name.split("/", 3)[-1]
        if short != "HEAD":
            return short
    return None


def load(tree, folder, branch):
    side, problem = gate_project.side_of(tree, None, branch)
    if problem and problem["code"] == "E-PROJECT":
        side, problem = gate_project.side_of(tree, folder, branch)
    return side, problem


def gate_side(repo, root, copy, head, base, branch):
    """(side, where its file is, status label, problem, why the PR gate posts nothing or None). The PR gate reads the
    file at the base; a base with a version 1 file reads the one in HEAD (the bootstrap); with no file or a refused
    one at the base it posts nothing, and the preview runs the file in HEAD, else the one in your work tree."""
    folder = os.path.basename(root)

    def at(commit):
        try:
            return load(GitTree(repo, commit), folder, branch)
        except (TreeError, ValueError) as error:
            return None, gate_project.config.problem("E-TREE", "/", str(error))

    label = "PR N" if head != base else branch
    side, problem = at(base)
    if problem is None:
        return side, ("at " + branch, ", as the PR gate reads it"), label, None, None
    if head != base and problem["message"] == gate_project.VERSION_1:
        found, _ = at(head)
        if found is None:
            return None, ("at " + branch, ""), label, problem, None
        return found, ("in HEAD", ", as the PR gate reads the pull request that brings version 2"), \
            label + BOOTSTRAP, None, None
    refused = None if problem["code"] == "E-MISSING" else (("at " + branch, ""), problem)
    silent = ("%s has none" % branch if refused is None
              else "refuses the one there (%s %s: %s)" % (problem["code"], problem["at"], problem["message"]))
    if head != base:
        side, problem = at(head)
        if problem is None:
            return side, ("in HEAD", ""), label, None, silent
        if problem["code"] != "E-MISSING":
            refused = refused or (("in HEAD", ""), problem)
    if refused:
        return None, refused[0], label, refused[1], None
    where = ("in your work tree", "; it is not committed, and the PR gate reads only commits")
    if not os.path.isfile(os.path.join(root, CONFIG)):
        problem = gate_project.config.problem("E-MISSING", "/", "%s is not in %s" % (CONFIG, root))
        return None, where, label, problem, None
    os.makedirs(os.path.join(copy, ".ci"), exist_ok=True)
    shutil.copyfile(os.path.join(root, CONFIG), os.path.join(copy, CONFIG))
    side, problem = load(FolderTree(copy), folder, branch)
    return side, where, label, problem, silent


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


def select(repo, side, base, tree):
    """The check ids that the PR gate's selection runs for the diff of the merge (None: every check), each with its
    reason on a line."""
    checks = side.cfg["gate"]["checks"]
    changed = git(repo, "diff-tree", "--name-only", "--no-renames", "-r", "-z", base + "^{tree}", tree)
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


def unpack(repo, tree, copy):
    os.makedirs(copy)
    try:
        archive = subprocess.Popen(["git", "archive", tree], cwd=repo, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        untar = subprocess.run(["tar", "-x", "-C", copy], stdin=archive.stdout, capture_output=True)
    except OSError as error:
        raise Failed("cannot copy the merge: %s" % error.strerror)
    archive.stdout.close()
    err = (archive.stderr.read() + untar.stderr).decode("utf-8", "replace").strip()
    if archive.wait() or untar.returncode:
        raise Failed("cannot copy the merge out of Git: %s" % (err.splitlines() or ["git archive or tar failed"])[-1])


def remove(work):
    """Remove the clean copy, also a folder that a check left read-only."""
    for folder, names, _ in os.walk(work):
        for name in names:
            path = os.path.join(folder, name)
            if not os.path.islink(path):
                os.chmod(path, 0o700)
    try:
        shutil.rmtree(work)
    except OSError as error:
        say("heavy gate --pr-preview: could not remove the clean copy %s: %s" % (work, error.strerror))


def preview(root, work, head, base, branch, limit):
    repo, copy = os.path.join(work, "git"), os.path.join(work, "copy")
    git(work, "init", "-q", repo, check=True)
    objects = git(root, "rev-parse", "--path-format=absolute", "--git-path", "objects", check=True).stdout.strip()
    info = os.path.join(repo, ".git", "objects", "info")
    os.makedirs(info, exist_ok=True)
    with open(os.path.join(info, "alternates"), "w", encoding="utf-8") as stream:
        stream.write(objects + "\n")
    short = "HEAD (%s) into %s (%s)" % (head[:12], branch, base[:12])
    if head == base:
        say("HEAD is %s (%s): no pull request diff, so every check runs on a clean copy of it, as the PR gate does "
            "for a branch tip" % (branch, head[:12]))
        tree = git(repo, "rev-parse", base + "^{tree}", check=True).stdout.strip()
    else:
        merged = git(repo, "merge-tree", "--write-tree", "--name-only", base, head)
        if merged.returncode == 1:
            files = merged.stdout.split("\n\n", 1)[0].splitlines()[1:]
            say("merge: %s: merge conflict in %s" % (short, ", ".join(dict.fromkeys(files))))
            say("gate red: merge conflict with %s" % branch)
            say('would post: %s failure on %s: "merge conflict with %s; update the PR"' % (CONTEXT, head[:12], branch))
            return 1
        if merged.returncode != 0:
            raise Failed("git merge-tree failed: %s" % merged.stderr)
        tree = merged.stdout.split()[0]
        say("merge: %s in a clean copy: no conflict" % short)
    unpack(repo, tree, copy)
    side, where, label, problem, silent = gate_side(repo, root, copy, head, base, branch)
    if problem and problem["code"] == "E-MISSING":
        say("heavy gate --pr-preview: no check ran: no %s at %s, in HEAD or in %s" % (CONFIG, branch, root))
        say("next: `heavy project add -- <your test command>` writes a starter file")
        return 2
    if problem:
        say("heavy gate --pr-preview: no check ran: the PR gate refuses %s %s" % (CONFIG, where[0]))
        say("%s %s: %s" % (problem["code"], problem["at"], problem["message"]))
        if head != base and problem["message"] == gate_project.VERSION_1:
            say('would post: %s failure on %s: "%s", as HEAD brings no valid version 2 file'
                % (CONTEXT, head[:12], problem["message"]))
        return 2
    checks = side.cfg["gate"]["checks"]
    say("gate: %s of %s %s%s" % (count(len(checks)), CONFIG, *where))
    chosen = None if head == base else select(repo, side, base, tree)
    steps, away = [], []
    for check in checks:
        suite = side.suites[check["id"]]
        if chosen is not None and check["id"] not in chosen:
            continue
        if suite.os and suite.os != sys.platform:
            away.append(suite)
            say("not run here: %s needs %s, and this machine runs %s; the PR gate runs it on a %s host, so the "
                "status below leaves it out" % (suite.id, suite.os, sys.platform, suite.os))
            continue
        steps.append(Step(check["id"], suite.argv, check["seconds"], suite.env))
    if not steps:
        say("heavy gate --pr-preview: no check ran: each check to run needs another operating system")
        return 2
    for step in steps:
        if "\0" in "".join((*step.argv, *step.env, *step.env.values())):
            say("heavy gate --pr-preview: no check ran: check %s of %s %s holds a NUL byte, which no command can take"
                % (step.id, CONFIG, where[0]))
            return 2
    results, took = {}, []
    for index, step in enumerate(steps, 1):
        line = "[%d/%d] %s:" % (index, len(steps), step.id)
        say("%s %s" % (line, shlex.join(step.argv)))

        def attempt(number, step=step, line=line):
            result = local_gate.run(step, copy, limit)
            took.append(result.seconds)
            say("%s %s" % (line, result.line()))
            return verdict(result, limit)

        def again(number, row, line=line):
            say("%s once more, as the PR gate runs %s" % (
                line, "a failed check" if row["verdict"] == "fail" else "a check again after its first timeout"))

        results[step.id] = gate_state.attempts(attempt, again)
    state = gate_state.commit_state(gate_state.worst_verdict(results.values()))
    every = side.suites.keys() - {suite.id for suite in away}
    detail = gate_state.status_detail(label, results, every)[:gate_state.STATUS_LIMIT]
    failed = [name for name, row in results.items() if row["verdict"] != "pass"]
    if failed:
        say("gate red: %d of %s failed in %.1f s: %s" % (len(failed), count(len(results)), sum(took),
                                                         ", ".join(failed)))
    else:
        say("gate green: %s passed in %.1f s" % (count(len(results)), sum(took)))
    if silent is None:
        say('would post: %s %s on %s: "%s"' % (CONTEXT, state, head[:12], detail))
    else:
        say("would post: nothing yet: the PR gate reads %s from %s, and %s" % (CONFIG, branch, silent))
        say('once it is on %s, this result would post: %s %s on %s: "%s"' % (
            branch, CONTEXT, state, head[:12] if head != base else "the new tip of " + branch, detail))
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
    work = None
    try:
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
        branch = branch_of(root, name, base)
        if branch is None:
            branch = name
            say("PR gate preview: a pull request of HEAD into %s, checked on this machine with no GitHub and no SSH "
                "host; nothing is posted; no branch is at %s, so %s stands in for the base branch's name"
                % (name, base[:12], name))
        else:
            say("PR gate preview: a pull request of HEAD into %s, checked on this machine with no GitHub and no SSH "
                "host; nothing is posted" % branch)
        if git(root, "--no-optional-locks", "status", "--porcelain").stdout.strip():
            say("uncommitted changes are left out: a pull request has only commits (`git status` lists them)")
        for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            signal.signal(number, lambda number, frame: sys.exit(128 + number))
        work = tempfile.mkdtemp(prefix="heavy-pr-preview-")
        return preview(root, work, head, base, branch, args.limit)
    except Failed as error:
        say("heavy gate --pr-preview: no check ran: %s" % error)
        return 2
    finally:
        if work:
            remove(work)
