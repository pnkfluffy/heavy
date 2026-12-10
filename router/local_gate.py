"""heavy gate: run the gate of a repository on this machine, now.

usage: heavy gate [--tree DIR] [--limit SECONDS]
       heavy gate --pr-preview [--base REF]   the PR gate of HEAD, merged into REF in a clean copy, here (--help)

  --tree DIR        the repository (default: the Git top level of the current folder, else the current folder)
  --limit SECONDS   stop a check that runs longer (default 3600, the shortest limit of the PR gate)

Runs every check of gate.checks in DIR/.ci/factory.json, in file order, one after the other: the command of each
check as written, at the top of DIR, in the work tree as it is (uncommitted changes included), as you. No SSH, no
GitHub, no host, no queue and no sandbox. Every check runs, also after one failed, as in the PR gate. A check that
runs past the limit is stopped and fails. A check that passes but takes longer than its planned `seconds` (60 when
absent) says so. Nothing is installed: toolchain.install does not run.

The PR gate does more, and this command does none of it: it tests the merge of a pull request with its base branch
in a clean copy on an SSH host, runs only the checks whose `when` matches the diff, runs a failed check once more,
runs the gate.tests step, reuses verdicts and posts a GitHub status.

exit codes: 0 gate green, 1 gate red, 2 no check ran (no .ci/factory.json, a file that the PR gate refuses, a file
with no check in gate.checks, or a wrong option)
"""
import argparse
import os
import shlex
import signal
import subprocess
import sys
import time
from typing import NamedTuple

GH_TOOLS = os.path.join(os.path.dirname(os.path.dirname(os.path.realpath(__file__))), "gh-tools")
CONFIG = ".ci/factory.json"
TERM_GRACE_S = 5
LIMIT_S = 3600


class Step(NamedTuple):
    id: str
    argv: tuple
    seconds: int
    env: dict


class Result(NamedTuple):
    step: Step
    code: int
    seconds: float
    timed_out: bool

    def line(self):
        if self.timed_out:
            return "FAILED: stopped at the limit after %.0f s (`heavy gate --limit SECONDS` sets it)" % self.seconds
        if self.code:
            return "FAILED (%s) in %.1f s" % ("exit %d" % self.code if self.code > 0 else "signal %d" % -self.code,
                                              self.seconds)
        if self.seconds > self.step.seconds:
            return ("passed in %.1f s, over its planned %d s (gate.checks.seconds of this check in %s)"
                    % (self.seconds, self.step.seconds, CONFIG))
        return "passed in %.1f s" % self.seconds


def say(line):
    print(line, flush=True)


def count(checks):
    return "%d check%s" % (checks, "" if checks == 1 else "s")


def top(folder):
    try:
        run = subprocess.run(["git", "-C", folder, "rev-parse", "--show-toplevel"], capture_output=True, text=True)
    except OSError:
        return folder
    return run.stdout.strip() if run.returncode == 0 and run.stdout.strip() else folder


def stop(child):
    """End a step and all that it started: SIGTERM to its process group, then SIGKILL after the grace, or at once
    when an interrupt in the grace ends this command. A group that has already ended answers ESRCH on Linux and
    EPERM on macOS, where its ended processes can still be listed; both mean that nothing is left to stop."""
    try:
        os.killpg(child.pid, signal.SIGTERM)
        child.wait(TERM_GRACE_S)
    except (ProcessLookupError, PermissionError, subprocess.TimeoutExpired):
        pass
    finally:
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
    return child.wait()


def run(step, root, limit):
    """The step's output goes straight to this command's stdout, stderr included, so a log keeps its order."""
    started = time.monotonic()
    try:
        child = subprocess.Popen(step.argv, cwd=root, env={**os.environ, **step.env}, stdin=subprocess.DEVNULL,
                                 stderr=subprocess.STDOUT, start_new_session=True)
    except OSError as error:
        say("cannot run %s: %s" % (step.argv[0], error.strerror))
        return Result(step, 127, 0.0, False)
    try:
        code, timed_out = child.wait(limit), False
    except subprocess.TimeoutExpired:
        code, timed_out = stop(child), True
    finally:
        if child.poll() is None:
            stop(child)
    return Result(step, code, time.monotonic() - started, timed_out)


def read(root):
    """(gate plan, problems) of the tree's project file, as the PR gate reads it: the engine's check, then the
    gate's own refusal (E-GATE). A file that leaves the project id to its enrollment takes the folder's name here."""
    sys.path.insert(0, GH_TOOLS)
    import gate_project
    from engine.tree import FolderTree, TreeError
    config = gate_project.config
    try:
        tree = FolderTree(root)
        cfg, problems = config.validate(tree)
        if [found["code"] for found in problems] == ["E-PROJECT"]:
            cfg, problems = config.validate(tree, os.path.basename(root))
    except (TreeError, OSError, ValueError) as error:
        return None, [config.problem("E-TREE", "/", str(error))]
    if not problems and (refused := gate_project.unsupported(cfg)):
        return None, [config.problem("E-GATE", *refused)]
    return (None, problems) if problems else (gate_project.plans.gate(cfg), [])


def main(argv):
    parser = argparse.ArgumentParser(prog="heavy gate", usage="heavy gate [--tree DIR] [--limit SECONDS]",
                                     add_help=False)
    parser.add_argument("--tree")
    parser.add_argument("--limit", default=str(LIMIT_S))
    parser.add_argument("-h", "--help", action="store_true")
    parser.add_argument("--pr-preview", action="store_true")
    parser.add_argument("--base")
    args = parser.parse_args(argv)
    if args.base and not args.pr_preview:
        parser.error("--base goes with --pr-preview")
    if args.help and not args.pr_preview:
        print(__doc__.strip())
        return 0
    if args.tree == "":
        print("heavy gate: --tree needs a folder, not an empty value", file=sys.stderr)
        return 2
    try:
        limit = int(args.limit)
    except ValueError:
        limit = 0
    if limit < 1:
        print("heavy gate: --limit needs a whole number of seconds above 0, not %r" % args.limit, file=sys.stderr)
        return 2
    if args.pr_preview:
        import pr_preview
        args.limit = limit
        return pr_preview.main(args)
    root = os.path.abspath(args.tree) if args.tree else top(os.getcwd())
    path = os.path.join(root, CONFIG)
    plan, problems = read(root)
    if problems and problems[0]["code"] == "E-MISSING":
        say("heavy gate: no %s in %s, so there is no gate to run" % (CONFIG, root))
        say("next: `heavy project add -- <your test command>` writes a starter file in a Git checkout (with a host "
            "added over SSH, it needs a GitHub repository and also enrolls it)")
        return 2
    if problems:
        say("heavy gate: no check ran: %s has a problem" % path)
        for found in problems:
            say("%s %s: %s" % (found["code"], found["at"], found["message"]))
        return 2
    steps = [Step(step["id"], tuple(step["run"]), step["seconds"], step.get("env", {}))
             for step in plan["steps"] if step["kind"] == "check"]
    tests = "the tests step (gate.tests): the PR gate picks its test files from the diff of a pull request"
    if not steps:
        say("heavy gate: no check ran: gate.checks of %s is empty, and this command does not run %s" % (path, tests))
        return 2
    for step in steps:
        if "\0" in "".join((*step.argv, *step.env, *step.env.values())):
            say("heavy gate: no check ran: check %s in %s holds a NUL byte, which no command can take"
                % (step.id, path))
            return 2
    say("heavy gate: project %s, %s of %s, on this machine directly as your user in the work tree as it is, with no "
        "SSH or GitHub" % (plan["project"], count(len(steps)), path))
    if len(steps) < len(plan["steps"]):
        say("not run here: " + tests)
    for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(number, lambda number, frame: sys.exit(128 + number))
    results = []
    for index, step in enumerate(steps, 1):
        label = "[%d/%d] %s:" % (index, len(steps), step.id)
        say("%s %s" % (label, shlex.join(step.argv)))
        results.append(run(step, root, limit))
        say("%s %s" % (label, results[-1].line()))
    failed = [result.step.id for result in results if result.code or result.timed_out]
    took = sum(result.seconds for result in results)
    if failed:
        say("gate red: %d of %s failed in %.1f s: %s" % (len(failed), count(len(results)), took, ", ".join(failed)))
        return 1
    say("gate green: %s passed in %.1f s" % (count(len(results)), took))
    say("next: `heavy gate --pr-preview` previews the PR gate here, with no GitHub; nothing is posted")
    say("the real PR gate needs GitHub and an SSH host: `heavy host add NAME USER@ADDR`, `heavy project add`")
    return 0
