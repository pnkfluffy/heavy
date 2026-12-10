"""heavy on an account with no fleet. The account is in one of three states, and state() is the one place that
tells them apart:

  NOTHING     no routing or system file and no record: heavy runs each command here directly, as the current user,
              with no SSH, no rsync, no queue and no sandbox, and then writes one notice line on stderr.
  LOCAL_ONLY  `heavy host add` found no working SSH here and wrote the record (local-only.json beside where the
              system file would be). This machine is the only host: heavy runs each command here in the same way,
              with no notice.
  FLEET       heavy has a routing or system file. The record is ignored, and nothing in this module runs.

heavy never writes into the stdout of a command that runs here. The notice of NOTHING goes to stderr after the
command has ended and names it, so it is the last line and reads right both where stdout and stderr share one stream
and where a caller shows stdout and then stderr. heavy waits for the command and exits with its code; a command that
a signal ends ends heavy with the same signal, with no notice. -q, --local and `heavy host add` each end the notice,
and then heavy execs the command. `heavy host add`, `heavy status` and `heavy where` say what such a run is in the
words of ISOLATION, and the notice says it in the same words after the run.
"""
import contextlib
import json
import os
import shlex
import signal
import subprocess
import sys

NOTHING, LOCAL_ONLY, FLEET = "nothing added", "local-only", "fleet"
RECORD = "local-only.json"
OWN_WORDS = ("status", "where", "help", "log", "mirrors", "gate-capacity", "long-report", "config-check", "config",
             "seed-marker")
HEAVY_WORDS = ("host", "project", "demo", "gate")
ISOLATION = "runs here directly as your user, with no SSH"
TEXT = {
    NOTHING: {"status": "no host added: `heavy <cmd>` " + ISOLATION,
              "where": "here (no host added): the command " + ISOLATION,
              "next": "run it: heavy %s    add hosts: heavy host add",
              "notice": "`%s` ran here directly as your user, with no SSH (no host added: `heavy host add`)"},
    LOCAL_ONLY: {"status": "local-only: this machine is the only host; `heavy <cmd>` " + ISOLATION,
                 "where": "here (local-only): this machine is the only host; the command " + ISOLATION,
                 "next": "run it: heavy %s    switch to SSH or add machines: heavy host add"},
}


def record(folder):
    return os.path.join(folder, RECORD)


def state(folder, configured):
    if configured:
        return FLEET
    return LOCAL_ONLY if os.path.isfile(record(folder)) else NOTHING


def remember(folder):
    os.makedirs(folder, mode=0o700, exist_ok=True)
    with open(record(folder), "w", encoding="utf-8") as stream:
        stream.write(json.dumps({"version": 1, "host": "local", "mode": LOCAL_ONLY}) + "\n")


def forget(folder):
    try:
        os.unlink(record(folder))
    except FileNotFoundError:
        return False
    return True


def say(*lines):
    sys.stderr.write("".join("[heavy] %s\n" % line for line in lines))


def leading(args):
    """(rest, env, local, quiet) after the leading options of a run here, or None at any other option."""
    args, env, local, quiet = list(args), {}, False, False
    while args and args[0].startswith("-"):
        option = args.pop(0)
        if option == "--local":
            local = True
        elif option in ("-q", "--quiet"):
            quiet = True
        elif option == "-e" and args and "=" in args[0]:
            key, value = args.pop(0).split("=", 1)
            env[key] = value
        else:
            return None
    return args, env, local, quiet


def own_command(args):
    """(argv, env) of heavy's own command after those options and without --local, or None."""
    parsed = leading(args)
    if parsed is None or parsed[2] or not parsed[0] or parsed[0][0] not in HEAVY_WORDS:
        return None
    return parsed[0], parsed[1]


def local_job(args):
    """(argv, env, silent) of a command that runs here, or None: an option of the fleet router, no command, or one
    of heavy's own words without --local."""
    parsed = leading(args)
    if parsed is None:
        return None
    args, env, local, quiet = parsed
    if not args or not local and (args[0] in OWN_WORDS or args[0].startswith("__")):
        return None
    return args, {**os.environ, **env}, local or quiet


def run_here(args, env, notice=None):
    shell = len(args) == 1 and any(c in args[0] for c in " ;&|<>$*`()")
    argv = ["/bin/sh", "-c", args[0]] if shell else args
    try:
        if notice is None:
            return os.execvpe(argv[0], argv, env)
        child = subprocess.Popen(argv, env=env)
    except OSError as error:
        say("cannot run %s: %s (`heavy help` lists heavy's own commands)" % (argv[0], error.strerror))
        return 127
    for number in (signal.SIGINT, signal.SIGQUIT):
        signal.signal(number, signal.SIG_IGN)
    for number in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(number, lambda number, frame: child.send_signal(number))
    code = child.wait()
    if code < 0:
        with contextlib.suppress(OSError):
            signal.signal(-code, signal.SIG_DFL)
        os.kill(os.getpid(), -code)
        return 128 - code
    say(notice % (args[0] if shell else shlex.join(args)))
    return code


def main(args, now):
    text = TEXT[now]
    if args[:1] == ["status"]:
        print(text["status"])
        print(text["next"] % "<cmd>")
        return 0
    if args[:1] == ["where"]:
        print(text["where"])
        print(text["next"] % (shlex.join(args[1:]) or "<cmd>"))
        return 0
    job = local_job(list(args))
    if job is None:
        return None
    argv, env, silent = job
    return run_here(argv, env, None if silent else text.get("notice"))
