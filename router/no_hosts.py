"""heavy on an account with no fleet. The account is in one of three states, and state() is the one place that
tells them apart:

  NOTHING     no routing or system file and no record: heavy runs a command only with --local.
  LOCAL_ONLY  `heavy host add` found no working SSH here and wrote the record (local-only.json beside where the
              system file would be). This machine is the only host: heavy runs each command here directly, as the
              current user, with no SSH, no rsync, no queue and no sandbox.
  FLEET       heavy has a routing or system file. The record is ignored, and nothing in this module runs.
"""
import json
import os
import shlex
import sys

NOTHING, LOCAL_ONLY, FLEET = "nothing added", "local-only", "fleet"
RECORD = "local-only.json"
OWN_WORDS = ("status", "where", "help", "log", "mirrors", "gate-capacity", "long-report", "config-check", "config",
             "seed-marker")
TEXT = {
    NOTHING: {"status": "no hosts yet: heavy runs nothing until you add one",
              "where": "nowhere: no hosts yet",
              "next": "run it on this machine: heavy --local %s    add a host: heavy host add",
              "notice": "no hosts yet: running here; `heavy host add` adds one"},
    LOCAL_ONLY: {"status": "local-only: this machine is the only host; heavy runs commands here as you, with no SSH",
                 "where": "here: this machine is the only host (local-only, no SSH)",
                 "next": "run it: heavy %s    switch to SSH or add machines: heavy host add",
                 "notice": "local-only host: running here, with no SSH; `heavy host add` switches to SSH"},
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


def local_job(args, added):
    env, quiet, local = dict(os.environ), False, False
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
    if not args:
        return None
    own = args[0] in OWN_WORDS or args[0].startswith("__")
    return (args, env, quiet) if local or added and not own else None


def run_here(args, env, quiet, notice):
    if not quiet:
        say(notice)
    shell = len(args) == 1 and any(c in args[0] for c in " ;&|<>$*`()")
    argv = ["/bin/sh", "-c", args[0]] if shell else args
    try:
        os.execvpe(argv[0], argv, env)
    except OSError as error:
        say("cannot run %s: %s" % (argv[0], error.strerror))
        return 127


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
    job = local_job(list(args), now == LOCAL_ONLY)
    return None if job is None else run_here(*job, text["notice"])
