import os
import shlex
import sys

NEXT = "run it on this machine: heavy --local %s    add a host: heavy host add"
OWN_COMMANDS = ("config", "gate-capacity", "log", "mirrors")


def say(*lines):
    sys.stderr.write("".join("[heavy] %s\n" % line for line in lines))


def local_job(args):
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
    return (args, env, quiet) if local and args else None


def local_command(args):
    job = local_job(["--local", *args])
    if job and job[0][0] not in OWN_COMMANDS:
        return "heavy --local " + shlex.join(args)


def run_here(args, env, quiet):
    if not quiet:
        say("no hosts yet: running here; `heavy host add` adds one")
    shell = len(args) == 1 and any(c in args[0] for c in " ;&|<>$*`()")
    argv = ["/bin/sh", "-c", args[0]] if shell else args
    try:
        os.execvpe(argv[0], argv, env)
    except OSError as error:
        say("cannot run %s: %s" % (argv[0], error.strerror))
        return 127


def main(args):
    if args[:1] == ["status"]:
        print("no hosts yet: heavy runs nothing until you add one")
        print(NEXT % "<cmd>")
        return 0
    if args[:1] == ["where"]:
        command = shlex.join(args[1:]) or "<cmd>"
        print("nowhere: no hosts yet")
        print(NEXT % command)
        return 0
    job = local_job(list(args))
    return None if job is None else run_here(*job)
