import os
import shlex
import sys

NEXT = "run it on this machine: heavy %s    add a host: heavy host add"


def say(*lines):
    sys.stderr.write("".join("[heavy] %s\n" % line for line in lines))


def job(args, needs_host):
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
    return (args, env, quiet) if args and (local or not needs_host) else None


def run_here(args, env, quiet):
    if not quiet:
        say("no hosts yet: running here; `heavy host add` adds one")
    shell = len(args) == 1 and any(c in args[0] for c in " ;&|<>$*`()")
    argv = ["/bin/sh", "-c", args[0]] if shell else args
    try:
        os.execvpe(argv[0], argv, env)
    except OSError as error:
        say("cannot run %s: %s (`heavy help` lists heavy's own commands)" % (argv[0], error.strerror))
        return 127


def main(args, own_command, needs_host):
    if args[:1] == ["status"]:
        print("no hosts yet: heavy runs each command on this machine until you add one")
        print(NEXT % "<cmd>")
        return 0
    if args[:1] == ["where"]:
        command = shlex.join(args[1:]) or "<cmd>"
        print("this machine: no hosts yet")
        print(NEXT % command)
        return 0
    found = None if own_command(args) else job(list(args), needs_host)
    return None if found is None else run_here(*found)
