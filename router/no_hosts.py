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
import resource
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
FROM_TERMINAL = (signal.SIGINT, signal.SIGQUIT)
FORWARDED = (signal.SIGTERM, signal.SIGHUP, signal.SIGUSR1, signal.SIGUSR2, signal.SIGALRM)
PR_SET_PDEATHSIG, PR_SET_DUMPABLE = 1, 4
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
    """Write LINES on stderr; with no stderr (heavy started with it closed) write nothing."""
    if sys.stderr is not None:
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


def terminal_foreground(pid):
    """True when the process group of PID is the foreground process group of heavy's controlling terminal, where
    Ctrl-C and Ctrl-\\ signal it from the terminal."""
    with contextlib.suppress(OSError):
        tty = os.open("/dev/tty", os.O_RDONLY | os.O_NOCTTY)
        try:
            return os.tcgetpgrp(tty) == os.getpgid(pid)
        finally:
            os.close(tty)
    return False


def linux_prctl():
    """prctl(2) on Linux, or None."""
    if not sys.platform.startswith("linux"):
        return None
    import ctypes
    return ctypes.CDLL(None, use_errno=True).prctl


def run_here(args, env, notice=None):
    """Run ARGS here. With no notice heavy execs them. With a notice heavy runs them as its child and stands in for
    them until they end, so a caller sees what exec would give:

    - the command inherits every open file descriptor, as `3>file` and a make jobserver need, and starts with the
      signal mask and the ignored signals heavy got;
    - heavy waits for the command and gets its exit code also when its caller ignores SIGCHLD;
    - a SIGTERM, SIGHUP, SIGUSR1, SIGUSR2 or SIGALRM sent to heavy goes on to the command, also one that comes while
      the command starts. So do SIGINT and SIGQUIT, unless the command is in the foreground process group of heavy's
      controlling terminal: there Ctrl-C and Ctrl-\\ reach the command from the terminal, and heavy drops its own
      copy so the command sees one. A command that moves to a process group of its own (`timeout`) gets heavy's
      copy. A `kill -INT` of heavy alone while the command is in the terminal foreground is dropped too, and a
      signal sent to the whole process group of heavy (`kill %1`, `timeout`) reaches the command twice: from the
      sender and from heavy;
    - on Linux the command gets SIGKILL when heavy dies, so a `kill -KILL` of heavy ends both as under exec, and a
      command whose heavy died while it started does not run. Elsewhere the command outlives a killed heavy. Linux
      clears this when the command execs a setuid or file-capability program (`sudo`), which then outlives a
      killed heavy;
    - a command that a signal ends ends heavy with the same signal, with no notice and no core dump of heavy (on
      Linux heavy makes itself not dumpable, as a core_pattern pipe ignores RLIMIT_CORE);
    - the notice names only the program (`sh` for a shell line), never its arguments. The command writes straight
      to the stdout and stderr it shares with heavy, so heavy cannot see output that ends with no newline, and the
      notice then joins that last line. A stderr that is closed or whose reader has exited drops the notice, and
      the exit code stays the command's.
    """
    shell = len(args) == 1 and any(c in args[0] for c in " ;&|<>$*`()")
    argv = ["/bin/sh", "-c", args[0]] if shell else args
    if notice is None:
        try:
            return os.execvpe(argv[0], argv, env)
        except OSError as error:
            return cannot_run(argv[0], error)
    signals = FROM_TERMINAL + FORWARDED
    mask = signal.pthread_sigmask(signal.SIG_BLOCK, signals)
    reaping = signal.signal(signal.SIGCHLD, signal.SIG_DFL)
    heavy, prctl = os.getpid(), linux_prctl()

    def start():
        if prctl is not None:
            prctl(PR_SET_PDEATHSIG, signal.SIGKILL, 0, 0, 0)
        if os.getppid() != heavy:
            os.kill(os.getpid(), signal.SIGKILL)
        for number in signals:
            if callable(signal.getsignal(number)):
                signal.signal(number, signal.SIG_DFL)
        signal.signal(signal.SIGCHLD, reaping)
        signal.pthread_sigmask(signal.SIG_SETMASK, mask)
    try:
        child = subprocess.Popen(argv, env=env, close_fds=False, preexec_fn=start)
    except OSError as error:
        signal.pthread_sigmask(signal.SIG_SETMASK, mask)
        return cannot_run(argv[0], error)

    def forward(number, frame):
        if number not in FROM_TERMINAL or not terminal_foreground(child.pid):
            child.send_signal(number)
    for number in signals:
        signal.signal(number, forward)
    signal.pthread_sigmask(signal.SIG_SETMASK, mask)
    code = child.wait()
    if code < 0:
        with contextlib.suppress(OSError):
            signal.signal(-code, signal.SIG_DFL)
        if prctl is not None:
            prctl(PR_SET_DUMPABLE, 0, 0, 0, 0)
        else:
            resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        os.kill(os.getpid(), -code)
        return 128 - code
    try:
        say(notice % os.path.basename(argv[0]))
    except OSError:
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stderr.fileno())
    return code


def cannot_run(program, error):
    say("cannot run %s: %s (`heavy help` lists heavy's own commands)" % (program, error.strerror))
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
    job = local_job(list(args))
    if job is None:
        return None
    argv, env, silent = job
    return run_here(argv, env, None if silent else text.get("notice"))
