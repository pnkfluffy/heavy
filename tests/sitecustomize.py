"""Block SSH process launches and every connection to a live outside runner plug from the test runner and its Python
children."""

import os
import pwd
import sys

_HOME = pwd.getpwuid(os.getuid()).pw_dir
LIVE_LOGS = frozenset(os.path.join(_HOME, ".local", "share", "compute-router", name) for name in (
    "jobs.log", "jobs-timing.log", "test-results.jsonl", "long-jobs.jsonl"))
LIVE_PLUGS = tuple(os.path.join(root, "heavy", "plugs") + os.sep for root in (
    os.environ.get("XDG_RUNTIME_DIR") or "/run/user/%d" % os.getuid(), "/run/user/%d" % os.getuid(),
    os.path.join(_HOME, "Library", "Caches")))


def block_ssh(event, args):
    if event == "socket.connect":
        address = args[1]
        if isinstance(address, (str, bytes)) and os.fsdecode(address).startswith(LIVE_PLUGS):
            raise AssertionError("test suite blocked a connection to a live plug socket")
        return
    if event not in ("subprocess.Popen", "os.exec", "os.posix_spawn"):
        return
    program, argv = args[:2]
    if os.path.basename(os.fsdecode(program)) in ("ssh", "scp", "sftp") or (
        isinstance(argv, (list, tuple)) and len(argv) > 1
        and os.path.basename(os.fsdecode(argv[1])) == "ssh_transport.py"
    ):
        raise AssertionError("test suite blocked SSH transport")


sys.addaudithook(block_ssh)

def block_live_logs(event, args):
    if event == "open" and isinstance(args[0], (str, bytes)) and os.fsdecode(args[0]) in LIVE_LOGS:
        raise AssertionError("test suite blocked access to a live Heavy log: " + os.path.basename(os.fsdecode(args[0])))


sys.addaudithook(block_live_logs)

if os.environ.get("HEAVY_INPUT_TRACE"):
    try:
        import input_trace
    except BaseException as error:
        sys.stderr.write("input tracer cannot start: %r\n" % (error,))
        os._exit(70)
