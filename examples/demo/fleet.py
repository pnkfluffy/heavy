"""Run `heavy` against two simulated hosts, a and b, with no SSH and none of your Heavy config.

Usage: python3 -B examples/demo/fleet.py DIR A_BUSY B_BUSY JAVA_HOST HEAVY_ARGS...

The passwd home of this process becomes DIR/home, with a system.json that lists a and b. Heavy's own code then runs
`heavy HEAVY_ARGS...` and decides everything. The demo replaces only the two calls that would reach a host over SSH:
the host probe answers with A_BUSY or B_BUSY busy cores out of 8 and a Java verdict (only JAVA_HOST has Java), and
the disk check answers 200 GB free. Any ssh, scp or rsync process, network connection or open of the real Heavy
folders under your passwd home is refused, and the run then fails.
"""
import json
import os
import pwd
import re
import subprocess
import sys

ROUTER = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "router")
REAL = pwd.getpwuid(os.getuid())
LIVE = tuple(os.path.join(REAL.pw_dir, *parts) for parts in (
    (".config", "compute"), (".local", "share", "compute-router"), (".local", "state", "compute-router"),
    (".local", "share", "ciq"), (".cache", "heavy"), (".ssh",)))
REMOTE = {"ssh", "scp", "sftp", "rsync", "ssh_transport.py"}
CORES = 8
DISK = ("demo 419430400 209715200 209715200 50% /\nSWAP total = 0.00M  used = 0.00M  free = 0.00M\n"
        "PRESSURE 1\nSwapins: 0.\nSwapouts: 0.\n")
refused = []


def live(path):
    path = os.path.abspath(os.fsdecode(path))
    return any(path == folder or path.startswith(folder + os.sep) for folder in LIVE)


def guard(event, args):
    if event in ("subprocess.Popen", "os.exec", "os.posix_spawn"):
        argv = args[1] if isinstance(args[1], (list, tuple)) else [args[1]]
        text = " ".join(os.fsdecode(word) for word in (args[0], *argv) if isinstance(word, (str, bytes, os.PathLike)))
        blocked = REMOTE & {os.path.basename(word) for word in re.split(r"[\s;&|()'\"]+", text)}
    elif event == "open":
        blocked = isinstance(args[0], (str, bytes, os.PathLike)) and live(args[0])
    elif event == "socket.connect":
        blocked = isinstance(args[1], tuple)
    else:
        return
    if blocked:
        refused.append("%s %s" % (event, args[0]))
        raise PermissionError("the fleet demo refuses %s" % event)


def sandbox(folder):
    home, tmp = os.path.join(folder, "home"), os.path.join(folder, "tmp")
    os.makedirs(os.path.join(home, ".config", "compute"))
    os.makedirs(os.path.join(home, ".ssh"))
    os.makedirs(tmp)
    os.makedirs(os.path.join(folder, "app"))
    os.chdir(os.path.join(folder, "app"))
    open(os.path.join(home, ".ssh", "config"), "w").close()
    for name in [name for name in os.environ if name.startswith(("COMPUTE_", "HEAVY_", "CIQ_"))]:
        del os.environ[name]
    os.environ.update(HOME=home, TMPDIR=tmp)
    pwd.getpwuid = lambda uid: pwd.struct_passwd(REAL[:5] + (home,) + REAL[6:])
    sys.addaudithook(guard)
    write(home, "system.json", {"version": 1, "hosts": {
        "a": {"ssh": "a.invalid", "os": "linux"}, "b": {"ssh": "b.invalid", "os": "linux"}}})
    write(home, "routing.json", {"version": 1, "capability_probes": {
        "java": {"cmd": "command -v java", "select": "any", "requires_any": ["java"]}}})


def write(home, name, data):
    with open(os.path.join(home, ".config", "compute", name), "w", encoding="utf-8") as stream:
        json.dump(data, stream)


def simulate(heavy, busy, java_host):
    def probe(backend, *args, **kwargs):
        used = busy[backend.name]
        java = {"ok": True} if backend.name == java_host else {"ok": False, "error": "java not found"}
        return {"ncpu": CORES, "cpu_busy": used, "load": [used, used, used], "mem_free_pct": 95, "mem_used_pct": 5,
                "platform": "linux", "tools": [], "running": [], "capabilities": {"java": java}}

    def ssh(backend, command, *args, **kwargs):
        if command.startswith("/bin/df -Pk ~"):
            return subprocess.CompletedProcess(command, 0, DISK, "")
        refused.append("ssh to %s: %s" % (backend.name, command[:80]))
        raise PermissionError("the fleet demo has no SSH")

    heavy.SSHBackend.probe = probe
    heavy.SSHBackend._ssh = ssh


def main(argv):
    folder, a_busy, b_busy, java_host, *args = argv
    sandbox(os.path.abspath(folder))
    sys.path.insert(0, ROUTER)
    import heavy
    simulate(heavy, {"a": float(a_busy), "b": float(b_busy)}, java_host)
    sys.argv = ["heavy", *args]
    code = heavy.main()
    sys.stdout.flush()
    if refused:
        sys.stderr.write("fleet demo: refused %s\n" % "; ".join(refused))
        return 3
    return code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
