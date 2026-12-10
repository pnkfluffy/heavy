#!/bin/sh
set -eu

case "${1-}" in
  "") ;;
  *)
    printf '%s\n' 'usage: sh examples/demo/fleet.sh' >&2
    exit 2
    ;;
esac

cd "$(dirname "$0")/../.."
root=$(pwd -P)
export COMPUTE_SITE_CONFIG="$root/config/site.example.json" PYTHONDONTWRITEBYTECODE=1
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
trap 'exit 130' INT TERM

python3 - "$root" "$work" <<'PY'
"""Two hosts, simulated on this machine: the real `heavy where` placement code of router/heavy.py runs unchanged.
Only what Heavy's probe reports for the 2 hosts (cores, load, memory, disk) is made up here."""
import contextlib
import io
import json
import os
import pwd
import shutil
import subprocess
import sys
from unittest import mock

root, home = sys.argv[1:]
for key in [key for key in os.environ if key.startswith(("COMPUTE_", "HEAVY_")) and key != "COMPUTE_SITE_CONFIG"]:
    del os.environ[key]
system = os.path.join(home, ".config", "compute", "system.json")
os.makedirs(os.path.dirname(system))
with open(system, "w", encoding="utf-8") as stream:
    json.dump({"version": 1, "hosts": {"mini-a": {"ssh": "mini-a.local", "os": "linux"},
                                       "mini-b": {"ssh": "mini-b.local", "os": "linux"}}}, stream)
pwd.getpwuid = lambda uid: pwd.struct_passwd(("demo", "x", uid, uid, "demo", home, "/bin/sh"))
sys.path.insert(0, os.path.join(root, "router"))
import heavy

CORES = 8
DISK = "simulated 419430400 209715200 209715200 50% /\nSWAP total = 0.00M  used = 0.00M  free = 0.00M\n"
busy = {}


def probe(backend, *args, **kwargs):
    load = busy[backend.name]
    return {"tools": [], "ncpu": CORES, "load": [load] * 3, "cpu_busy": load, "mem_free_pct": 70,
            "mem_used_pct": 30, "platform": "linux", "running": []}


def ssh(backend, command, timeout=20, **kwargs):
    if command.startswith("/bin/df -Pk ~"):
        return subprocess.CompletedProcess(command, 0, DISK, "")
    return subprocess.CompletedProcess(command, 255, "", "simulated host: no command runs")


def where(a, b):
    busy.update({"mini-a": a, "mini-b": b})
    for name, load in sorted(busy.items()):
        bar = "#" * round(load) + "." * (CORES - round(load))
        print("  %-7s %d cores  %3.1f busy  [%s]" % (name, CORES, load, bar))
    shutil.rmtree(os.path.join(home, ".cache", "heavy"), ignore_errors=True)
    print("$ heavy where make test")
    sys.argv = ["heavy", "where", "make", "test"]
    out = io.StringIO()
    with mock.patch.object(heavy.SSHBackend, "probe", probe), mock.patch.object(heavy.SSHBackend, "_ssh", ssh), \
            contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
        code = heavy.main()
    line = out.getvalue().strip().splitlines()[-1]
    if code or not line.startswith("mini-"):
        sys.exit("fleet demo: heavy where stopped: %s" % line)
    print(line)
    return line.split()[0]


os.chdir(home)
print("Heavy demo 3: a fleet of 2 hosts, simulated on this machine. Nothing leaves it: no SSH, no network.")
print("The hosts as `heavy host add` saves them, an SSH name and an OS each: mini-a and mini-b.")
first = where(6.0, 1.0)
print("Heavy picks %s, the host with the most idle cores." % first)
print("Now the load flips: mini-a is idle and mini-b is busy.")
second = where(1.0, 6.0)
print("Heavy picks %s now. Same command, other host." % second)
print("Real code: the placement of `heavy where` in router/heavy.py.")
print("Simulated: what Heavy's probe reports for mini-a and mini-b (cores, load, memory, disk).")
print("Add a real second machine (heavy is ./bin/heavy in this checkout):")
print("  heavy host add mini me@mini.local")
print("  heavy where make test")
print("mini.local can be any name that SSH reaches: a LAN name, an IP address or a VPN name.")
PY
