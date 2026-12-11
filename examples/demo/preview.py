"""What the passed gate of examples/demo/run.sh would do beyond this machine, from Heavy's own code:

- the ci-cd/gate status that the PR gate (gh-tools/pr_gate.py) would post on a GitHub pull request, made by the
  gate_state functions that the PR gate posts with;
- the host that the placement of `heavy where` (router/heavy.py) would pick for the check from 2 hosts, with the
  options the PR gate places its checks with.

The 2 hosts are simulated: only what Heavy's probe would report for them (cores, load, memory, disk) is made up here.
Heavy runs with HOME set to a temporary folder that holds only the 2 hosts and is removed at the end, with the example
site config (config/site.example.json), and with no other COMPUTE_, HEAVY_ or GIT_ variable and no XDG_CONFIG_HOME,
so Heavy reads and writes no config, cache or host of yours. Heavy runs git in that folder: git reads the system git
config (such as /etc/gitconfig) and looks for no repository above the folder. Nothing is posted and nothing leaves
this machine: no GitHub, no SSH, no network.

usage: python3 examples/demo/preview.py DEMO_FOLDER (from the top of the checkout)
"""
import contextlib
import io
import json
import os
import pwd
import shutil
import subprocess
import sys
import tempfile
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
CORES = 8
BUSY = {"mini-a": 6, "mini-b": 1}
DISK = "simulated 419430400 209715200 209715200 50% /\nSWAP total = 0.00M  used = 0.00M  free = 0.00M\n"


def isolate(home):
    for key in [key for key in os.environ if key.startswith(("COMPUTE_", "HEAVY_", "GIT_", "XDG_CONFIG_HOME"))]:
        del os.environ[key]
    os.environ.update(HOME=home, COMPUTE_SITE_CONFIG=os.path.join(ROOT, "config", "site.example.json"),
                      GIT_CEILING_DIRECTORIES=os.path.dirname(home))
    pwd.getpwuid = lambda uid: pwd.struct_passwd(("demo", "x", uid, uid, "demo", home, "/bin/sh"))
    system = os.path.join(home, ".config", "compute", "system.json")
    os.makedirs(os.path.dirname(system))
    with open(system, "w", encoding="utf-8") as stream:
        json.dump({"version": 1, "hosts": {name: {"ssh": name + ".local", "os": "linux"} for name in BUSY}}, stream)
    os.chdir(home)
    sys.path[:0] = [os.path.join(ROOT, "gh-tools"), os.path.join(ROOT, "router")]


def probe(backend, *args, **kwargs):
    busy = BUSY[backend.name]
    return {"tools": [], "ncpu": CORES, "load": [busy] * 3, "cpu_busy": busy, "mem_free_pct": 70,
            "mem_used_pct": 30, "platform": "linux", "running": []}


def ssh(backend, command, timeout=20, **kwargs):
    if command.startswith("/bin/df -Pk ~"):
        return subprocess.CompletedProcess(command, 0, DISK, "")
    return subprocess.CompletedProcess(command, 255, "", "simulated host: no command runs")


def main(demo):
    with open(os.path.join(demo, ".ci", "factory.json"), encoding="utf-8") as stream:
        checks = json.load(stream)["gate"]["checks"]
    home = tempfile.mkdtemp(prefix="heavy-demo-")
    try:
        isolate(home)
        import gate_state
        import heavy
        import pr_gate
        results = {check["id"]: {"verdict": "pass"} for check in checks}
        state = gate_state.commit_state(gate_state.worst_verdict(results.values()))
        detail = gate_state.status_detail("PR 1", results, results.keys())
        print('   On a GitHub PR, the PR gate would post: %s %s "%s"' % (pr_gate.CONTEXT, state, detail))
        sys.argv = ["heavy", "where", *pr_gate.PLACEMENT, *checks[0]["run"]]
        out = io.StringIO()
        with mock.patch.object(heavy.SSHBackend, "probe", probe), mock.patch.object(heavy.SSHBackend, "_ssh", ssh), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
            code = heavy.main()
        pick = (out.getvalue().strip().splitlines() or [""])[-1].split(" ", 1)[0]
        if code or pick not in BUSY:
            sys.exit("preview: heavy where stopped (exit %s): %s" % (code, out.getvalue().strip()))
        print("   With 2 hosts (simulated busy cores: %s), %s would run on %s." % (
            ", ".join("%s %d of %d" % (name, busy, CORES) for name, busy in BUSY.items()), checks[0]["id"], pick))
    finally:
        os.chdir(ROOT)
        shutil.rmtree(home)


if __name__ == "__main__":
    main(*sys.argv[1:])
