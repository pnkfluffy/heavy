"""heavy host add and heavy project add: the two commands that write the system.json of a new fleet.

  heavy host add [NAME [USER@ADDR]] [--replace] [--offers ROLE,...]
  heavy project add [OWNER/REPO] [--replace] [-- CMD...]

Both run without a routing file. Both edit
~/.config/compute/system.json under the Heavy home with system_config.write: one atomic edit that keeps every
other byte and refuses a file inside a deployed release.

host add checks the host with one `ssh -o BatchMode=yes` call, the way heavy reaches every host (localhost too). It
never accepts a host key. It prints one fix line for each failed check and writes nothing then. The same row again
prints `already added`; another row for the same name needs --replace.

One case writes no system file: `heavy host add` with no argument on an account with no fleet, when a check of this
machine fails. It adds this machine as a local-only host (no_hosts.LOCAL_ONLY): heavy then runs each command here
directly, with no SSH. That first run prints no fix line; `heavy host add` again prints them. The next host that
passes its checks ends that mode.

The first host added over SSH, on an account with no fleet or a local-only host, keeps this machine in the fleet:
the same write adds the row "local": {"local": true}, and heavy then runs jobs here with no SSH
(router/local_host.py) or on the new host, by load. This machine joins only when it passes the same checks, run the
way heavy runs its jobs here; else the fix lines say why it stays out.

project add enrolls the repository of the checkout it runs in with `pipeline/cli.py enroll` (the repository ID and
default branch come from gh). When the system file has no pushers, it writes the gh login to pushers and, when the
file has no gate_publisher, to gate_publisher, and prints both. It never changes a list or a publisher that is set.
With CMD it writes a starter .ci/factory.json when the checkout has none, with the install step and the Node version
file that a Node command needs, and only when the engine accepts the result.
"""
import argparse
import importlib.util
import json
import os
import re
import shlex
import subprocess
import sys

import local_host
import no_hosts
import site_config

HERE = os.path.dirname(os.path.realpath(__file__))
CLI = os.path.join(os.path.dirname(HERE), "pipeline", "cli.py")
DEMO = os.path.join(os.path.dirname(HERE), "examples", "demo", "run.sh")
SYSTEM = os.path.join(site_config.REAL_HOME, ".config", "compute", "system.json")
SSH = "/usr/bin/ssh"
SSH_CONFIG = os.path.join(site_config.REAL_HOME, ".ssh", "config")
RSYNC = "/opt/homebrew/bin/rsync" if os.path.exists("/opt/homebrew/bin/rsync") else "/usr/bin/rsync"
OS_NAMES = {"Linux": "linux", "Darwin": "darwin"}
PROBE = ("uname -s; test -x /usr/bin/python3 && echo python3=yes; command -v git >/dev/null && echo git=yes; "
         "rsync --version 2>/dev/null | head -n 1")
STARTER = ".ci/factory.json"
LOCAL = "local"
SELF = ("localhost", "127.0.0.1", "::1")
LOCKFILES = (("package-lock.json", ["npm", "ci"]), ("npm-shrinkwrap.json", ["npm", "ci"]),
             ("pnpm-lock.yaml", ["pnpm", "install", "--frozen-lockfile"]),
             ("yarn.lock", ["yarn", "install", "--frozen-lockfile"]))
GITHUB = re.compile(r"^(?:git@github\.com:|ssh://git@github\.com/|https://(?:[^@/\s]+@)?github\.com/)"
                    r"([A-Za-z0-9-]+/[A-Za-z0-9._-]+?)(?:\.git)?/?$")


class Refused(Exception):
    """The command writes nothing; the text says what to do."""


def system():
    return site_config.system()


def shown(path):
    try:
        near = os.path.relpath(path)
    except OSError:
        near = ".."
    if not near.startswith(".."):
        return near
    home = site_config.REAL_HOME.rstrip("/") + "/"
    return "~/" + path[len(home):] if path.startswith(home) else path


def no_machine(system_path, state):
    if state == no_hosts.LOCAL_ONLY:
        return ("stopped: this needs an SSH host, and this machine is a local-only host (%s is missing)\n"
                "next: `heavy <cmd>` runs a command here; for SSH, run `heavy host add` again and fix what it prints"
                % shown(system_path))
    fix = ("run `heavy host add` first, or `heavy --local <cmd>` to run it here" if system_path == SYSTEM
           else "write it (template: config/system.example.json)")
    return ("stopped: no machine added yet (%s is missing)\n"
            "next: %s, or try the offline demo: sh %s" % (shown(system_path), fix, shown(DEMO)))


def tagged(text):
    return "\n".join("[heavy] " + line for line in str(text).splitlines() or [""])


def rsync_fix(line, where):
    found = re.search(r"\brsync\s+version\s+v?(\d+)\.(\d+)", line or "")
    if found and (int(found.group(1)), int(found.group(2))) >= (3, 1):
        return None
    return ("fix: install rsync 3.1 or later %s (macOS: `brew install rsync`; Linux: the rsync package); found: %s"
            % (where, (line or "none").strip()))


SSH_SERVER = ("start the SSH server (macOS: System Settings > General > Sharing > Remote Login; Linux: the "
              "openssh-server package)")
SSH_FIXES = (
    (("Connection refused",),
     SSH_SERVER + " on {target}; check the port (Port in ~/.ssh/config, default 22) and that no firewall blocks it"),
    (("Could not resolve hostname", "Name or service not known", "No route to host", "Connection timed out",
      "Operation timed out", "Network is unreachable"),
     "check the address of {target} (or its Host entry in ~/.ssh/config), that the machine is on and on this "
     "network, and that no firewall blocks the port"),
    (("Permission denied",), "add your public key to {target}: `ssh-copy-id {target}`"),
)


def ssh_fix(target, why):
    """The fix for the last error line of a failed `ssh target true`: by the error, else the first-contact steps."""
    for errors, fix in SSH_FIXES:
        if any(error in why for error in errors):
            return fix.format(target=target)
    if target.rsplit("@", 1)[-1] in SELF:
        return SSH_SERVER + " and add your public key to ~/.ssh/authorized_keys"
    return "run `ssh {0}` once to check and accept its host key, then `ssh-copy-id {0}`".format(target)


def probe(target):
    """(os or None, [fix line]): one BatchMode ssh call that reads uname, /usr/bin/python3, git and rsync."""
    if not os.path.isfile(SSH_CONFIG):
        return None, ["fix: create %s (it can be empty): heavy passes it to each ssh call (`mkdir -p ~/.ssh && "
                      "touch ~/.ssh/config`)" % SSH_CONFIG]
    return checked(target, [SSH, "-F", SSH_CONFIG, "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", target, PROBE],
                   lambda why: "fix: `ssh %s true` must work with no prompt (%s): %s" % (target, why, ssh_fix(target, why)),
                   "the PATH of a non-interactive ssh")


def this_machine():
    """(row or None, [fix line]): the system.json row of this machine as a local host, checked the way heavy runs
    its jobs here (router/local_host.py)."""
    kind, fixes = checked("this machine", local_host.argv(site_config.REAL_HOME) + [LOCAL, PROBE],
                          lambda why: "fix: heavy cannot run a command here in %s (%s)" % (site_config.REAL_HOME, why),
                          "the PATH of a login shell")
    return (None if fixes else {"local": True, "os": kind}), fixes


def checked(target, command, unreachable, path):
    """(os or None, [fix line]) of the PROBE that command runs on target; unreachable(why) is the fix when command
    cannot run it, and path names the PATH that the rsync check reads."""
    try:
        run = subprocess.run(command, capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.TimeoutExpired) as error:
        return None, [unreachable(str(error))]
    if run.returncode == 255:
        return None, [unreachable((run.stderr.strip().splitlines() or ["no answer"])[-1])]
    lines = run.stdout.splitlines()
    kernel = lines[0].strip() if lines else ""
    fixes = []
    if kernel not in OS_NAMES:
        fixes.append("fix: heavy runs jobs on Linux and macOS hosts; %s says `%s`" % (target, kernel or "nothing"))
    if "python3=yes" not in lines:
        fixes.append("fix: install /usr/bin/python3 on %s (macOS: `xcode-select --install`; Linux: the python3 "
                     "package)" % target)
    if "git=yes" not in lines:
        fixes.append("fix: install Git on %s (macOS: `xcode-select --install`; Linux: the git package)" % target)
    rsync = next((line for line in lines if "rsync" in line), None)
    fixes += filter(None, [rsync_fix(rsync, "on %s, on %s" % (target, path))])
    return OS_NAMES.get(kernel), fixes


def local_rsync_fix():
    try:
        line = subprocess.run([RSYNC, "--version"], capture_output=True, text=True, timeout=20).stdout
    except (OSError, subprocess.TimeoutExpired):
        line = ""
    return rsync_fix((line.splitlines() or [""])[0], "on this machine (%s)" % RSYNC)


def read_system():
    """The system file as written, {} when there is none."""
    try:
        system().refuse_release(SYSTEM)
    except system().Invalid as error:
        raise Refused(str(error)) from None
    try:
        data = system().read_json(SYSTEM)
    except FileNotFoundError:
        return {}
    problems = system().errors(data, system().read_json(system().SCHEMA))
    if problems:
        raise system().Invalid("%s: %s" % (SYSTEM, "; ".join(problems)))
    return data


def host_add(args):
    name = args.name or LOCAL
    target = args.target or (name if args.name else "localhost")
    if target.startswith("-"):
        raise Refused("%s is not an ssh address" % target)
    hosts = read_system().get("hosts") or {}
    old = hosts.get(name)
    if not args.name and (old or {}).get("local") and not args.replace:
        print("already added: %s (%s)" % (name, json.dumps(old)))
        return 0
    if old is not None and old.get("ssh") != target and not args.replace:
        raise Refused("%s is a host with another row (%s); --replace writes the new one"
                      % (name, json.dumps(old, sort_keys=True)))
    kind, fixes = probe(target)
    fixes += filter(None, [local_rsync_fix()])
    if fixes and args.state != no_hosts.FLEET and not (args.name or args.offers or args.replace):
        return local_only(fixes, args.state)
    if fixes:
        print("\n".join(fixes))
        raise Refused("%s not added: fix the lines above, then run this command again\n"
                      "no SSH server yet? try the offline demo: sh %s"
                      % (name, shown(DEMO)))
    row = {"ssh": target, "os": kind}
    if args.offers:
        row["offers"] = [offer.strip() for offer in args.offers.split(",") if offer.strip()]
    if old == row:
        print("already added: %s (%s)" % (name, json.dumps(row)))
        return 0
    if old is not None and not args.replace:
        raise Refused("%s is a host with another row (%s); --replace writes the new one"
                      % (name, json.dumps(old, sort_keys=True)))
    first = args.state != no_hosts.FLEET and name != LOCAL and target.rsplit("@", 1)[-1] not in SELF
    here, here_fixes = this_machine() if first else (None, [])
    system().write(SYSTEM, ([(("hosts", LOCAL), here)] if here else []) + [(("hosts", name), row)])
    print("added host %s to %s: %s" % (name, SYSTEM, json.dumps(row)))
    print("next: `heavy where <cmd>` shows the host that heavy picks; `heavy <cmd>` runs the command there")
    left = no_hosts.forget(os.path.dirname(SYSTEM))
    if here:
        print("this machine stays a job host as `%s`, with no SSH: heavy runs each job here or on %s, by load "
              "(to stop jobs here, set \"enabled\": false in its row)" % (LOCAL, name))
    elif here_fixes or left:
        print("%sheavy now runs jobs over SSH, on the hosts in %s only" % ("local-only mode ended: " if left else "",
                                                                          SYSTEM))
    if here_fixes:
        print("this machine is not a job host: %s" % "; ".join(here_fixes))
    return 0


def local_only(fixes, state):
    if state == no_hosts.LOCAL_ONLY:
        print("already added (local-only): `heavy <cmd>` %s" % no_hosts.ISOLATION)
        print("SSH is needed only for other machines and the PR gate. To switch to it, fix this, then run "
              "`heavy host add` again:")
        print("\n".join("  " + fix for fix in fixes))
        return 0
    no_hosts.remember(os.path.dirname(SYSTEM))
    print("added this machine as a local-only host: `heavy <cmd>` %s" % no_hosts.ISOLATION)
    print("next: cd to your project, then run `heavy <your test command>`, for example `heavy npm test`")
    print("other machines and the PR gate need SSH: run `heavy host add` again and it lists what this machine "
          "still needs")
    return 0


def git(root, *args):
    run = subprocess.run(["git", "-C", root, *args], capture_output=True, text=True)
    return run.stdout.strip() if run.returncode == 0 else None


def origin_repo(root):
    url = git(root, "remote", "get-url", "origin")
    found = GITHUB.search(url or "")
    if not found:
        raise Refused("name the repository (heavy project add OWNER/REPO): the origin remote of %s is %s, not a "
                      "GitHub repository" % (root, url or "missing"))
    return found.group(1)


def project_name(root, repo):
    """The project id: the one the checkout's project file names, else the repository name in the engine's form."""
    try:
        with open(os.path.join(root, STARTER), encoding="utf-8") as stream:
            named = json.load(stream).get("project")
    except (OSError, ValueError, AttributeError):
        named = None
    if isinstance(named, str) and named:
        return named
    name = re.sub(r"[^a-z0-9-]+", "-", repo.split("/")[1].lower()).strip("-")
    name = re.sub(r"^[^a-z]+", "", name)[:41]
    if not re.fullmatch(r"[a-z][a-z0-9-]{1,40}", name):
        raise Refused('%s gives no project id (a letter, then 1 to 40 of a-z 0-9 -): set "project" in %s'
                      % (repo, STARTER))
    return name


class Planned:
    """A folder tree with the files that project add will write, for the engine's check before it writes them."""

    def __init__(self, tree, extra):
        self.tree, self.extra, self.label = tree, extra, tree.label

    def exists(self, rel):
        return rel in self.extra or self.tree.exists(rel)

    def read(self, rel):
        return self.extra[rel] if rel in self.extra else self.tree.read(rel)

    def __getattr__(self, name):
        return getattr(self.tree, name)


def no_links(root, rel):
    """Refuse a file of the checkout that is, or is below, a symbolic link: a cloned repository could point it
    anywhere."""
    path = root
    for part in rel.split("/"):
        path = os.path.join(path, part)
        if os.path.islink(path):
            raise Refused("%s is a symbolic link: project add writes no file through a link" % path)


def gate_site():
    """The site file that the gate and heavy read (site_config.source)."""
    return site_config.source()


def local_node():
    try:
        out = subprocess.run(["node", "--version"], capture_output=True, text=True, timeout=20).stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        return None
    return out.lstrip("v") if re.fullmatch(r"v?\d+\.\d+\.\d+", out) else None


def starter(cli, root, name, command, branch, named):
    """(file text, {path: text} of the other new files): the smallest project file that runs command as the gate
    check, with what the engine asks for it: toolchain.install from the lock file, and .node-version from this
    machine's node when the tree names no Node version. Refused with the engine's problems when it still fails.
    named: the file carries the project id, for a checkout that no enrollment names."""
    words = [word for word in command if re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,63}", word)]
    check = {"id": words[-1] if words else "check", "run": command}
    head = {"version": 2, "project": name} if named else {"version": 2}
    data, extra = {**head, "type": "direct", "gate": {"checks": [check]}}, {}
    tree = cli.FolderTree(root)

    def problems():
        text = json.dumps(data, indent=2) + "\n"
        return text, cli.config.validate(Planned(tree, extra), name, text=text, branch=branch)[1]
    text, found = problems()
    toolchain = [p for p in found if p["code"] == "E-TOOLCHAIN"]
    if any(p["message"].endswith("/toolchain/install") for p in toolchain):
        install = next((argv for lock, argv in LOCKFILES if tree.exists(lock)), ["npm", "install"])
        data = {**head, "type": "direct", "toolchain": {"install": install}, "gate": data["gate"]}
    node = local_node() if any(p["message"].endswith(cli.config.NO_NODE) for p in toolchain) else None
    if node:
        extra[".node-version"] = node + "\n"
    text, found = problems()
    if found:
        lines = ["%s %s: %s" % (p["code"], p["at"], p["message"]) for p in found]
        if any(p["message"].endswith(cli.config.NO_NODE) for p in found):
            lines.append("fix: write the project's Node version to .node-version (for example 22), or install node")
        raise Refused("no %s written; the engine refuses the starter:\n%s" % (STARTER, "\n".join(lines)))
    return text, extra


def load_cli():
    spec = importlib.util.spec_from_file_location("heavy_pipeline_cli", CLI)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def gh_login():
    run = subprocess.run(["gh", "api", "user", "--jq", ".login"], capture_output=True, text=True)
    login = run.stdout.strip()
    if run.returncode != 0 or not login:
        raise Refused("gh gives no login (%s): run `gh auth login`" % (run.stderr.strip() or "no output"))
    return login


def write_starter(cli, root, name, args, named=False):
    path = os.path.join(root, STARTER)
    for rel in (STARTER, ".node-version"):
        no_links(root, rel)
    if os.path.exists(path) and not args.replace:
        print("kept %s (it exists; --replace writes the starter)" % path)
        return False
    text, extra = starter(cli, root, name, args.command, git(root, "symbolic-ref", "--short", "HEAD") or "main",
                          named)
    for rel, body in {**extra, STARTER: text}.items():
        os.makedirs(os.path.dirname(os.path.join(root, rel)), exist_ok=True)
        with open(os.path.join(root, rel), "w", encoding="utf-8") as stream:
            stream.write(body)
        print("wrote %s" % os.path.join(root, rel))
    return True


def starter_only(args, root):
    try:
        repo = args.repo or origin_repo(root)
    except Refused:
        repo = "local/" + os.path.basename(root)
    write_starter(load_cli(), root, project_name(root, repo), args, named=True)
    if args.state == no_hosts.FLEET:
        print("next: `heavy --local %s` runs the check on this machine" % shlex.join(args.command))
        print("to gate pull requests: `heavy host add`, then `heavy project add` again in this checkout")
    else:
        print("next: `heavy gate` runs the gate of this checkout on this machine, now")
        print("to gate PRs: GitHub, an SSH host (`heavy host add NAME USER@ADDR`), then `heavy project add` here")
    return 0


def project_add(args):
    if not os.path.isfile(SYSTEM) and not args.command:
        raise Refused(no_machine(SYSTEM, args.state))
    root = git(os.getcwd(), "rev-parse", "--show-toplevel")
    if root is None:
        raise Refused("run heavy project add in a Git checkout of the project")
    if not os.path.isfile(SYSTEM):
        return starter_only(args, root)
    read_system()
    site = os.path.join(os.path.dirname(SYSTEM), site_config.NAME)
    used = system().sibling(gate_site())
    if used is None or os.path.realpath(used) != os.path.realpath(SYSTEM):
        raise Refused("the gate reads its settings from %s, not from %s: remove that file (or unset "
                      "COMPUTE_SITE_CONFIG), then run this again" % (gate_site(), SYSTEM))
    repo = args.repo or origin_repo(root)
    name = project_name(root, repo)
    cli = load_cli()
    if args.command and write_starter(cli, root, name, args):
        print("commit and push them: the gate reads %s at the tip of the base branch" % STARTER)
    code = cli.main(["enroll", repo, "--site", site, "--project", name, "--tree", root]
                    + (["--replace"] if args.replace else []))
    if code:
        return code
    data = system().read_json(SYSTEM)
    if not data.get("pushers"):
        login = gh_login()
        edits = [(("pushers",), [login])]
        if "gate_publisher" not in data:
            edits.append((("gate_publisher",), login))
        system().write(SYSTEM, edits)
        print("pushers: [%s] (the gate serves the pushes and PRs of these GitHub logins only)" % json.dumps(login))
        if len(edits) > 1:
            print("gate_publisher: %s (only the ci-cd/gate statuses that this login posts count)" % json.dumps(login))
    return 0


def parser():
    top = argparse.ArgumentParser(prog="heavy", description="Add a job host or a project to the system file %s."
                                  % SYSTEM)
    sub = top.add_subparsers(dest="noun", required=True)
    host = sub.add_parser("host").add_subparsers(dest="verb", required=True).add_parser(
        "add", help="add a job host (default: this machine as local at localhost)")
    host.add_argument("name", nargs="?", metavar="NAME")
    host.add_argument("target", nargs="?", metavar="USER@ADDR", help="the ssh address (default: NAME, or localhost)")
    host.add_argument("--offers", metavar="ROLE,...", help="the roles the host offers besides compute and generic")
    host.add_argument("--replace", action="store_true", help="write over another row of the same name")
    host.set_defaults(func=host_add)
    project = sub.add_parser("project").add_subparsers(dest="verb", required=True).add_parser(
        "add", help="enroll the repository of this checkout; with -- CMD, write a starter .ci/factory.json")
    project.add_argument("repo", nargs="?", metavar="OWNER/REPO", help="default: the origin remote")
    project.add_argument("--replace", action="store_true", help="write over another row or the project file")
    project.set_defaults(func=project_add)
    return top


def main(argv, state):
    argv, command = (argv[:argv.index("--")], argv[argv.index("--") + 1:]) if "--" in argv else (argv, [])
    args = parser().parse_args(argv)
    args.command, args.state = command, state
    try:
        if command and args.noun != "project":
            raise Refused("only heavy project add takes -- CMD")
        return args.func(args)
    except system().Invalid as error:
        return system().cli_error(error)
    except (Refused, ValueError, OSError, RuntimeError, TypeError, AttributeError) as error:
        sys.stdout.flush()
        print(tagged(error), file=sys.stderr)
        return 1
