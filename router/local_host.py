"""This machine as a job host with no SSH: a system.json host row with "local": true (routing backend "local").

argv() is the program that takes the place of `ssh HOST`. Heavy puts the host name and the remote command after it,
as it does for ssh, and rsync puts them after its -e program. The host name is dropped and the command runs in the
account's login shell, in the Heavy home, with the environment that sshd gives a fresh login: the job sees what it
would see on an SSH host, not the caller's environment.
"""
import os
import pwd
from typing import Optional

from remote.heavy_home import heavy_home

SHELL = 'cd "$0" || exit 255; shift; exec "$SHELL" -c "$*"'
PATH = ("/usr/local/bin", "/usr/bin", "/bin", "/usr/sbin", "/sbin")
HOMEBREW = "/opt/homebrew/bin"


def login_env() -> dict[str, str]:
    account = pwd.getpwuid(os.getuid())
    path = ((HOMEBREW,) if os.path.isdir(HOMEBREW) else ()) + PATH
    env = {"HOME": account.pw_dir, "USER": account.pw_name, "LOGNAME": account.pw_name,
           "SHELL": account.pw_shell or "/bin/sh", "PATH": ":".join(path)}
    if lang := os.environ.get("LANG"):
        env["LANG"] = lang
    if os.environ.get("HEAVY_HOME"):
        env["HEAVY_HOME"] = heavy_home()
    return env


def argv(home: Optional[str] = None) -> list[str]:
    return (["/usr/bin/env", "-i"] + ["%s=%s" % item for item in sorted(login_env().items())]
            + ["/bin/sh", "-c", SHELL, home or heavy_home()])
