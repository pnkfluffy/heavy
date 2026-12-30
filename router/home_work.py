"""The agent home's caller-side copy scope."""
from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys
import time
from collections.abc import Sequence
from contextlib import suppress

AGENT_SLICE = "user-1001.slice"


def caller_in_agent_slice() -> bool:
    with suppress(OSError):
        groups = Path("/proc/self/cgroup").read_text().splitlines()
        return any(AGENT_SLICE in group.split(":", 2)[-1].split("/") for group in groups)
    return False


def copy_scope_argv(argv: Sequence[str]) -> list[str]:
    """Preserve the command's credentials, cwd, stdio and environment."""
    return [sys.executable, str(Path(__file__).resolve()), *argv]


ROOT_HELPER = "/usr/local/libexec/heavy/root-helper"


def exec_in_copy_scope(argv: list[str] | tuple[str, ...]) -> None:
    """Try to enter the CI scope, then run the copy even if scope setup fails."""
    pid = str(os.getpid())
    suffix = f".slice/cr-copyin-{pid}.scope"
    with suppress(OSError, subprocess.SubprocessError):
        subprocess.run(["sudo", "-n", ROOT_HELPER, "copy-scope", pid],
                       stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, timeout=7, check=True)
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            if Path("/proc/self/cgroup").read_text().strip().endswith(suffix):
                break
            time.sleep(0.05)
    os.execvp(argv[0], argv)


if __name__ == "__main__":
    raise SystemExit(exec_in_copy_scope(sys.argv[1:]))
