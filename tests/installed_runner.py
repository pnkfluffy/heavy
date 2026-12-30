"""The remote runner as heavy installs it: cr_remote.py with the site values embedded (heavy.runner_body)."""
import errno
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SOURCE = os.path.join(ROOT, "router", "remote", "cr_remote.py")
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy  # noqa: E402


def install(path, source=SOURCE):
    """Write the installed runner to path."""
    source = os.fspath(source)
    if not source:
        raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), source)
    text = heavy.runner_body(source)
    with open(path, "w") as stream:
        stream.write(text)
