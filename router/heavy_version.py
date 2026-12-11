"""The one-line version for `heavy --version`: the commits of the VERSION file beside router/. It reads no config,
so `router/heavy.py` and the launcher `router/cli/heavy.py` answer `--version` before they import the modules that
read the site and fleet config."""
import os


def version_line():
    try:
        with open(os.path.join(os.path.dirname(os.path.dirname(os.path.realpath(__file__))), "VERSION")) as stream:
            words = stream.read().split()
    except OSError:
        return "heavy (no VERSION file)"
    return " ".join(["heavy"] + [word[:12] for word in words])
