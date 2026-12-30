import os
import pwd


def heavy_home() -> str:
    override = (os.environ.get("HEAVY_HOME") or "").strip()
    if override:
        return os.path.abspath(override)
    try:
        return pwd.getpwuid(os.getuid()).pw_dir
    except KeyError:
        if not os.environ.get("HOME"):
            raise
        return os.path.expanduser("~")
