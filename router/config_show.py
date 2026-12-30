"""`heavy config show [KEY]`: the routing config that heavy uses, one leaf per line as `path = JSON`.
The values come from heavy.load_cfg itself. `heavy config sources [KEY]` ends each line with `  [layer]`, the last
load_cfg step that set or changed the leaf (the site's routing file, its callers overlay, the platform, the project
stages). KEY keeps the leaves at or under one path."""
import difflib
import json
import shlex
import sys
from collections.abc import Sequence
from typing import Protocol, cast

Trace = list[tuple[str, object]]


class ConfigLoader(Protocol):
    def load_cfg(self, trace: Trace, /) -> object: ...

MISSING = object()


def leaves(value: object, path: str = "") -> dict[str, object]:
    """{path: value} of every leaf; an empty object or list is a leaf too."""
    if isinstance(value, dict) and value:
        children = ((f"{path}.{key}" if path else str(key), child)
                    for key, child in cast(dict[object, object], value).items())
    elif isinstance(value, list) and value:
        children = ((f"{path}[{index}]", child) for index, child in enumerate(cast(list[object], value)))
    else:
        return {path: value}
    return {leaf: item for key, child in children for leaf, item in leaves(child, key).items()}


def sources(trace: Trace) -> list[tuple[str, object, str]]:
    """[(path, value, source)] of the last layer of trace, each leaf with the last layer that set or changed it."""
    layers = [(source, leaves(cfg)) for source, cfg in trace]
    changed = {path: source for (_, before), (source, after) in zip(layers, layers[1:])
               for path, value in after.items() if before.get(path, MISSING) != value}
    return [(path, value, changed.get(path, layers[0][0])) for path, value in layers[-1][1].items()]


def under(path: str, key: str) -> bool:
    return not key or path == key or path.startswith((key + ".", key + "["))


def main(heavy: ConfigLoader, args: Sequence[str]) -> int:
    """args: show|sources [KEY]."""
    if len(args) not in (1, 2) or args[0] not in ("show", "sources") or any(arg.startswith("-") for arg in args):
        print("usage: heavy config show|sources [KEY]", file=sys.stderr)
        return 2
    show_source = args[0] == "sources"
    key = args[1] if len(args) == 2 else ""
    trace: Trace = []
    heavy.load_cfg(trace)
    settings = sources(trace)
    rows = [row for row in settings if under(row[0], key)]
    if not rows:
        paths = [path for path, _, _ in settings if path.isprintable() and not path.startswith("-")]
        close = difflib.get_close_matches(key, paths, n=1, cutoff=0.8)
        hint = " " + shlex.quote(close[0]) if close else ""
        print(f"No matching setting. Try heavy config {args[0]}{hint}", file=sys.stderr)
        return 1
    for path, value, origin in rows:
        line = "%s = %s" % (path, json.dumps(value, sort_keys=True))
        print("%s  [%s]" % (line, origin) if show_source else line)
    return 0
