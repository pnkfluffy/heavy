"""The node need: a job runs the exact Node release its tree declares, on a host where that release starts.

declared reads the declaration (cr_remote.read_node_spec; strict: the first .node-version or .nvmrc from the job
folder up to the tree root decides even when it is empty, then engines.node), the project config overrides it,
and node_pin accepts only one exact release. The job then needs the probe node@<release>. The legacy
need node22-path implies node only where the tree or the project config declares a Node, until its callers stop
sending it: the land tool's own suite asks for the keg from a tree that declares none."""

from collections.abc import Callable, Collection, Mapping
import os
import re
import subprocess
from typing import Optional, cast

Git = Callable[..., "subprocess.CompletedProcess[str]"]

RELEASE = re.compile(r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)")   # no leading zeros: the probe path is v<pin>


class NodePinError(ValueError):
    """What a tree declares that the node need refuses."""


def node_pin(spec: Optional[str]) -> str:
    """The exact release X.Y.Z. Raises NodePinError for no declaration, an empty file, a path, a range or an alias:
    each would otherwise run some other installed Node."""
    if spec is None:
        raise NodePinError("the tree declares no Node (.node-version, .nvmrc or engines.node)")
    text = spec.strip()
    if not text:
        raise NodePinError("the tree's .node-version or .nvmrc is empty")
    if RELEASE.fullmatch(text.removeprefix("v")):
        return text.removeprefix("v")
    raise NodePinError(("Node %r is not an exact release X.Y.Z; the node need refuses paths, ranges and aliases such " +
                        "as lts/*") % text[:80])


def declared(root: str, cwd: str, override: Optional[str], ref: Optional[Mapping[str, object]] = None, git: Optional[Git] = None, strict: bool = False) -> Optional[str]:
    """The job's Node declaration: override (the project config's version), else the tree's. A --remote-ref job
    (ref) reads the files from its inputs or, through git (heavy's ref_job_git), from its commit."""
    from remote import cr_remote

    def read_from_ref(path: str) -> Optional[str]:
        relative = os.path.relpath(path, root)
        for entry in cast("list[dict[str, object]]", cast(Mapping[str, object], ref).get("inputs", ())):
            if entry["path"] == relative:
                return cast(bytes, entry["data"]).decode("utf-8")
        blob = cast(Git, git)(root, "show", cast(str, cast(Mapping[str, object], ref)["commit"]) + ":" + relative)
        return blob.stdout if blob.returncode == 0 else None

    return override or cast("Callable[..., Optional[str]]", cr_remote.read_node_spec)(root, cwd, read_from_ref if ref else None, strict=strict)


def job_node(requirements: Collection[str], root: str, cwd: str, override: Optional[str], ref: Optional[Mapping[str, object]] = None, git: Optional[Git] = None, cache_only: bool = False) -> tuple[Optional[str], Optional[str]]:
    """(pin, Node requirement of the job record and the runner header). A job with the node need gets its exact
    pin, and anything else is refused (SystemExit); other jobs keep node_cache_only's reading."""
    strict = "node" in requirements or "node22-path" in requirements
    if not (strict or cache_only):
        return None, None
    spec = declared(root, cwd, override, ref, git, strict=strict)
    try:
        pin = need(requirements, spec)
    except NodePinError as error:
        raise SystemExit("[heavy] refused: the node need runs the exact Node the tree declares: %s" % error)
    return pin, pin or (spec if cache_only else None)


def inventory(base: str) -> dict[str, list[str]]:
    """The releases under base/node whose node and npm are installed, as a host probe reports them."""
    from remote import cr_remote
    return {"node_versions": cast("Callable[..., list[str]]", cr_remote.installed_node_versions)(os.path.join(base, "node"), ("node", "npm"))}


def per_host(spec: Optional[str]) -> bool:
    """A declaration that names no exact release (a range, an alias, a path): the release it runs depends on the
    host, so a pass under it stands for no other run."""
    return bool(spec) and not RELEASE.fullmatch(spec.strip().removeprefix("v"))


def need(requirements: Collection[str], spec: Optional[str]) -> Optional[str]:
    """The exact release a job must run, or None when it has no node need: it asks for node, or for node22-path
    from a tree that declares something (spec is not None). Raises NodePinError as node_pin does."""
    return node_pin(spec) if "node" in requirements or ("node22-path" in requirements and spec is not None) else None


def node_probe(version: str) -> dict[str, object]:
    """The capability probe of one exact release in the runner cache: its node reports that release and its npm
    starts under it."""
    return {"cmd": ('d="$BASE/node/v%s/bin" && test "$("$d/node" -p process.versions.node)" = %s ' +
                    '&& PATH="$d:$PATH" "$d/npm" --version >/dev/null') % (version, version),
            "requires_any": ["node"], "node_pin": version}
