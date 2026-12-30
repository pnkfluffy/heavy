"""Select the mini and lease-provider Git seed delta."""
from collections.abc import Callable, Collection, Container, Iterable, Mapping, Sequence
from contextlib import suppress
import fnmatch
import functools
import glob
import hashlib
import hmac
import io_state
import json
import os
from remote.heavy_home import heavy_home
import re
import shlex
import socket
import stat
import subprocess
from typing import Optional, cast

Git = Callable[..., "subprocess.CompletedProcess[bytes]"]
Marker = dict[str, object]

SEED_MARKER = ".heavy-seed.json"
MARKER_VERSION = "heavy-seed-v1"
DEFAULT_COMPARISON_REF = "refs/remotes/origin/main"
# Markers without heavy's signature: "refuse" (default) or "commit" (accepted when they name a 40-hex commit that
# the named work tree's repository has). heavy sets it from sync.seed_marker_unsigned of its config.
UNSIGNED_POLICY = {"mode": "refuse"}


def fallback_mirror_key(git_dir: str, commit: str, declared: str) -> str:
    """Use the declared repository or one disposable mirror for the caller's Git store."""
    if re.fullmatch(r"[A-Za-z0-9._-]{1,80}__[A-Za-z0-9._-]{1,120}", declared) and ".." not in declared:
        return declared
    try:
        store = os.stat(git_dir)
    except OSError:
        return "remote-ref__" + commit
    identity = "%s\0%s\0%d\0%d" % (socket.gethostname(), git_dir, store.st_dev, store.st_ino)
    return "remote-ref__" + hashlib.sha1(os.fsencode(identity)).hexdigest()


SEED_CONNECT_TIMEOUT = re.compile(r"^ssh: connect to host \S+ port \d+: (?:Connection|Operation) timed out\s*$", re.M)


class CopySeedConnectTimeout(RuntimeError):
    """SSH timed out before the remote seed command started."""


def check_seed_reply(reply: "subprocess.CompletedProcess[str]", action: str, banner_timeout: Callable[[str], object]) -> None:
    """Raise CopySeedConnectTimeout when SSH timed out before the seed command started, RuntimeError on another failure."""
    if reply.returncode == 255 and (banner_timeout(reply.stderr) or SEED_CONNECT_TIMEOUT.search(reply.stderr)):
        raise CopySeedConnectTimeout("git seed SSH connection timed out")
    if reply.returncode:
        raise RuntimeError("%s failed (ssh %d): %s" % (action, reply.returncode, " ".join(reply.stderr.split())[-300:]))


class RemoteRefRefused(Exception):
    """A --remote-ref job ends closed (heavy exit 75, `reason=<reason>`), with no fallback
    upload and no retry on another host. Not a RuntimeError: heavy's copy-in retry loop must not catch it."""
    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__("%s: %s" % (reason, detail))
        self.reason: str = reason
        self.detail: str = detail


class NeverSyncRefused(RemoteRefRefused):
    """A local copy-policy decision that cannot change on another runner."""


PROMISOR_ERROR_RE = re.compile(r"promisor|could not read username|unable to read [0-9a-f]{40,64}|missing object", re.I)


def is_promisor_error(text: str) -> bool:
    return bool(PROMISOR_ERROR_RE.search(text or ""))


def _local_git(root: str, *args: str, timeout: int = 30) -> "subprocess.CompletedProcess[bytes]":
    env = dict(git_copy_env(), GIT_TERMINAL_PROMPT="0")
    return subprocess.run(["git", "-C", root, *args], capture_output=True, timeout=timeout, env=env)


def is_partial_clone(root: str) -> bool:
    """True when root is a partial clone or still carries promisor packs on disk."""
    with suppress(OSError, subprocess.SubprocessError):
        cfg = _local_git(root, "config", "--local", "--get-regexp",
                         r"^remote\..*\.(promisor|partialclonefilter)$|^extensions\.partialclone$")
        if cfg.returncode == 0 and cfg.stdout.strip():
            return True
        common = _local_git(root, "rev-parse", "--path-format=absolute", "--git-common-dir")
        if common.returncode == 0 and (path := common.stdout.decode("utf-8", "surrogateescape").strip()):
            if glob.glob(os.path.join(path, "objects", "pack", "*.promisor")):
                return True
    return False


def partial_clone_remote(root: str) -> str:
    with suppress(OSError, subprocess.SubprocessError):
        cfg = _local_git(root, "config", "--local", "--get-regexp",
                         r"^remote\..*\.(promisor|partialclonefilter)$")
        if cfg.returncode == 0:
            for line in cfg.stdout.decode("utf-8", "replace").splitlines():
                key = line.split(None, 1)[0]
                if key.startswith("remote.") and key.count(".") >= 2:
                    return key.split(".", 2)[1]
    return "origin"


def partial_clone_repair_command(root: str) -> str:
    remote = partial_clone_remote(root)
    return "git -C %s fetch --refetch --no-filter %s" % (shlex.quote(os.path.abspath(root)), shlex.quote(remote))


def partial_clone_detail(root: str) -> str:
    return "%s is a partial Git clone missing objects needed for copy-in; run: %s" % (
        os.path.abspath(root), partial_clone_repair_command(root))


def check_partial_clone_objects(root: str, head: str, comparison_refs: Optional[Mapping[str, str]] = None) -> None:
    """Refuse a partial clone locally when objects needed for copy-in are missing."""
    if not is_partial_clone(root):
        return
    tips = sorted(set((comparison_refs or {}).values()))
    checks: list[list[str]] = [["rev-list", "--objects", "--missing=print", "--no-walk", head, *tips]]
    for tip in tips:
        checks.append(["rev-list", "--objects", "--missing=print", head, "^" + tip])
    for argv in checks:
        try:
            result = _local_git(root, *argv, timeout=30)
        except (OSError, subprocess.SubprocessError) as error:
            raise NeverSyncRefused("git_partial_clone", partial_clone_detail(root)) from error
        if result.returncode != 0 or any(line.startswith(b"?") for line in result.stdout.splitlines()):
            raise NeverSyncRefused("git_partial_clone", partial_clone_detail(root))


def is_config_source(key: str) -> bool:
    return key in ("GIT_CONFIG", "GIT_CONFIG_PARAMETERS", "GIT_CONFIG_COUNT", "GIT_CONFIG_SYSTEM", "GIT_CONFIG_GLOBAL",
                   "GIT_CONFIG_NOSYSTEM") or key.startswith(("GIT_CONFIG_KEY_", "GIT_CONFIG_VALUE_"))


def git_copy_env() -> dict[str, str]:
    excluded = set("GIT_DIR GIT_WORK_TREE GIT_COMMON_DIR GIT_INDEX_FILE GIT_OBJECT_DIRECTORY GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_NAMESPACE GIT_GRAFT_FILE GIT_REPLACE_REF_BASE "
                   "GIT_SHALLOW_FILE GIT_PREFIX GIT_IMPLICIT_WORK_TREE GIT_DISCOVERY_ACROSS_FILESYSTEM GIT_LITERAL_PATHSPECS GIT_GLOB_PATHSPECS GIT_NOGLOB_PATHSPECS GIT_ICASE_PATHSPECS".split())
    return {**{k: v for k, v in os.environ.items() if k not in excluded and not is_config_source(k)}, "GIT_OPTIONAL_LOCKS": "0", "GIT_NO_REPLACE_OBJECTS": "1"}


def caller_ignore_env() -> dict[str, str]:
    """git_copy_env() plus the caller's Git config sources, for the untracked listing only: the caller's
    core.excludesFile (or Git's default for it) ignores the same files as before, and the root and the
    never-sync tree checks never see the caller's config."""
    return dict(git_copy_env(), **{key: value for key, value in os.environ.items() if is_config_source(key)})


CREDENTIAL_GLOBS: tuple[str, ...] = (
    ".env", ".env.*", ".envrc", ".npmrc", ".netrc", ".git-credentials", ".pypirc", "kubeconfig", ".kube",
    ".docker/config.json", ".aws/credentials", ".aws/config", ".gem/credentials", "id_rsa*", "id_ed25519*",
    "id_ecdsa*", "*.pem", "*.key", "*.p12", "*.pfx", "credentials*.json", "service-account*.json",
)


@functools.lru_cache(maxsize=64)
def never_sync_matchers(patterns: tuple[str, ...]) -> list[tuple[int, re.Pattern[str]]]:
    """(parts, one expression) for the patterns of each length: "*.pem" has one part, "folder/name" two."""
    return [(width, re.compile("|".join(fnmatch.translate(one) for one in patterns if one.count("/") + 1 == width)))
            for width in sorted({one.count("/") + 1 for one in patterns})]


def never_sync_pattern(parts: Iterable[str], patterns: Iterable[str]) -> Optional[str]:
    """A pattern that matches one path part, or a run of parts when the pattern has a "/"; else None."""
    names, known = tuple(parts), tuple(patterns)
    runs = ("/".join(names[start:start + width]) for width, matcher in never_sync_matchers(known)
            for start in range(len(names) - width + 1) if matcher.match("/".join(names[start:start + width])))
    return next((one for run in runs for one in known if fnmatch.fnmatchcase(run, one)), None)


def _marker_key(create: bool) -> Optional[bytes]:
    """heavy's per-user marker key (32 random bytes, mode 0600, in the state folder); None when absent and not create."""
    folder = os.environ.get("HEAVY_STATE_DIR") or os.path.join(heavy_home(), ".cache", "heavy")
    path = os.path.join(folder, "seed-marker.key")
    for _ in range(2):
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
        except FileNotFoundError:
            if not create:
                return None
        else:
            with os.fdopen(fd, "rb") as stream:
                st = os.fstat(stream.fileno())
                if st.st_uid != os.getuid() or stat.S_IMODE(st.st_mode) & 0o077:
                    raise OSError("seed marker key %s is not private to this user" % path)
                key = stream.read()
            if len(key) != 32:
                raise OSError("seed marker key %s is invalid" % path)
            return key
        os.makedirs(folder, mode=0o700, exist_ok=True)
        st = os.lstat(folder)
        if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid() or stat.S_IMODE(st.st_mode) & 0o077:
            raise OSError("heavy state folder %s is not a private directory of this user" % folder)
        with suppress(FileExistsError), os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600), "wb") as stream:
            stream.write(os.urandom(32))
    raise OSError("seed marker key %s is unavailable" % path)


def _marker_mac(key: bytes, root: str, worktree: object, commit: object) -> str:
    message = json.dumps([MARKER_VERSION, os.path.realpath(root), worktree, commit]).encode()
    return hmac.new(key, message, hashlib.sha256).hexdigest()


def write_seed_marker(root: str, worktree: str, commit: Optional[str] = None) -> Marker:
    """Write <root>/.heavy-seed.json for a snapshot folder root built from the Git work tree worktree (at commit, or
    its HEAD). The marker carries heavy's signature for this folder, so only markers heavy wrote are used."""
    worktree = os.path.realpath(worktree)
    if not os.path.isdir(worktree) or not os.path.lexists(os.path.join(worktree, ".git")):
        raise ValueError("%s is not a Git work tree" % worktree)
    if commit is not None and not re.fullmatch(r"[0-9a-f]{40}", str(commit)):
        raise ValueError("commit must be 40 lowercase hex characters")
    if os.path.lexists(os.path.join(root, ".git")):
        raise ValueError("%s is a Git work tree; it needs no seed marker" % root)
    marker: Marker = {"worktree": worktree, "commit": commit, "writer": "heavy",
                      "mac": _marker_mac(cast(bytes, _marker_key(True)), root, worktree, commit)}
    io_state.write_atomic(os.path.join(root, SEED_MARKER), (json.dumps(marker) + "\n").encode(), mode=0o644)
    return marker


def _has_commit(worktree: str, commit: str) -> bool:
    with suppress(OSError, subprocess.SubprocessError):
        return subprocess.run(["git", "-C", worktree, "cat-file", "-e", commit + "^{commit}"], capture_output=True,
                              timeout=30, env=dict(os.environ, GIT_OPTIONAL_LOCKS="0")).returncode == 0
    return False


def marker_signed(root: str, marker: Mapping[str, object]) -> bool:
    """True when marker carries heavy's signature for the folder root (see write_seed_marker)."""
    if not isinstance(mac := marker.get("mac"), str):
        return False
    try:
        key = _marker_key(False)
    except OSError:
        return False
    return bool(key) and hmac.compare_digest(mac, _marker_mac(key, root, marker.get("worktree"), marker.get("commit")))


def seed_marker(root: str) -> Optional[Marker]:
    """Snapshot interface for non-git folders: a file <root>/.heavy-seed.json {"worktree": "<git worktree the snapshot
    was built from>", "commit": "<sha, optional, default its HEAD>"} lets heavy check the snapshot's paths out of a Git
    mirror and send only files whose content differs. Only a marker that heavy wrote for this folder is used
    (write_seed_marker, `heavy seed-marker`); an unsigned one only under UNSIGNED_POLICY "commit".
    -> dict or None (git roots never use a marker). Shared by the mini seed (heavy.py) and a lease provider's seed."""
    try:
        if os.path.lexists(os.path.join(root, ".git")):
            return None
        with open(os.path.join(root, SEED_MARKER)) as stream:
            marker = cast(Marker, json.load(stream))
        if not isinstance(marker.get("worktree"), str) or not marker["worktree"]:
            return None
        worktree = os.path.realpath(cast(str, marker["worktree"]))
        if not os.path.isdir(worktree) or not os.path.lexists(os.path.join(worktree, ".git")):
            return None
        commit = marker.get("commit")
        if commit is not None and not re.fullmatch(r"[0-9a-f]{40}", str(commit)):
            return None
        if "mac" in marker:
            if marker["worktree"] != worktree or not marker_signed(root, marker):
                return None
        elif not (UNSIGNED_POLICY.get("mode") == "commit" and commit and _has_commit(worktree, cast(str, commit))):
            return None
        return {"worktree": worktree, "commit": commit}
    except (OSError, ValueError, TypeError, AttributeError):
        return None


def marker_unsigned_problem(root: str) -> Optional[str]:
    """The reason a readable marker is refused for its signature, or None."""
    try:
        with open(os.path.join(root, SEED_MARKER)) as stream:
            marker = cast("Optional[Marker]", json.load(stream))
    except (OSError, ValueError):
        return None
    if not isinstance(marker, dict):
        return None
    if "mac" in marker:
        return None if marker_signed(root, marker) else "seed marker signature does not match this folder (write it with `heavy seed-marker`)"
    if UNSIGNED_POLICY.get("mode") != "commit":
        return "seed marker is not signed by heavy (write it with `heavy seed-marker`)"
    return None if marker.get("commit") else "unsigned seed marker names no commit"


def never_sync_git(git: Git, commit: str, *args: object, names: bool = False, **kwargs: object) -> bytes:
    try:
        output = git(*args, timeout=300, **kwargs).stdout
        if names and output and not output.endswith(b"\0"):
            raise ValueError("incomplete Git path listing")
        return output
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        raise NeverSyncRefused("git_history_unverifiable", f"cannot check {commit} against sync.never_sync_globs") from error


def never_sync_tree(git: Git, commit: str, tree: object) -> list[tuple[bytes, bytes, bytes]]:
    """(mode, oid, path) for every tree and file of <tree>, listed from the top whatever the root's subdirectory."""
    entries: list[tuple[bytes, bytes, bytes]] = []
    for entry in never_sync_git(git, commit, "ls-tree", "--full-tree", "-r", "-t", "-z", tree, names=True).split(b"\0")[:-1]:
        meta, tab, path = entry.partition(b"\t")
        fields = meta.split()
        if not tab or len(fields) != 3:
            raise NeverSyncRefused("git_history_unverifiable", f"cannot read the Git path listing of {commit}")
        entries.append((fields[0], fields[2], path))
    return entries


_DIFF_ENTRY = re.compile(rb":[0-7]{6} (?:000000 [0-9a-f]{40,64} 0{40,64} D|160000 [0-9a-f]{40,64} "
                           rb"[0-9a-f]{40,64} [AMT]|(?:04[0-7]{4} [0-9a-f]{40,64} (?=([0-9a-f]{40,64}))|(?!000000)[0-7]{6} [0-9a-f]{40,64} )([0-9a-f]{40,64}) [AMT])\0([^\0]+)\0")
_RECURSIVE: tuple[tuple[str, ...], re.Pattern[bytes]] = (("-r", "-t"), re.compile(b""))
_FLAT: tuple[tuple[str, ...], re.Pattern[bytes]] = ((), re.compile(rb"(?::000000 (?!000000)[0-7]{6} 0{40,64} [0-9a-f]{40,64} A\0[^\0/]+\0)*"))


def _diff_chunk(git: Git, pairs: Sequence[tuple[bytes, bytes, str, bytes]], skip: Container[Optional[bytes]], policy: tuple[str, Collection[str], bytes], spec: tuple[tuple[str, ...], re.Pattern[bytes]] = _RECURSIVE) -> set[bytes]:
    head, never_sync, check_empty = policy
    raw = never_sync_git(git, pairs[0][2], "diff-tree", "--stdin", *spec[0], "-z", "--no-renames", "--no-relative", "--ignore-submodules=none", "--no-abbrev", input=b"".join(p + b" " + t + b"\n" for p, t, _, _ in pairs))
    shipped, pos = set[bytes](), 0
    trees: dict[Optional[bytes], tuple[str, bytes]] = {None: ("", b"")}
    for prev, tree, commit, prefix in pairs:
        if not raw.startswith(header := prev + b" " + tree + b"\n", pos):
            raise NeverSyncRefused("git_history_unverifiable", f"cannot read the Git path listing of {commit}")
        pos = cast(re.Match[bytes], spec[1].match(raw, pos + len(header))).end()
        while (match := _DIFF_ENTRY.match(raw, pos)) is not None:
            tree_oid, oid, path, pos = match.group(1), match.group(2), match.group(3), match.end()
            if oid not in skip:
                refuse_never_sync(head, commit, (prefix + path,), never_sync)
                shipped.add(oid)
                trees.setdefault(tree_oid, (commit, path + b"/"))
        shipped.add(tree)
        trees.setdefault(tree, (commit, b""))
    if pos != len(raw):
        raise NeverSyncRefused("git_history_unverifiable", f"cannot read the Git path listing of {pairs[-1][2]}")
    trees.pop(None, None)
    if check_empty:
        _diff_chunk(git, [(check_empty, cast(bytes, t), c, pfx) for t, (c, pfx) in trees.items()], skip, (head, never_sync, b""), _FLAT)
    return shipped


def snapshot_objects(git: Git, head: str, roots: Mapping[bytes, str], exclude: Optional[bytes], never_sync: Collection[str]) -> set[bytes]:
    """Trees and files of each root tree (tree -> commit) that <exclude> lacks. The never-sync check reads the
    listing that names these objects, so the pack holds only objects whose paths passed the check."""
    excluded: set[Optional[bytes]] = {None, exclude, *(oid for _, oid, _ in never_sync_tree(git, head, exclude))} if exclude else {None}
    ordered = [tree for tree in sorted(roots, key=lambda tree: roots[tree] != head) if tree not in excluded]
    if not ordered:
        return set()
    empty = never_sync_git(git, head, "hash-object", "-t", "tree", "--stdin", input=b"").strip()
    pairs = [(prev, tree, roots[tree], b"") for prev, tree in zip([exclude or empty, *ordered], ordered)]
    return set[bytes]().union(*(_diff_chunk(git, pairs[i:i + 256], excluded, (head, never_sync, empty * bool(never_sync))) for i in range(0, len(pairs), 256)))


def refuse_never_sync(head: str, commit: str, paths: Iterable[bytes], patterns: Iterable[str]) -> None:
    for raw in paths:
        path = os.fsdecode(raw)
        if (pattern := never_sync_pattern(path.split("/"), patterns)) is not None:
            raise NeverSyncRefused("git_history_excluded_path", f"{'HEAD' if commit == head else 'commit'} {commit} tracks {path!r}, which is on sync.never_sync_globs ({pattern!r}). Remove it from Git or change the list.")


def _shallow(git: Git, objects: Container[bytes]) -> list[str]:
    """The commits of the caller's shallow file (none without one) that objects holds, in the file's order."""
    path = git("rev-parse", "--path-format=absolute", "--git-path", "shallow").stdout.decode().strip()
    with suppress(FileNotFoundError), open(path, "rb") as stream:
        return [oid.decode() for oid in stream.read().split() if oid in objects]
    return []


def pinned_history(head: str, git: Git, comparison_refs: Optional[Mapping[str, str]] = None, *, borrowed_head: bool = True, never_sync: Collection[str] = ()) -> tuple[dict[str, object], list[bytes]]:
    """Keep commit ancestry and trees, plus file data for the compared snapshots."""
    refs, comparisons = dict(comparison_refs or {}), dict[str, list[str]]()
    if comparison_refs is None:
        resolved = git("rev-parse", "--verify", "--quiet", DEFAULT_COMPARISON_REF + "^{commit}", check=False)
        if resolved.returncode == 0:
            refs[DEFAULT_COMPARISON_REF] = resolved.stdout.decode().strip()
        elif resolved.returncode != 1:
            raise ValueError("cannot read caller " + DEFAULT_COMPARISON_REF)
    for name, tip in refs.items():
        result = git("merge-base", "--all", head, tip, check=False)
        if result.returncode not in (0, 1):
            raise ValueError("cannot read pinned Git merge base for " + name)
        comparisons[name] = sorted(result.stdout.decode().split())
    objects = set(git("rev-list", "--objects", "--no-object-names", "--filter=blob:none",
                      head, *sorted(set(refs.values())), timeout=300).stdout.splitlines())
    roots: dict[bytes, str] = {}
    for name, bases in comparisons.items():
        revisions = (git("log", "--no-show-signature", "--topo-order", "--format=%T %H", head, *["^" + base for base in bases],
                         timeout=300).stdout.splitlines() if bases else []) + git("log", "--no-show-signature", "--no-walk", "--format=%T %H", refs[name], *bases).stdout.splitlines()
        for line in revisions:
            tree, commit = line.split()
            roots.setdefault(tree, commit.decode("ascii"))
    head_tree = git("rev-parse", head + "^{tree}").stdout.strip()
    if not borrowed_head or head_tree in roots:
        roots[head_tree] = head
    objects |= snapshot_objects(git, head, roots, head_tree if borrowed_head else None, never_sync)
    return ({"refs": refs, "bases": comparisons.pop(DEFAULT_COMPARISON_REF, []), "shallow": sorted(_shallow(git, objects)),
             **({"comparison_bases": comparisons} if comparisons else {})}, sorted(objects))


def shallow_job_history(head: str, base: Optional[str], git: Git, borrowed_head: bool, never_sync: Collection[str] = ()) -> tuple[dict[str, list[str]], list[bytes]]:
    """Keep the candidate range and the tree data needed to inspect its patches."""
    if base and base != head:
        lines = git("rev-list", "--topo-order", "--boundary", head, "^" + base).stdout.splitlines()
        commits = [line for line in lines if not line.startswith(b"-")] + [base.encode()]
        frontier = {line[1:] for line in lines if line.startswith(b"-")}
    else:
        commits, frontier = [head.encode()], set[bytes]()
    objects = set(commits)
    shallow = {base or head}
    if base and frontier - {base.encode()}:
        # A candidate can merge a side branch forked before the base. Keep
        # the older commit graph so base..HEAD still excludes shared commits.
        objects.update(git("rev-list", head).stdout.splitlines())
        shallow.clear()
    shallow.update(_shallow(git, objects))
    drop = {head.encode()} if borrowed_head else set[bytes]()
    if snapshots := [commit for commit in commits if commit not in drop]:
        snapshot_trees: dict[bytes, str] = {}
        for row in git("log", "--no-show-signature", "--no-walk=unsorted", "--format=%T %H", "--stdin",
                       input=b"\n".join(snapshots) + b"\n").stdout.splitlines():
            tree, commit = row.split()
            snapshot_trees.setdefault(tree, commit.decode("ascii"))
        head_tree = git("rev-parse", head + "^{tree}").stdout.strip() if borrowed_head else None
        objects |= snapshot_objects(git, head, snapshot_trees, head_tree, never_sync)
    return {"shallow": sorted(shallow)}, sorted(objects - drop)


def delta(root: str, files: Sequence[str], git: Git, marker: object, sha: str, never_sync: Collection[str] = ()) -> tuple[Optional[list[str]], list[str], list[str], list[str]]:
    if never_sync:
        refuse_never_sync(sha, sha, (path for mode, _, path in never_sync_tree(git, sha, sha) if mode != b"160000"), never_sync)
    fileset = set(files)
    dirty, deleted = set[str](), set[str]()
    if marker:
        blobs: dict[str, str] = {}
        for entry in git('ls-tree', '-r', '-z', sha, timeout=300).stdout.split(b'\0'):
            if entry and b'\t' in entry:
                meta, rel = entry.split(b'\t', 1)
                mode, _, oid = meta.decode('ascii').split(' ')
                if mode != '160000':
                    blobs[rel.decode('utf-8', 'surrogateescape')] = oid
        tracked = set(blobs)
        if candidates := [f for f in files if f in blobs and not os.path.islink(os.path.join(root, f))]:
            hashed = git('hash-object', '--stdin-paths', timeout=600, input=b'\n'.join(os.path.join(root, f).encode('utf-8', 'surrogateescape') for f in candidates) + b'\n').stdout.decode().split()
            dirty = {f for f, oid in zip(candidates, hashed) if oid != blobs.get(f)}
        paths = sorted(fileset & tracked)
        remove = []
    else:
        tracked = {x.decode('utf-8', 'surrogateescape') for x in git('ls-files', '-z', '--cached').stdout.split(b'\0') if x}
        for entry in git('status', '--porcelain=v1', '-z', '--untracked-files=all', '--no-renames', timeout=300).stdout.split(b'\0'):
            if len(entry) < 4:
                continue
            code, rel = entry[:2].decode('ascii', 'replace'), entry[3:].decode('utf-8', 'surrogateescape')
            if 'D' in code and not os.path.lexists(os.path.join(root, rel)):
                deleted.add(rel)
            else:
                dirty.add(rel)
        paths = None
        remove = sorted(tracked - fileset)
    return paths, remove, sorted(deleted), [f for f in files if (f not in tracked or f in dirty) and not f.endswith('/')]
