"""Select the mini and lease-provider Git seed delta."""
import fnmatch
import functools
import hashlib
import hmac
import json
import os
import re
import socket
import stat
import subprocess

from remote.heavy_home import heavy_home

SEED_MARKER = ".heavy-seed.json"
MARKER_VERSION = "heavy-seed-v1"
DEFAULT_COMPARISON_REF = "refs/remotes/origin/main"
# Markers without heavy's signature: "refuse" (default) or "commit" (accepted when they name a 40-hex commit that
# the named work tree's repository has). heavy sets it from sync.seed_marker_unsigned of its config.
UNSIGNED_POLICY = {"mode": "refuse"}


def fallback_mirror_key(git_dir, commit, declared):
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


def check_seed_reply(reply, action, banner_timeout):
    """Raise CopySeedConnectTimeout when SSH timed out before the seed command started, RuntimeError on another failure."""
    if reply.returncode == 255 and (banner_timeout(reply.stderr) or SEED_CONNECT_TIMEOUT.search(reply.stderr)):
        raise CopySeedConnectTimeout("git seed SSH connection timed out")
    if reply.returncode:
        raise RuntimeError("%s failed (ssh %d): %s" % (action, reply.returncode, " ".join(reply.stderr.split())[-300:]))


class RemoteRefRefused(Exception):
    """A --remote-ref job ends closed (heavy exit 75, `reason=<reason>`), with no fallback
    upload and no retry on another host. Not a RuntimeError: heavy's copy-in retry loop must not catch it."""
    def __init__(self, reason, detail=""):
        super().__init__("%s: %s" % (reason, detail))
        self.reason = reason
        self.detail = detail


class NeverSyncRefused(RemoteRefRefused):
    """A local copy-policy decision that cannot change on another runner."""


def is_config_source(key):
    return key in ("GIT_CONFIG", "GIT_CONFIG_PARAMETERS", "GIT_CONFIG_COUNT", "GIT_CONFIG_SYSTEM", "GIT_CONFIG_GLOBAL",
                   "GIT_CONFIG_NOSYSTEM") or key.startswith(("GIT_CONFIG_KEY_", "GIT_CONFIG_VALUE_"))


def git_copy_env():
    excluded = {
        "GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_NAMESPACE",
        "GIT_GRAFT_FILE", "GIT_REPLACE_REF_BASE", "GIT_SHALLOW_FILE", "GIT_PREFIX",
        "GIT_IMPLICIT_WORK_TREE", "GIT_DISCOVERY_ACROSS_FILESYSTEM",
        "GIT_LITERAL_PATHSPECS", "GIT_GLOB_PATHSPECS", "GIT_NOGLOB_PATHSPECS", "GIT_ICASE_PATHSPECS",
    }
    env = {key: value for key, value in os.environ.items() if key not in excluded and not is_config_source(key)}
    return dict(env, GIT_OPTIONAL_LOCKS="0", GIT_NO_REPLACE_OBJECTS="1")


def caller_ignore_env():
    """git_copy_env() plus the caller's Git config sources, for the untracked listing only: the caller's
    core.excludesFile (or Git's default for it) ignores the same files as before, and the root and the
    never-sync tree checks never see the caller's config."""
    return dict(git_copy_env(), **{key: value for key, value in os.environ.items() if is_config_source(key)})


CREDENTIAL_GLOBS = (
    ".env", ".env.*", ".envrc", ".npmrc", ".netrc", ".git-credentials", ".pypirc", "kubeconfig", ".kube",
    ".docker/config.json", ".aws/credentials", ".aws/config", ".gem/credentials", "id_rsa*", "id_ed25519*",
    "id_ecdsa*", "*.pem", "*.key", "*.p12", "*.pfx", "credentials*.json", "service-account*.json",
)


@functools.lru_cache(maxsize=64)
def never_sync_matchers(patterns):
    groups = {}
    for pattern in patterns:
        groups.setdefault(pattern.count("/") + 1, []).append(pattern)
    return tuple((width, re.compile("|".join(map(fnmatch.translate, group))).match, group)
                 for width, group in groups.items())


def never_sync_pattern(parts, patterns):
    """A pattern that matches one path part, or a run of parts when the pattern has a "/"; else None."""
    for width, match, group in never_sync_matchers(tuple(patterns)):
        for start in range(len(parts) - width + 1):
            window = "/".join(parts[start:start + width])
            if match(window):
                return next(pattern for pattern in group if fnmatch.fnmatchcase(window, pattern))
    return None


def _state_dir():
    return os.environ.get("HEAVY_STATE_DIR") or os.path.join(heavy_home(), ".cache", "heavy")


def _marker_key(create):
    """heavy's per-user marker key (32 random bytes, mode 0600, in the state folder); None when absent and not create."""
    folder = _state_dir()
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
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        except FileExistsError:
            continue
        with os.fdopen(fd, "wb") as stream:
            stream.write(os.urandom(32))
    raise OSError("seed marker key %s is unavailable" % path)


def _marker_mac(key, root, worktree, commit):
    message = json.dumps([MARKER_VERSION, os.path.realpath(root), worktree, commit]).encode()
    return hmac.new(key, message, hashlib.sha256).hexdigest()


def write_seed_marker(root, worktree, commit=None):
    """Write <root>/.heavy-seed.json for a snapshot folder root built from the Git work tree worktree (at commit, or
    its HEAD). The marker carries heavy's signature for this folder, so only markers heavy wrote are used."""
    worktree = os.path.realpath(worktree)
    if not os.path.isdir(worktree) or not os.path.lexists(os.path.join(worktree, ".git")):
        raise ValueError("%s is not a Git work tree" % worktree)
    if commit is not None and not re.fullmatch(r"[0-9a-f]{40}", str(commit)):
        raise ValueError("commit must be 40 lowercase hex characters")
    if os.path.lexists(os.path.join(root, ".git")):
        raise ValueError("%s is a Git work tree; it needs no seed marker" % root)
    marker = {"worktree": worktree, "commit": commit, "writer": "heavy",
              "mac": _marker_mac(_marker_key(True), root, worktree, commit)}
    path = os.path.join(root, SEED_MARKER)
    tmp = "%s.%d.%s.tmp" % (path, os.getpid(), os.urandom(4).hex())
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o644)
    try:
        with os.fdopen(fd, "w") as stream:
            json.dump(marker, stream)
            stream.write("\n")
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    return marker


def _has_commit(worktree, commit):
    try:
        return subprocess.run(["git", "-C", worktree, "cat-file", "-e", commit + "^{commit}"], capture_output=True,
                              timeout=30, env=dict(os.environ, GIT_OPTIONAL_LOCKS="0")).returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def marker_signed(root, marker):
    """True when marker carries heavy's signature for the folder root (see write_seed_marker)."""
    mac = marker.get("mac")
    if not isinstance(mac, str):
        return False
    try:
        key = _marker_key(False)
    except OSError:
        return False
    worktree = marker.get("worktree")
    return bool(key) and hmac.compare_digest(mac, _marker_mac(key, root, worktree, marker.get("commit")))


def seed_marker(root):
    """Snapshot interface for non-git folders: a file <root>/.heavy-seed.json {"worktree": "<git worktree the snapshot
    was built from>", "commit": "<sha, optional, default its HEAD>"} lets heavy check the snapshot's paths out of a Git
    mirror and send only files whose content differs. Only a marker that heavy wrote for this folder is used
    (write_seed_marker, `heavy seed-marker`); an unsigned one only under UNSIGNED_POLICY "commit".
    -> dict or None (git roots never use a marker). Shared by the mini seed (heavy.py) and a lease provider's seed."""
    try:
        if os.path.lexists(os.path.join(root, ".git")):
            return None
        with open(os.path.join(root, SEED_MARKER)) as stream:
            marker = json.load(stream)
        if not isinstance(marker.get("worktree"), str) or not marker["worktree"]:
            return None
        worktree = os.path.realpath(marker["worktree"])
        if not os.path.isdir(worktree) or not os.path.lexists(os.path.join(worktree, ".git")):
            return None
        commit = marker.get("commit")
        if commit is not None and not re.fullmatch(r"[0-9a-f]{40}", str(commit)):
            return None
        if "mac" in marker:
            if marker["worktree"] != worktree or not marker_signed(root, marker):
                return None
        elif not (UNSIGNED_POLICY.get("mode") == "commit" and commit and _has_commit(worktree, commit)):
            return None
        return {"worktree": worktree, "commit": commit}
    except (OSError, ValueError, TypeError, AttributeError):
        return None


def marker_unsigned_problem(root):
    """The reason a readable marker is refused for its signature, or None."""
    try:
        with open(os.path.join(root, SEED_MARKER)) as stream:
            marker = json.load(stream)
    except (OSError, ValueError):
        return None
    if not isinstance(marker, dict):
        return None
    if "mac" in marker:
        return None if marker_signed(root, marker) else "seed marker signature does not match this folder (write it with `heavy seed-marker`)"
    if UNSIGNED_POLICY.get("mode") != "commit":
        return "seed marker is not signed by heavy (write it with `heavy seed-marker`)"
    commit = marker.get("commit")
    if not commit:
        return "unsigned seed marker names no commit"
    return None


def never_sync_git(git, commit, *args, names=False, **kwargs):
    try:
        output = git(*args, timeout=300, **kwargs).stdout
        if names and output and not output.endswith(b"\0"):
            raise ValueError("incomplete Git path listing")
        return output
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        raise NeverSyncRefused("git_history_unverifiable",
                               f"cannot check {commit} against sync.never_sync_globs") from error


def never_sync_tree(git, commit, tree):
    """(mode, oid, path) for every tree and file of <tree>, listed from the top whatever the root's subdirectory."""
    entries = []
    for entry in never_sync_git(git, commit, "ls-tree", "--full-tree", "-r", "-t", "-z", tree, names=True).split(b"\0")[:-1]:
        meta, tab, path = entry.partition(b"\t")
        fields = meta.split()
        if not tab or len(fields) != 3:
            raise NeverSyncRefused("git_history_unverifiable", f"cannot read the Git path listing of {commit}")
        entries.append((fields[0], fields[2], path))
    return entries


def snapshot_objects(git, head, roots, exclude, never_sync):
    """Trees and files of each root tree (tree -> commit) that <exclude> lacks. The never-sync check reads the
    listing that names these objects, so the pack holds only objects whose paths passed the check."""
    excluded = set()
    if exclude:
        excluded = {exclude} | {oid for _, oid, _ in never_sync_tree(git, head, exclude)}
    shipped = set()
    for tree in sorted(roots, key=lambda tree: (roots[tree] != head, tree)):
        commit = roots[tree]
        entries = [(oid, path) for mode, oid, path in never_sync_tree(git, commit, tree)
                   if mode != b"160000" and oid not in excluded]
        if never_sync:
            refuse_never_sync(head, commit, (path for _, path in entries), never_sync)
        shipped.update(oid for oid, _ in entries)
        if tree not in excluded:
            shipped.add(tree)
    return shipped


def refuse_never_sync(head, commit, paths, patterns):
    for raw in paths:
        path = os.fsdecode(raw)
        pattern = never_sync_pattern(path.split("/"), patterns)
        if pattern is not None:
            revision = "HEAD" if commit == head else "commit"
            raise NeverSyncRefused("git_history_excluded_path",
                                   f"{revision} {commit} tracks {path!r}, which is on "
                                   f"sync.never_sync_globs ({pattern!r}). Remove it from Git or change the list.")


def pinned_history(head, git, comparison_refs=None, *, borrowed_head=True, never_sync=()):
    """Keep commit ancestry and trees, plus file data for the compared snapshots."""
    refs, comparisons = dict(comparison_refs or {}), {}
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
    roots = {}
    for name, bases in comparisons.items():
        revisions = []
        if bases:
            revisions.extend(git("log", "--no-show-signature", "--format=%T %H", head,
                                 *["^" + base for base in bases], timeout=300).stdout.splitlines())
        revisions.extend(git("log", "--no-show-signature", "--no-walk", "--format=%T %H",
                             refs[name], *bases).stdout.splitlines())
        for line in revisions:
            tree, commit = line.split()
            roots.setdefault(tree, commit.decode("ascii"))
    head_tree = git("rev-parse", head + "^{tree}").stdout.strip()
    if not borrowed_head or head_tree in roots:
        roots[head_tree] = head
    objects |= snapshot_objects(git, head, roots, head_tree if borrowed_head else None, never_sync)
    shallow_path = git("rev-parse", "--path-format=absolute", "--git-path", "shallow").stdout.decode().strip()
    try:
        with open(shallow_path, "rb") as source:
            shallow = sorted(oid.decode() for oid in source.read().split() if oid in objects)
    except FileNotFoundError:
        shallow = []
    main_bases = comparisons.pop(DEFAULT_COMPARISON_REF, [])
    history = {"refs": refs, "bases": main_bases, "shallow": shallow}
    if comparisons:
        history["comparison_bases"] = comparisons
    return history, sorted(objects)


def shallow_job_history(head, base, git, borrowed_head, never_sync=()):
    """Keep the candidate range and the tree data needed to inspect its patches."""
    if base and base != head:
        lines = git("rev-list", "--boundary", head, "^" + base).stdout.splitlines()
        commits = [line for line in lines if not line.startswith(b"-")]
        frontier = {line[1:] for line in lines if line.startswith(b"-")}
    else:
        commits, frontier = [head.encode()], set()
    snapshots = set(commits)
    if base:
        snapshots.add(base.encode())
    objects = set(snapshots)
    shallow = {base or head}
    if base and frontier - {base.encode()}:
        # A candidate can merge a side branch forked before the base. Keep
        # the older commit graph so base..HEAD still excludes shared commits.
        objects.update(git("rev-list", head).stdout.splitlines())
        shallow.clear()
    shallow_path = git("rev-parse", "--path-format=absolute", "--git-path", "shallow").stdout.decode().strip()
    try:
        with open(shallow_path, "rb") as stream:
            shallow.update(oid.decode() for oid in stream.read().split() if oid in objects)
    except FileNotFoundError:
        pass
    if borrowed_head:
        snapshots.discard(head.encode())
    if snapshots:
        rows = git("log", "--no-show-signature", "--no-walk", "--format=%T %H", "--stdin",
                   input=b"\n".join(sorted(snapshots)) + b"\n").stdout.splitlines()
        snapshot_trees = {}
        for row in rows:
            tree, commit = row.split()
            if tree not in snapshot_trees or commit == head.encode():
                snapshot_trees[tree] = commit.decode("ascii")
        head_tree = git("rev-parse", head + "^{tree}").stdout.strip() if borrowed_head else None
        objects |= snapshot_objects(git, head, snapshot_trees, head_tree, never_sync)
    if borrowed_head:
        objects.discard(head.encode())
    return {"shallow": sorted(shallow)}, sorted(objects)


def delta(root, files, git, marker, sha, never_sync=()):
    if never_sync:
        paths = (path for mode, _, path in never_sync_tree(git, sha, sha) if mode != b"160000")
        refuse_never_sync(sha, sha, paths, never_sync)
    fileset = set(files)
    dirty, deleted = set(), set()
    if marker:
        blobs = {}
        for entry in git('ls-tree', '-r', '-z', sha, timeout=300).stdout.split(b'\0'):
            if entry and b'\t' in entry:
                meta, rel = entry.split(b'\t', 1)
                mode, _, oid = meta.decode('ascii').split(' ')
                if mode != '160000':
                    blobs[rel.decode('utf-8', 'surrogateescape')] = oid
        tracked = set(blobs)
        candidates = [f for f in files if f in blobs and not os.path.islink(os.path.join(root, f))]
        if candidates:
            hashed = git('hash-object', '--stdin-paths', timeout=600, input=b'\n'.join(os.path.join(root, f).encode('utf-8', 'surrogateescape') for f in candidates) + b'\n').stdout.decode().split()
            dirty = {f for f, oid in zip(candidates, hashed) if oid != blobs.get(f)}
        paths = sorted(fileset & tracked)
        remove = []
    else:
        tracked = {x.decode('utf-8', 'surrogateescape') for x in git('ls-files', '-z', '--cached').stdout.split(b'\0') if x}
        status = git('status', '--porcelain=v1', '-z', '--untracked-files=all', '--no-renames', timeout=300).stdout.split(b'\0')
        for entry in status:
            if len(entry) < 4:
                continue
            code, rel = entry[:2].decode('ascii', 'replace'), entry[3:].decode('utf-8', 'surrogateescape')
            if 'D' in code and not os.path.lexists(os.path.join(root, rel)):
                deleted.add(rel)
            else:
                dirty.add(rel)
        paths = None
        remove = sorted(tracked - fileset)
    files_delta = [f for f in files if (f not in tracked or f in dirty) and not f.endswith('/')]
    return paths, remove, sorted(deleted), files_delta
