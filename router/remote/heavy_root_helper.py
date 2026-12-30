#!/usr/bin/python3 -I
"""Root helper of the heavy job runner.

The CI user runs this file through sudo, at one fixed path, with one sudoers line:

    <ciuser> ALL=(root) NOPASSWD: /usr/local/libexec/heavy/root-helper

The helper checks its own arguments; sudoers does not have to. It reads the root-owned config
/etc/heavy/root-helper.json, for example:

    {"job_roots": ["/home/ci/cr-host"], "ci_slice": "user-1000.slice", "copy_scope_uids": [1001]}

Subcommands (each path must be inside a configured job root that the calling user owns, and is opened
component by component with no symlink; the work then uses the opened file descriptors only):

    rm PATH                       remove the folder ROOT/trash/<n>, ROOT/tmp/trash-<n>, ROOT/wt/ovl-<n> or
                                  ROOT/ovl/ovl-<n>; never follows a link, never crosses a mount point (Linux)
    renice VALUE PID              set the nice value 0..20 of a process whose real UID is the calling user
    copy-scope PID                start the transient unit cr-copyin-<PID>.scope in the configured CI slice for a
                                  process of the calling user or of a copy_scope_uids user (Linux, systemd)

The helper has no imports from the runner and runs on Python 3.9 and later.
"""
import ctypes
import errno
import functools
import json
import os
import re
import stat
import subprocess
import sys
from collections.abc import Mapping
from contextlib import suppress
from typing import Callable, Optional, TypedDict, cast, final

CONFIG = "/etc/heavy/root-helper.json"
LINUX = sys.platform.startswith("linux")
MAX_DEPTH = 400

# Linux syscall number (the same on x86_64 and aarch64 since the unified syscall table).
SYS_OPENAT2 = 437
RESOLVE_NO_XDEV, RESOLVE_NO_MAGICLINKS, RESOLVE_NO_SYMLINKS, RESOLVE_BENEATH = 0x01, 0x02, 0x04, 0x08
DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC


class Refused(Exception):
    """An argument or the configuration is not acceptable."""


RootConfig = TypedDict("RootConfig", {"job_roots": list[str], "ci_slice": Optional[str], "copy_scope_uids": list[int]})


@functools.cache
def libc() -> ctypes.CDLL:
    """The C library, loaded once, with a C long result for syscall()."""
    library = ctypes.CDLL(None, use_errno=True)
    library.syscall.restype = ctypes.c_long
    return library


def syscall(number: int, *args: object) -> int:
    result = cast(int, libc().syscall(ctypes.c_long(number), *args))
    if result < 0:
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code))
    return result


@final
class OpenHow(ctypes.Structure):
    _fields_ = [("flags", ctypes.c_uint64), ("mode", ctypes.c_uint64), ("resolve", ctypes.c_uint64)]


_openat2 = [LINUX]


def open_child(dirfd: int, name: str, no_xdev: bool) -> int:
    """Open the folder name (one component) in dirfd. Never follows a symlink; with no_xdev, never enters a
    mount point (openat2 RESOLVE_NO_XDEV; without openat2, a device check)."""
    check_component(name)
    if _openat2[0]:
        how = OpenHow(DIR_FLAGS, 0, RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS | RESOLVE_BENEATH
                      | (RESOLVE_NO_XDEV if no_xdev else 0))
        try:
            return syscall(SYS_OPENAT2, ctypes.c_long(dirfd), ctypes.c_char_p(os.fsencode(name)),
                           ctypes.byref(how), ctypes.c_size_t(ctypes.sizeof(how)))
        except OSError as error:
            if error.errno != errno.ENOSYS:
                raise
            _openat2[0] = False
    fd = os.open(name, DIR_FLAGS, dir_fd=dirfd)
    if no_xdev and os.fstat(fd).st_dev != os.fstat(dirfd).st_dev:
        os.close(fd)
        raise OSError(errno.EXDEV, "mount point", name)
    return fd


def check_component(name: str) -> None:
    if not name or name in (".", "..") or "/" in name or "\0" in name:
        raise Refused("bad path component %r" % name)


def check_path(path: object) -> str:
    if (not isinstance(path, str) or not path.startswith("/") or os.path.normpath(path) != path or path == "/"
            or "\0" in path or any(ord(c) < 32 or ord(c) == 127 for c in path)):
        raise Refused("not a plain absolute path: %r" % path)
    return path


def check_owner_file(st: os.stat_result, what: str, trusted_uid: int) -> None:
    if st.st_uid != trusted_uid or st.st_mode & 0o022:
        raise Refused("%s must be owned by root and not group or world writable" % what)


def load_config(path: str = CONFIG, trusted_uid: int = 0) -> RootConfig:
    """The root-owned config: {job_roots: [abs path], ci_slice: str, copy_scope_uids: [int]}. The file and each
    folder above it must be root-owned and not group or world writable (a test passes its own trusted_uid and
    checks only the config's own folder)."""
    folder: str = os.path.dirname(path)
    folders = [folder]
    while trusted_uid == 0 and folder != "/":
        folder = os.path.dirname(folder)
        folders.append(folder)
    for folder in folders:
        check_owner_file(os.lstat(folder), folder, trusted_uid)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    with os.fdopen(fd, "rb") as stream:
        st = os.fstat(stream.fileno())
        if not stat.S_ISREG(st.st_mode):
            raise Refused("config is not a regular file")
        check_owner_file(st, path, trusted_uid)
        data = cast(object, json.loads(stream.read(65536).decode()))
    return parse_config(data)


def parse_config(data: object) -> RootConfig:
    if not isinstance(data, dict):
        raise Refused("config is not an object")
    fields = cast("dict[str, object]", data)
    if not isinstance(roots := fields.get("job_roots"), list) or not roots:
        raise Refused("config has no job_roots")
    job_roots = [check_path(root) for root in cast("list[object]", roots)]
    slice_name = fields.get("ci_slice")
    if slice_name is not None and (not isinstance(slice_name, str)
                                   or not re.fullmatch(r"[A-Za-z0-9_.@-]+\.slice", slice_name)):
        raise Refused("bad ci_slice")
    uids = fields.get("copy_scope_uids", [])
    if not isinstance(uids, list) or any(type(u) is not int or u <= 0 for u in cast("list[object]", uids)):
        raise Refused("bad copy_scope_uids")
    return {"job_roots": job_roots, "ci_slice": slice_name, "copy_scope_uids": list(cast("list[int]", uids))}


def caller_uid(environ: Optional[Mapping[str, str]] = None) -> int:
    value = (os.environ if environ is None else environ).get("SUDO_UID", "")
    if not re.fullmatch(r"[1-9][0-9]{0,9}", value):
        raise Refused("run through sudo by a non-root user")
    return int(value)


def split_path(path: str, roots: list[str]) -> tuple[str, list[str]]:
    """-> (job root, [components below it])."""
    check_path(path)
    for root in sorted(roots, key=len, reverse=True):
        if path.startswith(root + "/"):
            parts = path[len(root) + 1:].split("/")
            for part in parts:
                check_component(part)
            return root, parts
    raise Refused("not inside a job root: %s" % path)


def open_root(root: str, uid: int) -> int:
    """Open a job root from / with no symlink; it must belong to the calling user."""
    fd = os.open("/", DIR_FLAGS)
    try:
        for part in root.strip("/").split("/"):
            child = os.open(part, DIR_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = child
        if os.fstat(fd).st_uid != uid:
            raise Refused("job root %s does not belong to the calling user" % root)
        return fd
    except BaseException:
        os.close(fd)
        raise


def open_parts(rootfd: int, parts: list[str], no_xdev: bool) -> int:
    """Open rootfd/parts[0]/.../parts[-1] one component at a time. Returns a new fd; rootfd stays open."""
    fd = os.dup(rootfd)
    try:
        for part in parts:
            child = open_child(fd, part, no_xdev)
            os.close(fd)
            fd = child
        return fd
    except BaseException:
        os.close(fd)
        raise


def rm_shape(parts: list[str]) -> bool:
    if len(parts) != 2:
        return False
    first, name = parts
    return (first == "trash" or (first == "tmp" and name.startswith("trash-"))
            or (first in ("wt", "ovl") and name.startswith("ovl-")))


def clear_folder(dirfd: int, device: int, depth: int = 0) -> None:
    """Remove everything in dirfd, by names relative to open folder fds only. Raises on a mount point."""
    if depth > MAX_DEPTH:
        raise OSError(errno.ELOOP, "tree too deep")
    for _ in range(5):
        names = os.listdir(dirfd)
        if not names:
            return
        for name in names:
            if (child := open_entry(dirfd, name, device)) is None:
                continue
            try:
                if os.fstat(child).st_dev != device:
                    raise OSError(errno.EXDEV, "mount point in tree", name)
                clear_folder(child, device, depth + 1)
            finally:
                os.close(child)
            try:
                os.rmdir(name, dir_fd=dirfd)
            except OSError as error:
                if error.errno not in (errno.ENOENT, errno.ENOTEMPTY):
                    raise
    if os.listdir(dirfd):
        raise OSError(errno.ENOTEMPTY, "folder keeps changing")


def open_entry(dirfd: int, name: str, device: int) -> Optional[int]:
    """Open the folder name of dirfd for clear_folder to empty and remove; it stays the only recursive call, one
    stack frame for each level. A file or a link is unlinked, and so is a folder replaced by a link or a file
    meanwhile; an entry that is gone meanwhile is done. Those give None. Raises on a mount point."""
    try:
        st = os.stat(name, dir_fd=dirfd, follow_symlinks=False)
    except FileNotFoundError:
        return None
    if not stat.S_ISDIR(st.st_mode):
        with suppress(FileNotFoundError):
            os.unlink(name, dir_fd=dirfd)
        return None
    if st.st_dev != device:
        raise OSError(errno.EXDEV, "mount point in tree", name)
    try:
        return open_child(dirfd, name, True)
    except FileNotFoundError:
        return None
    except OSError as error:
        if error.errno in (errno.ELOOP, errno.ENOTDIR):
            os.unlink(name, dir_fd=dirfd)
            return None
        raise


def do_rm(path: str, config: RootConfig, uid: int) -> int:
    root, parts = split_path(path, config["job_roots"])
    if not rm_shape(parts):
        raise Refused("rm accepts only trash, tmp/trash-*, wt/ovl-* and ovl/ovl-* folders: %s" % path)
    rootfd = open_root(root, uid)
    try:
        parent = open_parts(rootfd, parts[:-1], True)
    finally:
        os.close(rootfd)
    try:
        try:
            target = open_child(parent, parts[-1], True)
        except FileNotFoundError:
            return 0
        except OSError as error:
            if error.errno == errno.EXDEV:
                raise Refused("refusing a mount point: %s" % path)
            raise
        try:
            clear_folder(target, os.fstat(target).st_dev)
        finally:
            os.close(target)
        with suppress(FileNotFoundError):
            os.rmdir(parts[-1], dir_fd=parent)
    finally:
        os.close(parent)
    return 0


def process_real_uid(pid: int) -> list[int]:
    if LINUX:
        with open("/proc/%d/status" % pid) as stream:
            for line in stream:
                if line.startswith("Uid:"):
                    return [int(v) for v in line.split()[1:5]]
        raise OSError(errno.ESRCH, "no Uid line")
    out = subprocess.run(["/bin/ps", "-o", "ruid=,uid=", "-p", str(pid)], capture_output=True, text=True,
                         timeout=10, env={"PATH": "/usr/bin:/bin"})
    if out.returncode or len(out.stdout.split()) != 2:
        raise OSError(errno.ESRCH, "no such process")
    return [int(v) for v in out.stdout.split()]


def parse_pid(value: str) -> int:
    if not re.fullmatch(r"[1-9][0-9]{0,9}", value or ""):
        raise Refused("bad PID")
    return int(value)


def do_renice(value: str, pid_text: str, uid: int) -> int:
    if not re.fullmatch(r"[0-9]{1,2}", value or "") or not 0 <= int(value) <= 20:
        raise Refused("nice value must be 0..20")
    pid = parse_pid(pid_text)
    uids = process_real_uid(pid)
    if uids[0] != uid or uids[1] != uid:
        raise Refused("process %d does not belong to the calling user" % pid)
    os.setpriority(os.PRIO_PROCESS, pid, int(value))
    return 0


def do_copy_scope(pid_text: str, config: RootConfig, uid: int) -> int:
    if not LINUX:
        raise Refused("copy-scope is Linux only")
    if not (slice_name := config.get("ci_slice")):
        raise Refused("config has no ci_slice")
    pid = parse_pid(pid_text)
    allowed = {uid} | set(config["copy_scope_uids"])
    allowed.discard(0)
    if not set(process_real_uid(pid)) <= allowed:
        raise Refused("process %d does not belong to an allowed user" % pid)
    unit = "cr-copyin-%d.scope" % pid
    call = ["/usr/bin/busctl", "call", "org.freedesktop.systemd1", "/org/freedesktop/systemd1",
            "org.freedesktop.systemd1.Manager", "StartTransientUnit", "ssa(sv)a(sa(sv))", unit, "fail", "3",
            "Slice", "s", slice_name, "PIDs", "au", "1", str(pid), "IOAccounting", "b", "true", "0"]
    return subprocess.run(call, stdin=subprocess.DEVNULL, timeout=10, env={"PATH": "/usr/bin:/bin"}).returncode


USAGE = "usage: root-helper rm PATH | renice VALUE PID | copy-scope PID"


def run(argv: list[str], config_loader: Callable[[], RootConfig] = load_config, environ: Optional[Mapping[str, str]] = None) -> int:
    if not argv:
        raise Refused(USAGE)
    uid = caller_uid(environ)
    command, args = argv[0], argv[1:]
    if command == "renice" and len(args) == 2:
        return do_renice(args[0], args[1], uid)
    config = config_loader()
    if command == "rm" and len(args) == 1:
        return do_rm(args[0], config, uid)
    if command == "copy-scope" and len(args) == 1:
        return do_copy_scope(args[0], config, uid)
    raise Refused(USAGE)


def main() -> int:
    os.umask(0o022)
    try:
        return run(sys.argv[1:])
    except Refused as error:
        sys.stderr.write("root-helper: refused: %s\n" % error)
        return 2
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        sys.stderr.write("root-helper: failed: %s\n" % error)
        return 1


if __name__ == "__main__":
    sys.exit(main())
