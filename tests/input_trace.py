"""Input tracer of one Python test process: what it reads of the repository, which environment names it reads and
which child processes it starts (router/input_proofs.py turns the lines into a closure).

sitecustomize.py imports it only when HEAVY_INPUT_TRACE names a folder, so a normal run pays nothing. Each process
appends JSON lines to its own file in that folder, one line per new fact, unbuffered, so a process that is killed
keeps what it read so far:
  {"proc": PID, "ppid": PID, "image": ID, "exe": PATH}  the first line: the parent, a random id of this
                                   program image and the real path of its interpreter; a file without it is no trace
  {"spawn": N, "pid": PID, "image": ID, "exe": PATH}  a started child that must be traced, and the real path
                                   of the program it must run ("exec": 1 when it replaces this process, "system": 1
                                   when it was found in /usr/bin or /bin, which a test cannot write, and may hand
                                   over to another interpreter): the closure is the whole tree when no {"proc"}
                                   line of that program matches
  {"read": PATH, "exists": BOOL}   opened, executed, stat'd (also through a os.scandir entry), read as a link,
                                   hard-linked from or started, and whether it existed then;
                                   PATH relative to HEAVY_INPUT_ROOT; a link inside the repository adds its target
  {"list": DIR, "glob": GLOB}      a directory listing; GLOB "" is the whole listing, else unittest's -p pattern
  {"probe": DIR, "name": NAME}     the import system looked for module NAME in DIR (every import, and every module
                                   loaded before the tracer, since a new file there would shadow it at start)
  {"env": NAME} / {"env_all": 1}   an environment lookup / an iteration over the whole environment
  {"whole": WHY}                   the process did something whose inputs are not traced: a shell, git, rsync or
                                   any program that is not a traced Python or Node process, a program that is
                                   neither a #! script nor an ELF or Mach-O file, os.system, a network connection,
                                   datagram or name lookup that is not loopback, a Unix socket outside the
                                   temporary folders, a
                                   listing or read relative to a descriptor whose path is unknown, a Python child
                                   without this tracer, an error in the tracer
A Python child is traced when its environment keeps HEAVY_INPUT_TRACE and the tests folder on PYTHONPATH and it does
not run with -I, -E or -S, no other sitecustomize or moved user site runs first; a Node child when NODE_OPTIONS
imports tests/input_trace.mjs and no option preloads code or reads an env file before it. A program is classed by
its #! line whatever its name, and a child that should be traced must write its own {"proc"} line.

The tracer never changes a result and fails closed: each thread has its own reentry guard (a fork clears it), the
wrapped os functions stay in os.supports_dir_fd and the other capability sets, sitecustomize.py stops a process whose
tracer cannot start (exit 70), and a process whose facts cannot be written stops with exit 70.
"""
import _thread
import fcntl
import ipaddress
import json
import os
import resource
import sys

TRACE = "HEAVY_INPUT_TRACE"
ROOT = "HEAVY_INPUT_ROOT"
NODE_LOADER = "input_trace.mjs"
PYTHON_NAMES = ("python", "python3", "Python")
PROGRAMS = (b"\x7fELF", b"\xfe\xed\xfa\xce", b"\xfe\xed\xfa\xcf", b"\xce\xfa\xed\xfe", b"\xcf\xfa\xed\xfe",
            b"\xca\xfe\xba\xbe")
SYSTEM_PROGRAMS = ("/usr/bin/", "/bin/")
SITE_ENV = ("PYTHONUSERBASE", "HOME", "PYTHONHOME")
_LOADER = os.sep + os.path.join("unittest", "loader.py")
_PATH_MODULES = (os.sep + "genericpath.py", os.sep + "posixpath.py")
_IMPORTLIB = "<frozen importlib"
_WRAPPED = ("stat", "lstat", "access", "readlink", "open")

_root = os.path.normpath(os.environ.get(ROOT) or os.getcwd())
_roots = tuple({_root, os.path.realpath(_root)})
_out = os.environ.get(TRACE, "")
_tests = os.path.join(_root, "tests")
_toolchain = tuple({sys.prefix, sys.base_prefix, os.path.realpath(sys.base_prefix)})
_temp = tuple(os.path.realpath(path) + os.sep for path in filter(None, (
    os.environ.get("TMPDIR"), "/tmp", "/var/folders", "/private/var/folders", "/private/tmp")))
_seen = set()
_busy = set()
_log = os.path.join(_out, "%d-%d.py.jsonl" % (os.getpid(), id(_seen)))
_fd = [-1, 0]
_spawned = [0]
_site = {name: os.environ.get(name) for name in SITE_ENV}
_image = os.urandom(8).hex()
_real = {name: getattr(os, name) for name in _WRAPPED + ("scandir",)}


def _stop(why):
    """A fact that cannot be written: the run must not pass with a narrower closure."""
    try:
        os.write(2, ("input tracer cannot record (%s); stopping\n" % why).encode())
    finally:
        os._exit(70)


def _open():
    """A close-on-exec descriptor above the low numbers a test uses (below the open-file limit, 256 by default on
    macOS), and the inode it names."""
    low = _real["open"](_log, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    soft = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
    floor = 900 if soft == resource.RLIM_INFINITY or soft > 1000 else max(3, soft - 32)
    try:
        high = fcntl.fcntl(low, fcntl.F_DUPFD_CLOEXEC, floor)
    except OSError:
        high = low
    else:
        os.close(low)
    _fd[:] = [high, os.fstat(high).st_ino]


def emit(**fact):
    """Append one fact the first time this process sees it. A test that closed or reused the descriptor gets the
    log reopened, never a line in its own file."""
    key = tuple(sorted(fact.items()))
    if key in _seen:
        return
    try:
        try:
            same = os.fstat(_fd[0]).st_ino == _fd[1]
        except OSError:
            same = False
        if not same:
            _open()
        os.write(_fd[0], (json.dumps(fact, sort_keys=True) + "\n").encode())
    except Exception as error:
        _stop(type(error).__name__)
    _seen.add(key)


def guarded(work, *args):
    """Run tracer work once per thread at a time; an error in it is a whole-tree fact, never the test's error."""
    me = _thread.get_ident()
    if me in _busy:
        return
    _busy.add(me)
    try:
        work(*args)
    except Exception as error:
        emit(whole="tracer error: " + type(error).__name__)
    finally:
        _busy.discard(me)


def _fd_path(fd):
    """The path of an open descriptor, or None."""
    try:
        if hasattr(fcntl, "F_GETPATH"):
            return os.fsdecode(fcntl.fcntl(fd, fcntl.F_GETPATH, bytes(1024)).rstrip(b"\0"))
        return _real["readlink"]("/proc/self/fd/%d" % fd)
    except (OSError, ValueError):
        return None


def absolute(path, dir_fd=None):
    """The absolute normalized path, or None when it is not a path; a descriptor (a listing of an open folder)
    becomes its path."""
    if path is None:
        return None
    if isinstance(path, int):
        found = _fd_path(path)
        if found is None:
            emit(whole="a listing of a descriptor whose path is unknown")
        return found
    try:
        path = os.fsdecode(path)
    except TypeError:
        return None
    if dir_fd is not None and not os.path.isabs(path):
        base = _fd_path(dir_fd)
        if base is None:
            emit(whole="a read relative to a descriptor whose path is unknown")
            return None
        return os.path.normpath(os.path.join(base, path))
    try:
        return os.path.normpath(os.path.join(os.getcwd(), path))
    except OSError:
        return None


def relative(path):
    """An absolute path relative to the repository root, or None when it is outside."""
    for root in _roots:
        if path == root or path.startswith(root + os.sep):
            return os.path.relpath(path, root).replace(os.sep, "/")
    return None


def read(path, dir_fd=None):
    """A read by path. A read of an open descriptor (open(fd), os.stat(fd)) reads what its path, recorded when it
    was opened, already names; a pipe or socket has no path."""
    if isinstance(path, int):
        return
    full = absolute(path, dir_fd)
    if full is None or (full.startswith(_toolchain) and relative(full) is None):
        return
    rels = {relative(one) for one in (full, os.path.realpath(full))} - {None}
    if rels:
        exists = os.path.lexists(full)
        for rel in sorted(rels):
            emit(read=rel, exists=exists)


def _frames(depth):
    """(file, function, locals) of the first two frames above the tracer."""
    try:
        frame = sys._getframe(depth)
    except ValueError:
        return []
    out = []
    while frame is not None and len(out) < 2:
        out.append((frame.f_code.co_filename, frame.f_code.co_name, frame.f_locals))
        frame = frame.f_back
    return out


def listing(path):
    """A listing by the caller of os.listdir or os.scandir; the import system's own cache fill is keyed by probes,
    unittest discovery by its pattern."""
    frames = _frames(5)
    if frames and frames[0][0].startswith(_IMPORTLIB):
        return
    glob = ""
    if frames and frames[0][0].endswith(_LOADER) and frames[0][1] == "_find_tests":
        glob = frames[0][2].get("pattern") if isinstance(frames[0][2].get("pattern"), str) else ""
    full = absolute("." if path is None else path)
    rel = relative(os.path.realpath(full)) if full is not None else None
    if rel is not None:
        emit(list=rel, glob=glob)


def probes(name, path):
    """Each folder of the repository on the search path of an import: a new file there can change the import."""
    parent, _, leaf = name.rpartition(".")
    if path is None:
        path = getattr(sys.modules.get(parent), "__path__", None) if parent else sys.path
    for folder in list(path or ()):
        full = absolute(folder or ".")
        rel = relative(full) if full is not None else None
        if rel is not None:
            emit(probe=rel, name=leaf)


class _Probe:
    """The first finder on sys.meta_path: notes each module search (import statements, importlib.import_module,
    importlib.util.find_spec) and finds nothing, so the real finders decide."""

    @staticmethod
    def find_spec(name, path=None, target=None):
        guarded(probes, name, path)
        return None

    @staticmethod
    def invalidate_caches():
        return None


def _python_untraced(argv, env):
    """(why a Python child runs without the tracer or "", the script it runs or None)."""
    words = iter(argv[1:])
    for word in words:
        if word in ("-c", "-m", "-"):
            break
        if not word.startswith("-"):
            return _python_env(env), word
        if word.startswith("--"):
            if word == "--check-hash-based-pycs":
                next(words, None)
            continue
        for at, flag in enumerate(word[1:]):
            if flag in "IES":
                return "it runs with -I, -E or -S", None
            if flag in "WX":
                if at == len(word) - 2:
                    next(words, None)
                break
    return _python_env(env), None


def _python_env(env):
    """"" when the child imports tests/sitecustomize.py before other code: the tracer folder is on PYTHONPATH, no
    folder before it holds another sitecustomize, and the user site (whose .pth files run first) is the parent's,
    which the environment profile keys: the values this process started with."""
    paths = [os.path.normpath(p) for p in (env.get("PYTHONPATH") or "").split(os.pathsep) if p]
    if env.get(TRACE) != _out or _tests not in paths:
        return "its environment drops the tracer"
    if not env.get("PYTHONNOUSERSITE") and any(env.get(name) != value for name, value in _site.items()):
        return "its environment moves the user site"
    for folder in paths[:paths.index(_tests)]:
        if any(name.startswith("sitecustomize") for name in (os.listdir(folder) if os.path.isdir(folder) else ())):
            return "another sitecustomize comes before the tracer on PYTHONPATH"
    return ""


def _node_traced(env):
    loader = os.path.join(_tests, NODE_LOADER)
    return env.get(TRACE) == _out and loader in (env.get("NODE_OPTIONS") or "")


def _interpreter(program):
    """The words of a #! line, with `env` dropped unless it has options or assignments (then `env` is the
    program); [] for an ELF or Mach-O program; None for anything else, also a #! line whose interpreter is not an
    absolute path (the kernel finds it from the child's folder)."""
    try:
        with open(program, "rb") as stream:
            first = stream.readline(256)
    except OSError:
        return None
    if first.startswith(PROGRAMS):
        return []
    if not first.startswith(b"#!"):
        return None
    words = os.fsdecode(first[2:]).split()
    if not words or not words[0].startswith("/"):
        return None
    if words[1:] and os.path.basename(words[0]) == "env" and not words[1].startswith("-") and "=" not in words[1]:
        return words[1:]
    return words


def child(program, argv, env, replaces=False, cwd=None):
    """Note a started program: its file is read, and it is traced (a {"spawn"} line) or the closure is the whole
    tree. A relative program, script or interpreter is found from `cwd`, the folder the child starts in."""
    argv = [os.fsdecode(word) for word in argv] if isinstance(argv, (list, tuple)) else [os.fsdecode(argv or "")]
    env = {os.fsdecode(k): os.fsdecode(v) for k, v in (os.environ if env is None else env).items()}
    cwd = "" if cwd is None else os.fsdecode(cwd)
    program = _on_path(os.fsdecode(program) if program is not None else (argv[0] if argv else ""), env, cwd)
    if replaces and not os.path.lexists(program):
        return
    read(program)
    name = os.path.basename(program)
    exe = program
    script = [] if program == sys.executable else _interpreter(program)
    if script is None:
        emit(whole="untraced child: %s is neither a program nor a #! script with an absolute interpreter" % name)
        return
    if script:
        name = os.path.basename(script[0])
        argv = script + [program] + argv[1:]
        exe = _on_path(script[0], env, cwd)
        read(exe)
        if name.startswith(PYTHON_NAMES + ("node",)) and _interpreter(exe) != []:
            emit(whole="untraced child: the interpreter %s of %s is not a program" % (name, os.path.basename(program)))
            return
    if name.startswith(PYTHON_NAMES) or program == sys.executable:
        why, script = _python_untraced(argv, env)
        if why:
            emit(whole="Python child without the tracer: " + why)
            return
        if script is not None:
            read(os.path.join(cwd, script))
    elif name == "node":
        if not _node_traced(env):
            emit(whole="Node child without the tracer: its environment drops the tracer")
            return
    else:
        emit(whole="untraced child: " + name)
        return
    _spawned[0] += 1
    flags = {"exec": 1} if replaces else {}
    if os.path.abspath(exe).startswith(SYSTEM_PROGRAMS):
        flags["system"] = 1
    emit(spawn=_spawned[0], pid=os.getpid(), image=_image, exe=os.path.realpath(exe), **flags)


def _on_path(program, env, cwd):
    """The program that a path or a name runs in the folder `cwd`: a name without a folder is the first program on
    the child's PATH."""
    if os.sep in program:
        return os.path.join(cwd, program)
    for folder in env.get("PATH", os.defpath).split(os.pathsep):
        found = os.path.join(cwd, folder, program)
        if os.path.isfile(found) and os.access(found, os.X_OK):
            return found
    return os.path.join(cwd, program)


def _loopback(host):
    """True for "localhost" and a loopback address; a name such as localhost.example.com or 127.x.y is not."""
    host = os.fsdecode(host) if isinstance(host, bytes) else host
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host.split("%")[0]).is_loopback
    except (AttributeError, ValueError):
        return False


def connect(address):
    if isinstance(address, (str, bytes)):
        path = os.fsdecode(address)
        if not path or path.startswith("\0") or not os.path.realpath(path).startswith(_temp):
            emit(whole="Unix socket outside the temporary folders: " + path[:80])
    elif not (isinstance(address, tuple) and address and _loopback(address[0])):
        host = address[0] if isinstance(address, tuple) and address else address
        emit(whole="network connection to " + str(host)[:80])


def lookup(host):
    """A lookup of a name that is not loopback, nor this host's own name (a test server that binds to "")."""
    host = os.fsdecode(host) if isinstance(host, bytes) else host
    if host not in (None, "", os.uname().nodename) and not _loopback(host):
        emit(whole="network lookup of " + str(host)[:80])


def _fork_exec(real):
    """_posixsubprocess.fork_exec, which multiprocessing calls without an audit event: its children are announced
    like those of subprocess."""
    def fork_exec(*args, **kwargs):
        if not _from_subprocess():
            env = args[5] if len(args) > 5 and args[5] is not None else None
            if env is not None:
                env = dict(os.fsdecode(item).split("=", 1) for item in env if b"=" in os.fsencode(item))
            guarded(child, args[1][0], args[0], env, False, args[4])
        return real(*args, **kwargs)
    return fork_exec


def _from_subprocess():
    """True when the Python caller is the standard subprocess module, whose own event already noted the child."""
    module = getattr(sys.modules.get("subprocess"), "__file__", None)
    frame = sys._getframe(1)
    while frame is not None and frame.f_code.co_filename == _frames.__code__.co_filename:
        frame = frame.f_back
    return module is not None and frame is not None and frame.f_code.co_filename == module


def dispatch(event, args):
    if event == "open":
        read(args[0])
    elif event == "exec" and not getattr(args[0], "co_filename", "<").startswith("<"):
        read(args[0].co_filename)
    elif event in ("os.listdir", "os.scandir"):
        listing(args[0])
    elif event == "subprocess.Popen":
        child(args[0], args[1], args[3], cwd=args[2])
    elif event == "os.exec" or event == "os.posix_spawn" and not _from_subprocess():
        child(args[0], args[1], args[2], replaces=event == "os.exec")
    elif event == "os.system":
        emit(whole="os.system")
    elif event == "os.link":
        read(args[0], args[2] if args[2] >= 0 else None)
    elif event in ("socket.connect", "socket.sendto", "socket.sendmsg") and args[1] is not None:
        connect(args[1])
    elif event in ("socket.getaddrinfo", "socket.gethostbyname", "socket.gethostbyaddr"):
        lookup(args[0])


def hook(event, args):
    guarded(dispatch, event, args)


def _quiet_caller():
    """True for a stat by unittest discovery (keyed by its pattern listing), directly or through os.path."""
    frames = _frames(3)
    if frames and frames[0][0].endswith(_LOADER):
        return True
    return len(frames) == 2 and frames[0][0].endswith(_PATH_MODULES) and frames[1][0].endswith(_LOADER)


class _Wrapped:
    """os.stat, os.lstat, os.access, os.readlink or os.open that records the path (and its dir_fd base). An object,
    not a function: Python 3.9's pathlib keeps os.stat as a class attribute, where a function would bind."""

    def __init__(self, real):
        self.real = real
        self.__name__ = real.__name__

    def __call__(self, path, *args, **kwargs):
        me = _thread.get_ident()
        if me in _busy:
            return self.real(path, *args, **kwargs)
        if not _quiet_caller():
            guarded(read, path, kwargs.get("dir_fd"))
        _busy.add(me)
        try:
            return self.real(path, *args, **kwargs)
        finally:
            _busy.discard(me)


class _Entry:
    """An os.scandir entry whose stat() (size and times, which a listing does not key) records a read of its path
    and nothing else."""
    __slots__ = ("_entry", "_base")

    def __init__(self, entry, base):
        self._entry = entry
        self._base = base

    def __getattr__(self, name):
        return getattr(self._entry, name)

    def __fspath__(self):
        return self._entry.__fspath__()

    def __repr__(self):
        return repr(self._entry)

    def stat(self, *, follow_symlinks=True):
        if self._base is not None:
            guarded(read, os.path.join(self._base, os.fsdecode(self._entry.name)))
        return self._entry.stat(follow_symlinks=follow_symlinks)


class _Entries:
    """The iterator of os.scandir, also a context manager, that yields _Entry objects."""

    def __init__(self, entries, base):
        self._entries = entries
        self._base = base

    def __iter__(self):
        return self

    def __next__(self):
        return _Entry(next(self._entries), self._base)

    def __enter__(self):
        return self

    def __exit__(self, *error):
        self._entries.close()

    def close(self):
        self._entries.close()


class _Scandir:
    """os.scandir whose entries know the absolute folder they came from (a path or a descriptor). An object for
    the same reason as _Wrapped."""

    def __init__(self, real):
        self.real = real
        self.__name__ = real.__name__

    def __call__(self, *args, **kwargs):
        entries = self.real(*args, **kwargs)
        path = args[0] if args else kwargs.get("path")
        base = []
        guarded(lambda: base.append(absolute("." if path is None else path)))
        return _Entries(entries, base[0] if base else None)


def _environ_class(base):
    class Traced(base):
        def __getitem__(self, key):
            guarded(lambda: emit(env=os.fsdecode(key) if isinstance(key, (str, bytes)) else str(key)))
            return base.__getitem__(self, key)

        def __iter__(self):
            guarded(lambda: emit(env_all=1))
            return base.__iter__(self)
    return Traced


def install():
    """Python 3.9's pathlib copies os functions into _NormalAccessor when it is imported, so one imported before
    the tracer (by a .pth file) gets the wrapped functions too."""
    emit(proc=os.getpid(), ppid=os.getppid(), image=_image, exe=os.path.realpath(sys.executable))
    read(__file__)
    read(os.path.join(_tests, "sitecustomize.py"))
    for name in sorted(sys.modules):
        probes(name, None)
    wrappers = {name: _Wrapped(_real[name]) for name in _WRAPPED}
    wrappers["scandir"] = _Scandir(_real["scandir"])
    accessor = vars(getattr(sys.modules.get("pathlib"), "_NormalAccessor", object))
    for name, wrapped in wrappers.items():
        setattr(os, name, wrapped)
        for group in (os.supports_dir_fd, os.supports_fd, os.supports_follow_symlinks, os.supports_effective_ids):
            if _real[name] in group:
                group.add(wrapped)
        if accessor.get(name) is _real[name]:
            setattr(sys.modules["pathlib"]._NormalAccessor, name, wrapped)
    for mapping in (os.environ, getattr(os, "environb", None)):
        if mapping is not None:
            mapping.__class__ = _environ_class(type(mapping))
    import _posixsubprocess
    _posixsubprocess.fork_exec = _fork_exec(_posixsubprocess.fork_exec)
    sys.meta_path.insert(0, _Probe)
    os.register_at_fork(after_in_child=_busy.clear)
    sys.addaudithook(hook)


install()
