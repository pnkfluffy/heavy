"""Site values, file paths, and journal storage for the queue.

The queue reads the router's site file: COMPUTE_SITE_CONFIG, else ~/.config/compute/site.json (the router's live
config folder, deployed with its config section), else site.example.json beside this module (neutral values for a new
checkout). get("hosts.minis") returns one value; a missing key is an error. The fleet's system.json in the real folder of
heavy's site or routing file names the agent home and each host's ssh name, cores and base folder; a folder without one
(a test fixture, a router release before system.json) keeps the old keys of that file.
"""
import contextlib
import fractions
import gzip
import io
import json
import math
import os
import pwd
import re
import shutil
import time
from operator import itemgetter

def heavy_home():
    override = (os.environ.get("HEAVY_HOME") or "").strip()
    if override:
        return os.path.abspath(override)
    try:
        return pwd.getpwuid(os.getuid()).pw_dir
    except KeyError:
        if not os.environ.get("HOME"):
            raise
        return os.path.expanduser("~")


REAL_HOME = heavy_home()
HERE = os.path.dirname(os.path.realpath(__file__))
_CACHE = {}


def source():
    for path in (os.environ.get("COMPUTE_SITE_CONFIG"), os.path.join(REAL_HOME, ".config", "compute", "site.json"),
                 os.path.join(HERE, "site.example.json")):
        if path and os.path.isfile(path):
            return path
    raise FileNotFoundError("no site settings: set COMPUTE_SITE_CONFIG or install ~/.config/compute/site.json")


def get(key):
    path = source()
    if path not in _CACHE:
        with open(path, encoding="utf-8") as stream:
            _CACHE[path] = json.load(stream)
    node = _CACHE[path]
    for part in key.split("."):
        if not isinstance(node, dict) or part not in node:
            raise KeyError("site setting %s is missing (%s)" % (key, path))
        node = node[part]
    return node


def system(path):
    """The fleet's system.json in the real folder of heavy's site or routing file at path, or None when it has none."""
    found = os.path.join(os.path.dirname(os.path.realpath(path)), "system.json")
    if not os.path.isfile(found):
        return None
    with open(found, encoding="utf-8") as stream:
        return json.load(stream)


def agent_home():
    """The Linux host of agent work: the system file's primary host, else the site file's hosts.agent_home."""
    fleet = system(source())
    return fleet["primary"]["host"] if fleet and "primary" in fleet else get("hosts.agent_home")


class _Names(dict):
    """A Title-case or UPPER-case name the table lacks is its lowercase name's real name in that case (the router's
    site_names rule: the site file lists a cased name only when it differs)."""
    def __missing__(self, key):
        real = dict.get(self, key.lower())
        if real is None or not (key.isupper() or key.istitle()):
            return key
        return real.upper() if key.isupper() else real[:1].upper() + real[1:]


def names():
    """{neutral name: real name} for texts that must hold a host or project name (tests): the site file's `names`
    section, else {} (each neutral name stands for itself). The queue's own decisions never read it."""
    path = source()
    key = ("names", path)
    if key not in _CACHE:
        get("hosts")                                  # loads the site file into _CACHE[path]
        table = _CACHE[path].get("names")
        _CACHE[key] = {k: v for k, v in (table if isinstance(table, dict) else {}).items() if not k.startswith("_")}
    return _CACHE[key]


def T(template):
    """A text with {neutral} names replaced by the real names ("{{" and "}}" are literal braces): T("{mini2}")."""
    import string
    return string.Formatter().vformat(template, (), _Names(names()))


JOURNAL_KEEP_S = 7 * 86400
JOURNAL_KEEP_BYTES = 4 << 30


def _segments(log):
    directory = os.path.dirname(log) or "."
    prefix = os.path.basename(log)
    pattern = re.compile(re.escape(prefix) + r"\.([0-9]{19})(\.gz)?")
    found = {}
    try:
        names = os.listdir(directory)
    except FileNotFoundError:
        return []
    for name in names:
        match = pattern.fullmatch(name)
        if match:
            end = int(match[1])
            if end not in found or match[2]:
                found[end] = os.path.join(directory, name)
    return sorted(found.items())


def _open_journal(path, mode="rt"):
    path = os.fspath(path)
    if path.endswith(".gz"):
        return gzip.open(path, mode)
    try:
        return open(path, mode)
    except FileNotFoundError:
        if re.search(r"\.[0-9]{19}$", path):
            return gzip.open(path + ".gz", mode)
        raise


def open_journal_paths(paths, mode="rt", missing_ok=True, since=None, validate_skipped=False, required_key=None):
    for name in paths:
        try:
            opened = _open_journal(name, mode)
        except OSError:
            if not missing_ok:
                raise
            continue
        with opened:
            if since is not None:
                seek_journal_since(opened, since, validate_skipped, required_key)
            yield opened


def _identity(path):
    try:
        info = os.stat(path)
        return info.st_dev, info.st_ino
    except FileNotFoundError:
        return None


def journal_streams(log, since=None, mode="rb", seek=True, validate_skipped=False, required_key=None):
    """Pin the current log before streaming the archives."""
    log = os.fspath(log)
    names = (log + ".1", log)
    with contextlib.ExitStack() as files:
        while True:
            before = [_identity(name) for name in names]
            pinned = []
            for name in names:
                try:
                    opener = gzip.open if name.endswith(".gz") else open
                    pinned.append(files.enter_context(opener(name, mode)))
                except FileNotFoundError:
                    pinned.append(None)
            archives = [name for end, name in _segments(log) if since is None or fractions.Fraction(end, 10**9) >= since]
            seen = [(info.st_dev, info.st_ino) if info else None
                    for info in (os.fstat(stream.fileno()) if stream else None for stream in pinned)]
            if before == seen == [_identity(name) for name in names]:
                break
            files.close()

        previous, active = pinned
        start = since if seek else None
        if previous:
            if start is not None:
                seek_journal_since(previous, start, validate_skipped, required_key)
            yield previous
        yield from open_journal_paths(archives, mode, since=start, validate_skipped=validate_skipped,
                                      required_key=required_key)
        if active:
            if start is not None:
                seek_journal_since(active, start, validate_skipped, required_key)
            yield active


_TIME_PREFIX = re.compile(rb'\{"t":[ \t]*(-?[0-9]+(?:\.[0-9]+)?)(?=[ \t]*[,}])')
_ESCAPED_TIME_KEY = b"\\u%04x" % ord("t")
_TIME_FIELD_WIDTH = 15
_TIME_FIELD_START = itemgetter(slice(_TIME_FIELD_WIDTH))
_TIME_FIELDS = re.compile(rb'(?::[1-9][0-9]{9}(?:[,}].{3}|\.[0-9][,}].|\.[0-9]{2}[,}]))+', re.S)
_DECODE_JSON = json.JSONDecoder().decode


def might_have_journal_key(raw, key):
    return key in raw or b"\\" in raw or b"\x00" in raw


def decode_journal_line(line):
    if line.startswith(b'{"'):
        return _DECODE_JSON(line.decode("utf-8", "surrogatepass"))
    return json.loads(line)


def _row_time(row):
    if isinstance(row, dict) and isinstance(row.get("t"), (int, float)):
        return row["t"]
    return None


def _journal_time(line):
    match = _TIME_PREFIX.match(line)
    if match and len(match[1]) <= 20 and line.count(b'"t"') == 1 and _ESCAPED_TIME_KEY not in line:
        token = match[1]
        return float(token) if b"." in token else int(token)
    try:
        return _row_time(decode_journal_line(line))
    except (ValueError, RecursionError):
        return None


def _no_recent_time(chunk, tail, cutoff):
    boundary = chunk[-(len(_ESCAPED_TIME_KEY) - 1):] + tail
    if (b"\x00" in chunk or b"\x00" in tail or _ESCAPED_TIME_KEY in boundary
            or (b"\\" in chunk and _ESCAPED_TIME_KEY in chunk)):
        return False
    fields = chunk.split(b'"t"')
    if tail:
        fields[-1:] = (fields[-1] + tail).split(b'"t"')
    del fields[0]
    if not fields:
        return True
    if max(fields)[:len(cutoff)] >= cutoff:
        return False
    fields[-1] = fields[-1].ljust(_TIME_FIELD_WIDTH, b"\x00")
    packed = b"".join(map(_TIME_FIELD_START, fields))
    return (len(packed) == _TIME_FIELD_WIDTH * len(fields)
            and _TIME_FIELDS.fullmatch(packed) is not None)


def _prefix_is_before(stream, length, since, validate_skipped, required_key):
    cutoff = b":%d" % math.floor(since) if not validate_skipped and 10**9 <= since < 10**10 else None
    while length:
        chunk = stream.read(min(length, 262144))
        if not chunk:
            return False
        tail = b""
        if not chunk.endswith(b"\n"):
            tail = stream.readline(length - len(chunk))
            if not tail.endswith(b"\n"):
                return False
        length -= len(chunk) + len(tail)
        if required_key and not validate_skipped:
            boundary = chunk[-(len(required_key) - 1):] + tail
            if not (might_have_journal_key(chunk, required_key) or might_have_journal_key(boundary, required_key)):
                continue
        if cutoff and _no_recent_time(chunk, tail, cutoff):
            continue
        chunk += tail
        try:
            if validate_skipped:
                times = (_row_time(_DECODE_JSON(line)) for line in chunk.decode("utf-8").split("\n")[:-1])
            else:
                times = map(_journal_time, chunk.split(b"\n")[:-1])
            if any(at is None or not (at < since and float(at) < since) or (validate_skipped and not math.isfinite(at))
                   for at in times):
                return False
        except (ValueError, OverflowError, RecursionError):
            return False
    return True


def _offset_at(stream, since, start):
    lo, hi = start, os.fstat(stream.fileno()).st_size
    while hi - lo > 4096:
        mid = (lo + hi) // 2
        stream.seek(mid - 1)
        stream.readline()
        at = _journal_time(stream.readline())
        if at is None or not at < since:
            hi = mid
        else:
            lo = mid
    if lo == start:
        return start
    stream.seek(lo - 1)
    stream.readline()
    return stream.tell()


def seek_journal_since(stream, since, validate_skipped=False, required_key=None):
    if isinstance(stream, (gzip.GzipFile, io.TextIOBase)) or not stream.seekable():
        return
    start = stream.tell()
    try:
        offset = _offset_at(stream, since, start)
        stream.seek(start)
        if not _prefix_is_before(stream, offset - start, since, validate_skipped, required_key):
            stream.seek(start)
    except (OSError, OverflowError):
        stream.seek(start)


def journal_latest(log):
    """The latest row time (0 to 1e10 s) in the active log, else 0."""
    try:
        with open(log, "rb") as stream:
            return max((at for at in map(_journal_time, stream) if at is not None and 0 <= at < 10**10), default=0)
    except FileNotFoundError:
        return 0


def roll_journal(log, latest=0):
    """Name the segment no earlier than its latest row and later than every segment, whatever the clock does: readers
    skip a segment named before their window and read segments in name order. `latest` is in 0 to 1e10 s."""
    older = max((end for end, _ in _segments(log)), default=0)
    segment = "%s.%d" % (log, max(time.time_ns(), math.ceil(fractions.Fraction(latest) * 10**9), older + 1))
    os.replace(log, segment)
    try:
        opened = open(log, "a", buffering=1)
    except OSError:
        os.replace(segment, log)
        raise
    return opened


def _compress(raw):
    zipped = raw + ".gz"
    temp = zipped + ".tmp"
    try:
        fd = os.open(temp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "wb") as output, open(raw, "rb") as source:
            with gzip.GzipFile(filename="", mode="wb", fileobj=output, compresslevel=1, mtime=0) as stream:
                shutil.copyfileobj(source, stream, 1 << 20)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temp, zipped)
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(temp)
    os.unlink(raw)
    return zipped


def maintain_journal(log, keep_bytes=JOURNAL_KEEP_BYTES, now=None):
    legacy = log + ".1"
    with contextlib.suppress(FileNotFoundError):
        os.replace(legacy, "%s.%d" % (log, os.stat(legacy).st_mtime_ns))

    cutoff = ((time.time() if now is None else now) - JOURNAL_KEEP_S) * 10**9
    kept = []
    for end, path in _segments(log):
        raw = path[:-3] if path.endswith(".gz") else path
        if end < cutoff:
            for name in (raw, raw + ".gz", raw + ".gz.tmp"):
                with contextlib.suppress(FileNotFoundError):
                    os.unlink(name)
            continue
        if path == raw:
            path = _compress(raw)
        else:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(raw)
        kept.append((path, os.path.getsize(path)))

    total = sum(size for _, size in kept)
    for path, size in kept:
        if total <= keep_bytes:
            break
        os.unlink(path)
        total -= size


class OutsideTest(BaseException):
    """A test reached outside its own folder. Not an Exception: the queue ignores an OSError when it ends."""


_TEST = {"root": None, "hits": []}        # the folder of this test process, and what it tried outside
_TEST_EVENTS = {"os.remove": (0,), "os.rmdir": (0,), "os.mkdir": (0,), "os.chmod": (0,), "os.truncate": (0,), "os.utime": (0,),
                "os.rename": (0, 1), "os.link": (1,), "os.symlink": (1,), "shutil.rmtree": (0,), "socket.bind": (1,)}


def _within(path, folder):
    path = os.path.abspath(os.fsdecode(path))
    path = os.path.join(os.path.realpath(os.path.dirname(path)), os.path.basename(path))     # a link itself, not its target
    return path == folder or path.startswith(folder + os.sep)


def _test_event(event, args):
    if event == "subprocess.Popen":
        env = os.environ if args[3] is None else args[3]
        paths = [env.get("CIQ_DIR") or "/no CIQ_DIR", env.get("CIQ_SOCK") or _TEST["root"]]
    elif event == "open":
        if not isinstance(args[2], int) or not args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC):
            return
        paths = [args[0] if isinstance(args[0], int) else os.path.realpath(args[0])]
    elif event in _TEST_EVENTS and (event == "socket.bind" or not any(isinstance(fd, int) and fd >= 0 for fd in args[1:])
                                    or event in ("os.mkdir", "os.chmod", "os.truncate")):
        paths = [args[i] for i in _TEST_EVENTS[event]]         # a name under a dir_fd: shutil.rmtree, checked at its root
    else:
        return
    for path in paths:
        if isinstance(path, (str, bytes, os.PathLike)) and os.fsdecode(path)[:1] != "\0" and not _within(path, _TEST["root"]) \
                and os.fsdecode(path) not in ("/dev/null", "/dev/tty"):
            _TEST["hits"].append("%s %s" % (event, os.fsdecode(path)))
            raise OutsideTest("%s outside the folder of this test: %s" % (event, os.fsdecode(path)))


def isolate_tests(parent=None):
    """Call this in a test file before the import of a queue module, because ciq fixes BASE and SOCK at its import. The
    process gets one folder of its own for CIQ_DIR and for tempfile. A write, delete, rename or bind outside it raises,
    and so does a child whose CIQ_DIR or CIQ_SOCK is outside. The process then exits 1, also when the queue caught it."""
    import atexit, sys, tempfile
    if _TEST["root"] is None:
        root = os.path.realpath(tempfile.mkdtemp(prefix="ciq-", dir=parent or os.environ.pop("CIQ_TEST_PARENT", "/tmp")))
        tempfile.tempdir = _TEST["root"] = root
        os.environ.update(CIQ_DIR=os.path.join(root, "base"), CIQ_HEAVY_STATE=os.path.join(root, "queue-state"), TMPDIR=root)
        os.environ.pop("CIQ_SOCK", None)
        os.mkdir(os.environ["CIQ_DIR"], 0o700)
        sys.dont_write_bytecode = True

        def end():
            shutil.rmtree(root, True)
            if _TEST["hits"]:
                sys.stdout.flush()
                sys.stderr.write("OUTSIDE THE TEST FOLDER:\n  %s\n" % "\n  ".join(sorted(set(_TEST["hits"]))))
                sys.stderr.flush()
                os._exit(1)
        atexit.register(end)
        sys.addaudithook(_test_event)
    live = os.path.realpath(os.path.join(REAL_HOME, ".local", "share", "ciq"))
    for name, module in list(sys.modules.items()):
        if os.path.dirname(os.path.realpath(getattr(module, "__file__", None) or "/")) == HERE and not name.startswith("test"):
            for key, value in list(vars(module).items()):
                if isinstance(value, str) and os.path.isabs(value) and _within(os.path.realpath(value), live):
                    raise OutsideTest("%s.%s is %s: import it after ciq_site.isolate_tests()" % (name, key, value))
    return _TEST["root"]
