"""Resource estimates and job kinds from the run history. All sizes use GiB."""

from bisect import bisect_right
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from contextlib import suppress
from dataclasses import asdict, dataclass
from functools import lru_cache
import file_checkpoint, hashlib, json, math, os, re, shlex, subprocess, sys, time, datetime
from typing import IO, Optional, cast

import site_config
from typed import Json, JsonObject

Row = Probe = JsonObject
Fields = Mapping[str, object]
Buckets = dict[str, list[str]]
LOCAL_HOST = cast(str, site_config.get("hosts.local_alias"))     # the pseudo host of a job copy on the caller itself


@dataclass(frozen=True)
class Cost:
    cpu: float
    memory_gb: float
    disk_gb: float
    duration_s: float

    def record(self) -> dict[str, float]:
        return asdict(self)


DEFAULTS = {
    "browser": Cost(3, 3, 2, 300),
    "docker/services": Cost(2, 4, 4, 600),
    "test": Cost(4, 2, 1, 180),
    "typecheck": Cost(2, 2, 0.5, 60),
    "lint": Cost(1, 0.5, 0.1, 20),
    "script": Cost(1, 1, 0.5, 60),
    "other": Cost(2, 2, 1, 120),
}
KIND_PATTERNS = (
    ("browser", r"playwright|puppeteer|chrom(e|ium)|storybook|" + "".join(word + "|" for word in cast("list[str]", site_config.get("projects.browser_words"))) + r"parity|\be2e\b|webkit|headless|--browser"),
    ("docker/services", r"\b(docker|colima|podman)\b"),
    ("typecheck", r"\btsc\b|type[-:]?check|\bcargo check\b"),
    ("lint", r"eslint|prettier|\blint\b|ruff|clippy"),
    ("test", r"\b(test|pytest|unittest|vitest|jest|bench|coverage)\b|_test\.py\b|test[_:]"),
    ("script", r"\b(python[23]?|bash|zsh|sh|node|uv)\b|\.py\b"),
)


def capability_command(command: str) -> str:
    """Omit interpreter source arguments when detecting host capabilities."""
    try:
        words = shlex.split(command)
    except ValueError:
        return command
    visible = list(words)
    for index, word in enumerate(words):
        program = word.rsplit("/", 1)[-1]
        interpreter = re.fullmatch(r"node(?:js)?|python(?:[23](?:\.\d+)?)?|ruby|perl", program)
        shell = program in ("sh", "bash", "zsh")
        if not interpreter and not shell:
            continue
        cursor = index + 1
        while cursor < len(words) and words[cursor].startswith("-"):
            flag = words[cursor]
            if interpreter and flag.startswith(("--eval=", "--print=")):
                visible[cursor] = flag.split("=", 1)[0]
                break
            source = (interpreter and flag in ("-c", "-e", "--eval", "-p", "--print"))
            shell_source = shell and (flag == "--command" or re.fullmatch(r"-[a-z]*c[a-z]*", flag))
            if (source or shell_source) and cursor + 1 < len(words):
                visible[cursor + 1] = capability_command(words[cursor + 1]) if shell_source else ""
                break
            cursor += 1
    return " ".join(visible)


def infer_kind(command: str, declared: Optional[str] = None, services: bool = False, browser: bool = False,
               forced_class: Optional[str] = None) -> str:
    declared = {"docker": "docker/services", "services": "docker/services"}.get(cast(str, declared), declared)
    if declared is not None and declared not in DEFAULTS:
        raise ValueError("unknown job kind %s" % declared)
    explicit_browser = forced_class == "browser" or (declared == "browser" and forced_class != "compute")
    if services and not explicit_browser:
        return "docker/services"
    if forced_class == "browser" or (browser and forced_class != "compute"):
        return "browser"
    if forced_class == "compute" and declared == "browser":
        declared = None
    inferred = next((k for k, pattern in KIND_PATTERNS
                     if (k != "browser" or forced_class != "compute") and re.search(pattern, capability_command(command) if k == "docker/services" else command, re.I)), "other")
    if inferred in ("browser", "docker/services"):
        return inferred
    return declared or inferred


@lru_cache(maxsize=16384)
def command_shape(command: str) -> str:
    try:
        words = shlex.split(command)
    except ValueError:
        words = command.split()
    shaped: list[str] = []
    for index, word in enumerate(words):
        if re.match(r"^[A-Za-z_][A-Za-z0-9_]*=", word):
            word = word.split("=", 1)[0] + "=<value>"
        else:
            word = re.sub(r"(?<![A-Za-z])\d+(?![A-Za-z])", "<n>", word)
            if word.startswith(("/", "./", "../")) or re.search(r"\.(py|[cm]?[jt]sx?|sh|vue|json)$", word):
                previous = words[index - 1].rsplit("/", 1)[-1] if index else ""
                if index == 0 or previous in ("python", "python3", "python2", "bash", "sh", "zsh", "node"):
                    word = word.rsplit("/", 1)[-1]
                else:
                    word = "<file:" + word.rsplit(".", 1)[-1] + ">"
        shaped.append(word)
    return " ".join(shaped)


def task_key(row: Row) -> str:
    return cast(str, row.get("task")) or "%s:%s" % (row.get("worktree", ""), row.get("cwd", "."))


NUM_RX = re.compile(r"(?<![A-Za-z])\d+(?![A-Za-z])")


def task_shape(task: Optional[str], root: Optional[str] = None) -> Optional[str]:
    """Declared task labels with their numbers blanked ("app-unit-batch-<n>"); None for the default root:cwd."""
    if not task or (root and task.startswith(root)) or "/" in task:
        return None
    return NUM_RX.sub("<n>", task)


def _options(words: list[str], value_options: tuple[str, ...], plain_options: tuple[str, ...],
             prefixes: tuple[str, ...] = ()) -> Optional[list[str]]:
    """words without the leading options of a command wrapper; None at an option the family cannot see through."""
    while words and words[0].startswith("-"):
        option = words.pop(0)
        if option in value_options and words:
            words.pop(0)
        elif option not in plain_options and not option.startswith(prefixes):
            return None
    return words


def _timeout(words: list[str]) -> Optional[list[str]]:
    rest = _options(words[1:], ("-s", "--signal", "-k", "--kill-after"), ("--preserve-status", "--foreground", "--verbose"),
                    ("--signal=", "--kill-after="))
    if not rest or not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?[smhd]?", rest.pop(0)):
        return None
    return rest[1:] if rest and rest[0] == "--" else rest


def _nice(words: list[str]) -> list[str]:
    words = words[1:]
    if words and words[0] in ("-n", "--adjustment"):
        words = words[2:]
    elif words and (re.fullmatch(r"-\d+", words[0]) or words[0].startswith("--adjustment=")):
        words = words[1:]
    return words[1:] if words and words[0] == "--" else words


_WRAPPERS: dict[str, Callable[[list[str]], Optional[list[str]]]] = {
    "env": lambda words: _options(words[1:], ("-u", "--unset"), ("-i", "--ignore-environment", "--")),
    "time": lambda words: _options(words[1:], (), ("-p", "--")),
    "timeout": _timeout,
    "nice": _nice,
    "npx": lambda words: _options(words[1:], (), ("-y", "--yes", "--no-install", "--")),
    "uv": lambda words: _options(words[2:], ("--with", "--with-requirements", "--project", "--directory", "--python"),
                                 ("--no-project", "--no-sync", "--frozen", "--locked", "--offline", "--"),
                                 ("--with=", "--project=", "--python=")) if words[1:2] == ["run"] else None,
}
_SHELL_OPTIONS = (("-o", "-O"), ("-l", "-n", "-u", "-f", "-x"))
_NODE_OPTIONS = (("-r", "--require", "--import", "--input-type"), ("--no-warnings", "--enable-source-maps"))
_INTERPRETER_OPTIONS = {"python": (("-W", "-X"), ("-u", "-B", "-E", "-I", "-O", "-OO", "-q", "-s", "-S", "-v")),
                        "sh": _SHELL_OPTIONS, "bash": _SHELL_OPTIONS, "zsh": _SHELL_OPTIONS,
                        "node": _NODE_OPTIONS, "nodejs": _NODE_OPTIONS}


@lru_cache(maxsize=4096)
def command_family(command: str) -> Optional[str]:
    """Stable workload identity; unsupported shell composition keeps legacy sizing. Assignments and the wrappers of
    _WRAPPERS (env, time, timeout, nice, npx, uv run) come off the front; an interpreter then keys on its mode, a known
    tool on its subcommand, and both on their flags and the scope of their file operands."""
    lexer = shlex.shlex(command, posix=True, punctuation_chars=";&|<>()")
    lexer.whitespace_split = True
    lexer.commenters = ""
    try:
        words: Optional[list[str]] = list(lexer)
    except ValueError:
        return None
    if any(re.fullmatch(r"[;&|<>()]+", word) for word in words):
        return None
    while words:
        while words and re.match(r"^[A-Za-z_][A-Za-z0-9_]*=", words[0]):
            words.pop(0)
        if not words:
            return None
        program = words[0].rsplit("/", 1)[-1]
        unwrap = _WRAPPERS.get(program)
        if unwrap is None:
            words.pop(0)
            break
        words = unwrap(words)
    else:
        return None
    interpreter = (program in ("sh", "bash", "zsh", "tsx", "ts-node")
                   or re.fullmatch(r"python(?:[23](?:\.\d+)?)?|node(?:js)?|ruby|perl", program))
    head = _interpreter_head(program, words) if interpreter else _tool_head(program, words)
    if head is None:
        return None
    return "v2:" + json.dumps(head[0] + _flags_and_scope(head[1]))


def _interpreter_head(program: str, words: list[str]) -> Optional[tuple[list[str], list[str]]]:
    """([interpreter, mode], the words after the mode); None for inline source (-c, -e, --eval, --print)."""
    shell = program in ("sh", "bash", "zsh")
    if any(word in ("-c", "--command", "-e", "--eval", "--print", "-p") or
           word.startswith(("--command=", "--eval=", "--print=", "-c", "-e", "-p")) or
           (shell and re.fullmatch(r"-[a-z]*c[a-z]*", word)) for word in words):
        return None
    program = re.sub(r"python[23](?:\.\d+)?", "python", program)
    value_options, plain_options = _INTERPRETER_OPTIONS.get(program, ((), ()))
    skip = False
    for index, word in enumerate(words):
        if skip:
            skip = False
            continue
        if word.split("=", 1)[0] in value_options:
            value = word.split("=", 1)[1] if "=" in word else (words[index + 1] if index + 1 < len(words) else "")
            if not value or value.startswith("-") or "$" in value or "`" in value:
                return None
            skip = "=" not in word
            continue
        if word not in plain_options:
            return _interpreter_mode(program, words, index)
    return None


def _interpreter_mode(program: str, words: list[str], index: int) -> Optional[tuple[list[str], list[str]]]:
    """The mode of the first word after the interpreter's own options: "module:<name>" (python -m), "test" (node
    --test) or "script:<file name>"; None for another option or an operand with a shell expansion."""
    word = words[index]
    if program == "python" and word == "-m" and index + 1 < len(words):
        if "$" in words[index + 1] or "`" in words[index + 1]:
            return None
        return [program, "module:" + words[index + 1]], words[index + 2:]
    if program in ("node", "nodejs") and word == "--test":
        return [program, "test"], words[index:]
    if word.startswith("-") or "$" in word or "`" in word:
        return None
    return [program, "script:" + word.rsplit("/", 1)[-1]], words[index + 1:]


def _tool_head(program: str, words: list[str]) -> Optional[tuple[list[str], list[str]]]:
    """([tool, subcommand words], its options then the words after them); None for a tool the family does not know."""
    if program not in ("npm", "pnpm", "yarn", "cargo", "go", "make", "vitest", "vite", "next",
                       "jest", "pytest", "tsc", "eslint", "prettier", "ruff"):
        return None
    base = [program]
    leading: list[str] = []
    if program in ("npm", "pnpm", "yarn", "cargo", "go", "make"):
        while words and words[0].startswith("-"):
            option = words.pop(0)
            leading.append(option)
            if option in ("--workspace", "-w", "--filter", "--prefix", "-C") and words:
                leading.append(words.pop(0))
        while words and not words[0].startswith("-") and len(base) < 4:
            word = words.pop(0)
            base.append(word)
            if word not in ("run", "run-script", "exec", "x"):
                break
    if base[-1] in ("vitest", "vite", "next", "go", "cargo") and words and not words[0].startswith("-"):
        base.append(words.pop(0))
    return base, leading + words


def _flags_and_scope(words: list[str]) -> list[str]:
    """The sorted distinct flags (with the values of the parallelism and scope flags) and the operand scope."""
    flags: list[str] = []
    files = directories = 0
    skip = False
    for index, word in enumerate(words):
        if skip:
            skip = False
            continue
        if word == "--":
            continue
        if word.startswith("-"):
            flag = word.split("=", 1)[0]
            if flag in ("--maxWorkers", "--max-workers", "--workers", "--maxConcurrency", "-j",
                        "--workspace", "-w", "--filter", "--prefix", "-C", "--project", "--config",
                        "--test-concurrency"):
                value = word.split("=", 1)[1] if "=" in word else (words[index + 1] if index + 1 < len(words) else "unknown")
                flags.append(flag + "=" + value)
                skip = "=" not in word
            else:
                flags.append(flag)
        elif re.search(r"\.(?:[cm]?[jt]sx?|py|rs|go)$", word):
            files += 1
        elif "/" in word or word in (".", "test", "tests", "src"):
            directories += 1
    scope = "directory" if directories else "batch" if files > 3 else "focused" if files else None
    return sorted(set(flags)) + ([scope] if scope else [])


def identity(task: str, command: str) -> str:
    return hashlib.sha256((task + "\0" + command_shape(command)).encode()).hexdigest()[:20]


def positive(value: object) -> Optional[float]:
    try:
        number = float(cast(float, value))
        return number if math.isfinite(number) and number >= 0 else None
    except (ValueError, TypeError):
        return None


def percentile(values: Iterable[float], fraction: float) -> Optional[float]:
    ordered = sorted(values)
    return ordered[max(0, math.ceil(len(ordered) * fraction) - 1)] if ordered else None


HISTORY_TAIL_BYTES: Optional[int] = 32 << 20   # read only the newest bytes of each log (None = whole file); heavy.py sets it from routing.json history_tail_mb


def read_history(paths: Iterable[str], max_bytes: Optional[int] = None, *, cache_path: Optional[str] = None,
                 write_cache: Optional[Callable[[str, object], None]] = None) -> list[Row]:
    """Merge timing and full records by job ID, with full records taking precedence.
    Only the newest max_bytes (default HISTORY_TAIL_BYTES) of each file are read: History keeps at most history_n
    (100) samples per bucket, and a whole-file read cost ~9 s of CPU per heavy invocation at 300 MB of logs."""
    limit = HISTORY_TAIL_BYTES if max_bytes is None else max_bytes
    windows = _rotation_windows(paths, limit)
    if cache_path is not None:
        with suppress(OSError, ValueError, TypeError, KeyError, IndexError, AttributeError, RecursionError):
            return _cached_history(windows, limit, cache_path, write_cache)
    rows: dict[object, Row] = {}
    for path, limit in windows:
        if limit is None:
            continue
        try:
            with open(path, "rb") as stream:
                if limit:
                    stream.seek(0, 2)
                    size = stream.tell()
                    stream.seek(max(0, size - limit))
                    if size > limit:
                        stream.readline()          # drop the partial first line
                for line in stream:
                    try:
                        row = cast(Json, json.loads(line))
                        if not isinstance(row, dict):
                            continue
                        _merge_history_row(rows, row)
                    except (ValueError, TypeError, RecursionError):
                        continue
        except OSError:
            continue
    return list(rows.values())


def _rotation_windows(paths: Iterable[str], limit: Optional[int]) -> tuple[tuple[str, Optional[int]], ...]:
    """(path, limit) pairs that read the newest limit bytes of path.1 followed by path (limit 0 reads both whole;
    None skips path.1).
    The logs rotate by rename to path.1, so these are the same lines that path alone held before a rotation."""
    windows: list[tuple[str, Optional[int]]] = []
    for path in paths:
        try:
            active = os.path.getsize(path)
        except OSError:
            active = 0
        older = (limit - active if active < limit else None) if limit else 0
        windows += [(os.fspath(path) + ".1", older), (path, limit)]
    return tuple(windows)


_HISTORY_CACHE_VERSION = 5
_HISTORY_CHECKPOINT_BYTES = 128 << 10
_PLACEMENT_FIELDS = (
    "job", "ts", "cmd", "task", "worktree", "cwd", "exit", "host", "class", "resource_kind", "repo", "git_seed",
    "signature_repo", "signature_family", "signature_task_shape", "signature_size", "command_family",
    "vitest_workers", "runner_caps", "cpus", "duration_s", "run_s", "disk_gb", "host_overload",
)
_PLACEMENT_RESOURCES = (
    "cpu", "cpu_peak", "cpu_early_cores", "memory_gb", "memory_peak_gb", "rss_peak_gb", "phys_footprint_peak_gb",
    "memory_peak_observation_source", "memory_peak_observed_after_start_s", "disk_gb", "mac_disk_phase",
    "mac_job_disk_growth",
)


def _merge_history_row(rows: dict[object, Row], row: Row) -> None:
    key = row.get("job") or (row.get("ts"), row.get("cmd"))
    previous = rows.setdefault(key, row)
    if previous is not row:
        rows[key] = previous | row


def _placement_row(row: Row) -> Row:
    kept = {key: row[key] for key in _PLACEMENT_FIELDS if key in row}
    if "resources" in row:
        resources = row["resources"]
        kept["resources"] = ({key: resources[key] for key in _PLACEMENT_RESOURCES if key in resources}
                             if isinstance(resources, dict) else resources)
    return kept


def _read_placement_row(line: bytes) -> Optional[Row]:
    with suppress(ValueError, RecursionError):
        row = cast(Json, json.loads(line))
        if isinstance(row, dict):
            return _placement_row(row)
    return None


class _PlacementRows(list[Row]):
    def __init__(self, rows: Iterable[Row], buckets: Buckets) -> None:
        super().__init__(rows)
        self.buckets: Buckets = buckets


def _read_history_cache(path: str, limit: Optional[int], source_count: int) -> tuple[list[Json], Buckets]:
    with suppress(OSError, ValueError, TypeError, KeyError, RecursionError):
        with open(path, "rb") as stream:
            snapshot = cast(Row, json.load(stream))
        if (type(snapshot["version"]) is int and snapshot["version"] == _HISTORY_CACHE_VERSION
                and snapshot["limit"] == limit and snapshot["kind_patterns"] == [list(p) for p in KIND_PATTERNS]):
            sources, buckets = snapshot["sources"], snapshot["buckets"]
            if (isinstance(sources, list) and len(sources) == source_count and isinstance(buckets, dict)
                    and all(isinstance(bucket, list) and len(bucket) == 2 and isinstance(bucket[0], str)
                            and isinstance(bucket[1], str) and bucket[1] in DEFAULTS for bucket in buckets.values())):
                return sources, cast(Buckets, buckets)
    return [None] * source_count, {}


def _resumed(stream: IO[bytes], stat: os.stat_result, start: int,
             saved: Json) -> Optional[tuple[int, list[int], list[Row]]]:
    """A smaller active log can move the start of its .1 window backwards.
    Only a row at byte zero proves full coverage without a saved start."""
    if not file_checkpoint.resumable(stream, stat, saved):
        return None
    with suppress(ValueError, TypeError, KeyError, IndexError):
        saved = cast(Row, saved)
        offset = cast(int, saved["offset"])
        positions, records = saved["positions"], saved["records"]
        if not isinstance(positions, list) or not isinstance(records, list) or len(positions) != len(records):
            return None
        covered = -1 if positions[:1] == [0] else cast(int, saved["start"])
        first = bisect_right(cast(list[int], positions), start)
        rows = records[first:]
        if covered <= start < offset and all(isinstance(row, dict) for row in rows):
            stream.seek(offset)
            return offset, cast(list[int], positions[first:]), cast(list[Row], rows)
    return None


def _history_source(stream: IO[bytes], limit: int, saved: Json) -> tuple[Optional[Row], bool, list[Row], Optional[Row]]:
    stat, seen = file_checkpoint.observe(stream)
    size = stat.st_size
    start = size - limit if limit and size > limit else -1
    resumed = _resumed(stream, stat, start, saved)
    if resumed is None:
        stream.seek(max(0, start))
        if start >= 0 and not stream.readline(size - start).endswith(b"\n"):
            return None, saved is not None, [], None
        offset, positions, records = stream.tell(), [], []
    else:
        offset, positions, records = resumed
    partial = None
    while offset < size:
        line = stream.readline(size - offset)
        if not line:
            break
        row = _read_placement_row(line)
        if not line.endswith(b"\n"):
            partial = row
            break
        if row is not None:
            positions.append(offset)
            records.append(row)
        offset += len(line)
    changed = resumed is None or offset - resumed[0] >= _HISTORY_CHECKPOINT_BYTES
    source = cast(Row, saved)
    if changed:
        stream.seek(max(0, offset - 1))
        if offset and stream.read(1) != b"\n":
            raise ValueError("placement history changed during scan")
        source = cast(Row, dict(file_checkpoint.checkpoint(stream, stat, seen, offset), positions=positions, records=records))
        if positions[:1] != [0]:
            source["start"] = start
    return source, changed, records, partial


def _cached_history(windows: tuple[tuple[str, Optional[int]], ...], limit: Optional[int], cache_path: str,
                    write_cache: Optional[Callable[[str, object], None]]) -> list[Row]:
    saved, buckets = _read_history_cache(cache_path, limit, len(windows))
    rows: dict[object, Row] = {}
    sources: list[Optional[Row]] = []
    changed = False
    for (path, window), checkpoint in zip(windows, saved):
        try:
            if window is None:
                raise FileNotFoundError(path)
            with open(path, "rb") as stream:
                source, refresh, records, partial = _history_source(stream, window, checkpoint)
        except FileNotFoundError:
            sources.append(None)
            changed |= checkpoint is not None
            continue
        sources.append(source)
        changed |= refresh
        for row in records:
            try:
                _merge_history_row(rows, row)
            except TypeError:
                continue
        if partial is not None:
            with suppress(TypeError):
                _merge_history_row(rows, partial)
    if changed and write_cache is not None:
        commands = {cast(str, row["cmd"]) for row in rows.values() if row.get("exit") == 0 and row.get("cmd")}
        buckets = {cmd: buckets[cmd] if cmd in buckets else [command_shape(cmd), infer_kind(cmd)] for cmd in commands}
        with suppress(OSError, ValueError, TypeError, RecursionError):
            write_cache(cache_path, dict(version=_HISTORY_CACHE_VERSION, limit=limit, kind_patterns=KIND_PATTERNS,
                                         sources=sources, buckets=buckets))
    return _PlacementRows(rows.values(), buckets)


def peak_history_rows(rows: list[Row], family_of: Callable[[str], Optional[str]]) -> list[Row]:
    if not isinstance(rows, _PlacementRows):
        return rows
    families: dict[str, Optional[str]] = {}
    result: list[Row] = []
    for row in rows:
        command = row.get("cmd")
        if isinstance(command, str) and command and not row.get("signature_family"):
            if command not in families:
                try:
                    families[command] = family_of(command)
                except ValueError:
                    families[command] = None
            if family := families[command]:
                row = dict(row, signature_family=family)
        result.append(row)
    return result


class History:
    def __init__(self, rows: Iterable[Row] = ()) -> None:
        self.by_task_shape: dict[tuple[str, str], list[Row]] = {}
        self.by_shape: dict[str, list[Row]] = {}
        self.by_kind: dict[str, list[Row]] = {}
        def timestamp(row: Row) -> float:
            try:
                return datetime.datetime.fromisoformat(cast(str, row.get("ts", "")).replace("Z", "+00:00")).timestamp()
            except (ValueError, AttributeError):
                return 0
        buckets = cast(Buckets, getattr(rows, "buckets", {}))
        for row in sorted(rows, key=timestamp):
            self.add(row, buckets)

    def add(self, row: Row, buckets: Optional[Buckets] = None) -> None:
        if row.get("exit") != 0 or not row.get("cmd"):
            return
        bucket = buckets.get(cast(str, row["cmd"])) if buckets else None
        shape = bucket[0] if bucket else command_shape(cast(str, row["cmd"]))
        self.by_task_shape.setdefault((task_key(row), shape), []).append(row)
        self.by_shape.setdefault(shape, []).append(row)
        kind = row.get("resource_kind")
        if kind not in DEFAULTS:
            browser = row.get("class") == "browser"
            kind = bucket[1] if bucket and not browser else infer_kind(cast(str, row["cmd"]), browser=browser)
        self.by_kind.setdefault(kind, []).append(row)

    def cpu_reservation(self, kind: str, task: str, command: str, settings: Row) -> tuple[float, str, int]:
        return self.reservation(kind, task, command, settings, "cpu", "floor_cpus", 0.5, "margin_cpus", DEFAULTS[kind].cpu)

    def reservation(self, kind: str, task: str, command: str, settings: Row, field: str, floor_key: str,
                    floor_default: float, margin_key: str, fallback: float) -> tuple[float, str, int]:
        # measured p90 plus a small margin (margin 0: the measured p90 alone).
        floor = float(cast(float, settings.get(floor_key, floor_default)))
        margin = float(cast(float, settings.get(margin_key, 0) or 0))
        minimum = max(1, int(cast(int, settings.get("min_samples", 5))))
        count = max(minimum, int(cast(int, settings.get("history_n", 100))))
        shape = command_shape(command)
        groups = (("task+shape-p90", self.by_task_shape.get((task, shape), [])),
                  ("kind-p90", self.by_kind.get(kind, [])))
        for source, rows in groups:
            values: list[Optional[float]] = []
            for row in rows:
                resources = cast(Row, row.get("resources") or {})
                value = positive(resources.get(field))
                if field == "memory_peak_gb" and value is None:
                    value = positive(resources.get("rss_peak_gb"))
                values.append(value)
            measured = [value for value in values if value is not None][-count:]
            if len(measured) >= minimum:
                return max(floor, round(cast(float, percentile(measured, 0.9)) + margin, 4)), source, len(measured)
        default = cast(Row, settings.get("defaults", {})).get(kind, fallback)
        return max(floor, float(cast(float, default))), "kind-default", 0

    def estimate(self, kind: str, task: str, command: str) -> tuple[Cost, dict[str, str]]:
        shape = command_shape(command)
        exact = self.by_task_shape.get((task, shape), [])
        rows = exact or self.by_shape.get(shape, [])
        default = DEFAULTS[kind]
        values: dict[str, list[float]] = {key: [] for key in default.record()}
        for row in rows[-100:]:
            observed = cast(Row, row.get("resources") or {})
            candidates = {
                "cpu": observed.get("cpu", row.get("cpus")),
                "memory_gb": observed.get("memory_gb"),
                "disk_gb": observed.get("disk_gb"),
                "duration_s": row.get("duration_s", row.get("run_s")),
            }
            for key, value in candidates.items():
                number = positive(value)
                if number is not None and (number > 0 or key == "disk_gb"):
                    values[key].append(number)
        estimate = Cost(**{key: cast(float, percentile(v, 0.75)) if v else cast(float, getattr(default, key))
                           for key, v in values.items()})
        source = {key: ("task+shape" if exact else "shape") if v else "kind-default" for key, v in values.items()}
        return estimate, source


def job_capabilities(job: Fields, platform: Optional[str]) -> list[str]:
    names = cast("list[str]", job.get("capabilities") or [])
    if platform == "linux" and "gui_session" not in cast("Collection[str]", job.get("requirements") or ()):
        return [name for name in names if name != "gui_session"]
    return names


def local_placement_block(kind: str, limit: float, cfg: Fields, job: Fields) -> Optional[str]:
    if limit <= 0:
        return "%s jobs never run on the Pro" % kind
    if "gui_session" not in job_capabilities(job, sys.platform):
        return None
    command = cast(Optional[str], cast(Fields, cast(Fields, cfg.get("capability_probes") or {}).get("gui_session") or {}).get("cmd"))
    if not command:
        return "gui_session: probe is not configured"
    try:
        result = subprocess.run(["/bin/sh", "-c", command], capture_output=True, text=True, timeout=3)
        return None if result.returncode == 0 else "gui_session: " + (result.stderr.strip() or "probe failed")
    except (OSError, subprocess.TimeoutExpired):
        return "gui_session: could not check the macOS GUI session"


def node_probe_verdict(name: str, verdict: Json, sampled_at: Optional[float]) -> Json:
    """A stale Node failure is pending until the runner reports a fresh verdict."""
    from remote import cr_remote

    if isinstance(verdict, dict) and verdict.get("ok") is False:
        age = verdict.get("age_s")
        elapsed = max(0, time.time() - sampled_at) if sampled_at is not None else 0
        ttl = cast("Callable[[str], float]", cr_remote.capability_ttl)
        if type(age) not in (int, float) or not 0 <= cast(float, age) + elapsed < ttl(name):
            return {"ok": None, "error": "probe pending"}
    return verdict


def capability_block(probe: Optional[Probe], names: Iterable[str], strict: Collection[str]) -> Optional[str]:
    probe = probe or {}
    caps = cast(Probe, probe.get("capabilities") or {})
    for name in names:
        verdict = caps.get(name)
        if name.startswith("node@"):
            verdict = node_probe_verdict(name, verdict, cast(Optional[float], probe.get("_probe_t")))
        if not isinstance(verdict, dict):
            verdict = {"error": "no verdict"}
        if verdict.get("ok") is False and verdict.get("error") != "probe pending":
            return "%s: %s" % (name, cast(str, verdict.get("error") or "probe failed")[:120])
        if (name in strict or name.startswith("gate_")) and verdict.get("ok") is not True:
            return "%s: not known on this host yet (%s)" % (name, verdict.get("error"))
    return None


def merge_gate_verdicts(probe: Optional[Probe], previous: Probe, now: float) -> Probe:
    """Keep completed gate verdicts separate from the current host sample."""
    history: Optional[Probe] = cast(Optional[Probe], previous.get("gate_verdicts"))
    if history is None:
        old = cast(Probe, previous.get("p") or previous.get("last_good") or {})
        at = cast(float, old.get("_probe_t", previous.get("good_t", previous.get("_t", now))))
        history = {}
        remember_gate_verdicts(history, cast(Probe, old.get("capabilities") or {}), at)
    if probe is not None:
        caps = cast(Probe, probe.get("capabilities") or {})
        remember_gate_verdicts(history, caps, now)
        for name, current in caps.items():
            if name in history and isinstance(current, dict) and current.get("error") == "probe pending":
                saved = cast(Probe, history[name])
                caps[name] = dict(cast(Probe, saved["verdict"]), age_s=max(0, int(now - cast(float, saved["at"]))), stale=True)
    return history


def remember_gate_verdicts(history: Probe, caps: Probe, now: float) -> None:
    for name, verdict in caps.items():
        if (name.startswith("gate_") and isinstance(verdict, dict) and type(verdict.get("ok")) is bool
                and verdict.get("error") != "probe pending"):
            history[name] = {"at": now - cast(float, verdict.get("age_s", 0)), "verdict": verdict}


def stale_capability_notes(host: str, probe: Optional[Probe], names: Iterable[str]) -> Iterator[str]:
    caps = cast(Probe, (probe or {}).get("capabilities") or {})
    for name in names:
        verdict = cast(Probe, caps.get(name) or {})
        if verdict.get("stale") and verdict.get("ok"):
            yield "%s: %s verdict is stale (%ds old)" % (host, name, verdict["age_s"])


def host_node_version(spec: str, probe: Optional[Probe]) -> Optional[str]:
    from remote import cr_remote
    try:
        return cast("Callable[[str, Json], Optional[str]]", cr_remote.matching_node_version)(
            spec, (probe or {}).get("node_versions", []))
    except OSError:  # LTS labels need the release index.
        return None


def node_requirement_block(spec: Optional[str], probe: Optional[Probe]) -> Optional[str]:
    if spec and not host_node_version(spec, probe):
        return "Node %s missing from runner cache (installed: %s)" % (
            spec, ", ".join(cast("list[str]", (probe or {}).get("node_versions", []))) or "none reported")
    return None


def node_nowhere(spec: str, hosts: Collection[str], probes: Mapping[str, Optional[Probe]], pro_probe: Optional[Probe] = None, *,
                 node_pin: Optional[str] = None) -> Optional[str]:
    """Report when all eligible hosts lack the release or have a fresh failure for the job's Node need."""
    inventories = [(name, probes.get(name)) for name in hosts] + ([(LOCAL_HOST, pro_probe)] if pro_probe is not None else [])
    known = all(p and "node_versions" in p and "node" not in cast(Probe, p.get("disk_slow") or {}) for _, p in inventories)
    failed: dict[str, Json] = {}
    if node_pin == spec:
        capability = "node@" + cast(str, node_pin)
        for name, probe in inventories:
            probe = probe or {}
            verdict = node_probe_verdict(capability, cast(Probe, probe.get("capabilities") or {}).get(capability),
                                         cast(Optional[float], probe.get("_probe_t")))
            if isinstance(verdict, dict) and verdict.get("ok") is False and verdict.get("error") != "probe pending":
                failed[name] = verdict.get("error") or "probe failed"
    if (spec.startswith("lts") or not inventories or not known
            or any(host_node_version(spec, p) for name, p in inventories if name not in failed)):
        return None
    return ("Node %s is on no eligible host (%s) and in no lease profile; install it in the runner cache or change the "
            + "pin%s") % (spec, ", ".join(sorted(set(hosts)) + ([LOCAL_HOST] if pro_probe is not None else [])), "".join(
            "; node@%s failed on %s: %s" % (spec, name, str(error)[:80]) for name, error in sorted(failed.items())))


PREFER_NOT_REASON = "prefer-not: a rerun waits for another host first"


def rerun_preference(environ: Mapping[str, str]) -> dict[str, object]:
    """The soft placement of a rerun. Only heavy's own rerun hook sets HEAVY_RERUN, as JSON
    {"of": first job, "avoid": [first host], "until": epoch, "mode": "shadow" | "on"}; a caller sets nothing.
    -> {} or {"rerun_of", "rerun_mode", "prefer_not", "prefer_until"} for _GATE_JOB (CIQ reads the same keys). A
    missing or unknown mode is shadow: CIQ then queues the rerun behind every real job of its lane."""
    try:
        value = cast(Probe, json.loads(environ.get("HEAVY_RERUN") or "{}"))
        return {"rerun_of": str(value["of"]), "prefer_until": float(cast(float, value.get("until") or 0)),
                "rerun_mode": "on" if value.get("mode") == "on" else "shadow",
                "prefer_not": sorted({str(h) for h in cast("list[Json]", value.get("avoid") or ()) if h})}
    except (ValueError, TypeError, KeyError, AttributeError):
        return {}


def prefer_other_hosts(candidates: list[tuple[float, str]], probes: Mapping[str, object], incapable: Collection[str],
                       slotless: Collection[str], capacity_reasons: dict[str, str], job: Fields, now: float) -> None:
    """Until prefer_until, leave a rerun's prefer_not hosts out of this pass while another host could take it
    (it answered its probe and is not refused, or only waits for a copy slot). Then, or with no such host, the
    first host is a candidate again."""
    avoid = set(cast("Iterable[str]", job.get("prefer_not") or ()))
    if not avoid or now >= float(cast(float, job.get("prefer_until") or 0)):
        return
    if not any(name not in avoid and (name in slotless or (probes.get(name) and name not in incapable))
               for name in set(probes) | set(slotless)):
        return
    for _, name in candidates:
        if name in avoid:
            capacity_reasons[name] = PREFER_NOT_REASON
    candidates[:] = [item for item in candidates if item[1] not in avoid]


DOWN_GIVE_UP_S = 120.0     # an excluded job gives up once every other host has been down this long of its wait


def down_hosts(eligible: Iterable[str], excluded: Collection[str], probes: Mapping[str, object], incapable: Collection[str],
               slotless: Collection[str]) -> list[str]:
    """The eligible hosts that the job may use, when none of them can take it: none answered its probe unrefused or
    only waits for a copy slot. [] when one can. A host down or closed for DOWN_GIVE_UP_S must not keep an excluded
    job waiting; one closed briefly (a drain, between two probe cycles) must not make it fail."""
    allowed = sorted({name for name in eligible if name not in excluded})
    if any(name in slotless or (probes.get(name) and name not in incapable) for name in allowed):
        return []
    return allowed


def excluded_message(eligible: Iterable[str], excluded: Mapping[str, str], down: Collection[str] = ()) -> str:
    message = "all compatible hosts are excluded for this job (%s) and no outside runner is available" % (
        ", ".join("%s: %s" % (name, excluded[name]) for name in sorted(set(eligible)) if name in excluded))
    return message + ("; the other compatible hosts are down for %.0f s: %s" % (DOWN_GIVE_UP_S, ", ".join(down))
                      if down else "")
