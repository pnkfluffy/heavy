"""Resource estimates and job kinds from the run history. All sizes use GiB."""

from bisect import bisect_right
from contextlib import suppress
from dataclasses import asdict, dataclass
from functools import lru_cache
import file_checkpoint
import hashlib
import json
import math
import os
import re
import shlex
import subprocess
import sys
import time
import datetime

import site_config

LOCAL_HOST = site_config.get("hosts.local_alias")     # the pseudo host of a job copy on the caller itself


@dataclass(frozen=True)
class Cost:
    cpu: float
    memory_gb: float
    disk_gb: float
    duration_s: float

    def record(self):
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
    ("browser", r"playwright|puppeteer|chrom(e|ium)|storybook|" + "".join(word + "|" for word in site_config.get("projects.browser_words")) + r"parity|\be2e\b|webkit|headless|--browser"),
    ("docker/services", r"\b(docker|colima|podman)\b"),
    ("typecheck", r"\btsc\b|type[-:]?check|\bcargo check\b"),
    ("lint", r"eslint|prettier|\blint\b|ruff|clippy"),
    ("test", r"\b(test|pytest|unittest|vitest|jest|bench|coverage)\b|_test\.py\b|test[_:]"),
    ("script", r"\b(python[23]?|bash|zsh|sh|node|uv)\b|\.py\b"),
)


def capability_command(command):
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


def infer_kind(command, declared=None, services=False, browser=False, forced_class=None):
    declared = {"docker": "docker/services", "services": "docker/services"}.get(declared, declared)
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
def command_shape(command):
    try:
        words = shlex.split(command)
    except ValueError:
        words = command.split()
    shaped = []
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


def task_key(row):
    return row.get("task") or "%s:%s" % (row.get("worktree", ""), row.get("cwd", "."))


NUM_RX = re.compile(r"(?<![A-Za-z])\d+(?![A-Za-z])")


def task_shape(task, root=None):
    """Declared task labels with their numbers blanked ("app-unit-batch-<n>"); None for the default root:cwd."""
    if not task or (root and task.startswith(root)) or "/" in task:
        return None
    return NUM_RX.sub("<n>", task)


def task_family(task):
    """The history key that groups runs of one task shape: numbered batch labels share it, a root:cwd key keeps its own."""
    return task_shape(task) or task


@lru_cache(maxsize=4096)
def command_family(command):
    """Stable workload identity; unsupported shell composition keeps legacy sizing."""
    lexer = shlex.shlex(command, posix=True, punctuation_chars=";&|<>()")
    lexer.whitespace_split = True
    lexer.commenters = ""
    try:
        words = list(lexer)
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
        if program == "env":
            words.pop(0)
            while words and words[0].startswith("-"):
                option = words.pop(0)
                if option in ("-u", "--unset") and words:
                    words.pop(0)
                elif option not in ("-i", "--ignore-environment", "--"):
                    return None
        elif program == "time":
            words.pop(0)
            while words and words[0] in ("-p", "--"):
                words.pop(0)
            if words and words[0].startswith("-"):
                return None
        elif program == "timeout":
            words.pop(0)
            while words and words[0].startswith("-"):
                option = words.pop(0)
                if option in ("-s", "--signal", "-k", "--kill-after") and words:
                    words.pop(0)
                elif option not in ("--preserve-status", "--foreground", "--verbose") and not option.startswith(("--signal=", "--kill-after=")):
                    return None
            if not words or not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?[smhd]?", words.pop(0)):
                return None
            if words and words[0] == "--":
                words.pop(0)
        elif program == "nice":
            words.pop(0)
            if words and words[0] in ("-n", "--adjustment"):
                words = words[2:]
            elif words and (re.fullmatch(r"-\d+", words[0]) or words[0].startswith("--adjustment=")):
                words.pop(0)
            if words and words[0] == "--":
                words.pop(0)
        elif program == "npx":
            words.pop(0)
            while words and words[0] in ("-y", "--yes", "--no-install", "--"):
                words.pop(0)
            if words and words[0].startswith("-"):
                return None
        elif program == "uv" and words[1:2] == ["run"]:
            words = words[2:]
            while words and words[0].startswith("-"):
                option = words.pop(0)
                if option in ("--with", "--with-requirements", "--project", "--directory", "--python") and words:
                    words.pop(0)
                elif option not in ("--no-project", "--no-sync", "--frozen", "--locked", "--offline", "--") and not option.startswith(("--with=", "--project=", "--python=")):
                    return None
        else:
            words.pop(0)
            break
    else:
        return None
    shell = program in ("sh", "bash", "zsh")
    interpreter = shell or program in ("tsx", "ts-node") or re.fullmatch(r"python(?:[23](?:\.\d+)?)?|node(?:js)?|ruby|perl", program)
    if interpreter:
        for word in words:
            if (word in ("-c", "--command", "-e", "--eval", "--print", "-p") or
                    word.startswith(("--command=", "--eval=", "--print=", "-c", "-e", "-p")) or
                    (shell and re.fullmatch(r"-[a-z]*c[a-z]*", word))):
                return None
        program = re.sub(r"python[23](?:\.\d+)?", "python", program)
        mode = None
        skip = False
        if program == "python":
            value_options = ("-W", "-X")
            plain_options = ("-u", "-B", "-E", "-I", "-O", "-OO", "-q", "-s", "-S", "-v")
        elif shell:
            value_options = ("-o", "-O")
            plain_options = ("-l", "-n", "-u", "-f", "-x")
        elif program in ("node", "nodejs"):
            value_options = ("-r", "--require", "--import", "--input-type")
            plain_options = ("--no-warnings", "--enable-source-maps")
        else:
            value_options = plain_options = ()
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
            if word in plain_options:
                continue
            if program == "python" and word == "-m" and index + 1 < len(words):
                if "$" in words[index + 1] or "`" in words[index + 1]:
                    return None
                mode = "module:" + words[index + 1]
                words = words[index + 2:]
                break
            if program in ("node", "nodejs") and word == "--test":
                mode = "test"
                words = words[index:]
                break
            if not word.startswith("-"):
                if "$" in word or "`" in word:
                    return None
                mode = "script:" + word.rsplit("/", 1)[-1]
                words = words[index + 1:]
                break
            return None
        if mode is None:
            return None
        base = [program, mode]
    else:
        if program not in ("npm", "pnpm", "yarn", "cargo", "go", "make", "vitest", "vite", "next",
                           "jest", "pytest", "tsc", "eslint", "prettier", "ruff"):
            return None
        base = [program]
        leading = []
        if program in ("npx", "npm", "pnpm", "yarn", "cargo", "go", "uv", "make"):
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
        words = leading + words
    flags = []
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
    return "v2:" + json.dumps(base + sorted(set(flags)) + ([scope] if scope else []))


def identity(task, command):
    return hashlib.sha256((task + "\0" + command_shape(command)).encode()).hexdigest()[:20]


def positive(value):
    try:
        number = float(value)
        return number if math.isfinite(number) and number >= 0 else None
    except (ValueError, TypeError):
        return None


def percentile(values, fraction):
    ordered = sorted(values)
    return ordered[max(0, math.ceil(len(ordered) * fraction) - 1)] if ordered else None


def _median(values):
    ordered = sorted(values)
    middle = len(ordered) // 2
    return ordered[middle] if len(ordered) % 2 else (ordered[middle - 1] + ordered[middle]) / 2


HOST_SPEED_MIN_RUNS = 3     # a host's speed on a task counts from this many passing runs there
HOST_SPEED_RUNS = 30        # and reads its newest runs only: a host that was upgraded is fast again within days


HISTORY_TAIL_BYTES = 32 << 20   # read only the newest bytes of each log (None = whole file); heavy.py sets it from routing.json history_tail_mb


def read_history(paths, max_bytes=None, *, cache_path=None, write_cache=None):
    """Merge timing and full records by job ID, with full records taking precedence.
    Only the newest max_bytes (default HISTORY_TAIL_BYTES) of each file are read: History keeps at most history_n
    (100) samples per bucket, and a whole-file read cost ~9 s of CPU per heavy invocation at 300 MB of logs."""
    limit = HISTORY_TAIL_BYTES if max_bytes is None else max_bytes
    windows = _rotation_windows(paths, limit)
    if cache_path is not None:
        with suppress(OSError, ValueError, TypeError, KeyError, IndexError, AttributeError, RecursionError):
            return _cached_history(windows, limit, cache_path, write_cache)
    rows = {}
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
                        row = json.loads(line)
                        if not isinstance(row, dict):
                            continue
                        _merge_history_row(rows, row)
                    except (ValueError, TypeError, RecursionError):
                        continue
        except OSError:
            continue
    return list(rows.values())


def _rotation_windows(paths, limit):
    """(path, limit) pairs that read the newest limit bytes of path.1 followed by path (limit 0 reads both whole;
    None skips path.1).
    The logs rotate by rename to path.1, so these are the same lines that path alone held before a rotation."""
    windows = []
    for path in paths:
        try:
            active = os.path.getsize(path)
        except OSError:
            active = 0
        older = limit - active if limit else 0
        windows += [(os.fspath(path) + ".1", older if not limit or older > 0 else None), (path, limit)]
    return tuple(windows)


_HISTORY_CACHE_VERSION = 4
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


def _merge_history_row(rows, row):
    key = row.get("job") or (row.get("ts"), row.get("cmd"))
    previous = rows.setdefault(key, row)
    if previous is not row:
        rows[key] = previous | row


def _placement_row(row):
    kept = {key: row[key] for key in _PLACEMENT_FIELDS if key in row}
    if "resources" in row:
        resources = row["resources"]
        kept["resources"] = ({key: resources[key] for key in _PLACEMENT_RESOURCES if key in resources}
                             if isinstance(resources, dict) else resources)
    return kept


def _read_placement_row(line):
    with suppress(ValueError, RecursionError):
        row = json.loads(line)
        if isinstance(row, dict):
            return _placement_row(row)
    return None


class _PlacementRows(list):
    def __init__(self, rows, buckets):
        super().__init__(rows)
        self.buckets = buckets


def _read_history_cache(path, limit, source_count):
    with suppress(OSError, ValueError, TypeError, KeyError, RecursionError):
        with open(path, "rb") as stream:
            snapshot = json.load(stream)
        if (type(snapshot["version"]) is int and snapshot["version"] == _HISTORY_CACHE_VERSION
                and snapshot["limit"] == limit and snapshot["kind_patterns"] == [list(p) for p in KIND_PATTERNS]):
            sources, buckets, receipts = snapshot["sources"], snapshot["buckets"], snapshot["receipts"]
            if (isinstance(sources, list) and len(sources) == source_count and isinstance(receipts, list)
                    and isinstance(buckets, dict)
                    and all(isinstance(bucket, list) and len(bucket) == 2 and isinstance(bucket[0], str)
                            and isinstance(bucket[1], str) and bucket[1] in DEFAULTS for bucket in buckets.values())):
                return sources, buckets, receipts
    return [None] * source_count, {}, []


def _receipt_difference(base, row):
    return {key: value for key, value in row.items()
            if key not in base or type(value) is not type(base[key])
            or isinstance(value, (list, dict)) or value != base[key]
            or (type(value) is float and value == 0 and math.copysign(1, value) != math.copysign(1, base[key]))}


def _receipt_reference(receipt, bases, receipts):
    job = receipt.get("job")
    base_index = bases.get(job) if isinstance(job, str) and job else None
    if base_index is not None:
        base = receipts[base_index]
        base_resources, resources = base.get("resources"), receipt.get("resources")
        if (isinstance(base_resources, dict) and isinstance(resources, dict)
                and base.keys() <= receipt.keys() and base_resources.keys() <= resources.keys()):
            patch = _receipt_difference(base, receipt)
            del patch["resources"]
            return [base_index, patch, _receipt_difference(base_resources, resources)]
    index = len(receipts)
    if isinstance(job, str) and job:
        bases.setdefault(job, index)
    receipts.append(receipt)
    return index


def _pack_history_sources(sources):
    bases, receipts = {}, []
    packed = [dict(source, records=[_receipt_reference(row, bases, receipts) for row in source["records"]])
              if source is not None else None for source in sources]
    return packed, receipts


def _restore_receipts(records, receipts):
    restored = []
    for record in records:
        if type(record) is int:
            index, patch, resources = record, None, None
        else:
            index, patch, resources = record
            if not isinstance(patch, dict) or not isinstance(resources, dict):
                raise ValueError("invalid placement receipt fields")
        if type(index) is not int or index < 0:
            raise ValueError("invalid placement receipt reference")
        base = receipts[index]
        if not isinstance(base, dict):
            raise ValueError("invalid placement receipt")
        if patch is None:
            row = base
        else:
            row = base | patch
            if resources:
                row["resources"] = base["resources"] | resources
        restored.append(row)
    return restored


def _same_history_source(stream, stat, saved):
    return (isinstance(saved, dict) and isinstance(saved.get("records"), list)
            and isinstance(saved.get("positions"), list) and len(saved["records"]) == len(saved["positions"])
            and file_checkpoint.resumable(stream, stat, saved))


def _history_source(stream, limit, saved, receipts):
    stat, seen = file_checkpoint.observe(stream)
    size = stat.st_size
    start = size - limit if limit and size > limit else -1
    reusable = _same_history_source(stream, stat, saved) and start < saved["offset"]
    if reusable:
        try:
            first = bisect_right(saved["positions"], start)
            positions = saved["positions"][first:]
            records = _restore_receipts(saved["records"][first:], receipts)
            offset = saved["offset"]
            stream.seek(offset)
        except (ValueError, TypeError, KeyError, IndexError):
            reusable = False
    if not reusable:
        stream.seek(max(0, start))
        if start >= 0 and not stream.readline(size - start).endswith(b"\n"):
            return None, saved is not None, [], None
        offset = stream.tell()
        positions, records = [], []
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
    changed = not reusable or offset - saved["offset"] >= _HISTORY_CHECKPOINT_BYTES
    source = saved
    if changed:
        stream.seek(max(0, offset - 1))
        if offset and stream.read(1) != b"\n":
            raise ValueError("placement history changed during scan")
        source = dict(file_checkpoint.checkpoint(stream, stat, seen, offset), positions=positions, records=records)
    return source, changed, records, partial


def _cached_history(windows, limit, cache_path, write_cache):
    saved, buckets, receipts = _read_history_cache(cache_path, limit, len(windows))
    rows, sources = {}, []
    changed = False
    for (path, window), checkpoint in zip(windows, saved):
        try:
            if window is None:
                raise FileNotFoundError(path)
            with open(path, "rb") as stream:
                source, refresh, records, partial = _history_source(stream, window, checkpoint, receipts)
        except FileNotFoundError:
            sources.append((None, False))
            changed |= checkpoint is not None
            continue
        sources.append((source, refresh))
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
        commands = {row["cmd"] for row in rows.values() if row.get("exit") == 0 and row.get("cmd")}
        buckets = {cmd: buckets[cmd] if cmd in buckets else [command_shape(cmd), infer_kind(cmd)] for cmd in commands}
        unpacked = [dict(source, records=_restore_receipts(source["records"], receipts))
                    if source is not None and not refresh else source for source, refresh in sources]
        sources, receipts = _pack_history_sources(unpacked)
        with suppress(OSError, ValueError, TypeError, RecursionError):
            write_cache(cache_path, dict(version=_HISTORY_CACHE_VERSION, limit=limit, kind_patterns=KIND_PATTERNS,
                                         sources=sources, buckets=buckets, receipts=receipts))
    return _PlacementRows(rows.values(), buckets)


def peak_history_rows(rows, family_of):
    if not isinstance(rows, _PlacementRows):
        return rows
    families, result = {}, []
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
    def __init__(self, rows=()):
        self.by_task_shape = {}
        self.by_family_shape = {}
        self.by_shape = {}
        self.by_kind = {}
        self.seconds_by_host = {}      # (task, command shape, repository) -> {host: [run seconds, oldest first]}
        def timestamp(row):
            try:
                return datetime.datetime.fromisoformat(row.get("ts", "").replace("Z", "+00:00")).timestamp()
            except (ValueError, AttributeError):
                return 0
        buckets = getattr(rows, "buckets", {})
        for row in sorted(rows, key=timestamp):
            self.add(row, buckets)

    def add(self, row, buckets=None):
        if row.get("exit") != 0 or not row.get("cmd"):
            return
        bucket = buckets.get(row["cmd"]) if buckets else None
        shape = bucket[0] if bucket else command_shape(row["cmd"])
        self.by_task_shape.setdefault((task_key(row), shape), []).append(row)
        self.by_family_shape.setdefault((task_family(task_key(row)), shape), []).append(row)
        self.by_shape.setdefault(shape, []).append(row)
        kind = row.get("resource_kind")
        if kind not in DEFAULTS:
            browser = row.get("class") == "browser"
            kind = bucket[1] if bucket and not browser else infer_kind(row["cmd"], browser=browser)
        self.by_kind.setdefault(kind, []).append(row)
        seconds, host = positive(row.get("duration_s", row.get("run_s"))), row.get("host")
        if seconds and isinstance(host, str) and host:
            self.seconds_by_host.setdefault((task_key(row), shape, row.get("repo")), {}).setdefault(host, []).append(seconds)

    def host_speeds(self, task, command, repo=None, *, minimum=HOST_SPEED_MIN_RUNS, recent=HOST_SPEED_RUNS):
        """{host: speed} for this job, learned from the passing runs: 1.0 is the fastest host, 0.25 a host that takes
        four times as long. A host's speed is that of the job's own task, command and repository where it ran there
        and on another host at least `minimum` times each; else the geometric mean over every task that did. A host
        with no such run is left out: the caller ranks it as the fastest, so a new host is tried and measured."""
        def of(hosts):
            medians = {host: _median(runs[-recent:]) for host, runs in hosts.items() if len(runs) >= minimum}
            fastest = min(medians.values(), default=0)
            return {host: fastest / value for host, value in medians.items()} if len(medians) > 1 and fastest > 0 else {}
        logs = {}
        for hosts in self.seconds_by_host.values():
            for host, speed in of(hosts).items():
                logs.setdefault(host, []).append(math.log(speed))
        speeds = {host: math.exp(sum(values) / len(values)) for host, values in logs.items()}
        speeds.update(of(self.seconds_by_host.get((task, command_shape(command), repo), {})))
        return {host: round(speed, 3) for host, speed in speeds.items()}

    def cpu_reservation(self, kind, task, command, settings):
        return self.reservation(kind, task, command, settings, "cpu", "floor_cpus", 0.5, "margin_cpus", DEFAULTS[kind].cpu)

    def cpu_mean(self, kind, task, command, settings):
        """The measured-mean CPU estimate for CIQ: p90 with no margin over the task family and command shape, then the
        kind. The family bucket leaves out runs on an overloaded host while min_samples clean runs remain; the kind
        bucket keeps them, because there they are the heavy jobs of the kind, not a slowed copy of this one."""
        floor = float(settings.get("floor_cpus", 0.5))
        minimum = max(1, int(settings.get("min_samples", 5)))
        count = max(minimum, int(settings.get("history_n", 100)))
        groups = (("family+shape-p90", self.by_family_shape.get((task_family(task), command_shape(command)), []), True),
                  ("kind-p90", self.by_kind.get(kind, []), False))
        for source, rows, skip_overload in groups:
            measured = [(value, bool(row.get("host_overload"))) for row in rows
                        if (value := positive((row.get("resources") or {}).get("cpu"))) is not None]
            clean = [value for value, overloaded in measured if not overloaded][-count:]
            values = clean if skip_overload and len(clean) >= minimum else [value for value, _ in measured][-count:]
            if len(values) >= minimum:
                return max(floor, round(percentile(values, 0.9), 4)), source, len(values)
        default = settings.get("defaults", {}).get(kind, DEFAULTS[kind].cpu)
        return max(floor, float(default)), "kind-default", 0

    def reservation(self, kind, task, command, settings, field, floor_key, floor_default, margin_key, fallback):
        # measured p90 plus a small margin (margin 0: the measured p90 alone).
        floor = float(settings.get(floor_key, floor_default))
        margin = float(settings.get(margin_key, 0) or 0)
        minimum = max(1, int(settings.get("min_samples", 5)))
        count = max(minimum, int(settings.get("history_n", 100)))
        shape = command_shape(command)
        groups = (("task+shape-p90", self.by_task_shape.get((task, shape), [])),
                  ("kind-p90", self.by_kind.get(kind, [])))
        for source, rows in groups:
            values = []
            for row in rows:
                resources = row.get("resources") or {}
                value = positive(resources.get(field))
                if field == "memory_peak_gb" and value is None:
                    value = positive(resources.get("rss_peak_gb"))
                values.append(value)
            values = [value for value in values if value is not None][-count:]
            if len(values) >= minimum:
                return max(floor, round(percentile(values, 0.9) + margin, 4)), source, len(values)
        default = settings.get("defaults", {}).get(kind, fallback)
        return max(floor, float(default)), "kind-default", 0

    def estimate(self, kind, task, command):
        shape = command_shape(command)
        exact = self.by_task_shape.get((task, shape), [])
        rows = exact or self.by_shape.get(shape, [])
        default = DEFAULTS[kind]
        values = {key: [] for key in default.record()}
        for row in rows[-100:]:
            observed = row.get("resources") or {}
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
        estimate = Cost(**{key: percentile(v, 0.75) if v else getattr(default, key) for key, v in values.items()})
        source = {key: ("task+shape" if exact else "shape") if v else "kind-default" for key, v in values.items()}
        return estimate, source


def job_capabilities(job, platform):
    names = job.get("capabilities") or []
    if platform == "linux" and "gui_session" not in (job.get("requirements") or ()):
        return [name for name in names if name != "gui_session"]
    return names


def local_placement_block(kind, limit, cfg, job):
    if limit <= 0:
        return "%s jobs never run on the Pro" % kind
    if "gui_session" not in job_capabilities(job, sys.platform):
        return None
    command = ((cfg.get("capability_probes") or {}).get("gui_session") or {}).get("cmd")
    if not command:
        return "gui_session: probe is not configured"
    try:
        result = subprocess.run(["/bin/sh", "-c", command], capture_output=True, text=True, timeout=3)
        return None if result.returncode == 0 else "gui_session: " + (result.stderr.strip() or "probe failed")
    except (OSError, subprocess.TimeoutExpired):
        return "gui_session: could not check the macOS GUI session"


def node_probe_verdict(name, verdict, sampled_at):
    """A stale Node failure is pending until the runner reports a fresh verdict."""
    from remote.cr_remote import capability_ttl

    if isinstance(verdict, dict) and verdict.get("ok") is False:
        age = verdict.get("age_s")
        elapsed = max(0, time.time() - sampled_at) if sampled_at is not None else 0
        if type(age) not in (int, float) or not 0 <= age + elapsed < capability_ttl(name):
            return {"ok": None, "error": "probe pending"}
    return verdict


def capability_block(probe, names, strict):
    probe = probe or {}
    caps = probe.get("capabilities") or {}
    for name in names:
        verdict = caps.get(name)
        if name.startswith("node@"):
            verdict = node_probe_verdict(name, verdict, probe.get("_probe_t"))
        if not isinstance(verdict, dict):
            verdict = {"error": "no verdict"}
        if verdict.get("ok") is False and verdict.get("error") != "probe pending":
            return "%s: %s" % (name, (verdict.get("error") or "probe failed")[:120])
        if (name in strict or name.startswith("gate_")) and verdict.get("ok") is not True:
            return "%s: not known on this host yet (%s)" % (name, verdict.get("error"))
    return None


def merge_gate_verdicts(probe, previous, now):
    """Keep completed gate verdicts separate from the current host sample."""
    history = previous.get("gate_verdicts")
    if history is None:
        old = previous.get("p") or previous.get("last_good") or {}
        at = old.get("_probe_t", previous.get("good_t", previous.get("_t", now)))
        history = {}
        remember_gate_verdicts(history, old.get("capabilities") or {}, at)
    if probe is not None:
        caps = probe.get("capabilities") or {}
        remember_gate_verdicts(history, caps, now)
        for name, current in caps.items():
            if name in history and isinstance(current, dict) and current.get("error") == "probe pending":
                saved = history[name]
                caps[name] = dict(saved["verdict"], age_s=max(0, int(now - saved["at"])), stale=True)
    return history


def remember_gate_verdicts(history, caps, now):
    for name, verdict in caps.items():
        if (name.startswith("gate_") and isinstance(verdict, dict) and type(verdict.get("ok")) is bool
                and verdict.get("error") != "probe pending"):
            history[name] = {"at": now - verdict.get("age_s", 0), "verdict": verdict}


def stale_capability_notes(host, probe, names):
    caps = (probe or {}).get("capabilities") or {}
    for name in names:
        verdict = caps.get(name) or {}
        if verdict.get("stale") and verdict.get("ok"):
            yield "%s: %s verdict is stale (%ds old)" % (host, name, verdict["age_s"])


def host_node_version(spec, probe):
    from remote.cr_remote import matching_node_version
    try:
        return matching_node_version(spec, (probe or {}).get("node_versions", []))
    except OSError:  # LTS labels need the release index.
        return None


def node_requirement_block(spec, probe):
    if spec and not host_node_version(spec, probe):
        return "Node %s missing from runner cache (installed: %s)" % (
            spec, ", ".join((probe or {}).get("node_versions", [])) or "none reported")
    return None


def node_nowhere(spec, hosts, probes, pro_probe=None, *, node_pin=None):
    """Report when all eligible hosts lack the release or have a fresh failure for the job's Node need."""
    inventories = [(name, probes.get(name)) for name in hosts] + ([(LOCAL_HOST, pro_probe)] if pro_probe is not None else [])
    known = all(p and "node_versions" in p and "node" not in (p.get("disk_slow") or {}) for _, p in inventories)
    failed = {}
    if node_pin == spec:
        capability = "node@" + node_pin
        for name, probe in inventories:
            probe = probe or {}
            verdict = node_probe_verdict(capability, (probe.get("capabilities") or {}).get(capability),
                                         probe.get("_probe_t"))
            if isinstance(verdict, dict) and verdict.get("ok") is False and verdict.get("error") != "probe pending":
                failed[name] = verdict.get("error") or "probe failed"
    if (spec.startswith("lts") or not inventories or not known
            or any(host_node_version(spec, p) for name, p in inventories if name not in failed)):
        return None
    return "Node %s is on no eligible host (%s) and in no lease profile; install it in the runner cache or change the " \
        "pin%s" % (spec, ", ".join(sorted(set(hosts)) + ([LOCAL_HOST] if pro_probe is not None else [])), "".join(
            "; node@%s failed on %s: %s" % (spec, name, str(error)[:80]) for name, error in sorted(failed.items())))


PREFER_NOT_REASON = "prefer-not: a rerun waits for another host first"


def rerun_preference(environ):
    """The soft placement of a rerun (flake step 2). Only heavy's own rerun hook sets HEAVY_RERUN, as JSON
    {"of": first job, "avoid": [first host], "until": epoch, "mode": "shadow" | "on"}; a caller sets nothing.
    -> {} or {"rerun_of", "rerun_mode", "prefer_not", "prefer_until"} for _GATE_JOB (CIQ reads the same keys). A
    missing or unknown mode is shadow: CIQ then queues the rerun behind every real job of its lane."""
    try:
        value = json.loads(environ.get("HEAVY_RERUN") or "{}")
        return {"rerun_of": str(value["of"]), "prefer_until": float(value.get("until") or 0),
                "rerun_mode": "on" if value.get("mode") == "on" else "shadow",
                "prefer_not": sorted({str(h) for h in value.get("avoid") or () if h})}
    except (ValueError, TypeError, KeyError, AttributeError):
        return {}


def prefer_other_hosts(candidates, probes, incapable, slotless, capacity_reasons, job, now):
    """Until prefer_until, leave a rerun's prefer_not hosts out of this pass while another host could take it
    (it answered its probe and is not refused, or only waits for a copy slot). Then, or with no such host, the
    first host is a candidate again."""
    avoid = set(job.get("prefer_not") or ())
    if not avoid or now >= float(job.get("prefer_until") or 0):
        return
    if not any(name not in avoid and (name in slotless or (probes.get(name) and name not in incapable))
               for name in set(probes) | set(slotless)):
        return
    for _, name in candidates:
        if name in avoid:
            capacity_reasons[name] = PREFER_NOT_REASON
    candidates[:] = [item for item in candidates if item[1] not in avoid]


DOWN_GIVE_UP_S = 120.0     # an excluded job gives up once every other host has been down this long of its wait


def down_hosts(eligible, excluded, probes, incapable, slotless):
    """The eligible hosts that the job may use, when none of them can take it: none answered its probe unrefused or
    only waits for a copy slot. [] when one can. A host down or closed for DOWN_GIVE_UP_S must not keep an excluded
    job waiting; one closed briefly (a drain, between two probe cycles) must not make it fail."""
    allowed = sorted({name for name in eligible if name not in excluded})
    if any(name in slotless or (probes.get(name) and name not in incapable) for name in allowed):
        return []
    return allowed


def excluded_message(eligible, excluded, down=()):
    message = "all compatible hosts are excluded for this job (%s) and no outside runner is available" % (
        ", ".join("%s: %s" % (name, excluded[name]) for name in sorted(set(eligible)) if name in excluded))
    return message + ("; the other compatible hosts are down for %.0f s: %s" % (DOWN_GIVE_UP_S, ", ".join(down))
                      if down else "")
