"""Relay a job's nested Heavy command to that job's caller."""
import base64
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import select
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections.abc import Iterable, Mapping, MutableMapping, Sequence
from contextlib import suppress
from typing import IO, Callable, Optional, Union, cast, final


NESTED_HEAVY_MARK = "# Nested Heavy helper embedded by Heavy."
NESTED_FILE_LIMIT = 16 * 1024 * 1024
NESTED_TOTAL_LIMIT = 64 * 1024 * 1024
NESTED_INPUT_LIMIT = 32
NESTED_MESSAGE_LIMIT = 128 * 1024
NESTED_CHUNK = 256 * 1024
NESTED_LIMIT_S = 1200
NESTED_PARENT_ENV = "HEAVY_NESTED_PARENT"
NESTED_ID = re.compile(r"[0-9a-f]{32}")
NESTED_VALUE_RULES = {"--lane": ("work", "nested Heavy runs in the work lane"),
                      "-e": (r"COMPUTE_PRO_OK=0|COMPUTE_[A-Z][A-Z0-9]{0,30}_OK=0", "unsupported nested Heavy environment option"),
                      "--os": ("linux|darwin", "invalid nested Heavy platform"),
                      "--kind": ("test|typecheck|lint|script|other|browser", "invalid nested Heavy job kind")}


def embed_nested_heavy(source: str) -> str:
    if NESTED_HEAVY_MARK not in source:
        return source
    if source.count(NESTED_HEAVY_MARK) != 1:
        raise ValueError("expected one nested Heavy helper marker")
    return source.replace(NESTED_HEAVY_MARK, Path(__file__).read_text(), 1)


def watch_nested_parent() -> None:
    def watch() -> None:
        if not os.read(0, 1):
            os.kill(os.getpid(), signal.SIGTERM)
    threading.Thread(target=watch, daemon=True).start()


def nested_plan(argv: object, default_commit: Optional[str] = None) -> tuple[list[str], list[tuple[str, str]], list[str]]:
    """Return a work-lane invocation and its input specs. Never run a caller program."""
    if not isinstance(argv, list) or not all(isinstance(arg, str) and "\0" not in arg for arg in cast("list[object]", argv)):
        raise ValueError("invalid nested Heavy arguments")
    argv = cast("list[str]", argv)
    options, inputs, revision = list[str](), list[tuple[str, str]](), None
    position = 0
    while position < len(argv) and argv[position].startswith("-"):
        flag = argv[position]
        position += 1
        if flag == "--":
            break
        if flag in ("--no-install", "--install-all", "--git-state", "-q", "--quiet"):
            options.append(flag)
            continue
        if flag not in ("--class", "--kind", "--needs", "--requires", "--os", "--lane",
                        "--ref", "--remote-ref", "--input", "-e"):
            raise ValueError("unsupported nested Heavy option: " + flag)
        if position >= len(argv):
            raise ValueError("missing value for " + flag)
        revision = nested_option(flag, argv[position], options, inputs, revision)
        position += 1
    command = argv[position:]
    if not command or not command[0] or command[0].startswith("-"):
        raise ValueError("nested Heavy needs a command")
    if revision is None and default_commit:
        revision = ("--remote-ref", default_commit)
    if inputs and (not revision or revision[0] != "--remote-ref"):
        raise ValueError("nested Heavy inputs require --remote-ref")
    return ["--lane", "work", *options, *(revision or ())], inputs, command


def nested_option(flag: str, value: str, options: list[str], inputs: list[tuple[str, str]], revision: Optional[tuple[str, str]]) -> Optional[tuple[str, str]]:
    """Check the option flag with its value and add it to options or inputs. -> the revision option so far.
    NESTED_VALUE_RULES holds the whole-value pattern and refusal of each checked option; --lane work and the -e
    switches are not passed on."""
    if flag in ("--ref", "--remote-ref"):
        if revision or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._/-]*", value):
            raise ValueError("invalid nested Heavy revision")
        return (flag, value)
    if flag == "--input":
        source, sep, destination = value.rpartition("=")
        if not sep or not source or not destination or len(inputs) >= NESTED_INPUT_LIMIT:
            raise ValueError("invalid nested Heavy input")
        inputs.append((source, destination))
    elif flag in NESTED_VALUE_RULES and not re.fullmatch(NESTED_VALUE_RULES[flag][0], value):
        raise ValueError(NESTED_VALUE_RULES[flag][1])
    elif flag not in ("--lane", "-e"):
        options.extend((flag, value))
    return revision


def nested_limited_read(path: Union[str, Path], limit: int) -> bytes:
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
            raise ValueError("nested Heavy file is not regular or exceeds its limit")
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError("nested Heavy file exceeds its limit")
    return data


def nested_write(path: Path, data: bytes) -> None:
    stage = path.with_name(path.name + "." + str(os.getpid()))
    with stage.open("xb") as stream:
        stream.write(data)
    os.replace(stage, path)


def nested_install(directory: str, wt: str, env: MutableMapping[str, str], enabled: bool, runner: str, aliases: Iterable[str] = ()) -> None:
    """Install `heavy` and the agent wrapper names (site.json remote.wrapper_aliases) in the job's private temp folder."""
    parent = Path(directory) / "nested-heavy"
    parent.mkdir(mode=0o700, exist_ok=True)
    bin_dir = Path(tempfile.mkdtemp(prefix="nested-heavy-", dir=env["TMPDIR"]))
    for name in ("heavy",) + tuple(aliases):
        launcher = bin_dir / name
        launcher.write_text("#!/bin/sh\nexec " + shlex.join(
            [sys.executable, runner, "nested-heavy", name]) + ' "$@"\n')
        launcher.chmod(0o700)
    env["PATH"] = str(bin_dir) + os.pathsep + env["PATH"]
    env["HEAVY_NESTED_DIRECTORY"] = str(parent) if enabled else ""
    env["HEAVY_NESTED_WORKTREE"] = wt


def nested_active(directory: Union[str, Path]) -> Optional[str]:
    with suppress(OSError, UnicodeError, ValueError):
        request = nested_limited_read(Path(directory) / "nested-heavy/active", 32).decode("ascii")
        return request if NESTED_ID.fullmatch(request) else None
    return None


def nested_remote(directory: str, request: Mapping[str, object]) -> object:
    key = request.get("nested_id")
    if not isinstance(key, str) or not NESTED_ID.fullmatch(key) or nested_active(directory) != key:
        raise ValueError("nested Heavy request is no longer active")
    folder = Path(directory) / "nested-heavy" / key
    action, number = request["action"], request.get("number")
    if action == "nested-request":
        return cast(object, json.loads(nested_limited_read(folder / "request", NESTED_MESSAGE_LIMIT)))
    if action == "nested-input":
        if type(number) is not int or not 0 <= number < NESTED_INPUT_LIMIT:
            raise ValueError("invalid nested Heavy input number")
        return {"data": base64.b64encode(nested_limited_read(folder / ("in-%d" % number), NESTED_FILE_LIMIT)).decode("ascii")}
    event = cast("Mapping[str, object]", request.get("event"))
    if (type(number) is not int or number < 0 or not isinstance(event, dict)
            or event.get("kind") not in ("stdout", "stderr", "exit")):
        raise ValueError("invalid nested Heavy event")
    payload = json.dumps(event).encode()
    if len(payload) > 2 * NESTED_CHUNK:
        raise ValueError("nested Heavy event exceeds its limit")
    nested_write(folder / ("out-%d" % number), payload)
    return {"ok": True}


def nested_shim(name: str, argv: list[str]) -> int:
    """Run `heavy [options] -- command` inside a job through the job's caller. Any other name is an agent wrapper
    alias: <alias> -- heavy [options] -- command."""
    if name != "heavy":
        if len(argv) < 3 or argv[:2] != ["--", "heavy"]:
            raise ValueError("inside a job, use %s -- heavy [options] -- command" % name)
        argv = argv[2:]
    if not (relay := os.environ.get("HEAVY_NESTED_DIRECTORY")):
        raise ValueError("nested Heavy can run only one level below the parent")
    directory = Path(relay)
    with (directory / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        key = uuid.uuid4().hex
        worktree = Path(os.environ["HEAVY_NESTED_WORKTREE"]).resolve()
        try:
            cwd = str(Path.cwd().resolve().relative_to(worktree))
        except ValueError as error:
            raise ValueError("nested Heavy must start in the parent job copy") from error
        roots = (worktree, Path(os.environ["TMPDIR"]).resolve())
        _, inputs, _ = nested_plan(argv, default_commit="parent")
        folder = directory / key
        folder.mkdir(mode=0o700)
        try:
            input_info = nested_store_inputs(folder, inputs, roots)
            payload = json.dumps({"argv": argv, "inputs": input_info, "cwd": cwd}).encode()
            if len(payload) > NESTED_MESSAGE_LIMIT:
                raise ValueError("nested Heavy arguments exceed their total limit")
            (folder / "request").write_bytes(payload)
            nested_write(directory / "active", key.encode())
            return nested_relay(folder)
        finally:
            if nested_active(directory.parent) == key:
                (directory / "active").unlink()
            shutil.rmtree(folder)


def nested_store_inputs(folder: Path, inputs: list[tuple[str, str]], roots: tuple[Path, Path]) -> list[tuple[int, str]]:
    """Copy each input, a file in the job's copy or temporary folder, to folder/in-N within the file and total limits.
    -> the (size, sha256) of each."""
    total, input_info = 0, list[tuple[int, str]]()
    for number, (source, _) in enumerate(inputs):
        path = Path(source).resolve(strict=True)
        if not any(root in path.parents for root in roots):
            raise ValueError("nested Heavy input must be in this job's copy or temporary folder")
        data = nested_limited_read(path, NESTED_FILE_LIMIT)
        total += len(data)
        if total > NESTED_TOTAL_LIMIT:
            raise ValueError("nested Heavy inputs exceed their total limit")
        (folder / ("in-%d" % number)).write_bytes(data)
        input_info.append((len(data), hashlib.sha256(data).hexdigest()))
    return input_info


def nested_relay(folder: Path) -> int:
    """Copy the caller's output events out-N in folder to stdout and stderr until the exit event. -> its exit code."""
    end = time.monotonic() + NESTED_LIMIT_S
    number = 0
    while time.monotonic() < end:
        event_path = folder / ("out-%d" % number)
        try:
            event = cast("dict[str, str]", json.loads(nested_limited_read(event_path, 2 * NESTED_CHUNK)))
        except FileNotFoundError:
            time.sleep(0.1)
            continue
        event_path.unlink()
        if event["kind"] == "exit":
            return int(event["code"])
        stream = sys.stdout.buffer if event["kind"] == "stdout" else sys.stderr.buffer
        stream.write(base64.b64decode(event["data"], validate=True))
        stream.flush()
        number += 1
    raise TimeoutError("nested Heavy timed out")


@final
class NestedCalls:
    """Own the caller-side child and stream its result to the waiting shim."""
    def __init__(self, header: Mapping[str, object], exchange: Callable[[dict[str, object]], dict[str, object]], heavy: str) -> None:
        self.header, self.exchange, self.heavy = header, exchange, heavy
        self.stop = threading.Event()
        self.seen: set[str] = set()
        self.worker = self.process = None

    def dispatch(self, key: object) -> None:
        if not isinstance(key, str) or not NESTED_ID.fullmatch(key) or key in self.seen:
            return
        if self.worker is not None and self.worker.is_alive():
            return
        self.seen.add(key)
        self.worker = threading.Thread(target=self._run, args=(key,), daemon=True)
        self.worker.start()

    def _run(self, key: str) -> None:
        sequence = 0
        def rpc(action: str, **fields: object) -> dict[str, object]:
            return self.exchange(dict(fields, action=action, job=self.header["job_id"], nested_id=key))

        def send(event: dict[str, object]) -> None:
            nonlocal sequence
            rpc("nested-event", number=sequence, event=event)
            sequence += 1

        try:
            request = rpc("nested-request")
            options, inputs, command = nested_plan(request["argv"], cast(Optional[str], self.header.get("nested_commit")))
            root = Path(cast(str, self.header["worktree"])).resolve()
            cwd = (root / cast(str, request["cwd"])).resolve(strict=True)
            if cwd != root and root not in cwd.parents:
                raise ValueError("nested Heavy directory escapes the caller's source")
            if not cwd.is_dir():
                raise ValueError("nested Heavy directory is not a folder")
            info = cast("Sequence[object]", request["inputs"])
            if not isinstance(info, list) or len(info) != len(inputs):
                raise ValueError("invalid nested Heavy input list")
            with tempfile.TemporaryDirectory(prefix="heavy-child-") as temporary:
                nested_receive_inputs(temporary, inputs, cast("list[tuple[int, str]]", info), options,
                                      lambda number: cast(str, rpc("nested-input", number=number)["data"]))
                code = self._execute(options, command, cwd, send)
            send(dict(kind="exit", code=code if code >= 0 else 128 - code))
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
            if not self.stop.is_set():
                with suppress(OSError, ValueError, subprocess.SubprocessError):
                    send(dict(kind="stderr", data=base64.b64encode(
                        ("nested Heavy: " + str(error)[:500] + "\n").encode()).decode("ascii")))
                    send(dict(kind="exit", code=75))

    def _execute(self, options: list[str], command: list[str], cwd: Path, send: Callable[[dict[str, object]], None]) -> int:
        """Run the nested heavy in its own session with only the kept environment. The parent-pipe watcher is already
        a thread when Heavy reads history, so the child does not fork for history."""
        if self.stop.is_set():
            return 75
        keep = ("HOME", "USER", "LOGNAME", "PATH", "LANG", "LC_ALL", "TZ", "TMPDIR",
                "CIQ_DIR", "CIQ_SOCK", "SSH_AUTH_SOCK", "HEAVY_STATE_DIR")
        env = {key: os.environ[key] for key in keep if key in os.environ}
        env.update(CIQ_REQUIRED="1", COMPUTE_PRO_OK="0", COMPUTE_OVERFLOW_OK="0", HEAVY_HISTORY_FORK="0")
        env[NESTED_PARENT_ENV] = cast(str, self.header["job_id"])
        with subprocess.Popen([sys.executable, self.heavy, *options, "--", *command],
                              cwd=cwd, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, start_new_session=True) as process:
            self.process = process
            try:
                streams = cast("dict[IO[bytes], str]", {process.stdout: "stdout", process.stderr: "stderr"})
                end = time.monotonic() + NESTED_LIMIT_S
                while streams:
                    if self.stop.is_set() or time.monotonic() >= end:
                        raise TimeoutError("nested Heavy was cancelled or timed out")
                    ready, _, _ = select.select(list(streams), [], [], 0.25)
                    for stream in ready:
                        data = os.read(stream.fileno(), NESTED_CHUNK)
                        if data:
                            send(dict(kind=streams[stream], data=base64.b64encode(data).decode("ascii")))
                        else:
                            streams.pop(stream)
                return process.wait(timeout=max(0.1, end - time.monotonic()))
            finally:
                self._stop_process()
                self.process = None

    def _stop_process(self) -> None:
        process = self.process
        if process is None or process.poll() is not None:
            return
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        try:
            process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)

    def close(self) -> None:
        self.stop.set()
        self._stop_process()
        if self.worker is not None:
            self.worker.join(timeout=30)


def nested_receive_inputs(temporary: str, inputs: list[tuple[str, str]], info: list[tuple[int, str]], options: list[str], fetch: Callable[[int], str]) -> None:
    """Write each input that the caller sends (fetch(number) -> base64) to temporary/N after the size, total and
    digest checks, and add its --input option."""
    total = 0
    for number, ((_, destination), (size, digest)) in enumerate(zip(inputs, info)):
        if type(size) is not int or not 0 <= size <= NESTED_FILE_LIMIT:
            raise ValueError("invalid nested Heavy input size")
        total += size
        if total > NESTED_TOTAL_LIMIT:
            raise ValueError("nested Heavy inputs exceed their total limit")
        data = base64.b64decode(fetch(number), validate=True)
        if len(data) != size or hashlib.sha256(data).hexdigest() != digest:
            raise ValueError("nested Heavy input changed in transit")
        path = Path(temporary) / str(number)
        path.write_bytes(data)
        options.extend(("--input", str(path) + "=" + destination))
