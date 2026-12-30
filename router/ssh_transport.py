#!/usr/bin/python3
"""Coordinate SSH connections made by router clients on this machine."""
import errno, hashlib, io, json, os, re, selectors, signal, socket, stat, subprocess, sys, tempfile, time
from contextlib import nullcontext, suppress
from typing import IO, Callable, Literal, NoReturn, Optional, TextIO, TypedDict, Union, cast

import io_state, locks
from remote.heavy_home import heavy_home

SSH = '/usr/bin/ssh'
SYSTEMD_RUN = '/usr/bin/systemd-run'
MASTER_SLICE = 'ci-control.slice'
ROOT = os.path.join(heavy_home(), '.local', 'share', 'compute-router', 'ssh')
SESSIONS_PER_CONNECTION = 8
MASTER_CHECK_TTL_S = 20
MASTER_SLOW_CHECK_S = .5
MASTER_CONTROL_TIMEOUT_S = 3
MASTER_SCOPE_START_TIMEOUT_S = 2
MASTER_RESET_COOLDOWN_S = 30
HEALTHY_MASTERS: dict[str, tuple[float, int]] = {}
Settings = TypedDict('Settings', {'lane': Optional[str], 'max_connecting': int, 'max_sessions': int,
    'failure_window_s': float, 'failure_limit': int, 'cooloff_s': float, 'master_slow_check_s': float,
    'forward_check_s': float, 'operation_timeout_s': float}, total=False)
StateFile = TypedDict('StateFile', {'down_until': float, 'failures': list[float], 'time': float,
    'pid': int, 'start': str}, total=False)
Invoke = Callable[[list[str]], int]
SESSION_REFUSED = 'Session open refused by peer'
ADDRESS = r'[0-9a-fA-F:.]{2,45}'
FRESH_RETRY_LOG = re.compile(
    r'((?:ssh exit 255: )?)ssh fresh retry via (direct|proxy jump|proxy command|unresolved route)'
    + rf'(?: \[{ADDRESS}\]:[0-9]{{1,5}})? failed after ({SESSION_REFUSED}): (.*)')


def retry_stderr(output: Union[str, bytes, None]) -> str:
    if isinstance(output, bytes):
        output = output.decode("utf-8", "replace")
    lines = [line.strip() for line in (output or "").splitlines() if line.strip()][-2:]
    safe = set("ssh rsync error code receiver sender connection unexpectedly closed reset by remote host port timed out timeout broken pipe protocol data stream socket failed failure permission denied publickey verification authentication refused operation not permitted no such file directory input output unexplained in at bytes received so far connection unexpectedly closed network is unreachable connection lost name or service known temporary resolve could not read write file list partial transfer some files vanished max alloc exceeded io client server kex exchange identification".split())
    def clean(match: 're.Match[str]') -> str:
        word = match.group()
        return word if word.lower() in safe or word == "[redacted]" or (word.isdigit() and len(word) <= 3) else "[redacted]"
    for line in reversed(lines):
        fresh = FRESH_RETRY_LOG.fullmatch(line)
        if fresh:
            error = fresh[4]
            if fresh[2] == "proxy jump":
                jump_error = re.fullmatch(r"ssh: connect to host \S+ port \d+: (.+)", lines[0])
                if jump_error:
                    error = jump_error[1]
            prefix = (fresh[1] + "ssh fresh retry via " + fresh[2] + " failed after " + fresh[3] + ": ")
            return (prefix + re.sub(r"\[redacted\]|[^\s:(),\[\]]+", clean, error))[:200]
    return "; ".join(re.sub(r"[^\s:(),\[\]]+", clean, line) for line in lines)[:200] or "[empty]"



class OperationExpired(Exception):
    """operation_timeout_s ran out; not an OSError, so no handler of OSError can swallow the alarm."""


class DetachedStreamUnsupported(Exception):
    """A runner from before detached-stream is installed."""


class DetachedProtocolError(OSError):
    """The remote command exited with a protocol error; rc is the SSH exit status."""

    def __init__(self, detail: str, rc: int) -> None:
        super().__init__(detail)
        self.rc: int = rc


class DetachedSession:
    """One direct SSH connection for a job's status exchanges, or for its proof polls."""

    def __init__(self, host: str, options: list[str], command: str) -> None:
        self.command: list[str] = [SSH, '-T', '-o', 'ControlMaster=no', '-o', 'ControlPath=none',
                                   *options, host, command]
        self.process: Optional[subprocess.Popen[bytes]] = None
        self.stderr: Optional[IO[bytes]] = None

    def close(self) -> None:
        proc, self.process = self.process, None
        if proc is not None:
            cast("IO[bytes]", proc.stdin).close()
            cast("IO[bytes]", proc.stdout).close()
            try:
                proc.wait(timeout=.2)
            except subprocess.TimeoutExpired:
                proc.returncode = end_group(proc.pid)
        if self.stderr is not None:
            self.stderr.close()
            self.stderr = None

    def exchange(self, request: dict[str, object], timeout: float) -> dict[str, object]:
        try:
            if self.process is None:
                self.stderr = tempfile.TemporaryFile()
                self.process = subprocess.Popen(self.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                                stderr=self.stderr, start_new_session=True)
                os.set_blocking(cast("IO[bytes]", self.process.stdin).fileno(), False)
            return self._exchange(request, time.monotonic() + timeout)
        except BaseException:
            self.close()
            raise

    def _exchange(self, request: dict[str, object], deadline: float) -> dict[str, object]:
        proc = cast("subprocess.Popen[bytes]", self.process)
        payload = memoryview(json.dumps(request).encode() + b'\n')
        reply = bytearray()
        with selectors.DefaultSelector() as ready:
            ready.register(cast("IO[bytes]", proc.stdin), selectors.EVENT_WRITE)
            ready.register(cast("IO[bytes]", proc.stdout), selectors.EVENT_READ)
            while True:
                wait = deadline - time.monotonic()
                if wait <= 0:
                    raise TimeoutError('detached SSH reply timed out')
                for key, event in ready.select(wait):
                    if event == selectors.EVENT_WRITE:
                        try:
                            payload = payload[os.write(key.fd, payload[:65536]):]
                        except BlockingIOError:
                            continue
                        except BrokenPipeError:
                            payload = payload[:0]  # Read the server's exit and diagnostic.
                        if not payload:
                            ready.unregister(key.fileobj)
                        continue
                    chunk = os.read(key.fd, 65536)
                    if not chunk:
                        self._ended(deadline)
                    reply.extend(chunk)
                    if b'\n' in chunk:
                        return cast("dict[str, object]", json.loads(reply))

    def _ended(self, deadline: float) -> NoReturn:
        rc = cast("subprocess.Popen[bytes]", self.process).wait(timeout=max(0, deadline - time.monotonic()))
        cast("IO[bytes]", self.stderr).seek(max(0, cast("IO[bytes]", self.stderr).seek(0, os.SEEK_END) - 1024))
        diagnostic = cast("IO[bytes]", self.stderr).read().decode('utf-8', 'replace').strip()
        if rc == 1 and diagnostic.endswith("KeyError: 'detached-stream'"):
            raise DetachedStreamUnsupported()
        detail = f'detached SSH exit {rc}: {diagnostic}' if diagnostic else f'detached SSH exit {rc}'
        if rc not in (0, 255) and rc > 0:
            raise DetachedProtocolError(detail, rc)
        raise ConnectionError(detail)


def paths(host: str, options: list[str], lane: Optional[str]) -> tuple[str, str]:
    # New sockets keep older clients with a 24-channel master out of the bounded pool.
    scope = json.dumps([host, options, lane, SESSIONS_PER_CONNECTION], separators=(',', ':'))
    key = hashlib.sha256(scope.encode()).hexdigest()[:16]
    return (os.path.join(ROOT, 'cm-' + key), os.path.join(ROOT, key))


def pooled(control: str, index: int) -> str:
    """The control path of session slot index: each run of SESSIONS_PER_CONNECTION slots shares one master, and the
    first run uses control itself."""
    return control + '-%d' % connection if (connection := index // SESSIONS_PER_CONNECTION) else control


def read_state(prefix: str) -> StateFile:
    return cast(StateFile, cast(object, io_state.read_object(prefix + '.json')))


def save_state(prefix: str, state: StateFile) -> None:
    io_state.write_json(prefix + '.json', state)


def is_open(host: str, options: list[str], lane: Optional[str]) -> bool:
    _, prefix = paths(host, options, lane)
    return float(read_state(prefix).get('down_until', 0)) > time.time()


def record(prefix: str, success: bool, settings: Settings, deadline: Optional[float] = None) -> None:
    with locks.held(prefix + '.state.lock', deadline=deadline):
        state: StateFile = read_state(prefix)
        now = time.time()
        if success:
            state = {}
        else:
            if (down_until := state.get('down_until', 0)) and now >= down_until:
                state.pop('down_until', None)
                failures = []
            else:
                failures = [t for t in state.get('failures', [])
                            if now - t <= float(settings.get('failure_window_s', 60))]
            failures.append(now)
            state['failures'] = failures
            if len(failures) >= max(1, int(settings.get('failure_limit', 3))):
                state['down_until'] = now + float(settings.get('cooloff_s', 30))
        save_state(prefix, state)


def remove_stale(path: str) -> bool:
    try:
        before = os.lstat(path)
        if not stat.S_ISSOCK(before.st_mode):
            return False
        with socket.socket(socket.AF_UNIX) as client:
            client.settimeout(1)
            if client.connect_ex(path) != errno.ECONNREFUSED:
                return False
        after = os.lstat(path)
        if (before.st_dev, before.st_ino) != (after.st_dev, after.st_ino) or not stat.S_ISSOCK(after.st_mode):
            return False
        os.unlink(path)
        return True
    except OSError:
        return False


def reset_allowed(control: str) -> bool:
    return time.time() - read_state(control + '.reset').get('time', 0) >= MASTER_RESET_COOLDOWN_S


def log_event(event: str, **fields: object) -> None:
    """Append one JSON line per control-master recovery or scope event to ROOT/events.jsonl."""
    row: dict[str, object] = {'ts': time.strftime('%Y-%m-%dT%H:%M:%S%z'), 'pid': os.getpid(), 'event': event}
    for key, value in fields.items():
        if value is not None:
            row[key] = value
    line = (json.dumps(row, separators=(',', ':')) + '\n').encode('utf-8', 'replace')
    with suppress(OSError):
        os.makedirs(ROOT, mode=0o700, exist_ok=True)
        fd = os.open(os.path.join(ROOT, 'events.jsonl'), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.write(fd, line)
        finally:
            os.close(fd)


def is_unix_socket(path: str) -> bool:
    try:
        return stat.S_ISSOCK(os.lstat(path).st_mode)
    except OSError:
        return False


def has_full_control_timeout(deadline: Optional[float]) -> bool:
    return deadline is None or deadline - time.monotonic() >= MASTER_CONTROL_TIMEOUT_S


def _cgroup_frozen(cgroup: str) -> bool:
    if not cgroup:
        return False
    rel = os.path.normpath('/' + cgroup).lstrip('/')
    while rel and rel not in ('.', '/'):
        events = os.path.join('/sys/fs/cgroup', rel, 'cgroup.events')
        with suppress(OSError), open(events, encoding='utf-8', errors='replace') as stream:
            if any(line.strip() == 'frozen 1' for line in stream):
                return True
        parent = os.path.dirname(rel)
        if parent == rel:
            break
        rel = parent
    return False


def process_info(pid: int) -> Optional[dict[str, object]]:
    """Read (start, frozen, argv) for live Linux pid from /proc."""
    if pid <= 0 or not sys.platform.startswith('linux'):
        return None
    with suppress(OSError, IndexError, ValueError):
        with open('/proc/%d/stat' % pid, encoding='utf-8', errors='replace') as stream:
            fields = stream.read().rsplit(')', 1)[1].split()
        start = fields[19]
        with open('/proc/%d/cmdline' % pid, 'rb') as stream:
            argv = [tok.decode('utf-8', 'replace') for tok in stream.read().split(b'\x00') if tok]
        cgroup = ''
        with suppress(OSError), open('/proc/%d/cgroup' % pid, encoding='utf-8', errors='replace') as stream:
            for line in stream:
                if line.startswith('0::'):
                    cgroup = line[3:].strip()
                    break
        return {'pid': pid, 'start': start, 'frozen': _cgroup_frozen(cgroup), 'argv': argv}
    return None


def argv_owns_master(argv: list[str], control: str) -> bool:
    return '-M' in argv and ('ControlPath=' + control in argv or '-oControlPath=' + control in argv)


def record_master(control: str, pid: int) -> None:
    if pid <= 0 or not sys.platform.startswith('linux'):
        return
    info = process_info(pid)
    if info and info.get('start'):
        save_state(control + '.master', {'pid': pid, 'start': str(info['start'])})


def evict_master(host: str, control: str) -> bool:
    """End and replace an unresponsive Linux ControlMaster ONLY when its recorded (pid, start) matches an exact
    -M ControlPath=<control> process in a frozen cgroup (cgroup.events frozen 1 in its group or a parent).
    In every other case (living master, signal-stopped state T, unverified pid, or non-Linux) return False
    without killing or unlinking so the caller falls back to the standard circuit-breaker path."""
    if not sys.platform.startswith('linux') or not is_unix_socket(control):
        return False
    saved = read_state(control + '.master')
    saved_pid = int(saved.get('pid', 0) or 0)
    saved_start = str(saved.get('start') or '')
    if saved_pid <= 0 or not saved_start:
        return False
    info = process_info(saved_pid)
    if (info is None or str(info.get('start') or '') != saved_start
            or not argv_owns_master(cast("list[str]", info.get('argv') or []), control)
            or not info.get('frozen')):
        return False
    with suppress(OSError):
        os.kill(saved_pid, signal.SIGKILL)
    with suppress(FileNotFoundError, OSError):
        os.unlink(control)
    removed = not os.path.lexists(control)
    if removed:
        log_event('evict', action='kill', why='frozen', host=host, control=os.path.basename(control),
                  master_pid=saved_pid, start=saved_start)
    return removed


def _user_systemd_bus() -> bool:
    if os.environ.get('DBUS_SESSION_BUS_ADDRESS'):
        return True
    runtime = os.environ.get('XDG_RUNTIME_DIR')
    return bool(runtime and (os.path.exists(os.path.join(runtime, 'systemd', 'private'))
                             or os.path.exists(os.path.join(runtime, 'bus'))))


def master_scope_prefix(command: list[str], control: str) -> list[str]:
    """On Linux with a reachable user systemd socket, place a shared ControlMaster in its own transient scope
    under MASTER_SLICE so caller cgroup freezes, limits, or job/worker teardown never touch it."""
    if not sys.platform.startswith('linux'):
        return []
    if not command or not os.path.exists(command[0]) or not os.path.exists(SYSTEMD_RUN):
        return []
    if not _user_systemd_bus():
        return []
    tag = re.sub(r'[^A-Za-z0-9_.-]+', '-', os.path.basename(control) or 'master').strip('-')[:32] or 'master'
    unit = f'heavy-ssh-{tag}-{os.getpid()}-{os.urandom(3).hex()}.scope'
    return [SYSTEMD_RUN, '--user', '--scope', '--collect', '--quiet',
            '--slice=' + MASTER_SLICE, '--unit=' + unit, '--']


def _start_in_scope(prefix: list[str], cmd: list[str], deadline: Optional[float]) -> tuple[str, bytes]:
    """Start cmd inside a transient systemd user scope, capping scope startup at MASTER_SCOPE_START_TIMEOUT_S.
    Returns ('ok', b''), ('ssh_failed', stderr), or ('fallback', reason). On scope timeout or any pre-exec
    failure of systemd-run, the systemd-run process group is SIGKILLed and reaped before returning 'fallback'
    so a late systemd-run can never start a second master."""
    wrapped = prefix + ['/bin/sh', '-c', 'printf x; exec "$@" >/dev/null', '_', *cmd]
    try:
        proc = subprocess.Popen(wrapped, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, cwd='/', start_new_session=True)
    except OSError as error:
        return 'fallback', str(error).encode('utf-8', 'replace')
    stdout = cast("IO[bytes]", proc.stdout)
    stderr_pipe = cast("IO[bytes]", proc.stderr)
    selected, ready = False, False
    try:
        wait = locks.remaining(deadline, MASTER_SCOPE_START_TIMEOUT_S)
        with selectors.DefaultSelector() as selector:
            selector.register(stdout, selectors.EVENT_READ)
            if selector.select(wait):
                selected = True
                ready = os.read(stdout.fileno(), 1) == b'x'
    except BaseException:
        proc.returncode = end_group(proc.pid)
        stdout.close()
        stderr_pipe.close()
        raise
    if not ready:
        if not selected:
            proc.returncode = end_group(proc.pid)
            stdout.close()
            stderr_pipe.close()
            return 'fallback', b'systemd-run timed out after %ds' % MASTER_SCOPE_START_TIMEOUT_S
        stdout.close()
        proc.stdout = None
        try:
            _, err = proc.communicate(timeout=1)
        except subprocess.TimeoutExpired:
            proc.returncode = end_group(proc.pid)
            err = b''
            stderr_pipe.close()
        if not err.strip():
            err = b'systemd-run exit %d' % (proc.returncode or 0)
        return 'fallback', err
    stdout.close()
    proc.stdout = None
    try:
        _, err = proc.communicate(timeout=locks.remaining(deadline, 15))
    except BaseException:
        proc.returncode = end_group(proc.pid)
        stderr_pipe.close()
        raise
    if proc.returncode == 0:
        return 'ok', b''
    if b'daemon() failed' in err:
        return 'fallback', err
    return 'ssh_failed', err


def stop_master(common: list[str], host: str, control: str, deadline: Optional[float],
                evict: bool = False) -> bool:
    timeout = MASTER_CONTROL_TIMEOUT_S if evict else locks.remaining(deadline, MASTER_CONTROL_TIMEOUT_S)
    save_state(control + '.reset', {'time': time.time()})
    try:
        result = subprocess.run(common + ['-O', 'stop', host], stdin=subprocess.DEVNULL,
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=timeout)
    except subprocess.TimeoutExpired:
        if evict:
            log_event('stop_timeout', host=host, control=os.path.basename(control), timeout_s=timeout)
            if evict_master(host, control):
                return True
        raise
    if result.returncode == 0:
        return True
    return evict and evict_master(host, control)


def start_master(common: list[str], host: str, deadline: Optional[float], stderr: TextIO,
                 control: str = '') -> bool:
    cmd = common + ['-M', '-N', '-f', host]
    prefix = master_scope_prefix(cmd, control)
    if prefix:
        status, err = _start_in_scope(prefix, cmd, deadline)
        if status == 'ok':
            return True
        if status == 'ssh_failed':
            stderr.buffer.write(err)
            return False
        detail = err.decode('utf-8', 'replace').strip().splitlines()
        log_event('scope_fallback', host=host, control=os.path.basename(control) if control else None,
                  detail=detail[-1][:160] if detail else 'systemd-run failed')
        if control and os.path.lexists(control) and not remove_stale(control):
            return True
    result = subprocess.run(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                            stderr=subprocess.PIPE, cwd='/', start_new_session=True,
                            timeout=locks.remaining(deadline, 15))
    if result.returncode:
        stderr.buffer.write(result.stderr)
    return result.returncode == 0


def master(host: str, options: list[str], settings: Settings, control: str, prefix: str,
           deadline: Optional[float] = None, stderr: Optional[TextIO] = None) -> Optional[int]:
    stderr = cast("TextIO", sys.stderr) if stderr is None else stderr
    common = [SSH, '-o', 'ControlPath=' + control, '-o', 'ControlMaster=auto', '-o', 'ControlPersist=60'] + options
    with locks.slot(prefix + '.connect', max(1, int(settings.get('max_connecting', 8))), deadline):
        with locks.held(control + '.lock', deadline=deadline):
            if is_open(host, options, settings.get('lane')):
                return None
            cached = HEALTHY_MASTERS.get(control)
            if cached and cached[0] > time.monotonic() and os.path.lexists(control) and process_alive(cached[1]):
                return cached[1]
            HEALTHY_MASTERS.pop(control, None)
            try:
                if (pid := open_master(common, host, settings, control, deadline, stderr)) is not None:
                    return pid
            except TimeoutError:
                raise
            except (OSError, subprocess.TimeoutExpired):
                pass
            record(prefix, False, settings, deadline)
            return None


def open_master(common: list[str], host: str, settings: Settings, control: str, deadline: Optional[float],
                stderr: TextIO) -> Optional[int]:
    """Check the master and keep it when it answers fast; recycle a hung or slow one when the reset cooldown allows,
    then start a new one -> its pid (0: unknown). A slow master that may not be recycled is kept. None: no master."""
    started = time.monotonic()
    full_check = has_full_control_timeout(deadline)
    try:
        pid = check_master(common, host, deadline)
    except subprocess.TimeoutExpired:
        if full_check:
            log_event('check_timeout', host=host, control=os.path.basename(control),
                      timeout_s=MASTER_CONTROL_TIMEOUT_S)
        if not reset_allowed(control):
            raise
        if deadline is not None and deadline <= time.monotonic():
            raise TimeoutError('operation timed out')
        if full_check:
            if not has_full_control_timeout(deadline):
                raise
            if not stop_master(common, host, control, deadline, evict=True):
                raise
        else:
            if not stop_master(common, host, control, deadline, evict=False):
                raise
        pid = None
    if pid is not None:
        if pid > 0:
            record_master(control, pid)
        slow = time.monotonic() - started > float(settings.get('master_slow_check_s', MASTER_SLOW_CHECK_S))
        if not slow:
            HEALTHY_MASTERS[control] = (time.monotonic() + MASTER_CHECK_TTL_S, pid)
            return pid
        if not reset_allowed(control) or not has_full_control_timeout(deadline) or not stop_master(common, host, control, deadline, evict=False):
            return pid
    if (not os.path.lexists(control) or remove_stale(control)) and start_master(common, host, deadline, stderr, control=control):
        pid = master_pid(common, host, deadline) or 0
        if pid > 0:
            record_master(control, pid)
        HEALTHY_MASTERS[control] = (time.monotonic() + MASTER_CHECK_TTL_S, pid)
        return pid


def process_alive(pid: int) -> bool:
    """False only when pid names a local process that is gone; 0 (pid unknown) counts as alive."""
    try:
        if pid > 0:
            os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    return True


def check_master(command: list[str], host: str, deadline: Optional[float] = None) -> Optional[int]:
    result = subprocess.run(command + ['-O', 'check', host], stdin=subprocess.DEVNULL,
                            capture_output=True, text=True, timeout=locks.remaining(deadline, 3))
    match = re.search(r'\bpid=(\d+)', result.stdout + result.stderr)
    return (int(match.group(1)) if match else 0) if result.returncode == 0 else None


def master_pid(command: list[str], host: str, deadline: Optional[float] = None) -> Optional[int]:
    try:
        return check_master(command, host, deadline) or None
    except (OSError, subprocess.TimeoutExpired):
        return None


def recover(host: str, options: list[str], control: str, original: int, deadline: Optional[float] = None,
            stderr: Optional[TextIO] = None) -> Optional[Literal['retry', 'failed']]:
    stderr = cast("TextIO", sys.stderr) if stderr is None else stderr
    common = [SSH, '-o', 'ControlPath=' + control, '-o', 'ControlMaster=auto'] + options
    with locks.held(control + '.lock', deadline=deadline):
        try:
            current = check_master(common, host, deadline)
            if current and current != original:
                return 'retry'
            if not reset_allowed(control):
                return 'retry' if current is not None else None
            direct = subprocess.run([SSH, '-o', 'ControlMaster=no', '-o', 'ControlPath=none'] + options +
                                    [host, 'true'], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                    stderr=subprocess.DEVNULL, timeout=locks.remaining(deadline, 15))
            if direct.returncode:
                return None
            if current is not None and not stop_master(common, host, control, deadline):
                return None
            if os.path.lexists(control) and not remove_stale(control):
                return None
            if current is None:
                save_state(control + '.reset', {'time': time.time()})
            return 'retry' if start_master(common + ['-o', 'ControlPersist=60'], host, deadline, stderr, control=control) else 'failed'
        except TimeoutError:
            raise
        except (OSError, subprocess.TimeoutExpired):
            return None


def forward(command: list[str], arguments: list[str], interval: float) -> int:
    args = [value for value in arguments if value != '-N']
    original = master_pid(command, arguments[-1])
    if original is None:
        return 255
    start = subprocess.run(command + ['-O', 'forward'] + args)
    if start.returncode:
        return start.returncode
    stopped = [False]
    def stop(_signum: int, _frame: object) -> None:
        stopped[0] = True
    previous = {sig: signal.signal(sig, stop) for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)}
    parent = os.getppid()
    next_check = time.monotonic() + interval
    failed = False
    try:
        while not stopped[0] and os.getppid() == parent:
            time.sleep(.25)
            if time.monotonic() >= next_check:
                failed = master_pid(command, arguments[-1]) != original
                if failed:
                    break
                next_check = time.monotonic() + interval
    finally:
        if master_pid(command, arguments[-1]) == original:
            subprocess.run(command + ['-O', 'cancel'] + args)
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    return 255 if failed else 0


def watch_child(child_pid: int, own_session: bool = False) -> tuple[int, int]:
    """Fork a watcher that SIGKILLs group child_pid when this process dies before release_watch. With own_session the
    watcher leaves this process group, so a SIGKILL sent to the whole group still leaves it alive to end the child's
    group."""
    reader, writer = os.pipe()
    try:
        watcher = os.fork()
    except BaseException:
        os.close(reader)
        os.close(writer)
        raise
    if watcher == 0:
        os.close(writer)
        if own_session:
            os.setsid()
        null = os.open(os.devnull, os.O_RDWR)
        for fd in (0, 1, 2):
            os.dup2(null, fd)
        if null > 2:
            os.close(null)
        try:
            if not os.read(reader, 1):
                end_group(child_pid)
        finally:
            os._exit(0)
    os.close(reader)
    return watcher, writer


def release_watch(watcher: int, writer: int) -> None:
    """Tell a watch_child watcher that this process lives on and owns the child again, then reap the watcher."""
    try:
        os.write(writer, b"x")
    finally:
        os.close(writer)
        os.waitpid(watcher, 0)


def fresh_failure(log: IO[bytes], timeout: bool = False, stderr: Optional[TextIO] = None) -> None:
    log.seek(0)
    lines = log.read().decode('utf-8', 'replace').splitlines()
    route, endpoint = 'unresolved route', None
    errors: list[str] = []
    for line in lines:
        if line.startswith('debug1: Connecting to '):
            route = 'direct'
            endpoint = re.search(rf'\[({ADDRESS})\] port (\d{{1,5}})\.', line)
        elif line.startswith('debug1: Setting implicit ProxyCommand from ProxyJump:'):
            route = 'proxy jump'
        elif line.startswith('debug1: Executing proxy command:'):
            if route == 'proxy jump':
                endpoint = re.search(rf" -W '\[({ADDRESS})\]:(\d{{1,5}})' ", line)
            else:
                route = 'proxy command'
        elif line.strip() and not line.startswith(('debug1:', 'debug2:', 'debug3:')):
            errors.append(line.strip())
    if endpoint:
        route += ' [%s]:%s' % endpoint.groups()
    error = errors[-1] if errors else 'ssh exit 255'
    if timeout:
        error = 'operation timed out'
    print(f'ssh fresh retry via {route} failed after {SESSION_REFUSED}: {error}',
          file=sys.stderr if stderr is None else stderr)


def fresh_session(command: list[str], invoke: Invoke, stderr: TextIO) -> int:
    with tempfile.NamedTemporaryFile() as log:
        try:
            rc = invoke(command[:1] + ['-o', 'LogLevel=DEBUG1', '-E', log.name] + command[1:])
        except TimeoutError:
            fresh_failure(log, timeout=True, stderr=stderr)
            raise
        if rc == 255:
            fresh_failure(log, stderr=stderr)
        return rc


def run(host: str, options: list[str], settings: Settings, arguments: list[str], state: Optional[dict[str, str]] = None,
        *, deadline: Optional[float] = None, invoke: Optional[Invoke] = None, stderr: Optional[TextIO] = None) -> int:
    state = state if state is not None else {}
    invoke = session if invoke is None else invoke
    stderr = cast("TextIO", sys.stderr) if stderr is None else stderr
    state['phase'] = 'local_wait'
    os.makedirs(ROOT, mode=0o700, exist_ok=True)
    lane = settings.get('lane')
    control, prefix = paths(host, options, lane)
    if is_open(host, options, lane):
        print('ssh transport unavailable for ' + host, file=stderr)
        return 255
    forwarding = '-N' in arguments
    sessions = (nullcontext(0) if forwarding else
                locks.slot(prefix + '.session', max(1, int(settings.get('max_sessions', 24))), deadline))
    with sessions as index:
        control = pooled(control, index)
        original = master(host, options, settings, control, prefix, deadline, stderr)
        if original is None:
            print('ssh transport unavailable for ' + host, file=stderr)
            return 255
        base = [SSH, '-o', 'ControlPath=' + control, '-o', 'ControlMaster=auto',
                '-o', 'ProxyCommand=/usr/bin/false'] + options
        if forwarding:
            state['phase'] = 'connection'
            return forwarded(base, arguments, settings, control, prefix, deadline)
        for attempt in range(2):
            state['phase'] = 'connection'
            rc, diagnostic = through_master(base + arguments, control, invoke)
            if rc == 255 and SESSION_REFUSED.encode() in diagnostic:
                # sshd rejected the new channel before starting the command. A full master is still
                # healthy; starting a direct connection preserves its existing sessions and forwards.
                direct = [SSH, '-o', 'ControlMaster=no', '-o', 'ControlPath=none'] + options + arguments
                rc = fresh_session(direct, invoke, stderr)
                return rc if rc >= 0 else 128 - rc
            if diagnostic:
                stderr.buffer.write(diagnostic)
                stderr.buffer.flush()
            if (attempt == 0 and rc == 255 and (b'Control socket connect' in diagnostic or
                    b'kex_exchange_identification: Connection closed by remote host' in diagnostic)):
                state['phase'] = 'local_wait'
                recovery = recover(host, options, control, original, deadline, stderr)
                if recovery == 'retry':
                    continue
                if recovery is None:
                    return 255
            record(prefix, rc != 255, settings, deadline)
            return rc if rc >= 0 else 128 - rc
        raise AssertionError('unreachable: the second attempt never retries')


def forwarded(base: list[str], arguments: list[str], settings: Settings, control: str, prefix: str,
              deadline: Optional[float]) -> int:
    """Hold a -N forward on the master; exit 255 drops the master from the cache and counts against the lane."""
    rc = forward(base, arguments, max(.1, float(settings.get('forward_check_s', 5))))
    if rc == 255:
        HEALTHY_MASTERS.pop(control, None)
    record(prefix, rc != 255, settings, deadline)
    return rc


def through_master(command: list[str], control: str, invoke: Invoke) -> tuple[int, bytes]:
    """Run one session through the master with its ssh log (-E) read back -> (exit code, log). An exception, exit 255
    or a signal drops the master from the cache."""
    with tempfile.NamedTemporaryFile() as log:
        try:
            rc = invoke(command[:1] + ['-E', log.name] + command[1:])
        except BaseException:
            HEALTHY_MASTERS.pop(control, None)
            raise
        log.seek(0)
        diagnostic = log.read()
    if rc == 255 or rc < 0:
        HEALTHY_MASTERS.pop(control, None)
    return rc, diagnostic


def timed_out(host: str, options: list[str], settings: Settings, state: dict[str, str], stderr: TextIO,
              deadline: Optional[float] = None) -> int:
    """An operation ran out of time: a timeout in the connection phase counts against the lane. -> exit 255."""
    phase = state.get('phase', 'local_wait')
    if phase == 'connection':
        with suppress(TimeoutError):
            record(paths(host, options, settings.get('lane'))[1], False, settings, deadline)
    print('ssh %s timed out for %s' % (phase, host), file=stderr)
    return 255


def capture(host: str, options: list[str], settings: Settings, remote_cmd: str,
            runner: Callable[..., subprocess.CompletedProcess[bytes]], timeout: float,
            input: Union[str, bytes, None] = None,
            env: Optional[dict[str, str]] = None) -> subprocess.CompletedProcess[str]:
    deadline = time.monotonic() + max(.1, timeout - 1)
    if isinstance(input, str):
        input = input.encode('utf-8', 'surrogateescape')
    arguments = [host, remote_cmd]
    out, state = bytearray(), cast("dict[str, str]", {})
    with io.TextIOWrapper(io.BytesIO(), encoding='utf-8', write_through=True) as stderr:
        def invoke(command: list[str]) -> int:
            try:
                result = runner(command, timeout=locks.remaining(deadline), input=input, env=env)
            except subprocess.TimeoutExpired as error:
                out.extend(cast("Optional[bytes]", error.output) or b'')
                stderr.buffer.write(error.stderr or b'')
                raise TimeoutError('ssh operation timed out') from error
            except OSError as error:
                print(str(error), file=stderr)
                return 255
            out.extend(result.stdout)
            stderr.buffer.write(result.stderr)
            return result.returncode

        try:
            rc = run(host, options, settings, arguments, state, deadline=deadline, invoke=invoke, stderr=stderr)
        except TimeoutError:
            rc = timed_out(host, options, settings, state, stderr, time.monotonic() + .1)
        return subprocess.CompletedProcess(arguments, rc, out.decode('utf-8', 'replace'),
                                           stderr.buffer.getvalue().decode('utf-8', 'replace'))


def end_group(pid: int) -> int:
    """SIGKILL group pid, reap pid -> exit code; not Popen.wait(), whose lock an alarm can leave held. macOS answers
    EPERM for a group of exited, unreaped members; waitpid then reaps pid."""
    with suppress(ProcessLookupError, PermissionError):
        os.killpg(pid, signal.SIGKILL)
    try:
        return os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1])
    except ChildProcessError:
        return -signal.SIGKILL


def session(command: list[str]) -> int:
    """Run command; SIGALRM stays blocked over watch_child()'s fork, whose after-fork hooks drop alarm exceptions."""
    parent = os.getppid()
    try:
        child = subprocess.Popen(command, start_new_session=True)
    except OSError:
        return 255
    try:
        signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
        watcher, writer = watch_child(child.pid)
    except BaseException:
        child.returncode = end_group(child.pid)
        signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGALRM})
        raise
    def forward_signal(signum: int, _frame: object) -> None:
        if child.returncode is None:
            with suppress(ProcessLookupError, PermissionError):
                os.killpg(child.pid, signum)
    previous = {sig: signal.signal(sig, forward_signal) for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)}
    try:
        signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGALRM})
        return wait_session(child, parent)
    except BaseException:
        if child.returncode is None:
            child.returncode = end_group(child.pid)
        raise
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        release_watch(watcher, writer)


def wait_session(child: subprocess.Popen[bytes], parent: int) -> int:
    """Poll child with a sleep that doubles from 1 ms to 50 ms -> its exit code. When this process gets a new parent,
    end child's group -> 255."""
    delay = .0005
    while True:
        done, status = os.waitpid(child.pid, os.WNOHANG)
        if done:
            rc = child.returncode = os.waitstatus_to_exitcode(status)
            return rc
        if os.getppid() != parent:
            child.returncode = end_group(child.pid)
            return 255
        delay = min(delay * 2, .05)
        time.sleep(delay)


def main(argv: list[str]) -> int:
    host, options, settings = argv[1], cast("list[str]", json.loads(argv[2])), cast(Settings, json.loads(argv[3]))
    timeout = settings.get('operation_timeout_s')
    if timeout:
        def expired(_signum: int, _frame: object) -> NoReturn:
            raise OperationExpired()
        signal.signal(signal.SIGALRM, expired)
        signal.setitimer(signal.ITIMER_REAL, float(timeout))
    state: dict[str, str] = {}
    try:
        return run(host, options, settings, argv[5:], state)
    except OperationExpired:
        return timed_out(host, options, settings, state, sys.stderr)
    finally:
        if timeout:
            signal.setitimer(signal.ITIMER_REAL, 0)


if __name__ == '__main__':
    sys.exit(main(sys.argv))
