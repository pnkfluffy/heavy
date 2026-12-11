#!/usr/bin/python3
"""Coordinate SSH connections made by router clients on this machine."""
import errno
import fcntl
import hashlib
import io
import json
import os
import re
import selectors
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager, nullcontext

from remote.heavy_home import heavy_home

SSH = '/usr/bin/ssh'
ROOT = os.path.join(heavy_home(), '.local', 'share', 'compute-router', 'ssh')
SESSIONS_PER_CONNECTION = 8
MASTER_CHECK_TTL_S = 20
MASTER_SLOW_CHECK_S = .5
MASTER_RESET_COOLDOWN_S = 30
HEALTHY_MASTERS = {}
SESSION_REFUSED = 'Session open refused by peer'
ADDRESS = r'[0-9a-fA-F:.]{2,45}'
FRESH_RETRY_LOG = re.compile(
    rf'((?:ssh exit 255: )?)ssh fresh retry via (direct|proxy jump|proxy command|unresolved route)'
    rf'(?: \[{ADDRESS}\]:[0-9]{{1,5}})? failed after ({SESSION_REFUSED}): (.*)')


def retry_stderr(output):
    if isinstance(output, bytes):
        output = output.decode("utf-8", "replace")
    lines = [line.strip() for line in (output or "").splitlines() if line.strip()][-2:]
    safe = set("ssh rsync error code receiver sender connection unexpectedly closed reset by remote host port timed out timeout broken pipe protocol data stream socket failed failure permission denied publickey verification authentication refused operation not permitted no such file directory input output unexplained in at bytes received so far connection unexpectedly closed network is unreachable connection lost name or service known temporary resolve could not read write file list partial transfer some files vanished max alloc exceeded io client server kex exchange identification".split())
    def clean(match):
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

    def __init__(self, detail, rc):
        super().__init__(detail)
        self.rc = rc


class DetachedSession:
    """A resumable job uses one direct SSH connection for its status exchanges."""

    def __init__(self, host, options, command):
        self.command = [SSH, '-T', '-o', 'ControlMaster=no', '-o', 'ControlPath=none',
                        *options, host, command]
        self.process = None
        self.stderr = None

    def close(self):
        proc, self.process = self.process, None
        if proc is not None:
            proc.stdin.close()
            proc.stdout.close()
            try:
                proc.wait(timeout=.2)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                proc.wait()
        if self.stderr is not None:
            self.stderr.close()
            self.stderr = None

    def exchange(self, request, timeout):
        try:
            if self.process is None:
                self.stderr = tempfile.TemporaryFile()
                self.process = subprocess.Popen(self.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                                stderr=self.stderr, start_new_session=True)
                os.set_blocking(self.process.stdin.fileno(), False)
            return self._exchange(request, time.monotonic() + timeout)
        except BaseException:
            self.close()
            raise

    def _exchange(self, request, deadline):
        proc = self.process
        payload = memoryview(json.dumps(request).encode() + b'\n')
        reply = bytearray()
        with selectors.DefaultSelector() as ready:
            ready.register(proc.stdin, selectors.EVENT_WRITE)
            ready.register(proc.stdout, selectors.EVENT_READ)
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
                        return json.loads(reply)

    def _ended(self, deadline):
        rc = self.process.wait(timeout=max(0, deadline - time.monotonic()))
        self.stderr.seek(max(0, self.stderr.seek(0, os.SEEK_END) - 1024))
        diagnostic = self.stderr.read().decode('utf-8', 'replace').strip()
        if rc == 1 and diagnostic.endswith("KeyError: 'detached-stream'"):
            raise DetachedStreamUnsupported()
        detail = f'detached SSH exit {rc}: {diagnostic}' if diagnostic else f'detached SSH exit {rc}'
        if rc not in (0, 255) and rc > 0:
            raise DetachedProtocolError(detail, rc)
        raise ConnectionError(detail)


def paths(host, options, lane):
    # New sockets keep older clients with a 24-channel master out of the bounded pool.
    scope = json.dumps([host, options, lane, SESSIONS_PER_CONNECTION], separators=(',', ':'))
    key = hashlib.sha256(scope.encode()).hexdigest()[:16]
    return (os.path.join(ROOT, 'cm-' + key), os.path.join(ROOT, key))


def remaining(deadline, limit=None):
    if deadline is None:
        return limit
    left = deadline - time.monotonic()
    if left <= 0:
        raise TimeoutError('ssh operation timed out')
    return left if limit is None else min(left, limit)


@contextmanager
def lock(path, deadline=None):
    with open(path, 'a') as stream:
        if deadline is None:
            fcntl.flock(stream, fcntl.LOCK_EX)
        else:
            while True:
                remaining(deadline)
                try:
                    fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    time.sleep(remaining(deadline, .05))
        yield


@contextmanager
def slot(prefix, count, deadline=None):
    while True:
        remaining(deadline)
        for index in range(count):
            stream = open('%s.%d' % (prefix, index), 'a')
            try:
                fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                stream.close()
                continue
            try:
                yield index
            finally:
                stream.close()
            return
        time.sleep(remaining(deadline, .05))


def read_state(prefix):
    try:
        with open(prefix + '.json') as stream:
            return json.load(stream)
    except (OSError, ValueError):
        return {}


def save_state(prefix, state):
    temporary = prefix + '.%d.new' % os.getpid()
    with open(temporary, 'w') as stream:
        json.dump(state, stream)
    os.replace(temporary, prefix + '.json')


def is_open(host, options, lane):
    _, prefix = paths(host, options, lane)
    return float(read_state(prefix).get('down_until', 0)) > time.time()


def record(prefix, success, settings, deadline=None):
    with lock(prefix + '.state.lock', deadline):
        state = read_state(prefix)
        now = time.time()
        if success:
            state = {}
        else:
            if state.get('down_until', 0) and now >= state['down_until']:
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


def remove_stale(path):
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


def reset_allowed(control):
    return time.time() - read_state(control + '.reset').get('time', 0) >= MASTER_RESET_COOLDOWN_S


def stop_master(common, host, control, deadline):
    timeout = remaining(deadline, 3)
    save_state(control + '.reset', {'time': time.time()})
    result = subprocess.run(common + ['-O', 'stop', host], stdin=subprocess.DEVNULL,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=timeout)
    return result.returncode == 0


def start_master(common, host, deadline, stderr):
    result = subprocess.run(common + ['-M', '-N', '-f', host], stdin=subprocess.DEVNULL,
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                            timeout=remaining(deadline, 15))
    if result.returncode:
        stderr.buffer.write(result.stderr)
    return result.returncode == 0


def master(host, options, settings, control, prefix, deadline=None, stderr=None):
    stderr = sys.stderr if stderr is None else stderr
    common = [SSH, '-o', 'ControlPath=' + control, '-o', 'ControlMaster=auto',
              '-o', 'ControlPersist=60'] + options
    with slot(prefix + '.connect', max(1, int(settings.get('max_connecting', 8))), deadline):
        with lock(control + '.lock', deadline):
            if is_open(host, options, settings.get('lane')):
                return None
            cached = HEALTHY_MASTERS.get(control)
            if cached and cached[0] > time.monotonic() and os.path.lexists(control) and process_alive(cached[1]):
                return cached[1]
            HEALTHY_MASTERS.pop(control, None)
            try:
                started = time.monotonic()
                try:
                    pid = check_master(common, host, deadline)
                except subprocess.TimeoutExpired:
                    if not reset_allowed(control) or not stop_master(common, host, control, deadline):
                        raise
                    pid = None
                if pid is not None:
                    slow = time.monotonic() - started > float(settings.get('master_slow_check_s', MASTER_SLOW_CHECK_S))
                    if not slow:
                        HEALTHY_MASTERS[control] = (time.monotonic() + MASTER_CHECK_TTL_S, pid)
                        return pid
                    if not reset_allowed(control) or not stop_master(common, host, control, deadline):
                        return pid
                if (not os.path.lexists(control) or remove_stale(control)) and start_master(common, host, deadline, stderr):
                    pid = master_pid(common, host, deadline) or 0
                    HEALTHY_MASTERS[control] = (time.monotonic() + MASTER_CHECK_TTL_S, pid)
                    return pid
            except TimeoutError:
                raise
            except (OSError, subprocess.TimeoutExpired):
                pass
            record(prefix, False, settings, deadline)
            return None


def process_alive(pid):
    """False only when pid names a local process that is gone; 0 (pid unknown) counts as alive."""
    try:
        if pid > 0:
            os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    return True


def check_master(command, host, deadline=None):
    result = subprocess.run(command + ['-O', 'check', host], stdin=subprocess.DEVNULL,
                            capture_output=True, text=True, timeout=remaining(deadline, 3))
    match = re.search(r'\bpid=(\d+)', result.stdout + result.stderr)
    return (int(match.group(1)) if match else 0) if result.returncode == 0 else None


def master_pid(command, host, deadline=None):
    try:
        return check_master(command, host, deadline) or None
    except (OSError, subprocess.TimeoutExpired):
        return None


def recover(host, options, control, original, deadline=None, stderr=None):
    stderr = sys.stderr if stderr is None else stderr
    common = [SSH, '-o', 'ControlPath=' + control, '-o', 'ControlMaster=auto'] + options
    with lock(control + '.lock', deadline):
        try:
            current = check_master(common, host, deadline)
            if current and current != original:
                return 'retry'
            if not reset_allowed(control):
                return 'retry' if current is not None else None
            direct = subprocess.run([SSH, '-o', 'ControlMaster=no', '-o', 'ControlPath=none'] +
                                    options + [host, 'true'], stdin=subprocess.DEVNULL,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                    timeout=remaining(deadline, 15))
            if direct.returncode:
                return None
            if current is not None and not stop_master(common, host, control, deadline):
                return None
            if os.path.lexists(control) and not remove_stale(control):
                return None
            if current is None:
                save_state(control + '.reset', {'time': time.time()})
            return 'retry' if start_master(common + ['-o', 'ControlPersist=60'], host, deadline, stderr) else 'failed'
        except TimeoutError:
            raise
        except (OSError, subprocess.TimeoutExpired):
            return None


def forward(command, arguments, interval):
    args = [value for value in arguments if value != '-N']
    original = master_pid(command, arguments[-1])
    if original is None:
        return 255
    start = subprocess.run(command + ['-O', 'forward'] + args)
    if start.returncode:
        return start.returncode
    stopped = [False]
    previous = {}
    def stop(signum, frame):
        stopped[0] = True
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        previous[sig] = signal.signal(sig, stop)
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


def watch_child(child_pid, own_session=False):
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
                try:
                    os.killpg(child_pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        finally:
            os._exit(0)
    os.close(reader)
    return watcher, writer


def release_watch(watcher, writer):
    """Tell a watch_child watcher that this process lives on and owns the child again, then reap the watcher."""
    try:
        os.write(writer, b"x")
    finally:
        os.close(writer)
        os.waitpid(watcher, 0)


def fresh_failure(log, timeout=False, stderr=None):
    log.seek(0)
    lines = log.read().decode('utf-8', 'replace').splitlines()
    route, endpoint = 'unresolved route', None
    errors = []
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


def fresh_session(command, invoke, stderr):
    with tempfile.NamedTemporaryFile() as log:
        try:
            rc = invoke(command[:1] + ['-o', 'LogLevel=DEBUG1', '-E', log.name] + command[1:])
        except TimeoutError:
            fresh_failure(log, timeout=True, stderr=stderr)
            raise
        if rc == 255:
            fresh_failure(log, stderr=stderr)
        return rc


def run(host, options, settings, arguments, state=None, *, deadline=None, invoke=None, stderr=None):
    state = state if state is not None else {}
    invoke = session if invoke is None else invoke
    stderr = sys.stderr if stderr is None else stderr
    state['phase'] = 'local_wait'
    os.makedirs(ROOT, mode=0o700, exist_ok=True)
    lane = settings.get('lane')
    control, prefix = paths(host, options, lane)
    if is_open(host, options, lane):
        print('ssh transport unavailable for ' + host, file=stderr)
        return 255
    forwarding = '-N' in arguments
    sessions = (nullcontext(0) if forwarding else
                slot(prefix + '.session', max(1, int(settings.get('max_sessions', 24))), deadline))
    with sessions as index:
        connection = index // SESSIONS_PER_CONNECTION
        if connection:
            control += '-%d' % connection
        original = master(host, options, settings, control, prefix, deadline, stderr)
        if original is None:
            print('ssh transport unavailable for ' + host, file=stderr)
            return 255
        base = [SSH, '-o', 'ControlPath=' + control, '-o', 'ControlMaster=auto',
                '-o', 'ProxyCommand=/usr/bin/false'] + options
        if forwarding:
            state['phase'] = 'connection'
            rc = forward(base, arguments, max(.1, float(settings.get('forward_check_s', 5))))
            if rc == 255:
                HEALTHY_MASTERS.pop(control, None)
            record(prefix, rc != 255, settings, deadline)
            return rc
        for attempt in range(2):
            state['phase'] = 'connection'
            with tempfile.NamedTemporaryFile() as log:
                try:
                    rc = invoke(base[:1] + ['-E', log.name] + base[1:] + arguments)
                except BaseException:
                    HEALTHY_MASTERS.pop(control, None)
                    raise
                log.seek(0)
                diagnostic = log.read()
            if rc == 255 or rc < 0:
                HEALTHY_MASTERS.pop(control, None)
            if rc == 255 and SESSION_REFUSED.encode() in diagnostic:
                # sshd rejected the new channel before starting the command. A full master is still
                # healthy; starting a direct connection preserves its existing sessions and forwards.
                direct = [SSH, '-o', 'ControlMaster=no', '-o', 'ControlPath=none'] + options + arguments
                rc = fresh_session(direct, invoke, stderr)
                return rc if rc >= 0 else 128 - rc
            if diagnostic:
                stderr.buffer.write(diagnostic)
                stderr.buffer.flush()
            if (attempt == 0 and rc == 255 and
                    (b'Control socket connect' in diagnostic or
                     b'kex_exchange_identification: Connection closed by remote host' in diagnostic)):
                state['phase'] = 'local_wait'
                recovery = recover(host, options, control, original, deadline, stderr)
                if recovery == 'retry':
                    continue
                if recovery is None:
                    return 255
            record(prefix, rc != 255, settings, deadline)
            return rc if rc >= 0 else 128 - rc


def capture(host, options, settings, remote_cmd, runner, timeout, input=None, env=None):
    deadline = time.monotonic() + max(.1, timeout - 1)
    if isinstance(input, str):
        input = input.encode('utf-8', 'surrogateescape')
    arguments = [host, remote_cmd]
    out, state = bytearray(), {}
    with io.TextIOWrapper(io.BytesIO(), encoding='utf-8', write_through=True) as stderr:
        def invoke(command):
            try:
                result = runner(command, timeout=remaining(deadline), input=input, env=env)
            except subprocess.TimeoutExpired as error:
                out.extend(error.output or b'')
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
            phase = state['phase']
            if phase == 'connection':
                _, prefix = paths(host, options, settings.get('lane'))
                try:
                    record(prefix, False, settings, time.monotonic() + .1)
                except TimeoutError:
                    pass
            print('ssh %s timed out for %s' % (phase, host), file=stderr)
            rc = 255
        return subprocess.CompletedProcess(arguments, rc, out.decode('utf-8', 'replace'),
                                           stderr.buffer.getvalue().decode('utf-8', 'replace'))


def session(command):
    parent = os.getppid()
    try:
        child = subprocess.Popen(command, start_new_session=True)
    except OSError:
        return 255
    try:
        watcher, writer = watch_child(child.pid)
    except BaseException:
        os.killpg(child.pid, signal.SIGKILL)
        child.wait()
        raise
    previous = {}
    def forward_signal(signum, frame):
        if child.poll() is None:
            try:
                os.killpg(child.pid, signum)
            except ProcessLookupError:
                pass
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        previous[sig] = signal.signal(sig, forward_signal)
    try:
        while True:
            try:
                rc = child.wait(timeout=.25)
                break
            except subprocess.TimeoutExpired:
                if os.getppid() != parent:
                    try:
                        os.killpg(child.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    child.wait()
                    return 255
    except BaseException:
        if child.poll() is None:
            os.killpg(child.pid, signal.SIGKILL)
            child.wait()
        raise
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        release_watch(watcher, writer)
    return rc



def main(argv):
    host, options, settings = argv[1], json.loads(argv[2]), json.loads(argv[3])
    timeout = settings.get('operation_timeout_s')
    if timeout:
        def expired(signum, frame):
            raise OperationExpired()
        signal.signal(signal.SIGALRM, expired)
        signal.setitimer(signal.ITIMER_REAL, float(timeout))
    state = {}
    try:
        return run(host, options, settings, argv[5:], state)
    except OperationExpired:
        if state.get('phase') == 'connection':
            os.makedirs(ROOT, mode=0o700, exist_ok=True)
            _, prefix = paths(host, options, settings.get('lane'))
            record(prefix, False, settings)
        print('ssh %s timed out for %s' % (state.get('phase', 'local_wait'), host), file=sys.stderr)
        return 255
    finally:
        if timeout:
            signal.setitimer(signal.ITIMER_REAL, 0)


if __name__ == '__main__':
    sys.exit(main(sys.argv))
