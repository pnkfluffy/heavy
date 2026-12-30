"""Use conditional ref and PR probes. Reconciliation covers changes outside the recent PR list. Wakes keep prior ETags and quota holds apply to all repositories."""
from __future__ import annotations

import concurrent.futures
import hashlib
import http.client
import io
import os
import re
import signal
import socket
import subprocess
import threading
import time
import urllib.parse
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import suppress
from itertools import repeat
from pathlib import Path
from types import FrameType
from typing import NamedTuple, Protocol, Union, cast, final

INTERVAL_S, RECONCILE_S, WAKE_POLL_S, LOW_WATER = 2, 60, 0.05, 500
PROBE_TIMEOUT_S, REUSED_TIMEOUT_S, HTTP_TIMEOUT_S = 30, 3, 10
VALID_CRED = re.compile(r'[\x21-\x7e]+')
GH_ENV_KEYS = ('GH_TOKEN', 'GITHUB_TOKEN', 'GH_ENTERPRISE_TOKEN', 'GITHUB_ENTERPRISE_TOKEN',
               'GH_HOST', 'GH_CONFIG_DIR', 'XDG_CONFIG_HOME', 'HOME')
FALLBACK_STATUSES = frozenset((301, 302, 307, 308, 401))
SignalHandler = Union[int, Callable[[int, Union[FrameType, None]], object]]


class PollGate(Protocol):
    slug: str
    state_dir: Path
    def tick(self) -> int | None: ...
    def flights(self) -> frozenset[object]: ...
    def busy(self) -> bool: ...


class Reply(NamedTuple):
    status: int     # 0: no HTTP answer (gh missing, network, timeout)
    headers: dict[str, str]   # lower-case names


@final
class Seen:
    def __init__(self) -> None:
        self.etags: dict[str, str] = {}
        self.passed_at: float | None = None
        self.flights: frozenset[object] = frozenset()
        self.reruns: frozenset[str] = frozenset()
        self.errors = 0         # probes in a row with an error
        self.failures = 0       # passes in a row that failed; only a pass that works resets it
        self.retry_at = 0.0


def options(rest: Sequence[str], wake_file: str | Path) -> tuple[float, Path]:
    interval = float(rest[rest.index('--interval') + 1]) if '--interval' in rest else float(INTERVAL_S)
    wake = rest[rest.index('--wake-file') + 1] if '--wake-file' in rest else wake_file
    return interval, Path(wake)


def parse(text: str | None) -> Reply:
    head, *lines = (text or '').replace('\r\n', '\n').split('\n\n', 1)[0].split('\n')
    if not (status := re.match(r'HTTP/\S+ (\d{3})\b', head)):
        return Reply(0, {})
    pairs = (line.partition(':') for line in lines)
    return Reply(int(status.group(1)), {name.strip().lower(): value.strip() for name, colon, value in pairs if colon})


def gh_fetch(gh: str, path: str, etag: str | None, timeout: float = PROBE_TIMEOUT_S) -> Reply:
    """`gh api -i` prints the status line and headers for every answer; it exits 1 for 304 and errors."""
    argv = [gh, 'api', '-i', path] + ['-H', 'If-None-Match: ' + str(etag)] * int(bool(etag))
    with suppress(OSError, subprocess.SubprocessError):
        return parse(subprocess.run(argv, capture_output=True, text=True, errors='replace', timeout=timeout).stdout)
    return Reply(0, {})


def gh_auth_credential(gh: str) -> str:
    """Read the GitHub CLI credential for keep-alive HTTPS probes; empty for stub/custom `gh` binaries or invalid tokens."""
    with suppress(OSError, subprocess.SubprocessError):
        res = subprocess.run([gh, 'auth', 'token'], capture_output=True, text=True, errors='surrogateescape', timeout=5)
        token = res.stdout.strip()
        return token * int(res.returncode == 0) * int(bool(VALID_CRED.fullmatch(token)))
    return ''


def _rate_limited(status: int, remaining: float | None, after: float | None) -> bool:
    return (status == 429) | (remaining == 0) | ((status == 403) & (after is not None))


def _auth_fingerprint() -> tuple[bytes, tuple[int, int, int] | None]:
    vals = tuple(os.environ.get(key, '') for key in GH_ENV_KEYS)
    digest = hashlib.blake2b('\0'.join(vals).encode('utf-8', 'surrogateescape'), digest_size=16).digest()
    cfg = next(filter(None, (vals[5], os.path.join(next(filter(None, (vals[6], os.path.join(vals[7], '.config')))), 'gh'))))
    stamp: tuple[int, int, int] | None = None
    with suppress(OSError, ValueError):
        st = os.stat(os.path.join(cfg, 'hosts.yml'))
        stamp = (st.st_mtime_ns, st.st_size, st.st_ino)
    return digest, stamp


class _DeadlineIO(io.RawIOBase):
    def __init__(self, fp: io.BufferedReader, sock: socket.socket, end: float) -> None:
        self._fp, self._sock, self._end = fp, sock, end
    def readable(self) -> bool: return True

    def readinto(self, b: object) -> int:
        left = self._end - time.monotonic()
        if left <= 0:
            raise TimeoutError('probe timed out')
        self._sock.settimeout(left)
        return cast(int, self._fp.raw.readinto(cast(bytearray, b)))

    def close(self) -> None:
        self._fp.close()
        super().close()


def _deadline_response(sock: socket.socket, end: float, *args: object, **kwargs: object) -> http.client.HTTPResponse:
    resp = http.client.HTTPResponse(sock, *args, **kwargs)
    resp.fp = io.BufferedReader(_DeadlineIO(cast(io.BufferedReader, resp.fp), sock, end))
    return resp


@final
class HttpFetch:
    """Thread-safe keep-alive HTTP(S) client for conditional GitHub API probes without per-probe `gh` subprocesses."""
    def __init__(self, credential: str, *, host: str = 'api.github.com', port: int | None = None,
                 factory: Callable[..., http.client.HTTPConnection] = http.client.HTTPSConnection,
                 gh: str = '', timeout: float = HTTP_TIMEOUT_S, log: Callable[[str], None] | None = None) -> None:
        self.host, self.port, self.factory, self.gh = host, port, factory, gh
        self.timeout = min(timeout, HTTP_TIMEOUT_S)
        self._cred = credential * int(bool(VALID_CRED.fullmatch(credential)))
        self._lock, self._local = threading.Lock(), threading.local()
        self._conns: set[http.client.HTTPConnection] = set()
        self._fp: object = (None, _auth_fingerprint())[bool(credential)]
        self._cred_at, self._logged_fallback = time.monotonic(), False
        self._log: Callable[[str], None] = (lambda _: None, log)[log is not None]

    def _connect(self, timeout: float) -> http.client.HTTPConnection:
        conn = self.factory(self.host, self.port, timeout=timeout)
        self._local.conn = conn
        with self._lock:
            self._conns.add(conn)
        return conn

    def _close_conn(self, conn: http.client.HTTPConnection | None) -> None:
        with suppress(AttributeError, OSError):
            cast(http.client.HTTPConnection, conn).close()
        with self._lock:
            self._conns.discard(cast(http.client.HTTPConnection, conn))

    def _reset(self) -> None:
        self._close_conn(cast(Union[http.client.HTTPConnection, None], getattr(self._local, 'conn', None)))
        self._local.conn = None

    def _credential(self) -> str:
        if not self.gh:
            return self._cred
        fp = _auth_fingerprint()
        with self._lock:
            if (fp != self._fp) | (time.monotonic() - self._cred_at >= RECONCILE_S):
                self._cred, self._fp, self._cred_at = gh_auth_credential(self.gh), fp, time.monotonic()
                if (not self._cred) & (not self._logged_fallback):
                    self._log('GitHub keep-alive probe disabled: gh auth token unavailable, using gh api')
                self._logged_fallback = not self._cred
            return self._cred

    def _one(self, path: str, etag: str | None, cred: str, timeout: float) -> tuple[Reply, bool]:
        started, conn = time.monotonic(), getattr(self._local, 'conn', None)
        end = started + timeout
        conn = self._connect(timeout) if conn is None else cast(http.client.HTTPConnection, conn)
        getattr(conn.sock, 'settimeout', lambda _: None)(timeout)
        headers = {'Accept': '*/*', 'Accept-Encoding': 'gzip', 'User-Agent': 'cr-pr-gate', 'Connection': 'keep-alive',
                   'Authorization': 'Bearer ' + cred, **dict([('If-None-Match', str(etag))] * int(bool(etag)))}
        conn.request('GET', '/' + path.lstrip('/'), headers=headers)
        conn.response_class = cast(type[http.client.HTTPResponse], lambda sock, *a, **k: _deadline_response(sock, end, *a, **k))
        resp = conn.getresponse()
        reply = Reply(resp.status, dict((k.lower(), v.strip()) for k, v in resp.getheaders()))
        if _rate_limited(reply.status, number(reply.headers.get('x-ratelimit-remaining')), number(reply.headers.get('retry-after'))):
            self._reset()
            return reply, True
        resp.read()
        if time.monotonic() - started >= min(self.timeout, REUSED_TIMEOUT_S):
            self._reset()
        return reply, False

    def _fallback(self, path: str, etag: str | None, deadline: float) -> Reply:
        if not self.gh:
            return Reply(0, {})
        return gh_fetch(self.gh, path, etag, timeout=max(0.1, deadline - time.monotonic()))

    def __call__(self, path: str, etag: str | None) -> Reply:
        deadline = time.monotonic() + PROBE_TIMEOUT_S
        cred = self._credential()
        if not cred:
            return self._fallback(path, etag, deadline)
        reused = getattr(self._local, 'conn', None) is not None
        timeouts = ((self.timeout,), (min(self.timeout, REUSED_TIMEOUT_S), self.timeout))[reused]
        for timeout in timeouts:
            try:
                reply, limited = self._one(path, etag, cred, min(timeout, max(0.1, deadline - time.monotonic())))
            except (http.client.HTTPException, OSError, ValueError):
                self._reset()
                continue
            if (not limited) & bool(self.gh) & (reply.status in FALLBACK_STATUSES):
                with self._lock:
                    self._fp = (self._fp, None)[reply.status == 401]
                return self._fallback(path, etag, deadline)
            return reply
        return self._fallback(path, etag, deadline)

    def close(self) -> None:
        with self._lock:
            conns = list(self._conns)
            self._conns.clear()
        list(map(self._close_conn, conns))
        self._local.conn = None


def _default_fetch(gh: str, log: Callable[[str], None] | None = None) -> tuple[Callable[[str, str | None], Reply], Callable[[], None]]:
    client = HttpFetch('', gh=gh)
    client._log = (lambda _: None, log)[log is not None]
    return client, client.close


def served_branches(row: Mapping[str, object]) -> list[str]:
    return list(dict.fromkeys((cast(str, row['branch']), *cast(Iterable[str], row.get('gate_branches', ())))))


def reruns(gate: PollGate) -> frozenset[str]:
    with suppress(OSError):
        return frozenset(os.listdir(Path(gate.state_dir) / 'rerun'))
    return frozenset()


def mtime(path: str | Path) -> int | None:
    with suppress(OSError):
        return os.stat(path).st_mtime_ns


@final
class Poll:
    def __init__(self, interval: float, wake_file: str | Path, gh: str, log: Callable[[str], None], *,
                 fetch: Callable[[str, str | None], Reply] | None = None,
                 clock: Callable[[], float] = time.monotonic, wall: Callable[[], float] = time.time) -> None:
        self.interval, self.wake_file, self.log, self.clock, self.wall = interval, Path(wake_file), log, clock, wall
        self.reconcile_s = max(RECONCILE_S, interval)
        self.fetch, self._close_http = (fetch, lambda: None) if fetch is not None else _default_fetch(gh, log)
        self._pool = concurrent.futures.ThreadPoolExecutor(max_workers=6)
        self.seen: dict[PollGate, Seen] = {}
        self.hold_until = self.slow_until = self.started = 0.0
        self.stopping, self.woken = threading.Event(), threading.Event()
        self.wake_mtime = mtime(self.wake_file)
        self.previous: dict[signal.Signals, SignalHandler] = {}

    def __enter__(self) -> Poll:
        self.previous[signal.SIGTERM] = cast(SignalHandler, signal.signal(signal.SIGTERM, lambda _, __: self.stopping.set()))
        self.previous[signal.SIGUSR1] = cast(SignalHandler, signal.signal(signal.SIGUSR1, lambda _, __: self.woken.set()))
        return self

    def __exit__(self, *exc: object) -> None:
        list(map(lambda item: signal.signal(*item), self.previous.items()))
        self._pool.shutdown(wait=False)
        self._close_http()

    def sweep(self, gates: Iterable[PollGate]) -> None:
        self.started = self.clock()
        if self.started < self.hold_until:
            return
        forced = self.woken.is_set()
        self.woken.clear()
        for gate in gates:
            if self.due(gate, forced):
                self.run(gate)

    def due(self, gate: PollGate, forced: bool = False) -> bool:
        seen = self.seen.setdefault(gate, Seen())
        now = self.clock()
        if now < self.hold_until:
            return False
        if seen.passed_at is None or forced or now - seen.passed_at >= self.reconcile_s:
            return True
        flights, requests = gate.flights(), reruns(gate)
        changed = not ((seen.flights <= flights) & (requests <= seen.reruns))
        seen.flights, seen.reruns = flights, requests
        if changed:
            return True
        if now < seen.retry_at or not self.probe(gate, seen):
            return False
        if self.clock() < self.hold_until:
            seen.etags.clear()      # a 200 that started a hold: the next probe must see that change again
            return False
        return True

    def probe(self, gate: PollGate, seen: Seen) -> bool | None:
        """True when a path changed or failed, False when every path answered 304, None for a gate with no enrollment row
        (no path to ask): the open PR list and the ref of each served branch."""
        row = cast(object, getattr(gate, 'row', None))
        if not isinstance(row, dict):
            return None
        paths = [f'repos/{gate.slug}/pulls?state=open&sort=updated&direction=desc&per_page=100'] * int(getattr(gate, 'probe_pulls', True)) + [
            f'repos/{gate.slug}/git/ref/heads/' + urllib.parse.quote(name, safe='/')
            for name in served_branches(cast(Mapping[str, object], row))]
        changed = list(self._pool.map(self.probe_one, repeat(seen), paths))
        if None in changed:
            seen.errors += 1
            seen.retry_at = max(seen.retry_at, self.clock() + self.backoff(seen.errors))
            return True
        seen.errors = 0
        return any(changed)

    def probe_one(self, seen: Seen, path: str) -> bool | None:
        """True on 200, False on 304, None on an error; a rate-limit answer starts a hold."""
        reply = self.fetch(path, seen.etags.get(path))
        self.note_quota(reply)
        if reply.status == 304:
            return False
        etag = reply.headers.get('etag')
        if (reply.status == 200) & bool(etag):
            seen.etags[path] = cast(str, etag)
        else:
            seen.etags.pop(path, None)
        return (None, True)[reply.status == 200]

    def note_quota(self, reply: Reply) -> None:
        remaining, reset, after = (number(reply.headers.get(key))
                                   for key in ('x-ratelimit-remaining', 'x-ratelimit-reset', 'retry-after'))
        to_reset = max(0.0, reset - self.wall()) + 1 if reset is not None else self.reconcile_s
        if _rate_limited(reply.status, remaining, after):
            hold = next(filter(lambda v: v is not None, (after, (None, to_reset)[remaining == 0], self.reconcile_s)))
            if self.clock() + hold > self.hold_until:
                self.hold_until = self.clock() + hold
                self.log(f'GitHub rate limit (HTTP {reply.status}, {remaining} left): no probe or pass for {hold:.0f} s')
        elif (next(filter(lambda v: v is not None, (remaining, LOW_WATER))) < LOW_WATER) & (self.clock() >= self.slow_until):
            self.slow_until = self.clock() + min(self.reconcile_s, to_reset)
            self.log(f'GitHub quota low ({cast(float, remaining):.0f} left): the next look is in {self.reconcile_s:.0f} s')

    def run(self, gate: PollGate) -> None:
        seen = self.seen.setdefault(gate, Seen())
        try:
            count = gate.tick()
            seen.failures = 0
            if count:
                self.log(f'{gate.slug}: started {count} gate(s)')
        except Exception as error:      # GitHub or the network: retry this repository later
            self.log(f'{gate.slug}: pass failed: ' + str(error)[:300])
            seen.etags.clear()
            seen.failures += 1
            seen.retry_at = self.clock() + self.backoff(seen.failures)
        seen.passed_at = self.clock()

    def backoff(self, count: int) -> float:
        return min(self.reconcile_s, self.interval * cast(float, 2 ** count))

    def wait(self) -> bool:
        """Wait for the next look: True on SIGTERM. A wake returns early unless a rate-limit hold is on."""
        deadline = max(self.started + self.interval, self.hold_until, self.slow_until)
        while not self.stopping.wait(WAKE_POLL_S):
            if (stamp := mtime(self.wake_file)) != self.wake_mtime:
                self.wake_mtime = stamp
                self.woken.set()
            now = self.clock()
            if (now >= deadline) | (self.woken.is_set() & (now >= self.hold_until)):
                return False
        return True


def number(text: str | None) -> float | None:
    with suppress(TypeError, ValueError):
        return float(cast(str, text))
    return None
