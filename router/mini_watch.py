#!/usr/bin/python3
"""Report sustained mini SSH failures, drive and Docker incidents and stalled watchers as alerts to
mini_alerts.topic, sent through the site's notify adapter (router/notify.py; mini_alerts.notify chooses another)."""

import argparse, datetime, http.client, json, os, pwd, shlex, subprocess, time, sys, urllib.request
from pathlib import Path
from socket import AF_UNIX, socket
from typing import Callable, Optional, TypedDict, cast

import heavy, io_state, locks, notify, site_config, unit_watch

WATCHED_MINIS = tuple(cast("list[str]", site_config.get("hosts.watched_minis")))   # mini_alerts.hosts default
DOCKER_WATCHDOG_HOST = site_config.get("hosts.docker_watchdog")  # the mini whose Docker watchdog status this reads
FACTORY_UNIT = 'ci-factory-dashboard.service'
FACTORY_STALE_S = 300
FACTORY_CHECKS = 2
FACTORY_GRACE_S = 180

Machine = TypedDict("Machine", {"ssh_opts": list[str], "ssh_host": str, "civol": dict[str, str]}, total=False)
Heartbeats = TypedDict("Heartbeats", {"max_age_s": int, "files": dict[str, str]})
MiniAlerts = TypedDict("MiniAlerts", {"enabled": bool, "hosts": list[str], "down_after_s": float,
    "max_probe_gap_s": float, "watcher_heartbeats": Heartbeats, "disk_alerts": bool, "disk_hang_s": float,
    "disk_slow_s": float, "disk_volumes": dict[str, list[str]]}, total=False)
HeavyConfig = TypedDict("HeavyConfig", {"mini_alerts": MiniAlerts, "machines": dict[str, Machine]})
DiskState = TypedDict("DiskState", {"since": float, "kind": str, "detail": str, "alerted": bool, "last_probe": float,
    "kind_now": str, "detail_now": str, "last_notified_at": float, "last_ok": float}, total=False)
Events = list[tuple[str, ...]]
Warn = Callable[[str], None]


class Config(HeavyConfig, total=False):
    """The heavy config (heavy.load_cfg) as this module reads it; tick adds the alert queue of one run."""
    _mini_alert_queue: list[str]
    gate_probe_recovery: dict[str, object]


def observe(previous: dict[str, float], reachable: bool, now: float, down_after: float = 600,
            max_gap: float = 180) -> tuple[dict[str, float], Optional[str]]:
    state = dict(previous)
    last = state.get('last_probe')
    if last is not None and any((now < last, now - last > max_gap)):
        state.pop('failed_since', None)
    state['last_probe'] = now
    if reachable:
        state.pop('failed_since', None)
        if state.get('down', False):
            state['down'] = False
            return state, 'UP'
    else:
        if 'failed_since' not in state:
            state['failed_since'] = now
            if not state.get('down', False):
                state['episode'] = now
        if not state.get('down', False) and now - state['failed_since'] >= down_after:
            state['down'] = True
            return state, 'DOWN'
    return state, None


def probe(name: str, cfg: Config) -> bool:
    reason = cast("Callable[[object], object]", heavy.probe_health_reason)
    return reason(cast("Callable[..., object]", heavy.cached_probe)(name, cfg, fresh=True)) is None


def post(name: str, event: str, state: dict[str, float], cfg: Config, repeat_at: Optional[float] = None) -> bool:
    settings = cfg['mini_alerts']
    began = datetime.datetime.fromtimestamp(state['episode'], datetime.timezone.utc).isoformat()
    text = ('compute-router mini %s %s. ' % (name, event) +
            ('Every router health probe failed for at least %ds. ' % max(600, settings.get('down_after_s', 600)) if event == 'DOWN'
             else 'The router health probe passes again. ') + 'Outage began at %s.' % began)
    if repeat_at is not None:
        text += ' Still down at %s.' % datetime.datetime.fromtimestamp(repeat_at, datetime.timezone.utc).isoformat()
    return post_text(text, cfg)


def post_text(text: str, cfg: Config) -> bool:
    queue = cfg.get('_mini_alert_queue')
    if queue is not None:
        if text not in queue:
            queue.append(text)
        return True
    return deliver_text(text, cfg)


def notify_settings(cfg: Config) -> dict[str, object]:
    """The settings of the notify adapter (router/notify.py): mini_alerts, with mini_alerts.notify over them."""
    settings = dict(cfg['mini_alerts'])
    settings.update(cast("dict[str, object]", settings.pop('notify', None) or {}))
    return settings


def deliver_text(text: str, cfg: Config, *, channel: str = 'event') -> bool:
    """Send one alert to mini_alerts.topic through the site's notify adapter. True only on a confirmed delivery."""
    settings = notify_settings(cfg)
    return notify.send(channel, text, cast(str, settings['topic']), settings).delivered


# ---- external-drive health: external CI volumes on the minis ----
DISK_PROBE = """import os, sys, time
root = sys.argv[1]
t0 = time.time()
if not os.path.ismount(root): print('unmounted'); sys.exit(0)
names = None
for attempt in range(5):
    try: names = os.listdir(root); st = os.statvfs(root); break
    except InterruptedError: time.sleep(0.5)
if names is None: print('slow listdir kept returning EINTR'); sys.exit(0)
for name in ('.civol-id', 'README-CIVOL.txt'):
    path = os.path.join(root, name)
    if os.path.isfile(path):
        fd = os.open(path, os.O_RDONLY)
        try: os.read(fd, 4096)
        finally: os.close(fd)
        break
print('ok %.1f %d' % (time.time() - t0, st.f_bavail * st.f_frsize // (1 << 30)))\n"""


def disk_volumes(cfg: Config) -> dict[str, list[str]]:
    """{host: [volume roots]}: mini_alerts.disk_volumes, else each machine's civol.root."""
    settings = cfg.get('mini_alerts') or {}
    out: dict[str, list[str]] = {}
    for name in settings.get('hosts', list(WATCHED_MINIS)):
        machine = cfg['machines'].get(name) or {}
        vols = (settings.get('disk_volumes') or {}).get(name)
        if vols is None:
            vols = [v for v in [((machine.get('civol') or {}).get('root'))] if v]
        if vols and not cast("Callable[[str, Config], bool]", heavy.host_excluded)(name, cfg):
            out[name] = list(vols)
    return out


def disk_read(name: str, volume: str, cfg: Config, hang_s: float) -> tuple[str, str]:
    """-> ('ok', detail) | ('slow', detail) | ('hang', detail) | ('unmounted', '') | ('unreachable', detail).
    A read that takes longer than hang_s counts as a hang (the ssh command is killed)."""
    machine = cfg['machines'][name]
    command = ['/usr/bin/ssh', '-F', heavy.SSH_CONFIG, '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=6',
               '-o', 'ConnectionAttempts=1', '-o', 'ControlMaster=no', '-o', 'ControlPath=none',
               '-o', 'ServerAliveInterval=15', '-o', 'ServerAliveCountMax=2']
    command += machine.get('ssh_opts', []) + [machine.get('ssh_host', name),
                                              '/usr/bin/python3 -c %s %s' % (shlex.quote(DISK_PROBE), shlex.quote(volume))]
    try:
        r = subprocess.run(command, capture_output=True, text=True, timeout=hang_s)
    except subprocess.TimeoutExpired:
        return 'hang', 'read of %s did not answer within %ds' % (volume, hang_s)
    except (OSError, subprocess.SubprocessError) as error:
        return 'unreachable', str(error)[:120]
    out = (r.stdout or '').strip()
    if r.returncode == 255:
        return 'unreachable', 'ssh exit 255'
    if out == 'unmounted':
        return 'unmounted', ''
    if out.startswith('slow '):
        return 'slow', out[5:]
    if out.startswith('ok'):
        parts = out.split()
        took = float(parts[1]) if len(parts) > 1 else 0.0
        slow_after = float((cfg.get('mini_alerts') or {}).get('disk_slow_s', 10))
        detail = 'read %.1fs, %s GB free' % (took, parts[2] if len(parts) > 2 else '?')
        return ('slow' if took >= slow_after else 'ok'), detail
    last = [line for line in (r.stderr or out).splitlines() if line.strip()]
    return 'slow', ('probe exit %d: %s' % (r.returncode, (last[-1] if last else '')[:120]))


def probe_slow(name: str, cfg: Config) -> Optional[str]:
    """The runner probe's disk_slow verdict heavy already holds for this host (no new probe)."""
    try:
        p = cast("Callable[..., Optional[dict[str, object]]]", heavy.cached_probe)(name, cfg)
    except Exception:
        p = None
    slow = cast("dict[str, object]", (p or {}).get('disk_slow') or {})
    return ', '.join('%s %s' % (k, v) for k, v in sorted(slow.items())) if slow else None


def clock(ts: float, now: Optional[float] = None) -> str:
    """HH:MM and the zone name for an alert: the zone of site setting alerts.time_zone (an IANA name), when the site
    file has one, else the host's local time zone. With `now`: also the date, when ts is on another day."""
    name, zone = site_config.get('alerts.time_zone', None), None
    if name:
        import zoneinfo
        zone = zoneinfo.ZoneInfo(cast(str, name))
    at, today = (datetime.datetime.fromtimestamp(one).astimezone(zone) for one in (ts, now or ts))
    return at.strftime('%H:%M %Z' if at.date() == today.date() else '%d %b %H:%M %Z')


def disk_tick(cfg: Config, states: dict[str, object], now: float, dry: bool = False) -> Events:
    """One alert per incident (slow, hang or unmounted) per volume, then one recovery note. State lives under
    states['disks'][host][volume] = {since, kind, detail, alerted}. -> [(host, volume, event)]"""
    settings = cfg.get('mini_alerts') or {}
    if not settings.get('disk_alerts', True):
        return []
    hang_s = float(settings.get('disk_hang_s', 120))
    disks = cast("dict[str, dict[str, DiskState]]", states.setdefault('disks', {}))
    for name in list(disks):
        if any((name not in cfg['machines'], cast("Callable[[str, Config], bool]", heavy.host_excluded)(name, cfg))):
            disks.pop(name, None)
    targets = [(h, v) for h, vols in disk_volumes(cfg).items() for v in vols]
    read: Callable[[tuple[str, str]], tuple[str, str]] = lambda hv: disk_read(hv[0], hv[1], cfg, hang_s)
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=max(1, len(targets))) as pool:
        results = list(pool.map(read, targets))

    def send(text: str) -> bool:
        return dry or post_text(text, cfg)
    events: Events = []
    for (name, volume), (kind, detail) in zip(targets, results):
        if (slow_note := probe_slow(name, cfg)) and kind == 'ok':
            kind, detail = 'slow', 'runner probe: ' + slow_note
        if kind == 'unreachable':                     # SSH itself is down: the mini DOWN alert covers it
            continue
        st: DiskState = disks.setdefault(name, {}).get(volume, {})
        if not st.get('alerted') and (last := st.get('last_probe')) is not None and now - last > max(180, hang_s + 60):
            st = {}
        st, label = disk_step('%s %s' % (name, volume), st, (kind, detail), now, send)
        if label:
            events.append((name, volume, label))
        disks[name][volume] = st
    return events


def disk_step(where: str, st: DiskState, reading: tuple[str, str], now: float,
              send: Callable[[str], bool]) -> tuple[DiskState, Optional[str]]:
    """One reading of the volume `where` ("host volume") against its state. A volume that reads ok again gets a
    recovery note when its incident was alerted or lasted 10 minutes; a slow, hung or missing one gets its first alert
    after 10 minutes, a reminder every 6 hours and an alert when the kind changes. -> the state to keep (st itself
    while an owed recovery note is not delivered) and the event whose message went out."""
    kind, detail = reading
    since = st.get('since')
    if kind == 'ok':
        if since and (st.get('alerted') or now - since >= 600):
            text = ('compute-router disk recovered: %s answers again (%s since %s, %d min). %s.' %
                    (where, st.get('kind', 'slow').upper(), clock(since), int((now - since) // 60), detail))
            if send(text):
                return {'last_ok': now}, 'RECOVERED'
            cast(Warn, heavy.warn)('disk recovery note for %s not delivered; will retry' % where)
            return st, None
        return {'last_ok': now}, None
    if not since:
        st = {'since': now, 'kind': kind, 'detail': detail, 'alerted': False}
        since = now
    st['last_probe'] = now
    st['kind_now'], st['detail_now'] = kind, detail
    repeat = st.get('alerted') and now - st.setdefault('last_notified_at', now) >= 21600
    changed = st.get('alerted') and st.get('kind') != kind
    if any((not st.get('alerted') and now - since >= 600, repeat, changed)):
        label = {'slow': 'DISK SLOW', 'hang': 'DISK HANG', 'unmounted': 'DISK MISSING'}[kind]
        text = (('compute-router disk alert: %s %s since %s. %s. heavy stops admitting jobs that need it; '
                 'a recovery note follows.') % (where, label, clock(since), detail or 'volume not mounted'))
        if repeat:
            text += ' Still affected at %s.' % datetime.datetime.fromtimestamp(now, datetime.timezone.utc).isoformat()
        if send(text):
            st['alerted'] = True
            st['kind'] = kind
            st['last_notified_at'] = now
            return st, label
        cast(Warn, heavy.warn)('disk alert for %s not delivered; will retry' % where)
    return st, None


def docker_alert(name: str, kind: str, state: dict[str, object], now: float) -> Optional[tuple[str, str]]:
    """(text, event) of the message that the Docker watchdog status kind calls for, else None: one alert per kind, a
    reminder every 6 hours while it lasts (the first tick of an older incident only starts that clock) and one recovery
    note."""
    if kind == 'ok':
        if not state.get('alerted'):
            return None
        text = 'compute-router Docker recovered: %s host socket answers again. Incident began %s.' % (name, state['since'])
        return text, 'RECOVERED'
    if state.get('alerted') == kind:
        if 'last_notified_at' not in state:
            state['last_notified_at'] = now
            return None
        if now - cast(float, state['last_notified_at']) < 21600:
            return None
    state.setdefault('since', datetime.datetime.fromtimestamp(now, datetime.timezone.utc).isoformat())
    text = (('compute-router Docker alert: %s %s; the host probe failed twice. '
             'Colima was not restarted. Drain and inspect the host. Incident began %s.') % (name, kind, state['since']))
    if state.get('alerted') == kind:
        text += ' Still affected at %s.' % datetime.datetime.fromtimestamp(now, datetime.timezone.utc).isoformat()
    return text, kind


def docker_watchdog_tick(cfg: Config, states: dict[str, object], now: float, dry: bool = False) -> Events:
    """Two callers can run this watch; the host's Docker watchdog is read by the caller that watches it
    (mini_alerts.hosts of that caller), so one incident gives one alert."""
    name = cast(str, DOCKER_WATCHDOG_HOST)
    if any((name not in cfg.get('machines', {}), cast("Callable[[str, Config], bool]", heavy.host_excluded)(name, cfg),
            name not in ((cfg.get('mini_alerts') or {}).get('hosts') or list(WATCHED_MINIS) + [name]))):
        return []
    machine = cfg['machines'][name]
    command = ['/usr/bin/ssh', '-F', heavy.SSH_CONFIG, '-o', 'BatchMode=yes',
               '-o', 'ConnectTimeout=4', '-o', 'ControlMaster=no', '-o', 'ControlPath=none']
    command += machine.get('ssh_opts', []) + [machine.get('ssh_host', name),
        '/bin/cat Library/Caches/compute-router/docker-watchdog-status.json']
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=12, check=True)
        status = cast("dict[str, object]", json.loads(result.stdout))
        age = now - float(cast(float, status['time']))
        if any((age < 0, age > 180, status['kind'] not in ('ok', 'socket-forward-failed', 'docker-unavailable'))):
            return []
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return []
    state = cast("dict[str, object]", states.setdefault('docker_watchdog', {}))
    kind = cast(str, status['kind'])
    if (alert := docker_alert(name, kind, state, now)) is None:
        return []
    text, event = alert
    if dry or post_text(text, cfg):
        if kind == 'ok':
            state.clear()
        else:
            state['alerted'] = kind
            state['last_notified_at'] = now
        return [(name, 'docker', event)]
    cast(Warn, heavy.warn)('Docker watchdog alert delivery failed for %s; will retry' % name)
    return []


def watcher_heartbeat_tick(cfg: Config, states: dict[str, object], now: float, dry: bool = False,
                           persist: Callable[[], None] = lambda: None) -> Events:
    """A watcher is stale when its sample file is older than max_age_s (a missing file: missing that long). Persisting
    before the send keeps the missing-file clock and the prior delivery state when the notifier is unavailable."""
    settings = cfg['mini_alerts'].get('watcher_heartbeats')
    if not settings:
        return []
    readings = cast("dict[str, dict[str, float]]", states.setdefault('_watcher_heartbeats', {}))
    stale: list[str] = []
    limit = settings['max_age_s']
    for name, file in settings['files'].items():
        state = readings.setdefault(name, {})
        try:
            sampled = Path(file).stat().st_mtime
            state.pop('missing_since', None)
            if 0 <= now - sampled <= limit:
                state.pop('sent', None)
        except OSError:
            sampled = state.setdefault('missing_since', now)
        if now - sampled > limit and not state.get('sent'):
            stale.append(name)
    if not stale:
        return []
    text = f"CI watcher stalled. No completed sample within {limit // 60} min from " + ', '.join(stale) + '.'
    if not dry:
        persist()
        if not deliver_text(text, cfg, channel='direct'):
            return []
        for name in stale:
            readings[name]['sent'] = True
        persist()
    return [(name, 'SAMPLE_STALE') for name in stale]


def _env_port(text: str) -> Optional[str]:
    return next((t[5:] for t in reversed(shlex.split(text)) if all((t.startswith('PORT='), t[5:].isdigit()))), None)


def factory_unit_info(cfg: Config) -> tuple[Optional[str], float]:
    """(local /factory/api URL, service active-enter timestamp) on this host, else (None, 0.0)."""
    unit = Path(site_config.REAL_HOME) / '.config/systemd/user' / FACTORY_UNIT
    if not all((sys.platform == 'linux', unit.is_file(),
                cast("Callable[[Config], str]", heavy.caller_name)(cfg) == site_config.get('hosts.agent_home', None))):
        return None, 0.0
    port: Optional[str] = None
    started = 0.0
    if Path(site_config.REAL_HOME) == Path(pwd.getpwuid(os.getuid()).pw_dir):
        try:
            proc = subprocess.run(['systemctl', '--user', 'show', '--timestamp=unix', '-p', 'Environment',
                                   '-p', 'ActiveEnterTimestamp', '-p', 'ActiveState', FACTORY_UNIT],
                                  capture_output=True, text=True, timeout=5)
            if proc.returncode == 0:
                props = dict(line.split('=', 1) for line in proc.stdout.splitlines() if '=' in line)
                port = _env_port(props.get('Environment', ''))
                raw_ts = props.get('ActiveEnterTimestamp', '').strip()
                if all((props.get('ActiveState') == 'active', raw_ts.startswith('@'), raw_ts[1:].isdigit())):
                    started = float(int(raw_ts[1:]))
        except (OSError, ValueError, subprocess.SubprocessError):
            port = None
    if port is None:
        for path in [unit, *sorted(unit.with_name(unit.name + '.d').glob('*.conf'))]:
            for line in path.read_text(encoding='utf-8').splitlines():
                if line.startswith('Environment='):
                    port = None if line == 'Environment=' else (_env_port(line[12:]) or port)
    return (f'http://127.0.0.1:{port}/factory/api', started) if port else (None, 0.0)


def factory_page_problem(url: str, now: float) -> Optional[str]:
    """Short reason /factory/api is broken, unanswered or older than 5 minutes, else None."""
    try:
        with cast(http.client.HTTPResponse, urllib.request.urlopen(url, timeout=5)) as response:
            row = cast("dict[str, object]", json.loads(response.read()))
        if err := row.get('build_err'):
            detail = cast("dict[str, object]", err).get('err', err) if isinstance(err, dict) else err
            return f'build error: {str(detail)[:160]}'
        built = row.get('built_at')
        if type(built) not in (int, float):
            return 'no snapshot built yet'
        age = now - float(cast(float, built))
        return f'data is {int(age // 60)} min old (limit {FACTORY_STALE_S // 60} min)' if age > FACTORY_STALE_S else None
    except (OSError, ValueError, AttributeError, http.client.HTTPException) as error:
        return f'page did not answer ({type(error).__name__}: {str(error)[:120]})'


def factory_page_tick(cfg: Config, states: dict[str, object], now: float, dry: bool = False,
                      persist: Callable[[], None] = lambda: None, url: Optional[str] = None,
                      started: Optional[float] = None) -> Events:
    """Alert once to mini_alerts.topic after 2 bad /factory/api checks (skipping 3 min after start), and once on recovery."""
    target, active_at = (url, 0.0 if started is None else started) if url is not None else factory_unit_info(cfg)
    if not target:
        return []
    problem = factory_page_problem(target, now)
    prev = cast("dict[str, object]", states.get('_factory_page') or {})
    if problem is None:
        if not prev.get('alerted'):
            states.pop('_factory_page', None)
            return []
        event, text, after = 'RECOVERED', f"Factory page recovered (incident began {clock(float(cast(float, prev['since'])))}).", None
    else:
        if all((active_at > 0, 0 <= now - active_at < FACTORY_GRACE_S)):
            return []
        st: dict[str, object] = {'since': prev.get('since', now), 'checks': int(cast(int, prev.get('checks', 0))) + 1,
                                 'alerted': bool(prev.get('alerted')), 'problem': problem}
        states['_factory_page'] = st
        if any((int(cast(int, st['checks'])) < FACTORY_CHECKS, st['alerted'])):
            return []
        event, text, after = 'FACTORY_FROZEN', f"Factory page frozen since {clock(float(cast(float, st['since'])))}: {problem}.", {**st, 'alerted': True}
    if not dry:
        persist()
        if not deliver_text(text, cfg):
            cast(Warn, heavy.warn)(f'Factory page {event} delivery failed; will retry')
            return []
        if after is None:
            states.pop('_factory_page', None)
        else:
            states['_factory_page'] = after
        persist()
    return [('factory', event)]


def health_tick(cfg: Config, alerts: MiniAlerts, states: dict[str, object], now: Optional[float], dry: bool) -> Events:
    """One health probe per watched mini: an alert when it goes DOWN or comes UP, and a reminder every 6 hours while
    it stays down. -> [(host, event)]"""
    events: Events = []
    now_fn: Callable[[], float] = time.time if now is None else (lambda: now)
    for name in alerts.get('hosts', list(WATCHED_MINIS)):
        if name not in cfg['machines'] or cast("Callable[[str, Config], bool]", heavy.host_excluded)(name, cfg):
            states.pop(name, None)
            continue
        old = cast("dict[str, float]", states.get(name, {}))
        state, event = observe(old, probe(name, cfg), now_fn(),
                               max(600, alerts.get('down_after_s', 600)), alerts.get('max_probe_gap_s', 180))
        if event:
            if dry or post(name, event, state, cfg):
                events.append((name, event))
            else:
                state['down'] = old.get('down', False)
                cast(Warn, heavy.warn)('mini health event delivery failed for %s %s; will retry' % (name, event))
        current = now_fn()
        if state.get('down'):
            if event == 'DOWN' or 'last_notified_at' not in state:
                state['last_notified_at'] = current
            elif current - state['last_notified_at'] >= 21600 and (dry or post(name, 'DOWN', state, cfg, repeat_at=current)):
                state['last_notified_at'] = current
                events.append((name, 'DOWN_REPEAT'))
        else:
            state.pop('last_notified_at', None)
        states[name] = state
    return events


def _read_health(path: Path, dry: bool) -> dict[str, object]:
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return {}
    try:
        states = json.loads(raw.decode('utf-8'))
        if not isinstance(states, dict):
            raise ValueError('mini-health.json must be a JSON object')
    except ValueError:
        if not dry:
            io_state.write_atomic(str(path) + '.corrupt', raw)
            io_state.write_json(str(path), {})
        raise
    return cast("dict[str, object]", states)


def tick(cfg: Config, state_path: Optional[str] = None, now: Optional[float] = None, dry: bool = False) -> Events:
    settings = cfg.get('mini_alerts') or {}
    if not settings.get('enabled', False):
        return []
    path = Path(state_path or os.path.join(heavy.DATA, 'mini-health.json'))
    path.parent.mkdir(parents=True, exist_ok=True)
    with locks.attempt(str(path) + '.lock') as lock:
        if lock is None:
            return []
        states = _read_health(path, dry)
        cfg = {**cfg, '_mini_alert_queue': cast("list[str]", states.setdefault('_pending_alerts', []))}
        persist: Callable[[], None] = lambda: io_state.write_json(str(path), states)
        now_fn: Callable[[], float] = time.time if now is None else (lambda: now)
        events = watcher_heartbeat_tick(cfg, states, now_fn(), dry, persist)
        try:
            events.extend(factory_page_tick(cfg, states, now_fn(), dry, persist))
        except Exception as error:
            cast(Warn, heavy.warn)('Factory page watch failed: %s' % str(error)[:200])
        events.extend(health_tick(cfg, settings, states, now, dry))
        try:
            events.extend(docker_watchdog_tick(cfg, states, now_fn(), dry))
        except Exception as error:
            cast(Warn, heavy.warn)('Docker watchdog alert check failed: %s' % str(error)[:200])
        try:
            events.extend(disk_tick(cfg, states, now_fn(), dry))
        except Exception as error:
            cast(Warn, heavy.warn)('disk watch failed: %s' % str(error)[:200])
        if not dry:
            current = now_fn()
            pending = cast("list[str]", states['_pending_alerts'])
            if pending and current - cast(float, states.get('_last_alert', 0)) >= 1800:
                if deliver_text('\n\n'.join(pending), cfg):
                    states['_pending_alerts'] = []
                    states['_last_alert'] = current
            io_state.write_json(str(path), states)
        return events


QUEUE_SOCK = os.path.join(site_config.REAL_HOME, '.local/share/ciq/ciq.sock')    # when heavy has no queue client
QUEUE_CHECKS = 2          # checks in a row (one a minute) without an answer: a restart of the queue is shorter
LINK_CHECKS = 3           # allow the link to reconnect after sleep
QUEUE_TEXTS = {
    'SILENT': 'The job queue does not answer on {host} since {since} ({why}). No new job starts there. '
              'Check the queue and its forwarding link on {home}. Restart the affected service.',
    'ANSWERS': 'The job queue answers again on {host}. It was silent since {since}.'}
LINK_COMMAND = '/usr/bin/python3 -B ~/.local/share/ciq/current/ciq.py version || echo silent'


def queue_problem(path: str) -> str:
    """Why the job queue gives no version on the socket at path (asked as a client asks), or '' when it does."""
    try:
        with socket(AF_UNIX) as client:
            client.settimeout(10)
            client.connect(path)
            client.sendall(b'{"op":"version"}\n')
            with client.makefile('rb') as answer:
                cast("dict[str, object]", json.loads(answer.readline()))['proto']
    except (OSError, ValueError, KeyError, TypeError) as error:
        return '%s: %s' % (type(error).__name__, str(error)[:120])
    return ''


def link_problem(host: str) -> Optional[str]:
    """The same question from another caller host, through the forward of the queue's socket. None: the host sleeps, is
    offline or did not answer in 8 s, so nothing is known about the link."""
    command = ['/usr/bin/timeout', '8', '/usr/bin/ssh', '-F', heavy.SSH_CONFIG, '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=5',
               '-o', 'ControlMaster=no', '-o', 'ControlPath=none', host, LINK_COMMAND]
    words = subprocess.run(command, capture_output=True, text=True).stdout.split()
    if not words:
        cast(Warn, heavy.warn)('queue link not checked: %s sleeps or is offline' % host)
        return None
    return 'no answer through the link' * (words[-1] == 'silent')


def hook_told(unit: str, sock: str, since: float) -> bool:
    """True when the queue ended for good (exit 3 or 4) and its optional alert hook sent the alert with the cause."""
    sent = any(stamp.stat().st_mtime > since - 120 for stamp in Path(sock).parent.glob('alert.stamp'))
    failed = ['systemctl', '--user', 'is-failed', '--quiet', unit]
    return sent and subprocess.run(failed, capture_output=True, timeout=10).returncode == 0


def queue_tick(cfg: Config, dry: bool = False) -> Events:
    """The queue's own host asks the queue, and then asks it through the link of the other caller host. One alert after
    enough silent checks in a row, and one when the answer is back. While the queue is silent the link is not judged: one
    fault, one alert. State: {host: {since, checks}}; an undelivered message leaves it as it was."""
    watch = cast("dict[str, str]", site_config.get('queue_watch', {}))
    caller = cast("Callable[[Config], str]", heavy.caller_name)(cfg)
    if not cfg.get('mini_alerts', {}).get('enabled') or caller != watch.get('host'):
        return []
    path, now, events = os.path.join(heavy.DATA, 'queue-watch.json'), time.time(), cast(Events, [])
    states = cast("dict[str, dict[str, float]]", io_state.read_object(path))
    sock = cast(str, getattr(heavy.ciq_client, 'SOCK', QUEUE_SOCK))
    problem = queue_problem(sock)
    link = None if problem else link_problem(watch['link_host'])
    # The link check uses the service name supplied by the external forwarding setup.
    for host, unit, limit, found in ((caller, 'ciq.service', QUEUE_CHECKS, problem),
                                     (watch['link_host'], 'ciq-forward.service', LINK_CHECKS, link)):
        old = states.get(host, {})
        since, checks = old.get('since', now), old.get('checks', 0)
        if found is None and checks >= limit:
            continue
        states[host] = new = {'since': since, 'checks': checks + 1} if found else {}
        if (checks >= limit) == (new.get('checks', 0) >= limit):
            continue
        event = ('ANSWERS', 'SILENT')[bool(found)]
        text = QUEUE_TEXTS[event].format(host=host, since=clock(since, now), why=found, home=caller, unit=unit)
        if dry or hook_told(unit, sock, since) or deliver_text(text, cfg):
            events.append((host, 'queue', event))
        else:
            states[host] = old
            cast(Warn, heavy.warn)('queue alert %s %s not delivered; will retry' % (host, event))
    if not dry:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        io_state.write_json(path, states)
    return events


def start_probe_recovery(cfg: Config) -> None:
    """start_new_session does not escape the watcher's systemd cgroup: a separate bounded unit runs the recovery, so
    finishing the oneshot cannot kill it."""
    settings = cfg.get('gate_probe_recovery') or {}
    if not settings.get('enabled') or cast("Callable[[Config], str]", heavy.caller_name)(cfg) != settings.get('caller'):
        return
    # Enable recovery only on a host with an external probe installation.
    folder = Path(heavy.DATA) / 'gate-probes'
    folder.mkdir(parents=True, exist_ok=True)
    unit = 'compute-router-gate-probe-recovery'
    active = subprocess.run(['systemctl', '--user', 'is-active', '--quiet', unit], capture_output=True, timeout=10)
    if active.returncode == 0:
        return
    command = ['systemd-run', '--user', '--collect', '--quiet', '--unit=' + unit,
               '--property=Nice=10', '--property=CPUQuota=10%', '--property=MemoryMax=256M',
               '--property=RuntimeMaxSec=1800', sys.executable, str(folder / 'nightly-gate-probes.py'), '--recover']
    result = subprocess.run(command, capture_output=True, text=True, timeout=15)
    if result.returncode:
        cast(Warn, heavy.warn)('gate probe recovery unit was not started: ' + result.stderr.strip()[:200])


def _record_fault(name: str, error: Optional[Exception], cfg: Config, errors: list[str], dry_run: bool) -> None:
    path = os.path.join(heavy.DATA, 'watch-faults.json')
    faults = {} if dry_run else io_state.read_object(path)
    if error is None:
        changed = faults.pop(name, None) is not None
    else:
        msg = '%s failed: %s: %s' % (name, type(error).__name__, str(error)[:160])
        errors.append(msg)
        cast(Warn, heavy.warn)(msg)
        changed = not dry_run and faults.get(name) != type(error).__name__ and deliver_text(msg, cfg)
        if changed:
            faults[name] = type(error).__name__
    if changed:
        try:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            io_state.write_json(path, faults)
        except OSError as err:
            cast(Warn, heavy.warn)('watch-faults write failed: %s' % str(err)[:120])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dry-run', action='store_true')
    dry_run = cast(bool, parser.parse_args().dry_run)
    cfg = cast("Callable[[], Config]", heavy.load_cfg)()
    if not dry_run:
        start_probe_recovery(cfg)
    events: Events = []
    unit_events: Events = []
    errors: list[str] = []
    for name, check, found in (('queue-watch', queue_tick, events), ('mini-watch', tick, events), ('unit-watch', unit_watch.tick, unit_events)):
        try:
            found.extend(check(cfg, dry=dry_run))
            _record_fault(name, None, cfg, errors, dry_run)
        except Exception as error:
            _record_fault(name, error, cfg, errors, dry_run)
    out: dict[str, object] = {'events': events, 'dry_run': dry_run}
    if unit_events:
        out['unit_events'] = unit_events
    if errors:
        out['errors'] = errors
    print(json.dumps(out))
    return int(bool(errors))


if __name__ == '__main__':
    raise SystemExit(main())
