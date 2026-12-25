"""Each host's load, read from Heavy's own probe cache, for a fleet with no ciq queue and no Machines service.

Such a fleet (local_fallback, the default) has nobody to ask how a host is doing, so the Factory showed every host
"offline" with no CPU or memory, also while jobs ran on it. Heavy already asks: before it places a job, a client
gets each host's report and keeps it in ~/.cache/heavy as probe-<host>-<digest>.json, {"_t": when, "p": the report}
("p" is missing when the host did not answer).

answer() turns the newest report of each host into the two parts of ciq's status answer that the dashboard reads a
host's state from: hosts[<host>] and samples[<host>]. A report is only as new as the last job placed, so Refresher
asks Heavy for new ones (`heavy status`, which probes every host and prints a table nobody reads here) while
somebody has the dashboard open.
"""
import json
import os
import re
import subprocess
import threading
import time

NAME = re.compile(r'probe-(.+)-[0-9a-f]+\.json')
FRESH_S = 120          # shape.STATE_FRESH_S: a report older than this says nothing about the host now


def _number(value):
    return value if type(value) in (int, float) and value == value and abs(value) != float('inf') else None


def newest(cache_dir):
    """{host: its newest cache entry}, read-only. An entry that is half written or not an object is skipped."""
    out = {}
    try:
        names = os.listdir(cache_dir)
    except OSError:
        return out
    for name in names:
        found = NAME.fullmatch(name)
        if not found:
            continue
        try:
            with open(os.path.join(cache_dir, name)) as f:
                entry = json.load(f)
        except (OSError, ValueError):
            continue
        if not isinstance(entry, dict) or _number(entry.get('_t')) is None:
            continue
        host = found.group(1)
        if host not in out or entry['_t'] > out[host]['_t']:
            out[host] = entry
    return out


def answer(cache_dir, now=None):
    """{"hosts": {...}, "samples": {...}} as ciq's status gives them, from the newest report of each host.

    hosts[h]: age (seconds since the report), cores, mem_free_pct (100 - the used share when the host gives one:
    a Mac's own "free" counts what it can reclaim and reads 94 on a machine that is 41% used), running, and for
    the page load (1, 5 and 15 min) and disk_free_gb. samples[h]: the busy cores, fresh for FRESH_S seconds.
    A host whose newest entry has no report (it did not answer) gets no row."""
    now = time.time() if now is None else now
    hosts, samples = {}, {}
    for host, entry in newest(cache_dir).items():
        report = entry.get('p')
        if not isinstance(report, dict):
            continue
        age = max(0.0, now - entry['_t'])
        cores = _number(report.get('ncpu'))
        used = _number(report.get('mem_used_pct'))
        free = _number(report.get('mem_free_pct'))
        row = {'age': round(age, 1), 'cores': cores,
               'mem_free_pct': round(100 - used) if used is not None else free,
               'running': len(report.get('running') or [])}
        load = report.get('load')
        if isinstance(load, list) and len(load) == 3 and all(_number(value) is not None for value in load):
            row['load'] = [round(value, 2) for value in load]
        if _number(report.get('disk_free_gb')) is not None:
            row['disk_free_gb'] = round(report['disk_free_gb'], 1)
        hosts[host] = row
        busy = _number(report.get('cpu_now'))
        if busy is not None and cores:
            samples[host] = {'fresh': age <= FRESH_S, 'age': round(age, 1), 'sample': {'cpu_now': busy, 'cores': cores}}
    return {'hosts': hosts, 'samples': samples}


class Refresher:
    """Runs `command` (heavy status) when the dashboard is being watched and a host's report is older than `every`
    seconds, at most once per `every`, and once per `backoff` after a run that failed. One run at a time."""

    def __init__(self, command, cache_dir, hosts, every=20.0, watch_s=45.0, backoff=120.0, timeout=60.0,
                 run=subprocess.run, clock=time.time, log=None):
        self.command, self.cache_dir, self.hosts = list(command), cache_dir, list(hosts)
        self.every, self.watch_s, self.backoff, self.timeout = every, watch_s, backoff, timeout
        self.run, self.clock, self.log = run, clock, log or (lambda *words: None)
        self.seen = None            # the last time a page asked for the hosts
        self.next = 0.0             # no run before this time
        self.said = None
        self.lock = threading.Lock()

    def watched(self):
        self.seen = self.clock()

    def due(self, now=None):
        now = self.clock() if now is None else now
        if self.seen is None or now - self.seen > self.watch_s or now < self.next:
            return False
        entries = newest(self.cache_dir)
        return any(host not in entries or now - entries[host]['_t'] > self.every for host in self.hosts)

    def step(self):
        """One check; True when it ran the command."""
        if not self.lock.acquire(blocking=False):
            return False
        try:
            now = self.clock()
            if not self.due(now):
                return False
            self.next = now + self.every
            try:
                done = self.run(self.command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL, timeout=self.timeout)
                problem = None if done.returncode == 0 else 'exit %s' % done.returncode
            except (OSError, subprocess.SubprocessError) as error:
                problem = type(error).__name__
            if problem:
                self.next = self.clock() + self.backoff
            if problem != self.said:       # said once until it changes
                self.log('host probes:', '%s: %s' % (' '.join(self.command[-2:]), problem) if problem else 'answering again')
                self.said = problem
            return True
        finally:
            self.lock.release()

    def loop(self, active=lambda: True, pause=2.0, sleep=time.sleep):
        while True:
            if active():
                self.step()
            sleep(pause)
