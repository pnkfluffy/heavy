"""The Gate page's numbers, from the PR gate's history.jsonl (gh-tools/gate_history.py).

summary(rows, now, days) compares the last `days` days with the `days` before them:

- kpis: verdicts, pass rate, median time to a verdict, flaky passes (HV-221), each with its change and one value per
  day for the small bars under it.
- timing: the time to a verdict in parts: the wait before the gate started and its checks (see below).
- daily: per day, verdicts that passed, passed after a retry, failed because of the change (HV-2xx), and stopped by the
  CI machines (HV-1xx); the verdicts of the same day in the period before (before); the median and 90th percentile
  time to a verdict, and the median of the same day before (before_median_s).
- heat: gates by weekday (Monday first) and hour on the dashboard machine's clock: [[{runs, failed}] * 24] * 7.
- cost: minutes, CPUs and what the check runs would cost on hosted runners (gate_cost.py).
- checks: per check, its runs, pass rate, median and 90th percentile seconds and share of the gate's check time.
- machines: where the checks ran, and each check's median on each machine.
- reasons: what stopped the gates that did not pass, by outcome code, most first.
- timeline: the newest verdicts that ran a check, oldest first, each with its wait, its checks and their machines.
- recent: the newest verdicts.
- repos: the repositories with a verdict in the two periods, for the page's filter; repo: the one these numbers are of.

A verdict's time is what its author waited: from the push to the status (wait_s + wall_s) when the gate noted the push,
else from the gate's start (wall_s). The gate keeps a check's result for its files, so a branch tip that a PR already
tested gets its verdict without a run: the same log again. Such a result counts as a verdict, never as a run: it is
in no check's runs, time or pass rate, and a verdict made only of them is in no time to a verdict (mark_runs).

The history folders are those of live_logs: the default repository's state folder and each other repository's.
"""
import json
import time
import urllib.parse
from statistics import median

import gate_cost
import live_logs

DAY = 86400
RECENT = 12
TIMELINE = 90
DEFAULT = '.'       # the default repository in ?repo=: its folder has no name of its own
SEVERITY = ('HV-201', 'HV-211', 'HV-103', 'HV-101', 'HV-102', 'HV-221')   # gate_report.outcome's order


def read(root=None, since=0.0):
    rows = []
    for repo, logs in live_logs.log_folders(root):
        path = logs.parent / 'history.jsonl'
        try:
            text = path.read_text(errors='replace')
        except OSError:
            continue
        for line in text.splitlines():
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if isinstance(row, dict) and isinstance(row.get('at'), (int, float)) and row['at'] >= since:
                row['repo'] = repo
                rows.append(row)
    rows.sort(key=lambda row: row['at'])
    return rows


def kind(row):
    """passed, retried, change (the change failed) or ci (the CI machines stopped it)."""
    code = row.get('code') or ''
    if row.get('state') == 'success':
        return 'retried' if code == 'HV-221' else 'passed'
    return 'ci' if code.startswith('HV-1') else 'change'


def pct(part, whole):
    return None if not whole else round(100.0 * part / whole, 1)


def change(now_value, before):
    if now_value is None or before is None:
        return None
    return round(now_value - before, 1)


def change_pct(now_value, before):
    if now_value is None or not before:
        return None
    return round(100.0 * (now_value - before) / before, 1)


def quantile(values, q):
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[min(len(ordered) - 1, int(q * len(ordered)))], 1)


def number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def mark_runs(rows):
    """Tell a check that ran from a result the gate only repeated. rows are oldest first. Sets result['reused'] on
    each check (the gate said so, or an earlier verdict of the repository has the same log) and row['ran']: the
    verdict ran at least one check. A row marked once keeps its marks."""
    seen = set()
    for row in rows:
        ran = False
        for result in (row.get('checks') or {}).values():
            if not isinstance(result, dict):
                continue
            key = (row.get('repo'), result.get('log'))
            result['reused'] = bool(result.get('reused')) or (result.get('log') is not None and key in seen)
            if result.get('log') is not None:
                seen.add(key)
            ran = ran or not result['reused']
        row['ran'] = ran or not row.get('checks')
    return rows


def wait_s(row):
    """Seconds from the push to the gate's start, when the gate noted the push."""
    return row['wait_s'] if number(row.get('wait_s')) and row['wait_s'] >= 0 else None


def total_s(row):
    """Seconds the verdict took: from the push when the gate noted it, else from the gate's start."""
    if not number(row.get('wall_s')):
        return None
    return round(row['wall_s'] + (wait_s(row) or 0.0), 1)


def times(rows):
    """The time to a verdict of each row that ran a check."""
    return [total_s(row) for row in rows if row.get('ran', True) and total_s(row) is not None]


def mid(values):
    return round(median(values), 1) if values else None


def window_numbers(rows):
    passed = sum(1 for row in rows if row.get('state') == 'success')
    return {'verdicts': len(rows), 'pass_rate': pct(passed, len(rows)), 'median_s': mid(times(rows)),
            'flaky': sum(1 for row in rows if row.get('code') == 'HV-221')}


def timing(rows):
    """The time to a verdict in parts, over the verdicts that ran a check: `measured` of them have the wait.
    `from_push` says what the page calls the time: from the push once at least half of them have it."""
    ran = [row for row in rows if row.get('ran', True) and total_s(row) is not None]
    waits = [wait_s(row) for row in ran if wait_s(row) is not None]
    return {'ran': len(ran), 'measured': len(waits), 'from_push': bool(waits) and len(waits) * 2 >= len(ran),
            'median_s': mid(times(ran)), 'p90_s': quantile(times(ran), 0.9),
            'wait_median_s': mid(waits), 'wait_p90_s': quantile(waits, 0.9),
            'checks_median_s': mid([row['wall_s'] for row in ran])}


def machines(rows):
    """Where the checks ran and how fast each machine is at each check.

    hosts: per machine, its check runs, their seconds and its share of the runs, most runs first, and `times`:
    over the checks it shares with another machine, the median of its median over the fastest machine's (1.0 is
    the fastest; None when it shares no check, as a machine that alone runs the browser checks).
    checks: per check of a repository, each machine's passing runs with the median and 90th percentile seconds and
    `times`, the median over the fastest machine's; the fastest machine first, the checks with most seconds first.
    The seconds are the whole check as the gate saw it, with the copy to the machine and back."""
    hosts, checks = {}, {}
    for row in rows:
        for check, result in (row.get('checks') or {}).items():
            if not isinstance(result, dict) or result.get('reused') or not result.get('host'):
                continue
            if not number(result.get('seconds')):
                continue
            host = hosts.setdefault(result['host'], {'host': result['host'], 'runs': 0, 'seconds': 0.0})
            host['runs'] += 1
            host['seconds'] += result['seconds']
            if result.get('verdict') == 'pass':
                checks.setdefault((row.get('repo') or '', check), {}).setdefault(result['host'], []).append(result['seconds'])
    runs = sum(host['runs'] for host in hosts.values())
    out, ratios = [], {}
    for (repo, check), by_host in checks.items():
        medians = {host: median(values) for host, values in by_host.items()}
        fastest = min(medians.values())
        if len(medians) > 1 and fastest > 0:
            for host, value in medians.items():
                ratios.setdefault(host, []).append(value / fastest)
        out.append({'id': check, 'repo': repo, 'seconds': round(sum(sum(values) for values in by_host.values()), 1),
                    'hosts': [{'host': host, 'runs': len(by_host[host]), 'median_s': round(medians[host], 1),
                               'p90_s': quantile(by_host[host], 0.9),
                               'times': round(medians[host] / fastest, 1) if fastest > 0 else None}
                              for host in sorted(by_host, key=lambda name: (medians[name], name))]})
    out.sort(key=lambda item: (-item['seconds'], item['repo'], item['id']))
    return {'hosts': [dict(host, seconds=round(host['seconds'], 1), share=pct(host['runs'], runs),
                           times=round(median(ratios[host['host']]), 1) if host['host'] in ratios else None)
                      for host in sorted(hosts.values(), key=lambda host: (-host['runs'], host['host']))],
            'checks': out[:12]}


def slim(row):
    """A verdict for the page: its times, and each check with its machine."""
    return {'at': row['at'], 'repo': row.get('repo', ''), 'label': row.get('label'), 'pr': row.get('pr'),
            'sha': row.get('sha'), 'state': row.get('state'), 'kind': kind(row), 'code': row.get('code'),
            'wall_s': row.get('wall_s'), 'wait_s': wait_s(row), 'total_s': total_s(row), 'ran': row.get('ran', True),
            'checks': [{'id': check, 'verdict': (result or {}).get('verdict'), 'code': (result or {}).get('code'),
                        'seconds': (result or {}).get('seconds'), 'run_s': (result or {}).get('run_s'),
                        'host': (result or {}).get('host'), 'reused': bool((result or {}).get('reused'))}
                       for check, result in (row.get('checks') or {}).items()]}


def repositories(rows, default=None):
    """The repositories in rows for the page's filter: [{id, label, verdicts}], the default repository first. A
    repository's label is its folder's name; the default repository's folder has none, so its label is `default`,
    the slug the dashboard's configuration gives."""
    found = {}
    for row in rows:
        repo = row.get('repo') or ''
        item = found.setdefault(repo, {'id': repo or DEFAULT, 'label': repo or default or 'default repository',
                                       'verdicts': 0})
        item['verdicts'] += 1
    return [found[repo] for repo in sorted(found)]


def per_day(rows, start, days, value):
    buckets = [[] for _ in range(days)]
    for row in rows:
        i = int((row['at'] - start) // DAY)
        if 0 <= i < days:
            buckets[i].append(row)
    return [value(bucket) for bucket in buckets]


def day_starts(start, now):
    """The start of each calendar day that [start, now] touches, oldest first, by the dashboard machine's clock (as
    the heat map counts hours). mktime takes a day past the month's end and finds midnight across a clock change."""
    first, out = time.localtime(start), []
    while True:
        at = time.mktime((first.tm_year, first.tm_mon, first.tm_mday + len(out), 0, 0, 0, 0, 0, -1))
        if at > now:
            return out
        out.append(at)


def summary(rows, now=None, days=7, repo=None, default=None):
    """repo: only this repository's verdicts (its id from `repos`: its folder's name, DEFAULT for the default one).
    default: the default repository's slug, for its label."""
    now = time.time() if now is None else now
    start, before_start = now - days * DAY, now - 2 * days * DAY
    mark_runs(rows)
    repos = repositories([row for row in rows if row['at'] >= before_start], default)
    if repo is not None and repo not in {item['id'] for item in repos}:
        repo = None
    if repo is not None:
        rows = [row for row in rows if (row.get('repo') or DEFAULT) == repo]
    current = [row for row in rows if row['at'] >= start]
    before = [row for row in rows if before_start <= row['at'] < start]
    a, b = window_numbers(current), window_numbers(before)
    parts = timing(current)

    def daily_median(bucket):
        return mid(times(bucket))

    kpis = [
        {'id': 'verdicts', 'label': 'Verdicts', 'value': a['verdicts'], 'unit': '',
         'change': change_pct(a['verdicts'], b['verdicts']), 'change_unit': '%', 'good': 'up',
         'note': f'PRs and branch tips, last {days} days', 'spark': per_day(current, start, days, len)},
        {'id': 'pass_rate', 'label': 'Pass rate', 'value': a['pass_rate'], 'unit': '%',
         'change': change(a['pass_rate'], b['pass_rate']), 'change_unit': ' pts', 'good': 'up',
         'note': 'Verdicts that ended green',
         'spark': per_day(current, start, days,
                          lambda bucket: pct(sum(1 for row in bucket if row.get('state') == 'success'), len(bucket)))},
        {'id': 'median_s', 'label': 'Time to verdict', 'value': a['median_s'], 'unit': 's',
         'change': change_pct(a['median_s'], b['median_s']), 'change_unit': '%', 'good': 'down',
         'note': 'Median, from push to status' if parts['from_push'] else 'Median, from the gate\'s start to status',
         'spark': per_day(current, start, days, daily_median)},
        {'id': 'flaky', 'label': 'Flaky passes', 'value': a['flaky'], 'unit': '',
         'change': change_pct(a['flaky'], b['flaky']), 'change_unit': '%', 'good': 'down',
         'note': 'Green only on retry (HV-221)',
         'spark': per_day(current, start, days, lambda bucket: sum(1 for row in bucket if row.get('code') == 'HV-221'))},
    ]

    # One bar per calendar day, so the last one is today: 24-hour steps back from now put this morning's verdicts
    # under yesterday's date. The window still starts `days` days ago, so its first day is a part of one.
    daily, starts = [], day_starts(start, now)
    for i, day_start in enumerate(starts):
        day_end = starts[i + 1] if i + 1 < len(starts) else now + 1
        bucket = [row for row in current if day_start <= row['at'] < day_end]
        earlier = [row for row in before if day_start - days * DAY <= row['at'] < day_end - days * DAY]
        counts = {name: 0 for name in ('passed', 'retried', 'change', 'ci')}
        for row in bucket:
            counts[kind(row)] += 1
        daily.append(dict(counts, at=round(day_start, 1), before=len(earlier), median_s=daily_median(bucket),
                          p90_s=quantile(times(bucket), 0.9), before_median_s=daily_median(earlier),
                          wait_median_s=mid([wait_s(row) for row in bucket
                                             if row.get('ran', True) and wait_s(row) is not None])))

    heat = [[{'runs': 0, 'failed': 0} for _ in range(24)] for _ in range(7)]
    for row in current:
        local = time.localtime(row['at'])
        cell = heat[local.tm_wday][local.tm_hour]
        cell['runs'] += 1
        cell['failed'] += row.get('state') != 'success'

    seconds, outcomes = {}, {}
    for row in current:
        for check, result in (row.get('checks') or {}).items():
            if not isinstance(result, dict) or result.get('reused'):
                continue
            outcomes.setdefault(check, []).append(result.get('verdict'))
            if isinstance(result.get('seconds'), (int, float)):
                seconds.setdefault(check, []).append(result['seconds'])
    total = sum(sum(values) for values in seconds.values())
    checks = []
    for check in sorted(outcomes, key=lambda name: -sum(seconds.get(name, []))):
        runs = outcomes[check]
        spent = seconds.get(check, [])
        checks.append({'id': check, 'runs': len(runs), 'pass_rate': pct(runs.count('pass'), len(runs)),
                       'median_s': round(median(spent), 1) if spent else None, 'p90_s': quantile(spent, 0.9),
                       'share': pct(sum(spent), total) or 0.0, 'seconds': round(sum(spent), 1)})

    reasons = {}
    for row in current:
        if row.get('state') == 'success' and row.get('code') != 'HV-221':
            continue
        code = row.get('code') or 'other'
        item = reasons.setdefault(code, {'code': code, 'title': row.get('title') or 'no code', 'count': 0,
                                         'checks': {}})
        item['count'] += 1
        for check, result in (row.get('checks') or {}).items():
            if isinstance(result, dict) and result.get('code'):
                item['checks'][check] = item['checks'].get(check, 0) + 1
    reasons = sorted(reasons.values(), key=lambda item: (-item['count'], SEVERITY.index(item['code'])
                                                          if item['code'] in SEVERITY else len(SEVERITY)))

    recent = [slim(row) for row in reversed(current[-RECENT:])]
    timeline = [slim(row) for row in [row for row in current if row['ran'] and total_s(row) is not None][-TIMELINE:]]

    return {'at': round(now, 1), 'days': days, 'repo': repo, 'repos': repos, 'kpis': kpis, 'timing': parts,
            'daily': daily, 'checks': checks, 'machines': machines(current), 'reasons': reasons, 'recent': recent,
            'timeline': timeline, 'heat': heat, 'cost': gate_cost.cost(current, days)}


def log_verdicts(rows):
    """{log file name: (verdict, code)} for the checks in rows, for the Logs page's pills."""
    out = {}
    for row in rows:
        for result in (row.get('checks') or {}).values():
            if isinstance(result, dict) and result.get('log'):
                out[result['log']] = (result.get('verdict'), result.get('code'))
    return out


def answer(query, root=None, now=None, default=None):
    """The JSON body for /factory/gate?days=7|14|30&repo=<an id from repos>; without repo, every repository."""
    asked = urllib.parse.parse_qs(query)
    try:
        days = int(asked.get('days', ['7'])[0])
    except ValueError:
        days = 7
    days = days if days in (7, 14, 30) else 7
    now = time.time() if now is None else now
    return summary(read(root, since=now - 2 * days * DAY), now, days, repo=asked.get('repo', [None])[0], default=default)
