"""What the gate's check runs would cost on hosted runners: the Gate page's cost card.

Each check in history.jsonl (gh-tools/gate_history.py) says how long it ran, how many attempts it took, and the host
that ran it, with that host's OS and CPU count (system.json's cores, else what heavy measured on the host). A run counts once even when several verdicts reuse
it (same log file). Each run is priced on the smallest GitHub-hosted runner with at least as many CPUs as the host,
capped at the largest size: GitHub bills each job by the minute, rounded up. Linux x64 for every run; macOS for runs
on a macOS host (standard 3 or 4 core under 5 CPUs, else the M2 Pro 5 core, GitHub's largest Apple Silicon runner).

Prices are list prices in US dollars per minute, read on PRICES_AS_OF from SOURCES. Free minutes are left out: a
public repository runs GitHub's standard runners free. A run whose host has no CPU count is priced at 2 CPUs and
counted in unknown_minutes.
"""
import math

PRICES_AS_OF = '2026-12-10'
SOURCES = {
    'github': 'https://docs.github.com/en/billing/reference/actions-runner-pricing',
}
# (CPUs, USD per minute, runner name), smallest first
GITHUB_LINUX = ((2, 0.006, 'ubuntu-latest, 2 vCPU'), (4, 0.012, 'Linux 4-core'), (8, 0.022, 'Linux 8-core'),
                (16, 0.042, 'Linux 16-core'), (32, 0.082, 'Linux 32-core'), (64, 0.162, 'Linux 64-core'),
                (96, 0.252, 'Linux 96-core'))
GITHUB_MACOS = ((4, 0.062, 'macos-latest, 3 or 4 core M1'), (5, 0.102, 'macOS 5-core M2 Pro (xlarge)'))
ASSUMED_CPUS = 2


def runner(table, cpus):
    """The smallest runner with at least cpus CPUs, else the largest."""
    for size in table:
        if size[0] >= cpus:
            return size
    return table[-1]


def runs(rows):
    """One item per check run: {check, seconds, attempts, cpus, os, known}, each log file once."""
    seen, out = set(), []
    for row in rows:
        for check, result in (row.get('checks') or {}).items():
            if not isinstance(result, dict) or not isinstance(result.get('seconds'), (int, float)):
                continue
            if not result.get('host'):
                continue        # not run on a Heavy host (no host, an error before placement)
            key = result.get('log') or (row.get('at'), check)
            if key in seen:
                continue
            seen.add(key)
            cpus = result.get('cpus')
            known = isinstance(cpus, int) and not isinstance(cpus, bool) and cpus > 0
            attempts = result.get('attempts') if isinstance(result.get('attempts'), int) else 1
            out.append({'check': check, 'seconds': float(result['seconds']), 'attempts': max(1, attempts),
                        'cpus': cpus if known else ASSUMED_CPUS, 'os': result.get('os') or 'linux', 'known': known})
    return out


def priced(item):
    """USD per provider for one run, and the runner names it was priced on."""
    seconds, attempts = item['seconds'], item['attempts']
    linux = runner(GITHUB_LINUX, item['cpus'])
    out = {'github_linux': attempts * math.ceil(seconds / 60) * linux[1]}
    names = {'github_linux': linux[2]}
    if item['os'] == 'darwin':
        mac = runner(GITHUB_MACOS, item['cpus'])
        out['github_macos'] = attempts * math.ceil(seconds / 60) * mac[1]
        names['github_macos'] = mac[2]
    return out, names


def cost(rows, days):
    """The cost card: minutes, CPUs and the cost per provider for the check runs in rows (a window of `days` days)."""
    items = runs(rows)
    totals = {'github_macos': 0.0, 'github_linux': 0.0}
    checks, sizes = {}, {}
    for item in items:
        prices, names = priced(item)
        minutes = item['attempts'] * item['seconds'] / 60
        check = checks.setdefault(item['check'], {'id': item['check'], 'runs': 0, 'minutes': 0.0, 'cpus': set(),
                                                  'github_macos': 0.0, 'github_linux': 0.0})
        check['runs'] += item['attempts']
        check['minutes'] += minutes
        check['cpus'].add(item['cpus'])
        size = sizes.setdefault((item['os'], item['cpus']), {'os': item['os'], 'cpus': item['cpus'], 'runs': 0,
                                                             'minutes': 0.0, 'runners': names})
        size['runs'] += item['attempts']
        size['minutes'] += minutes
        for provider, usd in prices.items():
            totals[provider] += usd
            check[provider] += usd
    minutes = sum(item['attempts'] * item['seconds'] / 60 for item in items)
    mac_minutes = sum(item['attempts'] * item['seconds'] / 60 for item in items if item['os'] == 'darwin')
    scale = 30.0 / days if days else 0.0
    providers = []
    if mac_minutes:
        providers.append({'id': 'github_macos', 'label': 'GitHub macOS', 'usd': round(totals['github_macos'], 2),
                          'month_usd': round(totals['github_macos'] * scale, 2), 'source': SOURCES['github'],
                          'note': 'Same macOS runs; bills each job by the minute, rounded up'})
    providers.append({'id': 'github_linux', 'label': 'GitHub Linux', 'usd': round(totals['github_linux'], 2),
                      'month_usd': round(totals['github_linux'] * scale, 2), 'source': SOURCES['github'],
                      'note': 'Linux x64 of the same CPU count; by the minute, rounded up'})
    return {
        'prices_as_of': PRICES_AS_OF, 'sources': SOURCES, 'runs': sum(item['attempts'] for item in items),
        'minutes': round(minutes, 1), 'mac_minutes': round(mac_minutes, 1),
        'cpu_minutes': round(sum(item['attempts'] * item['seconds'] / 60 * item['cpus'] for item in items), 1),
        'unknown_minutes': round(sum(item['attempts'] * item['seconds'] / 60 for item in items if not item['known']), 1),
        'providers': providers,
        'sizes': [dict(size, minutes=round(size['minutes'], 1))
                  for size in sorted(sizes.values(), key=lambda size: -size['minutes'])],
        'checks': [dict(check, minutes=round(check['minutes'], 1), cpus=sorted(check['cpus']),
                        **{p: round(check[p], 3) for p in totals})
                   for check in sorted(checks.values(), key=lambda check: -check['minutes'])],
    }
