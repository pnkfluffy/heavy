"""What a gate verdict means to the person or agent who pushed: an outcome code, and the failing output on the PR.

A commit status holds 140 characters and no log, and the logs stay on the gate's host. An agent that reads only
ci-cd/gate cannot tell its own failing test from a host that is asleep. Two answers:

- outcome(results) gives one code for the verdict, its first digit whose doing it is (1 the CI machines, 2 the
  change), its second when (0 before the check ran its command, 1 while it ran, 2 a note). pr_gate.py puts it at the end of the
  status description, after the label.
- comment_body(...) is one PR comment with the end of each failing check's log, which pr_gate.py keeps in step
  with the newest gate of the PR (one comment, edited, found by MARKER).

PR_GATE_COMMENTS=0 turns the comment off. Logs go to the PR as they are, less the gate account's home folder and
ANSI colours; a check that prints a secret puts it on the PR, as it would in any hosted CI log.
"""
import os
import re
from pathlib import Path

MARKER = '<!-- heavy-gate-report -->'
TAIL_LINES = 80
TAIL_CHARS = 6000
BODY_LIMIT = 60000      # GitHub refuses a comment over 65,536 characters

# code: (title, whose doing, what to do)
CODES = {
    'HV-101': ('setup failed before the check ran', 'CI', 'wait, or ask the owner of the CI machine'),
    'HV-102': ('no CI machine answered', 'CI', 'the CI machine is asleep, off or busy: wait; nothing to fix'),
    'HV-103': ('Heavy failed while the check ran', 'CI', 'retry later; nothing to fix in the change'),
    'HV-201': ('a check failed', 'change', 'fix the change: the failing output is on the PR'),
    'HV-211': ('a check ran past its time limit', 'change', 'look for a hang or a much slower test in the change'),
    'HV-221': ('passed on retry: a flaky check', 'change', 'nothing blocks the merge; the flaky test needs a fix'),
}

ANSI = re.compile(r'\x1b\[[0-9;?]*[A-Za-z]')


def code_of(row):
    """The code of one suite row, or None for a clean pass."""
    verdict, reason = row.get('verdict'), row.get('reason') or ''
    if verdict == 'pass':
        return 'HV-221' if row.get('failed_first') else None
    if verdict == 'fail':
        return 'HV-201'
    if verdict == 'timeout':
        return 'HV-211'
    if verdict == 'no_host':
        return 'HV-102'
    if verdict == 'error' and reason.startswith('setup'):
        return 'HV-101'
    return 'HV-103'     # error (Heavy's infrastructure exit) or a verdict this module does not know


def outcome(results):
    """The one code for a gate's suite results: the first by severity (a failure of the change first), or None."""
    codes = {code_of(row) for row in results.values()} - {None}
    for code in ('HV-201', 'HV-211', 'HV-103', 'HV-101', 'HV-102', 'HV-221'):
        if code in codes:
            return code
    return None


def with_code(code, detail, limit):
    """The status description with the code at its end, when it fits. The label stays first: readers of the posted
    statuses find a PR's by its `PR n:` start (pipeline/history_sync.py)."""
    if not code:
        return detail
    text = f'{detail} [{code}]'
    return text if len(text) <= limit else detail


def tail(log_path, home=None):
    """The end of a log: at most TAIL_LINES lines and TAIL_CHARS characters, the home folder shown as ~."""
    try:
        text = Path(log_path).read_text(errors='replace')
    except (OSError, TypeError):
        return None
    home = home if home is not None else os.path.expanduser('~')
    text = ANSI.sub('', text)
    if home and home != '/':
        text = text.replace(home, '~')
    lines = text.rstrip('\n').split('\n')[-TAIL_LINES:]
    out = '\n'.join(lines)
    if len(out) > TAIL_CHARS:
        out = '…' + out[-TAIL_CHARS:]
    return out


def fence(text):
    """A code fence longer than any run of backticks in the text."""
    longest = max((len(run) for run in re.findall(r'`+', text)), default=0)
    ticks = '`' * max(3, longest + 1)
    return f'{ticks}text\n{text}\n{ticks}'


def comment_body(label, sha, results, home=None):
    """The PR comment for a gate whose results hold a failure; None when every suite passed."""
    failing = {suite: row for suite, row in results.items() if row.get('verdict') != 'pass'}
    flaky = sorted(suite for suite, row in results.items() if row.get('verdict') == 'pass' and row.get('failed_first'))
    if not failing:
        return None
    code = outcome(results)
    title, whose, todo = CODES[code]
    parts = [MARKER, f'### Heavy gate: {code} {title}', '',
             f'`{sha[:12]}` · {label} · whose: **{whose}** · next: {todo}', '']
    for suite, row in sorted(failing.items()):
        suite_code = code_of(row)
        facts = [str(suite_code), str(row.get('verdict') or '?')]
        if row.get('exit') is not None:
            facts.append(f'exit {row["exit"]}')
        if row.get('host'):
            facts.append(f'on {row["host"]}')
        if row.get('seconds') is not None:
            facts.append(f'{row["seconds"]} s')
        if row.get('reason') and row.get('verdict') != 'fail':
            facts.append(row['reason'])
        parts += [f'<details open><summary><b>{suite}</b>: {" · ".join(facts)}</summary>', '']
        text = tail(row.get('log'), home)
        parts += [fence(text) if text else '_no log was written_', '', '</details>', '']
    if flaky:
        parts += [f'Passed on retry (flaky): {", ".join(flaky)}.', '']
    parts.append('_This comment follows the newest gate of the PR. Codes: HV-1xx the CI machines, HV-2xx the change._')
    body = '\n'.join(parts)
    if len(body) > BODY_LIMIT:
        body = body[:BODY_LIMIT] + '\n\n_cut: the logs were too long for one comment_'
    return body


def green_body(label, sha):
    return '\n'.join([MARKER, f'### Heavy gate: passed', '', f'`{sha[:12]}` · {label}: every selected check passed.'])
