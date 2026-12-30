"""Build bounded, redacted history records and merge them into append-only day files."""

from __future__ import annotations

import hashlib
import ipaddress
import json
import math
import re
import unicodedata
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, MutableMapping, Sequence
from datetime import datetime, timezone
from typing import Literal, Optional, Union, cast
from urllib.parse import unquote, unquote_plus

from . import object_map
from .history_scan import scan as scan, scan_file as scan_file, scan_value as scan_value
from .verdict import infra_patterns

Record = dict[str, object]
DateValue = Union[str, datetime]
RecordKind = Literal['landing', 'batch', 'deploy']
Counts = MutableMapping[str, int]
LogReference = Callable[[object], object]

SCHEMA = 2
TESTS_PER_RUN = 50
TEST_ID_CHARS = 200
TEXT_CHARS = 300
DAY_FILE_BYTES = 1024 * 1024
STATE_FILE_BYTES = 4 * 1024 * 1024

REDACTED = '[redacted]'
HOST = '[host]'
HOME_PATH = '[home]'
_SECRET_FIELDS = (r'authorization|auth|cookie|password|passwd|secret|token|api[_-]?key|'
                  + r'access[_-]key|private[_-]key|credential')
_KEY_SUFFIX = r'[_-]key|(?-i:(?<=[A-Za-z0-9])Key)'
SECRET_NAME = re.compile(_SECRET_FIELDS + r'|(?:^|[_.-])(?:session|passphrase)$|(?:' + _KEY_SUFFIX + r')$', re.I)
_CHAT_ID = re.compile(r'-100\d{7,}(?::\d+)?')
_CHAT_NAME = r'(?:[A-Za-z0-9_.-]*[_.-])?chat[_-]?id'
_NAME = (r'(?:[A-Za-z0-9_.-]*(?:' + _SECRET_FIELDS + r'|[_-]key)[A-Za-z0-9_.-]*|'
         + r'[A-Za-z0-9_.-]+(?-i:(?<=[A-Za-z0-9])Key)|(?:[A-Za-z0-9_.-]*[_.-])?(?:session|passphrase))')
_BRACKET_ASSIGNMENT = re.compile(r'''(?<![\w.-])([A-Za-z0-9_.-]+)['"]?[ \t]*[:=][ \t]*(?=[\[{(])''')
_CLOSER = {'[': ']', '{': '}', '(': ')'}
_LINE_END = re.compile(r'[\r\n]')
_STRUCTURE_TOKEN = re.compile(
    r'''"(?:[^"\\\r\n]|\\[^\r\n])*(?:"|\\?$)|'(?:[^'\\\r\n]|\\[^\r\n])*(?:'|\\?$)|[\[\]{}()]'''
)
_JSON_STRING = re.compile(r'"(?:\\[^\r\n]|[^"\\\r\n])*"')
_VALUE = r"""(?:"(?:\\[^\r\n]|[^"\\\r\n])*"|'(?:\\[^\r\n]|[^'\\\r\n])*'|[^\s"',;&\]}]+)"""
_OCTET = r'(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)'
_URL = re.compile(r"""(?i)(?<![a-z0-9])(https?://[^/\s<>'"\[\]?#]+)((?:\[redacted\]|[^\s<>'"\[\]])*)""")
_WEBHOOK_PATH = re.compile(r'(?i)/(?:hooks/|webhooks?(?:b2)?(?:/|$))')
_WEBHOOK_HOST = re.compile(r'(?:^|\.)(?:hooks|webhooks?)\.')
_RELATIVE_WEBHOOK = re.compile(r'''(?i)(?<![\w/.-])(/?(?:[\w.%-]+/)*(?:hooks|webhooks?)/)'''
                               + r'''(?!\[redacted\])[^\s"'<>[\]]+''')
_SIGNED_PARAMS = frozenset(('sig', 'signature', 'token', 'access_token', 'auth_token', 'oauth_token', 'id_token',
                            'x-amz-signature', 'x-amz-credential', 'x-amz-security-token', 'x-goog-signature',
                            'x-goog-credential', 'key', 'code', 'chatid', 'chat_id', 'chat-id'))
SECRETS = [
    (re.compile(r'-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?(?:-----END [A-Z ]*PRIVATE KEY-----|\Z)'), REDACTED),
    (re.compile(r'(?<![A-Za-z0-9])(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})'), REDACTED),
    (re.compile(r'(?<![A-Za-z0-9])AKIA[0-9A-Z]{16}(?![A-Za-z0-9])'), REDACTED),
    (re.compile(r'(?<![A-Za-z0-9])xox[abprs]-[A-Za-z0-9-]+'), REDACTED),
    (re.compile(r'(?<![A-Za-z0-9])sk-[A-Za-z0-9_-]{20,}'), REDACTED),
    (re.compile(r'(?<![A-Za-z0-9_-])eyJ[A-Za-z0-9_-]+\.eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+'), REDACTED),
    (re.compile(r'(?<!\d)\d{8,12}(?::|%3[Aa])[A-Za-z0-9_-]{35,}'), REDACTED),
    (re.compile(r'\b(?:access|public|link)-(?:sandbox|development|production)-[0-9a-f-]{8,}\b'), REDACTED),
    (re.compile(r'\bnpm_[A-Za-z0-9]{36,}\b'), REDACTED),
    (_CHAT_ID, REDACTED),
    (re.compile(r'''(?i)(?<![\w.-])(''' + _CHAT_NAME + r'''['"]?[ \t]*[:=][ \t]*)['"]?-?[0-9]+['"]?'''), r'\1' + REDACTED),
    (re.compile(r'(?i)\b([a-z][a-z0-9+.-]*://)[^/\s:@]+:[^/\s@]+@'), r'\1' + REDACTED + '@'),
    (re.compile(r"""(?i)((?<![a-z0-9])curl\b[^\r\n]*?(?:[ \t]-u[ \t]*|[ \t]--user[ =]+))(?!\[redacted\])"""
                + _VALUE), r'\1' + REDACTED),
    (re.compile(r'(?im)(\b(?:set-)?cookie[ \t]*:[ \t]*)(?!\[redacted\])[^\r\n]+'), r'\1' + REDACTED),
    (re.compile(r'(?i)((?<![a-z0-9])machine\s+\S+[^\r\n]*?\bpassword[ \t]+)(?!\[redacted\])' + _VALUE), r'\1' + REDACTED),
    (re.compile(r'''(?i)(?<![\w.-])(''' + _NAME + r'''['"]?[ \t]*[:=][ \t]*)'''
                + r'(?![\[{(])(?:(?:bearer|basic)[ \t]+)?' + _VALUE), r'\1' + REDACTED),
    (re.compile(r'''(?i)(?<![\w.-])(key['"]?[ \t]*[:=][ \t]*)['"]?[A-Za-z0-9_-]{32,}'''), r'\1' + REDACTED),
    (re.compile(r'(?i)(?<![a-z0-9-])(--' + _NAME + r'[ \t]+)(?!\[redacted\])' + _VALUE), r'\1' + REDACTED),
    (re.compile(r'(?i)((?<![a-z0-9])(?:bearer|basic)\s+)(?!\[redacted\])' + _VALUE), r'\1' + REDACTED),
    (re.compile(r'(?<![A-Za-z0-9_])([A-Z][A-Z0-9_]+)=(?!\[redacted\])("[^"]*"|\'[^\']*\'|[^\s"]*)'),
     r'\1=' + REDACTED),
]
HOMES = [
    (re.compile(r"""/(?:Users|(?:var/)?home)/[^/\s"':<>()\[\]{},;]+"""), HOME_PATH),
    (re.compile(r'(?<![A-Za-z0-9_.~-])/root(?![A-Za-z0-9_.-])'), HOME_PATH),
]
HOSTS = [
    ('ipv4', re.compile(r'(?<![\d.])(?:' + _OCTET + r'\.){3}' + _OCTET + r'(?!\d|\.\d)'), HOST),
    ('user-at-host', re.compile(r'(?<![A-Za-z0-9_.%+-])[A-Za-z_][A-Za-z0-9_.-]*@(?!v\d)[A-Za-z][A-Za-z0-9-]*'
                                + r'(?:\.[A-Za-z0-9-]+)*'), HOST),
    ('private-host-name', re.compile(r'(?<![A-Za-z0-9_.-])[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.(?:ts\.net|local|lan|internal)'
                                     + r'(?![A-Za-z0-9_.-])'), HOST),
]
IPV6_CANDIDATE = re.compile(r'(?<![A-Za-z0-9_:.])[0-9A-Fa-f:]{2,39}(?![A-Za-z0-9_:])')


def _ipv6(text: str) -> bool:
    """True for a full or compressed IPv6 address with at least two groups (not a time, a key or a bare `::`)."""
    groups = text.split(':')
    if len(groups) < 3 or sum(map(bool, groups)) < 2 or ('::' not in text and len(groups) != 8):
        return False
    try:
        ipaddress.IPv6Address(text)
    except ValueError:
        return False
    return True


def _redact_url(match: re.Match[str]) -> str:
    origin, rest = match[1], match[2]
    host = origin.rsplit('@', 1)[-1].split('://', 1)[-1].split(':', 1)[0].lower()
    path, separator, query = rest.partition('?')
    if _WEBHOOK_PATH.search(unquote(path)) or _WEBHOOK_HOST.search(host):
        return origin + ('/' + REDACTED if rest else '')
    if separator and any(unquote_plus(param.partition('=')[0]).lower() in _SIGNED_PARAMS
                         for param in re.split(r'&(?:amp;)?', query.partition('#')[0])):
        return origin + path + '?' + REDACTED
    return match.group(0)


def _structure_end(text: str, start: int) -> int:
    newline = _LINE_END.search(text, start)
    line_end = newline.start() if newline else len(text)
    pending: list[str] = []
    for token in _STRUCTURE_TOKEN.finditer(text, start, line_end):
        char = token[0]
        if char in _CLOSER:
            pending.append(_CLOSER[char])
        elif char in ']})':
            if char != pending.pop():
                break
            if not pending:
                return token.end()
    return line_end


def _redact_structures(text: str) -> str:
    output: list[str] = []
    end = 0
    for match in _BRACKET_ASSIGNMENT.finditer(text):
        start = match.end()
        if match.start() < end or not SECRET_NAME.search(match[1]) or text.startswith(REDACTED, start):
            continue
        output.extend((text[end:start], REDACTED))
        end = _structure_end(text, start)
    return ''.join(output) + text[end:] if output else text


def _redact_embedded_string(match: re.Match[str], roots: Iterable[str]) -> str:
    literal = match[0]
    if '\\"' not in literal:
        return literal
    try:
        decoded = cast(str, json.loads(literal))
    except ValueError:
        return literal
    clean = _redact_text(decoded, roots)
    return json.dumps(clean, ensure_ascii=False) if clean != decoded else literal


def _redact_text(text: str, roots: Iterable[str]) -> str:
    if '\\"' in text:
        text = _JSON_STRING.sub(lambda match: _redact_embedded_string(match, roots), text)
    text = _redact_structures(text)
    for root in roots:
        text = re.sub(re.escape(root) + r'(?:/|(?![A-Za-z0-9_.-]))', lambda m: '' if m.group(0).endswith('/') else '.',
                      text)
    text = _RELATIVE_WEBHOOK.sub(r'\1' + REDACTED, _URL.sub(_redact_url, text))
    for pattern, replacement in (*SECRETS, *HOMES, *((pattern, replacement) for _, pattern, replacement in HOSTS)):
        text = pattern.sub(replacement, text)
    return IPV6_CANDIDATE.sub(lambda m: HOST if _ipv6(m.group(0)) else m.group(0), text)


def redact(value: object, roots: Iterable[str] = ()) -> object:
    """Scrub a JSON value. Replace the whole value of each secret field. Render checkout paths relative."""
    return _redact(value, _roots(roots))


def _roots(roots: Iterable[str]) -> list[str]:
    return sorted({path for root in roots if root and (path := root.rstrip('/'))}, key=len, reverse=True)


def _redact(value: object, roots: Sequence[str]) -> object:
    if isinstance(value, str):
        return _redact_text(value, roots)
    if isinstance(value, list):
        return [_redact(item, roots) for item in cast(list[object], value)]
    if isinstance(value, dict):
        return {
            _redact_text(key, roots) if isinstance(key, str) else key:
            REDACTED if isinstance(key, str) and (SECRET_NAME.search(key) or re.fullmatch(_CHAT_NAME, key, re.I))
            else _redact(item, roots)
            for key, item in cast(dict[object, object], value).items()
        }
    if isinstance(value, (int, float)) and _CHAT_ID.search(str(value)):
        return REDACTED
    return value


_TEXT_TYPE: dict[type, str] = {dict: 'object', list: 'array', tuple: 'array', bool: 'boolean',
              int: 'number', float: 'number', type(None): 'null'}
_TEXT_NEWLINE = re.compile(r'[\r\n\N{NEXT LINE}\N{LINE SEPARATOR}\N{PARAGRAPH SEPARATOR}]')


def text(value: object, roots: Iterable[str] = ()) -> str:
    if type(value) is not str:
        return 'string' if isinstance(value, str) else _TEXT_TYPE.get(type(value), 'object')
    line = _TEXT_NEWLINE.split(value, maxsplit=1)[0]
    line = ''.join(char for char in line if unicodedata.category(char) not in ('Cc', 'Cf', 'Cs'))
    bounded = line[:TEXT_CHARS]
    if len(line) > TEXT_CHARS and not line[TEXT_CHARS].isspace() and ' ' in bounded:
        # A credential split at the cap may lose the suffix that identifies it.
        bounded = bounded.rsplit(' ', 1)[0]
    clean = cast(str, redact(bounded, roots))
    if len(clean) > TEXT_CHARS and (mark := clean.rfind('[', 0, TEXT_CHARS)) >= 0:
        if TEXT_CHARS - mark < len(REDACTED) and clean.startswith(REDACTED, mark):
            return clean[:mark]
    return clean[:TEXT_CHARS]


_TEST_SHAPE = re.compile(r'[A-Za-z0-9_./:@#\[\](),-]+(?: [A-Za-z0-9_./:@#\[\](),-]+)*')
_TEST_SCOPED_LINE = re.compile(r'[A-Za-z0-9_-]+\([A-Za-z0-9_,-]+\):[0-9]+')
_TEST_DIGEST = re.compile(r'sha256:[0-9a-f]{64}')


def valid_test_id(value: object) -> bool:
    if not isinstance(value, str) or len(value) > TEST_ID_CHARS or not _TEST_SHAPE.fullmatch(value):
        return False
    name = value.removeprefix('node:')
    if value.startswith('sha256:'):
        return _TEST_DIGEST.fullmatch(value) is not None
    if '://' in name or not re.match(r'\(?[A-Za-z0-9_./]', name):
        return False
    head, space, _ = name.partition(' ')
    qualified = any(separator in head for separator in ('/', '.', '::')) or _TEST_SCOPED_LINE.fullmatch(head)
    return not space or bool(qualified and re.search(r'(?<!:):(?!:) ', name) is None)


def test_id(value: object, roots: Iterable[str] = (), counts: Counts | None = None) -> str | None:
    if type(value) is not str:
        if counts is not None:
            counts['wrong type'] += 1
        return None
    if valid_test_id(value) and redact(value, roots) == value:
        return value
    if counts is not None:
        counts['test names hashed'] += 1
    return 'sha256:' + hashlib.sha256(value.removeprefix('node:').encode('utf-8', errors='surrogatepass')).hexdigest()


def test_ids(values: object, roots: Iterable[str], counts: Counts | None, limit: int | None = None) -> list[str]:
    items = cast(list[object], values) if isinstance(values, list) else []
    return sorted({name for value in items if (name := test_id(value, roots, counts)) is not None})[:limit]


def number(value: object) -> int | float | None:
    return value if type(value) is int or (type(value) is float and math.isfinite(value)) else None


def integer(value: object) -> int | None:
    return value if type(value) is int else None


def host_class(value: object) -> str | None:
    return cast(str, value) if value in ('linux', 'darwin', 'macos', 'windows') else None


def parse(text: str) -> datetime:
    """Read ISO text with a trailing Z on Python 3.9."""
    return datetime.fromisoformat(text[:-1] + '+00:00' if text.endswith('Z') else text)


def iso(value: DateValue) -> str:
    """Format as UTC `YYYY-MM-DDTHH:MM:SSZ`."""
    moment = parse(value) if isinstance(value, str) else value
    return moment.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


MERGE_PR = re.compile(r'^Merge pull request #(\d+)')
SQUASH_PR = re.compile(r'\s*\(#(\d+)\)$')


def pr_and_title(subject: str, body: str = '') -> tuple[int | None, str]:
    if merge := MERGE_PR.match(subject):
        first = next((line.strip() for line in body.splitlines() if line.strip()), subject)
        return int(merge.group(1)), first
    if squash := SQUASH_PR.search(subject):
        return int(squash[1]), subject[:squash.start()]
    return None, subject


def record(kind: RecordKind, project: str, key: str, at: DateValue, source: str, **fields: object) -> Record:
    return {'schema': SCHEMA, 'kind': kind, 'id': '%s:%s:%s' % (kind, project, key), 'project': project,
            'at': iso(at), 'source': source, **fields}


def landing(project: str, commit: str, at: DateValue, pr: int | None, title: str, gate: Record | None = None,
            batch: Record | None = None, roots: Iterable[str] = (), *, merged_at: DateValue | None = None) -> Record:
    return record('landing', text(project, roots), commit, at, 'git', pr=pr, title=text(title, roots),
                  commit=commit, merged_at=iso(merged_at or at), gate=gate, batch=batch)


def _batch_context(stored: Record, roots: Iterable[str], counts: Counts | None) -> Record:
    recovery = cast(Record, stored.get('recovery') or {})
    culprits = cast(Sequence[Record], recovery.get('culprits') or ())
    fields: Record = {'verdict': text(stored['verdict'], roots), 'culprit': text(culprits[0]['sha'], roots) if culprits else None,
              'revert_pr': integer(cast(Record, recovery.get('revert') or {}).get('pr')),
              'flaky': test_ids(stored.get('flaky'), roots, counts)}
    if 'mode' in stored:
        fields['mode'] = text(stored['mode'], roots)
    if started := cast(Optional[DateValue], stored.get('startedAt')):
        fields['started_at'] = iso(started)
    return fields


def batch_summary(stored: Record, merged_at: str, roots: Iterable[str] = (), counts: Counts | None = None) -> Record:
    seconds = (parse(cast(str, stored['completedAt'])) - parse(merged_at)).total_seconds()
    return {'id': text(stored['id'], roots), 'seconds_from_merge': int(seconds), **_batch_context(stored, roots, counts)}


def infra_codes() -> frozenset[str]:
    return frozenset(code for code, _ in infra_patterns()) | {'unclassified'}


def reason_codes() -> frozenset[str]:
    return infra_codes() | {'no-host', 'tree-copy'}


def run_facts(source: Record, roots: Iterable[str], counts: Counts | None) -> Record:
    parsers = (('exit', 'exit', integer), ('seconds', 'seconds', number), ('run_seconds', 'run_s', number),
               ('host_class', 'host_class', host_class), ('attempts', 'attempts', integer))
    facts: Record = {key: value for key, field, parse_field in parsers
                     if (value := parse_field(source.get(field))) is not None}
    if isinstance(tests := source.get('tests'), list):
        facts['tests'] = test_ids(cast(list[object], tests), roots, counts, TESTS_PER_RUN)
    if isinstance(reason := source.get('reason_code'), str) and reason in reason_codes():
        facts['reason'] = reason
    return facts


def batch(project: str, stored: Record, log_ref: LogReference, roots: Iterable[str] = (), counts: Counts | None = None) -> Record:
    runs: list[Record] = []
    for row in cast(Iterable[Record], stored.get('rows', ())):
        result = row['result']
        run: Record = {'spec': text(row['spec'], roots), 'result': text(result, roots), **run_facts(row, roots, counts)}
        if result in ('failed', 'infra', 'flaky'):
            failure = row.get('failure_class')
            run['failure_class'] = (failure if failure in ('red', 'infra', 'timeout', 'budget')
                                    else 'infra' if result == 'infra' else 'red')
            paths = cast(Sequence[object], row.get('logs') or ())
            log_paths = reversed(paths[:1] if result == 'flaky' else paths)
            if ref := next(filter(None, map(log_ref, log_paths)), None):
                run['log_ref'] = ref
        runs.append(run)
    infra = stored.get('infraClasses')
    codes = infra_codes()
    classes = ({'infraClasses': sorted({code for code in cast(list[object], infra) if isinstance(code, str) and code in codes})}
               if isinstance(infra, list) else {})
    landed = stored['landings']
    landings = [text(sha, roots) for sha in cast(list[object], landed)] if isinstance(landed, list) else integer(landed)
    completed = cast(DateValue, stored['completedAt'])
    return record('batch', text(project, roots), text(stored['id'], roots), completed, 'merge-batch',
                  tip=text(stored['tip'], roots), base=text(stored['base'], roots), landings=landings,
                  completed_at=iso(completed), runs=runs, **_batch_context(stored, roots, counts), **classes)


def gate(posted: Record, suites: Mapping[str, Record], log_ref: LogReference,
         roots: Iterable[str] = (), counts: Counts | None = None) -> Record:
    key = posted.get('key')
    keys = key.partition(' selection:')[0].split() if isinstance(key, str) else []
    # A suite key ends in '#' and the digest of its command (gh-tools/pr_gate.py suite_key); the newest run counts.
    by_trees = {name.partition('#')[0]: result
                for name, result in sorted(suites.items(), key=lambda item: number(item[1].get('epoch')) or 0)}
    rows: list[Record] = []
    for token in keys:
        if (result := suites.get(token) or by_trees.get(token)) is None:
            continue
        verdict = text(result.get('verdict'), roots)
        row: Record = {'suite': text(token.split(':', 1)[0], roots), 'verdict': verdict,
               'seconds': None, 'attempts': integer(result.get('attempts')), **run_facts(result, roots, counts)}
        if verdict != 'pass' or result.get('failed_first'):
            if verdict == 'pass':
                row['failure_class'] = 'red'
                source = cast(Sequence[object], result['failed_first'])[-1]
            else:
                row['failure_class'] = ('budget' if 'time_limit' in result or verdict == 'budget'
                                        else {'fail': 'red', 'timeout': 'timeout'}.get(verdict, 'infra'))
                source = result.get('log')
            if (ref := log_ref(source)) is not None:
                row['log_ref'] = ref
        rows.append(row)
    seconds = max((elapsed for row in rows if (elapsed := number(row['seconds'])) is not None), default=None)
    return {'verdict': text(posted.get('state'), roots), 'seconds': seconds, 'suites': rows}


_DEPLOY_STAMP = re.compile(r'^(\d{4}-\d\d-\d\d)(?:(T\d\d:\d\d:\d\d[+-]\d\d:?\d\d)(?!\d)|'
                           + r'( \d\d:\d\d:\d\d) ([A-Z]{1,5})\b)')
_RELEASE = r'[0-9a-f]{7,40}'
_RELEASE_ACTION = re.compile(r'^(deploy|rollback)(?: release)?(?: (' + _RELEASE + r'))?(?=\s|$)')
_PREVIOUS = re.compile(r'\s+\(previous: (?:releases/)?(' + _RELEASE + r'|none)\)')
_WINDOW = re.compile(r'^(?:[\w-]+(?: \d+)?: )?router window ([A-Za-z0-9][A-Za-z0-9_.-]{0,79})(?=[:\s]|$)')
_PHASE = re.compile(r'^(?:(?:[\w.-]+) )?(START|END|live)(?=[:\s]|$)')
_OUTCOME = re.compile(r'^(?:result[=: ]+)?(success|failure|failed|aborted|passed|skipped)(?=[:;,\s]|$)', re.I)


def deploy_time(line: str, local_zones: Collection[str] = ()) -> datetime | None:
    """Read the log prefix as UTC. Accept offsets and named zones in UTC, GMT, Z, or `local_zones`."""
    if not (stamp := _DEPLOY_STAMP.match(line)):
        return None
    if offset := stamp[2]:
        return datetime.strptime(stamp[1] + offset, '%Y-%m-%dT%H:%M:%S%z').astimezone(timezone.utc)
    naive = datetime.strptime(stamp[1] + stamp[3], '%Y-%m-%d %H:%M:%S')
    if stamp[4] in ('UTC', 'GMT', 'Z'):
        return naive.replace(tzinfo=timezone.utc)
    return naive.astimezone(timezone.utc) if stamp[4] in local_zones else None


def deploy(line: str, at: DateValue, roots: Iterable[str] = ()) -> Record:
    body = line[cast(re.Match[str], _DEPLOY_STAMP.match(line)).end():].lstrip()
    fields: Record = {'event': 'note'}
    if action := _RELEASE_ACTION.match(body):
        fields['event'] = action[1]
        if release := action[2]:
            fields['release'] = release
            if previous := _PREVIOUS.match(body, action.end()):
                fields.update(previous_release=None if previous[1] == 'none' else previous[1], result='applied')
    elif window := _WINDOW.match(body):
        named = window[1] not in ('START', 'END', 'live')
        rest = body[window.end():].lstrip() if named else body[window.start(1):]
        phase = _PHASE.match(rest)
        fields['event'] = 'window-' + phase[1].lower() if phase else 'window'
        if named:
            fields['window'] = text(window[1], roots)
        if phase and (outcome := _OUTCOME.match(rest[phase.end():].lstrip(': '))):
            fields['result'] = outcome[1].lower()
    return record('deploy', 'deploys', hashlib.sha256(line.encode('utf-8')).hexdigest()[:16], at, 'deploy-log', **fields)


def canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)


def day_path(item: Record) -> str:
    project = cast(str, item['project'])
    if not project or project in ('.', '..') or '/' in project or '\\' in project:
        raise ValueError('invalid history project')
    return 'history/%s/%s.jsonl' % (project, cast(str, item['at'])[:10])


def _prefer_known(saved: Record, current: Record) -> Record:
    return {**saved, **{key: value for key, value in current.items() if value is not None or key not in saved}}


def _keep_rows(saved: Sequence[Record], current: Sequence[Record], key: str) -> list[Record]:
    by_name = {row[key]: row for row in saved}
    rows: list[Record] = []
    for row in current:
        previous = by_name.pop(row[key], {})
        latest = _prefer_known(previous, row)
        if previous.get('tests') and 'tests' in row:
            tests = (*cast(Iterable[object], row['tests'] or ()), *cast(Iterable[object], previous['tests']))
            latest['tests'] = list(dict.fromkeys(tests))[:TESTS_PER_RUN]
        rows.append(latest)
    return rows + list(by_name.values())


def _keep_details(saved: Record, current: Record) -> Record:
    merged = _prefer_known(saved, current)
    if 'runs' in saved and 'runs' in current:
        merged['runs'] = _keep_rows(cast(Sequence[Record], saved['runs']), cast(Sequence[Record], current['runs']), 'spec')
    old_gate, gate = (cast(Optional[Record], item.get('gate')) for item in (saved, current))
    if old_gate:
        merged['gate'] = old_gate
        if gate:
            suites = _keep_rows(cast(Sequence[Record], old_gate['suites']), cast(Sequence[Record], gate['suites']), 'suite')
            merged['gate'] = dict(_prefer_known(old_gate, gate), suites=suites)
    if old_batch := cast(Optional[Record], saved.get('batch')):
        batch = cast(Optional[Record], current.get('batch'))
        merged['batch'] = _prefer_known(old_batch, batch) if batch and old_batch['id'] == batch['id'] else batch or old_batch
    return merged


def valid_text(value: object, cap: int = TEXT_CHARS) -> bool:
    return (isinstance(value, str) and len(value) <= cap and not _TEXT_NEWLINE.search(value)
            and all(unicodedata.category(char) not in ('Cc', 'Cf', 'Cs') for char in value))


Validator = Callable[[object], bool]


def scalar(value: object) -> bool:
    return value is None or number(value) is not None or valid_text(value)


def sequence_of(test: Validator) -> Validator:
    return lambda value: isinstance(value, list) and all(map(test, cast(list[object], value)))


def fields(keys: str, **rules: Validator) -> dict[str, Validator]:
    return dict.fromkeys(keys.split(), scalar) | rules


def record_accepts(value: object, shape: Mapping[str, Validator], required: tuple[str, ...] = ()) -> bool:
    if not isinstance(value, dict) or not (row := cast(Record, value)).keys() <= shape.keys():
        return False
    return all(field in row for field in required) and all(shape[key](item) for key, item in row.items())


_LOG_REF: dict[str, Validator] = {
    'file': lambda value: isinstance(value, str) and '/' not in value and valid_text(value),
    'sha256': lambda value: isinstance(value, str) and re.fullmatch(r'[0-9a-f]{64}', value) is not None,
}
_TEST_IDS = sequence_of(valid_test_id)


def run_list(name: str, result: str) -> Validator:
    def validate(value: object) -> bool:
        shape = fields(name + ' ' + result + ' failure_class exit seconds run_seconds attempts host_class',
                       tests=_TEST_IDS, reason=reason_codes().__contains__,
                       log_ref=lambda ref: record_accepts(ref, _LOG_REF, ('file', 'sha256')))
        return sequence_of(lambda row: record_accepts(row, shape))(value)
    return validate


def infra_list(value: object) -> bool:
    return (isinstance(value, list) and all(map(valid_text, cast(list[object], value)))
            and set(cast(list[object], value)) <= infra_codes())


_BATCH = 'verdict mode started_at culprit revert_pr'
_GATE = fields('verdict seconds', suites=run_list('suite', 'verdict'))
_SUMMARY = fields(_BATCH + ' id seconds_from_merge', flaky=_TEST_IDS)
_COMMON = 'schema kind project at source '


def archive_fields(keys: str, **rules: Validator) -> Mapping[str, Validator]:
    return fields(_COMMON + keys, id=lambda value: valid_text(value, 2 * TEXT_CHARS + len('landing::')), **rules)


_RECORD_RULES = {
    'batch': archive_fields(_BATCH + ' tip base completed_at', flaky=_TEST_IDS,
                            runs=run_list('spec', 'result'), infraClasses=infra_list,
                            landings=lambda value: scalar(value) or sequence_of(valid_text)(value)),
    'landing': archive_fields('commit merged_at pr title',
                             gate=lambda value: value is None or record_accepts(value, _GATE, ('suites',)),
                             batch=lambda value: value is None or record_accepts(value, _SUMMARY)),
    'deploy': archive_fields('event release previous_release window result'),
}


def safe_record_fields(item: Record) -> bool:
    kind = cast(str, item['kind'])
    return record_accepts(item, _RECORD_RULES[kind], ('id', 'runs') if kind == 'batch' else ('id',))


def day_records(contents: str) -> Iterator[Record]:
    for line in filter(None, contents.split('\n')):
        item = object_map(cast(object, json.loads(line)))
        if (item.get('schema') != SCHEMA or not isinstance(item.get('id'), str)
                or type(kind := item.get('kind')) is not str or kind not in _RECORD_RULES):
            raise ValueError('unsupported history record schema')
        yield item


def merge_day(existing: str, records: Iterable[Record], cap: int = DAY_FILE_BYTES) -> tuple[str, int]:
    """Append changed records. The last line per ID keeps details that the current source lacks."""
    last: dict[object, tuple[Record, str]] = {}
    for item in day_records(existing):
        line = canonical(item)
        saved, _ = last.get(record_id := item['id'], ({}, ''))
        last[record_id] = _keep_details(saved, item), line
    text = existing if not existing or existing.endswith('\n') else existing + '\n'
    size, skipped = len(text.encode('utf-8')), 0
    for item in sorted(records, key=lambda r: (cast(str, r['at']), cast(str, r['id']))):
        record_id = item['id']
        saved, last_line = last.get(record_id, ({}, ''))
        merged = _keep_details(saved, item)
        line = canonical(merged)
        if line == last_line:
            continue
        length = len(line.encode('utf-8')) + 1
        if size + length > cap:
            skipped += 1
            continue
        text += line + '\n'
        size += length
        last[record_id] = merged, line
    return text, skipped
