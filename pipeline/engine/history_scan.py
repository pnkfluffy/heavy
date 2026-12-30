"""Canary patterns for exported history. Keep these independent of the scrubber."""

from __future__ import annotations

import ipaddress
import json
import re
from collections.abc import Iterator
from typing import cast
from urllib.parse import unquote

Hit = tuple[str, None]

_MARK = '[redacted]'
_FIELDS = ('authorization', 'auth', 'cookie', 'password', 'passwd', 'secret', 'token', 'api_key', 'api-key', 'apikey',
           'access_key', 'access-key', 'private_key', 'private-key', 'credential')
_PATTERNS = {
    'github-token': r'\b(?:gh[pousr]_[A-Z0-9]{16,}|github_pat_[A-Z0-9_]{16,})',
    'access-key-id': r'\bAKIA[A-Z0-9]{16}\b',
    'chat-token': r'\bxox[abprs]-[A-Z0-9-]{6,}',
    'api-key': r'\bsk-[A-Z0-9_-]{16,}',
    'plaid-token': r'(?:access|public|link)-(?:sandbox|development|production)-[0-9a-f-]{8,}',
    'npm-token': r'npm_[A-Z0-9]{32,}',
    'jwt': r'eyJ[A-Z0-9_-]{3,}\.eyJ[A-Z0-9_-]+\.[A-Z0-9_-]+',
    'pem-private-key': r'-----BEGIN[ A-Z]+PRIVATE KEY-----',
    'bot-token': r'[0-9]{8,12}(?::|%3a)[A-Z0-9_-]{33,}',
    'chat-id': r'-100[0-9]{7,}',
    'webhook-path': r'''(?<![\w/.-])/?(?:[\w.%-]+/)*(?:hooks|webhooks?)/(?!\[redacted\])[^\s"'<>[\]]''',
    'home-path': r"""(?:/(?:Users|home)/[^/"'\s]+|(?<![\w.~-])/root(?:/|\b))""",
    'url-credentials': r'://[^/:@\s]+:[^/@\s]+@',
    'ipv4': r'(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?![\d.])',
    'user-at-host': r'\b[A-Z_][A-Z0-9_.-]*@(?!v\d)[A-Z][A-Z0-9.-]*',
    'private-host-name': r'\b[A-Z0-9-]+(?:\.[A-Z0-9-]+)*\.(?:ts\.net|local|lan|internal)\b',
}
_TEXT_PATTERNS = {name: re.compile(rule, re.I) for name, rule in _PATTERNS.items()}
_VALUE = r"""(\[redacted\]|"[^"\r\n]+"|'[^'\r\n]+'|[^\s"',;\]}>]+)"""
_ASSIGNMENT = re.compile(r"""(?i)([a-z0-9_.-]+)["']?\s*[:=][ \t]*""" + _VALUE)
_STRUCTURES = re.compile(r'''(?i)\b([a-z0-9_.-]+)["']?[ \t]*[:=][ \t]*(?!\[redacted\])(?=[\[{(])''')
_ESCAPED_QUOTE = re.compile(r'''\\(["'\\\\])''')
_VALUE_PATTERNS = {
    'bearer': re.compile(r'(?i)(?:^|[^a-z0-9])bearer\s+' + _VALUE),
    'basic': re.compile(r'(?i)(?:^|[^a-z0-9])basic\s+' + _VALUE),
    'curl-auth': re.compile(r'(?i)(?:^|[^a-z0-9])curl[^\r\n]*?\s(?:-u[ \t]*|--user[\s=]+)' + _VALUE),
    'netrc-auth': re.compile(r'(?i)(?:^|[^a-z0-9])machine[^\r\n]*?\s+password\s+' + _VALUE),
}
_SECRET_FLAG = re.compile(r'(?i)(?:^|[^a-z0-9-])--([a-z0-9_-]+)[ \t]+' + _VALUE)
_IPV6 = re.compile(r'(?<![\w.:])[a-f0-9]*:[a-f0-9:]+(?![\w:])', re.I)
_URL = re.compile(r"""https?://[^<>"'\s]+""", re.I)
_SIGNED = re.compile(r'[?&](?:amp;)?(?:sig(?:nature)?|(?:(?:access|auth|oauth|id)_)?token|'
                     + r'x-amz-(?:signature|credential|security-token)|x-goog-(?:signature|credential)|key|code|chatid|chat_id|chat-id)=([^&#]+)',
                     re.I)
_WEBHOOK = re.compile(r'(?i)(?:/(?:hooks/|webhooks?(?:b2)?(?:[/?]|$))|'
                      + r'//(?:[^/@\s]+@)?(?:[a-z0-9-]+\.)*(?:hooks|webhooks?)\.[a-z0-9.-]+(?::\d+)?/[^\s]+)')


def _secret_key(key: str) -> bool:
    lower = key.lower()
    camel_key = len(key) > 3 and key.endswith('Key') and key[-4].isalnum()
    return (re.split(r'[_.-]', lower)[-1] in ('session', 'passphrase') or lower.endswith(('_key', '-key')) or camel_key
            or any(part in lower for part in _FIELDS))


def _chat_key(key: str) -> bool:
    return re.search(r'(?:^|[_.-])chat[_-]?id$', key, re.I) is not None


def _has_ipv6(text: str) -> Iterator[Hit]:
    for match in _IPV6.finditer(text):
        try:
            addr = ipaddress.IPv6Address(match.group())
        except ipaddress.AddressValueError:
            continue
        if int(addr) and sum(map(bool, match.group().split(':'))) >= 2:
            yield ('ipv6', None)


def _scan_urls(text: str) -> Iterator[Hit]:
    for match in _URL.finditer(text):
        url = unquote(match.group())
        if any(value.rstrip(').,') != _MARK for value in cast(list[str], _SIGNED.findall(url))):
            yield ('signed-url', None)
        if _WEBHOOK.search(url) and not url.rstrip(').,').endswith('/' + _MARK):
            yield ('webhook', None)


def scan(text: str) -> list[Hit]:
    """Return (class, None) for each match. Matched text stays out of results and diagnostics."""
    found: list[Hit] = []
    for name, pattern in _TEXT_PATTERNS.items():
        for match in pattern.finditer(text):
            if name != 'ipv4' or all(int(part) < 256 for part in match.group().split('.')):
                found.append((name, None))
    for name, pattern in _VALUE_PATTERNS.items():
        found.extend((name, None) for value in cast(list[str], pattern.findall(text)) if value.strip('"\'') != _MARK)
    found.extend(('secret-structure', None) for match in _STRUCTURES.finditer(text) if _secret_key(match[1]))
    for key, value in cast(list[tuple[str, str]], _ASSIGNMENT.findall(text) + _SECRET_FLAG.findall(text)):
        scalar = value.strip('"\'')
        opaque_key = key.lower() == 'key' and re.match(r'[A-Za-z0-9_-]{32,}', scalar)
        if _chat_key(key) and re.fullmatch(r'-?[0-9]+', scalar):
            found.append(('chat-id', None))
        if (_secret_key(key) or opaque_key) and scalar != _MARK:
            found.append(('secret-assignment', None))
    return found + list(_has_ipv6(text)) + list(_scan_urls(text))


def scan_value(value: object) -> list[Hit]:
    if isinstance(value, str):
        return scan(value)
    if isinstance(value, list):
        return [hit for item in cast(list[object], value) for hit in scan_value(item)]
    if isinstance(value, dict):
        found: list[Hit] = []
        for key, item in cast(dict[str, object], value).items():
            found.extend(scan(key))
            if _secret_key(key) and item != _MARK:
                found.append(('secret-key', None))
            if _chat_key(key) and item != _MARK:
                found.append(('chat-id', None))
            found.extend(scan_value(item))
        return found
    if isinstance(value, (int, float)):
        return [('chat-id', None)] if _TEXT_PATTERNS['chat-id'].search(str(value)) else []
    return []


def scan_file(text: str) -> list[Hit]:
    """Scan JSON, JSON Lines or text. Handle structured values even in a mixed text file."""
    try:
        return scan_value(cast(object, json.loads(text)))
    except ValueError:
        found: list[Hit] = []
    for line in text.split('\n'):
        try:
            value = cast(object, json.loads(line))
        except ValueError:
            found.extend(scan(line))
            if (unescaped := _ESCAPED_QUOTE.sub(r'\1', line)) != line:
                found.extend(scan(unescaped))
        else:
            found.extend(scan_value(value))
    return found
