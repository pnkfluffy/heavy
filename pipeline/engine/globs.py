"""Project path globs: `*` matches inside a part, `**` across parts, `?` one character, and `{a,b}` either form.
A trailing `/` matches a folder and its contents. `split_rule` separates a JSON or TOML file's `#key,key` suffix.
"""
import re
from collections.abc import Callable, Iterable

_TOKEN = re.compile(r'\*\*/|\*\*|\[[^]]*]?|.', re.S)
_BRACES = re.compile(r'[{},]')
_DEPTH = {'{': 1, '}': -1}
_OPERATORS = {'**/': '(?:[^/]+/)*', '**': '.*', '*': '[^/]*', '?': '[^/]'}


class GlobError(ValueError):
    pass


def _braces(text: str, index: int) -> tuple[list[str], int]:
    """(alternatives, index after the closing brace) for a brace group starting at text[index] == '{'."""
    depth, start = 1, index + 1
    parts: list[str] = []
    for token in _BRACES.finditer(text, start):
        char, pos = token[0], token.start()
        depth += _DEPTH.get(char, 0)
        if depth == 0:
            return [*parts, text[start:pos]], token.end()
        if char == ',' and depth == 1:
            parts.append(text[start:pos])
            start = token.end()
    raise GlobError('unclosed { in ' + text)


def _regex(glob: str) -> str:
    out: list[str] = []
    index = 0
    while token := _TOKEN.match(glob, index):
        char, index = token[0], token.end()
        if char == '{':
            parts, index = _braces(glob, index - 1)
            out.append('(?:' + '|'.join(_regex(part) for part in parts) + ')')
        elif char == '}':
            raise GlobError('unmatched } in ' + glob)
        elif char.startswith('['):
            if not char.endswith(']'):
                raise GlobError('unclosed [ in ' + glob)
            body = char[1:-1].replace('\\', '\\\\')
            out.append('[^' + body[1:] + ']' if body.startswith('!') else '[' + body + ']')
        else:
            out.append(_OPERATORS.get(char, re.escape(char)))
    return ''.join(out)


def compile_glob(glob: str) -> re.Pattern[str]:
    if not glob or glob.startswith('/'):
        raise GlobError('a glob is relative to the repo root: ' + repr(glob))
    body = _regex(glob) + ('.*' if glob.endswith('/') else '')
    try:
        return re.compile(body + r'\Z')
    except re.error as error:
        raise GlobError('bad glob ' + glob + ': ' + str(error))


def split_rule(glob: str) -> tuple[str, list[str]]:
    path, _, keys = glob.partition('#')
    return path, [key for key in keys.split(',') if key]


def matcher(globs: Iterable[str]) -> Callable[[str], bool]:
    compiled = [compile_glob(glob) for glob in globs]
    return lambda path: any(regex.match(path) for regex in compiled)


def matches(globs: Iterable[str], path: str) -> bool:
    return matcher(globs)(path)
