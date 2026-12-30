"""Find literal command paths that depend on the caller's filesystem."""
from __future__ import annotations

import os
import re
import shlex
from collections.abc import Iterable, Iterator, Mapping, Sequence
from itertools import dropwhile


_HOME_PREFIXES = ("/home/", "/Users/")
_SYSTEM_ROOTS = ("/usr", "/bin", "/sbin", "/opt", "/etc", "/dev", "/proc",
                 "/tmp", "/var/tmp", "/System", "/Library", "/Applications", "/private")
_SHELLS = {"sh", "bash", "dash", "zsh", "ksh", "fish"}
_NODE_INLINE = {"-e", "--eval", "-p", "--print"}
_INLINE = {"node": _NODE_INLINE, "nodejs": _NODE_INLINE, "ruby": {"-e"}, "perl": {"-e", "-E"}, "php": {"-r"},
           "python": {"-c"}}
_PYTHON = re.compile(r"python[0-9.]*")
_WORKTREE_CACHES = (".cache/cheap-worktree", "Library/Caches/cheap-worktree")
_ASSIGNMENT = re.compile(r"(?:--?[\w-]+|[A-Za-z_]\w*)=(.*)", re.DOTALL)
_PUNCTUATION = "();<>|&"


_SHELL_WORD = re.compile(r"""(?!#)(?:[^\s();<>|&$\x60'"\\]|'[^']*'|"[^"$\x60\\]*"|\\[^\n])+(?=[ \t]|\Z)""")
_ENV_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*=")
_SETUP_SHELL = {"sh": "-c", "bash": "-lc"}
_PORTABLE_ROOTS = tuple(root for root in _SYSTEM_ROOTS if root not in ("/tmp", "/var/tmp", "/private"))
_PATH_TEXT = re.compile(r"(?<![\w.~/-])(~|\.\.)?(/[^/\s'\"`;&|<>(),:][^\s'\"`;&|<>(),:]*)")
_VARIABLE = re.compile(r"\$(?:(\w+)|\{(\w+)\})")
_NODE_MODULE_PATH = re.compile(r"""(?:^|[\s'"=])((?:\.{0,2}/)?[\w./@+-]*node_modules/[\w./@+-]+)""")
_UNEXPANDED = re.compile(r"\$[A-Za-z_{(]|`")


def plain_shell_words(command: str) -> list[str]:
    words: list[str] = []
    rest = command.strip(" \t")
    while rest:
        if not (word := _SHELL_WORD.match(rest)):
            return []
        words.append(word[0])
        rest = rest[word.end():].lstrip(" \t")
    return words


def setup_words(argv: Sequence[str], shell: bool | None) -> list[str]:
    if shell:
        raw = plain_shell_words(argv[0]) if argv else ()
        words = [shlex.split(word)[0] for word in dropwhile(_ENV_NAME.match, raw)]
    else:
        words = list(argv)
    if words and os.path.basename(words[0]) == "env":
        return list(dropwhile(_ENV_NAME.match, words[1:]))
    return words


def setup_tool(argv: Sequence[str], shell: bool | None) -> str | None:
    words = setup_words(argv, shell)
    if len(words) == 3 and _SETUP_SHELL.get(os.path.basename(words[0])) == words[1]:
        words = setup_words(words[2:], True)
    if words and os.path.basename(words[0]) == "cheap-worktree":
        return "cheap-worktree sets up this host's files"
    return None


def _shell_tokens(command: str) -> Sequence[str]:
    lexer = shlex.shlex(command, posix=True, punctuation_chars=_PUNCTUATION)
    lexer.whitespace_split = True
    try:
        return list(lexer)
    except ValueError:
        return ()


def candidates(argv: Sequence[str], shell: bool | None) -> Iterator[str]:
    args = iter(_shell_tokens(argv[0]) if shell else argv)
    interpreter = ""
    for arg in args:
        if shell and arg and all(char in _PUNCTUATION for char in arg):
            if any(char in "();|&" for char in arg):
                interpreter = ""
            continue
        name = os.path.basename(arg)
        if _PYTHON.fullmatch(name):
            interpreter = "python"
        elif name in _SHELLS or name in _INLINE:
            interpreter = name
        option, equal, _ = arg.partition("=")
        if (option in _INLINE.get(interpreter, ())
                or (interpreter in _SHELLS and re.fullmatch(r"-[a-zA-Z]*c[a-zA-Z]*", option))):
            if not equal:
                next(args, None)
            continue
        yield match[1] if (match := _ASSIGNMENT.fullmatch(arg)) else arg


def under(path: str, root: str) -> bool:
    return path == root or path.startswith(root.rstrip("/") + "/")


def _under_any(path: str, roots: Iterable[str]) -> bool:
    return any(under(path, root) for root in roots)


def first_local_path(argv: Sequence[str], shell: bool | None, cwd: str, root: str, *,
                     private_roots: Sequence[str] = ()) -> str | None:
    tree_roots = {os.path.normpath(root), os.path.realpath(root)}
    private = {os.path.normpath(path) for path in (os.path.expanduser("~"), *private_roots)
               if os.path.isabs(path) and path != "/"}
    synced = {"/var/lib/cheap-worktree", *(os.path.join(base, cache) for base in private for cache in _WORKTREE_CACHES)}
    shared_roots = tree_roots | synced | {os.path.realpath(path) for path in synced}
    for token in candidates(argv, shell):
        if not token or token.startswith("-") or "\0" in token:
            continue
        if token.startswith(("$HOME/", "${HOME}/")):
            token = "~/" + token.partition("/")[2]
        path = os.path.join(cwd, os.path.expanduser(token))
        display = os.path.normpath(path)
        if _under_any(display, shared_roots) or any(under(base, display) for base in tree_roots):
            continue
        if not _under_any(display, private) and (
            _under_any(display, _SYSTEM_ROOTS) or not display.startswith(_HOME_PREFIXES)
        ):
            continue
        if os.path.exists(path):
            real = os.path.realpath(path)
            if not _under_any(real, shared_roots) and not any(under(base, real) for base in tree_roots):
                return path
    return None


def host_bound(texts: Sequence[str], shell: bool | None, cwd: str, root: str, env: Mapping[str, str]) -> str | None:
    """Why the command may need this host's files though first_local_path names none: a path outside the Git tree
    and the system roots, named anywhere in texts (shell lines and inline code too), or shell text heavy cannot
    expand. texts: the argv and the -e values. None when each named path is in the tree or under a system root."""
    if shell and texts:
        try:
            shlex.split(texts[0])
        except ValueError:
            return "heavy cannot split its shell line"
    text = _VARIABLE.sub(lambda match: env.get(match[1] or match[2], match[0]), "\n".join(texts))
    if _UNEXPANDED.search(text):
        return "the command has shell text heavy cannot expand"
    home = env.get("HOME") or os.path.expanduser("~")
    tree = {os.path.normpath(root), os.path.realpath(root)}
    for match in _PATH_TEXT.finditer(text):
        prefix, rest = match[1], match[2]
        path = os.path.normpath(os.path.join(cwd, (home if prefix == "~" else prefix or "") + rest))
        if _under_any(path, tree) or _under_any(os.path.realpath(path), tree):
            continue
        if _under_any(path, _PORTABLE_ROOTS) and not under(path, "/dev/shm"):
            continue
        if os.path.exists("/" + path.split("/")[1]):
            return f"the command names {path}, outside the Git tree"
    return None


def missing_node_modules(cmdstr: str, cwd: str, root: str) -> str | None:
    try:
        named = [match[1] for match in _NODE_MODULE_PATH.finditer(cmdstr)]
        if named:
            return next((path for path in named if not os.path.exists(os.path.join(cwd, path))), None)
        if (re.search(r"(^|[\s/;&|(])(npx |pnpm (exec )?|yarn )?(vitest|eslint|tsc|prettier)(\s|$)", cmdstr)
                or re.search(r"\bnpm (test|t|run(-script)?|exec|x)\b|(^|[\s/;&|(])npx \S", cmdstr)):
            if not any(os.path.isdir(os.path.join(d, "node_modules")) for d in {cwd, root}):
                return "node_modules (cwd/root)"
    except Exception:
        pass
    return None
