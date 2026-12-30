"""Speedups for a test process that keep every result the same.

install() does three things, once per process:
  - On macOS, /usr/bin/git is an xcrun shim that finds and starts the real git, about 3 ms of each call. A private
    folder with a link to the real git goes first on PATH, so the test and every child it starts skip the shim. The
    folder holds only `git`, so no other program changes. The link is used only when it reports the same exec path
    as the real git: a Mac with only the Command Line Tools resolves a linked git to Xcode's missing folders.
  - The tests run with PYTHONDONTWRITEBYTECODE, so a module that the code loads by path (spec_from_file_location,
    as pipeline/engine/projects.py loads router/site_config.py on each call) is compiled again on every load. The
    loader still reads the source each time; a code object is reused only for the same path and the same bytes.
  - os.fsync does nothing: it only matters when the machine stops, and it waits for the disk of a busy host.

seed() builds a fixture folder once per process for tests that copy it. reuse_git_reads() answers a repeated read of
one Git commit from memory. head(), shown() and merge_last() save the processes of fixture repositories. SkippedTime
stands in for the time module of code that waits.
"""
import atexit
import copy
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from functools import cache
from importlib.machinery import SourceFileLoader
from pathlib import Path

_done = []
_seeds = {}
BY_COMMIT = re.compile(r'[0-9a-f]{40}(:.*|\^\{commit\})?\Z', re.S)
GIT_CONFIG = """[user]
	name = Test
	email = t@localhost
[maintenance]
	auto = false
[receive]
	autogc = false
[remote "origin"]
	url = ../origin.git
	fetch = +refs/heads/*:refs/remotes/origin/*
"""
NO_PATH = re.compile(r"path '.*' (does not exist in|exists on disk, but not in) '", re.S)


def _output(argv):
    try:
        return subprocess.run(argv, capture_output=True, text=True, timeout=30).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return ''


def use_real_git():
    if sys.platform != 'darwin':
        return
    real = _output(['xcrun', '-f', 'git'])
    if not real or not os.access(real, os.X_OK):
        return
    folder = tempfile.mkdtemp(prefix='real-git.')
    atexit.register(shutil.rmtree, folder, True)
    link = os.path.join(folder, 'git')
    os.symlink(real, link)
    if _output([link, '--exec-path']) == _output([real, '--exec-path']) != '':
        os.environ['PATH'] = folder + os.pathsep + os.environ.get('PATH', os.defpath)


def reuse_compiled_code():
    compile_source = SourceFileLoader.source_to_code
    codes = {}

    def source_to_code(self, data, path, *args, **kwargs):
        key = (path, bytes(data), args, tuple(sorted(kwargs.items())))
        code = codes.get(key)
        if code is None:
            code = codes[key] = compile_source(self, data, path, *args, **kwargs)
        return code

    SourceFileLoader.source_to_code = source_to_code


def reuse_git_reads(tree):
    """`tree` is the module pipeline/engine/tree.py. A commit id names its content, so `show ID:PATH`, `ls-tree ID` and
    `rev-parse ID^{commit}` have one answer per repository; only an answer of Git that read the commit is kept."""
    if tree in _done:
        return
    _done.append(tree)
    run, answers = tree._command, {}

    def command(args, error=None, timeout=None):
        key = tuple(args)
        if key not in answers:
            result = run(args, error, timeout)
            if args[0] != 'git' or not BY_COMMIT.match(args[-1]) or (result.returncode and not NO_PATH.search(result.stderr)):
                return result
            answers[key] = result
        return answers[key]

    tree._command = command


def seed(name, build):
    """build(a new path) once per process; the next calls with this name get the same value. Tests copy the folder."""
    if name not in _seeds:
        folder = tempfile.mkdtemp(prefix='seed.')
        atexit.register(shutil.rmtree, folder, True)
        _seeds[name] = build(Path(folder) / name)
    return _seeds[name]


def reuse_folder(name, root, steps):
    """What steps() returns, with `root` as steps() leaves it: run once per process, then copied into root."""
    def build(folder):
        value = copy.deepcopy(steps())
        shutil.copytree(root, folder, symlinks=True)
        return folder, value
    folder, value = seed(name, build)
    shutil.rmtree(root)
    shutil.copytree(folder, root, symlinks=True)
    return copy.deepcopy(value)


def git(repo, *args):
    return subprocess.check_output(['git', '-C', str(repo), *args], text=True).strip()


@cache
def shown(repo, commit, *command):
    """The words that `git COMMAND` prints about one commit: {} in a word stands for its id."""
    return subprocess.run(['git', '-C', str(repo), *(word.format(commit) for word in command)],
                          capture_output=True, text=True).stdout.split()


def repo_with_origin(root, files):
    """root/repo with one commit of {path: text} on main, and its empty bare root/origin.git -> the commit. Git starts
    no background maintenance process after a commit or a push to them."""
    repo, origin = root / 'repo', root / 'origin.git'
    subprocess.check_call(['git', 'init', '-q', '--template=', '-b', 'main', str(repo)])
    subprocess.check_call(['git', 'init', '-q', '--template=', '--bare', str(origin)])
    for config in (repo / '.git' / 'config', origin / 'config'):
        with config.open('a') as stream:
            stream.write(GIT_CONFIG)
    for name, text in files.items():
        (repo / name).parent.mkdir(exist_ok=True)
        (repo / name).write_text(text)
    git(repo, 'add', '-A')
    git(repo, 'commit', '-qm', 'seed')
    return head(repo)


def head(repo):
    """`git rev-parse HEAD` of a fixture repository whose refs are loose files."""
    name = (Path(repo) / '.git' / 'HEAD').read_text().split()[-1]
    return (Path(repo) / '.git' / name).read_text().strip() if name.startswith('refs/') else name


def merge_last(repo, git, message):
    """Turn the last commit of the checked-out branch into a one-commit pull request that the merge commit `message`
    lands: the commits of checkout -b, commit, checkout and merge --no-ff. git(*args) runs in repo. The new tip."""
    change = head(repo)
    tip = git('commit-tree', '-m', message, '-p', change + '^', '-p', change, change + '^{tree}')
    name = (Path(repo) / '.git' / 'HEAD').read_text().split()[-1]
    (Path(repo) / '.git' / name).write_text(tip + '\n')
    return tip


class SkippedTime:
    """The time module, except that sleep() returns at once and moves the clocks by the seconds it was asked for."""

    def __init__(self):
        self.sleeps = []

    def __getattr__(self, name):
        return getattr(time, name)

    def sleep(self, seconds):
        self.sleeps.append(seconds)

    def monotonic(self):
        return time.monotonic() + sum(self.sleeps)

    def time(self):
        return time.time() + sum(self.sleeps)


def install():
    if install not in _done:
        _done.append(install)
        use_real_git()
        reuse_compiled_code()
        os.fsync = lambda handle: None
