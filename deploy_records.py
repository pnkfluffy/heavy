"""The two records that deploy.py trusts on a later run: the seal of a release and the journal of a switch.

Seal (DEPLOY.json, seal version 2). `source_hash` covers every file and link of a tree outside __pycache__, so the
tested tree, the tree a controller ships and the release built from it give one value. `seal` covers the bytecode
that `compile_tree` wrote for the interpreter that built the release. The cache of another interpreter is outside
the seal: that interpreter checks it against the sealed source.

Journal. `write` puts a record on the disk before the step that needs it; `read` gives it back to the next run.
`pinned_release` reads the one fact of the host that the journal of a switch must keep: which release its units ran."""
import compileall
import hashlib
import json
import os
import py_compile
import re
import sys
from pathlib import Path

VERSION = 2
OWN = ('DEPLOY.json', '.DEPLOY.json.new')
CACHE = '__pycache__'


def digest(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def entries(tree, runtime_links=None):
    """(sources, cached): every link and file of the tree by its relative path, without the runtime links and the
    seal's own files. cached holds the regular files below a __pycache__ folder."""
    tree = Path(tree)
    skip = {str(rel) for rel in runtime_links or ()} | set(OWN)
    sources, cached = {}, {}
    for folder, folders, names in os.walk(tree):
        for name in folders + names:
            path = Path(folder) / name
            rel = path.relative_to(tree)
            if str(rel) in skip or not (path.is_symlink() or path.is_file()):
                continue
            if path.is_symlink():
                sources[str(rel)] = 'link ' + os.readlink(path)
            else:
                (cached if CACHE in rel.parts else sources)[str(rel)] = hashlib.sha256(path.read_bytes()).hexdigest()
    return sources, cached


def source_hash(tree, runtime_links=None):
    return digest(entries(tree, runtime_links)[0])


def seal(release, runtime_links=None, like=None):
    """The seal of the release's bytecode for the interpreter named in `like` (a seal read from DEPLOY.json; by
    default this interpreter). None when `like` is not a seal of this version."""
    like = {'version': VERSION, 'cache_tag': sys.implementation.cache_tag} if like is None else like
    if not isinstance(like, dict) or like.get('version') != VERSION or not isinstance(like.get('cache_tag'), str):
        return None
    built = '.' + like['cache_tag'] + '.pyc'
    cached = entries(release, runtime_links)[1]
    return {'version': VERSION, 'cache_tag': like['cache_tag'],
            'bytecode': digest({rel: value for rel, value in cached.items() if rel.endswith(built)})}


def compile_tree(folder, release):
    """Compile every source below folder for its place in release. The .pyc carry the hash of their source, not its
    time: the interpreter takes one only for the sealed source bytes, and never writes it again while they stay."""
    cache_prefix = sys.pycache_prefix
    sys.pycache_prefix = None
    try:
        if not compileall.compile_dir(str(folder), ddir=str(release), quiet=2, force=True,
                                      invalidation_mode=py_compile.PycInvalidationMode.CHECKED_HASH):
            raise OSError('could not compile Python files for release ' + str(release))
    finally:
        sys.pycache_prefix = cache_prefix


def pinned_release(units, fallback):
    """The name of the release folder that the release drop-ins of this host's units pin: 'none' when no drop-in
    pins a release, and `fallback` (a commit or None) when they pin more than one."""
    pinned = set()
    for dropin in Path(units).glob('*.service.d/20-router-release.conf'):
        pinned.update(re.findall('/releases/([0-9a-f]{40})/', dropin.read_text()))
    if len(pinned) == 1:
        return pinned.pop()
    return fallback if pinned and fallback else 'none'


def write(path, data):
    """Replace path by data in one step. The bytes reach the disk before the name does, and a journaling file
    system keeps the order of renames, so a later step of the caller never outlives a readable record."""
    path = Path(path)
    temp = path.with_name('.' + path.name + '.new')
    temp.write_text(json.dumps(data, sort_keys=True) + '\n')
    handle = os.open(temp, os.O_RDONLY)
    try:
        os.fsync(handle)
    finally:
        os.close(handle)
    os.replace(temp, path)


def read(path):
    """The record at path, None when there is none. Raises ValueError for a file that is not a record."""
    try:
        data = json.loads(Path(path).read_text())
    except FileNotFoundError:
        return None
    if not isinstance(data, dict):
        raise ValueError('not a record: ' + str(path))
    return data
