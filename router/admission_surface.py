"""Release checks for installations with an external release driver.
The public checkout alone cannot compute a release digest.

The surface is:

- every router module that the release driver imports or runs, transitively (read from the code text, so a module
  named inside a driver string or as a script file counts too);
- the route config (--config, default ~/.config/compute/routing.json);
- the kit seal list (kit_seals): the dedicated seal file SEAL_FILE when it exists, else kit_seals of the
  release's own config/system.json.

A kit pins the digest of this surface (PIN_FILE) instead of the whole router commit. deploy.py refuses a
release or rollback that changes a pinned surface, and the external release tool refuses a seal change while a pin
holds. A router commit that leaves the surface alone ships under a pin.

SEAL_FILE is a fixed path under the Heavy home. It must be a regular file of
this user that no other user can write. Once it exists it is the whole seal list: the system.json entry is
not read.

This module imports only the standard library, so deploy.py can load it to check a candidate tree, and a kit
can run it as a command:

    admission_surface.py --seal-surface                # print the digest and each file digest
    admission_surface.py --pin-seal-surface HOLDER     # pin the surface; print its digest
    admission_surface.py --verify-seal-surface [SHA]   # exit 2 unless the surface is SHA (default: the pin)
    admission_surface.py --unpin-seal-surface HOLDER
"""
import argparse
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import pwd
import re
import stat
import sys
from typing import Optional, TypedDict, Union, cast

_home = os.environ.get("HEAVY_HOME", "").strip()
HOME = Path(os.path.abspath(_home) if _home else pwd.getpwuid(os.getuid()).pw_dir)
SEAL_FILE = HOME / '.config/compute/kit-seals.json'
PIN_FILE = HOME / '.local/share/compute-router-repo/admission-pin.json'
ROOT_MODULE = 'live_release'
RELEASE = Path(__file__).resolve().parents[1]
ROUTING = HOME / '.config/compute/routing.json'
SURFACE_KIND = 'release-admission-surface/v1'
PIN_KIND = 'release-admission-pin/v1'
SHA256 = re.compile(r'[0-9a-f]{64}')
REFERENCE = re.compile(r'''\b(?:from|import)\s+([A-Za-z_]\w*)|['"/]([A-Za-z_]\w*)\.py['"]''')

PathValue = Union[str, os.PathLike[str]]
Surface = TypedDict('Surface', {'surface': str, 'files': dict[str, str]})
Pin = TypedDict('Pin', {'kind': str, 'holder': str, 'surface': str})


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def standard_modules() -> frozenset[str]:
    """The top-level standard module names. sys.stdlib_module_names is Python 3.10+; the Macs run /usr/bin/python3
    3.9, so there the names are the built-in modules and the entries of the standard library folder (the folder of
    os.py) and of its lib-dynload."""
    names = cast(Optional[frozenset[str]], getattr(sys, 'stdlib_module_names', None))
    if names is not None:
        return names
    folder = Path(os.__file__).parent
    return frozenset(sys.builtin_module_names).union(
        path.name.split('.')[0] for path in (*folder.iterdir(), *(folder / 'lib-dynload').glob('*'))
        if path.name != 'site-packages'
    )


def modules(router: PathValue) -> list[str]:
    """Names of the router modules the release driver uses, transitively, sorted. A router file named like a standard
    module counts too: router/ is first on sys.path, so it would shadow the standard module."""
    seen: set[str] = set()
    standard = standard_modules()
    queue = [ROOT_MODULE] + [path.stem for path in Path(router).glob('*.py') if path.stem in standard]
    while queue:
        name = queue.pop()
        path = Path(router) / (name + '.py')
        if name in seen or not path.is_file():
            continue
        seen.add(name)
        queue += [a or b for a, b in cast(list[tuple[str, str]], REFERENCE.findall(path.read_text()))]
    if ROOT_MODULE not in seen:
        raise ValueError('no ' + ROOT_MODULE + '.py in ' + str(router))
    return sorted(seen)


def own_file(path: PathValue, label: str) -> bytes:
    """The bytes of a regular file of this user that no other user can write (no link), checked on the open file."""
    refused = ValueError(label + ' must be a regular file of this user that no other user can write: ' + str(path))
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError as error:
        if os.path.islink(path):
            raise refused from None
        raise error
    with os.fdopen(fd, 'rb') as handle:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
            raise refused
        return handle.read()


def seal_record(release: PathValue, seal_file: Optional[PathValue] = None) -> tuple[str, bytes]:
    """(source, bytes) of the kit seal list: SEAL_FILE when it exists, else kit_seals of RELEASE/config/system.json."""
    seal_file = Path(seal_file or SEAL_FILE)
    if os.path.lexists(seal_file):
        return str(seal_file), own_file(seal_file, 'kit seal file')
    system_file = Path(release) / 'config/system.json'
    system = cast(object, json.loads(system_file.read_text()))
    if not isinstance(system, dict) or 'kit_seals' not in system:
        raise ValueError('no kit_seals in ' + str(system_file))
    return 'system.json#kit_seals', _canonical_json(cast(dict[str, object], system)['kit_seals'])


def _canonical_json(data: object) -> bytes:
    return json.dumps(data, sort_keys=True, separators=(',', ':')).encode()


def surface(release: PathValue, config: PathValue, seal_file: Optional[PathValue] = None) -> Surface:
    """{'surface': digest, 'files': {name: sha256}} of the admission surface of RELEASE (a release or checkout)."""
    router = Path(release) / 'router'
    files = {'router/' + name + '.py': sha((router / (name + '.py')).read_bytes()) for name in modules(router)}
    files['routing.json'] = sha(Path(config).read_bytes())
    source, data = seal_record(release, seal_file)
    files['kit_seals'] = source + ' ' + sha(data)
    body = _canonical_json({'kind': SURFACE_KIND, 'files': files})
    return {'surface': sha(body), 'files': files}


def release_digest(config: PathValue) -> str:
    """The surface digest of the release this module is installed in (what the release driver admits under)."""
    return surface(RELEASE, config)['surface']


def read_pin(pin_file: Optional[PathValue] = None) -> Optional[Pin]:
    """The pin a kit holds, or None. A pin that is not a valid record refuses (fail closed). PIN_FILE is beside
    deploy.py's deploy.lock in the live deploy base (deploy.py reads BASE / PIN_FILE.name)."""
    pin_file = Path(pin_file or PIN_FILE)
    if not os.path.lexists(pin_file):
        return None
    try:
        record = cast(object, json.loads(own_file(pin_file, 'admission pin')))
    except ValueError as error:
        raise ValueError('admission pin is unreadable, so nothing may change the admission surface: '
                         + str(error)) from None
    pin = cast(dict[str, object], record) if isinstance(record, dict) else {}
    digest, holder = pin.get('surface'), pin.get('holder')
    if (pin.get('kind') != PIN_KIND or not isinstance(digest, str) or not SHA256.fullmatch(digest)
            or not isinstance(holder, str) or not holder):
        raise ValueError('admission pin is not a ' + PIN_KIND + ' record: ' + str(pin_file))
    return cast(Pin, cast(object, pin))


def require_pin_allows(digest: str, what: str, pin_file: Optional[PathValue] = None) -> None:
    """Refuse WHAT when a kit pins another admission surface than DIGEST."""
    pin = read_pin(pin_file)
    if pin is not None and pin['surface'] != digest:
        raise ValueError(what + ' changes the release-admission surface that ' + pin['holder'] + ' pins ('
                         + pin['surface'][:12] + ' -> ' + digest[:12] + '); wait until the kit removes its pin')


@contextmanager
def pin_writer(path: Path) -> Iterator[None]:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_name(path.name + '.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError('another request is updating the admission pin') from None
        yield


def write_pin(holder: str, digest: str, pin_file: Optional[PathValue] = None) -> None:
    """Pin DIGEST for HOLDER. The same holder may pin again; another holder's pin refuses."""
    pin_file = Path(pin_file or PIN_FILE)
    with pin_writer(pin_file):
        pin = read_pin(pin_file)
        if pin is not None and pin['holder'] != holder:
            raise ValueError('admission surface is already pinned by ' + pin['holder'])
        temp = pin_file.with_name('.' + pin_file.name + '.' + str(os.getpid()))
        fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, 'w') as handle:
            handle.write(json.dumps({'kind': PIN_KIND, 'holder': holder, 'surface': digest}) + '\n')
        os.replace(temp, pin_file)


def remove_pin(holder: str, pin_file: Optional[PathValue] = None) -> None:
    """Remove HOLDER's pin. No pin is a no-op; another holder's pin refuses."""
    pin_file = Path(pin_file or PIN_FILE)
    with pin_writer(pin_file):
        pin = read_pin(pin_file)
        if pin is None:
            return
        if pin['holder'] != holder:
            raise ValueError('admission surface is pinned by ' + pin['holder'] + ', not ' + holder)
        os.unlink(pin_file)


def command(args: argparse.Namespace) -> int:
    current = surface(RELEASE, cast(str, args.config))
    if cast(bool, args.seal_surface):
        print(json.dumps(current, indent=2, sort_keys=True))
    elif holder := cast(Optional[str], args.pin_seal_surface):
        write_pin(holder, current['surface'])
        print(current['surface'])
    elif holder := cast(Optional[str], args.unpin_seal_surface):
        remove_pin(holder)
    else:
        pin = read_pin()
        expected = cast(Optional[str], args.verify_seal_surface) or (pin['surface'] if pin is not None else None)
        if not expected:
            raise ValueError('--verify-seal-surface needs a digest or a pin')
        if pin is not None and pin['surface'] != expected:
            raise ValueError('the pin of ' + pin['holder'] + ' names another surface than ' + expected[:12])
        if current['surface'] != expected:
            raise ValueError('release-admission surface ' + current['surface'] + ' is not ' + expected)
        print('surface ok ' + expected)
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--config', default=str(ROUTING), help='the route config the release driver reads')
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument('--seal-surface', action='store_true', help='print the surface digest and its file digests')
    action.add_argument('--verify-seal-surface', nargs='?', const='', metavar='SHA',
                        help='exit 0 only if the surface is SHA (default: the pinned digest)')
    action.add_argument('--pin-seal-surface', metavar='HOLDER', help='pin the current surface for HOLDER')
    action.add_argument('--unpin-seal-surface', metavar='HOLDER', help="remove HOLDER's pin")
    try:
        return command(parser.parse_args(argv))
    except (OSError, ValueError) as error:
        print('admission surface refused: ' + str(error), file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
