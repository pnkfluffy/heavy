"""Load an enrolled project's factory config at origin/<branch> of its checkout."""
from __future__ import annotations

from dataclasses import dataclass, field
import importlib.util
from collections.abc import Mapping
from importlib.machinery import SourceFileLoader
from pathlib import Path
import subprocess
from typing import Optional, Protocol, TypedDict, Union, cast

from . import config, plans
from .tree import GitTree, Tree, TreeError

Resources = dict[str, dict[str, Union[int, float]]]
_Enrollment = TypedDict('_Enrollment', {'github': str, 'repo_id': int, 'branch': str, 'gate_branches': list[str],
                                        'gate': str, 'type': str, 'resources': Resources,
                                        'handback': Optional[dict[str, object]], 'verified': Optional[str],
                                        'checkout': str, 'state': str})


class SiteSystem(Protocol):
    def sibling(self, path: str) -> str | None: ...
    def refuse_release(self, path: Path) -> None: ...
    def write(self, path: str, edits: list[tuple[tuple[str, str], dict[str, object]]], system: bool) -> None: ...


class Site(Protocol):
    REAL_HOME: str
    def gate_repos(self) -> Mapping[str, object]: ...
    def gate_home(self) -> str: ...
    def gate_publisher(self) -> str: ...
    def home_path(self, key: str) -> str: ...
    def source(self) -> str: ...
    def system(self) -> SiteSystem: ...
    def load(self, path: str) -> dict[str, object]: ...
    def table(self, key: str, data: object = None) -> dict[str, object]: ...
    def enrolled(self, data: object = None) -> dict[str, _Enrollment]: ...
    def get(self, key: str, *, data: object = None) -> object: ...


SITE_CONFIG = Path(__file__).resolve().parents[2] / 'router' / 'site_config.py'


class ProjectError(ValueError):
    """A project that is not enrolled, or whose file is refused. `problems` is the list config.validate gives."""

    def __init__(self, name: str, problems: list[config.Problem]) -> None:
        self.name: str = name
        self.problems: list[config.Problem] = problems
        super().__init__('project %s: %s' % (name, '; '.join(config.lines(problems))))


@dataclass(frozen=True)
class Project:
    name: str
    github: str
    repo_id: int
    branch: str
    checkout: str
    state: str
    gate: str
    resources: Resources
    cfg: plans.Config
    type: str = 'batch'
    gate_branches: list[str] = field(default_factory=list)
    handback: dict[str, object] | None = None
    verified: str | None = None


def site_config() -> Site:
    loader = SourceFileLoader('ci_pipeline_site_config', str(SITE_CONFIG))
    spec = importlib.util.spec_from_file_location(loader.name, SITE_CONFIG, loader=loader)
    if spec is None:
        raise ImportError(f'cannot load {SITE_CONFIG}')
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return cast(Site, cast(object, module))


def names(site: object = None) -> list[str]:
    return sorted(site_config().enrolled(data=site))


def read(name: str | None, branch: str, tree: Tree) -> plans.Config:
    cfg, problems = config.validate(tree, name, branch=branch)
    if cfg is None:
        raise ProjectError(name or tree.label, problems)
    declared = cast(Mapping[str, object], cfg['repo'])['branch']
    if declared != branch:
        raise ProjectError(name or tree.label, [config.problem(
            'E-PROJECT', '/repo/branch', f'is "{declared}", the enrollment branch is "{branch}"')])
    return cfg


def load(name: str, site: object = None, fetch: bool = False) -> Project:
    rows = site_config().enrolled(data=site)
    row = rows.get(name)
    if row is None:
        raise ProjectError(name, [config.problem('E-PROJECT', '/project', 'is not enrolled in the site file (enrolled: %s)'
                                                 % (', '.join(sorted(rows)) or 'none'))])
    if fetch:
        subprocess.check_output(['git', '-C', row['checkout'], 'fetch', '--quiet', '--prune', 'origin',
                                 '+refs/heads/*:refs/remotes/origin/*'], text=True, timeout=120)
    try:
        tree = GitTree(row['checkout'], 'origin/' + row['branch'])
    except TreeError as error:
        raise ProjectError(name, [config.problem('E-TREE', '/', str(error))])
    cfg = read(name, row['branch'], tree)
    row['type'] = cfg['type']
    return Project(name=name, cfg=cfg, **row)
