"""Stage each attempt's collected outputs until that attempt is reported."""
import os
from collections.abc import Iterable


class OutputStage:
    def __init__(self, parent: str, job: str, root: str, env_pulls: Iterable[tuple[str, str, bool]]) -> None:
        self.directory: str = os.path.join(parent, job)
        self.root: str = os.path.join(self.directory, "work")
        self.destination: str = root
        os.makedirs(self.root, exist_ok=True)
        self.env: list[tuple[str, str, bool, str]] = [
            (remote, os.path.join(self.directory, "env", str(index), "file" if is_file else "dir"), is_file, local)
            for index, (remote, local, is_file) in enumerate(env_pulls)]
