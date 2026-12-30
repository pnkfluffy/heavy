"""The Python 3.9 exhaustiveness helper reports the value of an unknown variant."""
import ast
import os
import sys
import unittest
from dataclasses import dataclass
from typing import Literal, NoReturn, cast

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))

from typed import assert_never


@dataclass(frozen=True)
class Timeout:
    kind: Literal["timeout"]


class Union39(unittest.TestCase):
    def test_an_unknown_variant_at_run_time_raises_and_names_it(self) -> None:
        with self.assertRaisesRegex(AssertionError, r"unhandled variant: Timeout\(kind='timeout'\)"):
            assert_never(cast(NoReturn, Timeout("timeout")))

    def test_the_helper_is_python_3_9_and_standard_library_only(self) -> None:
        path = os.path.join(ROOT, "router", "typed.py")
        with open(path, encoding="utf-8") as stream:
            tree = ast.parse(stream.read(), path, feature_version=(3, 9))
        imported = {alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names}
        imported |= {node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)}
        self.assertEqual(imported, {"typing"})


if __name__ == "__main__":
    unittest.main()
