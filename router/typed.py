"""Exhaustive unions on Python 3.9, standard library only (typing.assert_never needs 3.11).

A union is frozen dataclasses that share a `kind: Literal[...]` field. Code that handles one returns from one
`if value.kind == ...:` per kind and ends in `assert_never(value)`. A type checker (basedpyright, see
pyproject.toml) reports a variant that no `if` handles, and at run time an unknown variant raises AssertionError.

Json is the type of a value that json.loads returns; JsonObject is a parsed JSON object."""
from typing import NoReturn, Union, cast

ObjectMap = dict[str, object]
Json = Union[None, bool, int, float, str, list["Json"], dict[str, "Json"]]
JsonObject = dict[str, Json]


def object_map(value: object) -> ObjectMap:
    """Return an object read at a JSON boundary, or an empty object for other values."""
    return cast(ObjectMap, value) if isinstance(value, dict) else {}


def object_list(value: object) -> list[object]:
    """Return a list read at a JSON boundary, or an empty list for other values."""
    return cast("list[object]", value) if isinstance(value, list) else []


def assert_never(value: NoReturn) -> NoReturn:
    """Mark a branch that no variant of the union may reach."""
    raise AssertionError(f"unhandled variant: {value!r}")
