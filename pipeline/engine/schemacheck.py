"""Validate factory config with the listed JSON Schema keywords and reject unknown keywords."""
from __future__ import annotations

import json
import math
import re
from collections.abc import Callable, Iterable
from functools import lru_cache
from typing import Union, cast, final

Location = tuple[Union[str, int], ...]
Errors = list[tuple[str, str]]
Schema = dict[str, object]

KEYWORDS = {'$schema', '$id', '$defs', 'title', 'description', 'x-owner', '$ref', 'type', 'const', 'enum',
            'properties', 'required', 'additionalProperties', 'propertyNames', 'items', 'minItems', 'uniqueItems',
            'minLength', 'pattern', 'minimum', 'exclusiveMinimum', 'maximum', 'allOf', 'anyOf', 'oneOf'}
ECMA_TOKEN = re.compile(r'\\.|\[(?:\\.|[^\]\\])*\]|\$', re.S)
TYPES: dict[str, Callable[[object], bool]] = {
    'object': lambda v: isinstance(v, dict),
    'array': lambda v: isinstance(v, list),
    'string': lambda v: isinstance(v, str),
    'integer': lambda v: isinstance(v, int) and not isinstance(v, bool),
    'number': lambda v: isinstance(v, int) and not isinstance(v, bool) or isinstance(v, float) and math.isfinite(v),
    'boolean': lambda v: isinstance(v, bool),
    'null': lambda v: v is None,
}


class SchemaError(Exception):
    """The schema itself uses a keyword or a reference that this checker does not support."""


@lru_cache(maxsize=512)
def ecma(pattern: str) -> str:
    """Give unescaped `$` outside character classes its ECMA-262 meaning: strict end of string."""
    return ECMA_TOKEN.sub(lambda m: r'\Z' if m.group() == '$' else m.group(), pattern)


def where(path: Location) -> str:
    return '/' + '/'.join(map(str, path))


def same(a: object, b: object) -> bool:
    """JSON equality: 1 and True differ."""
    return (type(a) is type(b) or TYPES['number'](a) and TYPES['number'](b)) and a == b


@final
class Checker:
    def __init__(self, schema: object) -> None:
        self.root = schema

    def resolve(self, ref: str) -> object:
        if not ref.startswith('#/'):
            raise SchemaError('only local references are supported: ' + ref)
        node = self.root
        for part in ref[2:].split('/'):
            if not isinstance(node, dict) or part not in node:
                raise SchemaError('unresolved reference: ' + ref)
            node = cast(Schema, node)[part]
        return node

    def regex(self, pattern: str) -> re.Pattern[str]:
        return re.compile(ecma(pattern))

    def errors(self, value: object, schema: object = None, path: Location = ()) -> Errors:
        active = self.root if schema is None else schema
        if isinstance(active, bool):
            return [] if active else [(where(path), 'is not allowed here')]
        active = cast(Schema, active)
        if unknown := set(active) - KEYWORDS:
            raise SchemaError('unsupported keywords at ' + where(path) + ': ' + ', '.join(sorted(unknown)))
        out = self.errors(value, self.resolve(cast(str, active['$ref'])), path) if '$ref' in active else []
        if 'type' in active:
            kind = cast(Union[list[str], str], active['type'])
            kinds = kind if isinstance(kind, list) else [kind]
            if not any(TYPES[name](value) for name in kinds):
                return out + [(where(path), 'must be ' + ' or '.join(kinds) + ', not ' + json.dumps(value)[:60])]
        at = where(path)
        if 'const' in active and not same(value, active['const']):
            out.append((at, 'must be ' + json.dumps(active['const'])))
        if 'enum' in active:
            options = cast(list[object], active['enum'])
            if not any(same(value, option) for option in options):
                out.append((at, 'must be one of ' + ', '.join(map(json.dumps, options)) + ', not ' + json.dumps(value)[:60]))
        return out + self.value_errors(value, active, path) + self.form_errors(value, active, path)

    def value_errors(self, value: object, schema: Schema, path: Location) -> Errors:
        if isinstance(value, str):
            minimum = cast(int, schema['minLength']) if 'minLength' in schema else 0
            errors = [(where(path), 'must not be empty' if minimum == 1 else 'is too short')] if len(value) < minimum else []
            if 'pattern' in schema and not self.regex(pattern := cast(str, schema['pattern'])).search(value):
                errors.append((where(path), json.dumps(value)[:80] + ' does not match ' + pattern))
            return errors
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return numeric_errors(value, schema, path)
        if isinstance(value, list):
            return self.item_errors(cast(list[object], value), schema, path)
        if isinstance(value, dict):
            return self.property_errors(cast(Schema, value), schema, path)
        return []

    def item_errors(self, value: list[object], schema: Schema, path: Location) -> Errors:
        minimum = cast(int, schema['minItems']) if 'minItems' in schema else 0
        out = [(where(path), f'needs at least {minimum} item(s)')] if len(value) < minimum else []
        if 'uniqueItems' in schema and schema['uniqueItems']:
            out.extend((where(path), 'has a repeated item ' + json.dumps(item)[:60])
                       for index, item in enumerate(value) if any(same(item, value[prior]) for prior in range(index)))
        if 'items' in schema:
            out.extend(error for index, item in enumerate(value)
                       for error in self.errors(item, schema['items'], path + (index,)))
        return out

    def property_errors(self, value: Schema, schema: Schema, path: Location) -> Errors:
        at = where(path)
        out = [(at, 'needs key "' + name + '"') for name in cast(Iterable[str], schema.get('required', ()))
               if name not in value]
        properties = cast(Schema, schema['properties']) if 'properties' in schema else {}
        extra = schema['additionalProperties'] if 'additionalProperties' in schema else True
        for name, item in value.items():
            child = path + (name,)
            if 'propertyNames' in schema:
                out.extend((where(child), 'key name ' + message)
                           for _, message in self.errors(name, schema['propertyNames'], path))
            if name not in properties and extra is False:
                out.append((at, 'unknown key "' + name + '"'))
            else:
                out += self.errors(item, properties[name] if name in properties else extra, child)
        return out

    def form_errors(self, value: object, schema: Schema, path: Location) -> Errors:
        out = [error for sub in cast(Iterable[object], schema.get('allOf', ()))
               for error in self.errors(value, sub, path)]
        for key in ('anyOf', 'oneOf'):
            if key not in schema:
                continue
            branches = [self.errors(value, sub, path) for sub in cast(list[object], schema[key])]
            matched = branches.count([])
            if matched == 0:
                best = min(branches, key=len)
                out += best if key == 'anyOf' or len(best) <= 2 else [
                    (where(path), 'matches none of the allowed forms; nearest: ' + best[0][1])]
            elif key == 'oneOf' and matched > 1:
                out.append((where(path), 'matches more than one form'))
        return out


def numeric_errors(value: int | float, schema: Schema, path: Location) -> Errors:
    bounds: tuple[tuple[str, str, Callable[[int | float], bool]], ...] = (
        ('minimum', 'must be at least ', lambda limit: value < limit),
        ('exclusiveMinimum', 'must be greater than ', lambda limit: not value > limit),
        ('maximum', 'must be at most ', lambda limit: value > limit),
    )
    return [(where(path), message + str(schema[key])) for key, message, violates in bounds
            if key in schema and violates(cast(Union[int, float], schema[key]))]
