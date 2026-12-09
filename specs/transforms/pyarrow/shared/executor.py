"""Resolve and execute declarative PyArrow transform specification runs."""

import builtins
import importlib
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, Final

import pyarrow as pa

from specs._loader.transform_spec import TransformCase, TransformRun
from specs._loader.yaml_io import load_spec_attr

FIXTURES_PATH: Final[Path] = Path(__file__).with_name("fixtures.py")
INPUTS: Final[dict[str, pa.Table]] = load_spec_attr(FIXTURES_PATH, "INPUTS", dict)
EXPECTED: Final[dict[str, pa.Table]] = load_spec_attr(FIXTURES_PATH, "EXPECTED", dict)
DERIVED_EXPECTED: Final[frozenset[str]] = load_spec_attr(FIXTURES_PATH, "DERIVED_EXPECTED", frozenset)
TRANSFORMS: Final[dict[str, Callable[..., pa.Table]]] = load_spec_attr(FIXTURES_PATH, "TRANSFORMS", dict)
PARAM_VALUES: Final[dict[str, Any]] = load_spec_attr(FIXTURES_PATH, "PARAM_VALUES", dict)


def resolve_params(params: Mapping[str, Any]) -> dict[str, Any]:
    """Resolve named Python objects in manifest parameters.

    :param params: Raw manifest transform arguments.
    :type params: Mapping[str, Any]
    :return: Arguments with named schema objects resolved.
    :rtype: dict[str, Any]
    """
    resolved = dict(params)
    if isinstance(resolved.get("schema"), str):
        resolved["schema"] = PARAM_VALUES[resolved["schema"]]
    if isinstance(resolved.get("options"), str):
        resolved["options"] = PARAM_VALUES[resolved["options"]]
    return resolved


def chained_parse_prefix(table: pa.Table) -> pa.Table:
    """Parse nested GTDB taxa and prefix the resulting names.

    :param table: Input list-of-struct table.
    :type table: pa.Table
    :return: Table with parsed and prefixed nested taxa.
    :rtype: pa.Table
    """
    split = TRANSFORMS["split_column_to_list"](
        table,
        ("hits", "raw_taxa"),
        ", ",
        output_column="parsed_taxa",
    )
    parsed = TRANSFORMS["regex_parse"](
        split,
        ("hits", "parsed_taxa"),
        r"^([a-z]__.+) (\d+\.\d+)%$",
        PARAM_VALUES["nested_parse_schema"],
    )
    return TRANSFORMS["preferred_prefix"](parsed, ("hits", "parsed_taxa", "name"), "gtdb")


def execute_transform_run(case: TransformCase, run: TransformRun) -> pa.Table:
    """Execute one manifest run and return its Arrow table.

    :param case: Case identifying the transform.
    :type case: TransformCase
    :param run: Run identifying input and arguments.
    :type run: TransformRun
    :return: Transform output table.
    :rtype: pa.Table
    """
    table = INPUTS[run.input]
    if case.transform == "chained_parse_prefix":
        return chained_parse_prefix(table)
    params = resolve_params(run.params)
    if case.transform in {"regex_replace", "regex_parse"} and isinstance(params.get("options"), Mapping):
        params.update(params.pop("options"))
    return TRANSFORMS[case.transform](table, **params)


def expected_table(run: TransformRun) -> pa.Table:
    """Resolve the expected table for a passing run.

    :param run: Passing transform run.
    :type run: TransformRun
    :return: Expected Arrow table.
    :rtype: pa.Table
    """
    if run.expected is None:
        msg = f"Run {run.id!r} has no expected table"
        raise ValueError(msg)
    return EXPECTED[run.expected]


def resolve_error_type(name: str) -> type[Exception]:
    """Resolve a manifest exception name from builtins or PyArrow.

    :param name: Built-in or dotted exception class name.
    :type name: str
    :return: Exception class.
    :rtype: type[Exception]
    """
    if "." not in name:
        value = getattr(builtins, name)
    else:
        module_name, attr_name = name.rsplit(".", maxsplit=1)
        value = getattr(importlib.import_module(module_name), attr_name)
    if not isinstance(value, type) or not issubclass(value, Exception):
        msg = f"Manifest error type {name!r} is not an exception class"
        raise TypeError(msg)
    return value
