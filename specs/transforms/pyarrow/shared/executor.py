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
OPTION_CLASSES: Final[dict[str, type[Any]]] = load_spec_attr(FIXTURES_PATH, "OPTION_CLASSES", dict)
PARAM_VALUES: Final[dict[str, Any]] = load_spec_attr(FIXTURES_PATH, "PARAM_VALUES", dict)


def resolve_params(params: Mapping[str, Any]) -> dict[str, Any]:
    """Resolve named Python objects in manifest parameters.

    :param Mapping[str, Any] params: Raw manifest transform arguments.
    :return dict[str, Any]: Arguments with named schema objects resolved.
    """
    resolved = dict(params)
    if isinstance(resolved.get("schema"), str):
        resolved["schema"] = PARAM_VALUES[resolved["schema"]]
    if isinstance(resolved.get("options"), str):
        resolved["options"] = PARAM_VALUES[resolved["options"]]
    return resolved


def chained_parse_prefix(table: pa.Table) -> pa.Table:
    """Parse nested GTDB taxa and prefix the resulting names.

    :param pa.Table table: Input list-of-struct table.
    :return pa.Table: Table with parsed and prefixed nested taxa.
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

    :param TransformCase case: Case identifying the transform.
    :param TransformRun run: Run identifying input and arguments.
    :return pa.Table: Transform output table.
    """
    table = INPUTS[run.input]
    if case.transform == "chained_parse_prefix":
        return chained_parse_prefix(table)
    params = resolve_params(run.params)
    if case.transform in OPTION_CLASSES and isinstance(params.get("options"), Mapping):
        params["options"] = OPTION_CLASSES[case.transform](**params["options"])
    return TRANSFORMS[case.transform](table, **params)


def expected_table(run: TransformRun) -> pa.Table:
    """Resolve the expected table for a passing run.

    :param TransformRun run: Passing transform run.
    :return pa.Table: Expected Arrow table.
    :raises ValueError: if run.expected is None
    """
    if run.expected is None:
        msg = f"Run {run.id!r} has no expected table"
        raise ValueError(msg)
    return EXPECTED[run.expected]


def resolve_error_type(name: str) -> type[Exception]:
    """Resolve a manifest exception name from builtins or PyArrow.

    :param str name: Built-in or dotted exception class name.
    :return type[Exception]: Exception class.
    :raises TypeError: if not isinstance(value, type) or not issubclass(value, Exception)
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
