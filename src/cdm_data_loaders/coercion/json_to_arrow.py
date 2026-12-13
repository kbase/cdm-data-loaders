"""Coerce JSON-decoded record dictionaries to match a target PyArrow schema."""

import functools
from typing import Any

import pyarrow as pa

from cdm_data_loaders.coercion._arrow_core import (
    JSON_COERCION_POLICY,
    coerce_value_for_pyarrow,
    project_coerced_fields,
)


def coerce_json_record_for_pyarrow(
    record: dict[str, Any],
    schema: pa.Schema,
) -> dict[str, Any]:
    """Coerce a JSON-validated record dictionary to match a PyArrow schema.

    Retains and coerces fields declared in ``schema`` so ``pyarrow.Table.from_pylist``
    can construct a table matching ``schema``.

    :param dict[str, Any] record: JSON-parsed and schema-validated record dictionary.
    :param pa.Schema schema: Target PyArrow schema for the record's table.
    :return dict[str, Any]: Coerced record dictionary ready for ``DictBuffer`` or ``pa.Table.from_pylist``.
    """
    coerce_child = functools.partial(coerce_value_for_pyarrow, policy=JSON_COERCION_POLICY)
    return project_coerced_fields(record, schema, coerce_child)
