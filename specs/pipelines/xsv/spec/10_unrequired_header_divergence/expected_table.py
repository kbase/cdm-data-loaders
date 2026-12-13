"""Expected PyArrow tables for 10_unrequired_header_divergence."""

from typing import Final

import pyarrow as pa
from expected_schema import EXPECTED_SCHEMA

EXPECTED_PADDED_TRIMMED_TABLE: Final = pa.Table.from_pylist(
    [
        {"col_a": 10, "col_b": "alpha"},
        {"col_a": 20, "col_b": "beta"},
    ],
    schema=EXPECTED_SCHEMA,
)

EXPECTED_EMPTY_TABLE: Final = pa.Table.from_pylist([], schema=EXPECTED_SCHEMA)
