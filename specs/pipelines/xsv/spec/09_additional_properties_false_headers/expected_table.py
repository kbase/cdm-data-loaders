"""Expected PyArrow tables for 09_additional_properties_false_headers."""

import pyarrow as pa
from expected_schema import EXPECTED_SCHEMA

EXPECTED_PADDED_TABLE = pa.Table.from_pylist(
    [
        {"id": "rec-1", "score": 10},
        {"id": "rec-2", "score": None},
    ],
    schema=EXPECTED_SCHEMA,
)

EXPECTED_EMPTY_TABLE = pa.Table.from_pylist([], schema=EXPECTED_SCHEMA)
