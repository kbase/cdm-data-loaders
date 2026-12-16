"""Expected PyArrow tables for 08_header_divergence_and_alignment."""

from typing import Final

import pyarrow as pa
from expected_schema import EXPECTED_SCHEMA

EXPECTED_PADDED_TABLE: Final = pa.Table.from_pylist(
    [
        {"id": "rec-1", "score": 10, "bonus": 5},
        {"id": "rec-2", "score": 20, "bonus": None},
    ],
    schema=EXPECTED_SCHEMA,
)

EXPECTED_EMPTY_TABLE: Final = pa.Table.from_pylist([], schema=EXPECTED_SCHEMA)
