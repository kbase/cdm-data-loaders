"""Expected PyArrow table for 13_repeated_header_lines_unconstrained."""

from typing import Final

import pyarrow as pa
from expected_schema import EXPECTED_SCHEMA

EXPECTED_TABLE: Final = pa.Table.from_pylist(
    [
        {"locus": "locus", "product": "product"},
    ],
    schema=EXPECTED_SCHEMA,
)
