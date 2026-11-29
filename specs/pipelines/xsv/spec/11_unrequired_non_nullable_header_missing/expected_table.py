"""Expected PyArrow table for 11_unrequired_non_nullable_header_missing."""

import pyarrow as pa
from expected_schema import EXPECTED_SCHEMA

EXPECTED_EMPTY_TABLE = pa.Table.from_pylist([], schema=EXPECTED_SCHEMA)
