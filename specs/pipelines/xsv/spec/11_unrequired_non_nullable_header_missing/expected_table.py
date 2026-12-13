"""Expected PyArrow table for 11_unrequired_non_nullable_header_missing."""

from typing import Final

import pyarrow as pa
from expected_schema import EXPECTED_SCHEMA

EXPECTED_EMPTY_TABLE: Final = pa.Table.from_pylist([], schema=EXPECTED_SCHEMA)
