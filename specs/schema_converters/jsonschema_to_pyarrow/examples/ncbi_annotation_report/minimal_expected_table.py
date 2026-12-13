"""Expected PyArrow table for minimal real-world example ncbi_annotation_report."""

from typing import Final

import pyarrow as pa
from expected_schema import EXPECTED_SCHEMA

EXPECTED_TABLE: Final = pa.Table.from_pylist(
    [
        {"total_count": 1},
    ],
    schema=EXPECTED_SCHEMA,
)
