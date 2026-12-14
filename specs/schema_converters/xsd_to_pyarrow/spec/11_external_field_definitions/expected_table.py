"""Expected PyArrow table for external field definitions."""

import pyarrow as pa
from expected_schema import EXPECTED_SCHEMA

EXPECTED_TABLE = pa.Table.from_pylist(
    [
        {
            "_id": "entry-1",
            "name": "Example",
            "primary": {"value": "first"},
            "secondary": {"value": "second"},
        }
    ],
    schema=EXPECTED_SCHEMA,
)
