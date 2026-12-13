"""Expected PyArrow schema for 10_unrequired_header_divergence."""

from typing import Final

import pyarrow as pa

EXPECTED_SCHEMA: Final = pa.schema(
    [
        pa.field("col_a", pa.int64(), nullable=True, metadata={"jsonschema_type": "integer"}),
        pa.field("col_b", pa.string(), nullable=True, metadata={"jsonschema_type": "string"}),
    ]
)
