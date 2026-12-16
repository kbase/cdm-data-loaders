"""Expected PyArrow schema for 08_header_divergence_and_alignment."""

from typing import Final

import pyarrow as pa

EXPECTED_SCHEMA: Final = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False, metadata={"jsonschema_type": "string"}),
        pa.field("score", pa.int64(), nullable=False, metadata={"jsonschema_type": "integer"}),
        pa.field("bonus", pa.int64(), nullable=True, metadata={"jsonschema_type": "integer"}),
    ]
)
