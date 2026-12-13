"""Expected PyArrow schema for 11_unrequired_non_nullable_header_missing."""

from typing import Final

import pyarrow as pa

EXPECTED_SCHEMA: Final = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False, metadata={"jsonschema_type": "string"}),
        pa.field("label", pa.string(), nullable=False, metadata={"jsonschema_type": "string"}),
    ]
)
