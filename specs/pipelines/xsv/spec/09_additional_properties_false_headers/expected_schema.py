"""Expected PyArrow schema for 09_additional_properties_false_headers."""

from typing import Final

import pyarrow as pa

EXPECTED_SCHEMA: Final = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False, metadata={"jsonschema_type": "string"}),
        pa.field("score", pa.int64(), nullable=True, metadata={"jsonschema_type": "integer"}),
    ]
)
