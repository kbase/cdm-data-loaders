"""Expected PyArrow schema for 09_additional_properties_false_headers."""

import pyarrow as pa

EXPECTED_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False, metadata={"jsonschema_type": "string"}),
        pa.field("score", pa.int64(), nullable=True, metadata={"jsonschema_type": "integer"}),
    ]
)
