"""Expected PyArrow schema for 12_headerless_unconstrained_embedded_header."""

import pyarrow as pa

EXPECTED_SCHEMA = pa.schema(
    [
        pa.field("locus", pa.string(), nullable=False, metadata={"jsonschema_type": "string"}),
        pa.field("product", pa.string(), nullable=True, metadata={"jsonschema_type": "string"}),
    ]
)
