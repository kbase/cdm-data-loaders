"""Expected PyArrow schema for 13_repeated_header_lines_unconstrained."""

import pyarrow as pa

EXPECTED_SCHEMA = pa.schema(
    [
        pa.field("locus", pa.string(), nullable=False, metadata={"jsonschema_type": "string"}),
        pa.field("product", pa.string(), nullable=True, metadata={"jsonschema_type": "string"}),
    ]
)
