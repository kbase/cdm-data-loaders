"""Expected PyArrow schema for 12_headerless_unconstrained_embedded_header."""

from typing import Final

import pyarrow as pa

EXPECTED_SCHEMA: Final = pa.schema(
    [
        pa.field("locus", pa.string(), nullable=False, metadata={"jsonschema_type": "string"}),
        pa.field("product", pa.string(), nullable=True, metadata={"jsonschema_type": "string"}),
    ]
)
