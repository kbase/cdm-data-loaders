"""E7 fixture: pa.dense_union column."""

from typing import Final

import pyarrow as pa

SCHEMA: Final = pa.schema(
    [
        pa.field(
            "value_union",
            pa.dense_union([pa.field("as_int", pa.int64()), pa.field("as_str", pa.string())]),
            nullable=False,
        )
    ]
)
