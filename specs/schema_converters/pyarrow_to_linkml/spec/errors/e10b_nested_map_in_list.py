"""E10 fixture: list containing map elements pa.list_(pa.map_(...))."""

from typing import Final

import pyarrow as pa

SCHEMA: Final = pa.schema(
    [
        pa.field(
            "map_batches",
            pa.list_(pa.map_(pa.string(), pa.int64())),
            nullable=False,
        )
    ]
)
