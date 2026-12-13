"""E10 fixture: directly nested 2D list pa.list_(pa.list_(...))."""

from typing import Final

import pyarrow as pa

SCHEMA: Final = pa.schema([pa.field("matrix", pa.list_(pa.list_(pa.int64())), nullable=False)])
