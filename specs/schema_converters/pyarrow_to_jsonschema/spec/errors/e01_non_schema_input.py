"""E1 fixture: input is a pa.StructType rather than a pa.Schema."""

from typing import Final

import pyarrow as pa

SCHEMA: Final = pa.struct([pa.field("id", pa.string(), nullable=False)])
