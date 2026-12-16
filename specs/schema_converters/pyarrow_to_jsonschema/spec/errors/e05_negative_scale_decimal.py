"""E5 fixture: decimal128 with negative scale."""

from typing import Final

import pyarrow as pa

SCHEMA: Final = pa.schema([pa.field("scaled_amount", pa.decimal128(6, -2), nullable=False)])
