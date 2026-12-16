"""E9 fixture: empty field name in pa.Schema."""

from typing import Final

import pyarrow as pa

SCHEMA: Final = pa.schema([pa.field("", pa.string(), nullable=False)])
