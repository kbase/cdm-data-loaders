"""E9 fixture: whitespace-only field name in pa.Schema."""

from typing import Final

import pyarrow as pa

SCHEMA: Final = pa.schema([pa.field("   ", pa.int64(), nullable=False)])
