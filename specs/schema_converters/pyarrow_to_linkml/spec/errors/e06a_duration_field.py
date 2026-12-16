"""E6 fixture: pa.duration column."""

from typing import Final

import pyarrow as pa

SCHEMA: Final = pa.schema([pa.field("elapsed", pa.duration("us"), nullable=False)])
