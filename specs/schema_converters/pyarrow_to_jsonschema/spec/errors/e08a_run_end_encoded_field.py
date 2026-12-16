"""E8 fixture: pa.run_end_encoded column."""

from typing import Final

import pyarrow as pa

SCHEMA: Final = pa.schema([pa.field("rle_status", pa.run_end_encoded(pa.int32(), pa.string()), nullable=False)])
