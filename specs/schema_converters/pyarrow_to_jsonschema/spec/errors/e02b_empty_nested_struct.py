"""E2 fixture: nested pa.struct has zero child fields."""

from typing import Final

import pyarrow as pa

SCHEMA: Final = pa.schema([pa.field("empty_meta", pa.struct([]), nullable=False)])
