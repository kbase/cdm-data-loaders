"""E1 fixture: input is a pa.Field rather than a pa.Schema."""

from typing import Final

import pyarrow as pa

SCHEMA: Final = pa.field("id", pa.string(), nullable=False)
