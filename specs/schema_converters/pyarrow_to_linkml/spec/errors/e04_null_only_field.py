"""E4 fixture: standalone pa.null() column."""

from typing import Final

import pyarrow as pa

SCHEMA: Final = pa.schema([pa.field("nothing", pa.null(), nullable=True)])
