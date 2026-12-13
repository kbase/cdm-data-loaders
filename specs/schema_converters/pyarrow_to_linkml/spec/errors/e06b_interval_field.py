"""E6 fixture: pa.month_day_nano_interval column."""

from typing import Final

import pyarrow as pa

SCHEMA: Final = pa.schema([pa.field("window_span", pa.month_day_nano_interval(), nullable=False)])
