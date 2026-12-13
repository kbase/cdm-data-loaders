"""E8 fixture: Arrow extension type column (pa.uuid())."""

from typing import Final

import pyarrow as pa

SCHEMA: Final = pa.schema([pa.field("record_uuid", pa.uuid(), nullable=False)])
