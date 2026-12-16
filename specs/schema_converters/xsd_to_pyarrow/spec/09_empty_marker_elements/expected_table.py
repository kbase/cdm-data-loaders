"""Expected PyArrow table for 09_empty_marker_elements (xml_tag='book')."""

from typing import Final

import pyarrow as pa
from expected_schema import EXPECTED_SCHEMA

EXPECTED_TABLE: Final = pa.Table.from_pylist(
    [
        {"title": "In-Process Book", "BookInProcess": "", "flag": ["", ""]},
        {"title": "Completed Book"},
    ],
    schema=EXPECTED_SCHEMA,
)
