"""Expected PyArrow table for 06_context_dependent_paths (xml_tag='root')."""

from typing import Final

import pyarrow as pa
from expected_schema import EXPECTED_SCHEMA

EXPECTED_TABLE: Final = pa.Table.from_pylist(
    [
        {
            "left": {"node": {"leaf": "l1"}},
            "right": {"node": {"leaf": [{"__text": "r1"}, {"_lang": "en", "__text": "r2"}]}},
        },
    ],
    schema=EXPECTED_SCHEMA,
)
