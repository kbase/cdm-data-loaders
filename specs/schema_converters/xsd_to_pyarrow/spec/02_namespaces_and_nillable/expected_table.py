"""Expected PyArrow table for 02_namespaces_and_nillable (xml_tag='entry')."""

from typing import Final

import pyarrow as pa
from expected_schema import EXPECTED_SCHEMA

EXPECTED_TABLE: Final = pa.Table.from_pylist(
    [
        {
            "_id": "e1",
            "label": {"_lang": "en"},
            "comment": [{"_type": "function"}, {"_type": "subunit", "text": "Homodimer"}],
        },
        {"_id": "e2", "title": "Normal Title"},
    ],
    schema=EXPECTED_SCHEMA,
)
