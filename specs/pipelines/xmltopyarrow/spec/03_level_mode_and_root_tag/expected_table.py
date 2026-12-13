"""Expected PyArrow tables for 03_level_mode_and_root_tag."""

from typing import Final

import pyarrow as pa
from expected_schema import EXPECTED_RETRACTION_SCHEMA, EXPECTED_SCHEMA

EXPECTED_TABLE: Final = pa.Table.from_pylist(
    [
        {"pmid": "10001", "title": "CRISPR Defense Systems", "pages": 12},
        {"pmid": "10002", "title": "Metagenomic Binning", "pages": None},
    ],
    schema=EXPECTED_SCHEMA,
)

EXPECTED_RETRACTION_TABLE: Final = pa.Table.from_pylist(
    [
        {"pmid": "09999", "reason": "Contaminated reagent batch"},
    ],
    schema=EXPECTED_RETRACTION_SCHEMA,
)

EXPECTED_TABLES: Final = {
    "article": EXPECTED_TABLE,
    "retraction": EXPECTED_RETRACTION_TABLE,
}
