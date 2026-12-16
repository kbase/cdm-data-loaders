"""Expected PyArrow table for 12_headerless_unconstrained_embedded_header."""

from typing import Final

import pyarrow as pa
from expected_schema import EXPECTED_SCHEMA

EXPECTED_TABLE: Final = pa.Table.from_pylist(
    [
        {"locus": "locus", "product": "product"},
        {"locus": "L001", "product": "kinase"},
        {"locus": "L002", "product": None},
    ],
    schema=EXPECTED_SCHEMA,
)
