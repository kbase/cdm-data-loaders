"""Tests for before-and-after PyArrow transform example serialization."""

import json
from datetime import UTC, date, datetime
from decimal import Decimal

import pyarrow as pa
import pytest

from docs_macros.specs.transform_examples import table_rows_block, table_schema_block

pytestmark = pytest.mark.docs


def test_table_example_blocks_pass_nested_scalars_and_metadata() -> None:
    """Serialize nested values, temporal scalars, decimals, binary, and schema metadata."""
    item_type = pa.struct(
        [
            pa.field("day", pa.date32()),
            pa.field("observed", pa.timestamp("us", tz="UTC")),
            pa.field("score", pa.decimal128(6, 2)),
            pa.field("payload", pa.binary()),
            pa.field("fixed", pa.binary(2)),
        ],
    )
    schema = pa.schema(
        [pa.field("items", pa.list_(item_type), metadata={"source": "spec"})],
        metadata={"dataset": "example"},
    )
    table = pa.Table.from_arrays(
        [
            pa.array(
                [
                    [
                        {
                            "day": date(2024, 2, 29),
                            "observed": datetime(2024, 2, 29, 12, 30, tzinfo=UTC),
                            "score": Decimal("12.50"),
                            "payload": b"\xff\x00",
                            "fixed": b"ab",
                        },
                    ],
                    None,
                    [],
                ],
                type=pa.list_(item_type),
            ),
        ],
        schema=schema,
    )

    schema_block = table_schema_block(table, title="Before schema")
    rows_block = table_rows_block(table, title="Before rows")
    rows = json.loads(rows_block.content)

    assert schema_block.title == "Before schema"
    assert "source: 'spec'" in schema_block.content
    assert "dataset: 'example'" in schema_block.content
    assert rows[0]["items"][0] == {
        "day": "2024-02-29",
        "observed": "2024-02-29T12:30:00+00:00",
        "score": "12.50",
        "payload": "/wA=",
        "fixed": "YWI=",
    }
    assert rows[1] == {"items": None}
    assert rows[2] == {"items": []}


def test_table_rows_block_pass_empty_table() -> None:
    """Serialize an empty table as an empty JSON array."""
    table = pa.Table.from_arrays(
        [pa.chunked_array([], type=pa.string())],
        schema=pa.schema([pa.field("col", pa.string())]),
    )
    assert json.loads(table_rows_block(table, title="Rows").content) == []
