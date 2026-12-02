"""Tests for `cdm_data_loaders.core.transforms.xsv_transforms`."""

import io
import logging
from collections.abc import Mapping
from datetime import UTC, date, datetime
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from frozendict import frozendict
from pydantic import ValidationError

from cdm_data_loaders.core.transforms.xsv_transforms import (
    preferred_prefix,
    regex_replace,
    split_column_to_list,
    split_regex_parse,
)


def _single_col_table(column: pa.Array | pa.ChunkedArray, name: str = "col") -> pa.Table:
    """Wrap a single Arrow array or chunked array into a 1-column ``pa.Table``."""
    return pa.Table.from_arrays([column], names=[name])


@pytest.mark.parametrize(
    ("column", "prefix", "expected"),
    [
        pytest.param(
            pa.array(["9606", None, "", "NCBITaxon:9606"], type=pa.string()),
            "ncbitaxon",
            pa.array(["NCBITaxon:9606", None, "", "NCBITaxon:NCBITaxon:9606"], type=pa.string()),
            id="string_array_stylized_prefix_null_empty_and_existing_prefix",
        ),
        pytest.param(
            pa.chunked_array([["12345", None], ["", "67890"]], type=pa.string()),
            "PMID",
            pa.chunked_array([["pubmed:12345", None], ["", "pubmed:67890"]], type=pa.string()),
            id="string_chunked_array_synonym_prefix",
        ),
        pytest.param(
            pa.array(["GCF_000005845.2", "s__Escherichia coli"], type=pa.string()),
            "gtdb",
            pa.array(["gtdb:GCF_000005845.2", "gtdb:s__Escherichia coli"], type=pa.string()),
            id="string_array_canonical_prefix_without_stylized_form",
        ),
        pytest.param(
            pa.array(["GCA_000001405.15", None], type=pa.string()),
            "ncbi.assembly",
            pa.array(["ncbi.assembly:GCA_000001405.15", None], type=pa.string()),
            id="string_array_dotted_canonical_prefix",
        ),
        pytest.param(
            pa.array(["GO:0008150", "", None], type=pa.large_string()),
            "go",
            pa.array(["GO:GO:0008150", "", None], type=pa.large_string()),
            id="large_string_array_preserves_type",
        ),
        pytest.param(
            pa.chunked_array([["15377", ""], [None, "17230"]], type=pa.large_string()),
            "chebi",
            pa.chunked_array([["CHEBI:15377", ""], [None, "CHEBI:17230"]], type=pa.large_string()),
            id="large_string_chunked_array_preserves_type",
        ),
        pytest.param(
            pa.array(["P12345", "", None], type=pa.string_view()),
            "UniProtKB",
            pa.array(["uniprot:P12345", "", None], type=pa.string_view()),
            id="string_view_array_preserves_type",
        ),
        pytest.param(
            pa.chunked_array([["P12345", ""], [None]], type=pa.string_view()),
            "uniprot",
            pa.chunked_array([["uniprot:P12345", ""], [None]], type=pa.string_view()),
            id="string_view_chunked_array_preserves_type",
        ),
        pytest.param(
            pa.array([562, 0, -1, None], type=pa.int64()),
            "ncbitaxon",
            pa.array(["NCBITaxon:562", "NCBITaxon:0", "NCBITaxon:-1", None], type=pa.string()),
            id="int64_array_casts_to_string",
        ),
        pytest.param(
            pa.array([1, -2, None], type=pa.int8()),
            "pubmed",
            pa.array(["pubmed:1", "pubmed:-2", None], type=pa.string()),
            id="int8_array_casts_to_string",
        ),
        pytest.param(
            pa.chunked_array([[10, None], [20, 0]], type=pa.uint32()),
            "PMID",
            pa.chunked_array([["pubmed:10", None], ["pubmed:20", "pubmed:0"]], type=pa.string()),
            id="uint32_chunked_array_casts_to_string",
        ),
        pytest.param(
            pa.array([], type=pa.string()),
            "gtdb",
            pa.array([], type=pa.string()),
            id="empty_string_array",
        ),
        pytest.param(
            pa.array([None, None], type=pa.string()),
            "gtdb",
            pa.array([None, None], type=pa.string()),
            id="all_null_string_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.string()),
            "gtdb",
            pa.chunked_array([], type=pa.string()),
            id="zero_chunk_string_chunked_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.large_string()),
            "gtdb",
            pa.chunked_array([], type=pa.large_string()),
            id="zero_chunk_large_string_chunked_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.string_view()),
            "gtdb",
            pa.chunked_array([], type=pa.string_view()),
            id="zero_chunk_string_view_chunked_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.int64()),
            "ncbitaxon",
            pa.chunked_array([], type=pa.string()),
            id="zero_chunk_int64_chunked_array",
        ),
    ],
)
def test_preferred_prefix_scalar_columns(
    column: pa.Array | pa.ChunkedArray,
    prefix: str,
    expected: pa.Array | pa.ChunkedArray,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Apply preferred Bioregistry prefixes across scalar string and integer table columns."""
    table = _single_col_table(column)
    expected_table = _single_col_table(expected)
    result = preferred_prefix(table, "col", prefix)
    result.validate(full=True)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()
    if isinstance(expected, pa.ChunkedArray):
        assert result.column("col").num_chunks == expected.num_chunks
    assert caplog.records == []


@pytest.mark.parametrize(
    ("column", "prefix", "expected"),
    [
        pytest.param(
            pa.array([["111", "", None], None, [], ["222"]], type=pa.list_(pa.string())),
            "PMID",
            pa.array([["pubmed:111", "", None], None, [], ["pubmed:222"]], type=pa.list_(pa.string())),
            id="list_string_array",
        ),
        pytest.param(
            pa.chunked_array(
                [[["111", ""], None], [[], ["222", None]]],
                type=pa.list_(pa.string()),
            ),
            "PMID",
            pa.chunked_array(
                [[["pubmed:111", ""], None], [[], ["pubmed:222", None]]],
                type=pa.list_(pa.string()),
            ),
            id="list_string_chunked_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.list_(pa.string())),
            "pubmed",
            pa.chunked_array([], type=pa.list_(pa.string())),
            id="zero_chunk_list_string_chunked_array",
        ),
        pytest.param(
            pa.array([[562, None, 0], None, []], type=pa.list_(pa.int64())),
            "ncbitaxon",
            pa.array([["NCBITaxon:562", None, "NCBITaxon:0"], None, []], type=pa.list_(pa.string())),
            id="list_int64_array",
        ),
        pytest.param(
            pa.chunked_array([[[1, 2], None], [[], [3]]], type=pa.list_(pa.int64())),
            "pubmed",
            pa.chunked_array([[["pubmed:1", "pubmed:2"], None], [[], ["pubmed:3"]]], type=pa.list_(pa.string())),
            id="list_int64_chunked_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.list_(pa.int64())),
            "pubmed",
            pa.chunked_array([], type=pa.list_(pa.string())),
            id="zero_chunk_list_int64_chunked_array",
        ),
        pytest.param(
            pa.array([["a", ""], None, ["b"]], type=pa.large_list(pa.large_string())).slice(1, 2),
            "gtdb",
            pa.array([None, ["gtdb:b"]], type=pa.large_list(pa.large_string())),
            id="sliced_large_list_large_string_array",
        ),
        pytest.param(
            pa.array(
                [[10, 20], None, [30, 40]],
                type=pa.list_(pa.field("elem", pa.int64(), nullable=False, metadata={"k": "v"}), 2),
            ).slice(1, 2),
            "ncbitaxon",
            pa.array(
                [None, ["NCBITaxon:30", "NCBITaxon:40"]],
                type=pa.list_(pa.field("elem", pa.string(), nullable=False, metadata={"k": "v"}), 2),
            ),
            id="sliced_fixed_size_list_preserves_field_metadata",
        ),
        pytest.param(
            pa.array([[], None, []], type=pa.list_(pa.int64(), 0)).slice(1, 2),
            "pubmed",
            pa.array([None, []], type=pa.list_(pa.string(), 0)),
            id="zero_size_fixed_size_list_with_nulls",
        ),
        pytest.param(
            pa.ListArray.from_arrays(
                [0, 2, 4, 5],
                ["a", "", "x", "y", "c"],
                mask=pa.array([False, True, False]),
            ),
            "gtdb",
            pa.array([["gtdb:a", ""], None, ["gtdb:c"]], type=pa.list_(pa.string())),
            id="masked_nonempty_null_list_slot",
        ),
        pytest.param(
            pa.array([["a", ""], None, ["b"]], type=pa.list_view(pa.string())).slice(1, 2),
            "gtdb",
            pa.array([None, ["gtdb:b"]], type=pa.list_view(pa.string())),
            id="sliced_list_view_string_array",
        ),
        pytest.param(
            pa.array([[10, 20], None, [], [30]], type=pa.large_list_view(pa.int64())).slice(1, 3),
            "pubmed",
            pa.array([None, [], ["pubmed:30"]], type=pa.large_list_view(pa.string())),
            id="sliced_large_list_view_int64_array",
        ),
        pytest.param(
            pa.array([[["111", ""], None], None, [["222"]]], type=pa.list_(pa.list_(pa.string()))),
            "PMID",
            pa.array([[["pubmed:111", ""], None], None, [["pubmed:222"]]], type=pa.list_(pa.list_(pa.string()))),
            id="nested_list_list_string_array",
        ),
        pytest.param(
            pa.array(
                [[[10, 20], None], None, [[30, 40]]],
                type=pa.large_list(pa.list_(pa.field("elem", pa.int64(), nullable=False, metadata={"k": "v"}), 2)),
            ).slice(1, 2),
            "ncbitaxon",
            pa.array(
                [None, [["NCBITaxon:30", "NCBITaxon:40"]]],
                type=pa.large_list(pa.list_(pa.field("elem", pa.string(), nullable=False, metadata={"k": "v"}), 2)),
            ),
            id="sliced_large_list_fixed_size_list_int64_preserves_metadata",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.list_(pa.list_(pa.int64()))),
            "pubmed",
            pa.chunked_array([], type=pa.list_(pa.list_(pa.string()))),
            id="zero_chunk_nested_list_int64_chunked_array",
        ),
    ],
)
def test_preferred_prefix_list_columns(
    column: pa.Array | pa.ChunkedArray,
    prefix: str,
    expected: pa.Array | pa.ChunkedArray,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Apply preferred Bioregistry prefixes across list and list-view table columns."""
    table = _single_col_table(column)
    expected_table = _single_col_table(expected)
    result = preferred_prefix(table, "col", prefix)
    result.validate(full=True)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()
    if isinstance(expected, pa.ChunkedArray):
        assert result.column("col").num_chunks == expected.num_chunks
    assert caplog.records == []


@pytest.mark.parametrize(
    ("column", "prefix", "field_path", "expected", "check_parquet"),
    [
        pytest.param(
            pa.array(
                [{"id": 562, "label": "E. coli"}, None, {"id": 9606, "label": "Human"}],
                type=pa.struct(
                    [
                        pa.field("id", pa.int64(), nullable=False, metadata={"ns": "ncbi"}),
                        pa.field("label", pa.string(), nullable=False),
                    ]
                ),
            ),
            "ncbitaxon",
            "id",
            pa.array(
                [{"id": "NCBITaxon:562", "label": "E. coli"}, None, {"id": "NCBITaxon:9606", "label": "Human"}],
                type=pa.struct(
                    [
                        pa.field("id", pa.string(), nullable=False, metadata={"ns": "ncbi"}),
                        pa.field("label", pa.string(), nullable=False),
                    ]
                ),
            ),
            True,
            id="struct_non_nullable_int_field_with_parent_nulls",
        ),
        pytest.param(
            pa.array(
                [{"nested": {"ids": [10, None]}}, {"nested": None}, None],
                type=pa.struct(
                    [
                        pa.field(
                            "nested",
                            pa.struct([pa.field("ids", pa.list_(pa.int64()))]),
                        )
                    ]
                ),
            ),
            "PMID",
            ("nested", "ids"),
            pa.array(
                [{"nested": {"ids": ["pubmed:10", None]}}, {"nested": None}, None],
                type=pa.struct(
                    [
                        pa.field(
                            "nested",
                            pa.struct([pa.field("ids", pa.list_(pa.string()))]),
                        )
                    ]
                ),
            ),
            True,
            id="nested_struct_list_int64_field_path",
        ),
        pytest.param(
            pa.chunked_array(
                [
                    [[{"ncbi_rank_list": "d__Archaea", "percent": 62.5}, None], None],
                    [[], [{"ncbi_rank_list": "", "percent": 100.0}]],
                ],
                type=pa.list_(pa.struct([pa.field("ncbi_rank_list", pa.string()), pa.field("percent", pa.float64())])),
            ),
            "gtdb",
            "ncbi_rank_list",
            pa.chunked_array(
                [
                    [[{"ncbi_rank_list": "gtdb:d__Archaea", "percent": 62.5}, None], None],
                    [[], [{"ncbi_rank_list": "", "percent": 100.0}]],
                ],
                type=pa.list_(pa.struct([pa.field("ncbi_rank_list", pa.string()), pa.field("percent", pa.float64())])),
            ),
            True,
            id="multichunk_list_of_structs_string_field",
        ),
        pytest.param(
            pa.array(
                [[{"id": "skip"}], [{"id": "1"}, None], None],
                type=pa.list_(pa.struct([pa.field("id", pa.string_view())])),
            ).slice(1, 2),
            "PMID",
            "id",
            pa.array(
                [[{"id": "pubmed:1"}, None], None],
                type=pa.list_(pa.struct([pa.field("id", pa.string_view())])),
            ),
            False,
            id="sliced_list_of_structs_string_view",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.list_(pa.struct([pa.field("id", pa.int64())]))),
            "ncbitaxon",
            "id",
            pa.chunked_array([], type=pa.list_(pa.struct([pa.field("id", pa.string())]))),
            True,
            id="zero_chunk_list_of_structs_int64",
        ),
        pytest.param(
            pa.array(
                [[(2, "b"), (10, "a")], None],
                type=pa.map_(pa.int64(), pa.string(), keys_sorted=True),
            ),
            "PMID",
            "key",
            pa.array(
                [[("pubmed:2", "b"), ("pubmed:10", "a")], None],
                type=pa.map_(pa.string(), pa.string(), keys_sorted=False),
            ),
            True,
            id="sorted_map_key_transform_clears_keys_sorted",
        ),
        pytest.param(
            pa.array(
                [[(2, "100"), (10, "")], None],
                type=pa.map_(pa.int64(), pa.string(), keys_sorted=True),
            ),
            "PMID",
            "value",
            pa.array(
                [[(2, "pubmed:100"), (10, "")], None],
                type=pa.map_(pa.int64(), pa.string(), keys_sorted=True),
            ),
            True,
            id="sorted_map_value_transform_preserves_keys_sorted",
        ),
        pytest.param(
            pa.array(
                [[("k1", {"id": 562}), ("k2", None)], None],
                type=pa.map_(
                    pa.field("k", pa.string(), nullable=False),
                    pa.field("v", pa.struct([pa.field("id", pa.int64())])),
                ),
            ),
            "ncbitaxon",
            ("v", "id"),
            pa.array(
                [[("k1", {"id": "NCBITaxon:562"}), ("k2", None)], None],
                type=pa.map_(
                    pa.field("k", pa.string(), nullable=False),
                    pa.field("v", pa.struct([pa.field("id", pa.string())])),
                ),
            ),
            True,
            id="custom_named_map_with_nested_struct_field_path",
        ),
        pytest.param(
            pa.array([], type=pa.map_(pa.string(), pa.int64())),
            "ncbitaxon",
            "value",
            pa.array([], type=pa.map_(pa.string(), pa.string())),
            True,
            id="zero_row_map_array",
        ),
    ],
)
def test_preferred_prefix_nested_field_path(
    column: pa.Array | pa.ChunkedArray,
    prefix: str,
    field_path: str | tuple[str, ...],
    expected: pa.Array | pa.ChunkedArray,
    check_parquet: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Apply preferred Bioregistry prefixes along nested struct, list, and map table paths."""
    table = _single_col_table(column)
    expected_table = _single_col_table(expected)
    column_path = ("col", field_path) if isinstance(field_path, str) else ("col", *field_path)
    result = preferred_prefix(table, column_path, prefix)
    result.validate(full=True)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()
    if isinstance(expected, pa.ChunkedArray):
        assert result.column("col").num_chunks == expected.num_chunks
    if check_parquet:
        buf = io.BytesIO()
        pq.write_table(result, buf)
        buf.seek(0)
        roundtripped = pq.read_table(buf)
        roundtripped.validate(full=True)
        assert roundtripped.to_pylist() == expected_table.to_pylist()
    assert caplog.records == []


@pytest.mark.parametrize(
    ("table", "column_name", "prefix", "output_column", "expected"),
    [
        pytest.param(
            pa.table(
                {
                    "id": pa.array([562, 9606], type=pa.int64()),
                    "label": pa.array(["E. coli", "Human"], type=pa.string()),
                },
                schema=pa.schema(
                    [
                        pa.field("id", pa.int64(), nullable=False, metadata={"src": "ncbi"}),
                        pa.field("label", pa.string(), nullable=False),
                    ],
                    metadata={"source": "gtdb"},
                ),
            ),
            ("id",),
            "ncbitaxon",
            None,
            pa.table(
                {
                    "id": pa.array(["NCBITaxon:562", "NCBITaxon:9606"], type=pa.string()),
                    "label": pa.array(["E. coli", "Human"], type=pa.string()),
                },
                schema=pa.schema(
                    [
                        pa.field("id", pa.string(), nullable=False, metadata={"src": "ncbi"}),
                        pa.field("label", pa.string(), nullable=False),
                    ],
                    metadata={"source": "gtdb"},
                ),
            ),
            id="overwrite_preserves_table_and_field_metadata",
        ),
        pytest.param(
            pa.table(
                {
                    "id": pa.array([562, None], type=pa.int64()),
                    "label": pa.array(["E. coli", "Human"], type=pa.string()),
                },
                schema=pa.schema(
                    [pa.field("id", pa.int64(), nullable=True), pa.field("label", pa.string())], metadata={"k": "v"}
                ),
            ),
            "id",
            "ncbitaxon",
            "id_curie",
            pa.table(
                {
                    "id": pa.array([562, None], type=pa.int64()),
                    "label": pa.array(["E. coli", "Human"], type=pa.string()),
                    "id_curie": pa.array(["NCBITaxon:562", None], type=pa.string()),
                },
                schema=pa.schema(
                    [
                        pa.field("id", pa.int64(), nullable=True),
                        pa.field("label", pa.string()),
                        pa.field("id_curie", pa.string(), nullable=True),
                    ],
                    metadata={"k": "v"},
                ),
            ),
            id="root_output_column_appends_new_column",
        ),
        pytest.param(
            pa.table(
                {
                    "hits": pa.array(
                        [[{"taxid": 562, "score": 1.0}], None],
                        type=pa.list_(
                            pa.struct([pa.field("taxid", pa.int64(), nullable=False), pa.field("score", pa.float64())])
                        ),
                    )
                }
            ),
            ("hits", "taxid"),
            "ncbitaxon",
            "taxid_curie",
            pa.table(
                {
                    "hits": pa.array(
                        [[{"taxid": 562, "score": 1.0, "taxid_curie": "NCBITaxon:562"}], None],
                        type=pa.list_(
                            pa.struct(
                                [
                                    pa.field("taxid", pa.int64(), nullable=False),
                                    pa.field("score", pa.float64()),
                                    pa.field("taxid_curie", pa.string(), nullable=False),
                                ]
                            )
                        ),
                    )
                }
            ),
            id="nested_output_column_appends_struct_sibling",
        ),
    ],
)
def test_preferred_prefix_table_metadata_and_output_column(
    table: pa.Table,
    column_name: str | tuple[str, ...],
    prefix: str,
    output_column: str | None,
    expected: pa.Table,
) -> None:
    """Preserve table metadata and support output_column at table root and inside nested structs."""
    result = preferred_prefix(table, column_name, prefix, output_column=output_column)
    result.validate(full=True)
    assert result.schema.equals(expected.schema, check_metadata=True)
    assert result.to_pylist() == expected.to_pylist()


@pytest.mark.parametrize(
    ("column", "prefix", "expected"),
    [
        pytest.param(
            pa.array(["val1", "", None], type=pa.string()),
            "custom_unregistered_ns",
            pa.array(["custom_unregistered_ns:val1", "", None], type=pa.string()),
            id="string_array_unmatched_prefix",
        ),
        pytest.param(
            pa.chunked_array([[[1, None], None], [[2]]], type=pa.list_(pa.int64())),
            "custom_unregistered_ns",
            pa.chunked_array(
                [[["custom_unregistered_ns:1", None], None], [["custom_unregistered_ns:2"]]],
                type=pa.list_(pa.string()),
            ),
            id="list_int64_chunked_array_unmatched_prefix",
        ),
    ],
)
def test_preferred_prefix_unmatched_prefix(
    column: pa.Array | pa.ChunkedArray,
    prefix: str,
    expected: pa.Array | pa.ChunkedArray,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Fall back to the given prefix and emit an error log when Bioregistry has no match."""
    caplog.set_level(logging.ERROR, logger="cdm_data_loaders.core.transforms.xsv_transforms")
    result = preferred_prefix(_single_col_table(column), "col", prefix)
    result.validate(full=True)
    expected_table = _single_col_table(expected)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()
    assert len(caplog.records) == 1
    assert caplog.records[0].levelname == "ERROR"
    assert prefix in caplog.records[0].message


@pytest.mark.parametrize(
    ("table", "column_name", "prefix", "output_column", "exc_type", "match"),
    [
        pytest.param(
            {"col": ["a", "b"]},
            "col",
            "gtdb",
            None,
            ValidationError,
            "Input should be an instance of Table",
            id="python_dict_table",
        ),
        pytest.param(
            None,
            "col",
            "",
            None,
            ValidationError,
            "Input should be an instance of Table",
            id="none_table_validated_before_blank_prefix",
        ),
        pytest.param(
            _single_col_table(pa.array([1.5], type=pa.float64())),
            "col",
            "gtdb",
            None,
            TypeError,
            "Unsupported column data type: double",
            id="float64_column",
        ),
        pytest.param(
            _single_col_table(pa.array([True], type=pa.bool_())),
            "col",
            "gtdb",
            None,
            TypeError,
            "Unsupported column data type: bool",
            id="bool_column",
        ),
        pytest.param(
            _single_col_table(pa.array([None], type=pa.null())),
            "col",
            "gtdb",
            None,
            TypeError,
            "Unsupported column data type: null",
            id="null_column",
        ),
        pytest.param(
            _single_col_table(pa.array([b"x"], type=pa.binary())),
            "col",
            "gtdb",
            None,
            TypeError,
            "Unsupported column data type: binary",
            id="binary_column",
        ),
        pytest.param(
            _single_col_table(pa.array([[1.5]], type=pa.list_(pa.float64()))),
            "col",
            "gtdb",
            None,
            TypeError,
            "Unsupported column data type:",
            id="list_float64_column",
        ),
        pytest.param(
            _single_col_table(pa.array([[[1.5]]], type=pa.list_(pa.list_(pa.float64())))),
            "col",
            "gtdb",
            None,
            TypeError,
            "Unsupported column data type:",
            id="nested_list_float64_column",
        ),
        pytest.param(
            _single_col_table(pa.array([{"id": "123"}], type=pa.struct([pa.field("id", pa.string())]))),
            "col",
            "gtdb",
            None,
            TypeError,
            "Unsupported column data type:",
            id="struct_column_without_nested_path",
        ),
        pytest.param(
            _single_col_table(pa.array([[("id", "123")]], type=pa.map_(pa.string(), pa.string()))),
            "col",
            "gtdb",
            None,
            TypeError,
            "Unsupported column data type:",
            id="map_column_without_nested_path",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            None,
            None,
            ValidationError,
            "Input should be a valid string",
            id="none_prefix",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            123,
            None,
            ValidationError,
            "Input should be a valid string",
            id="int_prefix",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            b"gtdb",
            None,
            ValidationError,
            "Input should be a valid string",
            id="bytes_prefix",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            "",
            None,
            ValidationError,
            r"String should match pattern '\\S'",
            id="empty_prefix",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            "   ",
            None,
            ValidationError,
            r"String should match pattern '\\S'",
            id="whitespace_prefix",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            123,
            "gtdb",
            None,
            ValidationError,
            "Input should be a valid string",
            id="int_column_name",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            b"col",
            "gtdb",
            None,
            ValidationError,
            "Input should be a valid string",
            id="bytes_column_name",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "",
            "gtdb",
            None,
            ValidationError,
            r"String should match pattern '\\S'",
            id="empty_column_name",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "   ",
            "gtdb",
            None,
            ValidationError,
            r"String should match pattern '\\S'",
            id="whitespace_column_name",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            (),
            "gtdb",
            None,
            ValidationError,
            "Value should have at least 1 item after validation",
            id="empty_sequence_column_name",
        ),
        pytest.param(
            _single_col_table(pa.array([{"id": "1"}], type=pa.struct([pa.field("id", pa.string())]))),
            ("col", " "),
            "gtdb",
            None,
            ValidationError,
            r"String should match pattern '\\S'",
            id="blank_segment_in_column_name",
        ),
        pytest.param(
            _single_col_table(pa.array([{"id": "1"}], type=pa.struct([pa.field("id", pa.string())]))),
            ("col", 1),
            "gtdb",
            None,
            ValidationError,
            "Input should be a valid string",
            id="non_str_segment_in_column_name",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "missing",
            "gtdb",
            None,
            KeyError,
            "Column 'missing' not found in table schema",
            id="missing_root_column",
        ),
        pytest.param(
            _single_col_table(pa.array([{"id": "1"}], type=pa.struct([pa.field("id", pa.string())]))),
            ("col", "missing"),
            "gtdb",
            None,
            KeyError,
            "Field 'missing' not found in struct type",
            id="missing_struct_field",
        ),
        pytest.param(
            _single_col_table(pa.array([[("a", "1")]], type=pa.map_(pa.string(), pa.string()))),
            ("col", "missing"),
            "gtdb",
            None,
            KeyError,
            "Field 'missing' not found in map type",
            id="missing_map_field",
        ),
        pytest.param(
            _single_col_table(pa.array([{"id": "1"}], type=pa.struct([pa.field("id", pa.string())]))),
            ("col", "id", "sub"),
            "gtdb",
            None,
            TypeError,
            "Cannot traverse field 'sub' into string",
            id="traverse_into_scalar_field",
        ),
        pytest.param(
            _single_col_table(pa.array([{"pct": 1.5}], type=pa.struct([pa.field("pct", pa.float64())]))),
            ("col", "pct"),
            "gtdb",
            None,
            TypeError,
            "Unsupported column data type:",
            id="unsupported_leaf_type_in_struct",
        ),
        pytest.param(
            _single_col_table(pa.array(["1"], type=pa.string())),
            "col",
            "gtdb",
            "   ",
            ValidationError,
            r"String should match pattern '\\S'",
            id="blank_output_column",
        ),
        pytest.param(
            _single_col_table(pa.array(["1"], type=pa.string())),
            "col",
            "gtdb",
            "col",
            ValueError,
            "Output column 'col' already exists in table schema",
            id="root_output_column_collision",
        ),
        pytest.param(
            _single_col_table(pa.array([{"id": "1"}], type=pa.struct([pa.field("id", pa.string())]))),
            ("col", "id"),
            "gtdb",
            "id",
            ValueError,
            "Output field 'id' already exists in struct type",
            id="nested_output_column_collision",
        ),
        pytest.param(
            _single_col_table(pa.array([[("k", "1")]], type=pa.map_(pa.string(), pa.string()))),
            ("col", "value"),
            "gtdb",
            "out",
            TypeError,
            "Parent of 'value' in",
            id="nested_output_column_into_map_not_struct",
        ),
    ],
)
def test_preferred_prefix_invalid_inputs(
    table: object,
    column_name: object,
    prefix: object,
    output_column: object,
    exc_type: type[Exception],
    match: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Reject invalid tables, column names, field paths, output names, Arrow dtypes, and prefixes."""
    with pytest.raises(exc_type, match=match):
        preferred_prefix(table, column_name, prefix, output_column=output_column)  # type: ignore[arg-type]
    assert caplog.records == []


@pytest.mark.parametrize(
    ("column", "pattern", "replacement", "max_replacements", "expected"),
    [
        pytest.param(
            pa.array(["s__Escherichia coli", None, "", "Escherichia coli"], type=pa.string()),
            r"^[a-z]__",
            "",
            None,
            pa.array(["Escherichia coli", None, "", "Escherichia coli"], type=pa.string()),
            id="string_array_strip_prefix_with_null_empty_and_non_match",
        ),
        pytest.param(
            pa.array(["GB_GCA_000001405.15", "RS_GCF_000005845.2", None], type=pa.string()),
            r"^(GB|RS)_(GC[AF]_)",
            r"ncbi.assembly:\2",
            None,
            pa.array(["ncbi.assembly:GCA_000001405.15", "ncbi.assembly:GCF_000005845.2", None], type=pa.string()),
            id="string_array_capture_group_backreference",
        ),
        pytest.param(
            pa.array(["GCF_000005845.2_ASM584v2", "GCA_000001405.15_GRCh38"], type=pa.string()),
            r"^(GC[AF]_[0-9]{9}\.[0-9]+)_.+$",
            r"\1",
            None,
            pa.array(["GCF_000005845.2", "GCA_000001405.15"], type=pa.string()),
            id="string_array_extract_accession_with_backreference",
        ),
        pytest.param(
            pa.array(["a b c", "no_spaces", None], type=pa.string()),
            " ",
            "_",
            None,
            pa.array(["a_b_c", "no_spaces", None], type=pa.string()),
            id="string_array_whitespace_pattern",
        ),
        pytest.param(
            pa.array(["a/b/c", None], type=pa.string()),
            "/",
            r"\\",
            None,
            pa.array([r"a\b\c", None], type=pa.string()),
            id="string_array_escaped_backslash_replacement",
        ),
        pytest.param(
            pa.array(["d__Bacteria", "p__Pseudomonadota", None], type=pa.string()).slice(1, 2),
            r"^[a-z]__",
            "",
            None,
            pa.array(["Pseudomonadota", None], type=pa.string()),
            id="sliced_string_array",
        ),
        pytest.param(
            pa.array(["a_b_c_d", "x_y"], type=pa.string()),
            "_",
            "-",
            1,
            pa.array(["a-b_c_d", "x-y"], type=pa.string()),
            id="string_array_max_replacements_one",
        ),
        pytest.param(
            pa.array(["a_b_c_d", None], type=pa.string()),
            "_",
            "-",
            2,
            pa.array(["a-b-c_d", None], type=pa.string()),
            id="string_array_max_replacements_two",
        ),
        pytest.param(
            pa.chunked_array([["d__Bacteria;p__Bacillota", None], ["", "c__Bacilli"]], type=pa.string()),
            r"[a-z]__",
            "",
            None,
            pa.chunked_array([["Bacteria;Bacillota", None], ["", "Bacilli"]], type=pa.string()),
            id="string_chunked_array_global_replace",
        ),
        pytest.param(
            pa.array(["s__a", "", None], type=pa.large_string()),
            r"^[a-z]__",
            "",
            None,
            pa.array(["a", "", None], type=pa.large_string()),
            id="large_string_array_preserves_type",
        ),
        pytest.param(
            pa.chunked_array([["x_1_2", ""], [None, "y_3_4"]], type=pa.large_string()),
            "_",
            ":",
            1,
            pa.chunked_array([["x:1_2", ""], [None, "y:3_4"]], type=pa.large_string()),
            id="large_string_chunked_array_preserves_type_and_max_replacements",
        ),
        pytest.param(
            pa.array(["RS_GCF_000005845.2", "", None], type=pa.string_view()),
            r"^(GB|RS)_(GC[AF]_)",
            r"ncbi.assembly:\2",
            None,
            pa.array(["ncbi.assembly:GCF_000005845.2", "", None], type=pa.string_view()),
            id="string_view_array_preserves_type",
        ),
        pytest.param(
            pa.chunked_array([["a_1_2", ""], [None]], type=pa.string_view()),
            "_",
            "-",
            1,
            pa.chunked_array([["a-1_2", ""], [None]], type=pa.string_view()),
            id="string_view_chunked_array_preserves_type",
        ),
        pytest.param(
            pa.array([], type=pa.string()),
            r"^[a-z]__",
            "",
            None,
            pa.array([], type=pa.string()),
            id="empty_string_array",
        ),
        pytest.param(
            pa.array([None, None], type=pa.string()),
            r"^[a-z]__",
            "",
            None,
            pa.array([None, None], type=pa.string()),
            id="all_null_string_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.string()),
            r"^[a-z]__",
            "",
            None,
            pa.chunked_array([], type=pa.string()),
            id="zero_chunk_string_chunked_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.large_string()),
            r"^[a-z]__",
            "",
            None,
            pa.chunked_array([], type=pa.large_string()),
            id="zero_chunk_large_string_chunked_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.string_view()),
            r"^[a-z]__",
            "",
            None,
            pa.chunked_array([], type=pa.string_view()),
            id="zero_chunk_string_view_chunked_array",
        ),
    ],
)
def test_regex_replace_scalar_columns(
    column: pa.Array | pa.ChunkedArray,
    pattern: str,
    replacement: str,
    max_replacements: int | None,
    expected: pa.Array | pa.ChunkedArray,
) -> None:
    """Replace regex matches across scalar string table columns."""
    table = _single_col_table(column)
    expected_table = _single_col_table(expected)
    result = regex_replace(table, "col", pattern, replacement, max_replacements=max_replacements)
    result.validate(full=True)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()
    if isinstance(expected, pa.ChunkedArray):
        assert result.column("col").num_chunks == expected.num_chunks


@pytest.mark.parametrize(
    ("column", "pattern", "replacement", "max_replacements", "expected"),
    [
        pytest.param(
            pa.array([["d__Bacteria", "p__Bacillota", "", None], None, [], ["s__E coli"]], type=pa.list_(pa.string())),
            r"^[a-z]__",
            "",
            None,
            pa.array([["Bacteria", "Bacillota", "", None], None, [], ["E coli"]], type=pa.list_(pa.string())),
            id="list_string_array",
        ),
        pytest.param(
            pa.chunked_array(
                [[["d__Bacteria", ""], None], [[], ["p__Pseudomonadota", None]]],
                type=pa.list_(pa.string()),
            ),
            r"^[a-z]__",
            "",
            None,
            pa.chunked_array(
                [[["Bacteria", ""], None], [[], ["Pseudomonadota", None]]],
                type=pa.list_(pa.string()),
            ),
            id="list_string_chunked_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.list_(pa.string())),
            r"^[a-z]__",
            "",
            None,
            pa.chunked_array([], type=pa.list_(pa.string())),
            id="zero_chunk_list_string_chunked_array",
        ),
        pytest.param(
            pa.array([["a__1", ""], None, ["b__2"]], type=pa.large_list(pa.large_string())).slice(1, 2),
            r"^[a-z]__",
            "",
            None,
            pa.array([None, ["2"]], type=pa.large_list(pa.large_string())),
            id="sliced_large_list_large_string_array",
        ),
        pytest.param(
            pa.array(
                [["s__a", "g__b"], None, ["s__c", "g__d"]],
                type=pa.list_(pa.field("elem", pa.string(), nullable=False, metadata={"k": "v"}), 2),
            ).slice(1, 2),
            r"^[a-z]__",
            "",
            None,
            pa.array(
                [None, ["c", "d"]],
                type=pa.list_(pa.field("elem", pa.string(), nullable=False, metadata={"k": "v"}), 2),
            ),
            id="sliced_fixed_size_list_preserves_field_metadata",
        ),
        pytest.param(
            pa.array([[], None, []], type=pa.list_(pa.string(), 0)).slice(1, 2),
            r"^[a-z]__",
            "",
            None,
            pa.array([None, []], type=pa.list_(pa.string(), 0)),
            id="zero_size_fixed_size_list_with_nulls",
        ),
        pytest.param(
            pa.ListArray.from_arrays(
                [0, 2, 4, 5],
                ["s__a", "", "x", "y", "g__c"],
                mask=pa.array([False, True, False]),
            ),
            r"^[a-z]__",
            "",
            None,
            pa.array([["a", ""], None, ["c"]], type=pa.list_(pa.string())),
            id="masked_nonempty_null_list_slot",
        ),
        pytest.param(
            pa.array([["s__a", ""], None, ["g__b"]], type=pa.list_view(pa.string())).slice(1, 2),
            r"^[a-z]__",
            "",
            None,
            pa.array([None, ["b"]], type=pa.list_view(pa.string())),
            id="sliced_list_view_string_array",
        ),
        pytest.param(
            pa.array([["a_1_2", ""], None, [], ["b_3_4"]], type=pa.large_list_view(pa.string_view())).slice(1, 3),
            "_",
            "-",
            1,
            pa.array([None, [], ["b-3_4"]], type=pa.large_list_view(pa.string_view())),
            id="sliced_large_list_view_string_view_array_max_replacements",
        ),
        pytest.param(
            pa.array([[["s__a", ""], None], None, [["g__b"]]], type=pa.list_(pa.list_(pa.string()))),
            r"^[a-z]__",
            "",
            None,
            pa.array([[["a", ""], None], None, [["b"]]], type=pa.list_(pa.list_(pa.string()))),
            id="nested_list_list_string_array",
        ),
        pytest.param(
            pa.array(
                [[["s__a", "g__b"], None], None, [["s__c", "g__d"]]],
                type=pa.large_list(pa.list_(pa.field("elem", pa.string(), nullable=False, metadata={"k": "v"}), 2)),
            ).slice(1, 2),
            r"^[a-z]__",
            "",
            None,
            pa.array(
                [None, [["c", "d"]]],
                type=pa.large_list(pa.list_(pa.field("elem", pa.string(), nullable=False, metadata={"k": "v"}), 2)),
            ),
            id="sliced_large_list_fixed_size_list_string_preserves_metadata",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.list_(pa.list_(pa.string()))),
            r"^[a-z]__",
            "",
            None,
            pa.chunked_array([], type=pa.list_(pa.list_(pa.string()))),
            id="zero_chunk_nested_list_string_chunked_array",
        ),
    ],
)
def test_regex_replace_list_columns(
    column: pa.Array | pa.ChunkedArray,
    pattern: str,
    replacement: str,
    max_replacements: int | None,
    expected: pa.Array | pa.ChunkedArray,
) -> None:
    """Replace regex matches across list and list-view string table columns."""
    table = _single_col_table(column)
    expected_table = _single_col_table(expected)
    result = regex_replace(table, "col", pattern, replacement, max_replacements=max_replacements)
    result.validate(full=True)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()
    if isinstance(expected, pa.ChunkedArray):
        assert result.column("col").num_chunks == expected.num_chunks


@pytest.mark.parametrize(
    ("column", "pattern", "replacement", "max_replacements", "field_path", "expected", "check_parquet"),
    [
        pytest.param(
            pa.array(
                [{"acc": "GB_GCA_000001405.15", "n": 1}, None, {"acc": "RS_GCF_000005845.2", "n": 2}],
                type=pa.struct(
                    [
                        pa.field("acc", pa.string(), nullable=False, metadata={"src": "gtdb"}),
                        pa.field("n", pa.int64(), nullable=False),
                    ]
                ),
            ),
            r"^(GB|RS)_(GC[AF]_)",
            r"ncbi.assembly:\2",
            None,
            "acc",
            pa.array(
                [
                    {"acc": "ncbi.assembly:GCA_000001405.15", "n": 1},
                    None,
                    {"acc": "ncbi.assembly:GCF_000005845.2", "n": 2},
                ],
                type=pa.struct(
                    [
                        pa.field("acc", pa.string(), nullable=False, metadata={"src": "gtdb"}),
                        pa.field("n", pa.int64(), nullable=False),
                    ]
                ),
            ),
            True,
            id="struct_non_nullable_string_field_with_parent_nulls",
        ),
        pytest.param(
            pa.array(
                [{"nested": {"tags": ["s__a_1_2", None]}}, {"nested": None}, None],
                type=pa.struct([pa.field("nested", pa.struct([pa.field("tags", pa.list_(pa.string_view()))]))]),
            ),
            "_",
            "-",
            1,
            ("nested", "tags"),
            pa.array(
                [{"nested": {"tags": ["s-_a_1_2", None]}}, {"nested": None}, None],
                type=pa.struct([pa.field("nested", pa.struct([pa.field("tags", pa.list_(pa.string_view()))]))]),
            ),
            False,
            id="nested_struct_list_string_view_with_max_replacements",
        ),
        pytest.param(
            pa.chunked_array(
                [
                    [[{"taxon": "s__E_coli", "pct": 62.5}, None], None],
                    [[], [{"taxon": "p__Bacillota", "pct": 100.0}]],
                ],
                type=pa.list_(pa.struct([pa.field("taxon", pa.string()), pa.field("pct", pa.float64())])),
            ),
            r"^[a-z]__",
            "",
            None,
            "taxon",
            pa.chunked_array(
                [
                    [[{"taxon": "E_coli", "pct": 62.5}, None], None],
                    [[], [{"taxon": "Bacillota", "pct": 100.0}]],
                ],
                type=pa.list_(pa.struct([pa.field("taxon", pa.string()), pa.field("pct", pa.float64())])),
            ),
            True,
            id="multichunk_list_of_structs_string_field",
        ),
        pytest.param(
            pa.array(
                [[{"taxon": "skip"}], [{"taxon": "s__Foo"}, None], None],
                type=pa.list_(pa.struct([pa.field("taxon", pa.large_string())])),
            ).slice(1, 2),
            r"^[a-z]__",
            "",
            None,
            "taxon",
            pa.array(
                [[{"taxon": "Foo"}, None], None],
                type=pa.list_(pa.struct([pa.field("taxon", pa.large_string())])),
            ),
            True,
            id="sliced_list_of_structs_large_string",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.list_(pa.struct([pa.field("taxon", pa.string())]))),
            r"^[a-z]__",
            "",
            None,
            "taxon",
            pa.chunked_array([], type=pa.list_(pa.struct([pa.field("taxon", pa.string())]))),
            True,
            id="zero_chunk_list_of_structs",
        ),
        pytest.param(
            pa.array(
                [[("b__x", "v1"), ("a__y", "v2")], None],
                type=pa.map_(pa.string(), pa.string(), keys_sorted=True),
            ),
            r"^[a-z]__",
            "",
            None,
            "key",
            pa.array(
                [[("x", "v1"), ("y", "v2")], None],
                type=pa.map_(pa.string(), pa.string(), keys_sorted=False),
            ),
            True,
            id="sorted_map_key_transform_clears_keys_sorted",
        ),
        pytest.param(
            pa.array(
                [[("k1", "s__a"), ("k2", "g__b")], None],
                type=pa.map_(pa.string(), pa.string(), keys_sorted=True),
            ),
            r"^[a-z]__",
            "",
            None,
            "value",
            pa.array(
                [[("k1", "a"), ("k2", "b")], None],
                type=pa.map_(pa.string(), pa.string(), keys_sorted=True),
            ),
            True,
            id="sorted_map_value_transform_preserves_keys_sorted",
        ),
        pytest.param(
            pa.array(
                [[("k1", {"taxon": "s__E_coli"}), ("k2", None)], None],
                type=pa.map_(
                    pa.field("k", pa.string(), nullable=False),
                    pa.field("v", pa.struct([pa.field("taxon", pa.string())])),
                ),
            ),
            r"^[a-z]__",
            "",
            None,
            ("v", "taxon"),
            pa.array(
                [[("k1", {"taxon": "E_coli"}), ("k2", None)], None],
                type=pa.map_(
                    pa.field("k", pa.string(), nullable=False),
                    pa.field("v", pa.struct([pa.field("taxon", pa.string())])),
                ),
            ),
            True,
            id="custom_named_map_with_nested_struct_field_path",
        ),
        pytest.param(
            pa.array([], type=pa.map_(pa.string(), pa.string())),
            r"^[a-z]__",
            "",
            None,
            "value",
            pa.array([], type=pa.map_(pa.string(), pa.string())),
            True,
            id="zero_row_map_array",
        ),
    ],
)
def test_regex_replace_nested_field_path(
    column: pa.Array | pa.ChunkedArray,
    pattern: str,
    replacement: str,
    max_replacements: int | None,
    field_path: str | tuple[str, ...],
    expected: pa.Array | pa.ChunkedArray,
    check_parquet: bool,
) -> None:
    """Replace regex matches along nested struct, list, and map table paths."""
    table = _single_col_table(column)
    expected_table = _single_col_table(expected)
    column_path = ("col", field_path) if isinstance(field_path, str) else ("col", *field_path)
    result = regex_replace(table, column_path, pattern, replacement, max_replacements=max_replacements)
    result.validate(full=True)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()
    if isinstance(expected, pa.ChunkedArray):
        assert result.column("col").num_chunks == expected.num_chunks
    if check_parquet:
        buf = io.BytesIO()
        pq.write_table(result, buf)
        buf.seek(0)
        roundtripped = pq.read_table(buf)
        roundtripped.validate(full=True)
        assert roundtripped.to_pylist() == expected_table.to_pylist()


@pytest.mark.parametrize(
    ("table", "column_name", "pattern", "replacement", "options", "expected"),
    [
        pytest.param(
            pa.table(
                {
                    "accession": pa.array(["GB_GCA_000001405.15", "RS_GCF_000005845.2"], type=pa.string()),
                    "n": pa.array([1, 2], type=pa.int64()),
                },
                schema=pa.schema(
                    [
                        pa.field("accession", pa.string(), nullable=False, metadata={"src": "gtdb"}),
                        pa.field("n", pa.int64(), nullable=False),
                    ],
                    metadata={"source": "gtdb"},
                ),
            ),
            ("accession",),
            r"^(GB|RS)_(GC[AF]_)",
            r"ncbi.assembly:\2",
            {},
            pa.table(
                {
                    "accession": pa.array(
                        ["ncbi.assembly:GCA_000001405.15", "ncbi.assembly:GCF_000005845.2"], type=pa.string()
                    ),
                    "n": pa.array([1, 2], type=pa.int64()),
                },
                schema=pa.schema(
                    [
                        pa.field("accession", pa.string(), nullable=False, metadata={"src": "gtdb"}),
                        pa.field("n", pa.int64(), nullable=False),
                    ],
                    metadata={"source": "gtdb"},
                ),
            ),
            id="overwrite_preserves_table_and_field_metadata",
        ),
        pytest.param(
            pa.table(
                {
                    "raw": pa.array(["s__a_1_2", None], type=pa.string()),
                },
                schema=pa.schema([pa.field("raw", pa.string(), nullable=True)], metadata={"k": "v"}),
            ),
            "raw",
            "_",
            "-",
            {"max_replacements": 1, "output_column": "clean"},
            pa.table(
                {
                    "raw": pa.array(["s__a_1_2", None], type=pa.string()),
                    "clean": pa.array(["s-_a_1_2", None], type=pa.string()),
                },
                schema=pa.schema(
                    [pa.field("raw", pa.string(), nullable=True), pa.field("clean", pa.string(), nullable=True)],
                    metadata={"k": "v"},
                ),
            ),
            id="root_output_column_with_max_replacements",
        ),
        pytest.param(
            pa.table(
                {
                    "hits": pa.array(
                        [[{"taxon": "s__E_coli", "score": 1.0}], None],
                        type=pa.list_(
                            pa.struct([pa.field("taxon", pa.string(), nullable=False), pa.field("score", pa.float64())])
                        ),
                    )
                }
            ),
            ("hits", "taxon"),
            r"^[a-z]__",
            "",
            {"output_column": "clean_taxon"},
            pa.table(
                {
                    "hits": pa.array(
                        [[{"taxon": "s__E_coli", "score": 1.0, "clean_taxon": "E_coli"}], None],
                        type=pa.list_(
                            pa.struct(
                                [
                                    pa.field("taxon", pa.string(), nullable=False),
                                    pa.field("score", pa.float64()),
                                    pa.field("clean_taxon", pa.string(), nullable=False),
                                ]
                            )
                        ),
                    )
                }
            ),
            id="nested_output_column_appends_struct_sibling",
        ),
    ],
)
def test_regex_replace_table_metadata_and_output_column(
    table: pa.Table,
    column_name: str | tuple[str, ...],
    pattern: str,
    replacement: str,
    options: Mapping[str, object],
    expected: pa.Table,
) -> None:
    """Preserve table metadata and support output_column at table root and inside nested structs."""
    result = regex_replace(table, column_name, pattern, replacement, **options)  # type: ignore[arg-type]
    result.validate(full=True)
    assert result.schema.equals(expected.schema, check_metadata=True)
    assert result.to_pylist() == expected.to_pylist()


@pytest.mark.parametrize(
    ("table", "column_name", "pattern", "replacement", "options", "exc_type", "match"),
    [
        pytest.param(
            {"col": ["a", "b"]},
            "col",
            "a",
            "b",
            {},
            ValidationError,
            "Input should be an instance of Table",
            id="python_dict_table",
        ),
        pytest.param(
            None,
            "col",
            "",
            "b",
            {},
            ValidationError,
            "Input should be an instance of Table",
            id="none_table_validated_before_empty_pattern",
        ),
        pytest.param(
            _single_col_table(pa.array([562], type=pa.int64())),
            "col",
            r"\d+",
            "x",
            {},
            TypeError,
            "Unsupported column data type: int64",
            id="int64_column",
        ),
        pytest.param(
            _single_col_table(pa.array([1.5], type=pa.float64())),
            "col",
            "1",
            "2",
            {},
            TypeError,
            "Unsupported column data type: double",
            id="float64_column",
        ),
        pytest.param(
            _single_col_table(pa.array([True], type=pa.bool_())),
            "col",
            "true",
            "false",
            {},
            TypeError,
            "Unsupported column data type: bool",
            id="bool_column",
        ),
        pytest.param(
            _single_col_table(pa.array([None], type=pa.null())),
            "col",
            "a",
            "b",
            {},
            TypeError,
            "Unsupported column data type: null",
            id="null_column",
        ),
        pytest.param(
            _single_col_table(pa.array([b"x"], type=pa.binary())),
            "col",
            "x",
            "y",
            {},
            TypeError,
            "Unsupported column data type: binary",
            id="binary_column",
        ),
        pytest.param(
            _single_col_table(pa.array([[1]], type=pa.list_(pa.int64()))),
            "col",
            "1",
            "2",
            {},
            TypeError,
            "Unsupported column data type:",
            id="list_int64_column",
        ),
        pytest.param(
            _single_col_table(pa.array([[1.5]], type=pa.list_(pa.float64()))),
            "col",
            "1",
            "2",
            {},
            TypeError,
            "Unsupported column data type:",
            id="list_float64_column",
        ),
        pytest.param(
            _single_col_table(pa.array([[[1]]], type=pa.list_(pa.list_(pa.int64())))),
            "col",
            "1",
            "2",
            {},
            TypeError,
            "Unsupported column data type:",
            id="nested_list_int64_column",
        ),
        pytest.param(
            _single_col_table(pa.array([{"a": "1"}], type=pa.struct([pa.field("a", pa.string())]))),
            "col",
            "1",
            "2",
            {},
            TypeError,
            "Unsupported column data type:",
            id="struct_column_without_nested_path",
        ),
        pytest.param(
            _single_col_table(pa.array([[("a", "1")]], type=pa.map_(pa.string(), pa.string()))),
            "col",
            "1",
            "2",
            {},
            TypeError,
            "Unsupported column data type:",
            id="map_column_without_nested_path",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            None,
            "b",
            {},
            ValidationError,
            "Input should be a valid string",
            id="none_pattern",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            123,
            "b",
            {},
            ValidationError,
            "Input should be a valid string",
            id="int_pattern",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            b"a",
            "b",
            {},
            ValidationError,
            "Input should be a valid string",
            id="bytes_pattern",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            "",
            "b",
            {},
            ValidationError,
            "String should have at least 1 character",
            id="empty_pattern",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            "a",
            None,
            {},
            ValidationError,
            "Input should be a valid string",
            id="none_replacement",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            "a",
            123,
            {},
            ValidationError,
            "Input should be a valid string",
            id="int_replacement",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            "a",
            b"b",
            {},
            ValidationError,
            "Input should be a valid string",
            id="bytes_replacement",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            "a",
            "b",
            {"max_replacements": True},
            ValidationError,
            "Input should be a valid integer",
            id="bool_true_max_replacements",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            "a",
            "b",
            {"max_replacements": False},
            ValidationError,
            "Input should be a valid integer",
            id="bool_false_max_replacements",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            "a",
            "b",
            {"max_replacements": "1"},
            ValidationError,
            "Input should be a valid integer",
            id="str_max_replacements",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            "a",
            "b",
            {"max_replacements": 1.5},
            ValidationError,
            "Input should be a valid integer",
            id="float_max_replacements",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            "a",
            "b",
            {"max_replacements": 0},
            ValidationError,
            "Input should be greater than 0",
            id="zero_max_replacements",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            "a",
            "b",
            {"max_replacements": -1},
            ValidationError,
            "Input should be greater than 0",
            id="negative_one_max_replacements",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            "a",
            "b",
            {"max_replacements": -2},
            ValidationError,
            "Input should be greater than 0",
            id="negative_two_max_replacements",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            "a",
            "b",
            {"unknown": 1},
            ValidationError,
            "Extra inputs are not permitted",
            id="unknown_option_kwarg",
        ),
        pytest.param(
            _single_col_table(pa.array(["abc"], type=pa.string())),
            "col",
            "[unclosed",
            "x",
            {},
            pa.ArrowInvalid,
            "Invalid regular expression",
            id="invalid_re2_pattern_non_empty_array",
        ),
        pytest.param(
            _single_col_table(pa.array([], type=pa.string())),
            "col",
            "[unclosed",
            "x",
            {},
            pa.ArrowInvalid,
            "Invalid regular expression",
            id="invalid_re2_pattern_empty_array",
        ),
        pytest.param(
            _single_col_table(pa.chunked_array([], type=pa.string())),
            "col",
            "[unclosed",
            "x",
            {},
            pa.ArrowInvalid,
            "Invalid regular expression",
            id="invalid_re2_pattern_zero_chunk_array",
        ),
        pytest.param(
            _single_col_table(pa.array([[], None], type=pa.list_(pa.string()))),
            "col",
            "[unclosed",
            "x",
            {},
            pa.ArrowInvalid,
            "Invalid regular expression",
            id="invalid_re2_pattern_empty_list_array",
        ),
        pytest.param(
            _single_col_table(pa.array(["abc"], type=pa.string())),
            "col",
            "(a)",
            r"\2",
            {},
            pa.ArrowInvalid,
            "Invalid replacement string",
            id="invalid_re2_backreference_out_of_range",
        ),
        pytest.param(
            _single_col_table(pa.chunked_array([], type=pa.string())),
            "col",
            "(a)",
            r"\q",
            {},
            pa.ArrowInvalid,
            "Invalid replacement string",
            id="invalid_re2_escape_zero_chunk_array",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            123,
            "a",
            "b",
            {},
            ValidationError,
            "Input should be a valid string",
            id="int_column_name",
        ),
        pytest.param(
            _single_col_table(pa.array([{"a": "1"}], type=pa.struct([pa.field("a", pa.string())]))),
            (),
            "1",
            "2",
            {},
            ValidationError,
            "Value should have at least 1 item after validation",
            id="empty_sequence_column_name",
        ),
        pytest.param(
            _single_col_table(pa.array([{"a": "1"}], type=pa.struct([pa.field("a", pa.string())]))),
            ("col", " "),
            "1",
            "2",
            {},
            ValidationError,
            r"String should match pattern '\\S'",
            id="blank_segment_in_column_name",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "missing",
            "a",
            "b",
            {},
            KeyError,
            "Column 'missing' not found in table schema",
            id="missing_root_column",
        ),
        pytest.param(
            _single_col_table(pa.array([{"a": "1"}], type=pa.struct([pa.field("a", pa.string())]))),
            ("col", "missing"),
            "1",
            "2",
            {},
            KeyError,
            "Field 'missing' not found in struct type",
            id="missing_struct_field",
        ),
        pytest.param(
            _single_col_table(pa.array([[("a", "1")]], type=pa.map_(pa.string(), pa.string()))),
            ("col", "missing"),
            "1",
            "2",
            {},
            KeyError,
            "Field 'missing' not found in map type",
            id="missing_map_field",
        ),
        pytest.param(
            _single_col_table(pa.array([{"a": "1"}], type=pa.struct([pa.field("a", pa.string())]))),
            ("col", "a", "sub"),
            "1",
            "2",
            {},
            TypeError,
            "Cannot traverse field 'sub' into string",
            id="traverse_into_scalar_field",
        ),
        pytest.param(
            _single_col_table(pa.array([{"n": 1}], type=pa.struct([pa.field("n", pa.int64())]))),
            ("col", "n"),
            "1",
            "2",
            {},
            TypeError,
            "Unsupported column data type:",
            id="int64_leaf_in_struct",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            "a",
            "b",
            {"output_column": "   "},
            ValidationError,
            r"String should match pattern '\\S'",
            id="blank_output_column",
        ),
        pytest.param(
            _single_col_table(pa.array(["a"], type=pa.string())),
            "col",
            "a",
            "b",
            {"output_column": "col"},
            ValueError,
            "Output column 'col' already exists in table schema",
            id="root_output_column_collision",
        ),
        pytest.param(
            _single_col_table(pa.array([{"a": "1"}], type=pa.struct([pa.field("a", pa.string())]))),
            ("col", "a"),
            "1",
            "2",
            {"output_column": "a"},
            ValueError,
            "Output field 'a' already exists in struct type",
            id="nested_output_column_collision",
        ),
        pytest.param(
            _single_col_table(pa.array([[("k", "1")]], type=pa.map_(pa.string(), pa.string()))),
            ("col", "value"),
            "1",
            "2",
            {"output_column": "out"},
            TypeError,
            "Parent of 'value' in",
            id="nested_output_column_into_map_not_struct",
        ),
    ],
)
def test_regex_replace_invalid_inputs(
    table: object,
    column_name: object,
    pattern: object,
    replacement: object,
    options: Mapping[str, object],
    exc_type: type[Exception],
    match: str,
) -> None:
    """Reject invalid tables, column names, options, Arrow dtypes, and bad RE2 syntax."""
    with pytest.raises(exc_type, match=match):
        regex_replace(
            table,  # type: ignore[arg-type]
            column_name,  # type: ignore[arg-type]
            pattern,  # type: ignore[arg-type]
            replacement,  # type: ignore[arg-type]
            **options,  # type: ignore[arg-type]
        )


@pytest.mark.parametrize(
    ("table", "column_name", "delimiter", "output_column", "expected"),
    [
        pytest.param(
            pa.table(
                {
                    "accession": pa.array(["GCF_000005845.2", "GCA_000001405.15"], type=pa.string()),
                    "gtdb_taxonomy": pa.array(["d__Bacteria;p__Pseudomonadota", ""], type=pa.string()),
                },
                schema=pa.schema(
                    [
                        pa.field("accession", pa.string(), nullable=False),
                        pa.field("gtdb_taxonomy", pa.string(), nullable=False),
                    ],
                    metadata={"source": "gtdb"},
                ),
            ),
            "gtdb_taxonomy",
            ";",
            None,
            pa.table(
                {
                    "accession": pa.array(["GCF_000005845.2", "GCA_000001405.15"], type=pa.string()),
                    "gtdb_taxonomy": pa.array(["d__Bacteria;p__Pseudomonadota", ""], type=pa.string()),
                    "gtdb_taxonomy_list": pa.array(
                        [["d__Bacteria", "p__Pseudomonadota"], [""]], type=pa.list_(pa.string())
                    ),
                },
                schema=pa.schema(
                    [
                        pa.field("accession", pa.string(), nullable=False),
                        pa.field("gtdb_taxonomy", pa.string(), nullable=False),
                        pa.field("gtdb_taxonomy_list", pa.list_(pa.string()), nullable=False),
                    ],
                    metadata={"source": "gtdb"},
                ),
            ),
            id="non_null_string_gtdb_example_preserves_metadata_and_nullability",
        ),
        pytest.param(
            pa.table(
                {
                    "tokens": pa.chunked_array([["a b", None], ["single", ""]], type=pa.string()),
                }
            ),
            "tokens",
            " ",
            "parsed_tokens",
            pa.table(
                {
                    "tokens": pa.chunked_array([["a b", None], ["single", ""]], type=pa.string()),
                    "parsed_tokens": pa.chunked_array(
                        [[["a", "b"], None], [["single"], [""]]],
                        type=pa.list_(pa.string()),
                    ),
                }
            ),
            id="nullable_multichunk_string_whitespace_delimiter_custom_output_column",
        ),
        pytest.param(
            pa.table({"tags": pa.array(["x|y", None, "z"], type=pa.large_string())}),
            "tags",
            "|",
            None,
            pa.table(
                {
                    "tags": pa.array(["x|y", None, "z"], type=pa.large_string()),
                    "tags_list": pa.array([["x", "y"], None, ["z"]], type=pa.list_(pa.large_string())),
                }
            ),
            id="large_string_column",
        ),
        pytest.param(
            pa.table(
                {
                    "lineage": pa.chunked_array(
                        [["k__Bacteria;p__Bacillota", ""], [None, "single"]], type=pa.string_view()
                    ),
                }
            ),
            "lineage",
            ";",
            None,
            pa.table(
                {
                    "lineage": pa.chunked_array(
                        [["k__Bacteria;p__Bacillota", ""], [None, "single"]], type=pa.string_view()
                    ),
                    "lineage_list": pa.chunked_array(
                        [[["k__Bacteria", "p__Bacillota"], [""]], [None, ["single"]]],
                        type=pa.list_(pa.string_view()),
                    ),
                }
            ),
            id="multichunk_string_view_column",
        ),
        pytest.param(
            pa.schema([pa.field("lineage", pa.string_view(), nullable=False)]).empty_table(),
            "lineage",
            ";",
            None,
            pa.schema(
                [
                    pa.field("lineage", pa.string_view(), nullable=False),
                    pa.field("lineage_list", pa.list_(pa.string_view()), nullable=False),
                ]
            ).empty_table(),
            id="zero_row_string_view_table",
        ),
        pytest.param(
            pa.schema([pa.field("a", pa.string(), nullable=False)]).empty_table(),
            "a",
            ";",
            None,
            pa.schema(
                [
                    pa.field("a", pa.string(), nullable=False),
                    pa.field("a_list", pa.list_(pa.string()), nullable=False),
                ]
            ).empty_table(),
            id="zero_row_string_table",
        ),
    ],
)
def test_split_column_to_list_valid_tables(
    table: pa.Table,
    column_name: str,
    delimiter: str,
    output_column: str | None,
    expected: pa.Table,
) -> None:
    """Split string columns on a literal delimiter and append a list column to the table."""
    result = split_column_to_list(table, column_name, delimiter, output_column=output_column)
    result.validate(full=True)
    assert result.schema.equals(expected.schema, check_metadata=True)
    assert result.to_pylist() == expected.to_pylist()
    target_name = output_column if output_column is not None else f"{column_name}_list"
    if table.num_rows > 0:
        assert result.column(target_name).num_chunks == table.column(column_name).num_chunks


@pytest.mark.parametrize(
    ("table", "column_name", "delimiter", "output_column", "expected", "check_parquet"),
    [
        pytest.param(
            pa.table({"gtdb_taxonomy": pa.array(["d__Bacteria;p__Bacillota", None], type=pa.string())}),
            ("gtdb_taxonomy",),
            ";",
            None,
            pa.table(
                {
                    "gtdb_taxonomy": pa.array(["d__Bacteria;p__Bacillota", None], type=pa.string()),
                    "gtdb_taxonomy_list": pa.array([["d__Bacteria", "p__Bacillota"], None], type=pa.list_(pa.string())),
                }
            ),
            True,
            id="single_element_sequence_root_column",
        ),
        pytest.param(
            pa.table(
                {
                    "meta": pa.array(
                        [{"lineage": "d__Archaea;p__Thermoproteota", "rank": "phylum"}, None],
                        type=pa.struct(
                            [
                                pa.field("lineage", pa.string(), nullable=False, metadata={"src": "gtdb"}),
                                pa.field("rank", pa.string(), nullable=False),
                            ]
                        ),
                    )
                },
                schema=pa.schema(
                    [
                        pa.field(
                            "meta",
                            pa.struct(
                                [
                                    pa.field("lineage", pa.string(), nullable=False, metadata={"src": "gtdb"}),
                                    pa.field("rank", pa.string(), nullable=False),
                                ]
                            ),
                            nullable=True,
                            metadata={"col": "meta"},
                        )
                    ],
                    metadata={"table": "gtdb"},
                ),
            ),
            ("meta", "lineage"),
            ";",
            None,
            pa.table(
                {
                    "meta": pa.array(
                        [
                            {
                                "lineage": "d__Archaea;p__Thermoproteota",
                                "rank": "phylum",
                                "lineage_list": ["d__Archaea", "p__Thermoproteota"],
                            },
                            None,
                        ],
                        type=pa.struct(
                            [
                                pa.field("lineage", pa.string(), nullable=False, metadata={"src": "gtdb"}),
                                pa.field("rank", pa.string(), nullable=False),
                                pa.field("lineage_list", pa.list_(pa.string()), nullable=False),
                            ]
                        ),
                    )
                },
                schema=pa.schema(
                    [
                        pa.field(
                            "meta",
                            pa.struct(
                                [
                                    pa.field("lineage", pa.string(), nullable=False, metadata={"src": "gtdb"}),
                                    pa.field("rank", pa.string(), nullable=False),
                                    pa.field("lineage_list", pa.list_(pa.string()), nullable=False),
                                ]
                            ),
                            nullable=True,
                            metadata={"col": "meta"},
                        )
                    ],
                    metadata={"table": "gtdb"},
                ),
            ),
            True,
            id="struct_non_nullable_field_with_parent_nulls_and_metadata",
        ),
        pytest.param(
            pa.table(
                {
                    "hits": pa.chunked_array(
                        [
                            [[{"lineage": "skip", "pct": 0.0}], [{"lineage": "a;b", "pct": 62.5}, None]],
                            [[None, {"lineage": "", "pct": 100.0}]],
                        ],
                        type=pa.list_(
                            pa.struct([pa.field("lineage", pa.string_view()), pa.field("pct", pa.float64())])
                        ),
                    ).slice(1, 2)
                }
            ),
            ("hits", "lineage"),
            ";",
            "taxa",
            pa.table(
                {
                    "hits": pa.chunked_array(
                        [
                            [[{"lineage": "a;b", "pct": 62.5, "taxa": ["a", "b"]}, None]],
                            [[None, {"lineage": "", "pct": 100.0, "taxa": [""]}]],
                        ],
                        type=pa.list_(
                            pa.struct(
                                [
                                    pa.field("lineage", pa.string_view()),
                                    pa.field("pct", pa.float64()),
                                    pa.field("taxa", pa.list_(pa.string_view())),
                                ]
                            )
                        ),
                    )
                }
            ),
            False,
            id="sliced_multichunk_list_of_structs_string_view_custom_output",
        ),
        pytest.param(
            pa.table(
                {
                    "outer": pa.array(
                        [[{"inner": {"tags": "x|y"}}], None],
                        type=pa.large_list(
                            pa.struct([pa.field("inner", pa.struct([pa.field("tags", pa.large_string())]))])
                        ),
                    )
                }
            ),
            ("outer", "inner", "tags"),
            "|",
            None,
            pa.table(
                {
                    "outer": pa.array(
                        [[{"inner": {"tags": "x|y", "tags_list": ["x", "y"]}}], None],
                        type=pa.large_list(
                            pa.struct(
                                [
                                    pa.field(
                                        "inner",
                                        pa.struct(
                                            [
                                                pa.field("tags", pa.large_string()),
                                                pa.field("tags_list", pa.list_(pa.large_string())),
                                            ]
                                        ),
                                    )
                                ]
                            )
                        ),
                    )
                }
            ),
            True,
            id="deep_large_list_nested_struct_large_string",
        ),
        pytest.param(
            pa.table(
                {
                    "by_id": pa.array(
                        [[("k1", {"lineage": "a;b"})], None],
                        type=pa.map_(pa.string(), pa.struct([pa.field("lineage", pa.string())])),
                    )
                }
            ),
            ("by_id", "value", "lineage"),
            ";",
            None,
            pa.table(
                {
                    "by_id": pa.array(
                        [[("k1", {"lineage": "a;b", "lineage_list": ["a", "b"]})], None],
                        type=pa.map_(
                            pa.string(),
                            pa.struct(
                                [
                                    pa.field("lineage", pa.string()),
                                    pa.field("lineage_list", pa.list_(pa.string())),
                                ]
                            ),
                        ),
                    )
                }
            ),
            True,
            id="map_value_struct_field",
        ),
        pytest.param(
            pa.schema(
                [
                    pa.field(
                        "hits",
                        pa.list_(pa.struct([pa.field("lineage", pa.string(), nullable=False)])),
                    )
                ]
            ).empty_table(),
            ("hits", "lineage"),
            ";",
            None,
            pa.schema(
                [
                    pa.field(
                        "hits",
                        pa.list_(
                            pa.struct(
                                [
                                    pa.field("lineage", pa.string(), nullable=False),
                                    pa.field("lineage_list", pa.list_(pa.string()), nullable=False),
                                ]
                            )
                        ),
                    )
                ]
            ).empty_table(),
            True,
            id="zero_row_list_of_structs_table",
        ),
        pytest.param(
            pa.Table.from_arrays(
                [pa.chunked_array([], type=pa.struct([pa.field("lineage", pa.string())]))],
                names=["meta"],
            ),
            ("meta", "lineage"),
            ";",
            None,
            pa.Table.from_arrays(
                [
                    pa.chunked_array(
                        [],
                        type=pa.struct(
                            [
                                pa.field("lineage", pa.string()),
                                pa.field("lineage_list", pa.list_(pa.string())),
                            ]
                        ),
                    )
                ],
                names=["meta"],
            ),
            True,
            id="zero_chunk_struct_table",
        ),
    ],
)
def test_split_column_to_list_nested_paths(
    table: pa.Table,
    column_name: tuple[str, ...],
    delimiter: str,
    output_column: str | None,
    expected: pa.Table,
    check_parquet: bool,
) -> None:
    """Split string fields along nested struct paths into sibling list fields."""
    result = split_column_to_list(table, column_name, delimiter, output_column=output_column)
    result.validate(full=True)
    assert result.schema.equals(expected.schema, check_metadata=True)
    assert result.to_pylist() == expected.to_pylist()
    if table.num_rows > 0:
        root_name = column_name[0]
        assert result.column(root_name).num_chunks == table.column(root_name).num_chunks
    if check_parquet:
        buf = io.BytesIO()
        pq.write_table(result, buf)
        buf.seek(0)
        roundtripped = pq.read_table(buf)
        roundtripped.validate(full=True)
        assert roundtripped.to_pylist() == expected.to_pylist()


@pytest.mark.parametrize(
    ("table", "column_name", "delimiter", "output_column", "exc_type", "match"),
    [
        pytest.param(
            {"a": ["x;y"]},
            "a",
            ";",
            None,
            ValidationError,
            "Input should be an instance of Table",
            id="non_pyarrow_table",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            123,
            ";",
            None,
            ValidationError,
            "Input should be a valid string",
            id="non_str_column_name",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            b"a",
            ";",
            None,
            ValidationError,
            "Input should be a valid string",
            id="bytes_column_name",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            "",
            ";",
            None,
            ValidationError,
            r"String should match pattern '\\S'",
            id="empty_column_name",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            "   ",
            ";",
            None,
            ValidationError,
            r"String should match pattern '\\S'",
            id="whitespace_column_name",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            (),
            ";",
            None,
            ValidationError,
            "Value should have at least 1 item after validation",
            id="empty_sequence_column_name",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            ("a", 1),
            ";",
            None,
            ValidationError,
            "Input should be a valid string",
            id="non_str_segment_in_column_name",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            ("a", " "),
            ";",
            None,
            ValidationError,
            r"String should match pattern '\\S'",
            id="blank_segment_in_column_name",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            "missing_col",
            ";",
            None,
            KeyError,
            "Column 'missing_col' not found in table schema",
            id="missing_column_name",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            ("missing_col", "b"),
            ";",
            None,
            KeyError,
            "Column 'missing_col' not found in table schema",
            id="missing_root_column_in_path",
        ),
        pytest.param(
            pa.table({"a": pa.array([1, 2], type=pa.int64())}),
            "a",
            ";",
            None,
            TypeError,
            "Column 'a' must have a string data type",
            id="non_string_column",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            ("a", "b"),
            ";",
            None,
            TypeError,
            "Parent of 'b' in string must be a struct data type",
            id="nested_path_into_scalar_column",
        ),
        pytest.param(
            pa.table({"m": pa.array([[("k", "x;y")]], type=pa.map_(pa.string(), pa.string()))}),
            ("m", "value"),
            ";",
            None,
            TypeError,
            "Parent of 'value' in",
            id="nested_path_ending_at_map_rather_than_struct",
        ),
        pytest.param(
            pa.table({"meta": pa.array([{"n": 1}], type=pa.struct([pa.field("n", pa.int64())]))}),
            ("meta", "missing"),
            ";",
            None,
            KeyError,
            "Field 'missing' not found in struct type",
            id="missing_nested_struct_field",
        ),
        pytest.param(
            pa.table({"meta": pa.array([{"n": 1}], type=pa.struct([pa.field("n", pa.int64())]))}),
            ("meta", "n"),
            ";",
            None,
            TypeError,
            "Field 'n' must have a string data type",
            id="non_string_nested_struct_field",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            "a",
            None,
            None,
            ValidationError,
            "Input should be a valid string",
            id="non_str_delimiter",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            "a",
            b";",
            None,
            ValidationError,
            "Input should be a valid string",
            id="bytes_delimiter",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            "a",
            "",
            None,
            ValidationError,
            "String should have at least 1 character",
            id="empty_delimiter",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            "a",
            ";",
            123,
            ValidationError,
            "Input should be a valid string",
            id="non_str_output_column",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            "a",
            ";",
            b"out",
            ValidationError,
            "Input should be a valid string",
            id="bytes_output_column",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            "a",
            ";",
            "",
            ValidationError,
            r"String should match pattern '\\S'",
            id="empty_output_column",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            "a",
            ";",
            "   ",
            ValidationError,
            r"String should match pattern '\\S'",
            id="whitespace_output_column",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string()), "a_list": pa.array(["taken"], type=pa.string())}),
            "a",
            ";",
            None,
            ValueError,
            "Output column 'a_list' already exists in table schema",
            id="default_output_column_collision",
        ),
        pytest.param(
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            "a",
            ";",
            "a",
            ValueError,
            "Output column 'a' already exists in table schema",
            id="custom_output_column_collision",
        ),
        pytest.param(
            pa.table(
                {
                    "meta": pa.array(
                        [{"a": "x;y", "a_list": ["x"]}],
                        type=pa.struct([pa.field("a", pa.string()), pa.field("a_list", pa.list_(pa.string()))]),
                    )
                }
            ),
            ("meta", "a"),
            ";",
            None,
            ValueError,
            "Output field 'a_list' already exists in struct type",
            id="nested_default_output_field_collision",
        ),
        pytest.param(
            pa.table({"meta": pa.array([{"a": "x;y"}], type=pa.struct([pa.field("a", pa.string())]))}),
            ("meta", "a"),
            ";",
            "a",
            ValueError,
            "Output field 'a' already exists in struct type",
            id="nested_custom_output_field_collision",
        ),
    ],
)
def test_split_column_to_list_invalid_inputs(
    table: object,
    column_name: object,
    delimiter: object,
    output_column: object,
    exc_type: type[Exception],
    match: str,
) -> None:
    """Reject invalid tables, column names, delimiters, and colliding output column names."""
    with pytest.raises(exc_type, match=match):
        split_column_to_list(table, column_name, delimiter, output_column=output_column)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("column", "delimiter", "pattern", "schema", "output_mapping", "expected"),
    [
        pytest.param(
            pa.array(["o__Archaeoglobales 82.95%;o__(c__) 17.05%"], type=pa.string()),
            ";",
            r"^([a-z]__.+) (\d+\.\d+)%$",
            pa.schema(
                [
                    pa.field("ncbi_rank_list", pa.string()),
                    pa.field("percent", pa.float64()),
                ]
            ),
            {"ncbi_rank_list": r"\1", "percent": r"\2"},
            pa.array(
                [
                    [
                        {"ncbi_rank_list": "o__Archaeoglobales", "percent": 82.95},
                        {"ncbi_rank_list": "o__(c__)", "percent": 17.05},
                    ]
                ],
                type=pa.list_(
                    pa.struct(
                        [
                            pa.field("ncbi_rank_list", pa.string()),
                            pa.field("percent", pa.float64()),
                        ]
                    )
                ),
            ),
            id="gtdb_semicolon_example_explicit_mapping",
        ),
        pytest.param(
            pa.array(["o__Archaeoglobales 82.95%, o__(c__) 17.05%"], type=pa.string()),
            ", ",
            r"^([a-z]__.+) (\d+\.\d+)%$",
            pa.schema(
                [
                    pa.field("ncbi_rank_list", pa.string()),
                    pa.field("percent", pa.float64()),
                ]
            ),
            None,
            pa.array(
                [
                    [
                        {"ncbi_rank_list": "o__Archaeoglobales", "percent": 82.95},
                        {"ncbi_rank_list": "o__(c__)", "percent": 17.05},
                    ]
                ],
                type=pa.list_(
                    pa.struct(
                        [
                            pa.field("ncbi_rank_list", pa.string()),
                            pa.field("percent", pa.float64()),
                        ]
                    )
                ),
            ),
            id="gtdb_comma_space_example_default_mapping",
        ),
        pytest.param(
            pa.array(
                ["s__Methanobrevibacter smithii 86.96%, s__(g__) 6.52%", "", None, "s__Poseidonia 100.0%"],
                type=pa.string(),
            ),
            ", ",
            r"^[a-z]__(.+) (\d+\.\d+)%$",
            pa.struct(
                [
                    pa.field("taxon", pa.string(), nullable=False, metadata={"source": "gtdb"}),
                    pa.field("pct", pa.float64(), nullable=False, metadata={"unit": "percent"}),
                ]
            ),
            None,
            pa.array(
                [
                    [{"taxon": "Methanobrevibacter smithii", "pct": 86.96}, {"taxon": "(g__)", "pct": 6.52}],
                    [],
                    None,
                    [{"taxon": "Poseidonia", "pct": 100.0}],
                ],
                type=pa.list_(
                    pa.struct(
                        [
                            pa.field("taxon", pa.string(), nullable=False, metadata={"source": "gtdb"}),
                            pa.field("pct", pa.float64(), nullable=False, metadata={"unit": "percent"}),
                        ]
                    )
                ),
            ),
            id="struct_type_preserves_non_nullable_metadata_empty_and_null",
        ),
        pytest.param(
            pa.array(["x:1", "a:10;b:20", "", None], type=pa.string()).slice(1, 3),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            None,
            pa.array(
                [[{"k": "a", "v": 10}, {"k": "b", "v": 20}], [], None],
                type=pa.list_(pa.struct([pa.field("k", pa.string()), pa.field("v", pa.int64())])),
            ),
            id="sliced_string_array",
        ),
        pytest.param(
            pa.chunked_array([["a:1|b:2", ""], [None, "c:3"]], type=pa.string()),
            "|",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            None,
            pa.chunked_array(
                [[[{"k": "a", "v": 1}, {"k": "b", "v": 2}], []], [None, [{"k": "c", "v": 3}]]],
                type=pa.list_(pa.struct([pa.field("k", pa.string()), pa.field("v", pa.int64())])),
            ),
            id="multichunk_string_chunked_array",
        ),
        pytest.param(
            pa.array(["a:1;b:2", "", None], type=pa.large_string()),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.large_string()), pa.field("v", pa.int64())]),
            None,
            pa.array(
                [[{"k": "a", "v": 1}, {"k": "b", "v": 2}], [], None],
                type=pa.list_(pa.struct([pa.field("k", pa.large_string()), pa.field("v", pa.int64())])),
            ),
            id="large_string_array",
        ),
        pytest.param(
            pa.chunked_array([["a:1;b:2", None], ["", "c:3"]], type=pa.string_view()),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string_view()), pa.field("v", pa.int64())]),
            None,
            pa.chunked_array(
                [[[{"k": "a", "v": 1}, {"k": "b", "v": 2}], None], [[], [{"k": "c", "v": 3}]]],
                type=pa.list_(pa.struct([pa.field("k", pa.string_view()), pa.field("v", pa.int64())])),
            ),
            id="multichunk_string_view_array",
        ),
        pytest.param(
            pa.array(["s__E_coli:42"], type=pa.string()),
            ";",
            r"^([a-z]__.+):(\d+)$",
            pa.schema(
                [
                    pa.field("count", pa.int64()),
                    pa.field("prefixed_taxon", pa.string()),
                    pa.field("raw_taxon", pa.string()),
                ]
            ),
            {"count": r"\2", "prefixed_taxon": r"gtdb:\1", "raw_taxon": r"\1"},
            pa.array(
                [[{"count": 42, "prefixed_taxon": "gtdb:s__E_coli", "raw_taxon": "s__E_coli"}]],
                type=pa.list_(
                    pa.struct(
                        [
                            pa.field("count", pa.int64()),
                            pa.field("prefixed_taxon", pa.string()),
                            pa.field("raw_taxon", pa.string()),
                        ]
                    )
                ),
            ),
            id="reordered_reused_and_composite_output_mapping",
        ),
        pytest.param(
            pa.array(["s__E_coli:42"], type=pa.string()),
            ";",
            r"^([a-z]__.+):(\d+)$",
            pa.schema([pa.field("taxon", pa.string()), pa.field("count", pa.int64())]),
            frozendict({"taxon": r"\1", "count": r"\2"}),
            pa.array(
                [[{"taxon": "s__E_coli", "count": 42}]],
                type=pa.list_(pa.struct([pa.field("taxon", pa.string()), pa.field("count", pa.int64())])),
            ),
            id="frozendict_output_mapping",
        ),
        pytest.param(
            pa.array(["-7|10|1.5|true|12.34|2026-11-30|2026-11-30T10:04:15Z|abcd"], type=pa.string()),
            ";",
            r"^([^|]+)\|([^|]+)\|([^|]+)\|([^|]+)\|([^|]+)\|([^|]+)\|([^|]+)\|([^|]+)$",
            pa.schema(
                [
                    pa.field("i8", pa.int8()),
                    pa.field("u32", pa.uint32()),
                    pa.field("f32", pa.float32()),
                    pa.field("flag", pa.bool_()),
                    pa.field("dec", pa.decimal128(5, 2)),
                    pa.field("dt", pa.date32()),
                    pa.field("ts", pa.timestamp("us", tz="UTC")),
                    pa.field("raw_bin", pa.binary(4)),
                ]
            ),
            None,
            pa.array(
                [
                    [
                        {
                            "i8": -7,
                            "u32": 10,
                            "f32": 1.5,
                            "flag": True,
                            "dec": Decimal("12.34"),
                            "dt": date(2026, 11, 30),
                            "ts": datetime(2026, 11, 30, 10, 4, 15, tzinfo=UTC),
                            "raw_bin": b"abcd",
                        }
                    ]
                ],
                type=pa.list_(
                    pa.struct(
                        [
                            pa.field("i8", pa.int8()),
                            pa.field("u32", pa.uint32()),
                            pa.field("f32", pa.float32()),
                            pa.field("flag", pa.bool_()),
                            pa.field("dec", pa.decimal128(5, 2)),
                            pa.field("dt", pa.date32()),
                            pa.field("ts", pa.timestamp("us", tz="UTC")),
                            pa.field("raw_bin", pa.binary(4)),
                        ]
                    )
                ),
            ),
            id="diverse_scalar_target_types",
        ),
        pytest.param(
            pa.array(["1:2:3:4:5:6:7:8:9"], type=pa.string()),
            ",",
            r"^(\d):(\d):(\d):(\d):(\d):(\d):(\d):(\d):(\d)$",
            pa.schema([pa.field(f"c{idx}", pa.int64()) for idx in range(1, 10)]),
            None,
            pa.array(
                [[{f"c{idx}": idx for idx in range(1, 10)}]],
                type=pa.list_(pa.struct([pa.field(f"c{idx}", pa.int64()) for idx in range(1, 10)])),
            ),
            id="max_nine_fields_default_mapping",
        ),
        pytest.param(
            pa.array([], type=pa.string()),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            None,
            pa.array([], type=pa.list_(pa.struct([pa.field("k", pa.string()), pa.field("v", pa.int64())]))),
            id="zero_row_string_array",
        ),
        pytest.param(
            pa.array([None, None], type=pa.string()),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            None,
            pa.array([None, None], type=pa.list_(pa.struct([pa.field("k", pa.string()), pa.field("v", pa.int64())]))),
            id="all_null_string_array",
        ),
        pytest.param(
            pa.array(["", ""], type=pa.string()),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            None,
            pa.array([[], []], type=pa.list_(pa.struct([pa.field("k", pa.string()), pa.field("v", pa.int64())]))),
            id="all_empty_string_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.string()),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            None,
            pa.chunked_array([], type=pa.list_(pa.struct([pa.field("k", pa.string()), pa.field("v", pa.int64())]))),
            id="zero_chunk_string_chunked_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.large_string()),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            None,
            pa.chunked_array([], type=pa.list_(pa.struct([pa.field("k", pa.string()), pa.field("v", pa.int64())]))),
            id="zero_chunk_large_string_chunked_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.string_view()),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            None,
            pa.chunked_array([], type=pa.list_(pa.struct([pa.field("k", pa.string()), pa.field("v", pa.int64())]))),
            id="zero_chunk_string_view_chunked_array",
        ),
    ],
)
def test_split_regex_parse_valid_columns(
    column: pa.Array | pa.ChunkedArray,
    delimiter: str,
    pattern: str,
    schema: pa.Schema | pa.StructType,
    output_mapping: Mapping[str, str] | None,
    expected: pa.Array | pa.ChunkedArray,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Split string table columns, match regex groups, and cast fields into list-of-struct columns."""
    table = _single_col_table(column)
    expected_table = _single_col_table(expected)
    result = split_regex_parse(table, "col", delimiter, pattern, schema, output_mapping=output_mapping)
    result.validate(full=True)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()
    if isinstance(expected, pa.ChunkedArray):
        assert result.column("col").num_chunks == expected.num_chunks
    assert caplog.records == []


@pytest.mark.parametrize(
    ("column", "delimiter", "pattern", "schema", "expected", "expected_log_substrings"),
    [
        pytest.param(
            pa.array(["o__Archaeoglobales 82.95%;bad_item;o__(c__) 17.05%"], type=pa.string()),
            ";",
            r"^([a-z]__.+) (\d+\.\d+)%$",
            pa.schema(
                [
                    pa.field("ncbi_rank_list", pa.string(), nullable=True),
                    pa.field("percent", pa.float64(), nullable=True),
                ]
            ),
            pa.array(
                [
                    [
                        {"ncbi_rank_list": "o__Archaeoglobales", "percent": 82.95},
                        None,
                        {"ncbi_rank_list": "o__(c__)", "percent": 17.05},
                    ]
                ],
                type=pa.list_(
                    pa.struct(
                        [
                            pa.field("ncbi_rank_list", pa.string(), nullable=True),
                            pa.field("percent", pa.float64(), nullable=True),
                        ]
                    )
                ),
            ),
            ["bad_item"],
            id="regex_mismatch_nullable_fields",
        ),
        pytest.param(
            pa.chunked_array(
                [["o__Archaeoglobales 82.95%;bad_one"], ["bad_two;o__(c__) 17.05%"]],
                type=pa.string(),
            ),
            ";",
            r"^([a-z]__.+) (\d+\.\d+)%$",
            pa.schema(
                [
                    pa.field("ncbi_rank_list", pa.string(), nullable=False),
                    pa.field("percent", pa.float64(), nullable=False),
                ]
            ),
            pa.chunked_array(
                [
                    [[{"ncbi_rank_list": "o__Archaeoglobales", "percent": 82.95}, None]],
                    [[None, {"ncbi_rank_list": "o__(c__)", "percent": 17.05}]],
                ],
                type=pa.list_(
                    pa.struct(
                        [
                            pa.field("ncbi_rank_list", pa.string(), nullable=False),
                            pa.field("percent", pa.float64(), nullable=False),
                        ]
                    )
                ),
            ),
            ["bad_one", "bad_two"],
            id="regex_mismatch_non_nullable_fields_chunked_array",
        ),
        pytest.param(
            pa.array(["o__Archaeoglobales 82.95%;"], type=pa.string()),
            ";",
            r"^([a-z]__.+) (\d+\.\d+)%$",
            pa.schema([pa.field("ncbi_rank_list", pa.string()), pa.field("percent", pa.float64())]),
            pa.array(
                [[{"ncbi_rank_list": "o__Archaeoglobales", "percent": 82.95}, None]],
                type=pa.list_(pa.struct([pa.field("ncbi_rank_list", pa.string()), pa.field("percent", pa.float64())])),
            ),
            ["''"],
            id="trailing_delimiter_logs_empty_item_mismatch",
        ),
        pytest.param(
            pa.array(["a:12.5;b:not_a_float;c:7.5"], type=pa.string()),
            ";",
            r"^([a-z]):([^;]+)$",
            pa.schema([pa.field("name", pa.string()), pa.field("val", pa.float64())]),
            pa.array(
                [[{"name": "a", "val": 12.5}, None, {"name": "c", "val": 7.5}]],
                type=pa.list_(pa.struct([pa.field("name", pa.string()), pa.field("val", pa.float64())])),
            ),
            ["not_a_float"],
            id="float_cast_failure_emits_null_struct",
        ),
        pytest.param(
            pa.array(["a:10:2026-11-30;b:999:bad_date;c:-5:2026-12-01"], type=pa.string()),
            ";",
            r"^([a-z]):([^:]+):([^:]+)$",
            pa.schema(
                [
                    pa.field("name", pa.string(), nullable=False),
                    pa.field("tiny", pa.int8(), nullable=False),
                    pa.field("dt", pa.date32(), nullable=False),
                ]
            ),
            pa.array(
                [
                    [
                        {"name": "a", "tiny": 10, "dt": date(2026, 11, 30)},
                        None,
                        {"name": "c", "tiny": -5, "dt": date(2026, 12, 1)},
                    ]
                ],
                type=pa.list_(
                    pa.struct(
                        [
                            pa.field("name", pa.string(), nullable=False),
                            pa.field("tiny", pa.int8(), nullable=False),
                            pa.field("dt", pa.date32(), nullable=False),
                        ]
                    )
                ),
            ),
            ["'999'"],
            id="overflow_cast_failure_skips_subsequent_field_cast_and_preserves_non_nullable_parquet",
        ),
        pytest.param(
            pa.array(["a:2026-11-30;b:bad_date;bad_regex"], type=pa.string()),
            ";",
            r"^([a-z]):([^;]+)$",
            pa.schema([pa.field("name", pa.string(), nullable=True), pa.field("dt", pa.date32(), nullable=True)]),
            pa.array(
                [[{"name": "a", "dt": date(2026, 11, 30)}, None, None]],
                type=pa.list_(
                    pa.struct(
                        [pa.field("name", pa.string(), nullable=True), pa.field("dt", pa.date32(), nullable=True)]
                    )
                ),
            ),
            ["bad_regex", "bad_date"],
            id="combined_regex_mismatch_and_date_cast_failure",
        ),
    ],
)
def test_split_regex_parse_mismatch_and_cast_errors(
    column: pa.Array | pa.ChunkedArray,
    delimiter: str,
    pattern: str,
    schema: pa.Schema,
    expected: pa.Array | pa.ChunkedArray,
    expected_log_substrings: list[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Log errors and emit null struct slots when split items fail regex matching or type casting."""
    caplog.set_level(logging.ERROR, logger="cdm_data_loaders.core.transforms.xsv_transforms")
    table = _single_col_table(column, "parsed")
    expected_table = _single_col_table(expected, "parsed")
    result = split_regex_parse(table, "parsed", delimiter, pattern, schema)
    result.validate(full=True)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()
    assert len(caplog.records) == len(expected_log_substrings)
    for record, substring in zip(caplog.records, expected_log_substrings, strict=True):
        assert record.levelname == "ERROR"
        assert substring in record.message
    buf = io.BytesIO()
    pq.write_table(result, buf)
    buf.seek(0)
    roundtripped = pq.read_table(buf)
    roundtripped.validate(full=True)
    assert roundtripped.to_pylist() == expected_table.to_pylist()


@pytest.mark.parametrize(
    ("table", "column_name", "delimiter", "pattern", "schema", "options", "expected", "check_parquet"),
    [
        pytest.param(
            pa.table(
                {
                    "raw": pa.array(["a:1;b:2", "c:3"], type=pa.string()),
                    "n": pa.array([10, 20], type=pa.int64()),
                },
                schema=pa.schema(
                    [
                        pa.field("raw", pa.string(), nullable=False, metadata={"src": "gtdb"}),
                        pa.field("n", pa.int64(), nullable=False),
                    ],
                    metadata={"source": "gtdb"},
                ),
            ),
            ("raw",),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {},
            pa.table(
                {
                    "raw": pa.array(
                        [[{"k": "a", "v": 1}, {"k": "b", "v": 2}], [{"k": "c", "v": 3}]],
                        type=pa.list_(pa.struct([pa.field("k", pa.string()), pa.field("v", pa.int64())])),
                    ),
                    "n": pa.array([10, 20], type=pa.int64()),
                },
                schema=pa.schema(
                    [
                        pa.field(
                            "raw",
                            pa.list_(pa.struct([pa.field("k", pa.string()), pa.field("v", pa.int64())])),
                            nullable=False,
                            metadata={"src": "gtdb"},
                        ),
                        pa.field("n", pa.int64(), nullable=False),
                    ],
                    metadata={"source": "gtdb"},
                ),
            ),
            True,
            id="overwrite_preserves_table_and_field_metadata",
        ),
        pytest.param(
            pa.table(
                {"raw": pa.array(["a:1;b:2", None], type=pa.string())},
                schema=pa.schema([pa.field("raw", pa.string(), nullable=True)], metadata={"k": "v"}),
            ),
            "raw",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {"output_column": "parsed_items"},
            pa.table(
                {
                    "raw": pa.array(["a:1;b:2", None], type=pa.string()),
                    "parsed_items": pa.array(
                        [[{"k": "a", "v": 1}, {"k": "b", "v": 2}], None],
                        type=pa.list_(pa.struct([pa.field("k", pa.string()), pa.field("v", pa.int64())])),
                    ),
                },
                schema=pa.schema(
                    [
                        pa.field("raw", pa.string(), nullable=True),
                        pa.field(
                            "parsed_items",
                            pa.list_(pa.struct([pa.field("k", pa.string()), pa.field("v", pa.int64())])),
                            nullable=True,
                        ),
                    ],
                    metadata={"k": "v"},
                ),
            ),
            True,
            id="root_output_column_appends_new_column",
        ),
        pytest.param(
            pa.table(
                {
                    "meta": pa.array(
                        [{"raw": "a:1;b:2", "label": "x"}, None],
                        type=pa.struct([pa.field("raw", pa.string()), pa.field("label", pa.string())]),
                    )
                }
            ),
            ("meta", "raw"),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {},
            pa.table(
                {
                    "meta": pa.array(
                        [{"raw": [{"k": "a", "v": 1}, {"k": "b", "v": 2}], "label": "x"}, None],
                        type=pa.struct(
                            [
                                pa.field(
                                    "raw",
                                    pa.list_(pa.struct([pa.field("k", pa.string()), pa.field("v", pa.int64())])),
                                ),
                                pa.field("label", pa.string()),
                            ]
                        ),
                    )
                }
            ),
            True,
            id="nested_struct_field_overwrite_with_parent_nulls",
        ),
        pytest.param(
            pa.table(
                {
                    "hits": pa.array(
                        [[{"raw": "a:1;b:2", "score": 1.0}], None],
                        type=pa.list_(pa.struct([pa.field("raw", pa.string_view()), pa.field("score", pa.float64())])),
                    )
                }
            ),
            ("hits", "raw"),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {"output_column": "parsed"},
            pa.table(
                {
                    "hits": pa.array(
                        [[{"raw": "a:1;b:2", "score": 1.0, "parsed": [{"k": "a", "v": 1}, {"k": "b", "v": 2}]}], None],
                        type=pa.list_(
                            pa.struct(
                                [
                                    pa.field("raw", pa.string_view()),
                                    pa.field("score", pa.float64()),
                                    pa.field(
                                        "parsed",
                                        pa.list_(pa.struct([pa.field("k", pa.string()), pa.field("v", pa.int64())])),
                                    ),
                                ]
                            )
                        ),
                    )
                }
            ),
            False,
            id="list_of_structs_string_view_output_column",
        ),
        pytest.param(
            pa.table(
                {
                    "by_id": pa.array(
                        [[("k1", {"raw": "a:1"})], None],
                        type=pa.map_(pa.string(), pa.struct([pa.field("raw", pa.string())])),
                    )
                }
            ),
            ("by_id", "value", "raw"),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {},
            pa.table(
                {
                    "by_id": pa.array(
                        [[("k1", {"raw": [{"k": "a", "v": 1}]})], None],
                        type=pa.map_(
                            pa.string(),
                            pa.struct(
                                [
                                    pa.field(
                                        "raw",
                                        pa.list_(pa.struct([pa.field("k", pa.string()), pa.field("v", pa.int64())])),
                                    )
                                ]
                            ),
                        ),
                    )
                }
            ),
            True,
            id="map_value_struct_field_overwrite",
        ),
        pytest.param(
            pa.Table.from_arrays(
                [pa.chunked_array([], type=pa.list_(pa.struct([pa.field("raw", pa.string())])))],
                names=["hits"],
            ),
            ("hits", "raw"),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {"output_column": "parsed"},
            pa.Table.from_arrays(
                [
                    pa.chunked_array(
                        [],
                        type=pa.list_(
                            pa.struct(
                                [
                                    pa.field("raw", pa.string()),
                                    pa.field(
                                        "parsed",
                                        pa.list_(pa.struct([pa.field("k", pa.string()), pa.field("v", pa.int64())])),
                                    ),
                                ]
                            )
                        ),
                    )
                ],
                names=["hits"],
            ),
            True,
            id="zero_chunk_list_of_structs_output_column",
        ),
    ],
)
def test_split_regex_parse_nested_and_output_column(
    table: pa.Table,
    column_name: str | tuple[str, ...],
    delimiter: str,
    pattern: str,
    schema: pa.Schema | pa.StructType,
    options: Mapping[str, object],
    expected: pa.Table,
    check_parquet: bool,
) -> None:
    """Support nested struct and map paths, metadata preservation, and output_column in split_regex_parse."""
    result = split_regex_parse(table, column_name, delimiter, pattern, schema, **options)  # type: ignore[arg-type]
    result.validate(full=True)
    assert result.schema.equals(expected.schema, check_metadata=True)
    assert result.to_pylist() == expected.to_pylist()
    if check_parquet:
        buf = io.BytesIO()
        pq.write_table(result, buf)
        buf.seek(0)
        roundtripped = pq.read_table(buf)
        roundtripped.validate(full=True)
        assert roundtripped.to_pylist() == expected.to_pylist()


@pytest.mark.parametrize(
    ("table", "column_name", "delimiter", "pattern", "schema", "options", "exc_type", "match"),
    [
        pytest.param(
            {"col": ["a:1"]},
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {},
            ValidationError,
            "Input should be an instance of Table",
            id="python_dict_table",
        ),
        pytest.param(
            None,
            "col",
            "",
            "",
            None,
            {},
            ValidationError,
            "Input should be an instance of Table",
            id="none_table_validated_first",
        ),
        pytest.param(
            _single_col_table(pa.array([1, 2], type=pa.int64())),
            "col",
            ";",
            r"^(\d)$",
            pa.schema([pa.field("v", pa.int64())]),
            {},
            TypeError,
            "Unsupported column data type: int64",
            id="int64_column",
        ),
        pytest.param(
            _single_col_table(pa.array([1.5], type=pa.float64())),
            "col",
            ";",
            r"^(.+)$",
            pa.schema([pa.field("v", pa.string())]),
            {},
            TypeError,
            "Unsupported column data type: double",
            id="float64_column",
        ),
        pytest.param(
            _single_col_table(pa.array([["a:1"]], type=pa.list_(pa.string()))),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {},
            TypeError,
            "Unsupported column data type:",
            id="list_string_column",
        ),
        pytest.param(
            _single_col_table(pa.array([None], type=pa.null())),
            "col",
            ";",
            r"^(.+)$",
            pa.schema([pa.field("v", pa.string())]),
            {},
            TypeError,
            "Unsupported column data type: null",
            id="null_column",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            123,
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {},
            ValidationError,
            "Input should be a valid string",
            id="int_column_name",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            (),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {},
            ValidationError,
            "Value should have at least 1 item after validation",
            id="empty_sequence_column_name",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "missing",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {},
            KeyError,
            "Column 'missing' not found in table schema",
            id="missing_root_column",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            None,
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {},
            ValidationError,
            "Input should be a valid string",
            id="none_delimiter",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            123,
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {},
            ValidationError,
            "Input should be a valid string",
            id="int_delimiter",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            b";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {},
            ValidationError,
            "Input should be a valid string",
            id="bytes_delimiter",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            "",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {},
            ValidationError,
            "String should have at least 1 character",
            id="empty_delimiter",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            None,
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {},
            ValidationError,
            "Input should be a valid string",
            id="none_pattern",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            123,
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {},
            ValidationError,
            "Input should be a valid string",
            id="int_pattern",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            b"a",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {},
            ValidationError,
            "Input should be a valid string",
            id="bytes_pattern",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            "",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {},
            ValidationError,
            "String should have at least 1 character",
            id="empty_pattern",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            "[unclosed",
            pa.schema([pa.field("k", pa.string())]),
            {},
            pa.ArrowInvalid,
            "Invalid regular expression",
            id="invalid_re2_pattern_non_empty",
        ),
        pytest.param(
            _single_col_table(pa.array([], type=pa.string())),
            "col",
            ";",
            "[unclosed",
            pa.schema([pa.field("k", pa.string())]),
            {},
            pa.ArrowInvalid,
            "Invalid regular expression",
            id="invalid_re2_pattern_empty_array",
        ),
        pytest.param(
            _single_col_table(pa.chunked_array([], type=pa.string())),
            "col",
            ";",
            "[unclosed",
            pa.schema([pa.field("k", pa.string())]),
            {},
            pa.ArrowInvalid,
            "Invalid regular expression",
            id="invalid_re2_pattern_zero_chunk",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            None,
            {},
            ValidationError,
            "Input should be an instance of Schema",
            id="none_schema",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            {"k": "string"},
            {},
            ValidationError,
            "Input should be an instance of Schema",
            id="dict_schema",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([]),
            {},
            ValueError,
            "schema must contain at least one field",
            id="empty_schema",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.struct([]),
            {},
            ValueError,
            "schema must contain at least one field",
            id="empty_struct_type",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("", pa.string())]),
            {},
            ValueError,
            "schema field names must be non-empty strings",
            id="empty_schema_field_name",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("   ", pa.string())]),
            {},
            ValueError,
            "schema field names must be non-empty strings",
            id="whitespace_schema_field_name",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("k", pa.int64())]),
            {},
            ValueError,
            "Duplicate field name 'k' in schema",
            id="duplicate_field_names_in_schema",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.struct([pa.field("k", pa.string()), pa.field("k", pa.int64())]),
            {},
            ValueError,
            "Duplicate field name 'k' in schema",
            id="duplicate_field_names_in_struct_type",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^(.+)$",
            pa.schema([pa.field("items", pa.list_(pa.string()))]),
            {},
            TypeError,
            "Unsupported schema field data type for 'items'",
            id="nested_list_schema_field",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^(.+)$",
            pa.schema([pa.field("sub", pa.struct([pa.field("x", pa.string())]))]),
            {},
            TypeError,
            "Unsupported schema field data type for 'sub'",
            id="nested_struct_schema_field",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^(.+)$",
            pa.schema([pa.field("cat", pa.dictionary(pa.int32(), pa.string()))]),
            {},
            TypeError,
            "Unsupported schema field data type for 'cat'",
            id="dictionary_schema_field",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^(.+)$",
            pa.schema([pa.field("n", pa.null())]),
            {},
            TypeError,
            "Unsupported schema field data type for 'n'",
            id="null_schema_field",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^(.+)$",
            pa.schema([pa.field("ree", pa.run_end_encoded(pa.int32(), pa.string()))]),
            {},
            TypeError,
            "Unsupported schema field data type for 'ree'",
            id="run_end_encoded_schema_field",
        ),
        pytest.param(
            _single_col_table(pa.array(["10:04:15"], type=pa.string())),
            "col",
            ";",
            r"^(.+)$",
            pa.schema([pa.field("t", pa.time64("us"))]),
            {},
            TypeError,
            "Unsupported schema field data type for 't'",
            id="uncastable_time64_schema_field",
        ),
        pytest.param(
            _single_col_table(pa.array(["10"], type=pa.string())),
            "col",
            ";",
            r"^(.+)$",
            pa.schema([pa.field("dur", pa.duration("s"))]),
            {},
            TypeError,
            "Unsupported schema field data type for 'dur'",
            id="uncastable_duration_schema_field",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {"output_mapping": ["k", "v"]},
            ValidationError,
            "Input should be a valid dictionary",
            id="non_mapping_output_mapping",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {"output_mapping": {1: r"\1", "v": r"\2"}},
            ValidationError,
            "Input should be a valid string",
            id="non_str_output_mapping_key",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {"output_mapping": {"k": r"\1", "v": 2}},
            ValidationError,
            "Input should be a valid string",
            id="non_str_output_mapping_value",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {"output_mapping": {"k": r"\1"}},
            ValueError,
            r"output_mapping is missing schema fields: \['v'\]",
            id="missing_field_in_output_mapping",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {"output_mapping": {"k": r"\1", "v": r"\2", "extra": r"\1"}},
            ValueError,
            r"output_mapping contains unknown fields not in schema: \['extra'\]",
            id="extra_field_in_output_mapping",
        ),
        pytest.param(
            _single_col_table(pa.array(["1:2:3:4:5:6:7:8:9:10"], type=pa.string())),
            "col",
            ";",
            r"^(.+)$",
            pa.schema([pa.field(f"c{idx}", pa.string()) for idx in range(1, 11)]),
            {},
            ValueError,
            "Default output_mapping supports at most 9 schema fields",
            id="ten_fields_with_default_output_mapping",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64()), pa.field("w", pa.string())]),
            {},
            pa.ArrowInvalid,
            "Invalid replacement string",
            id="default_output_mapping_exceeds_capture_groups",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {"output_mapping": {"k": r"\1", "v": r"\3"}},
            pa.ArrowInvalid,
            "Invalid replacement string",
            id="explicit_output_mapping_out_of_range_backreference",
        ),
        pytest.param(
            _single_col_table(pa.chunked_array([], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {"output_mapping": {"k": r"\q", "v": r"\2"}},
            pa.ArrowInvalid,
            "Invalid replacement string",
            id="invalid_re2_escape_zero_chunk",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {"unknown": 1},
            ValidationError,
            "Extra inputs are not permitted",
            id="unknown_option_kwarg",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {"output_column": "   "},
            ValidationError,
            r"String should match pattern '\\S'",
            id="blank_output_column",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"], type=pa.string())),
            "col",
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {"output_column": "col"},
            ValueError,
            "Output column 'col' already exists in table schema",
            id="root_output_column_collision",
        ),
        pytest.param(
            _single_col_table(pa.array([{"raw": "a:1"}], type=pa.struct([pa.field("raw", pa.string())]))),
            ("col", "raw"),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {"output_column": "raw"},
            ValueError,
            "Output field 'raw' already exists in struct type",
            id="nested_output_column_collision",
        ),
        pytest.param(
            _single_col_table(pa.array([[("k", "a:1")]], type=pa.map_(pa.string(), pa.string()))),
            ("col", "value"),
            ";",
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("k", pa.string()), pa.field("v", pa.int64())]),
            {"output_column": "out"},
            TypeError,
            "Parent of 'value' in",
            id="nested_output_column_into_map_not_struct",
        ),
    ],
)
def test_split_regex_parse_invalid_inputs(
    table: object,
    column_name: object,
    delimiter: object,
    pattern: object,
    schema: object,
    options: Mapping[str, object],
    exc_type: type[Exception],
    match: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Reject invalid tables, column names, delimiters, patterns, schemas, and options."""
    with pytest.raises(exc_type, match=match):
        split_regex_parse(
            table,  # type: ignore[arg-type]
            column_name,  # type: ignore[arg-type]
            delimiter,  # type: ignore[arg-type]
            pattern,  # type: ignore[arg-type]
            schema,  # type: ignore[arg-type]
            **options,  # type: ignore[arg-type]
        )
    assert caplog.records == []
