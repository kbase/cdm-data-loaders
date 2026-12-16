"""Tests for `cdm_data_loaders.core.transforms.pyarrow_transforms`."""

import io
import logging
from collections.abc import Mapping
from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from cdm_data_loaders.core.transforms.pyarrow_transforms import (
    NullSentinelOptions,
    PreferredPrefixOptions,
    PrefixOptions,
    RegexParseOptions,
    RegexReplaceOptions,
    ToBooleanOptions,
    iso_date,
    null_sentinel,
    preferred_prefix,
    prefix_column,
    regex_parse,
    regex_replace,
    split_column_to_list,
    to_boolean,
)


def _single_col_table(column: pa.Array | pa.ChunkedArray, name: str = "col") -> pa.Table:
    """Wrap a single Arrow array or chunked array into a 1-column ``pa.Table``."""
    return pa.Table.from_arrays([column], names=[name])


@pytest.mark.parametrize(
    ("column", "prefix", "expected"),
    [
        pytest.param(
            pa.array(["alpha", "", None], type=pa.string()),
            "taxon:",
            pa.array(["taxon:alpha", "taxon:", None], type=pa.string()),
            id="string_array_null_and_empty",
        ),
        pytest.param(
            pa.chunked_array([["alpha", None], ["", "beta"]], type=pa.large_string()),
            "pre-",
            pa.chunked_array([["pre-alpha", None], ["pre-", "pre-beta"]], type=pa.large_string()),
            id="large_string_chunked_array_preserves_chunks",
        ),
        pytest.param(
            pa.array(["alpha", None], type=pa.string_view()),
            "taxon:",
            pa.array(["taxon:alpha", None], type=pa.string_view()),
            id="string_view_array_preserves_type",
        ),
        pytest.param(
            pa.array([], type=pa.string()),
            "taxon:",
            pa.array([], type=pa.string()),
            id="empty_string_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.string()),
            "taxon:",
            pa.chunked_array([], type=pa.string()),
            id="zero_chunk_string_chunked_array",
        ),
        pytest.param(
            pa.array([["alpha", "", None], None, []], type=pa.list_(pa.string())),
            "taxon:",
            pa.array([["taxon:alpha", "taxon:", None], None, []], type=pa.list_(pa.string())),
            id="list_string_array",
        ),
        pytest.param(
            pa.array([[["alpha"], None], None], type=pa.large_list(pa.list_(pa.string()))).slice(1, 1),
            "taxon:",
            pa.array([None], type=pa.large_list(pa.list_(pa.string()))),
            id="sliced_nested_list_array",
        ),
        pytest.param(
            pa.array(["alpha", None], type=pa.string()),
            "",
            pa.array(["alpha", None], type=pa.string()),
            id="empty_prefix",
        ),
    ],
)
def test_prefix_column_scalar_and_list_columns(
    column: pa.Array | pa.ChunkedArray,
    prefix: str,
    expected: pa.Array | pa.ChunkedArray,
) -> None:
    """Prefix scalar and nested list string values while preserving Arrow types and chunks."""
    result = prefix_column(_single_col_table(column), "col", prefix)
    expected_table = _single_col_table(expected)
    result.validate(full=True)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()
    if isinstance(expected, pa.ChunkedArray):
        assert result.column("col").num_chunks == expected.num_chunks


@pytest.mark.parametrize(
    ("options", "supply_options", "expected"),
    [
        pytest.param(None, False, ["taxon:alpha", "taxon:", None], id="options_omitted"),
        pytest.param(None, True, ["taxon:alpha", "taxon:", None], id="options_none"),
        pytest.param(PrefixOptions(), True, ["taxon:alpha", "taxon:", None], id="options_defaults"),
        pytest.param(
            PrefixOptions(preserve_empty=False, allow_integer=False),
            True,
            ["taxon:alpha", "taxon:", None],
            id="preserve_empty_false_allow_integer_false",
        ),
        pytest.param(
            PrefixOptions(preserve_empty=False, allow_integer=True),
            True,
            ["taxon:alpha", "taxon:", None],
            id="preserve_empty_false_allow_integer_true",
        ),
        pytest.param(
            PrefixOptions(preserve_empty=True, allow_integer=False),
            True,
            ["taxon:alpha", "", None],
            id="preserve_empty_true_allow_integer_false",
        ),
        pytest.param(
            PrefixOptions(preserve_empty=True, allow_integer=True),
            True,
            ["taxon:alpha", "", None],
            id="preserve_empty_true_allow_integer_true",
        ),
    ],
)
def test_prefix_column_string_options(
    options: PrefixOptions | None,
    supply_options: bool,
    expected: list[str | None],
) -> None:
    """Apply every PrefixOptions combination to strings, including omitted and null options."""
    table = _single_col_table(pa.array(["alpha", "", None], type=pa.string()))
    kwargs = {"options": options} if supply_options else {}
    result = prefix_column(table, "col", "taxon:", **kwargs)
    assert result.to_pylist() == [{"col": value} for value in expected]


@pytest.mark.parametrize(
    ("options", "supply_options", "expected"),
    [
        pytest.param(None, False, TypeError, id="options_omitted"),
        pytest.param(None, True, TypeError, id="options_none"),
        pytest.param(PrefixOptions(), True, TypeError, id="options_defaults"),
        pytest.param(
            PrefixOptions(preserve_empty=False, allow_integer=False), True, TypeError, id="integer_disallowed"
        ),
        pytest.param(
            PrefixOptions(preserve_empty=False, allow_integer=True),
            True,
            ["taxon:1", "taxon:0", None],
            id="preserve_empty_false_allow_integer_true",
        ),
        pytest.param(
            PrefixOptions(preserve_empty=True, allow_integer=False),
            True,
            TypeError,
            id="integer_disallowed_preserve_empty",
        ),
        pytest.param(
            PrefixOptions(preserve_empty=True, allow_integer=True),
            True,
            ["taxon:1", "taxon:0", None],
            id="preserve_empty_true_allow_integer_true",
        ),
    ],
)
def test_prefix_column_integer_options(
    options: PrefixOptions | None,
    supply_options: bool,
    expected: list[str | None] | type[TypeError],
) -> None:
    """Allow integer values only when PrefixOptions enables integer handling."""
    table = _single_col_table(pa.array([1, 0, None], type=pa.int64()))
    kwargs = {"options": options} if supply_options else {}
    if expected is TypeError:
        with pytest.raises(TypeError, match="Unsupported column data type: int64"):
            prefix_column(table, "col", "taxon:", **kwargs)
    else:
        result = prefix_column(table, "col", "taxon:", **kwargs)
        assert result.schema.field("col").type == pa.string()
        assert result.to_pylist() == [{"col": value} for value in expected]


def test_prefix_column_nested_field_and_output_column() -> None:
    """Prefix a nested struct field and append the result without changing the source field."""
    hit_type = pa.struct(
        [
            pa.field("name", pa.string(), metadata={"source": "test"}),
            pa.field("rank", pa.string(), nullable=False),
        ]
    )
    table = pa.Table.from_arrays(
        [
            pa.array(
                [[{"name": "alpha", "rank": "species"}], None],
                type=pa.list_(hit_type),
            )
        ],
        schema=pa.schema([pa.field("hits", pa.list_(hit_type))], metadata={"dataset": "test"}),
    )
    result = prefix_column(table, ("hits", "name"), "taxon:", options=PrefixOptions(output_column="qualified_name"))
    expected_hit_type = pa.struct(
        [
            pa.field("name", pa.string(), metadata={"source": "test"}),
            pa.field("rank", pa.string(), nullable=False),
            pa.field("qualified_name", pa.string()),
        ]
    )
    expected = pa.Table.from_arrays(
        [
            pa.array(
                [[{"name": "alpha", "rank": "species", "qualified_name": "taxon:alpha"}], None],
                type=pa.list_(expected_hit_type),
            )
        ],
        schema=pa.schema(
            [pa.field("hits", pa.list_(expected_hit_type))],
            metadata={"dataset": "test"},
        ),
    )
    result.validate(full=True)
    assert result.schema.equals(expected.schema, check_metadata=True)
    assert result.to_pylist() == expected.to_pylist()


@pytest.mark.parametrize(
    ("table", "column_name", "prefix", "output_column", "exc_type", "match"),
    [
        pytest.param(
            {"col": ["alpha"]},
            "col",
            "taxon:",
            None,
            ValidationError,
            "Input should be an instance of Table",
            id="python_dict_table",
        ),
        pytest.param(
            _single_col_table(pa.array([1], type=pa.int64())),
            "col",
            "taxon:",
            None,
            TypeError,
            "Unsupported column data type: int64",
            id="integer_column",
        ),
        pytest.param(
            _single_col_table(pa.array(["alpha"], type=pa.string())),
            "missing",
            "taxon:",
            None,
            KeyError,
            "Column 'missing' not found in table schema",
            id="missing_column",
        ),
        pytest.param(
            _single_col_table(pa.array(["alpha"], type=pa.string())),
            "col",
            None,
            None,
            ValidationError,
            "Input should be a valid string",
            id="none_prefix",
        ),
        pytest.param(
            _single_col_table(pa.array(["alpha"], type=pa.string())),
            "col",
            1,
            None,
            ValidationError,
            "Input should be a valid string",
            id="integer_prefix",
        ),
        pytest.param(
            _single_col_table(pa.array(["alpha"], type=pa.string())),
            "col",
            "taxon:",
            "col",
            ValueError,
            "Output column 'col' already exists in table schema",
            id="duplicate_output_column",
        ),
    ],
)
def test_prefix_column_invalid_inputs(
    table: object,
    column_name: object,
    prefix: object,
    output_column: object,
    exc_type: type[Exception],
    match: str,
) -> None:
    """Reject invalid tables, targets, prefixes, and output columns."""
    with pytest.raises(exc_type, match=match):
        prefix_column(
            table,  # type: ignore[arg-type]
            column_name,  # type: ignore[arg-type]
            prefix,  # type: ignore[arg-type]
            options=PrefixOptions(output_column=output_column) if output_column is not None else None,  # type: ignore[arg-type]
        )


@pytest.mark.parametrize(
    ("column", "expected"),
    [
        pytest.param(
            pa.array(["2026-11-30", None, "2024-02-29", "0001-01-01"], type=pa.string()),
            pa.array([date(2026, 11, 30), None, date(2024, 2, 29), date(1, 1, 1)], type=pa.date32()),
            id="string_array_valid_dates_null_and_leap_day",
        ),
        pytest.param(
            pa.chunked_array([["2026-11-30", None], ["2024-02-29"]], type=pa.string()),
            pa.chunked_array([[date(2026, 11, 30), None], [date(2024, 2, 29)]], type=pa.date32()),
            id="string_chunked_array_preserves_chunks",
        ),
        pytest.param(
            pa.array(["2026-11-30", None], type=pa.large_string()),
            pa.array([date(2026, 11, 30), None], type=pa.date32()),
            id="large_string_array",
        ),
        pytest.param(
            pa.array(["2026-11-30", None], type=pa.string_view()),
            pa.array([date(2026, 11, 30), None], type=pa.date32()),
            id="string_view_array",
        ),
        pytest.param(
            pa.array([], type=pa.string()),
            pa.array([], type=pa.date32()),
            id="empty_string_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.string()),
            pa.chunked_array([], type=pa.date32()),
            id="zero_chunk_string_chunked_array",
        ),
        pytest.param(
            pa.array([["2026-11-30", None], None, [], ["2024-02-29"]], type=pa.list_(pa.string())),
            pa.array([[date(2026, 11, 30), None], None, [], [date(2024, 2, 29)]], type=pa.list_(pa.date32())),
            id="list_string_array",
        ),
        pytest.param(
            pa.array([["2026-11-30"], None], type=pa.large_list(pa.string_view())).slice(1, 1),
            pa.array([None], type=pa.large_list(pa.date32())),
            id="sliced_large_list_string_view_array",
        ),
    ],
)
def test_iso_date_scalar_and_list_columns(
    column: pa.Array | pa.ChunkedArray,
    expected: pa.Array | pa.ChunkedArray,
) -> None:
    """Convert valid ISO date strings in scalar and list columns to date32 values."""
    result = iso_date(_single_col_table(column), "col")
    expected_table = _single_col_table(expected)
    result.validate(full=True)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()
    if isinstance(expected, pa.ChunkedArray):
        assert result.column("col").num_chunks == expected.num_chunks


@pytest.mark.parametrize(
    ("column", "field_path", "output_column", "expected"),
    [
        pytest.param(
            pa.array(
                [{"release_date": "2026-11-30", "n": 1}, None],
                type=pa.struct(
                    [
                        pa.field("release_date", pa.string(), nullable=False, metadata={"src": "gtdb"}),
                        pa.field("n", pa.int64(), nullable=False),
                    ]
                ),
            ),
            "release_date",
            None,
            pa.array(
                [{"release_date": date(2026, 11, 30), "n": 1}, None],
                type=pa.struct(
                    [
                        pa.field("release_date", pa.date32(), nullable=False, metadata={"src": "gtdb"}),
                        pa.field("n", pa.int64(), nullable=False),
                    ]
                ),
            ),
            id="struct_field_preserves_metadata_and_parent_nulls",
        ),
        pytest.param(
            pa.array(
                [[{"release_date": "2026-11-30"}], None],
                type=pa.list_(pa.struct([pa.field("release_date", pa.string())])),
            ),
            "release_date",
            "parsed_date",
            pa.array(
                [[{"release_date": "2026-11-30", "parsed_date": date(2026, 11, 30)}], None],
                type=pa.list_(pa.struct([pa.field("release_date", pa.string()), pa.field("parsed_date", pa.date32())])),
            ),
            id="list_struct_appends_sibling_date_field",
        ),
        pytest.param(
            pa.array(
                [[("primary", "2026-11-30")], None],
                type=pa.map_(pa.string(), pa.string(), keys_sorted=True),
            ),
            "value",
            None,
            pa.array(
                [[("primary", date(2026, 11, 30))], None],
                type=pa.map_(pa.string(), pa.date32(), keys_sorted=True),
            ),
            id="map_value_preserves_keys_sorted",
        ),
    ],
)
def test_iso_date_nested_field_path(
    column: pa.Array,
    field_path: str,
    output_column: str | None,
    expected: pa.Array,
) -> None:
    """Convert ISO dates along nested struct, list, and map paths."""
    result = iso_date(_single_col_table(column), ("col", field_path), output_column=output_column)
    expected_table = _single_col_table(expected)
    result.validate(full=True)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()
    buf = io.BytesIO()
    pq.write_table(result, buf)
    buf.seek(0)
    assert pq.read_table(buf).to_pylist() == expected_table.to_pylist()


def test_iso_date_table_metadata_and_output_column() -> None:
    """Append a top-level date column while preserving table metadata and source values."""
    table = pa.table(
        {"release_date": pa.array(["2026-11-30", None], type=pa.string())},
        schema=pa.schema(
            [pa.field("release_date", pa.string(), nullable=False, metadata={"src": "gtdb"})],
            metadata={"source": "gtdb"},
        ),
    )
    expected = pa.table(
        {
            "release_date": pa.array(["2026-11-30", None], type=pa.string()),
            "parsed_date": pa.array([date(2026, 11, 30), None], type=pa.date32()),
        },
        schema=pa.schema(
            [
                pa.field("release_date", pa.string(), nullable=False, metadata={"src": "gtdb"}),
                pa.field("parsed_date", pa.date32(), nullable=False),
            ],
            metadata={"source": "gtdb"},
        ),
    )
    result = iso_date(table, "release_date", output_column="parsed_date")
    result.validate(full=True)
    assert result.schema.equals(expected.schema, check_metadata=True)
    assert result.to_pylist() == expected.to_pylist()


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("2026-11-3", id="non_zero_padded_day"),
        pytest.param("2026-1-03", id="non_zero_padded_month"),
        pytest.param("26-11-30", id="two_digit_year"),
        pytest.param("2026-02-29", id="invalid_leap_day"),
        pytest.param("2026-13-01", id="invalid_month"),
        pytest.param("2026-01-00", id="zero_day"),
        pytest.param("2026-01-01 00:00:00", id="timestamp_string"),
    ],
)
def test_iso_date_invalid_date_strings(value: str) -> None:
    """Reject malformed ISO strings and invalid calendar dates."""
    table = _single_col_table(pa.array([value], type=pa.string()))
    with pytest.raises(pa.ArrowInvalid, match="Failed to parse string"):
        iso_date(table, "col")


@pytest.mark.parametrize(
    ("table", "column_name", "output_column", "error", "match"),
    [
        pytest.param(None, "col", None, ValidationError, "Input should be an instance of Table", id="none_table"),
        pytest.param(
            _single_col_table(pa.array([], type=pa.string())),
            "",
            None,
            ValidationError,
            "String should match pattern",
            id="blank_column",
        ),
        pytest.param(
            _single_col_table(pa.array([], type=pa.string())),
            "col",
            "",
            ValidationError,
            "output_column",
            id="blank_output_column",
        ),
        pytest.param(
            _single_col_table(pa.array([], type=pa.string())),
            "missing",
            None,
            KeyError,
            "Column 'missing' not found",
            id="missing_column",
        ),
        pytest.param(
            _single_col_table(pa.array([1], type=pa.int64())),
            "col",
            None,
            TypeError,
            "Unsupported column data type",
            id="non_string_column",
        ),
        pytest.param(
            _single_col_table(pa.array(["2026-11-30"], type=pa.string())),
            "col",
            "col",
            ValueError,
            "Output column 'col' already exists",
            id="existing_output_column",
        ),
    ],
)
def test_iso_date_invalid_inputs(
    table: object,
    column_name: object,
    output_column: object,
    error: type[Exception],
    match: str,
) -> None:
    """Reject invalid transform arguments, missing columns, and unsupported types."""
    with pytest.raises(error, match=match):
        iso_date(table, column_name, output_column=output_column)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("column", "expected"),
    [
        pytest.param(
            pa.array(["true", "T", "Yes", "y", "1", "false", "F", "No", "n", "0", None], type=pa.string()),
            pa.array([True, True, True, True, True, False, False, False, False, False, None], type=pa.bool_()),
            id="string_array_default_tokens_case_insensitive",
        ),
        pytest.param(
            pa.array(["  true  ", "\tno\n", None], type=pa.string()),
            pa.array([True, False, None], type=pa.bool_()),
            id="string_array_trims_whitespace",
        ),
        pytest.param(
            pa.array(["", "   ", None], type=pa.string()),
            pa.array([None, None, None], type=pa.bool_()),
            id="empty_and_whitespace_strings_become_null",
        ),
        pytest.param(
            pa.chunked_array([["yes", None], ["no"]], type=pa.string()),
            pa.chunked_array([[True, None], [False]], type=pa.bool_()),
            id="string_chunked_array_preserves_chunks",
        ),
        pytest.param(
            pa.array(["true", None], type=pa.large_string()),
            pa.array([True, None], type=pa.bool_()),
            id="large_string_array",
        ),
        pytest.param(
            pa.array(["true", None], type=pa.string_view()),
            pa.array([True, None], type=pa.bool_()),
            id="string_view_array",
        ),
        pytest.param(
            pa.array([], type=pa.string()),
            pa.array([], type=pa.bool_()),
            id="empty_string_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.string()),
            pa.chunked_array([], type=pa.bool_()),
            id="zero_chunk_string_chunked_array",
        ),
        pytest.param(
            pa.array([["true", None], None, [], ["0"]], type=pa.list_(pa.string())),
            pa.array([[True, None], None, [], [False]], type=pa.list_(pa.bool_())),
            id="list_string_array",
        ),
        pytest.param(
            pa.array([True, None, False], type=pa.bool_()),
            pa.array([True, None, False], type=pa.bool_()),
            id="bool_array_passthrough",
        ),
    ],
)
def test_to_boolean_scalar_and_list_columns(
    column: pa.Array | pa.ChunkedArray,
    expected: pa.Array | pa.ChunkedArray,
) -> None:
    """Convert default boolean tokens in scalar and list columns to bool values."""
    result = to_boolean(_single_col_table(column), "col")
    expected_table = _single_col_table(expected)
    result.validate(full=True)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()
    if isinstance(expected, pa.ChunkedArray):
        assert result.column("col").num_chunks == expected.num_chunks


def test_to_boolean_custom_tokens() -> None:
    """Map user-supplied true and false tokens to bool values."""
    table = _single_col_table(pa.array(["reference", "other", "REFERENCE", None], type=pa.string()))
    result = to_boolean(table, "col", options=ToBooleanOptions(true=["reference"], false=["other"]))
    assert result.to_pydict() == {"col": [True, False, True, None]}


def test_to_boolean_output_column_preserves_source() -> None:
    """Append a new bool column while preserving the source string column."""
    table = _single_col_table(pa.array(["yes", "no", None], type=pa.string()))
    result = to_boolean(table, "col", options=ToBooleanOptions(output_column="col_bool"))
    assert result.to_pydict() == {
        "col": ["yes", "no", None],
        "col_bool": [True, False, None],
    }


@pytest.mark.parametrize(
    ("column", "field_path", "output_column", "expected"),
    [
        pytest.param(
            pa.array(
                [{"is_ref": "yes", "n": 1}, None],
                type=pa.struct(
                    [
                        pa.field("is_ref", pa.string(), nullable=False, metadata={"src": "gtdb"}),
                        pa.field("n", pa.int64(), nullable=False),
                    ]
                ),
            ),
            "is_ref",
            None,
            pa.array(
                [{"is_ref": True, "n": 1}, None],
                type=pa.struct(
                    [
                        pa.field("is_ref", pa.bool_(), nullable=False, metadata={"src": "gtdb"}),
                        pa.field("n", pa.int64(), nullable=False),
                    ]
                ),
            ),
            id="struct_field_preserves_metadata_and_parent_nulls",
        ),
        pytest.param(
            pa.array(
                [[{"is_ref": "no"}], None],
                type=pa.list_(pa.struct([pa.field("is_ref", pa.string())])),
            ),
            "is_ref",
            "parsed_is_ref",
            pa.array(
                [[{"is_ref": "no", "parsed_is_ref": False}], None],
                type=pa.list_(pa.struct([pa.field("is_ref", pa.string()), pa.field("parsed_is_ref", pa.bool_())])),
            ),
            id="list_struct_appends_sibling_bool_field",
        ),
        pytest.param(
            pa.array(
                [[("primary", "true")], None],
                type=pa.map_(pa.string(), pa.string(), keys_sorted=True),
            ),
            "value",
            None,
            pa.array(
                [[("primary", True)], None],
                type=pa.map_(pa.string(), pa.bool_(), keys_sorted=True),
            ),
            id="map_value_preserves_keys_sorted",
        ),
    ],
)
def test_to_boolean_nested_field_path(
    column: pa.Array,
    field_path: str,
    output_column: str | None,
    expected: pa.Array,
) -> None:
    """Convert boolean tokens along nested struct, list, and map paths."""
    result = to_boolean(
        _single_col_table(column),
        ("col", field_path),
        options=ToBooleanOptions(output_column=output_column),
    )
    expected_table = _single_col_table(expected)
    result.validate(full=True)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("maybe", id="unknown_token"),
        pytest.param("2", id="numeric_outside_default_tokens"),
        pytest.param("truthy", id="near_miss_token"),
    ],
)
def test_to_boolean_unrecognized_values(value: str) -> None:
    """Reject values that match neither the true nor false token sets."""
    table = _single_col_table(pa.array([value], type=pa.string()))
    with pytest.raises(pa.ArrowInvalid, match="Unrecognized boolean value"):
        to_boolean(table, "col")


def test_to_boolean_overlapping_token_sets() -> None:
    """Reject true and false token sets that overlap after normalization."""
    table = _single_col_table(pa.array(["yes"], type=pa.string()))
    with pytest.raises(ValueError, match="overlap"):
        to_boolean(table, "col", options=ToBooleanOptions(true=["yes"], false=[" YES "]))


@pytest.mark.parametrize(
    ("table", "column_name", "output_column", "error", "match"),
    [
        pytest.param(None, "col", None, ValidationError, "Input should be an instance of Table", id="none_table"),
        pytest.param(
            _single_col_table(pa.array([], type=pa.string())),
            "",
            None,
            ValidationError,
            "String should match pattern",
            id="blank_column",
        ),
        pytest.param(
            _single_col_table(pa.array([], type=pa.string())),
            "col",
            "",
            ValidationError,
            "output_column",
            id="blank_output_column",
        ),
        pytest.param(
            _single_col_table(pa.array([], type=pa.string())),
            "missing",
            None,
            KeyError,
            "Column 'missing' not found",
            id="missing_column",
        ),
        pytest.param(
            _single_col_table(pa.array([1], type=pa.int64())),
            "col",
            None,
            TypeError,
            "Unsupported column data type",
            id="non_string_column",
        ),
        pytest.param(
            _single_col_table(pa.array(["true"], type=pa.string())),
            "col",
            "col",
            ValueError,
            "Output column 'col' already exists",
            id="existing_output_column",
        ),
    ],
)
def test_to_boolean_invalid_inputs(
    table: object,
    column_name: object,
    output_column: object,
    error: type[Exception],
    match: str,
) -> None:
    """Reject invalid transform arguments, missing columns, and unsupported types."""
    with pytest.raises(error, match=match):
        to_boolean(
            table,  # type: ignore[arg-type]
            column_name,  # type: ignore[arg-type]
            options=ToBooleanOptions(output_column=output_column) if output_column is not None else None,  # type: ignore[arg-type]
        )


@pytest.mark.parametrize(
    ("column", "expected"),
    [
        pytest.param(
            pa.array(["ABC", "N/A", None, "none", " null ", "", "-", "nan", "nil", "na"], type=pa.string()),
            pa.array(["ABC", None, None, None, None, None, None, None, None, None], type=pa.string()),
            id="string_array_default_sentinels",
        ),
        pytest.param(
            pa.chunked_array([["null", "keep"], ["None", None]], type=pa.string()),
            pa.chunked_array([[None, "keep"], [None, None]], type=pa.string()),
            id="string_chunked_array_preserves_chunks",
        ),
        pytest.param(
            pa.array(["null", "keep"], type=pa.large_string()),
            pa.array([None, "keep"], type=pa.large_string()),
            id="large_string_array",
        ),
        pytest.param(
            pa.array(["null", "keep"], type=pa.string_view()),
            pa.array([None, "keep"], type=pa.string_view()),
            id="string_view_array",
        ),
        pytest.param(
            pa.array([], type=pa.string()),
            pa.array([], type=pa.string()),
            id="empty_string_array",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.string()),
            pa.chunked_array([], type=pa.string()),
            id="zero_chunk_string_chunked_array",
        ),
        pytest.param(
            pa.array([["null", None], None, [], ["keep"]], type=pa.list_(pa.string())),
            pa.array([[None, None], None, [], ["keep"]], type=pa.list_(pa.string())),
            id="list_string_array",
        ),
    ],
)
def test_null_sentinel_scalar_and_list_columns(
    column: pa.Array | pa.ChunkedArray,
    expected: pa.Array | pa.ChunkedArray,
) -> None:
    """Replace default NULL sentinel tokens in scalar and list columns with nulls."""
    result = null_sentinel(_single_col_table(column), "col")
    expected_table = _single_col_table(expected)
    result.validate(full=True)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()
    if isinstance(expected, pa.ChunkedArray):
        assert result.column("col").num_chunks == expected.num_chunks


def test_null_sentinel_custom_sentinels_and_matching_flags() -> None:
    """Honor custom sentinel tokens, case-sensitive matching, and disabled trimming."""
    table = _single_col_table(pa.array(["missing", "Missing", " missing ", "keep"], type=pa.string()))
    result = null_sentinel(table, "col", options=NullSentinelOptions(sentinels=["missing"], case_sensitive=True))
    assert result.to_pydict() == {"col": [None, "Missing", None, "keep"]}
    result = null_sentinel(table, "col", options=NullSentinelOptions(sentinels=["missing"], strip=False))
    assert result.to_pydict() == {"col": [None, None, " missing ", "keep"]}


def test_null_sentinel_output_column_preserves_source() -> None:
    """Append a new column with sentinels nulled while preserving the source column."""
    table = _single_col_table(pa.array(["null", "keep", None], type=pa.string()))
    result = null_sentinel(table, "col", options=NullSentinelOptions(output_column="col_clean"))
    assert result.to_pydict() == {
        "col": ["null", "keep", None],
        "col_clean": [None, "keep", None],
    }


@pytest.mark.parametrize(
    ("column", "field_path", "output_column", "expected"),
    [
        pytest.param(
            pa.array(
                [{"strain": "N/A", "n": 1}, None],
                type=pa.struct(
                    [
                        pa.field("strain", pa.string(), metadata={"src": "gtdb"}),
                        pa.field("n", pa.int64(), nullable=False),
                    ]
                ),
            ),
            "strain",
            None,
            pa.array(
                [{"strain": None, "n": 1}, None],
                type=pa.struct(
                    [
                        pa.field("strain", pa.string(), metadata={"src": "gtdb"}),
                        pa.field("n", pa.int64(), nullable=False),
                    ]
                ),
            ),
            id="struct_field_preserves_metadata_and_parent_nulls",
        ),
        pytest.param(
            pa.array(
                [[{"strain": "none"}], None],
                type=pa.list_(pa.struct([pa.field("strain", pa.string())])),
            ),
            "strain",
            "clean_strain",
            pa.array(
                [[{"strain": "none", "clean_strain": None}], None],
                type=pa.list_(pa.struct([pa.field("strain", pa.string()), pa.field("clean_strain", pa.string())])),
            ),
            id="list_struct_appends_sibling_field",
        ),
        pytest.param(
            pa.array(
                [[("primary", "null")], None],
                type=pa.map_(pa.string(), pa.string(), keys_sorted=True),
            ),
            "value",
            None,
            pa.array(
                [[("primary", None)], None],
                type=pa.map_(pa.string(), pa.string(), keys_sorted=True),
            ),
            id="map_value_preserves_keys_sorted",
        ),
    ],
)
def test_null_sentinel_nested_field_path(
    column: pa.Array,
    field_path: str,
    output_column: str | None,
    expected: pa.Array,
) -> None:
    """Replace sentinel tokens along nested struct, list, and map paths."""
    result = null_sentinel(
        _single_col_table(column),
        ("col", field_path),
        options=NullSentinelOptions(output_column=output_column),
    )
    expected_table = _single_col_table(expected)
    result.validate(full=True)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()


@pytest.mark.parametrize(
    ("column", "column_name"),
    [
        pytest.param(
            pa.array(["null"], type=pa.string()),
            "col",
            id="non_nullable_root_column",
        ),
        pytest.param(
            pa.array(
                [{"x": "null"}],
                type=pa.struct([pa.field("x", pa.string(), nullable=False)]),
            ),
            ("col", "x"),
            id="non_nullable_struct_field",
        ),
        pytest.param(
            pa.array(
                [[("k", "null")]],
                type=pa.map_(pa.string(), pa.field("value", pa.string(), nullable=False)),
            ),
            ("col", "value"),
            id="non_nullable_map_value_field",
        ),
    ],
)
def test_null_sentinel_non_nullable_target(column: pa.Array, column_name: object) -> None:
    """Reject targets whose column or nested field is not nullable in the schema."""
    schema = pa.schema([pa.field("col", column.type, nullable=False)])
    table = pa.Table.from_arrays([column], schema=schema)
    with pytest.raises(ValueError, match="is not nullable in the schema"):
        null_sentinel(table, column_name)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("table", "column_name", "options", "error", "match"),
    [
        pytest.param(None, "col", {}, ValidationError, "Input should be an instance of Table", id="none_table"),
        pytest.param(
            _single_col_table(pa.array([], type=pa.string())),
            "",
            {},
            ValidationError,
            "String should match pattern",
            id="blank_column",
        ),
        pytest.param(
            _single_col_table(pa.array([], type=pa.string())),
            "col",
            {"output_column": ""},
            ValidationError,
            "output_column",
            id="blank_output_column",
        ),
        pytest.param(
            _single_col_table(pa.array([], type=pa.string())),
            "col",
            {"sentinels": [""]},
            ValidationError,
            "sentinels",
            id="empty_sentinel_token",
        ),
        pytest.param(
            _single_col_table(pa.array([], type=pa.string())),
            "missing",
            {},
            KeyError,
            "Column 'missing' not found",
            id="missing_column",
        ),
        pytest.param(
            _single_col_table(pa.array([1], type=pa.int64())),
            "col",
            {},
            TypeError,
            "Unsupported column data type",
            id="non_string_column",
        ),
        pytest.param(
            _single_col_table(pa.array(["null"], type=pa.string())),
            "col",
            {"output_column": "col"},
            ValueError,
            "Output column 'col' already exists",
            id="existing_output_column",
        ),
        pytest.param(
            _single_col_table(pa.array(["null"], type=pa.string())),
            "col",
            {"sentinels": []},
            ValueError,
            "at least one token",
            id="empty_sentinel_set",
        ),
    ],
)
def test_null_sentinel_invalid_inputs(
    table: object,
    column_name: object,
    options: dict[str, object],
    error: type[Exception],
    match: str,
) -> None:
    """Reject invalid transform arguments, missing columns, and unsupported types."""
    with pytest.raises(error, match=match):
        null_sentinel(
            table,  # type: ignore[arg-type]
            column_name,  # type: ignore[arg-type]
            options=NullSentinelOptions(**options) if options else None,  # type: ignore[arg-type]
        )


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
    ("options", "supply_options", "expected"),
    [
        pytest.param(None, False, ["pubmed:12345", "", None], id="options_omitted"),
        pytest.param(None, True, ["pubmed:12345", "", None], id="options_none"),
        pytest.param(PreferredPrefixOptions(), True, ["pubmed:12345", "", None], id="options_defaults"),
        pytest.param(
            PreferredPrefixOptions(preserve_empty=False, allow_integer=False),
            True,
            ["pubmed:12345", "pubmed:", None],
            id="preserve_empty_false_allow_integer_false",
        ),
        pytest.param(
            PreferredPrefixOptions(preserve_empty=False, allow_integer=True),
            True,
            ["pubmed:12345", "pubmed:", None],
            id="preserve_empty_false_allow_integer_true",
        ),
        pytest.param(
            PreferredPrefixOptions(preserve_empty=True, allow_integer=False),
            True,
            ["pubmed:12345", "", None],
            id="preserve_empty_true_allow_integer_false",
        ),
        pytest.param(
            PreferredPrefixOptions(preserve_empty=True, allow_integer=True),
            True,
            ["pubmed:12345", "", None],
            id="preserve_empty_true_allow_integer_true",
        ),
    ],
)
def test_preferred_prefix_string_options(
    options: PreferredPrefixOptions | None,
    supply_options: bool,
    expected: list[str | None],
) -> None:
    """Apply every PreferredPrefixOptions combination to preferred-prefix strings."""
    table = _single_col_table(pa.array(["12345", "", None], type=pa.string()))
    kwargs = {"options": options} if supply_options else {}
    result = preferred_prefix(table, "col", "PMID", **kwargs)
    assert result.to_pylist() == [{"col": value} for value in expected]


@pytest.mark.parametrize(
    ("options", "supply_options", "expected"),
    [
        pytest.param(None, False, ["pubmed:12345", "pubmed:0", None], id="options_omitted"),
        pytest.param(None, True, ["pubmed:12345", "pubmed:0", None], id="options_none"),
        pytest.param(PreferredPrefixOptions(), True, ["pubmed:12345", "pubmed:0", None], id="options_defaults"),
        pytest.param(
            PreferredPrefixOptions(preserve_empty=False, allow_integer=False),
            True,
            TypeError,
            id="integer_disallowed",
        ),
        pytest.param(
            PreferredPrefixOptions(preserve_empty=False, allow_integer=True),
            True,
            ["pubmed:12345", "pubmed:0", None],
            id="preserve_empty_false_allow_integer_true",
        ),
        pytest.param(
            PreferredPrefixOptions(preserve_empty=True, allow_integer=False),
            True,
            TypeError,
            id="integer_disallowed_preserve_empty",
        ),
        pytest.param(
            PreferredPrefixOptions(preserve_empty=True, allow_integer=True),
            True,
            ["pubmed:12345", "pubmed:0", None],
            id="preserve_empty_true_allow_integer_true",
        ),
    ],
)
def test_preferred_prefix_integer_options(
    options: PreferredPrefixOptions | None,
    supply_options: bool,
    expected: list[str | None] | type[TypeError],
) -> None:
    """Apply integer handling overrides to preferred-prefix transforms."""
    table = _single_col_table(pa.array([12345, 0, None], type=pa.int64()))
    kwargs = {"options": options} if supply_options else {}
    if expected is TypeError:
        with pytest.raises(TypeError, match="Unsupported column data type: int64"):
            preferred_prefix(table, "col", "PMID", **kwargs)
    else:
        result = preferred_prefix(table, "col", "PMID", **kwargs)
        assert result.schema.field("col").type == pa.string()
        assert result.to_pylist() == [{"col": value} for value in expected]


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
    result = preferred_prefix(
        table,
        column_name,
        prefix,
        options=PreferredPrefixOptions(output_column=output_column),
    )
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
    caplog.set_level(logging.ERROR, logger="cdm_data_loaders.core.transforms.pyarrow_transforms")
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
        preferred_prefix(
            table,  # type: ignore[arg-type]
            column_name,  # type: ignore[arg-type]
            prefix,  # type: ignore[arg-type]
            options=PreferredPrefixOptions(output_column=output_column) if output_column is not None else None,  # type: ignore[arg-type]
        )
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
    result = regex_replace(
        table, "col", pattern, replacement, options=RegexReplaceOptions(max_replacements=max_replacements)
    )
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
    result = regex_replace(
        table, "col", pattern, replacement, options=RegexReplaceOptions(max_replacements=max_replacements)
    )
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
    result = regex_replace(
        table,
        column_path,
        pattern,
        replacement,
        options=RegexReplaceOptions(max_replacements=max_replacements),
    )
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
    result = regex_replace(table, column_name, pattern, replacement, options=RegexReplaceOptions(**options))  # type: ignore[arg-type]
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
            options=RegexReplaceOptions(**options) if options else None,  # type: ignore[arg-type]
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
                    "gtdb_taxonomy": pa.array([["d__Bacteria", "p__Pseudomonadota"], []], type=pa.list_(pa.string())),
                },
                schema=pa.schema(
                    [
                        pa.field("accession", pa.string(), nullable=False),
                        pa.field("gtdb_taxonomy", pa.list_(pa.string()), nullable=False),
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
                        [[["a", "b"], None], [["single"], []]],
                        type=pa.list_(pa.string()),
                    ),
                }
            ),
            id="nullable_multichunk_string_whitespace_delimiter_custom_output_column",
        ),
        pytest.param(
            pa.table({"tokens": pa.array([";a;;b;  ; \t ", "", ";", None], type=pa.string())}),
            "tokens",
            ";",
            None,
            pa.table(
                {
                    "tokens": pa.array([["a", "b"], [], [], None], type=pa.list_(pa.string())),
                }
            ),
            id="blank_and_whitespace_only_items_removed",
        ),
        pytest.param(
            pa.table({"tags": pa.array(["x|y", None, "z"], type=pa.large_string())}),
            "tags",
            "|",
            None,
            pa.table(
                {
                    "tags": pa.array([["x", "y"], None, ["z"]], type=pa.list_(pa.large_string())),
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
                        [[["k__Bacteria", "p__Bacillota"], []], [None, ["single"]]],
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
                    pa.field("lineage", pa.list_(pa.string_view()), nullable=False),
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
                    pa.field("a", pa.list_(pa.string()), nullable=False),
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
    """Split string columns in place or append a named list column."""
    result = split_column_to_list(table, column_name, delimiter, output_column=output_column)
    result.validate(full=True)
    assert result.schema.equals(expected.schema, check_metadata=True)
    assert result.to_pylist() == expected.to_pylist()
    target_name = output_column if output_column is not None else column_name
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
                    "gtdb_taxonomy": pa.array([["d__Bacteria", "p__Bacillota"], None], type=pa.list_(pa.string())),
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
                                "lineage": ["d__Archaea", "p__Thermoproteota"],
                                "rank": "phylum",
                            },
                            None,
                        ],
                        type=pa.struct(
                            [
                                pa.field("lineage", pa.list_(pa.string()), nullable=False, metadata={"src": "gtdb"}),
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
                                    pa.field(
                                        "lineage", pa.list_(pa.string()), nullable=False, metadata={"src": "gtdb"}
                                    ),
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
                            [[None, {"lineage": "", "pct": 100.0, "taxa": []}]],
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
                        [[{"inner": {"tags": ["x", "y"]}}], None],
                        type=pa.large_list(
                            pa.struct(
                                [
                                    pa.field(
                                        "inner",
                                        pa.struct(
                                            [
                                                pa.field("tags", pa.list_(pa.large_string())),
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
                        [[("k1", {"lineage": ["a", "b"]})], None],
                        type=pa.map_(
                            pa.string(),
                            pa.struct(
                                [
                                    pa.field("lineage", pa.list_(pa.string())),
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
                                    pa.field("lineage", pa.list_(pa.string()), nullable=False),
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
                                pa.field("lineage", pa.list_(pa.string())),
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
    """Split nested string fields in place or into named sibling list fields."""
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
            "Cannot traverse field 'b' into string",
            id="nested_path_into_scalar_column",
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
            pa.table({"a": pa.array(["x;y"], type=pa.string())}),
            "a",
            ";",
            "a",
            ValueError,
            "Output column 'a' already exists in table schema",
            id="custom_output_column_collision",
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
    ("column", "pattern", "schema", "output_mapping", "expected"),
    [
        pytest.param(
            pa.array(["a:1", "bad", None, "b:999999999999999999999999"], type=pa.string()),
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("name", pa.string()), pa.field("value", pa.int64())]),
            None,
            pa.array(
                [{"name": "a", "value": 1}, None, None, None],
                type=pa.struct([pa.field("name", pa.string()), pa.field("value", pa.int64())]),
            ),
            id="scalar_mismatch_and_cast_failure",
        ),
        pytest.param(
            pa.array([["a:1", "b:2"], None, [], [None, "bad"]], type=pa.list_(pa.string())),
            r"^([a-z]):(\d+)$",
            pa.struct([pa.field("name", pa.string()), pa.field("value", pa.int64())]),
            {"name": r"\1", "value": r"\2"},
            pa.array(
                [[{"name": "a", "value": 1}, {"name": "b", "value": 2}], None, [], [None, None]],
                type=pa.list_(pa.struct([pa.field("name", pa.string()), pa.field("value", pa.int64())])),
            ),
            id="list_items_and_nulls",
        ),
        pytest.param(
            pa.chunked_array([[["a:1"], None], [[], ["b:2"]]], type=pa.large_list(pa.large_string())),
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("name", pa.large_string()), pa.field("value", pa.int64())]),
            None,
            pa.chunked_array(
                [
                    [[{"name": "a", "value": 1}], None],
                    [[], [{"name": "b", "value": 2}]],
                ],
                type=pa.large_list(pa.struct([pa.field("name", pa.large_string()), pa.field("value", pa.int64())])),
            ),
            id="chunked_large_list_large_string",
        ),
        pytest.param(
            pa.array([["a:1", None], ["b:2"]], type=pa.list_view(pa.string_view())).slice(1, 1),
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("name", pa.string_view()), pa.field("value", pa.int64())]),
            None,
            pa.array(
                [[{"name": "b", "value": 2}]],
                type=pa.list_view(pa.struct([pa.field("name", pa.string_view()), pa.field("value", pa.int64())])),
            ),
            id="sliced_list_view_string_view",
        ),
        pytest.param(
            pa.chunked_array([], type=pa.list_(pa.string())),
            r"^([a-z]):(\d+)$",
            pa.schema([pa.field("name", pa.string()), pa.field("value", pa.int64())]),
            None,
            pa.chunked_array(
                [],
                type=pa.list_(pa.struct([pa.field("name", pa.string()), pa.field("value", pa.int64())])),
            ),
            id="zero_chunk_list",
        ),
    ],
)
def test_regex_parse_scalar_and_list_values(
    column: pa.Array | pa.ChunkedArray,
    pattern: str,
    schema: pa.Schema | pa.StructType,
    output_mapping: Mapping[str, str] | None,
    expected: pa.Array | pa.ChunkedArray,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Parse scalar and list string values into typed structs with per-item failures."""
    result = regex_parse(
        _single_col_table(column),
        "col",
        pattern,
        schema,
        options=RegexParseOptions(output_mapping=output_mapping),
    )
    expected_table = _single_col_table(expected)
    result.validate(full=True)
    assert result.schema.equals(expected_table.schema, check_metadata=True)
    assert result.to_pylist() == expected_table.to_pylist()
    if isinstance(expected, pa.ChunkedArray):
        assert result.column("col").num_chunks == expected.num_chunks
    if column.to_pylist() and any(value == "bad" for value in _flatten_test_values(column.to_pylist())):
        assert "did not match regex pattern" in caplog.text
    if any(value == "b:999999999999999999999999" for value in _flatten_test_values(column.to_pylist())):
        assert "Failed to cast extracted value" in caplog.text


def _flatten_test_values(values: list[object]) -> list[object]:
    """Flatten nested test values for log assertions."""
    flattened: list[object] = []
    for value in values:
        if isinstance(value, list):
            flattened.extend(_flatten_test_values(value))
        else:
            flattened.append(value)
    return flattened


def test_regex_parse_nested_output_column_and_composition() -> None:
    """Parse nested list items and compose splitting, parsing, and nested field transforms."""
    schema = pa.schema([pa.field("name", pa.string()), pa.field("value", pa.int64())])
    nested_type = pa.list_(pa.struct([pa.field("raw", pa.list_(pa.string())), pa.field("keep", pa.int32())]))
    table = pa.table(
        {
            "hits": pa.array(
                [[{"raw": ["a:1", "b:2"], "keep": 7}], None],
                type=nested_type,
            ),
            "raw": pa.array(["a:1;b:2", None], type=pa.string()),
        }
    )
    result = regex_parse(
        table, ("hits", "raw"), r"^([a-z]):(\d+)$", schema, options=RegexParseOptions(output_column="parsed")
    )
    assert result.column("hits").to_pylist() == [
        [{"raw": ["a:1", "b:2"], "keep": 7, "parsed": [{"name": "a", "value": 1}, {"name": "b", "value": 2}]}],
        None,
    ]
    split = split_column_to_list(table, "raw", ";")
    composed = regex_parse(split, "raw", r"^([a-z]):(\d+)$", schema)
    composed = preferred_prefix(composed, ("raw", "name"), "gtdb")
    assert composed.column("raw").to_pylist() == [
        [{"name": "gtdb:a", "value": 1}, {"name": "gtdb:b", "value": 2}],
        None,
    ]


@pytest.mark.parametrize(
    ("table", "column_name", "pattern", "schema", "options", "exc_type", "match"),
    [
        pytest.param(
            {"col": ["a:1"]},
            "col",
            "(.*)",
            pa.schema([pa.field("value", pa.string())]),
            {},
            ValidationError,
            "Input should be an instance of Table",
            id="invalid_table",
        ),
        pytest.param(
            _single_col_table(pa.array([1], type=pa.int64())),
            "col",
            "(.*)",
            pa.schema([pa.field("value", pa.string())]),
            {},
            TypeError,
            "Unsupported column data type: int64",
            id="integer_input",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"])),
            "missing",
            "(.*)",
            pa.schema([pa.field("value", pa.string())]),
            {},
            KeyError,
            "Column 'missing' not found",
            id="missing_column",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"])),
            "col",
            "(.*)",
            pa.schema([]),
            {},
            ValueError,
            "schema must contain at least one field",
            id="empty_schema",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"])),
            "col",
            "(.*)",
            pa.schema([pa.field("value", pa.list_(pa.string()))]),
            {},
            TypeError,
            "Unsupported schema field data type",
            id="nested_schema_field",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"])),
            "col",
            "(.*)",
            pa.schema([pa.field("value", pa.string())]),
            {"output_mapping": {"other": r"\1"}},
            ValueError,
            "output_mapping is missing schema fields",
            id="incomplete_mapping",
        ),
        pytest.param(
            _single_col_table(pa.array(["a:1"])),
            "col",
            "(.*)",
            pa.schema([pa.field("value", pa.string())]),
            {"output_column": "col"},
            ValueError,
            "Output column 'col' already exists",
            id="output_collision",
        ),
        pytest.param(
            _single_col_table(pa.array([], type=pa.string())),
            "col",
            "[",
            pa.schema([pa.field("value", pa.string())]),
            {},
            pa.ArrowInvalid,
            "missing",
            id="invalid_pattern_empty_input",
        ),
    ],
)
def test_regex_parse_invalid_inputs(
    table: object,
    column_name: object,
    pattern: object,
    schema: object,
    options: Mapping[str, object],
    exc_type: type[Exception],
    match: str,
) -> None:
    """Reject invalid regex parse arguments, targets, schemas, and mappings."""
    with pytest.raises(exc_type, match=match):
        regex_parse(
            table,  # type: ignore[arg-type]
            column_name,  # type: ignore[arg-type]
            pattern,  # type: ignore[arg-type]
            schema,  # type: ignore[arg-type]
            options=RegexParseOptions(**options) if options else None,  # type: ignore[arg-type]
        )
