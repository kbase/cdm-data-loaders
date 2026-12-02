"""Tests for the XSV DuckDB TSV reader."""

from pathlib import Path

import pyarrow as pa
import pytest

from cdm_data_loaders.readers.xsv.duckdb_reader import (
    read_validated_rows,
    resolve_duckdb_column_config,
)
from tests.helpers.fixtures_xsv import write_xsv

"""resolve_duckdb_column_config"""


@pytest.mark.parametrize("pa_schema", [None, pa.schema([])], ids=["none", "empty"])
def test_resolve_duckdb_column_config_pass_empty_or_none_schema(pa_schema: pa.Schema | None) -> None:
    """When pa_schema is None or empty, every header column maps to VARCHAR and force_not_null is omitted."""
    assert resolve_duckdb_column_config(["a", "b"], pa_schema) == {
        "columns": {"a": "VARCHAR", "b": "VARCHAR"},
    }


def test_resolve_duckdb_column_config_pass_maps_types_unlisted_and_force_not_null() -> None:
    """Headers order DuckDB column types, unlisted columns default to VARCHAR, and absent pa_schema fields are skipped."""
    pa_schema = pa.schema(
        [
            pa.field("int_col", pa.int64(), nullable=False),
            pa.field("num_col", pa.float64(), nullable=False),
            pa.field("nullable_num_col", pa.float64(), nullable=True),
            pa.field("bool_col", pa.bool_(), nullable=False),
            pa.field("str_col", pa.string(), nullable=False),
            pa.field("large_str_col", pa.large_string(), nullable=False),
            pa.field("nullable_str_col", pa.string(), nullable=True),
            pa.field("absent_non_null_str", pa.string(), nullable=False),
        ]
    )
    headers = [
        "unlisted_col",
        "str_col",
        "int_col",
        "num_col",
        "nullable_num_col",
        "bool_col",
        "large_str_col",
        "nullable_str_col",
    ]

    config = resolve_duckdb_column_config(headers, pa_schema)

    assert config == {
        "columns": {
            "unlisted_col": "VARCHAR",
            "str_col": "VARCHAR",
            "int_col": "BIGINT",
            "num_col": "DOUBLE",
            "nullable_num_col": "DOUBLE",
            "bool_col": "BOOLEAN",
            "large_str_col": "VARCHAR",
            "nullable_str_col": "VARCHAR",
        },
        "force_not_null": ["str_col", "large_str_col"],
    }
    assert list(config["columns"]) == headers


@pytest.mark.parametrize(
    "bad_headers",
    [
        pytest.param("col", id="str-instead-of-sequence"),
        pytest.param([""], id="empty-header-name"),
        pytest.param(pa.schema([pa.field("a", pa.int64())]), id="pyarrow-schema"),
    ],
)
def test_resolve_duckdb_column_config_fail_non_string_headers(bad_headers: object) -> None:
    """Passing a str, pyarrow.Schema, or empty column name as headers raises TypeError."""
    with pytest.raises(TypeError, match="headers must be a sequence of non-empty strings"):
        resolve_duckdb_column_config(bad_headers)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("headers", "match"),
    [
        pytest.param([], "headers must not be empty", id="empty-headers"),
        pytest.param(["a", "b", "a"], "headers must not contain duplicates", id="duplicate-headers"),
    ],
)
def test_resolve_duckdb_column_config_fail_invalid_headers(headers: list[str], match: str) -> None:
    """Empty or duplicate headers raise ValueError."""
    with pytest.raises(ValueError, match=match):
        resolve_duckdb_column_config(headers)


"""read_validated_rows"""


def test_read_validated_rows_pass_casts_rows_by_schema_type(tmp_path: Path) -> None:
    """Rows are cast according to the declared PyArrow schema types from standardized TSV."""
    pa_schema = pa.schema(
        [
            pa.field("number", pa.int64(), nullable=True),
            pa.field("date", pa.string(), nullable=False),
            pa.field("float", pa.string(), nullable=True),
            pa.field("boolean", pa.bool_(), nullable=False),
            pa.field("string", pa.string(), nullable=False),
        ]
    )
    content = "number\tdate\tfloat\tboolean\tstring\n2\t2023-01-15\t3.14\ttrue\tkey:value1\n\t2023-02-20\t\tfalse\t\n"
    xsv_path = write_xsv(tmp_path, content, file_name="data.tsv")

    rows = list(read_validated_rows(xsv_path, pa_schema.names, pa_schema))

    assert rows == [
        {"number": 2, "date": "2023-01-15", "float": "3.14", "boolean": True, "string": "key:value1"},
        {"number": None, "date": "2023-02-20", "float": None, "boolean": False, "string": ""},
    ]


def test_read_validated_rows_pass_standard_quoting_and_doubled_quote_escapes(tmp_path: Path) -> None:
    """Standard double-quoted fields with embedded tabs and doubled-quote escapes are decoded cleanly."""
    pa_schema = pa.schema(
        [
            pa.field("a", pa.string(), nullable=False),
            pa.field("b", pa.string(), nullable=False),
        ]
    )
    xsv_path = write_xsv(
        tmp_path,
        'a\tb\n"contains\ta tab and ""quotes"""\t#starts_with_hash\n',
        file_name="data.tsv",
    )

    rows = list(read_validated_rows(xsv_path, ["a", "b"], pa_schema))

    assert rows == [{"a": 'contains\ta tab and "quotes"', "b": "#starts_with_hash"}]


@pytest.mark.parametrize("use_pyarrow", [False, True], ids=["dicts", "pyarrow"])
def test_read_validated_rows_pass_header_only_file_yields_no_rows(tmp_path: Path, use_pyarrow: bool) -> None:
    """A TSV file with only a header row yields no rows in either dict or PyArrow mode."""
    xsv_path = write_xsv(tmp_path, "number\tdate\tfloat\tboolean\tstring\n", file_name="data.tsv")

    assert (
        list(
            read_validated_rows(
                xsv_path,
                ["number", "date", "float", "boolean", "string"],
                use_pyarrow=use_pyarrow,
            )
        )
        == []
    )


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        pytest.param('"col\n1"\tcol2\n', [], id="multiline-header-only"),
        pytest.param('"col\n1"\tcol2\nval1\t42\n', [{"col\n1": "val1", "col2": 42}], id="multiline-header-with-data"),
    ],
)
def test_read_validated_rows_pass_multiline_quoted_header(
    tmp_path: Path,
    content: str,
    expected: list[dict[str, object]],
) -> None:
    """Multiline quoted headers in standardized TSV files are handled directly via known headers."""
    pa_schema = pa.schema(
        [
            pa.field("col\n1", pa.string(), nullable=False),
            pa.field("col2", pa.int64(), nullable=False),
        ]
    )
    xsv_path = write_xsv(tmp_path, content, file_name="multiline.tsv")

    assert list(read_validated_rows(xsv_path, ["col\n1", "col2"], pa_schema)) == expected


def test_read_validated_rows_pass_unknown_column_defaults_to_nullable_string(tmp_path: Path) -> None:
    """A column absent from pa_schema defaults to nullable VARCHAR (empty becomes None, non-empty stays str)."""
    xsv_path = write_xsv(tmp_path, "unknown\tother\n\ttext\n3.14\tmore\n", file_name="data.tsv")

    rows = list(read_validated_rows(xsv_path, ["unknown", "other"]))

    assert rows == [
        {"unknown": None, "other": "text"},
        {"unknown": "3.14", "other": "more"},
    ]


def test_read_validated_rows_pass_emits_pyarrow_tables_when_use_pyarrow_true(tmp_path: Path) -> None:
    """When use_pyarrow=True, read_validated_rows yields pa.Table chunks aligned to pa_schema."""
    pa_schema = pa.schema(
        [
            pa.field("number", pa.int64(), nullable=False),
            pa.field("score", pa.float64(), nullable=True),
            pa.field("active", pa.bool_(), nullable=False),
            pa.field("label", pa.string(), nullable=False),
            pa.field("missing_optional", pa.string(), nullable=True),
        ]
    )
    content = "number\tscore\tactive\tlabel\n1\t2.5\ttrue\ta\n2\t\tfalse\t\n3\t4.0\t1\tc\n"
    xsv_path = write_xsv(tmp_path, content, file_name="data.tsv")

    tables = list(
        read_validated_rows(
            xsv_path,
            ["number", "score", "active", "label"],
            pa_schema,
            chunk_size=2,
            use_pyarrow=True,
        )
    )

    assert all(isinstance(t, pa.Table) for t in tables)
    combined = pa.concat_tables(tables)
    assert combined.schema == pa_schema
    assert combined.to_pylist() == [
        {"number": 1, "score": 2.5, "active": True, "label": "a", "missing_optional": None},
        {"number": 2, "score": None, "active": False, "label": "", "missing_optional": None},
        {"number": 3, "score": 4.0, "active": True, "label": "c", "missing_optional": None},
    ]


def test_read_validated_rows_pass_emits_pyarrow_tables_without_pa_schema(tmp_path: Path) -> None:
    """When use_pyarrow=True and pa_schema is None, read_validated_rows yields DuckDB's native VARCHAR pa.Table."""
    xsv_path = write_xsv(tmp_path, "a\tb\n1\tfoo\n2\tbar\n", file_name="data.tsv")

    tables = list(read_validated_rows(xsv_path, ["a", "b"], use_pyarrow=True))

    assert len(tables) == 1
    assert isinstance(tables[0], pa.Table)
    assert tables[0].to_pylist() == [{"a": "1", "b": "foo"}, {"a": "2", "b": "bar"}]


def test_read_validated_rows_pass_aligns_subset_and_reordered_pa_schema(tmp_path: Path) -> None:
    """PyArrow mode aligns and reorders columns when pa_schema is a subset/reordering of file headers."""
    pa_schema = pa.schema(
        [
            pa.field("c", pa.int64(), nullable=False),
            pa.field("a", pa.string(), nullable=False),
        ]
    )
    xsv_path = write_xsv(tmp_path, "a\tb\tc\nalpha\textra\t10\nbeta\tmore\t20\n", file_name="data.tsv")

    tables = list(read_validated_rows(xsv_path, ["a", "b", "c"], pa_schema, use_pyarrow=True))

    assert len(tables) == 1
    assert isinstance(tables[0], pa.Table)
    assert tables[0].schema == pa_schema
    assert tables[0].to_pylist() == [{"c": 10, "a": "alpha"}, {"c": 20, "a": "beta"}]


def test_read_validated_rows_pass_does_not_open_file_in_python(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """read_validated_rows delegates reading straight to DuckDB without opening the file in Python."""
    pa_schema = pa.schema(
        [
            pa.field("a", pa.int64(), nullable=False),
            pa.field("b", pa.string(), nullable=False),
        ]
    )
    xsv_path = write_xsv(tmp_path, "a\tb\n1\tfoo\n2\tbar\n", file_name="data.tsv")
    open_calls = 0
    orig_open = Path.open

    def _counting_open(self: Path, *args: object, **kwargs: object) -> object:
        nonlocal open_calls
        if self == xsv_path:
            open_calls += 1
        return orig_open(self, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(Path, "open", _counting_open)
    rows = list(read_validated_rows(xsv_path, ["a", "b"], pa_schema, chunk_size=1))

    assert open_calls == 0
    assert rows == [{"a": 1, "b": "foo"}, {"a": 2, "b": "bar"}]


@pytest.mark.parametrize(
    ("headers", "match"),
    [
        pytest.param([], "headers must not be empty", id="empty-headers"),
        pytest.param(["a", "a"], "headers must not contain duplicates", id="duplicate-headers"),
    ],
)
def test_read_validated_rows_fail_invalid_headers(tmp_path: Path, headers: list[str], match: str) -> None:
    """Empty or duplicate headers raise ValueError before opening DuckDB."""
    xsv_path = write_xsv(tmp_path, "a\tb\n1\tfoo\n", file_name="data.tsv")
    with pytest.raises(ValueError, match=match):
        list(read_validated_rows(xsv_path, headers))
