"""Shared PyArrow schema, table, IPC/Parquet, and JSON fixture helpers for converter and pipeline spec tests."""

import io
import json
from collections.abc import Mapping, Sequence
from functools import partial
from pathlib import Path
from types import ModuleType
from typing import Any, Final

import dlt
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from _pytest.mark.structures import ParameterSet

from cdm_data_loaders.core.buffer import REJECTED_PYARROW_SCHEMA
from cdm_data_loaders.core.fields import REJECTED_TABLE_NAME
from cdm_data_loaders.utils.json_utils import json_default_scalar
from specs._loader.converter_spec import Run
from specs._loader.yaml_io import load_spec_module
from tests.helpers.table_readers import fetch_all_duckdb

CONTAINER_DTYPES: Final[tuple[ParameterSet, ...]] = (
    pytest.param(pa.struct([pa.field("x", pa.int32())]), id="struct"),
    pytest.param(pa.list_(pa.int32()), id="list"),
    pytest.param(pa.large_list(pa.int32()), id="large-list"),
    pytest.param(pa.list_view(pa.int32()), id="list-view"),
    pytest.param(pa.large_list_view(pa.int32()), id="large-list-view"),
    pytest.param(pa.list_(pa.int32(), 2), id="fixed-size-list"),
    pytest.param(pa.map_(pa.string(), pa.int32()), id="map"),
)


class CustomStringExtensionType(pa.ExtensionType):
    """Minimal user-defined PyArrow extension type for converter rejection tests."""

    def __init__(self) -> None:
        """Initialize the extension type backed by UTF-8 strings."""
        super().__init__(pa.string(), "cdm.test.custom_string")

    def __arrow_ext_serialize__(self) -> bytes:
        """Serialize extension metadata bytes.

        :return bytes: Empty serialized metadata payload.
        """
        return b""

    @classmethod
    def __arrow_ext_deserialize__(cls, storage_type: pa.DataType, serialized: bytes) -> "CustomStringExtensionType":
        """Deserialize extension metadata bytes into an instance.

        :param pa.DataType storage_type: Underlying Arrow storage type.
        :param bytes serialized: Serialized metadata payload.
        :return CustomStringExtensionType: Reconstructed extension type instance.
        """
        _ = (storage_type, serialized)
        return cls()


def _fixture_module_name(module_file: Path) -> str:
    """Return a deterministic ``_fixture_`` module name accepted by the test state audit.

    :param Path module_file: Fixture Python file path.
    :return str: Synthetic ``_fixture_*`` module identifier.
    """
    resolved = module_file.resolve()
    return f"_fixture_{resolved.parent.name}_{resolved.stem}_{abs(hash(resolved)):x}"


def list_field(
    name: str,
    item_type: pa.DataType,
    *,
    nullable: bool = True,
    item_nullable: bool = True,
) -> pa.Field:
    """Build a PyArrow list field with configurable outer and item nullability.

    :param str name: Field name.
    :param pa.DataType item_type: Element ``pa.DataType``.
    :param bool nullable: Whether the list column is nullable.
    :param bool item_nullable: Whether list items are nullable.
    :return pa.Field: Constructed ``pa.Field``.
    """
    return pa.field(name, pa.list_(pa.field("item", item_type, nullable=item_nullable)), nullable=nullable)


def load_module(
    module_file: Path,
    *,
    sibling_binding: tuple[str, str] | None = None,
) -> ModuleType:
    """Load and execute a Python fixture module using transient ``_fixture_`` registration.

    :param Path module_file: Path to the Python module file.
    :param tuple[str, str] | None sibling_binding: Optional ``(module_name, sibling_filename)`` bound temporarily during import.
    :return ModuleType: Executed module object.
    """
    return load_spec_module(
        module_file,
        sibling_binding=sibling_binding,
        module_name=_fixture_module_name(module_file),
        register_in_sys_modules=True,
    )


def load_fixture_attr[T](
    module_file: Path,
    attr_name: str,
    expected_type: type[T],
    *,
    sibling_binding: tuple[str, str] | None = None,
) -> T:
    """Load a typed constant attribute from a fixture Python module.

    :param Path module_file: Path to the Python fixture module.
    :param str attr_name: Module attribute name to retrieve.
    :param type[T] expected_type: Expected runtime class of the attribute value.
    :param tuple[str, str] | None sibling_binding: Optional ``(module_name, sibling_filename)`` bound temporarily during import.
    :return T: Loaded attribute value cast to ``T``.
    :raises AttributeError: If ``attr_name`` is missing from ``module_file``.
    :raises TypeError: If the attribute does not match ``expected_type``.
    """
    mod = load_module(module_file, sibling_binding=sibling_binding)
    if not hasattr(mod, attr_name):
        msg = f"{module_file} has no attribute {attr_name!r}"
        raise AttributeError(msg)
    value = getattr(mod, attr_name)
    if not isinstance(value, expected_type):
        msg = f"Expected {attr_name} in {module_file} to be a {expected_type.__name__}, got {type(value)}"
        raise TypeError(msg)
    return value


def load_input_table(table_file: Path, attr_name: str = "TABLE") -> pa.Table:
    """Load a ``pa.Table`` constant from ``table.py`` with sibling ``schema.py`` bound as ``schema``.

    :param Path table_file: Path to the Python table fixture file.
    :param str attr_name: Module attribute holding the PyArrow table.
    :return pa.Table: Loaded ``pa.Table`` instance.
    """
    return load_fixture_attr(table_file, attr_name, pa.Table, sibling_binding=("schema", "schema.py"))


def load_expected_table(table_file: Path, attr_name: str = "EXPECTED_TABLE") -> pa.Table:
    """Load a ``pa.Table`` constant from an ``expected_table.py`` fixture file.

    :param Path table_file: Path to ``expected_table.py``.
    :param str attr_name: Attribute holding the expected ``pa.Table``.
    :return pa.Table: Loaded ``pa.Table``.
    """
    return load_fixture_attr(
        table_file,
        attr_name,
        pa.Table,
        sibling_binding=("expected_schema", "expected_schema.py"),
    )


def load_expected_module_attr[T](
    py_file: Path,
    attr_name: str,
    expected_type: type[T],
) -> T:
    """Import ``py_file`` with sibling ``expected_schema.py`` bound and return typed ``attr_name``.

    :param Path py_file: Path to the Python fixture file.
    :param str attr_name: Attribute name on ``py_file``.
    :param type[T] expected_type: Expected runtime class of the attribute value.
    :return T: Typed attribute value from ``py_file``.
    """
    return load_fixture_attr(
        py_file,
        attr_name,
        expected_type,
        sibling_binding=("expected_schema", "expected_schema.py"),
    )


def ipc_roundtrip_table(table: pa.Table) -> pa.Table:
    """Round-trip ``table`` through an in-memory Arrow IPC stream.

    :param pa.Table table: Input ``pa.Table``.
    :return pa.Table: Reconstructed ``pa.Table``.
    """
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return pa.ipc.open_stream(sink.getvalue()).read_all()


def assert_parquet_roundtrip(
    table: pa.Table,
    expected_table: pa.Table | None = None,
) -> pa.Table:
    """Write ``table`` to an in-memory Parquet buffer, read back, and assert row and value parity.

    :param pa.Table table: Table to serialize as Parquet.
    :param pa.Table | None expected_table: Expected comparison target; defaults to ``table``.
    :return pa.Table: Table deserialized from Parquet.
    """
    target = expected_table if expected_table is not None else table
    buf = io.BytesIO()
    pq.write_table(table, buf)
    buf.seek(0)
    roundtrip_table = pq.read_table(buf)
    assert roundtrip_table.num_rows == target.num_rows
    for col_name in target.schema.names:
        assert (col_name, roundtrip_table.column(col_name).to_pylist()) == (
            col_name,
            target.column(col_name).to_pylist(),
        )
    return roundtrip_table


def load_json_object(path: Path) -> dict[str, Any]:
    """Load a JSON object dictionary from disk.

    :param Path path: Path to the JSON file.
    :return dict[str, Any]: Parsed JSON dictionary.
    :raises TypeError: If the root JSON value is not a dict.
    """
    loaded = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict):
        msg = f"Expected a JSON object in {path}, got {type(loaded)}"
        raise TypeError(msg)
    return loaded


def load_json_records(path: Path) -> list[dict[str, Any]]:
    """Load a list of JSON record dictionaries from disk.

    :param Path path: Path to the JSON file.
    :return list[dict[str, Any]]: Parsed list of row dictionaries.
    :raises TypeError: If the root JSON value is not a list.
    """
    loaded = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(loaded, list):
        msg = f"Expected a list of JSON records in {path}, got {type(loaded)}"
        raise TypeError(msg)
    return loaded


def assert_expected_table_valid(
    records: list[Any],
    expected_json_path: Path,
    expected_table_path: Path,
    *,
    expected_count: int | None = None,
    schema_attr: str = "EXPECTED_SCHEMA",
    table_attr: str = "EXPECTED_TABLE",
) -> None:
    """Verify input record count, expected JSON, and expected PyArrow table against ``expected_schema.py``.

    :param list[Any] records: Input records list.
    :param Path expected_json_path: Path to ``*_expected.json``.
    :param Path expected_table_path: Path to ``*_expected_table.py``.
    :param int | None expected_count: Optional expected row count.
    :param str schema_attr: Attribute name in ``expected_schema.py``.
    :param str table_attr: Attribute name in ``expected_table.py``.
    """
    expected = load_json_records(expected_json_path)
    assert len(records) == len(expected)
    if expected_count is not None:
        assert len(expected) == expected_count

    expected_pa_schema = load_fixture_attr(expected_table_path.parent / "expected_schema.py", schema_attr, pa.Schema)
    expected_table = load_expected_table(expected_table_path, table_attr)
    expected_table.validate(full=True)
    assert expected_table.schema.equals(expected_pa_schema, check_metadata=True)
    assert expected_table.num_rows == len(expected)


def assert_schema_matches_expected(
    pa_schema: pa.Schema,
    expected_schema_path: Path,
    schema_attr: str = "EXPECTED_SCHEMA",
) -> None:
    """Verify a generated PyArrow schema equals the expected schema in ``expected_schema.py``.

    :param pa.Schema pa_schema: Generated ``pa.Schema``.
    :param Path expected_schema_path: Path to ``expected_schema.py``.
    :param str schema_attr: Attribute name in ``expected_schema.py``.
    """
    expected_schema = load_fixture_attr(expected_schema_path, schema_attr, pa.Schema)
    assert pa_schema.equals(expected_schema, check_metadata=True)


def assert_rows_and_table_match_expected(
    rows: list[dict[str, Any]],
    pa_schema: pa.Schema,
    expected_json_path: Path,
    expected_table_path: Path,
    *,
    table_attr: str = "EXPECTED_TABLE",
) -> None:
    """Verify converted rows match expected JSON, equal expected PyArrow Table, and round-trip via Parquet.

    :param list[dict[str, Any]] rows: Converted row dictionaries.
    :param pa.Schema pa_schema: Target ``pa.Schema``.
    :param Path expected_json_path: Path to ``*_expected.json``.
    :param Path expected_table_path: Path to ``*_expected_table.py``.
    :param str table_attr: Attribute name in ``expected_table.py``.
    """
    expected = load_json_records(expected_json_path)
    serialized_rows = json.loads(json.dumps(rows, default=partial(json_default_scalar, bytes_encoding="utf-8")))
    assert serialized_rows == expected

    expected_table = load_expected_table(expected_table_path, table_attr)
    table = pa.Table.from_pylist(rows, schema=pa_schema)
    table.validate(full=True)
    assert table.equals(expected_table, check_metadata=True)
    assert_parquet_roundtrip(table, expected_table)


def _concat_batches_or_empty(batches: Sequence[pa.Table], schema: pa.Schema) -> pa.Table:
    """Concatenate non-empty Arrow batches or construct an empty table with ``schema``.

    :param Sequence[pa.Table] batches: Collected ``pa.Table`` batches.
    :param pa.Schema schema: Target table schema when ``batches`` is empty.
    :return pa.Table: Combined ``pa.Table``.
    """
    return pa.concat_tables(batches) if batches else pa.Table.from_pylist([], schema=schema)


def _serialize_rows_for_spec_json(table: pa.Table) -> list[dict[str, Any]]:
    """Serialize ``table`` rows into JSON-comparable dictionaries via ``json_default_scalar``.

    :param pa.Table table: Input ``pa.Table``.
    :return list[dict[str, Any]]: JSON-normalized list of row dictionaries.
    """
    return json.loads(json.dumps(table.to_pylist(), default=partial(json_default_scalar, bytes_encoding="utf-8")))


def assert_pipeline_spec_batches(
    batches_by_table: Mapping[str, Sequence[pa.Table]],
    primary_table: str,
    run: Run,
) -> None:
    """Assert primary, extra, Parquet round-trip, and ``_rejected`` Arrow batches match a spec ``run``.

    :param Mapping[str, Sequence[pa.Table]] batches_by_table: Output batches keyed by destination table name.
    :param str primary_table: Expected primary entity table name.
    :param Run run: Pipeline or converter specification run entry.
    """
    expected_table = load_expected_table(run.expected_table, run.table_attr)
    expected_rows = load_json_records(run.expected_json)
    actual_table = _concat_batches_or_empty(batches_by_table.get(primary_table, ()), expected_table.schema)
    assert actual_table.schema.equals(expected_table.schema, check_metadata=True)
    if expected_rows:
        assert actual_table.equals(expected_table, check_metadata=True)
    assert _serialize_rows_for_spec_json(actual_table) == expected_rows
    if expected_rows:
        assert_parquet_roundtrip(actual_table, expected_table)

    if run.extra_expected_json:
        expected_pa_tables: dict[str, pa.Table] = load_expected_module_attr(
            run.expected_table,
            "EXPECTED_TABLES",
            dict,
        )
        for extra_table_name, extra_json_path in run.extra_expected_json.items():
            expected_extra = expected_pa_tables[extra_table_name]
            actual_extra = _concat_batches_or_empty(batches_by_table.get(extra_table_name, ()), expected_extra.schema)
            assert actual_extra.schema.equals(expected_extra.schema, check_metadata=True)
            assert actual_extra.equals(expected_extra, check_metadata=True)
            assert _serialize_rows_for_spec_json(actual_extra) == load_json_records(extra_json_path)
            assert_parquet_roundtrip(actual_extra, expected_extra)

    rejected_batches = list(batches_by_table.get(REJECTED_TABLE_NAME, ()))
    if run.expected_rejected is None:
        assert rejected_batches == []
    else:
        assert rejected_batches
        rejected_table = pa.concat_tables(rejected_batches)
        assert rejected_table.schema.equals(REJECTED_PYARROW_SCHEMA)
        assert rejected_table.to_pylist() == load_json_records(run.expected_rejected)


def _rejected_sort_key(item: Mapping[str, Any]) -> tuple[str, int, str]:
    """Return a deterministic sort key for comparing rejected-record mappings.

    :param Mapping[str, Any] item: Rejected row dictionary containing ``source_file``, ``line_no``, and ``error_detail``.
    :return tuple[str, int, str]: Tuple ``(source_file, line_no or 0, error_detail)``.
    """
    return (str(item["source_file"]), int(item.get("line_no") or 0), str(item["error_detail"]))


def assert_duckdb_rejected_rows_match(
    pipeline: dlt.Pipeline,
    expected_rejected_path: Path | None,
) -> None:
    """Assert DuckDB ``_rejected`` rows match ``expected_rejected_path`` (or table absent when ``None``).

    :param dlt.Pipeline pipeline: Executed ``dlt.Pipeline`` targeting DuckDB.
    :param Path | None expected_rejected_path: Path to expected rejected rows JSON or ``None``.
    """
    if expected_rejected_path is None:
        assert REJECTED_TABLE_NAME not in pipeline.default_schema.tables
        return

    expected_rejected = load_json_records(expected_rejected_path)
    rejected_rows = fetch_all_duckdb(
        pipeline,
        "SELECT table_name, source_file, line_no, raw_record, error_detail "
        "FROM _rejected ORDER BY source_file, line_no, error_detail",
    )
    actual_rejected = [
        {
            "table_name": row[0],
            "source_file": row[1],
            "line_no": row[2],
            "raw_record": row[3],
            "error_detail": row[4],
        }
        for row in rejected_rows
    ]
    assert actual_rejected == sorted(expected_rejected, key=_rejected_sort_key)
