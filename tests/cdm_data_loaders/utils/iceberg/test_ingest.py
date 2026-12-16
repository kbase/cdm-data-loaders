"""Unit tests for ``cdm_data_loaders.utils.iceberg.ingest``."""

from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Final
from urllib.parse import urlparse

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.table import Table

from cdm_data_loaders.core.reporting import LOAD_INFO_TABLE_NAME
from cdm_data_loaders.utils.iceberg.ingest import (
    DATA_SUBDIR,
    LOAD_INFO_ARROW_SCHEMA,
    CompiledLoadInfoRecord,
    TableRegistrationResult,
    WriteMode,
    ensure_iceberg_table,
    register_parquet_files,
    resolve_data_file_uri,
    serialize_load_info_records,
    write_and_register_load_info,
)
from cdm_data_loaders.utils.iceberg.schema_sync import prepare_arrow_schema_for_iceberg

SAMPLE_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("name", pa.string(), nullable=True),
    ]
)


def _write_local_parquet(table_location: str, filename: str, rows: list[dict[str, object]]) -> str:
    """Write ``rows`` as Parquet inside ``<table_location>/data/<filename>`` and return its ``file://`` URI."""
    dest_uri = resolve_data_file_uri(table_location, filename)
    dest_path = Path(urlparse(dest_uri).path)
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=SAMPLE_SCHEMA), dest_path)
    return dest_uri


@pytest.mark.parametrize(
    ("write_mode", "expected_rows"),
    [
        pytest.param(
            WriteMode.APPEND,
            [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}],
            id="append-adds-rows",
        ),
        pytest.param(
            WriteMode.OVERWRITE,
            [{"id": 2, "name": "b"}],
            id="overwrite-replaces-rows",
        ),
    ],
)
def test_register_parquet_files_write_modes(
    catalog: Catalog,
    write_mode: WriteMode,
    expected_rows: list[dict[str, object]],
) -> None:
    """Register Parquet files via append or atomic overwrite and verify resulting table rows."""
    prepared = prepare_arrow_schema_for_iceberg(SAMPLE_SCHEMA)
    catalog.create_namespace("ns")
    table = catalog.create_table(("ns", "items"), schema=prepared)
    uri_1 = _write_local_parquet(table.location(), "p1.parquet", [{"id": 1, "name": "a"}])
    uri_2 = _write_local_parquet(table.location(), "p2.parquet", [{"id": 2, "name": "b"}])
    table.add_files([uri_1])

    res = register_parquet_files(
        table,
        [uri_2],
        write_mode=write_mode,
        snapshot_properties={"step": write_mode.value},
    )
    assert res.files_registered == 1
    assert res.write_mode == write_mode
    assert res.snapshot_id is not None
    assert sorted(table.scan().to_arrow().to_pylist(), key=lambda row: row["id"]) == expected_rows


@pytest.fixture
def seeded_items_table(catalog: Catalog) -> tuple[Table, str]:
    """Create ``ns.items`` seeded with one Parquet file and return ``(table, uri_1)``."""
    prepared = prepare_arrow_schema_for_iceberg(SAMPLE_SCHEMA)
    catalog.create_namespace("ns")
    table = catalog.create_table(("ns", "items"), schema=prepared)
    uri_1 = _write_local_parquet(table.location(), "p1.parquet", [{"id": 1, "name": "a"}])
    table.add_files([uri_1])
    return table, uri_1


@pytest.mark.parametrize(
    ("include_existing_uri", "match"),
    [
        pytest.param(True, "already referenced", id="duplicate-append"),
        pytest.param(False, "at least one Parquet URI", id="empty-uris"),
    ],
)
def test_register_parquet_files_rejects_invalid_uris(
    seeded_items_table: tuple[Table, str],
    *,
    include_existing_uri: bool,
    match: str,
) -> None:
    """Raise ValueError when register_parquet_files receives duplicate or empty URIs."""
    table, uri_1 = seeded_items_table
    file_uris = [uri_1] if include_existing_uri else []
    with pytest.raises(ValueError, match=match):
        register_parquet_files(table, file_uris, write_mode=WriteMode.APPEND)


def test_serialize_load_info_records_rejects_empty_sequence() -> None:
    """Raise ValueError when serializing zero CompiledLoadInfoRecord entries."""
    with pytest.raises(ValueError, match="at least one CompiledLoadInfoRecord"):
        serialize_load_info_records([])


@pytest.mark.parametrize(
    "table_exists",
    [
        pytest.param(False, id="creates-load-info-table"),
        pytest.param(True, id="appends-to-existing-load-info-table"),
    ],
)
def test_write_and_register_load_info_creates_and_appends_records(
    catalog: Catalog,
    *,
    table_exists: bool,
) -> None:
    """Create <namespace>._load_info when absent or append compiled Parquet records when already created."""
    rec1 = CompiledLoadInfoRecord(
        reconciled_at=datetime(2026, 12, 14, 12, 0, tzinfo=UTC),
        cts_job_id="job-1",
        pipeline_name="uniprot",
        dataset_name="uniprot",
        report_status="completed",
        load_ids=("173000.1",),
        ingested_files=("a.xml.gz",),
        cts_cluster="kbase",
        write_mode=WriteMode.APPEND,
        tables_loaded=("entry",),
        parquet_files_registered=1,
        snapshot_ids_json='{"entry": 100}',
        rejected_file_count=0,
        raw_dlt_load_info_json='{"loads_ids": ["173000.1"]}',
    )
    rec2 = CompiledLoadInfoRecord(
        reconciled_at=datetime(2026, 12, 14, 13, 0, tzinfo=UTC),
        cts_job_id="job-2",
        container_id="0",
        write_mode=WriteMode.OVERWRITE,
        tables_loaded=("entry",),
        parquet_files_registered=2,
        rejected_file_count=1,
    )

    def _upload_local(payload: bytes, dest_uri: str) -> None:
        dest_path = Path(urlparse(dest_uri).path)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        dest_path.write_bytes(payload)

    if table_exists:
        table_id = ("meta_ns", LOAD_INFO_TABLE_NAME)
        seed_tbl = ensure_iceberg_table(catalog, table_id, LOAD_INFO_ARROW_SCHEMA)
        seed_uri = resolve_data_file_uri(seed_tbl.location(), "seed.parquet")
        _upload_local(serialize_load_info_records([rec1]), seed_uri)
        seed_tbl.add_files([seed_uri])
        reg = write_and_register_load_info(catalog, "meta_ns", [rec2], upload_fn=_upload_local)
        expected_ids = ["job-1", "job-2"]
    else:
        reg = write_and_register_load_info(catalog, "meta_ns", [rec1], upload_fn=_upload_local)
        expected_ids = ["job-1"]

    assert reg.table_identifier == ("meta_ns", LOAD_INFO_TABLE_NAME)
    assert reg.files_registered == 1

    tbl = catalog.load_table(("meta_ns", LOAD_INFO_TABLE_NAME))
    rows = sorted(tbl.scan().to_arrow().to_pylist(), key=lambda row: row["cts_job_id"])
    assert [row["cts_job_id"] for row in rows] == expected_ids
    assert rows[0]["load_ids"] == ["173000.1"]
    if table_exists:
        assert rows[1]["container_id"] == "0"
        assert rows[1]["rejected_file_count"] == 1


def test_ensure_iceberg_table_creates_missing_and_loads_existing(catalog: Catalog) -> None:
    """Create missing table and namespace, then reload existing table idempotently."""
    table_id = ("ensure_ns", "items")
    with pytest.raises(NoSuchTableError):
        catalog.load_table(table_id)

    created = ensure_iceberg_table(catalog, table_id, SAMPLE_SCHEMA)
    reloaded = ensure_iceberg_table(catalog, table_id, SAMPLE_SCHEMA)
    assert created.name() == table_id
    assert reloaded.name() == table_id


@pytest.mark.parametrize(
    ("table_location", "filename", "expected"),
    [
        pytest.param(
            "s3a://cdm-lake/ns/tbl",
            "part_0.parquet",
            f"s3a://cdm-lake/ns/tbl/{DATA_SUBDIR}/part_0.parquet",
            id="s3a-location",
        ),
        pytest.param(
            "file:///tmp/wh/ns/tbl/",
            "  part_1.parquet  ",
            f"file:///tmp/wh/ns/tbl/{DATA_SUBDIR}/part_1.parquet",
            id="trailing-slash-and-stripped-filename",
        ),
    ],
)
def test_resolve_data_file_uri_valid(table_location: str, filename: str, expected: str) -> None:
    """Build ``<table_location>/data/<filename>`` for valid bare Parquet filenames."""
    assert resolve_data_file_uri(table_location, filename) == expected


@pytest.mark.parametrize(
    "filename",
    [
        pytest.param("", id="empty"),
        pytest.param("   ", id="blank"),
        pytest.param("sub/part.parquet", id="forward-slash"),
        pytest.param(r"sub\part.parquet", id="backslash"),
    ],
)
def test_resolve_data_file_uri_rejects_invalid_filename(filename: str) -> None:
    """Reject blank filenames or filenames containing path separators."""
    with pytest.raises(ValueError, match="bare filename without path separators"):
        resolve_data_file_uri("s3a://cdm-lake/ns/tbl", filename)


@pytest.mark.parametrize(
    ("factory", "match"),
    [
        pytest.param(
            lambda: TableRegistrationResult(
                table_identifier=("only_table",),
                table_location="file:///tmp/tbl",
                write_mode=WriteMode.APPEND,
                files_registered=1,
                snapshot_id=1,
                file_uris=("file:///tmp/tbl/data/a.parquet",),
            ),
            "at least 2 items",
            id="registration-short-identifier",
        ),
        pytest.param(
            lambda: TableRegistrationResult(
                table_identifier=("ns", "tbl"),
                table_location="file:///tmp/tbl",
                write_mode=WriteMode.APPEND,
                files_registered=0,
                snapshot_id=1,
                file_uris=("file:///tmp/tbl/data/a.parquet",),
            ),
            "greater than 0",
            id="registration-zero-files",
        ),
        pytest.param(
            lambda: TableRegistrationResult(
                table_identifier=("ns", "tbl"),
                table_location="file:///tmp/tbl",
                write_mode=WriteMode.APPEND,
                files_registered=1,
                snapshot_id=1,
                file_uris=(),
            ),
            "at least 1 item",
            id="registration-empty-uris",
        ),
        pytest.param(
            lambda: CompiledLoadInfoRecord(
                reconciled_at=datetime(2026, 12, 14, 12, 0, tzinfo=UTC),
                cts_job_id="   ",
                write_mode=WriteMode.APPEND,
            ),
            "at least 1 character",
            id="load-info-blank-job-id",
        ),
        pytest.param(
            lambda: CompiledLoadInfoRecord(
                reconciled_at=datetime(2026, 12, 14, 12, 0, tzinfo=UTC),
                cts_job_id="job-1",
                cts_cpu_hours=-0.5,
                write_mode=WriteMode.APPEND,
            ),
            "greater than or equal to 0",
            id="load-info-negative-cpu-hours",
        ),
        pytest.param(
            lambda: CompiledLoadInfoRecord(
                reconciled_at=datetime(2026, 12, 14, 12, 0, tzinfo=UTC),
                cts_job_id="job-1",
                parquet_files_registered=-1,
                write_mode=WriteMode.APPEND,
            ),
            "greater than or equal to 0",
            id="load-info-negative-parquet-count",
        ),
    ],
)
def test_ingest_models_reject_invalid_values(factory: Callable[[], object], match: str) -> None:
    """Enforce identifier, non-negative, positive, and non-blank constraints on Iceberg ingest models."""
    with pytest.raises(ValidationError, match=match):
        factory()
