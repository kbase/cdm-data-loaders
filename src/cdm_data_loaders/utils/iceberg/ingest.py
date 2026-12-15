"""Zero-copy PyIceberg Parquet registration and compiled ``_load_info`` helpers."""

import io
from collections.abc import Callable, Mapping, Sequence
from enum import StrEnum
from typing import Annotated, Final

import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, NonNegativeFloat, NonNegativeInt, PositiveInt
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import AlwaysTrue
from pyiceberg.table import Table

from cdm_data_loaders.utils.iceberg.schema_sync import (
    DefinitionSyncOptions,
    apply_schema_definitions,
    prepare_arrow_schema_for_iceberg,
)
from cdm_data_loaders.utils.ids import generate_timestamped_id
from cdm_data_loaders.utils.pydantic_utils import StrippedNonEmptyStr

DATA_SUBDIR: Final[str] = "data"


class WriteMode(StrEnum):
    """Target Iceberg write strategy when registering Parquet files."""

    APPEND = "append"
    OVERWRITE = "overwrite"


class TableRegistrationResult(BaseModel):
    """Summary of a zero-copy ``Table.add_files()`` registration commit."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    table_identifier: Annotated[tuple[StrippedNonEmptyStr, ...], Field(min_length=2)]
    table_location: StrippedNonEmptyStr
    write_mode: WriteMode
    files_registered: PositiveInt
    snapshot_id: int | None
    file_uris: Annotated[tuple[StrippedNonEmptyStr, ...], Field(min_length=1)]


class CompiledLoadInfoRecord(BaseModel):
    """Compiled per-job/container load provenance stored in ``<namespace>._load_info``."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    reconciled_at: AwareDatetime
    cts_job_id: StrippedNonEmptyStr
    container_id: str | None = None
    pipeline_name: str | None = None
    dataset_name: str | None = None
    report_status: str | None = None
    report_started_at: str | None = None
    report_finished_at: str | None = None
    load_ids: tuple[str, ...] = ()
    ingested_files: tuple[str, ...] = ()
    cts_cluster: str | None = None
    cts_image_name: str | None = None
    cts_image_digest: str | None = None
    cts_cpu_hours: NonNegativeFloat | None = None
    cts_max_memory_bytes: NonNegativeInt | None = None
    cts_input_file_count: NonNegativeInt | None = None
    cts_output_file_count: NonNegativeInt | None = None
    write_mode: WriteMode
    tables_loaded: tuple[str, ...] = ()
    parquet_files_registered: NonNegativeInt = 0
    snapshot_ids_json: str | None = None
    rejected_file_count: NonNegativeInt = 0
    raw_dlt_load_info_json: str | None = None


LOAD_INFO_ARROW_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field(
            "reconciled_at",
            pa.timestamp("us", tz="UTC"),
            nullable=False,
            metadata={b"doc": b"UTC reconciliation timestamp"},
        ),
        pa.field("cts_job_id", pa.string(), nullable=False, metadata={b"doc": b"CTS job identifier"}),
        pa.field(
            "container_id", pa.string(), nullable=True, metadata={b"doc": b"Container index when declobber is enabled"}
        ),
        pa.field("pipeline_name", pa.string(), nullable=True, metadata={b"doc": b"dlt pipeline name from report.txt"}),
        pa.field("dataset_name", pa.string(), nullable=True, metadata={b"doc": b"dlt dataset name from report.txt"}),
        pa.field("report_status", pa.string(), nullable=True, metadata={b"doc": b"Pipeline status from report.txt"}),
        pa.field(
            "report_started_at",
            pa.string(),
            nullable=True,
            metadata={b"doc": b"Pipeline start timestamp from report.txt"},
        ),
        pa.field(
            "report_finished_at",
            pa.string(),
            nullable=True,
            metadata={b"doc": b"Pipeline finish timestamp from report.txt"},
        ),
        pa.field(
            "load_ids",
            pa.list_(pa.string()),
            nullable=True,
            metadata={b"doc": b"dlt load IDs recorded by the pipeline"},
        ),
        pa.field(
            "ingested_files",
            pa.list_(pa.string()),
            nullable=True,
            metadata={b"doc": b"Input files reported by the pipeline"},
        ),
        pa.field("cts_cluster", pa.string(), nullable=True, metadata={b"doc": b"CTS execution site/cluster"}),
        pa.field("cts_image_name", pa.string(), nullable=True, metadata={b"doc": b"Container image name"}),
        pa.field("cts_image_digest", pa.string(), nullable=True, metadata={b"doc": b"Container image SHA256 digest"}),
        pa.field("cts_cpu_hours", pa.float64(), nullable=True, metadata={b"doc": b"Total CTS CPU hours"}),
        pa.field(
            "cts_max_memory_bytes", pa.int64(), nullable=True, metadata={b"doc": b"Peak CTS memory usage in bytes"}
        ),
        pa.field("cts_input_file_count", pa.int64(), nullable=True, metadata={b"doc": b"Number of CTS input files"}),
        pa.field("cts_output_file_count", pa.int64(), nullable=True, metadata={b"doc": b"Number of CTS output files"}),
        pa.field(
            "write_mode",
            pa.string(),
            nullable=False,
            metadata={b"doc": b"Polaris registration write mode (append or overwrite)"},
        ),
        pa.field(
            "tables_loaded",
            pa.list_(pa.string()),
            nullable=True,
            metadata={b"doc": b"Data table names loaded during reconciliation"},
        ),
        pa.field(
            "parquet_files_registered",
            pa.int64(),
            nullable=False,
            metadata={b"doc": b"Count of data Parquet files registered in this reconciliation"},
        ),
        pa.field(
            "snapshot_ids_json",
            pa.string(),
            nullable=True,
            metadata={b"doc": b"JSON mapping of loaded table names to Iceberg snapshot IDs"},
        ),
        pa.field(
            "rejected_file_count",
            pa.int64(),
            nullable=False,
            metadata={b"doc": b"Number of _rejected Parquet files observed for this job"},
        ),
        pa.field(
            "raw_dlt_load_info_json",
            pa.string(),
            nullable=True,
            metadata={b"doc": b"Original JSONL row from dlt _load_info"},
        ),
    ],
    metadata={b"comment": b"Compiled CTS and dlt load provenance metadata for this namespace"},
)


def register_parquet_files(
    table: Table,
    file_uris: Sequence[str],
    *,
    write_mode: WriteMode = WriteMode.APPEND,
    snapshot_properties: Mapping[str, str] | None = None,
) -> TableRegistrationResult:
    """Register existing Parquet files into ``table`` zero-copy via ``Table.add_files()``.

    :param Table table: target PyIceberg ``Table``
    :param Sequence[str] file_uris: Parquet object URIs located under ``table.location()/data/``
    :param WriteMode write_mode: ``append`` or atomic ``overwrite``
    :param Mapping[str, str] | None snapshot_properties: optional Iceberg snapshot summary properties
    :return TableRegistrationResult: committed registration result including snapshot ID
    :raises ValueError: if ``file_uris`` is empty or ``add_files`` rejects duplicate files
    """
    uris = list(file_uris)
    if not uris:
        msg = f"file_uris must contain at least one Parquet URI for table {'.'.join(table.name())}"
        raise ValueError(msg)

    props = dict(snapshot_properties or {})
    if write_mode == WriteMode.APPEND:
        table.add_files(uris, snapshot_properties=props, check_duplicate_files=True)
    else:
        with table.transaction() as tx:
            tx.delete(AlwaysTrue())
            tx.add_files(uris, snapshot_properties=props, check_duplicate_files=True)

    table.refresh()
    snapshot = table.current_snapshot()
    return TableRegistrationResult(
        table_identifier=table.name(),
        table_location=table.location(),
        write_mode=write_mode,
        files_registered=len(uris),
        snapshot_id=snapshot.snapshot_id if snapshot is not None else None,
        file_uris=tuple(uris),
    )


def serialize_load_info_records(records: Sequence[CompiledLoadInfoRecord]) -> bytes:
    """Serialize compiled ``_load_info`` records into Iceberg-compatible Parquet bytes.

    :param Sequence[CompiledLoadInfoRecord] records: compiled load provenance records
    :return bytes: Parquet file payload bytes
    :raises ValueError: if ``records`` is empty
    """
    if not records:
        msg = "records must contain at least one CompiledLoadInfoRecord"
        raise ValueError(msg)
    prepared_schema = prepare_arrow_schema_for_iceberg(LOAD_INFO_ARROW_SCHEMA)
    arrow_table = pa.Table.from_pylist([rec.model_dump() for rec in records], schema=prepared_schema)
    buf = io.BytesIO()
    pq.write_table(arrow_table, buf)
    return buf.getvalue()


def ensure_iceberg_table(catalog: Catalog, table_id: tuple[str, ...], schema: pa.Schema) -> Table:
    """Create ``table_id`` if missing, synchronize definitions from ``schema``, and return the loaded ``Table``.

    :param Catalog catalog: open PyIceberg catalog connection
    :param tuple[str, ...] table_id: target Iceberg ``(namespace, ..., table)`` identifier
    :param pa.Schema schema: PyArrow schema defining columns and metadata
    :return Table: loaded PyIceberg ``Table``
    """
    apply_schema_definitions(
        catalog,
        table_id,
        schema,
        options=DefinitionSyncOptions(create_if_missing=True),
    )
    return catalog.load_table(table_id)


def resolve_data_file_uri(table_location: str, filename: str) -> str:
    """Resolve a Parquet object URI inside ``<table_location>/data/``.

    :param str table_location: Iceberg table base location URI
    :param str filename: Parquet filename without leading slashes or path separators
    :return str: full file URI inside the table's ``data`` directory
    :raises ValueError: if ``filename`` is empty or contains path separators
    """
    clean_name = filename.strip()
    if not clean_name or "/" in clean_name or "\\" in clean_name:
        msg = f"Parquet filename {filename!r} must be a bare filename without path separators"
        raise ValueError(msg)
    return f"{table_location.rstrip('/')}/{DATA_SUBDIR}/{clean_name}"


def write_and_register_load_info(
    catalog: Catalog,
    namespace: str | tuple[str, ...],
    records: Sequence[CompiledLoadInfoRecord],
    *,
    upload_fn: Callable[[bytes, str], None],
    table_name: str = "_load_info",
) -> TableRegistrationResult:
    """Ensure ``<namespace>.<table_name>`` exists, write compiled Parquet, and append via ``add_files()``.

    :param Catalog catalog: open PyIceberg catalog connection
    :param str | tuple[str, ...] namespace: target Polaris namespace
    :param Sequence[CompiledLoadInfoRecord] records: compiled load provenance records to append
    :param Callable[[bytes, str], None] upload_fn: callback writing Parquet payload bytes to a target URI
    :param str table_name: target metadata table name (defaults to ``_load_info``)
    :return TableRegistrationResult: committed registration result for the metadata table
    """
    ns_tuple = Catalog.identifier_to_tuple(namespace)
    table_id = (*ns_tuple, table_name)
    load_info_table = ensure_iceberg_table(catalog, table_id, LOAD_INFO_ARROW_SCHEMA)
    filename = f"load_info_{generate_timestamped_id()}.parquet"
    dest_uri = resolve_data_file_uri(load_info_table.location(), filename)
    payload = serialize_load_info_records(records)
    upload_fn(payload, dest_uri)
    return register_parquet_files(
        load_info_table,
        [dest_uri],
        write_mode=WriteMode.APPEND,
        snapshot_properties={"cdm.metadata_table": table_name},
    )
