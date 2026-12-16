"""Unit and integration tests for ``cdm_data_loaders.core.cts.reconcile``."""

import gzip
import io
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml
from pydantic import ValidationError
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError

from cdm_data_loaders.core.cts.reconcile import (
    DiscoveredParquetFile,
    JobValidationSummary,
    PreflightReport,
    ReconcileUploadRequest,
    ReconciliationPreflightError,
    _copy_parquet_to_table_location,
    discover_container_roots,
    discover_job_objects,
    parse_report_yaml,
    resolve_target_schemas,
    run_reconcile_upload,
    scan_cts_container_log,
    scan_json_log_file,
    validate_collected_jobs,
)
from cdm_data_loaders.core.reporting import LOAD_INFO_TABLE_NAME
from cdm_data_loaders.io.s3.object_utils import get_object_crc64nvme, list_objects, put_object_bytes
from cdm_data_loaders.utils.iceberg.catalog import PolarisCatalogConfig
from cdm_data_loaders.utils.iceberg.ingest import WriteMode
from cdm_data_loaders.utils.iceberg.schema_sync import prepare_arrow_schema_for_iceberg
from tests.helpers.iceberg_catalog import CATALOG_NAME
from tests.helpers.paths_and_constants import TEST_BUCKET as LAKE_BUCKET

CTS_OUTPUT_PREFIX: Final[str] = "datasets/sample/cts_output"
CTS_OUTPUT_URI: Final[str] = f"s3://{LAKE_BUCKET}/{CTS_OUTPUT_PREFIX}"
EXPECTED_ROW_COUNT_TWO_JOBS: Final[int] = 3
EXPECTED_SKIPPED_DLT_DIRS: Final[int] = 3

ENTRY_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False, metadata={b"doc": b"Row ID"}),
        pa.field("label", pa.string(), nullable=True, metadata={b"doc": b"Entry label"}),
    ],
    metadata={b"comment": b"Sample entry table"},
)


def _parquet_bytes(rows: list[dict[str, Any]], schema: pa.Schema = ENTRY_SCHEMA) -> bytes:
    """Serialize ``rows`` into Parquet bytes."""
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), buf)
    return buf.getvalue()


def _seed_valid_job(
    job_id: str,
    *,
    dataset: str = "sample_ds",
    table: str = "entry",
    rows_by_container: dict[str | None, list[dict[str, Any]]] | None = None,
    schema: pa.Schema = ENTRY_SCHEMA,
    gzip_load_info: bool = False,
    include_rejected: bool = False,
    include_dlt_dirs: bool = False,
) -> None:
    """Seed a valid collected job tree under ``s3://cdm-lake/.../cts_output/<job_id>/``."""
    containers = rows_by_container or {None: [{"id": 1, "label": "one"}]}
    base = f"s3://{LAKE_BUCKET}/{CTS_OUTPUT_PREFIX}/{job_id}"
    exit_codes = [0 for _ in containers]
    job_payload = {
        "exit_codes": exit_codes,
        "job": {
            "id": job_id,
            "state": "complete",
            "error": None,
            "input_file_count": len(containers),
            "output_file_count": 4,
            "cpu_hours": 0.5,
            "max_memory": 1024,
            "job_input": {"cluster": "kbase"},
            "image": {"name": "ghcr.io/kbase/cdm-data-loaders", "digest": "sha256:abc"},
        },
    }
    put_object_bytes(json.dumps(job_payload).encode("utf-8"), f"{base}/cts_job.json")
    for idx in range(len(containers)):
        put_object_bytes(b"ok\n", f"{base}/cts_logs/container_{idx}_stdout.log")
        put_object_bytes(b"", f"{base}/cts_logs/container_{idx}_stderr.log")

    for cid, rows in containers.items():
        out_root = f"{base}/output/{cid}" if cid is not None else f"{base}/output"
        report = {
            "pipeline": "sample_pipe",
            "dataset": dataset,
            "started": "2026-12-14T10:00:00+00:00",
            "finished": "2026-12-14T10:01:00+00:00",
            "status": "completed",
            "load_ids": [f"load_{job_id}_{cid or 'single'}"],
            "ingested_files": [f"{job_id}_{cid or '0'}.xml.gz"],
            "pipeline_load_info_errs": None,
        }
        put_object_bytes(yaml.safe_dump(report).encode("utf-8"), f"{out_root}/pipeline_metadata/report.txt")
        put_object_bytes(
            b'{"levelname": "WARNING", "message": "minor warning"}\n',
            f"{out_root}/log_file.txt",
        )
        put_object_bytes(_parquet_bytes(rows, schema=schema), f"{out_root}/{dataset}/{table}/part_0.parquet")

        load_info_line = json.dumps({"loads_ids": report["load_ids"], "dataset_name": dataset}).encode("utf-8") + b"\n"
        if gzip_load_info:
            put_object_bytes(gzip.compress(load_info_line), f"{out_root}/{dataset}/_load_info/info.jsonl.gz")
        else:
            put_object_bytes(load_info_line, f"{out_root}/{dataset}/_load_info/info.jsonl")

        if include_rejected:
            put_object_bytes(b"PAR1", f"{out_root}/{dataset}/_rejected/bad.parquet")
        if include_dlt_dirs:
            put_object_bytes(b'{"load_id": "1"}\n', f"{out_root}/{dataset}/_dlt_loads/loads.jsonl")
            put_object_bytes(b'{"version": 1}\n', f"{out_root}/{dataset}/_dlt_version/ver.jsonl")
            put_object_bytes(b'{"state": "1"}\n', f"{out_root}/{dataset}/_dlt_pipeline_state/state.jsonl")


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_discover_job_objects_raises_when_empty() -> None:
    """Raise FileNotFoundError when cts_output contains no job subdirectories."""
    with pytest.raises(FileNotFoundError, match="No job directories"):
        discover_job_objects(CTS_OUTPUT_URI)


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_discover_job_objects_groups_by_job_id() -> None:
    """Group objects under cts_output by job_id subdirectory while ignoring root-level stray files."""
    put_object_bytes(b"stray", f"{CTS_OUTPUT_URI}/README.txt")
    put_object_bytes(b"{}", f"{CTS_OUTPUT_URI}/job-b/cts_job.json")
    put_object_bytes(b"{}", f"{CTS_OUTPUT_URI}/job-a/cts_job.json")

    bucket, prefix, by_job = discover_job_objects(CTS_OUTPUT_URI)
    assert bucket == LAKE_BUCKET
    assert prefix == f"{CTS_OUTPUT_PREFIX}/"
    assert list(by_job) == ["job-a", "job-b"]


@pytest.mark.parametrize(
    ("job_id", "base_prefix", "keys", "expected_ids", "expected_prefixes"),
    [
        pytest.param(
            "job-1",
            "p/job-1/output/",
            ["p/job-1/output/report.txt", "p/job-1/output/ds/tbl/a.parquet"],
            [None],
            ["p/job-1/output/"],
            id="single-container",
        ),
        pytest.param(
            "job-2",
            "p/job-2/output/",
            [
                "p/job-2/output/10/report.txt",
                "p/job-2/output/2/report.txt",
                "p/job-2/output/0/ds/tbl/a.parquet",
            ],
            ["0", "2", "10"],
            ["p/job-2/output/0/", "p/job-2/output/2/", "p/job-2/output/10/"],
            id="declobbered-numeric-sort",
        ),
    ],
)
def test_discover_container_roots(
    job_id: str,
    base_prefix: str,
    keys: list[str],
    expected_ids: list[str | None],
    expected_prefixes: list[str],
) -> None:
    """Distinguish single-container output/ trees from numerically sorted declobbered container directories."""
    roots = discover_container_roots(job_id, base_prefix, keys)
    assert [root.container_id for root in roots] == expected_ids
    assert [root.output_prefix for root in roots] == expected_prefixes


def test_parse_report_yaml_valid() -> None:
    """Parse a valid YAML report mapping."""
    assert parse_report_yaml(b"status: completed\n") == {"status": "completed"}


@pytest.mark.parametrize(
    "raw_yaml",
    [
        pytest.param(b"- just-a-list\n", id="yaml-list"),
        pytest.param(b"just-a-scalar\n", id="yaml-scalar"),
    ],
)
def test_parse_report_yaml_rejects_non_mapping(raw_yaml: bytes) -> None:
    """Raise TypeError when YAML report root is not a mapping."""
    with pytest.raises(TypeError, match="Expected YAML mapping"):
        parse_report_yaml(raw_yaml)


@pytest.mark.parametrize(
    ("log_bytes", "expected_error_count", "expected_warnings"),
    [
        pytest.param(b'{"levelname": "INFO", "message": "all good"}\n', 0, 0, id="clean-info"),
        pytest.param(
            b'{"levelname": "WARNING", "message": "soft warn"}\n{"levelname": "ERROR", "message": "boom"}\n',
            1,
            1,
            id="json-warning-and-error",
        ),
        pytest.param(
            b"plain CRITICAL failure\nplain WARNING notice\n",
            1,
            1,
            id="plain-critical-and-warning",
        ),
    ],
)
def test_scan_json_log_file(
    log_bytes: bytes,
    expected_error_count: int,
    expected_warnings: int,
) -> None:
    """Count warning lines and extract error/critical entries from JSON and plain logs."""
    errors, warnings = scan_json_log_file(log_bytes)
    assert len(errors) == expected_error_count
    assert warnings == expected_warnings


@pytest.mark.parametrize(
    ("container_log", "expected_count"),
    [
        pytest.param(b"Processing completed cleanly\n", 0, id="clean-output"),
        pytest.param(
            b"Warning: pipeline 'uniprot' exited with status 1; exiting 0 to preserve output.\n",
            1,
            id="entrypoint-nonzero-warning",
        ),
        pytest.param(b"Traceback (most recent call last):\nRuntimeError: boom\n", 1, id="python-traceback"),
    ],
)
def test_scan_cts_container_log(container_log: bytes, expected_count: int) -> None:
    """Detect entrypoint non-zero warnings and Python tracebacks in container stdout/stderr logs."""
    assert len(scan_cts_container_log(container_log)) == expected_count


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize(
    ("rel_path", "payload", "expected_source", "expected_match"),
    [
        pytest.param(
            "cts_job.json",
            json.dumps({"job": {"id": "bad", "state": "error", "error": "OOM"}}).encode("utf-8"),
            "cts_job.json",
            "Unexpected CTS state",
            id="cts-state-error",
        ),
        pytest.param(
            "cts_job.json",
            json.dumps({"exit_codes": [0, 1], "job": {"id": "bad", "state": "complete"}}).encode("utf-8"),
            "cts_job.json",
            "Non-zero container exit codes",
            id="nonzero-exit-code",
        ),
        pytest.param(
            "output/pipeline_metadata/report.txt",
            yaml.safe_dump({"status": "completed with errors", "load_errors": ["bad row"]}).encode("utf-8"),
            "report.txt",
            "completed with errors",
            id="report-completed-with-errors",
        ),
        pytest.param(
            "output/log_file.txt",
            b'{"levelname": "ERROR", "message": "db crash"}\n',
            "log_file.txt",
            "db crash",
            id="json-log-error",
        ),
        pytest.param(
            "cts_logs/container_0_stderr.log",
            b"Warning: pipeline 'uniprot' exited with status 2; exiting 0 to preserve output.\n",
            "cts_logs/container_0_stderr.log",
            "exited with status 2",
            id="entrypoint-stderr-warning",
        ),
    ],
)
def test_validate_collected_jobs_blocks_on_errors(
    rel_path: str,
    payload: bytes,
    expected_source: str,
    expected_match: str,
) -> None:
    """Reject any job with CTS failures, non-completed report.txt, or error log entries."""
    _seed_valid_job("job-bad")
    put_object_bytes(payload, f"s3://{LAKE_BUCKET}/{CTS_OUTPUT_PREFIX}/job-bad/{rel_path}")
    bucket, prefix, by_job = discover_job_objects(CTS_OUTPUT_URI)
    preflight, _ = validate_collected_jobs(bucket, prefix, by_job)

    assert preflight.passed is False
    issues = preflight.job_summaries[0].issues
    assert any(issue.source == expected_source and expected_match in issue.message for issue in issues)


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client", "catalog_env")
def test_run_reconcile_upload_aborts_on_preflight_error() -> None:
    """Raise ReconciliationPreflightError before creating any Polaris tables when validation fails."""
    _seed_valid_job("job-broken")
    put_object_bytes(
        yaml.safe_dump({"status": "error", "pipeline_err_msg": "failed step"}).encode("utf-8"),
        f"s3://{LAKE_BUCKET}/{CTS_OUTPUT_PREFIX}/job-broken/output/pipeline_metadata/report.txt",
    )

    request = ReconcileUploadRequest(
        cts_output_dir=CTS_OUTPUT_URI,
        namespace="broken_ns",
        catalog_config=PolarisCatalogConfig(catalog=CATALOG_NAME),
    )
    with pytest.raises(ReconciliationPreflightError, match="failed step"):
        run_reconcile_upload(request)

    with load_catalog(CATALOG_NAME) as catalog, pytest.raises(NoSuchTableError):
        catalog.load_table(("broken_ns", "entry"))


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client", "catalog_env")
def test_run_reconcile_upload_detects_parquet_schema_drift() -> None:
    """Abort reconciliation if two jobs produce incompatible Parquet schemas for the same table."""
    _seed_valid_job("job-1", rows_by_container={None: [{"id": 1, "label": "ok"}]})
    drifted_schema = pa.schema([pa.field("id", pa.string(), nullable=False)])
    _seed_valid_job(
        "job-2",
        rows_by_container={None: [{"id": "not-an-int"}]},
        schema=drifted_schema,
    )

    request = ReconcileUploadRequest(
        cts_output_dir=CTS_OUTPUT_URI,
        namespace="drift_ns",
        catalog_config=PolarisCatalogConfig(catalog=CATALOG_NAME),
    )
    with pytest.raises(ValueError, match="Parquet schema drift"):
        run_reconcile_upload(request)


def _seed_two_standard_jobs() -> set[str]:
    """Seed single-container and declobbered jobs in mocked S3 and return their object keys."""
    _seed_valid_job(
        "job-1",
        rows_by_container={None: [{"id": 1, "label": "a"}]},
        gzip_load_info=False,
        include_rejected=True,
        include_dlt_dirs=True,
    )
    _seed_valid_job(
        "job-2",
        rows_by_container={
            "0": [{"id": 2, "label": "b"}],
            "1": [{"id": 3, "label": "c"}],
        },
        gzip_load_info=True,
        include_rejected=False,
        include_dlt_dirs=False,
    )
    return {obj["Key"] for obj in list_objects(CTS_OUTPUT_URI)}


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client", "catalog_env")
def test_run_reconcile_upload_dry_run_skips_writes_and_reports_skipped_dirs() -> None:
    """Validate outputs and report skipped _dlt_* directories in dry-run without modifying Polaris or S3."""
    source_keys_before = _seed_two_standard_jobs()

    dry_report = run_reconcile_upload(
        ReconcileUploadRequest(
            cts_output_dir=CTS_OUTPUT_URI,
            namespace="bio_ns",
            catalog_config=PolarisCatalogConfig(catalog=CATALOG_NAME),
            dry_run=True,
        )
    )
    assert dry_report.dry_run is True
    assert dry_report.tables_registered == ()
    assert dry_report.load_info_registration is None
    assert dry_report.preflight.total_rejected_files == 1
    assert len(dry_report.skipped_dlt_dirs) == EXPECTED_SKIPPED_DLT_DIRS

    with load_catalog(CATALOG_NAME) as catalog, pytest.raises(NoSuchTableError):
        catalog.load_table(("bio_ns", "entry"))

    assert {obj["Key"] for obj in list_objects(CTS_OUTPUT_URI)} == source_keys_before


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client", "catalog_env")
@pytest.mark.parametrize(
    ("write_mode", "preseed_existing_row"),
    [
        pytest.param(WriteMode.APPEND, False, id="append-new-table"),
        pytest.param(WriteMode.OVERWRITE, True, id="overwrite-replaces-existing"),
    ],
)
def test_run_reconcile_upload_registers_data_and_load_info(
    write_mode: WriteMode,
    *,
    preseed_existing_row: bool,
) -> None:
    """Reconcile single and declobbered jobs, register data and _load_info, and leave source intact."""
    source_keys_before = _seed_two_standard_jobs()
    if preseed_existing_row:
        prepared = prepare_arrow_schema_for_iceberg(ENTRY_SCHEMA)
        with load_catalog(CATALOG_NAME) as catalog:
            catalog.create_namespace("bio_ns")
            existing_tbl = catalog.create_table(("bio_ns", "entry"), schema=prepared)
            existing_tbl.append(pa.Table.from_pylist([{"id": 999, "label": "stale"}], schema=prepared))

    report = run_reconcile_upload(
        ReconcileUploadRequest(
            cts_output_dir=CTS_OUTPUT_URI,
            namespace="bio_ns",
            write_mode=write_mode,
            catalog_config=PolarisCatalogConfig(catalog=CATALOG_NAME),
        )
    )
    assert report.dry_run is False
    assert len(report.tables_registered) == 1
    assert report.tables_registered[0].write_mode == write_mode
    assert report.tables_registered[0].files_registered == EXPECTED_ROW_COUNT_TWO_JOBS
    assert report.load_info_registration is not None

    with load_catalog(CATALOG_NAME) as catalog:
        entry_tbl = catalog.load_table(("bio_ns", "entry"))
        rows = sorted(entry_tbl.scan().to_arrow().to_pylist(), key=lambda row: row["id"])
        assert rows == [
            {"id": 1, "label": "a"},
            {"id": 2, "label": "b"},
            {"id": 3, "label": "c"},
        ]
        with pytest.raises(NoSuchTableError):
            catalog.load_table(("bio_ns", "_rejected"))

        info_tbl = catalog.load_table(("bio_ns", LOAD_INFO_TABLE_NAME))
        info_rows = sorted(
            info_tbl.scan().to_arrow().to_pylist(),
            key=lambda row: (row["cts_job_id"], row["container_id"] or ""),
        )
        assert [(row["cts_job_id"], row["container_id"]) for row in info_rows] == [
            ("job-1", None),
            ("job-2", "0"),
            ("job-2", "1"),
        ]
        assert info_rows[0]["rejected_file_count"] == 1
        assert info_rows[0]["raw_dlt_load_info_json"] is not None

    assert {obj["Key"] for obj in list_objects(CTS_OUTPUT_URI)} == source_keys_before


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_copy_parquet_to_s3a_polaris_location_preserves_crc64nvme() -> None:
    """Copy Parquet to an enforced s3a:// Polaris table data directory preserving CRC64NVME."""
    src_uri = f"s3://{LAKE_BUCKET}/{CTS_OUTPUT_PREFIX}/job-9/output/ds/entry/part_0.parquet"
    payload = _parquet_bytes([{"id": 9, "label": "nine"}])
    put_object_bytes(payload, src_uri)
    src_crc = get_object_crc64nvme(src_uri)

    item = DiscoveredParquetFile(
        job_id="job-9",
        container_id="0",
        dataset_name="ds",
        table_name="entry",
        s3_uri=src_uri,
        size_bytes=len(payload),
    )
    table_location = f"s3a://{LAKE_BUCKET}/tenant-sql-warehouse/refdata/iceberg/ds/entry"
    dest_uri = _copy_parquet_to_table_location(item, table_location)

    assert dest_uri == f"{table_location}/data/job-9_c0_part_0.parquet"
    assert get_object_crc64nvme(dest_uri) == src_crc


@pytest.mark.parametrize(
    "factory",
    [
        pytest.param(
            lambda: JobValidationSummary(
                job_id="job-1",
                container_ids=(None,),
                warning_count=-1,
                rejected_file_count=0,
                issues=(),
            ),
            id="job-summary-negative-warnings",
        ),
        pytest.param(
            lambda: JobValidationSummary(
                job_id="job-1",
                container_ids=(None,),
                warning_count=0,
                rejected_file_count=-1,
                issues=(),
            ),
            id="job-summary-negative-rejected",
        ),
        pytest.param(
            lambda: PreflightReport(
                jobs_checked=-1,
                passed=True,
                total_warnings=0,
                total_rejected_files=0,
                job_summaries=(),
            ),
            id="preflight-negative-jobs-checked",
        ),
        pytest.param(
            lambda: PreflightReport(
                jobs_checked=1,
                passed=True,
                total_warnings=-1,
                total_rejected_files=0,
                job_summaries=(),
            ),
            id="preflight-negative-warnings",
        ),
        pytest.param(
            lambda: PreflightReport(
                jobs_checked=1,
                passed=True,
                total_warnings=0,
                total_rejected_files=-1,
                job_summaries=(),
            ),
            id="preflight-negative-rejected",
        ),
        pytest.param(
            lambda: DiscoveredParquetFile(
                job_id="job-1",
                container_id=None,
                dataset_name="ds",
                table_name="tbl",
                s3_uri="s3://bucket/key.parquet",
                size_bytes=-1,
            ),
            id="discovered-parquet-negative-size",
        ),
    ],
)
def test_reconcile_models_reject_negative_counts(factory: Callable[[], object]) -> None:
    """Reject negative counts and file sizes on reconciliation validation and inventory models."""
    with pytest.raises(ValidationError, match="greater than or equal to 0"):
        factory()


def test_resolve_target_schemas_loads_single_schema_without_ingest_type(tmp_path: Path) -> None:
    """Load an explicit single PyArrow schema file/attribute even when ingest_type is omitted."""
    schema_file = tmp_path / "custom_schema.py"
    schema_file.write_text(
        "import pyarrow as pa\n"
        "SCHEMA = pa.schema([pa.field('id', pa.int64(), metadata={'comment': 'Row ID'})], "
        "metadata={'comment': 'Custom table'})\n",
        encoding="utf-8",
    )
    parquet_fallback = {"entry": pa.schema([pa.field("id", pa.int64())])}
    resolved = resolve_target_schemas(
        ["entry"],
        parquet_fallback,
        schema_source=f"{schema_file}:SCHEMA",
        ingest_type=None,
    )
    assert resolved["entry"].metadata == {b"comment": b"Custom table"}
    assert resolved["entry"].field("id").metadata == {b"comment": b"Row ID"}
