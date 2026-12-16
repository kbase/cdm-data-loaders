"""Validate collected CTS outputs, copy Parquet data to Polaris table locations, and register metadata."""

import gzip
import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from logging import Logger, getLogger
from pathlib import Path
from typing import Annotated, Any, Final

import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from pydantic import BaseModel, ConfigDict, Field, NonNegativeInt
from pyiceberg.catalog import Catalog

from cdm_data_loaders.core.cts.profiles import IngestType, get_ingest_profile
from cdm_data_loaders.core.fields import PIPELINE_DIR_NAME, REJECTED_TABLE_NAME, REPORT_FILE_NAME
from cdm_data_loaders.core.path_fields import check_local_path
from cdm_data_loaders.core.reporting import LOAD_INFO_TABLE_NAME
from cdm_data_loaders.core.schema_loading import load_pyarrow_schema, load_pyarrow_schemas
from cdm_data_loaders.io.cts.models import CtsJobState
from cdm_data_loaders.io.s3.object_utils import (
    S3RangeReader,
    copy_and_verify_object,
    get_object_bytes,
    list_objects,
    put_object_bytes,
)
from cdm_data_loaders.utils.iceberg.catalog import PolarisCatalogConfig, connect_polaris_catalog
from cdm_data_loaders.utils.iceberg.ingest import (
    CompiledLoadInfoRecord,
    TableRegistrationResult,
    WriteMode,
    ensure_iceberg_table,
    register_parquet_files,
    resolve_data_file_uri,
    write_and_register_load_info,
)
from cdm_data_loaders.utils.iceberg.schema_sync import prepare_arrow_schema_for_iceberg
from cdm_data_loaders.utils.pydantic_utils import S3UriStr, StrippedNonEmptyStr
from cdm_data_loaders.utils.urls import is_s3_uri, s3_prefix_listing_uri

logger: Logger = getLogger(__name__)

CTS_JOB_JSON_NAME: Final[str] = "cts_job.json"
CTS_LOGS_DIR_NAME: Final[str] = "cts_logs"
OUTPUT_DIR_NAME: Final[str] = "output"
LOG_FILE_NAME: Final[str] = "log_file.txt"
BLOCKING_LOG_LEVELS: Final[frozenset[str]] = frozenset({"ERROR", "CRITICAL", "FATAL"})
ENTRYPOINT_WARNING_PREFIX: Final[str] = "Warning: pipeline "
ENTRYPOINT_EXIT_MARKER: Final[str] = "exited with status"
DLT_SYSTEM_DIRS_TBD: Final[frozenset[str]] = frozenset({"_dlt_loads", "_dlt_version", "_dlt_pipeline_state", "init"})
EXCLUDED_TABLE_DIRS: Final[frozenset[str]] = frozenset({REJECTED_TABLE_NAME, LOAD_INFO_TABLE_NAME})
NON_TABLE_OUTPUT_DIRS: Final[frozenset[str]] = frozenset({PIPELINE_DIR_NAME, "derived"})
MIN_DATASET_TABLE_PATH_PARTS: Final[int] = 3


class ContainerOutputRoot(BaseModel):
    """Resolved output prefix for either a single-container job or one declobbered container."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    job_id: str
    container_id: str | None
    output_prefix: str


class JobValidationIssue(BaseModel):
    """Single blocking validation issue discovered during pre-flight inspection."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    job_id: str
    container_id: str | None = None
    source: str
    message: str


class JobValidationSummary(BaseModel):
    """Validation outcome for one CTS job directory."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    job_id: str
    container_ids: tuple[str | None, ...]
    warning_count: NonNegativeInt
    rejected_file_count: NonNegativeInt
    issues: tuple[JobValidationIssue, ...]


class PreflightReport(BaseModel):
    """Aggregated pre-flight validation result across all collected jobs."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    jobs_checked: NonNegativeInt
    passed: bool
    total_warnings: NonNegativeInt
    total_rejected_files: NonNegativeInt
    job_summaries: tuple[JobValidationSummary, ...]


class DiscoveredParquetFile(BaseModel):
    """Data Parquet file discovered under a validated container output root."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    job_id: str
    container_id: str | None
    dataset_name: str
    table_name: str
    s3_uri: str
    size_bytes: NonNegativeInt


class ReconcileUploadFieldsMixin(BaseModel):
    """Shared reconciliation fields reused across :class:`ReconcileUploadRequest` and CLI settings."""

    model_config = ConfigDict(frozen=True)

    cts_output_dir: Annotated[
        S3UriStr,
        Field(description="S3 URI to the cts_output directory containing per-job subdirectories"),
    ]
    namespace: Annotated[
        StrippedNonEmptyStr,
        Field(description="Target Polaris namespace/dataset for registering data tables and _load_info"),
    ]
    write_mode: Annotated[
        WriteMode,
        Field(
            default=WriteMode.APPEND,
            description="Polaris registration mode: 'append' (add files) or 'overwrite' (atomic replace)",
        ),
    ]
    ingest_type: Annotated[
        IngestType | None,
        Field(
            default=None,
            description="Optional ingest profile name used to resolve bundled PyArrow schema definitions",
        ),
    ]
    schema_source: Annotated[
        StrippedNonEmptyStr | None,
        Field(
            default=None,
            description="Explicit PyArrow schema source ('module:ATTR', 'path.py:ATTR', or 'schema.json')",
        ),
    ]
    dataset_name: Annotated[
        StrippedNonEmptyStr | None,
        Field(
            default=None,
            description="Optional S3 dataset subdirectory filter when different from --namespace",
        ),
    ]


class ReconcileUploadRequest(ReconcileUploadFieldsMixin):
    """Validated parameters for executing :func:`run_reconcile_upload`."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    catalog_config: PolarisCatalogConfig
    dry_run: bool = False


class ReconciliationReport(BaseModel):
    """Structured result emitted by :func:`run_reconcile_upload`."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    cts_output_dir: str
    namespace: tuple[str, ...]
    write_mode: WriteMode
    dry_run: bool
    preflight: PreflightReport
    tables_registered: tuple[TableRegistrationResult, ...]
    load_info_registration: TableRegistrationResult | None = None
    skipped_dlt_dirs: tuple[str, ...] = ()
    rejected_files_by_job: dict[str, NonNegativeInt]


@dataclass(frozen=True, slots=True)
class _ValidatedJobData:
    """Internal validated state for one CTS job directory."""

    job_id: str
    cts_job_payload: dict[str, Any]
    container_roots: tuple[ContainerOutputRoot, ...]
    reports_by_container: dict[str | None, dict[str, Any]]
    rejected_file_count: int


class ReconciliationPreflightError(RuntimeError):
    """Raised when pre-flight validation detects blocking errors in CTS job outputs."""

    def __init__(self, preflight: PreflightReport) -> None:
        """Initialize the error with the structured pre-flight report.

        :param PreflightReport preflight: pre-flight validation report containing failure details
        """
        issue_lines = [
            f"{issue.job_id}[{issue.source}]: {issue.message}"
            for summary in preflight.job_summaries
            for issue in summary.issues
        ]
        msg = "Pre-flight validation failed:\n" + "\n".join(issue_lines)
        super().__init__(msg)
        self.preflight = preflight


def discover_job_objects(cts_output_dir: str) -> tuple[str, str, dict[str, list[dict[str, Any]]]]:
    """List objects under ``cts_output_dir`` and group them by immediate ``<job_id>/`` directory.

    :param str cts_output_dir: S3 URI pointing to the ``cts_output`` directory
    :return tuple[str, str, dict[str, list[dict[str, Any]]]]: ``(bucket, base_prefix, objects_by_job_id)``
    :raises FileNotFoundError: if no job subdirectories exist under ``cts_output_dir``
    """
    bucket, base_prefix, listing_uri = s3_prefix_listing_uri(cts_output_dir)
    objects = list_objects(listing_uri, allow_bucket_only=True)

    by_job: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for obj in objects:
        key = str(obj["Key"])
        rel = key[len(base_prefix) :].lstrip("/") if base_prefix else key
        if "/" not in rel:
            continue
        job_id = rel.split("/", 1)[0]
        if job_id:
            by_job[job_id].append(obj)

    if not by_job:
        msg = f"No job directories found under {cts_output_dir}"
        raise FileNotFoundError(msg)
    return bucket, base_prefix, dict(sorted(by_job.items()))


def discover_container_roots(
    job_id: str,
    output_prefix: str,
    keys: Sequence[str],
) -> list[ContainerOutputRoot]:
    """Detect single-container vs declobbered multi-container roots under ``output_prefix``.

    :param str job_id: CTS job identifier
    :param str output_prefix: S3 key prefix ending in ``<job_id>/output/``
    :param Sequence[str] keys: all object keys under the job directory
    :return list[ContainerOutputRoot]: sorted container output roots
    """
    rel_keys = [key[len(output_prefix) :] for key in keys if key.startswith(output_prefix)]
    top_files = [rel for rel in rel_keys if "/" not in rel and rel]
    top_dirs = {rel.split("/", 1)[0] for rel in rel_keys if "/" in rel}

    if top_dirs and not top_files and all(name.isdigit() for name in top_dirs):
        return [
            ContainerOutputRoot(
                job_id=job_id,
                container_id=name,
                output_prefix=f"{output_prefix}{name}/",
            )
            for name in sorted(top_dirs, key=int)
        ]

    return [ContainerOutputRoot(job_id=job_id, container_id=None, output_prefix=output_prefix)]


def parse_report_yaml(raw_bytes: bytes) -> dict[str, Any]:
    """Parse YAML bytes from a pipeline ``report.txt`` file into a mapping.

    :param bytes raw_bytes: raw UTF-8 YAML bytes
    :return dict[str, Any]: parsed report dictionary
    :raises ValueError: if the parsed document is not a mapping
    """
    parsed = yaml.safe_load(raw_bytes.decode("utf-8"))
    if not isinstance(parsed, dict):
        msg = f"Expected YAML mapping in {REPORT_FILE_NAME}, got {type(parsed).__name__}"
        raise TypeError(msg)
    return parsed


def scan_json_log_file(raw_bytes: bytes) -> tuple[list[str], int]:
    """Scan ``log_file.txt`` lines for blocking errors and warning counts.

    :param bytes raw_bytes: raw UTF-8 bytes of ``log_file.txt``
    :return tuple[list[str], int]: tuple of ``(blocking_error_messages, warning_count)``
    """
    errors: list[str] = []
    warnings = 0
    for line_no, raw_line in enumerate(raw_bytes.decode("utf-8", errors="replace").splitlines(), start=1):
        line = raw_line.strip()
        if not line:
            continue
        try:
            entry = json.loads(line)
        except json.JSONDecodeError:
            upper = line.upper()
            if any(level in upper for level in BLOCKING_LOG_LEVELS):
                errors.append(f"line {line_no}: {line}")
            elif "WARNING" in upper:
                warnings += 1
            continue

        if not isinstance(entry, dict):
            continue
        level = str(entry.get("levelname") or entry.get("level") or "").upper()
        if level in BLOCKING_LOG_LEVELS:
            msg = entry.get("message") or entry.get("msg") or line
            errors.append(f"line {line_no} ({level}): {msg}")
        elif level == "WARNING":
            warnings += 1
    return errors, warnings


def scan_cts_container_log(raw_bytes: bytes) -> list[str]:
    """Scan CTS container ``stdout`` or ``stderr`` logs for fatal runtime indicators.

    :param bytes raw_bytes: raw UTF-8 log bytes
    :return list[str]: detected error messages
    """
    errors: list[str] = []
    for line_no, raw_line in enumerate(raw_bytes.decode("utf-8", errors="replace").splitlines(), start=1):
        stripped = raw_line.strip()
        if stripped.startswith(ENTRYPOINT_WARNING_PREFIX) and ENTRYPOINT_EXIT_MARKER in stripped:
            errors.append(f"line {line_no}: {stripped}")
        elif stripped.startswith("Traceback (most recent call last):"):
            errors.append(f"line {line_no}: uncaught Python traceback detected")
    return errors


def _unwrap_cts_job_payload(payload: Mapping[str, Any]) -> Mapping[str, Any]:
    """Return the nested ``job`` dictionary from ``cts_job.json`` when present, else ``payload``."""
    nested = payload.get("job")
    return nested if isinstance(nested, Mapping) else payload


def _validate_cts_job_json(
    bucket: str,
    job_id: str,
    job_prefix: str,
    key_set: set[str],
    issues: list[JobValidationIssue],
) -> dict[str, Any] | None:
    """Read and validate ``cts_job.json`` for ``job_id``."""
    job_json_key = f"{job_prefix}{CTS_JOB_JSON_NAME}"
    if job_json_key not in key_set:
        issues.append(JobValidationIssue(job_id=job_id, source=CTS_JOB_JSON_NAME, message="Missing cts_job.json"))
        return None

    try:
        payload = json.loads(get_object_bytes(f"s3://{bucket}/{job_json_key}").decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        issues.append(
            JobValidationIssue(job_id=job_id, source=CTS_JOB_JSON_NAME, message=f"Invalid cts_job.json: {exc}")
        )
        return None

    if not isinstance(payload, dict):
        issues.append(
            JobValidationIssue(job_id=job_id, source=CTS_JOB_JSON_NAME, message="cts_job.json is not an object")
        )
        return None

    raw_job = _unwrap_cts_job_payload(payload)
    state = raw_job.get("state")
    if state != CtsJobState.COMPLETE:
        issues.append(
            JobValidationIssue(job_id=job_id, source=CTS_JOB_JSON_NAME, message=f"Unexpected CTS state {state!r}")
        )
    if raw_job.get("error"):
        issues.append(
            JobValidationIssue(job_id=job_id, source=CTS_JOB_JSON_NAME, message=f"CTS job error: {raw_job['error']}")
        )
    exit_codes = payload.get("exit_codes")
    if isinstance(exit_codes, list):
        bad_codes = [(idx, code) for idx, code in enumerate(exit_codes) if code != 0]
        if bad_codes:
            issues.append(
                JobValidationIssue(
                    job_id=job_id,
                    source=CTS_JOB_JSON_NAME,
                    message=f"Non-zero container exit codes: {bad_codes}",
                )
            )
    return payload


def _validate_container_root(
    bucket: str,
    root: ContainerOutputRoot,
    key_set: set[str],
    issues: list[JobValidationIssue],
) -> tuple[dict[str, Any] | None, int]:
    """Validate ``report.txt`` and ``log_file.txt`` under a single container output root."""
    report_candidates = (
        f"{root.output_prefix}{REPORT_FILE_NAME}",
        f"{root.output_prefix}{PIPELINE_DIR_NAME}/{REPORT_FILE_NAME}",
    )
    report_key = next((cand for cand in report_candidates if cand in key_set), None)
    parsed_report: dict[str, Any] | None = None
    if report_key is None:
        issues.append(
            JobValidationIssue(
                job_id=root.job_id,
                container_id=root.container_id,
                source=REPORT_FILE_NAME,
                message="Missing report.txt",
            )
        )
    else:
        try:
            parsed_report = parse_report_yaml(get_object_bytes(f"s3://{bucket}/{report_key}"))
        except (TypeError, ValueError, yaml.YAMLError, UnicodeDecodeError) as exc:
            issues.append(
                JobValidationIssue(
                    job_id=root.job_id,
                    container_id=root.container_id,
                    source=REPORT_FILE_NAME,
                    message=f"Failed to parse report.txt: {exc}",
                )
            )
        else:
            _check_report_fields(root, parsed_report, issues)

    warning_count = 0
    log_key = f"{root.output_prefix}{LOG_FILE_NAME}"
    if log_key in key_set:
        log_errors, warning_count = scan_json_log_file(get_object_bytes(f"s3://{bucket}/{log_key}"))
        issues.extend(
            JobValidationIssue(
                job_id=root.job_id,
                container_id=root.container_id,
                source=LOG_FILE_NAME,
                message=err,
            )
            for err in log_errors
        )
    return parsed_report, warning_count


def _check_report_fields(
    root: ContainerOutputRoot,
    report_data: Mapping[str, Any],
    issues: list[JobValidationIssue],
) -> None:
    """Validate status and error fields inside a parsed ``report.txt`` mapping."""
    status = report_data.get("status")
    if status != "completed":
        issues.append(
            JobValidationIssue(
                job_id=root.job_id,
                container_id=root.container_id,
                source=REPORT_FILE_NAME,
                message=f"Report status is {status!r}, expected 'completed'",
            )
        )
    for err_field in ("pipeline_err_msg", "load_errors", "pipeline_load_info_errs"):
        val = report_data.get(err_field)
        if val:
            issues.append(
                JobValidationIssue(
                    job_id=root.job_id,
                    container_id=root.container_id,
                    source=REPORT_FILE_NAME,
                    message=f"{err_field}: {val!r}",
                )
            )


def _validate_single_job(
    bucket: str,
    job_id: str,
    job_prefix: str,
    job_objects: Sequence[dict[str, Any]],
) -> tuple[JobValidationSummary, _ValidatedJobData | None]:
    """Run all pre-flight checks on one collected job directory."""
    keys = [str(obj["Key"]) for obj in job_objects]
    key_set = set(keys)
    issues: list[JobValidationIssue] = []

    cts_payload = _validate_cts_job_json(bucket, job_id, job_prefix, key_set, issues)
    output_prefix = f"{job_prefix}{OUTPUT_DIR_NAME}/"
    output_keys = [key for key in keys if key.startswith(output_prefix)]
    if not output_keys:
        issues.append(
            JobValidationIssue(job_id=job_id, source=OUTPUT_DIR_NAME, message="No output files found under output/")
        )
        roots: list[ContainerOutputRoot] = []
    else:
        roots = discover_container_roots(job_id, output_prefix, output_keys)

    reports_by_container: dict[str | None, dict[str, Any]] = {}
    warning_count = 0
    for root in roots:
        parsed_report, root_warnings = _validate_container_root(bucket, root, key_set, issues)
        warning_count += root_warnings
        if parsed_report is not None:
            reports_by_container[root.container_id] = parsed_report

    logs_prefix = f"{job_prefix}{CTS_LOGS_DIR_NAME}/"
    for key in sorted(key for key in keys if key.startswith(logs_prefix)):
        issues.extend(
            JobValidationIssue(job_id=job_id, source=key[len(job_prefix) :], message=err)
            for err in scan_cts_container_log(get_object_bytes(f"s3://{bucket}/{key}"))
        )

    rejected_count = sum(
        1 for key in output_keys if f"/{REJECTED_TABLE_NAME}/" in key and key.lower().endswith(".parquet")
    )
    summary = JobValidationSummary(
        job_id=job_id,
        container_ids=tuple(root.container_id for root in roots),
        warning_count=warning_count,
        rejected_file_count=rejected_count,
        issues=tuple(issues),
    )
    if issues or cts_payload is None:
        return summary, None
    validated = _ValidatedJobData(
        job_id=job_id,
        cts_job_payload=cts_payload,
        container_roots=tuple(roots),
        reports_by_container=reports_by_container,
        rejected_file_count=rejected_count,
    )
    return summary, validated


def validate_collected_jobs(
    bucket: str,
    base_prefix: str,
    jobs_objects: Mapping[str, Sequence[dict[str, Any]]],
) -> tuple[PreflightReport, dict[str, _ValidatedJobData]]:
    """Validate all collected CTS job directories and return pre-flight summary plus parsed data.

    :param str bucket: S3 bucket containing ``cts_output``
    :param str base_prefix: normalized key prefix for ``cts_output/``
    :param Mapping[str, Sequence[dict[str, Any]]] jobs_objects: objects grouped by ``job_id``
    :return tuple[PreflightReport, dict[str, _ValidatedJobData]]: ``(preflight_report, validated_jobs)``
    """
    summaries: list[JobValidationSummary] = []
    validated_jobs: dict[str, _ValidatedJobData] = {}
    for job_id, objs in sorted(jobs_objects.items()):
        summary, validated = _validate_single_job(bucket, job_id, f"{base_prefix}{job_id}/", objs)
        summaries.append(summary)
        if validated is not None:
            validated_jobs[job_id] = validated

    passed = all(not summary.issues for summary in summaries)
    preflight = PreflightReport(
        jobs_checked=len(summaries),
        passed=passed,
        total_warnings=sum(summary.warning_count for summary in summaries),
        total_rejected_files=sum(summary.rejected_file_count for summary in summaries),
        job_summaries=tuple(summaries),
    )
    return preflight, validated_jobs


def _classify_container_objects(
    bucket: str,
    root: ContainerOutputRoot,
    objs: Sequence[dict[str, Any]],
    *,
    dataset_filter: str | None,
) -> tuple[list[DiscoveredParquetFile], list[str]]:
    """Extract data Parquet files and skipped ``_dlt_*`` directories from one container root."""
    data_files: list[DiscoveredParquetFile] = []
    skipped_dlt: set[str] = set()
    for obj in objs:
        key = str(obj["Key"])
        if not key.startswith(root.output_prefix):
            continue
        rel = key[len(root.output_prefix) :]
        parts = rel.split("/")
        if len(parts) < MIN_DATASET_TABLE_PATH_PARTS:
            continue
        dataset_name, table_name = parts[0], parts[1]
        if dataset_name in NON_TABLE_OUTPUT_DIRS:
            continue
        if dataset_filter is not None and dataset_name != dataset_filter:
            continue
        if table_name in DLT_SYSTEM_DIRS_TBD:
            skipped_dlt.add(f"s3://{bucket}/{root.output_prefix}{dataset_name}/{table_name}/")
            continue
        if table_name in EXCLUDED_TABLE_DIRS:
            continue
        if key.lower().endswith(".parquet"):
            data_files.append(
                DiscoveredParquetFile(
                    job_id=root.job_id,
                    container_id=root.container_id,
                    dataset_name=dataset_name,
                    table_name=table_name,
                    s3_uri=f"s3://{bucket}/{key}",
                    size_bytes=int(obj.get("Size", 0)),
                )
            )
    return data_files, sorted(skipped_dlt)


def collect_parquet_inventory(
    bucket: str,
    validated_jobs: Mapping[str, _ValidatedJobData],
    jobs_objects: Mapping[str, Sequence[dict[str, Any]]],
    *,
    dataset_name: str | None = None,
) -> tuple[dict[str, list[DiscoveredParquetFile]], tuple[str, ...]]:
    """Group data Parquet files by table name and record deferred ``_dlt_*`` directories.

    :param str bucket: S3 bucket name
    :param Mapping[str, _ValidatedJobData] validated_jobs: pre-flight validated jobs
    :param Mapping[str, Sequence[dict[str, Any]]] jobs_objects: objects grouped by ``job_id``
    :param str | None dataset_name: optional S3 dataset directory filter
    :return tuple[dict[str, list[DiscoveredParquetFile]], tuple[str, ...]]: ``(files_by_table, skipped_dlt_dirs)``
    :raises ValueError: if no data Parquet files are discovered
    """
    files_by_table: dict[str, list[DiscoveredParquetFile]] = defaultdict(list)
    skipped_dlt_dirs: set[str] = set()

    for job_id, job_data in sorted(validated_jobs.items()):
        objs = jobs_objects[job_id]
        for root in job_data.container_roots:
            found, skipped = _classify_container_objects(bucket, root, objs, dataset_filter=dataset_name)
            for item in found:
                files_by_table[item.table_name].append(item)
            skipped_dlt_dirs.update(skipped)

    if not files_by_table:
        msg = "No data Parquet files discovered under validated CTS outputs"
        raise ValueError(msg)
    return dict(sorted(files_by_table.items())), tuple(sorted(skipped_dlt_dirs))


def verify_table_parquet_schemas(
    files_by_table: Mapping[str, Sequence[DiscoveredParquetFile]],
) -> dict[str, pa.Schema]:
    """Read Parquet footers via S3 range requests and verify schema consistency per table.

    :param Mapping[str, Sequence[DiscoveredParquetFile]] files_by_table: Parquet files grouped by table name
    :return dict[str, pa.Schema]: representative raw PyArrow schema per table
    :raises ValueError: if two files for the same table have incompatible schemas
    """
    representative: dict[str, pa.Schema] = {}
    for table_name, items in files_by_table.items():
        canonical_ref: pa.Schema | None = None
        for item in items:
            with S3RangeReader(item.s3_uri, object_size=item.size_bytes or None) as reader:
                file_schema = pq.read_schema(reader)
            normalized = prepare_arrow_schema_for_iceberg(file_schema, normalize_root_names=True)
            if canonical_ref is None:
                canonical_ref = normalized
                representative[table_name] = file_schema
            elif not normalized.equals(canonical_ref, check_metadata=False):
                msg = (
                    f"Parquet schema drift detected for table {table_name!r} on {item.s3_uri}: "
                    f"expected {canonical_ref}, got {normalized}"
                )
                raise ValueError(msg)
    return representative


def resolve_target_schemas(
    table_names: Sequence[str],
    parquet_schemas: Mapping[str, pa.Schema],
    *,
    schema_source: str | None = None,
    ingest_type: str | None = None,
) -> dict[str, pa.Schema]:
    """Resolve PyArrow schemas from ``schema_source`` or ``ingest_type``, falling back to Parquet footers.

    :param Sequence[str] table_names: target table names to resolve schemas for
    :param Mapping[str, pa.Schema] parquet_schemas: footer schemas discovered from Parquet files
    :param str | None schema_source: explicit schema source overriding profile default
    :param str | None ingest_type: optional profile name in ``INGEST_PROFILES``
    :return dict[str, pa.Schema]: mapping from table name to PyArrow schema
    """
    profile = get_ingest_profile(ingest_type) if ingest_type is not None else None
    resolved_source = schema_source or (profile.schema_source if profile is not None else None)
    loaded: dict[str, pa.Schema] = {}

    if resolved_source is not None:
        if len(table_names) == 1:
            try:
                loaded[table_names[0]] = load_pyarrow_schema(resolved_source)
            except (ValueError, TypeError):
                loaded = load_pyarrow_schemas(resolved_source)
        else:
            loaded = load_pyarrow_schemas(resolved_source)

    return {table_name: loaded.get(table_name, parquet_schemas[table_name]) for table_name in table_names}


def _write_bytes_to_target_uri(payload: bytes, dest_uri: str) -> None:
    """Write ``payload`` bytes to an S3 URI or local ``file://`` / filesystem path."""
    if is_s3_uri(dest_uri):
        put_object_bytes(payload, dest_uri)
        return
    local_path = Path(str(check_local_path(dest_uri)))
    local_path.parent.mkdir(parents=True, exist_ok=True)
    local_path.write_bytes(payload)


def _copy_parquet_to_table_location(item: DiscoveredParquetFile, table_location: str) -> str:
    """Copy one Parquet file to ``<table_location>/data/`` without modifying the source."""
    source_name = item.s3_uri.rsplit("/", 1)[-1]
    prefix = f"{item.job_id}_c{item.container_id}" if item.container_id is not None else item.job_id
    dest_uri = resolve_data_file_uri(table_location, f"{prefix}_{source_name}")

    if is_s3_uri(dest_uri):
        copy_and_verify_object(item.s3_uri, dest_uri)
    else:
        _write_bytes_to_target_uri(get_object_bytes(item.s3_uri), dest_uri)
    return dest_uri


def _read_jsonl_rows(s3_uri: str) -> list[str]:
    """Read raw JSONL (or gzipped JSONL) lines from ``s3_uri``."""
    raw = get_object_bytes(s3_uri)
    if s3_uri.lower().endswith(".gz"):
        raw = gzip.decompress(raw)
    return [line.strip() for line in raw.decode("utf-8").splitlines() if line.strip()]


@dataclass(frozen=True, slots=True)
class _RegistrationLoadContext:
    """Shared Polaris registration summary attached to compiled ``_load_info`` rows."""

    tables_loaded: tuple[str, ...]
    snapshot_ids_json: str
    parquet_count: int
    write_mode: WriteMode


def _build_load_info_record(
    job_data: _ValidatedJobData,
    container_id: str | None,
    raw_row: str | None,
    reg_ctx: _RegistrationLoadContext,
) -> CompiledLoadInfoRecord:
    """Construct one :class:`CompiledLoadInfoRecord` from CTS job, report, and registration state."""
    raw_job = _unwrap_cts_job_payload(job_data.cts_job_payload)
    image = raw_job.get("image") if isinstance(raw_job.get("image"), dict) else {}
    job_input = raw_job.get("job_input") if isinstance(raw_job.get("job_input"), dict) else {}
    report = job_data.reports_by_container.get(container_id, {})

    started = report.get("started")
    finished = report.get("finished")
    return CompiledLoadInfoRecord(
        reconciled_at=datetime.now(UTC),
        cts_job_id=job_data.job_id,
        container_id=container_id,
        pipeline_name=report.get("pipeline"),
        dataset_name=report.get("dataset"),
        report_status=report.get("status"),
        report_started_at=str(started) if started is not None else None,
        report_finished_at=str(finished) if finished is not None else None,
        load_ids=tuple(str(item) for item in (report.get("load_ids") or ())),
        ingested_files=tuple(str(item) for item in (report.get("ingested_files") or ())),
        cts_cluster=job_input.get("cluster"),
        cts_image_name=image.get("name"),
        cts_image_digest=image.get("digest"),
        cts_cpu_hours=raw_job.get("cpu_hours"),
        cts_max_memory_bytes=raw_job.get("max_memory"),
        cts_input_file_count=raw_job.get("input_file_count"),
        cts_output_file_count=raw_job.get("output_file_count"),
        write_mode=reg_ctx.write_mode,
        tables_loaded=reg_ctx.tables_loaded,
        parquet_files_registered=reg_ctx.parquet_count,
        snapshot_ids_json=reg_ctx.snapshot_ids_json,
        rejected_file_count=job_data.rejected_file_count,
        raw_dlt_load_info_json=raw_row,
    )


def _compile_load_info_records(
    bucket: str,
    validated_jobs: Mapping[str, _ValidatedJobData],
    jobs_objects: Mapping[str, Sequence[dict[str, Any]]],
    tables_registered: Sequence[TableRegistrationResult],
    write_mode: WriteMode,
) -> list[CompiledLoadInfoRecord]:
    """Merge per-job ``_load_info/*.jsonl*`` records with CTS job and Polaris snapshot metadata."""
    reg_ctx = _RegistrationLoadContext(
        tables_loaded=tuple(res.table_identifier[-1] for res in tables_registered),
        snapshot_ids_json=json.dumps({res.table_identifier[-1]: res.snapshot_id for res in tables_registered}),
        parquet_count=sum(res.files_registered for res in tables_registered),
        write_mode=write_mode,
    )
    records: list[CompiledLoadInfoRecord] = []

    for job_id, job_data in sorted(validated_jobs.items()):
        keys = [str(obj["Key"]) for obj in jobs_objects[job_id]]
        for root in job_data.container_roots:
            load_info_keys = sorted(
                key
                for key in keys
                if key.startswith(root.output_prefix)
                and f"/{LOAD_INFO_TABLE_NAME}/" in key
                and key.lower().endswith((".jsonl", ".jsonl.gz"))
            )
            raw_rows: list[str] = []
            for key in load_info_keys:
                raw_rows.extend(_read_jsonl_rows(f"s3://{bucket}/{key}"))
            if not raw_rows:
                records.append(_build_load_info_record(job_data, root.container_id, None, reg_ctx))
            else:
                records.extend(
                    _build_load_info_record(job_data, root.container_id, raw_row, reg_ctx) for raw_row in raw_rows
                )
    return records


def run_reconcile_upload(request: ReconcileUploadRequest) -> ReconciliationReport:
    """Validate collected CTS outputs, copy Parquet files to Polaris locations, and register tables.

    :param ReconcileUploadRequest request: validated reconciliation and catalog configuration
    :return ReconciliationReport: structured reconciliation summary
    :raises ReconciliationPreflightError: if any job fails pre-flight validation
    """
    bucket, base_prefix, jobs_objects = discover_job_objects(request.cts_output_dir)
    preflight, validated_jobs = validate_collected_jobs(bucket, base_prefix, jobs_objects)
    rejected_by_job = {summary.job_id: summary.rejected_file_count for summary in preflight.job_summaries}
    if not preflight.passed:
        raise ReconciliationPreflightError(preflight)

    files_by_table, skipped_dlt_dirs = collect_parquet_inventory(
        bucket,
        validated_jobs,
        jobs_objects,
        dataset_name=request.dataset_name,
    )
    parquet_schemas = verify_table_parquet_schemas(files_by_table)
    target_schemas = resolve_target_schemas(
        list(files_by_table),
        parquet_schemas,
        schema_source=request.schema_source,
        ingest_type=request.ingest_type,
    )
    ns_tuple = Catalog.identifier_to_tuple(request.namespace)

    if request.dry_run:
        return ReconciliationReport(
            cts_output_dir=request.cts_output_dir,
            namespace=ns_tuple,
            write_mode=request.write_mode,
            dry_run=True,
            preflight=preflight,
            tables_registered=(),
            load_info_registration=None,
            skipped_dlt_dirs=skipped_dlt_dirs,
            rejected_files_by_job=rejected_by_job,
        )

    registrations: list[TableRegistrationResult] = []
    with connect_polaris_catalog(request.catalog_config) as catalog:
        for table_name, items in files_by_table.items():
            table_id = (*ns_tuple, table_name)
            iceberg_table = ensure_iceberg_table(catalog, table_id, target_schemas[table_name])
            dest_uris = [_copy_parquet_to_table_location(item, iceberg_table.location()) for item in items]
            reg = register_parquet_files(
                iceberg_table,
                dest_uris,
                write_mode=request.write_mode,
                snapshot_properties={
                    "cdm.cts_output_dir": request.cts_output_dir,
                    "cdm.job_count": str(len(validated_jobs)),
                    "cdm.write_mode": request.write_mode.value,
                },
            )
            registrations.append(reg)

        load_info_records = _compile_load_info_records(
            bucket,
            validated_jobs,
            jobs_objects,
            registrations,
            request.write_mode,
        )
        load_info_reg = write_and_register_load_info(
            catalog,
            ns_tuple,
            load_info_records,
            upload_fn=_write_bytes_to_target_uri,
            table_name=LOAD_INFO_TABLE_NAME,
        )

    return ReconciliationReport(
        cts_output_dir=request.cts_output_dir,
        namespace=ns_tuple,
        write_mode=request.write_mode,
        dry_run=False,
        preflight=preflight,
        tables_registered=tuple(registrations),
        load_info_registration=load_info_reg,
        skipped_dlt_dirs=skipped_dlt_dirs,
        rejected_files_by_job=rejected_by_job,
    )
