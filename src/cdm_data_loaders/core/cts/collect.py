"""Collect finished CTS job outputs, job JSON, and container logs into the lake bucket."""

import json
from collections.abc import Sequence
from datetime import UTC, datetime
from logging import Logger, getLogger
from pathlib import Path
from typing import Any, Final

from botocore.exceptions import BotoCoreError, ClientError
from pydantic import BaseModel, ConfigDict, Field, NonNegativeInt, TypeAdapter

from cdm_data_loaders.io.cts.client import CtsClient
from cdm_data_loaders.io.cts.exceptions import CtsApiError, CtsJobLogsNotFoundError
from cdm_data_loaders.io.cts.models import CtsJobRecord, CtsJobState, CtsS3File
from cdm_data_loaders.io.s3.object_utils import (
    copy_and_verify_object,
    copy_and_verify_object_if_changed,
    delete_objects,
    get_object_crc64nvme,
    object_exists,
    put_object_bytes,
)
from cdm_data_loaders.utils.pydantic_utils import S3UriStr, StrippedNonEmptyStr
from cdm_data_loaders.utils.urls import normalize_s3_prefix, split_s3_path, validate_relative_posix_str

logger: Logger = getLogger(__name__)

BLOCKED_LOG_DELETE_WARNING: Final[str] = (
    "Skipped deleting CTS source objects because container log collection encountered errors"
)


class CollectOutputsRequest(BaseModel):
    """Validated request parameters for collecting finished CTS job outputs into S3."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    job_ids: tuple[StrippedNonEmptyStr, ...] = Field(min_length=1)
    destination: S3UriStr
    delete_source: bool = False
    dry_run: bool = False


class CollectedJobResult(BaseModel):
    """Collection summary for a completed CTS job."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    job_id: StrippedNonEmptyStr
    dest_prefix: StrippedNonEmptyStr
    files_copied: NonNegativeInt
    files_skipped_existing: NonNegativeInt
    logs_saved: NonNegativeInt
    logs_skipped_existing: NonNegativeInt = 0
    source_deleted: bool
    warnings: tuple[str, ...] = ()


class SkippedJobResult(BaseModel):
    """Summary entry for a CTS job skipped because its state is not ``complete``."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    job_id: StrippedNonEmptyStr
    state: StrippedNonEmptyStr
    error: str | None = None


class FailedJobResult(BaseModel):
    """Summary entry for a CTS job that failed validation, lookup, or verified transfer."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    job_id: StrippedNonEmptyStr
    error: StrippedNonEmptyStr


class CollectionReport(BaseModel):
    """Top-level report emitted by :func:`run_collect_outputs`."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    destination: StrippedNonEmptyStr
    delete_source: bool
    dry_run: bool
    collected_jobs: tuple[CollectedJobResult, ...]
    skipped_jobs: tuple[SkippedJobResult, ...]
    failed_jobs: tuple[FailedJobResult, ...]


class _JobIdEntry(BaseModel):
    """Minimal manifest entry carrying a validated CTS job ID."""

    model_config = ConfigDict(extra="allow", frozen=True)

    job_id: StrippedNonEmptyStr


class _JobsManifestPayload(BaseModel):
    """Minimal Step 1 manifest envelope carrying ``submitted_jobs`` entries."""

    model_config = ConfigDict(extra="allow", frozen=True)

    submitted_jobs: list[_JobIdEntry]


class _CollectionReportJobsPayload(BaseModel):
    """Minimal Step 2 collection report envelope carrying ``failed_jobs`` entries."""

    model_config = ConfigDict(extra="allow", frozen=True)

    failed_jobs: list[_JobIdEntry]


JOB_ID_LIST_ADAPTER: Final[TypeAdapter[list[StrippedNonEmptyStr]]] = TypeAdapter(list[StrippedNonEmptyStr])


def load_collection_report(report_file: Path) -> CollectionReport:
    """Load and validate a prior Step 2 :class:`CollectionReport` JSON file.

    :param Path report_file: path to a ``CollectionReport`` JSON file
    :return CollectionReport: parsed and validated collection report
    :raises FileNotFoundError: if ``report_file`` does not exist
    :raises ValueError: if ``report_file`` does not contain valid JSON
    """
    if not report_file.is_file():
        msg = f"Collection report file does not exist: {report_file}"
        raise FileNotFoundError(msg)
    raw_text = report_file.read_text(encoding="utf-8")
    try:
        parsed = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        msg = f"Invalid JSON in collection report {report_file}: {exc}"
        raise ValueError(msg) from exc
    return CollectionReport.model_validate(parsed)


def _parse_json_jobs_payload(parsed: object, jobs_file: Path) -> list[str]:
    """Extract job IDs from a parsed JSON manifest, collection report, or array payload.

    :param object parsed: decoded JSON value read from ``jobs_file``
    :param Path jobs_file: source file path used in validation error messages
    :return list[str]: non-empty stripped job ID strings
    :raises ValueError: if the JSON structure is unsupported, ambiguous, or contains invalid entries
    """
    if isinstance(parsed, dict):
        if "submitted_jobs" in parsed and "failed_jobs" in parsed:
            msg = f"Ambiguous JSON structure in {jobs_file}; found both 'submitted_jobs' and 'failed_jobs'"
            raise ValueError(msg)
        if "failed_jobs" in parsed:
            report_payload = _CollectionReportJobsPayload.model_validate(parsed)
            return [entry.job_id for entry in report_payload.failed_jobs]
        manifest = _JobsManifestPayload.model_validate(parsed)
        return [entry.job_id for entry in manifest.submitted_jobs]

    if isinstance(parsed, list):
        return JOB_ID_LIST_ADAPTER.validate_python(parsed)

    msg = (
        f"Unsupported JSON structure in {jobs_file}; "
        "expected object with 'submitted_jobs' or 'failed_jobs', or list of strings"
    )
    raise ValueError(msg)


def _parse_jobs_file(jobs_file: Path) -> list[str]:
    """Load job IDs from a Step 1 manifest, Step 2 report, JSON array, or line-delimited text file.

    :param Path jobs_file: path to the jobs file
    :return list[str]: extracted job ID strings
    :raises FileNotFoundError: if ``jobs_file`` does not exist
    """
    if not jobs_file.is_file():
        msg = f"Jobs file does not exist: {jobs_file}"
        raise FileNotFoundError(msg)
    raw_text = jobs_file.read_text(encoding="utf-8")
    try:
        parsed = json.loads(raw_text)
    except json.JSONDecodeError:
        return [
            stripped for line in raw_text.splitlines() if (stripped := line.strip()) and not stripped.startswith("#")
        ]
    return _parse_json_jobs_payload(parsed, jobs_file)


def load_job_ids(
    job_ids: Sequence[str],
    jobs_file: Path | None = None,
    retry_report: CollectionReport | None = None,
) -> list[str]:
    """Load, validate, and deduplicate CTS job IDs from CLI args, a jobs file, and/or a retry report.

    :param Sequence[str] job_ids: explicit job IDs supplied on the command line
    :param Path | None jobs_file: optional path to Step 1 manifest, Step 2 report, JSON array, or plain-text job ID list
    :param CollectionReport | None retry_report: optional parsed prior ``CollectionReport`` whose ``failed_jobs`` are retried
    :return list[str]: deduplicated job IDs preserving first-seen order
    :raises FileNotFoundError: if ``jobs_file`` does not exist
    :raises ValueError: if no job IDs are found or any entry is malformed or blank
    """
    combined: list[str] = []
    for raw_id in job_ids:
        stripped = raw_id.strip()
        if not stripped:
            msg = "Job ID cannot be empty or whitespace-only"
            raise ValueError(msg)
        combined.append(stripped)

    if jobs_file is not None:
        combined.extend(_parse_jobs_file(jobs_file))

    if retry_report is not None:
        combined.extend(entry.job_id for entry in retry_report.failed_jobs)

    deduped = list(dict.fromkeys(combined))
    if not deduped:
        if retry_report is not None and not job_ids and jobs_file is None:
            msg = "No job IDs supplied; collection report has no failed_jobs to retry"
        else:
            msg = "No job IDs supplied via --job-id, --jobs-file, or --retry-report"
        raise ValueError(msg)
    return deduped


def extract_relative_output_path(output_file: str, job_output_dir: str) -> str:
    """Compute the safe relative path of ``output_file`` under ``job_output_dir``.

    :param str output_file: CTS output object path (with or without S3 scheme)
    :param str job_output_dir: job ``output_dir`` prefix from CTS ``job_input``
    :return str: normalized relative POSIX path under ``output/``
    :raises ValueError: if buckets or prefixes do not match, or the relative path contains unsafe segments
    """
    file_bucket, file_key = split_s3_path(output_file)
    dir_bucket, raw_dir_key = split_s3_path(job_output_dir, allow_bucket_only=True)
    if file_bucket != dir_bucket:
        msg = f"Output file {output_file!r} bucket {file_bucket!r} does not match job output_dir bucket {dir_bucket!r}"
        raise ValueError(msg)

    expected_prefix = normalize_s3_prefix(raw_dir_key)
    if expected_prefix:
        if not file_key.startswith(expected_prefix):
            msg = f"Output file {output_file!r} does not reside under job output_dir {job_output_dir!r}"
            raise ValueError(msg)
        rel_path = file_key[len(expected_prefix) :]
    else:
        rel_path = file_key

    try:
        return validate_relative_posix_str(rel_path)
    except ValueError as exc:
        msg = f"Unsafe or empty relative output path {rel_path!r} derived from {output_file!r}"
        raise ValueError(msg) from exc


def _validate_job_outputs(job_record: CtsJobRecord) -> list[CtsS3File]:
    """Validate that a completed CTS job has non-empty, count-consistent output entries.

    :param CtsJobRecord job_record: CTS job record returned by ``GET /jobs/{id}``
    :return list[CtsS3File]: validated output file records
    :raises ValueError: if ``outputs`` is empty or its count mismatches ``output_file_count``
    """
    outputs = job_record.outputs
    if not outputs:
        msg = f"CTS job {job_record.id} is missing output files"
        raise ValueError(msg)
    if job_record.output_file_count is not None and len(outputs) != job_record.output_file_count:
        msg = (
            f"CTS job {job_record.id} reported output_file_count={job_record.output_file_count}, "
            f"but returned {len(outputs)} outputs"
        )
        raise ValueError(msg)
    return outputs


def _stage_output_transfers(
    outputs: Sequence[CtsS3File],
    job_output_dir: str,
    job_dest_prefix: str,
    *,
    dry_run: bool,
) -> tuple[list[tuple[str, str, str, bool]], int]:
    """Verify source checksums and skip destination objects whose CRC64NVME already matches.

    :param Sequence[CtsS3File] outputs: verified output entries from CTS
    :param str job_output_dir: CTS ``job_input.output_dir`` prefix
    :param str job_dest_prefix: destination S3 prefix ``<destination>/<job_id>``
    :param bool dry_run: skip destination existence checks when ``True``
    :return tuple[list[tuple[str, str, str, bool]], int]: ``(staged_transfers, files_skipped_existing)``
    :raises ValueError: if a source object lacks CRC64NVME or mismatches the CTS digest
    """
    staged: list[tuple[str, str, str, bool]] = []
    files_skipped_existing = 0

    for item in outputs:
        rel_path = extract_relative_output_path(item.file, job_output_dir)
        dest_path = f"{job_dest_prefix}/output/{rel_path}"
        if not dry_run and item.crc64nvme is not None and get_object_crc64nvme(dest_path) == item.crc64nvme:
            files_skipped_existing += 1
            continue

        src_crc = get_object_crc64nvme(item.file)
        if src_crc is None:
            msg = f"Source output object {item.file} is missing ChecksumCRC64NVME"
            raise ValueError(msg)
        if item.crc64nvme is not None and src_crc != item.crc64nvme:
            msg = f"Source CRC64NVME mismatch for {item.file}: CTS reported {item.crc64nvme}, S3 has {src_crc}"
            raise ValueError(msg)
        staged.append((item.file, dest_path, src_crc, item.crc64nvme is not None))

    return staged, files_skipped_existing


def _verify_and_copy_outputs(
    outputs: Sequence[CtsS3File],
    job_output_dir: str,
    job_dest_prefix: str,
    *,
    dry_run: bool,
) -> tuple[int, int]:
    """Verify source CRC64NVME digests and server-side copy outputs unless already verified or in dry-run.

    :param Sequence[CtsS3File] outputs: verified output entries from CTS
    :param str job_output_dir: CTS ``job_input.output_dir`` prefix
    :param str job_dest_prefix: destination S3 prefix ``<destination>/<job_id>``
    :param bool dry_run: skip S3 copy writes when ``True``
    :return tuple[int, int]: ``(files_copied, files_skipped_existing)``
    :raises RuntimeError: if one or more staged S3 transfers fail or time out
    """
    staged, files_skipped_existing = _stage_output_transfers(
        outputs,
        job_output_dir,
        job_dest_prefix,
        dry_run=dry_run,
    )
    if dry_run:
        return 0, 0

    files_copied = 0
    copy_errors: list[str] = []
    for src_path, dest_path, expected_crc, dest_checked in staged:
        try:
            if dest_checked:
                copy_and_verify_object(src_path, dest_path, expected_crc64nvme=expected_crc)
                files_copied += 1
            else:
                _, copied = copy_and_verify_object_if_changed(src_path, dest_path, expected_crc64nvme=expected_crc)
                if copied:
                    files_copied += 1
                else:
                    files_skipped_existing += 1
        except (ClientError, BotoCoreError, RuntimeError, OSError) as exc:
            logger.warning("Failed transferring %s to %s: %s", src_path, dest_path, exc)
            copy_errors.append(f"{src_path}: {exc}")

    if copy_errors:
        msg = f"Failed transferring {len(copy_errors)} of {len(outputs)} output file(s): " + "; ".join(copy_errors)
        raise RuntimeError(msg)
    return files_copied, files_skipped_existing


def _upload_job_metadata(job_dest_prefix: str, raw_job: dict[str, Any], exit_codes: list[int | None]) -> None:
    """Write ``cts_job.json`` containing collection timestamp, exit codes, and full CTS job JSON.

    :param str job_dest_prefix: destination S3 prefix ``<destination>/<job_id>``
    :param dict[str, Any] raw_job: raw JSON payload returned by ``GET /jobs/{id}``
    :param list[int | None] exit_codes: per-container exit codes from ``GET /jobs/{id}/exit_codes``
    :return None: ``None``
    """
    payload = {
        "collected_at": datetime.now(UTC).isoformat(),
        "exit_codes": exit_codes,
        "job": raw_job,
    }
    raw_bytes = json.dumps(payload, indent=2).encode("utf-8")
    put_object_bytes(raw_bytes, f"{job_dest_prefix}/cts_job.json", content_type="application/json")


def _collect_container_logs(
    cts_client: CtsClient,
    job_id: str,
    num_containers: int,
    job_dest_prefix: str,
) -> tuple[int, int, list[str], bool]:
    """Download each container's ``stdout`` and ``stderr`` logs from CTS and upload to ``cts_logs/``.

    :param CtsClient cts_client: configured CTS REST client
    :param str job_id: CTS job identifier
    :param int num_containers: number of containers launched for the job
    :param str job_dest_prefix: destination S3 prefix ``<destination>/<job_id>``
    :return tuple[int, int, list[str], bool]: ``(logs_saved, logs_skipped_existing, warnings, has_blocking_error)``
    """
    logs_saved = 0
    logs_skipped_existing = 0
    warnings: list[str] = []
    has_blocking_error = False

    for container_num in range(num_containers):
        for stderr in (False, True):
            stream_name = "stderr" if stderr else "stdout"
            dest_log_path = f"{job_dest_prefix}/cts_logs/container_{container_num}_{stream_name}.log"
            try:
                already_exists = object_exists(dest_log_path)
            except (ClientError, BotoCoreError, OSError) as exc:
                warnings.append(
                    f"Failed checking container {container_num} {stream_name} log at {dest_log_path}: {exc}"
                )
                has_blocking_error = True
                continue

            if already_exists:
                logs_skipped_existing += 1
                continue

            try:
                log_bytes = cts_client.get_container_log(job_id, container_num, stderr=stderr)
            except CtsJobLogsNotFoundError as exc:
                warnings.append(f"Logs not found for container {container_num} {stream_name}: {exc}")
                continue
            except CtsApiError as exc:
                warnings.append(f"Failed to download container {container_num} {stream_name} log: {exc}")
                has_blocking_error = True
                continue

            try:
                put_object_bytes(log_bytes, dest_log_path, content_type="text/plain")
            except (ClientError, BotoCoreError, OSError) as exc:
                warnings.append(
                    f"Failed to upload container {container_num} {stream_name} log to {dest_log_path}: {exc}"
                )
                has_blocking_error = True
            else:
                logs_saved += 1

    return logs_saved, logs_skipped_existing, warnings, has_blocking_error


def _delete_source_outputs(outputs: Sequence[CtsS3File]) -> tuple[bool, list[str]]:
    """Delete verified source output objects from CTS S3, grouped by bucket.

    :param Sequence[CtsS3File] outputs: source S3 output file records
    :return tuple[bool, list[str]]: ``(all_deleted, warnings)``
    """
    keys_by_bucket: dict[str, dict[str, None]] = {}
    for item in outputs:
        bucket, key = split_s3_path(item.file)
        keys_by_bucket.setdefault(bucket, {})[key] = None

    warnings: list[str] = []
    for bucket, key_map in keys_by_bucket.items():
        try:
            errors = delete_objects(bucket, list(key_map))
        except (ClientError, BotoCoreError, OSError) as exc:
            warnings.append(f"Failed deleting objects in {bucket}: {exc}")
            continue
        warnings.extend(f"Failed deleting {bucket}/{err.get('Key', '?')}: {err}" for err in errors)
    return len(warnings) == 0, warnings


def collect_single_job(
    cts_client: CtsClient,
    job_id: str,
    request: CollectOutputsRequest,
) -> CollectedJobResult | SkippedJobResult | FailedJobResult:
    """Collect outputs, metadata, and logs for one CTS job, skipping non-complete states.

    :param CtsClient cts_client: configured CTS REST client
    :param str job_id: CTS job identifier
    :param CollectOutputsRequest request: validated collection request settings
    :return CollectedJobResult | SkippedJobResult | FailedJobResult: per-job collection outcome
    """
    try:
        job_record, raw_job = cts_client.get_job(job_id)
    except CtsApiError as exc:
        return FailedJobResult(job_id=job_id, error=str(exc))

    if job_record.state != CtsJobState.COMPLETE:
        return SkippedJobResult(job_id=job_id, state=job_record.state, error=job_record.error)

    job_dest_prefix = f"{request.destination.rstrip('/')}/{job_id}"
    try:
        outputs = _validate_job_outputs(job_record)
        files_copied, files_skipped_existing = _verify_and_copy_outputs(
            outputs,
            job_record.job_input.output_dir,
            job_dest_prefix,
            dry_run=request.dry_run,
        )
        if request.dry_run:
            return CollectedJobResult(
                job_id=job_id,
                dest_prefix=job_dest_prefix,
                files_copied=0,
                files_skipped_existing=0,
                logs_saved=0,
                source_deleted=False,
            )
        exit_codes = cts_client.get_exit_codes(job_id)
        _upload_job_metadata(job_dest_prefix, raw_job, exit_codes)
    except (CtsApiError, ClientError, BotoCoreError, ValueError, RuntimeError, OSError) as exc:
        return FailedJobResult(job_id=job_id, error=str(exc))

    logs_saved, logs_skipped_existing, warnings, has_blocking_error = _collect_container_logs(
        cts_client,
        job_id,
        job_record.job_input.num_containers,
        job_dest_prefix,
    )

    source_deleted = False
    if request.delete_source:
        if has_blocking_error:
            warnings.append(BLOCKED_LOG_DELETE_WARNING)
        else:
            source_deleted, delete_warnings = _delete_source_outputs(outputs)
            warnings.extend(delete_warnings)

    return CollectedJobResult(
        job_id=job_id,
        dest_prefix=job_dest_prefix,
        files_copied=files_copied,
        files_skipped_existing=files_skipped_existing,
        logs_saved=logs_saved,
        logs_skipped_existing=logs_skipped_existing,
        source_deleted=source_deleted,
        warnings=tuple(warnings),
    )


def run_collect_outputs(cts_client: CtsClient, request: CollectOutputsRequest) -> CollectionReport:
    """Collect finished CTS jobs in ``request`` and return an aggregated :class:`CollectionReport`.

    :param CtsClient cts_client: configured CTS REST client
    :param CollectOutputsRequest request: validated collection request settings
    :return CollectionReport: aggregated collected, skipped, and failed job summaries
    """
    collected: list[CollectedJobResult] = []
    skipped: list[SkippedJobResult] = []
    failed: list[FailedJobResult] = []

    for job_id in request.job_ids:
        outcome = collect_single_job(cts_client, job_id, request)
        if isinstance(outcome, CollectedJobResult):
            collected.append(outcome)
        elif isinstance(outcome, SkippedJobResult):
            skipped.append(outcome)
        else:
            failed.append(outcome)

    return CollectionReport(
        destination=request.destination.rstrip("/"),
        delete_source=request.delete_source,
        dry_run=request.dry_run,
        collected_jobs=tuple(collected),
        skipped_jobs=tuple(skipped),
        failed_jobs=tuple(failed),
    )
