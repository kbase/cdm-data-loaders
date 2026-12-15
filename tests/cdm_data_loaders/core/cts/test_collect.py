"""Unit and integration tests for ``cdm_data_loaders.core.cts.collect``."""

import json
from functools import partial
from http import HTTPStatus
from pathlib import Path
from typing import Any, Final

import httpx
import pytest
from botocore.exceptions import ClientError, ReadTimeoutError
from pydantic import ValidationError
from types_boto3_s3.client import S3Client

from cdm_data_loaders.core.cts import collect
from cdm_data_loaders.core.cts.collect import (
    BLOCKED_LOG_DELETE_WARNING,
    CollectedJobResult,
    CollectionReport,
    CollectOutputsRequest,
    FailedJobResult,
    SkippedJobResult,
    collect_single_job,
    extract_relative_output_path,
    load_collection_report,
    load_job_ids,
    run_collect_outputs,
)
from cdm_data_loaders.io.cts.client import CtsClient
from cdm_data_loaders.io.s3.object_utils import (
    get_object_bytes,
    get_object_crc64nvme,
    object_exists,
    put_object_bytes,
)
from tests.helpers.fixtures_cts import (
    TEST_CTS_BASE_URL as TEST_BASE_URL,
)
from tests.helpers.fixtures_cts import (
    TEST_CTS_BEARER_VAL as TEST_BEARER_VAL,
)
from tests.helpers.fixtures_cts import (
    build_cts_job_payload,
)
from tests.helpers.paths_and_constants import ALT_BUCKET as CTS_BUCKET
from tests.helpers.paths_and_constants import TEST_BUCKET as LAKE_BUCKET

DEST_URI: Final[str] = f"s3://{LAKE_BUCKET}/datasets/uniprot/cts_output"
MULTI_CONTAINER_COUNT: Final[int] = 2
LOGS_PER_SINGLE_CONTAINER: Final[int] = 2
LOGS_PER_TWO_CONTAINERS: Final[int] = 4
JOB_PATH_PARTS: Final[int] = 2
EXIT_CODES_PATH_PARTS: Final[int] = 3
LOG_PATH_PARTS: Final[int] = 5


@pytest.mark.parametrize(
    ("cli_ids", "file_content", "expected"),
    [
        pytest.param(
            [],
            json.dumps({"submitted_jobs": [{"job_id": "job-1"}, {"job_id": "job-2"}]}),
            ["job-1", "job-2"],
            id="step1-submission-manifest",
        ),
        pytest.param(
            [],
            json.dumps(["job-10", "job-20", "job-10"]),
            ["job-10", "job-20"],
            id="json-array-deduped",
        ),
        pytest.param(
            [],
            json.dumps(
                {
                    "destination": DEST_URI,
                    "delete_source": False,
                    "dry_run": False,
                    "collected_jobs": [
                        {
                            "job_id": "job-done",
                            "dest_prefix": f"{DEST_URI}/job-done",
                            "files_copied": 1,
                            "files_skipped_existing": 0,
                            "logs_saved": 2,
                            "source_deleted": False,
                        }
                    ],
                    "skipped_jobs": [{"job_id": "job-running", "state": "job_submitted"}],
                    "failed_jobs": [{"job_id": "job-timeout-1", "error": "Read timeout"}],
                }
            ),
            ["job-timeout-1"],
            id="step2-collection-report-failed-jobs",
        ),
        pytest.param(
            ["  job-a  ", "job-b"],
            "# comment\n\njob-b\njob-c\n",
            ["job-a", "job-b", "job-c"],
            id="cli-plus-text-file-deduped",
        ),
    ],
)
def test_load_job_ids_parses_and_deduplicates(
    tmp_path: Path,
    cli_ids: list[str],
    file_content: str,
    expected: list[str],
) -> None:
    """Load, strip, and deduplicate job IDs from CLI args, JSON manifests, reports, lists, and text files."""
    jobs_file = tmp_path / "jobs.txt"
    jobs_file.write_text(file_content, encoding="utf-8")
    assert load_job_ids(cli_ids, jobs_file) == expected


@pytest.mark.parametrize(
    ("cli_ids", "file_content", "retry_failed_ids", "expected"),
    [
        pytest.param(
            ["job-cli"],
            json.dumps(["job-file", "job-cli"]),
            ["job-retry-1", "job-file", "job-retry-2"],
            ["job-cli", "job-file", "job-retry-1", "job-retry-2"],
            id="combines-and-deduplicates-sources",
        ),
        pytest.param(
            [],
            None,
            ["job-retry-only"],
            ["job-retry-only"],
            id="retry-report-only",
        ),
    ],
)
def test_load_job_ids_with_retry_report(
    tmp_path: Path,
    cli_ids: list[str],
    file_content: str | None,
    retry_failed_ids: list[str],
    expected: list[str],
) -> None:
    """Merge and deduplicate failed_jobs from a parsed CollectionReport with CLI and file inputs."""
    jobs_file: Path | None = None
    if file_content is not None:
        jobs_file = tmp_path / "jobs.json"
        jobs_file.write_text(file_content, encoding="utf-8")
    report = CollectionReport(
        destination=DEST_URI,
        delete_source=False,
        dry_run=False,
        collected_jobs=(),
        skipped_jobs=(),
        failed_jobs=tuple(FailedJobResult(job_id=jid, error="timeout") for jid in retry_failed_ids),
    )
    assert load_job_ids(cli_ids, jobs_file, report) == expected


def test_load_job_ids_rejects_empty_retry_report() -> None:
    """Raise ValueError when retry_report has no failed_jobs and no other job sources are given."""
    empty_report = CollectionReport(
        destination=DEST_URI,
        delete_source=False,
        dry_run=False,
        collected_jobs=(),
        skipped_jobs=(),
        failed_jobs=(),
    )
    with pytest.raises(ValueError, match="no failed_jobs to retry"):
        load_job_ids([], retry_report=empty_report)


@pytest.mark.parametrize(
    ("cli_ids", "file_name", "file_content", "exc_cls", "match"),
    [
        pytest.param([], None, None, ValueError, "No job IDs supplied", id="empty-inputs"),
        pytest.param(["  "], None, None, ValueError, "cannot be empty", id="blank-cli-id"),
        pytest.param([], "missing.json", None, FileNotFoundError, "does not exist", id="missing-jobs-file"),
        pytest.param(
            [],
            "bad.json",
            json.dumps({"other": []}),
            ValidationError,
            "submitted_jobs",
            id="json-object-missing-submitted-jobs",
        ),
        pytest.param(
            [],
            "blank_manifest_job.json",
            json.dumps({"submitted_jobs": [{"job_id": "   "}]}),
            ValidationError,
            "at least 1 character",
            id="json-manifest-blank-job-id",
        ),
        pytest.param(
            [],
            "bad_item.json",
            json.dumps([123]),
            ValidationError,
            "valid string",
            id="json-array-non-string",
        ),
        pytest.param(
            [],
            "blank_item.json",
            json.dumps(["   "]),
            ValidationError,
            "at least 1 character",
            id="json-array-blank-string",
        ),
        pytest.param(
            [],
            "scalar.json",
            json.dumps("only-string"),
            ValueError,
            "Unsupported JSON structure",
            id="json-scalar",
        ),
        pytest.param(
            [],
            "ambiguous.json",
            json.dumps({"submitted_jobs": [{"job_id": "j1"}], "failed_jobs": [{"job_id": "j2", "error": "err"}]}),
            ValueError,
            "Ambiguous JSON structure",
            id="ambiguous-manifest-and-report",
        ),
        pytest.param(
            [],
            "empty_failed_report.json",
            json.dumps({"failed_jobs": []}),
            ValueError,
            "No job IDs supplied",
            id="report-with-empty-failed-jobs",
        ),
        pytest.param(
            [],
            "blank_failed_job_id.json",
            json.dumps({"failed_jobs": [{"job_id": "   ", "error": "err"}]}),
            ValidationError,
            "at least 1 character",
            id="report-with-blank-job-id",
        ),
    ],
)
def test_load_job_ids_rejects_invalid_inputs(
    tmp_path: Path,
    cli_ids: list[str],
    file_name: str | None,
    file_content: str | None,
    exc_cls: type[Exception],
    match: str,
) -> None:
    """Reject missing files, blank CLI job IDs, and malformed jobs-file payloads."""
    jobs_file: Path | None = None
    if file_name is not None:
        jobs_file = tmp_path / file_name
        if file_content is not None:
            jobs_file.write_text(file_content, encoding="utf-8")
    with pytest.raises(exc_cls, match=match):
        load_job_ids(cli_ids, jobs_file)


@pytest.mark.parametrize(
    ("payload", "expected_skipped_logs"),
    [
        pytest.param(
            {
                "destination": DEST_URI,
                "delete_source": True,
                "dry_run": False,
                "collected_jobs": [
                    {
                        "job_id": "job-ok",
                        "dest_prefix": f"{DEST_URI}/job-ok",
                        "files_copied": 2,
                        "files_skipped_existing": 1,
                        "logs_saved": 1,
                        "logs_skipped_existing": 1,
                        "source_deleted": True,
                    }
                ],
                "skipped_jobs": [],
                "failed_jobs": [{"job_id": "job-bad", "error": "Read timeout"}],
            },
            1,
            id="current-report-schema",
        ),
        pytest.param(
            {
                "destination": DEST_URI,
                "delete_source": False,
                "dry_run": False,
                "collected_jobs": [
                    {
                        "job_id": "job-legacy",
                        "dest_prefix": f"{DEST_URI}/job-legacy",
                        "files_copied": 1,
                        "files_skipped_existing": 0,
                        "logs_saved": 2,
                        "source_deleted": False,
                    }
                ],
                "skipped_jobs": [],
                "failed_jobs": [{"job_id": "job-bad", "error": "Read timeout"}],
            },
            0,
            id="legacy-report-without-logs-skipped-existing",
        ),
    ],
)
def test_load_collection_report_parses_valid_and_legacy_reports(
    tmp_path: Path,
    payload: dict[str, Any],
    expected_skipped_logs: int,
) -> None:
    """Parse current and legacy CollectionReport JSON files cleanly."""
    report_path = tmp_path / "collect_report.json"
    report_path.write_text(json.dumps(payload), encoding="utf-8")
    loaded = load_collection_report(report_path)
    assert loaded.destination == DEST_URI
    assert loaded.collected_jobs[0].logs_skipped_existing == expected_skipped_logs
    assert [f.job_id for f in loaded.failed_jobs] == ["job-bad"]


@pytest.mark.parametrize(
    ("file_name", "content", "exc_cls", "match"),
    [
        pytest.param("missing.json", None, FileNotFoundError, "does not exist", id="missing-report-file"),
        pytest.param("bad.json", "{not-json", ValueError, "Invalid JSON in collection report", id="invalid-json"),
        pytest.param(
            "wrong_shape.json",
            json.dumps({"submitted_jobs": []}),
            ValidationError,
            "destination",
            id="schema-mismatch",
        ),
    ],
)
def test_load_collection_report_rejects_invalid_files(
    tmp_path: Path,
    file_name: str,
    content: str | None,
    exc_cls: type[Exception],
    match: str,
) -> None:
    """Reject missing, non-JSON, or schema-invalid collection report files."""
    report_path = tmp_path / file_name
    if content is not None:
        report_path.write_text(content, encoding="utf-8")
    with pytest.raises(exc_cls, match=match):
        load_collection_report(report_path)


@pytest.mark.parametrize(
    ("output_file", "job_output_dir", "expected"),
    [
        pytest.param(
            "cts/out/run1/uniprot/entry/part_0.parquet",
            "cts/out/run1/",
            "uniprot/entry/part_0.parquet",
            id="single-container-trailing-slash",
        ),
        pytest.param(
            "s3://cts/out/run1/0/pipeline_metadata/report.txt",
            "cts/out/run1",
            "0/pipeline_metadata/report.txt",
            id="multi-container-with-s3-scheme",
        ),
        pytest.param(
            "cts/out/dir with space/part 1 .parquet",
            "cts/out/dir with space/",
            "part 1 .parquet",
            id="preserves-spaces",
        ),
        pytest.param(
            "cts/ds/entry/part_0.parquet",
            "cts",
            "ds/entry/part_0.parquet",
            id="bucket-root-output-dir",
        ),
    ],
)
def test_extract_relative_output_path_valid(output_file: str, job_output_dir: str, expected: str) -> None:
    """Resolve clean relative POSIX keys under a CTS job's output_dir."""
    assert extract_relative_output_path(output_file, job_output_dir) == expected


@pytest.mark.parametrize(
    ("output_file", "job_output_dir", "match"),
    [
        pytest.param("other/out/a.parquet", "cts/out/", "does not match job output_dir bucket", id="bucket-mismatch"),
        pytest.param("cts/elsewhere/a.parquet", "cts/out/", "does not reside under", id="prefix-mismatch"),
        pytest.param(
            "cts/out/../secret.parquet", "cts/out/", "Unsafe or empty relative output path", id="dotdot-traversal"
        ),
        pytest.param("cts/out/./a.parquet", "cts/out/", "Unsafe or empty relative output path", id="dot-segment"),
        pytest.param("cts/out/", "cts/out/", "Unsafe or empty relative output path", id="empty-relative-path"),
    ],
)
def test_extract_relative_output_path_rejects_unsafe_or_mismatched(
    output_file: str,
    job_output_dir: str,
    match: str,
) -> None:
    """Reject cross-bucket paths, mismatched prefixes, and path traversal segments."""
    with pytest.raises(ValueError, match=match):
        extract_relative_output_path(output_file, job_output_dir)


def _seed_cts_output(s3_path: str, payload: bytes) -> str:
    """Upload an output object to mocked CTS S3 and return its ChecksumCRC64NVME."""
    put_object_bytes(payload, s3_path)
    crc = get_object_crc64nvme(s3_path)
    assert crc is not None
    return crc


_build_job_response = partial(
    build_cts_job_payload,
    cluster="kbase",
    output_dir=f"{CTS_BUCKET}/out/{{job_id}}/",
    updated_at="2026-12-14T20:00:00Z",
    input_file_count=None,
    include_mount_points=False,
)


def _mock_cts_client(
    jobs: dict[str, tuple[int, dict[str, Any]]],
    *,
    exit_codes: dict[str, list[int | None]] | None = None,
    logs: dict[tuple[str, int, bool], tuple[int, bytes]] | None = None,
) -> CtsClient:
    """Create a CtsClient wired to an in-memory httpx.MockTransport."""
    log_map = logs or {}
    codes_map = exit_codes or {}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/services/cts")
        parts = path.strip("/").split("/")
        if len(parts) == JOB_PATH_PARTS and parts[0] == "jobs":
            status, payload = jobs.get(parts[1], (404, {"error": {"appcode": 40040, "message": "No such job"}}))
            return httpx.Response(status, json=payload)
        if len(parts) == EXIT_CODES_PATH_PARTS and parts[0] == "jobs" and parts[2] == "exit_codes":
            return httpx.Response(200, json={"exit_codes": codes_map.get(parts[1], [0])})
        if len(parts) == LOG_PATH_PARTS and parts[0] == "jobs" and parts[2] == "log":
            container_num = int(parts[3])
            is_stderr = parts[4] == "stderr"
            status, content = log_map.get(
                (parts[1], container_num, is_stderr),
                (200, f"{parts[1]}-c{container_num}-{parts[4]}\n".encode()),
            )
            if status >= HTTPStatus.BAD_REQUEST:
                return httpx.Response(status, json=json.loads(content.decode("utf-8")))
            return httpx.Response(status, content=content)
        return httpx.Response(404, json={"error": {"appcode": 40040, "message": "Unhandled path"}})

    return CtsClient(TEST_BEARER_VAL, base_url=TEST_BASE_URL, max_retries=1, transport=httpx.MockTransport(handler))


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize(
    ("num_containers", "expected_files", "expected_logs"),
    [
        pytest.param(
            1,
            ["pipeline_metadata/report.txt", "ds/tbl/part_0.parquet"],
            LOGS_PER_SINGLE_CONTAINER,
            id="single-container",
        ),
        pytest.param(
            MULTI_CONTAINER_COUNT,
            ["0/ds/tbl/part_0.parquet", "1/ds/tbl/part_1.parquet"],
            LOGS_PER_TWO_CONTAINERS,
            id="multi-container-declobber",
        ),
    ],
)
def test_collect_single_job_copies_outputs_metadata_and_logs(
    num_containers: int,
    expected_files: list[str],
    expected_logs: int,
) -> None:
    """Copy completed job outputs under <dest>/<job_id>/output/, write cts_job.json, and save logs."""
    job_id = f"job-{num_containers}c"
    outputs: list[dict[str, str]] = []
    for rel in expected_files:
        src = f"{CTS_BUCKET}/out/{job_id}/{rel}"
        crc = _seed_cts_output(src, f"data-{rel}".encode())
        outputs.append({"file": src, "crc64nvme": crc})

    job_payload = _build_job_response(job_id, num_containers=num_containers, outputs=outputs)
    req = CollectOutputsRequest(job_ids=(job_id,), destination=DEST_URI, delete_source=False)

    with _mock_cts_client(
        {job_id: (200, job_payload)},
        exit_codes={job_id: [0] * num_containers},
    ) as client:
        result = collect_single_job(client, job_id, req)

    assert isinstance(result, CollectedJobResult)
    assert result.files_copied == len(expected_files)
    assert result.files_skipped_existing == 0
    assert result.logs_saved == expected_logs
    assert result.source_deleted is False
    assert result.warnings == ()

    for rel in expected_files:
        assert get_object_bytes(f"{DEST_URI}/{job_id}/output/{rel}") == f"data-{rel}".encode()
        assert object_exists(f"{CTS_BUCKET}/out/{job_id}/{rel}")

    job_doc = json.loads(get_object_bytes(f"{DEST_URI}/{job_id}/cts_job.json").decode("utf-8"))
    assert job_doc["exit_codes"] == [0] * num_containers
    assert job_doc["job"]["id"] == job_id
    assert "collected_at" in job_doc

    for cid in range(num_containers):
        assert (
            get_object_bytes(f"{DEST_URI}/{job_id}/cts_logs/container_{cid}_stdout.log")
            == f"{job_id}-c{cid}-stdout\n".encode()
        )
        assert (
            get_object_bytes(f"{DEST_URI}/{job_id}/cts_logs/container_{cid}_stderr.log")
            == f"{job_id}-c{cid}-stderr\n".encode()
        )


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize(
    ("state", "error"),
    [
        pytest.param("job_submitted", None, id="still-running"),
        pytest.param("error", "OOM killed", id="errored"),
        pytest.param("canceled", None, id="canceled"),
    ],
)
def test_collect_single_job_skips_non_complete_jobs(state: str, error: str | None) -> None:
    """Skip non-complete CTS jobs cleanly without writing to lake or deleting CTS source."""
    job_id = f"job-{state}"
    src = f"{CTS_BUCKET}/out/{job_id}/ds/a.parquet"
    _seed_cts_output(src, b"keep-me")
    payload = _build_job_response(job_id, state=state, error=error, outputs=[])
    req = CollectOutputsRequest(job_ids=(job_id,), destination=DEST_URI, delete_source=True)

    with _mock_cts_client({job_id: (200, payload)}) as client:
        result = collect_single_job(client, job_id, req)

    assert result == SkippedJobResult(job_id=job_id, state=state, error=error)
    assert object_exists(src)
    assert not object_exists(f"{DEST_URI}/{job_id}/cts_job.json")


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize(
    ("delete_source", "dry_run", "log_override", "expect_deleted", "expect_copied", "expect_warning"),
    [
        pytest.param(True, False, None, True, 1, None, id="delete-after-verified-copy"),
        pytest.param(False, False, None, False, 1, None, id="preserve-without-flag"),
        pytest.param(True, True, None, False, 0, None, id="dry-run-no-writes-or-deletes"),
        pytest.param(
            True,
            False,
            (404, json.dumps({"error": {"appcode": 40070, "message": "No logs"}}).encode("utf-8")),
            True,
            1,
            "Logs not found",
            id="missing-logs-40070-still-deletes",
        ),
        pytest.param(
            True,
            False,
            (403, json.dumps({"error": {"appcode": 20000, "message": "Forbidden"}}).encode("utf-8")),
            False,
            1,
            BLOCKED_LOG_DELETE_WARNING,
            id="blocking-log-error-prevents-delete",
        ),
    ],
)
def test_collect_single_job_delete_source_and_dry_run_gates(
    delete_source: bool,
    dry_run: bool,
    log_override: tuple[int, bytes] | None,
    *,
    expect_deleted: bool,
    expect_copied: int,
    expect_warning: str | None,
) -> None:
    """Enforce explicit delete-source, dry-run, and blocking-log safety gates."""
    job_id = "job-gate"
    src = f"{CTS_BUCKET}/out/{job_id}/report.txt"
    crc = _seed_cts_output(src, b"status: completed\n")
    payload = _build_job_response(job_id, outputs=[{"file": src, "crc64nvme": crc}])
    req = CollectOutputsRequest(job_ids=(job_id,), destination=DEST_URI, delete_source=delete_source, dry_run=dry_run)
    logs = {(job_id, 0, False): log_override} if log_override is not None else {}

    with _mock_cts_client({job_id: (200, payload)}, logs=logs) as client:
        result = collect_single_job(client, job_id, req)

    assert isinstance(result, CollectedJobResult)
    assert result.files_copied == expect_copied
    assert result.source_deleted is expect_deleted
    assert object_exists(src) is (not expect_deleted)
    if expect_warning is not None:
        assert any(expect_warning in warning for warning in result.warnings)


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_collect_single_job_is_idempotent_on_matching_destination_crc() -> None:
    """Skip copying files whose destination CRC64NVME already matches expected digest."""
    job_id = "job-idem"
    src = f"{CTS_BUCKET}/out/{job_id}/report.txt"
    crc = _seed_cts_output(src, b"status: completed\n")
    payload = _build_job_response(job_id, outputs=[{"file": src, "crc64nvme": crc}])
    req = CollectOutputsRequest(job_ids=(job_id,), destination=DEST_URI)

    with _mock_cts_client({job_id: (200, payload)}) as client:
        first = collect_single_job(client, job_id, req)
        second = collect_single_job(client, job_id, req)

    assert isinstance(first, CollectedJobResult)
    assert first.files_copied == 1
    assert first.files_skipped_existing == 0
    assert isinstance(second, CollectedJobResult)
    assert second.files_copied == 0
    assert second.files_skipped_existing == 1


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
@pytest.mark.parametrize(
    ("setup_case", "expected_match"),
    [
        pytest.param("not-found", "No such job", id="job-not-found-40040"),
        pytest.param("empty-outputs", "missing output files", id="empty-outputs"),
        pytest.param("count-mismatch", "output_file_count=5", id="output-count-mismatch"),
        pytest.param("missing-source-crc", "missing ChecksumCRC64NVME", id="missing-source-crc"),
        pytest.param("source-crc-mismatch", "Source CRC64NVME mismatch", id="source-crc-mismatch"),
    ],
)
def test_collect_single_job_failure_cases(
    monkeypatch: pytest.MonkeyPatch,
    setup_case: str,
    expected_match: str,
) -> None:
    """Return FailedJobResult for CTS lookup errors, count mismatches, and missing/mismatched checksums."""
    job_id = "job-fail"
    src = f"{CTS_BUCKET}/out/{job_id}/part.parquet"
    real_crc = _seed_cts_output(src, b"parquet-bytes")

    if setup_case == "not-found":
        jobs: dict[str, tuple[int, dict[str, Any]]] = {}
    elif setup_case == "empty-outputs":
        jobs = {job_id: (200, _build_job_response(job_id, outputs=[]))}
    elif setup_case == "count-mismatch":
        jobs = {
            job_id: (
                200,
                _build_job_response(job_id, outputs=[{"file": src, "crc64nvme": real_crc}], output_file_count=5),
            )
        }
    elif setup_case == "missing-source-crc":
        monkeypatch.setattr(collect, "get_object_crc64nvme", lambda _path: None)
        jobs = {job_id: (200, _build_job_response(job_id, outputs=[{"file": src, "crc64nvme": real_crc}]))}
    else:
        jobs = {job_id: (200, _build_job_response(job_id, outputs=[{"file": src, "crc64nvme": "WRONGLENGTH="}]))}

    req = CollectOutputsRequest(job_ids=(job_id,), destination=DEST_URI, delete_source=True)
    with _mock_cts_client(jobs) as client:
        result = collect_single_job(client, job_id, req)

    assert isinstance(result, FailedJobResult)
    assert result.job_id == job_id
    assert expected_match in result.error
    assert object_exists(src)


@pytest.mark.s3
def test_collect_single_job_continues_copying_on_timeout_and_recovers_on_retry(
    mock_s3_client: S3Client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Copy remaining files when one times out, preserve sources, and complete cleanly on retry."""
    job_id = "job-partial-timeout"
    files = ["part_a.parquet", "part_b.parquet"]
    outputs: list[dict[str, str]] = []
    for rel in files:
        src = f"{CTS_BUCKET}/out/{job_id}/{rel}"
        crc = _seed_cts_output(src, f"payload-{rel}".encode())
        outputs.append({"file": src, "crc64nvme": crc})

    payload = _build_job_response(job_id, outputs=outputs)
    real_copy_object = mock_s3_client.copy_object

    def _timeout_on_part_a(**kwargs: str | dict[str, str]) -> object:
        if str(kwargs.get("Key", "")).endswith("part_a.parquet"):
            raise ReadTimeoutError(endpoint_url="http://localhost:9000")
        return real_copy_object(**kwargs)  # pyright: ignore[reportArgumentType]

    monkeypatch.setattr(mock_s3_client, "copy_object", _timeout_on_part_a)
    first_req = CollectOutputsRequest(job_ids=(job_id,), destination=DEST_URI, delete_source=True)
    with _mock_cts_client({job_id: (200, payload)}) as client:
        first_result = collect_single_job(client, job_id, first_req)

    assert isinstance(first_result, FailedJobResult)
    assert "Failed transferring 1 of 2 output file(s)" in first_result.error
    assert "part_a.parquet" in first_result.error
    assert object_exists(f"{DEST_URI}/{job_id}/output/part_b.parquet")
    assert not object_exists(f"{DEST_URI}/{job_id}/output/part_a.parquet")
    assert not object_exists(f"{DEST_URI}/{job_id}/cts_job.json")
    assert object_exists(f"{CTS_BUCKET}/out/{job_id}/part_a.parquet")
    assert object_exists(f"{CTS_BUCKET}/out/{job_id}/part_b.parquet")

    monkeypatch.setattr(mock_s3_client, "copy_object", real_copy_object)
    with _mock_cts_client({job_id: (200, payload)}) as client:
        retry_result = collect_single_job(client, job_id, first_req)

    assert isinstance(retry_result, CollectedJobResult)
    assert retry_result.files_copied == 1
    assert retry_result.files_skipped_existing == 1
    assert retry_result.logs_saved == LOGS_PER_SINGLE_CONTAINER
    assert retry_result.logs_skipped_existing == 0
    assert retry_result.source_deleted is True
    assert get_object_bytes(f"{DEST_URI}/{job_id}/output/part_a.parquet") == b"payload-part_a.parquet"
    assert get_object_bytes(f"{DEST_URI}/{job_id}/output/part_b.parquet") == b"payload-part_b.parquet"
    assert object_exists(f"{DEST_URI}/{job_id}/cts_job.json")
    assert not object_exists(f"{CTS_BUCKET}/out/{job_id}/part_a.parquet")
    assert not object_exists(f"{CTS_BUCKET}/out/{job_id}/part_b.parquet")


@pytest.mark.s3
@pytest.mark.parametrize(
    ("failure_stage", "expected_error_substr"),
    [
        pytest.param("head-timeout", "Read timeout on endpoint URL", id="head-object-read-timeout"),
        pytest.param("metadata-put-error", "InternalError", id="metadata-put-client-error"),
    ],
)
def test_collect_single_job_returns_failed_result_on_s3_staging_or_metadata_errors(
    mock_s3_client: S3Client,
    monkeypatch: pytest.MonkeyPatch,
    failure_stage: str,
    expected_error_substr: str,
) -> None:
    """Convert S3 ReadTimeoutError and ClientError during staging or metadata upload into FailedJobResult."""
    job_id = "job-s3-err"
    src = f"{CTS_BUCKET}/out/{job_id}/part.parquet"
    crc = _seed_cts_output(src, b"data")
    payload = _build_job_response(job_id, outputs=[{"file": src, "crc64nvme": crc}])

    if failure_stage == "head-timeout":
        real_head = mock_s3_client.head_object

        def _timeout_head(**kwargs: str) -> object:
            if kwargs.get("Bucket") == CTS_BUCKET:
                raise ReadTimeoutError(endpoint_url="http://localhost:9000")
            return real_head(**kwargs)  # pyright: ignore[reportArgumentType]

        monkeypatch.setattr(mock_s3_client, "head_object", _timeout_head)
    else:
        real_put = mock_s3_client.put_object

        def _error_put(**kwargs: str | bytes) -> object:
            if str(kwargs.get("Key", "")).endswith("cts_job.json"):
                raise ClientError({"Error": {"Code": "InternalError", "Message": "S3 timeout"}}, "PutObject")
            return real_put(**kwargs)  # pyright: ignore[reportArgumentType]

        monkeypatch.setattr(mock_s3_client, "put_object", _error_put)

    req = CollectOutputsRequest(job_ids=(job_id,), destination=DEST_URI, delete_source=True)
    with _mock_cts_client({job_id: (200, payload)}) as client:
        result = collect_single_job(client, job_id, req)

    monkeypatch.undo()
    assert isinstance(result, FailedJobResult)
    assert expected_error_substr in result.error
    assert object_exists(src)


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_collect_single_job_skips_already_saved_logs_on_retry() -> None:
    """Skip downloading and uploading container logs that already exist in destination S3."""
    job_id = "job-logs-retry"
    src = f"{CTS_BUCKET}/out/{job_id}/report.txt"
    crc = _seed_cts_output(src, b"status: completed\n")
    put_object_bytes(b"existing-stdout\n", f"{DEST_URI}/{job_id}/cts_logs/container_0_stdout.log")
    put_object_bytes(b"existing-stderr\n", f"{DEST_URI}/{job_id}/cts_logs/container_0_stderr.log")
    payload = _build_job_response(job_id, outputs=[{"file": src, "crc64nvme": crc}])
    req = CollectOutputsRequest(job_ids=(job_id,), destination=DEST_URI, delete_source=False)

    failing_logs = {
        (job_id, 0, False): (500, b'{"error": {"message": "should not be requested"}}'),
        (job_id, 0, True): (500, b'{"error": {"message": "should not be requested"}}'),
    }
    with _mock_cts_client({job_id: (200, payload)}, logs=failing_logs) as client:
        result = collect_single_job(client, job_id, req)

    assert isinstance(result, CollectedJobResult)
    assert result.logs_saved == 0
    assert result.logs_skipped_existing == LOGS_PER_SINGLE_CONTAINER
    assert result.warnings == ()


@pytest.mark.s3
def test_collect_single_job_log_exists_check_error_blocks_delete_source(
    mock_s3_client: S3Client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Block source deletion when checking existing destination logs raises an S3 timeout or error."""
    job_id = "job-log-check-err"
    src = f"{CTS_BUCKET}/out/{job_id}/report.txt"
    crc = _seed_cts_output(src, b"status: completed\n")
    payload = _build_job_response(job_id, outputs=[{"file": src, "crc64nvme": crc}])
    real_head = mock_s3_client.head_object

    def _log_check_timeout(**kwargs: str) -> object:
        if "cts_logs/" in str(kwargs.get("Key", "")):
            raise ReadTimeoutError(endpoint_url="http://localhost:9000")
        return real_head(**kwargs)  # pyright: ignore[reportArgumentType]

    monkeypatch.setattr(mock_s3_client, "head_object", _log_check_timeout)
    req = CollectOutputsRequest(job_ids=(job_id,), destination=DEST_URI, delete_source=True)
    with _mock_cts_client({job_id: (200, payload)}) as client:
        result = collect_single_job(client, job_id, req)

    assert isinstance(result, CollectedJobResult)
    assert result.source_deleted is False
    assert any("Failed checking container" in warning for warning in result.warnings)
    assert BLOCKED_LOG_DELETE_WARNING in result.warnings
    assert object_exists(src)


@pytest.mark.s3
def test_collect_single_job_delete_source_s3_error_warns_without_failing(
    mock_s3_client: S3Client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Record a warning and preserve CollectedJobResult when source deletion times out."""
    job_id = "job-delete-timeout"
    src = f"{CTS_BUCKET}/out/{job_id}/report.txt"
    crc = _seed_cts_output(src, b"status: completed\n")
    payload = _build_job_response(job_id, outputs=[{"file": src, "crc64nvme": crc}])

    def _delete_timeout(**_kwargs: object) -> object:
        raise ReadTimeoutError(endpoint_url="http://localhost:9000")

    monkeypatch.setattr(mock_s3_client, "delete_objects", _delete_timeout)
    req = CollectOutputsRequest(job_ids=(job_id,), destination=DEST_URI, delete_source=True)
    with _mock_cts_client({job_id: (200, payload)}) as client:
        result = collect_single_job(client, job_id, req)

    assert isinstance(result, CollectedJobResult)
    assert result.source_deleted is False
    assert any(f"Failed deleting objects in {CTS_BUCKET}" in warning for warning in result.warnings)
    assert object_exists(src)


@pytest.mark.s3
@pytest.mark.usefixtures("mock_s3_client")
def test_run_collect_outputs_continues_batch_across_collected_skipped_and_failed() -> None:
    """Continue processing remaining jobs in a batch when one job is skipped or fails."""
    good_src = f"{CTS_BUCKET}/out/job-good/report.txt"
    good_crc = _seed_cts_output(good_src, b"status: completed\n")
    jobs = {
        "job-good": (200, _build_job_response("job-good", outputs=[{"file": good_src, "crc64nvme": good_crc}])),
        "job-pending": (200, _build_job_response("job-pending", state="job_submitted", outputs=[])),
    }
    request = CollectOutputsRequest(job_ids=("job-missing", "job-pending", "job-good"), destination=DEST_URI)

    with _mock_cts_client(jobs) as client:
        report = run_collect_outputs(client, request)

    assert [c.job_id for c in report.collected_jobs] == ["job-good"]
    assert [s.job_id for s in report.skipped_jobs] == ["job-pending"]
    assert [f.job_id for f in report.failed_jobs] == ["job-missing"]


@pytest.mark.parametrize(
    "field_name",
    ["files_copied", "files_skipped_existing", "logs_saved", "logs_skipped_existing"],
    ids=["files_copied", "files_skipped_existing", "logs_saved", "logs_skipped_existing"],
)
def test_collected_job_result_rejects_negative_counts(field_name: str) -> None:
    """Reject negative file and log counters on CollectedJobResult."""
    kwargs: dict[str, Any] = {
        "job_id": "job-1",
        "dest_prefix": f"{DEST_URI}/job-1",
        "files_copied": 0,
        "files_skipped_existing": 0,
        "logs_saved": 0,
        "source_deleted": False,
        field_name: -1,
    }
    with pytest.raises(ValidationError, match="greater than or equal to 0"):
        CollectedJobResult(**kwargs)
