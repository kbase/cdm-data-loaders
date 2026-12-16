"""Unit tests for ``cdm_data_loaders.cli.cts_collect_outputs``."""

import json
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Final

import pytest
from pydantic import SecretStr, ValidationError

from cdm_data_loaders.cli.cts_collect_outputs import (
    CtsCollectOutputsSettings,
    cli,
    collect_outputs,
)
from cdm_data_loaders.core.cts.collect import (
    CollectedJobResult,
    CollectionReport,
    CollectOutputsRequest,
    FailedJobResult,
    SkippedJobResult,
)
from tests.helpers.fixtures_cts import TEST_CTS_BEARER_VAL as TEST_BEARER_VAL

DEST_URI: Final[str] = "s3://cdm-lake/datasets/uniprot/cts_output"


@pytest.mark.parametrize(
    ("kwargs", "expected_ids", "expected_delete", "expected_dry_run"),
    [
        pytest.param(
            {"job_id": ("job-1",), "destination": DEST_URI},
            ("job-1",),
            False,
            False,
            id="defaults-single-job",
        ),
        pytest.param(
            {
                "job_id": ("job-1", "job-2"),
                "destination": "s3a://cdm-lake/datasets/uniprot/cts_output",
                "delete_source": True,
                "dry_run": True,
                "cts_url": "https://berdl.kbase.us/apis/cts",
            },
            ("job-1", "job-2"),
            True,
            True,
            id="custom-overrides",
        ),
    ],
)
def test_settings_defaults_and_overrides(
    tmp_path: Path,
    kwargs: dict[str, Any],
    expected_ids: tuple[str, ...],
    *,
    expected_delete: bool,
    expected_dry_run: bool,
) -> None:
    """Verify CtsCollectOutputsSettings defaults and custom overrides."""
    resolved_kwargs = dict(kwargs)
    if resolved_kwargs.pop("use_retry_report", False):
        report_file = tmp_path / "prior_report.json"
        report_file.write_text("{}", encoding="utf-8")
        resolved_kwargs["retry_report"] = report_file

    settings = CtsCollectOutputsSettings(**resolved_kwargs)
    assert settings.job_id == expected_ids
    assert settings.destination == resolved_kwargs.get("destination")
    assert settings.delete_source is expected_delete
    assert settings.dry_run is expected_dry_run


@pytest.mark.parametrize(
    ("kwargs", "expected_cts_timeout", "expected_s3_timeout"),
    [
        pytest.param(
            {"job_id": ("job-1",), "destination": DEST_URI},
            None,
            None,
            id="default-timeouts-none",
        ),
        pytest.param(
            {"job_id": ("job-1",), "destination": DEST_URI, "cts_timeout": 45.0, "s3_timeout": 300.0},
            45.0,
            300.0,
            id="explicit-timeouts",
        ),
    ],
)
def test_settings_timeouts_and_retry_report_without_destination(
    tmp_path: Path,
    kwargs: dict[str, Any],
    expected_cts_timeout: float | None,
    expected_s3_timeout: float | None,
) -> None:
    """Verify timeout settings and allowing omitted destination when retry_report is provided."""
    settings = CtsCollectOutputsSettings(**kwargs)
    assert settings.cts_timeout == expected_cts_timeout
    assert settings.s3_timeout == expected_s3_timeout

    report_path = tmp_path / "report.json"
    report_path.write_text("{}", encoding="utf-8")
    retry_settings = CtsCollectOutputsSettings(retry_report=report_path)  # pyright: ignore[reportCallIssue]
    assert retry_settings.retry_report == report_path
    assert retry_settings.destination is None


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        pytest.param(
            {"destination": DEST_URI},
            "Provide at least one --job-id, --jobs-file, or --retry-report",
            id="no-job-sources",
        ),
        pytest.param(
            {"job_id": ("job-1",)},
            "Provide --destination unless --retry-report is specified",
            id="missing-destination-without-retry-report",
        ),
        pytest.param(
            {"job_id": ("job-1",), "destination": "/local/cts_output"}, "String should match pattern", id="non-s3-dest"
        ),
        pytest.param(
            {"job_id": ("job-1",), "destination": DEST_URI, "cts_url": "not-a-url"},
            "valid URL",
            id="invalid-cts-url",
        ),
        pytest.param(
            {"jobs_file": Path("/nonexistent/jobs.txt"), "destination": DEST_URI},
            "Path does not point to a file",
            id="nonexistent-jobs-file",
        ),
        pytest.param(
            {"retry_report": Path("/nonexistent/report.json")},
            "Path does not point to a file",
            id="nonexistent-retry-report",
        ),
        pytest.param(
            {"job_id": ("job-1",), "destination": DEST_URI, "cts_timeout": 0},
            "greater than 0",
            id="non-positive-cts-timeout",
        ),
        pytest.param(
            {"job_id": ("job-1",), "destination": DEST_URI, "s3_timeout": -10},
            "greater than 0",
            id="non-positive-s3-timeout",
        ),
    ],
)
def test_settings_rejects_invalid_inputs(kwargs: dict[str, Any], match: str) -> None:
    """Reject missing job sources, non-S3 destinations, invalid CTS URLs, and missing jobs files."""
    with pytest.raises(ValidationError, match=match):
        CtsCollectOutputsSettings(**kwargs)


@pytest.mark.parametrize(
    ("failed_jobs", "expected_exit_code"),
    [
        pytest.param((), 0, id="exit-0-when-no-failures"),
        pytest.param((FailedJobResult(job_id="job-bad", error="not found"),), 1, id="exit-1-on-failed-job"),
    ],
)
def test_main_writes_report_prints_json_and_sets_exit_code(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    failed_jobs: tuple[FailedJobResult, ...],
    expected_exit_code: int,
) -> None:
    """Emit CollectionReport JSON without leaking token, write --report-out, and set exit code from failed_jobs."""
    stub_report = CollectionReport(
        destination=DEST_URI,
        delete_source=False,
        dry_run=False,
        collected_jobs=(
            CollectedJobResult(
                job_id="job-1",
                dest_prefix=f"{DEST_URI}/job-1",
                files_copied=2,
                files_skipped_existing=0,
                logs_saved=2,
                source_deleted=False,
            ),
        ),
        skipped_jobs=(SkippedJobResult(job_id="job-2", state="job_submitted"),),
        failed_jobs=failed_jobs,
    )
    captured: list[CollectOutputsRequest] = []

    def _fake_run(_client: object, request: CollectOutputsRequest) -> CollectionReport:
        captured.append(request)
        return stub_report

    monkeypatch.setattr("cdm_data_loaders.cli.cts_collect_outputs.run_collect_outputs", _fake_run)
    report_path = tmp_path / "reports" / "collect.json"
    jobs_file = tmp_path / "jobs.txt"
    jobs_file.write_text("job-2\njob-1\n", encoding="utf-8")

    exit_code = cli.main(
        [
            "--job-id",
            "job-1",
            "--jobs-file",
            str(jobs_file),
            "--destination",
            DEST_URI,
            "--token",
            TEST_BEARER_VAL,
            "--report-out",
            str(report_path),
        ]
    )

    assert exit_code == expected_exit_code
    assert captured[0].job_ids == ("job-1", "job-2")
    raw_out = capsys.readouterr().out
    assert TEST_BEARER_VAL not in raw_out
    assert json.loads(raw_out) == json.loads(report_path.read_text(encoding="utf-8"))


def test_collect_outputs_programmatic_wrapper(monkeypatch: pytest.MonkeyPatch) -> None:
    """Invoke collect_outputs() directly with validated settings."""
    stub_report = CollectionReport(
        destination=DEST_URI,
        delete_source=False,
        dry_run=True,
        collected_jobs=(),
        skipped_jobs=(),
        failed_jobs=(),
    )
    monkeypatch.setattr("cdm_data_loaders.cli.cts_collect_outputs.run_collect_outputs", lambda _c, _r: stub_report)
    settings = CtsCollectOutputsSettings(
        job_id=("job-1",),
        destination=DEST_URI,
        token=SecretStr(TEST_BEARER_VAL),
        dry_run=True,
    )  # pyright: ignore[reportCallIssue]
    assert collect_outputs(settings) == stub_report


@pytest.mark.parametrize(
    ("report_delete_source", "extra_cli_args", "expected_job_ids", "expected_dest", "expected_delete"),
    [
        pytest.param(
            True,
            [],
            ("job-failed-1", "job-failed-2"),
            DEST_URI,
            True,
            id="inherits-destination-and-delete-source-true",
        ),
        pytest.param(
            False,
            [],
            ("job-failed-1", "job-failed-2"),
            DEST_URI,
            False,
            id="inherits-destination-and-delete-source-false",
        ),
        pytest.param(
            True,
            ["--destination", "s3://cdm-lake/override", "--no-delete-source"],
            ("job-failed-1", "job-failed-2"),
            "s3://cdm-lake/override",
            False,
            id="overrides-destination-and-no-delete-source",
        ),
        pytest.param(
            False,
            ["--delete-source", "--job-id", "job-extra"],
            ("job-extra", "job-failed-1", "job-failed-2"),
            DEST_URI,
            True,
            id="overrides-delete-source-and-adds-job-id",
        ),
    ],
)
def test_main_retry_report_inheritance_and_overrides(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    report_delete_source: bool,
    extra_cli_args: list[str],
    expected_job_ids: tuple[str, ...],
    expected_dest: str,
    *,
    expected_delete: bool,
) -> None:
    """Retry failed_jobs from --retry-report, inheriting destination and delete_source unless overridden."""
    prior_report = CollectionReport(
        destination=DEST_URI,
        delete_source=report_delete_source,
        dry_run=False,
        collected_jobs=(),
        skipped_jobs=(),
        failed_jobs=(
            FailedJobResult(job_id="job-failed-1", error="Read timeout"),
            FailedJobResult(job_id="job-failed-2", error="ClientError"),
        ),
    )
    report_file = tmp_path / "prior_collect.json"
    report_file.write_text(prior_report.model_dump_json(), encoding="utf-8")

    captured: list[CollectOutputsRequest] = []
    stub_report = CollectionReport(
        destination=expected_dest,
        delete_source=expected_delete,
        dry_run=False,
        collected_jobs=(),
        skipped_jobs=(),
        failed_jobs=(),
    )

    def _fake_run(_client: object, request: CollectOutputsRequest) -> CollectionReport:
        captured.append(request)
        return stub_report

    monkeypatch.setattr("cdm_data_loaders.cli.cts_collect_outputs.run_collect_outputs", _fake_run)
    exit_code = cli.main(["--retry-report", str(report_file), "--token", TEST_BEARER_VAL, *extra_cli_args])

    assert exit_code == 0
    assert captured[0].job_ids == expected_job_ids
    assert captured[0].destination == expected_dest
    assert captured[0].delete_source is expected_delete


def test_main_forwards_cts_and_s3_timeouts(monkeypatch: pytest.MonkeyPatch) -> None:
    """Forward --cts-timeout and --s3-timeout CLI options to CTS and S3 client helpers."""
    seen_cts_timeouts: list[float | None] = []
    seen_s3_timeouts: list[float | None] = []
    stub_report = CollectionReport(
        destination=DEST_URI,
        delete_source=False,
        dry_run=False,
        collected_jobs=(),
        skipped_jobs=(),
        failed_jobs=(),
    )

    @contextmanager
    def _fake_s3_ctx(*, read_timeout: float | None = None, connect_timeout: float | None = None) -> Iterator[None]:
        _ = connect_timeout
        seen_s3_timeouts.append(read_timeout)
        yield

    @contextmanager
    def _fake_cts_client(_token: object, _url: object, *, timeout: float | None = None) -> Iterator[object]:
        seen_cts_timeouts.append(timeout)
        yield object()

    monkeypatch.setattr("cdm_data_loaders.cli.cts_collect_outputs.configured_s3_client", _fake_s3_ctx)
    monkeypatch.setattr("cdm_data_loaders.cli.cts_collect_outputs.connect_cts_client", _fake_cts_client)
    monkeypatch.setattr("cdm_data_loaders.cli.cts_collect_outputs.run_collect_outputs", lambda _c, _r: stub_report)

    exit_code = cli.main(
        [
            "--job-id",
            "job-1",
            "--destination",
            DEST_URI,
            "--cts-timeout",
            "45",
            "--s3-timeout",
            "300",
        ]
    )

    assert exit_code == 0
    assert seen_cts_timeouts == [45.0]
    assert seen_s3_timeouts == [300.0]
