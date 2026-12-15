"""Unit tests for ``cdm_data_loaders.cli.cts_collect_outputs``."""

import json
from pathlib import Path
from typing import Any, Final

import pytest
from pydantic import SecretStr, ValidationError

from cdm_data_loaders.cli.cts_collect_outputs import (
    CtsCollectOutputsSettings,
    collect_outputs,
    main,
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
    kwargs: dict[str, Any],
    expected_ids: tuple[str, ...],
    *,
    expected_delete: bool,
    expected_dry_run: bool,
) -> None:
    """Verify CtsCollectOutputsSettings defaults and custom overrides."""
    settings = CtsCollectOutputsSettings(**kwargs)
    assert settings.job_id == expected_ids
    assert settings.destination == kwargs["destination"]
    assert settings.delete_source is expected_delete
    assert settings.dry_run is expected_dry_run


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        pytest.param({"destination": DEST_URI}, "Provide at least one --job-id or --jobs-file", id="no-job-sources"),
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

    exit_code = main(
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
    )
    assert collect_outputs(settings) == stub_report
