"""Unit tests for ``cdm_data_loaders.cli.cts_reconcile_upload``."""

import json
from pathlib import Path
from typing import Any, Final

import pytest
from pydantic import ValidationError

from cdm_data_loaders.cli.cts_reconcile_upload import (
    CtsReconcileUploadSettings,
    cli,
    reconcile_and_upload,
)
from cdm_data_loaders.core.cts.reconcile import PreflightReport, ReconcileUploadRequest, ReconciliationReport
from cdm_data_loaders.utils.iceberg.ingest import TableRegistrationResult, WriteMode

EXPECTED_SNAPSHOT_ID: Final[int] = 42


@pytest.mark.parametrize(
    ("kwargs", "expected_write_mode", "expected_ingest_type", "expected_catalog", "expected_dry_run"),
    [
        pytest.param(
            {
                "cts_output_dir": "s3://cdm-lake/datasets/uniprot/cts_output",
                "namespace": "uniprot",
            },
            WriteMode.APPEND,
            None,
            "polaris",
            False,
            id="defaults",
        ),
        pytest.param(
            {
                "cts_output_dir": "s3a://cdm-lake/datasets/uniprot/cts_output",
                "namespace": "uniprot_cdm",
                "write_mode": "overwrite",
                "ingest_type": "uniprot_cdm",
                "catalog": "refdata",
                "dry_run": True,
            },
            WriteMode.OVERWRITE,
            "uniprot_cdm",
            "refdata",
            True,
            id="custom-overrides",
        ),
    ],
)
def test_settings_defaults_and_overrides(
    kwargs: dict[str, Any],
    expected_write_mode: WriteMode,
    expected_ingest_type: str | None,
    expected_catalog: str,
    *,
    expected_dry_run: bool,
) -> None:
    """Verify CtsReconcileUploadSettings defaults and custom overrides."""
    settings = CtsReconcileUploadSettings(**kwargs)
    assert settings.cts_output_dir == kwargs["cts_output_dir"]
    assert settings.namespace == kwargs["namespace"]
    assert settings.write_mode == expected_write_mode
    assert settings.ingest_type == expected_ingest_type
    assert settings.catalog == expected_catalog
    assert settings.dry_run is expected_dry_run


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        pytest.param(
            {"cts_output_dir": "/var/data/cts_output", "namespace": "ns"},
            "String should match pattern",
            id="non-s3-output-dir",
        ),
        pytest.param(
            {"cts_output_dir": "s3://cdm-lake/out", "namespace": "ns", "ingest_type": "unknown_ingest"},
            "Input should be",
            id="unknown-ingest-type",
        ),
        pytest.param(
            {"cts_output_dir": "s3://cdm-lake/out", "namespace": "ns", "write_mode": "upsert"},
            "Input should be 'append' or 'overwrite'",
            id="invalid-write-mode",
        ),
    ],
)
def test_settings_rejects_invalid_inputs(kwargs: dict[str, Any], match: str) -> None:
    """Reject non-S3 output URIs, unknown ingest types, and unsupported write modes."""
    with pytest.raises(ValidationError, match=match):
        CtsReconcileUploadSettings(**kwargs)


def _stub_reconcile_report() -> ReconciliationReport:
    """Build a synthetic ReconciliationReport for CLI wrapper tests."""
    return ReconciliationReport(
        cts_output_dir="s3://cdm-lake/out",
        namespace=("uniprot_idmapping",),
        write_mode=WriteMode.APPEND,
        dry_run=False,
        preflight=PreflightReport(
            jobs_checked=1,
            passed=True,
            total_warnings=0,
            total_rejected_files=0,
            job_summaries=(),
        ),
        tables_registered=(
            TableRegistrationResult(
                table_identifier=("uniprot_idmapping", "id_mapping"),
                table_location="s3a://cdm-lake/tenant-sql-warehouse/polaris/iceberg/uniprot_idmapping/id_mapping",
                write_mode=WriteMode.APPEND,
                files_registered=1,
                snapshot_id=EXPECTED_SNAPSHOT_ID,
                file_uris=(
                    "s3a://cdm-lake/tenant-sql-warehouse/polaris/iceberg/uniprot_idmapping/id_mapping/data/a.parquet",
                ),
            ),
        ),
        load_info_registration=None,
        skipped_dlt_dirs=(),
        rejected_files_by_job={"job-1": 0},
    )


def test_main_emits_json_and_report_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Execute CLI main(), write --report-out, print JSON report, and return exit code 0."""
    stub_report = _stub_reconcile_report()
    captured_requests: list[ReconcileUploadRequest] = []

    def _fake_run(request: ReconcileUploadRequest) -> ReconciliationReport:
        captured_requests.append(request)
        return stub_report

    monkeypatch.setattr("cdm_data_loaders.cli.cts_reconcile_upload.run_reconcile_upload", _fake_run)
    report_path = tmp_path / "reports" / "reconcile.json"

    exit_code = cli.main(
        [
            "--cts-output-dir",
            "s3://cdm-lake/out",
            "--namespace",
            "uniprot_idmapping",
            "--ingest-type",
            "uniprot_idmapping",
            "--write-mode",
            "append",
            "--report-out",
            str(report_path),
        ]
    )
    assert exit_code == 0
    assert len(captured_requests) == 1
    assert captured_requests[0].ingest_type == "uniprot_idmapping"

    stdout_payload = json.loads(capsys.readouterr().out)
    file_payload = json.loads(report_path.read_text(encoding="utf-8"))
    assert stdout_payload == file_payload
    assert stdout_payload["tables_registered"][0]["snapshot_id"] == EXPECTED_SNAPSHOT_ID


def test_reconcile_and_upload_forwards_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Forward validated settings from reconcile_and_upload() to run_reconcile_upload()."""
    stub_report = _stub_reconcile_report()
    monkeypatch.setattr("cdm_data_loaders.cli.cts_reconcile_upload.run_reconcile_upload", lambda _req: stub_report)

    direct = reconcile_and_upload(
        CtsReconcileUploadSettings(
            cts_output_dir="s3://cdm-lake/out",
            namespace="uniprot_idmapping",
        )  # pyright: ignore[reportCallIssue]
    )
    assert direct == stub_report
