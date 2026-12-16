"""Unit tests for ``cdm_data_loaders.cli.cts_ingest_submit``."""

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final

import pytest
from pydantic import ValidationError

from cdm_data_loaders.cli.cts_ingest_submit import (
    CtsIngestSubmitSettings,
    cli,
    submit_ingest,
)
from cdm_data_loaders.core.cts.submit import (
    DEFAULT_CLUSTER,
    DEFAULT_MAX_FILES_PER_CHUNK,
    FailedChunkEntry,
    IngestSubmitRequest,
    SubmissionManifest,
    SubmittedJobEntry,
)

CTS_INPUT_URI: Final[str] = "s3://cts/ingest_staging"
CTS_OUTPUT_URI: Final[str] = "s3://cts/ingest_output"
TEST_IMAGE: Final[str] = "ghcr.io/kbase/cdm-data-loaders:0.1.14"
TEST_RUN_ID: Final[str] = "20261215T060000Z_deadbeef"
CUSTOM_MAX_FILES: Final[int] = 250
CUSTOM_CONTAINERS: Final[int] = 4
CUSTOM_CPUS: Final[int] = 8


@pytest.mark.parametrize(
    ("kwargs", "expected_cluster", "expected_max_files", "expected_containers"),
    [
        pytest.param(
            {
                "input_dir": "/data/uniprot",
                "ingest_type": "uniprot_cdm",
                "cts_input_dir": CTS_INPUT_URI,
                "cts_output_dir": CTS_OUTPUT_URI,
                "image": TEST_IMAGE,
            },
            DEFAULT_CLUSTER,
            DEFAULT_MAX_FILES_PER_CHUNK,
            1,
            id="defaults",
        ),
        pytest.param(
            {
                "input_dir": "s3://cdm-lake/raw/pubmed",
                "ingest_type": "pubmed",
                "cts_input_dir": CTS_INPUT_URI,
                "cts_output_dir": CTS_OUTPUT_URI,
                "image": TEST_IMAGE,
                "cluster": "kbase",
                "max_files_per_chunk": CUSTOM_MAX_FILES,
                "num_containers": CUSTOM_CONTAINERS,
                "cpus": CUSTOM_CPUS,
                "dry_run": True,
            },
            "kbase",
            CUSTOM_MAX_FILES,
            CUSTOM_CONTAINERS,
            id="custom-overrides",
        ),
    ],
)
def test_settings_defaults_and_overrides(
    kwargs: dict[str, Any],
    expected_cluster: str,
    expected_max_files: int,
    expected_containers: int,
) -> None:
    """Verify CtsIngestSubmitSettings defaults and custom overrides."""
    settings = CtsIngestSubmitSettings(**kwargs)
    assert settings.cluster == expected_cluster
    assert settings.max_files_per_chunk == expected_max_files
    assert settings.num_containers == expected_containers


@pytest.mark.parametrize(
    ("overrides", "match"),
    [
        pytest.param({"ingest_type": "unknown_type"}, "Input should be", id="unknown-ingest-type"),
        pytest.param({"cts_input_dir": "/local/in"}, "String should match pattern", id="non-s3-cts-input"),
        pytest.param({"cts_output_dir": "/local/out"}, "String should match pattern", id="non-s3-cts-output"),
        pytest.param({"run_id": "../bad"}, "String should match pattern", id="invalid-run-id"),
        pytest.param({"cts_url": "not-a-url"}, "valid URL", id="invalid-cts-url"),
        pytest.param(
            {"dlt_conf_dir": Path("/nonexistent/dlt_conf")}, "Path does not point to a directory", id="missing-dlt-conf"
        ),
        pytest.param({"runtime": 0}, "greater than 0", id="zero-runtime"),
        pytest.param({"file_glob": "../bad/*.xml"}, "relative file pattern", id="invalid-file-glob"),
        pytest.param(
            {"dlt_conf_dir": "__TMP_PATH__", "num_containers": 2},
            "Cannot combine --dlt-conf-dir with --num-containers > 1",
            id="dlt-conf-with-multi-container",
        ),
    ],
)
def test_settings_rejects_invalid_inputs(tmp_path: Path, overrides: dict[str, Any], match: str) -> None:
    """Reject unknown ingest types, non-S3 CTS URIs, bad URLs/globs/runtimes, missing dirs, and incompatible options."""
    resolved_overrides = {key: (tmp_path if val == "__TMP_PATH__" else val) for key, val in overrides.items()}
    params: dict[str, Any] = {
        "input_dir": "/data/uniprot",
        "ingest_type": "uniprot",
        "cts_input_dir": CTS_INPUT_URI,
        "cts_output_dir": CTS_OUTPUT_URI,
        "image": TEST_IMAGE,
        **resolved_overrides,
    }
    with pytest.raises(ValidationError, match=match):
        CtsIngestSubmitSettings(**params)


def test_submit_ingest_dry_run_works_without_token(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Run --dry-run without CTS auth tokens and write SubmissionManifest JSON."""
    monkeypatch.delenv("KBASE_AUTH_TOKEN", raising=False)
    input_dir = tmp_path / "raw"
    input_dir.mkdir()
    (input_dir / "part_01.xml.gz").write_bytes(b"xml")
    manifest_out = tmp_path / "out" / "manifest.json"

    exit_code = cli.main(
        [
            "-i",
            str(input_dir),
            "-t",
            "uniprot",
            "--cts-input-dir",
            CTS_INPUT_URI,
            "--cts-output-dir",
            CTS_OUTPUT_URI,
            "--image",
            TEST_IMAGE,
            "--run-id",
            TEST_RUN_ID,
            "--manifest-out",
            str(manifest_out),
            "--dry-run",
        ]
    )
    assert exit_code == 0
    stdout_payload = json.loads(capsys.readouterr().out)
    file_payload = json.loads(manifest_out.read_text(encoding="utf-8"))
    assert stdout_payload == file_payload
    assert stdout_payload["run_id"] == TEST_RUN_ID
    assert stdout_payload["submitted_jobs"] == []
    assert stdout_payload["failed_chunks"] == []


@pytest.mark.parametrize(
    ("failed_chunks", "expected_exit_code"),
    [
        pytest.param((), 0, id="no-failed-chunks-exits-0"),
        pytest.param(
            (FailedChunkEntry(chunk_index=1, error="CTS error", input_files=("cts/in/b.xml",)),),
            1,
            id="failed-chunk-exits-1",
        ),
    ],
)
def test_main_exit_code_reflects_failed_chunks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failed_chunks: tuple[FailedChunkEntry, ...],
    expected_exit_code: int,
) -> None:
    """Exit 0 when all chunks succeed and 1 when failed_chunks is non-empty."""
    monkeypatch.setenv("KBASE_AUTH_TOKEN", "test-token")
    manifest_out = tmp_path / "manifest.json"
    fake_manifest = SubmissionManifest(
        run_id=TEST_RUN_ID,
        ingest_type="uniprot",
        cli_command="uniprot",
        cluster=DEFAULT_CLUSTER,
        image=TEST_IMAGE,
        cts_input_dir=f"{CTS_INPUT_URI}/{TEST_RUN_ID}",
        cts_output_dir=f"{CTS_OUTPUT_URI}/{TEST_RUN_ID}",
        created_at=datetime.now(UTC),
        submitted_jobs=(
            SubmittedJobEntry(
                job_id="job-000",
                chunk_index=0,
                num_containers=1,
                file_count=1,
                total_bytes=10,
                cts_output_dir=f"{CTS_OUTPUT_URI}/{TEST_RUN_ID}/chunk_000/",
                input_files=("cts/in/a.xml",),
            ),
        ),
        failed_chunks=failed_chunks,
    )

    def _fake_run(cts_client: object, request: IngestSubmitRequest) -> SubmissionManifest:
        assert cts_client is not None
        assert request.ingest_type == "uniprot"
        return fake_manifest

    monkeypatch.setattr("cdm_data_loaders.cli.cts_ingest_submit.run_ingest_submit", _fake_run)
    exit_code = cli.main(
        [
            "-i",
            str(tmp_path),
            "-t",
            "uniprot",
            "--cts-input-dir",
            CTS_INPUT_URI,
            "--cts-output-dir",
            CTS_OUTPUT_URI,
            "--image",
            TEST_IMAGE,
            "--manifest-out",
            str(manifest_out),
        ]
    )
    assert exit_code == expected_exit_code
    assert json.loads(manifest_out.read_text(encoding="utf-8"))["submitted_jobs"][0]["job_id"] == "job-000"


def test_submit_ingest_requires_token_when_not_dry_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """Raise ValueError when running live submission without --token or KBASE_AUTH_TOKEN."""
    monkeypatch.delenv("KBASE_AUTH_TOKEN", raising=False)
    settings = CtsIngestSubmitSettings(
        input_dir="/data/raw",
        ingest_type="uniprot",
        cts_input_dir=CTS_INPUT_URI,
        cts_output_dir=CTS_OUTPUT_URI,
        image=TEST_IMAGE,
    )  # pyright: ignore[reportCallIssue]
    with pytest.raises(ValueError, match="No CTS auth token provided"):
        submit_ingest(settings)
