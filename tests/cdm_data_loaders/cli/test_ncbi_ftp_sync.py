"""Tests for cli.ncbi_ftp_sync — settings and CLI shortcuts."""

import logging
from pathlib import Path
from typing import Final
from unittest.mock import patch

import pytest
from pydantic import ValidationError
from pydantic_settings import CliApp

from cdm_data_loaders.cli.ncbi_ftp_sync import (
    DownloadSettings,
    run_download,
)
from cdm_data_loaders.datasets.ncbi_ftp.constants import FTP_HOST
from cdm_data_loaders.io.cts.models import INPUT_MOUNT, OUTPUT_MOUNT

DEFAULT_THREADS: Final = 4
CUSTOM_THREADS: Final = 8
ALIAS_THREADS: Final = 16
BOUNDARY_MIN: Final = 1
BOUNDARY_MAX: Final = 32
OVER_MAX: Final = 64
CUSTOM_LIMIT: Final = 100
ALIAS_LIMIT: Final = 50

# Settings defaults / all params / aliases

DEFAULT_SETTINGS: Final = {
    "manifest": Path(INPUT_MOUNT) / "transfer_manifest.txt",
    "output_dir": Path(OUTPUT_MOUNT),
    "threads": DEFAULT_THREADS,
    "ftp_host": FTP_HOST,
    "limit": None,
}

ALL_PARAMS_SETTINGS: Final = {
    "manifest": Path("/") / "data" / "my_manifest.txt",
    "output_dir": Path("/") / "data" / "output",
    "threads": CUSTOM_THREADS,
    "ftp_host": "ftp.example.com",
    "limit": CUSTOM_LIMIT,
}

ALIAS_SETTINGS: Final = {
    "manifest": Path("/") / "data" / "m.txt",
    "output_dir": Path("/") / "data" / "o",
    "threads": ALIAS_THREADS,
    "limit": ALIAS_LIMIT,
}

# (kwargs, expected resolved values) — human-readable id per case
SETTINGS_CASES: Final = [
    pytest.param(({}, DEFAULT_SETTINGS), id="defaults"),
    pytest.param((dict(ALL_PARAMS_SETTINGS), ALL_PARAMS_SETTINGS), id="all_params"),
]

invalid_settings = [
    pytest.param({"threads": 0}, id="threads_too_low"),
    pytest.param({"threads": OVER_MAX}, id="threads_too_high"),
    pytest.param({"limit": 0}, id="limit_must_be_positive"),
]


@pytest.mark.parametrize("case", SETTINGS_CASES)
def test_settings_resolve_expected_values(case: tuple) -> None:
    """Defaults and explicit params resolve to the expected settings values."""
    kwargs, expected = case
    s = DownloadSettings(**kwargs)
    for field, expected_value in expected.items():
        assert getattr(s, field) == expected_value


def test_settings_cli_shortcuts_resolve_expected_values() -> None:
    """CLI short flags (-m, -t, -l) resolve to the expected DownloadSettings fields."""
    s = CliApp.run(
        DownloadSettings,
        cli_args=[
            "-m",
            str(ALIAS_SETTINGS["manifest"]),
            "--output-dir",
            str(ALIAS_SETTINGS["output_dir"]),
            "-t",
            str(ALIAS_SETTINGS["threads"]),
            "-l",
            str(ALIAS_SETTINGS["limit"]),
        ],
    )
    for field, expected_value in ALIAS_SETTINGS.items():
        assert getattr(s, field) == expected_value


@pytest.mark.parametrize("kwargs", invalid_settings)
def test_settings_invalid_constraints_raise(kwargs: dict) -> None:
    """Out-of-range threads/limit values raise ValidationError."""
    with pytest.raises(ValidationError):
        DownloadSettings(**kwargs)


@pytest.mark.parametrize(
    "threads",
    [
        pytest.param(BOUNDARY_MIN, id="threads_boundary_1"),
        pytest.param(BOUNDARY_MAX, id="threads_boundary_32"),
    ],
)
def test_settings_threads_boundaries_accepted(threads: int) -> None:
    """Boundary thread counts (1 and 32) are accepted."""
    s = DownloadSettings(threads=threads)  # pyright: ignore[reportCallIssue]
    assert s.threads == threads


@pytest.mark.parametrize(
    ("failed_count", "expected_messages"),
    [
        pytest.param(0, [], id="no-failures"),
        pytest.param(1, ["Download completed with 1 failures"], id="single-failure"),
        pytest.param(2, ["Download completed with 2 failures"], id="multiple-failures"),
    ],
)
def test_run_download_forwards_settings_and_logs_failures(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    failed_count: int,
    expected_messages: list[str],
) -> None:
    """run_download forwards all DownloadSettings fields to download_batch and logs failures > 0."""
    manifest = tmp_path / "manifest.txt"
    out_dir = tmp_path / "out"
    settings = DownloadSettings(
        manifest=manifest,
        output_dir=out_dir,
        threads=CUSTOM_THREADS,
        ftp_host="ftp.example.org",
        limit=CUSTOM_LIMIT,
    )  # pyright: ignore[reportCallIssue]
    with (
        patch(
            "cdm_data_loaders.cli.ncbi_ftp_sync.download_batch",
            return_value={"failed": failed_count},
        ) as mock_batch,
        caplog.at_level(logging.ERROR, logger="cdm_data_loaders.cli.ncbi_ftp_sync"),
    ):
        run_download(settings)

    mock_batch.assert_called_once_with(
        manifest_path=manifest,
        output_dir=out_dir,
        threads=CUSTOM_THREADS,
        ftp_host="ftp.example.org",
        limit=CUSTOM_LIMIT,
    )
    assert caplog.messages == expected_messages
