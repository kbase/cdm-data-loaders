"""Unit and CLI tests for ``cdm_data_loaders.cli.xsv_clean_validate``."""

import json
from collections.abc import Callable
from pathlib import Path
from typing import Final
from uuid import uuid4

import fsspec
import pytest
from pydantic import ValidationError
from pydantic_settings import CliApp

from cdm_data_loaders.cli.xsv_clean_validate import (
    ERRORS_REPORT_FILE_NAME,
    QSV_OUTPUT_SUBDIR,
    TMP_SUBDIR,
    VALIDATED_SUBDIR,
    XsvCleanValidateSettings,
    cli,
    run_xsv_clean_validate,
)
from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.validation.jsonschema.xsv.models import (
    FIRST_STAGE_SCHEMA_FILE_NAME,
    NORMALISED_VALIDATED_SUFFIX,
    VALID_SUFFIX,
    VALIDATED_SCHEMA_FILE_NAME,
)
from cdm_data_loaders.validation.jsonschema.xsv_config import STANDARD_EXT
from tests.helpers.cli_assertions import assert_cli_field_roundtrips, assert_no_cli_clashes
from tests.helpers.fixtures_xsv import COLUMNS, VALID_ROWS, build_xsv_content
from tests.helpers.paths_and_constants import TEST_DATA_DIR

POST_NORM_SCHEMA_PATH: Final[Path] = TEST_DATA_DIR / "qsv" / "schemas" / "post_norm_schema.json"
VALIDATED_FILE_SUFFIX: Final[str] = f"{NORMALISED_VALIDATED_SUFFIX}{VALID_SUFFIX}{STANDARD_EXT}"
EXPECTED_PAIR_COUNT: Final[int] = 2


def _make_base_dirs(tmp_path: Path) -> tuple[Path, Path]:
    """Create ``input/`` and ``output/`` subdirectories under ``tmp_path``."""
    input_dir = tmp_path / "input"
    input_dir.mkdir(parents=True, exist_ok=True)
    output_dir = tmp_path / "output"
    return input_dir, output_dir


def test_cli_runner_wiring() -> None:
    """Verify ``cli`` binds ``XsvCleanValidateSettings`` to ``run_xsv_clean_validate``."""
    assert isinstance(cli, CliRunner)
    assert cli.settings_cls is XsvCleanValidateSettings
    assert cli.pipeline_fn is run_xsv_clean_validate


def test_xsv_clean_validate_settings_no_cli_clashes() -> None:
    """Verify ``XsvCleanValidateSettings`` has no CLI argument or shortcut collisions."""
    assert_no_cli_clashes(XsvCleanValidateSettings)


@pytest.mark.parametrize(
    ("field_name", "raw_suffix", "expected_builder"),
    [
        pytest.param("input_dir", "in_dir", lambda base: str((base / "in_dir").resolve()), id="input-dir-local"),
        pytest.param("input_dir", "s3://bucket/prefix/", lambda _base: "s3://bucket/prefix", id="input-dir-remote"),
        pytest.param("file_glob", "*.tsv", lambda _base: "*.tsv", id="file-glob"),
        pytest.param("file_glob", "__STAR__.tsv", lambda _base: "*.tsv", id="file-glob-cts-token"),
        pytest.param("output_dir", "out_dir", lambda base: (base / "out_dir").resolve(), id="output-dir"),
        pytest.param("schema_file", "schema", lambda _base: POST_NORM_SCHEMA_PATH.resolve(), id="schema-file"),
    ],
)
def test_xsv_clean_validate_settings_cli_field_roundtrips(
    tmp_path: Path,
    field_name: str,
    raw_suffix: str,
    expected_builder: Callable[[Path], Path | str],
) -> None:
    """Verify CLI options and shortcuts on ``XsvCleanValidateSettings`` roundtrip to expected values."""
    default_input, default_output = _make_base_dirs(tmp_path)
    (tmp_path / "in_dir").mkdir()
    raw_value: str
    if field_name == "input_dir" and "://" in raw_suffix:
        raw_value = raw_suffix
    elif field_name in {"input_dir", "output_dir"}:
        raw_value = str(tmp_path / raw_suffix)
    elif field_name == "schema_file":
        raw_value = str(POST_NORM_SCHEMA_PATH)
    else:
        raw_value = raw_suffix

    assert_cli_field_roundtrips(
        XsvCleanValidateSettings,
        field_name,
        raw_value,
        expected_builder(tmp_path),
        required={
            "input_dir": default_input,
            "output_dir": default_output,
            "schema_file": POST_NORM_SCHEMA_PATH,
        },
    )


@pytest.mark.parametrize(
    ("extra_flags", "expected_keep"),
    [
        pytest.param([], False, id="defaults"),
        pytest.param(["--keep-intermediate-files"], True, id="long-keep"),
        pytest.param(["-k"], True, id="short-keep"),
        pytest.param(["--no-keep-intermediate-files"], False, id="explicit-no-keep"),
    ],
)
def test_xsv_clean_validate_settings_boolean_flags(
    tmp_path: Path,
    extra_flags: list[str],
    expected_keep: bool,
) -> None:
    """Verify ``--keep-intermediate-files`` CLI flags parse expected booleans."""
    input_dir, output_dir = _make_base_dirs(tmp_path)
    settings = CliApp.run(
        XsvCleanValidateSettings,
        cli_args=[
            "--input-dir",
            str(input_dir),
            "--output-dir",
            str(output_dir),
            "--schema-file",
            str(POST_NORM_SCHEMA_PATH),
            *extra_flags,
        ],
    )
    assert settings.keep_intermediate_files is expected_keep
    assert settings.validated_schema.headers == COLUMNS


@pytest.mark.parametrize(
    ("cli_override", "schema_content", "expected_exc"),
    [
        pytest.param("missing_required", None, ValidationError, id="missing-required-args"),
        pytest.param("unsupported_protocol_input", None, ValidationError, id="unsupported-protocol-input-dir"),
        pytest.param("remote_output", None, ValidationError, id="remote-output-dir"),
        pytest.param("remote_schema", None, ValidationError, id="remote-schema-file"),
        pytest.param("missing_input_dir", None, ValidationError, id="missing-input-dir"),
        pytest.param("missing_schema_file", None, ValidationError, id="missing-schema-file"),
        pytest.param("bad_schema_content", "{not valid json", ValidationError, id="invalid-json-schema"),
        pytest.param(
            "bad_schema_content",
            '{"$schema": "https://json-schema.org/draft/2020-12/schema"}',
            ValidationError,
            id="non-xsv-schema",
        ),
        pytest.param(
            "bad_schema_content",
            '{"$schema": "https://json-schema.org/draft-07/schema#"}',
            ValidationError,
            id="unsupported-schema-dialect",
        ),
        pytest.param("abs_glob", None, ValidationError, id="absolute-file-glob"),
        pytest.param("parent_glob", None, ValidationError, id="parent-traversal-file-glob"),
    ],
)
def test_xsv_clean_validate_settings_invalid_inputs(
    tmp_path: Path,
    cli_override: str,
    schema_content: str | None,
    expected_exc: type[Exception],
) -> None:
    """Verify ``XsvCleanValidateSettings`` rejects missing, remote output/schema, unreadable, or unsafe inputs."""
    input_dir, output_dir = _make_base_dirs(tmp_path)
    schema_file = POST_NORM_SCHEMA_PATH
    if schema_content is not None:
        schema_file = tmp_path / "bad_schema.json"
        schema_file.write_text(schema_content, encoding="utf-8")

    args_map: dict[str, list[str]] = {
        "missing_required": [],
        "unsupported_protocol_input": [
            "-i",
            "notaprotocol://bucket/in",
            "-o",
            str(output_dir),
            "-s",
            str(schema_file),
        ],
        "remote_output": ["-i", str(input_dir), "-o", "s3://bucket/out", "-s", str(schema_file)],
        "remote_schema": ["-i", str(input_dir), "-o", str(output_dir), "-s", "s3://bucket/schema.json"],
        "missing_input_dir": ["-i", str(tmp_path / "missing"), "-o", str(output_dir), "-s", str(schema_file)],
        "missing_schema_file": ["-i", str(input_dir), "-o", str(output_dir), "-s", str(tmp_path / "missing.json")],
        "bad_schema_content": ["-i", str(input_dir), "-o", str(output_dir), "-s", str(schema_file)],
        "abs_glob": ["-i", str(input_dir), "-o", str(output_dir), "-s", str(schema_file), "-g", "/abs/*.tsv"],
        "parent_glob": ["-i", str(input_dir), "-o", str(output_dir), "-s", str(schema_file), "-g", "../*.tsv"],
    }

    with pytest.raises(expected_exc):
        CliApp.run(XsvCleanValidateSettings, cli_args=args_map[cli_override])


@pytest.mark.parametrize(
    ("keep_flags", "expect_tmp_dir"),
    [
        pytest.param([], False, id="discard-intermediates-default"),
        pytest.param(["-k"], True, id="keep-intermediates-short-flag"),
    ],
)
def test_cli_clean_validate_nested_and_gzip_files(
    tmp_path: Path,
    qsv_cmd: str,
    write_gzip_file: Callable[[Path, str, str], Path],
    keep_flags: list[str],
    expect_tmp_dir: bool,
) -> None:
    """Verify nested plain and ``.gz`` XSV files validate with optional intermediate retention."""
    _ = qsv_cmd
    input_dir, output_dir = _make_base_dirs(tmp_path)
    sub_a = input_dir / "sub_a"
    sub_a.mkdir()
    sub_b = input_dir / "sub_b"
    sub_b.mkdir()

    content = build_xsv_content(VALID_ROWS, header=COLUMNS, delimiter="\t")
    (sub_a / "sample.tsv").write_text(content, encoding="utf-8")
    write_gzip_file(sub_b, "sample.tsv.gz", content)

    report = cli.run(
        [
            "-i",
            str(input_dir),
            "-g",
            "**/*.tsv*",
            "-o",
            str(output_dir),
            "-s",
            str(POST_NORM_SCHEMA_PATH),
            *keep_flags,
        ]
    )

    assert report.matched_files == EXPECTED_PAIR_COUNT
    assert report.errors == []
    assert report.errors_report_path is None
    assert not (output_dir / ERRORS_REPORT_FILE_NAME).exists()

    by_source = {result.source_file: result for result in report.results}
    assert set(by_source) == {"sub_a/sample.tsv", "sub_b/sample.tsv.gz"}
    for source_file, prefix in [("sub_a/sample.tsv", "sub_a_sample_"), ("sub_b/sample.tsv.gz", "sub_b_sample.tsv_")]:
        res = by_source[source_file]
        assert res.errors == []
        assert res.qsv_output_dir is None
        assert res.validated_file is not None
        assert res.validated_file.is_file()
        assert res.validated_file.parent.parent == (output_dir / VALIDATED_SUBDIR).resolve()
        assert res.validated_file.parent.name.startswith(prefix)
        assert res.validated_file.name == f"sample{VALIDATED_FILE_SUFFIX}"
        assert "key:value1" in res.validated_file.read_text(encoding="utf-8")
        if expect_tmp_dir:
            assert res.tmp_dir is not None
            assert res.tmp_dir.is_dir()
            assert any(res.tmp_dir.iterdir())
        else:
            assert res.tmp_dir is None

    qsv_output_root = output_dir / QSV_OUTPUT_SUBDIR
    assert qsv_output_root.is_dir()
    assert list(qsv_output_root.iterdir()) == []

    tmp_root = output_dir / TMP_SUBDIR
    assert tmp_root.exists() is expect_tmp_dir
    if expect_tmp_dir:
        assert (tmp_root / FIRST_STAGE_SCHEMA_FILE_NAME).is_file()
        assert (tmp_root / VALIDATED_SCHEMA_FILE_NAME).is_file()


def test_cli_same_dir_colliding_stems(
    tmp_path: Path,
    qsv_cmd: str,
    write_gzip_file: Callable[[Path, str, str], Path],
) -> None:
    """Verify colliding stems in the same directory isolate validated outputs into per-file directories."""
    _ = qsv_cmd
    input_dir, output_dir = _make_base_dirs(tmp_path)
    content = build_xsv_content(VALID_ROWS, header=COLUMNS, delimiter="\t")
    (input_dir / "sample.tsv").write_text(content, encoding="utf-8")
    write_gzip_file(input_dir, "sample.tsv.gz", content)

    report = cli.run(
        [
            "--input-dir",
            str(input_dir),
            "--file-glob",
            "sample.*",
            "--output-dir",
            str(output_dir),
            "--schema-file",
            str(POST_NORM_SCHEMA_PATH),
        ]
    )

    assert report.matched_files == EXPECTED_PAIR_COUNT
    assert report.errors == []
    validated_paths = [result.validated_file for result in report.results]
    assert all(path is not None and path.is_file() for path in validated_paths)
    assert len({path for path in validated_paths if path is not None}) == EXPECTED_PAIR_COUNT


def test_cli_remote_memory_input_dir(
    tmp_path: Path,
    qsv_cmd: str,
    write_gzip_file: Callable[[Path, str, str], Path],
) -> None:
    """Verify remote ``memory://`` ``--input-dir`` inputs download, validate, and clean up scratch downloads."""
    _ = qsv_cmd
    output_dir = tmp_path / "output"
    content = build_xsv_content(VALID_ROWS, header=COLUMNS, delimiter="\t")
    gz_local = write_gzip_file(tmp_path, "remote.tsv.gz", content)

    mem_root = f"/{uuid4().hex}"
    mem_fs = fsspec.filesystem("memory")
    mem_fs.pipe(f"{mem_root}/sub/remote.tsv", content.encode("utf-8"))
    mem_fs.pipe(f"{mem_root}/sub/remote.tsv.gz", gz_local.read_bytes())

    try:
        report = cli.run(
            [
                "--input-dir",
                f"memory://{mem_root}",
                "--file-glob",
                "**/*.tsv*",
                "--output-dir",
                str(output_dir),
                "--schema-file",
                str(POST_NORM_SCHEMA_PATH),
            ]
        )
    finally:
        if mem_fs.exists(mem_root):
            mem_fs.rm(mem_root, recursive=True)

    assert report.matched_files == EXPECTED_PAIR_COUNT
    assert report.errors == []
    assert {result.source_file for result in report.results} == {"sub/remote.tsv", "sub/remote.tsv.gz"}
    assert all(result.validated_file is not None and result.validated_file.is_file() for result in report.results)


@pytest.mark.parametrize(
    ("x_no_quoting", "expect_success"),
    [
        pytest.param(False, False, id="fails-when-x-no-quoting-false"),
        pytest.param(True, True, id="passes-when-x-no-quoting-true"),
    ],
)
def test_cli_schema_x_no_quoting(
    tmp_path: Path,
    qsv_cmd: str,
    x_no_quoting: bool,
    expect_success: bool,
) -> None:
    """Verify ``x-no-quoting`` in the schema file treats literal quote bytes as ordinary data during validation."""
    _ = qsv_cmd
    input_dir, output_dir = _make_base_dirs(tmp_path)
    schema_data = json.loads(POST_NORM_SCHEMA_PATH.read_text(encoding="utf-8"))
    schema_data["properties"]["string"] = {"type": "string", "pattern": r"^[^\t\n]+$"}
    schema_data["x-xsv-config"]["x-no-quoting"] = x_no_quoting
    schema_file = tmp_path / "schema.json"
    schema_file.write_text(json.dumps(schema_data), encoding="utf-8")

    rows = [
        ["2", "2023-01-15", "3.14", "true", '"unclosed'],
        ["3", "2023-02-20", "1.11", "false", "ok"],
    ]
    (input_dir / "quoted.tsv").write_text(
        build_xsv_content(rows, header=COLUMNS, delimiter="\t"),
        encoding="utf-8",
    )

    cli_args = [
        "-i",
        str(input_dir),
        "-g",
        "*.tsv",
        "-o",
        str(output_dir),
        "-s",
        str(schema_file),
    ]

    if expect_success:
        report = cli.run(cli_args)
        assert report.errors == []
        assert len(report.results) == 1
        assert report.results[0].validated_file is not None
        assert report.results[0].validated_file.is_file()
    else:
        with pytest.raises(SystemExit) as exc_info:
            cli.run(cli_args)
        assert exc_info.value.code == 1
        assert (output_dir / ERRORS_REPORT_FILE_NAME).is_file()


def test_cli_validation_and_gzip_errors_continue_and_exit_nonzero(
    tmp_path: Path,
    qsv_cmd: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify mixed valid, partial, header-mismatch, all-invalid, and corrupt-gzip files all process before exiting 1."""
    _ = qsv_cmd
    input_dir, output_dir = _make_base_dirs(tmp_path)

    (input_dir / "01_good.tsv").write_text(
        build_xsv_content(VALID_ROWS, header=COLUMNS, delimiter="\t"),
        encoding="utf-8",
    )
    partial_rows = [
        VALID_ROWS[0],
        ["3", "not-a-date", "1.11", "false", "key:value2"],
    ]
    (input_dir / "02_partial.tsv").write_text(
        build_xsv_content(partial_rows, header=COLUMNS, delimiter="\t"),
        encoding="utf-8",
    )
    (input_dir / "03_bad_header.tsv").write_text(
        build_xsv_content(VALID_ROWS, header=["wrong", "headers", "here", "a", "b"], delimiter="\t"),
        encoding="utf-8",
    )
    (input_dir / "04_all_invalid.tsv").write_text(
        build_xsv_content([["99", "not-a-date", "1.11", "false", "bad"]], header=COLUMNS, delimiter="\t"),
        encoding="utf-8",
    )
    (input_dir / "05_corrupt.tsv.gz").write_bytes(b"not a valid gzip stream")

    with pytest.raises(SystemExit) as exc_info:
        cli.run(
            [
                "-i",
                str(input_dir),
                "-g",
                "*.tsv*",
                "-o",
                str(output_dir),
                "-s",
                str(POST_NORM_SCHEMA_PATH),
            ]
        )

    assert exc_info.value.code == 1
    assert not (output_dir / TMP_SUBDIR).exists()

    validated_files = list((output_dir / VALIDATED_SUBDIR).rglob(f"*{VALIDATED_FILE_SUFFIX}"))
    assert {path.name for path in validated_files} == {
        f"01_good{VALIDATED_FILE_SUFFIX}",
        f"02_partial{VALIDATED_FILE_SUFFIX}",
    }
    partial_validated = next(path for path in validated_files if path.name == f"02_partial{VALIDATED_FILE_SUFFIX}")
    assert "key:value1" in partial_validated.read_text(encoding="utf-8")
    assert "not-a-date" not in partial_validated.read_text(encoding="utf-8")

    # empty validated dirs are pruned; non-empty qsv_output diagnostic dirs are retained
    assert len(list((output_dir / VALIDATED_SUBDIR).iterdir())) == EXPECTED_PAIR_COUNT
    qsv_dirs = list((output_dir / QSV_OUTPUT_SUBDIR).iterdir())
    assert len(qsv_dirs) == EXPECTED_PAIR_COUNT
    assert any(d.name.startswith("02_partial_") for d in qsv_dirs)
    assert any(d.name.startswith("04_all_invalid_") for d in qsv_dirs)
    assert all(any(d.iterdir()) for d in qsv_dirs)

    errors_report = output_dir / ERRORS_REPORT_FILE_NAME
    assert errors_report.is_file()
    recorded = json.loads(errors_report.read_text(encoding="utf-8"))
    error_files = {entry["file"] for entry in recorded}
    assert error_files == {"02_partial.tsv", "03_bad_header.tsv", "04_all_invalid.tsv", "05_corrupt.tsv.gz"}
    assert "Validation error for 03_bad_header.tsv:" in capsys.readouterr().out


def test_cli_zero_matching_files_exits_nonzero(tmp_path: Path, qsv_cmd: str) -> None:
    """Verify matching zero files writes ``errors.json`` and exits with status 1."""
    _ = qsv_cmd
    input_dir, output_dir = _make_base_dirs(tmp_path)

    with pytest.raises(SystemExit) as exc_info:
        cli.run(
            [
                "-i",
                str(input_dir),
                "-g",
                "*.nomatch",
                "-o",
                str(output_dir),
                "-s",
                str(POST_NORM_SCHEMA_PATH),
            ]
        )

    assert exc_info.value.code == 1
    assert (output_dir / VALIDATED_SUBDIR).is_dir()
    assert (output_dir / QSV_OUTPUT_SUBDIR).is_dir()
    errors_report = output_dir / ERRORS_REPORT_FILE_NAME
    assert errors_report.is_file()
    recorded = json.loads(errors_report.read_text(encoding="utf-8"))
    assert len(recorded) == 1
    assert recorded[0]["file"] == "*.nomatch"
    assert "matched glob '*.nomatch'" in recorded[0]["message"]
