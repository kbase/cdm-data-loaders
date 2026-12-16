"""Tests for XSV cleaner/validator models and stage path derivation."""

import json
import os
import subprocess
from collections.abc import Callable
from pathlib import Path

import pytest
from pydantic import ValidationError

from cdm_data_loaders.validation.jsonschema.metaschema import DRAFT_2020_12_SCHEMA_URI
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema
from cdm_data_loaders.validation.jsonschema.xsv.models import (
    CLEANED_SUFFIX,
    FIRST_STAGE_SCHEMA_FILE_NAME,
    FIRST_STAGE_SUFFIX,
    HEADER_SUFFIX,
    NORM_SUFFIX,
    NORMALISED_VALIDATED_SUFFIX,
    VALID_SUFFIX,
    VALIDATED_SCHEMA_FILE_NAME,
    VALIDATION_ERRORS,
    CleanerValidatorArgs,
    ErrorRecord,
    XsvBatchDirs,
    XsvBatchResources,
    build_qsv_env,
)
from cdm_data_loaders.validation.jsonschema.xsv_config import QSV_DEFAULTS, STANDARD_EXT
from tests.cdm_data_loaders.validation.jsonschema.xsv._helpers import DELIMITERS
from tests.helpers.fixtures_xsv import (
    COLUMNS,
    VALID_ROWS,
    WriteFile,
    build_xsv_content,
)


@pytest.mark.parametrize("first_pass_value", [None, True, False], ids=["default", "first-pass", "second-pass"])
@pytest.mark.parametrize(
    "input_file_name",
    [
        pytest.param("some_file_name.csv", id="standard-csv"),
        pytest.param("a_random_sequence_of_chars", id="no-extension"),
        pytest.param("data-header.csv", id="simple-name"),
        pytest.param("data.with.dots-header.csv", id="name-with-embedded-dots"),
        pytest.param("data-normalised.norm.csv", id="name-resembling-a-previous-suffix"),
    ],
)
@pytest.mark.parametrize(
    ("source_name", "delimiter", "expected_base", "expected_ext"),
    [
        pytest.param("some_name.weird", "\t", "some_name", STANDARD_EXT, id="tab-standardized-csv"),
        pytest.param("some_name.weird", ",", "some_name", STANDARD_EXT, id="comma-standardized-csv"),
        pytest.param("some_name.weird", ";", "some_name", STANDARD_EXT, id="semicolon-standardized-csv"),
        pytest.param(
            "some_name.tar.gz", "|", "some_name.tar", STANDARD_EXT, id="pipe-compound-suffix-standardized-csv"
        ),
        pytest.param("some_name.exe", "|", "some_name", STANDARD_EXT, id="pipe-exe-suffix-standardized-csv"),
    ],
)
def test_generate_qsv_validate_file_names(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    first_pass_value: bool | None,
    input_file_name: str,
    source_name: str,
    delimiter: str,
    expected_base: str,
    expected_ext: str,
) -> None:
    """Ensure that the appropriate file names are generated for a variety of values."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS, delimiter=delimiter), source_name)
    cv_args = make_mock_args(source, delimiter=delimiter)

    file_names = (
        cv_args.generate_qsv_validate_file_names(input_file_name)
        if first_pass_value is None
        else cv_args.generate_qsv_validate_file_names(input_file_name, first_pass=first_pass_value)
    )

    pass_suffix = FIRST_STAGE_SUFFIX if first_pass_value is not False else NORMALISED_VALIDATED_SUFFIX
    valid_output_file_name = f"{expected_base}{pass_suffix}{VALID_SUFFIX}{expected_ext}"
    schema_file_name = f"{expected_base}{pass_suffix}.jsonschema.json"

    assert file_names.valid_output == cv_args.tmp_dir_path / valid_output_file_name
    assert file_names.errors == cv_args.tmp_dir_path / f"{input_file_name}{VALIDATION_ERRORS}"
    assert file_names.valid_lines == cv_args.tmp_dir_path / f"{input_file_name}.valid{expected_ext}"
    assert file_names.invalid_lines == cv_args.tmp_dir_path / f"{input_file_name}.invalid{expected_ext}"
    assert file_names.schema == cv_args.tmp_dir_path / schema_file_name

    names_list = [
        file_names.valid_output,
        file_names.errors,
        file_names.valid_lines,
        file_names.invalid_lines,
        file_names.schema,
    ]
    assert len(set(names_list)) == len(names_list)


def test_cleaner_validator_args_stage_file_names_and_pass_paths(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
) -> None:
    """Stage filenames and validate output/schema paths derive consistently from base name and ext."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "my-data.weird")
    args = make_mock_args(source, delimiter="\t")

    assert args.stage_file_name("-custom") == "my-data-custom.csv"
    assert args.staged_header_file_name == f"my-data{HEADER_SUFFIX}.csv"
    assert args.cleaned_file_name == f"my-data{CLEANED_SUFFIX}.csv"
    assert args.norm_file_name == f"my-data{NORM_SUFFIX}.csv"

    assert args.validate_output_stem(first_pass=True) == f"my-data{FIRST_STAGE_SUFFIX}"
    assert args.validate_output_stem(first_pass=False) == f"my-data{NORMALISED_VALIDATED_SUFFIX}"
    assert (
        args.valid_output_path(first_pass=True) == args.tmp_dir_path / f"my-data{FIRST_STAGE_SUFFIX}{VALID_SUFFIX}.csv"
    )
    assert (
        args.valid_output_path(first_pass=False)
        == args.tmp_dir_path / f"my-data{NORMALISED_VALIDATED_SUFFIX}{VALID_SUFFIX}.csv"
    )
    assert args.schema_file_path(first_pass=True) == args.tmp_dir_path / f"my-data{FIRST_STAGE_SUFFIX}.jsonschema.json"
    assert (
        args.schema_file_path(first_pass=False)
        == args.tmp_dir_path / f"my-data{NORMALISED_VALIDATED_SUFFIX}.jsonschema.json"
    )


def test_cleaner_validator_args_record_exception_and_record_qsv_error(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
) -> None:
    """record_exception and record_qsv_error append matching ErrorRecords tagged with args.file_name."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source, source_id="nested/data.tsv")

    args.record_exception(OSError("disk full"))
    args.record_qsv_error(
        subprocess.CompletedProcess(args=["qsv", "input"], returncode=2, stdout=None, stderr=" bad \n")
    )

    assert args.errors == [
        ErrorRecord(file="nested/data.tsv", message="disk full", returncode=None),
        ErrorRecord(file="nested/data.tsv", message="bad", returncode=2),
    ]


def test_error_record_from_qsv_result_captures_file_message_and_returncode() -> None:
    """from_qsv_result pulls the file name, stripped stderr, and returncode straight from the completed process."""
    result = subprocess.CompletedProcess(args=["qsv", "validate"], returncode=1, stdout=None, stderr="boom\n")

    record = ErrorRecord.from_qsv_result("data.tsv", result)

    assert record.file == "data.tsv"
    assert record.message == "boom"
    assert record.returncode == 1


def test_error_record_from_qsv_result_strips_surrounding_whitespace_from_stderr() -> None:
    """Leading/trailing whitespace (including embedded newlines) around stderr is stripped."""
    result = subprocess.CompletedProcess(args=["qsv"], returncode=2, stdout=None, stderr="\n\n  multi-line error  \n\n")

    record = ErrorRecord.from_qsv_result("data.tsv", result)

    assert record.message == "multi-line error"


def test_error_record_from_qsv_result_handles_none_stderr_as_empty_message() -> None:
    """A None stderr (e.g. if it wasn't captured) results in an empty string message rather than raising."""
    result = subprocess.CompletedProcess(args=["qsv"], returncode=0, stdout=None, stderr=None)

    record = ErrorRecord.from_qsv_result("data.tsv", result)

    assert record.message == ""
    assert record.returncode == 0


def test_error_record_from_exception_captures_file_and_stringified_message() -> None:
    """from_exception stores the exception's str() as the message, leaving returncode unset (None)."""
    exc = OSError("No such file or directory: 'missing.tsv'")

    record = ErrorRecord.from_exception("data.tsv", exc)

    assert record.file == "data.tsv"
    assert record.message == "No such file or directory: 'missing.tsv'"
    assert record.returncode is None


def test_error_record_from_exception_works_with_arbitrary_exception_types() -> None:
    """from_exception isn't limited to OSError; any Exception subclass is supported."""
    exc = ValueError("some validation problem")

    record = ErrorRecord.from_exception("data.tsv", exc)

    assert record.message == "some validation problem"
    assert record.returncode is None


def test_cleaner_validator_args_defaults_are_applied_when_omitted(
    make_mock_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile
) -> None:
    """Optional fields and minimal x-xsv-config fields fall back to documented QSV_DEFAULTS."""
    minimal_schema = ValidatedXsvSchema(
        jsonschema={
            "$schema": DRAFT_2020_12_SCHEMA_URI,
            "required": COLUMNS,
            "properties": {col: {"type": "string"} for col in COLUMNS},
            "x-xsv-config": {"x-headers": COLUMNS, "x-has-header-line": True},
        }
    )
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.csv")
    args = make_mock_args(source, xsv_schema_override=minimal_schema)

    cfg = args.xsv_schema.xsv_config
    assert cfg.delimiter == QSV_DEFAULTS["delimiter"] == ","
    assert cfg.comment_char == QSV_DEFAULTS["comment"] is None
    assert cfg.quote == QSV_DEFAULTS["quote"] == '"'
    assert cfg.escape == QSV_DEFAULTS["escape"] is None
    assert cfg.no_quoting is QSV_DEFAULTS["no_quoting"] is False
    assert cfg.null_regex is None
    assert cfg.null_cols is None
    assert cfg.has_header_line is True
    assert args.source_id is None
    assert args.errors == []


def test_cleaner_validator_args_errors_default_factory_is_not_shared_between_instances(
    make_mock_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile
) -> None:
    """Each instance gets its own independent `errors` list; mutating one must not affect another."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    first = make_mock_args(source)
    second = make_mock_args(source)

    first.errors.append(ErrorRecord(file="a.tsv", message="oops"))

    assert first.errors != second.errors
    assert second.errors == []


def test_cleaner_validator_args_first_pass_schema_is_lazy_and_cached(
    make_mock_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile
) -> None:
    """first_pass_schema delegates to xsv_schema.first_pass_schema and is shared across args instances."""
    source_1 = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data_1.tsv")
    source_2 = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data_2.tsv")
    args_1 = make_mock_args(source_1)
    args_2 = make_mock_args(source_2)

    assert "first_pass_schema" not in args_1.model_dump()

    first_pass = args_1.first_pass_schema
    assert first_pass is args_1.xsv_schema.first_pass_schema
    assert args_2.first_pass_schema is first_pass


def test_cleaner_validator_args_model_dump_excludes_runtime_properties(
    make_mock_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile
) -> None:
    """model_dump() emits only non-excluded model fields and omits derived properties and qsv_env_override."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    args_with_override = args.model_copy(update={"qsv_env_override": {"PATH": "/usr/bin"}})

    expected_fields = {name for name, field in CleanerValidatorArgs.model_fields.items() if not field.exclude}
    dumped_keys = set(args_with_override.model_dump())
    assert dumped_keys == expected_fields
    for prop_name in (
        "qsv_env",
        "first_pass_qsv_env",
        "qsv_env_override",
        "xsv_file_base_name",
        "file_name",
        "ext",
        "valid_file_suffix",
        "invalid_file_suffix",
        "staged_header_file_name",
        "cleaned_file_name",
        "norm_file_name",
        "first_pass_schema",
    ):
        assert prop_name not in dumped_keys


def test_build_qsv_env_and_qsv_env_override_reuse(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """build_qsv_env handles QSV_COMMENT_CHAR, qsv_env strips it from override, and first_pass_qsv_env adds it."""
    monkeypatch.setenv("QSV_COMMENT_CHAR", "!")
    env_with_comment = build_qsv_env("#")
    assert env_with_comment["QSV_COMMENT_CHAR"] == "#"
    env_without_comment = build_qsv_env(None)
    assert "QSV_COMMENT_CHAR" not in env_without_comment

    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    base_args = make_mock_args(source, comment_char="#")
    shared_env = {"CUSTOM_ENV": "1", "QSV_COMMENT_CHAR": "!"}
    args = CleanerValidatorArgs.model_validate({**base_args.model_dump(), "qsv_env_override": shared_env})
    assert args.qsv_env == {"CUSTOM_ENV": "1"}
    assert args.first_pass_qsv_env == {"CUSTOM_ENV": "1", "QSV_COMMENT_CHAR": "#"}


def test_cleaner_validator_args_prewritten_schema_paths_override_per_pass_paths(
    tmp_path: Path,
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
) -> None:
    """Pre-written schema paths override per-file tmp_dir schema paths while leaving other FileNames paths intact."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    base_args = make_mock_args(source)
    shared_first = tmp_path / "shared-first.jsonschema.json"
    shared_second = tmp_path / "shared-second.jsonschema.json"
    shared_first.write_text("{}", encoding="utf-8")
    shared_second.write_text("{}", encoding="utf-8")

    args = CleanerValidatorArgs.model_validate(
        {
            **base_args.model_dump(),
            "first_pass_schema_path": shared_first,
            "validated_schema_path": shared_second,
        }
    )

    assert args.prewritten_schema_path(first_pass=True) == shared_first
    assert args.prewritten_schema_path(first_pass=False) == shared_second
    assert args.schema_file_path(first_pass=True) == shared_first
    assert args.schema_file_path(first_pass=False) == shared_second
    assert args.generate_qsv_validate_file_names("data-header.csv", first_pass=True).schema == shared_first
    assert args.generate_qsv_validate_file_names("data-cleaned.csv", first_pass=False).schema == shared_second


@pytest.mark.parametrize(
    "field_name",
    ["first_pass_schema_path", "validated_schema_path"],
    ids=["missing-first-pass-schema-path", "missing-validated-schema-path"],
)
def test_cleaner_validator_args_fail_missing_prewritten_schema_path(
    tmp_path: Path,
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    field_name: str,
) -> None:
    """Passing a nonexistent pre-written schema path raises pydantic ValidationError."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    base_args = make_mock_args(source)
    missing_path = tmp_path / "does-not-exist.jsonschema.json"

    with pytest.raises(ValidationError, match="Path does not point to a file"):
        CleanerValidatorArgs.model_validate({**base_args.model_dump(), field_name: missing_path})


def test_cleaner_validator_args_qsv_env_and_first_pass_qsv_env_comment_handling(
    make_mock_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    """qsv_env always strips QSV_COMMENT_CHAR while first_pass_qsv_env sets it when comment_char is configured."""
    monkeypatch.setenv("QSV_COMMENT_CHAR", "!")
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")

    args_with_comment = make_mock_args(source, comment_char=";")
    assert "QSV_COMMENT_CHAR" not in args_with_comment.qsv_env
    first_pass_env = args_with_comment.first_pass_qsv_env
    assert first_pass_env["QSV_COMMENT_CHAR"] == ";"
    for key, value in os.environ.items():
        if key != "QSV_COMMENT_CHAR":
            assert args_with_comment.qsv_env[key] == value
            assert first_pass_env[key] == value

    args_without_comment = make_mock_args(source)
    assert args_without_comment.xsv_schema.xsv_config.comment_char is None
    assert "QSV_COMMENT_CHAR" not in args_without_comment.qsv_env
    assert "QSV_COMMENT_CHAR" not in args_without_comment.first_pass_qsv_env


def test_cleaner_validator_args_qsv_env_is_cached_after_first_access(
    make_mock_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    """qsv_env and first_pass_qsv_env are cached properties unaffected by subsequent env mutations."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source, comment_char="#")

    first_env = args.qsv_env
    first_pass_env = args.first_pass_qsv_env
    assert "QSV_COMMENT_CHAR" not in first_env
    assert first_pass_env["QSV_COMMENT_CHAR"] == "#"

    monkeypatch.setenv("QSV_COMMENT_CHAR", ";")

    assert args.qsv_env is first_env
    assert args.first_pass_qsv_env is first_pass_env
    assert args.first_pass_qsv_env["QSV_COMMENT_CHAR"] == "#"


def test_cleaner_validator_args_xsv_file_base_name_and_file_name(
    make_mock_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile
) -> None:
    """xsv_file_base_name is the file stem; file_name prefers source_id over xsv_file_path.name."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "some-data.tsv")
    args = make_mock_args(source)
    args_with_source_id = make_mock_args(source, source_id="nested/some-data.tsv")

    assert args.xsv_file_base_name == "some-data"
    assert args.file_name == "some-data.tsv"
    assert args_with_source_id.file_name == "nested/some-data.tsv"


@pytest.mark.parametrize("delimiter", [*DELIMITERS, "|"], ids=repr)
@pytest.mark.parametrize("suffix", [".tsv", ".csv", ".psv", ".txt", ".weird"])
def test_cleaner_validator_args_ext_is_always_standardized_csv(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    delimiter: str,
    suffix: str,
) -> None:
    """CleanerValidatorArgs.ext always resolves to STANDARD_EXT regardless of input delimiter or filename suffix."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS, delimiter=delimiter), f"data{suffix}")
    args = make_mock_args(source, delimiter=delimiter)

    assert args.ext == STANDARD_EXT == ".csv"


def test_cleaner_validator_args_fail_empty_header_bytes(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
) -> None:
    """Passing empty header_bytes fails pydantic ValidationError."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    base_args = make_mock_args(source)

    with pytest.raises(ValidationError, match="Data should have at least 1 byte"):
        CleanerValidatorArgs.model_validate({**base_args.model_dump(), "header_bytes": b""})


def test_cleaner_validator_args_valid_and_invalid_file_suffixes_are_derived_from_ext(
    make_mock_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile
) -> None:
    """valid_file_suffix/invalid_file_suffix are literally 'valid'/'invalid' with `ext` appended."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)

    assert args.valid_file_suffix == f"valid{args.ext}"
    assert args.invalid_file_suffix == f"invalid{args.ext}"


def test_xsv_batch_dirs_under_work_dir(tmp_path: Path) -> None:
    """XsvBatchDirs.under_work_dir derives standard scratch subdirectories under work_dir."""
    dirs = XsvBatchDirs.under_work_dir(tmp_path)
    assert dirs == XsvBatchDirs(
        tmp_dir=tmp_path / "tmp",
        qsv_output_dir=tmp_path / "qsv_output",
        validated_dir=tmp_path / "validated",
        qsv_cache_dir=tmp_path / "tmp" / "qsv_cache",
    )


def test_xsv_batch_resources_from_dirs_and_build_cleaner_args(
    tmp_path: Path,
    post_norm_validated_schema: ValidatedXsvSchema,
    write_source_file: WriteFile,
) -> None:
    """XsvBatchResources.from_dirs materializes schemas, header bytes, and qsv_env, and builds CleanerValidatorArgs."""
    work_dirs = XsvBatchDirs.under_work_dir(tmp_path / "work")
    resources = XsvBatchResources.from_dirs("mock-qsv", post_norm_validated_schema, work_dirs)

    assert resources.first_pass_schema_path == work_dirs.tmp_dir / FIRST_STAGE_SCHEMA_FILE_NAME
    assert resources.validated_schema_path == work_dirs.tmp_dir / VALIDATED_SCHEMA_FILE_NAME
    assert json.loads(resources.first_pass_schema_path.read_text(encoding="utf-8")) == (
        post_norm_validated_schema.first_pass_schema.qsv_schema
    )
    assert json.loads(resources.validated_schema_path.read_text(encoding="utf-8")) == (
        post_norm_validated_schema.qsv_schema
    )
    assert resources.qsv_env["QSV_CACHE_DIR"] == str(work_dirs.qsv_cache_dir)
    assert resources.header_bytes == b"number\tdate\tfloat\tboolean\tstring\n"

    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    file_dirs = XsvBatchDirs.under_work_dir(tmp_path / "file_work")
    for directory in (file_dirs.tmp_dir, file_dirs.qsv_output_dir, file_dirs.validated_dir):
        directory.mkdir(parents=True, exist_ok=True)
    args = resources.build_cleaner_args(source, file_dirs, source_id="nested/data.tsv")

    assert args.source_id == "nested/data.tsv"
    assert args.xsv_file_path == source
    assert args.tmp_dir_path == file_dirs.tmp_dir
    assert args.qsv_output_dir_path == file_dirs.qsv_output_dir
    assert args.validated_file_dir_path == file_dirs.validated_dir
    assert args.first_pass_schema_path == resources.first_pass_schema_path
    assert args.validated_schema_path == resources.validated_schema_path
    assert args.qsv_env == resources.qsv_env
