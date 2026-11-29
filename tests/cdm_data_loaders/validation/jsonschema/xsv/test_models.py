"""Tests for XSV cleaner/validator models and stage path derivation."""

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
    FIRST_STAGE_SUFFIX,
    HEADER_SUFFIX,
    NORM_SUFFIX,
    NORMALISED_VALIDATED_SUFFIX,
    SEP_TO_EXT,
    VALID_SUFFIX,
    VALIDATION_ERRORS,
    CleanerValidatorArgs,
    ErrorRecord,
    build_qsv_env,
)
from cdm_data_loaders.validation.jsonschema.xsv_config import QSV_DEFAULTS, QuoteStyle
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
        pytest.param("some_file_name.tsv", id="standard-tsv"),
        pytest.param("a_random_sequence_of_chars", id="no-extension"),
        pytest.param("data-header.tsv", id="simple-name"),
        pytest.param("data.with.dots-header.tsv", id="name-with-embedded-dots"),
        pytest.param("data-normalised.norm.tsv", id="name-resembling-a-previous-suffix"),
    ],
)
@pytest.mark.parametrize(
    ("source_name", "delimiter", "expected_base", "expected_ext"),
    [
        pytest.param("some_name.weird", "\t", "some_name", ".tsv", id="tab-mapped"),
        pytest.param("some_name.weird", ",", "some_name", ".csv", id="comma-mapped"),
        pytest.param("some_name.weird", ";", "some_name", ".ssv", id="semicolon-mapped"),
        pytest.param("some_name.tar.gz", "|", "some_name.tar", ".gz", id="unmapped-compound-suffix"),
        pytest.param("some_name.exe", "|", "some_name", ".exe", id="unmapped-exe-suffix"),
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

    assert args.stage_file_name("-custom") == "my-data-custom.tsv"
    assert args.staged_header_file_name == f"my-data{HEADER_SUFFIX}.tsv"
    assert args.cleaned_file_name == f"my-data{CLEANED_SUFFIX}.tsv"
    assert args.norm_file_name == f"my-data{NORM_SUFFIX}.tsv"

    assert args.validate_output_stem(first_pass=True) == f"my-data{FIRST_STAGE_SUFFIX}"
    assert args.validate_output_stem(first_pass=False) == f"my-data{NORMALISED_VALIDATED_SUFFIX}"
    assert (
        args.valid_output_path(first_pass=True) == args.tmp_dir_path / f"my-data{FIRST_STAGE_SUFFIX}{VALID_SUFFIX}.tsv"
    )
    assert (
        args.valid_output_path(first_pass=False)
        == args.tmp_dir_path / f"my-data{NORMALISED_VALIDATED_SUFFIX}{VALID_SUFFIX}.tsv"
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


def test_error_record_to_rejected_row_pass_formats_rejected_columns() -> None:
    """to_rejected_row maps table_name, file, and message to the unified _rejected columns."""
    record = ErrorRecord(file="sub/data.tsv", message="2 out of 2 records invalid.", returncode=1)

    assert record.to_rejected_row("my_table") == {
        "table_name": "my_table",
        "source_file": "sub/data.tsv",
        "line_no": None,
        "raw_record": None,
        "error_detail": "2 out of 2 records invalid.",
    }


def test_cleaner_validator_args_defaults_are_applied_when_omitted(
    make_mock_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile
) -> None:
    """Optional fields and minimal x-xsv-config fields fall back to documented QSV_DEFAULTS."""
    minimal_schema = ValidatedXsvSchema(
        jsonschema={
            "$schema": DRAFT_2020_12_SCHEMA_URI,
            "required": COLUMNS,
            "properties": {col: {"type": "string"} for col in COLUMNS},
            "x-xsv-config": {"x-headers": COLUMNS, "x-has-header": True},
        }
    )
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.csv")
    args = make_mock_args(source, xsv_schema_override=minimal_schema)

    cfg = args.xsv_schema.xsv_config
    assert cfg.delimiter == QSV_DEFAULTS["delimiter"] == ","
    assert cfg.comment_char == QSV_DEFAULTS["comment"] is None
    assert cfg.quote == QSV_DEFAULTS["quote"] == '"'
    assert cfg.escape == QSV_DEFAULTS["escape"] is None
    assert cfg.quote_policy == QSV_DEFAULTS["quote_style"] == QuoteStyle.necessary
    assert cfg.null_regex is None
    assert cfg.null_cols is None
    assert cfg.has_headers is True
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
    """build_qsv_env handles QSV_COMMENT_CHAR and qsv_env_override is returned directly by qsv_env."""
    monkeypatch.setenv("QSV_COMMENT_CHAR", "!")
    env_with_comment = build_qsv_env("#")
    assert env_with_comment["QSV_COMMENT_CHAR"] == "#"
    env_without_comment = build_qsv_env(None)
    assert "QSV_COMMENT_CHAR" not in env_without_comment

    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    base_args = make_mock_args(source)
    shared_env = {"CUSTOM_ENV": "1"}
    args = CleanerValidatorArgs.model_validate({**base_args.model_dump(), "qsv_env_override": shared_env})
    assert args.qsv_env is shared_env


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
    assert args.generate_qsv_validate_file_names("data-header.tsv", first_pass=True).schema == shared_first
    assert args.generate_qsv_validate_file_names("data-cleaned.tsv", first_pass=False).schema == shared_second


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


def test_cleaner_validator_args_qsv_env_includes_comment_char_and_inherits_os_environ(
    make_mock_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    """qsv_env sets QSV_COMMENT_CHAR when comment_char is configured and omits it when comment_char is None."""
    monkeypatch.setenv("QSV_COMMENT_CHAR", "!")
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")

    args_with_comment = make_mock_args(source, comment_char=";")
    env_with_comment = args_with_comment.qsv_env
    assert env_with_comment["QSV_COMMENT_CHAR"] == ";"
    for key, value in os.environ.items():
        if key != "QSV_COMMENT_CHAR":
            assert env_with_comment[key] == value

    args_without_comment = make_mock_args(source)
    assert args_without_comment.xsv_schema.xsv_config.comment_char is None
    env_without_comment = args_without_comment.qsv_env
    assert "QSV_COMMENT_CHAR" not in env_without_comment


def test_cleaner_validator_args_qsv_env_is_cached_after_first_access(
    make_mock_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    """qsv_env is a cached_property: subsequent environment mutations do not change the cached dict."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source, comment_char="#")

    first_env = args.qsv_env
    assert first_env["QSV_COMMENT_CHAR"] == "#"

    monkeypatch.setenv("QSV_COMMENT_CHAR", ";")

    assert args.qsv_env is first_env
    assert args.qsv_env["QSV_COMMENT_CHAR"] == "#"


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


@pytest.mark.parametrize("delimiter", DELIMITERS, ids=repr)
def test_cleaner_validator_args_ext_uses_sep_to_ext_mapping_regardless_of_actual_file_suffix(
    make_mock_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile, delimiter: str
) -> None:
    """For any delimiter known to SEP_TO_EXT, `ext` reflects the mapped extension."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS, delimiter=delimiter), "data.weird")
    args = make_mock_args(source, delimiter=delimiter)

    assert args.ext == SEP_TO_EXT[delimiter]


def test_cleaner_validator_args_ext_falls_back_to_file_suffix_for_unmapped_delimiter(
    make_mock_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile
) -> None:
    """A delimiter not present in SEP_TO_EXT (e.g. a pipe) falls back to the source file's actual suffix."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS, delimiter="|"), "data.psv")
    args = make_mock_args(source, delimiter="|")

    assert "|" not in SEP_TO_EXT
    assert args.ext == ".psv"


def test_cleaner_validator_args_valid_and_invalid_file_suffixes_are_derived_from_ext(
    make_mock_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile
) -> None:
    """valid_file_suffix/invalid_file_suffix are literally 'valid'/'invalid' with `ext` appended."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)

    assert args.valid_file_suffix == f"valid{args.ext}"
    assert args.invalid_file_suffix == f"invalid{args.ext}"
