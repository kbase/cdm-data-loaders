"""Tests for the xsv_validator.qsv module."""

import csv
import json
import re
import shutil
import subprocess
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Final, NamedTuple
from unittest.mock import MagicMock

import pytest
from pydantic import ValidationError

from cdm_data_loaders.validation.jsonschema.metaschema import (
    CUSTOM_META_SCHEMA_URI,
    DRAFT_2020_12_SCHEMA_URI,
)
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema
from cdm_data_loaders.validation.jsonschema.xsv import qsv
from cdm_data_loaders.validation.jsonschema.xsv.models import (
    CLEANED_SUFFIX,
    HEADER_SUFFIX,
    NO_SURVIVING_ROWS_MESSAGE,
    NORM_SUFFIX,
    NORMALISED_VALIDATED_SUFFIX,
    VALID_SUFFIX,
    CleanerValidatorArgs,
    XsvBatchDirs,
    XsvBatchResources,
)
from cdm_data_loaders.validation.jsonschema.xsv.qsv import (
    MIN_QSV_VERSION,
    QSV_BIN_ENV_VAR,
    QsvNotFoundError,
    clean_validate_file,
    clean_validate_local_file,
    parse_qsv_version,
    qsv_check,
    run_qsv_input,
    run_qsv_null_replacement,
    run_qsv_validate,
)
from cdm_data_loaders.validation.jsonschema.xsv.utils import non_header_lines_present
from cdm_data_loaders.validation.jsonschema.xsv_config import STANDARD_DELIMITER, STANDARD_EXT, QuoteStyle
from tests.cdm_data_loaders.validation.jsonschema.xsv._helpers import (
    DELIMITERS,
    FAKE_QSV_CMD,
    SOURCE_EXTENSIONS,
    interleave_comments,
    parse_xsv,
    snapshot_dir,
    write_validator_input_file,
)
from tests.helpers.fixtures_xsv import (
    ALL_RAGGED_ROWS,
    COLUMNS,
    PARTIAL_RAGGED_ROWS,
    VALID_ROWS,
    WriteFile,
    build_xsv_content,
    resolve_qsv_cmd,
)

ROWS_INVALID_NUMBER: Final[list[list[str]]] = [
    ["10", "2023-01-15", "3.14", "true", "key:value1"],
    ["-1", "2022-01-01", "", "false", "a:b"],
]
ROWS_INVALID_DATE: Final[list[list[str]]] = [
    ["2", "not-a-date", "3.14", "true", "key:value1"],
    ["4", "2501-51-61", "1", "false", "nug:get"],
]
ROWS_INVALID_STRING: Final[list[list[str]]] = [
    ["2", "2023-01-15", "3.14", "true", "badstring"],
    ["4", "2020-05-15", "", "false", "whatever"],
]
ROWS_PADDED_WHITESPACE: Final[list[list[str]]] = [
    [" 2 ", " 2023-01-15 ", "3.14", "true", " key:value1 "],
    [" 2", " 2023-01-15    ", "   ", "   true", " key:value2                            \r"],
]

INVALID_UTF8_WITH_NULLS: Final[bytes] = b"col1,col2,NA,NA,\xff\n\xff\xfe,col2,\xff\xfe,NA,\xee\n"
INVALID_UTF8_NO_NULLS: Final[bytes] = b"col1,col2,\xfe, ,\xff\n\xff\xfe,col2,\xff\xfe,1234,\xee\n"
INVALID_UTF8_MIXED: Final[bytes] = INVALID_UTF8_NO_NULLS + INVALID_UTF8_WITH_NULLS


class NullValueCase(NamedTuple):
    """A null placeholder value paired with the regex that should match (and only match) it.

    :param placeholder: literal text appearing in the source data that represents a null value
    :param regex: Rust-compatible regex passed as `null_regex` to match `placeholder` exactly
    """

    placeholder: str
    regex: str


# Generic null value
NULL_PLACEHOLDER: Final[str] = "NA"
NULL_REGEX: Final[str] = r"^NA$"


# Anchored so that each regex matches only a field consisting entirely of the placeholder text,
# not fields that merely contain it as a substring (e.g. "national" should not match "na").
NULL_REGEX_CASES: Final[list[NullValueCase]] = [
    NullValueCase(placeholder="null", regex=r"^null$"),
    NullValueCase(placeholder="NULL", regex=r"^NULL$"),
    NullValueCase(placeholder="None", regex=r"^None$"),
    NullValueCase(placeholder="N/A", regex=r"^N/A$"),
    NullValueCase(placeholder="na", regex=r"^na$"),
    NullValueCase(placeholder="NA", regex=r"^NA$"),
    # Contains a regex metacharacter ('.') that must be escaped for the match to be exact.
    NullValueCase(placeholder="n.a.", regex=r"^n\.a\.$"),
]

# A single regex, case-insensitively matching several differently-cased spellings of "na" that
# might appear across different rows of the same file.
MIXED_CASE_NULL_REGEX: Final[str] = r"(?i)^na$"
ROWS_WITH_MIXED_CASE_NULLS: Final[list[list[str]]] = [
    ["2", "2023-01-15", "NA", "true", "key:value1"],
    ["3", "2023-02-20", "na", "false", "key:value2"],
    ["4", "2023-03-25", "Na", "true", "key:value3"],
]


def rows_with_null_placeholder(placeholder: str) -> list[list[str]]:
    """Build a small set of otherwise-valid rows using `placeholder` as the (to-be-replaced) float value.

    :param placeholder: literal text to insert into the `float` column of each row
    :return: a list of rows suitable for passing to `build_xsv_content`
    """
    return [
        ["2", "2023-01-15", placeholder, "true", "key:value1"],
        ["3", "2023-02-20", placeholder, "false", "key:value2"],
    ]


ROWS_WITH_NULLS: Final[list[list[str]]] = rows_with_null_placeholder(NULL_PLACEHOLDER)
# A single regex with alternation, matching several *different* null-value spellings (not just
# case variants of the same word) that might appear together in one file.
MULTI_SPELLING_NULL_REGEX: Final[str] = r"^n(a|ull|one)$"
ROWS_WITH_MULTIPLE_NULL_SPELLINGS: Final[list[list[str]]] = [
    ["2", "2023-01-15", "na", "true", "key:value1"],
    ["3", "2023-02-20", "null", "false", "key:value2"],
    ["4", "2023-02-20", "none", "false", "key:value3"],
]


"""qsv_check"""


@pytest.mark.usefixtures("qsv_cmd")
def test_qsv_check_pass_qsv_found() -> None:
    """qsv_check returns the resolved binary path when qsv meets the minimum version."""
    output = qsv_check()
    assert output


@pytest.mark.usefixtures("qsv_cmd")
def test_qsv_check_fail_qsv_version_unexpected_output(monkeypatch: pytest.MonkeyPatch) -> None:
    """qsv_check raises RuntimeError when `qsv --version` exits non-zero on real binary failure."""
    original_subprocess_fn = subprocess.run

    def _patched(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[Any]:
        corrupted_cmd = [*cmd[:2], "--some-invalid-flag", *cmd[2:]]
        return original_subprocess_fn(corrupted_cmd, **kwargs)  # type: ignore[call-overload]

    monkeypatch.setattr(subprocess, "run", _patched)

    err_regex = re.compile(r"`qsv --version` exited with code \d+; STDERR: ")
    with pytest.raises(RuntimeError, match=err_regex) as exc_info:
        qsv_check()
    assert not isinstance(exc_info.value, QsvNotFoundError)


@pytest.mark.parametrize(
    ("returncode", "stderr", "expected_match"),
    [
        pytest.param(
            1,
            "This wasn't supposed to happen",
            r"^`qsv --version` exited with code 1; STDERR: This wasn't supposed to happen$",
            id="with-stderr",
        ),
        pytest.param(
            2,
            "   ",
            r"^`qsv --version` exited with code 2$",
            id="whitespace-stderr",
        ),
    ],
)
def test_qsv_check_fail_qsv_version_throws_error(
    monkeypatch: pytest.MonkeyPatch,
    mock_qsv_run: Callable[..., MagicMock],
    returncode: int,
    stderr: str,
    expected_match: str,
) -> None:
    """qsv_check raises RuntimeError with exit code and optional STDERR when `qsv --version` fails."""
    monkeypatch.setenv(QSV_BIN_ENV_VAR, FAKE_QSV_CMD)
    mock_qsv_run(returncode=returncode, stderr=stderr)
    with pytest.raises(RuntimeError, match=expected_match) as exc_info:
        qsv_check()
    assert not isinstance(exc_info.value, QsvNotFoundError)


@pytest.mark.parametrize("env_value", [None, ""], ids=["unset", "empty"])
def test_qsv_check_fail_qsv_not_found(monkeypatch: pytest.MonkeyPatch, env_value: str | None) -> None:
    """qsv_check raises QsvNotFoundError when neither QSV_BIN nor PATH provides qsv."""
    monkeypatch.setattr(shutil, "which", lambda _name: None)
    if env_value is None:
        monkeypatch.delenv(QSV_BIN_ENV_VAR, raising=False)
    else:
        monkeypatch.setenv(QSV_BIN_ENV_VAR, env_value)

    with pytest.raises(QsvNotFoundError, match="Could not locate the qsv binary"):
        qsv_check()


# oh crap, no QSV!
def test_run_qsv_input_fail_qsv_binary_not_found(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
) -> None:
    """Pin down current behaviour when qsv_cmd points at a nonexistent executable.

    subprocess.run raises FileNotFoundError from within _run_qsv_step, which is converted into
    an ErrorRecord.
    """
    monkeypatch.setenv("PATH", str(tmp_path))
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    input_file_name = write_validator_input_file(args, write_working_file, suffix=HEADER_SUFFIX)

    result = run_qsv_input(args, input_file_name)

    assert result is None
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert "No such file or directory: 'mock-qsv'" in error.message


# run_qsv_input tests with mocked qsv
def test_run_qsv_input_mocked_qsv_pass_returns_cleaned_file_name(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """On a simulated exit code 0, the expected -cleaned file name is returned and populated."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    input_file_name = write_validator_input_file(args, write_working_file, suffix=HEADER_SUFFIX)
    mock_qsv_run(returncode=0, output_content="mocked cleaned output\n")

    result = run_qsv_input(args, input_file_name)

    expected_output = f"{args.xsv_file_base_name}{CLEANED_SUFFIX}{args.ext}"
    assert result == expected_output
    assert (args.tmp_dir_path / expected_output).read_text() == "mocked cleaned output\n"
    assert args.errors == []


def test_run_qsv_input_mocked_qsv_pass_invokes_expected_command(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """The constructed qsv command and subprocess kwargs match what run_qsv_input is documented to build."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    input_file_name = write_validator_input_file(args, write_working_file, suffix=HEADER_SUFFIX)
    mock = mock_qsv_run(returncode=0, output_content="content\n")

    run_qsv_input(args, input_file_name)

    output_file_name = f"{args.xsv_file_base_name}{CLEANED_SUFFIX}{args.ext}"
    mock.assert_called_once()
    (cmd,), kwargs = mock.call_args
    assert cmd == [
        FAKE_QSV_CMD,
        "input",
        "--trim-headers",
        "--trim-fields",
        "--encoding-errors",
        "strict",
        "--quote-style",
        QuoteStyle.necessary.value,
        "--delimiter",
        STANDARD_DELIMITER,
        "--output",
        str(args.tmp_dir_path / output_file_name),
        str(args.tmp_dir_path / input_file_name),
    ]
    assert kwargs["text"] is True
    assert kwargs["env"] == args.qsv_env


@pytest.mark.parametrize(
    ("quote", "escape"),
    [
        pytest.param("'", None, id="quote-only"),
        pytest.param(None, "\\", id="escape-only"),
        pytest.param("'", "\\", id="quote-and-escape"),
    ],
)
def test_run_qsv_input_mocked_qsv_pass_omits_quote_and_escape_flags(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
    quote: str | None,
    escape: str | None,
) -> None:
    """run_qsv_input omits --quote, --escape, and --no-quoting because first-pass validate normalizes quoting."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source, quote=quote, escape=escape)
    input_file_name = write_validator_input_file(args, write_working_file, suffix=HEADER_SUFFIX)
    mock = mock_qsv_run(returncode=0, output_content="content\n")

    run_qsv_input(args, input_file_name)

    output_file_name = f"{args.xsv_file_base_name}{CLEANED_SUFFIX}{args.ext}"
    mock.assert_called_once()
    (cmd,), kwargs = mock.call_args
    assert cmd == [
        FAKE_QSV_CMD,
        "input",
        "--trim-headers",
        "--trim-fields",
        "--encoding-errors",
        "strict",
        "--quote-style",
        QuoteStyle.necessary.value,
        "--delimiter",
        STANDARD_DELIMITER,
        "--output",
        str(args.tmp_dir_path / output_file_name),
        str(args.tmp_dir_path / input_file_name),
    ]
    assert kwargs["text"] is True
    assert kwargs["env"] == args.qsv_env


@pytest.mark.parametrize("delimiter", DELIMITERS)
def test_run_qsv_input_mocked_qsv_pass_always_uses_standard_delimiter(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
    delimiter: str,
) -> None:
    """run_qsv_input always passes STANDARD_DELIMITER regardless of source schema delimiter."""
    source = write_source_file(
        build_xsv_content(VALID_ROWS, header=COLUMNS, delimiter=delimiter), f"data{SOURCE_EXTENSIONS[delimiter]}"
    )
    args = make_mock_args(source, delimiter=delimiter)
    input_file_name = write_validator_input_file(
        args, write_working_file, suffix=HEADER_SUFFIX, delimiter=STANDARD_DELIMITER
    )
    mock = mock_qsv_run(returncode=0, output_content="content\n")

    run_qsv_input(args, input_file_name)

    (cmd,), _ = mock.call_args
    assert cmd[cmd.index("--delimiter") + 1] == STANDARD_DELIMITER


def test_run_qsv_input_mocked_qsv_fail_records_error_without_invoking_qsv_when_input_file_missing(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """A missing input file records an error and the (mocked) subprocess.run is never called."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    mock = mock_qsv_run(returncode=0, output_content="content\n")

    result = run_qsv_input(args, "does-not-exist.csv")

    assert result is None
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.message.startswith(f"Input file not found at {args.tmp_dir_path / 'does-not-exist.csv'!s}")

    mock.assert_not_called()


@pytest.mark.parametrize("returncode", [1, 2, 127, 255])
@pytest.mark.parametrize(
    "output_content",
    [None, "unexpected output written despite failure\n"],
    ids=["no-output-file-written", "output-file-written-anyway"],
)
def test_run_qsv_input_mocked_qsv_fail_records_error_and_returns_none_on_nonzero_exit(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
    returncode: int,
    output_content: str | None,
) -> None:
    """Any non-zero exit code is records a single ErrorRecord and returns None."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    input_file_name = write_validator_input_file(args, write_working_file, suffix=HEADER_SUFFIX)
    mock_qsv_run(returncode=returncode, stderr="simulated failure", output_content=output_content)

    result = run_qsv_input(args, input_file_name)

    assert result is None
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode == returncode
    assert error.message == "simulated failure"


# run_qsv_input, real qsv!
def test_run_qsv_input_pass_returns_cleaned_file_name(
    make_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile, write_working_file: WriteFile
) -> None:
    """On success, the -cleaned file is written to tmp_dir_path and its name is returned."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_args(source)
    input_file_name = write_validator_input_file(
        args, write_working_file, suffix=HEADER_SUFFIX, delimiter=STANDARD_DELIMITER
    )

    result = run_qsv_input(args, input_file_name)

    expected_output = f"{args.xsv_file_base_name}{CLEANED_SUFFIX}{args.ext}"
    assert result == expected_output
    assert (args.tmp_dir_path / expected_output).is_file()
    assert args.errors == []


def test_run_qsv_input_pass_trims_header_and_field_whitespace(
    make_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile, write_working_file: WriteFile
) -> None:
    """--trim-headers/--trim-fields strip surrounding whitespace from every field, including the header."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_args(source)
    input_file_name = f"{args.xsv_file_base_name}{HEADER_SUFFIX}{args.ext}"
    padded_header = [f" {c} " for c in COLUMNS]
    write_working_file(
        build_xsv_content(ROWS_PADDED_WHITESPACE, header=padded_header, delimiter=STANDARD_DELIMITER),
        input_file_name,
    )

    result = run_qsv_input(args, input_file_name)

    assert result is not None
    rows = parse_xsv((args.tmp_dir_path / result).read_text())
    assert rows[0] == COLUMNS
    for row in rows[1:]:
        for field in row:
            assert field == field.strip()


@pytest.mark.parametrize("delimiter", DELIMITERS)
def test_run_qsv_input_pass_outputs_standardized_csv_across_source_delimiters(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    delimiter: str,
) -> None:
    """run_qsv_input reads and writes standardized CSV regardless of the source schema delimiter."""
    content = build_xsv_content(VALID_ROWS, header=COLUMNS, delimiter=delimiter)
    source = write_source_file(content, f"data{SOURCE_EXTENSIONS[delimiter]}")
    args = make_args(source, delimiter=delimiter)
    input_file_name = write_validator_input_file(
        args, write_working_file, suffix=HEADER_SUFFIX, delimiter=STANDARD_DELIMITER
    )

    result = run_qsv_input(args, input_file_name)
    assert result is not None

    expected_output = f"{args.xsv_file_base_name}{CLEANED_SUFFIX}{args.ext}"
    assert result == expected_output
    rows = parse_xsv((args.tmp_dir_path / result).read_text(), delimiter=STANDARD_DELIMITER)
    assert rows[0] == COLUMNS
    assert rows[1:] == VALID_ROWS


def test_run_qsv_input_pass_header_only_file(
    make_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile, write_working_file: WriteFile
) -> None:
    """A file containing only a header row (no data rows) is valid input to `qsv input`."""
    source = write_source_file(build_xsv_content([], header=COLUMNS), "data.tsv")
    args = make_args(source)
    input_file_name = write_validator_input_file(
        args, write_working_file, rows=[], suffix=HEADER_SUFFIX, delimiter=STANDARD_DELIMITER
    )

    result: str | None = run_qsv_input(args, input_file_name)
    assert result

    expected_output = f"{args.xsv_file_base_name}{CLEANED_SUFFIX}{args.ext}"
    assert result == expected_output
    rows = parse_xsv((args.tmp_dir_path / result).read_text())
    assert rows == [COLUMNS]
    assert args.errors == []


@pytest.mark.parametrize("comment_char", ["#", ";", "!", "%"])
def test_run_qsv_input_pass_preserves_column_one_values_starting_with_comment_char(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    comment_char: str,
) -> None:
    """run_qsv_input runs without QSV_COMMENT_CHAR so unquoted column-1 values starting with comment_char survive."""
    rows_with_comment_prefix = [
        [f"{comment_char}row1", "2023-01-15", "3.14", "true", "key:value1"],
        ["3", "2023-02-20", "1.11", "false", f"{comment_char}value2"],
    ]
    content = build_xsv_content(rows_with_comment_prefix, header=COLUMNS, delimiter=STANDARD_DELIMITER)

    source = write_source_file(content, "data.tsv")
    args = make_args(source, comment_char=comment_char)
    input_file_name = f"{args.xsv_file_base_name}{HEADER_SUFFIX}{args.ext}"
    write_working_file(content, input_file_name)

    result = run_qsv_input(args, input_file_name)

    assert result is not None
    rows = parse_xsv((args.tmp_dir_path / result).read_text())
    assert rows[0] == COLUMNS
    assert rows[1:] == rows_with_comment_prefix
    assert args.errors == []


def test_run_qsv_input_pass_reads_standard_double_quoted_output_from_validate(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
) -> None:
    """run_qsv_input preserves embedded delimiters and unescapes doubled quotes from standard double-quoted files."""
    raw_content = 'number,date,float,boolean,string\n2,2023-01-15,3.14,true,"key:value1, ""quoted"""\n'
    source = write_source_file(raw_content, "data.csv")
    args = make_args(source, delimiter=",", quote="'", escape="\\")
    input_file_name = f"{args.xsv_file_base_name}{HEADER_SUFFIX}{args.ext}"
    write_working_file(raw_content, input_file_name)

    result = run_qsv_input(args, input_file_name)

    assert result is not None
    assert args.errors == []
    output_rows = list(csv.reader((args.tmp_dir_path / result).read_text().splitlines(), delimiter=STANDARD_DELIMITER))
    assert output_rows == [COLUMNS, ["2", "2023-01-15", "3.14", "true", 'key:value1, "quoted"']]


# Failure states


def test_run_qsv_input_fail_records_error_when_input_file_missing(
    make_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile
) -> None:
    """If input_file_name doesn't exist in tmp_dir_path, an error is recorded before qsv is even invoked."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_args(source)

    result = run_qsv_input(args, "does-not-exist.csv")

    assert result is None
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.message.startswith(f"Input file not found at {args.tmp_dir_path / 'does-not-exist.csv'!s}")


@pytest.mark.parametrize("ragged_row_fixture", [PARTIAL_RAGGED_ROWS, ALL_RAGGED_ROWS])
def test_run_qsv_input_fail_ragged_records_error_and_returns_none(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    ragged_row_fixture: list[list[str]],
) -> None:
    """A file with ragged rows triggers qsv to exit with return code 1.

    Note that qsv streams to the output file, so a partial output file will be produced if it exits partway through.
    """
    source = write_source_file(build_xsv_content(ragged_row_fixture, header=COLUMNS), "data.tsv")
    args = make_args(source)
    input_file_name = write_validator_input_file(
        args, write_working_file, rows=ragged_row_fixture, suffix=HEADER_SUFFIX, delimiter=STANDARD_DELIMITER
    )

    result = run_qsv_input(args, input_file_name)

    assert result is None
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode == 1
    assert error.message.startswith("Invalid CSV. Last valid row")

    # partial output file is produced
    output_file_name = f"{args.xsv_file_base_name}{CLEANED_SUFFIX}{args.ext}"
    assert (args.tmp_dir_path / output_file_name).exists()


@pytest.mark.parametrize("utf8_lines", [INVALID_UTF8_WITH_NULLS, INVALID_UTF8_NO_NULLS, INVALID_UTF8_MIXED])
def test_run_qsv_input_fail_records_error_and_returns_none_on_invalid_utf8(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    utf8_lines: bytes,
) -> None:
    """--encoding-errors strict causes real qsv input failure on malformed UTF-8; recorded as a soft ErrorRecord."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_args(source)
    input_file_name = f"{args.xsv_file_base_name}{HEADER_SUFFIX}{args.ext}"
    write_working_file(utf8_lines, input_file_name)

    result = run_qsv_input(args, input_file_name)

    assert result is None
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode == 5  # noqa: PLR2004
    assert error.message.startswith("encoding error: STRICT. Invalid UTF8 - ")

    # partial output file is produced
    output_file_name = f"{args.xsv_file_base_name}{CLEANED_SUFFIX}{args.ext}"
    assert (args.tmp_dir_path / output_file_name).exists()


@pytest.mark.usefixtures("with_invalid_flag_injected")
def test_run_qsv_input_fail_records_error_on_bad_cli_flag(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
) -> None:
    """A malformed CLI invocation (bad flag) is recorded as an ErrorRecord, and returns None."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_args(source)
    input_file_name = write_validator_input_file(
        args, write_working_file, suffix=HEADER_SUFFIX, delimiter=STANDARD_DELIMITER
    )

    result = run_qsv_input(args, input_file_name)

    assert result is None
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode != 0
    assert error.message.startswith("Unknown flag: '--some-invalid-flag'")


"""run_qsv_null_replacement"""


# run_qsv_null_replacement -- mocked qsv
def test_run_qsv_null_replacement_mocked_qsv_pass_returns_norm_file_name(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """On a simulated exit code 0, the expected -norm file name is returned and populated."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source, null_regex=NULL_REGEX)
    input_file_name = write_validator_input_file(args, write_working_file, VALID_ROWS, CLEANED_SUFFIX)
    mock_qsv_run(returncode=0, output_content="mocked normalised output\n")

    result = run_qsv_null_replacement(args, input_file_name)

    expected_output = f"{args.xsv_file_base_name}{NORM_SUFFIX}{args.ext}"
    assert result == expected_output
    assert (args.tmp_dir_path / expected_output).read_text() == "mocked normalised output\n"
    assert args.errors == []


def test_run_qsv_null_replacement_mocked_qsv_pass_invokes_expected_command_without_regex_cols(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """When null_cols is unset, no -s flag/columns are added to the command."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source, null_regex=NULL_REGEX)
    input_file_name = write_validator_input_file(args, write_working_file, VALID_ROWS, CLEANED_SUFFIX)
    mock = mock_qsv_run(returncode=0, output_content="content\n")

    run_qsv_null_replacement(args, input_file_name)

    output_file_name = f"{args.xsv_file_base_name}{NORM_SUFFIX}{args.ext}"
    mock.assert_called_once()
    (cmd,), kwargs = mock.call_args
    assert cmd == [
        FAKE_QSV_CMD,
        "replace",
        "--not-one",
        "--delimiter",
        STANDARD_DELIMITER,
        "--output",
        str(args.tmp_dir_path / output_file_name),
        NULL_REGEX,
        "",
        str(args.tmp_dir_path / input_file_name),
    ]
    assert kwargs["text"] is True
    assert kwargs["env"] == args.qsv_env


def test_run_qsv_null_replacement_mocked_qsv_pass_invokes_expected_command_with_regex_cols(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """Ensure that the `cols` to be regexed are correctly conveyed to qsv."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source, null_regex=NULL_REGEX, null_cols=["float", "string"])
    input_file_name = write_validator_input_file(args, write_working_file, VALID_ROWS, CLEANED_SUFFIX)
    mock = mock_qsv_run(returncode=0, output_content="content\n")

    run_qsv_null_replacement(args, input_file_name)

    output_file_name = f"{args.xsv_file_base_name}{NORM_SUFFIX}{args.ext}"
    mock.assert_called_once()
    (cmd,), _ = mock.call_args
    assert cmd == [
        FAKE_QSV_CMD,
        "replace",
        "--not-one",
        "--delimiter",
        STANDARD_DELIMITER,
        "--output",
        str(args.tmp_dir_path / output_file_name),
        "-s",
        "float,string",
        NULL_REGEX,
        "",
        str(args.tmp_dir_path / input_file_name),
    ]


@pytest.mark.parametrize("delimiter", DELIMITERS)
def test_run_qsv_null_replacement_mocked_qsv_pass_always_uses_standard_delimiter(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
    delimiter: str,
) -> None:
    """run_qsv_null_replacement always passes STANDARD_DELIMITER regardless of source schema delimiter."""
    source = write_source_file(
        build_xsv_content(VALID_ROWS, header=COLUMNS, delimiter=delimiter), f"data{SOURCE_EXTENSIONS[delimiter]}"
    )
    args = make_mock_args(source, delimiter=delimiter, null_regex=NULL_REGEX)
    input_file_name = write_validator_input_file(
        args, write_working_file, VALID_ROWS, CLEANED_SUFFIX, delimiter=STANDARD_DELIMITER
    )
    mock = mock_qsv_run(returncode=0, output_content="content\n")

    run_qsv_null_replacement(args, input_file_name)

    (cmd,), _ = mock.call_args
    assert cmd[cmd.index("--delimiter") + 1] == STANDARD_DELIMITER


@pytest.mark.parametrize("returncode", [1, 2, 127, 255])
@pytest.mark.parametrize(
    "output_content",
    [None, "unexpected output written despite failure\n"],
    ids=["no-output-file-written", "output-file-written-anyway"],
)
def test_run_qsv_null_replacement_mocked_qsv_fail_records_error_and_returns_none_on_nonzero_exit(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
    returncode: int,
    output_content: str | None,
) -> None:
    """Any non-zero exit code is handled uniformly with an ErrorRecord and return None."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source, null_regex=NULL_REGEX)
    input_file_name = write_validator_input_file(args, write_working_file, VALID_ROWS, CLEANED_SUFFIX)
    original_input_content = (args.tmp_dir_path / input_file_name).read_text()
    mock_qsv_run(returncode=returncode, stderr="simulated failure", output_content=output_content)

    result = run_qsv_null_replacement(args, input_file_name)

    assert result is None
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode == returncode
    assert error.message == "simulated failure"

    copied_path = args.qsv_output_dir_path / input_file_name
    assert copied_path.is_file()
    assert copied_path.read_text() == original_input_content

    # the qsv-produced (ignored) output file, if any, must not be what ended up in qsv_output_dir_path
    norm_output_name = f"{args.xsv_file_base_name}{NORM_SUFFIX}{args.ext}"
    if output_content is not None:
        assert not (args.qsv_output_dir_path / norm_output_name).exists()


def test_run_qsv_null_replacement_mocked_qsv_fail_records_both_qsv_and_copy_errors_when_copy_also_fails(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """A copy failure after a qsv failure generates a second error."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source, null_regex=NULL_REGEX)
    input_file_name = write_validator_input_file(args, write_working_file, VALID_ROWS, CLEANED_SUFFIX)
    mock_qsv_run(returncode=1, stderr="simulated qsv failure", output_content=None)

    # remove the output directory out from under run_qsv_null_replacement so the subsequent
    # transfer_safely(copy, ...) call fails with a real OSError
    args.qsv_output_dir_path.rmdir()

    result = run_qsv_null_replacement(args, input_file_name)

    assert result is None
    n_expected_errors = 2
    assert len(args.errors) == n_expected_errors

    qsv_error, copy_error = args.errors
    assert qsv_error.file == args.file_name
    assert qsv_error.returncode == 1
    assert qsv_error.message == "simulated qsv failure"

    assert copy_error.file == args.file_name
    assert copy_error.returncode is None
    assert "No such file or directory" in copy_error.message


def test_run_qsv_null_replacement_mocked_qsv_fail_records_error_without_invoking_qsv_when_input_file_missing(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """A missing input file records an error and the mocked subprocess.run is never called."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source, null_regex=NULL_REGEX)
    mock = mock_qsv_run(returncode=0, output_content="content\n")

    result = run_qsv_null_replacement(args, "does-not-exist.csv")

    assert result is None
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.message.startswith(f"Input file not found at {args.tmp_dir_path / 'does-not-exist.csv'!s}")

    mock.assert_not_called()
    assert list(args.qsv_output_dir_path.iterdir()) == []


# real qsv!
@pytest.mark.parametrize(
    ("rows", "regex"),
    [
        *(
            pytest.param(rows_with_null_placeholder(case.placeholder), case.regex, id=case.placeholder)
            for case in NULL_REGEX_CASES
        ),
        pytest.param(ROWS_WITH_MIXED_CASE_NULLS, MIXED_CASE_NULL_REGEX, id="case-insensitive-mixed-spellings"),
        pytest.param(ROWS_WITH_MULTIPLE_NULL_SPELLINGS, MULTI_SPELLING_NULL_REGEX, id="alternation-multiple-spellings"),
    ],
)
def test_run_qsv_null_replacement_pass_matches_various_placeholder_regex_pairs(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    rows: list[list[str]],
    regex: str,
) -> None:
    """Each documented (placeholder, regex) pair -- including case-insensitive and alternation regexes -- replaces matching cells with empty strings."""
    source = write_source_file(build_xsv_content(rows, header=COLUMNS), "data.tsv")
    args = make_args(source, null_regex=regex)
    input_file_name = write_validator_input_file(
        args, write_working_file, rows, CLEANED_SUFFIX, delimiter=STANDARD_DELIMITER
    )

    result = run_qsv_null_replacement(args, input_file_name)

    assert result is not None
    expected_output = f"{args.xsv_file_base_name}{NORM_SUFFIX}{args.ext}"
    assert result == expected_output
    parsed = parse_xsv((args.tmp_dir_path / result).read_text())
    assert parsed[0] == COLUMNS
    float_col_index = COLUMNS.index("float")
    for row in parsed[1:]:
        assert row[float_col_index] == ""
    assert args.errors == []


@pytest.mark.parametrize("cols", [["float"], ["float", "string"]])
def test_run_qsv_null_replacement_pass_restricts_replacement_to_selected_columns(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    cols: list[str],
) -> None:
    """When null_cols is set, only the named column(s) are affected."""
    rows = [
        ["2", "2023-01-15", "NA", "true", "NA"],
        ["3", "2023-02-20", "NA", "false", "NA"],
    ]
    source = write_source_file(build_xsv_content(rows, header=COLUMNS), "data.tsv")
    args = make_args(source, null_regex=NULL_REGEX, null_cols=cols)
    input_file_name = write_validator_input_file(
        args, write_working_file, rows, CLEANED_SUFFIX, delimiter=STANDARD_DELIMITER
    )

    result = run_qsv_null_replacement(args, input_file_name)

    assert result is not None
    parsed = parse_xsv((args.tmp_dir_path / result).read_text())
    float_col_index = COLUMNS.index("float")
    string_col_index = COLUMNS.index("string")
    for row in parsed[1:]:
        assert row[float_col_index] == ""
        if "string" in cols:
            assert row[string_col_index] == ""
        else:
            assert row[string_col_index] == "NA"  # untouched: not in null_cols


@pytest.mark.parametrize("delimiter", DELIMITERS)
def test_run_qsv_null_replacement_pass_outputs_standardized_csv_across_source_delimiters(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    delimiter: str,
) -> None:
    """run_qsv_null_replacement processes standardized CSV files regardless of source schema delimiter."""
    source = write_source_file(
        build_xsv_content(ROWS_WITH_NULLS, header=COLUMNS, delimiter=delimiter), f"data{SOURCE_EXTENSIONS[delimiter]}"
    )
    args = make_args(source, delimiter=delimiter, null_regex=NULL_REGEX)
    input_file_name = write_validator_input_file(
        args, write_working_file, ROWS_WITH_NULLS, CLEANED_SUFFIX, delimiter=STANDARD_DELIMITER
    )

    result = run_qsv_null_replacement(args, input_file_name)

    assert result is not None
    rows = parse_xsv((args.tmp_dir_path / result).read_text(), delimiter=STANDARD_DELIMITER)
    assert rows[0] == COLUMNS


def test_run_qsv_null_replacement_pass_returns_output_unchanged_when_no_matches_found(
    make_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile, write_working_file: WriteFile
) -> None:
    """`--not-one` means qsv still exits 0 (success) even when the regex matches nothing at all."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_args(source, null_regex=r"^this-will-never-match$")
    input_file_name = write_validator_input_file(
        args, write_working_file, VALID_ROWS, CLEANED_SUFFIX, delimiter=STANDARD_DELIMITER
    )

    result = run_qsv_null_replacement(args, input_file_name)

    assert result is not None
    assert args.errors == []
    rows = parse_xsv((args.tmp_dir_path / result).read_text())
    assert rows[1:] == VALID_ROWS


@pytest.mark.parametrize("utf8_lines", [INVALID_UTF8_NO_NULLS, INVALID_UTF8_WITH_NULLS, INVALID_UTF8_MIXED])
def test_run_qsv_null_replacement_pass_error_on_invalid_utf8_with_matches(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    utf8_lines: bytes,
) -> None:
    """Malformed (non-UTF-8) input bytes cause qsv replace to fail."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_args(source, null_regex=NULL_REGEX)
    input_file_name = f"{args.xsv_file_base_name}{CLEANED_SUFFIX}{args.ext}"
    write_working_file(utf8_lines, input_file_name)

    result = run_qsv_null_replacement(args, input_file_name)

    assert result is not None
    assert args.errors == []

    # output file will contain unicode errors
    with pytest.raises(UnicodeDecodeError, match="codec can't decode byte"):
        (args.tmp_dir_path / result).read_text()

    if utf8_lines == INVALID_UTF8_NO_NULLS:
        # output file is the same as the input file
        assert (args.tmp_dir_path / result).read_bytes() == (args.tmp_dir_path / input_file_name).read_bytes()
    else:
        # output file has been changed
        assert (args.tmp_dir_path / result).read_bytes() != (args.tmp_dir_path / input_file_name).read_bytes()


def test_run_qsv_null_replacement_fail_records_error_when_input_file_missing(
    make_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile
) -> None:
    """A missing input file records an error before qsv is ever invoked."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_args(source, null_regex=NULL_REGEX)

    result = run_qsv_null_replacement(args, "does-not-exist.csv")
    assert result is None

    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.message.startswith(f"Input file not found at {args.tmp_dir_path / 'does-not-exist.csv'!s}")


@pytest.mark.parametrize("ragged_row_fixture", [PARTIAL_RAGGED_ROWS, ALL_RAGGED_ROWS])
def test_run_qsv_null_replacement_fail_ragged_rows_records_error_and_returns_none(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    ragged_row_fixture: list[list[str]],
) -> None:
    """When rows are ragged, qsv's CSV reader fails."""
    source = write_source_file(build_xsv_content(ragged_row_fixture, header=COLUMNS), "data.tsv")
    args = make_args(source, null_regex=NULL_REGEX)
    input_file_name = write_validator_input_file(
        args, write_working_file, ragged_row_fixture, CLEANED_SUFFIX, delimiter=STANDARD_DELIMITER
    )

    result = run_qsv_null_replacement(args, input_file_name)

    assert result is None
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode != 0
    assert error.message.startswith("csv error: CSV error: ")

    copied_path = args.qsv_output_dir_path / input_file_name
    assert copied_path.is_file()
    assert copied_path.read_text() == (args.tmp_dir_path / input_file_name).read_text()
    # confirm the -norm output name specifically was NOT what got copied
    norm_output_name = f"{args.xsv_file_base_name}{NORM_SUFFIX}{args.ext}"
    assert not (args.qsv_output_dir_path / norm_output_name).exists()


"""run_qsv_validate"""


# run_qsv_validate, qsv mocked
def test_run_qsv_validate_mocked_qsv_pass_returns_valid_output_when_produced(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """--valid-output returns a 1 error code and the valid output file path is returned."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    input_file_name = write_validator_input_file(args, write_working_file, VALID_ROWS, HEADER_SUFFIX)
    files = args.generate_qsv_validate_file_names(input_file_name, first_pass=True)

    mock_qsv_run(returncode=1, output_content="mocked all-valid output\n", output_flag="--valid-output")

    result = run_qsv_validate(args, input_file_name, first_pass=True)

    assert result == files.valid_output.name
    assert files.valid_output.read_text() == "mocked all-valid output\n"
    assert args.errors == []


def test_run_qsv_validate_mocked_qsv_pass_invokes_expected_command_first_pass(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """First-pass invocations include --no-format-validation and every documented flag."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    input_file_name = write_validator_input_file(args, write_working_file, VALID_ROWS, HEADER_SUFFIX)
    files = args.generate_qsv_validate_file_names(input_file_name, first_pass=True)
    mock = mock_qsv_run(returncode=1, output_content="content\n", output_flag="--valid-output")

    run_qsv_validate(args, input_file_name, first_pass=True)

    mock.assert_called_once()
    (cmd,), kwargs = mock.call_args
    assert cmd == [
        FAKE_QSV_CMD,
        "validate",
        "--delimiter",
        args.xsv_schema.xsv_config.delimiter,
        "--quote",
        args.xsv_schema.xsv_config.quote,
        "--no-format-validation",
        "--split-ragged",
        "--trim",
        "--valid",
        args.valid_file_suffix,
        "--invalid",
        args.invalid_file_suffix,
        "--valid-output",
        str(files.valid_output),
        str(args.tmp_dir_path / input_file_name),
        str(files.schema),
    ]
    assert None not in cmd
    assert kwargs["text"] is True
    assert kwargs["env"] == args.first_pass_qsv_env


@pytest.mark.parametrize(
    ("first_pass", "quote", "escape", "no_quoting", "expected_quoting_flags"),
    [
        pytest.param(True, "'", None, False, ["--quote", "'"], id="first-pass-custom-quote"),
        pytest.param(True, '"', "\\", False, ["--quote", '"', "--escape", "\\"], id="first-pass-custom-escape"),
        pytest.param(True, "'", "\\", False, ["--quote", "'", "--escape", "\\"], id="first-pass-quote-and-escape"),
        pytest.param(True, "'", "\\", True, ["--no-quoting"], id="first-pass-no-quoting-precedence"),
        pytest.param(False, "'", "\\", True, [], id="second-pass-omits-all-quoting-flags"),
    ],
)
def test_run_qsv_validate_mocked_qsv_pass_quoting_flags(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
    first_pass: bool,
    quote: str,
    escape: str | None,
    no_quoting: bool,
    expected_quoting_flags: list[str],
) -> None:
    """First-pass invocations forward --quote/--escape or --no-quoting and comment env; second-pass omits them."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS, delimiter=","), "data.csv")
    args = make_mock_args(source, delimiter=",", quote=quote, escape=escape, no_quoting=no_quoting, comment_char="#")
    input_file_name = write_validator_input_file(
        args,
        write_working_file,
        VALID_ROWS,
        HEADER_SUFFIX if first_pass else NORM_SUFFIX,
    )
    files = args.generate_qsv_validate_file_names(input_file_name, first_pass=first_pass)
    mock = mock_qsv_run(returncode=1, output_content="content\n", output_flag="--valid-output")

    run_qsv_validate(args, input_file_name, first_pass=first_pass)

    (cmd,), kwargs = mock.call_args
    assert cmd == [
        FAKE_QSV_CMD,
        "validate",
        "--delimiter",
        args.xsv_schema.xsv_config.delimiter if first_pass else STANDARD_DELIMITER,
        *expected_quoting_flags,
        *(["--no-format-validation"] if first_pass else []),
        "--split-ragged",
        "--trim",
        "--valid",
        args.valid_file_suffix,
        "--invalid",
        args.invalid_file_suffix,
        "--valid-output",
        str(files.valid_output),
        str(args.tmp_dir_path / input_file_name),
        str(files.schema),
    ]
    assert kwargs["env"] == (args.first_pass_qsv_env if first_pass else args.qsv_env)


def test_run_qsv_validate_mocked_qsv_pass_invokes_expected_command_second_pass_omits_no_format_validation(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """Second-pass invocations omit --no-format-validation and use STANDARD_DELIMITER with comment-free env."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS, delimiter=","), "data.csv")
    args = make_mock_args(source, delimiter=",", comment_char="#")
    input_file_name = write_validator_input_file(args, write_working_file, VALID_ROWS, NORM_SUFFIX)
    mock = mock_qsv_run(returncode=1, output_content="content\n", output_flag="--valid-output")

    run_qsv_validate(args, input_file_name, first_pass=False)

    (cmd,), kwargs = mock.call_args
    assert cmd == [
        FAKE_QSV_CMD,
        "validate",
        "--delimiter",
        STANDARD_DELIMITER,
        "--split-ragged",
        "--trim",
        "--valid",
        args.valid_file_suffix,
        "--invalid",
        args.invalid_file_suffix,
        "--valid-output",
        str(args.tmp_dir_path / f"data-normalised-validated{VALID_SUFFIX}{STANDARD_EXT}"),
        str(args.tmp_dir_path / input_file_name),
        str(args.tmp_dir_path / "data-normalised-validated.jsonschema.json"),
    ]
    assert kwargs["env"] == args.qsv_env


@pytest.mark.parametrize("delimiter", [*DELIMITERS, "|"])
@pytest.mark.parametrize("first_pass", [True, False], ids=["first-pass", "second-pass"])
def test_run_qsv_validate_mocked_qsv_pass_passes_correct_delimiter(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
    delimiter: str,
    first_pass: bool,
) -> None:
    """First pass uses the source delimiter; second pass always uses STANDARD_DELIMITER."""
    suffix = SOURCE_EXTENSIONS.get(delimiter, ".psv")
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS, delimiter=delimiter), f"data{suffix}")
    args = make_mock_args(source, delimiter=delimiter)
    input_file_name = write_validator_input_file(
        args, write_working_file, VALID_ROWS, HEADER_SUFFIX if first_pass else NORM_SUFFIX
    )
    mock = mock_qsv_run(returncode=1, output_content="content\n", output_flag="--valid-output")

    run_qsv_validate(args, input_file_name, first_pass=first_pass)

    (cmd,), _ = mock.call_args
    expected_delimiter = delimiter if first_pass else STANDARD_DELIMITER
    assert cmd[cmd.index("--delimiter") + 1] == expected_delimiter


def test_run_qsv_validate_mocked_qsv_pass_recovers_valid_lines(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """Valid lines can be recovered if there are a non-zero number of non-header lines in the -valid file.

    When --valid-output isn't produced but qsv's default-named .valid file contains recoverable
    (non-header) rows, run_qsv_validate records the error, copies all present files to
    qsv_output_dir_path, and moves the valid subset into the --valid-output path.
    """
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    input_file_name = write_validator_input_file(args, write_working_file, VALID_ROWS, HEADER_SUFFIX)
    files = args.generate_qsv_validate_file_names(input_file_name, first_pass=True)
    output = files.valid_output
    errors_file = files.errors
    valid_lines_file = files.valid_lines
    invalid_lines_file = files.invalid_lines

    mock_qsv_run(
        returncode=1,
        stderr="1 out of 3 records invalid",
        extra_files={
            valid_lines_file: build_xsv_content(VALID_ROWS[:1], header=COLUMNS),
            invalid_lines_file: build_xsv_content(VALID_ROWS[1:], header=COLUMNS),
            errors_file: "row 2: field 'float': simulated error\n",
        },
    )

    result = run_qsv_validate(args, input_file_name, first_pass=True)

    assert result == output.name
    assert output.read_text() == build_xsv_content(VALID_ROWS[:1], header=COLUMNS)
    # the qsv-named valid file was moved (not copied) within tmp_dir_path, so it no longer exists there
    assert not valid_lines_file.exists()

    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode == 1
    assert error.message == "1 out of 3 records invalid"

    # all three qsv-produced files should have been copied to qsv_output_dir_path under their own names
    assert (args.qsv_output_dir_path / valid_lines_file.name).read_text() == build_xsv_content(
        VALID_ROWS[:1], header=COLUMNS
    )
    assert (args.qsv_output_dir_path / invalid_lines_file.name).is_file()
    assert (args.qsv_output_dir_path / errors_file.name).is_file()


def test_run_qsv_validate_mocked_qsv_fail_returns_none_when_valid_file_only_contains_header(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """If the valid lines file has no non-header lines, run_qsv_validate returns None."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    input_file_name = write_validator_input_file(args, write_working_file, VALID_ROWS, HEADER_SUFFIX)
    files = args.generate_qsv_validate_file_names(input_file_name, first_pass=True)
    output = files.valid_output
    errors_file = files.errors
    valid_lines_file = files.valid_lines
    invalid_lines_file = files.invalid_lines

    mock_qsv_run(
        returncode=1,
        stderr="all records invalid",
        extra_files={
            valid_lines_file: build_xsv_content([], header=COLUMNS),  # header only
            invalid_lines_file: build_xsv_content(VALID_ROWS, header=COLUMNS),
            errors_file: "all rows failed\n",
        },
    )

    result = run_qsv_validate(args, input_file_name, first_pass=True)

    assert result is None
    assert not output.exists()
    # since it was only copied, not moved, the original (header-only) file remains in tmp_dir_path
    assert valid_lines_file.exists()
    assert not (args.qsv_output_dir_path / valid_lines_file.name).is_file()
    assert len(args.errors) == 1


def test_run_qsv_validate_mocked_qsv_fail_returns_none_when_no_output_files_produced_at_all(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """Simulate a total failure, with no output files produced.

    A total failure with no output files at all (e.g. a config-level problem) still results in
    a single recorded ErrorRecord and a None return, with nothing to copy to qsv_output_dir_path.
    """
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    input_file_name = write_validator_input_file(args, write_working_file, VALID_ROWS, HEADER_SUFFIX)
    expected_returncode = 2
    mock_qsv_run(returncode=expected_returncode, stderr="bad schema")

    output_dir_before = snapshot_dir(args.qsv_output_dir_path)
    result = run_qsv_validate(args, input_file_name, first_pass=True)

    assert result is None
    assert snapshot_dir(args.qsv_output_dir_path) == output_dir_before
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.returncode == expected_returncode
    assert error.message == "bad schema"


def test_run_qsv_validate_mocked_qsv_fail_returns_none_when_move_of_valid_lines_fails(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If the valid_lines_file cannot be successfully renamed, run_qsv_validate returns None."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    input_file_name = write_validator_input_file(args, write_working_file, VALID_ROWS, HEADER_SUFFIX)
    files = args.generate_qsv_validate_file_names(input_file_name, first_pass=True)
    errors_file = files.errors
    valid_lines_file = files.valid_lines
    invalid_lines_file = files.invalid_lines

    mock_qsv_run(
        returncode=1,
        stderr="mixed results",
        extra_files={
            valid_lines_file: build_xsv_content(VALID_ROWS, header=COLUMNS),
            invalid_lines_file: build_xsv_content([], header=COLUMNS),
            errors_file: "some rows failed\n",
        },
    )
    original_transfer_safely = qsv.transfer_safely
    monkeypatch.setattr(
        qsv,
        "transfer_safely",
        lambda op, src, dst, a: False if op is qsv.move else original_transfer_safely(op, src, dst, a),
    )

    result = run_qsv_validate(args, input_file_name, first_pass=True)

    assert result is None
    # no errors to check as the whole function was bypassed


def test_run_qsv_validate_mocked_qsv_fail_records_error_without_invoking_qsv_when_input_file_missing(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """A missing input file records an error and the mocked subprocess.run is never called."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    mock = mock_qsv_run(returncode=0, output_content="content\n", output_flag="--valid-output")

    result = run_qsv_validate(args, "does-not-exist.csv", first_pass=True)

    assert result is None
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.message.startswith(f"Input file not found at {args.tmp_dir_path / 'does-not-exist.csv'!s}")

    mock.assert_not_called()


# qsv validate, real qsv binary used
def test_run_qsv_validate_pass_all_valid_first_pass_returns_valid_output_directly(
    make_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile, write_working_file: WriteFile
) -> None:
    """All rows valid: qsv writes to --valid-output, return value is the --valid-output file name.

    When every row is structurally valid, qsv writes directly to --valid-output; run_qsv_validate
    returns that file name immediately, without recording an error, regardless of qsv's exit code.
    """
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_args(source)
    input_file_name = write_validator_input_file(args, write_working_file, VALID_ROWS, HEADER_SUFFIX)
    files = args.generate_qsv_validate_file_names(input_file_name, first_pass=True)
    output = files.valid_output

    result = run_qsv_validate(args, input_file_name, first_pass=True)
    assert result is not None

    assert result == output.name
    assert args.tmp_dir_path / result == output
    rows = parse_xsv((args.tmp_dir_path / result).read_text())
    assert rows[0] == COLUMNS
    assert rows[1:] == VALID_ROWS
    assert args.errors == []


def test_run_qsv_validate_pass_all_valid_second_pass_returns_valid_output_directly(
    make_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile, write_working_file: WriteFile
) -> None:
    """Same all-valid behaviour holds for the stricter, format-checking second pass."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_args(source)
    input_file_name = write_validator_input_file(
        args, write_working_file, VALID_ROWS, NORM_SUFFIX, delimiter=STANDARD_DELIMITER
    )
    files = args.generate_qsv_validate_file_names(input_file_name, first_pass=False)
    output = files.valid_output

    result = run_qsv_validate(args, input_file_name, first_pass=False)
    assert result == output.name
    assert args.errors == []


def test_run_qsv_validate_pass_recovers_valid_lines_from_partially_ragged_input(
    make_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile, write_working_file: WriteFile
) -> None:
    """Run qsv validate over a file with some ragged rows.

    With a mix of valid and ragged rows, --split-ragged routes the bad row to .invalid while
    the good rows land in the qsv-default-named .valid file; run_qsv_validate records the resulting
    non-zero-exit-code error, copies all produced files to qsv_output_dir_path, and promotes the
    recovered valid subset to the --valid-output path, returning its name.
    """
    source = write_source_file(build_xsv_content(PARTIAL_RAGGED_ROWS, header=COLUMNS), "data.tsv")
    args = make_args(source)
    input_file_name = write_validator_input_file(args, write_working_file, PARTIAL_RAGGED_ROWS, HEADER_SUFFIX)
    files = args.generate_qsv_validate_file_names(input_file_name, first_pass=True)
    output = files.valid_output
    errors_file = files.errors
    valid_lines_file = files.valid_lines
    invalid_lines_file = files.invalid_lines

    result = run_qsv_validate(args, input_file_name, first_pass=True)

    assert result == output.name
    assert output.is_file()
    assert non_header_lines_present(output)

    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode == 1
    assert error.message == "1 out of 3 records invalid."

    # the qsv-default-named valid/invalid/errors files should have been copied to qsv_output_dir_path
    for f in [errors_file, valid_lines_file, invalid_lines_file]:
        assert (args.qsv_output_dir_path / f.name).is_file()
        if f == valid_lines_file:
            assert not f.exists()
        else:
            assert f.is_file()


def test_run_qsv_validate_fail_all_rows_ragged_returns_none(
    make_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile, write_working_file: WriteFile
) -> None:
    """Run qsv validate over a file where all rows are ragged.

    When every row is ragged, the qsv-default .valid file ends up containing only the header
    (no recoverable data), so run_qsv_validate records the error but returns None -- there is nothing
    worth promoting to a --valid-output file.
    """
    source = write_source_file(build_xsv_content(ALL_RAGGED_ROWS, header=COLUMNS), "data.tsv")
    args = make_args(source)
    input_file_name = write_validator_input_file(args, write_working_file, ALL_RAGGED_ROWS, HEADER_SUFFIX)
    files = args.generate_qsv_validate_file_names(input_file_name, first_pass=True)
    output = files.valid_output
    errors_file = files.errors
    valid_lines_file = files.valid_lines
    invalid_lines_file = files.invalid_lines

    result = run_qsv_validate(args, input_file_name, first_pass=True)

    assert result is None
    assert not output.is_file()
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode == 1
    assert error.message == "2 out of 2 records invalid."

    # the qsv-default-named valid/invalid/errors files should have been copied to qsv_output_dir_path
    for f in [errors_file, valid_lines_file, invalid_lines_file]:
        assert f.is_file()
        if f == valid_lines_file:
            assert not (args.qsv_output_dir_path / f.name).exists()
        else:
            assert (args.qsv_output_dir_path / f.name).is_file()


@pytest.mark.parametrize(
    "invalid_rows",
    [
        pytest.param(ROWS_INVALID_NUMBER, id="invalid-number"),
        pytest.param(ROWS_INVALID_DATE, id="invalid-date"),
        pytest.param(ROWS_INVALID_STRING, id="invalid-string"),
    ],
)
def test_run_qsv_validate_fail_second_pass_catches_field_format_errors(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    invalid_rows: list[list[str]],
) -> None:
    """Ensure that field format checks are executed when first_pass=False.

    Field-format checks (number/date/string pattern) are only enforced on the second pass
    (--no-format-validation is omitted); rows that would structurally pass the loose first-pass
    schema are correctly rejected here, with every row invalid and no valid rows to recover.
    """
    source = write_source_file(build_xsv_content(invalid_rows, header=COLUMNS), "data.tsv")
    args = make_args(source)
    input_file_name = write_validator_input_file(
        args, write_working_file, invalid_rows, NORM_SUFFIX, delimiter=STANDARD_DELIMITER
    )
    files = args.generate_qsv_validate_file_names(input_file_name, first_pass=False)
    output = files.valid_output
    errors_file = files.errors
    valid_lines_file = files.valid_lines
    invalid_lines_file = files.invalid_lines

    result = run_qsv_validate(args, input_file_name, first_pass=False)

    assert result is None
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode == 1
    assert error.message == "2 out of 2 records invalid."

    # errors and invalid output files produced
    # no valid lines file as all lines were invalid
    assert set(args.qsv_output_dir_path.iterdir()) == {
        args.qsv_output_dir_path / f.name for f in [errors_file, invalid_lines_file]
    }
    assert valid_lines_file.exists()
    assert not non_header_lines_present(valid_lines_file)
    assert not output.exists()


def test_run_qsv_validate_pass_second_pass_recovers_valid_rows_mixed_with_invalid(
    make_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile, write_working_file: WriteFile
) -> None:
    """Second pass validation: valid and invalid rows; files copied to output dir.

    A mix of valid and format-invalid rows on the second pass still recovers the valid subset,
    exactly as the first-pass ragged-row recovery case does.
    """
    mixed_rows = [*VALID_ROWS, *ROWS_INVALID_DATE]
    source = write_source_file(build_xsv_content(mixed_rows, header=COLUMNS), "data.tsv")
    args = make_args(source)
    input_file_name = write_validator_input_file(
        args, write_working_file, mixed_rows, NORM_SUFFIX, delimiter=STANDARD_DELIMITER
    )
    files = args.generate_qsv_validate_file_names(input_file_name, first_pass=False)
    output = files.valid_output
    errors_file = files.errors
    valid_lines_file = files.valid_lines
    invalid_lines_file = files.invalid_lines

    result = run_qsv_validate(args, input_file_name, first_pass=False)

    assert result == output.name
    recovered_rows = parse_xsv(output.read_text())
    assert recovered_rows[1:] == VALID_ROWS
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode == 1
    assert error.message == "2 out of 4 records invalid."

    # valid, errors, and invalid output files produced
    assert set(args.qsv_output_dir_path.iterdir()) == {
        args.qsv_output_dir_path / f.name for f in [errors_file, valid_lines_file, invalid_lines_file]
    }


@pytest.mark.parametrize("utf8_lines", [INVALID_UTF8_NO_NULLS, INVALID_UTF8_WITH_NULLS, INVALID_UTF8_MIXED])
def test_run_qsv_validate_fail_records_error_on_invalid_utf8_input(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    utf8_lines: bytes,
) -> None:
    """Invalid utf-8 ."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_args(source)
    input_file_name = f"{args.xsv_file_base_name}{HEADER_SUFFIX}{args.ext}"
    write_working_file(utf8_lines, input_file_name)

    result = run_qsv_validate(args, input_file_name, first_pass=True)

    assert result is None
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode != 0
    assert error.message.startswith("encoding error: CSV header is not valid UTF-8")


@pytest.mark.parametrize(
    ("quote", "escape", "no_quoting", "raw_content", "expected_valid_cell", "expected_invalid_rows"),
    [
        pytest.param(
            "@",
            None,
            False,
            "number\tdate\tfloat\tboolean\tstring\n2\t2023-01-15\t3.14\ttrue\t@key:value1\twith-tab@\nbad\n",
            "key:value1\twith-tab",
            [["bad"]],
            id="custom-quote-preserves-delimiter-and-splits-ragged",
        ),
        pytest.param(
            '"',
            "\\",
            False,
            'number\tdate\tfloat\tboolean\tstring\n2\t2023-01-15\t3.14\ttrue\t"say \\"hi\\"\tpart"\n',
            'say "hi"\tpart',
            None,
            id="custom-escape-unescapes-quoted-delimiter",
        ),
        pytest.param(
            "'",
            "\\",
            False,
            "number\tdate\tfloat\tboolean\tstring\n2\t2023-01-15\t3.14\ttrue\t'say \\'hi\\'\tpart'\n",
            "say 'hi'\tpart",
            None,
            id="custom-quote-and-escape-combined",
        ),
        pytest.param(
            '"',
            None,
            True,
            'number\tdate\tfloat\tboolean\tstring\n2\t2023-01-15\t3.14\ttrue\t"unclosed\n',
            '"unclosed',
            None,
            id="no-quoting-keeps-stray-quote-as-literal-text",
        ),
    ],
)
def test_run_qsv_validate_pass_first_pass_quoting_options(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    quote: str,
    escape: str | None,
    no_quoting: bool,
    raw_content: str,
    expected_valid_cell: str,
    expected_invalid_rows: list[list[str]] | None,
) -> None:
    """First-pass run_qsv_validate applies quote, escape, and no_quoting and emits standard double-quoted rows."""
    source = write_source_file(raw_content, "data.tsv")
    args = make_args(source, quote=quote, escape=escape, no_quoting=no_quoting)
    input_file_name = f"{args.xsv_file_base_name}{HEADER_SUFFIX}{args.ext}"
    write_working_file(raw_content, input_file_name)

    result = run_qsv_validate(args, input_file_name, first_pass=True)

    assert result is not None
    rows = list(
        csv.reader(
            (args.tmp_dir_path / result).read_text(encoding="utf-8").splitlines(),
            delimiter=STANDARD_DELIMITER,
        )
    )
    assert rows == [COLUMNS, ["2", "2023-01-15", "3.14", "true", expected_valid_cell]]
    if expected_invalid_rows is None:
        assert args.errors == []
    else:
        assert len(args.errors) == 1
        files = args.generate_qsv_validate_file_names(input_file_name, first_pass=True)
        invalid_rows = list(
            csv.reader(
                (args.qsv_output_dir_path / files.invalid_lines.name).read_text(encoding="utf-8").splitlines(),
                delimiter=STANDARD_DELIMITER,
            )
        )
        assert invalid_rows == [COLUMNS, *expected_invalid_rows]


@pytest.mark.parametrize("has_header_line", [True, False], ids=["has-header-line-true", "has-header-line-false"])
def test_clean_validate_file_pass_end_to_end_no_quoting_with_unclosed_quote(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    has_header_line: bool,
) -> None:
    """clean_validate_file with x-no-quoting=True handles unclosed quotes end-to-end across both passes."""
    header_line = "number\tdate\tfloat\tboolean\tstring\n" if has_header_line else ""
    raw_content = f'{header_line}2\t2023-01-15\t3.14\ttrue\tkey:"unclosed\n3\t2023-02-20\t1.11\tfalse\tkey:a"b\n'
    source = write_source_file(raw_content, "data.tsv")
    args = make_args(source, has_header_line=has_header_line, no_quoting=True)

    result = clean_validate_file(args)

    assert result == args.valid_output_path(first_pass=False).name
    assert args.errors == []
    rows = list(
        csv.reader(
            (args.validated_file_dir_path / result).read_text(encoding="utf-8").splitlines(),
            delimiter=STANDARD_DELIMITER,
        )
    )
    assert rows == [
        COLUMNS,
        ["2", "2023-01-15", "3.14", "true", 'key:"unclosed'],
        ["3", "2023-02-20", "1.11", "false", 'key:a"b'],
    ]


"""Tests for clean_validate_file - the big cheese of the qsv functions!"""


# clean_validate_file, orchestration mocked
def test_clean_validate_file_raises_validation_error_for_invalid_args_type() -> None:
    """@validate_call enforces that clean_validate_file's sole argument is a CleanerValidatorArgs instance."""
    with pytest.raises(ValidationError, match="Input should be a valid dictionary or instance of CleanerValidatorArgs"):
        clean_validate_file(SimpleNamespace(errors=[]))  # type: ignore[arg-type]


def test_clean_validate_file_has_header_line_false_prepends_header_and_calls_first_pass_validate_with_expected_arguments(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """has_header_line=False prepends the header file to the source data before the first validation pass."""
    source = write_source_file(build_xsv_content(VALID_ROWS), "data.tsv")
    args = make_mock_args(source, has_header_line=False)
    mock_validate = MagicMock(return_value=None)
    monkeypatch.setattr(qsv, "run_qsv_validate", mock_validate)

    result = clean_validate_file(args)

    assert result is None
    file_with_headers = f"{args.xsv_file_base_name}{HEADER_SUFFIX}{args.ext}"
    written = (args.tmp_dir_path / file_with_headers).read_text()
    assert written == args.header_bytes.decode() + build_xsv_content(VALID_ROWS)

    mock_validate.assert_called_once()
    call = mock_validate.call_args
    assert call.args == (args, file_with_headers)
    assert call.kwargs == {"first_pass": True}


def test_clean_validate_file_has_header_line_true_validates_and_stages_file_for_first_pass(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """has_header_line=True validates headers against x-headers and stages the file under the -header name."""
    content = build_xsv_content(VALID_ROWS, header=COLUMNS)
    source = write_source_file(content, "data.tsv")
    args = make_mock_args(source)
    mock_validate = MagicMock(return_value=None)
    monkeypatch.setattr(qsv, "run_qsv_validate", mock_validate)

    result = clean_validate_file(args)

    assert result is None
    file_with_headers = f"{args.xsv_file_base_name}{HEADER_SUFFIX}{args.ext}"
    assert (args.tmp_dir_path / file_with_headers).read_text() == content

    mock_validate.assert_called_once()
    call = mock_validate.call_args
    assert call.args == (args, file_with_headers)
    assert call.kwargs == {"first_pass": True}


def test_clean_validate_file_no_quoting_applies_to_first_pass_only(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """x-no-quoting=True emits --no-quoting on first-pass validate and omits it on qsv input and second-pass validate."""
    content = build_xsv_content(VALID_ROWS, header=COLUMNS)
    source = write_source_file(content, "data.tsv")
    args = make_mock_args(source, quote="'", escape="\\", no_quoting=True)
    mock = mock_qsv_run(
        returncode=0,
        output_content="content\n",
        output_flag="--valid-output",
        extra_files={args.tmp_dir_path / args.cleaned_file_name: content},
    )

    result = clean_validate_file(args)

    assert result == args.valid_output_path(first_pass=False).name
    expected_calls = 3
    assert mock.call_count == expected_calls
    first_pass_cmd = mock.call_args_list[0].args[0]
    input_cmd = mock.call_args_list[1].args[0]
    second_pass_cmd = mock.call_args_list[2].args[0]
    assert first_pass_cmd[1] == "validate"
    assert "--no-quoting" in first_pass_cmd
    assert "--quote" not in first_pass_cmd
    assert "--escape" not in first_pass_cmd
    assert input_cmd[1] == "input"
    assert "--no-quoting" not in input_cmd
    assert second_pass_cmd[1] == "validate"
    assert "--no-quoting" not in second_pass_cmd
    assert "--quote" not in second_pass_cmd
    assert "--escape" not in second_pass_cmd


def test_clean_validate_file_fail_has_header_line_false_prepend_oserror_records_error_and_returns_none(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An OSError while prepending the header (e.g. the source file vanishing) is recorded and short-circuits."""
    source = write_source_file(build_xsv_content(VALID_ROWS), "data.tsv")
    args = make_mock_args(source, has_header_line=False)
    mock_validate = MagicMock()
    monkeypatch.setattr(qsv, "run_qsv_validate", mock_validate)
    source.unlink()

    result = clean_validate_file(args)

    assert result is None
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert "No such file or directory" in error.message
    mock_validate.assert_not_called()


def test_clean_validate_file_fail_missing_source_when_has_header_line_true_records_error_and_returns_none(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When has_header_line=True, a missing source file short-circuits before any validation runs."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    mock_validate = MagicMock()
    monkeypatch.setattr(qsv, "run_qsv_validate", mock_validate)
    source.unlink()

    result = clean_validate_file(args)

    assert result is None
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode is None
    assert "No such file or directory" in error.message
    mock_validate.assert_not_called()


def test_clean_validate_file_fail_header_mismatch_short_circuits_before_first_pass_validate(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When has_header_line=True, mismatched headers record an error and short-circuit before qsv runs."""
    bad_headers = list(reversed(COLUMNS))
    source = write_source_file(build_xsv_content(VALID_ROWS, header=bad_headers), "data.tsv")
    args = make_mock_args(source)
    mock_validate = MagicMock()
    monkeypatch.setattr(qsv, "run_qsv_validate", mock_validate)

    result = clean_validate_file(args)

    assert result is None
    assert not (args.tmp_dir_path / args.staged_header_file_name).exists()
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode is None
    assert error.message == f"Header mismatch: expected {COLUMNS!r}, got {bad_headers!r}"
    mock_validate.assert_not_called()


def test_clean_validate_file_fail_first_pass_validate_returns_none_short_circuits(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If the first-pass validation step fails outright, run_qsv_input is never invoked."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    monkeypatch.setattr(qsv, "run_qsv_validate", MagicMock(return_value=None))
    mock_input = MagicMock()
    monkeypatch.setattr(qsv, "run_qsv_input", mock_input)

    result = clean_validate_file(args)

    assert result is None
    mock_input.assert_not_called()


def test_clean_validate_file_fail_run_qsv_input_returns_none_short_circuits(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If run_qsv_input fails, neither null replacement nor the second validation pass runs."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source, null_regex=NULL_REGEX)
    monkeypatch.setattr(qsv, "run_qsv_validate", MagicMock(return_value="first-pass-output.csv"))
    monkeypatch.setattr(qsv, "run_qsv_input", MagicMock(return_value=None))
    mock_null_replace = MagicMock()
    monkeypatch.setattr(qsv, "run_qsv_null_replacement", mock_null_replace)

    result = clean_validate_file(args)

    assert result is None
    mock_null_replace.assert_not_called()


def test_clean_validate_file_pass_skips_null_replacement_when_null_regex_unset(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When null_regex is unset, run_qsv_null_replacement is never called.

    The second validate pass is invoked directly on run_qsv_input's output file.
    """
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    mock_validate = MagicMock(side_effect=["first-pass-output.csv", "second-pass-output.csv"])
    monkeypatch.setattr(qsv, "run_qsv_validate", mock_validate)
    monkeypatch.setattr(qsv, "run_qsv_input", MagicMock(return_value="cleaned.csv"))
    mock_null_replace = MagicMock()
    monkeypatch.setattr(qsv, "run_qsv_null_replacement", mock_null_replace)
    monkeypatch.setattr(qsv, "transfer_safely", MagicMock(return_value=True))

    result = clean_validate_file(args)

    assert result == "second-pass-output.csv"
    mock_null_replace.assert_not_called()
    assert mock_validate.call_count == 2  # noqa: PLR2004
    second_call = mock_validate.call_args_list[1]
    assert second_call.args == (args, "cleaned.csv")
    assert second_call.kwargs == {"first_pass": False}


def test_clean_validate_file_pass_runs_null_replacement_when_null_regex_set_and_feeds_its_output_to_second_validate(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When null_regex is set, run_qsv_null_replacement runs and its output feeds the second validate pass."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source, null_regex=NULL_REGEX)
    mock_validate = MagicMock(side_effect=["first-pass-output.csv", "final-output.csv"])
    monkeypatch.setattr(qsv, "run_qsv_validate", mock_validate)
    monkeypatch.setattr(qsv, "run_qsv_input", MagicMock(return_value="cleaned.csv"))
    mock_null_replace = MagicMock(return_value="normalised.csv")
    monkeypatch.setattr(qsv, "run_qsv_null_replacement", mock_null_replace)
    monkeypatch.setattr(qsv, "transfer_safely", MagicMock(return_value=True))

    result = clean_validate_file(args)

    assert result == "final-output.csv"
    mock_null_replace.assert_called_once_with(args, "cleaned.csv")
    second_call = mock_validate.call_args_list[1]
    assert second_call.args == (args, "normalised.csv")
    assert second_call.kwargs == {"first_pass": False}


def test_clean_validate_file_fail_null_replacement_returns_none_short_circuits(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If null replacement fails, the second (post-normalisation) validation pass never runs."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source, null_regex=NULL_REGEX)
    mock_validate = MagicMock(return_value="first-pass-output.csv")
    monkeypatch.setattr(qsv, "run_qsv_validate", mock_validate)
    monkeypatch.setattr(qsv, "run_qsv_input", MagicMock(return_value="cleaned.csv"))
    monkeypatch.setattr(qsv, "run_qsv_null_replacement", MagicMock(return_value=None))

    result = clean_validate_file(args)

    assert result is None
    mock_validate.assert_called_once()


def test_clean_validate_file_fail_second_pass_validate_returns_none_skips_move_and_returns_none(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If the second (post-normalisation) validation pass fails outright, nothing is moved and None is returned."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    monkeypatch.setattr(qsv, "run_qsv_validate", MagicMock(side_effect=["first-pass-output.csv", None]))
    monkeypatch.setattr(qsv, "run_qsv_input", MagicMock(return_value="cleaned.csv"))
    mock_move = MagicMock()
    monkeypatch.setattr(qsv, "transfer_safely", mock_move)

    result = clean_validate_file(args)

    assert result is None
    mock_move.assert_not_called()


def test_clean_validate_file_pass_moves_validated_output_to_validated_file_dir_path(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On overall success, the validated file is moved from tmp_dir_path to validated_file_dir_path."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    monkeypatch.setattr(qsv, "run_qsv_validate", MagicMock(side_effect=["first-pass-output.csv", "final-output.csv"]))
    monkeypatch.setattr(qsv, "run_qsv_input", MagicMock(return_value="cleaned.csv"))
    mock_move = MagicMock(return_value=True)
    monkeypatch.setattr(qsv, "transfer_safely", mock_move)

    result = clean_validate_file(args)

    assert result == "final-output.csv"
    mock_move.assert_called_once_with(
        qsv.move, args.tmp_dir_path / "final-output.csv", args.validated_file_dir_path / "final-output.csv", args
    )


def test_clean_validate_file_fail_transfer_safely_move_failure_returns_none_despite_valid_output(
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Even when both validation passes succeed, a failed transfer_safely move means None is returned, not the file name."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_mock_args(source)
    monkeypatch.setattr(qsv, "run_qsv_validate", MagicMock(side_effect=["first-pass-output.csv", "final-output.csv"]))
    monkeypatch.setattr(qsv, "run_qsv_input", MagicMock(return_value="cleaned.csv"))
    mock_move = MagicMock(return_value=False)
    monkeypatch.setattr(qsv, "transfer_safely", mock_move)

    result = clean_validate_file(args)

    assert result is None
    mock_move.assert_called_once_with(
        qsv.move, args.tmp_dir_path / "final-output.csv", args.validated_file_dir_path / "final-output.csv", args
    )


# clean_validate_file, real qsv end-to-end
@pytest.mark.parametrize("has_header_line", [True, False], ids=["header-present", "missing-header"])
def test_clean_validate_file_pass_end_to_end(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    has_header_line: bool,
) -> None:
    """A well-formed file (with or without a header) passes through the whole pipeline cleanly."""
    header = COLUMNS if has_header_line else None
    source = write_source_file(build_xsv_content(VALID_ROWS, header=header), "data.tsv")
    args = make_args(source, has_header_line=has_header_line)

    result = clean_validate_file(args)

    output = args.valid_output_path(first_pass=False)

    assert result == output.name

    validated_path = args.validated_file_dir_path / output.name
    assert validated_path.is_file()
    rows = parse_xsv(validated_path.read_text())
    assert rows[0] == COLUMNS
    assert rows[1:] == VALID_ROWS
    assert args.errors == []


def test_clean_validate_file_fail_end_to_end_move_failure_returns_none(
    make_args: Callable[..., CleanerValidatorArgs], write_source_file: WriteFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    """clean_validate_file returns None if the final move to validated_file_dir_path fails."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    args = make_args(source)

    original_transfer_safely = qsv.transfer_safely

    def selective_move(op: Callable[[Path, Path], object], src: Path, dst: Path, args: CleanerValidatorArgs) -> bool:
        """Throw an error if the move is to the validated_file_dir_path."""
        if op is qsv.move and src.name == f"data-normalised-validated-valid{STANDARD_EXT}":
            return original_transfer_safely(op, src, Path("/some/random/place"), args)
        return original_transfer_safely(op, src, dst, args)

    monkeypatch.setattr(qsv, "transfer_safely", selective_move)

    result = clean_validate_file(args)

    assert result is None
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode is None
    assert "No such file or directory: '/some/random/place'" in error.message

    # the validated content still exists in tmp_dir_path since the move never completed
    output = args.valid_output_path(first_pass=False)

    assert (args.tmp_dir_path / output.name).is_file()


def test_clean_validate_file_pass_end_to_end_dereferences_ref_and_allof_integer_columns(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
) -> None:
    """Dereference $defs/$ref and allOf integer columns before second-pass qsv validation."""
    ref_schema = ValidatedXsvSchema(
        jsonschema={
            "$schema": CUSTOM_META_SCHEMA_URI,
            "type": "object",
            "required": ["gene_id", "reads"],
            "x-xsv-config": {"x-has-header-line": True, "x-delimiter": "\t", "x-headers": ["gene_id", "reads"]},
            "$defs": {
                "GeneId": {"type": "string", "pattern": "^G[0-9]{4}$"},
                "Count": {"type": ["integer", "null"], "minimum": 0},
            },
            "properties": {
                "gene_id": {"$ref": "#/$defs/GeneId"},
                "reads": {"allOf": [{"$ref": "#/$defs/Count"}, {"maximum": 5000}]},
            },
        }
    )  # pyright: ignore[reportCallIssue]
    rows = [["G0001", "1500"], ["G0002", ""], ["G0003", "0"]]
    source = write_source_file(build_xsv_content(rows, header=["gene_id", "reads"]), "genes.tsv")
    args = make_args(
        source,
        xsv_schema_override=ref_schema,
    )

    result = clean_validate_file(args)

    output = args.valid_output_path(first_pass=False)
    schema_path = args.schema_file_path(first_pass=False)
    assert result == output.name
    assert args.errors == []
    written_qsv_schema = json.loads(schema_path.read_text(encoding="utf-8"))
    assert written_qsv_schema["$schema"] == DRAFT_2020_12_SCHEMA_URI
    assert "$defs" not in written_qsv_schema
    assert written_qsv_schema["properties"]["reads"]["type"] == ["integer", "null"]
    assert parse_xsv((args.validated_file_dir_path / result).read_text()) == [["gene_id", "reads"], *rows]


HEADER_DIVERGENCE_X_HEADERS: Final[list[str]] = ["col_a", "col_b"]


def _make_header_divergence_schema(
    *,
    has_header_line: bool = True,
    required: list[str] | None = None,
    additional_properties: bool | None = None,
    comment_char: str | None = None,
) -> ValidatedXsvSchema:
    """Build a TSV ``ValidatedXsvSchema`` for header-divergence tests.

    :param has_header_line: Value for ``x-xsv-config.x-has-header-line``.
    :type has_header_line: bool
    :param required: Optional list of required column names.
    :type required: list[str] | None
    :param additional_properties: Optional ``additionalProperties`` setting.
    :type additional_properties: bool | None
    :param comment_char: Optional ``x-comment-char`` setting.
    :type comment_char: str | None
    :return: Validated XSV schema instance.
    :rtype: ValidatedXsvSchema
    """
    xsv_config: dict[str, Any] = {
        "x-has-header-line": has_header_line,
        "x-delimiter": "\t",
        "x-headers": HEADER_DIVERGENCE_X_HEADERS,
    }
    if comment_char is not None:
        xsv_config["x-comment-char"] = comment_char
    schema_dict: dict[str, Any] = {
        "$schema": DRAFT_2020_12_SCHEMA_URI,
        "type": "object",
        "properties": {"col_a": {"type": "integer"}, "col_b": {"type": "string"}},
        "x-xsv-config": xsv_config,
    }
    if required is not None:
        schema_dict["required"] = required
    if additional_properties is not None:
        schema_dict["additionalProperties"] = additional_properties
    return ValidatedXsvSchema(jsonschema=schema_dict)


@pytest.mark.parametrize(
    ("required", "additional_properties", "comment_char", "raw_content", "expected_rows"),
    [
        pytest.param(
            ["col_a", "col_b"],
            None,
            None,
            build_xsv_content([["1", "alpha"], ["2", "beta"]], header=[" col_a ", " col_b "]),
            [["col_a", "col_b"], ["1", "alpha"], ["2", "beta"]],
            id="whitespace-padded-with-required",
        ),
        pytest.param(
            None,
            False,
            None,
            build_xsv_content([["1", "alpha"], ["2", "beta"]], header=[" col_a ", " col_b "]),
            [["col_a", "col_b"], ["1", "alpha"], ["2", "beta"]],
            id="whitespace-padded-with-additional-properties-false",
        ),
        pytest.param(
            ["col_a", "col_b"],
            False,
            "#",
            "\n# comment before header\n\n col_a \t col_b \n1\talpha\n2\tbeta\n",
            [["col_a", "col_b"], ["1", "alpha"], ["2", "beta"]],
            id="leading-comment-and-blank-lines-before-padded-header",
        ),
        pytest.param(
            ["col_a", "col_b"],
            None,
            None,
            "col_a\tcol_b\n",
            [["col_a", "col_b"]],
            id="header-only-file",
        ),
    ],
)
def test_clean_validate_file_pass_end_to_end_whitespace_padded_and_comment_prefixed_headers(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    required: list[str] | None,
    additional_properties: bool | None,
    comment_char: str | None,
    raw_content: str,
    expected_rows: list[list[str]],
) -> None:
    """Whitespace-padded matching headers (after blank/comment lines) and header-only files pass validation."""
    schema = _make_header_divergence_schema(
        has_header_line=True,
        required=required,
        additional_properties=additional_properties,
        comment_char=comment_char,
    )
    source = write_source_file(raw_content, "data.tsv")
    args = make_args(source, xsv_schema_override=schema)

    result = clean_validate_file(args)

    assert result == args.valid_output_path(first_pass=False).name
    assert args.errors == []
    assert parse_xsv((args.validated_file_dir_path / result).read_text(encoding="utf-8")) == expected_rows


@pytest.mark.parametrize(
    ("raw_content", "comment_char"),
    [
        pytest.param("", None, id="empty-file"),
        pytest.param("\n   \n\t\n", None, id="blank-lines-only"),
        pytest.param("# comment one\n# comment two\n", "#", id="comment-lines-only"),
    ],
)
def test_clean_validate_file_fail_end_to_end_missing_header_row_when_has_header_line_true(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    raw_content: str,
    comment_char: str | None,
) -> None:
    """Files with no non-blank, non-comment header row fail before qsv when has_header_line is True."""
    schema = _make_header_divergence_schema(has_header_line=True, comment_char=comment_char)
    source = write_source_file(raw_content, "empty.tsv")
    args = make_args(source, xsv_schema_override=schema)

    result = clean_validate_file(args)

    assert result is None
    assert not (args.tmp_dir_path / args.staged_header_file_name).exists()
    assert list(args.validated_file_dir_path.iterdir()) == []
    assert list(args.qsv_output_dir_path.iterdir()) == []
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode is None
    assert error.message == f"Missing header row: expected {HEADER_DIVERGENCE_X_HEADERS!r}"


@pytest.mark.parametrize(
    ("required", "additional_properties", "file_header", "rows"),
    [
        pytest.param(
            ["col_a", "col_b"],
            False,
            ["col_b", "col_a"],
            [["alpha", "1"], ["beta", "2"]],
            id="reordered-columns",
        ),
        pytest.param(
            ["col_a", "col_b"],
            None,
            ["col_a", "col_b", "extra_col"],
            [["1", "alpha", "ignored"], ["2", "beta", "more"]],
            id="extra-column",
        ),
        pytest.param(
            ["col_a"],
            None,
            ["col_a"],
            [["1"], ["2"]],
            id="missing-unrequired-x-headers-column",
        ),
        pytest.param(
            ["col_a", "col_b"],
            None,
            ["col_a"],
            [["1"], ["2"]],
            id="missing-required-x-headers-column",
        ),
        pytest.param(
            ["col_a"],
            None,
            ["col_a", "other_col"],
            [["1", "alpha"], ["2", "beta"]],
            id="renamed-x-headers-column",
        ),
        pytest.param(
            None,
            None,
            ["other_x", "other_y"],
            [["not-an-int", "alpha"], ["still-valid", "beta"]],
            id="disjoint-headers",
        ),
        pytest.param(
            ["col_a", "col_b"],
            None,
            ["COL_A", "COL_B"],
            [["1", "alpha"], ["2", "beta"]],
            id="case-mismatched-headers",
        ),
        pytest.param(
            ["col_a", "col_b"],
            None,
            ["col_a", "col_b", "col_a"],
            [["1", "alpha", "2"], ["3", "beta", "4"]],
            id="duplicate-extra-header",
        ),
        pytest.param(
            ["col_a", "col_b"],
            None,
            ["col_a", "col_a"],
            [["1", "2"], ["3", "4"]],
            id="duplicate-replacing-header",
        ),
        pytest.param(
            ["col_a", "col_b"],
            None,
            ["col_a", ""],
            [["1", "alpha"], ["2", "beta"]],
            id="empty-header-cell",
        ),
    ],
)
def test_clean_validate_file_fail_end_to_end_mismatched_headers_rejected_before_qsv(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    required: list[str] | None,
    additional_properties: bool | None,
    file_header: list[str],
    rows: list[list[str]],
) -> None:
    """Any file header diverging from x-headers (after cell trimming) fails before qsv runs."""
    schema = _make_header_divergence_schema(
        has_header_line=True,
        required=required,
        additional_properties=additional_properties,
    )
    source = write_source_file(build_xsv_content(rows, header=file_header), "data.tsv")
    args = make_args(source, xsv_schema_override=schema)

    result = clean_validate_file(args)

    assert result is None
    assert not (args.tmp_dir_path / args.staged_header_file_name).exists()
    assert list(args.validated_file_dir_path.iterdir()) == []
    assert list(args.qsv_output_dir_path.iterdir()) == []
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode is None
    assert error.message == f"Header mismatch: expected {HEADER_DIVERGENCE_X_HEADERS!r}, got {file_header!r}"


def test_clean_validate_file_fail_end_to_end_has_header_line_false_column_count_mismatch(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
) -> None:
    """When x-has-header-line is False, rows with wrong column counts fail first-pass ragged-row validation."""
    schema = _make_header_divergence_schema(has_header_line=False, required=["col_a", "col_b"])
    rows = [["1", "alpha", "extra"], ["2", "beta", "more"]]
    source = write_source_file(build_xsv_content(rows, header=None), "data.tsv")
    args = make_args(source, xsv_schema_override=schema)

    result = clean_validate_file(args)

    assert result is None
    assert list(args.validated_file_dir_path.iterdir()) == []
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode == 1
    assert error.message == "2 out of 2 records invalid."

    files = args.generate_qsv_validate_file_names(args.staged_header_file_name, first_pass=True)
    error_report = (args.qsv_output_dir_path / files.errors.name).read_text(encoding="utf-8")
    assert "found 3 fields, but expected 2" in error_report
    assert (args.qsv_output_dir_path / files.invalid_lines.name).is_file()


def test_clean_validate_file_pass_end_to_end_has_header_line_false_with_embedded_header_row(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
) -> None:
    """When x-has-header-line is False but the file includes a header row, prepending x-headers rejects the embedded header row in pass two and retains valid data rows."""
    schema = _make_header_divergence_schema(has_header_line=False, required=["col_a", "col_b"])
    rows = [HEADER_DIVERGENCE_X_HEADERS, ["1", "alpha"], ["2", "beta"]]
    source = write_source_file(build_xsv_content(rows, header=None), "data.tsv")
    args = make_args(source, xsv_schema_override=schema)

    result = clean_validate_file(args)

    assert result == args.valid_output_path(first_pass=False).name
    assert parse_xsv((args.validated_file_dir_path / result).read_text(encoding="utf-8")) == [
        HEADER_DIVERGENCE_X_HEADERS,
        ["1", "alpha"],
        ["2", "beta"],
    ]
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode == 1
    assert error.message == "1 out of 3 records invalid."

    files = args.generate_qsv_validate_file_names(args.cleaned_file_name, first_pass=False)
    error_report = (args.qsv_output_dir_path / files.errors.name).read_text(encoding="utf-8")
    assert '"col_a" is not of type "integer"' in error_report


@pytest.mark.parametrize(
    ("env_value", "which_return", "expected"),
    [
        pytest.param(None, "/path/to/qsv", "/path/to/qsv", id="from-path-when-env-unset"),
        pytest.param("", "/path/to/qsv", "/path/to/qsv", id="from-path-when-env-empty"),
        pytest.param("/env/bin/qsv", "/path/to/qsv", "/env/bin/qsv", id="qsv-bin-precedence-over-path"),
    ],
)
def test_qsv_check_pass_resolves_binary_from_path_or_env(
    monkeypatch: pytest.MonkeyPatch,
    mock_qsv_run: Callable[..., MagicMock],
    env_value: str | None,
    which_return: str,
    expected: str,
) -> None:
    """qsv_check prefers QSV_BIN over PATH and falls back to PATH when QSV_BIN is unset or empty."""
    monkeypatch.setattr(shutil, "which", lambda _name: which_return)
    if env_value is None:
        monkeypatch.delenv(QSV_BIN_ENV_VAR, raising=False)
    else:
        monkeypatch.setenv(QSV_BIN_ENV_VAR, env_value)
    mock = mock_qsv_run(returncode=0, stdout="qsv 30.0.0\n")

    assert qsv_check() == expected
    (cmd,), _kwargs = mock.call_args
    assert cmd == [expected, "--version"]


def test_qsv_check_fail_invalid_qsv_bin_does_not_fall_back_to_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """qsv_check raises RuntimeError (not QsvNotFoundError) without falling back to PATH when QSV_BIN is invalid."""
    monkeypatch.setattr(shutil, "which", lambda _name: "/usr/local/bin/qsv")
    monkeypatch.setenv(QSV_BIN_ENV_VAR, "/nonexistent/qsv-binary")

    with pytest.raises(RuntimeError, match="Cannot perform validation with qsv:") as exc_info:
        qsv_check()
    assert not isinstance(exc_info.value, QsvNotFoundError)


@pytest.mark.parametrize(
    ("banner", "expected_version"),
    [
        pytest.param("qsv 30.0.0", (30, 0, 0), id="plain"),
        pytest.param("qsv 30.0.0\n", (30, 0, 0), id="trailing-newline"),
        pytest.param(
            "qsv 30.0.0-mimalloc-apply;fetch;foreach;geocode;Luau 0.745;to;viz (x86_64-unknown-linux-gnu) compiled\n",
            (30, 0, 0),
            id="linux-mimalloc-suffix",
        ),
        pytest.param(
            "qsv 30.0.0-jemalloc-apply;fetch;foreach;polars-0.55.1 (aarch64-apple-darwin) compiled\n",
            (30, 0, 0),
            id="macos-jemalloc-suffix",
        ),
        pytest.param("qsv 30.12.5+build.42", (30, 12, 5), id="build-metadata"),
        pytest.param("  qsv 28.1.0\nextra line\n", (28, 1, 0), id="leading-whitespace-multiline"),
    ],
)
def test_parse_qsv_version_pass_valid_banners(
    banner: str,
    expected_version: tuple[int, int, int],
) -> None:
    """parse_qsv_version extracts (major, minor, patch) from valid qsv --version banners."""
    assert parse_qsv_version(banner) == expected_version


@pytest.mark.parametrize(
    "banner",
    [
        pytest.param("", id="empty"),
        pytest.param("   \n  ", id="whitespace-only"),
        pytest.param("not-qsv 30.0.0", id="wrong-prefix"),
        pytest.param("qsv", id="missing-version"),
        pytest.param("qsv 29.0", id="two-part-version"),
        pytest.param("qsv 30.0.0.1", id="four-part-version"),
        pytest.param("qsv v30.0.0", id="leading-v-prefix"),
    ],
)
def test_parse_qsv_version_fail_invalid_banners(banner: str) -> None:
    """parse_qsv_version raises RuntimeError for unparseable qsv --version outputs."""
    with pytest.raises(RuntimeError, match="Could not parse qsv version from `qsv --version` output:"):
        parse_qsv_version(banner)


@pytest.mark.parametrize(
    "stdout",
    [
        pytest.param("qsv 30.0.0-mimalloc-apply;fetch\n", id="exact-minimum-with-suffix"),
        pytest.param("qsv 30.0.1\n", id="patch-bump"),
        pytest.param("qsv 30.1.0\n", id="minor-bump"),
        pytest.param("qsv 32.0.0-jemalloc-apply;fetch\n", id="major-bump"),
    ],
)
def test_qsv_check_pass_supported_versions(
    monkeypatch: pytest.MonkeyPatch,
    mock_qsv_run: Callable[..., MagicMock],
    stdout: str,
) -> None:
    """qsv_check accepts qsv versions greater than or equal to MIN_QSV_VERSION."""
    assert MIN_QSV_VERSION == (30, 0, 0)
    monkeypatch.setenv(QSV_BIN_ENV_VAR, FAKE_QSV_CMD)
    mock_qsv_run(returncode=0, stdout=stdout)

    assert qsv_check() == FAKE_QSV_CMD


@pytest.mark.parametrize(
    ("stdout", "expected_match"),
    [
        pytest.param(
            "qsv 29.99.99-mimalloc-apply\n",
            "Unsupported qsv version 29.99.99; qsv >= 30.0.0 is required",
            id="below-minimum-29.99.99",
        ),
        pytest.param(
            "qsv 27.99.99-mimalloc-apply\n",
            "Unsupported qsv version 27.99.99; qsv >= 30.0.0 is required",
            id="below-minimum-27.99.99",
        ),
        pytest.param(
            "qsv 0.132.0\n",
            "Unsupported qsv version 0.132.0; qsv >= 30.0.0 is required",
            id="legacy-0.132.0",
        ),
        pytest.param(
            "unexpected banner\n",
            "Could not parse qsv version",
            id="unparseable-stdout",
        ),
        pytest.param(
            None,
            "Could not parse qsv version",
            id="none-stdout",
        ),
    ],
)
def test_qsv_check_fail_unsupported_or_unparseable_versions(
    monkeypatch: pytest.MonkeyPatch,
    mock_qsv_run: Callable[..., MagicMock],
    stdout: str | None,
    expected_match: str,
) -> None:
    """qsv_check raises RuntimeError (not QsvNotFoundError) for versions < MIN_QSV_VERSION or unparseable output."""
    monkeypatch.setenv(QSV_BIN_ENV_VAR, FAKE_QSV_CMD)
    mock_qsv_run(returncode=0, stdout=stdout)

    with pytest.raises(RuntimeError, match=expected_match) as exc_info:
        qsv_check()
    assert not isinstance(exc_info.value, QsvNotFoundError)


def test_resolve_qsv_cmd_pass_returns_checked_path(
    monkeypatch: pytest.MonkeyPatch,
    mock_qsv_run: Callable[..., MagicMock],
) -> None:
    """resolve_qsv_cmd returns the path validated by qsv_check."""
    monkeypatch.setenv(QSV_BIN_ENV_VAR, FAKE_QSV_CMD)
    mock_qsv_run(returncode=0, stdout="qsv 30.0.0\n")

    assert resolve_qsv_cmd() == FAKE_QSV_CMD


def test_resolve_qsv_cmd_skips_when_qsv_not_installed(monkeypatch: pytest.MonkeyPatch) -> None:
    """resolve_qsv_cmd skips tests when qsv_check raises QsvNotFoundError."""
    monkeypatch.setattr(shutil, "which", lambda _name: None)
    monkeypatch.delenv(QSV_BIN_ENV_VAR, raising=False)

    with pytest.raises(pytest.skip.Exception, match=r"30\.0\.0.*QSV_BIN"):
        resolve_qsv_cmd()


@pytest.mark.parametrize(
    ("env_value", "mock_stdout", "expected_match"),
    [
        pytest.param("/nonexistent/qsv", None, "Cannot perform validation with qsv:", id="invalid-qsv-bin"),
        pytest.param(
            FAKE_QSV_CMD,
            "qsv 27.0.0\n",
            "Unsupported qsv version 27.0.0; qsv >= 30.0.0 is required",
            id="old-qsv-version",
        ),
    ],
)
def test_resolve_qsv_cmd_fail_propagates_runtime_error_for_broken_or_old_qsv(
    monkeypatch: pytest.MonkeyPatch,
    mock_qsv_run: Callable[..., MagicMock],
    env_value: str,
    mock_stdout: str | None,
    expected_match: str,
) -> None:
    """resolve_qsv_cmd propagates RuntimeError instead of skipping when qsv is broken or too old."""
    monkeypatch.setenv(QSV_BIN_ENV_VAR, env_value)
    if mock_stdout is not None:
        mock_qsv_run(returncode=0, stdout=mock_stdout)

    with pytest.raises(RuntimeError, match=expected_match):
        resolve_qsv_cmd()


def test_run_qsv_validate_pass_preserves_non_xsv_schema_dialect(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
) -> None:
    """run_qsv_validate preserves standard $schema URIs when has_xsv_metaschema is False."""
    draft_2020_uri = "https://json-schema.org/draft/2020-12/schema"
    standard_schema = ValidatedXsvSchema(
        jsonschema={
            "$schema": draft_2020_uri,
            "type": "object",
            "required": ["gene_id"],
            "properties": {"gene_id": {"type": "string"}},
            "x-xsv-config": {"x-has-header-line": True, "x-delimiter": "\t", "x-headers": ["gene_id"]},
        }
    )  # pyright: ignore[reportCallIssue]
    source = write_source_file("gene_id\nG0001\n", "genes.tsv")
    args = make_args(source, xsv_schema_override=standard_schema)
    input_name = write_validator_input_file(args, write_working_file, [["G0001"]], "-with-headers")
    run_qsv_validate(args, input_name, first_pass=True)
    schema_path = args.schema_file_path(first_pass=True)
    written = json.loads(schema_path.read_text(encoding="utf-8"))
    assert written["$schema"] == draft_2020_uri


@pytest.mark.parametrize("first_pass", [True, False], ids=["first-pass", "second-pass"])
def test_run_qsv_validate_pass_reuses_prewritten_schema_path_without_rewriting(
    tmp_path: Path,
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    mock_qsv_run: Callable[..., MagicMock],
    first_pass: bool,
) -> None:
    """When a pre-written schema path is supplied, run_qsv_validate passes it to qsv without writing to tmp_dir_path."""
    source = write_source_file(build_xsv_content(VALID_ROWS, header=COLUMNS), "data.tsv")
    base_args = make_mock_args(source)
    input_file_name = write_validator_input_file(base_args, write_working_file, VALID_ROWS, HEADER_SUFFIX)

    shared_dir = tmp_path / "shared_schemas"
    shared_dir.mkdir()
    prewritten_path = shared_dir / ("first-pass.jsonschema.json" if first_pass else "validated.jsonschema.json")
    sentinel = '{"$schema": "sentinel"}'
    prewritten_path.write_text(sentinel, encoding="utf-8")

    field_name = "first_pass_schema_path" if first_pass else "validated_schema_path"
    args = CleanerValidatorArgs.model_validate({**base_args.model_dump(), field_name: prewritten_path})
    mock = mock_qsv_run(returncode=0, output_content="content\n", output_flag="--valid-output")

    result = run_qsv_validate(args, input_file_name, first_pass=first_pass)

    assert result == args.valid_output_path(first_pass=first_pass).name
    (cmd,), _ = mock.call_args
    assert cmd[-1] == str(prewritten_path)
    assert prewritten_path.read_text(encoding="utf-8") == sentinel
    assert list(args.tmp_dir_path.glob("*.jsonschema.json")) == []


@pytest.mark.parametrize("comment_char", ["#", ";", "!", "%"])
def test_run_qsv_validate_pass_first_pass_strips_comment_lines(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    write_working_file: WriteFile,
    comment_char: str,
) -> None:
    """First-pass run_qsv_validate strips comment lines via first_pass_qsv_env and writes standardized CSV."""
    commented_content = interleave_comments(build_xsv_content(VALID_ROWS, header=COLUMNS), comment_char=comment_char)
    source = write_source_file(commented_content, "data.tsv")
    args = make_args(source, comment_char=comment_char)
    input_file_name = f"{args.xsv_file_base_name}{HEADER_SUFFIX}{args.ext}"
    write_working_file(commented_content, input_file_name)

    result = run_qsv_validate(args, input_file_name, first_pass=True)

    assert result is not None
    output_text = (args.tmp_dir_path / result).read_text(encoding="utf-8")
    assert not any(line.startswith(comment_char) for line in output_text.splitlines())
    assert parse_xsv(output_text) == [COLUMNS, *VALID_ROWS]


@pytest.mark.parametrize("suffix", [".psv", ".txt", ".csv"])
def test_clean_validate_file_pass_end_to_end_pipe_delimiter_outputs_standard_csv(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    suffix: str,
) -> None:
    """Pipe-delimited files with .psv, .txt, or .csv suffixes normalize to standard CSV."""
    raw_content = "number|date|float|boolean|string\n2|2023-01-15|3.14|true|'key:val,|x'\n"
    source = write_source_file(raw_content, f"data{suffix}")
    args = make_args(source, delimiter="|", quote="'", escape="\\")

    result = clean_validate_file(args)

    assert result == f"data-normalised-validated{VALID_SUFFIX}{STANDARD_EXT}"
    assert args.errors == []
    validated_text = (args.validated_file_dir_path / result).read_text(encoding="utf-8")
    assert validated_text == 'number,date,float,boolean,string\n2,2023-01-15,3.14,true,"key:val,|x"\n'


def test_clean_validate_file_pass_end_to_end_preserves_quoted_comment_prefixed_cell_and_header(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
) -> None:
    """Quoted column-1 values and headers starting with comment_char survive all qsv stages."""
    schema = ValidatedXsvSchema(
        jsonschema={
            "$schema": CUSTOM_META_SCHEMA_URI,
            "type": "object",
            "required": ["#id", "val"],
            "properties": {"#id": {"type": "string"}, "val": {"type": "integer"}},
            "x-xsv-config": {
                "x-delimiter": ",",
                "x-comment-char": "#",
                "x-quote": "'",
                "x-has-header-line": True,
                "x-headers": ["#id", "val"],
            },
        }
    )  # pyright: ignore[reportCallIssue]
    source = write_source_file("# file comment\n'#id',val\n'#row1',10\n'# comment inside',20\n", "data.csv")
    args = make_args(source, xsv_schema_override=schema)

    result = clean_validate_file(args)

    assert result == f"data-normalised-validated{VALID_SUFFIX}{STANDARD_EXT}"
    assert args.errors == []
    assert (args.validated_file_dir_path / result).read_text(encoding="utf-8") == (
        "#id,val\n#row1,10\n# comment inside,20\n"
    )


def test_clean_validate_file_pass_end_to_end_headerless_special_headers_and_comment_prefix(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
) -> None:
    """Headerless files with delimiters, quotes, and leading comment_char in headers validate end-to-end."""
    schema = ValidatedXsvSchema(
        jsonschema={
            "$schema": CUSTOM_META_SCHEMA_URI,
            "type": "object",
            "required": ["#col;1", 'col"2'],
            "properties": {"#col;1": {"type": "string"}, 'col"2': {"type": "integer"}},
            "x-xsv-config": {
                "x-delimiter": ";",
                "x-comment-char": "#",
                "x-quote": "'",
                "x-has-header-line": False,
                "x-headers": ["#col;1", 'col"2'],
            },
        }
    )  # pyright: ignore[reportCallIssue]
    source = write_source_file("# comment line\n'a;b';42\n", "headerless.txt")
    args = make_args(source, xsv_schema_override=schema)

    result = clean_validate_file(args)

    assert result == f"headerless-normalised-validated{VALID_SUFFIX}{STANDARD_EXT}"
    assert args.errors == []
    rows = list(
        csv.reader(
            (args.validated_file_dir_path / result).read_text(encoding="utf-8").splitlines(),
            delimiter=STANDARD_DELIMITER,
        )
    )
    assert rows == [["#col;1", 'col"2'], ["a;b", "42"]]


def test_clean_validate_file_pass_end_to_end_headerless_no_quoting_with_quoted_header_name(
    make_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
) -> None:
    """Headerless files with x-no-quoting=True stage unquoted headers even when header names contain quotes."""
    schema = ValidatedXsvSchema(
        jsonschema={
            "$schema": CUSTOM_META_SCHEMA_URI,
            "type": "object",
            "required": ['col"1', "col2"],
            "properties": {'col"1': {"type": "string"}, "col2": {"type": "string"}},
            "x-xsv-config": {
                "x-delimiter": "\t",
                "x-has-header-line": False,
                "x-no-quoting": True,
                "x-headers": ['col"1', "col2"],
            },
        }
    )  # pyright: ignore[reportCallIssue]
    source = write_source_file('val"1\t"unclosed\n', "headerless_raw.tsv")
    args = make_args(source, xsv_schema_override=schema)

    result = clean_validate_file(args)

    assert result == f"headerless_raw-normalised-validated{VALID_SUFFIX}{STANDARD_EXT}"
    assert args.errors == []
    rows = list(
        csv.reader(
            (args.validated_file_dir_path / result).read_text(encoding="utf-8").splitlines(),
            delimiter=STANDARD_DELIMITER,
        )
    )
    assert rows == [['col"1', "col2"], ['val"1', '"unclosed']]


@pytest.mark.parametrize("compressed", [False, True], ids=["plain-tsv", "gzip-tsv"])
def test_clean_validate_local_file_pass_plain_and_gzip(
    tmp_path: Path,
    qsv_cmd: str,
    post_norm_validated_schema: ValidatedXsvSchema,
    write_gzip_file: Callable[[Path, str, str], Path],
    compressed: bool,
) -> None:
    """clean_validate_local_file validates plain and .gz XSV files using shared XsvBatchResources."""
    batch_resources = XsvBatchResources.from_dirs(
        qsv_cmd,
        post_norm_validated_schema,
        XsvBatchDirs.under_work_dir(tmp_path / "batch"),
    )
    raw = build_xsv_content(VALID_ROWS, header=COLUMNS, delimiter="\t")
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    if compressed:
        source_path = write_gzip_file(src_dir, "data.tsv.gz", raw)
        expected_name = f"data{NORMALISED_VALIDATED_SUFFIX}{VALID_SUFFIX}{STANDARD_EXT}"
    else:
        source_path = src_dir / "data.tsv"
        source_path.write_text(raw, encoding="utf-8")
        expected_name = f"data{NORMALISED_VALIDATED_SUFFIX}{VALID_SUFFIX}{STANDARD_EXT}"

    file_dirs = XsvBatchDirs.under_work_dir(tmp_path / "file")
    outcome = clean_validate_local_file(
        source_path,
        batch_resources,
        file_dirs,
        source_id=f"sub/{source_path.name}",
    )

    assert outcome.errors == []
    assert outcome.args is not None
    assert outcome.validated_file_path == file_dirs.validated_dir / expected_name
    assert outcome.validated_file_path.is_file()


def test_clean_validate_local_file_fail_corrupt_gzip(
    tmp_path: Path,
    qsv_cmd: str,
    post_norm_validated_schema: ValidatedXsvSchema,
) -> None:
    """clean_validate_local_file records an ErrorRecord when gzip decompression fails."""
    batch_resources = XsvBatchResources.from_dirs(
        qsv_cmd,
        post_norm_validated_schema,
        XsvBatchDirs.under_work_dir(tmp_path / "batch"),
    )
    corrupt_path = tmp_path / "bad.tsv.gz"
    corrupt_path.write_bytes(b"not gzipped")

    outcome = clean_validate_local_file(
        corrupt_path,
        batch_resources,
        XsvBatchDirs.under_work_dir(tmp_path / "file"),
        source_id="sub/bad.tsv.gz",
    )

    assert outcome.validated_file_path is None
    assert outcome.args is None
    assert len(outcome.errors) == 1
    assert outcome.errors[0].file == "sub/bad.tsv.gz"


def test_clean_validate_local_file_fail_no_surviving_rows_fallback_error(
    tmp_path: Path,
    post_norm_validated_schema: ValidatedXsvSchema,
) -> None:
    """clean_validate_local_file appends NO_SURVIVING_ROWS_MESSAGE when validator returns None without errors."""
    batch_resources = XsvBatchResources.from_dirs(
        FAKE_QSV_CMD,
        post_norm_validated_schema,
        XsvBatchDirs.under_work_dir(tmp_path / "batch"),
    )
    source_path = tmp_path / "data.tsv"
    source_path.write_text(build_xsv_content(VALID_ROWS, header=COLUMNS, delimiter="\t"), encoding="utf-8")

    outcome = clean_validate_local_file(
        source_path,
        batch_resources,
        XsvBatchDirs.under_work_dir(tmp_path / "file"),
        source_id="nested/data.tsv",
        validator_fn=lambda _args: None,
    )

    assert outcome.validated_file_path is None
    assert outcome.args is not None
    assert [(err.file, err.message) for err in outcome.errors] == [
        ("nested/data.tsv", NO_SURVIVING_ROWS_MESSAGE),
    ]
