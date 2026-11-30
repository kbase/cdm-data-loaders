"""Tests for XSV file transfer and inspection helpers."""

import csv
from collections.abc import Callable
from pathlib import Path
from typing import Any, Final

import pytest
from _pytest.mark.structures import ParameterSet

from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema
from cdm_data_loaders.validation.jsonschema.xsv.models import CleanerValidatorArgs, ErrorRecord
from cdm_data_loaders.validation.jsonschema.xsv.utils import (
    copy_safely,
    move_safely,
    non_header_lines_present,
    prepend_header,
    prepend_header_safely,
    read_header_if_data_present,
    stage_validated_header,
    try_stage_validated_header,
)
from cdm_data_loaders.validation.jsonschema.xsv_config import XsvConfig
from tests.cdm_data_loaders.validation.jsonschema.xsv._helpers import touch as _touch
from tests.helpers.fixtures_xsv import VALID_SCHEMA_URI, WriteFile

DEFAULT_XSV_HEADERS: Final[list[str]] = ["col1", "col2"]
BASE_STAGE_CONFIG: Final[dict[str, Any]] = {
    "x-headers": DEFAULT_XSV_HEADERS,
    "x-has-header": True,
    "x-delimiter": "\t",
}

STAGE_VALIDATED_HEADER_SUCCESS_CASES: Final[list[ParameterSet]] = [
    pytest.param(b"col1\tcol2\nv1\tv2\n", {}, b"col1\tcol2\nv1\tv2\n", id="exact-header-and-data"),
    pytest.param(b"col1\tcol2\n", {}, b"col1\tcol2\n", id="header-only-with-newline"),
    pytest.param(b"col1\tcol2", {}, b"col1\tcol2\n", id="header-only-without-newline"),
    pytest.param(b"col1\tcol2\r\nv1\tv2\r\n", {}, b"col1\tcol2\nv1\tv2\r\n", id="crlf-header-and-data"),
    pytest.param(b"\n  \t \ncol1\tcol2\n1\t2\n", {}, b"col1\tcol2\n1\t2\n", id="leading-blank-lines"),
    pytest.param(
        b"# c1\n\n# c2\ncol1\tcol2\n1\t2\n",
        {"x-comment-char": "#"},
        b"col1\tcol2\n1\t2\n",
        id="leading-hash-comment-and-blank-lines",
    ),
    pytest.param(
        b"% note\ncol1;col2\n1;2\n",
        {"x-delimiter": ";", "x-comment-char": "%"},
        b"col1;col2\n1;2\n",
        id="leading-percent-comment-and-semicolon",
    ),
    pytest.param(
        b" col1 \t col2 \n1\t2\n",
        {},
        b"col1\tcol2\n1\t2\n",
        id="whitespace-padded-header-cells",
    ),
    pytest.param(
        b"' col1 ';'col2'\n1;2\n",
        {"x-delimiter": ";", "x-quote": "'", "x-escape": "\\"},
        b"col1;col2\n1;2\n",
        id="custom-quote-and-escape",
    ),
    pytest.param(
        b'"col\n1",col2\n1,2\n',
        {"x-headers": ["col\n1", "col2"], "x-delimiter": ","},
        b'"col\n1",col2\n1,2\n',
        id="multiline-quoted-header",
    ),
    pytest.param(
        b"col1\tcol2\n\xff\xfe\t2\n",
        {},
        b"col1\tcol2\n\xff\xfe\t2\n",
        id="non-utf8-data-bytes-preserved",
    ),
]

MISSING_HEADER_ROW_CASES: Final[list[ParameterSet]] = [
    pytest.param(b"", {}, id="empty-file"),
    pytest.param(b"\n  \n\t\n", {}, id="only-blank-lines"),
    pytest.param(b"# c1\n# c2\n", {"x-comment-char": "#"}, id="comment-lines-only"),
    pytest.param(b"\n# c1\n   \n", {"x-comment-char": "#"}, id="mixed-blank-and-comment-lines"),
]

MISMATCHED_HEADER_CASES: Final[list[ParameterSet]] = [
    pytest.param(b"col2\tcol1\n1\t2\n", "['col2', 'col1']", id="reordered"),
    pytest.param(b"col1\tcol2\tcol3\n1\t2\t3\n", "['col1', 'col2', 'col3']", id="extra-column"),
    pytest.param(b"col1\n1\n", "['col1']", id="missing-column"),
    pytest.param(b"col1\tother\n1\t2\n", "['col1', 'other']", id="renamed-column"),
    pytest.param(b"COL1\tCOL2\n1\t2\n", "['COL1', 'COL2']", id="case-mismatched"),
    pytest.param(b"col1\tcol1\n1\t2\n", "['col1', 'col1']", id="duplicate-replacing"),
    pytest.param(b"col1\t\n1\t2\n", "['col1', '']", id="empty-header-cell"),
    pytest.param(b"x\ty\n1\t2\n", "['x', 'y']", id="disjoint"),
]

NON_HEADER_LINES_CASES: list[ParameterSet] = [
    pytest.param("", False, id="empty-file"),
    pytest.param("header\n", False, id="header-only"),
    pytest.param("header", False, id="header-only-no-trailing-newline"),
    pytest.param("header\n\n", False, id="header-plus-trailing-blank-line"),
    pytest.param("\n\n\n", False, id="only-blank-lines"),
    pytest.param(" \n\t\n", False, id="only-whitespace-lines"),
    pytest.param("header\ndata\n", True, id="header-plus-one-data-line"),
    pytest.param("header\ndata1\ndata2\n", True, id="header-plus-multiple-data-lines"),
    pytest.param("header\n\ndata\n", True, id="blank-line-between-header-and-data-is-ignored"),
    pytest.param("header\n \ndata\n", True, id="whitespace-only-line-is-ignored"),
]


@pytest.mark.parametrize("fn", [copy_safely, move_safely], ids=["copy", "move"])
def test_copy_move_safely_pass_correct_content_at_destination(
    tmp_path: Path,
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    fn: Callable[[Path, Path, CleanerValidatorArgs], bool],
) -> None:
    """On success, the destination file is created with the source's content."""
    args = make_mock_args(write_source_file("a\n", "source.txt"))
    src = _touch(tmp_path / "src.txt", "hello world")
    dst = tmp_path / "dst.txt"

    assert fn(src, dst, args) is True
    assert dst.read_text() == "hello world"
    assert args.errors == []


@pytest.mark.parametrize("fn", [copy_safely, move_safely], ids=["copy", "move"])
def test_copy_move_safely_pass_overwrites_existing_destination(
    tmp_path: Path,
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    fn: Callable[[Path, Path, CleanerValidatorArgs], bool],
) -> None:
    """An existing destination file is overwritten with the source's content."""
    args = make_mock_args(write_source_file("a\n", "source.txt"))
    src = _touch(tmp_path / "src.txt", "new content")
    dst = _touch(tmp_path / "dst.txt", "stale content")

    assert fn(src, dst, args) is True
    assert dst.read_text() == "new content"


def test_copy_safely_pass_leaves_source_file_intact(
    tmp_path: Path,
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
) -> None:
    """Unlike move_safely, copy_safely must not remove the source file."""
    args = make_mock_args(write_source_file("a\n", "source.txt"))
    src = _touch(tmp_path / "src.txt", "hello")
    dst = tmp_path / "dst.txt"

    assert copy_safely(src, dst, args) is True
    assert src.exists()
    assert src.read_text() == "hello"


def test_move_safely_pass_removes_source_file(
    tmp_path: Path,
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
) -> None:
    """Unlike copy_safely, move_safely must remove the source file on success."""
    args = make_mock_args(write_source_file("a\n", "source.txt"))
    src = _touch(tmp_path / "src.txt", "hello")
    dst = tmp_path / "dst.txt"

    assert move_safely(src, dst, args) is True
    assert not src.exists()


@pytest.mark.parametrize(
    ("make_src", "make_dst"),
    [
        pytest.param(
            lambda tmp_path: tmp_path / "missing-src.txt",
            lambda tmp_path: tmp_path / "dst.txt",
            id="missing-source-file",
        ),
        pytest.param(
            lambda tmp_path: _touch(tmp_path / "src.txt"),
            lambda tmp_path: tmp_path / "no-such-dir" / "dst.txt",
            id="missing-destination-directory",
        ),
    ],
)
@pytest.mark.parametrize("fn", [copy_safely, move_safely], ids=["copy", "move"])
def test_copy_safely_fail_records_error_and_returns_false(
    tmp_path: Path,
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    make_src: Callable[[Path], Path],
    make_dst: Callable[[Path], Path],
    fn: Callable[[Path, Path, CleanerValidatorArgs], bool],
) -> None:
    """On an OSError, copy_safely and move_safely return False and record a matching ErrorRecord."""
    args = make_mock_args(write_source_file("a\n", "source.txt"))
    src = make_src(tmp_path)
    dst = make_dst(tmp_path)
    src_existed = src.exists()
    assert src_existed == (src.name == "src.txt")

    assert fn(src, dst, args) is False
    assert not dst.exists()
    # if the source existed before the failed operation, it must not have been consumed
    assert src.exists() == src_existed

    assert len(args.errors) == 1
    error = args.errors[0]
    assert isinstance(error, ErrorRecord)
    assert error.file == args.file_name
    assert error.returncode is None
    assert "No such file or directory" in error.message


@pytest.mark.parametrize(("content", "expected"), NON_HEADER_LINES_CASES)
def test_non_header_lines_present_pass_matches_expected_result(tmp_path: Path, content: str, expected: bool) -> None:
    """Blank/whitespace-only lines are ignored when deciding if non-header lines are present."""
    path = _touch(tmp_path / "file.txt", content)
    assert non_header_lines_present(path) is expected


def test_non_header_lines_present_fail_missing_file(tmp_path: Path) -> None:
    """A missing file raises FileNotFoundError rather than being silently treated as empty."""
    with pytest.raises(FileNotFoundError, match="No such file or directory:"):
        non_header_lines_present(tmp_path / "does-not-exist.txt")


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        pytest.param("", None, id="empty-file"),
        pytest.param("h1\th2\n", None, id="header-only"),
        pytest.param("\n  \nh1\th2\n\n", None, id="blank-lines-and-header-only"),
        pytest.param("\n\nh1\th2\nv1\tv2\n", "h1\th2\n", id="blank-lines-then-header-and-data"),
        pytest.param("h1,h2\r\nv1,v2\r\n", "h1,h2\r\n", id="crlf-header-and-data"),
    ],
)
def test_read_header_if_data_present_pass_returns_header_only_when_data_follows(
    tmp_path: Path, content: str, expected: str | None
) -> None:
    """read_header_if_data_present returns the raw header line iff at least one non-blank data line follows."""
    path = tmp_path / "file.txt"
    path.write_bytes(content.encode("utf-8"))
    assert read_header_if_data_present(path) == expected


def test_read_header_if_data_present_fail_missing_file(tmp_path: Path) -> None:
    """A missing file raises FileNotFoundError from read_header_if_data_present."""
    with pytest.raises(FileNotFoundError, match="No such file or directory:"):
        read_header_if_data_present(tmp_path / "does-not-exist.txt")


def test_prepend_header_pass_concatenates_header_and_data(tmp_path: Path) -> None:
    """The destination file contains the header file's contents followed by the data file's contents."""
    header_path = _touch(tmp_path / "header.txt", "col1\tcol2\n")
    data_path = _touch(tmp_path / "data.txt", "1\t2\n3\t4\n")
    dest = tmp_path / "combined.txt"

    prepend_header(header_path, data_path, dest)

    assert dest.read_text() == "col1\tcol2\n1\t2\n3\t4\n"


def test_prepend_header_pass_writes_bytes_exactly(tmp_path: Path) -> None:
    """Content is copied byte-for-byte, so non-UTF-8/binary content is handled correctly."""
    header_path = tmp_path / "header.bin"
    header_path.write_bytes(b"col1,col2\n")
    data_path = tmp_path / "data.bin"
    data_path.write_bytes(b"\x00\x01,\xff\n")
    dest = tmp_path / "combined.bin"

    prepend_header(header_path, data_path, dest)

    assert dest.read_bytes() == b"col1,col2\n\x00\x01,\xff\n"


def test_prepend_header_pass_overwrites_existing_destination(tmp_path: Path) -> None:
    """A pre-existing destination file is fully overwritten, not appended to."""
    header_path = _touch(tmp_path / "header.txt", "h\n")
    data_path = _touch(tmp_path / "data.txt", "d\n")
    dest = _touch(tmp_path / "combined.txt", "stale content that should be gone\n")

    prepend_header(header_path, data_path, dest)

    assert dest.read_text() == "h\nd\n"


def test_prepend_header_fail_missing_header_file(tmp_path: Path) -> None:
    """A missing header file raises FileNotFoundError and leaves no partial destination file."""
    header_path = tmp_path / "missing-header.txt"
    data_path = _touch(tmp_path / "data.txt", "d\n")
    dest = tmp_path / "combined.txt"

    with pytest.raises(FileNotFoundError, match="No such file or directory:"):
        prepend_header(header_path, data_path, dest)

    assert not dest.exists()


def test_prepend_header_fail_missing_data_file(tmp_path: Path) -> None:
    """A missing data file raises FileNotFoundError without creating a partial output file."""
    header_path = _touch(tmp_path / "header.txt", "h\n")
    data_path = tmp_path / "missing-data.txt"
    dest = tmp_path / "combined.txt"

    with pytest.raises(FileNotFoundError, match="No such file or directory:"):
        prepend_header(header_path, data_path, dest)

    assert not dest.exists()


def test_prepend_header_safely_pass_concatenates_header_and_data(
    tmp_path: Path,
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
) -> None:
    """On success, prepend_header_safely writes header + data bytes and records no errors."""
    args = make_mock_args(write_source_file("1\t2\n", "source.tsv"))
    header_path = _touch(tmp_path / "header.txt", "col1\tcol2\n")
    data_path = _touch(tmp_path / "data.txt", "1\t2\n")
    dest = tmp_path / "combined.tsv"

    assert prepend_header_safely(header_path, data_path, dest, args) is True
    assert dest.read_text() == "col1\tcol2\n1\t2\n"
    assert args.errors == []


@pytest.mark.parametrize("missing_target", ["header", "data"], ids=["missing-header", "missing-data"])
def test_prepend_header_safely_fail_records_error_and_returns_false(
    tmp_path: Path,
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    missing_target: str,
) -> None:
    """When either input file is missing, prepend_header_safely records an ErrorRecord and returns False."""
    args = make_mock_args(write_source_file("1\t2\n", "source.tsv"))
    header_path = (
        tmp_path / "missing-header.txt" if missing_target == "header" else _touch(tmp_path / "header.txt", "h\n")
    )
    data_path = tmp_path / "missing-data.txt" if missing_target == "data" else _touch(tmp_path / "data.txt", "d\n")
    dest = tmp_path / "combined.tsv"

    assert prepend_header_safely(header_path, data_path, dest, args) is False
    assert not dest.exists()
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode is None
    assert "No such file or directory" in error.message


@pytest.mark.parametrize(("payload", "config_overrides", "expected_bytes"), STAGE_VALIDATED_HEADER_SUCCESS_CASES)
def test_stage_validated_header_pass_stages_canonical_header_and_raw_tail(
    tmp_path: Path,
    payload: bytes,
    config_overrides: dict[str, Any],
    expected_bytes: bytes,
) -> None:
    """stage_validated_header writes canonical UTF-8 headers followed by raw tail bytes."""
    src = tmp_path / "src.xsv"
    src.write_bytes(payload)
    dest = tmp_path / "staged.xsv"
    xsv_config = XsvConfig.model_validate({**BASE_STAGE_CONFIG, **config_overrides})

    stage_validated_header(src, dest, xsv_config)

    assert dest.read_bytes() == expected_bytes


def test_stage_validated_header_pass_overwrites_existing_destination(tmp_path: Path) -> None:
    """A pre-existing destination file is overwritten rather than appended."""
    src = tmp_path / "src.tsv"
    src.write_bytes(b"col1\tcol2\n1\t2\n")
    dest = _touch(tmp_path / "staged.tsv", "stale content\n")
    xsv_config = XsvConfig.model_validate(BASE_STAGE_CONFIG)

    stage_validated_header(src, dest, xsv_config)

    assert dest.read_bytes() == b"col1\tcol2\n1\t2\n"


@pytest.mark.parametrize(
    ("payload", "headers", "expected_bytes"),
    [
        pytest.param(
            b'col1\tcol2\n"unclosed\t2\n',
            ["col1", "col2"],
            b'col1\tcol2\n"unclosed\t2\n',
            id="unquoted-header-and-unclosed-quote-tail",
        ),
        pytest.param(
            b'"col1"\tcol2\n1\t2\n',
            ['"col1"', "col2"],
            b'"col1"\tcol2\n1\t2\n',
            id="literal-quotes-in-header-name",
        ),
    ],
)
def test_stage_validated_header_pass_no_quoting_treats_quotes_as_literal(
    tmp_path: Path,
    payload: bytes,
    headers: list[str],
    expected_bytes: bytes,
) -> None:
    """stage_validated_header with no_quoting=True treats quote characters as ordinary data in headers."""
    src = tmp_path / "src.tsv"
    src.write_bytes(payload)
    dest = tmp_path / "staged.tsv"
    xsv_config = XsvConfig.model_validate({**BASE_STAGE_CONFIG, "x-headers": headers})

    stage_validated_header(src, dest, xsv_config, no_quoting=True)

    assert dest.read_bytes() == expected_bytes


def test_try_stage_validated_header_pass_forwards_no_quoting(
    tmp_path: Path,
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
) -> None:
    """try_stage_validated_header forwards no_quoting=True so literal-quote headers succeed."""
    schema = ValidatedXsvSchema(
        jsonschema={
            "$schema": VALID_SCHEMA_URI,
            "type": "object",
            "x-xsv-config": {**BASE_STAGE_CONFIG, "x-headers": ['"col1"', "col2"]},
        }
    )
    args = make_mock_args(write_source_file('"col1"\tcol2\n', "base.tsv"), xsv_schema_override=schema)
    src = tmp_path / "input.tsv"
    src.write_bytes(b'"col1"\tcol2\n1\t2\n')
    dest = tmp_path / "staged.tsv"

    assert try_stage_validated_header(src, dest, args, no_quoting=True) is True
    assert dest.read_bytes() == b'"col1"\tcol2\n1\t2\n'
    assert args.errors == []


@pytest.mark.parametrize(("payload", "config_overrides"), MISSING_HEADER_ROW_CASES)
def test_stage_validated_header_fail_missing_header_row(
    tmp_path: Path,
    payload: bytes,
    config_overrides: dict[str, Any],
) -> None:
    """Files with no non-blank, non-comment row raise ValueError and leave no destination file."""
    src = tmp_path / "empty.tsv"
    src.write_bytes(payload)
    dest = tmp_path / "staged.tsv"
    xsv_config = XsvConfig.model_validate({**BASE_STAGE_CONFIG, **config_overrides})

    with pytest.raises(ValueError, match=r"Missing header row: expected \['col1', 'col2'\]"):
        stage_validated_header(src, dest, xsv_config)

    assert not dest.exists()


@pytest.mark.parametrize(("payload", "got_repr"), MISMATCHED_HEADER_CASES)
def test_stage_validated_header_fail_mismatched_headers(tmp_path: Path, payload: bytes, got_repr: str) -> None:
    """Mismatched file headers raise ValueError with expected vs actual lists and leave no destination."""
    src = tmp_path / "bad.tsv"
    src.write_bytes(payload)
    dest = tmp_path / "staged.tsv"
    xsv_config = XsvConfig.model_validate(BASE_STAGE_CONFIG)

    with pytest.raises(ValueError, match="Header mismatch:") as exc_info:
        stage_validated_header(src, dest, xsv_config)

    assert str(exc_info.value) == f"Header mismatch: expected {DEFAULT_XSV_HEADERS!r}, got {got_repr}"
    assert not dest.exists()


def test_stage_validated_header_fail_invalid_utf8_in_header(tmp_path: Path) -> None:
    """Non-UTF-8 bytes inside the header row raise UnicodeDecodeError and leave no destination file."""
    src = tmp_path / "bad_header.tsv"
    src.write_bytes(b"col1\t\xff\n1\t2\n")
    dest = tmp_path / "staged.tsv"
    xsv_config = XsvConfig.model_validate(BASE_STAGE_CONFIG)

    with pytest.raises(UnicodeDecodeError):
        stage_validated_header(src, dest, xsv_config)

    assert not dest.exists()


def test_stage_validated_header_fail_malformed_csv_quote_raises_csv_error(tmp_path: Path) -> None:
    """Malformed quoting in the header record raises csv.Error when strict CSV parsing runs."""
    src = tmp_path / "bad_quote.csv"
    src.write_bytes(b'"col1"bad,col2\n1,2\n')
    dest = tmp_path / "staged.csv"
    xsv_config = XsvConfig.model_validate({**BASE_STAGE_CONFIG, "x-delimiter": ","})

    with pytest.raises(csv.Error):
        stage_validated_header(src, dest, xsv_config)

    assert not dest.exists()


@pytest.mark.parametrize(
    ("make_src", "make_dst"),
    [
        pytest.param(
            lambda tmp_path: tmp_path / "missing-src.tsv",
            lambda tmp_path: tmp_path / "staged.tsv",
            id="missing-source-file",
        ),
        pytest.param(
            lambda tmp_path: _touch(tmp_path / "src.tsv", "col1\tcol2\n1\t2\n"),
            lambda tmp_path: tmp_path / "no-such-dir" / "staged.tsv",
            id="missing-destination-directory",
        ),
    ],
)
def test_stage_validated_header_fail_os_error_raises_file_not_found(
    tmp_path: Path,
    make_src: Callable[[Path], Path],
    make_dst: Callable[[Path], Path],
) -> None:
    """Missing source files or destination directories raise FileNotFoundError."""
    xsv_config = XsvConfig.model_validate(BASE_STAGE_CONFIG)
    dest = make_dst(tmp_path)

    with pytest.raises(FileNotFoundError, match="No such file or directory:"):
        stage_validated_header(make_src(tmp_path), dest, xsv_config)

    assert not dest.exists()


@pytest.mark.parametrize(("payload", "config_overrides", "expected_bytes"), STAGE_VALIDATED_HEADER_SUCCESS_CASES)
def test_try_stage_validated_header_pass_records_no_errors(
    tmp_path: Path,
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    payload: bytes,
    config_overrides: dict[str, Any],
    expected_bytes: bytes,
) -> None:
    """try_stage_validated_header returns True and leaves args.errors empty on matching headers."""
    schema = ValidatedXsvSchema(
        jsonschema={
            "$schema": VALID_SCHEMA_URI,
            "type": "object",
            "x-xsv-config": {**BASE_STAGE_CONFIG, **config_overrides},
        }
    )
    args = make_mock_args(
        write_source_file("col1\tcol2\n", "base.tsv"),
        xsv_schema_override=schema,
    )
    src = tmp_path / "input.xsv"
    src.write_bytes(payload)
    dest = tmp_path / "staged.xsv"

    assert try_stage_validated_header(src, dest, args) is True
    assert dest.read_bytes() == expected_bytes
    assert args.errors == []


@pytest.mark.parametrize(
    ("payload", "config_overrides", "missing_source", "expected_substr"),
    [
        pytest.param(b"", {}, False, "Missing header row:", id="empty-file"),
        pytest.param(b"# c\n", {"x-comment-char": "#"}, False, "Missing header row:", id="comment-only"),
        pytest.param(b"col2\tcol1\n", {}, False, "Header mismatch:", id="mismatched-header"),
        pytest.param(b"col1\t\xff\n", {}, False, "codec can't decode", id="invalid-utf8-header"),
        pytest.param(b'"col1"bad,col2\n', {"x-delimiter": ","}, False, "',' expected", id="malformed-csv-quote"),
        pytest.param(b"", {}, True, "No such file or directory", id="missing-source"),
    ],
)
def test_try_stage_validated_header_fail_records_error_and_leaves_no_dest(
    tmp_path: Path,
    make_mock_args: Callable[..., CleanerValidatorArgs],
    write_source_file: WriteFile,
    payload: bytes,
    config_overrides: dict[str, Any],
    missing_source: bool,
    expected_substr: str,
) -> None:
    """try_stage_validated_header records one ErrorRecord and returns False on any validation or I/O error."""
    schema = ValidatedXsvSchema(
        jsonschema={
            "$schema": VALID_SCHEMA_URI,
            "type": "object",
            "x-xsv-config": {**BASE_STAGE_CONFIG, **config_overrides},
        }
    )
    args = make_mock_args(write_source_file("col1\tcol2\n", "base.tsv"), xsv_schema_override=schema)
    src = tmp_path / "missing.xsv" if missing_source else tmp_path / "bad.xsv"
    if not missing_source:
        src.write_bytes(payload)
    dest = tmp_path / "staged.xsv"

    assert try_stage_validated_header(src, dest, args) is False
    assert not dest.exists()
    assert len(args.errors) == 1
    error = args.errors[0]
    assert error.file == args.file_name
    assert error.returncode is None
    assert expected_substr in error.message
