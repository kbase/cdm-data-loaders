"""Shared constants and helper functions for XSV reader and validator tests."""

from collections.abc import Sequence
from pathlib import Path
from typing import Final

from cdm_data_loaders.validation.jsonschema.xsv.models import (
    HEADER_SUFFIX,
    CleanerValidatorArgs,
)
from tests.helpers.fixtures_xsv import (
    COLUMNS,
    VALID_ROWS,
    Row,
    WriteFile,
    build_xsv_content,
)

FAKE_QSV_CMD: Final[str] = "mock-qsv"
SOURCE_EXTENSIONS: Final[dict[str, str]] = {"\t": ".tsv", ",": ".csv", ";": ".ssv"}
DELIMITERS: Final[list[str]] = list(SOURCE_EXTENSIONS)


def touch(path: Path, content: str = "hello") -> Path:
    """Write ``content`` to ``path`` and return ``path``.

    :param Path path: Target file path.
    :param str content: UTF-8 text to write.
    :return Path: Written file path.
    """
    path.write_text(content, encoding="utf-8")
    return path


def interleave_comments(content: str, comment_char: str) -> str:
    """Insert a comment line before every line in ``content``.

    :param str content: Multiline XSV string.
    :param str comment_char: Leading comment character.
    :return str: Content with interleaved comment lines.
    """
    lines = content.splitlines()
    commented: list[str] = []
    for idx, line in enumerate(lines):
        commented.extend((f"{comment_char} comment line {idx}", line))
    comment_lines = [line for line in commented if line.startswith(f"{comment_char} comment line")]
    assert len(comment_lines) >= 1
    return "\n".join(commented) + "\n"


def write_validator_input_file(
    args: CleanerValidatorArgs,
    write_working_file: WriteFile,
    rows: Sequence[Row] = VALID_ROWS,
    suffix: str = HEADER_SUFFIX,
    delimiter: str | None = None,
) -> str:
    """Write a working file with the given stage suffix inside ``args.tmp_dir_path``.

    :param CleanerValidatorArgs args: Validator arguments.
    :param WriteFile write_working_file: Writer fixture bound to ``args.tmp_dir_path``.
    :param Sequence[Row] rows: Data rows to serialize.
    :param str suffix: Filename suffix before the extension.
    :param str | None delimiter: Optional delimiter override.
    :return str: Relative filename written inside ``args.tmp_dir_path``.
    """
    input_file_name = args.stage_file_name(suffix)
    write_working_file(
        build_xsv_content(rows, header=COLUMNS, delimiter=delimiter or args.xsv_schema.xsv_config.delimiter),
        input_file_name,
    )
    return input_file_name


def snapshot_dir(dir_path: Path) -> set[str]:
    """Return the set of entry names present in ``dir_path``.

    :param Path dir_path: Directory to inspect.
    :return set[str]: Set of entry names.
    """
    return {p.name for p in dir_path.iterdir()}


def parse_xsv(content: str, delimiter: str = ",") -> list[list[str]]:
    """Split simple XSV content into rows of fields.

    :param str content: Raw XSV text.
    :param str delimiter: Field delimiter.
    :return list[list[str]]: Parsed rows of string fields.
    """
    return [line.split(delimiter) for line in content.splitlines() if line]
