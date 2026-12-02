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

    :param path: Target file path.
    :type path: Path
    :param content: UTF-8 text to write.
    :type content: str
    :return: Written file path.
    :rtype: Path
    """
    path.write_text(content, encoding="utf-8")
    return path


def interleave_comments(content: str, comment_char: str) -> str:
    """Insert a comment line before every line in ``content``.

    :param content: Multiline XSV string.
    :type content: str
    :param comment_char: Leading comment character.
    :type comment_char: str
    :return: Content with interleaved comment lines.
    :rtype: str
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

    :param args: Validator arguments.
    :type args: CleanerValidatorArgs
    :param write_working_file: Writer fixture bound to ``args.tmp_dir_path``.
    :type write_working_file: WriteFile
    :param rows: Data rows to serialize.
    :type rows: Sequence[Row]
    :param suffix: Filename suffix before the extension.
    :type suffix: str
    :param delimiter: Optional delimiter override.
    :type delimiter: str | None
    :return: Relative filename written inside ``args.tmp_dir_path``.
    :rtype: str
    """
    input_file_name = args.stage_file_name(suffix)
    write_working_file(
        build_xsv_content(rows, header=COLUMNS, delimiter=delimiter or args.xsv_schema.xsv_config.delimiter),
        input_file_name,
    )
    return input_file_name


def snapshot_dir(dir_path: Path) -> set[str]:
    """Return the set of entry names present in ``dir_path``.

    :param dir_path: Directory to inspect.
    :type dir_path: Path
    :return: Set of entry names.
    :rtype: set[str]
    """
    return {p.name for p in dir_path.iterdir()}


def parse_xsv(content: str, delimiter: str = "\t") -> list[list[str]]:
    """Split simple XSV content into rows of fields.

    :param content: Raw XSV text.
    :type content: str
    :param delimiter: Field delimiter.
    :type delimiter: str
    :return: Parsed rows of string fields.
    :rtype: list[list[str]]
    """
    return [line.split(delimiter) for line in content.splitlines() if line]
