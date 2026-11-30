"""File transfer and XSV inspection helpers for the qsv XSV cleaner and validator."""

import csv
from collections.abc import Callable, Iterator
from functools import partial
from pathlib import Path
from shutil import copy, copyfileobj, move

from cdm_data_loaders.validation.jsonschema.xsv.models import CleanerValidatorArgs
from cdm_data_loaders.validation.jsonschema.xsv_config import (
    STANDARD_DELIMITER,
    STANDARD_QUOTE,
    HeaderDialect,
    XsvConfig,
    serialize_header_line,
)


def _transfer_safely(
    op: Callable[[Path, Path], object],
    src: Path,
    dst: Path,
    args: CleanerValidatorArgs,
) -> bool:
    """Execute a file operation, recording an :class:`ErrorRecord` on ``OSError``.

    :param op: File operation callable accepting ``(src, dst)``.
    :type  op: Callable[[Path, Path], object]
    :param src: Source file path.
    :type  src: Path
    :param dst: Destination file path.
    :type  dst: Path
    :param args: Cleaner/validator arguments recording errors.
    :type  args: CleanerValidatorArgs
    :return: ``True`` if the operation succeeded, ``False`` on ``OSError``.
    :rtype: bool
    """
    try:
        op(src, dst)
    except OSError as exc:
        args.record_exception(exc)
        return False
    return True


def copy_safely(src: Path, dst: Path, args: CleanerValidatorArgs) -> bool:
    """Copy ``src`` to ``dst``, recording an :class:`ErrorRecord` and returning ``False`` on failure.

    :param src: Source path.
    :type  src: Path
    :param dst: Destination path.
    :type  dst: Path
    :param args: Arguments for the cleaner/validator.
    :type  args: CleanerValidatorArgs
    :return: ``True`` if the copy succeeded, ``False`` otherwise.
    :rtype: bool
    """
    return _transfer_safely(copy, src, dst, args)


def move_safely(src: Path, dst: Path, args: CleanerValidatorArgs) -> bool:
    """Move ``src`` to ``dst``, recording an :class:`ErrorRecord` and returning ``False`` on failure.

    :param src: Source path.
    :type  src: Path
    :param dst: Destination path.
    :type  dst: Path
    :param args: Arguments for the cleaner/validator.
    :type  args: CleanerValidatorArgs
    :return: ``True`` if the move succeeded, ``False`` otherwise.
    :rtype: bool
    """
    return _transfer_safely(move, src, dst, args)


def stage_validated_header(
    xsv_file_path: Path,
    dest: Path,
    xsv_config: XsvConfig,
    *,
    no_quoting: bool = False,
) -> None:
    """Verify the header row of ``xsv_file_path`` against ``xsv_config.headers`` and stream into ``dest``.

    Skips leading blank and ``xsv_config.comment_char`` lines, parses the first header record using
    ``xsv_config`` delimiter/quote/escape settings (or unquoted when ``no_quoting`` is ``True``),
    strips surrounding whitespace per header cell, compares the resulting list in exact order to
    ``xsv_config.headers``, and writes the canonical header line followed by the remaining raw file
    bytes into ``dest``.

    :param xsv_file_path: Path to the source XSV file.
    :type  xsv_file_path: Path
    :param dest: Destination staged file path.
    :type  dest: Path
    :param xsv_config: XSV parser configuration declaring expected headers and dialect options.
    :type  xsv_config: XsvConfig
    :param no_quoting: When ``True``, treat quote characters as ordinary data when reading and writing the header.
    :type  no_quoting: bool
    :raises ValueError: If no header row is present, header bytes are not valid UTF-8, or headers do not match.
    :raises csv.Error: If the header record cannot be parsed under ``xsv_config``.
    :raises OSError: If reading ``xsv_file_path`` or writing ``dest`` fails.
    """
    expected_headers = list(xsv_config.headers)
    comment_prefix = xsv_config.comment_char.encode("utf-8")[:1] if xsv_config.comment_char is not None else None

    with xsv_file_path.open("rb") as raw_in:
        first_header_line: bytes | None = None
        for raw_line in iter(raw_in.readline, b""):
            if (comment_prefix is not None and raw_line.startswith(comment_prefix)) or not raw_line.strip():
                continue
            first_header_line = raw_line
            break

        if first_header_line is None:
            err_msg = f"Missing header row: expected {expected_headers!r}"
            raise ValueError(err_msg)

        def _iter_header_and_tail_lines() -> Iterator[str]:
            yield first_header_line.decode("utf-8")
            for next_line in iter(raw_in.readline, b""):
                yield next_line.decode("utf-8")

        if no_quoting:
            reader = csv.reader(
                _iter_header_and_tail_lines(),
                delimiter=xsv_config.delimiter,
                quoting=csv.QUOTE_NONE,
                strict=True,
            )
        else:
            reader = csv.reader(
                _iter_header_and_tail_lines(),
                delimiter=xsv_config.delimiter,
                quotechar=xsv_config.quote,
                escapechar=xsv_config.escape,
                doublequote=xsv_config.escape is None,
                strict=True,
            )
        raw_headers = next(reader)
        parsed_headers = [col.strip() for col in raw_headers]
        if parsed_headers != expected_headers:
            err_msg = f"Header mismatch: expected {expected_headers!r}, got {parsed_headers!r}"
            raise ValueError(err_msg)

        header_bytes = serialize_header_line(
            expected_headers,
            HeaderDialect.from_xsv_config(xsv_config),
            no_quoting=no_quoting,
        )
        with dest.open("wb") as out:
            out.write(header_bytes)
            copyfileobj(raw_in, out)


def try_stage_validated_header(
    xsv_file_path: Path,
    dst: Path,
    args: CleanerValidatorArgs,
    *,
    no_quoting: bool = False,
) -> bool:
    """Validate and stage the header of ``xsv_file_path`` into ``dst``, recording errors on failure.

    :param xsv_file_path: Source XSV file path.
    :type  xsv_file_path: Path
    :param dst: Destination staged file path.
    :type  dst: Path
    :param args: Arguments for the cleaner/validator.
    :type  args: CleanerValidatorArgs
    :param no_quoting: When ``True``, treat quote characters as ordinary data when reading and writing the header.
    :type  no_quoting: bool
    :return: ``True`` if validation and staging succeeded, ``False`` otherwise.
    :rtype: bool
    """
    try:
        stage_validated_header(xsv_file_path, dst, args.xsv_schema.xsv_config, no_quoting=no_quoting)
    except (OSError, ValueError, csv.Error) as exc:
        args.record_exception(exc)
        return False
    return True


def prepend_header_bytes(header_bytes: bytes, xsv_file_path: Path, dest: Path) -> None:
    """Write ``dest`` by writing ``header_bytes`` followed by ``xsv_file_path`` bytes.

    :param header_bytes: Pre-serialized UTF-8 header bytes.
    :type  header_bytes: bytes
    :param xsv_file_path: Path to the headerless data file.
    :type  xsv_file_path: Path
    :param dest: Destination combined file path.
    :type  dest: Path
    """
    with xsv_file_path.open("rb") as data_in, dest.open("wb") as out:
        out.write(header_bytes)
        copyfileobj(data_in, out)


def prepend_header_bytes_safely(
    header_bytes: bytes,
    xsv_file_path: Path,
    dst: Path,
    args: CleanerValidatorArgs,
) -> bool:
    """Prepend ``header_bytes`` to ``xsv_file_path`` into ``dst``, recording an ``OSError`` on failure.

    :param header_bytes: Pre-serialized UTF-8 header bytes.
    :type  header_bytes: bytes
    :param xsv_file_path: Path to the headerless data file.
    :type  xsv_file_path: Path
    :param dst: Destination combined file path.
    :type  dst: Path
    :param args: Arguments for the cleaner/validator.
    :type  args: CleanerValidatorArgs
    :return: ``True`` if prepending succeeded, ``False`` otherwise.
    :rtype: bool
    """
    return _transfer_safely(partial(prepend_header_bytes, header_bytes), xsv_file_path, dst, args)


def non_header_lines_present(path: Path) -> bool:
    """Return ``True`` if ``path`` contains at least one non-blank TSV data record beyond the header record.

    Parses records using the standardized TSV dialect (tab delimiter, ``"`` quote, doubled ``""`` escapes),
    so multiline quoted header records count as a single header record. Stops reading once a second
    non-blank record is found.

    :param path: Path to the standardized TSV file.
    :type  path: Path
    :return: ``True`` when at least two non-blank records exist.
    :rtype: bool
    """
    seen_header = False
    with path.open(encoding="utf-8", newline="") as f:
        reader = csv.reader(
            f,
            delimiter=STANDARD_DELIMITER,
            quotechar=STANDARD_QUOTE,
            doublequote=True,
        )
        for row in reader:
            if not row or (len(row) == 1 and not row[0].strip()):
                continue
            if not seen_header:
                seen_header = True
            else:
                return True
    return False
