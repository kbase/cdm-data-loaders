"""Subprocess wrapper around ``qsv`` for two-stage XSV cleaning and JSON Schema validation."""

import json
import os
import re
import shutil
import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from shutil import copy, move
from typing import Final

from pydantic import validate_call

from cdm_data_loaders.utils.gz import GZIP_SUFFIX, decompress_gzip_to
from cdm_data_loaders.validation.jsonschema.xsv.models import (
    NO_SURVIVING_ROWS_MESSAGE,
    CleanerValidatorArgs,
    ErrorRecord,
    XsvBatchDirs,
    XsvBatchResources,
)
from cdm_data_loaders.validation.jsonschema.xsv.utils import (
    non_header_lines_present,
    prepend_header_bytes,
    transfer_safely,
    try_stage_validated_header,
)
from cdm_data_loaders.validation.jsonschema.xsv_config import (
    STANDARD_DELIMITER,
    QuoteStyle,
    XsvConfig,
)

QSV_BIN_ENV_VAR: Final[str] = "QSV_BIN"
MIN_QSV_VERSION: Final[tuple[int, int, int]] = (30, 0, 0)
MIN_QSV_VERSION_STR: Final[str] = ".".join(str(part) for part in MIN_QSV_VERSION)
QSV_VERSION_RE: Final[re.Pattern[str]] = re.compile(
    r"^qsv\s+(?P<major>\d+)\.(?P<minor>\d+)\.(?P<patch>\d+)(?:$|[^\d.])"
)


class QsvNotFoundError(RuntimeError):
    """Raised when the ``qsv`` executable cannot be located via ``QSV_BIN`` or ``PATH``."""


def parse_qsv_version(version_output: str) -> tuple[int, int, int]:
    """Parse the semantic ``(major, minor, patch)`` version from ``qsv --version`` output.

    :param version_output: Raw standard output from ``qsv --version``.
    :type version_output: str
    :return: Parsed ``(major, minor, patch)`` version tuple.
    :rtype: tuple[int, int, int]
    :raises RuntimeError: If ``version_output`` does not begin with ``qsv <major>.<minor>.<patch>``.
    """
    stripped = version_output.strip()
    first_line = stripped.splitlines()[0] if stripped else ""
    match = QSV_VERSION_RE.match(first_line)
    if match is None:
        err_msg = f"Could not parse qsv version from `qsv --version` output: {stripped!r}"
        raise RuntimeError(err_msg)
    return (
        int(match.group("major")),
        int(match.group("minor")),
        int(match.group("patch")),
    )


def qsv_check() -> str:
    """Locate the ``qsv`` binary and verify its version meets ``MIN_QSV_VERSION``.

    :return: Resolved path to the ``qsv`` executable.
    :rtype: str
    :raises QsvNotFoundError: If ``qsv`` cannot be located via ``QSV_BIN`` or ``PATH``.
    :raises RuntimeError: If ``qsv --version`` fails, emits unparseable output, or is older than ``MIN_QSV_VERSION``.
    """
    qsv_cmd = os.environ.get(QSV_BIN_ENV_VAR) or shutil.which("qsv")
    if not qsv_cmd:
        err_msg = "Could not locate the qsv binary"
        raise QsvNotFoundError(err_msg)

    try:
        result = subprocess.run(  # noqa: S603
            [qsv_cmd, "--version"],
            text=True,
            capture_output=True,
            check=False,
        )
    except OSError as exc:
        err_msg = f"Cannot perform validation with qsv: {exc!s}"
        raise RuntimeError(err_msg) from exc

    if result.returncode != 0:
        err_msg = f"`qsv --version` exited with code {result.returncode}"
        if result.stderr and result.stderr.strip():
            err_msg += f"; STDERR: {result.stderr.strip()}"
        raise RuntimeError(err_msg)

    version = parse_qsv_version(result.stdout or "")
    if version < MIN_QSV_VERSION:
        found_version = ".".join(str(part) for part in version)
        err_msg = f"Unsupported qsv version {found_version}; qsv >= {MIN_QSV_VERSION_STR} is required"
        raise RuntimeError(err_msg)

    return qsv_cmd


def _stage_header_file(args: CleanerValidatorArgs) -> str | None:
    """Validate or prepend headers and write the staged input file into ``args.tmp_dir_path``.

    :param args: Cleaner/validator arguments.
    :type args: CleanerValidatorArgs
    :return: Staged filename inside ``args.tmp_dir_path``, or ``None`` on header mismatch or ``OSError``.
    :rtype: str | None
    """
    file_with_headers = args.staged_header_file_name
    dest = args.tmp_dir_path / file_with_headers
    if args.xsv_schema.xsv_config.has_header_line:
        staged = try_stage_validated_header(args.xsv_file_path, dest, args)
    else:
        staged = transfer_safely(partial(prepend_header_bytes, args.header_bytes), args.xsv_file_path, dest, args)
    return file_with_headers if staged else None


@validate_call
def clean_validate_file(args: CleanerValidatorArgs) -> str | None:
    """Clean and validate an XSV file in two ``qsv`` passes.

    Verifies file headers against ``xsv_schema.headers`` when ``xsv_schema.xsv_config.has_header_line`` is ``True`` (or
    prepends ``args.header_bytes`` when ``False``), removes ragged rows and normalizes quoting in a first-pass
    validation, normalizes whitespace and UTF-8 with ``qsv input``, applies ``qsv replace`` when
    ``xsv_schema.xsv_config.null_regex`` is configured, and runs a second-pass post-normalization ``qsv validate`` pass.

    :param args: Parameters for running the clean and validate workflow.
    :type args: CleanerValidatorArgs
    :return: Validated filename inside ``args.validated_file_dir_path``, or ``None`` if no valid rows survive.
    :rtype: str | None
    """
    file_with_headers = _stage_header_file(args)
    if not file_with_headers:
        return None

    file_for_input_cmd = run_qsv_validate(args, file_with_headers, first_pass=True)
    if not file_for_input_cmd:
        return None

    file_for_rplc_cmd = run_qsv_input(args, file_for_input_cmd)
    if not file_for_rplc_cmd:
        return None

    file_for_validate_cmd = (
        run_qsv_null_replacement(args, file_for_rplc_cmd)
        if args.xsv_schema.xsv_config.null_regex
        else file_for_rplc_cmd
    )
    if not file_for_validate_cmd:
        return None

    validated_file = run_qsv_validate(args, file_for_validate_cmd, first_pass=False)
    if validated_file and transfer_safely(
        move,
        args.tmp_dir_path / validated_file,
        args.validated_file_dir_path / validated_file,
        args,
    ):
        return validated_file
    return None


@dataclass(frozen=True, slots=True)
class LocalCleanValidateOutcome:
    """Result of decompressing, cleaning, and validating a local XSV or ``.gz`` XSV file."""

    validated_file_path: Path | None
    args: CleanerValidatorArgs | None
    errors: list[ErrorRecord]
    qsv_output_dir: Path | None = None
    tmp_dir: Path | None = None


def clean_validate_local_file(
    file_path: Path,
    batch_resources: XsvBatchResources,
    file_dirs: XsvBatchDirs,
    *,
    source_id: str | None = None,
    validator_fn: Callable[[CleanerValidatorArgs], str | None] = clean_validate_file,
) -> LocalCleanValidateOutcome:
    """Decompress if ``.gz``, clean, and validate a local XSV file using shared ``batch_resources``.

    :param file_path: Local path to the XSV or ``.gz``-compressed XSV file.
    :type file_path: Path
    :param batch_resources: Shared schemas, header bytes, and ``qsv`` environment.
    :type batch_resources: XsvBatchResources
    :param file_dirs: Per-file ``tmp``, ``qsv_output``, and ``validated`` directories.
    :type file_dirs: XsvBatchDirs
    :param source_id: Optional identifier recorded for the file in error records.
    :type source_id: str | None
    :param validator_fn: Cleaning/validation callable accepting :class:`CleanerValidatorArgs`.
    :type validator_fn: Callable[[CleanerValidatorArgs], str | None]
    :return: Outcome holding the validated output path (if any), ``CleanerValidatorArgs``, and recorded errors.
    :rtype: LocalCleanValidateOutcome
    """
    for directory in (file_dirs.tmp_dir, file_dirs.qsv_output_dir, file_dirs.validated_dir):
        directory.mkdir(parents=True, exist_ok=True)

    local_xsv_path = file_path
    if file_path.suffix.lower() == GZIP_SUFFIX:
        decompressed_path = file_dirs.tmp_dir / (file_path.stem or "decompressed.xsv")
        try:
            decompress_gzip_to(file_path, decompressed_path)
        except (OSError, EOFError) as exc:
            return LocalCleanValidateOutcome(
                validated_file_path=None,
                args=None,
                errors=[ErrorRecord.from_exception(source_id or file_path.name, exc)],
            )
        local_xsv_path = decompressed_path

    args = batch_resources.build_cleaner_args(local_xsv_path, file_dirs, source_id=source_id)
    validated_file_name = validator_fn(args)
    validated_file_path = file_dirs.validated_dir / validated_file_name if validated_file_name else None
    if validated_file_path is None and not args.errors:
        args.errors.append(ErrorRecord(file=args.file_name, message=NO_SURVIVING_ROWS_MESSAGE))

    return LocalCleanValidateOutcome(
        validated_file_path=validated_file_path,
        args=args,
        errors=list(args.errors),
    )


def _run_qsv_step(
    cmd: list[str],
    args: CleanerValidatorArgs,
    *,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str] | None:
    """Run a ``qsv`` subcommand with ``env`` (defaulting to ``args.qsv_env``), recording exceptions in ``args.errors``.

    :param cmd: ``qsv`` command and arguments to execute.
    :type cmd: list[str]
    :param args: Cleaner/validator arguments.
    :type args: CleanerValidatorArgs
    :param env: Optional subprocess environment mapping; defaults to ``args.qsv_env``.
    :type env: dict[str, str] | None
    :return: Completed process, or ``None`` if execution raised an exception.
    :rtype: subprocess.CompletedProcess[str] | None
    """
    try:
        return subprocess.run(
            cmd, check=False, text=True, stderr=subprocess.PIPE, env=args.qsv_env if env is None else env
        )
    except (OSError, subprocess.SubprocessError, ValueError, TypeError) as exc:
        args.record_exception(exc)
    return None


def _require_input_file(args: CleanerValidatorArgs, input_file_name: str) -> Path | None:
    """Return ``args.tmp_dir_path / input_file_name`` if present, else record ``FileNotFoundError``.

    :param args: Cleaner/validator arguments.
    :type args: CleanerValidatorArgs
    :param input_file_name: Expected file name inside ``args.tmp_dir_path``.
    :type input_file_name: str
    :return: Resolved input path or ``None`` when missing.
    :rtype: Path | None
    """
    input_path = args.tmp_dir_path / input_file_name
    if not input_path.is_file():
        err_msg = f"Input file not found at {input_path!s}"
        args.record_exception(FileNotFoundError(err_msg))
        return None
    return input_path


def _run_qsv_transform_step(
    cmd: list[str],
    output_file_name: str,
    args: CleanerValidatorArgs,
    *,
    failed_input_to_copy: Path | None = None,
) -> str | None:
    """Execute a ``qsv`` transformation command and return ``output_file_name`` on exit code ``0``.

    :param cmd: ``qsv`` command and arguments.
    :type cmd: list[str]
    :param output_file_name: Expected output file name in ``args.tmp_dir_path``.
    :type output_file_name: str
    :param args: Cleaner/validator arguments.
    :type args: CleanerValidatorArgs
    :param failed_input_to_copy: Optional input path copied to ``args.qsv_output_dir_path`` on failure.
    :type failed_input_to_copy: Path | None
    :return: ``output_file_name`` on success, else ``None``.
    :rtype: str | None
    """
    result = _run_qsv_step(cmd, args)
    if result is None:
        return None

    if result.returncode == 0:
        return output_file_name

    args.record_qsv_error(result)
    if failed_input_to_copy is not None:
        transfer_safely(copy, failed_input_to_copy, args.qsv_output_dir_path / failed_input_to_copy.name, args)
    return None


def run_qsv_input(args: CleanerValidatorArgs, input_file_name: str) -> str | None:
    """Run ``qsv input`` to trim headers/fields and enforce UTF-8 on ``input_file_name``.

    Expects standard ``"`` quoting as written by first-pass ``qsv validate``.

    :param args: Cleaner/validator arguments.
    :type args: CleanerValidatorArgs
    :param input_file_name: Name of the input file in ``args.tmp_dir_path``.
    :type input_file_name: str
    :return: Normalized output file name on exit code ``0``, else ``None``.
    :rtype: str | None
    """
    input_path = _require_input_file(args, input_file_name)
    if input_path is None:
        return None

    output_file_name = args.cleaned_file_name
    output_path = args.tmp_dir_path / output_file_name

    cmd = [
        args.qsv_cmd,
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
        str(output_path),
        str(input_path),
    ]
    return _run_qsv_transform_step(cmd, output_file_name, args)


def run_qsv_null_replacement(args: CleanerValidatorArgs, input_file_name: str) -> str | None:
    """Run ``qsv replace`` to replace matches of ``args.xsv_schema.xsv_config.null_regex`` in ``input_file_name`` with ``""``.

    Use ``args.xsv_schema.xsv_config.null_cols`` to specify which columns the replacement should occur in. If omitted,
    all columns are used.

    Because the underlying qsv code is in Rust, regexes should use Rust regex syntax. See
    https://docs.rs/regex/latest/regex/index.html#syntax or https://regex101.com for more information.

    :param args: Cleaner/validator arguments.
    :type args: CleanerValidatorArgs
    :param input_file_name: Name of the input file in ``args.tmp_dir_path``.
    :type input_file_name: str
    :return: Output file name on exit code ``0``, else ``None``.
    :rtype: str | None
    """
    input_path = _require_input_file(args, input_file_name)
    xsv_config = args.xsv_schema.xsv_config
    if input_path is None or xsv_config.null_regex is None:
        return None

    output_file_name = args.norm_file_name
    regex_cols = ["-s", f"{','.join(xsv_config.null_cols)}"] if xsv_config.null_cols else []

    cmd = [
        args.qsv_cmd,
        "replace",
        "--not-one",
        "--delimiter",
        STANDARD_DELIMITER,
        "--output",
        str(args.tmp_dir_path / output_file_name),
        *regex_cols,
        xsv_config.null_regex,
        "",
        str(input_path),
    ]
    return _run_qsv_transform_step(cmd, output_file_name, args, failed_input_to_copy=input_path)


def _first_pass_quoting_flags(xsv_config: XsvConfig) -> list[str]:
    """Build ``qsv validate`` quoting CLI flags for first-pass parsing.

    :param xsv_config: XSV parser configuration.
    :type xsv_config: XsvConfig
    :return: CLI flags passed to first-pass ``qsv validate``.
    :rtype: list[str]
    """
    if xsv_config.no_quoting:
        return ["--no-quoting"]
    flags = ["--quote", xsv_config.quote]
    if xsv_config.escape is not None:
        flags.extend(["--escape", xsv_config.escape])
    return flags


def run_qsv_validate(
    args: CleanerValidatorArgs,
    input_file_name: str,
    *,
    first_pass: bool = True,
) -> str | None:
    """Run ``qsv validate`` over ``input_file_name``.

    :param args: Cleaner/validator arguments.
    :type args: CleanerValidatorArgs
    :param input_file_name: Name of the input file in ``args.tmp_dir_path``.
    :type input_file_name: str
    :param first_pass: When ``True``, validate against ``args.first_pass_schema`` with ``--no-format-validation``
        and apply configured ``--quote``/``--escape``/``--no-quoting`` flags; otherwise validate against
        ``args.xsv_schema`` using standard ``"`` quoting.
    :type first_pass: bool
    :return: Validated output file name when valid rows exist, else ``None``.
    :rtype: str | None
    """
    input_path = _require_input_file(args, input_file_name)
    if input_path is None:
        return None

    files = args.generate_qsv_validate_file_names(input_file_name, first_pass=first_pass)

    if args.prewritten_schema_path(first_pass=first_pass) is None:
        schema = args.first_pass_schema if first_pass else args.xsv_schema
        files.schema.write_text(json.dumps(schema.qsv_schema), encoding="utf-8")

    xsv_config = args.xsv_schema.xsv_config
    # qsv validate writes output with standard '"' quoting and CSV delimiter, so second pass reads CSV with '"' quoting
    delimiter = xsv_config.delimiter if first_pass else STANDARD_DELIMITER
    quoting_flags = _first_pass_quoting_flags(xsv_config) if first_pass else []
    qsv_env = args.first_pass_qsv_env if first_pass else args.qsv_env
    cmd = [
        args.qsv_cmd,
        "validate",
        "--delimiter",
        delimiter,
        *quoting_flags,
        *(["--no-format-validation"] if first_pass else []),
        "--split-ragged",
        "--trim",
        "--valid",
        args.valid_file_suffix,
        "--invalid",
        args.invalid_file_suffix,
        "--valid-output",
        str(files.valid_output),
        str(input_path),
        str(files.schema),
    ]
    result = _run_qsv_step(cmd, args, env=qsv_env)
    if result is None:
        return None

    if files.valid_output.is_file():
        return files.valid_output.name

    if result.returncode != 0:
        args.record_qsv_error(result)

    valid_lines_found = files.valid_lines.exists() and non_header_lines_present(files.valid_lines)

    for f in [files.errors, files.invalid_lines]:
        if f.is_file():
            transfer_safely(copy, f, args.qsv_output_dir_path / f.name, args)

    if valid_lines_found:
        transfer_safely(copy, files.valid_lines, args.qsv_output_dir_path / files.valid_lines.name, args)
        if transfer_safely(move, files.valid_lines, files.valid_output, args):
            return files.valid_output.name

    return None
