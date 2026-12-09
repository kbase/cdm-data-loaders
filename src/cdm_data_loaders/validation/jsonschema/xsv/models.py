"""Models and stage path derivation for the qsv XSV cleaner and validator."""

import json
import os
import subprocess
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
from typing import Annotated, Final, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    DirectoryPath,
    Field,
    FilePath,
    SkipValidation,
)

from cdm_data_loaders.utils.pydantic_utils import NonEmptyStr
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema
from cdm_data_loaders.validation.jsonschema.xsv_config import STANDARD_EXT, HeaderDialect, serialize_header_line


def build_qsv_env(comment_char: str | None) -> dict[str, str]:
    """Build the subprocess environment dictionary for ``qsv`` executions.

    :param comment_char: Optional leading comment character from ``x-comment-char``.
    :type  comment_char: str | None
    :return: Environment mapping with ``QSV_COMMENT_CHAR`` set when configured, or stripped otherwise.
    :rtype: dict[str, str]
    """
    if comment_char is not None:
        return {**os.environ, "QSV_COMMENT_CHAR": comment_char}
    return {k: v for k, v in os.environ.items() if k != "QSV_COMMENT_CHAR"}


VALIDATION_ERRORS: Final[str] = ".validation-errors.tsv"

HEADER_SUFFIX: Final[str] = "-header"
CLEANED_SUFFIX: Final[str] = "-cleaned"
NORM_SUFFIX: Final[str] = "-norm"
VALID_SUFFIX: Final[str] = "-valid"
FIRST_STAGE_SUFFIX: Final[str] = "-first-pass"
NORMALISED_VALIDATED_SUFFIX: Final[str] = "-normalised-validated"
FIRST_STAGE_SCHEMA_FILE_NAME: Final[str] = "first-pass.jsonschema.json"
VALIDATED_SCHEMA_FILE_NAME: Final[str] = "normalised-validated.jsonschema.json"
NO_SURVIVING_ROWS_MESSAGE: Final[str] = (
    "File failed cleaning/validation with no rows surviving; see qsv output directory for details."
)


class ErrorRecord(BaseModel):
    """A single error encountered while cleaning or validating an XSV file.

    :param file: Name of the XSV file being processed when the error occurred.
    :type  file: str
    :param message: Human-readable description of the error.
    :type  message: str
    :param returncode: Return code of the qsv subprocess, if the error originated from one.
    :type  returncode: int | None
    """

    file: str
    message: str
    returncode: int | None = None

    @classmethod
    def from_qsv_result(cls, file_name: str, result: subprocess.CompletedProcess[str]) -> Self:
        """Build an :class:`ErrorRecord` from a failed qsv subprocess result.

        :param file_name: Source file identifier.
        :type  file_name: str
        :param result: Completed qsv subprocess result.
        :type  result: subprocess.CompletedProcess[str]
        :return: Populated error record.
        :rtype: Self
        """
        return cls(file=file_name, message=(result.stderr or "").strip(), returncode=result.returncode)

    @classmethod
    def from_exception(cls, file_name: str, exc: Exception) -> Self:
        """Build an :class:`ErrorRecord` from a raised exception.

        :param file_name: Source file identifier.
        :type  file_name: str
        :param exc: Exception raised during processing.
        :type  exc: Exception
        :return: Populated error record.
        :rtype: Self
        """
        return cls(file=file_name, message=str(exc))


class FileNames(BaseModel):
    """Derived file paths produced during a ``qsv validate`` pass."""

    model_config = ConfigDict(extra="forbid", frozen=True, validate_by_name=True, validate_by_alias=True)

    valid_output: Path
    errors: Path
    valid_lines: Path
    invalid_lines: Path
    schema_path: Path = Field(alias="schema")

    @property
    def schema(self) -> Path:  # type: ignore[override]
        """Return the derived JSON Schema file path for this validation pass.

        :return: Derived JSON Schema path.
        :rtype: Path
        """
        return self.schema_path


class CleanerValidatorArgs(BaseModel):
    """Parameters for running the XSV file clean and validate workflow.

    :param qsv_cmd: Command for executing ``qsv``.
    :type  qsv_cmd: NonEmptyStr
    :param xsv_file_path: Path to the data file to validate.
    :type  xsv_file_path: FilePath
    :param header_bytes: Pre-serialized UTF-8 header bytes for headerless input files.
    :type  header_bytes: bytes
    :param xsv_schema: Schema describing the XSV columns, types, and parsing configuration.
    :type  xsv_schema: ValidatedXsvSchema
    :param tmp_dir_path: Temporary working directory.
    :type  tmp_dir_path: DirectoryPath
    :param qsv_output_dir_path: Directory for qsv output from failed executions.
    :type  qsv_output_dir_path: DirectoryPath
    :param validated_file_dir_path: Directory for cleaned and validated files.
    :type  validated_file_dir_path: DirectoryPath
    :param errors: Errors accumulated during processing.
    :type  errors: list[ErrorRecord]
    :param source_id: Identifier recorded for the input file in error records.
    :type  source_id: NonEmptyStr | None
    :param first_pass_schema_path: Optional pre-written first-pass JSON Schema path reused across files.
    :type  first_pass_schema_path: FilePath | None
    :param validated_schema_path: Optional pre-written second-pass JSON Schema path reused across files.
    :type  validated_schema_path: FilePath | None
    :param qsv_env_override: Optional pre-built ``qsv`` environment mapping reused across files.
    :type  qsv_env_override: dict[str, str] | None
    """

    qsv_cmd: NonEmptyStr

    xsv_file_path: FilePath
    header_bytes: Annotated[bytes, Field(min_length=1)]

    xsv_schema: ValidatedXsvSchema

    tmp_dir_path: DirectoryPath
    qsv_output_dir_path: DirectoryPath
    validated_file_dir_path: DirectoryPath

    errors: list[ErrorRecord] = Field(default_factory=list)

    source_id: NonEmptyStr | None = None
    first_pass_schema_path: FilePath | None = None
    validated_schema_path: FilePath | None = None
    qsv_env_override: SkipValidation[dict[str, str] | None] = Field(default=None, exclude=True)

    @property
    def first_pass_schema(self) -> ValidatedXsvSchema:
        """Return the cached permissive first-pass validation schema from ``self.xsv_schema``.

        :return: Permissive string-or-null XSV schema for first-pass structural validation.
        :rtype: ValidatedXsvSchema
        """
        return self.xsv_schema.first_pass_schema

    @cached_property
    def qsv_env(self: Self) -> dict[str, str]:
        """Return the comment-free environment dictionary passed to post-first-pass ``qsv`` subprocesses.

        :return: Environment mapping without ``QSV_COMMENT_CHAR``.
        :rtype: dict[str, str]
        """
        if self.qsv_env_override is not None:
            return {k: v for k, v in self.qsv_env_override.items() if k != "QSV_COMMENT_CHAR"}
        return build_qsv_env(None)

    @cached_property
    def first_pass_qsv_env(self: Self) -> dict[str, str]:
        """Return the environment dictionary passed to first-pass ``qsv validate``.

        :return: Environment mapping with ``QSV_COMMENT_CHAR`` set when ``comment_char`` is configured.
        :rtype: dict[str, str]
        """
        comment_char = self.xsv_schema.xsv_config.comment_char
        if comment_char is not None:
            return {**self.qsv_env, "QSV_COMMENT_CHAR": comment_char}
        return self.qsv_env

    @property
    def xsv_file_base_name(self: Self) -> str:
        """Return the base name of the input XSV file without its final suffix.

        :return: File stem.
        :rtype: str
        """
        return self.xsv_file_path.stem

    @property
    def file_name(self) -> str:
        """Return the identifier of the input XSV file used in error records.

        :return: ``source_id`` if set, else ``xsv_file_path.name``.
        :rtype: str
        """
        return self.source_id or self.xsv_file_path.name

    @property
    def ext(self) -> str:
        """Return the standardized CSV file extension for all XSV intermediate and validated files.

        :return: File extension ``'.csv'``.
        :rtype: str
        """
        return STANDARD_EXT

    @property
    def valid_file_suffix(self) -> str:
        """Return the suffix added to validator output files containing valid lines.

        :return: Valid lines file suffix.
        :rtype: str
        """
        return f"valid{self.ext}"

    @property
    def invalid_file_suffix(self) -> str:
        """Return the suffix added to validator output files containing invalid lines.

        :return: Invalid lines file suffix.
        :rtype: str
        """
        return f"invalid{self.ext}"

    def stage_file_name(self, suffix: str) -> str:
        """Build an intermediate working filename using ``suffix`` and ``self.ext``.

        :param suffix: Stage suffix appended to ``self.xsv_file_base_name``.
        :type  suffix: str
        :return: Intermediate filename inside ``self.tmp_dir_path``.
        :rtype: str
        """
        return f"{self.xsv_file_base_name}{suffix}{self.ext}"

    @property
    def staged_header_file_name(self) -> str:
        """Return the filename of the header-staged input inside ``self.tmp_dir_path``.

        :return: Header-staged filename.
        :rtype: str
        """
        return self.stage_file_name(HEADER_SUFFIX)

    @property
    def cleaned_file_name(self) -> str:
        """Return the filename written by ``qsv input`` inside ``self.tmp_dir_path``.

        :return: Cleaned filename.
        :rtype: str
        """
        return self.stage_file_name(CLEANED_SUFFIX)

    @property
    def norm_file_name(self) -> str:
        """Return the filename written by ``qsv replace`` inside ``self.tmp_dir_path``.

        :return: Null-normalized filename.
        :rtype: str
        """
        return self.stage_file_name(NORM_SUFFIX)

    def validate_output_stem(self, *, first_pass: bool = True) -> str:
        """Build the output file stem for a ``qsv validate`` pass.

        :param first_pass: Whether this is the first validation pass (defaults to ``True``).
        :type  first_pass: bool
        :return: Output file stem without extension.
        :rtype: str
        """
        pass_suffix = FIRST_STAGE_SUFFIX if first_pass else NORMALISED_VALIDATED_SUFFIX
        return f"{self.xsv_file_base_name}{pass_suffix}"

    def valid_output_path(self, *, first_pass: bool = True) -> Path:
        """Return the target ``--valid-output`` path for a ``qsv validate`` pass.

        :param first_pass: Whether this is the first validation pass (defaults to ``True``).
        :type  first_pass: bool
        :return: Path to the validated output file inside ``self.tmp_dir_path``.
        :rtype: Path
        """
        return self.tmp_dir_path / f"{self.validate_output_stem(first_pass=first_pass)}{VALID_SUFFIX}{self.ext}"

    def prewritten_schema_path(self, *, first_pass: bool = True) -> Path | None:
        """Return the pre-written schema path for the requested validation pass when configured.

        :param first_pass: Whether this is the first validation pass (defaults to ``True``).
        :type  first_pass: bool
        :return: Pre-written schema path if supplied, else ``None``.
        :rtype: Path | None
        """
        return self.first_pass_schema_path if first_pass else self.validated_schema_path

    def schema_file_path(self, *, first_pass: bool = True) -> Path:
        """Return the serialized JSON Schema path for a ``qsv validate`` pass.

        :param first_pass: Whether this is the first validation pass (defaults to ``True``).
        :type  first_pass: bool
        :return: Pre-written schema path when configured, else a per-pass path inside ``self.tmp_dir_path``.
        :rtype: Path
        """
        prewritten = self.prewritten_schema_path(first_pass=first_pass)
        if prewritten is not None:
            return prewritten
        return self.tmp_dir_path / f"{self.validate_output_stem(first_pass=first_pass)}.jsonschema.json"

    def generate_qsv_validate_file_names(
        self,
        input_file_name: str,
        *,
        first_pass: bool = True,
    ) -> FileNames:
        """Compute the file paths written during a ``qsv validate`` pass for ``input_file_name``.

        :param input_file_name: Input file name in ``self.tmp_dir_path``.
        :type  input_file_name: str
        :param first_pass: Whether this is the first validation pass (defaults to ``True``).
        :type  first_pass: bool
        :return: Model containing derived output, error, valid/invalid split, and schema paths.
        :rtype: FileNames
        """
        return FileNames(
            valid_output=self.valid_output_path(first_pass=first_pass),
            errors=self.tmp_dir_path / f"{input_file_name}{VALIDATION_ERRORS}",
            valid_lines=self.tmp_dir_path / f"{input_file_name}.{self.valid_file_suffix}",
            invalid_lines=self.tmp_dir_path / f"{input_file_name}.{self.invalid_file_suffix}",
            schema=self.schema_file_path(first_pass=first_pass),
        )

    def record_exception(self, exc: Exception) -> None:
        """Append an :class:`ErrorRecord` built from ``exc`` for ``self.file_name``.

        :param exc: Exception raised while processing the file.
        :type  exc: Exception
        """
        self.errors.append(ErrorRecord.from_exception(self.file_name, exc))

    def record_qsv_error(self, result: subprocess.CompletedProcess[str]) -> None:
        """Append an :class:`ErrorRecord` built from a failed ``qsv`` subprocess result.

        :param result: Completed ``qsv`` subprocess result.
        :type  result: subprocess.CompletedProcess[str]
        """
        self.errors.append(ErrorRecord.from_qsv_result(self.file_name, result))


@dataclass(frozen=True, slots=True)
class XsvBatchDirs:
    """Directory layout for batch or per-file ``qsv`` cleaning and validation."""

    tmp_dir: Path
    qsv_output_dir: Path
    validated_dir: Path
    qsv_cache_dir: Path | None = None

    @classmethod
    def under_work_dir(cls, work_dir: Path) -> Self:
        """Construct standard ``tmp``, ``qsv_output``, ``validated``, and cache directories under ``work_dir``.

        :param work_dir: Parent working directory.
        :type work_dir: Path
        :return: Populated :class:`XsvBatchDirs` instance.
        :rtype: Self
        """
        tmp_dir = work_dir / "tmp"
        return cls(
            tmp_dir=tmp_dir,
            qsv_output_dir=work_dir / "qsv_output",
            validated_dir=work_dir / "validated",
            qsv_cache_dir=tmp_dir / "qsv_cache",
        )


class XsvBatchResources(BaseModel):
    """Materialized scratch resources, schemas, headers, and environment shared across XSV files."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    qsv_cmd: str
    validated_schema: ValidatedXsvSchema
    header_bytes: bytes
    first_pass_schema_path: Path
    validated_schema_path: Path
    qsv_env: dict[str, str]
    tmp_dir: Path
    qsv_output_dir: Path
    validated_dir: Path

    @classmethod
    def from_dirs(
        cls,
        qsv_cmd: str,
        validated_schema: ValidatedXsvSchema,
        dirs: XsvBatchDirs,
    ) -> Self:
        """Create batch directories and materialize shared schema files, header bytes, and ``qsv_env``.

        :param qsv_cmd: Resolved ``qsv`` executable path.
        :type qsv_cmd: str
        :param validated_schema: Validated XSV JSON Schema for the run.
        :type validated_schema: ValidatedXsvSchema
        :param dirs: Target directory layout for scratch, diagnostic, and validated outputs.
        :type dirs: XsvBatchDirs
        :return: Populated :class:`XsvBatchResources` instance.
        :rtype: Self
        """
        cache_dir = dirs.qsv_cache_dir or (dirs.tmp_dir / "qsv_cache")
        for directory in (dirs.tmp_dir, dirs.qsv_output_dir, dirs.validated_dir, cache_dir):
            directory.mkdir(exist_ok=True, parents=True)

        first_pass_schema_path = dirs.tmp_dir / FIRST_STAGE_SCHEMA_FILE_NAME
        first_pass_schema_path.write_text(
            json.dumps(validated_schema.first_pass_schema.qsv_schema),
            encoding="utf-8",
        )
        validated_schema_path = dirs.tmp_dir / VALIDATED_SCHEMA_FILE_NAME
        validated_schema_path.write_text(
            json.dumps(validated_schema.qsv_schema),
            encoding="utf-8",
        )
        qsv_env = build_qsv_env(None)
        qsv_env.setdefault("QSV_CACHE_DIR", str(cache_dir))
        header_bytes = serialize_header_line(
            validated_schema.headers,
            HeaderDialect.from_xsv_config(validated_schema.xsv_config),
        )
        return cls(
            qsv_cmd=qsv_cmd,
            validated_schema=validated_schema,
            header_bytes=header_bytes,
            first_pass_schema_path=first_pass_schema_path,
            validated_schema_path=validated_schema_path,
            qsv_env=qsv_env,
            tmp_dir=dirs.tmp_dir,
            qsv_output_dir=dirs.qsv_output_dir,
            validated_dir=dirs.validated_dir,
        )

    def build_cleaner_args(
        self,
        xsv_file_path: Path,
        file_dirs: XsvBatchDirs,
        *,
        source_id: str | None = None,
    ) -> CleanerValidatorArgs:
        """Build per-file :class:`CleanerValidatorArgs` sharing this batch's schemas and ``qsv_env``.

        :param xsv_file_path: Local path to the uncompressed XSV input file.
        :type xsv_file_path: Path
        :param file_dirs: Per-file ``tmp``, ``qsv_output``, and ``validated`` directories.
        :type file_dirs: XsvBatchDirs
        :param source_id: Optional identifier recorded for the input file in error records.
        :type source_id: str | None
        :return: Configured :class:`CleanerValidatorArgs` instance.
        :rtype: CleanerValidatorArgs
        """
        return CleanerValidatorArgs(
            source_id=source_id,
            qsv_cmd=self.qsv_cmd,
            xsv_file_path=xsv_file_path,
            header_bytes=self.header_bytes,
            xsv_schema=self.validated_schema,
            tmp_dir_path=file_dirs.tmp_dir,
            qsv_output_dir_path=file_dirs.qsv_output_dir,
            validated_file_dir_path=file_dirs.validated_dir,
            first_pass_schema_path=self.first_pass_schema_path,
            validated_schema_path=self.validated_schema_path,
            qsv_env_override=self.qsv_env,
        )
