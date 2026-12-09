"""CLI wrapper for running ``clean_validate_file`` over local or remote XSV files."""

import json
from collections.abc import Sequence
from logging import Logger, getLogger
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from typing import Annotated, Final, Self

from dlt.sources.filesystem import filesystem
from frozendict import frozendict
from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, model_validator
from pydantic_settings import CliImplicitFlag, SettingsConfigDict

from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.fields import FILE_GLOB, INPUT_DIR, OUTPUT_DIR, SCHEMA_FILE, FileGlob
from cdm_data_loaders.core.file_items import source_id
from cdm_data_loaders.core.path_fields import LocalFilePath, LocalOutputDir
from cdm_data_loaders.core.settings import InputLocalOutputSettings, default_settings_with_shortcuts
from cdm_data_loaders.core.xsv_staging import XsvWorkPaths, stage_and_validate_xsv_item
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema
from cdm_data_loaders.validation.jsonschema.xsv.models import ErrorRecord, XsvBatchDirs
from cdm_data_loaders.validation.jsonschema.xsv.qsv import qsv_check

logger: Logger = getLogger(__name__)

PIPELINE_NAME: Final[str] = "xsv_clean_validate"
KEEP_INTERMEDIATE_FILES: Final[str] = "keep_intermediate_files"
VALIDATED_SUBDIR: Final[str] = "validated"
QSV_OUTPUT_SUBDIR: Final[str] = "qsv_output"
TMP_SUBDIR: Final[str] = "tmp"
ERRORS_REPORT_FILE_NAME: Final[str] = "errors.json"
JSON_INDENT: Final[int] = 2

CLI_SHORTCUTS: Final[frozendict[str, str]] = frozendict(
    {
        INPUT_DIR: "i",
        FILE_GLOB: "g",
        OUTPUT_DIR: "o",
        SCHEMA_FILE: "s",
        KEEP_INTERMEDIATE_FILES: "k",
    }
)


class XsvCleanValidateSettings(InputLocalOutputSettings):
    """Settings for cleaning and validating XSV files with qsv."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(
        cli_prog_name=PIPELINE_NAME,
        cli_shortcuts=CLI_SHORTCUTS,
    )

    _validated_schema: ValidatedXsvSchema = PrivateAttr()

    file_glob: FileGlob
    output_dir: Annotated[
        LocalOutputDir,
        Field(
            description=(
                "Local directory for validated XSV files, qsv failure diagnostics, "
                "error reports, and optional intermediate files."
            ),
        ),
    ]
    schema_file: Annotated[
        LocalFilePath,
        Field(
            description=(
                "Path to the XSV JSON Schema file describing columns, types, and x-xsv-config parser settings."
            ),
        ),
    ]
    keep_intermediate_files: CliImplicitFlag[bool] = Field(
        default=False,
        description="Retain per-file intermediate staging and qsv pass files under output_dir/tmp.",
    )

    @model_validator(mode="after")
    def _load_validated_schema(self) -> Self:
        """Load and validate ``schema_file`` as a :class:`ValidatedXsvSchema`.

        :return: Validated settings instance.
        :rtype: Self
        """
        try:
            self._validated_schema = ValidatedXsvSchema.from_file(self.schema_file)
        except Exception as exc:
            err_msg = f"Could not load JSON Schema for XSV data: {exc!s}"
            raise ValueError(err_msg) from exc
        return self

    @property
    def validated_schema(self) -> ValidatedXsvSchema:
        """Return the parsed and validated XSV JSON Schema.

        :return: Validated XSV JSON Schema instance.
        :rtype: ValidatedXsvSchema
        """
        return self._validated_schema


class FileCleanValidateResult(BaseModel):
    """Outcome of running ``clean_validate_file`` on one matched input file."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    source_file: str
    validated_file: Path | None = None
    qsv_output_dir: Path | None = None
    tmp_dir: Path | None = None
    errors: list[ErrorRecord] = Field(default_factory=list)


class CleanValidateReport(BaseModel):
    """Aggregate report returned by :func:`clean_validate_files`."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    matched_files: int
    results: list[FileCleanValidateResult] = Field(default_factory=list)
    errors: list[ErrorRecord] = Field(default_factory=list)
    errors_report_path: Path | None = None


def write_errors_report(output_dir: Path, errors: Sequence[ErrorRecord]) -> Path:
    """Write accumulated :class:`ErrorRecord` items to ``output_dir/errors.json``.

    :param output_dir: Output root directory.
    :type output_dir: Path
    :param errors: Error records collected during execution.
    :type errors: Sequence[ErrorRecord]
    :return: Path to the written JSON report file.
    :rtype: Path
    """
    report_path = output_dir / ERRORS_REPORT_FILE_NAME
    payload = [err.model_dump() for err in errors]
    report_path.write_text(f"{json.dumps(payload, indent=JSON_INDENT)}\n", encoding="utf-8")
    logger.info("Errors report written to %s", report_path)
    return report_path


def clean_validate_files(settings: XsvCleanValidateSettings) -> CleanValidateReport:
    """Clean and validate all matching files in ``settings.input_dir``.

    :param settings: Validated CLI settings.
    :type settings: XsvCleanValidateSettings
    :return: Aggregate execution report across all matched files.
    :rtype: CleanValidateReport
    """
    validated_root = settings.output_dir / VALIDATED_SUBDIR
    qsv_output_root = settings.output_dir / QSV_OUTPUT_SUBDIR
    validated_root.mkdir(parents=True, exist_ok=True)
    qsv_output_root.mkdir(parents=True, exist_ok=True)

    qsv_cmd = qsv_check()
    matched_items = sorted(
        filesystem(bucket_url=str(settings.input_dir), file_glob=settings.file_glob),
        key=source_id,
    )
    if not matched_items:
        msg = f"No files in {settings.input_dir} matched glob {settings.file_glob!r}"
        logger.error("No files in %s matched glob %r", settings.input_dir, settings.file_glob)
        err = ErrorRecord(file=settings.file_glob, message=msg)
        report_path = write_errors_report(settings.output_dir, [err])
        return CleanValidateReport(matched_files=0, results=[], errors=[err], errors_report_path=report_path)

    results: list[FileCleanValidateResult] = []
    all_errors: list[ErrorRecord] = []

    with TemporaryDirectory(prefix="xsv_clean_validate_") as scratch_dir_str:
        scratch_dir = Path(scratch_dir_str)
        tmp_root = settings.output_dir / TMP_SUBDIR if settings.keep_intermediate_files else scratch_dir / TMP_SUBDIR
        work_paths = XsvWorkPaths.from_batch_dirs(
            qsv_cmd=qsv_cmd,
            validated_schema=settings.validated_schema,
            dirs=XsvBatchDirs(
                tmp_dir=tmp_root,
                qsv_output_dir=qsv_output_root,
                validated_dir=validated_root,
                qsv_cache_dir=scratch_dir / "qsv_cache",
            ),
            download_dir=scratch_dir / "download",
        )

        for file_item in matched_items:
            rel_id = source_id(file_item)
            rel_parent = PurePosixPath(rel_id).parent
            prefix = "_".join(rel_parent.parts) if rel_parent.parts else None
            outcome = stage_and_validate_xsv_item(
                file_item,
                work_paths,
                prefix=prefix,
                keep_intermediate_files=settings.keep_intermediate_files,
            )
            for err in outcome.errors:
                logger.error("Validation error for %s: %s", err.file, err.message)
            results.append(
                FileCleanValidateResult(
                    source_file=rel_id,
                    validated_file=outcome.validated_file_path,
                    qsv_output_dir=outcome.qsv_output_dir,
                    tmp_dir=outcome.tmp_dir,
                    errors=outcome.errors,
                )
            )
            all_errors.extend(outcome.errors)

    report_path = write_errors_report(settings.output_dir, all_errors) if all_errors else None
    return CleanValidateReport(
        matched_files=len(matched_items),
        results=results,
        errors=all_errors,
        errors_report_path=report_path,
    )


def run_xsv_clean_validate(settings: XsvCleanValidateSettings) -> CleanValidateReport:
    """Execute XSV cleaning and validation and exit non-zero on errors or empty matches.

    :param settings: Validated CLI settings.
    :type settings: XsvCleanValidateSettings
    :return: Aggregate execution report when all matched files pass without error.
    :rtype: CleanValidateReport
    :raises SystemExit: If zero files match ``settings.file_glob`` or any validation error occurs.
    """
    report = clean_validate_files(settings)
    if report.matched_files == 0 or report.errors:
        raise SystemExit(1)
    return report


cli: Final[CliRunner[XsvCleanValidateSettings, CleanValidateReport]] = CliRunner(
    XsvCleanValidateSettings,
    run_xsv_clean_validate,
)


if __name__ == "__main__":
    cli()
