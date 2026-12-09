"""Shared XSV staging, decompression, and ``qsv`` clean/validate helpers."""

from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp
from typing import Self

from dlt.common.storages.fsspec_filesystem import FileItemDict

from cdm_data_loaders.core.file_items import local_copy, source_id
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema
from cdm_data_loaders.validation.jsonschema.xsv.models import XsvBatchDirs, XsvBatchResources
from cdm_data_loaders.validation.jsonschema.xsv.qsv import (
    LocalCleanValidateOutcome,
    clean_validate_file,
    clean_validate_local_file,
)


class XsvWorkPaths(XsvBatchResources):
    """Scratch resources shared across all files processed in one XSV batch run.

    :param download_dir: directory non-local input files are downloaded to before validation
    :type download_dir: Path
    """

    download_dir: Path

    @classmethod
    def from_batch_dirs(
        cls,
        qsv_cmd: str,
        validated_schema: ValidatedXsvSchema,
        dirs: XsvBatchDirs,
        download_dir: Path,
    ) -> Self:
        """Create ``dirs`` and ``download_dir`` and materialize shared header, schema files, and ``qsv_env``.

        :param qsv_cmd: Resolved ``qsv`` executable path.
        :type qsv_cmd: str
        :param validated_schema: Validated XSV JSON Schema for the run.
        :type validated_schema: ValidatedXsvSchema
        :param dirs: Batch ``tmp``, ``qsv_output``, ``validated``, and ``qsv_cache`` directory layout.
        :type dirs: XsvBatchDirs
        :param download_dir: Directory for staging remote file downloads.
        :type download_dir: Path
        :return: Populated :class:`XsvWorkPaths` instance.
        :rtype: Self
        """
        download_dir.mkdir(exist_ok=True, parents=True)
        base = XsvBatchResources.from_dirs(qsv_cmd, validated_schema, dirs)
        return cls(
            qsv_cmd=base.qsv_cmd,
            validated_schema=base.validated_schema,
            header_bytes=base.header_bytes,
            first_pass_schema_path=base.first_pass_schema_path,
            validated_schema_path=base.validated_schema_path,
            qsv_env=base.qsv_env,
            tmp_dir=base.tmp_dir,
            qsv_output_dir=base.qsv_output_dir,
            validated_dir=base.validated_dir,
            download_dir=download_dir,
        )

    @classmethod
    def create(
        cls,
        qsv_cmd: str,
        validated_schema: ValidatedXsvSchema,
        work_dir: Path,
    ) -> Self:
        """Create scratch subdirectories and materialize shared header, schema files, and ``qsv_env``.

        :param qsv_cmd: Resolved ``qsv`` executable path.
        :type qsv_cmd: str
        :param validated_schema: Validated XSV JSON Schema for the run.
        :type validated_schema: ValidatedXsvSchema
        :param work_dir: Parent directory under which scratch subdirectories are created.
        :type work_dir: Path
        :return: Populated :class:`XsvWorkPaths` instance.
        :rtype: Self
        """
        return cls.from_batch_dirs(
            qsv_cmd=qsv_cmd,
            validated_schema=validated_schema,
            dirs=XsvBatchDirs.under_work_dir(work_dir),
            download_dir=work_dir / "download",
        )


def _prune_if_empty(directory: Path) -> Path | None:
    """Return ``directory`` when populated, or remove it when empty and return ``None``.

    :param directory: Directory to inspect.
    :type directory: Path
    :return: ``directory`` if non-empty, else ``None``.
    :rtype: Path | None
    """
    if directory.is_dir() and not any(directory.iterdir()):
        directory.rmdir()
        return None
    return directory if directory.is_dir() else None


def stage_and_validate_local_xsv(
    file_path: Path,
    file_source_id: str,
    work_paths: XsvBatchResources,
    *,
    prefix: str | None = None,
    keep_intermediate_files: bool = False,
) -> LocalCleanValidateOutcome:
    """Allocate per-file scratch dirs, decompress if ``.gz``, clean, and validate a local XSV file.

    :param file_path: Local path to the XSV or ``.gz`` XSV file.
    :type file_path: Path
    :param file_source_id: Identifier recorded for the file in error records.
    :type file_source_id: str
    :param work_paths: Shared schemas, header bytes, ``qsv_env``, and batch output directories.
    :type work_paths: XsvBatchResources
    :param prefix: Optional prefix prepended to per-file directory names.
    :type prefix: str | None
    :param keep_intermediate_files: When ``True``, retain per-file intermediate files under ``work_paths.tmp_dir``.
    :type keep_intermediate_files: bool
    :return: Outcome holding validated file path, args, errors, ``qsv_output_dir``, and ``tmp_dir``.
    :rtype: LocalCleanValidateOutcome
    """
    dir_prefix = f"{prefix}_{file_path.stem}_" if prefix else f"{file_path.stem}_"
    file_validated_dir = Path(mkdtemp(prefix=dir_prefix, dir=work_paths.validated_dir))
    file_qsv_output_dir = Path(mkdtemp(prefix=dir_prefix, dir=work_paths.qsv_output_dir))
    with TemporaryDirectory(
        prefix=dir_prefix,
        dir=work_paths.tmp_dir,
        delete=not keep_intermediate_files,
    ) as file_tmp_dir:
        file_dirs = XsvBatchDirs(
            tmp_dir=Path(file_tmp_dir),
            qsv_output_dir=file_qsv_output_dir,
            validated_dir=file_validated_dir,
        )
        outcome = clean_validate_local_file(
            file_path,
            work_paths,
            file_dirs,
            source_id=file_source_id,
            validator_fn=clean_validate_file,
        )

    _prune_if_empty(file_validated_dir)
    kept_qsv_dir = _prune_if_empty(file_qsv_output_dir)
    kept_tmp_dir = Path(file_tmp_dir) if keep_intermediate_files else None
    return LocalCleanValidateOutcome(
        validated_file_path=outcome.validated_file_path,
        args=outcome.args,
        errors=outcome.errors,
        qsv_output_dir=kept_qsv_dir,
        tmp_dir=kept_tmp_dir,
    )


def stage_and_validate_xsv_item(
    file_item: FileItemDict,
    work_paths: XsvWorkPaths,
    *,
    prefix: str | None = None,
    keep_intermediate_files: bool = False,
) -> LocalCleanValidateOutcome:
    """Download ``file_item`` if remote, then clean and validate via :func:`stage_and_validate_local_xsv`.

    :param file_item: Raw XSV file as a ``FileItemDict``.
    :type file_item: FileItemDict
    :param work_paths: Scratch resources shared across files.
    :type work_paths: XsvWorkPaths
    :param prefix: Optional prefix prepended to per-file directory names.
    :type prefix: str | None
    :param keep_intermediate_files: When ``True``, retain per-file intermediate files under ``work_paths.tmp_dir``.
    :type keep_intermediate_files: bool
    :return: Outcome holding validated file path, args, errors, ``qsv_output_dir``, and ``tmp_dir``.
    :rtype: LocalCleanValidateOutcome
    """
    with (
        TemporaryDirectory(dir=work_paths.download_dir) as file_download_dir,
        local_copy(file_item, Path(file_download_dir)) as file_path,
    ):
        return stage_and_validate_local_xsv(
            file_path,
            source_id(file_item),
            work_paths,
            prefix=prefix,
            keep_intermediate_files=keep_intermediate_files,
        )
