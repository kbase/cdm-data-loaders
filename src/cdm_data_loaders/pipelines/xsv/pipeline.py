"""XSV (CSV/TSV) ingestion pipeline for the KBase CTS.

Cleans and validates each XSV file against ``settings.schema_file`` (single-table mode)
or per-entity schemas in ``settings.entity_schemas`` (multi-table mode, reading
``<input_dir>/<table_name>/<file_glob>``) using ``qsv`` (see ``validation.jsonschema.xsv``),
then loads valid rows cast to the types declared in each schema into the corresponding table.
Files that fail cleaning or validation are routed to ``_rejected``, one row per recorded error.
"""

import gzip
import json
import shutil
from collections.abc import Generator
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp
from typing import Any, Self

import dlt
import pyarrow as pa
from dlt.common.pipeline import LoadInfo
from dlt.common.storages.fsspec_filesystem import FileItemDict
from dlt.common.typing import TDataItems
from dlt.extract.resource import DltResource
from dlt.sources.filesystem import filesystem
from pydantic import BaseModel, ConfigDict

from cdm_data_loaders.core.buffer import DictBuffer, make_rejected_row
from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.fields import REJECTED_TABLE_NAME, LoaderFileFormatEnum
from cdm_data_loaders.core.file_items import local_copy, source_id
from cdm_data_loaders.core.filesystem import build_file_ingest_kwargs, build_per_file_filesystem_resource
from cdm_data_loaders.core.registry import TransformContext
from cdm_data_loaders.core.transforms.introspection import accepts_pyarrow_table
from cdm_data_loaders.core.transforms.routing import route_and_coerce_record, route_and_coerce_table
from cdm_data_loaders.pipelines.runner import (
    DEFAULT_SCHEMA_CONTRACT,
    run_pipeline,
)
from cdm_data_loaders.pipelines.xsv.settings import PIPELINE_NAME, XsvIngestSettings, XsvTableConfig
from cdm_data_loaders.readers.xsv.duckdb_reader import read_validated_rows
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema
from cdm_data_loaders.validation.jsonschema.xsv.models import CleanerValidatorArgs, ErrorRecord, build_qsv_env
from cdm_data_loaders.validation.jsonschema.xsv.qsv import clean_validate_file, qsv_check
from cdm_data_loaders.validation.jsonschema.xsv_config import HeaderDialect, serialize_header_line


class XsvWorkPaths(BaseModel):
    """Scratch resources shared across all files processed in one pipeline run.

    :param qsv_cmd: path to the qsv binary
    :type qsv_cmd: str
    :param header_bytes: serialized UTF-8 header line used when an input file is missing a header row
    :type header_bytes: bytes
    :param first_pass_schema_path: serialized first-pass JSON Schema shared across all files
    :type first_pass_schema_path: Path
    :param validated_schema_path: serialized second-pass JSON Schema shared across all files
    :type validated_schema_path: Path
    :param qsv_env: subprocess environment dictionary shared across all ``qsv`` invocations
    :type qsv_env: dict[str, str]
    :param tmp_dir: scratch directory for intermediate cleaning/validation files
    :type tmp_dir: Path
    :param qsv_output_dir: directory qsv writes failure diagnostics to
    :type qsv_output_dir: Path
    :param validated_dir: directory the final cleaned, validated file is written to
    :type validated_dir: Path
    :param download_dir: directory non-local input files are downloaded to before validation (qsv needs local files)
    :type download_dir: Path
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    qsv_cmd: str
    header_bytes: bytes
    first_pass_schema_path: Path
    validated_schema_path: Path
    qsv_env: dict[str, str]
    tmp_dir: Path
    qsv_output_dir: Path
    validated_dir: Path
    download_dir: Path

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
        tmp_dir = work_dir / "tmp"
        qsv_output_dir = work_dir / "qsv_output"
        validated_dir = work_dir / "validated"
        download_dir = work_dir / "download"
        qsv_cache_dir = tmp_dir / "qsv_cache"
        for directory in (tmp_dir, qsv_output_dir, validated_dir, download_dir, qsv_cache_dir):
            directory.mkdir(exist_ok=True, parents=True)

        first_pass_schema_path = tmp_dir / "first-pass.jsonschema.json"
        first_pass_schema_path.write_text(
            json.dumps(validated_schema.first_pass_schema.qsv_schema),
            encoding="utf-8",
        )
        validated_schema_path = tmp_dir / "normalised-validated.jsonschema.json"
        validated_schema_path.write_text(
            json.dumps(validated_schema.qsv_schema),
            encoding="utf-8",
        )
        qsv_env = build_qsv_env(None)
        qsv_env.setdefault("QSV_CACHE_DIR", str(qsv_cache_dir))
        return cls(
            qsv_cmd=qsv_cmd,
            header_bytes=serialize_header_line(
                validated_schema.headers,
                HeaderDialect.from_xsv_config(validated_schema.xsv_config),
            ),
            first_pass_schema_path=first_pass_schema_path,
            validated_schema_path=validated_schema_path,
            qsv_env=qsv_env,
            tmp_dir=tmp_dir,
            qsv_output_dir=qsv_output_dir,
            validated_dir=validated_dir,
            download_dir=download_dir,
        )


def _process_xsv_file(
    file_item: FileItemDict,
    settings: XsvIngestSettings,
    work_paths: XsvWorkPaths,
    table_config: XsvTableConfig | None = None,
) -> Generator[TDataItems, Any, Any]:
    """Clean, validate, and load one XSV file. Yield rows for ``table_name`` and its rejected table.

    qsv works on local files, so a file that is not on the local filesystem (e.g. on S3) is first
    downloaded to ``work_paths.download_dir`` and deleted once it has been processed. Local files are
    used in place. Rejected rows record the file's path relative to the input location.

    :param file_item: raw XSV file as a FileItemDict
    :type  file_item: FileItemDict
    :param settings: pipeline configuration
    :type  settings: XsvIngestSettings
    :param work_paths: scratch resources shared across files for the table
    :type  work_paths: XsvWorkPaths
    :param table_config: resolved XSV table configuration (defaults to ``settings.single_table_config``)
    :type  table_config: XsvTableConfig | None
    :yield: rows routed to table_name and/or ``_rejected``
    :rtype: Generator[TDataItems, Any, Any]
    """
    resolved_config = table_config if table_config is not None else settings.single_table_config
    with (
        TemporaryDirectory(dir=work_paths.download_dir) as file_download_dir,
        local_copy(file_item, Path(file_download_dir)) as file_path,
    ):
        yield from _process_local_xsv_file(
            file_path,
            source_id(file_item),
            settings,
            work_paths,
            resolved_config,
        )


def _yield_validated_xsv_rows(
    validated_file_path: Path,
    args: CleanerValidatorArgs,
    settings: XsvIngestSettings,
    buffer: DictBuffer,
    table_config: XsvTableConfig,
) -> Generator[TDataItems, Any, Any]:
    """Read, route, and yield validated XSV rows or PyArrow table batches.

    :param validated_file_path: path to the cleaned and validated XSV file
    :type validated_file_path: Path
    :param args: cleaner/validator arguments carrying ``xsv_schema`` and ``source_id``
    :type args: CleanerValidatorArgs
    :param settings: pipeline configuration
    :type settings: XsvIngestSettings
    :param buffer: per-file row buffer for ``dict`` pages and ``_rejected`` rows
    :type buffer: DictBuffer
    :param table_config: resolved XSV table configuration for the file
    :type table_config: XsvTableConfig
    :yield: data items marked with destination table names
    :rtype: Generator[TDataItems, Any, Any]
    """
    table_name = table_config.table_name
    transform = settings.get_table_transform(table_name)
    read_as_pyarrow = settings.use_pyarrow if transform is None else accepts_pyarrow_table(transform)
    items = read_validated_rows(
        validated_file_path,
        args.xsv_schema.headers,
        table_config.pyarrow_schema,
        chunk_size=settings.buffer_size,
        use_pyarrow=read_as_pyarrow,
    )
    ctx = TransformContext.for_source(table_name, args.source_id)
    if read_as_pyarrow and transform is None:
        for table in items:
            yield dlt.mark.with_table_name(table, table_name)
    elif read_as_pyarrow:
        for table in items:
            routed_tables = route_and_coerce_table(
                table,  # type: ignore[arg-type]
                ctx,
                transform=transform,
                schema_map=settings.schema_map,
                use_pyarrow=settings.use_pyarrow,
            )
            for out_table, out_data in routed_tables.items():
                if isinstance(out_data, pa.Table):
                    yield dlt.mark.with_table_name(out_data, out_table)
                else:
                    yield from buffer.add_items({out_table: out_data})
    else:
        for row in items:
            yield from buffer.add_items(
                route_and_coerce_record(
                    row,  # type: ignore[arg-type]
                    ctx,
                    transform=transform,
                    schema_map=settings.schema_map,
                )
            )


def _process_local_xsv_file(
    file_path: Path,
    file_source_id: str,
    settings: XsvIngestSettings,
    work_paths: XsvWorkPaths,
    table_config: XsvTableConfig,
) -> Generator[TDataItems, Any, Any]:
    """Clean, validate, and load one local XSV file. Yield rows for ``table_name`` and its rejected table.

    :param file_path: local path to the XSV file
    :type  file_path: Path
    :param file_source_id: identifier recorded for the file in rejected rows
    :type  file_source_id: str
    :param settings: pipeline configuration
    :type  settings: XsvIngestSettings
    :param work_paths: scratch resources shared across files for the table
    :type  work_paths: XsvWorkPaths
    :param table_config: resolved XSV table configuration for the file
    :type  table_config: XsvTableConfig
    :yield: rows routed to table_name and/or ``_rejected``
    :rtype: Generator[TDataItems, Any, Any]
    """
    table_name = table_config.table_name
    buffer = DictBuffer.from_settings(settings)
    dir_prefix = f"{table_name}_{file_path.stem}_"
    file_validated_dir = Path(mkdtemp(prefix=dir_prefix, dir=work_paths.validated_dir))
    file_qsv_output_dir = Path(mkdtemp(prefix=dir_prefix, dir=work_paths.qsv_output_dir))
    with TemporaryDirectory(prefix=dir_prefix, dir=work_paths.tmp_dir) as file_tmp_dir:
        tmp_dir_path = Path(file_tmp_dir)
        local_xsv_path = file_path
        if file_path.suffix.lower() == ".gz":
            decompressed_path = tmp_dir_path / (file_path.stem or "decompressed.xsv")
            try:
                with gzip.open(file_path, "rb") as gz_in, decompressed_path.open("wb") as raw_out:
                    shutil.copyfileobj(gz_in, raw_out)
            except (OSError, EOFError) as exc:
                yield from buffer.add_item(
                    REJECTED_TABLE_NAME,
                    make_rejected_row(table_name, str(exc), source_file=file_source_id),
                )
                yield from buffer.flush()
                return
            local_xsv_path = decompressed_path

        args = CleanerValidatorArgs(
            source_id=file_source_id,
            qsv_cmd=work_paths.qsv_cmd,
            xsv_file_path=local_xsv_path,
            header_bytes=work_paths.header_bytes,
            xsv_schema=table_config.validated_schema,
            tmp_dir_path=tmp_dir_path,
            qsv_output_dir_path=file_qsv_output_dir,
            validated_file_dir_path=file_validated_dir,
            first_pass_schema_path=work_paths.first_pass_schema_path,
            validated_schema_path=work_paths.validated_schema_path,
            qsv_env_override=work_paths.qsv_env,
        )

        validated_file_name = clean_validate_file(args)

    if validated_file_name:
        yield from _yield_validated_xsv_rows(
            file_validated_dir / validated_file_name,
            args,
            settings,
            buffer,
            table_config,
        )
    elif not args.errors:
        args.errors.append(
            ErrorRecord(
                file=args.file_name,
                message="File failed cleaning/validation with no rows surviving; see qsv output directory for details.",
            )
        )

    for error in args.errors:
        yield from buffer.add_item(
            REJECTED_TABLE_NAME,
            make_rejected_row(table_name, error.message, source_file=error.file),
        )

    yield from buffer.flush()


def build_xsv_entity_resource(
    table_config: XsvTableConfig,
    settings: XsvIngestSettings,
    work_paths: XsvWorkPaths,
) -> DltResource:
    """Build the dlt resource reading, cleaning, validating, and routing one table's XSV files.

    :param table_config: resolved XSV table configuration
    :type  table_config: XsvTableConfig
    :param settings: pipeline configuration
    :type  settings: XsvIngestSettings
    :param work_paths: scratch directories and materialized schema/header artifacts for ``table_config``
    :type  work_paths: XsvWorkPaths
    :return: configured ``DltResource`` for the table
    :rtype: DltResource
    """
    table_name = table_config.table_name
    file_glob = f"{table_name}/{settings.file_glob}" if settings.is_multi_table else settings.file_glob
    resource_name = f"{table_name}_xsv_reader" if settings.is_multi_table else "xsv_reader"
    return build_per_file_filesystem_resource(
        settings,
        _process_xsv_file,
        work_paths,
        table_config,
        name=resource_name,
        file_glob=file_glob,
        table_name=table_name,
        schema_contract=DEFAULT_SCHEMA_CONTRACT,
    )


def run_xsv_pipeline(settings: XsvIngestSettings) -> LoadInfo | None:
    """Run the XSV ingestion pipeline on matching files in settings.input_dir.

    :param settings: pipeline configuration
    :type  settings: XsvIngestSettings
    :return: load information for the pipeline
    :rtype: LoadInfo | None
    """
    if settings.loader_file_format == LoaderFileFormatEnum.FILE_LISTING:
        fs_resources: DltResource | list[DltResource] = (
            [
                filesystem(
                    bucket_url=str(settings.input_dir),
                    file_glob=f"{table_name}/{settings.file_glob}",
                )
                for table_name in sorted(settings.table_configs)
            ]
            if settings.is_multi_table
            else filesystem(bucket_url=str(settings.input_dir), file_glob=settings.file_glob)
        )
        return run_pipeline(
            settings=settings,
            resource=fs_resources,
            **build_file_ingest_kwargs(settings, PIPELINE_NAME),
        )

    qsv_cmd = qsv_check()

    with TemporaryDirectory(prefix="xsv_work_") as work_dir:
        resources: list[DltResource] = []
        for table_name in sorted(settings.table_configs):
            table_config = settings.table_configs[table_name]
            table_work_dir = Path(work_dir) / table_name if settings.is_multi_table else Path(work_dir)
            work_paths = XsvWorkPaths.create(
                qsv_cmd=qsv_cmd,
                validated_schema=table_config.validated_schema,
                work_dir=table_work_dir,
            )
            resources.append(build_xsv_entity_resource(table_config, settings, work_paths))

        return run_pipeline(
            settings=settings,
            resource=resources if settings.is_multi_table else resources[0],
            **build_file_ingest_kwargs(settings, PIPELINE_NAME),
        )


cli = CliRunner(XsvIngestSettings, run_xsv_pipeline)


if __name__ == "__main__":
    cli()
