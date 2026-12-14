"""Wrapper pipeline for ingesting an entire GTDB release directory."""

import re
import shutil
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from typing import Annotated, Any, Final

from dlt.common.pipeline import LoadInfo
from frozendict import frozendict
from fsspec import AbstractFileSystem
from fsspec.core import split_protocol, url_to_fs
from pydantic import Field, computed_field
from pydantic_settings import SettingsConfigDict

from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.fields import INPUT_DIR
from cdm_data_loaders.core.settings import default_settings_with_shortcuts
from cdm_data_loaders.datasets.gtdb.gtdb_ncbi_xls import RELEASE_SEGMENT_RE, process_directory
from cdm_data_loaders.parsers.excel import extract_file_name
from cdm_data_loaders.pipelines.presets.gtdb import GTDB_CLI_SHORTCUTS, GtdbSettings
from cdm_data_loaders.pipelines.xsv.pipeline import run_xsv_pipeline
from cdm_data_loaders.schemas.gtdb.schema import (
    GTDB_METADATA_TABLE,
    GTDB_TAXONOMY_TABLE,
    GTDB_VS_NCBI_TABLE,
    NCBI_VS_GTDB_TABLE,
)
from cdm_data_loaders.utils.urls import format_protocol_url, is_local_url

GTDB_RELEASE_PIPELINE_NAME: Final[str] = "gtdb_release"
AUXILLARY_FILES_DIR: Final[str] = "auxillary_files"
DERIVED_DIR_NAME: Final[str] = "derived"
RELEASE: Final[str] = "release"
MIN_DERIVED_REL_PARTS: Final[int] = 3

METADATA_FILE_PATTERN: Final[re.Pattern[str]] = re.compile(r"^.+_metadata(?:_r\d+)?\.tsv(?:\.gz)?$")
TAXONOMY_FILE_PATTERN: Final[re.Pattern[str]] = re.compile(r"^.+_taxonomy(?:_r\d+)?\.tsv(?:\.gz)?$")
COMPARISON_TABLES: Final[tuple[str, str]] = (GTDB_VS_NCBI_TABLE, NCBI_VS_GTDB_TABLE)

GTDB_RELEASE_CLI_SHORTCUTS: Final[frozendict[str, str]] = frozendict({**GTDB_CLI_SHORTCUTS, RELEASE: "r"})


class GtdbReleaseSettings(GtdbSettings):
    """Settings for the GTDB release wrapper pipeline (Excel extraction and 4-table XSV ingest)."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(
        cli_prog_name=GTDB_RELEASE_PIPELINE_NAME,
        cli_shortcuts=GTDB_RELEASE_CLI_SHORTCUTS,
    )

    release: Annotated[
        str | None,
        Field(
            default=None,
            pattern=RELEASE_SEGMENT_RE.pattern,
            description=(
                r"Optional GTDB release version string matching ^\d+\.\d+$ (e.g. 232.0); "
                "extracted from input_dir path when omitted."
            ),
        ),
    ]

    @computed_field
    @property
    def derived_dir(self) -> Path:
        """Return the output subdirectory where derived comparison CSVs are written.

        :return Path: ``<output_dir>/derived`` directory path
        """
        return self.output_dir / DERIVED_DIR_NAME


@dataclass(frozen=True, slots=True)
class GtdbReleaseInputs:
    """Discovered GTDB release metadata files, taxonomy files, and auxillary workbook directory."""

    metadata_files: tuple[str, ...]
    taxonomy_files: tuple[str, ...]
    auxillary_dir_url: str


def discover_release_inputs(
    input_dir: str | Path,
    *,
    storage_options: dict[str, Any] | None = None,
) -> GtdbReleaseInputs:
    """Discover metadata TSVs, taxonomy TSVs, and ``auxillary_files`` in a GTDB release directory.

    :param str | Path input_dir: local directory or ``fsspec`` URL for a GTDB release directory (e.g. ``.../232.0``)
    :param dict[str, Any] | None storage_options: optional keyword arguments forwarded to
        ``fsspec.core.url_to_fs`` for remote URLs
    :raises FileNotFoundError: if no metadata or taxonomy TSV files are found in ``input_dir``
    :return GtdbReleaseInputs: discovered file paths and ``auxillary_files`` directory path or URL
    """
    input_str = str(input_dir)
    in_protocol, _ = split_protocol(input_str)
    in_opts = {} if is_local_url(input_str) else (storage_options or {})
    in_fs, in_base = url_to_fs(input_str, **in_opts)
    base_clean = in_base.rstrip("/")

    metadata_files: list[str] = []
    taxonomy_files: list[str] = []
    for fs_path in sorted(path for path in in_fs.glob(f"{base_clean}/*") if in_fs.isfile(path)):
        file_name = extract_file_name(fs_path)
        if METADATA_FILE_PATTERN.match(file_name):
            metadata_files.append(fs_path)
        elif TAXONOMY_FILE_PATTERN.match(file_name):
            taxonomy_files.append(fs_path)

    missing_categories = [
        label for label, found in (("metadata", metadata_files), ("taxonomy", taxonomy_files)) if not found
    ]
    if missing_categories:
        msg = f"Missing GTDB {' and '.join(missing_categories)} TSV file(s) in {input_str!r}"
        raise FileNotFoundError(msg)

    auxillary_dir_url = format_protocol_url(
        in_protocol,
        f"{base_clean}/{AUXILLARY_FILES_DIR}",
        strip_file_protocol=True,
    )
    return GtdbReleaseInputs(
        metadata_files=tuple(metadata_files),
        taxonomy_files=tuple(taxonomy_files),
        auxillary_dir_url=auxillary_dir_url,
    )


def _link_or_copy_file(src: Path, dst: Path) -> None:
    """Symlink ``dst`` to ``src``, falling back to ``shutil.copy2`` when symlinks are unsupported."""
    try:
        dst.symlink_to(src)
    except OSError:
        shutil.copy2(src, dst)


def _link_or_copy_dir(src: Path, dst: Path) -> None:
    """Symlink directory ``dst`` to ``src``, falling back to ``shutil.copytree`` when symlinks are unsupported."""
    try:
        dst.symlink_to(src, target_is_directory=True)
    except OSError:
        shutil.copytree(src, dst)


def _stage_table_files(
    fs: AbstractFileSystem,
    fs_paths: tuple[str, ...],
    target_dir: Path,
    *,
    is_local: bool,
) -> list[Path]:
    """Stage local or remote table files into ``target_dir`` via symlinks or downloads.

    :param AbstractFileSystem fs: ``fsspec`` filesystem backing ``fs_paths``
    :param tuple[str, ...] fs_paths: filesystem paths relative to ``fs``
    :param Path target_dir: local table staging directory
    :param bool is_local: whether ``fs`` is on the local filesystem
    :return list[Path]: staged local file paths
    """
    target_dir.mkdir(parents=True, exist_ok=True)
    staged: list[Path] = []
    for fs_path in fs_paths:
        if is_local:
            src_path = Path(fs_path).resolve()
            dst_path = target_dir / src_path.name
            _link_or_copy_file(src_path, dst_path)
        else:
            dst_path = target_dir / PurePosixPath(fs_path).name
            fs.get_file(fs_path, str(dst_path))
        staged.append(dst_path)
    return staged


def _stage_derived_comparison_dirs(
    written_csvs: Sequence[str],
    derived_dir: Path,
    staging_dir: Path,
) -> None:
    """Stage only the newly extracted comparison workbook directories under ``staging_dir``.

    :param Sequence[str] written_csvs: CSV file paths returned by ``process_directory``
    :param Path derived_dir: root directory containing ``<direction>/<workbook>.xlsx/<rank>.csv``
    :param Path staging_dir: temporary staging root for the ``gtdb`` pipeline
    :raises ValueError: if any written CSV path does not have ``<direction>/<workbook>/<file>`` depth
    :raises FileNotFoundError: if either comparison direction table has no extracted CSVs
    :return None: ``None``
    """
    derived_root = derived_dir.resolve()
    staged_dirs: set[tuple[str, str]] = set()
    for csv_path in written_csvs:
        rel_path = Path(csv_path).resolve().relative_to(derived_root)
        if len(rel_path.parts) < MIN_DERIVED_REL_PARTS:
            msg = (
                f"Unexpected derived CSV path {csv_path!r}; "
                f"expected <direction>/<workbook>/<file>.csv under {derived_root}"
            )
            raise ValueError(msg)
        staged_dirs.add((rel_path.parts[0], rel_path.parts[1]))

    present_directions = {direction for direction, _ in staged_dirs}
    missing_tables = [table for table in COMPARISON_TABLES if table not in present_directions]
    if missing_tables:
        msg = f"Missing derived comparison table(s) {', '.join(missing_tables)} in {derived_root}"
        raise FileNotFoundError(msg)

    for direction, workbook_dir in sorted(staged_dirs):
        target_parent = staging_dir / direction
        target_parent.mkdir(parents=True, exist_ok=True)
        _link_or_copy_dir(derived_root / direction / workbook_dir, target_parent / workbook_dir)


def stage_gtdb_release(
    input_dir: str | Path,
    derived_dir: Path,
    staging_dir: Path,
    *,
    release: str | None = None,
    storage_options: dict[str, Any] | None = None,
) -> list[str]:
    r"""Extract GTDB/NCBI Excel workbooks into ``derived_dir`` and stage all 4 GTDB tables in ``staging_dir``.

    :param str | Path input_dir: local directory or ``fsspec`` URL for the GTDB release directory
    :param Path derived_dir: output directory where extracted CSVs are persisted under ``<direction>/<workbook>/``
    :param Path staging_dir: temporary directory structured for ``GtdbSettings`` (4 table subdirectories)
    :param str | None release: optional explicit GTDB release string (``^\d+\.\d+$``)
    :param dict[str, Any] | None storage_options: optional keyword arguments forwarded to
        ``fsspec.core.url_to_fs`` for remote URLs
    :raises FileNotFoundError: if required metadata/taxonomy files or Excel workbooks are missing
    :return list[str]: list of derived CSV file paths written under ``derived_dir``
    """
    release_inputs = discover_release_inputs(input_dir, storage_options=storage_options)
    derived_dir.mkdir(parents=True, exist_ok=True)

    written_csvs = process_directory(
        release_inputs.auxillary_dir_url,
        derived_dir,
        release=release,
        storage_options=storage_options,
    )
    if not written_csvs:
        msg = f"No GTDB/NCBI Excel workbooks found in {release_inputs.auxillary_dir_url!r}"
        raise FileNotFoundError(msg)

    _stage_derived_comparison_dirs(written_csvs, derived_dir, staging_dir)

    input_str = str(input_dir)
    local_input = is_local_url(input_str)
    in_opts = {} if local_input else (storage_options or {})
    in_fs, _ = url_to_fs(input_str, **in_opts)
    _stage_table_files(in_fs, release_inputs.metadata_files, staging_dir / GTDB_METADATA_TABLE, is_local=local_input)
    _stage_table_files(in_fs, release_inputs.taxonomy_files, staging_dir / GTDB_TAXONOMY_TABLE, is_local=local_input)
    return written_csvs


def build_gtdb_settings(settings: GtdbReleaseSettings, staging_dir: Path) -> GtdbSettings:
    """Construct ``GtdbSettings`` from ``settings`` with ``input_dir`` pointed at ``staging_dir``.

    :param GtdbReleaseSettings settings: validated release wrapper settings
    :param Path staging_dir: staged multi-table input directory for ``run_xsv_pipeline``
    :return GtdbSettings: preset settings instance configured for the 4-table ``gtdb`` pipeline
    """
    gtdb_kwargs = {
        field_name: getattr(settings, field_name) for field_name in GtdbSettings.model_fields if field_name != INPUT_DIR
    }
    gtdb_kwargs[INPUT_DIR] = str(staging_dir)
    return GtdbSettings(**gtdb_kwargs)


def run_gtdb_release_pipeline(
    settings: GtdbReleaseSettings,
    *,
    storage_options: dict[str, Any] | None = None,
) -> LoadInfo | None:
    """Extract comparison workbooks into ``settings.derived_dir``, stage inputs, and run the ``gtdb`` pipeline.

    :param GtdbReleaseSettings settings: validated GTDB release wrapper settings
    :param dict[str, Any] | None storage_options: optional keyword arguments forwarded to
        ``fsspec.core.url_to_fs`` for remote URLs
    :return LoadInfo | None: load information returned by ``run_xsv_pipeline``
    """
    with TemporaryDirectory(prefix="gtdb_release_") as staging_dir_str:
        staging_dir = Path(staging_dir_str)
        stage_gtdb_release(
            settings.input_dir,
            settings.derived_dir,
            staging_dir,
            release=settings.release,
            storage_options=storage_options,
        )
        gtdb_settings = build_gtdb_settings(settings, staging_dir)
        return run_xsv_pipeline(gtdb_settings)


cli: Final[CliRunner[GtdbReleaseSettings, LoadInfo | None]] = CliRunner(
    GtdbReleaseSettings,
    run_gtdb_release_pipeline,
)


if __name__ == "__main__":
    cli()
