r"""Preprocessor and CLI for GTDB <==> NCBI multipage comparison spreadsheets.

Extracts each taxonomic-rank worksheet (``Phylum``, ``Class``, ``Order``,
``Family``, ``Genus``, ``Species``) from GTDB/NCBI comparison Excel workbooks
into tab-separated files compatible with the ``xsv`` ingestion pipeline.

Input workbooks
---------------
- Local paths and ``fsspec`` URLs (such as ``s3://...``) are supported for both
  input and output locations.
- Filenames must match ``gtdb_vs_ncbi_r<major>_<kingdom>.xlsx`` or
  ``ncbi_vs_gtdb_r<major>_<kingdom>.xlsx`` where ``<kingdom>`` is ``archaea``
  or ``bacteria``.
- Unless an explicit ``release`` override is passed to :func:`load_workbook`,
  the release version (matching ``^\d+\.\d+$``, e.g. ``232.0``) is extracted
  from the input path and cross-checked against ``<major>`` in the filename.
- Each worksheet's rank, column count, release number, and exact headers are
  validated before export. Excel cells are read with ``keep_default_na=False``
  so literal strings such as ``"NA"`` are preserved.

Output files
------------
Each worksheet is written to ``<output_dir>/<input_file_name>/<rank>.tsv`` with
normalized column names plus ``rank``, ``release``, and ``kingdom`` columns.
TSV files are written with tab delimiters, a header row, and ``qsv`` default quoting
(``"`` quotes, doubled ``""`` escapes (``doublequote=True``), and minimal quoting),
matching the bundled schemas ``schemas/gtdb/gtdb_vs_ncbi.schema.json`` and
``schemas/gtdb/ncbi_vs_gtdb.schema.json``.

CLI usage
---------
Run via the ``gtdb_ncbi_xls`` console script::

    uv run gtdb_ncbi_xls \
        --input-dir s3://cdm-lake/tenant-general-warehouse/refdata/datasets/gtdb/raw_data/232.0/auxillary_files \
        --output-dir s3://cdm-lake/tenant-general-warehouse/refdata/datasets/gtdb/derived/232.0/auxillary_files
"""

import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from importlib.resources import files
from pathlib import Path, PurePosixPath
from typing import Annotated, Any, Final

import pandas as pd
from frozendict import frozendict
from fsspec.core import split_protocol, url_to_fs
from pydantic import Field
from pydantic_settings import SettingsConfigDict

from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.fields import (
    FILE_GLOB,
    INPUT_DIR,
    OUTPUT_DIR,
    FileGlob,
    file_glob_description,
)
from cdm_data_loaders.core.path_fields import InputDir, OutputDir
from cdm_data_loaders.core.settings import LoggerSettings, default_settings_with_shortcuts
from cdm_data_loaders.utils.urls import format_protocol_url, is_local_url
from cdm_data_loaders.validation.jsonschema.xsv_config import QSV_DEFAULTS, QUOTE_STYLE_TO_CSV, XsvConfig

BACTERIA: Final[str] = "bacteria"
ARCHAEA: Final[str] = "archaea"
GTDB_VS: Final[str] = "gtdb_vs_ncbi"
NCBI_VS: Final[str] = "ncbi_vs_gtdb"
DEFAULT_FILE_GLOB: Final[str] = "*.xlsx"

RANK_PLURALS: Final[frozendict[str, str]] = frozendict(
    {
        "phylum": "phyla",
        "class": "classes",
        "order": "orders",
        "family": "families",
        "genus": "genera",
        "species": "species",
    }
)

FILENAME_PATTERNS: Final[frozendict[str, re.Pattern[str]]] = frozendict(
    {
        GTDB_VS: re.compile(r"^gtdb_vs_ncbi_r(\d+)_(archaea|bacteria)\.xlsx$"),
        NCBI_VS: re.compile(r"^ncbi_vs_gtdb_r(\d+)_(archaea|bacteria)\.xlsx$"),
    }
)

HEADER_PATTERNS: Final[frozendict[str, re.Pattern[str]]] = frozendict(
    {
        GTDB_VS: re.compile(r"^GTDB R(\d+) (\w+)$"),
        NCBI_VS: re.compile(r"^NCBI (\w+)$"),
    }
)

RELEASE_SEGMENT_RE: Final[re.Pattern[str]] = re.compile(r"^\d+\.\d+$")

COLUMN_NAMES: Final[frozendict[str, tuple[str, ...]]] = frozendict(
    {
        GTDB_VS: ("gtdb_taxon", "n_genomes", "n_ncbi_taxa", "ncbi_taxon_list"),
        NCBI_VS: ("ncbi_taxon", "n_genomes", "n_gtdb_taxa", "gtdb_taxon_list"),
    }
)

GTDB_VS_DEFS: Final[dict[str, Any]] = json.loads(
    files("cdm_data_loaders.schemas.gtdb").joinpath("gtdb_vs_defs.schema.json").read_text(encoding="utf-8")
)
XSV_CONFIG: Final[XsvConfig] = XsvConfig.model_validate(
    {**GTDB_VS_DEFS["$defs"]["x-xsv-config"], "x-headers": list(COLUMN_NAMES[GTDB_VS])}
)
XSV_FILE_SETTINGS: Final[frozendict[str, Any]] = frozendict(
    {
        "sep": XSV_CONFIG.delimiter,
        "header": XSV_CONFIG.has_header_line,
        "index": False,
        "quoting": QUOTE_STYLE_TO_CSV[QSV_DEFAULTS["quote_style"]],
        "quotechar": QSV_DEFAULTS["quote"],
        "escapechar": QSV_DEFAULTS["escape"],
        "doublequote": QSV_DEFAULTS["escape"] is None,
    }
)

RELEASE: Final[str] = "release"

CLI_SHORTCUTS: Final[frozendict[str, str]] = frozendict(
    {
        INPUT_DIR: "i",
        OUTPUT_DIR: "o",
        FILE_GLOB: "g",
        RELEASE: "r",
    }
)


@dataclass(frozen=True, slots=True)
class WorkbookMetadata:
    """Parsed direction, major release number, and kingdom from a GTDB/NCBI Excel filename."""

    direction: str
    major_release: str
    kingdom: str


class GtdbNcbiXlsSettings(LoggerSettings):
    """CLI settings for extracting GTDB/NCBI comparison Excel workbooks to TSV files."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(
        cli_prog_name="gtdb_ncbi_xls",
        cli_shortcuts=CLI_SHORTCUTS,
    )

    input_dir: InputDir
    output_dir: OutputDir
    file_glob: Annotated[
        FileGlob,
        Field(
            default=DEFAULT_FILE_GLOB,
            description=file_glob_description("Glob pattern matching input Excel files"),
        ),
    ]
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


def _extract_file_name(path: str | Path) -> str:
    """Return the final filename component of a local path or fsspec URL.

    :param path: local filesystem path or fsspec URL
    :type path: str | Path
    :return: filename component
    :rtype: str
    """
    if isinstance(path, Path):
        return path.name
    protocol, raw_path = split_protocol(path)
    if protocol is None:
        return Path(raw_path).name
    return PurePosixPath(raw_path).name


def parse_workbook_filename(file_name: str, direction: str | None = None) -> WorkbookMetadata:
    """Parse direction, major release, and kingdom from an Excel workbook filename.

    :param file_name: basename of the workbook file
    :type file_name: str
    :param direction: optional expected direction (``gtdb_vs_ncbi`` or ``ncbi_vs_gtdb``)
    :type direction: str | None
    :raises ValueError: if ``direction`` is unknown or ``file_name`` does not match expected patterns
    :return: parsed workbook metadata
    :rtype: WorkbookMetadata
    """
    if direction is not None:
        if direction not in FILENAME_PATTERNS:
            msg = f"Unknown direction {direction!r}; expected one of {sorted(FILENAME_PATTERNS)}"
            raise ValueError(msg)
        match = FILENAME_PATTERNS[direction].match(file_name)
        if not match:
            msg = f"{file_name}: filename does not match expected pattern for {direction!r}"
            raise ValueError(msg)
        return WorkbookMetadata(direction=direction, major_release=match.group(1), kingdom=match.group(2))

    for candidate_direction, pattern in FILENAME_PATTERNS.items():
        match = pattern.match(file_name)
        if match:
            return WorkbookMetadata(
                direction=candidate_direction,
                major_release=match.group(1),
                kingdom=match.group(2),
            )

    msg = f"{file_name}: filename does not match any supported GTDB/NCBI workbook pattern"
    raise ValueError(msg)


def _validate_release_value(release: str, major_release: str | None, source: str) -> str:
    r"""Check that ``release`` matches ``^\d+\.\d+$`` and optionally matches ``major_release``.

    :param release: candidate GTDB release string (e.g. ``'232.0'``)
    :type release: str
    :param major_release: optional integer major release from the filename (e.g. ``'232'``)
    :type major_release: str | None
    :param source: source path string for error messages
    :type source: str
    :raises ValueError: if ``release`` has an invalid format or disagrees with ``major_release``
    :return: validated release string
    :rtype: str
    """
    if not RELEASE_SEGMENT_RE.match(release):
        msg = f"{source}: release {release!r} does not match expected pattern {RELEASE_SEGMENT_RE.pattern!r}"
        raise ValueError(msg)
    if major_release is not None and release.split(".", maxsplit=1)[0] != major_release:
        msg = f"{source}: path release {release!r} does not match filename release {major_release!r}"
        raise ValueError(msg)
    return release


def extract_release_from_path(path: str | Path, major_release: str | None = None) -> str:
    r"""Extract the GTDB release version segment (``^\d+\.\d+$``) from a directory or file path.

    :param path: local path or fsspec URL containing a release directory segment (e.g. ``.../232.0/...``)
    :type path: str | Path
    :param major_release: optional major release from the filename to cross-check against the path release
    :type major_release: str | None
    :raises ValueError: if no release segment is found or its major version disagrees with ``major_release``
    :return: extracted release string (e.g. ``'232.0'``)
    :rtype: str
    """
    source = str(path)
    _, raw_path = split_protocol(source)
    parts = [part for part in re.split(r"[/\\]+", raw_path) if part]
    for segment in reversed(parts):
        if RELEASE_SEGMENT_RE.match(segment):
            return _validate_release_value(segment, major_release, source)

    msg = f"{source}: could not find a GTDB release segment matching {RELEASE_SEGMENT_RE.pattern!r} in path"
    raise ValueError(msg)


def expected_sheet_headers(direction: str, major_release: str, rank: str) -> list[str]:
    """Return the exact expected column headers for a workbook sheet.

    :param direction: comparison direction (``gtdb_vs_ncbi`` or ``ncbi_vs_gtdb``)
    :type direction: str
    :param major_release: major GTDB release number from the filename (e.g. ``'232'``)
    :type major_release: str
    :param rank: lowercase taxonomic rank name
    :type rank: str
    :raises ValueError: if ``direction`` or ``rank`` is unsupported
    :return: ordered list of expected column header strings
    :rtype: list[str]
    """
    rank_lower = rank.lower()
    if rank_lower not in RANK_PLURALS:
        msg = f"Unsupported taxonomic rank {rank!r}; expected one of {sorted(RANK_PLURALS)}"
        raise ValueError(msg)
    plural = RANK_PLURALS[rank_lower]
    if direction == GTDB_VS:
        return [
            f"GTDB R{major_release} {rank_lower}",
            "Number of genomes",
            f"Number of NCBI {plural}",
            f"List of NCBI {plural}",
        ]
    if direction == NCBI_VS:
        return [
            f"NCBI {rank_lower}",
            "Number of genomes",
            f"Number of R{major_release} {plural}",
            f"List of R{major_release} {plural}",
        ]
    msg = f"Unknown direction {direction!r}; expected one of {sorted(FILENAME_PATTERNS)}"
    raise ValueError(msg)


def _validate_sheet_rank(sheet: str, header: str, header_re: re.Pattern[str], source: str) -> str:
    """Extract rank from the first column header and check it matches the sheet name.

    :param sheet: Excel worksheet name
    :type sheet: str
    :param header: first column header string
    :type header: str
    :param header_re: compiled regular expression for the first column header
    :type header_re: re.Pattern[str]
    :param source: source file path or URL for error reporting
    :type source: str
    :raises ValueError: if the sheet name is not a known rank or does not match the header
    :return: lowercase taxonomic rank
    :rtype: str
    """
    sheet_rank = sheet.lower()
    if sheet_rank not in RANK_PLURALS:
        msg = f"{source}: unsupported sheet rank {sheet!r}; expected one of {sorted(RANK_PLURALS)}"
        raise ValueError(msg)
    match = header_re.match(header)
    if not match or match.lastindex is None:
        msg = f"{source}: could not extract rank from header {header!r} (sheet {sheet!r})"
        raise ValueError(msg)
    rank = match.group(match.lastindex).lower()
    if rank != sheet_rank:
        msg = f"{source}: sheet name {sheet!r} does not match rank {rank!r} extracted from header {header!r}"
        raise ValueError(msg)
    return rank


def _validate_sheet_columns(
    sheet: str,
    columns: Sequence[object],
    direction: str,
    major_release: str,
    source: str,
) -> str:
    """Validate sheet rank, column count, and exact column headers for one Excel worksheet.

    :param sheet: Excel worksheet name
    :type sheet: str
    :param columns: sequence of raw column headers from the worksheet
    :type columns: Sequence[object]
    :param direction: comparison direction (``gtdb_vs_ncbi`` or ``ncbi_vs_gtdb``)
    :type direction: str
    :param major_release: major GTDB release number from the filename
    :type major_release: str
    :param source: source file path or URL for error reporting
    :type source: str
    :raises ValueError: if the worksheet has no columns, an invalid rank, or unexpected headers
    :return: validated lowercase taxonomic rank
    :rtype: str
    """
    actual_headers = [str(col) for col in columns]
    if not actual_headers:
        msg = f"{source}: sheet {sheet!r} has no columns"
        raise ValueError(msg)

    rank = _validate_sheet_rank(sheet, actual_headers[0], HEADER_PATTERNS[direction], source)
    expected = expected_sheet_headers(direction, major_release, rank)
    if actual_headers != expected:
        msg = (
            f"{source}: unexpected columns in sheet {sheet!r}: "
            f"expected {expected!r} ({len(expected)} columns), got {actual_headers!r} ({len(actual_headers)} columns)"
        )
        raise ValueError(msg)
    return rank


def load_workbook(
    file_path: str | Path,
    output_dir_path: str | Path,
    direction: str | None = None,
    *,
    release: str | None = None,
    storage_options: dict[str, Any] | None = None,
) -> list[str]:
    r"""Extract all worksheets from a GTDB/NCBI Excel workbook and write them as TSV files.

    Works on local paths and any ``fsspec``-supported URL (such as ``s3://...``).
    Output TSV files are written to ``<output_dir_path>/<file_name>/<rank>.tsv``.

    :param file_path: local path or fsspec URL to the Excel workbook
    :type file_path: str | Path
    :param output_dir_path: local directory or fsspec URL for derived TSV files
    :type output_dir_path: str | Path
    :param direction: optional comparison direction; inferred from filename when ``None``
    :type direction: str | None
    :param release: optional explicit GTDB release string (``^\d+\.\d+$``); extracted from ``file_path`` when ``None``
    :type release: str | None
    :param storage_options: optional keyword arguments forwarded to ``fsspec.core.url_to_fs`` for remote URLs
    :type storage_options: dict[str, Any] | None
    :raises ValueError: if filename, release, sheet rank, or worksheet columns are invalid
    :return: list of written TSV file paths or URLs
    :rtype: list[str]
    """
    source_str = str(file_path)
    output_str = str(output_dir_path)
    file_name = _extract_file_name(file_path)

    meta = parse_workbook_filename(file_name, direction=direction)
    resolved_release = (
        _validate_release_value(release, meta.major_release, source_str)
        if release is not None
        else extract_release_from_path(source_str, major_release=meta.major_release)
    )

    in_opts = {} if is_local_url(source_str) else (storage_options or {})
    out_opts = {} if is_local_url(output_str) else (storage_options or {})
    in_fs, in_path = url_to_fs(source_str, **in_opts)
    out_protocol, _ = split_protocol(output_str)
    out_fs, out_base = url_to_fs(output_str, **out_opts)

    derived_base = f"{out_base.rstrip('/')}/{file_name}"
    if is_local_url(output_str):
        out_fs.makedirs(derived_base, exist_ok=True)

    files_written: list[str] = []
    with in_fs.open(in_path, "rb") as in_fh, pd.ExcelFile(in_fh) as xls:
        for sheet in xls.sheet_names:
            df = pd.read_excel(xls, sheet_name=sheet, keep_default_na=False)
            rank = _validate_sheet_columns(str(sheet), list(df.columns), meta.direction, meta.major_release, source_str)
            df.columns = list(COLUMN_NAMES[meta.direction])
            df["rank"] = rank
            df["release"] = resolved_release
            df["kingdom"] = meta.kingdom

            target_fs_path = f"{derived_base}/{rank}.tsv"
            with out_fs.open(target_fs_path, "w", encoding="utf-8", newline="") as out_fh:
                df.to_csv(out_fh, **XSV_FILE_SETTINGS)
            files_written.append(format_protocol_url(out_protocol, target_fs_path, strip_file_protocol=True))

    return files_written


def process_directory(
    input_dir: str | Path,
    output_dir: str | Path,
    file_glob: str = DEFAULT_FILE_GLOB,
    *,
    release: str | None = None,
    storage_options: dict[str, Any] | None = None,
) -> list[str]:
    r"""Process all matching GTDB/NCBI Excel workbooks in ``input_dir`` into ``output_dir``.

    :param input_dir: local directory or fsspec URL containing Excel workbooks
    :type input_dir: str | Path
    :param output_dir: local directory or fsspec URL for derived TSV files
    :type output_dir: str | Path
    :param file_glob: glob pattern for input Excel files, defaults to ``'*.xlsx'``
    :type file_glob: str
    :param release: optional explicit GTDB release string (``^\d+\.\d+$``); extracted from path when ``None``
    :type release: str | None
    :param storage_options: optional keyword arguments forwarded to ``fsspec.core.url_to_fs`` for remote URLs
    :type storage_options: dict[str, Any] | None
    :return: list of all written TSV file paths or URLs
    :rtype: list[str]
    """
    input_str = str(input_dir)
    in_protocol, _ = split_protocol(input_str)
    in_opts = {} if is_local_url(input_str) else (storage_options or {})
    in_fs, in_base = url_to_fs(input_str, **in_opts)

    pattern = f"{in_base.rstrip('/')}/{file_glob}"
    matched = sorted(path for path in in_fs.glob(pattern) if in_fs.isfile(path))

    files_written: list[str] = []
    for fs_path in matched:
        full_input = format_protocol_url(in_protocol, fs_path, strip_file_protocol=True)
        files_written.extend(
            load_workbook(
                full_input,
                output_dir,
                release=release,
                storage_options=storage_options,
            )
        )
    return files_written


def run(settings: GtdbNcbiXlsSettings) -> list[str]:
    """Run the GTDB/NCBI spreadsheet preprocessor with validated settings.

    :param settings: validated CLI settings
    :type settings: GtdbNcbiXlsSettings
    :return: list of written TSV file paths or URLs
    :rtype: list[str]
    """
    return process_directory(settings.input_dir, settings.output_dir, settings.file_glob, release=settings.release)


cli: Final[CliRunner[GtdbNcbiXlsSettings, list[str]]] = CliRunner(GtdbNcbiXlsSettings, run)


if __name__ == "__main__":
    cli()
