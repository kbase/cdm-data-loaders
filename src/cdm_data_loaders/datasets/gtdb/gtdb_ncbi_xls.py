r"""GTDB/NCBI comparison workbook profile and validation rules.

The generic :mod:`cdm_data_loaders.parsers.excel` extractor handles workbook
I/O and XSV serialization. This module supplies GTDB filename and release
validation, taxonomic-rank worksheet validation, normalized output columns,
and workbook metadata columns.
"""

import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from importlib.resources import files
from pathlib import Path
from typing import Any, Final

import pandas as pd
from frozendict import frozendict
from fsspec.core import split_protocol

from cdm_data_loaders.parsers.excel import DEFAULT_FILE_GLOB, ExcelExtractor, SheetOutput
from cdm_data_loaders.validation.jsonschema.xsv_config import XsvConfig

BACTERIA: Final[str] = "bacteria"
ARCHAEA: Final[str] = "archaea"
GTDB_VS: Final[str] = "gtdb_vs_ncbi"
NCBI_VS: Final[str] = "ncbi_vs_gtdb"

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


@dataclass(frozen=True, slots=True)
class WorkbookMetadata:
    """Parsed direction, major release number, and kingdom from a GTDB/NCBI Excel filename."""

    direction: str
    major_release: str
    kingdom: str


@dataclass(frozen=True, slots=True)
class GtdbWorkbookContext:
    """Validated metadata shared by all worksheets in one comparison workbook."""

    metadata: WorkbookMetadata
    release: str
    source: str


def parse_workbook_filename(file_name: str, direction: str | None = None) -> WorkbookMetadata:
    """Parse direction, major release, and kingdom from an Excel workbook filename.

    :param str file_name: basename of the workbook file
    :param str | None direction: optional expected direction (``gtdb_vs_ncbi`` or ``ncbi_vs_gtdb``)
    :raises ValueError: if ``direction`` is unknown or ``file_name`` does not match expected patterns
    :return WorkbookMetadata: parsed workbook metadata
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

    :param str release: candidate GTDB release string (e.g. ``'232.0'``)
    :param str | None major_release: optional integer major release from the filename (e.g. ``'232'``)
    :param str source: source path string for error messages
    :raises ValueError: if ``release`` has an invalid format or disagrees with ``major_release``
    :return str: validated release string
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

    :param str | Path path: local path or ``fsspec`` URL containing a release directory segment
        (e.g. ``.../232.0/...``)
    :param str | None major_release: optional major release from the filename to cross-check against
        the path release
    :raises ValueError: if no release segment is found or its major version disagrees with ``major_release``
    :return str: extracted release string (e.g. ``'232.0'``)
    """
    source = str(path)
    _, raw_path = split_protocol(source)
    parts = [part for part in re.split(r"[/\\]+", raw_path) if part]
    for segment in reversed(parts):
        if RELEASE_SEGMENT_RE.match(segment):
            return _validate_release_value(segment, major_release, source)

    msg = f"{source}: could not find a GTDB release segment matching {RELEASE_SEGMENT_RE.pattern!s} in path"
    raise ValueError(msg)


def expected_sheet_headers(direction: str, major_release: str, rank: str) -> list[str]:
    """Return the exact expected column headers for a workbook sheet.

    :param str direction: comparison direction (``gtdb_vs_ncbi`` or ``ncbi_vs_gtdb``)
    :param str major_release: major GTDB release number from the filename (e.g. ``'232'``)
    :param str rank: lowercase taxonomic rank name
    :raises ValueError: if ``direction`` or ``rank`` is unsupported
    :return list[str]: ordered list of expected column header strings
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

    :param str sheet: Excel worksheet name
    :param str header: first column header string
    :param re.Pattern[str] header_re: compiled regular expression for the first column header
    :param str source: source file path or URL for error reporting
    :raises ValueError: if the sheet name is not a known rank or does not match the header
    :return str: lowercase taxonomic rank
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

    :param str sheet: Excel worksheet name
    :param Sequence[object] columns: sequence of raw column headers from the worksheet
    :param str direction: comparison direction (``gtdb_vs_ncbi`` or ``ncbi_vs_gtdb``)
    :param str major_release: major GTDB release number from the filename
    :param str source: source file path or URL for error reporting
    :raises ValueError: if the worksheet has no columns, an invalid rank, or unexpected headers
    :return str: validated lowercase taxonomic rank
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


@dataclass(frozen=True, slots=True)
class GtdbNcbiProfile:
    """GTDB/NCBI workbook profile with optional direction and release overrides."""

    direction: str | None = None
    release: str | None = None

    def workbook_context(self, source: str, file_name: str) -> GtdbWorkbookContext:
        """Parse and validate GTDB metadata for one workbook.

        :param str source: source path or URL used for release extraction and errors
        :param str file_name: workbook filename
        :raises ValueError: if the filename or release is invalid
        :return GtdbWorkbookContext: validated workbook metadata and release
        """
        metadata = parse_workbook_filename(file_name, direction=self.direction)
        release = (
            _validate_release_value(self.release, metadata.major_release, source)
            if self.release is not None
            else extract_release_from_path(source, major_release=metadata.major_release)
        )
        return GtdbWorkbookContext(metadata=metadata, release=release, source=source)

    def process_sheet(
        self,
        sheet_name: str,
        frame: pd.DataFrame,
        context: GtdbWorkbookContext,
    ) -> SheetOutput:
        """Validate, normalize, and enrich one GTDB/NCBI comparison worksheet.

        :param str sheet_name: Excel worksheet name
        :param pd.DataFrame frame: worksheet data with original column headers
        :param GtdbWorkbookContext context: validated workbook metadata and release
        :raises ValueError: if the worksheet rank or headers are invalid
        :return SheetOutput: normalized worksheet and lowercase rank output stem
        """
        metadata = context.metadata
        rank = _validate_sheet_columns(
            sheet_name,
            list(frame.columns),
            metadata.direction,
            metadata.major_release,
            context.source,
        )
        frame.columns = list(COLUMN_NAMES[metadata.direction])
        frame["rank"] = rank
        frame["gtdb_release"] = context.release
        frame["kingdom"] = metadata.kingdom
        return SheetOutput(output_stem=rank, frame=frame)

    def output_subdir(self, file_name: str, context: GtdbWorkbookContext) -> str:
        """Return the relative output subdirectory ``<direction>/<file_name>`` for one workbook.

        :param str file_name: workbook filename
        :param GtdbWorkbookContext context: validated workbook metadata and release
        :return str: relative subdirectory under ``output_dir``
        """
        return f"{context.metadata.direction}/{file_name}"


def load_workbook(
    file_path: str | Path,
    output_dir_path: str | Path,
    direction: str | None = None,
    *,
    release: str | None = None,
    storage_options: dict[str, Any] | None = None,
) -> list[str]:
    r"""Extract all worksheets from a GTDB/NCBI Excel workbook and write them as CSV files.

    Works on local paths and any ``fsspec``-supported URL (such as ``s3://...``).
    Output CSV files are written to ``<output_dir_path>/<direction>/<file_name>/<rank>.csv``,
    where ``<direction>`` is ``gtdb_vs_ncbi`` or ``ncbi_vs_gtdb``.

    :param str | Path file_path: local path or ``fsspec`` URL to the Excel workbook
    :param str | Path output_dir_path: local directory or ``fsspec`` URL for derived CSV files
    :param str | None direction: optional comparison direction; inferred from filename when ``None``
    :param str | None release: optional explicit GTDB release string (``^\d+\.\d+$``); extracted from
        ``file_path`` when ``None``
    :param dict[str, Any] | None storage_options: optional keyword arguments forwarded to
        ``fsspec.core.url_to_fs`` for remote URLs
    :raises ValueError: if filename, release, sheet rank, or worksheet columns are invalid
    :return list[str]: list of written CSV file paths or URLs
    """
    extractor = ExcelExtractor(GtdbNcbiProfile(direction=direction, release=release), XSV_CONFIG)
    return extractor.load_workbook(file_path, output_dir_path, storage_options=storage_options)


def process_directory(
    input_dir: str | Path,
    output_dir: str | Path,
    file_glob: str = DEFAULT_FILE_GLOB,
    *,
    release: str | None = None,
    storage_options: dict[str, Any] | None = None,
) -> list[str]:
    r"""Process all matching GTDB/NCBI Excel workbooks in ``input_dir`` into ``output_dir``.

    Derived CSV files are written under ``<output_dir>/gtdb_vs_ncbi/<file_name>/<rank>.csv``
    and ``<output_dir>/ncbi_vs_gtdb/<file_name>/<rank>.csv``.

    :param str | Path input_dir: local directory or ``fsspec`` URL containing Excel workbooks
    :param str | Path output_dir: local directory or ``fsspec`` URL for derived CSV files
    :param str file_glob: glob pattern for input Excel files, defaults to ``'*.xlsx'``
    :param str | None release: optional explicit GTDB release string (``^\d+\.\d+$``); extracted from
        path when ``None``
    :param dict[str, Any] | None storage_options: optional keyword arguments forwarded to
        ``fsspec.core.url_to_fs`` for remote URLs
    :return list[str]: list of all written CSV file paths or URLs
    """
    extractor = ExcelExtractor(GtdbNcbiProfile(release=release), XSV_CONFIG)
    return extractor.process_directory(
        input_dir,
        output_dir,
        file_glob,
        storage_options=storage_options,
    )
