r"""CLI for extracting GTDB/NCBI comparison Excel workbooks to CSV files.

Extracted CSV files are written under ``<output-dir>/gtdb_vs_ncbi/<workbook>.xlsx/<rank>.csv``
and ``<output-dir>/ncbi_vs_gtdb/<workbook>.xlsx/<rank>.csv``.

Run via the ``gtdb_ncbi_xls`` console script::

    uv run gtdb_ncbi_xls \
        --input-dir s3://cdm-lake/tenant-general-warehouse/refdata/datasets/gtdb/raw_data/232.0/auxillary_files \
        --output-dir s3://cdm-lake/tenant-general-warehouse/refdata/datasets/gtdb/derived/232.0/auxillary_files
"""

from typing import Annotated, Final

from frozendict import frozendict
from pydantic import Field
from pydantic_settings import SettingsConfigDict

from cdm_data_loaders.core.cli import CliRunner
from cdm_data_loaders.core.settings import default_settings_with_shortcuts
from cdm_data_loaders.datasets.gtdb.gtdb_ncbi_xls import RELEASE_SEGMENT_RE, process_directory
from cdm_data_loaders.parsers.excel import EXCEL_CLI_SHORTCUTS, ExcelExtractSettings

RELEASE: Final[str] = "release"

CLI_SHORTCUTS: Final[frozendict[str, str]] = frozendict({**EXCEL_CLI_SHORTCUTS, RELEASE: "r"})


class GtdbNcbiXlsSettings(ExcelExtractSettings):
    """CLI settings for extracting GTDB/NCBI comparison Excel workbooks to CSV files."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(
        cli_prog_name="gtdb_ncbi_xls",
        cli_shortcuts=CLI_SHORTCUTS,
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


def run(settings: GtdbNcbiXlsSettings) -> list[str]:
    """Run the GTDB/NCBI spreadsheet preprocessor with validated settings.

    :param GtdbNcbiXlsSettings settings: validated CLI settings
    :return list[str]: list of written CSV file paths or URLs
    """
    return process_directory(settings.input_dir, settings.output_dir, settings.file_glob, release=settings.release)


cli: Final[CliRunner[GtdbNcbiXlsSettings, list[str]]] = CliRunner(GtdbNcbiXlsSettings, run)


if __name__ == "__main__":
    cli()
