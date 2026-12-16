"""Generic Excel workbook extraction to delimiter-separated files.

Dataset packages supply a :class:`WorkbookProfile` for workbook metadata,
worksheet validation, column normalization, and output naming. This module
handles local and ``fsspec`` paths, workbook discovery, Excel reading, and XSV
serialization without dataset-specific rules.
"""

from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Annotated, Any, Final, Protocol, TypeVar

import pandas as pd
from frozendict import frozendict
from fsspec.core import split_protocol, url_to_fs
from pydantic import Field
from pydantic_settings import SettingsConfigDict

from cdm_data_loaders.core.fields import FILE_GLOB, INPUT_DIR, OUTPUT_DIR, FileGlob, file_glob_description
from cdm_data_loaders.core.path_fields import InputDir, OutputDir
from cdm_data_loaders.core.settings import LoggerSettings, default_settings_with_shortcuts
from cdm_data_loaders.utils.urls import format_protocol_url, is_local_url
from cdm_data_loaders.validation.jsonschema.xsv_config import QSV_DEFAULTS, QUOTE_STYLE_TO_CSV, XsvConfig

DEFAULT_FILE_GLOB: Final[str] = "*.xlsx"
DELIMITER_OUTPUT_EXTENSIONS: Final[frozendict[str, str]] = frozendict({",": ".csv", "\t": ".tsv", ";": ".ssv"})

EXCEL_CLI_SHORTCUTS: Final[frozendict[str, str]] = frozendict(
    {
        INPUT_DIR: "i",
        OUTPUT_DIR: "o",
        FILE_GLOB: "g",
    }
)

ContextT = TypeVar("ContextT")


@dataclass(frozen=True, slots=True)
class SheetOutput:
    """A processed worksheet and the extension-free stem for its output file."""

    output_stem: str
    frame: pd.DataFrame


class WorkbookProfile(Protocol[ContextT]):
    """Dataset-specific workbook context and worksheet processing operations."""

    def workbook_context(self, source: str, file_name: str) -> ContextT:
        """Build validated dataset-specific context for one workbook.

        :param str source: source path or URL used in error messages
        :param str file_name: workbook filename
        :return ContextT: dataset-specific workbook context
        """
        ...

    def process_sheet(self, sheet_name: str, frame: pd.DataFrame, context: ContextT) -> SheetOutput:
        """Validate and transform one worksheet and select its output stem.

        :param str sheet_name: Excel worksheet name
        :param pd.DataFrame frame: worksheet data with original column headers
        :param ContextT context: context returned by :meth:`workbook_context`
        :return SheetOutput: processed worksheet and output filename stem
        """
        ...

    def output_subdir(self, file_name: str, context: ContextT) -> str:
        """Return the relative output subdirectory under ``output_dir`` for one workbook.

        :param str file_name: workbook filename
        :param ContextT context: context returned by :meth:`workbook_context`
        :return str: relative POSIX subdirectory path (or ``""`` for the output root)
        """
        ...


class ExcelExtractSettings(LoggerSettings):
    """Base settings for extracting Excel workbooks to delimiter-separated files."""

    model_config: SettingsConfigDict = default_settings_with_shortcuts(cli_shortcuts=EXCEL_CLI_SHORTCUTS)

    input_dir: InputDir
    output_dir: OutputDir
    file_glob: Annotated[
        FileGlob,
        Field(
            default=DEFAULT_FILE_GLOB,
            description=file_glob_description("Glob pattern matching input Excel files"),
        ),
    ]


def _url_to_fs(path: str, storage_options: dict[str, Any] | None) -> tuple[Any, Any]:
    """Get a filesystem accessor and the appropriate path for a given URL or local path.

    :param str path: path
    :param dict[str, Any] | None storage_options: storage options
    :return tuple[Any, Any]: tuple containing output filesystem and path
    """
    options = {} if is_local_url(path) else (storage_options or {})
    return url_to_fs(path, **options)


def extract_file_name(path: str | Path) -> str:
    """Return the final filename component of a local path or ``fsspec`` URL.

    :param str | Path path: local filesystem path or ``fsspec`` URL
    :return str: filename component
    """
    if isinstance(path, Path):
        return path.name
    protocol, raw_path = split_protocol(path)
    if protocol is None:
        return Path(raw_path).name
    return PurePosixPath(raw_path).name


def _normalize_output_subdir(subdir: str) -> str:
    """Validate and normalize a relative POSIX output subdirectory path.

    :param str subdir: relative POSIX subdirectory path or ``""`` for the output root
    :raises ValueError: if ``subdir`` is absolute, uses backslashes, contains traversal/whitespace segments,
        or resolves to no path segments when non-empty
    :return str: normalized relative POSIX subdirectory path (or ``""`` when ``subdir`` is ``""``)
    """
    if subdir == "":
        return ""
    if subdir.startswith("/") or "\\" in subdir:
        msg = f"output_subdir must be a relative POSIX path without backslashes: {subdir!r}"
        raise ValueError(msg)
    parts = [part for part in subdir.split("/") if part]
    if not parts or any(part in {".", ".."} or not part.strip() for part in parts):
        msg = f"output_subdir contains invalid path segments: {subdir!r}"
        raise ValueError(msg)
    return "/".join(parts)


def xsv_file_settings(xsv_config: XsvConfig) -> frozendict[str, Any]:
    """Build pandas ``to_csv`` keyword arguments from an XSV configuration.

    :param XsvConfig xsv_config: output delimiter, header, quote, and escape configuration
    :return frozendict[str, Any]: immutable pandas CSV writer settings
    """
    return frozendict(
        {
            "sep": xsv_config.delimiter,
            "header": xsv_config.has_header_line,
            "index": False,
            "quoting": QUOTE_STYLE_TO_CSV[QSV_DEFAULTS["quote_style"]],
            "quotechar": xsv_config.quote,
            "escapechar": xsv_config.escape,
            "doublequote": xsv_config.escape is None,
        }
    )


class ExcelExtractor[ContextT]:
    """Extract worksheets using a dataset profile and serialize them as XSV files."""

    def __init__(
        self,
        profile: WorkbookProfile[ContextT],
        xsv_config: XsvConfig,
        *,
        output_extension: str | None = None,
    ) -> None:
        """Initialize an extractor with dataset rules and output serialization settings.

        :param WorkbookProfile[ContextT] profile: dataset-specific workbook and worksheet processor
        :param XsvConfig xsv_config: output XSV dialect configuration
        :param str | None output_extension: output filename extension including its leading dot; inferred from
            ``xsv_config.delimiter`` when ``None``
        :raises ValueError: if ``output_extension`` is empty or lacks a leading dot, or if no extension is known for
            the configured delimiter
        :return None: ``None``
        """
        if output_extension is not None and (not output_extension.startswith(".") or len(output_extension) == 1):
            msg = "output_extension must be a non-empty suffix beginning with '.'"
            raise ValueError(msg)
        if output_extension is None:
            try:
                output_extension = DELIMITER_OUTPUT_EXTENSIONS[xsv_config.delimiter]
            except KeyError as exc:
                msg = f"No default output extension for delimiter {xsv_config.delimiter!r}; specify output_extension"
                raise ValueError(msg) from exc
        self._profile = profile
        self._file_settings = xsv_file_settings(xsv_config)
        self._output_extension = output_extension

    def load_workbook(
        self,
        file_path: str | Path,
        output_dir_path: str | Path,
        *,
        storage_options: dict[str, Any] | None = None,
    ) -> list[str]:
        """Extract every worksheet from one workbook into profile-named XSV files.

        :param str | Path file_path: local path or ``fsspec`` URL to the Excel workbook
        :param str | Path output_dir_path: local directory or ``fsspec`` URL for derived files
        :param dict[str, Any] | None storage_options: optional arguments forwarded to
            ``fsspec.core.url_to_fs`` for remote URLs
        :return list[str]: list of written XSV file paths or URLs
        """
        source_str = str(file_path)
        output_str = str(output_dir_path)
        file_name = extract_file_name(file_path)
        context = self._profile.workbook_context(source_str, file_name)
        out_protocol, _ = split_protocol(output_str)

        in_fs, in_path = _url_to_fs(source_str, storage_options)
        out_fs, out_base = _url_to_fs(output_str, storage_options)

        output_subdir = _normalize_output_subdir(self._profile.output_subdir(file_name, context))
        out_root = out_base.rstrip("/")
        derived_base = f"{out_root}/{output_subdir}" if output_subdir else out_root
        if is_local_url(output_str):
            out_fs.makedirs(derived_base, exist_ok=True)

        files_written: list[str] = []
        with in_fs.open(in_path, "rb") as in_fh, pd.ExcelFile(in_fh) as xls:
            for sheet in xls.sheet_names:
                frame = pd.read_excel(xls, sheet_name=sheet, keep_default_na=False)
                output = self._profile.process_sheet(str(sheet), frame, context)
                target_fs_path = f"{derived_base}/{output.output_stem}{self._output_extension}"
                with out_fs.open(target_fs_path, "w", encoding="utf-8", newline="") as out_fh:
                    output.frame.to_csv(out_fh, **self._file_settings)
                files_written.append(format_protocol_url(out_protocol, target_fs_path, strip_file_protocol=True))

        return files_written

    def process_directory(
        self,
        input_dir: str | Path,
        output_dir: str | Path,
        file_glob: str = DEFAULT_FILE_GLOB,
        *,
        storage_options: dict[str, Any] | None = None,
    ) -> list[str]:
        """Extract all matching workbooks in a local or remote directory.

        :param str | Path input_dir: local directory or ``fsspec`` URL containing Excel workbooks
        :param str | Path output_dir: local directory or ``fsspec`` URL for derived files
        :param str file_glob: glob pattern for input Excel files
        :param dict[str, Any] | None storage_options: optional arguments forwarded to
            ``fsspec.core.url_to_fs`` for remote URLs
        :return list[str]: list of all written XSV file paths or URLs
        """
        input_str = str(input_dir)
        in_protocol, _ = split_protocol(input_str)
        in_fs, in_base = _url_to_fs(input_str, storage_options)

        pattern = f"{in_base.rstrip('/')}/{file_glob}"
        matched = sorted(path for path in in_fs.glob(pattern) if in_fs.isfile(path))

        files_written: list[str] = []
        for fs_path in matched:
            full_input = format_protocol_url(in_protocol, fs_path, strip_file_protocol=True)
            files_written.extend(self.load_workbook(full_input, output_dir, storage_options=storage_options))
        return files_written
