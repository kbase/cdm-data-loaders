"""Tests for generic profile-driven Excel workbook extraction."""

import csv
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

import pandas as pd
import pytest

from cdm_data_loaders.parsers.excel import (
    ExcelExtractor,
    ExcelExtractSettings,
    SheetOutput,
    extract_file_name,
    xsv_file_settings,
)
from cdm_data_loaders.validation.jsonschema.xsv_config import XsvConfig


@dataclass(frozen=True, slots=True)
class _WorkbookContext:
    source: str
    file_name: str


@dataclass(slots=True)
class _Profile:
    contexts: list[_WorkbookContext]
    sheet_names: list[str]
    output_subdir_override: str | None = None

    def workbook_context(self, source: str, file_name: str) -> _WorkbookContext:
        """Record and return generic workbook context."""
        context = _WorkbookContext(source=source, file_name=file_name)
        self.contexts.append(context)
        return context

    def process_sheet(
        self,
        sheet_name: str,
        frame: pd.DataFrame,
        context: _WorkbookContext,
    ) -> SheetOutput:
        """Add workbook metadata and use the lowercase sheet name as output stem."""
        self.sheet_names.append(sheet_name)
        frame["workbook"] = context.file_name
        return SheetOutput(output_stem=sheet_name.lower(), frame=frame)

    def output_subdir(self, file_name: str, context: _WorkbookContext) -> str:
        """Return the configured relative output subdirectory for the workbook."""
        return file_name if self.output_subdir_override is None else self.output_subdir_override


def _xsv_config(**overrides: object) -> XsvConfig:
    """Build a generic XSV configuration with optional field overrides."""
    values: dict[str, Any] = {
        "x-headers": ["name", "value", "workbook"],
        "x-has-header-line": True,
        "x-delimiter": "\t",
    }
    values.update(overrides)
    return XsvConfig.model_validate(values)


def _write_workbook(path: Path) -> None:
    """Write a two-sheet workbook containing literal NA and quoted values."""
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        pd.DataFrame([("NA", 'a "quoted" value')], columns=["name", "value"]).to_excel(
            writer,
            sheet_name="First",
            index=False,
        )
        pd.DataFrame([("second", 2)], columns=["name", "value"]).to_excel(
            writer,
            sheet_name="Second",
            index=False,
        )


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        pytest.param(Path("folder/workbook.xlsx"), "workbook.xlsx", id="path_object"),
        pytest.param("folder/workbook.xlsx", "workbook.xlsx", id="local_string"),
        pytest.param("s3://bucket/folder/workbook.xlsx", "workbook.xlsx", id="remote_url"),
    ],
)
def test_extract_file_name_local_and_remote(path: str | Path, expected: str) -> None:
    """Extract workbook filenames from Path objects, local strings, and URLs."""
    assert extract_file_name(path) == expected


def test_xsv_file_settings_uses_configured_dialect() -> None:
    """Translate delimiter, header, quote, and escape settings for pandas."""
    settings = xsv_file_settings(
        _xsv_config(**{"x-delimiter": ",", "x-has-header-line": False, "x-quote": "'", "x-escape": "\\"})
    )

    assert settings == {
        "sep": ",",
        "header": False,
        "index": False,
        "quoting": csv.QUOTE_MINIMAL,
        "quotechar": "'",
        "escapechar": "\\",
        "doublequote": False,
    }


@pytest.mark.parametrize(
    ("delimiter", "expected_extension"),
    [(",", ".csv"), ("\t", ".tsv"), (";", ".ssv")],
    ids=["comma_csv", "tab_tsv", "semicolon_ssv"],
)
def test_excel_extractor_infers_output_extension_from_delimiter(
    tmp_path: Path,
    delimiter: str,
    expected_extension: str,
) -> None:
    """Infer CSV or TSV output extensions from the configured delimiter."""
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    _write_workbook(input_dir / "example.xlsx")
    extractor = ExcelExtractor(
        _Profile(contexts=[], sheet_names=[]),
        _xsv_config(**{"x-delimiter": delimiter}),
    )

    written = extractor.process_directory(input_dir, tmp_path / "output")

    assert [Path(path).suffix for path in written] == [expected_extension, expected_extension]


def test_excel_extractor_requires_extension_for_unknown_delimiter() -> None:
    """Require an explicit output extension when the delimiter has no default mapping."""
    with pytest.raises(ValueError, match="No default output extension"):
        ExcelExtractor(_Profile(contexts=[], sheet_names=[]), _xsv_config(**{"x-delimiter": "|"}))


def test_excel_extractor_honors_explicit_output_extension(tmp_path: Path) -> None:
    """Use an explicit output extension instead of the delimiter-derived default."""
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    _write_workbook(input_dir / "example.xlsx")
    extractor = ExcelExtractor(
        _Profile(contexts=[], sheet_names=[]),
        _xsv_config(**{"x-delimiter": ","}),
        output_extension=".txt",
    )

    written = extractor.process_directory(input_dir, tmp_path / "output")

    assert [Path(path).name for path in written] == ["first.txt", "second.txt"]


@pytest.mark.parametrize("extension", ["", "tsv", "."], ids=["empty", "missing_dot", "dot_only"])
def test_excel_extractor_rejects_invalid_output_extension(extension: str) -> None:
    """Reject output extensions that are empty or lack a filename suffix."""
    with pytest.raises(ValueError, match="output_extension"):
        ExcelExtractor(_Profile(contexts=[], sheet_names=[]), _xsv_config(), output_extension=extension)


def test_excel_extractor_process_directory_delegates_and_writes_xsv(tmp_path: Path) -> None:
    """Discover workbooks, delegate each sheet, and preserve cell strings during XSV output."""
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    _write_workbook(input_dir / "example.xlsx")
    (input_dir / "ignored.txt").write_text("not a workbook", encoding="utf-8")
    profile = _Profile(contexts=[], sheet_names=[])
    extractor = ExcelExtractor(profile, _xsv_config())
    output_dir = tmp_path / "output"

    written = extractor.process_directory(input_dir, output_dir)

    assert written == [
        str(output_dir / "example.xlsx" / "first.tsv"),
        str(output_dir / "example.xlsx" / "second.tsv"),
    ]
    assert profile.contexts == [_WorkbookContext(source=str(input_dir / "example.xlsx"), file_name="example.xlsx")]
    assert profile.sheet_names == ["First", "Second"]
    with Path(written[0]).open(encoding="utf-8", newline="") as handle:
        rows = list(csv.reader(handle, delimiter="\t"))
    assert rows == [
        ["name", "value", "workbook"],
        ["NA", 'a "quoted" value', "example.xlsx"],
    ]
    assert pd.read_csv(written[1], sep="\t").to_dict(orient="records") == [
        {"name": "second", "value": 2, "workbook": "example.xlsx"}
    ]


def test_excel_extractor_uses_nested_output_subdir(tmp_path: Path) -> None:
    """Write sheets under a multi-level relative subdirectory returned by output_subdir."""
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    _write_workbook(input_dir / "example.xlsx")
    extractor = ExcelExtractor(
        _Profile(contexts=[], sheet_names=[], output_subdir_override="nested/example.xlsx"), _xsv_config()
    )
    output_dir = tmp_path / "output"

    written = extractor.process_directory(input_dir, output_dir)

    assert written == [
        str(output_dir / "nested" / "example.xlsx" / "first.tsv"),
        str(output_dir / "nested" / "example.xlsx" / "second.tsv"),
    ]
    assert all(Path(path).is_file() for path in written)


def test_excel_extractor_allows_empty_output_subdir(tmp_path: Path) -> None:
    """Write sheets directly under output_dir when output_subdir returns an empty string."""
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    _write_workbook(input_dir / "example.xlsx")
    extractor = ExcelExtractor(_Profile(contexts=[], sheet_names=[], output_subdir_override=""), _xsv_config())
    output_dir = tmp_path / "output"

    written = extractor.process_directory(input_dir, output_dir)

    assert written == [
        str(output_dir / "first.tsv"),
        str(output_dir / "second.tsv"),
    ]
    assert all(Path(path).is_file() for path in written)


@pytest.mark.parametrize(
    "subdir",
    ["/abs", "a\\b", ".", "a/../b", "   "],
    ids=["absolute", "backslash", "dot_segment", "parent_traversal", "whitespace_segment"],
)
def test_excel_extractor_rejects_invalid_output_subdir(tmp_path: Path, subdir: str) -> None:
    """Reject absolute, backslash, traversal, or whitespace output_subdir paths."""
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    _write_workbook(input_dir / "example.xlsx")
    extractor = ExcelExtractor(_Profile(contexts=[], sheet_names=[], output_subdir_override=subdir), _xsv_config())

    with pytest.raises(ValueError, match="output_subdir"):
        extractor.process_directory(input_dir, tmp_path / "output")


def test_excel_extract_settings_defaults(tmp_path: Path) -> None:
    """Apply the generic Excel glob and preserve normalized input and output paths."""
    settings = ExcelExtractSettings(input_dir=tmp_path, output_dir=tmp_path / "out")  # pyright: ignore[reportCallIssue]

    assert settings.file_glob == "*.xlsx"
    assert settings.input_dir == str(tmp_path.resolve())
    assert settings.output_dir == str((tmp_path / "out").resolve())
    assert PurePosixPath(settings.output_dir).name == "out"
