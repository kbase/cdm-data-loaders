"""Tests for GTDB <==> NCBI Excel spreadsheet preprocessing and bundled JSON Schemas."""

import csv
import importlib.resources
import shutil
from pathlib import Path
from typing import Any, Final

import boto3
import openpyxl
import pandas as pd
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from jsonschema import Draft202012Validator
from pydantic import ValidationError

from cdm_data_loaders.cli.gtdb_ncbi_xls import GtdbNcbiXlsSettings, cli
from cdm_data_loaders.core.path_fields import check_output_dir
from cdm_data_loaders.core.xsv_staging import XsvWorkPaths, stage_and_validate_local_xsv
from cdm_data_loaders.datasets.gtdb.gtdb_ncbi_xls import (
    ARCHAEA,
    BACTERIA,
    GTDB_VS,
    NCBI_VS,
    RANK_PLURALS,
    XSV_CONFIG,
    WorkbookMetadata,
    expected_sheet_headers,
    extract_release_from_path,
    load_workbook,
    parse_workbook_filename,
    process_directory,
)
from cdm_data_loaders.parsers.excel import xsv_file_settings
from cdm_data_loaders.schemas.gtdb.schema import GTDB_VS_NCBI_TABLE, NCBI_VS_GTDB_TABLE
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema
from tests.cdm_data_loaders.datasets.gtdb._hypothesis_helpers import (
    format_xsv_cell,
    invalid_row_strategy,
    load_gtdb_validated_schema,
    read_validated_csv_rows,
    valid_row_strategy,
)

EXPECTED_CSV_ROW_COUNT: Final[int] = 2
NON_PATH_SENTINEL: Final[int] = 123

RANK_SAMPLES: Final[dict[str, tuple[str, int, int, str]]] = {
    "Phylum": ("p__Thermoplasmatota", 4799, 5, "p__Thermoplasmatota 86.71%, p__ 1.35%"),
    "Class": ("c__Thermoplasmata", 2563, 3, "c__Thermoplasmata 89.31%, c__(p__Methanobacteriota) 10.26%"),
    "Order": ("o__Halobacteriales", 1388, 4, "o__Halobacteriales 97.12%, o__(c__) 2.52%"),
    "Family": ("f__Methanobacteriaceae", 1038, 3, "f__Methanobacteriaceae 95.66%, f__(o__) 4.24%"),
    "Genus": ("g__Methanocatella", 489, 2, "g__Methanobrevibacter 97.14%, g__(f__) 2.86%"),
    "Species": ("s__Methanocatella smithii", 186, 3, "s__Methanobrevibacter smithii 92.47%, s__(g__) 6.99%"),
}


def _write_sample_workbook(
    dest: Path,
    direction: str,
    major_release: str = "232",
    sheets: dict[str, tuple[list[str], list[tuple[Any, ...]]]] | None = None,
) -> Path:
    """Create a synthetic GTDB/NCBI Excel workbook at ``dest``."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    with pd.ExcelWriter(dest, engine="openpyxl") as writer:
        if sheets is not None:
            for sheet_name, (headers, rows) in sheets.items():
                pd.DataFrame(rows, columns=headers).to_excel(writer, sheet_name=sheet_name, index=False)
        else:
            for sheet_name, row in RANK_SAMPLES.items():
                headers = expected_sheet_headers(direction, major_release, sheet_name.lower())
                pd.DataFrame([row], columns=headers).to_excel(writer, sheet_name=sheet_name, index=False)
    return dest


@pytest.mark.parametrize(
    ("file_name", "direction", "expected"),
    [
        pytest.param(
            "gtdb_vs_ncbi_r232_archaea.xlsx",
            None,
            WorkbookMetadata(direction=GTDB_VS, major_release="232", kingdom=ARCHAEA),
            id="gtdb_vs_ncbi_archaea_inferred",
        ),
        pytest.param(
            "gtdb_vs_ncbi_r214_bacteria.xlsx",
            GTDB_VS,
            WorkbookMetadata(direction=GTDB_VS, major_release="214", kingdom=BACTERIA),
            id="gtdb_vs_ncbi_bacteria_explicit",
        ),
        pytest.param(
            "ncbi_vs_gtdb_r232_archaea.xlsx",
            None,
            WorkbookMetadata(direction=NCBI_VS, major_release="232", kingdom=ARCHAEA),
            id="ncbi_vs_gtdb_archaea_inferred",
        ),
        pytest.param(
            "ncbi_vs_gtdb_r220_bacteria.xlsx",
            NCBI_VS,
            WorkbookMetadata(direction=NCBI_VS, major_release="220", kingdom=BACTERIA),
            id="ncbi_vs_gtdb_bacteria_explicit",
        ),
    ],
)
def test_parse_workbook_filename_valid(file_name: str, direction: str | None, expected: WorkbookMetadata) -> None:
    """Parse direction, major release, and kingdom from valid GTDB/NCBI workbook filenames."""
    assert parse_workbook_filename(file_name, direction=direction) == expected


@pytest.mark.parametrize(
    ("file_name", "direction", "match"),
    [
        pytest.param("gtdb_vs_ncbi_r232.xlsx", None, "does not match any supported", id="missing_kingdom"),
        pytest.param("gtdb_vs_ncbi_r232_eukarya.xlsx", GTDB_VS, "does not match expected pattern", id="bad_kingdom"),
        pytest.param(
            "ncbi_vs_gtdb_r232_archaea.xlsx", GTDB_VS, "does not match expected pattern", id="wrong_direction"
        ),
        pytest.param("gtdb_vs_ncbi_r232_archaea.xlsx", "invalid_dir", "Unknown direction", id="unknown_direction"),
        pytest.param("notes.txt", None, "does not match any supported", id="unrelated_file"),
    ],
)
def test_parse_workbook_filename_invalid(file_name: str, direction: str | None, match: str) -> None:
    """Reject malformed workbook filenames and unknown directions."""
    with pytest.raises(ValueError, match=match):
        parse_workbook_filename(file_name, direction=direction)


@pytest.mark.parametrize(
    ("path", "major_release", "expected"),
    [
        pytest.param(
            "/data/gtdb/raw_data/232.0/auxillary_files/gtdb_vs_ncbi_r232_archaea.xlsx",
            "232",
            "232.0",
            id="local_path_232_0",
        ),
        pytest.param(
            "s3://cdm-lake/refdata/datasets/gtdb/raw_data/214.1/auxillary_files/ncbi_vs_gtdb_r214_bacteria.xlsx",
            "214",
            "214.1",
            id="s3_url_214_1",
        ),
        pytest.param(
            Path("releases/220.0/auxillary_files"),
            None,
            "220.0",
            id="path_object_without_major_check",
        ),
    ],
)
def test_extract_release_from_path_valid(path: str | Path, major_release: str | None, expected: str) -> None:
    """Extract numeric major.minor GTDB release strings from local and S3 paths."""
    assert extract_release_from_path(path, major_release=major_release) == expected


@pytest.mark.parametrize(
    ("path", "major_release", "match"),
    [
        pytest.param("/data/gtdb/x_vs_y/gtdb_vs_ncbi_r232_archaea.xlsx", "232", "could not find", id="missing_segment"),
        pytest.param(
            "s3://bucket/gtdb/220.0/gtdb_vs_ncbi_r232_archaea.xlsx",
            "232",
            "does not match filename release",
            id="major_mismatch",
        ),
    ],
)
def test_extract_release_from_path_invalid(path: str, major_release: str, match: str) -> None:
    """Raise ValueError when path lacks a release segment or disagrees with filename release."""
    with pytest.raises(ValueError, match=match):
        extract_release_from_path(path, major_release=major_release)


@pytest.mark.parametrize(
    ("direction", "rank", "expected"),
    [
        pytest.param(
            GTDB_VS,
            rank,
            [f"GTDB R232 {rank}", "Number of genomes", f"Number of NCBI {plural}", f"List of NCBI {plural}"],
            id=f"gtdb_vs_ncbi_{rank}",
        )
        for rank, plural in RANK_PLURALS.items()
    ]
    + [
        pytest.param(
            NCBI_VS,
            rank,
            [f"NCBI {rank}", "Number of genomes", f"Number of R232 {plural}", f"List of R232 {plural}"],
            id=f"ncbi_vs_gtdb_{rank}",
        )
        for rank, plural in RANK_PLURALS.items()
    ],
)
def test_expected_sheet_headers_valid(direction: str, rank: str, expected: list[str]) -> None:
    """Build exact expected headers for every taxonomic rank and direction."""
    assert expected_sheet_headers(direction, "232", rank) == expected


@pytest.mark.parametrize(
    ("direction", "rank", "match"),
    [
        pytest.param(GTDB_VS, "domain", "Unsupported taxonomic rank", id="unknown_rank"),
        pytest.param("bogus", "phylum", "Unknown direction", id="unknown_direction"),
    ],
)
def test_expected_sheet_headers_invalid(direction: str, rank: str, match: str) -> None:
    """Reject unsupported taxonomic ranks and directions when computing expected headers."""
    with pytest.raises(ValueError, match=match):
        expected_sheet_headers(direction, "232", rank)


@pytest.mark.parametrize(
    ("file_name", "direction", "sheet_name", "headers", "match"),
    [
        pytest.param(
            "gtdb_vs_ncbi_r232_archaea.xlsx",
            GTDB_VS,
            "Phylum",
            [],
            "has no columns",
            id="empty_sheet_no_columns",
        ),
        pytest.param(
            "gtdb_vs_ncbi_r232_archaea.xlsx",
            GTDB_VS,
            "Domain",
            ["GTDB R232 domain", "Number of genomes", "Number of NCBI domains", "List of NCBI domains"],
            "unsupported sheet rank",
            id="unsupported_sheet_rank",
        ),
        pytest.param(
            "gtdb_vs_ncbi_r232_archaea.xlsx",
            GTDB_VS,
            "Phylum",
            ["Invalid Header", "Number of genomes", "Number of NCBI phyla", "List of NCBI phyla"],
            "could not extract rank",
            id="unparseable_first_header",
        ),
        pytest.param(
            "gtdb_vs_ncbi_r232_archaea.xlsx",
            GTDB_VS,
            "Phylum",
            ["GTDB R232 class", "Number of genomes", "Number of NCBI classes", "List of NCBI classes"],
            "does not match rank",
            id="gtdb_sheet_header_rank_mismatch",
        ),
        pytest.param(
            "ncbi_vs_gtdb_r232_bacteria.xlsx",
            NCBI_VS,
            "Genus",
            ["NCBI family", "Number of genomes", "Number of R232 families", "List of R232 families"],
            "does not match rank",
            id="ncbi_sheet_header_rank_mismatch",
        ),
        pytest.param(
            "gtdb_vs_ncbi_r232_archaea.xlsx",
            GTDB_VS,
            "Phylum",
            ["GTDB R232 phylum", "Number of genomes", "Number of NCBI phyla"],
            "unexpected columns",
            id="too_few_columns",
        ),
        pytest.param(
            "gtdb_vs_ncbi_r232_archaea.xlsx",
            GTDB_VS,
            "Phylum",
            ["GTDB R232 phylum", "Number of genomes", "Number of NCBI phyla", "List of NCBI phyla", "Extra"],
            "unexpected columns",
            id="too_many_columns",
        ),
        pytest.param(
            "gtdb_vs_ncbi_r232_archaea.xlsx",
            GTDB_VS,
            "Phylum",
            ["GTDB R220 phylum", "Number of genomes", "Number of NCBI phyla", "List of NCBI phyla"],
            "unexpected columns",
            id="wrong_release_in_header",
        ),
        pytest.param(
            "ncbi_vs_gtdb_r232_bacteria.xlsx",
            NCBI_VS,
            "Genus",
            ["NCBI genus", "Number of genomes", "Number of R232 genuses", "List of R232 genera"],
            "unexpected columns",
            id="wrong_plural_header",
        ),
        pytest.param(
            "gtdb_vs_ncbi_r232_archaea.xlsx",
            GTDB_VS,
            "Phylum",
            ["GTDB R232 phylum", "Number of NCBI phyla", "Number of genomes", "List of NCBI phyla"],
            "unexpected columns",
            id="swapped_column_order",
        ),
    ],
)
def test_load_workbook_rejects_invalid_xlsx_workbooks(
    tmp_path: Path,
    file_name: str,
    direction: str,
    sheet_name: str,
    headers: list[str],
    match: str,
) -> None:
    """Reject xlsx workbooks with empty sheets, invalid ranks, mismatched headers, or wrong column counts."""
    workbook_path = tmp_path / "232.0" / file_name
    workbook_path.parent.mkdir(parents=True, exist_ok=True)
    if not headers:
        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        ws.title = sheet_name
        wb.save(workbook_path)
    else:
        row_values = tuple(["p__Test"] + [1] * (len(headers) - 1))
        _write_sample_workbook(workbook_path, direction, sheets={sheet_name: (headers, [row_values])})

    with pytest.raises(ValueError, match=match):
        load_workbook(workbook_path, tmp_path / "out")


@pytest.mark.parametrize(
    ("direction", "kingdom", "expected_cols"),
    [
        pytest.param(
            GTDB_VS,
            ARCHAEA,
            ["gtdb_taxon", "n_genomes", "n_ncbi_taxa", "ncbi_taxon_list", "rank", "gtdb_release", "kingdom"],
            id="gtdb_vs_ncbi_archaea",
        ),
        pytest.param(
            NCBI_VS,
            BACTERIA,
            ["ncbi_taxon", "n_genomes", "n_gtdb_taxa", "gtdb_taxon_list", "rank", "gtdb_release", "kingdom"],
            id="ncbi_vs_gtdb_bacteria",
        ),
    ],
)
def test_load_workbook_local_extracts_all_sheets(
    tmp_path: Path,
    direction: str,
    kingdom: str,
    expected_cols: list[str],
) -> None:
    """Extract all 6 sheets from a local workbook into <output_dir>/<direction>/<file_name>/<rank>.csv."""
    file_name = f"{direction}_r232_{kingdom}.xlsx"
    input_file = _write_sample_workbook(tmp_path / "raw_data" / "232.0" / "auxillary_files" / file_name, direction)
    output_dir = tmp_path / "derived" / "232.0" / "auxillary_files"

    written = load_workbook(input_file, output_dir)

    assert len(written) == len(RANK_PLURALS)
    assert [Path(p).name for p in written] == [f"{rank}.csv" for rank in RANK_PLURALS]
    for path_str, rank in zip(written, RANK_PLURALS, strict=True):
        csv_path = Path(path_str)
        assert csv_path.parent == output_dir / direction / file_name
        with csv_path.open("r", encoding="utf-8", newline="") as fh:
            rows = list(csv.reader(fh, delimiter=",", quotechar='"', doublequote=True))
        assert rows[0] == expected_cols
        assert len(rows) == EXPECTED_CSV_ROW_COUNT
        assert rows[1][4:] == [rank, "232.0", kingdom]


def test_load_workbook_escapes_embedded_quotes_and_preserves_na_strings(tmp_path: Path) -> None:
    """Preserve literal NA strings on Excel import and double embedded quotes on CSV export."""
    assert dict(xsv_file_settings(XSV_CONFIG)) == {
        "sep": ",",
        "header": True,
        "index": False,
        "quoting": csv.QUOTE_MINIMAL,
        "quotechar": '"',
        "escapechar": None,
        "doublequote": True,
    }
    file_name = "gtdb_vs_ncbi_r232_archaea.xlsx"
    headers = expected_sheet_headers(GTDB_VS, "232", "species")
    input_file = _write_sample_workbook(
        tmp_path / "232.0" / file_name,
        GTDB_VS,
        sheets={"Species": (headers, [("NA", 12, 1, 's__"Candidatus" example 100.0%')])},
    )
    output_dir = tmp_path / "out"

    written = load_workbook(input_file, output_dir)

    raw_text = Path(written[0]).read_text(encoding="utf-8")
    assert '"s__""Candidatus"" example 100.0%"' in raw_text
    with Path(written[0]).open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.reader(fh, delimiter=",", quotechar='"', doublequote=True))
    assert rows[1][0] == "NA"
    assert rows[1][3] == 's__"Candidatus" example 100.0%'


def test_load_workbook_explicit_release_override_and_validation(tmp_path: Path) -> None:
    """Accept a valid explicit release override and reject an invalid or mismatched one."""
    file_name = "gtdb_vs_ncbi_r232_archaea.xlsx"
    input_file = _write_sample_workbook(tmp_path / "no_release_in_path" / file_name, GTDB_VS)
    output_dir = tmp_path / "out"

    written = load_workbook(input_file, output_dir, release="232.1")
    assert len(written) == len(RANK_PLURALS)
    with Path(written[0]).open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.reader(fh, delimiter=","))
    assert rows[1][5] == "232.1"

    with pytest.raises(ValueError, match="does not match expected pattern"):
        load_workbook(input_file, output_dir, release="r232")


def test_load_workbook_s3_roundtrip_with_moto(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    s3_moto_endpoint: str,
) -> None:
    """Read an Excel workbook from S3 and write extracted CSVs to S3 via fsspec."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    s3 = boto3.client("s3", endpoint_url=s3_moto_endpoint)
    bucket = "gtdb-test-bucket"
    s3.create_bucket(Bucket=bucket)

    file_name = "gtdb_vs_ncbi_r232_archaea.xlsx"
    local_xlsx = _write_sample_workbook(tmp_path / file_name, GTDB_VS)
    s3_key = f"refdata/datasets/gtdb/raw_data/232.0/auxillary_files/{file_name}"
    s3.upload_file(str(local_xlsx), bucket, s3_key)

    storage_opts = {
        "key": "testing",
        "secret": "testing",
        "client_kwargs": {"endpoint_url": s3_moto_endpoint},
    }
    written = process_directory(
        f"s3://{bucket}/refdata/datasets/gtdb/raw_data/232.0/auxillary_files",
        f"s3://{bucket}/refdata/datasets/gtdb/derived/232.0/auxillary_files",
        storage_options=storage_opts,
    )

    assert len(written) == len(RANK_PLURALS)
    assert all(
        p.startswith(f"s3://{bucket}/refdata/datasets/gtdb/derived/232.0/auxillary_files/{GTDB_VS}/{file_name}/")
        for p in written
    )
    phylum_obj = s3.get_object(
        Bucket=bucket,
        Key=f"refdata/datasets/gtdb/derived/232.0/auxillary_files/{GTDB_VS}/{file_name}/phylum.csv",
    )
    lines = phylum_obj["Body"].read().decode("utf-8").splitlines()
    assert lines[0] == "gtdb_taxon,n_genomes,n_ncbi_taxa,ncbi_taxon_list,rank,gtdb_release,kingdom"
    assert lines[1].endswith(",phylum,232.0,archaea")


def test_cli_processes_input_dir_with_default_glob(tmp_path: Path) -> None:
    """Run CLI against a local directory with default *.xlsx glob and ignore non-xlsx files."""
    input_dir = tmp_path / "232.0" / "auxillary_files"
    output_dir = tmp_path / "out"
    _write_sample_workbook(input_dir / "gtdb_vs_ncbi_r232_archaea.xlsx", GTDB_VS)
    _write_sample_workbook(input_dir / "ncbi_vs_gtdb_r232_bacteria.xlsx", NCBI_VS)
    (input_dir / "README.txt").write_text("ignore me", encoding="utf-8")

    written = cli.run(["--input-dir", str(input_dir), "--output-dir", str(output_dir)])

    assert len(written) == len(RANK_PLURALS) * 2
    assert sorted(p.name for p in output_dir.iterdir()) == [GTDB_VS, NCBI_VS]
    assert (output_dir / GTDB_VS / "gtdb_vs_ncbi_r232_archaea.xlsx" / "phylum.csv").is_file()
    assert (output_dir / NCBI_VS / "ncbi_vs_gtdb_r232_bacteria.xlsx" / "species.csv").is_file()


def test_settings_accepts_s3_output_dir_and_rejects_unknown_protocol(tmp_path: Path) -> None:
    """Validate GtdbNcbiXlsSettings with S3 output URL and reject unknown fsspec protocols."""
    settings = GtdbNcbiXlsSettings(
        input_dir=str(tmp_path),
        output_dir="s3://cdm-lake/tenant-general-warehouse/refdata/datasets/gtdb/derived/232.0/",
    )  # pyright: ignore[reportCallIssue]
    assert settings.file_glob == "*.xlsx"
    assert settings.output_dir == "s3://cdm-lake/tenant-general-warehouse/refdata/datasets/gtdb/derived/232.0"

    with pytest.raises(ValidationError):
        GtdbNcbiXlsSettings(input_dir=str(tmp_path), output_dir="unknownproto://bucket/out")  # pyright: ignore[reportCallIssue]


def test_check_output_dir_handles_non_string_and_local_path(tmp_path: Path) -> None:
    """Return non-string/non-Path values unchanged and create local Path output directories."""
    assert check_output_dir(NON_PATH_SENTINEL) == NON_PATH_SENTINEL
    target = tmp_path / "created_dir"
    assert check_output_dir(target) == str(target.resolve())
    assert target.is_dir()


@pytest.mark.parametrize(
    ("schema_name", "direction", "expected_headers"),
    [
        pytest.param(
            "gtdb_vs_ncbi.schema.json",
            GTDB_VS,
            ["gtdb_taxon", "n_genomes", "n_ncbi_taxa", "ncbi_taxon_list", "rank", "gtdb_release", "kingdom"],
            id="gtdb_vs_ncbi_schema",
        ),
        pytest.param(
            "ncbi_vs_gtdb.schema.json",
            NCBI_VS,
            ["ncbi_taxon", "n_genomes", "n_gtdb_taxa", "gtdb_taxon_list", "rank", "gtdb_release", "kingdom"],
            id="ncbi_vs_gtdb_schema",
        ),
    ],
)
def test_bundled_gtdb_vs_schemas_validate_dereference_and_match_csv_output(
    tmp_path: Path,
    schema_name: str,
    direction: str,
    expected_headers: list[str],
) -> None:
    """Load bundled GTDB comparison schema via relative $ref and validate extracted Excel CSV rows."""
    schema_path = Path(str(importlib.resources.files("cdm_data_loaders.schemas.gtdb").joinpath(schema_name)))
    validated = ValidatedXsvSchema.from_file(schema_path)

    assert validated.headers == expected_headers
    assert validated.xsv_config.has_header_line is True
    assert validated.xsv_config.delimiter == ","
    assert validated.xsv_config.quote == '"'
    assert validated.xsv_config.escape is None
    assert validated.xsv_config.no_quoting is False

    file_name = f"{direction}_r232_archaea.xlsx"
    workbook = _write_sample_workbook(tmp_path / "232.0" / file_name, direction)
    written = load_workbook(workbook, tmp_path / "out")

    validator = Draft202012Validator(validated.qsv_schema)
    with Path(written[0]).open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh, delimiter=",", quotechar='"', doublequote=True)
        for row in reader:
            typed_row = {
                **row,
                "n_genomes": int(row["n_genomes"]),
                **({k: int(row[k]) for k in ("n_ncbi_taxa", "n_gtdb_taxa") if k in row}),
            }
            validator.validate(typed_row)


EXCEL_VALIDATED_COLS: Final[dict[str, tuple[str, str, str, str]]] = {
    GTDB_VS_NCBI_TABLE: ("gtdb_taxon", "n_genomes", "n_ncbi_taxa", "ncbi_taxon_list"),
    NCBI_VS_GTDB_TABLE: ("ncbi_taxon", "n_genomes", "n_gtdb_taxa", "gtdb_taxon_list"),
}


def _xlsx_rows_from_dicts(
    direction: str,
    rows: list[dict[str, Any]],
) -> list[tuple[Any, Any, Any, Any]]:
    """Extract the four worksheet columns from generated GTDB/NCBI comparison row dicts."""
    table_name = GTDB_VS_NCBI_TABLE if direction == GTDB_VS else NCBI_VS_GTDB_TABLE
    cols = EXCEL_VALIDATED_COLS[table_name]
    return [tuple(row[col] if isinstance(row[col], int) else format_xsv_cell(row[col]) for col in cols) for row in rows]


def test_load_workbook_header_only_and_blank_rows_with_qsv(tmp_path: Path, qsv_cmd: str) -> None:
    """Header-only sheets produce 0 validated data rows and blank Excel rows are filtered out by qsv."""
    validated = load_gtdb_validated_schema(GTDB_VS_NCBI_TABLE)
    headers = expected_sheet_headers(GTDB_VS, "232", "phylum")

    header_only_xlsx = _write_sample_workbook(
        tmp_path / "header_only" / "232.0" / "gtdb_vs_ncbi_r232_archaea.xlsx",
        GTDB_VS,
        sheets={"Phylum": (headers, [])},
    )
    written_empty = load_workbook(header_only_xlsx, tmp_path / "out_empty")
    assert Path(written_empty[0]).read_text(encoding="utf-8").splitlines() == [
        "gtdb_taxon,n_genomes,n_ncbi_taxa,ncbi_taxon_list,rank,gtdb_release,kingdom"
    ]
    empty_work = XsvWorkPaths.create(qsv_cmd=qsv_cmd, validated_schema=validated, work_dir=tmp_path / "work_empty")
    empty_outcome = stage_and_validate_local_xsv(
        Path(written_empty[0]),
        "gtdb_vs_ncbi/phylum_empty.csv",
        empty_work,
        prefix=GTDB_VS_NCBI_TABLE,
    )
    assert empty_outcome.errors == []
    assert empty_outcome.validated_file_path is not None
    assert read_validated_csv_rows(empty_outcome.validated_file_path) == []

    blank_row_xlsx = _write_sample_workbook(
        tmp_path / "with_blank" / "232.0" / "gtdb_vs_ncbi_r232_archaea.xlsx",
        GTDB_VS,
        sheets={
            "Phylum": (
                headers,
                [
                    RANK_SAMPLES["Phylum"],
                    ("", "", "", ""),
                    ("p__Second", 10, 1, "p__Second 100.0%"),
                ],
            )
        },
    )
    written_blank = load_workbook(blank_row_xlsx, tmp_path / "out_blank")
    expected_raw_row_count = 3
    assert len(read_validated_csv_rows(Path(written_blank[0]))) == expected_raw_row_count
    blank_work = XsvWorkPaths.create(qsv_cmd=qsv_cmd, validated_schema=validated, work_dir=tmp_path / "work_blank")
    blank_outcome = stage_and_validate_local_xsv(
        Path(written_blank[0]),
        "gtdb_vs_ncbi/phylum_blank.csv",
        blank_work,
        prefix=GTDB_VS_NCBI_TABLE,
    )
    assert blank_outcome.validated_file_path is not None
    surviving = read_validated_csv_rows(blank_outcome.validated_file_path)
    assert [row["gtdb_taxon"] for row in surviving] == [RANK_SAMPLES["Phylum"][0], "p__Second"]
    assert len(blank_outcome.errors) >= 1


@pytest.mark.pbt
@pytest.mark.parametrize(
    ("direction", "table_name", "kingdom"),
    [
        pytest.param(GTDB_VS, GTDB_VS_NCBI_TABLE, ARCHAEA, id="gtdb_vs_ncbi_archaea"),
        pytest.param(NCBI_VS, NCBI_VS_GTDB_TABLE, BACTERIA, id="ncbi_vs_gtdb_bacteria"),
    ],
)
@settings(
    max_examples=6, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow]
)
@given(data=st.data())
def test_xlsx_hypothesis_mixed_valid_and_invalid_rows_filtered_by_qsv(
    direction: str,
    table_name: str,
    kingdom: str,
    data: st.DataObject,
    qsv_cmd: str,
    tmp_path: Path,
) -> None:
    """Excel workbooks with mixed Hypothesis valid and invalid rows pass Excel parsing and filter invalid rows in qsv."""
    validated = load_gtdb_validated_schema(table_name)
    excel_cols = EXCEL_VALIDATED_COLS[table_name]
    id_col = excel_cols[0]

    valid_rows = data.draw(st.lists(valid_row_strategy(table_name, validated_schema=validated), min_size=1, max_size=3))
    expected_ids: list[str] = []
    for idx, row in enumerate(valid_rows):
        marker = f"p__VALID_XLSX_{idx}"
        row[id_col] = marker
        expected_ids.append(marker)

    invalid_pairs = data.draw(
        st.lists(
            invalid_row_strategy(
                table_name,
                validated_schema=validated,
                target_columns=excel_cols,
                allow_float_in_int=False,
            ),
            min_size=1,
            max_size=3,
        )
    )
    invalid_rows = [row for _, row in invalid_pairs]
    all_rows = _xlsx_rows_from_dicts(direction, [*valid_rows, *invalid_rows])

    workbook = _write_sample_workbook(
        tmp_path / "232.0" / f"{direction}_r232_{kingdom}.xlsx",
        direction,
        sheets={"Phylum": (expected_sheet_headers(direction, "232", "phylum"), all_rows)},
    )
    written = load_workbook(workbook, tmp_path / "extracted")
    assert len(written) == 1
    assert len(read_validated_csv_rows(Path(written[0]))) == len(all_rows)

    work_dir = tmp_path / "work"
    work_paths = XsvWorkPaths.create(qsv_cmd=qsv_cmd, validated_schema=validated, work_dir=work_dir)
    outcome = stage_and_validate_local_xsv(
        Path(written[0]),
        f"{table_name}/phylum.csv",
        work_paths,
        prefix=table_name,
    )

    assert outcome.validated_file_path is not None
    surviving = read_validated_csv_rows(outcome.validated_file_path)
    assert [row[id_col] for row in surviving] == expected_ids
    assert len(outcome.errors) >= 1


@pytest.mark.pbt
@pytest.mark.parametrize(
    ("direction", "table_name", "kingdom"),
    [
        pytest.param(GTDB_VS, GTDB_VS_NCBI_TABLE, ARCHAEA, id="gtdb_vs_ncbi_archaea"),
        pytest.param(NCBI_VS, NCBI_VS_GTDB_TABLE, BACTERIA, id="ncbi_vs_gtdb_bacteria"),
    ],
)
@settings(
    max_examples=5, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow]
)
@given(data=st.data())
def test_xlsx_hypothesis_all_invalid_rows_rejected_by_qsv(
    direction: str,
    table_name: str,
    kingdom: str,
    data: st.DataObject,
    qsv_cmd: str,
    tmp_path: Path,
) -> None:
    """Excel workbooks containing only Hypothesis invalid rows (including float-in-int) yield no qsv output."""
    validated = load_gtdb_validated_schema(table_name)
    excel_cols = EXCEL_VALIDATED_COLS[table_name]
    invalid_pairs = data.draw(
        st.lists(
            invalid_row_strategy(
                table_name,
                validated_schema=validated,
                target_columns=excel_cols,
                allow_float_in_int=True,
            ),
            min_size=1,
            max_size=3,
        )
    )
    invalid_rows = _xlsx_rows_from_dicts(direction, [row for _, row in invalid_pairs])

    workbook = _write_sample_workbook(
        tmp_path / "232.0" / f"{direction}_r232_{kingdom}.xlsx",
        direction,
        sheets={"Phylum": (expected_sheet_headers(direction, "232", "phylum"), invalid_rows)},
    )
    written = load_workbook(workbook, tmp_path / "extracted")
    assert len(written) == 1

    work_paths = XsvWorkPaths.create(qsv_cmd=qsv_cmd, validated_schema=validated, work_dir=tmp_path / "work")
    outcome = stage_and_validate_local_xsv(
        Path(written[0]),
        f"{table_name}/phylum.csv",
        work_paths,
        prefix=table_name,
    )

    assert outcome.validated_file_path is None
    assert len(outcome.errors) >= 1


def test_cli_e2e_x_vs_y_output_matches_expected_structure_and_validates_with_qsv(
    tmp_path: Path,
    test_data_dir: Path,
    qsv_cmd: str,
) -> None:
    """Run gtdb_ncbi_xls CLI against tracked x_vs_y_samples workbooks and validate extracted CSVs via qsv."""
    samples_dir = test_data_dir / "gtdb" / "x_vs_y_samples"
    staged_input = tmp_path / "staged_input"
    staged_input.mkdir(parents=True, exist_ok=True)
    tracked_workbooks = (
        ("gtdb_vs_ncbi_r232_archaea.xlsx", GTDB_VS, ARCHAEA, GTDB_VS_NCBI_TABLE, "p__Pseudomonadota"),
        ("ncbi_vs_gtdb_r232_bacteria.xlsx", NCBI_VS, BACTERIA, NCBI_VS_GTDB_TABLE, "p__Pseudomonadota"),
    )
    for filename, _, _, _, _ in tracked_workbooks:
        shutil.copy2(samples_dir / filename, staged_input / filename)

    output_dir = tmp_path / "test_output"
    written = cli.run(
        [
            "--input-dir",
            str(staged_input),
            "--output-dir",
            str(output_dir),
            "--release",
            "232.0",
        ]
    )

    expected_files = sorted(
        Path(direction) / filename / f"{rank}.csv"
        for filename, direction, _, _, _ in tracked_workbooks
        for rank in RANK_PLURALS
    )
    actual_files = sorted(p.relative_to(output_dir) for p in output_dir.rglob("*") if p.is_file())
    assert len(written) == len(expected_files)
    assert actual_files == expected_files

    schemas = {
        GTDB_VS_NCBI_TABLE: load_gtdb_validated_schema(GTDB_VS_NCBI_TABLE),
        NCBI_VS_GTDB_TABLE: load_gtdb_validated_schema(NCBI_VS_GTDB_TABLE),
    }
    expected_headers_by_dir = {
        GTDB_VS: ["gtdb_taxon", "n_genomes", "n_ncbi_taxa", "ncbi_taxon_list", "rank", "gtdb_release", "kingdom"],
        NCBI_VS: ["ncbi_taxon", "n_genomes", "n_gtdb_taxa", "gtdb_taxon_list", "rank", "gtdb_release", "kingdom"],
    }

    for filename, direction, kingdom, table_name, expected_first_phylum in tracked_workbooks:
        wb = openpyxl.load_workbook(staged_input / filename, read_only=True)
        try:
            sheet_row_counts = {sheet.lower(): wb[sheet].max_row - 1 for sheet in wb.sheetnames}
        finally:
            wb.close()

        for rank in RANK_PLURALS:
            csv_path = output_dir / direction / filename / f"{rank}.csv"
            with csv_path.open("r", encoding="utf-8", newline="") as fh:
                rows = list(csv.reader(fh, delimiter=",", quotechar='"', doublequote=True))
            assert rows[0] == expected_headers_by_dir[direction]
            assert len(rows) - 1 == sheet_row_counts[rank]
            assert all(row[4:] == [rank, "232.0", kingdom] for row in rows[1:])
            if rank == "phylum":
                assert rows[1][0] == expected_first_phylum

            work_paths = XsvWorkPaths.create(
                qsv_cmd=qsv_cmd,
                validated_schema=schemas[table_name],
                work_dir=tmp_path / "work" / filename / rank,
            )
            outcome = stage_and_validate_local_xsv(
                csv_path,
                f"{table_name}/{filename}/{rank}.csv",
                work_paths,
                prefix=table_name,
            )
            assert outcome.errors == []
            assert outcome.validated_file_path is not None
