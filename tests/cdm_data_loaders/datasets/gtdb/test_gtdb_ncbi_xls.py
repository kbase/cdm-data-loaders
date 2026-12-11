"""Tests for GTDB <==> NCBI Excel spreadsheet preprocessing and bundled JSON Schemas."""

import csv
import importlib.resources
from pathlib import Path
from typing import Any, Final

import boto3
import pandas as pd
import pyarrow as pa
import pytest
from jsonschema import Draft202012Validator
from pydantic import ValidationError

from cdm_data_loaders.cli.gtdb_ncbi_xls import GtdbNcbiXlsSettings, cli
from cdm_data_loaders.converters.facades.jsonschema_to_pyarrow import convert_xsv_schema_to_pyarrow
from cdm_data_loaders.core.path_fields import check_output_dir
from cdm_data_loaders.datasets.gtdb.gtdb_ncbi_xls import (
    ARCHAEA,
    BACTERIA,
    GTDB_VS,
    HEADER_PATTERNS,
    NCBI_VS,
    RANK_PLURALS,
    XSV_CONFIG,
    WorkbookMetadata,
    _validate_sheet_columns,
    _validate_sheet_rank,
    expected_sheet_headers,
    extract_release_from_path,
    load_workbook,
    parse_workbook_filename,
    process_directory,
)
from cdm_data_loaders.parsers.excel import xsv_file_settings
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema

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
    ("sheet", "header", "direction", "match"),
    [
        pytest.param("Domain", "GTDB R232 domain", GTDB_VS, "unsupported sheet rank", id="unsupported_sheet_rank"),
        pytest.param("Phylum", "Invalid Header", GTDB_VS, "could not extract rank", id="unparseable_header"),
        pytest.param("Phylum", "GTDB R232 class", GTDB_VS, "does not match rank", id="sheet_header_mismatch"),
        pytest.param("Genus", "NCBI family", NCBI_VS, "does not match rank", id="ncbi_sheet_header_mismatch"),
    ],
)
def test_validate_sheet_rank_invalid(sheet: str, header: str, direction: str, match: str) -> None:
    """Raise ValueError when a sheet name or first column header fails rank validation."""
    with pytest.raises(ValueError, match=match):
        _validate_sheet_rank(sheet, header, HEADER_PATTERNS[direction], "test.xlsx")


@pytest.mark.parametrize(
    ("sheet", "columns", "direction", "match"),
    [
        pytest.param("Phylum", [], GTDB_VS, "has no columns", id="empty_columns"),
        pytest.param(
            "Phylum",
            ["GTDB R232 phylum", "Number of genomes", "Number of NCBI phyla"],
            GTDB_VS,
            "unexpected columns",
            id="too_few_columns",
        ),
        pytest.param(
            "Phylum",
            ["GTDB R232 phylum", "Number of genomes", "Number of NCBI phyla", "List of NCBI phyla", "Extra"],
            GTDB_VS,
            "unexpected columns",
            id="too_many_columns",
        ),
        pytest.param(
            "Phylum",
            ["GTDB R220 phylum", "Number of genomes", "Number of NCBI phyla", "List of NCBI phyla"],
            GTDB_VS,
            "unexpected columns",
            id="wrong_release_in_header",
        ),
        pytest.param(
            "Genus",
            ["NCBI genus", "Number of genomes", "Number of R232 genuses", "List of R232 genera"],
            NCBI_VS,
            "unexpected columns",
            id="wrong_plural_header",
        ),
    ],
)
def test_validate_sheet_columns_invalid(sheet: str, columns: list[str], direction: str, match: str) -> None:
    """Raise ValueError when sheet columns have wrong count, release, or header names."""
    with pytest.raises(ValueError, match=match):
        _validate_sheet_columns(sheet, columns, direction, "232", "test.xlsx")


@pytest.mark.parametrize(
    ("direction", "kingdom", "expected_cols"),
    [
        pytest.param(
            GTDB_VS,
            ARCHAEA,
            ["gtdb_taxon", "n_genomes", "n_ncbi_taxa", "ncbi_taxon_list", "rank", "release", "kingdom"],
            id="gtdb_vs_ncbi_archaea",
        ),
        pytest.param(
            NCBI_VS,
            BACTERIA,
            ["ncbi_taxon", "n_genomes", "n_gtdb_taxa", "gtdb_taxon_list", "rank", "release", "kingdom"],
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
    """Extract all 6 sheets from a local workbook into <output_dir>/<file_name>/<rank>.csv."""
    file_name = f"{direction}_r232_{kingdom}.xlsx"
    input_file = _write_sample_workbook(tmp_path / "raw_data" / "232.0" / "auxillary_files" / file_name, direction)
    output_dir = tmp_path / "derived" / "232.0" / "auxillary_files"

    written = load_workbook(input_file, output_dir)

    assert len(written) == len(RANK_PLURALS)
    assert [Path(p).name for p in written] == [f"{rank}.csv" for rank in RANK_PLURALS]
    for path_str, rank in zip(written, RANK_PLURALS, strict=True):
        csv_path = Path(path_str)
        assert csv_path.parent == output_dir / file_name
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
        p.startswith(f"s3://{bucket}/refdata/datasets/gtdb/derived/232.0/auxillary_files/{file_name}/") for p in written
    )
    phylum_obj = s3.get_object(
        Bucket=bucket,
        Key=f"refdata/datasets/gtdb/derived/232.0/auxillary_files/{file_name}/phylum.csv",
    )
    lines = phylum_obj["Body"].read().decode("utf-8").splitlines()
    assert lines[0] == "gtdb_taxon,n_genomes,n_ncbi_taxa,ncbi_taxon_list,rank,release,kingdom"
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
    assert (output_dir / "gtdb_vs_ncbi_r232_archaea.xlsx" / "phylum.csv").is_file()
    assert (output_dir / "ncbi_vs_gtdb_r232_bacteria.xlsx" / "species.csv").is_file()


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
    ("schema_name", "direction", "expected_fields"),
    [
        pytest.param(
            "gtdb_vs_ncbi.schema.json",
            GTDB_VS,
            {
                "gtdb_taxon": pa.string(),
                "n_genomes": pa.int64(),
                "n_ncbi_taxa": pa.int64(),
                "ncbi_taxon_list": pa.string(),
                "rank": pa.string(),
                "release": pa.string(),
                "kingdom": pa.string(),
            },
            id="gtdb_vs_ncbi_schema",
        ),
        pytest.param(
            "ncbi_vs_gtdb.schema.json",
            NCBI_VS,
            {
                "ncbi_taxon": pa.string(),
                "n_genomes": pa.int64(),
                "n_gtdb_taxa": pa.int64(),
                "gtdb_taxon_list": pa.string(),
                "rank": pa.string(),
                "release": pa.string(),
                "kingdom": pa.string(),
            },
            id="ncbi_vs_gtdb_schema",
        ),
    ],
)
def test_bundled_gtdb_vs_schemas_validate_dereference_and_match_csv_output(
    tmp_path: Path,
    schema_name: str,
    direction: str,
    expected_fields: dict[str, pa.DataType],
) -> None:
    """Load bundled GTDB comparison schema via relative $ref, convert to PyArrow, and validate extracted CSV rows."""
    schema_path = Path(str(importlib.resources.files("cdm_data_loaders.schemas.gtdb").joinpath(schema_name)))
    validated = ValidatedXsvSchema.from_file(schema_path)

    assert validated.headers == list(expected_fields)
    assert validated.xsv_config.has_header_line is True
    assert validated.xsv_config.delimiter == ","
    assert validated.xsv_config.quote == '"'
    assert validated.xsv_config.escape is None
    assert validated.xsv_config.no_quoting is False

    arrow_schema = convert_xsv_schema_to_pyarrow(validated)
    assert {field.name: field.type for field in arrow_schema} == expected_fields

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


def test_cli_e2e_x_vs_y_output_matches_derived_fixtures(tmp_path: Path) -> None:
    """Run gtdb_ncbi_xls CLI against tests/data/gtdb/x_vs_y and assert output matches x_vs_y_samples_derived_xsv byte-for-byte."""
    gtdb_data_dir = Path(__file__).resolve().parents[3] / "data" / "gtdb"
    input_dir = gtdb_data_dir / "x_vs_y_samples"
    expected_dir = gtdb_data_dir / "x_vs_y_samples_derived_xsv"
    output_dir = tmp_path / "x_vs_y_derived"

    written = cli.run(
        [
            "--input-dir",
            str(input_dir),
            "--output-dir",
            str(output_dir),
            "--release",
            "232.0",
        ]
    )

    expected_files = sorted(p.relative_to(expected_dir) for p in expected_dir.rglob("*") if p.is_file())
    actual_files = sorted(p.relative_to(output_dir) for p in output_dir.rglob("*") if p.is_file())

    assert len(written) == len(expected_files)
    assert actual_files == expected_files
    for rel_path in expected_files:
        assert (output_dir / rel_path).read_bytes() == (expected_dir / rel_path).read_bytes(), f"Mismatch in {rel_path}"
