"""End-to-end tests for the GTDB release wrapper pipeline against DuckDB."""

import functools
import gzip
from pathlib import Path
from typing import Final

import boto3
import pandas as pd
import pytest

import cdm_data_loaders.pipelines.xsv.pipeline as xsv_pipeline_module
from cdm_data_loaders.datasets.gtdb.gtdb_ncbi_xls import GTDB_VS, NCBI_VS, expected_sheet_headers
from cdm_data_loaders.pipelines.presets.gtdb import GTDB_PIPELINE_NAME
from cdm_data_loaders.pipelines.presets.gtdb_release import (
    AUXILLARY_FILES_DIR,
    DERIVED_DIR_NAME,
    GtdbReleaseSettings,
    run_gtdb_release_pipeline,
)
from cdm_data_loaders.schemas.gtdb.schema import (
    GTDB_VS_NCBI_TABLE,
    NCBI_VS_GTDB_TABLE,
)
from tests.helpers.cli_assertions import make_cts_settings
from tests.helpers.paths_and_constants import LOCAL_FS, TEST_DATA_DIR
from tests.helpers.table_readers import fetch_all_duckdb, run_with_duckdb_pipeline

GTDB_TEST_DATA_DIR: Final[Path] = TEST_DATA_DIR / "gtdb"


def _read_single_row(src: Path, *, has_header_line: bool, row_index: int = 0) -> str:
    """Read header (if present) plus data row ``row_index`` from ``src``."""
    lines = src.read_text(encoding="utf-8").splitlines(keepends=True)
    offset = 1 if has_header_line else 0
    selected = lines[offset + row_index]
    return f"{lines[0]}{selected}" if has_header_line else selected


def _write_comparison_workbook(
    dest: Path,
    direction: str,
    sheet_name: str,
    row: tuple[str, int, int, str],
    major_release: str = "232",
) -> None:
    """Create a single-sheet GTDB/NCBI comparison Excel workbook at ``dest``."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    headers = expected_sheet_headers(direction, major_release, sheet_name.lower())
    with pd.ExcelWriter(dest, engine="openpyxl") as writer:
        pd.DataFrame([row], columns=headers).to_excel(writer, sheet_name=sheet_name, index=False)


def _populate_synthetic_release_dir(release_dir: Path) -> None:
    """Create a synthetic GTDB ``232.0`` release tree with gzipped TSVs and four Excel workbooks."""
    release_dir.mkdir(parents=True, exist_ok=True)

    metadata_src = GTDB_TEST_DATA_DIR / "gtdb_metadata" / "raw" / "all_metadata_r232.tsv"
    ar_meta = _read_single_row(
        metadata_src,
        has_header_line=True,
        row_index=11,
    )
    with gzip.open(release_dir / "ar53_metadata_r232.tsv.gz", "wt", encoding="utf-8") as fh:
        fh.write(ar_meta)

    bac_meta = _read_single_row(
        metadata_src,
        has_header_line=True,
        row_index=6,
    )
    with gzip.open(release_dir / "bac120_metadata_r232.tsv.gz", "wt", encoding="utf-8") as fh:
        fh.write(bac_meta)

    ar_tax = _read_single_row(
        GTDB_TEST_DATA_DIR / "gtdb_taxonomy" / "raw" / "all_taxonomy_r232.tsv",
        has_header_line=False,
        row_index=0,
    )
    with gzip.open(release_dir / "ar53_taxonomy_r232.tsv.gz", "wt", encoding="utf-8") as fh:
        fh.write(ar_tax)

    bac_tax = _read_single_row(
        GTDB_TEST_DATA_DIR / "gtdb_taxonomy" / "raw" / "all_taxonomy_r232.tsv",
        has_header_line=False,
        row_index=2,
    )
    with gzip.open(release_dir / "bac120_taxonomy_r232.tsv.gz", "wt", encoding="utf-8") as fh:
        fh.write(bac_tax)

    # unrelated top-level files from a real GTDB release that must be ignored
    (release_dir / "MD5SUM").write_text("deadbeef\n", encoding="utf-8")
    (release_dir / "ar53_r232.tree").write_text("();\n", encoding="utf-8")

    aux_dir = release_dir / AUXILLARY_FILES_DIR
    _write_comparison_workbook(
        aux_dir / "gtdb_vs_ncbi_r232_archaea.xlsx",
        GTDB_VS,
        "Class",
        (
            "c__Acidimicrobiia",
            8,
            3,
            (
                "c__Nitrososphaeria(p__Nitrososphaerota) 62.5%, "
                "c__(p__Methanobacteriota) 25.0%, "
                "c__Candidatus Poseidoniia(p__Thermoplasmatota) 12.5%"
            ),
        ),
    )
    _write_comparison_workbook(
        aux_dir / "gtdb_vs_ncbi_r232_bacteria.xlsx",
        GTDB_VS,
        "Class",
        ("c__2-12-FULL-45-22", 2, 1, "c__(p__) 100.0%"),
    )
    _write_comparison_workbook(
        aux_dir / "ncbi_vs_gtdb_r232_archaea.xlsx",
        NCBI_VS,
        "Class",
        (
            "c__Candidatus Heimdallarchaeia (ex Rinke et al. 2021) (nom. nud.)",
            2,
            1,
            "c__Heimdallarchaeia(p__Asgardarchaeota) 100.0%",
        ),
    )
    _write_comparison_workbook(
        aux_dir / "ncbi_vs_gtdb_r232_bacteria.xlsx",
        NCBI_VS,
        "Class",
        (
            "c__Acidimicrobiia",
            5579,
            2,
            "c__Acidimicrobiia 99.03%, c__Vicinamibacteria(p__Acidobacteriota) 0.23%",
        ),
    )


def _assert_loaded_tables_and_derived_files(pipeline: object, output_dir: Path) -> None:
    """Assert all four GTDB tables in DuckDB and persisted ``derived/`` CSVs match expectations."""
    assert fetch_all_duckdb(
        pipeline,
        "SELECT accession, gtdb_representative, ncbi_taxid, gtdb_release FROM gtdb_metadata ORDER BY accession",
    ) == [
        ("ncbi.assembly:GCA_001919175.1", False, "NCBITaxon:1805092", "232.0"),
        ("ncbi.assembly:GCF_905068175.1", False, "NCBITaxon:287", "232.0"),
    ]
    assert fetch_all_duckdb(
        pipeline,
        "SELECT ncbi_id, gtdb_id, gtdb_release FROM gtdb_taxonomy ORDER BY ncbi_id",
    ) == [
        (
            "ncbi.assembly:GCA_038732095.1",
            (
                "gtdb:d__Archaea;p__Thermoproteota;c__Thermoprotei_A;"
                "o__Sulfolobales;f__Sulfolobaceae;g__Metallosphaera;"
                "s__Metallosphaera sedula"
            ),
            "232.0",
        ),
        (
            "ncbi.assembly:GCF_051534235.12",
            (
                "gtdb:d__Bacteria;p__Pseudomonadota;c__Gammaproteobacteria;"
                "o__Enterobacterales;f__Enterobacteriaceae;g__Escherichia;"
                "s__Escherichia coli"
            ),
            "232.0",
        ),
    ]
    assert fetch_all_duckdb(
        pipeline,
        "SELECT gtdb_taxon, rank, gtdb_release, kingdom FROM gtdb_vs_ncbi ORDER BY kingdom",
    ) == [
        ("gtdb:c__Acidimicrobiia", "class", "232.0", "archaea"),
        ("gtdb:c__2-12-FULL-45-22", "class", "232.0", "bacteria"),
    ]
    assert fetch_all_duckdb(
        pipeline,
        "SELECT ncbi_taxon, rank, gtdb_release, kingdom FROM ncbi_vs_gtdb ORDER BY kingdom",
    ) == [
        ("Candidatus Heimdallarchaeia (ex Rinke et al. 2021) (nom. nud.)", "class", "232.0", "archaea"),
        ("Acidimicrobiia", "class", "232.0", "bacteria"),
    ]
    assert "_rejected" not in pipeline.default_schema.tables  # type: ignore[attr-defined]

    derived_dir = output_dir / DERIVED_DIR_NAME
    expected_csvs = [
        derived_dir / GTDB_VS_NCBI_TABLE / "gtdb_vs_ncbi_r232_archaea.xlsx" / "class.csv",
        derived_dir / GTDB_VS_NCBI_TABLE / "gtdb_vs_ncbi_r232_bacteria.xlsx" / "class.csv",
        derived_dir / NCBI_VS_GTDB_TABLE / "ncbi_vs_gtdb_r232_archaea.xlsx" / "class.csv",
        derived_dir / NCBI_VS_GTDB_TABLE / "ncbi_vs_gtdb_r232_bacteria.xlsx" / "class.csv",
    ]
    for csv_path in expected_csvs:
        assert csv_path.is_file()


@pytest.mark.usefixtures("qsv_cmd")
def test_run_gtdb_release_pipeline_local_duckdb_and_derived_output(tmp_path: Path) -> None:
    """``run_gtdb_release_pipeline`` loads all four GTDB tables and persists ``<output_dir>/derived/``."""
    release_dir = tmp_path / "r232" / "232.0"
    _populate_synthetic_release_dir(release_dir)

    settings = make_cts_settings(
        GtdbReleaseSettings,
        tmp_path,
        input_dir=str(release_dir),
        destination=LOCAL_FS,
    )

    load_info = run_with_duckdb_pipeline(
        tmp_path,
        xsv_pipeline_module,
        functools.partial(run_gtdb_release_pipeline, settings),
        expected_pipeline_name=GTDB_PIPELINE_NAME,
        expected_dataset_name=GTDB_PIPELINE_NAME,
        pipeline_name_prefix="gtdb_release_local",
    )
    _assert_loaded_tables_and_derived_files(load_info.pipeline, settings.output_dir)


@pytest.mark.s3
@pytest.mark.usefixtures("qsv_cmd")
def test_run_gtdb_release_pipeline_s3_input_end_to_end(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    s3_moto_endpoint: str,
) -> None:
    """``run_gtdb_release_pipeline`` ingests a GTDB release from S3 and persists local ``derived/`` CSVs."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("AWS_ENDPOINT_URL", s3_moto_endpoint)

    release_dir = tmp_path / "src_release" / "232.0"
    _populate_synthetic_release_dir(release_dir)

    bucket = "gtdb-release-test-bucket"
    prefix = "refdata/datasets/gtdb/raw_data/232.0"
    s3 = boto3.client("s3", endpoint_url=s3_moto_endpoint)
    s3.create_bucket(Bucket=bucket)
    for local_file in sorted(release_dir.rglob("*")):
        if local_file.is_file():
            rel_key = local_file.relative_to(release_dir).as_posix()
            s3.upload_file(str(local_file), bucket, f"{prefix}/{rel_key}")

    settings = make_cts_settings(
        GtdbReleaseSettings,
        tmp_path,
        input_dir=f"s3://{bucket}/{prefix}",
        destination=LOCAL_FS,
    )
    storage_opts = {
        "key": "testing",
        "secret": "testing",
        "client_kwargs": {"endpoint_url": s3_moto_endpoint},
    }

    load_info = run_with_duckdb_pipeline(
        tmp_path,
        xsv_pipeline_module,
        functools.partial(run_gtdb_release_pipeline, settings, storage_options=storage_opts),
        expected_pipeline_name=GTDB_PIPELINE_NAME,
        expected_dataset_name=GTDB_PIPELINE_NAME,
        pipeline_name_prefix="gtdb_release_s3",
    )
    _assert_loaded_tables_and_derived_files(load_info.pipeline, settings.output_dir)
