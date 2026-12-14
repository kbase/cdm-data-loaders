"""End-to-end tests for the GTDB multi-XSV pipeline against DuckDB."""

import functools
import gzip
import json
from decimal import Decimal
from pathlib import Path
from typing import Final

import pytest

import cdm_data_loaders.pipelines.xsv.pipeline as xsv_pipeline_module
from cdm_data_loaders.pipelines.presets.gtdb import (
    GTDB_HOOKS_MODULE,
    GTDB_PIPELINE_NAME,
    GtdbSettings,
)
from cdm_data_loaders.pipelines.xsv.pipeline import run_xsv_pipeline
from cdm_data_loaders.pipelines.xsv.settings import XsvIngestSettings
from cdm_data_loaders.schemas.gtdb.schema import (
    GTDB_METADATA_TABLE,
    GTDB_TAXONOMY_TABLE,
    GTDB_VS_NCBI_TABLE,
    NCBI_VS_GTDB_TABLE,
)
from tests.helpers.cli_assertions import make_cts_settings
from tests.helpers.paths_and_constants import LOCAL_FS, TEST_DATA_DIR
from tests.helpers.table_readers import fetch_all_duckdb, run_with_duckdb_pipeline

GTDB_TEST_DATA_DIR: Final[Path] = TEST_DATA_DIR / "gtdb"


def _copy_first_data_row(src: Path, *, has_header_line: bool, row_index: int = 0) -> str:
    """Read the header (when ``has_header_line`` is True) plus data row ``row_index`` from ``src``.

    :param Path src: source XSV fixture path
    :param bool has_header_line: whether line 1 of ``src`` is a header row to preserve
    :param int row_index: zero-based data row index to extract
    :return str: extracted XSV text containing the selected data row (and header if enabled)
    """
    with src.open("r", encoding="utf-8") as fh:
        lines = fh.readlines()
    data_offset = 1 if has_header_line else 0
    selected = lines[data_offset + row_index]
    return f"{lines[0]}{selected}" if has_header_line else selected


def _stage_gtdb_sample_tree(input_dir: Path) -> None:
    """Populate all four GTDB table subdirectories with sample XSV and XSV.GZ inputs.

    :param Path input_dir: root input directory to populate
    :return None: ``None``
    """
    (input_dir / GTDB_METADATA_TABLE).mkdir(parents=True, exist_ok=True)
    (input_dir / GTDB_TAXONOMY_TABLE).mkdir(parents=True, exist_ok=True)
    (input_dir / GTDB_VS_NCBI_TABLE / "gtdb_vs_ncbi_r232_archaea.xlsx").mkdir(parents=True, exist_ok=True)
    (input_dir / NCBI_VS_GTDB_TABLE / "ncbi_vs_gtdb_r232_archaea.xlsx").mkdir(parents=True, exist_ok=True)

    meta_row = _copy_first_data_row(
        GTDB_TEST_DATA_DIR / "metadata_samples" / "ar53_metadata_r232.tsv",
        has_header_line=True,
    )
    bad_meta_row = meta_row.splitlines()[1].replace("RS_GCF_001723155.1", "BAD_ACCESSION", 1)
    (input_dir / GTDB_METADATA_TABLE / "ar53_metadata.tsv").write_text(
        f"{meta_row}{bad_meta_row}\n",
        encoding="utf-8",
    )

    tax_row = _copy_first_data_row(
        GTDB_TEST_DATA_DIR / "taxonomy_samples" / "ar53_taxonomy_r232.tsv",
        has_header_line=False,
    )
    with gzip.open(input_dir / GTDB_TAXONOMY_TABLE / "ar53_taxonomy.tsv.gz", "wt", encoding="utf-8") as gz_fh:
        gz_fh.write(f"{tax_row}BAD_TAX_ID\tnot_a_gtdb_lineage\n")

    gvn_rows = _copy_first_data_row(
        GTDB_TEST_DATA_DIR / "x_vs_y_samples_derived" / "gtdb_vs_ncbi_r232_archaea.xlsx" / "order.csv",
        has_header_line=True,
        row_index=1,
    )
    (input_dir / GTDB_VS_NCBI_TABLE / "gtdb_vs_ncbi_r232_archaea.xlsx" / "order.csv").write_text(
        gvn_rows,
        encoding="utf-8",
    )

    nvg_rows = _copy_first_data_row(
        GTDB_TEST_DATA_DIR / "x_vs_y_samples_derived" / "ncbi_vs_gtdb_r232_archaea.xlsx" / "order.csv",
        has_header_line=True,
    )
    (input_dir / NCBI_VS_GTDB_TABLE / "ncbi_vs_gtdb_r232_archaea.xlsx" / "order.csv").write_text(
        nvg_rows,
        encoding="utf-8",
    )


@pytest.mark.usefixtures("qsv_cmd")
@pytest.mark.parametrize("loader_file_format", ["parquet", "jsonl"], ids=["parquet", "jsonl"])
def test_run_xsv_pipeline_gtdb_duckdb_multi_table_and_rejections(
    tmp_path: Path,
    loader_file_format: str,
) -> None:
    """run_xsv_pipeline with GtdbSettings loads all four GTDB tables and routes invalid inputs to _rejected."""
    input_dir = tmp_path / "gtdb_input"
    _stage_gtdb_sample_tree(input_dir)
    (input_dir / GTDB_TAXONOMY_TABLE / "bad_taxonomy.tsv").write_text(
        "BAD_ID\tnot_a_gtdb_lineage\nONLY_ONE_COL\n",
        encoding="utf-8",
    )
    (input_dir / GTDB_METADATA_TABLE / "corrupt_metadata.tsv.gz").write_bytes(b"not-a-valid-gzip-stream")

    settings = make_cts_settings(
        GtdbSettings,
        tmp_path,
        input_dir=str(input_dir),
        use_destination=LOCAL_FS,
        loader_file_format=loader_file_format,
    )

    load_info = run_with_duckdb_pipeline(
        tmp_path,
        xsv_pipeline_module,
        functools.partial(run_xsv_pipeline, settings),
        expected_pipeline_name=GTDB_PIPELINE_NAME,
        expected_dataset_name=GTDB_PIPELINE_NAME,
        pipeline_name_prefix=f"gtdb_multi_xsv_{loader_file_format}",
    )

    assert fetch_all_duckdb(
        load_info.pipeline, "SELECT accession, gtdb_representative, ncbi_taxid FROM gtdb_metadata"
    ) == [
        ("ncbi.assembly:GCF_001723155.1", False, "NCBITaxon:1897478"),
    ]
    assert fetch_all_duckdb(load_info.pipeline, "SELECT ncbi_id, gtdb_id FROM gtdb_taxonomy") == [
        (
            "ncbi.assembly:GCF_964307495.1",
            (
                "gtdb:d__Archaea;p__Methanobacteriota;c__Methanobacteria;"
                "o__Methanobacteriales;f__Methanobacteriaceae;g__Methanocatella;"
                "s__Methanocatella smithii"
            ),
        ),
    ]
    assert fetch_all_duckdb(load_info.pipeline, "SELECT gtdb_taxon, rank, release, kingdom FROM gtdb_vs_ncbi") == [
        ("gtdb:o__Methanomassiliicoccales", "order", "232.0", "archaea"),
    ]
    assert fetch_all_duckdb(load_info.pipeline, "SELECT ncbi_taxon, rank, release, kingdom FROM ncbi_vs_gtdb") == [
        ("Halobacteriales", "order", "232.0", "archaea"),
    ]
    expected_gvn_items = [
        ("o__Methanomassiliicoccales 89.6%", "Methanomassiliicoccales", None, None, Decimal("89.60")),
        ("o__(c__) 8.62%", None, None, "class", Decimal("8.62")),
        (
            "o__Methanomicrobiales(c__Methanomicrobia) 1.23%",
            "Methanomicrobiales",
            "Methanomicrobia",
            "class",
            Decimal("1.23"),
        ),
        ("o__Thermoplasmatales 0.55%", "Thermoplasmatales", None, None, Decimal("0.55")),
    ]
    expected_nvg_items = [
        ("o__Halobacteriales 99.34%", "gtdb:o__Halobacteriales", None, None, Decimal("99.34")),
        ("o__JACPAO01(c__E2) 0.59%", "gtdb:o__JACPAO01", "gtdb:c__E2", "class", Decimal("0.59")),
        ("o__JACQPN01(c__SW-10-69-26) 0.07%", "gtdb:o__JACQPN01", "gtdb:c__SW-10-69-26", "class", Decimal("0.07")),
    ]
    if loader_file_format == "parquet":
        gvn_raw = fetch_all_duckdb(load_info.pipeline, "SELECT ncbi_taxon_list FROM gtdb_vs_ncbi")[0][0]
        gvn_items = json.loads(gvn_raw, parse_float=Decimal) if isinstance(gvn_raw, str) else gvn_raw
        assert [
            (
                item["raw_value"],
                item["name"],
                item["taxonomic_parent"],
                item["taxonomic_parent_rank"],
                Decimal(str(item["percent"])).quantize(Decimal("0.01")),
            )
            for item in gvn_items
        ] == expected_gvn_items
        nvg_raw = fetch_all_duckdb(load_info.pipeline, "SELECT gtdb_taxon_list FROM ncbi_vs_gtdb")[0][0]
        nvg_items = json.loads(nvg_raw, parse_float=Decimal) if isinstance(nvg_raw, str) else nvg_raw
        assert [
            (
                item["raw_value"],
                item["name"],
                item["taxonomic_parent"],
                item["taxonomic_parent_rank"],
                Decimal(str(item["percent"])).quantize(Decimal("0.01")),
            )
            for item in nvg_items
        ] == expected_nvg_items
    else:
        gvn_child = fetch_all_duckdb(
            load_info.pipeline,
            (
                "SELECT raw_value, name, taxonomic_parent, taxonomic_parent_rank, ROUND(percent, 2) "
                "FROM gtdb_vs_ncbi__ncbi_taxon_list ORDER BY _dlt_list_idx"
            ),
        )
        assert gvn_child == expected_gvn_items
        nvg_child = fetch_all_duckdb(
            load_info.pipeline,
            (
                "SELECT raw_value, name, taxonomic_parent, taxonomic_parent_rank, ROUND(percent, 2) "
                "FROM ncbi_vs_gtdb__gtdb_taxon_list ORDER BY _dlt_list_idx"
            ),
        )
        assert nvg_child == expected_nvg_items
    assert fetch_all_duckdb(
        load_info.pipeline,
        "SELECT DISTINCT table_name, source_file FROM _rejected ORDER BY source_file",
    ) == [
        (GTDB_METADATA_TABLE, "gtdb_metadata/ar53_metadata.tsv"),
        (GTDB_METADATA_TABLE, "gtdb_metadata/corrupt_metadata.tsv.gz"),
        (GTDB_TAXONOMY_TABLE, "gtdb_taxonomy/ar53_taxonomy.tsv.gz"),
        (GTDB_TAXONOMY_TABLE, "gtdb_taxonomy/bad_taxonomy.tsv"),
    ]


@pytest.mark.usefixtures("qsv_cmd")
def test_run_xsv_pipeline_generic_settings_with_gtdb_hooks_module(tmp_path: Path) -> None:
    """Generic XsvIngestSettings runs cdm_data_loaders.datasets.gtdb.hooks across missing and populated tables."""
    input_dir = tmp_path / "generic_gtdb_in"
    tax_dir = input_dir / GTDB_TAXONOMY_TABLE
    tax_dir.mkdir(parents=True)
    tax_row = _copy_first_data_row(
        GTDB_TEST_DATA_DIR / "taxonomy_samples" / "ar53_taxonomy_r232.tsv",
        has_header_line=False,
    )
    (tax_dir / "ar53_taxonomy.tsv").write_text(tax_row, encoding="utf-8")

    settings = make_cts_settings(
        XsvIngestSettings,
        tmp_path,
        input_dir=str(input_dir),
        dataset_name="custom_gtdb_ds",
        file_glob="**/*.*sv*",
        entity_schemas=GTDB_HOOKS_MODULE,
        transforms_module=GTDB_HOOKS_MODULE,
        output_schemas_module=GTDB_HOOKS_MODULE,
        use_destination=LOCAL_FS,
    )

    load_info = run_with_duckdb_pipeline(
        tmp_path,
        xsv_pipeline_module,
        functools.partial(run_xsv_pipeline, settings),
        expected_pipeline_name="xsv",
        expected_dataset_name="custom_gtdb_ds",
        pipeline_name_prefix="generic_xsv_gtdb",
    )
    assert fetch_all_duckdb(load_info.pipeline, "SELECT ncbi_id FROM gtdb_taxonomy") == [
        ("ncbi.assembly:GCF_964307495.1",),
    ]
    assert GTDB_METADATA_TABLE not in load_info.pipeline.default_schema.tables
