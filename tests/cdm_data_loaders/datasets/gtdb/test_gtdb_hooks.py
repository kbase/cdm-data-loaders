"""Unit tests for GTDB schemas, hooks registries, import-time isolation, and PyArrow table transforms."""

import csv
import gzip
import importlib
import itertools
import logging
import re
import sys
from collections.abc import Sequence
from decimal import Decimal
from pathlib import Path
from typing import Final

import jsonschema.validators
import pyarrow as pa
import pytest

from cdm_data_loaders.converters.facades.jsonschema_to_pyarrow import convert_xsv_schema_to_pyarrow
from cdm_data_loaders.core.registry import (
    ArrowSchemaRegistry,
    TransformContext,
    TransformRegistry,
    XsvSchemaRegistry,
    load_registry_dict,
    load_xsv_schema_registry,
)
from cdm_data_loaders.core.transforms.introspection import accepts_pyarrow_table
from cdm_data_loaders.core.transforms.routing import align_and_cast_table
from cdm_data_loaders.core.xsv_staging import XsvWorkPaths, stage_and_validate_local_xsv
from cdm_data_loaders.datasets.gtdb.hooks import (
    ENTITY_SCHEMAS,
    GTDB_METADATA_OUTPUT_SCHEMA,
    GTDB_TAXONOMY_OUTPUT_SCHEMA,
    GTDB_VS_NCBI_OUTPUT_SCHEMA,
    NCBI_VS_GTDB_OUTPUT_SCHEMA,
    OUTPUT_SCHEMAS,
    RANK_PERCENT_SCHEMA,
    TABLE_TRANSFORMS,
    transform_gtdb_metadata,
    transform_gtdb_taxonomy,
    transform_gtdb_vs_ncbi,
    transform_ncbi_vs_gtdb,
)
from cdm_data_loaders.schemas.gtdb.schema import (
    GTDB_METADATA_SCHEMA,
    GTDB_METADATA_TABLE,
    GTDB_TAXONOMY_SCHEMA,
    GTDB_TAXONOMY_TABLE,
    GTDB_VS_NCBI_SCHEMA,
    GTDB_VS_NCBI_TABLE,
    NCBI_VS_GTDB_SCHEMA,
    NCBI_VS_GTDB_TABLE,
    SCHEMAS,
)
from cdm_data_loaders.validation.jsonschema.metaschema import CUSTOM_META_SCHEMA_URI, get_xsv_meta_schema
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema
from tests.helpers.paths_and_constants import TEST_DATA_DIR

GTDB_DATA_DIR: Final[Path] = TEST_DATA_DIR / "gtdb"
GTDB_METADATA_POST_QSV_CSV: Final[Path] = GTDB_DATA_DIR / "gtdb_metadata" / "post_qsv" / "all_metadata_r232.csv"
GTDB_TAXONOMY_POST_QSV_CSV: Final[Path] = GTDB_DATA_DIR / "gtdb_taxonomy" / "post_qsv" / "all_taxonomy_r232.csv"
GVN_POST_QSV_DIR: Final[Path] = GTDB_DATA_DIR / "gtdb_vs_ncbi" / "post_qsv"
NVG_POST_QSV_DIR: Final[Path] = GTDB_DATA_DIR / "ncbi_vs_gtdb" / "post_qsv"
EXPECTED_X_VS_Y_RANKS: Final[frozenset[str]] = frozenset({"phylum", "class", "order", "family", "genus", "species"})

GVN_POST_QSV_RANK_CSVS: Final[dict[str, Path]] = {
    rank: GVN_POST_QSV_DIR / f"{rank}.csv" for rank in sorted(EXPECTED_X_VS_Y_RANKS)
}
NVG_POST_QSV_RANK_CSVS: Final[dict[str, Path]] = {
    rank: NVG_POST_QSV_DIR / f"{rank}.csv" for rank in sorted(EXPECTED_X_VS_Y_RANKS)
}

GTDB_TABLES: Final[tuple[str, ...]] = (
    GTDB_METADATA_TABLE,
    GTDB_TAXONOMY_TABLE,
    GTDB_VS_NCBI_TABLE,
    NCBI_VS_GTDB_TABLE,
)

EXPECTED_OUTPUT_SCHEMAS: Final[dict[str, pa.Schema]] = {
    GTDB_METADATA_TABLE: GTDB_METADATA_OUTPUT_SCHEMA,
    GTDB_TAXONOMY_TABLE: GTDB_TAXONOMY_OUTPUT_SCHEMA,
    GTDB_VS_NCBI_TABLE: GTDB_VS_NCBI_OUTPUT_SCHEMA,
    NCBI_VS_GTDB_TABLE: NCBI_VS_GTDB_OUTPUT_SCHEMA,
}

RANK_PREFIX_RE: Final[re.Pattern[str]] = re.compile(r"^[a-z]__")
NULLABLE_NCBI_TAXON_LIST_SCHEMA: Final[pa.Schema] = GTDB_VS_NCBI_SCHEMA.set(
    GTDB_VS_NCBI_SCHEMA.get_field_index("ncbi_taxon_list"),
    pa.field("ncbi_taxon_list", pa.string(), nullable=True),
)
NULLABLE_GTDB_TAXON_LIST_SCHEMA: Final[pa.Schema] = NCBI_VS_GTDB_SCHEMA.set(
    NCBI_VS_GTDB_SCHEMA.get_field_index("gtdb_taxon_list"),
    pa.field("gtdb_taxon_list", pa.string(), nullable=True),
)
NULLABLE_TAXONOMY_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field("ncbi_id", pa.string(), nullable=True),
        pa.field("gtdb_id", pa.string(), nullable=True),
    ]
)


def _read_validated_csv_slice_table(
    csv_path: Path,
    schema: pa.Schema,
    *,
    indices: Sequence[int] | None = None,
) -> pa.Table:
    """Read selected data rows (or all rows) from a standardized GTDB CSV fixture into a ``pa.Table``.

    :param Path csv_path: path to standardized post-``qsv`` ``.csv`` fixture
    :param pa.Schema schema: target PyArrow schema for the table
    :param Sequence[int] | None indices: optional zero-based data row indices to extract
    :return pa.Table: PyArrow table populated with selected fixture rows
    """
    if indices is not None and not indices:
        return schema.empty_table()
    opener = gzip.open if csv_path.suffix == ".gz" else Path.open
    with opener(csv_path, "rt", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(
            fh,
            delimiter=",",
            quotechar='"',
            doublequote=True,
        )
        if indices is None:
            raw_rows = list(reader)
        else:
            stop = max(indices) + 1
            buffered = list(itertools.islice(reader, stop))
            raw_rows = [buffered[idx] for idx in indices]
    raw_schema = pa.schema([pa.field(field.name, pa.string(), nullable=field.nullable) for field in schema])
    normalized_rows: list[dict[str, str | None]] = [
        {field.name: None if field.nullable and raw_row[field.name] == "" else raw_row[field.name] for field in schema}
        for raw_row in raw_rows
    ]
    return align_and_cast_table(pa.Table.from_pylist(normalized_rows, schema=raw_schema), schema)


@pytest.mark.parametrize("table_name", GTDB_TABLES, ids=GTDB_TABLES)
def test_gtdb_hooks_schema_and_transform_contracts(table_name: str) -> None:
    """Each GTDB table exposes a valid XSV JSON Schema, matching static PyArrow schema, output schema, and Arrow transform."""
    schema_path = ENTITY_SCHEMAS[table_name]
    assert isinstance(schema_path, Path)
    assert schema_path.is_file()

    derived = convert_xsv_schema_to_pyarrow(ValidatedXsvSchema.from_file(schema_path))
    assert SCHEMAS[table_name].equals(derived, check_metadata=True)
    assert OUTPUT_SCHEMAS[table_name].equals(EXPECTED_OUTPUT_SCHEMAS[table_name], check_metadata=True)
    assert accepts_pyarrow_table(TABLE_TRANSFORMS[table_name]) is True
    assert list(RANK_PERCENT_SCHEMA.names) == [
        "raw_value",
        "name",
        "taxonomic_parent",
        "taxonomic_parent_rank",
        "percent",
    ]


def test_gtdb_hooks_registry_loaders_and_transform_mapping() -> None:
    """GTDB hooks module loads through XsvSchemaRegistry, TransformRegistry, and ArrowSchemaRegistry."""
    expected_transforms = {
        GTDB_METADATA_TABLE: transform_gtdb_metadata,
        GTDB_TAXONOMY_TABLE: transform_gtdb_taxonomy,
        GTDB_VS_NCBI_TABLE: transform_gtdb_vs_ncbi,
        NCBI_VS_GTDB_TABLE: transform_ncbi_vs_gtdb,
    }
    assert expected_transforms == TABLE_TRANSFORMS

    xsv_registry = load_xsv_schema_registry("cdm_data_loaders.datasets.gtdb.hooks")
    transform_registry = load_registry_dict("cdm_data_loaders.datasets.gtdb.hooks", "TABLE_TRANSFORMS")
    output_registry = load_registry_dict("cdm_data_loaders.datasets.gtdb.hooks", "OUTPUT_SCHEMAS")

    assert isinstance(xsv_registry, XsvSchemaRegistry)
    assert isinstance(transform_registry, TransformRegistry)
    assert isinstance(output_registry, ArrowSchemaRegistry)
    assert set(xsv_registry.registry) == set(GTDB_TABLES)
    assert set(transform_registry.registry) == set(GTDB_TABLES)
    assert set(output_registry.registry) == set(GTDB_TABLES)


def test_import_gtdb_modules_does_not_mutate_jsonschema_registry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Importing GTDB schema, dataset hooks, and preset modules leaves XSV metaschema state untouched."""
    target_modules = (
        "cdm_data_loaders.schemas.gtdb.schema",
        "cdm_data_loaders.datasets.gtdb.hooks",
        "cdm_data_loaders.pipelines.presets.gtdb",
    )
    for mod_name in target_modules:
        parent_name, _, child_attr = mod_name.rpartition(".")
        parent_mod = sys.modules.get(parent_name)
        if parent_mod is not None and hasattr(parent_mod, child_attr):
            monkeypatch.delattr(parent_mod, child_attr)
        monkeypatch.delitem(sys.modules, mod_name, raising=False)

    assert get_xsv_meta_schema.cache_info().currsize == 0
    assert CUSTOM_META_SCHEMA_URI not in vars(jsonschema.validators)["_VALIDATORS"]
    assert CUSTOM_META_SCHEMA_URI not in vars(jsonschema.validators)["_META_SCHEMAS"]

    importlib.import_module("cdm_data_loaders.pipelines.presets.gtdb")

    assert get_xsv_meta_schema.cache_info().currsize == 0
    assert CUSTOM_META_SCHEMA_URI not in vars(jsonschema.validators)["_VALIDATORS"]
    assert CUSTOM_META_SCHEMA_URI not in vars(jsonschema.validators)["_META_SCHEMAS"]


METADATA_TRANSFORMED_COLS: Final[tuple[str, ...]] = (
    "accession",
    "gtdb_genome_representative",
    "gtdb_release",
    "gtdb_representative",
    "gtdb_taxonomy",
    "gtdb_type_species_of_genus",
    "lsu_silva_23s_taxonomy",
    "mimag_high_quality",
    "mimag_low_quality",
    "mimag_medium_quality",
    "ncbi_bioproject",
    "ncbi_biosample",
    "ncbi_genbank_assembly_accession",
    "ncbi_species_taxid",
    "ncbi_taxid",
    "ncbi_taxonomy",
    "ncbi_taxonomy_unfiltered",
    "ssu_gg_taxonomy",
    "ssu_silva_taxonomy",
)


@pytest.mark.parametrize(
    ("fixture_rel", "indices", "expected_transformed_rows"),
    [
        pytest.param(None, (), [], id="empty-table"),
        pytest.param(
            "gtdb_metadata/post_qsv/all_metadata_r232.csv",
            (4,),
            [
                {
                    "accession": "ncbi.assembly:GCA_021786575.1",
                    "gtdb_genome_representative": "ncbi.assembly:GCA_021786575.1",
                    "gtdb_representative": True,
                    "gtdb_taxonomy": [
                        "Archaea",
                        "Thermoproteota",
                        "Nitrososphaeria",
                        "Nitrososphaerales",
                        "Gagatemarchaeaceae",
                        "UBA183",
                        "UBA183 sp021786575",
                    ],
                    "gtdb_type_species_of_genus": False,
                    "lsu_silva_23s_taxonomy": None,
                    "mimag_high_quality": False,
                    "mimag_low_quality": False,
                    "mimag_medium_quality": True,
                    "ncbi_bioproject": "bioproject:PRJNA666025",
                    "ncbi_biosample": None,
                    "ncbi_genbank_assembly_accession": "ncbi.assembly:GCA_021786575.1",
                    "ncbi_species_taxid": "NCBITaxon:1906665",
                    "ncbi_taxid": "NCBITaxon:1906665",
                    "ncbi_taxonomy": ["Archaea", "", "", "", "", "", ""],
                    "ncbi_taxonomy_unfiltered": [
                        "Archaea",
                        "unclassified Archaea",
                        "archaeon",
                    ],
                    "ssu_gg_taxonomy": None,
                    "ssu_silva_taxonomy": None,
                }
            ],
            id="metadata-compact-nulls",
        ),
        pytest.param(
            "gtdb_metadata/post_qsv/all_metadata_r232.csv",
            (6,),
            [
                {
                    "accession": "ncbi.assembly:GCF_905068175.1",
                    "gtdb_genome_representative": "ncbi.assembly:GCF_001457615.1",
                    "gtdb_representative": False,
                    "gtdb_taxonomy": [
                        "Bacteria",
                        "Pseudomonadota",
                        "Gammaproteobacteria",
                        "Pseudomonadales",
                        "Pseudomonadaceae",
                        "Pseudomonas",
                        "Pseudomonas aeruginosa",
                    ],
                    "gtdb_type_species_of_genus": False,
                    "lsu_silva_23s_taxonomy": [
                        "Bacteria",
                        "Pseudomonadota",
                        "Gammaproteobacteria",
                        "Pseudomonadales",
                        "Pseudomonadaceae",
                        "Pseudomonas",
                        "Pseudomonas aeruginosa",
                    ],
                    "mimag_high_quality": False,
                    "mimag_low_quality": False,
                    "mimag_medium_quality": True,
                    "ncbi_bioproject": "bioproject:PRJNA224116",
                    "ncbi_biosample": "biosample:SAMEA7491494",
                    "ncbi_genbank_assembly_accession": "ncbi.assembly:GCA_905068175.1",
                    "ncbi_species_taxid": "NCBITaxon:287",
                    "ncbi_taxid": "NCBITaxon:287",
                    "ncbi_taxonomy": [
                        "Bacteria",
                        "Pseudomonadota",
                        "Gammaproteobacteria",
                        "Pseudomonadales",
                        "Pseudomonadaceae",
                        "Pseudomonas",
                        "Pseudomonas aeruginosa",
                    ],
                    "ncbi_taxonomy_unfiltered": [
                        "Bacteria",
                        "Pseudomonadati",
                        "Pseudomonadota",
                        "Gammaproteobacteria",
                        "Pseudomonadales",
                        "Pseudomonadaceae",
                        "Pseudomonas",
                        "Pseudomonas aeruginosa group",
                        "Pseudomonas aeruginosa",
                    ],
                    "ssu_gg_taxonomy": None,
                    "ssu_silva_taxonomy": [
                        "Bacteria",
                        "Pseudomonadota",
                        "Gammaproteobacteria",
                        "Pseudomonadales",
                        "Pseudomonadaceae",
                        "Pseudomonas",
                        "Pseudomonas aeruginosa",
                    ],
                }
            ],
            id="metadata-compact-rs-non-rep",
        ),
        pytest.param(
            "gtdb_metadata/post_qsv/all_metadata_r232.csv",
            (8,),
            [
                {
                    "accession": "ncbi.assembly:GCA_000166815.1",
                    "gtdb_genome_representative": "ncbi.assembly:GCA_000008085.1",
                    "gtdb_representative": True,
                    "gtdb_taxonomy": [
                        "Archaea",
                        "AGJL01",
                        "Methanococci",
                        "Methanococcales",
                        "Methanocaldococcaceae",
                        "Methanocaldococcus",
                        "Methanocaldococcus bathoardescens",
                    ],
                    "gtdb_type_species_of_genus": True,
                    "lsu_silva_23s_taxonomy": [
                        "Archaea",
                        "Altiarchaeota",
                        "Altiarchaeia",
                        "Incertae Sedis",
                        "Incertae Sedis",
                        "Incertae Sedis",
                        "Candidatus Altiarchaeales archaeon WOR_SM1_79",
                    ],
                    "mimag_high_quality": True,
                    "mimag_low_quality": True,
                    "mimag_medium_quality": False,
                    "ncbi_bioproject": "bioproject:PRJDA18977",
                    "ncbi_biosample": "biosample:SAMD00000001",
                    "ncbi_genbank_assembly_accession": "ncbi.assembly:GCA_000166815.1",
                    "ncbi_species_taxid": "NCBITaxon:1000566",
                    "ncbi_taxid": "NCBITaxon:1000561",
                    "ncbi_taxonomy": [
                        "Archaea",
                        "",
                        "",
                        "",
                        "",
                        "Candidatus Atabeyarchaeum",
                        "Candidatus Atabeyarchaeum deiterrae",
                    ],
                    "ncbi_taxonomy_unfiltered": [
                        "Archaea",
                        "Archaea incertae sedis",
                        "Candidatus Atabeyarchaeum",
                        "Candidatus Atabeyarchaeum deiterrae",
                    ],
                    "ssu_gg_taxonomy": ["Archaea", "Crenarchaeota", "", "", "", "", ""],
                    "ssu_silva_taxonomy": [
                        "Archaea",
                        "Aenigmarchaeota",
                        "Aenigmarchaeia",
                        "Aenigmarchaeales",
                        "Incertae Sedis",
                        "Incertae Sedis",
                        "uncultured archaeon 20c-10",
                    ],
                }
            ],
            id="metadata-compact-type-species-and-all-taxonomies",
        ),
    ],
)
def test_transform_gtdb_metadata_cases(
    fixture_rel: str | None,
    indices: tuple[int, ...],
    expected_transformed_rows: list[dict[str, object]],
) -> None:
    """transform_gtdb_metadata drops empty tables, transforms CURIE/boolean/list columns, and preserves others."""
    table = (
        GTDB_METADATA_SCHEMA.empty_table()
        if fixture_rel is None
        else _read_validated_csv_slice_table(GTDB_DATA_DIR / fixture_rel, GTDB_METADATA_SCHEMA, indices=indices)
    )
    ctx = TransformContext.for_source(GTDB_METADATA_TABLE, fixture_rel or "gtdb_metadata/empty.csv")

    routed = transform_gtdb_metadata(table, ctx, release="232.0")

    if fixture_rel is None:
        assert routed == {}
        return
    assert list(routed) == [GTDB_METADATA_TABLE]
    out_table = routed[GTDB_METADATA_TABLE]
    out_table.validate(full=True)
    assert out_table.schema.equals(OUTPUT_SCHEMAS[GTDB_METADATA_TABLE], check_metadata=True)
    assert out_table.select(list(METADATA_TRANSFORMED_COLS)).to_pylist() == [
        {**row, "gtdb_release": "232.0"} for row in expected_transformed_rows
    ]
    passthrough_cols = [name for name in table.column_names if name not in METADATA_TRANSFORMED_COLS]
    assert out_table.select(passthrough_cols).equals(
        table.select(passthrough_cols),
        check_metadata=True,
    )


@pytest.mark.parametrize(
    ("case_kind", "expected_rows"),
    [
        pytest.param("empty", [], id="empty-table"),
        pytest.param(
            "all_taxonomy_csv",
            [
                {
                    "ncbi_id": "ncbi.assembly:GCA_038732095.1",
                    "gtdb_id": (
                        "gtdb:d__Archaea;p__Thermoproteota;c__Thermoprotei_A;"
                        "o__Sulfolobales;f__Sulfolobaceae;g__Metallosphaera;"
                        "s__Metallosphaera sedula"
                    ),
                },
                {
                    "ncbi_id": "ncbi.assembly:GCF_000739065.1",
                    "gtdb_id": (
                        "gtdb:d__Archaea;p__AGJL01;c__Methanococci;"
                        "o__Methanococcales;f__Methanocaldococcaceae;g__Methanocaldococcus;"
                        "s__Methanocaldococcus bathoardescens"
                    ),
                },
                {
                    "ncbi_id": "ncbi.assembly:GCF_051534235.12",
                    "gtdb_id": (
                        "gtdb:d__Bacteria;p__Pseudomonadota;c__Gammaproteobacteria;"
                        "o__Enterobacterales;f__Enterobacteriaceae;g__Escherichia;"
                        "s__Escherichia coli"
                    ),
                },
            ],
            id="all-taxonomy-gb-and-rs-rows",
        ),
        pytest.param(
            "sample_csv_multi_chunk",
            [
                {
                    "ncbi_id": "ncbi.assembly:GCA_038732095.1",
                    "gtdb_id": (
                        "gtdb:d__Archaea;p__Thermoproteota;c__Thermoprotei_A;"
                        "o__Sulfolobales;f__Sulfolobaceae;g__Metallosphaera;"
                        "s__Metallosphaera sedula"
                    ),
                },
                {
                    "ncbi_id": "ncbi.assembly:GCF_051534235.12",
                    "gtdb_id": (
                        "gtdb:d__Bacteria;p__Pseudomonadota;c__Gammaproteobacteria;"
                        "o__Enterobacterales;f__Enterobacteriaceae;g__Escherichia;"
                        "s__Escherichia coli"
                    ),
                },
            ],
            id="sample-taxonomy-multi-chunk",
        ),
        pytest.param(
            "boundary",
            [
                {"ncbi_id": "ncbi.assembly:GCA_000001405.15", "gtdb_id": "gtdb:d__Bacteria"},
                {"ncbi_id": "", "gtdb_id": ""},
                {"ncbi_id": None, "gtdb_id": None},
            ],
            id="boundary-unprefixed-empty-and-null",
        ),
    ],
)
def test_transform_gtdb_taxonomy_cases(
    case_kind: str,
    expected_rows: list[dict[str, str | None]],
) -> None:
    """transform_gtdb_taxonomy strips GB_/RS_ from ncbi_id, applies CURIE prefixes, and preserves empty and null values."""
    if case_kind == "empty":
        table = GTDB_TAXONOMY_SCHEMA.empty_table()
        expected_schema = OUTPUT_SCHEMAS[GTDB_TAXONOMY_TABLE]
    elif case_kind == "all_taxonomy_csv":
        table = _read_validated_csv_slice_table(
            GTDB_TAXONOMY_POST_QSV_CSV,
            GTDB_TAXONOMY_SCHEMA,
            indices=(0, 1, 2),
        )
        expected_schema = OUTPUT_SCHEMAS[GTDB_TAXONOMY_TABLE]
    elif case_kind == "sample_csv_multi_chunk":
        part_one = _read_validated_csv_slice_table(
            GTDB_TAXONOMY_POST_QSV_CSV,
            GTDB_TAXONOMY_SCHEMA,
            indices=(0,),
        )
        part_two = _read_validated_csv_slice_table(
            GTDB_TAXONOMY_POST_QSV_CSV,
            GTDB_TAXONOMY_SCHEMA,
            indices=(2,),
        )
        table = pa.concat_tables([part_one, part_two])
        expected_schema = OUTPUT_SCHEMAS[GTDB_TAXONOMY_TABLE]
    else:
        table = pa.Table.from_pylist(
            [
                {"ncbi_id": "GCA_000001405.15", "gtdb_id": "d__Bacteria"},
                {"ncbi_id": "", "gtdb_id": ""},
                {"ncbi_id": None, "gtdb_id": None},
            ],
            schema=NULLABLE_TAXONOMY_SCHEMA,
        )
        expected_schema = NULLABLE_TAXONOMY_SCHEMA.append(OUTPUT_SCHEMAS[GTDB_TAXONOMY_TABLE].field("gtdb_release"))

    ctx = TransformContext.for_source(GTDB_TAXONOMY_TABLE, "gtdb_taxonomy/all_taxonomy_r232.csv")
    routed = transform_gtdb_taxonomy(table, ctx, release="232.0")

    if not expected_rows:
        assert routed == {}
        return
    assert list(routed) == [GTDB_TAXONOMY_TABLE]
    out_table = routed[GTDB_TAXONOMY_TABLE]
    assert out_table.schema.equals(expected_schema, check_metadata=True)
    assert out_table.to_pylist() == [{**row, "gtdb_release": "232.0"} for row in expected_rows]


@pytest.mark.parametrize(
    ("rank_file", "indices", "expected_rows", "expected_error_substring"),
    [
        pytest.param(None, (), [], None, id="empty-table"),
        pytest.param(
            "class.csv",
            (0,),
            [
                {
                    "gtdb_taxon": "gtdb:c__Acidimicrobiia",
                    "n_genomes": 8,
                    "n_ncbi_taxa": 3,
                    "ncbi_taxon_list": [
                        {
                            "raw_value": "c__Nitrososphaeria(p__Nitrososphaerota) 62.5%",
                            "name": "Nitrososphaeria",
                            "taxonomic_parent": "Nitrososphaerota",
                            "taxonomic_parent_rank": "phylum",
                            "percent": Decimal("62.50"),
                        },
                        {
                            "raw_value": "c__(p__Methanobacteriota) 25.0%",
                            "name": None,
                            "taxonomic_parent": "Methanobacteriota",
                            "taxonomic_parent_rank": "phylum",
                            "percent": Decimal("25.00"),
                        },
                        {
                            "raw_value": "c__Candidatus Poseidoniia(p__Thermoplasmatota) 12.5%",
                            "name": "Candidatus Poseidoniia",
                            "taxonomic_parent": "Thermoplasmatota",
                            "taxonomic_parent_rank": "phylum",
                            "percent": Decimal("12.50"),
                        },
                    ],
                    "rank": "class",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                }
            ],
            None,
            id="class-parent-phylum-and-empty-name",
        ),
        pytest.param(
            "order.csv",
            (0,),
            [
                {
                    "gtdb_taxon": "gtdb:o__Bacillales_A",
                    "n_genomes": 1,
                    "n_ncbi_taxa": 1,
                    "ncbi_taxon_list": [
                        {
                            "raw_value": "o__(c__) 100.0%",
                            "name": None,
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": "class",
                            "percent": Decimal("100.00"),
                        },
                    ],
                    "rank": "order",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                }
            ],
            None,
            id="order-empty-name-and-empty-class",
        ),
        pytest.param(
            "phylum.csv",
            (2,),
            [
                {
                    "gtdb_taxon": "gtdb:p__JBBIVP01",
                    "n_genomes": 1,
                    "n_ncbi_taxa": 1,
                    "ncbi_taxon_list": [
                        {
                            "raw_value": "p__ 100.0%",
                            "name": None,
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("100.00"),
                        },
                    ],
                    "rank": "phylum",
                    "gtdb_release": "232.0",
                    "kingdom": "bacteria",
                }
            ],
            None,
            id="phylum-empty-rank",
        ),
        pytest.param(
            "species.csv",
            (1,),
            [
                {
                    "gtdb_taxon": "gtdb:s__Myxococcus llanfairpwllgwyngyllgogerychwyrndrobwllllantysiliogogogochensis",
                    "n_genomes": 6,
                    "n_ncbi_taxa": 2,
                    "ncbi_taxon_list": [
                        {
                            "raw_value": "s__(g__) 83.33%",
                            "name": None,
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": "genus",
                            "percent": Decimal("83.33"),
                        },
                        {
                            "raw_value": "s__Myxococcus llanfairpwllgwyngyllgogerychwyrndrobwllllantysiliogogogochensis 16.67%",
                            "name": "Myxococcus llanfairpwllgwyngyllgogerychwyrndrobwllllantysiliogogogochensis",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("16.67"),
                        },
                    ],
                    "rank": "species",
                    "gtdb_release": "232.0",
                    "kingdom": "bacteria",
                }
            ],
            None,
            id="species-multi-word-and-empty-genus",
        ),
        pytest.param(
            "boundary",
            (),
            [
                {
                    "gtdb_taxon": "gtdb:s__Empty",
                    "n_genomes": 1,
                    "n_ncbi_taxa": 0,
                    "ncbi_taxon_list": [],
                    "rank": "species",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "gtdb_taxon": "gtdb:s__Null",
                    "n_genomes": 1,
                    "n_ncbi_taxa": 0,
                    "ncbi_taxon_list": None,
                    "rank": "species",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "gtdb_taxon": "gtdb:p__ParentDomain",
                    "n_genomes": 1,
                    "n_ncbi_taxa": 1,
                    "ncbi_taxon_list": [
                        {
                            "raw_value": "p__(d__Archaea) 100.0%",
                            "name": None,
                            "taxonomic_parent": "Archaea",
                            "taxonomic_parent_rank": "domain",
                            "percent": Decimal("100.00"),
                        },
                    ],
                    "rank": "phylum",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "gtdb_taxon": "gtdb:s__Partial",
                    "n_genomes": 2,
                    "n_ncbi_taxa": 2,
                    "ncbi_taxon_list": [
                        {
                            "raw_value": "s__Valid 50.0%",
                            "name": "Valid",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("50.00"),
                        },
                        None,
                    ],
                    "rank": "species",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
            ],
            "Item 'INVALID_ENTRY' did not match regex pattern",
            id="boundary-empty-null-and-unmatched-item",
        ),
    ],
)
def test_transform_gtdb_vs_ncbi_cases(
    rank_file: str | None,
    indices: tuple[int, ...],
    expected_rows: list[dict[str, object]],
    expected_error_substring: str | None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """transform_gtdb_vs_ncbi prefixes gtdb_taxon and parses ncbi_taxon_list into rank-percent structs."""
    if rank_file is None:
        table = GTDB_VS_NCBI_SCHEMA.empty_table()
    elif rank_file == "boundary":
        table = pa.Table.from_pylist(
            [
                {
                    "gtdb_taxon": "s__Empty",
                    "n_genomes": 1,
                    "n_ncbi_taxa": 0,
                    "ncbi_taxon_list": "",
                    "rank": "species",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "gtdb_taxon": "s__Null",
                    "n_genomes": 1,
                    "n_ncbi_taxa": 0,
                    "ncbi_taxon_list": None,
                    "rank": "species",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "gtdb_taxon": "p__ParentDomain",
                    "n_genomes": 1,
                    "n_ncbi_taxa": 1,
                    "ncbi_taxon_list": "p__(d__Archaea) 100.0%",
                    "rank": "phylum",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "gtdb_taxon": "s__Partial",
                    "n_genomes": 2,
                    "n_ncbi_taxa": 2,
                    "ncbi_taxon_list": "s__Valid 50.0%, INVALID_ENTRY",
                    "rank": "species",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
            ],
            schema=NULLABLE_NCBI_TAXON_LIST_SCHEMA,
        )
    else:
        table = _read_validated_csv_slice_table(
            GVN_POST_QSV_RANK_CSVS[rank_file.removesuffix(".csv")], GTDB_VS_NCBI_SCHEMA, indices=indices
        )

    ctx = TransformContext.for_source(GTDB_VS_NCBI_TABLE, f"gtdb_vs_ncbi/{rank_file or 'empty.csv'}")
    with caplog.at_level(logging.ERROR):
        routed = transform_gtdb_vs_ncbi(table, ctx)

    if not expected_rows:
        assert routed == {}
        return
    assert list(routed) == [GTDB_VS_NCBI_TABLE]
    out_table = routed[GTDB_VS_NCBI_TABLE]
    out_table.validate(full=True)
    if rank_file != "boundary":
        assert out_table.schema.equals(OUTPUT_SCHEMAS[GTDB_VS_NCBI_TABLE], check_metadata=True)
    assert out_table.to_pylist() == expected_rows
    if expected_error_substring is not None:
        assert expected_error_substring in caplog.text


def test_transform_gtdb_vs_ncbi_all_derived_rank_files() -> None:
    """transform_gtdb_vs_ncbi converts every row across the GTDB-vs-NCBI per-rank fixtures with no null structs."""
    tables = [_read_validated_csv_slice_table(path, GTDB_VS_NCBI_SCHEMA) for path in GVN_POST_QSV_RANK_CSVS.values()]
    table = pa.concat_tables(tables)
    ctx = TransformContext.for_source(GTDB_VS_NCBI_TABLE, "gtdb_vs_ncbi/post_qsv")

    routed = transform_gtdb_vs_ncbi(table, ctx)

    assert list(routed) == [GTDB_VS_NCBI_TABLE]
    out_table = routed[GTDB_VS_NCBI_TABLE]
    out_table.validate(full=True)
    assert out_table.num_rows > 0
    assert out_table.schema.equals(OUTPUT_SCHEMAS[GTDB_VS_NCBI_TABLE], check_metadata=True)
    rows = out_table.to_pylist()
    assert {row["rank"] for row in rows} == EXPECTED_X_VS_Y_RANKS
    for row in rows:
        assert row["gtdb_taxon"].startswith("gtdb:")
        items = row["ncbi_taxon_list"]
        assert len(items) == row["n_ncbi_taxa"]
        assert all(
            item is not None and (item["name"] is None or not RANK_PREFIX_RE.match(item["name"])) for item in items
        )


@pytest.mark.parametrize(
    ("rank_file", "indices", "expected_rows", "expected_error_substring"),
    [
        pytest.param(None, (), [], None, id="empty-table"),
        pytest.param(
            "class.csv",
            (0,),
            [
                {
                    "ncbi_taxon": "Candidatus Heimdallarchaeia (ex Rinke et al. 2021) (nom. nud.)",
                    "n_genomes": 2,
                    "n_gtdb_taxa": 1,
                    "gtdb_taxon_list": [
                        {
                            "raw_value": "c__Heimdallarchaeia(p__Asgardarchaeota) 100.0%",
                            "name": "gtdb:c__Heimdallarchaeia",
                            "taxonomic_parent": "gtdb:p__Asgardarchaeota",
                            "taxonomic_parent_rank": "phylum",
                            "percent": Decimal("100.00"),
                        },
                    ],
                    "rank": "class",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                }
            ],
            None,
            id="class-parenthetical-phylum-and-candidatus",
        ),
        pytest.param(
            "family.csv",
            (0,),
            [
                {
                    "ncbi_taxon": "Muribaculaceae",
                    "n_genomes": 1,
                    "n_gtdb_taxa": 1,
                    "gtdb_taxon_list": [
                        {
                            "raw_value": "f__Methanobacteriaceae(o__Methanobacteriales) 100.0%",
                            "name": "gtdb:f__Methanobacteriaceae",
                            "taxonomic_parent": "gtdb:o__Methanobacteriales",
                            "taxonomic_parent_rank": "order",
                            "percent": Decimal("100.00"),
                        },
                    ],
                    "rank": "family",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                }
            ],
            None,
            id="family-parenthetical-order",
        ),
        pytest.param(
            "genus.csv",
            (0, 2),
            [
                {
                    "ncbi_taxon": "Wujia",
                    "n_genomes": 1,
                    "n_gtdb_taxa": 1,
                    "gtdb_taxon_list": [
                        {
                            "raw_value": "g__Methanomethylophilus(f__Methanomethylophilaceae) 100.0%",
                            "name": "gtdb:g__Methanomethylophilus",
                            "taxonomic_parent": "gtdb:f__Methanomethylophilaceae",
                            "taxonomic_parent_rank": "family",
                            "percent": Decimal("100.00"),
                        },
                    ],
                    "rank": "genus",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "ncbi_taxon": "Croceifilum",
                    "n_genomes": 1,
                    "n_gtdb_taxa": 1,
                    "gtdb_taxon_list": [
                        {
                            "raw_value": "g__Baia 100.0%",
                            "name": "gtdb:g__Baia",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("100.00"),
                        },
                    ],
                    "rank": "genus",
                    "gtdb_release": "232.0",
                    "kingdom": "bacteria",
                },
            ],
            None,
            id="genus-parent-family-and-unparented",
        ),
        pytest.param(
            "species.csv",
            (0,),
            [
                {
                    "ncbi_taxon": "Methanobacterium bryantii",
                    "n_genomes": 1,
                    "n_gtdb_taxa": 1,
                    "gtdb_taxon_list": [
                        {
                            "raw_value": "s__Methanobacterium_D bryantii 100.0%",
                            "name": "gtdb:s__Methanobacterium_D bryantii",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("100.00"),
                        },
                    ],
                    "rank": "species",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                }
            ],
            None,
            id="species-multi-word",
        ),
        pytest.param(
            "boundary",
            (),
            [
                {
                    "ncbi_taxon": "",
                    "n_genomes": 1,
                    "n_gtdb_taxa": 1,
                    "gtdb_taxon_list": [
                        {
                            "raw_value": "c__ 100.0%",
                            "name": None,
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("100.00"),
                        }
                    ],
                    "rank": "class",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "ncbi_taxon": "Empty",
                    "n_genomes": 1,
                    "n_gtdb_taxa": 0,
                    "gtdb_taxon_list": [],
                    "rank": "species",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "ncbi_taxon": "Null",
                    "n_genomes": 1,
                    "n_gtdb_taxa": 0,
                    "gtdb_taxon_list": None,
                    "rank": "species",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "ncbi_taxon": "Partial",
                    "n_genomes": 2,
                    "n_gtdb_taxa": 2,
                    "gtdb_taxon_list": [
                        {
                            "raw_value": "s__Valid 50.0%",
                            "name": "gtdb:s__Valid",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("50.00"),
                        },
                        None,
                    ],
                    "rank": "species",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
            ],
            "Item 'INVALID_ENTRY' did not match regex pattern",
            id="boundary-empty-rank-empty-null-and-unmatched-item",
        ),
    ],
)
def test_transform_ncbi_vs_gtdb_cases(
    rank_file: str | None,
    indices: tuple[int, ...],
    expected_rows: list[dict[str, object]],
    expected_error_substring: str | None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """transform_ncbi_vs_gtdb strips the rank prefix from ncbi_taxon and parses gtdb_taxon_list with gtdb CURIE prefixes."""
    if rank_file is None:
        table = NCBI_VS_GTDB_SCHEMA.empty_table()
    elif rank_file == "boundary":
        table = pa.Table.from_pylist(
            [
                {
                    "ncbi_taxon": "c__",
                    "n_genomes": 1,
                    "n_gtdb_taxa": 1,
                    "gtdb_taxon_list": "c__ 100.0%",
                    "rank": "class",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "ncbi_taxon": "s__Empty",
                    "n_genomes": 1,
                    "n_gtdb_taxa": 0,
                    "gtdb_taxon_list": "",
                    "rank": "species",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "ncbi_taxon": "s__Null",
                    "n_genomes": 1,
                    "n_gtdb_taxa": 0,
                    "gtdb_taxon_list": None,
                    "rank": "species",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "ncbi_taxon": "s__Partial",
                    "n_genomes": 2,
                    "n_gtdb_taxa": 2,
                    "gtdb_taxon_list": "s__Valid 50.0%, INVALID_ENTRY",
                    "rank": "species",
                    "gtdb_release": "232.0",
                    "kingdom": "archaea",
                },
            ],
            schema=NULLABLE_GTDB_TAXON_LIST_SCHEMA,
        )
    else:
        table = _read_validated_csv_slice_table(
            NVG_POST_QSV_RANK_CSVS[rank_file.removesuffix(".csv")], NCBI_VS_GTDB_SCHEMA, indices=indices
        )

    ctx = TransformContext.for_source(NCBI_VS_GTDB_TABLE, f"ncbi_vs_gtdb/{rank_file or 'empty.csv'}")
    with caplog.at_level(logging.ERROR):
        routed = transform_ncbi_vs_gtdb(table, ctx)

    if not expected_rows:
        assert routed == {}
        return
    assert list(routed) == [NCBI_VS_GTDB_TABLE]
    out_table = routed[NCBI_VS_GTDB_TABLE]
    out_table.validate(full=True)
    if rank_file != "boundary":
        assert out_table.schema.equals(OUTPUT_SCHEMAS[NCBI_VS_GTDB_TABLE], check_metadata=True)
    assert out_table.to_pylist() == expected_rows
    if expected_error_substring is not None:
        assert expected_error_substring in caplog.text


def test_transform_ncbi_vs_gtdb_all_derived_rank_files() -> None:
    """transform_ncbi_vs_gtdb converts every row across the NCBI-vs-GTDB per-rank fixtures with no null structs."""
    tables = [_read_validated_csv_slice_table(path, NCBI_VS_GTDB_SCHEMA) for path in NVG_POST_QSV_RANK_CSVS.values()]
    table = pa.concat_tables(tables)
    ctx = TransformContext.for_source(NCBI_VS_GTDB_TABLE, "ncbi_vs_gtdb/post_qsv")

    routed = transform_ncbi_vs_gtdb(table, ctx)

    assert list(routed) == [NCBI_VS_GTDB_TABLE]
    out_table = routed[NCBI_VS_GTDB_TABLE]
    out_table.validate(full=True)
    assert out_table.num_rows > 0
    assert out_table.schema.equals(OUTPUT_SCHEMAS[NCBI_VS_GTDB_TABLE], check_metadata=True)
    rows = out_table.to_pylist()
    assert {row["rank"] for row in rows} == EXPECTED_X_VS_Y_RANKS
    for row in rows:
        assert not RANK_PREFIX_RE.match(row["ncbi_taxon"])
        items = row["gtdb_taxon_list"]
        assert len(items) == row["n_gtdb_taxa"]
        assert all(item is not None and (item["name"] is None or item["name"].startswith("gtdb:")) for item in items)


@pytest.mark.parametrize(
    ("table_name", "fixture_rels"),
    [
        pytest.param(
            GTDB_VS_NCBI_TABLE,
            tuple(f"gtdb_vs_ncbi/derived/{rank}.csv" for rank in sorted(EXPECTED_X_VS_Y_RANKS)),
            id="gtdb-vs-ncbi-rank-csvs",
        ),
        pytest.param(
            NCBI_VS_GTDB_TABLE,
            tuple(f"ncbi_vs_gtdb/derived/{rank}.csv" for rank in sorted(EXPECTED_X_VS_Y_RANKS)),
            id="ncbi-vs-gtdb-rank-csvs",
        ),
    ],
)
def test_gtdb_bundled_schemas_validate_fixtures(
    table_name: str,
    fixture_rels: tuple[str, ...],
    qsv_cmd: str,
    tmp_path: Path,
) -> None:
    """Each bundled GTDB JSON Schema validates the per-rank derived fixture rows via qsv without rejections."""
    validated_schema = ValidatedXsvSchema.from_file(ENTITY_SCHEMAS[table_name])
    for fixture_rel in fixture_rels:
        src_path = GTDB_DATA_DIR / fixture_rel
        staged_path = tmp_path / f"{table_name}_{src_path.name}"
        staged_path.write_text(src_path.read_text(encoding="utf-8"), encoding="utf-8")

        work_paths = XsvWorkPaths.create(
            qsv_cmd=qsv_cmd,
            validated_schema=validated_schema,
            work_dir=tmp_path / "work" / src_path.stem,
        )
        outcome = stage_and_validate_local_xsv(
            staged_path,
            f"{table_name}/{src_path.name}",
            work_paths,
            prefix=table_name,
        )

        assert outcome.errors == []
        assert outcome.validated_file_path is not None
