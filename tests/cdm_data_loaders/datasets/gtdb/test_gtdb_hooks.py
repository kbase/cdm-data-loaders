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
from tests.helpers.pyarrow_spec import load_json_records

GTDB_DATA_DIR: Final[Path] = TEST_DATA_DIR / "gtdb"
GTDB_VS_NCBI_POST_QSV_DIR: Final[Path] = GTDB_DATA_DIR / "x_vs_y_samples_post_qsv" / "gtdb_vs_ncbi_r232_all.xlsx"
NCBI_VS_GTDB_POST_QSV_DIR: Final[Path] = GTDB_DATA_DIR / "x_vs_y_samples_post_qsv" / "ncbi_vs_gtdb_r232_all.xlsx"
RANK_CSV_NAMES: Final[tuple[str, ...]] = (
    "phylum.csv",
    "class.csv",
    "order.csv",
    "family.csv",
    "genus.csv",
    "species.csv",
    "all_ranks.csv",
)
GTDB_VS_NCBI_RANK_FILES: Final[tuple[Path, ...]] = tuple(GTDB_VS_NCBI_POST_QSV_DIR / name for name in RANK_CSV_NAMES)
NCBI_VS_GTDB_RANK_FILES: Final[tuple[Path, ...]] = tuple(NCBI_VS_GTDB_POST_QSV_DIR / name for name in RANK_CSV_NAMES)

GTDB_TABLES: Final[tuple[str, ...]] = (
    GTDB_METADATA_TABLE,
    GTDB_TAXONOMY_TABLE,
    GTDB_VS_NCBI_TABLE,
    NCBI_VS_GTDB_TABLE,
)

EXPECTED_OUTPUT_SCHEMAS: Final[dict[str, pa.Schema]] = {
    GTDB_METADATA_TABLE: GTDB_METADATA_OUTPUT_SCHEMA,
    GTDB_TAXONOMY_TABLE: GTDB_TAXONOMY_SCHEMA,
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
            "metadata_samples_post_qsv/ar53_metadata_r232.csv",
            (0,),
            [
                {
                    "accession": "ncbi.assembly:GCF_001723155.1",
                    "gtdb_genome_representative": "ncbi.assembly:GCF_000376445.1",
                    "gtdb_representative": False,
                    "gtdb_taxonomy": [
                        "Archaea",
                        "Halobacteriota",
                        "Halobacteria",
                        "Halobacteriales",
                        "Haladaptataceae",
                        "Haladaptatus",
                        "Haladaptatus paucihalophilus",
                    ],
                    "gtdb_type_species_of_genus": False,
                    "lsu_silva_23s_taxonomy": [
                        "Archaea",
                        "Halobacteriota",
                        "Halobacteria",
                        "Halobacterales",
                        "Haloadaptaceae",
                        "Haladaptatus",
                        "Haladaptatus sp. W1",
                    ],
                    "mimag_high_quality": False,
                    "mimag_low_quality": False,
                    "mimag_medium_quality": True,
                    "ncbi_bioproject": "bioproject:PRJNA224116",
                    "ncbi_biosample": "biosample:SAMN05725119",
                    "ncbi_genbank_assembly_accession": "ncbi.assembly:GCA_001723155.1",
                    "ncbi_species_taxid": "NCBITaxon:1897478",
                    "ncbi_taxid": "NCBITaxon:1897478",
                    "ncbi_taxonomy": [
                        "Archaea",
                        "Methanobacteriota",
                        "Halobacteria",
                        "Halobacteriales",
                        "Haladaptataceae",
                        "Haladaptatus",
                        "",
                    ],
                    "ncbi_taxonomy_unfiltered": [
                        "Archaea",
                        "Methanobacteriati",
                        "Methanobacteriota",
                        "Stenosarchaea group",
                        "Halobacteria",
                        "Halobacteriales",
                        "Haladaptataceae",
                        "Haladaptatus",
                        "unclassified Haladaptatus",
                        "Haladaptatus sp. W1",
                    ],
                    "ssu_gg_taxonomy": None,
                    "ssu_silva_taxonomy": [
                        "Archaea",
                        "Halobacteriota",
                        "Halobacteria",
                        "Halobacterales",
                        "Haloadaptaceae",
                        "Haladaptatus",
                        "Haladaptatus paucihalophilus",
                    ],
                }
            ],
            id="ar53-metadata-csv",
        ),
        pytest.param(
            "metadata_samples_post_qsv/bac120_metadata_r232.csv",
            (1,),
            [
                {
                    "accession": "ncbi.assembly:GCA_000353875.1",
                    "gtdb_genome_representative": "ncbi.assembly:GCA_000353875.1",
                    "gtdb_representative": True,
                    "gtdb_taxonomy": [
                        "Bacteria",
                        "Atribacterota",
                        "Atribacteria",
                        "Atribacterales",
                        "Caldatribacteriaceae",
                        "Caldatribacterium",
                        "Caldatribacterium californiense",
                    ],
                    "gtdb_type_species_of_genus": False,
                    "lsu_silva_23s_taxonomy": [
                        "Bacteria",
                        "Atribacterota",
                        "Caldatribacteriia",
                        "Caldatribacteriales",
                        "Caldatribacteriaceae",
                        "Candidatus Caldatribacterium",
                        "Candidatus Caldatribacterium californiense OP9-cSCG",
                    ],
                    "mimag_high_quality": True,
                    "mimag_low_quality": False,
                    "mimag_medium_quality": False,
                    "ncbi_bioproject": "bioproject:PRJNA178520",
                    "ncbi_biosample": "biosample:SAMN01797434",
                    "ncbi_genbank_assembly_accession": "ncbi.assembly:GCA_000353875.1",
                    "ncbi_species_taxid": "NCBITaxon:1454726",
                    "ncbi_taxid": "NCBITaxon:1262133",
                    "ncbi_taxonomy": [
                        "Bacteria",
                        "Atribacterota",
                        "Atribacteria",
                        "Atribacterales",
                        "Candidatus Caldatribacteriaceae",
                        "Candidatus Caldatribacterium",
                        "Candidatus Caldatribacterium californiense",
                    ],
                    "ncbi_taxonomy_unfiltered": [
                        "Bacteria",
                        "Pseudomonadati",
                        "Atribacterota",
                        "Atribacteria",
                        "Atribacterales",
                        "Candidatus Caldatribacteriaceae",
                        "Candidatus Caldatribacterium",
                        "Candidatus Caldatribacterium californiense",
                        "Candidatus Caldatribacterium californiense OP9-cSCG",
                    ],
                    "ssu_gg_taxonomy": None,
                    "ssu_silva_taxonomy": [
                        "Bacteria",
                        "Atribacterota",
                        "Caldatribacteriia",
                        "Caldatribacteriales",
                        "Caldatribacteriaceae",
                        "Candidatus Caldatribacterium",
                        "Candidatus Caldatribacterium californiense OP9-cSCG",
                    ],
                }
            ],
            id="bac120-metadata-csv",
        ),
        pytest.param(
            "metadata_samples_post_qsv/bac120_metadata_r232.compact.csv",
            (4,),
            [
                {
                    "accession": "ncbi.assembly:GCA_043738605.1",
                    "gtdb_genome_representative": "ncbi.assembly:GCA_043738605.1",
                    "gtdb_representative": True,
                    "gtdb_taxonomy": [
                        "Bacteria",
                        "Chloroflexota",
                        "Dormibacteria",
                        "Dormibacterales",
                        "Dormibacteraceae",
                        "Palsa-872",
                        "Palsa-872 sp043738605",
                    ],
                    "gtdb_type_species_of_genus": False,
                    "lsu_silva_23s_taxonomy": None,
                    "mimag_high_quality": False,
                    "mimag_low_quality": False,
                    "mimag_medium_quality": True,
                    "ncbi_bioproject": "bioproject:PRJNA781406",
                    "ncbi_biosample": None,
                    "ncbi_genbank_assembly_accession": "ncbi.assembly:GCA_043738605.1",
                    "ncbi_species_taxid": "NCBITaxon:2052315",
                    "ncbi_taxid": "NCBITaxon:2052315",
                    "ncbi_taxonomy": ["Bacteria", "Candidatus Dormiibacterota", "", "", "", "", ""],
                    "ncbi_taxonomy_unfiltered": [
                        "Bacteria",
                        "Bacillati",
                        "Candidatus Dormiibacterota",
                        "unclassified Candidatus Dormiibacterota",
                        "Candidatus Dormiibacterota bacterium",
                    ],
                    "ssu_gg_taxonomy": None,
                    "ssu_silva_taxonomy": None,
                }
            ],
            id="bac120-metadata-compact-nulls",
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

    routed = transform_gtdb_metadata(table, ctx)

    if fixture_rel is None:
        assert routed == {}
        return
    assert list(routed) == [GTDB_METADATA_TABLE]
    out_table = routed[GTDB_METADATA_TABLE]
    out_table.validate(full=True)
    assert out_table.schema.equals(OUTPUT_SCHEMAS[GTDB_METADATA_TABLE], check_metadata=True)
    assert out_table.select(list(METADATA_TRANSFORMED_COLS)).to_pylist() == expected_transformed_rows
    assert out_table.drop(list(METADATA_TRANSFORMED_COLS)).equals(
        table.drop(list(METADATA_TRANSFORMED_COLS)),
        check_metadata=True,
    )


@pytest.mark.parametrize(
    ("case_kind", "expected_rows"),
    [
        pytest.param("empty", [], id="empty-table"),
        pytest.param(
            "ar53_csv",
            [
                {
                    "ncbi_id": "ncbi.assembly:GCF_964307495.1",
                    "gtdb_id": (
                        "gtdb:d__Archaea;p__Methanobacteriota;c__Methanobacteria;"
                        "o__Methanobacteriales;f__Methanobacteriaceae;g__Methanocatella;"
                        "s__Methanocatella smithii"
                    ),
                },
                {
                    "ncbi_id": "ncbi.assembly:GCA_038732095.1",
                    "gtdb_id": (
                        "gtdb:d__Archaea;p__Thermoproteota;c__Thermoprotei_A;"
                        "o__Sulfolobales;f__Sulfolobaceae;g__Metallosphaera;"
                        "s__Metallosphaera sedula"
                    ),
                },
                {
                    "ncbi_id": "ncbi.assembly:GCA_001593865.1",
                    "gtdb_id": (
                        "gtdb:d__Archaea;p__Thermoproteota;c__CALKCG01;o__B24;f__B24;g__B24;s__B24 sp001593865"
                    ),
                },
            ],
            id="ar53-taxonomy-rs-and-gb-rows",
        ),
        pytest.param(
            "sample_csv_multi_chunk",
            [
                {
                    "ncbi_id": "ncbi.assembly:GCF_964307495.1",
                    "gtdb_id": (
                        "gtdb:d__Archaea;p__Methanobacteriota;c__Methanobacteria;"
                        "o__Methanobacteriales;f__Methanobacteriaceae;g__Methanocatella;"
                        "s__Methanocatella smithii"
                    ),
                },
                {
                    "ncbi_id": "ncbi.assembly:GCA_001593865.1",
                    "gtdb_id": (
                        "gtdb:d__Archaea;p__Thermoproteota;c__CALKCG01;o__B24;f__B24;g__B24;s__B24 sp001593865"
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
    elif case_kind == "ar53_csv":
        table = _read_validated_csv_slice_table(
            GTDB_DATA_DIR / "taxonomy_samples_post_qsv" / "ar53_taxonomy_r232.csv",
            GTDB_TAXONOMY_SCHEMA,
            indices=(0, 1, 2),
        )
        expected_schema = OUTPUT_SCHEMAS[GTDB_TAXONOMY_TABLE]
    elif case_kind == "sample_csv_multi_chunk":
        part_one = _read_validated_csv_slice_table(
            GTDB_DATA_DIR / "taxonomy_samples_post_qsv" / "ar53_taxonomy_r232.csv",
            GTDB_TAXONOMY_SCHEMA,
            indices=(0,),
        )
        part_two = _read_validated_csv_slice_table(
            GTDB_DATA_DIR / "taxonomy_samples_post_qsv" / "ar53_taxonomy_r232.csv",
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
        expected_schema = NULLABLE_TAXONOMY_SCHEMA

    ctx = TransformContext.for_source(GTDB_TAXONOMY_TABLE, "gtdb_taxonomy/ar53_taxonomy_r232.csv")
    routed = transform_gtdb_taxonomy(table, ctx)

    if not expected_rows:
        assert routed == {}
        return
    assert list(routed) == [GTDB_TAXONOMY_TABLE]
    out_table = routed[GTDB_TAXONOMY_TABLE]
    assert out_table.schema.equals(expected_schema, check_metadata=True)
    assert out_table.to_pylist() == expected_rows


@pytest.mark.parametrize(
    ("rank_file", "indices", "expected_rows", "expected_error_substring"),
    [
        pytest.param(None, (), [], None, id="empty-table"),
        pytest.param(
            "phylum.csv",
            (0,),
            [
                {
                    "gtdb_taxon": "gtdb:p__Thermoplasmatota",
                    "n_genomes": 4799,
                    "n_ncbi_taxa": 5,
                    "ncbi_taxon_list": [
                        {
                            "raw_value": "p__Thermoplasmatota 86.71%",
                            "name": "Thermoplasmatota",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("86.71"),
                        },
                        {
                            "raw_value": "p__Methanobacteriota 11.79%",
                            "name": "Methanobacteriota",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("11.79"),
                        },
                        {
                            "raw_value": "p__ 1.35%",
                            "name": None,
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("1.35"),
                        },
                        {
                            "raw_value": "p__Nitrososphaerota 0.1%",
                            "name": "Nitrososphaerota",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("0.10"),
                        },
                        {
                            "raw_value": "p__Candidatus Aenigmatarchaeota 0.04%",
                            "name": "Candidatus Aenigmatarchaeota",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("0.04"),
                        },
                    ],
                    "rank": "phylum",
                    "release": "232.0",
                    "kingdom": "archaea",
                }
            ],
            None,
            id="phylum-empty-rank-and-single-decimal",
        ),
        pytest.param(
            "class.csv",
            (2,),
            [
                {
                    "gtdb_taxon": "gtdb:c__Methanobacteria",
                    "n_genomes": 1116,
                    "n_ncbi_taxa": 4,
                    "ncbi_taxon_list": [
                        {
                            "raw_value": "c__Methanobacteria 95.88%",
                            "name": "Methanobacteria",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("95.88"),
                        },
                        {
                            "raw_value": "c__ 3.94%",
                            "name": None,
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("3.94"),
                        },
                        {
                            "raw_value": "c__Candidatus Hadarchaeia(p__Candidatus Hadarchaeota) 0.09%",
                            "name": "Candidatus Hadarchaeia",
                            "taxonomic_parent": "Candidatus Hadarchaeota",
                            "taxonomic_parent_rank": "phylum",
                            "percent": Decimal("0.09"),
                        },
                        {
                            "raw_value": "c__Methanomicrobia 0.09%",
                            "name": "Methanomicrobia",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("0.09"),
                        },
                    ],
                    "rank": "class",
                    "release": "232.0",
                    "kingdom": "archaea",
                }
            ],
            None,
            id="class-empty-rank-and-parent-phylum",
        ),
        pytest.param(
            "order.csv",
            (1,),
            [
                {
                    "gtdb_taxon": "gtdb:o__Methanomassiliicoccales",
                    "n_genomes": 731,
                    "n_ncbi_taxa": 4,
                    "ncbi_taxon_list": [
                        {
                            "raw_value": "o__Methanomassiliicoccales 89.6%",
                            "name": "Methanomassiliicoccales",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("89.60"),
                        },
                        {
                            "raw_value": "o__(c__) 8.62%",
                            "name": None,
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": "class",
                            "percent": Decimal("8.62"),
                        },
                        {
                            "raw_value": "o__Methanomicrobiales(c__Methanomicrobia) 1.23%",
                            "name": "Methanomicrobiales",
                            "taxonomic_parent": "Methanomicrobia",
                            "taxonomic_parent_rank": "class",
                            "percent": Decimal("1.23"),
                        },
                        {
                            "raw_value": "o__Thermoplasmatales 0.55%",
                            "name": "Thermoplasmatales",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("0.55"),
                        },
                    ],
                    "rank": "order",
                    "release": "232.0",
                    "kingdom": "archaea",
                }
            ],
            None,
            id="order-parenthetical-and-empty-class",
        ),
        pytest.param(
            "species.csv",
            (0,),
            [
                {
                    "gtdb_taxon": "gtdb:s__Methanocatella smithii",
                    "n_genomes": 186,
                    "n_ncbi_taxa": 3,
                    "ncbi_taxon_list": [
                        {
                            "raw_value": "s__Methanobrevibacter smithii 92.47%",
                            "name": "Methanobrevibacter smithii",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("92.47"),
                        },
                        {
                            "raw_value": "s__(g__) 6.99%",
                            "name": None,
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": "genus",
                            "percent": Decimal("6.99"),
                        },
                        {
                            "raw_value": "s__Methanobrevibacter intestini 0.54%",
                            "name": "Methanobrevibacter intestini",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("0.54"),
                        },
                    ],
                    "rank": "species",
                    "release": "232.0",
                    "kingdom": "archaea",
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
                    "release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "gtdb_taxon": "gtdb:s__Null",
                    "n_genomes": 1,
                    "n_ncbi_taxa": 0,
                    "ncbi_taxon_list": None,
                    "rank": "species",
                    "release": "232.0",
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
                    "release": "232.0",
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
                    "release": "232.0",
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
                    "release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "gtdb_taxon": "s__Null",
                    "n_genomes": 1,
                    "n_ncbi_taxa": 0,
                    "ncbi_taxon_list": None,
                    "rank": "species",
                    "release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "gtdb_taxon": "p__ParentDomain",
                    "n_genomes": 1,
                    "n_ncbi_taxa": 1,
                    "ncbi_taxon_list": "p__(d__Archaea) 100.0%",
                    "rank": "phylum",
                    "release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "gtdb_taxon": "s__Partial",
                    "n_genomes": 2,
                    "n_ncbi_taxa": 2,
                    "ncbi_taxon_list": "s__Valid 50.0%, INVALID_ENTRY",
                    "rank": "species",
                    "release": "232.0",
                    "kingdom": "archaea",
                },
            ],
            schema=NULLABLE_NCBI_TAXON_LIST_SCHEMA,
        )
    else:
        table = _read_validated_csv_slice_table(
            GTDB_VS_NCBI_POST_QSV_DIR / rank_file, GTDB_VS_NCBI_SCHEMA, indices=indices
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


@pytest.mark.parametrize("rank_csv", GTDB_VS_NCBI_RANK_FILES, ids=[p.stem for p in GTDB_VS_NCBI_RANK_FILES])
def test_transform_gtdb_vs_ncbi_all_derived_rank_files(rank_csv: Path) -> None:
    """transform_gtdb_vs_ncbi converts every row across all GTDB-vs-NCBI rank fixtures with no null structs."""
    table = _read_validated_csv_slice_table(rank_csv, GTDB_VS_NCBI_SCHEMA)
    ctx = TransformContext.for_source(GTDB_VS_NCBI_TABLE, f"gtdb_vs_ncbi/{rank_csv.name}")

    routed = transform_gtdb_vs_ncbi(table, ctx)

    assert list(routed) == [GTDB_VS_NCBI_TABLE]
    out_table = routed[GTDB_VS_NCBI_TABLE]
    out_table.validate(full=True)
    assert out_table.num_rows > 0
    assert out_table.schema.equals(OUTPUT_SCHEMAS[GTDB_VS_NCBI_TABLE], check_metadata=True)
    for row in out_table.to_pylist():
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
            "phylum.csv",
            (7,),
            [
                {
                    "ncbi_taxon": "Candidatus Altarchaeota",
                    "n_genomes": 1,
                    "n_gtdb_taxa": 1,
                    "gtdb_taxon_list": [
                        {
                            "raw_value": "p__Acidobacteriota(d__Bacteria) 100.0%",
                            "name": "gtdb:p__Acidobacteriota",
                            "taxonomic_parent": "gtdb:d__Bacteria",
                            "taxonomic_parent_rank": "domain",
                            "percent": Decimal("100.00"),
                        },
                    ],
                    "rank": "phylum",
                    "release": "232.0",
                    "kingdom": "bacteria",
                }
            ],
            None,
            id="phylum-parenthetical-domain",
        ),
        pytest.param(
            "order.csv",
            (5,),
            [
                {
                    "ncbi_taxon": "Candidatus Acidulodesulfobacterales",
                    "n_genomes": 77,
                    "n_gtdb_taxa": 1,
                    "gtdb_taxon_list": [
                        {
                            "raw_value": "o__Acidulodesulfobacterales(c__SZUA-79) 100.0%",
                            "name": "gtdb:o__Acidulodesulfobacterales",
                            "taxonomic_parent": "gtdb:c__SZUA-79",
                            "taxonomic_parent_rank": "class",
                            "percent": Decimal("100.00"),
                        },
                    ],
                    "rank": "order",
                    "release": "232.0",
                    "kingdom": "bacteria",
                }
            ],
            None,
            id="order-parenthetical-class",
        ),
        pytest.param(
            "genus.csv",
            (5,),
            [
                {
                    "ncbi_taxon": "Candidatus Scybalocola (ex Gilroy et al. 2021)",
                    "n_genomes": 40,
                    "n_gtdb_taxa": 3,
                    "gtdb_taxon_list": [
                        {
                            "raw_value": "g__Scatacola_A(f__CAG-239) 77.5%",
                            "name": "gtdb:g__Scatacola_A",
                            "taxonomic_parent": "gtdb:f__CAG-239",
                            "taxonomic_parent_rank": "family",
                            "percent": Decimal("77.50"),
                        },
                        {
                            "raw_value": "g__Catenibacillus 12.5%",
                            "name": "gtdb:g__Catenibacillus",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("12.50"),
                        },
                        {
                            "raw_value": "g__Scybalocola_A 10.0%",
                            "name": "gtdb:g__Scybalocola_A",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("10.00"),
                        },
                    ],
                    "rank": "genus",
                    "release": "232.0",
                    "kingdom": "bacteria",
                }
            ],
            None,
            id="genus-three-taxa-with-parent-family",
        ),
        pytest.param(
            "species.csv",
            (1, 4),
            [
                {
                    "ncbi_taxon": "Shigella flexneri",
                    "n_genomes": 1022,
                    "n_gtdb_taxa": 7,
                    "gtdb_taxon_list": [
                        {
                            "raw_value": "s__ECMA0423 sp047199055 82.88%",
                            "name": "gtdb:s__ECMA0423 sp047199055",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("82.88"),
                        },
                        {
                            "raw_value": "s__Escherichia coli 15.95%",
                            "name": "gtdb:s__Escherichia coli",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("15.95"),
                        },
                        {
                            "raw_value": "s__G047199095 sp047199095 0.78%",
                            "name": "gtdb:s__G047199095 sp047199095",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("0.78"),
                        },
                        {
                            "raw_value": "s__Enterobacter flexneri_A 0.1%",
                            "name": "gtdb:s__Enterobacter flexneri_A",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("0.10"),
                        },
                        {
                            "raw_value": "s__Enterobacter flexneri_B 0.1%",
                            "name": "gtdb:s__Enterobacter flexneri_B",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("0.10"),
                        },
                        {
                            "raw_value": "s__Escherichia hormaechei_A 0.1%",
                            "name": "gtdb:s__Escherichia hormaechei_A",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("0.10"),
                        },
                        {
                            "raw_value": "s__Escherichia boydii 0.1%",
                            "name": "gtdb:s__Escherichia boydii",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("0.10"),
                        },
                    ],
                    "rank": "species",
                    "release": "232.0",
                    "kingdom": "bacteria",
                },
                {
                    "ncbi_taxon": "Candidatus Excrementavichristensenella intestinipullorum",
                    "n_genomes": 4,
                    "n_gtdb_taxa": 1,
                    "gtdb_taxon_list": [
                        {
                            "raw_value": "s__Excrementavichristensenella intestinipullorum 100.0%",
                            "name": "gtdb:s__Excrementavichristensenella intestinipullorum",
                            "taxonomic_parent": None,
                            "taxonomic_parent_rank": None,
                            "percent": Decimal("100.00"),
                        },
                    ],
                    "rank": "species",
                    "release": "232.0",
                    "kingdom": "bacteria",
                },
            ],
            None,
            id="species-multi-and-candidatus-hundred-percent",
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
                    "release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "ncbi_taxon": "Empty",
                    "n_genomes": 1,
                    "n_gtdb_taxa": 0,
                    "gtdb_taxon_list": [],
                    "rank": "species",
                    "release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "ncbi_taxon": "Null",
                    "n_genomes": 1,
                    "n_gtdb_taxa": 0,
                    "gtdb_taxon_list": None,
                    "rank": "species",
                    "release": "232.0",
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
                    "release": "232.0",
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
                    "release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "ncbi_taxon": "s__Empty",
                    "n_genomes": 1,
                    "n_gtdb_taxa": 0,
                    "gtdb_taxon_list": "",
                    "rank": "species",
                    "release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "ncbi_taxon": "s__Null",
                    "n_genomes": 1,
                    "n_gtdb_taxa": 0,
                    "gtdb_taxon_list": None,
                    "rank": "species",
                    "release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "ncbi_taxon": "s__Partial",
                    "n_genomes": 2,
                    "n_gtdb_taxa": 2,
                    "gtdb_taxon_list": "s__Valid 50.0%, INVALID_ENTRY",
                    "rank": "species",
                    "release": "232.0",
                    "kingdom": "archaea",
                },
            ],
            schema=NULLABLE_GTDB_TAXON_LIST_SCHEMA,
        )
    else:
        table = _read_validated_csv_slice_table(
            NCBI_VS_GTDB_POST_QSV_DIR / rank_file, NCBI_VS_GTDB_SCHEMA, indices=indices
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


@pytest.mark.parametrize("rank_csv", NCBI_VS_GTDB_RANK_FILES, ids=[p.stem for p in NCBI_VS_GTDB_RANK_FILES])
def test_transform_ncbi_vs_gtdb_all_derived_rank_files(rank_csv: Path) -> None:
    """transform_ncbi_vs_gtdb converts every row across all NCBI-vs-GTDB rank fixtures with no null structs."""
    table = _read_validated_csv_slice_table(rank_csv, NCBI_VS_GTDB_SCHEMA)
    ctx = TransformContext.for_source(NCBI_VS_GTDB_TABLE, f"ncbi_vs_gtdb/{rank_csv.name}")

    routed = transform_ncbi_vs_gtdb(table, ctx)

    assert list(routed) == [NCBI_VS_GTDB_TABLE]
    out_table = routed[NCBI_VS_GTDB_TABLE]
    out_table.validate(full=True)
    assert out_table.num_rows > 0
    assert out_table.schema.equals(OUTPUT_SCHEMAS[NCBI_VS_GTDB_TABLE], check_metadata=True)
    for row in out_table.to_pylist():
        assert not RANK_PREFIX_RE.match(row["ncbi_taxon"])
        items = row["gtdb_taxon_list"]
        assert len(items) == row["n_gtdb_taxa"]
        assert all(item is not None and (item["name"] is None or item["name"].startswith("gtdb:")) for item in items)


@pytest.mark.parametrize(
    "sample_stem",
    ["ar53_taxonomy_r232", "bac120_taxonomy_r232", "all_taxonomy_r232"],
    ids=["ar53", "bac120", "all"],
)
def test_transform_gtdb_taxonomy_matches_post_transform_fixtures(sample_stem: str) -> None:
    """transform_gtdb_taxonomy output on taxonomy_samples_post_qsv matches taxonomy_samples_post_transform."""
    table = _read_validated_csv_slice_table(
        GTDB_DATA_DIR / "taxonomy_samples_post_qsv" / f"{sample_stem}.csv",
        GTDB_TAXONOMY_SCHEMA,
    )
    ctx = TransformContext.for_source(GTDB_TAXONOMY_TABLE, f"gtdb_taxonomy/{sample_stem}.csv")

    routed = transform_gtdb_taxonomy(table, ctx)

    assert list(routed) == [GTDB_TAXONOMY_TABLE]
    out_table = routed[GTDB_TAXONOMY_TABLE]
    assert out_table.schema.equals(OUTPUT_SCHEMAS[GTDB_TAXONOMY_TABLE], check_metadata=True)
    assert out_table.to_pylist() == load_json_records(
        GTDB_DATA_DIR / "taxonomy_samples_post_transform" / f"{sample_stem}.json"
    )


@pytest.mark.parametrize(
    ("table_name", "fixture_rel"),
    [
        pytest.param(GTDB_METADATA_TABLE, "metadata_samples/ar53_metadata_r232.tsv", id="gtdb-metadata-ar53"),
        pytest.param(
            GTDB_METADATA_TABLE,
            "metadata_samples/bac120_metadata_r232.tsv",
            id="gtdb-metadata-bac120",
        ),
        pytest.param(GTDB_TAXONOMY_TABLE, "taxonomy_samples/ar53_taxonomy_r232.tsv", id="gtdb-taxonomy-ar53"),
        pytest.param(
            GTDB_TAXONOMY_TABLE,
            "taxonomy_samples/bac120_taxonomy_r232.tsv",
            id="gtdb-taxonomy-bac120",
        ),
        pytest.param(
            GTDB_VS_NCBI_TABLE,
            "x_vs_y_samples_derived/gtdb_vs_ncbi_r232_archaea.xlsx/order.csv",
            id="gtdb-vs-ncbi-order",
        ),
        pytest.param(
            NCBI_VS_GTDB_TABLE,
            "x_vs_y_samples_derived/ncbi_vs_gtdb_r232_bacteria.xlsx/order.csv",
            id="ncbi-vs-gtdb-order",
        ),
    ],
)
def test_gtdb_bundled_schemas_validate_fixtures(
    table_name: str,
    fixture_rel: str,
    qsv_cmd: str,
    tmp_path: Path,
) -> None:
    """Each bundled GTDB JSON Schema validates representative XSV fixture rows via qsv without rejections."""
    src_path = GTDB_DATA_DIR / fixture_rel
    staged_path = tmp_path / src_path.name
    staged_path.write_text(src_path.read_text(encoding="utf-8"), encoding="utf-8")

    validated_schema = ValidatedXsvSchema.from_file(ENTITY_SCHEMAS[table_name])
    work_paths = XsvWorkPaths.create(
        qsv_cmd=qsv_cmd,
        validated_schema=validated_schema,
        work_dir=tmp_path / "work",
    )
    outcome = stage_and_validate_local_xsv(
        staged_path,
        f"{table_name}/{src_path.name}",
        work_paths,
        prefix=table_name,
    )

    assert outcome.errors == []
    assert outcome.validated_file_path is not None
