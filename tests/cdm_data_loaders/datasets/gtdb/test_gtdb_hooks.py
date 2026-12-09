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
GTDB_VS_NCBI_DERIVED_DIR: Final[Path] = GTDB_DATA_DIR / "x_vs_y_derived" / "gtdb_vs_ncbi_r232_archaea.xlsx"
NCBI_VS_GTDB_DERIVED_DIR: Final[Path] = GTDB_DATA_DIR / "x_vs_y_derived" / "ncbi_vs_gtdb_r232_archaea.xlsx"

GTDB_VS_NCBI_RANK_FILES: Final[tuple[Path, ...]] = tuple(sorted(GTDB_VS_NCBI_DERIVED_DIR.glob("*.tsv")))
NCBI_VS_GTDB_RANK_FILES: Final[tuple[Path, ...]] = tuple(sorted(NCBI_VS_GTDB_DERIVED_DIR.glob("*.tsv")))

GTDB_TABLES: Final[tuple[str, ...]] = (
    GTDB_METADATA_TABLE,
    GTDB_TAXONOMY_TABLE,
    GTDB_VS_NCBI_TABLE,
    NCBI_VS_GTDB_TABLE,
)

EXPECTED_OUTPUT_SCHEMAS: Final[dict[str, pa.Schema]] = {
    GTDB_METADATA_TABLE: GTDB_METADATA_SCHEMA,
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


def _read_tsv_slice_table(
    tsv_path: Path,
    schema: pa.Schema,
    *,
    indices: Sequence[int] | None = None,
) -> pa.Table:
    """Read selected data rows (or all rows) from a plain or gzipped GTDB TSV fixture into a ``pa.Table``.

    :param tsv_path: path to ``.tsv`` or ``.tsv.gz`` fixture
    :type tsv_path: Path
    :param schema: target PyArrow schema for the table
    :type schema: pa.Schema
    :param indices: optional zero-based data row indices to extract without scanning the remainder of the file
    :type indices: Sequence[int] | None
    :return: PyArrow table populated with selected fixture rows
    :rtype: pa.Table
    """
    if indices is not None and not indices:
        return schema.empty_table()
    opener = gzip.open if tsv_path.suffix == ".gz" else Path.open
    with opener(tsv_path, "rt", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(
            fh,
            delimiter="\t",
            quotechar='"',
            escapechar="\\",
            doublequote=False,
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
    assert list(RANK_PERCENT_SCHEMA.names) == ["name", "percent"]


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


@pytest.mark.parametrize(
    ("fixture_rel", "indices"),
    [
        pytest.param(None, (), id="empty-table"),
        pytest.param("metadata/ar53_metadata.tsv", (0, 1), id="ar53-metadata-tsv"),
        pytest.param("metadata/ar53_metadata.tsv.gz", (0, 1), id="ar53-metadata-tsv-gz"),
        pytest.param("metadata/bac120_metadata_r232.tsv", (0, 1), id="bac120-metadata-tsv"),
    ],
)
def test_transform_gtdb_metadata_cases(
    fixture_rel: str | None,
    indices: tuple[int, ...],
) -> None:
    """transform_gtdb_metadata drops empty tables and passes real GTDB metadata slices through unchanged."""
    table = (
        GTDB_METADATA_SCHEMA.empty_table()
        if fixture_rel is None
        else _read_tsv_slice_table(GTDB_DATA_DIR / fixture_rel, GTDB_METADATA_SCHEMA, indices=indices)
    )
    ctx = TransformContext.for_source(GTDB_METADATA_TABLE, fixture_rel or "gtdb_metadata/empty.tsv")

    routed = transform_gtdb_metadata(table, ctx)

    if fixture_rel is None:
        assert routed == {}
        return
    assert list(routed) == [GTDB_METADATA_TABLE]
    routed[GTDB_METADATA_TABLE].validate(full=True)
    assert routed[GTDB_METADATA_TABLE].schema.equals(OUTPUT_SCHEMAS[GTDB_METADATA_TABLE], check_metadata=True)
    assert routed[GTDB_METADATA_TABLE].equals(table, check_metadata=True)


@pytest.mark.parametrize(
    ("case_kind", "expected_rows"),
    [
        pytest.param("empty", [], id="empty-table"),
        pytest.param(
            "ar53_tsv",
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
                    "ncbi_id": "ncbi.assembly:GCA_048462655.1",
                    "gtdb_id": (
                        "gtdb:d__Archaea;p__Methanobacteriota;c__Methanobacteria;"
                        "o__Methanobacteriales;f__Methanobacteriaceae;g__Methanocatella;"
                        "s__Methanocatella smithii"
                    ),
                },
                {
                    "ncbi_id": "ncbi.assembly:GCA_023425195.1",
                    "gtdb_id": (
                        "gtdb:d__Archaea;p__Methanobacteriota;c__Methanobacteria;"
                        "o__Methanobacteriales;f__Methanobacteriaceae;g__Methanocatella;"
                        "s__Methanocatella smithii"
                    ),
                },
            ],
            id="ar53-taxonomy-rs-and-gb-rows",
        ),
        pytest.param(
            "ar53_gz_multi_chunk",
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
                    "ncbi_id": "ncbi.assembly:GCA_048462655.1",
                    "gtdb_id": (
                        "gtdb:d__Archaea;p__Methanobacteriota;c__Methanobacteria;"
                        "o__Methanobacteriales;f__Methanobacteriaceae;g__Methanocatella;"
                        "s__Methanocatella smithii"
                    ),
                },
            ],
            id="ar53-taxonomy-gzip-multi-chunk",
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
    elif case_kind == "ar53_tsv":
        table = _read_tsv_slice_table(
            GTDB_DATA_DIR / "taxonomy" / "ar53_taxonomy.tsv",
            GTDB_TAXONOMY_SCHEMA,
            indices=(0, 1, 2),
        )
        expected_schema = OUTPUT_SCHEMAS[GTDB_TAXONOMY_TABLE]
    elif case_kind == "ar53_gz_multi_chunk":
        part_one = _read_tsv_slice_table(
            GTDB_DATA_DIR / "taxonomy" / "ar53_taxonomy.tsv.gz",
            GTDB_TAXONOMY_SCHEMA,
            indices=(0,),
        )
        part_two = _read_tsv_slice_table(
            GTDB_DATA_DIR / "taxonomy" / "ar53_taxonomy.tsv.gz",
            GTDB_TAXONOMY_SCHEMA,
            indices=(1,),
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

    ctx = TransformContext.for_source(GTDB_TAXONOMY_TABLE, "gtdb_taxonomy/ar53_taxonomy.tsv")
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
            "phylum.tsv",
            (0,),
            [
                {
                    "gtdb_taxon": "gtdb:p__Thermoplasmatota",
                    "n_genomes": 4799,
                    "n_ncbi_taxa": 5,
                    "ncbi_taxon_list": [
                        {"name": "Thermoplasmatota", "percent": Decimal("86.71")},
                        {"name": "Methanobacteriota", "percent": Decimal("11.79")},
                        {"name": "", "percent": Decimal("1.35")},
                        {"name": "Nitrososphaerota", "percent": Decimal("0.1")},
                        {"name": "Candidatus Aenigmatarchaeota", "percent": Decimal("0.04")},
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
            "class.tsv",
            (7,),
            [
                {
                    "gtdb_taxon": "gtdb:c__Methanobacteria",
                    "n_genomes": 1116,
                    "n_ncbi_taxa": 4,
                    "ncbi_taxon_list": [
                        {"name": "Methanobacteria", "percent": Decimal("95.88")},
                        {"name": "", "percent": Decimal("3.94")},
                        {"name": "Candidatus Hadarchaeia(p__Candidatus Hadarchaeota)", "percent": Decimal("0.09")},
                        {"name": "Methanomicrobia", "percent": Decimal("0.09")},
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
            "order.tsv",
            (0,),
            [
                {
                    "gtdb_taxon": "gtdb:o__Halobacteriales",
                    "n_genomes": 1388,
                    "n_ncbi_taxa": 4,
                    "ncbi_taxon_list": [
                        {"name": "Halobacteriales", "percent": Decimal("97.12")},
                        {"name": "(c__)", "percent": Decimal("2.52")},
                        {"name": "Candidatus Hikarchaeales(c__Candidatus Hikarchaeia)", "percent": Decimal("0.22")},
                        {"name": "Halorutilales", "percent": Decimal("0.14")},
                    ],
                    "rank": "order",
                    "release": "232.0",
                    "kingdom": "archaea",
                }
            ],
            None,
            id="order-parenthetical-empty-class",
        ),
        pytest.param(
            "species.tsv",
            (0,),
            [
                {
                    "gtdb_taxon": "gtdb:s__Methanocatella smithii",
                    "n_genomes": 186,
                    "n_ncbi_taxa": 3,
                    "ncbi_taxon_list": [
                        {"name": "Methanobrevibacter smithii", "percent": Decimal("92.47")},
                        {"name": "(g__)", "percent": Decimal("6.99")},
                        {"name": "Methanobrevibacter intestini", "percent": Decimal("0.54")},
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
                    "gtdb_taxon": "gtdb:s__Partial",
                    "n_genomes": 2,
                    "n_ncbi_taxa": 2,
                    "ncbi_taxon_list": [
                        {"name": "Valid", "percent": Decimal("50.0")},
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
        table = _read_tsv_slice_table(GTDB_VS_NCBI_DERIVED_DIR / rank_file, GTDB_VS_NCBI_SCHEMA, indices=indices)

    ctx = TransformContext.for_source(GTDB_VS_NCBI_TABLE, f"gtdb_vs_ncbi/{rank_file or 'empty.tsv'}")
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


@pytest.mark.parametrize("rank_tsv", GTDB_VS_NCBI_RANK_FILES, ids=[p.stem for p in GTDB_VS_NCBI_RANK_FILES])
def test_transform_gtdb_vs_ncbi_all_derived_rank_files(rank_tsv: Path) -> None:
    """transform_gtdb_vs_ncbi converts every row across all GTDB-vs-NCBI rank fixtures with no null structs."""
    table = _read_tsv_slice_table(rank_tsv, GTDB_VS_NCBI_SCHEMA)
    ctx = TransformContext.for_source(GTDB_VS_NCBI_TABLE, f"gtdb_vs_ncbi/{rank_tsv.name}")

    routed = transform_gtdb_vs_ncbi(table, ctx)

    assert list(routed) == [GTDB_VS_NCBI_TABLE]
    out_table = routed[GTDB_VS_NCBI_TABLE]
    out_table.validate(full=True)
    assert out_table.schema.equals(OUTPUT_SCHEMAS[GTDB_VS_NCBI_TABLE], check_metadata=True)
    for row in out_table.to_pylist():
        assert row["gtdb_taxon"].startswith("gtdb:")
        items = row["ncbi_taxon_list"]
        assert len(items) == row["n_ncbi_taxa"]
        assert all(item is not None and not RANK_PREFIX_RE.match(item["name"]) for item in items)


@pytest.mark.parametrize(
    ("rank_file", "indices", "expected_rows", "expected_error_substring"),
    [
        pytest.param(None, (), [], None, id="empty-table"),
        pytest.param(
            "phylum.tsv",
            (0,),
            [
                {
                    "ncbi_taxon": "Thermoplasmatota",
                    "n_genomes": 4162,
                    "n_gtdb_taxa": 2,
                    "gtdb_taxon_list": [
                        {"name": "gtdb:p__Thermoplasmatota", "percent": Decimal("99.98")},
                        {"name": "gtdb:p__Micrarchaeota", "percent": Decimal("0.02")},
                    ],
                    "rank": "phylum",
                    "release": "232.0",
                    "kingdom": "archaea",
                }
            ],
            None,
            id="phylum-two-taxa",
        ),
        pytest.param(
            "order.tsv",
            (0,),
            [
                {
                    "ncbi_taxon": "Halobacteriales",
                    "n_genomes": 1357,
                    "n_gtdb_taxa": 3,
                    "gtdb_taxon_list": [
                        {"name": "gtdb:o__Halobacteriales", "percent": Decimal("99.34")},
                        {"name": "gtdb:o__JACPAO01(c__E2)", "percent": Decimal("0.59")},
                        {"name": "gtdb:o__JACQPN01(c__SW-10-69-26)", "percent": Decimal("0.07")},
                    ],
                    "rank": "order",
                    "release": "232.0",
                    "kingdom": "archaea",
                }
            ],
            None,
            id="order-parenthetical-classes",
        ),
        pytest.param(
            "genus.tsv",
            (0,),
            [
                {
                    "ncbi_taxon": "Methanobrevibacter",
                    "n_genomes": 620,
                    "n_gtdb_taxa": 12,
                    "gtdb_taxon_list": [
                        {"name": "gtdb:g__Methanocatella", "percent": Decimal("76.61")},
                        {"name": "gtdb:g__Methanobrevibacter", "percent": Decimal("11.94")},
                        {"name": "gtdb:g__Methanarmilla", "percent": Decimal("4.84")},
                        {"name": "gtdb:g__Methanobinarius", "percent": Decimal("2.42")},
                        {"name": "gtdb:g__Methanobrevibacter_A", "percent": Decimal("2.26")},
                        {"name": "gtdb:g__JAHKLT01", "percent": Decimal("0.48")},
                        {"name": "gtdb:g__Methanovirga", "percent": Decimal("0.32")},
                        {"name": "gtdb:g__Methanorudis", "percent": Decimal("0.32")},
                        {"name": "gtdb:g__Methanobaculum", "percent": Decimal("0.32")},
                        {"name": "gtdb:g__Methanoflexus", "percent": Decimal("0.16")},
                        {"name": "gtdb:g__Methanacia", "percent": Decimal("0.16")},
                        {"name": "gtdb:g__CADBMS01", "percent": Decimal("0.16")},
                    ],
                    "rank": "genus",
                    "release": "232.0",
                    "kingdom": "archaea",
                }
            ],
            None,
            id="genus-twelve-taxa",
        ),
        pytest.param(
            "species.tsv",
            (0, 4),
            [
                {
                    "ncbi_taxon": "Methanobrevibacter smithii",
                    "n_genomes": 212,
                    "n_gtdb_taxa": 2,
                    "gtdb_taxon_list": [
                        {"name": "gtdb:s__Methanocatella smithii", "percent": Decimal("81.13")},
                        {"name": "gtdb:s__Methanocatella intestini", "percent": Decimal("18.87")},
                    ],
                    "rank": "species",
                    "release": "232.0",
                    "kingdom": "archaea",
                },
                {
                    "ncbi_taxon": "Candidatus Methanoculleus thermohydrogenotrophicum",
                    "n_genomes": 28,
                    "n_gtdb_taxa": 1,
                    "gtdb_taxon_list": [
                        {"name": "gtdb:s__Methanoculleus thermohydrogenotrophicum", "percent": Decimal("100.0")},
                    ],
                    "rank": "species",
                    "release": "232.0",
                    "kingdom": "archaea",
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
                    "gtdb_taxon_list": [{"name": "gtdb:c__", "percent": Decimal("100.0")}],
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
                        {"name": "gtdb:s__Valid", "percent": Decimal("50.0")},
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
        table = _read_tsv_slice_table(NCBI_VS_GTDB_DERIVED_DIR / rank_file, NCBI_VS_GTDB_SCHEMA, indices=indices)

    ctx = TransformContext.for_source(NCBI_VS_GTDB_TABLE, f"ncbi_vs_gtdb/{rank_file or 'empty.tsv'}")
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


@pytest.mark.parametrize("rank_tsv", NCBI_VS_GTDB_RANK_FILES, ids=[p.stem for p in NCBI_VS_GTDB_RANK_FILES])
def test_transform_ncbi_vs_gtdb_all_derived_rank_files(rank_tsv: Path) -> None:
    """transform_ncbi_vs_gtdb converts every row across all NCBI-vs-GTDB rank fixtures with no null structs."""
    table = _read_tsv_slice_table(rank_tsv, NCBI_VS_GTDB_SCHEMA)
    ctx = TransformContext.for_source(NCBI_VS_GTDB_TABLE, f"ncbi_vs_gtdb/{rank_tsv.name}")

    routed = transform_ncbi_vs_gtdb(table, ctx)

    assert list(routed) == [NCBI_VS_GTDB_TABLE]
    out_table = routed[NCBI_VS_GTDB_TABLE]
    out_table.validate(full=True)
    assert out_table.schema.equals(OUTPUT_SCHEMAS[NCBI_VS_GTDB_TABLE], check_metadata=True)
    for row in out_table.to_pylist():
        assert not RANK_PREFIX_RE.match(row["ncbi_taxon"])
        items = row["gtdb_taxon_list"]
        assert len(items) == row["n_gtdb_taxa"]
        assert all(item is not None and item["name"].startswith("gtdb:") for item in items)


@pytest.mark.parametrize(
    ("table_name", "fixture_rel", "has_header_line", "row_limit"),
    [
        pytest.param(GTDB_METADATA_TABLE, "metadata/ar53_metadata.tsv", True, 5, id="gtdb-metadata-ar53-slice"),
        pytest.param(GTDB_METADATA_TABLE, "metadata/bac120_metadata_r232.tsv", True, None, id="gtdb-metadata-bac120"),
        pytest.param(GTDB_TAXONOMY_TABLE, "taxonomy/ar53_taxonomy.tsv", False, None, id="gtdb-taxonomy-ar53"),
        pytest.param(
            GTDB_VS_NCBI_TABLE,
            "x_vs_y_derived/gtdb_vs_ncbi_r232_archaea.xlsx/order.tsv",
            True,
            None,
            id="gtdb-vs-ncbi-order",
        ),
        pytest.param(
            NCBI_VS_GTDB_TABLE,
            "x_vs_y_derived/ncbi_vs_gtdb_r232_archaea.xlsx/order.tsv",
            True,
            None,
            id="ncbi-vs-gtdb-order",
        ),
    ],
)
def test_gtdb_bundled_schemas_validate_fixtures(
    table_name: str,
    fixture_rel: str,
    has_header_line: bool,
    row_limit: int | None,
    qsv_cmd: str,
    tmp_path: Path,
) -> None:
    """Each bundled GTDB JSON Schema validates representative TSV fixture rows via qsv without rejections."""
    src_path = GTDB_DATA_DIR / fixture_rel
    staged_path = tmp_path / src_path.name
    with src_path.open("r", encoding="utf-8") as fh:
        if row_limit is None:
            lines = fh.readlines()
        else:
            stop = (1 if has_header_line else 0) + row_limit
            lines = list(itertools.islice(fh, stop))
    if not has_header_line:
        lines = lines[1:]
    staged_path.write_text("".join(lines), encoding="utf-8")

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
