"""Bundled XSV schema registry, PyArrow table transforms, and output schemas for GTDB."""

from pathlib import Path
from typing import Final

import pyarrow as pa
from frozendict import frozendict

from cdm_data_loaders.core.registry import ArrowTableTransformFn, TransformContext
from cdm_data_loaders.core.transforms.pyarrow_transforms import (
    NullSentinelOptions,
    RegexParseOptions,
    null_sentinel,
    preferred_prefix,
    regex_parse,
    regex_replace,
    split_column_to_list,
    to_boolean,
)
from cdm_data_loaders.schemas.gtdb.schema import (
    GTDB_METADATA_SCHEMA,
    GTDB_METADATA_SCHEMA_FILE,
    GTDB_METADATA_TABLE,
    GTDB_TAXONOMY_SCHEMA,
    GTDB_TAXONOMY_SCHEMA_FILE,
    GTDB_TAXONOMY_TABLE,
    GTDB_VS_NCBI_SCHEMA,
    GTDB_VS_NCBI_SCHEMA_FILE,
    GTDB_VS_NCBI_TABLE,
    NCBI_VS_GTDB_SCHEMA,
    NCBI_VS_GTDB_SCHEMA_FILE,
    NCBI_VS_GTDB_TABLE,
)

LETTER_TO_RANK: Final[frozendict[str, str]] = frozendict(
    {
        "k": "kingdom",
        "d": "domain",
        "p": "phylum",
        "c": "class",
        "o": "order",
        "f": "family",
        "g": "genus",
        "s": "species",
        "x": "unspecified",
    }
)

ENTITY_SCHEMAS: Final[dict[str, Path]] = {
    GTDB_METADATA_TABLE: GTDB_METADATA_SCHEMA_FILE,
    GTDB_TAXONOMY_TABLE: GTDB_TAXONOMY_SCHEMA_FILE,
    GTDB_VS_NCBI_TABLE: GTDB_VS_NCBI_SCHEMA_FILE,
    NCBI_VS_GTDB_TABLE: NCBI_VS_GTDB_SCHEMA_FILE,
}

NCBI_PREFIX_PATTERN: Final[str] = r"^(GB|RS)_"
RANK_PREFIX_PATTERN: Final[str] = r"^[a-z]__"
TAXON_LIST_DELIMITER: Final[str] = ", "
NCBI_TAXON_PERCENT_PATTERN: Final[str] = (
    r"^("  # \1: full string
    r"[a-z]__(.*?)"  # \2: rank name
    r"(?:\("  # start optional brackets
    r"([a-z])__(.*?)"  # optional rank \3, optional name \4
    r"\))?"  # end optional brackets
    r" (\d+\.\d+)%"  # \5: percentage
    r")$"
)
GTDB_TAXON_PERCENT_PATTERN: Final[str] = (
    r"^("  # \1: whole string
    r"(?:([a-z]__.+?)|[a-z]__)"  # \2: rank name
    r"(?:\("  # start optional brackets
    r"(?:(([a-z])__.+?)|([a-z])__)"  # optional rank/name
    r"\))?"  # end optional brackets
    r" (\d+\.\d+)%"  # \6:  percentage
    r")$"
)

NCBI_RANK_PERCENT_OUTPUT_MAPPING: Final[frozendict[str, str]] = frozendict(
    {
        "raw_value": r"\1",
        "name": r"\2",
        "taxonomic_parent": r"\4",
        "taxonomic_parent_rank": r"\3",
        "percent": r"\5",
    }
)

GTDB_RANK_PERCENT_OUTPUT_MAPPING: Final[frozendict[str, str]] = frozendict(
    {
        "raw_value": r"\1",
        "name": r"\2",
        "taxonomic_parent": r"\3",
        "taxonomic_parent_rank": r"\4\5",
        "percent": r"\6",
    }
)

RANK_PERCENT_SCHEMA: Final[pa.StructType] = pa.struct(
    [
        pa.field(
            "raw_value",
            pa.string(),
            nullable=False,
            metadata={
                "comment": (
                    "Unparsed value from original spreadsheet with name and single letter designator of "
                    "taxonomic group; may include the taxonomic parent group."
                )
            },
        ),
        pa.field(
            "name",
            pa.string(),
            nullable=True,
            metadata={
                "comment": "Taxonomic group name (n.b. may be a species, genus, family, order, class, phylum, etc.)"
            },
        ),
        pa.field(
            "taxonomic_parent",
            pa.string(),
            nullable=True,
            metadata={"comment": "Taxonomic parent group (if available)"},
        ),
        pa.field(
            "taxonomic_parent_rank",
            pa.string(),
            nullable=True,
            metadata={"comment": "Rank of the taxonomic parent group (if available)"},
        ),
        pa.field("percent", pa.decimal128(5, 2), nullable=False, metadata={"comment": "Percentage match"}),
    ]
)

RANK_PERCENT_LIST_TYPE: Final[pa.ListType] = pa.list_(RANK_PERCENT_SCHEMA)

METADATA_OUTPUT_FIELD_TYPES: Final[frozendict[str, pa.DataType]] = frozendict(
    {
        "gtdb_representative": pa.bool_(),
        "gtdb_taxonomy": pa.list_(pa.string()),
        "gtdb_type_species_of_genus": pa.bool_(),
        "lsu_silva_23s_taxonomy": pa.list_(pa.string()),
        "mimag_high_quality": pa.bool_(),
        "mimag_low_quality": pa.bool_(),
        "mimag_medium_quality": pa.bool_(),
        "ncbi_species_taxid": pa.string(),
        "ncbi_taxid": pa.string(),
        "ncbi_taxonomy": pa.list_(pa.string()),
        "ncbi_taxonomy_unfiltered": pa.list_(pa.string()),
        "ssu_gg_taxonomy": pa.list_(pa.string()),
        "ssu_silva_taxonomy": pa.list_(pa.string()),
    }
)

GTDB_RELEASE_FIELD: Final[pa.Field] = pa.field(
    "gtdb_release",
    pa.string(),
    nullable=True,
    metadata={"comment": "GTDB release version string (e.g. 232.0).", "jsonschema_type": "string"},
)

GTDB_METADATA_OUTPUT_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        *[
            field.with_type(METADATA_OUTPUT_FIELD_TYPES[field.name])
            if field.name in METADATA_OUTPUT_FIELD_TYPES
            else field
            for field in GTDB_METADATA_SCHEMA
        ],
        GTDB_RELEASE_FIELD,
    ],
    metadata=GTDB_METADATA_SCHEMA.metadata,
)

GTDB_TAXONOMY_OUTPUT_SCHEMA: Final[pa.Schema] = GTDB_TAXONOMY_SCHEMA.append(GTDB_RELEASE_FIELD)

GTDB_VS_NCBI_OUTPUT_SCHEMA: Final[pa.Schema] = GTDB_VS_NCBI_SCHEMA.set(
    GTDB_VS_NCBI_SCHEMA.get_field_index("ncbi_taxon_list"),
    GTDB_VS_NCBI_SCHEMA.field("ncbi_taxon_list").with_type(RANK_PERCENT_LIST_TYPE),
)

NCBI_VS_GTDB_OUTPUT_SCHEMA: Final[pa.Schema] = NCBI_VS_GTDB_SCHEMA.set(
    NCBI_VS_GTDB_SCHEMA.get_field_index("gtdb_taxon_list"),
    NCBI_VS_GTDB_SCHEMA.field("gtdb_taxon_list").with_type(RANK_PERCENT_LIST_TYPE),
)


def _expand_parent_rank_letters(table: pa.Table, list_col: str) -> pa.Table:
    """Expand single-letter rank abbreviations in ``taxonomic_parent_rank`` and normalize empty strings to null.

    :param table: PyArrow table containing a parsed rank-percent struct list column.
    :type table: pa.Table
    :param list_col: Name of the list column containing ``RANK_PERCENT_SCHEMA`` structs.
    :type list_col: str
    :return: Updated PyArrow table with full rank names and null empty entries.
    :rtype: pa.Table
    """
    for letter, rank_name in LETTER_TO_RANK.items():
        table = regex_replace(table, (list_col, "taxonomic_parent_rank"), f"^{letter}$", rank_name)
    return null_sentinel(table, (list_col, "taxonomic_parent_rank"), options=NullSentinelOptions(strip=False))


def _with_gtdb_release(table: pa.Table, release: str | None) -> pa.Table:
    """Append a nullable GTDB release column populated with ``release``.

    :param pa.Table table: transformed GTDB table batch
    :param str | None release: GTDB release string, or ``None`` when unavailable
    :return pa.Table: table with ``gtdb_release`` appended
    """
    return table.append_column(GTDB_RELEASE_FIELD, pa.array([release] * table.num_rows, type=pa.string()))


def transform_gtdb_metadata(
    table: pa.Table,
    ctx: TransformContext,
    *,
    release: str | None = None,
) -> dict[str, pa.Table]:
    """Post-process a validated GTDB metadata PyArrow batch.

    :param pa.Table table: validated PyArrow table batch from ``gtdb_metadata``
    :param TransformContext ctx: transform context carrying the input table name and source file metadata
    :param str | None release: GTDB release string to populate on every row
    :return dict[str, pa.Table]: mapping routing processed rows to ``gtdb_metadata`` (or empty dict for 0-row input)
    """
    del ctx
    if table.num_rows == 0:
        return {}

    for col in ("accession", "gtdb_genome_representative"):
        table = regex_replace(table, col, NCBI_PREFIX_PATTERN, "")
        table = preferred_prefix(table, col, "ncbi.assembly")
    for col in (
        "gtdb_representative",
        "gtdb_type_species_of_genus",
        "mimag_high_quality",
        "mimag_low_quality",
        "mimag_medium_quality",
    ):
        table = to_boolean(table, col)
    for col in ("gtdb_taxonomy", "ncbi_taxonomy_unfiltered", "ncbi_taxonomy", "ssu_gg_taxonomy"):
        table = split_column_to_list(table, col, ";")
        table = regex_replace(table, col, RANK_PREFIX_PATTERN, "")
    for col in ("lsu_silva_23s_taxonomy", "ssu_silva_taxonomy"):
        table = split_column_to_list(table, col, ";")
    table = preferred_prefix(table, "ncbi_bioproject", "bioproject")
    table = preferred_prefix(table, "ncbi_biosample", "biosample")
    table = preferred_prefix(table, "ncbi_genbank_assembly_accession", "ncbi.assembly")
    table = preferred_prefix(table, "ncbi_species_taxid", "ncbitaxon")
    table = preferred_prefix(table, "ncbi_taxid", "ncbitaxon")

    return {GTDB_METADATA_TABLE: _with_gtdb_release(table, release)}


def transform_gtdb_taxonomy(
    table: pa.Table,
    ctx: TransformContext,
    *,
    release: str | None = None,
) -> dict[str, pa.Table]:
    """Post-process a validated GTDB taxonomy PyArrow batch.

    :param pa.Table table: validated PyArrow table batch from ``gtdb_taxonomy``
    :param TransformContext ctx: transform context carrying the input table name and source file metadata
    :param str | None release: GTDB release string to populate on every row
    :return dict[str, pa.Table]: mapping routing processed rows to ``gtdb_taxonomy`` (or empty dict for 0-row input)
    """
    del ctx
    if table.num_rows == 0:
        return {}
    table = regex_replace(table, "ncbi_id", NCBI_PREFIX_PATTERN, "")
    table = preferred_prefix(table, "ncbi_id", "ncbi.assembly")
    table = preferred_prefix(table, "gtdb_id", "gtdb")

    return {GTDB_TAXONOMY_TABLE: _with_gtdb_release(table, release)}


def transform_gtdb_vs_ncbi(
    table: pa.Table,
    ctx: TransformContext,
) -> dict[str, pa.Table]:
    """Post-process a validated GTDB-vs-NCBI comparison PyArrow batch.

    :param pa.Table table: validated PyArrow table batch from ``gtdb_vs_ncbi``
    :param TransformContext ctx: transform context carrying the input table name and source file metadata
    :return dict[str, pa.Table]: mapping routing processed rows to ``gtdb_vs_ncbi`` (or empty dict for 0-row input)
    """
    del ctx
    if table.num_rows == 0:
        return {}

    table = preferred_prefix(table, "gtdb_taxon", "gtdb")
    table = split_column_to_list(table, "ncbi_taxon_list", TAXON_LIST_DELIMITER)
    table = regex_parse(
        table,
        "ncbi_taxon_list",
        NCBI_TAXON_PERCENT_PATTERN,
        RANK_PERCENT_SCHEMA,
        options=RegexParseOptions(output_mapping=NCBI_RANK_PERCENT_OUTPUT_MAPPING),
    )
    table = null_sentinel(table, ("ncbi_taxon_list", "name"), options=NullSentinelOptions(strip=False))
    table = null_sentinel(table, ("ncbi_taxon_list", "taxonomic_parent"), options=NullSentinelOptions(strip=False))
    table = _expand_parent_rank_letters(table, "ncbi_taxon_list")

    return {GTDB_VS_NCBI_TABLE: table}


def transform_ncbi_vs_gtdb(
    table: pa.Table,
    ctx: TransformContext,
) -> dict[str, pa.Table]:
    """Post-process a validated NCBI-vs-GTDB comparison PyArrow batch.

    :param pa.Table table: validated PyArrow table batch from ``ncbi_vs_gtdb``
    :param TransformContext ctx: transform context carrying the input table name and source file metadata
    :return dict[str, pa.Table]: mapping routing processed rows to ``ncbi_vs_gtdb`` (or empty dict for 0-row input)
    """
    del ctx
    if table.num_rows == 0:
        return {}

    table = regex_replace(table, "ncbi_taxon", RANK_PREFIX_PATTERN, "")
    table = split_column_to_list(table, "gtdb_taxon_list", TAXON_LIST_DELIMITER)
    table = regex_parse(
        table,
        "gtdb_taxon_list",
        GTDB_TAXON_PERCENT_PATTERN,
        RANK_PERCENT_SCHEMA,
        options=RegexParseOptions(output_mapping=GTDB_RANK_PERCENT_OUTPUT_MAPPING),
    )
    table = preferred_prefix(table, ("gtdb_taxon_list", "name"), "gtdb")
    table = preferred_prefix(table, ("gtdb_taxon_list", "taxonomic_parent"), "gtdb")
    table = null_sentinel(table, ("gtdb_taxon_list", "name"), options=NullSentinelOptions(strip=False))
    table = null_sentinel(table, ("gtdb_taxon_list", "taxonomic_parent"), options=NullSentinelOptions(strip=False))
    table = _expand_parent_rank_letters(table, "gtdb_taxon_list")

    return {NCBI_VS_GTDB_TABLE: table}


TABLE_TRANSFORMS: Final[dict[str, ArrowTableTransformFn]] = {
    GTDB_METADATA_TABLE: transform_gtdb_metadata,
    GTDB_TAXONOMY_TABLE: transform_gtdb_taxonomy,
    GTDB_VS_NCBI_TABLE: transform_gtdb_vs_ncbi,
    NCBI_VS_GTDB_TABLE: transform_ncbi_vs_gtdb,
}

OUTPUT_SCHEMAS: Final[dict[str, pa.Schema]] = {
    GTDB_METADATA_TABLE: GTDB_METADATA_OUTPUT_SCHEMA,
    GTDB_TAXONOMY_TABLE: GTDB_TAXONOMY_OUTPUT_SCHEMA,
    GTDB_VS_NCBI_TABLE: GTDB_VS_NCBI_OUTPUT_SCHEMA,
    NCBI_VS_GTDB_TABLE: NCBI_VS_GTDB_OUTPUT_SCHEMA,
}
