"""Bundled XSV schema registry, PyArrow table transforms, and output schemas for GTDB."""

from pathlib import Path
from typing import Final

import pyarrow as pa

from cdm_data_loaders.core.registry import ArrowTableTransformFn, TransformContext
from cdm_data_loaders.core.transforms.xsv_transforms import (
    preferred_prefix,
    regex_replace,
    split_column_to_list,
    split_regex_parse,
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

ENTITY_SCHEMAS: Final[dict[str, Path]] = {
    GTDB_METADATA_TABLE: GTDB_METADATA_SCHEMA_FILE,
    GTDB_TAXONOMY_TABLE: GTDB_TAXONOMY_SCHEMA_FILE,
    GTDB_VS_NCBI_TABLE: GTDB_VS_NCBI_SCHEMA_FILE,
    NCBI_VS_GTDB_TABLE: NCBI_VS_GTDB_SCHEMA_FILE,
}

NCBI_ID_SOURCE_PREFIX_PATTERN: Final[str] = r"^(GB|RS)_"
RANK_PREFIX_PATTERN: Final[str] = r"^[a-z]__"
TAXON_LIST_DELIMITER: Final[str] = ", "
NCBI_TAXON_PERCENT_PATTERN: Final[str] = r"^[a-z]__(.*) (\d+\.\d+)%$"
GTDB_TAXON_PERCENT_PATTERN: Final[str] = r"^([a-z]__.*) (\d+\.\d+)%$"


RANK_PERCENT_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        # pa.field(
        #     "raw_value",
        #     pa.string(),
        #     nullable=False,
        #     metadata={
        #         "comment": "Unparsed value from original spreadsheet with name of taxonomic group and optional parent group."
        #     },
        # ),
        pa.field(
            "name",
            pa.string(),
            nullable=True,
            metadata={"comment": "Name of the taxonomic group (e.g. species, genus, family, phylum, class, etc.)"},
        ),
        # pa.field(
        #     "taxonomic_parent",
        #     pa.string(),
        #     nullable=True,
        #     metadata={"comment": "Taxonomic parent group (if available)"},
        # ),
        pa.field("percent", pa.decimal128(5, 2), nullable=False, metadata={"comment": "Percentage match"}),
    ]
)

RANK_PERCENT_LIST_TYPE: Final[pa.ListType] = pa.list_(pa.struct(list(RANK_PERCENT_SCHEMA)))

GTDB_VS_NCBI_OUTPUT_SCHEMA: Final[pa.Schema] = GTDB_VS_NCBI_SCHEMA.set(
    GTDB_VS_NCBI_SCHEMA.get_field_index("ncbi_taxon_list"),
    GTDB_VS_NCBI_SCHEMA.field("ncbi_taxon_list").with_type(RANK_PERCENT_LIST_TYPE),
)

NCBI_VS_GTDB_OUTPUT_SCHEMA: Final[pa.Schema] = NCBI_VS_GTDB_SCHEMA.set(
    NCBI_VS_GTDB_SCHEMA.get_field_index("gtdb_taxon_list"),
    NCBI_VS_GTDB_SCHEMA.field("gtdb_taxon_list").with_type(RANK_PERCENT_LIST_TYPE),
)


NCBI_REGEX = r"[a-z]__(.*?)(\([a-z]__(.*?)\))? (\d+\.\d+)%$"
GTDB_REGEX = r"([a-z]__)(.*?)(\(([a-z]__)(.*?)\))? (\d+\.\d+)%$"


def transform_gtdb_metadata(
    table: pa.Table,
    ctx: TransformContext,
) -> dict[str, pa.Table]:
    """Post-process a validated GTDB metadata PyArrow batch.

    :param table: validated PyArrow table batch from ``gtdb_metadata``
    :type table: pa.Table
    :param ctx: transform context carrying the input table name and source file metadata
    :type ctx: TransformContext
    :return: mapping routing processed rows to ``gtdb_metadata`` (or empty dict for 0-row input)
    :rtype: dict[str, pa.Table]
    """
    del ctx
    if table.num_rows == 0:
        return {}
    transforms = [
        ["accession", regex_replace, NCBI_ID_SOURCE_PREFIX_PATTERN, "ncbi.assembly"],
        ["gtdb_genome_representative", regex_replace, NCBI_ID_SOURCE_PREFIX_PATTERN, "ncbi.assembly"],
        ["ncbi_genbank_assembly_accession", preferred_prefix, "ncbi.assembly"],
        # ["ncbi_wgs_master", "TODO"],
        ["ncbi_bioproject", preferred_prefix, "bioproject"],
        ["ncbi_biosample", preferred_prefix, "biosample"],
        ["ncbi_species_taxid", preferred_prefix, "ncbitaxon"],
        ["ncbi_taxid", preferred_prefix, "ncbitaxon"],
        ["ncbi_taxonomy", split_regex_parse, ";", "^[a-z]__", ""],
        ["ncbi_taxonomy_unfiltered", split_regex_parse, ";", "^[a-z]__", ""],
        ["gtdb_taxonomy", split_regex_parse, ";", "^[a-z]__", ""],
        ["lsu_silva_23s_taxonomy", split_column_to_list, ";"],
        ["ssu_silva_taxonomy", split_column_to_list, ";"],
        # "lsu_23s_query_id",
        # "lsu_5s_query_id",
        # "lsu_silva_23s_blast_subject_id",
        # "ssu_gg_blast_subject_id",
        # "ssu_query_id",
        # "ssu_silva_blast_subject_id",
    ]
    # for t in transforms:
    #     table = t[1](table, t[0], *t[2:])

    return {GTDB_METADATA_TABLE: table}


def transform_gtdb_taxonomy(
    table: pa.Table,
    ctx: TransformContext,
) -> dict[str, pa.Table]:
    """Post-process a validated GTDB taxonomy PyArrow batch.

    :param table: validated PyArrow table batch from ``gtdb_taxonomy``
    :type table: pa.Table
    :param ctx: transform context carrying the input table name and source file metadata
    :type ctx: TransformContext
    :return: mapping routing processed rows to ``gtdb_taxonomy`` (or empty dict for 0-row input)
    :rtype: dict[str, pa.Table]
    """
    del ctx
    if table.num_rows == 0:
        return {}
    table = preferred_prefix(table, "gtdb_id", "gtdb")
    table = regex_replace(table, "ncbi_id", NCBI_ID_SOURCE_PREFIX_PATTERN, "")
    table = preferred_prefix(table, "ncbi_id", "ncbi.assembly")

    return {GTDB_TAXONOMY_TABLE: table}


def transform_gtdb_vs_ncbi(
    table: pa.Table,
    ctx: TransformContext,
) -> dict[str, pa.Table]:
    """Post-process a validated GTDB-vs-NCBI comparison PyArrow batch.

    :param table: validated PyArrow table batch from ``gtdb_vs_ncbi``
    :type table: pa.Table
    :param ctx: transform context carrying the input table name and source file metadata
    :type ctx: TransformContext
    :return: mapping routing processed rows to ``gtdb_vs_ncbi`` (or empty dict for 0-row input)
    :rtype: dict[str, pa.Table]
    """
    del ctx
    if table.num_rows == 0:
        return {}
    # table = preferred_prefix(table, "gtdb_taxon", "gtdb")
    # table = split_regex_parse(
    #     table,
    #     "ncbi_taxon_list",
    #     TAXON_LIST_DELIMITER,
    #     NCBI_TAXON_PERCENT_PATTERN,
    #     RANK_PERCENT_SCHEMA,
    # )

    transforms = [
        ["gtdb_taxon", preferred_prefix, "gtdb"],
        ["ncbi_taxon_list", split_regex_parse, TAXON_LIST_DELIMITER, NCBI_TAXON_PERCENT_PATTERN, RANK_PERCENT_SCHEMA],
    ]
    for t in transforms:
        col = t[0]
        fn = t[1]
        table = fn(table, col, *t[2:])

    return {GTDB_VS_NCBI_TABLE: table}


def transform_ncbi_vs_gtdb(
    table: pa.Table,
    ctx: TransformContext,
) -> dict[str, pa.Table]:
    """Post-process a validated NCBI-vs-GTDB comparison PyArrow batch.

    :param table: validated PyArrow table batch from ``ncbi_vs_gtdb``
    :type table: pa.Table
    :param ctx: transform context carrying the input table name and source file metadata
    :type ctx: TransformContext
    :return: mapping routing processed rows to ``ncbi_vs_gtdb`` (or empty dict for 0-row input)
    :rtype: dict[str, pa.Table]
    """
    del ctx
    if table.num_rows == 0:
        return {}
    transforms = [
        ["ncbi_taxon", regex_replace, RANK_PREFIX_PATTERN, ""],
        ["gtdb_taxon_list", split_regex_parse, TAXON_LIST_DELIMITER, GTDB_TAXON_PERCENT_PATTERN, RANK_PERCENT_SCHEMA],
        [("gtdb_taxon_list", "name"), preferred_prefix, "gtdb"],
    ]
    for t in transforms:
        col = t[0]
        fn = t[1]
        table = fn(table, col, *t[2:])

    return {NCBI_VS_GTDB_TABLE: table}


TABLE_TRANSFORMS: Final[dict[str, ArrowTableTransformFn]] = {
    GTDB_METADATA_TABLE: transform_gtdb_metadata,
    GTDB_TAXONOMY_TABLE: transform_gtdb_taxonomy,
    GTDB_VS_NCBI_TABLE: transform_gtdb_vs_ncbi,
    NCBI_VS_GTDB_TABLE: transform_ncbi_vs_gtdb,
}

OUTPUT_SCHEMAS: Final[dict[str, pa.Schema]] = {
    GTDB_METADATA_TABLE: GTDB_METADATA_SCHEMA,
    GTDB_TAXONOMY_TABLE: GTDB_TAXONOMY_SCHEMA,
    GTDB_VS_NCBI_TABLE: GTDB_VS_NCBI_OUTPUT_SCHEMA,
    NCBI_VS_GTDB_TABLE: NCBI_VS_GTDB_OUTPUT_SCHEMA,
}
