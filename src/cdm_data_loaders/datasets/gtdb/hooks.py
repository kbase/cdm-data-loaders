"""Bundled XSV schema registry, PyArrow table transforms, and output schemas for GTDB."""

from pathlib import Path
from typing import Final

import pyarrow as pa

from cdm_data_loaders.core.registry import ArrowTableTransformFn, TransformContext
from cdm_data_loaders.core.transforms.pyarrow_transforms import (
    preferred_prefix,
    regex_parse,
    regex_replace,
    split_column_to_list,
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
        pa.field(
            "name",
            pa.string(),
            nullable=True,
            metadata={"comment": "Name of the taxonomic group (e.g. species, genus, family, phylum, class, etc.)"},
        ),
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
    table = preferred_prefix(table, "gtdb_taxon", "gtdb")
    table = split_column_to_list(table, "ncbi_taxon_list", TAXON_LIST_DELIMITER)
    table = regex_parse(table, "ncbi_taxon_list", NCBI_TAXON_PERCENT_PATTERN, RANK_PERCENT_SCHEMA)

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
    table = regex_replace(table, "ncbi_taxon", RANK_PREFIX_PATTERN, "")
    table = split_column_to_list(table, "gtdb_taxon_list", TAXON_LIST_DELIMITER)
    table = regex_parse(table, "gtdb_taxon_list", GTDB_TAXON_PERCENT_PATTERN, RANK_PERCENT_SCHEMA)
    table = preferred_prefix(table, ("gtdb_taxon_list", "name"), "gtdb")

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
