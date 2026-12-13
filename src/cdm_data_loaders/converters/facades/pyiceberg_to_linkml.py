"""Convert Iceberg types and loaded tables through typed readers and emitters."""

from linkml_runtime.linkml_model.meta import SchemaDefinition
from pyiceberg.table import Table

from cdm_data_loaders.converters.core.extensions import DEFAULT_EXTENSIONS, ExtensionRegistry
from cdm_data_loaders.converters.emitters.linkml import LinkMLEmitter
from cdm_data_loaders.converters.facades._base import emit_or_emit_into
from cdm_data_loaders.converters.facades._iceberg import (
    iceberg_field_to_linkml,
    iceberg_struct_to_linkml,
    iceberg_type_to_linkml,
)
from cdm_data_loaders.converters.sources.iceberg import IcebergReader

convert_type = iceberg_type_to_linkml
convert_field = iceberg_field_to_linkml
convert_struct = iceberg_struct_to_linkml


def table_to_linkml(
    table: Table,
    identifier: tuple[str, ...],
    *,
    extension_registry: ExtensionRegistry = DEFAULT_EXTENSIONS,
    schema: SchemaDefinition | None = None,
) -> SchemaDefinition:
    """Read loaded table metadata and emit a LinkML schema model without I/O.

    :param table: Loaded Iceberg table.
    :type table: Table
    :param identifier: Namespace and table name.
    :type identifier: tuple[str, ...]
    :param extension_registry: Registry for Iceberg extensions.
    :type extension_registry: ExtensionRegistry
    :param schema: Optional schema to append table classes to, preserving existing definitions.
    :type schema: SchemaDefinition | None
    :returns: Schema model suitable for LinkML's YAML dumper.
    """
    document = IcebergReader(extension_registry=extension_registry, mapping_target="LinkML").read_table(
        table, identifier
    )
    return emit_or_emit_into(LinkMLEmitter(), document, schema)
