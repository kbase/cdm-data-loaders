"""Shared Iceberg reader and emitter helpers for JSON Schema and LinkML facades."""

from collections.abc import Callable
from functools import partial
from typing import Any, cast

from linkml_runtime.linkml_model.meta import SlotDefinition
from pyiceberg.types import IcebergType, NestedField, StructType

from cdm_data_loaders.converters.core.extensions import DEFAULT_EXTENSIONS, ExtensionRegistry
from cdm_data_loaders.converters.core.ir import Field, TypedNode
from cdm_data_loaders.converters.emitters.json_schema.emitter import JsonSchemaEmitter
from cdm_data_loaders.converters.emitters.linkml import LinkMLEmitter
from cdm_data_loaders.converters.sources.iceberg import IcebergReader


def read_iceberg_node(
    field_type: IcebergType,
    *,
    extension_registry: ExtensionRegistry = DEFAULT_EXTENSIONS,
    mapping_target: str,
) -> TypedNode:
    """Read one Iceberg type into the shared IR.

    :param IcebergType field_type: Iceberg type to read.
    :param ExtensionRegistry extension_registry: Registry for Iceberg extensions.
    :param str mapping_target: Target schema language used by the reader.
    :return TypedNode: Typed IR node.
    """
    return IcebergReader(extension_registry=extension_registry, mapping_target=mapping_target).read_node(field_type)


def read_iceberg_field(
    field: NestedField,
    *,
    extension_registry: ExtensionRegistry = DEFAULT_EXTENSIONS,
    mapping_target: str,
) -> Field:
    """Read one Iceberg field into the shared IR.

    :param NestedField field: Iceberg field to read.
    :param ExtensionRegistry extension_registry: Registry for Iceberg extensions.
    :param str mapping_target: Target schema language used by the reader.
    :return Field: IR field with nullability and scoped metadata.
    """
    return IcebergReader(extension_registry=extension_registry, mapping_target=mapping_target).read_field(field)


def convert_iceberg_type[OutputT](
    field_type: IcebergType,
    emit_node: Callable[[TypedNode], OutputT],
    *,
    extension_registry: ExtensionRegistry = DEFAULT_EXTENSIONS,
    mapping_target: str,
) -> OutputT:
    """Read and emit one Iceberg type.

    :param IcebergType field_type: Iceberg type to convert.
    :param Callable[[TypedNode], OutputT] emit_node: Target emitter's node conversion function.
    :param ExtensionRegistry extension_registry: Registry for Iceberg extensions.
    :param str mapping_target: Target schema language used by the reader.
    :return OutputT: Target schema fragment.
    """
    return emit_node(
        read_iceberg_node(field_type, extension_registry=extension_registry, mapping_target=mapping_target)
    )


def convert_iceberg_field[OutputT](
    field: NestedField,
    emit_field: Callable[[Field], OutputT],
    *,
    extension_registry: ExtensionRegistry = DEFAULT_EXTENSIONS,
    mapping_target: str,
) -> OutputT:
    """Read and emit one Iceberg field.

    :param NestedField field: Iceberg field to convert.
    :param Callable[[Field], OutputT] emit_field: Target emitter's field conversion function.
    :param ExtensionRegistry extension_registry: Registry for Iceberg extensions.
    :param str mapping_target: Target schema language used by the reader.
    :return OutputT: Target field definition.
    """
    return emit_field(read_iceberg_field(field, extension_registry=extension_registry, mapping_target=mapping_target))


def convert_iceberg_struct[OutputT](
    fields: tuple[NestedField, ...],
    convert_type: Callable[..., OutputT],
    *,
    extension_registry: ExtensionRegistry = DEFAULT_EXTENSIONS,
) -> OutputT:
    """Convert an Iceberg struct without a document envelope.

    :param tuple[NestedField, ...] fields: Iceberg struct fields to convert.
    :param Callable[..., OutputT] convert_type: Target facade's type conversion function.
    :param ExtensionRegistry extension_registry: Registry for Iceberg extensions.
    :return OutputT: Target struct definition.
    """
    return convert_type(StructType(*fields), extension_registry=extension_registry)


def iceberg_type_to_json_schema(
    field_type: IcebergType,
    *,
    extension_registry: ExtensionRegistry = DEFAULT_EXTENSIONS,
) -> dict[str, Any]:
    """Convert an Iceberg type to a JSON Schema fragment.

    :param IcebergType field_type: Iceberg type to convert.
    :param ExtensionRegistry extension_registry: Registry for Iceberg extensions.
    :return dict[str, Any]: JSON Schema fragment.
    """
    return cast(
        "dict[str, Any]",
        convert_iceberg_type(
            field_type,
            JsonSchemaEmitter().emit_node,
            extension_registry=extension_registry,
            mapping_target="JSON Schema",
        ),
    )


def iceberg_field_to_json_schema(
    field: NestedField,
    *,
    extension_registry: ExtensionRegistry = DEFAULT_EXTENSIONS,
) -> dict[str, Any]:
    """Convert an Iceberg field to a JSON Schema property.

    :param NestedField field: Iceberg field to convert.
    :param ExtensionRegistry extension_registry: Registry for Iceberg extensions.
    :return dict[str, Any]: JSON Schema property.
    """
    return cast(
        "dict[str, Any]",
        convert_iceberg_field(
            field,
            JsonSchemaEmitter().emit_field,
            extension_registry=extension_registry,
            mapping_target="JSON Schema",
        ),
    )


def iceberg_type_to_linkml(
    field_type: IcebergType,
    *,
    extension_registry: ExtensionRegistry = DEFAULT_EXTENSIONS,
) -> SlotDefinition:
    """Convert an Iceberg type to a LinkML slot.

    :param IcebergType field_type: Iceberg type to convert.
    :param ExtensionRegistry extension_registry: Registry for Iceberg extensions.
    :return SlotDefinition: LinkML slot definition.
    """
    return convert_iceberg_type(
        field_type,
        LinkMLEmitter().emit_node,
        extension_registry=extension_registry,
        mapping_target="LinkML",
    )


iceberg_struct_to_json_schema = partial(convert_iceberg_struct, convert_type=iceberg_type_to_json_schema)
iceberg_struct_to_linkml = partial(convert_iceberg_struct, convert_type=iceberg_type_to_linkml)


def iceberg_field_to_linkml(
    field: NestedField,
    *,
    extension_registry: ExtensionRegistry = DEFAULT_EXTENSIONS,
) -> SlotDefinition:
    """Convert an Iceberg field to a LinkML slot.

    :param NestedField field: Iceberg field to convert.
    :param ExtensionRegistry extension_registry: Registry for Iceberg extensions.
    :return SlotDefinition: LinkML slot definition.
    """
    return convert_iceberg_field(
        field,
        LinkMLEmitter().emit_field,
        extension_registry=extension_registry,
        mapping_target="LinkML",
    )
