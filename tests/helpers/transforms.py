"""Shared transform functions and schemas for core transform tests."""

from typing import Any, Final

import pyarrow as pa

from cdm_data_loaders.core.registry import ArrowSchemaRegistry, TransformRegistry


def identity_items_transform(record: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    """Route a single record to the items table.

    :param record: input record dictionary
    :type record: dict[str, Any]
    :return: routed mapping targeting ``items``
    :rtype: dict[str, list[dict[str, Any]]]
    """
    return {"items": [record]}


def custom_table_transform(record: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    """Route a single record to the custom table.

    :param record: input record dictionary
    :type record: dict[str, Any]
    :return: routed mapping targeting ``custom``
    :rtype: dict[str, list[dict[str, Any]]]
    """
    return {"custom": [record]}


def split_parent_child_transform(record: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    """Filter empty records and split non-empty records into parent and child tables.

    :param record: input record dictionary
    :type record: dict[str, Any]
    :return: routed parent, child, and empty table rows
    :rtype: dict[str, list[dict[str, Any]]]
    """
    if record.get("total_count") == 0:
        return {}
    return {
        "parent": [{"id": record["id"]}],
        "child": [{"parent_id": record["id"], "tag": t} for t in record.get("tags", [])],
        "empty_table": [],
    }


ITEMS_SCHEMA: Final[pa.Schema] = pa.schema([pa.field("id", pa.string())])
ITEMS_EXTRA_SCHEMA: Final[pa.Schema] = pa.schema([pa.field("id", pa.string()), pa.field("extra", pa.int64())])
DEFAULT_SCHEMA: Final[pa.Schema] = pa.schema([pa.field("a", pa.int64())])
OVERRIDE_SCHEMA: Final[pa.Schema] = pa.schema([pa.field("b", pa.string())])
PARENT_SCHEMA: Final[pa.Schema] = pa.schema([pa.field("id", pa.string()), pa.field("note", pa.string())])
CHILD_SCHEMA: Final[pa.Schema] = pa.schema([pa.field("parent_id", pa.string()), pa.field("tag", pa.string())])

ITEMS_SCHEMA_REGISTRY: Final[ArrowSchemaRegistry] = ArrowSchemaRegistry(registry={"items": ITEMS_SCHEMA})
ITEMS_EXTRA_SCHEMA_REGISTRY: Final[ArrowSchemaRegistry] = ArrowSchemaRegistry(registry={"items": ITEMS_EXTRA_SCHEMA})
DEFAULT_SCHEMA_REGISTRY: Final[ArrowSchemaRegistry] = ArrowSchemaRegistry(registry={"items": DEFAULT_SCHEMA})
OVERRIDE_SCHEMA_REGISTRY: Final[ArrowSchemaRegistry] = ArrowSchemaRegistry(registry={"custom": OVERRIDE_SCHEMA})
SPLIT_SCHEMA_REGISTRY: Final[ArrowSchemaRegistry] = ArrowSchemaRegistry(
    registry={"parent": PARENT_SCHEMA, "child": CHILD_SCHEMA, "empty_table": PARENT_SCHEMA}
)
ITEMS_TRANSFORM_REGISTRY: Final[TransformRegistry] = TransformRegistry(registry={"items": identity_items_transform})

SAMPLE_PA_TABLE: Final[pa.Table] = pa.table({"id": ["1", "2"]})
SOURCED_ITEMS_SCHEMA: Final[pa.Schema] = pa.schema(
    [pa.field("id", pa.string(), nullable=False), pa.field("source", pa.string(), nullable=False)],
    metadata={"comment": "Sourced items"},
)
