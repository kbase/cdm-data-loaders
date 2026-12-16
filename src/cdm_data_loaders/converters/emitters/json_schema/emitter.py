"""Emit JSON Schema from typed schema facts and scoped metadata."""

from typing import Any

from pydantic import BaseModel, ConfigDict, StrictBool

from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.core.ir import Field, SchemaDocument, TypedNode
from cdm_data_loaders.converters.emitters.json_schema.common import (
    JSON_SCHEMA_DIALECT,
    merge_annotations_and_extensions,
)
from cdm_data_loaders.converters.emitters.json_schema.dlt_policy import emit_dlt_node
from cdm_data_loaders.converters.emitters.json_schema.iceberg_policy import emit_iceberg_field, emit_iceberg_node
from cdm_data_loaders.converters.emitters.json_schema.json_policy import (
    emit_json_document,
    emit_json_field,
    emit_json_node,
)
from cdm_data_loaders.converters.emitters.json_schema.pyarrow_policy import (
    emit_pyarrow_document,
    emit_pyarrow_field,
    emit_pyarrow_node,
)


class JsonSchemaEmitter(BaseModel):
    """Render typed IR trees using each source's JSON Schema compatibility policy."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    preserve_unknown_hints: StrictBool = True

    def emit(self, document: SchemaDocument) -> dict[str, Any]:
        """Return a fresh JSON Schema document dictionary for ``document``.

        :param SchemaDocument document: IR schema document to emit.
        :return dict[str, Any]: Rendered JSON Schema dictionary.
        """
        provenance = document.provenance or document.root.provenance
        source = provenance.source if provenance is not None else None
        if source == "dlt":
            result = emit_dlt_node(document.root, preserve_unknown_hints=self.preserve_unknown_hints)
        elif source == "iceberg":
            result = emit_iceberg_node(document.root)
        elif source == "pyarrow":
            return emit_pyarrow_document(document)
        else:
            return emit_json_document(document)
        merge_annotations_and_extensions(
            result,
            annotations=document.annotations,
            extensions=document.extensions,
            drop_empty_description=source == "iceberg",
        )
        result["$schema"] = document.dialect or JSON_SCHEMA_DIALECT
        if document.identifier is not None:
            result["$id"] = document.identifier
        elif source == "dlt":
            result["$id"] = f"urn:dlt:{document.name}"
        if document.name is not None:
            result["title"] = document.name
        return result

    def emit_into(self, document: SchemaDocument, schema: dict[str, Any]) -> dict[str, Any]:
        """Add ``document``'s schema under ``$defs[document.name]`` in ``schema``.

        :param SchemaDocument document: Named, table-rooted document to convert.
        :param dict[str, Any] schema: Destination namespace document, updated after conversion succeeds.
        :return dict[str, Any]: Destination namespace document.
        :raises ConversionError: If ``document.name`` is ``None``.
        """
        if document.name is None:
            msg = "A namespaced JSON Schema entry requires a named document"
            raise ConversionError(msg)
        table_schema = self.emit(document)
        table_schema.pop("$schema", None)
        schema.setdefault("$defs", {})[document.name] = table_schema
        return schema

    def emit_node(self, node: TypedNode) -> dict[str, Any] | bool:
        """Emit a standalone node using its source's rendering policy.

        :param TypedNode node: IR node to emit.
        :return dict[str, Any] | bool: Rendered JSON Schema dictionary or boolean schema.
        """
        source = node.provenance.source if node.provenance is not None else None
        if source == "iceberg":
            return emit_iceberg_node(node)
        if source == "pyarrow":
            return emit_pyarrow_node(node)
        if source == "dlt":
            return emit_dlt_node(node, preserve_unknown_hints=self.preserve_unknown_hints)
        return emit_json_node(node)

    def emit_field(self, field: Field) -> dict[str, Any] | bool:
        """Emit a field while retaining source-specific metadata placement.

        :param Field field: IR field to emit.
        :return dict[str, Any] | bool: Rendered JSON Schema dictionary or boolean schema.
        """
        source = field.node.provenance.source if field.node.provenance is not None else None
        if source == "iceberg":
            return emit_iceberg_field(field)
        if source == "pyarrow":
            return emit_pyarrow_field(field)
        if source == "dlt":
            return emit_dlt_node(field.node, preserve_unknown_hints=self.preserve_unknown_hints)
        return emit_json_field(field)
