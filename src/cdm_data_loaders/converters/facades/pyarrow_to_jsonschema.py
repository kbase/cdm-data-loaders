"""Convert PyArrow schemas, fields, and data types to Draft 2020-12 JSON Schema documents."""

import json
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field, InstanceOf

from cdm_data_loaders.coercion.arrow_to_records import (
    _build_single_row_table,
    serialize_table_for_jsonschema,
)
from cdm_data_loaders.converters.core.extensions import (
    DEFAULT_EXTENSIONS,
    ExtensionRegistry,
    default_extension_registry,
)
from cdm_data_loaders.converters.core.io import write_output_text
from cdm_data_loaders.converters.emitters.json_schema.emitter import JsonSchemaEmitter
from cdm_data_loaders.converters.exceptions.facades.pyarrow_to_jsonschema import (
    ERROR_BY_CODE,
    InvalidPyArrowSchemaError,
    PyArrowToJSONSchemaError,
)
from cdm_data_loaders.converters.facades._base import (
    emit_or_emit_into,
    reject_container_arrow_type,
    translate_conversion_error,
)
from cdm_data_loaders.converters.sources.pyarrow import PyArrowReader


def serialize_record_for_jsonschema(record: dict[str, Any], schema: pa.Schema) -> dict[str, Any]:
    """Serialize a Python row for JSON Schema validation.

    :param dict[str, Any] record: Python row matching ``schema``.
    :param pa.Schema schema: PyArrow schema describing ``record``.
    :return dict[str, Any]: JSON-compatible row dictionary.
    """
    return serialize_table_for_jsonschema(_build_single_row_table(record, schema))[0]


def _reader(
    *,
    include_pyarrow_metadata: bool = True,
    extension_registry: ExtensionRegistry = DEFAULT_EXTENSIONS,
) -> PyArrowReader:
    """Construct a configured ``PyArrowReader`` bound to ``PyArrowToJSONSchemaError`` codes.

    :param bool include_pyarrow_metadata: Whether to attach ``x-pyarrow`` extension blocks.
    :param ExtensionRegistry extension_registry: Extension namespace contract registry.
    :return PyArrowReader: Configured ``PyArrowReader`` instance.
    """
    return PyArrowReader(
        extension_registry=extension_registry,
        include_pyarrow_metadata=include_pyarrow_metadata,
        error_type=PyArrowToJSONSchemaError,
        error_by_code=ERROR_BY_CODE,
    )


def convert_type(
    dtype: pa.DataType,
    *,
    nullable: bool = False,
    include_pyarrow_metadata: bool = True,
    extension_registry: ExtensionRegistry = DEFAULT_EXTENSIONS,
) -> dict[str, Any]:
    """Convert a standalone PyArrow ``DataType`` into a Draft 2020-12 JSON Schema subschema.

    :param pa.DataType dtype: PyArrow data type to convert.
    :param bool nullable: Whether to wrap the subschema in a nullable ``anyOf`` union.
    :param bool include_pyarrow_metadata: Whether to include ``x-pyarrow`` type metadata.
    :param ExtensionRegistry extension_registry: Registry for extension validation.
    :return dict[str, Any]: Rendered JSON Schema dictionary.
    :raises PyArrowToJSONSchemaError: If ``dtype`` is invalid or unsupported.
    """
    with translate_conversion_error(PyArrowToJSONSchemaError):
        node = _reader(
            include_pyarrow_metadata=include_pyarrow_metadata,
            extension_registry=extension_registry,
        ).read_node(dtype, nullable=nullable)
        return cast("dict[str, Any]", JsonSchemaEmitter().emit_node(node))


def resolve_scalar_type(
    dtype: pa.DataType,
    *,
    include_pyarrow_metadata: bool = True,
    extension_registry: ExtensionRegistry = DEFAULT_EXTENSIONS,
) -> dict[str, Any]:
    """Resolve a scalar (or dictionary-encoded scalar) PyArrow ``DataType`` to its JSON Schema fragment.

    :param pa.DataType dtype: Scalar PyArrow data type.
    :param bool include_pyarrow_metadata: Whether to include ``x-pyarrow`` type metadata.
    :param ExtensionRegistry extension_registry: Registry for extension validation.
    :return dict[str, Any]: Rendered JSON Schema dictionary for ``dtype``.
    :raises PyArrowToJSONSchemaError: If ``dtype`` is not a supported scalar or dictionary type.
    """
    reject_container_arrow_type(dtype, InvalidPyArrowSchemaError)
    return convert_type(
        dtype,
        nullable=False,
        include_pyarrow_metadata=include_pyarrow_metadata,
        extension_registry=extension_registry,
    )


def convert_field(
    pa_field: pa.Field,
    *,
    include_pyarrow_metadata: bool = True,
    extension_registry: ExtensionRegistry = DEFAULT_EXTENSIONS,
) -> dict[str, Any]:
    """Convert a PyArrow ``Field`` into a JSON Schema property subschema with nullability and field metadata.

    :param pa.Field pa_field: PyArrow field to convert.
    :param bool include_pyarrow_metadata: Whether to include ``x-pyarrow`` metadata.
    :param ExtensionRegistry extension_registry: Registry for extension validation.
    :return dict[str, Any]: Rendered JSON Schema property dictionary.
    :raises PyArrowToJSONSchemaError: If ``pa_field`` is invalid or uses an unsupported type.
    """
    with translate_conversion_error(PyArrowToJSONSchemaError):
        ir_field = _reader(
            include_pyarrow_metadata=include_pyarrow_metadata,
            extension_registry=extension_registry,
        ).read_field(pa_field)
        return cast("dict[str, Any]", JsonSchemaEmitter().emit_field(ir_field))


def generate_json_schema(
    schema: pa.Schema,
    *,
    schema_name: str | None = None,
    schema_id: str | None = None,
    include_pyarrow_metadata: bool = True,
    destination: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Generate a Draft 2020-12 JSON Schema document from a PyArrow ``pa.Schema``.

    :param pa.Schema schema: Input PyArrow table schema.
    :param str | None schema_name: Optional schema ``title`` (and ``$defs`` key when ``destination`` is provided).
    :param str | None schema_id: Optional schema ``$id`` URI.
    :param bool include_pyarrow_metadata: Whether to emit ``x-pyarrow`` extension blocks.
    :param dict[str, Any] | None destination: Optional namespace JSON Schema document to populate under ``$defs``.
    :return dict[str, Any]: Draft 2020-12 JSON Schema dictionary, or ``destination`` when provided.
    :raises PyArrowToJSONSchemaError: If ``schema`` is invalid or contains unsupported Arrow types.
    """
    converter = PyArrowToJSONSchema(
        schema_name=schema_name,
        schema_id=schema_id,
        include_pyarrow_metadata=include_pyarrow_metadata,
    )
    return converter.convert(schema) if destination is None else converter.convert_into(schema, destination)


class PyArrowToJSONSchema(BaseModel):
    """Frozen facade converting PyArrow ``pa.Schema`` objects to Draft 2020-12 JSON Schema documents."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    schema_name: str | None = None
    schema_id: str | None = None
    include_pyarrow_metadata: bool = True
    extension_registry: InstanceOf[ExtensionRegistry] = Field(default_factory=default_extension_registry)

    def _emit_schema(
        self,
        schema: pa.Schema,
        *,
        destination: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Read ``schema`` and emit either a standalone JSON Schema or a ``$defs`` entry in ``destination``.

        :param pa.Schema schema: Input PyArrow schema.
        :param dict[str, Any] | None destination: Optional namespace JSON Schema dictionary to populate.
        :return dict[str, Any]: Rendered JSON Schema dictionary, or ``destination`` when provided.
        :raises PyArrowToJSONSchemaError: If ``schema`` is invalid or extension validation fails.
        """
        with translate_conversion_error(PyArrowToJSONSchemaError):
            doc = _reader(
                include_pyarrow_metadata=self.include_pyarrow_metadata,
                extension_registry=self.extension_registry,
            ).read(schema, schema_name=self.schema_name, schema_id=self.schema_id)
            return emit_or_emit_into(JsonSchemaEmitter(), doc, destination)

    def convert(self, schema: pa.Schema) -> dict[str, Any]:
        """Convert a PyArrow ``pa.Schema`` into a Draft 2020-12 JSON Schema dictionary.

        :param pa.Schema schema: Input PyArrow schema.
        :return dict[str, Any]: Rendered JSON Schema dictionary.
        """
        return self._emit_schema(schema)

    def convert_into(self, schema: pa.Schema, destination: dict[str, Any]) -> dict[str, Any]:
        """Convert ``schema`` and insert it under ``destination["$defs"][<name>]``.

        :param pa.Schema schema: Input PyArrow schema.
        :param dict[str, Any] destination: Namespace JSON Schema dictionary to populate.
        :return dict[str, Any]: Updated ``destination`` dictionary.
        """
        return self._emit_schema(schema, destination=destination)

    def convert_to_json(self, schema: pa.Schema, *, indent: int = 2) -> str:
        """Convert a PyArrow ``pa.Schema`` into a formatted JSON Schema string.

        :param pa.Schema schema: Input PyArrow schema.
        :param int indent: JSON indentation spaces (default ``2``).
        :return str: Formatted JSON string with trailing newline.
        """
        return json.dumps(self.convert(schema), indent=indent) + "\n"

    def convert_to_json_file(self, schema: pa.Schema, output: str | Path, *, indent: int = 2) -> Path:
        """Convert a PyArrow ``pa.Schema`` and write the resulting JSON Schema to ``output``.

        :param pa.Schema schema: Input PyArrow schema.
        :param str | Path output: Destination file path.
        :param int indent: JSON indentation spaces (default ``2``).
        :return Path: Resolved output ``Path``.
        """
        return write_output_text(output, self.convert_to_json(schema, indent=indent))
