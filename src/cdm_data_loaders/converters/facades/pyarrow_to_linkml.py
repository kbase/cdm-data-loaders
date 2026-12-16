"""Convert PyArrow schemas, fields, and data types to official LinkML schema definitions."""

from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pyarrow as pa
from linkml_runtime.dumpers import yaml_dumper
from linkml_runtime.linkml_model.meta import SchemaDefinition, SlotDefinition
from pydantic import BaseModel, ConfigDict

from cdm_data_loaders.coercion.arrow_to_records import _build_single_row_table, serialize_table_for_linkml
from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.core.io import write_output_text
from cdm_data_loaders.converters.emitters.linkml import LinkMLEmitter
from cdm_data_loaders.converters.exceptions.emitters.linkml import (
    EmptyLinkMLSlotNameError,
    NestedLinkMLMultivaluedError,
)
from cdm_data_loaders.converters.exceptions.facades.pyarrow_to_linkml import (
    ERROR_BY_CODE,
    EmptyFieldNameError,
    InvalidPyArrowSchemaError,
    NestedMultivaluedSlotError,
    PyArrowToLinkMLError,
)
from cdm_data_loaders.converters.facades._base import (
    emit_or_emit_into,
    reject_container_arrow_type,
    translate_conversion_error,
)
from cdm_data_loaders.converters.sources.pyarrow import PyArrowReader


def serialize_record_for_linkml(record: Mapping[str, Any], schema: pa.Schema) -> dict[str, Any]:
    """Serialize a Python row for LinkML validation.

    :param Mapping[str, Any] record: Python row matching ``schema``.
    :param pa.Schema schema: PyArrow schema describing ``record``.
    :return dict[str, Any]: LinkML-compatible row dictionary.
    """
    return serialize_table_for_linkml(_build_single_row_table(record, schema))[0]


def _reader() -> PyArrowReader:
    """Construct a ``PyArrowReader`` bound to ``PyArrowToLinkMLError`` codes.

    :return PyArrowReader: Configured ``PyArrowReader`` instance.
    """
    return PyArrowReader(
        include_pyarrow_metadata=False,
        error_type=PyArrowToLinkMLError,
        error_by_code=ERROR_BY_CODE,
    )


def _translate_linkml_error(exc: ConversionError) -> PyArrowToLinkMLError:
    """Translate ``LinkMLEmitterError`` and ``ConversionError`` instances into numbered ``PyArrowToLinkMLError``s.

    :param ConversionError exc: Source conversion or emitter error.
    :return PyArrowToLinkMLError: Mapped ``PyArrowToLinkMLError`` instance.
    """
    if isinstance(exc, PyArrowToLinkMLError):
        return exc
    if isinstance(exc, EmptyLinkMLSlotNameError):
        return EmptyFieldNameError(str(exc))
    if isinstance(exc, NestedLinkMLMultivaluedError):
        return NestedMultivaluedSlotError(str(exc))
    return PyArrowToLinkMLError(str(exc))


def convert_type(dtype: pa.DataType) -> SlotDefinition:
    """Convert a standalone PyArrow ``DataType`` into a LinkML ``SlotDefinition``.

    :param pa.DataType dtype: PyArrow data type to convert.
    :return SlotDefinition: Emitted LinkML ``SlotDefinition`` named ``node``.
    :raises PyArrowToLinkMLError: If ``dtype`` is invalid or has no faithful LinkML representation.
    """
    with translate_conversion_error(PyArrowToLinkMLError, _translate_linkml_error):
        node = _reader().read_node(dtype)
        return LinkMLEmitter().emit_node(node)


def resolve_scalar_type(dtype: pa.DataType) -> SlotDefinition:
    """Resolve a scalar (or dictionary-encoded scalar) PyArrow ``DataType`` to its LinkML ``SlotDefinition``.

    :param pa.DataType dtype: Scalar PyArrow data type.
    :return SlotDefinition: Emitted LinkML ``SlotDefinition`` for ``dtype``.
    :raises PyArrowToLinkMLError: If ``dtype`` is not a supported scalar or dictionary type.
    """
    reject_container_arrow_type(dtype, InvalidPyArrowSchemaError)
    return convert_type(dtype)


def convert_field(pa_field: pa.Field) -> SlotDefinition:
    """Convert a PyArrow ``Field`` into a LinkML ``SlotDefinition`` with cardinality and description.

    :param pa.Field pa_field: PyArrow field to convert.
    :return SlotDefinition: Named LinkML ``SlotDefinition``.
    :raises PyArrowToLinkMLError: If ``pa_field`` is invalid or has no faithful LinkML representation.
    """
    with translate_conversion_error(PyArrowToLinkMLError, _translate_linkml_error):
        ir_field = _reader().read_field(pa_field)
        return LinkMLEmitter().emit_field(ir_field)


def generate_linkml_schema(
    schema: pa.Schema,
    *,
    schema_name: str | None = None,
    schema_id: str | None = None,
    destination: SchemaDefinition | None = None,
) -> SchemaDefinition:
    """Generate an official LinkML ``SchemaDefinition`` from a PyArrow ``pa.Schema``.

    :param pa.Schema schema: Input PyArrow table schema.
    :param str | None schema_name: Optional LinkML schema and root class name (defaults to ``metadata["title"]`` or ``"schema"`` / ``"Root"``).
    :param str | None schema_id: Optional LinkML schema ``id`` URI (defaults to ``metadata["$id"]`` or ``urn:linkml:<name>``).
    :param SchemaDefinition | None destination: Optional existing ``SchemaDefinition`` to append generated classes into.
    :return SchemaDefinition: Emitted LinkML ``SchemaDefinition``, or ``destination`` when provided.
    :raises PyArrowToLinkMLError: If ``schema`` is invalid or uses constructs unsupported by LinkML.
    """
    with translate_conversion_error(PyArrowToLinkMLError, _translate_linkml_error):
        doc = _reader().read(schema, schema_name=schema_name, schema_id=schema_id)
        emitter = LinkMLEmitter(schema_name=schema_name)
        return emit_or_emit_into(emitter, doc, destination)


class PyArrowToLinkML(BaseModel):
    """Frozen facade converting PyArrow ``pa.Schema`` objects to LinkML ``SchemaDefinition`` models and YAML."""

    model_config = ConfigDict(arbitrary_types_allowed=True, frozen=True)

    schema_name: str | None = None
    schema_id: str | None = None

    def convert(self, schema: pa.Schema) -> SchemaDefinition:
        """Convert a PyArrow ``pa.Schema`` into a LinkML ``SchemaDefinition``.

        :param pa.Schema schema: Input PyArrow schema.
        :return SchemaDefinition: Emitted LinkML ``SchemaDefinition``.
        """
        return generate_linkml_schema(
            schema,
            schema_name=self.schema_name,
            schema_id=self.schema_id,
        )

    def convert_to_yaml(self, schema: pa.Schema) -> str:
        """Convert a PyArrow ``pa.Schema`` into a LinkML YAML string.

        :param pa.Schema schema: Input PyArrow schema.
        :return str: Serialized LinkML YAML string.
        """
        return yaml_dumper.dumps(self.convert(schema))

    def convert_to_yaml_file(self, schema: pa.Schema, output: str | Path) -> Path:
        """Convert a PyArrow ``pa.Schema`` and write the LinkML YAML schema to ``output``.

        :param pa.Schema schema: Input PyArrow schema.
        :param str | Path output: Destination YAML file path.
        :return Path: Resolved output ``Path``.
        """
        return write_output_text(output, self.convert_to_yaml(schema))
