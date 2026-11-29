"""Convert dereferenced JSON Schema through the shared reader and dlt emitter."""

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar

from dlt.common.schema.typing import TStoredSchema
from pydantic import Field, PositiveInt, field_validator

from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.emitters.dlt import DltEmitter, validate_non_empty_schema_name
from cdm_data_loaders.converters.exceptions.facades.jsonschema_to_dlt import (
    InvalidJSONSchemaError,
    JSONSchemaToDltError,
)
from cdm_data_loaders.converters.facades._base import JsonSchemaConverterBase
from cdm_data_loaders.validation.jsonschema.models import ValidatedSchema

if TYPE_CHECKING:
    from dlt.common.schema import Schema


class JSONSchemaToDlt(JsonSchemaConverterBase[TStoredSchema]):
    """Read a dereferenced JSON Schema and emit dlt tables."""

    _error_cls: ClassVar[type[ConversionError]] = JSONSchemaToDltError
    _invalid_schema_error_cls: ClassVar[type[ConversionError]] = InvalidJSONSchemaError
    _converter_name: ClassVar[str] = "JSONSchemaToDlt"
    _root_target_label: ClassVar[str] = "a dlt table"

    schema_name: str
    skip_nested_types: bool = False
    max_nesting: PositiveInt = Field(default=10)
    write_disposition: str | None = None
    flatten_scalars: bool = True

    @field_validator("schema_name")
    @classmethod
    def _validate_schema_name(cls, value: str) -> str:
        """Reject empty schema names."""
        return validate_non_empty_schema_name(value)

    def _emitter(self) -> DltEmitter:
        """Pass target policy to the emitter."""
        return DltEmitter(**self.model_dump(exclude={"extension_registry"}))

    def to_yaml(self, schema: ValidatedSchema | Mapping[str, Any]) -> str:
        """Emit a dlt stored schema as YAML."""
        return self._emitter().to_yaml(self._read(schema))

    def to_schema(self, schema: ValidatedSchema | Mapping[str, Any]) -> "Schema":
        """Emit a live dlt Schema with parent tables installed first."""
        return self._emitter().to_schema(self._read(schema))
