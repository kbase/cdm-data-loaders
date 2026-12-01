"""Shared base class for JSON Schema and YAML converter facades."""

from collections.abc import Mapping
from typing import Any, ClassVar, NoReturn, Protocol

from jsonschema.exceptions import SchemaError
from pydantic import BaseModel, ConfigDict, Field, InstanceOf, ValidationError

from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.core.extensions import ExtensionRegistry, default_extension_registry
from cdm_data_loaders.converters.core.guards import require_object_root
from cdm_data_loaders.converters.core.io import load_schema_file, load_schema_text
from cdm_data_loaders.converters.core.ir import Emitter, SchemaDocument
from cdm_data_loaders.converters.sources.json_schema.permissive import JsonSchemaReader
from cdm_data_loaders.validation.jsonschema.dereference import DereferencingError
from cdm_data_loaders.validation.jsonschema.models import DereferencedSchema, ValidatedSchema


class JsonSchemaIRReader[SchemaT: ValidatedSchema](Protocol):
    """Protocol for JSON Schema IR readers accepted by ``JsonSchemaConverterBase``."""

    def read(self, source: SchemaT) -> SchemaDocument:
        """Read a validated JSON Schema wrapper into a ``SchemaDocument``.

        :param source: Validated JSON Schema wrapper instance.
        :type source: SchemaT
        :return: Parsed ``SchemaDocument``.
        :rtype: SchemaDocument
        """
        ...


def _unwrap_validation_error(exc: Exception) -> Exception:
    """Return the first underlying domain exception inside a Pydantic ``ValidationError``, if any.

    :param exc: Exception raised while constructing a schema wrapper model.
    :type exc: Exception
    :return: Underlying exception from ``ctx["error"]`` when present, else ``exc``.
    :rtype: Exception
    """
    if isinstance(exc, ValidationError):
        for err in exc.errors():
            cause = err.get("ctx", {}).get("error")
            if isinstance(cause, Exception):
                return cause
    return exc


class JsonSchemaConverterBase[OutputT, SchemaT: ValidatedSchema = DereferencedSchema](BaseModel):
    """Shared base class for schema converter facades supporting string and file input."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    _allow_yaml_in_string: ClassVar[bool] = False
    _run_root_guards: ClassVar[bool] = True
    _error_cls: ClassVar[type[ConversionError]] = ConversionError
    _invalid_schema_error_cls: ClassVar[type[ConversionError]] = ConversionError
    _schema_error_cls: ClassVar[type[ConversionError] | None] = None
    _dereferencing_error_cls: ClassVar[type[ConversionError] | None] = None
    _schema_wrapper_cls: ClassVar[type[ValidatedSchema]] = DereferencedSchema
    _converter_name: ClassVar[str] = ""
    _root_target_label: ClassVar[str] = ""
    _dereference_function: ClassVar[str] = "cdm_data_loaders.validation.jsonschema.dereference.dereference_schema"

    extension_registry: InstanceOf[ExtensionRegistry] = Field(default_factory=default_extension_registry)

    def _reader(self) -> JsonSchemaIRReader[SchemaT]:
        """Configure reader diagnostics for this public facade.

        :return: Configured ``JsonSchemaReader`` instance.
        :rtype: JsonSchemaIRReader[SchemaT]
        """
        return JsonSchemaReader(  # type: ignore[return-value]
            extension_registry=self.extension_registry,
            error_type=self._error_cls,
            converter_name=self._converter_name or type(self).__name__,
            dereference_function=self._dereference_function,
        )

    def _emitter(self) -> Emitter[OutputT]:
        """Return the configured emitter for this facade.

        :return: Target emitter instance.
        :rtype: Emitter[OutputT]
        :raises NotImplementedError: If not overridden by a concrete subclass.
        """
        raise NotImplementedError

    def _raise_wrapper_error(self, exc: Exception) -> NoReturn:
        """Translate a schema wrapper validation or dereferencing error into the facade's error hierarchy.

        :param exc: Exception raised while validating or coercing the input schema.
        :type exc: Exception
        :raises ConversionError: Translated facade-specific exception.
        """
        inner = _unwrap_validation_error(exc)
        if isinstance(inner, DereferencingError):
            err_cls = self._dereferencing_error_cls or self._error_cls
            raise err_cls(str(inner)) from exc
        if isinstance(inner, SchemaError):
            err_cls = self._schema_error_cls or self._invalid_schema_error_cls
            raise err_cls(str(inner)) from exc
        raise self._invalid_schema_error_cls(str(inner)) from exc

    def _coerce_schema(self, schema: ValidatedSchema | Mapping[str, Any]) -> ValidatedSchema:
        """Coerce a raw mapping or ``ValidatedSchema`` into ``self._schema_wrapper_cls``.

        :param schema: Input JSON Schema wrapper or raw mapping.
        :type schema: ValidatedSchema | Mapping[str, Any]
        :return: Validated wrapper instance of ``self._schema_wrapper_cls``.
        :rtype: ValidatedSchema
        """
        wrapper_cls = self._schema_wrapper_cls
        if isinstance(schema, wrapper_cls):
            return schema
        try:
            if isinstance(schema, ValidatedSchema):
                return wrapper_cls.from_validated(schema)
            if isinstance(schema, Mapping):
                return wrapper_cls(jsonschema=dict(schema))
        except (SchemaError, DereferencingError, ValidationError, ValueError, TypeError) as exc:
            self._raise_wrapper_error(exc)
        msg = f"Input JSON Schema must be a mapping or {wrapper_cls.__name__}, got {type(schema).__name__}"
        raise self._invalid_schema_error_cls(msg)

    def _read(self, schema: ValidatedSchema | Mapping[str, Any]) -> SchemaDocument:
        """Coerce ``schema`` into its validated wrapper, run root guards, and lower to ``SchemaDocument``.

        :param schema: Parsed schema mapping or ``ValidatedSchema`` wrapper.
        :type schema: ValidatedSchema | Mapping[str, Any]
        :return: Lowered ``SchemaDocument``.
        :rtype: SchemaDocument
        """
        wrapped = self._coerce_schema(schema)
        if self._run_root_guards:
            require_object_root(wrapped.jsonschema, self._error_cls, target=self._root_target_label)
        try:
            return self._reader().read(wrapped)
        except ConversionError as error:
            if isinstance(error, self._error_cls):
                raise
            raise self._error_cls(str(error)) from error

    def convert(self, schema: ValidatedSchema | Mapping[str, Any]) -> OutputT:
        """Convert a parsed schema mapping or validated wrapper to the target representation.

        :param schema: Parsed schema mapping or ``ValidatedSchema`` wrapper.
        :type schema: ValidatedSchema | Mapping[str, Any]
        :return: Converted target schema.
        :rtype: OutputT
        """
        try:
            return self._emitter().emit(self._read(schema))
        except ConversionError as error:
            if isinstance(error, self._error_cls):
                raise
            raise self._error_cls(str(error)) from error

    def convert_from_string(self, schema_str: str) -> OutputT:
        """Convert a schema string according to the converter's text parsing policy.

        :param schema_str: Raw JSON or YAML schema text.
        :type schema_str: str
        :return: Converted target schema.
        :rtype: OutputT
        """
        return self.convert(load_schema_text(schema_str, allow_yaml=self._allow_yaml_in_string))

    def convert_from_file(self, path: str) -> OutputT:
        """Convert a JSON or YAML schema file selected by its extension.

        :param path: Path to the schema file.
        :type path: str
        :return: Converted target schema.
        :rtype: OutputT
        """
        return self.convert(load_schema_file(path))
