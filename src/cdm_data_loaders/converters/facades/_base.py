"""Shared base class for JSON Schema and YAML converter facades."""

from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, NoReturn, Protocol

import pyarrow as pa
from jsonschema.exceptions import SchemaError
from pydantic import BaseModel, ConfigDict, Field, InstanceOf, ValidationError

from cdm_data_loaders.converters.core.errors import ConversionError
from cdm_data_loaders.converters.core.extensions import ExtensionRegistry, default_extension_registry
from cdm_data_loaders.converters.core.guards import require_object_root
from cdm_data_loaders.converters.core.io import load_schema_file, load_schema_text
from cdm_data_loaders.converters.core.ir import Emitter, SchemaDocument
from cdm_data_loaders.converters.emitters.pyarrow_codegen.renderer import (
    render_python_schema_module,
    write_python_schema_file,
)
from cdm_data_loaders.converters.sources.json_schema.permissive import JsonSchemaReader
from cdm_data_loaders.utils.arrow_schema import ARROW_CONTAINER_TYPES
from cdm_data_loaders.utils.spec_errors import find_validation_cause
from cdm_data_loaders.validation.jsonschema.dereference import DereferencingError
from cdm_data_loaders.validation.jsonschema.models import DereferencedSchema, ValidatedSchema

if TYPE_CHECKING:
    from cdm_data_loaders.converters.emitters.pyarrow import PyArrowEmitter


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


def reject_container_arrow_type(dtype: pa.DataType, error_cls: type[ConversionError]) -> None:
    """Raise ``error_cls`` when ``resolve_scalar_type`` receives a struct, list, or map type.

    :param dtype: Candidate PyArrow ``DataType``.
    :type dtype: pa.DataType
    :param error_cls: Target facade error class to raise.
    :type error_cls: type[ConversionError]
    """
    if isinstance(dtype, ARROW_CONTAINER_TYPES):
        msg = f"Expected a scalar PyArrow DataType in resolve_scalar_type, got container type {dtype}."
        raise error_cls(msg)


class SupportsEmitInto[OutputT](Protocol):
    """Protocol for emitters exposing ``emit`` and ``emit_into`` methods."""

    def emit(self, document: SchemaDocument) -> OutputT:
        """Emit ``document`` into a standalone target schema."""
        ...

    def emit_into(self, document: SchemaDocument, schema: OutputT) -> OutputT:
        """Append ``document`` into an existing destination ``schema``."""
        ...


def emit_or_emit_into[OutputT](
    emitter: SupportsEmitInto[OutputT],
    document: SchemaDocument,
    destination: OutputT | None = None,
) -> OutputT:
    """Emit ``document`` standalone or merge into ``destination`` when provided.

    :param emitter: Emitter implementing ``emit`` and ``emit_into``.
    :type emitter: SupportsEmitInto[OutputT]
    :param document: Source IR document.
    :type document: SchemaDocument
    :param destination: Optional destination container or schema model.
    :type destination: OutputT | None
    :return: Standalone emitted schema or updated ``destination``.
    :rtype: OutputT
    """
    return emitter.emit(document) if destination is None else emitter.emit_into(document, destination)


@contextmanager
def translate_conversion_error(
    facade_error_cls: type[ConversionError],
    translator: Callable[[ConversionError], ConversionError] | None = None,
) -> Iterator[None]:
    """Translate lower-layer ``ConversionError`` instances into facade errors while passing facade errors through.

    :param facade_error_cls: Base facade exception class that passes through unchanged.
    :type facade_error_cls: type[ConversionError]
    :param translator: Optional callable translating caught errors; defaults to ``facade_error_cls(str(exc))``.
    :type translator: Callable[[ConversionError], ConversionError] | None
    """
    try:
        yield
    except ConversionError as exc:
        if isinstance(exc, facade_error_cls):
            raise
        if translator is not None:
            raise translator(exc) from exc
        raise facade_error_cls(str(exc)) from exc


class SchemaTextConverterBase[OutputT](BaseModel):
    """Shared string and file conversion entry points for schema converter facades."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    _allow_yaml_in_string: ClassVar[bool] = False
    extension_registry: InstanceOf[ExtensionRegistry] = Field(default_factory=default_extension_registry)

    def convert(self, schema: object) -> OutputT:
        """Convert an in-memory schema object into the target representation.

        :param schema: Source schema object or mapping.
        :type schema: object
        :return: Converted target schema.
        :rtype: OutputT
        """
        raise NotImplementedError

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


class PyArrowCodegenMixin[SourceT](BaseModel):
    """Shared table and Python codegen methods for PyArrow converter facades."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    if TYPE_CHECKING:

        def _read(self, source: SourceT) -> SchemaDocument:
            """Lower ``source`` into an IR ``SchemaDocument``."""
            ...

        def _emitter(self) -> "PyArrowEmitter":
            """Return the ``PyArrowEmitter`` instance used by this facade."""
            ...

        def convert(self, source: SourceT) -> pa.Schema:
            """Convert ``source`` into a ``pa.Schema``."""
            ...

    def convert_to_table(self, source: SourceT) -> pa.Table:
        """Convert ``source`` to an empty Arrow table.

        :param source: Source schema input.
        :type source: SourceT
        :return: Zero-row table with the converted schema.
        :rtype: pa.Table
        """
        return self.convert(source).empty_table()

    def convert_to_python(
        self,
        source: SourceT,
        *,
        docstring: str | None = None,
        generation_command: str | None = None,
    ) -> str:
        """Convert ``source`` to a static Python schema module.

        :param source: Source schema input.
        :type source: SourceT
        :param docstring: Optional module docstring header.
        :type docstring: str | None
        :param generation_command: Optional command that regenerates the module from its source schemas.
        :type generation_command: str | None
        :return: Formatted Python source code defining ``*_STRUCT``, ``*_SCHEMA``, ``SCHEMA``, and ``SCHEMAS``.
        :rtype: str
        """
        return render_python_schema_module(
            self._emitter(),
            self._read(source),
            docstring=docstring,
            generation_command=generation_command,
        )

    def convert_to_python_file(
        self,
        source: SourceT,
        output: str | Path,
        *,
        docstring: str | None = None,
        generation_command: str | None = None,
    ) -> Path:
        """Convert ``source`` and write a static Python schema module to ``output``.

        :param source: Source schema input.
        :type source: SourceT
        :param output: Destination file path for the generated Python module.
        :type output: str | Path
        :param docstring: Optional module docstring header.
        :type docstring: str | None
        :param generation_command: Optional command that regenerates the module from its source schemas.
        :type generation_command: str | None
        :return: Resolved output ``Path``.
        :rtype: Path
        """
        return write_python_schema_file(
            self._emitter(),
            self._read(source),
            output,
            docstring=docstring,
            generation_command=generation_command,
        )

    def convert_mapping_to_python(
        self,
        sources: Mapping[str, SourceT],
        *,
        docstring: str | None = None,
        generation_command: str | None = None,
    ) -> str:
        """Convert a mapping of named schemas to a combined static Python schema module.

        :param sources: Mapping of table name to source schema input.
        :type sources: Mapping[str, SourceT]
        :param docstring: Optional module docstring header.
        :type docstring: str | None
        :param generation_command: Optional command that regenerates the module from its source schemas.
        :type generation_command: str | None
        :return: Formatted Python source code defining ``*_STRUCT``, ``*_SCHEMA``, and ``SCHEMAS``.
        :rtype: str
        """
        documents = {name: self._read(source) for name, source in sources.items()}
        return render_python_schema_module(
            self._emitter(),
            documents,
            docstring=docstring,
            generation_command=generation_command,
        )

    def convert_mapping_to_python_file(
        self,
        sources: Mapping[str, SourceT],
        output: str | Path,
        *,
        docstring: str | None = None,
        generation_command: str | None = None,
    ) -> Path:
        """Convert a mapping of named schemas and write a combined Python schema module to ``output``.

        :param sources: Mapping of table name to source schema input.
        :type sources: Mapping[str, SourceT]
        :param output: Destination file path for the generated Python module.
        :type output: str | Path
        :param docstring: Optional module docstring header.
        :type docstring: str | None
        :param generation_command: Optional command that regenerates the module from its source schemas.
        :type generation_command: str | None
        :return: Resolved output ``Path``.
        :rtype: Path
        """
        documents = {name: self._read(source) for name, source in sources.items()}
        return write_python_schema_file(
            self._emitter(),
            documents,
            output,
            docstring=docstring,
            generation_command=generation_command,
        )


class JsonSchemaConverterBase[OutputT, SchemaT: ValidatedSchema = DereferencedSchema](SchemaTextConverterBase[OutputT]):
    """Shared base class for JSON Schema converter facades supporting dereferencing and guards."""

    _run_root_guards: ClassVar[bool] = True
    _error_cls: ClassVar[type[ConversionError]] = ConversionError
    _invalid_schema_error_cls: ClassVar[type[ConversionError]] = ConversionError
    _schema_error_cls: ClassVar[type[ConversionError] | None] = None
    _dereferencing_error_cls: ClassVar[type[ConversionError] | None] = None
    _schema_wrapper_cls: ClassVar[type[ValidatedSchema]] = DereferencedSchema
    _converter_name: ClassVar[str] = ""
    _root_target_label: ClassVar[str] = ""
    _dereference_function: ClassVar[str] = "cdm_data_loaders.validation.jsonschema.dereference.dereference_schema"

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
        inner = find_validation_cause(exc, Exception) or exc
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
