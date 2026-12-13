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
from cdm_data_loaders.converters.emitters.pyarrow_codegen.options import (
    PythonModuleOptions,
    PythonSchemaFileRequest,
)
from cdm_data_loaders.converters.emitters.pyarrow_codegen.renderer import (
    render_python_schema_module,
    render_python_schema_source,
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

        :param SchemaT source: Validated JSON Schema wrapper instance.
        :return SchemaDocument: Parsed ``SchemaDocument``.
        """
        ...


def reject_container_arrow_type(dtype: pa.DataType, error_cls: type[ConversionError]) -> None:
    """Raise ``error_cls`` when ``resolve_scalar_type`` receives a struct, list, or map type.

    :param pa.DataType dtype: Candidate PyArrow ``DataType``.
    :param type[ConversionError] error_cls: Target facade error class to raise.
    :return None: None.
    :raises ConversionError: If ``dtype`` is a struct, list, or map; ``error_cls`` selects the concrete class.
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

    :param SupportsEmitInto[OutputT] emitter: Emitter implementing ``emit`` and ``emit_into``.
    :param SchemaDocument document: Source IR document.
    :param OutputT | None destination: Optional destination container or schema model.
    :return OutputT: Standalone emitted schema or updated ``destination``.
    """
    return emitter.emit(document) if destination is None else emitter.emit_into(document, destination)


@contextmanager
def translate_conversion_error(
    facade_error_cls: type[ConversionError],
    translator: Callable[[ConversionError], ConversionError] | None = None,
) -> Iterator[None]:
    """Translate lower-layer ``ConversionError`` instances into facade errors while passing facade errors through.

    :param type[ConversionError] facade_error_cls: Base facade exception class that passes through unchanged.
    :param Callable[[ConversionError], ConversionError] | None translator: Optional callable translating caught errors; defaults to ``facade_error_cls(str(exc))``.
    :return Iterator[None]: Context manager iterator.
    :raises ConversionError: Re-raises facade errors and translates other conversion errors.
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

        :param object schema: Source schema object or mapping.
        :return OutputT: Converted target schema.
        :raises NotImplementedError: Always; concrete converters must override this method.
        """
        raise NotImplementedError

    def convert_from_string(self, schema_str: str) -> OutputT:
        """Convert a schema string according to the converter's text parsing policy.

        :param str schema_str: Raw JSON or YAML schema text.
        :return OutputT: Converted target schema.
        """
        return self.convert(load_schema_text(schema_str, allow_yaml=self._allow_yaml_in_string))

    def convert_from_file(self, path: str) -> OutputT:
        """Convert a JSON or YAML schema file selected by its extension.

        :param str path: Path to the schema file.
        :return OutputT: Converted target schema.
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

        :param SourceT source: Source schema input.
        :return pa.Table: Zero-row table with the converted schema.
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

        :param SourceT source: Source schema input.
        :param str | None docstring: Optional module docstring header.
        :param str | None generation_command: Optional command that regenerates the module from its source schemas.
        :return str: Formatted Python source code defining ``*_STRUCT``, ``*_SCHEMA``, ``SCHEMA``, and ``SCHEMAS``.
        """
        return render_python_schema_module(
            self._emitter(),
            self._read(source),
            docstring=docstring,
            generation_command=generation_command,
        )

    def convert_to_python_source(
        self,
        source: SourceT,
        *,
        docstring: str | None = None,
        generation_command: str | None = None,
    ) -> str:
        """Convert ``source`` to an unformatted Python schema module.

        :param SourceT source: Source schema input.
        :param str | None docstring: Optional module docstring header.
        :param str | None generation_command: Optional command that regenerates the module from its source schemas.
        :return str: Unformatted Python source code defining ``*_STRUCT``, ``*_SCHEMA``, ``SCHEMA``, and ``SCHEMAS``.
        """
        return render_python_schema_source(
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

        :param SourceT source: Source schema input.
        :param str | Path output: Destination file path for the generated Python module.
        :param str | None docstring: Optional module docstring header.
        :param str | None generation_command: Optional command that regenerates the module from its source schemas.
        :return Path: Resolved output ``Path``.
        """
        return write_python_schema_file(
            PythonSchemaFileRequest(
                emitter=self._emitter(),
                document=self._read(source),
                output=Path(output),
                docstring=docstring,
                generation_command=generation_command,
            )
        )

    def convert_mapping_to_python(
        self,
        sources: Mapping[str, SourceT],
        *,
        docstring: str | None = None,
        generation_command: str | None = None,
        options: PythonModuleOptions | None = None,
    ) -> str:
        """Convert a mapping of named schemas to a combined static Python schema module.

        :param Mapping[str, SourceT] sources: Mapping of table name to source schema input.
        :param str | None docstring: Optional module docstring header.
        :param str | None generation_command: Optional command that regenerates the module from its source schemas.
        :param PythonModuleOptions | None options: Additional module imports, statements, and table-key options.
        :return str: Formatted Python source code defining ``*_STRUCT``, ``*_SCHEMA``, and ``SCHEMAS``.
        """
        documents = {name: self._read(source) for name, source in sources.items()}
        return render_python_schema_module(
            self._emitter(),
            documents,
            docstring=docstring,
            generation_command=generation_command,
            options=options,
        )

    def convert_mapping_to_python_source(
        self,
        sources: Mapping[str, SourceT],
        *,
        docstring: str | None = None,
        generation_command: str | None = None,
        options: PythonModuleOptions | None = None,
    ) -> str:
        """Convert named schemas to an unformatted combined Python schema module.

        :param Mapping[str, SourceT] sources: Mapping of table name to source schema input.
        :param str | None docstring: Optional module docstring header.
        :param str | None generation_command: Optional command that regenerates the module from its source schemas.
        :param PythonModuleOptions | None options: Additional module imports, statements, and table-key options.
        :return str: Unformatted Python source code defining ``*_STRUCT``, ``*_SCHEMA``, and ``SCHEMAS``.
        """
        documents = {name: self._read(source) for name, source in sources.items()}
        return render_python_schema_source(
            self._emitter(),
            documents,
            docstring=docstring,
            generation_command=generation_command,
            options=options,
        )

    def convert_mapping_to_python_file(
        self,
        sources: Mapping[str, SourceT],
        output: str | Path,
        *,
        docstring: str | None = None,
        generation_command: str | None = None,
        options: PythonModuleOptions | None = None,
    ) -> Path:
        """Convert a mapping of named schemas and write a combined Python schema module to ``output``.

        :param Mapping[str, SourceT] sources: Mapping of table name to source schema input.
        :param str | Path output: Destination file path for the generated Python module.
        :param str | None docstring: Optional module docstring header.
        :param str | None generation_command: Optional command that regenerates the module from its source schemas.
        :param PythonModuleOptions | None options: Additional module imports, statements, and table-key options.
        :return Path: Resolved output ``Path``.
        """
        documents = {name: self._read(source) for name, source in sources.items()}
        return write_python_schema_file(
            PythonSchemaFileRequest(
                emitter=self._emitter(),
                document=documents,
                output=Path(output),
                docstring=docstring,
                generation_command=generation_command,
                options=options or PythonModuleOptions(),
            )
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

        :return JsonSchemaIRReader[SchemaT]: Configured ``JsonSchemaReader`` instance.
        """
        return JsonSchemaReader(  # type: ignore[return-value]
            extension_registry=self.extension_registry,
            error_type=self._error_cls,
            converter_name=self._converter_name or type(self).__name__,
            dereference_function=self._dereference_function,
        )

    def _emitter(self) -> Emitter[OutputT]:
        """Return the configured emitter for this facade.

        :return Emitter[OutputT]: Target emitter instance.
        :raises NotImplementedError: If not overridden by a concrete subclass.
        """
        raise NotImplementedError

    def _raise_wrapper_error(self, exc: Exception) -> NoReturn:
        """Translate a schema wrapper validation or dereferencing error into the facade's error hierarchy.

        :param Exception exc: Exception raised while validating or coercing the input schema.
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

        :param ValidatedSchema | Mapping[str, Any] schema: Input JSON Schema wrapper or raw mapping.
        :return ValidatedSchema: Validated wrapper instance of ``self._schema_wrapper_cls``.
        :raises ConversionError: If schema validation or coercion fails.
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

        :param ValidatedSchema | Mapping[str, Any] schema: Parsed schema mapping or ``ValidatedSchema`` wrapper.
        :return SchemaDocument: Lowered ``SchemaDocument``.
        :raises ConversionError: If schema coercion, root validation, or reading fails.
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

        :param ValidatedSchema | Mapping[str, Any] schema: Parsed schema mapping or ``ValidatedSchema`` wrapper.
        :return OutputT: Converted target schema.
        :raises ConversionError: If schema reading or emission fails.
        """
        try:
            return self._emitter().emit(self._read(schema))
        except ConversionError as error:
            if isinstance(error, self._error_cls):
                raise
            raise self._error_cls(str(error)) from error
