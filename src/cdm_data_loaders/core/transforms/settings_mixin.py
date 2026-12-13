"""Settings mixin and table validation helpers for pluggable pre-processors, transforms, and schemas."""

from collections.abc import Callable, Iterable, Mapping
from typing import Any, ClassVar, Self

import pyarrow as pa
from jsonschema.exceptions import SchemaError
from pydantic import BaseModel, PrivateAttr, model_validator

from cdm_data_loaders.core.fields import (
    PYARROW_FILE_FORMATS,
    LoaderFileFormatEnum,
    OutputSchemasModuleSpec,
    PreprocessorsModuleSpec,
    TransformsModuleSpec,
)
from cdm_data_loaders.core.preprocessors import validate_file_preprocessors
from cdm_data_loaders.core.registry import (
    ArrowSchemaRegistry,
    FilePreprocessFn,
    PreprocessorRegistry,
    TableTransformFn,
    TransformRegistry,
    load_file_preprocessors,
    load_registry_dict,
    validate_settings_registry,
)
from cdm_data_loaders.core.transforms.routing import compose_transforms, resolve_schema_map
from cdm_data_loaders.utils.spec_errors import find_validation_cause
from cdm_data_loaders.validation.jsonschema.dereference import DereferencingError
from cdm_data_loaders.validation.jsonschema.metaschema import is_unsupported_dialect_error


class LockedTransformHooksMixin:
    """Mixin locking ``transforms_module`` and ``output_schemas_module`` as ``None`` class variables."""

    transforms_module: ClassVar[str | None] = None
    output_schemas_module: ClassVar[str | None] = None


def validate_table_transforms(
    settings: object,
    valid_tables: Iterable[str],
) -> None:
    """Ensure every key in ``settings.table_transforms`` matches a configured input table.

    :param object settings: pipeline settings instance
    :param Iterable[str] valid_tables: valid input table names for the pipeline
    :return None: ``None``
    """
    validate_settings_registry(settings, "table_transforms", valid_tables, "transforms_module")


def format_pyarrow_conversion_errors(
    errors: Mapping[str, object],
    schema_kind: str = "schemas",
) -> str:
    """Format per-table schema conversion failures into one multi-line diagnostic message.

    :param Mapping[str, object] errors: mapping of table name to error object or message
    :param str schema_kind: label inserted after ``converting`` (defaults to ``"schemas"``)
    :return str: combined diagnostic error message listing every table error
    """
    details = "".join(f"{table_name}: {error}\n" for table_name, error in errors.items())
    return f"The following errors were found when converting {schema_kind} to PyArrow:\n{details}"


def classify_common_jsonschema_error[E: Exception](
    exc: Exception,
    err_msg: str,
    *,
    unresolvable_ref_cls: type[E],
    unsupported_dialect_cls: type[E],
    invalid_schema_cls: type[E] | None = None,
) -> E | None:
    """Classify dereferencing, dialect, or ``SchemaError`` causes into pipeline domain exceptions.

    :param Exception exc: raised schema loading or validation exception
    :param str err_msg: message passed to the constructed exception instance
    :param type[E] unresolvable_ref_cls: exception class returned for ``DereferencingError`` causes
    :param type[E] unsupported_dialect_cls: exception class returned for unsupported ``$schema`` dialects
    :param type[E] | None invalid_schema_cls: optional exception class returned for ``SchemaError`` causes
    :return E | None: mapped exception instance, or ``None`` when none of the shared causes match
    """
    if find_validation_cause(exc, DereferencingError) is not None:
        return unresolvable_ref_cls(err_msg)
    if is_unsupported_dialect_error(exc):
        return unsupported_dialect_cls(err_msg)
    if invalid_schema_cls is not None and (isinstance(exc, SchemaError) or isinstance(exc.__cause__, SchemaError)):
        return invalid_schema_cls(err_msg)
    return None


def uses_pyarrow_format(settings: object) -> bool:
    """Return whether ``settings.loader_file_format`` is a PyArrow-backed loader format.

    :param object settings: pipeline settings instance
    :return bool: ``True`` if ``loader_file_format`` uses PyArrow pages
    """
    return getattr(settings, "loader_file_format", LoaderFileFormatEnum.PARQUET) in PYARROW_FILE_FORMATS


def needs_default_pyarrow_schema(
    table_name: str,
    *,
    use_pyarrow: bool = True,
    table_transforms: TransformRegistry | None = None,
    output_schemas: ArrowSchemaRegistry | None = None,
) -> bool:
    """Return whether ``table_name`` needs its PyArrow schema generated from the input schema.

    :param str table_name: target table name
    :param bool use_pyarrow: whether PyArrow output is enabled
    :param TransformRegistry | None table_transforms: optional configured table transforms registry
    :param ArrowSchemaRegistry | None output_schemas: optional user-supplied output schemas registry
    :return bool: ``True`` if a default PyArrow schema is needed for ``table_name``
    """
    if not use_pyarrow:
        return False
    if table_transforms is not None and table_name in table_transforms.registry:
        return False
    return not (output_schemas is not None and table_name in output_schemas.registry)


def reconcile_multi_table_schema_map(
    source_tables: Iterable[str],
    build_default_schema: Callable[[str], pa.Schema | None],
    *,
    use_pyarrow: bool = True,
    table_transforms: TransformRegistry | None = None,
    output_schemas: ArrowSchemaRegistry | None = None,
) -> ArrowSchemaRegistry | None:
    """Reconcile explicit ``output_schemas`` with per-table default PyArrow schemas.

    :param Iterable[str] source_tables: input table names eligible for default PyArrow schema generation
    :param Callable[[str], pa.Schema | None] build_default_schema: callable returning the default ``pa.Schema`` (or ``None``) for a table name
    :param bool use_pyarrow: whether PyArrow output is enabled
    :param TransformRegistry | None table_transforms: optional configured table transforms registry
    :param ArrowSchemaRegistry | None output_schemas: optional explicit output schemas registry
    :return ArrowSchemaRegistry | None: merged ``ArrowSchemaRegistry`` or ``None`` when unschematized or ``use_pyarrow`` is ``False``
    """
    if not use_pyarrow:
        return None
    resolved: dict[str, pa.Schema] = dict(output_schemas.registry) if output_schemas is not None else {}
    for table_name in source_tables:
        if not needs_default_pyarrow_schema(
            table_name,
            use_pyarrow=use_pyarrow,
            table_transforms=table_transforms,
            output_schemas=output_schemas,
        ):
            continue
        default_schema = build_default_schema(table_name)
        if default_schema is not None:
            resolved[table_name] = default_schema
    return ArrowSchemaRegistry(registry=resolved) if resolved else None


class TransformSettingsMixin(BaseModel):
    """Mixin for pipelines that accept ``FILE_PREPROCESSORS``, ``TABLE_TRANSFORMS``, and ``OUTPUT_SCHEMAS`` modules."""

    DEFAULT_FILE_PREPROCESSORS: ClassVar[tuple[FilePreprocessFn, ...]] = ()

    _file_preprocessors: PreprocessorRegistry | None = PrivateAttr(default=None)
    _table_transforms: TransformRegistry | None = PrivateAttr(default=None)
    _composed_transforms_source: TransformRegistry | None = PrivateAttr(default=None)
    _composed_transforms: dict[str, TableTransformFn] | None = PrivateAttr(default=None)
    _unreconciled_output_schemas: ArrowSchemaRegistry | None = PrivateAttr(default=None)
    _schema_map: ArrowSchemaRegistry | None = PrivateAttr(default=None)

    preprocessors_module: PreprocessorsModuleSpec
    transforms_module: TransformsModuleSpec
    output_schemas_module: OutputSchemasModuleSpec

    @model_validator(mode="after")
    def _validate_transforms_module(self) -> Self:
        """Load and validate ``FILE_PREPROCESSORS``, ``TABLE_TRANSFORMS``, and ``OUTPUT_SCHEMAS``.

        :return Self: validated settings instance
        """
        if self.preprocessors_module is not None:
            self._file_preprocessors = load_file_preprocessors(self.preprocessors_module)
        elif self.DEFAULT_FILE_PREPROCESSORS:
            self._file_preprocessors = PreprocessorRegistry(default=self.DEFAULT_FILE_PREPROCESSORS)
        if self.transforms_module is not None:
            self._table_transforms = load_registry_dict(self.transforms_module, "TABLE_TRANSFORMS")
        if self.output_schemas_module is not None and self.use_pyarrow:
            self._unreconciled_output_schemas = load_registry_dict(self.output_schemas_module, "OUTPUT_SCHEMAS")
        self._resolve_settings_schema_map()
        self._sync_composed_transforms()
        return self

    def _sync_composed_transforms(self) -> dict[str, TableTransformFn] | None:
        """Build and cache per-table composed transforms on this instance for ``self._table_transforms``.

        :return dict[str, TableTransformFn] | None: mapping of table names to single or composed transform callables, or ``None``
        """
        if self._table_transforms is None:
            return None
        if self._composed_transforms is None or self._composed_transforms_source is not self._table_transforms:
            self._composed_transforms = {
                name: compose_transforms(self._table_transforms.get_tuple(name))
                for name in self._table_transforms.registry
            }
            self._composed_transforms_source = self._table_transforms
        return self._composed_transforms

    @property
    def use_pyarrow(self) -> bool:
        """Return whether this pipeline yields ``pyarrow.Table`` pages instead of row dicts.

        :return bool: ``True`` when PyArrow page output is enabled
        """
        return uses_pyarrow_format(self)

    def _validate_configured_tables(
        self,
        valid_tables: Iterable[str],
        *,
        validate_transforms_fn: Callable[[Any, Iterable[str]], None] = validate_table_transforms,
    ) -> None:
        """Validate both ``file_preprocessors`` and ``table_transforms`` against ``valid_tables``.

        :param Iterable[str] valid_tables: valid table names for the pipeline
        :param Callable[[Any, Iterable[str]], None] validate_transforms_fn: callable validating ``table_transforms`` keys
        :return None: ``None``
        """
        validate_file_preprocessors(self, valid_tables)
        validate_transforms_fn(self, valid_tables)

    def _needs_default_pyarrow_schema(self, table_name: str) -> bool:
        """Return whether ``table_name`` needs its PyArrow schema generated from the input schema.

        :param str table_name: target table name
        :return bool: ``True`` when a default PyArrow schema is needed
        """
        if not self.use_pyarrow or self.get_table_transform(table_name) is not None:
            return False
        return needs_default_pyarrow_schema(
            table_name,
            use_pyarrow=self.use_pyarrow,
            output_schemas=self._unreconciled_output_schemas,
        )

    def _resolve_default_table_schema(
        self,
        table_name: str,
        default_pyarrow_schema: pa.Schema | None,
        build_default: Callable[[], pa.Schema],
    ) -> pa.Schema | None:
        """Return ``default_pyarrow_schema`` if provided, else call ``build_default`` when needed.

        :param str table_name: target table name
        :param pa.Schema | None default_pyarrow_schema: optional pre-built default PyArrow schema
        :param Callable[[], pa.Schema] build_default: zero-arg factory producing the default PyArrow schema
        :return pa.Schema | None: resolved default PyArrow schema or ``None``
        """
        if default_pyarrow_schema is not None or not self._needs_default_pyarrow_schema(table_name):
            return default_pyarrow_schema
        return build_default()

    def _resolve_multi_table_schema_map(self, default_schemas: Mapping[str, pa.Schema]) -> None:
        """Populate ``_schema_map`` from ``_unreconciled_output_schemas`` and ``default_schemas``.

        :param Mapping[str, pa.Schema] default_schemas: mapping of input table names to default ``pa.Schema`` instances
        :return None: ``None``
        """
        self._schema_map = reconcile_multi_table_schema_map(
            default_schemas,
            default_schemas.get,
            use_pyarrow=self.use_pyarrow,
            table_transforms=self._table_transforms,
            output_schemas=self._unreconciled_output_schemas,
        )

    def _resolve_settings_schema_map(self, default_pyarrow_schema: pa.Schema | None = None) -> None:
        """Resolve ``_schema_map`` from ``_unreconciled_output_schemas``, ``_table_transforms``, and ``default_pyarrow_schema``.

        :param pa.Schema | None default_pyarrow_schema: optional default PyArrow schema for single-table pipelines
        :return None: ``None``
        """
        table_name = getattr(self, "table_name", None)
        if isinstance(table_name, str):
            self._validate_configured_tables({table_name})
            self._schema_map = (
                resolve_schema_map(
                    table_name,
                    transform=self.get_table_transform(table_name),
                    unreconciled_output_schemas=self._unreconciled_output_schemas,
                    default_pyarrow_schema=default_pyarrow_schema,
                )
                if self.use_pyarrow
                else None
            )
        else:
            self._schema_map = self._unreconciled_output_schemas if self.use_pyarrow else None

    @property
    def file_preprocessors(self) -> PreprocessorRegistry | None:
        """Return the loaded ``FILE_PREPROCESSORS`` registry, or ``None`` if unconfigured.

        :return PreprocessorRegistry | None: loaded file pre-processors registry or ``None``
        """
        return self._file_preprocessors

    @property
    def table_transforms(self) -> TransformRegistry | None:
        """Return the loaded ``TABLE_TRANSFORMS`` registry, or ``None`` if unconfigured.

        :return TransformRegistry | None: loaded table transforms registry or ``None``
        """
        return self._table_transforms

    @property
    def schema_map(self) -> ArrowSchemaRegistry | None:
        """Return the resolved ``ArrowSchemaRegistry`` for this pipeline, or ``None`` if unschematized.

        :return ArrowSchemaRegistry | None: resolved output schema map or ``None``
        """
        return self._schema_map

    def get_file_preprocessors(self, table_name: str | None = None) -> tuple[FilePreprocessFn, ...]:
        """Return the ``FilePreprocessFn`` sequence for ``table_name``, if configured.

        :param str | None table_name: target table name or ``None`` for multi-table streams
        :return tuple[FilePreprocessFn, ...]: tuple of file pre-processor callables
        """
        if self._file_preprocessors is None:
            return ()
        return self._file_preprocessors.get(table_name)

    def get_table_transforms(self, table_name: str) -> tuple[TableTransformFn, ...]:
        """Return the ordered tuple of transform callables configured for ``table_name``.

        :param str table_name: input table name
        :return tuple[TableTransformFn, ...]: tuple of configured transform callables (empty if unconfigured)
        """
        if self._table_transforms is None:
            return ()
        return self._table_transforms.get_tuple(table_name)

    def get_table_transform(self, table_name: str) -> TableTransformFn | None:
        """Return the single or composed ``TableTransformFn`` for ``table_name``, if configured.

        :param str table_name: input table name
        :return TableTransformFn | None: configured or composed transform callable, or ``None``
        """
        composed = self._sync_composed_transforms()
        if composed is None:
            return None
        return composed.get(table_name)
