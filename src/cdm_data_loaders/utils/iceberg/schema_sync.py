"""Recursive PyArrow-to-Iceberg table comment and field ``doc`` synchronization."""

from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from logging import Logger, getLogger
from typing import Annotated, Any, Final, Protocol, runtime_checkable

import pyarrow as pa
from dlt.common.normalizers.naming.snake_case import NamingConvention as SnakeCaseNamingConvention
from pydantic import BaseModel, ConfigDict, Field, field_validator
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.types import IcebergType, ListType, MapType, NestedField, StructType

from cdm_data_loaders.utils.arrow_schema import unwrap_dictionary_type

logger: Logger = getLogger(__name__)

TABLE_COMMENT_PROPERTY: Final[str] = "comment"
DEFAULT_DEFINITION_METADATA_KEY_NAMES: Final[tuple[str, ...]] = (
    "doc",
    "comment",
    "description",
)
DEFAULT_DEFINITION_METADATA_KEYS: Final[tuple[bytes, ...]] = tuple(
    key.encode("utf-8") for key in DEFAULT_DEFINITION_METADATA_KEY_NAMES
)
SNAKE_CASE_NAMING: Final[SnakeCaseNamingConvention] = SnakeCaseNamingConvention()
CREATE_IF_MISSING_DESCRIPTION: Final[str] = (
    "Create missing namespaces and empty Iceberg tables from the PyArrow schema before syncing definitions"
)
DRY_RUN_DESCRIPTION: Final[str] = "Compute table and field definition updates without committing to Polaris"
DRY_RUN_CATALOG_NAME: Final[str] = "dryrun"
DRY_RUN_WAREHOUSE_URI: Final[str] = "file:///tmp/dryrun"
DRY_RUN_TABLE_LOCATION: Final[str] = "file:///tmp/dryrun/dryrun/table"
MIN_QUALIFIED_IDENTIFIER_PARTS: Final[int] = 2


def _normalize_metadata_key(key: bytes | str) -> bytes:
    """Convert a metadata key to UTF-8 bytes when supplied as ``str``.

    :param bytes | str key: metadata key as ``bytes`` or ``str``
    :return bytes: UTF-8 encoded metadata key bytes
    :raises ValueError: if the encoded key is empty
    """
    encoded = key if isinstance(key, bytes) else key.encode("utf-8")
    if not encoded.strip():
        msg = "Metadata key must not be empty"
        raise ValueError(msg)
    return encoded


class DefinitionSyncFieldsMixin(BaseModel):
    """Shared synchronization option fields reused across sync options and Polaris CLI settings."""

    model_config = ConfigDict(frozen=True)

    table_description: Annotated[
        str | None,
        Field(default=None, description="Table comment override replacing schema-level metadata"),
    ]
    normalize_root_names: Annotated[
        bool,
        Field(
            default=True,
            description="Fall back to dlt snake_case root column names when exact Arrow names are absent",
        ),
    ]
    strict: Annotated[
        bool,
        Field(
            default=False,
            description="Raise an error if any PyArrow field has no match in the target Polaris table",
        ),
    ]
    create_if_missing: Annotated[
        bool,
        Field(
            default=False,
            description=CREATE_IF_MISSING_DESCRIPTION,
        ),
    ]
    dry_run: Annotated[
        bool,
        Field(
            default=False,
            description=DRY_RUN_DESCRIPTION,
        ),
    ]


class DefinitionSyncOptions(DefinitionSyncFieldsMixin):
    """Options controlling how PyArrow definitions map onto an Iceberg table."""

    metadata_keys: tuple[bytes, ...] = DEFAULT_DEFINITION_METADATA_KEYS

    @field_validator("metadata_keys", mode="before")
    @classmethod
    def _coerce_metadata_keys(cls, value: object) -> object:
        """Coerce sequences of ``str`` or ``bytes`` metadata keys into ``tuple[bytes, ...]``.

        :param object value: raw ``metadata_keys`` input
        :return object: tuple of non-empty UTF-8 ``bytes`` keys, or raw ``value`` when not a sequence
        :raises ValueError: if ``metadata_keys`` is empty
        """
        if isinstance(value, (str, bytes)) or not isinstance(value, Sequence):
            return value
        keys = tuple(_normalize_metadata_key(item) for item in value)
        if not keys:
            msg = "metadata_keys must contain at least one key"
            raise ValueError(msg)
        return keys


class SchemaDefinitionsPlan(BaseModel):
    """Resolved table comment and per-field documentation staged from a PyArrow schema."""

    model_config = ConfigDict(frozen=True)

    table_comment: str | None = None
    field_docs: dict[tuple[str, ...], str] = Field(default_factory=dict)
    unmatched_arrow_fields: tuple[str, ...] = ()
    skipped_non_struct_fields: dict[str, str] = Field(default_factory=dict)


class SchemaDefinitionsReport(BaseModel):
    """Outcome of applying PyArrow table and field definitions to an Iceberg table."""

    model_config = ConfigDict(frozen=True)

    table_identifier: tuple[str, ...]
    dry_run: bool = False
    table_created: bool = False
    table_comment_applied: str | None = None
    table_comment_unchanged: bool = False
    updated_fields: dict[str, str] = Field(default_factory=dict)
    unchanged_fields: tuple[str, ...] = ()
    unmatched_arrow_fields: tuple[str, ...] = ()
    skipped_non_struct_fields: dict[str, str] = Field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class _TableTarget:
    """Resolved Iceberg table target state passed to definition planning and commit."""

    table_id: tuple[str, ...]
    iceberg_schema: Schema
    existing_comment: str | None
    table: Table | None = None
    table_created: bool = False


@runtime_checkable
class SupportsSchemaRegistry(Protocol):
    """Protocol for schema registry objects exposing a ``registry`` mapping of PyArrow schemas."""

    @property
    def registry(self) -> Mapping[str, pa.Schema]:
        """Return mapping from table name to PyArrow schema.

        :return Mapping[str, pa.Schema]: mapping of table names to PyArrow schemas
        """
        ...


@dataclass(slots=True)
class _PlannerState:
    """Mutable accumulator used while walking a PyArrow schema alongside an Iceberg schema."""

    options: DefinitionSyncOptions
    field_docs: dict[tuple[str, ...], str]
    unmatched_arrow_fields: list[str]
    skipped_non_struct_fields: dict[str, str]


def extract_metadata_definition(
    metadata: Mapping[bytes, bytes] | None,
    metadata_keys: Sequence[bytes | str] = DEFAULT_DEFINITION_METADATA_KEYS,
) -> str | None:
    """Return the first non-blank UTF-8 definition string found in ``metadata``.

    :param Mapping[bytes, bytes] | None metadata: PyArrow schema or field metadata mapping
    :param Sequence[bytes | str] metadata_keys: ordered candidate metadata keys to inspect
    :return str | None: decoded definition text, or ``None`` when no candidate key has non-blank text
    """
    if not metadata:
        return None
    for raw_key in metadata_keys:
        key_bytes = _normalize_metadata_key(raw_key)
        raw_val = metadata.get(key_bytes)
        if raw_val is not None:
            decoded = raw_val.decode("utf-8")
            if decoded.strip():
                return decoded
    return None


def _is_arrow_list_type(pa_type: pa.DataType) -> bool:
    """Return ``True`` if ``pa_type`` is a list-like Arrow container (excluding ``MapType``).

    :param pa.DataType pa_type: input PyArrow data type
    :return bool: ``True`` for ``list``, ``large_list``, ``fixed_size_list``, ``list_view``, or ``large_list_view``
    """
    if pa.types.is_map(pa_type):
        return False
    return bool(
        pa.types.is_list(pa_type)
        or pa.types.is_large_list(pa_type)
        or pa.types.is_fixed_size_list(pa_type)
        or pa.types.is_list_view(pa_type)
        or pa.types.is_large_list_view(pa_type)
    )


def _build_root_normalized_lookup(
    pa_fields: Sequence[pa.Field],
    by_name: Mapping[str, NestedField],
) -> dict[str, NestedField]:
    """Map unmatched root Arrow field names to unambiguous ``dlt`` ``snake_case`` Iceberg fields.

    :param Sequence[pa.Field] pa_fields: root PyArrow schema fields
    :param Mapping[str, NestedField] by_name: root Iceberg fields indexed by exact column name
    :return dict[str, NestedField]: mapping from unmatched root Arrow field name to matched Iceberg ``NestedField``
    """
    exact_claimed = {field.name for field in pa_fields if field.name in by_name}
    unmatched = [field.name for field in pa_fields if field.name not in by_name]
    normalized_by_arrow = {name: SNAKE_CASE_NAMING.normalize_identifier(name) for name in unmatched}
    counts = Counter(normalized_by_arrow.values())

    fallback: dict[str, NestedField] = {}
    for arrow_name, norm_name in normalized_by_arrow.items():
        if counts[norm_name] == 1 and norm_name not in exact_claimed and norm_name in by_name:
            fallback[arrow_name] = by_name[norm_name]
    return fallback


def _collect_skipped_subtree_definitions(
    pa_field: pa.Field,
    parent_arrow_path: tuple[str, ...],
    metadata_keys: Sequence[bytes],
    target: dict[str, str],
) -> None:
    """Record definitions on an Arrow field and its descendants that Iceberg cannot annotate.

    :param pa.Field pa_field: Arrow field whose Iceberg counterpart cannot store ``doc``
    :param tuple[str, ...] parent_arrow_path: ancestor Arrow path segments
    :param Sequence[bytes] metadata_keys: ordered metadata keys inspected for definitions
    :param dict[str, str] target: output dictionary mapping dot-joined Arrow paths to skipped definitions
    """
    field_path = (*parent_arrow_path, pa_field.name)
    if definition := extract_metadata_definition(pa_field.metadata, metadata_keys):
        target[".".join(field_path)] = definition

    pa_type = unwrap_dictionary_type(pa_field.type)
    if pa.types.is_struct(pa_type):
        for idx in range(pa_type.num_fields):
            _collect_skipped_subtree_definitions(pa_type.field(idx), field_path, metadata_keys, target)
    elif pa.types.is_map(pa_type):
        _collect_skipped_subtree_definitions(pa_type.key_field, field_path, metadata_keys, target)
        _collect_skipped_subtree_definitions(pa_type.item_field, field_path, metadata_keys, target)
    elif _is_arrow_list_type(pa_type):
        _collect_skipped_subtree_definitions(pa_type.value_field, field_path, metadata_keys, target)


def _collect_unmatched_arrow_fields(
    pa_type: pa.DataType,
    arrow_path: tuple[str, ...],
    unmatched: list[str],
) -> None:
    """Record nested Arrow struct field paths when the target Iceberg column has a non-matching type.

    :param pa.DataType pa_type: nested PyArrow container type
    :param tuple[str, ...] arrow_path: ancestor Arrow path segments
    :param list[str] unmatched: accumulator of dot-joined unmatched Arrow field paths
    """
    resolved = unwrap_dictionary_type(pa_type)
    if pa.types.is_struct(resolved):
        unmatched.extend(".".join((*arrow_path, resolved.field(idx).name)) for idx in range(resolved.num_fields))
    elif pa.types.is_map(resolved):
        _collect_unmatched_arrow_fields(resolved.item_field.type, (*arrow_path, resolved.item_field.name), unmatched)
    elif _is_arrow_list_type(resolved):
        _collect_unmatched_arrow_fields(resolved.value_field.type, (*arrow_path, resolved.value_field.name), unmatched)


def _walk_field_types(
    pa_type: pa.DataType,
    iceberg_type: IcebergType,
    arrow_path: tuple[str, ...],
    iceberg_path: tuple[str, ...],
    state: _PlannerState,
) -> None:
    """Recurse into paired Arrow and Iceberg container types to collect nested field definitions.

    :param pa.DataType pa_type: PyArrow field type
    :param IcebergType iceberg_type: corresponding Iceberg field type
    :param tuple[str, ...] arrow_path: ancestor Arrow field path segments
    :param tuple[str, ...] iceberg_path: ancestor Iceberg field path segments
    :param _PlannerState state: mutable planning state
    """
    resolved_pa = unwrap_dictionary_type(pa_type)
    if pa.types.is_struct(resolved_pa):
        if isinstance(iceberg_type, StructType):
            child_fields = [resolved_pa.field(idx) for idx in range(resolved_pa.num_fields)]
            _walk_struct_fields(child_fields, iceberg_type.fields, arrow_path, iceberg_path, state)
        else:
            _collect_unmatched_arrow_fields(resolved_pa, arrow_path, state.unmatched_arrow_fields)
        return

    if pa.types.is_map(resolved_pa):
        # iceberg map type forbids altering map keys and stores no doc on key or value slots
        _collect_skipped_subtree_definitions(
            resolved_pa.key_field,
            arrow_path,
            state.options.metadata_keys,
            state.skipped_non_struct_fields,
        )
        item_arrow_path = (*arrow_path, resolved_pa.item_field.name)
        if isinstance(iceberg_type, MapType):
            if val_def := extract_metadata_definition(resolved_pa.item_field.metadata, state.options.metadata_keys):
                state.skipped_non_struct_fields[".".join(item_arrow_path)] = val_def
            _walk_field_types(
                resolved_pa.item_field.type,
                iceberg_type.value_type,
                item_arrow_path,
                (*iceberg_path, iceberg_type.value_field.name),
                state,
            )
        else:
            _collect_unmatched_arrow_fields(resolved_pa.item_field.type, item_arrow_path, state.unmatched_arrow_fields)
        return

    if _is_arrow_list_type(resolved_pa):
        elem_arrow_path = (*arrow_path, resolved_pa.value_field.name)
        if isinstance(iceberg_type, ListType):
            if elem_def := extract_metadata_definition(resolved_pa.value_field.metadata, state.options.metadata_keys):
                state.skipped_non_struct_fields[".".join(elem_arrow_path)] = elem_def
            _walk_field_types(
                resolved_pa.value_field.type,
                iceberg_type.element_type,
                elem_arrow_path,
                (*iceberg_path, iceberg_type.element_field.name),
                state,
            )
        else:
            _collect_unmatched_arrow_fields(resolved_pa.value_field.type, elem_arrow_path, state.unmatched_arrow_fields)


def _walk_struct_fields(
    pa_fields: Sequence[pa.Field],
    iceberg_fields: Sequence[NestedField],
    arrow_path: tuple[str, ...],
    iceberg_path: tuple[str, ...],
    state: _PlannerState,
) -> None:
    """Match ``pa_fields`` against ``iceberg_fields`` and recurse into child types.

    :param Sequence[pa.Field] pa_fields: PyArrow fields at the current struct level
    :param Sequence[NestedField] iceberg_fields: Iceberg ``NestedField`` entries at the current struct level
    :param tuple[str, ...] arrow_path: ancestor Arrow path segments (empty at schema root)
    :param tuple[str, ...] iceberg_path: ancestor Iceberg path segments (empty at schema root)
    :param _PlannerState state: mutable planning state
    """
    by_name: dict[str, NestedField] = {field.name: field for field in iceberg_fields}
    root_fallback = (
        _build_root_normalized_lookup(pa_fields, by_name)
        if not arrow_path and state.options.normalize_root_names
        else {}
    )

    for pa_field in pa_fields:
        iceberg_field = by_name.get(pa_field.name) or root_fallback.get(pa_field.name)
        next_arrow_path = (*arrow_path, pa_field.name)
        if iceberg_field is None:
            state.unmatched_arrow_fields.append(".".join(next_arrow_path))
            continue

        next_iceberg_path = (*iceberg_path, iceberg_field.name)
        if definition := extract_metadata_definition(pa_field.metadata, state.options.metadata_keys):
            state.field_docs[next_iceberg_path] = definition

        _walk_field_types(
            pa_field.type,
            iceberg_field.field_type,
            next_arrow_path,
            next_iceberg_path,
            state,
        )


def plan_schema_definitions(
    arrow_schema: pa.Schema,
    iceberg_schema: Schema,
    options: DefinitionSyncOptions | None = None,
) -> SchemaDefinitionsPlan:
    """Build a :class:`SchemaDefinitionsPlan` mapping ``arrow_schema`` definitions onto ``iceberg_schema``.

    :param pa.Schema arrow_schema: input PyArrow schema carrying table and field metadata
    :param Schema iceberg_schema: target Iceberg table schema
    :param DefinitionSyncOptions | None options: optional matching and metadata key settings
    :return SchemaDefinitionsPlan: planned table comment, matched field docs, unmatched paths, and skipped slot definitions
    """
    resolved_options = options or DefinitionSyncOptions()
    state = _PlannerState(
        options=resolved_options,
        field_docs={},
        unmatched_arrow_fields=[],
        skipped_non_struct_fields={},
    )

    _walk_struct_fields(list(arrow_schema), iceberg_schema.fields, (), (), state)

    table_comment = (
        resolved_options.table_description
        if resolved_options.table_description is not None
        else extract_metadata_definition(arrow_schema.metadata, resolved_options.metadata_keys)
    )
    return SchemaDefinitionsPlan(
        table_comment=table_comment,
        field_docs=state.field_docs,
        unmatched_arrow_fields=tuple(state.unmatched_arrow_fields),
        skipped_non_struct_fields=state.skipped_non_struct_fields,
    )


def _partition_field_updates(
    iceberg_schema: Schema,
    field_docs: Mapping[tuple[str, ...], str],
) -> tuple[dict[tuple[str, ...], str], dict[str, str], tuple[str, ...]]:
    """Split planned field documentation into pending updates and unchanged column names.

    :param Schema iceberg_schema: current Iceberg table schema
    :param Mapping[tuple[str, ...], str] field_docs: planned ``{field_path_tuple: doc}`` mapping
    :return tuple[dict[tuple[str, ...], str], dict[str, str], tuple[str, ...]]: tuple of ``(fields_to_update, updated_by_canonical_name, unchanged_canonical_names)``
    """
    fields_to_update: dict[tuple[str, ...], str] = {}
    updated_fields: dict[str, str] = {}
    unchanged_fields: list[str] = []
    for field_path, resolved_doc in field_docs.items():
        canonical_name = ".".join(field_path)
        if iceberg_schema.find_field(canonical_name).doc == resolved_doc:
            unchanged_fields.append(canonical_name)
        else:
            fields_to_update[field_path] = resolved_doc
            updated_fields[canonical_name] = resolved_doc
    return fields_to_update, updated_fields, tuple(unchanged_fields)


def _commit_table_definitions(
    table: Table,
    table_comment_applied: str | None,
    fields_to_update: Mapping[tuple[str, ...], str],
) -> None:
    """Commit table ``comment`` property and column ``doc`` updates in a single Iceberg transaction.

    :param Table table: target PyIceberg table handle
    :param str | None table_comment_applied: new table comment to set, or ``None`` if unchanged
    :param Mapping[tuple[str, ...], str] fields_to_update: mapping of field path tuples to new ``doc`` strings
    """
    if table_comment_applied is None and not fields_to_update:
        return
    with table.transaction() as tx:
        if table_comment_applied is not None:
            tx.set_properties({TABLE_COMMENT_PROPERTY: table_comment_applied})
        if fields_to_update:
            with tx.update_schema() as update:
                for field_path, doc in fields_to_update.items():
                    update.update_column(field_path, doc=doc)


def _to_iceberg_compatible_type(pa_type: pa.DataType) -> pa.DataType:
    """Convert Arrow types unsupported by Iceberg table creation to Iceberg-compatible Arrow types.

    :param pa.DataType pa_type: input PyArrow data type
    :return pa.DataType: Iceberg-compatible PyArrow data type
    """
    resolved = pa_type
    while isinstance(resolved, pa.DictionaryType):
        resolved = resolved.value_type

    result: pa.DataType
    if pa.types.is_time32(resolved):
        result = pa.time64("us")
    elif pa.types.is_decimal256(resolved):
        result = pa.string()
    elif pa.types.is_struct(resolved):
        result = pa.struct([_to_iceberg_compatible_field(resolved.field(idx)) for idx in range(resolved.num_fields)])
    elif pa.types.is_map(resolved):
        result = pa.map_(
            _to_iceberg_compatible_field(resolved.key_field),
            _to_iceberg_compatible_field(resolved.item_field),
            keys_sorted=resolved.keys_sorted,
        )
    elif _is_arrow_list_type(resolved):
        result = pa.list_(_to_iceberg_compatible_field(resolved.value_field))
    else:
        result = resolved
    return result


def _to_iceberg_compatible_field(pa_field: pa.Field) -> pa.Field:
    """Return ``pa_field`` with an Iceberg-compatible data type while preserving name, nullability, and metadata.

    :param pa.Field pa_field: input PyArrow field
    :return pa.Field: compatible PyArrow field
    """
    converted_type = _to_iceberg_compatible_type(pa_field.type)
    if converted_type.equals(pa_field.type, check_metadata=True):
        return pa_field
    return pa_field.with_type(converted_type)


def prepare_arrow_schema_for_iceberg(
    schema: pa.Schema,
    *,
    normalize_root_names: bool = True,
) -> pa.Schema:
    """Prepare a PyArrow schema for Iceberg table creation with ``dlt``-compatible names and types.

    :param pa.Schema schema: input PyArrow schema
    :param bool normalize_root_names: normalize root column names with ``dlt`` ``snake_case`` naming
    :return pa.Schema: PyArrow schema normalized and cast for Iceberg table creation
    :raises ValueError: if ``schema`` has no fields or produces colliding root column names
    """
    if len(schema) == 0:
        msg = "Cannot create an Iceberg table from an empty PyArrow schema"
        raise ValueError(msg)

    originals_by_target: dict[str, list[str]] = defaultdict(list)
    target_names: list[str] = []
    for field in schema:
        target_name = SNAKE_CASE_NAMING.normalize_identifier(field.name) if normalize_root_names else field.name
        originals_by_target[target_name].append(field.name)
        target_names.append(target_name)

    collisions = {target: origs for target, origs in originals_by_target.items() if len(origs) > 1}
    if collisions:
        details = "; ".join(f"{target!r} <- {', '.join(origs)}" for target, origs in sorted(collisions.items()))
        msg = f"Colliding root column names after normalization: {details}"
        raise ValueError(msg)

    prepared_fields: list[pa.Field] = []
    for field, target_name in zip(schema, target_names, strict=True):
        renamed = field if target_name == field.name else field.with_name(target_name)
        prepared_fields.append(_to_iceberg_compatible_field(renamed))
    return pa.schema(prepared_fields, metadata=schema.metadata)


def _build_dry_run_iceberg_schema(iceberg_arrow_schema: pa.Schema) -> Schema:
    """Build the Iceberg ``Schema`` that PyIceberg produces for ``iceberg_arrow_schema`` without catalog IO.

    :param pa.Schema iceberg_arrow_schema: prepared PyArrow schema ready for Iceberg table creation
    :return Schema: simulated Iceberg ``Schema`` with assigned field IDs
    """
    with InMemoryCatalog(DRY_RUN_CATALOG_NAME, warehouse=DRY_RUN_WAREHOUSE_URI) as scratch_catalog:
        txn = scratch_catalog.create_table_transaction(
            (DRY_RUN_CATALOG_NAME, "table"),
            schema=iceberg_arrow_schema,
            location=DRY_RUN_TABLE_LOCATION,
        )
        return txn.table_metadata.schema()


def _evaluate_definitions(
    target: _TableTarget,
    schema: pa.Schema,
    options: DefinitionSyncOptions,
) -> SchemaDefinitionsReport:
    """Plan, commit when not a dry run, log skipped items, and build a ``SchemaDefinitionsReport``.

    :param _TableTarget target: target table identifier, Iceberg schema, comment state, and optional open table
    :param pa.Schema schema: input PyArrow schema carrying table and field definitions
    :param DefinitionSyncOptions options: matching, strictness, and dry-run options
    :return SchemaDefinitionsReport: report summarizing applied, unchanged, unmatched, and skipped definitions
    :raises ValueError: if ``options.strict`` is ``True`` and ``schema`` has unmatched Arrow fields
    """
    plan = plan_schema_definitions(schema, target.iceberg_schema, options)
    table_id = target.table_id

    if options.strict and plan.unmatched_arrow_fields:
        joined_unmatched = ", ".join(plan.unmatched_arrow_fields)
        msg = f"Unmatched PyArrow field(s) for table {'.'.join(table_id)}: {joined_unmatched}"
        raise ValueError(msg)

    table_comment_unchanged = plan.table_comment is not None and target.existing_comment == plan.table_comment
    table_comment_applied = None if table_comment_unchanged else plan.table_comment

    fields_to_update, updated_fields, unchanged_fields = _partition_field_updates(
        target.iceberg_schema,
        plan.field_docs,
    )
    if not options.dry_run and target.table is not None:
        _commit_table_definitions(target.table, table_comment_applied, fields_to_update)

    if plan.unmatched_arrow_fields:
        logger.warning(
            "Skipped %d unmatched PyArrow field(s) on %s: %s",
            len(plan.unmatched_arrow_fields),
            ".".join(table_id),
            ", ".join(plan.unmatched_arrow_fields),
        )
    if plan.skipped_non_struct_fields:
        logger.info(
            "Skipped %d list/map slot definition(s) unsupported by Iceberg on %s: %s",
            len(plan.skipped_non_struct_fields),
            ".".join(table_id),
            ", ".join(sorted(plan.skipped_non_struct_fields)),
        )

    return SchemaDefinitionsReport(
        table_identifier=table_id,
        dry_run=options.dry_run,
        table_created=target.table_created,
        table_comment_applied=table_comment_applied,
        table_comment_unchanged=table_comment_unchanged,
        updated_fields=updated_fields,
        unchanged_fields=unchanged_fields,
        unmatched_arrow_fields=plan.unmatched_arrow_fields,
        skipped_non_struct_fields=plan.skipped_non_struct_fields,
    )


def apply_schema_definitions_to_table(
    table: Table,
    schema: pa.Schema,
    options: DefinitionSyncOptions | None = None,
) -> SchemaDefinitionsReport:
    """Apply table and recursive field definitions from ``schema`` to a loaded Iceberg ``table``.

    :param Table table: target PyIceberg table handle
    :param pa.Schema schema: input PyArrow schema with table and field definitions in metadata
    :param DefinitionSyncOptions | None options: optional matching, strictness, and dry-run settings
    :return SchemaDefinitionsReport: report summarizing applied, unchanged, unmatched, and skipped definitions
    :raises ValueError: if ``options.strict`` is ``True`` and ``schema`` has unmatched Arrow fields
    """
    resolved_options = options or DefinitionSyncOptions()
    target = _TableTarget(
        table_id=table.name(),
        iceberg_schema=table.schema(),
        existing_comment=table.properties.get(TABLE_COMMENT_PROPERTY),
        table=table,
        table_created=False,
    )
    return _evaluate_definitions(target, schema, resolved_options)


def _create_and_apply_schema_definitions(
    catalog: Catalog,
    identifier_tuple: tuple[str, ...],
    schema: pa.Schema,
    options: DefinitionSyncOptions,
) -> SchemaDefinitionsReport:
    """Create missing namespaces and table from ``schema`` (or simulate on dry run) and apply definitions.

    :param Catalog catalog: open PyIceberg catalog connection
    :param tuple[str, ...] identifier_tuple: validated ``(namespace, ..., table)`` tuple
    :param pa.Schema schema: input PyArrow schema with table and field definitions in metadata
    :param DefinitionSyncOptions options: resolved definition sync options
    :return SchemaDefinitionsReport: report summarizing created table, planned or applied table comment, and field docs
    """
    namespace = identifier_tuple[:-1]

    iceberg_arrow_schema = prepare_arrow_schema_for_iceberg(
        schema,
        normalize_root_names=options.normalize_root_names,
    )
    if options.dry_run:
        simulated_schema = _build_dry_run_iceberg_schema(iceberg_arrow_schema)
        target = _TableTarget(
            table_id=identifier_tuple,
            iceberg_schema=simulated_schema,
            existing_comment=None,
            table=None,
            table_created=True,
        )
        return _evaluate_definitions(target, schema, options)

    for depth in range(1, len(namespace) + 1):
        catalog.create_namespace_if_not_exists(namespace[:depth])
    created_table = catalog.create_table(identifier_tuple, schema=iceberg_arrow_schema)
    target = _TableTarget(
        table_id=created_table.name(),
        iceberg_schema=created_table.schema(),
        existing_comment=created_table.properties.get(TABLE_COMMENT_PROPERTY),
        table=created_table,
        table_created=True,
    )
    return _evaluate_definitions(target, schema, options)


def apply_schema_definitions(
    catalog: Catalog,
    table_identifier: str | tuple[str, ...],
    schema: pa.Schema,
    options: DefinitionSyncOptions | None = None,
) -> SchemaDefinitionsReport:
    """Load ``table_identifier`` from ``catalog`` (creating it when configured) and apply definitions from ``schema``.

    :param Catalog catalog: open PyIceberg catalog connection
    :param str | tuple[str, ...] table_identifier: dot-separated table name or ``(namespace, ..., table)`` tuple
    :param pa.Schema schema: input PyArrow schema with table and field definitions in metadata
    :param DefinitionSyncOptions | None options: optional matching, creation, strictness, and dry-run settings
    :return SchemaDefinitionsReport: report summarizing applied, unchanged, unmatched, and skipped definitions
    :raises <bare>: if the handled exception cannot be processed
    :raises ValueError: if len(raw_parts) < MIN_QUALIFIED_IDENTIFIER_PARTS or any((not part.strip() for part in raw_parts))
    """
    resolved_options = options or DefinitionSyncOptions()
    raw_parts = Catalog.identifier_to_tuple(table_identifier)
    if len(raw_parts) < MIN_QUALIFIED_IDENTIFIER_PARTS or any(not part.strip() for part in raw_parts):
        msg = f"Table identifier {table_identifier!r} must include a non-empty namespace and table name"
        raise ValueError(msg)
    identifier_tuple = tuple(part.strip() for part in raw_parts)

    try:
        table = catalog.load_table(identifier_tuple)
    except (NoSuchTableError, NoSuchNamespaceError):
        if not resolved_options.create_if_missing:
            raise
        return _create_and_apply_schema_definitions(catalog, identifier_tuple, schema, resolved_options)

    target = _TableTarget(
        table_id=table.name(),
        iceberg_schema=table.schema(),
        existing_comment=table.properties.get(TABLE_COMMENT_PROPERTY),
        table=table,
        table_created=False,
    )
    return _evaluate_definitions(target, schema, resolved_options)


def apply_namespace_schema_definitions(
    catalog: Catalog,
    namespace: str | tuple[str, ...],
    schemas: Mapping[str, pa.Schema] | SupportsSchemaRegistry,
    options: DefinitionSyncOptions | None = None,
) -> tuple[SchemaDefinitionsReport, ...]:
    """Create or sync every table schema in ``schemas`` under ``namespace``.

    :param Catalog catalog: open PyIceberg catalog connection
    :param str | tuple[str, ...] namespace: dot-separated namespace or namespace path tuple
    :param Mapping[str, pa.Schema] | SupportsSchemaRegistry schemas: mapping of unqualified table names to PyArrow schemas, or ``SupportsSchemaRegistry``
    :param DefinitionSyncOptions | None options: optional matching, creation, strictness, and dry-run settings
    :return tuple[SchemaDefinitionsReport, ...]: tuple of per-table reports in input mapping order
    :raises ValueError: if ``namespace``, ``schemas``, table names, or ``table_description`` are invalid
    :raises TypeError: if any value in ``schemas`` is not a ``pyarrow.Schema``
    """
    raw_ns = Catalog.identifier_to_tuple(namespace)
    if not raw_ns or any(not part.strip() for part in raw_ns):
        msg = f"Invalid namespace identifier: {namespace!r}"
        raise ValueError(msg)
    ns_tuple = tuple(part.strip() for part in raw_ns)

    mapping = extract_schema_mapping(schemas)
    if mapping is None:
        msg = f"schemas must be a SupportsSchemaRegistry or Mapping[str, pyarrow.Schema], got {type(schemas).__name__}"
        raise TypeError(msg)
    if not mapping:
        msg = "schemas must contain at least one table schema"
        raise ValueError(msg)

    resolved_options = options or DefinitionSyncOptions()
    if resolved_options.table_description is not None and len(mapping) > 1:
        msg = "table_description override cannot be used when syncing multiple tables"
        raise ValueError(msg)

    validated_entries = validate_schema_mapping(mapping, source_label="schemas", key_label="Table name")

    return tuple(
        apply_schema_definitions(catalog, (*ns_tuple, table_name), pa_schema, options=resolved_options)
        for table_name, pa_schema in validated_entries.items()
    )


def extract_schema_mapping(obj: object) -> Mapping[Any, Any] | None:
    """Extract a raw mapping from a ``SupportsSchemaRegistry`` or ``Mapping`` object.

    :param object obj: candidate schema registry or mapping
    :return Mapping[Any, Any] | None: underlying mapping, or ``None`` if unsupported
    """
    if isinstance(obj, SupportsSchemaRegistry):
        return obj.registry
    if isinstance(obj, Mapping):
        return obj
    return None


def validate_schema_mapping(
    mapping: Mapping[Any, Any],
    *,
    source_label: str = "schemas",
    key_label: str = "Table name",
) -> dict[str, pa.Schema]:
    """Validate that a schema mapping uses non-empty unqualified string keys and ``pa.Schema`` values.

    :param Mapping[Any, Any] mapping: candidate mapping of table names to PyArrow schemas
    :param str source_label: human-readable label for value error messages
    :param str key_label: human-readable label prefix for invalid table key errors
    :return dict[str, pa.Schema]: validated mapping with stripped table names
    :raises ValueError: if any key is not a non-empty unqualified string without ``'.'``
    :raises TypeError: if any value is not a ``pyarrow.Schema``
    """
    validated: dict[str, pa.Schema] = {}
    for raw_table_name, pa_schema in mapping.items():
        if not isinstance(raw_table_name, str) or not raw_table_name.strip() or "." in raw_table_name.strip():
            msg = f"{key_label} {raw_table_name!r} must be a non-empty unqualified name without '.'"
            raise ValueError(msg)
        if not isinstance(pa_schema, pa.Schema):
            msg = f"{source_label}[{raw_table_name!r}] must be a pyarrow.Schema, got {type(pa_schema).__name__}"
            raise TypeError(msg)
        validated[raw_table_name.strip()] = pa_schema
    return validated
