"""Load PyArrow schemas from Python modules, files, schema registries, or JSON Schema files."""

from pathlib import Path
from typing import Final

import pyarrow as pa

from cdm_data_loaders.converters.facades.jsonschema_to_pyarrow import JSONSchemaToPyArrow
from cdm_data_loaders.core.registry import (
    load_python_module,
    split_module_attr_spec,
)
from cdm_data_loaders.utils.arrow_schema import with_schema_description
from cdm_data_loaders.utils.iceberg.schema_sync import (
    extract_metadata_definition,
    extract_schema_mapping,
    validate_schema_mapping,
)
from cdm_data_loaders.utils.json_utils import load_json_mapping
from cdm_data_loaders.validation.jsonschema.models import LocalDefsSchema

SCHEMA_MAPPING_ATTRS: Final[tuple[str, ...]] = ("OUTPUT_SCHEMAS", "SCHEMAS")


def _select_schema_from_object(
    obj: object,
    source_label: str,
    *,
    schema_key: str | None = None,
) -> pa.Schema:
    """Extract a ``pa.Schema`` from a schema instance, mapping, or ``ArrowSchemaRegistry``.

    :param object obj: candidate object exported by a schema module
    :param str source_label: human-readable label for error messages
    :param str | None schema_key: key within a schema mapping or ``ArrowSchemaRegistry``
    :return pa.Schema: resolved PyArrow schema
    :raises TypeError: if ``obj`` is not a ``pa.Schema`` or mapping of schemas
    :raises ValueError: if ``schema_key`` is missing, unexpected, or not found
    """
    if isinstance(obj, pa.Schema):
        if schema_key is not None:
            msg = f"schema_key={schema_key!r} cannot be used because {source_label} is already a single pyarrow.Schema"
            raise ValueError(msg)
        return obj

    mapping = extract_schema_mapping(obj)
    if mapping is None:
        msg = (
            f"{source_label} must be a pyarrow.Schema, ArrowSchemaRegistry, "
            f"or Mapping[str, pyarrow.Schema], got {type(obj).__name__}"
        )
        raise TypeError(msg)

    if schema_key is None:
        available = ", ".join(sorted(str(k) for k in mapping))
        msg = f"{source_label} contains multiple schemas ({available}); pass schema_key / --schema-key to select one"
        raise ValueError(msg)

    if schema_key not in mapping:
        available = ", ".join(sorted(str(k) for k in mapping))
        msg = f"Schema key {schema_key!r} not found in {source_label}; available keys: {available}"
        raise ValueError(msg)

    selected = mapping[schema_key]
    if not isinstance(selected, pa.Schema):
        msg = f"{source_label}[{schema_key!r}] must be a pyarrow.Schema, got {type(selected).__name__}"
        raise TypeError(msg)
    return selected


def _load_json_schema_as_pyarrow(json_path: Path, *, schema_key: str | None = None) -> pa.Schema:
    """Convert a JSON Schema file on disk into a ``pa.Schema``, preserving top-level ``description``.

    :param Path json_path: path to a Draft 2020-12 JSON Schema file
    :param str | None schema_key: disallowed for single-document JSON Schema files
    :return pa.Schema: converted PyArrow schema with ``b"comment"`` table metadata when ``description`` is set
    :raises ValueError: if ``schema_key`` is provided
    :raises TypeError: if the JSON root is not an object
    """
    if schema_key is not None:
        msg = f"schema_key={schema_key!r} is not supported when loading JSON Schema file {json_path}"
        raise ValueError(msg)
    raw = load_json_mapping(json_path)
    validated = LocalDefsSchema(jsonschema=raw)
    converted = JSONSchemaToPyArrow().convert(validated)
    root_desc = validated.jsonschema.get("description")
    if isinstance(root_desc, str) and root_desc.strip() and extract_metadata_definition(converted.metadata) is None:
        converted = with_schema_description(converted, root_desc)
    return converted


def _find_default_schema_mapping(module: object) -> tuple[str, object] | None:
    """Return the first present default schema mapping attribute ``(attr_name, value)`` on ``module``."""
    for candidate in SCHEMA_MAPPING_ATTRS:
        if hasattr(module, candidate):
            return candidate, getattr(module, candidate)
    return None


def load_pyarrow_schema(schema_source: str, *, schema_key: str | None = None) -> pa.Schema:
    """Load a ``pa.Schema`` from a Python module/file spec or a JSON Schema file.

    :param str schema_source: module path, Python file path (with ``:ATTR`` suffix if needed), or ``.json`` file path
    :param str | None schema_key: key within a schema mapping or ``ArrowSchemaRegistry``
    :return pa.Schema: loaded PyArrow schema
    :raises ValueError: if no matching schema attribute can be resolved
    """
    target, attr_name = split_module_attr_spec(schema_source)
    target_path = Path(target)
    if attr_name is None and target_path.suffix.lower() == ".json":
        return _load_json_schema_as_pyarrow(target_path, schema_key=schema_key)

    module = load_python_module(target)
    if attr_name is not None:
        if not hasattr(module, attr_name):
            msg = f"Module {target!r} has no attribute {attr_name!r}"
            raise ValueError(msg)
        return _select_schema_from_object(getattr(module, attr_name), f"{target}:{attr_name}", schema_key=schema_key)

    if schema_key is not None:
        found = _find_default_schema_mapping(module)
        if found is not None:
            candidate, attr_val = found
            return _select_schema_from_object(attr_val, f"{target}:{candidate}", schema_key=schema_key)
        msg = f"Module {target!r} defines neither 'OUTPUT_SCHEMAS' nor 'SCHEMAS' for schema_key={schema_key!r}"
        raise ValueError(msg)

    if hasattr(module, "SCHEMA"):
        return _select_schema_from_object(module.SCHEMA, f"{target}:SCHEMA")

    msg = f"Module {target!r} has no default 'SCHEMA' attribute; specify '{target}:<ATTR>' or pass --schema-key"
    raise ValueError(msg)


def _select_schemas_from_object(
    obj: object,
    source_label: str,
    *,
    schema_key: str | None = None,
) -> dict[str, pa.Schema]:
    """Extract a ``dict[str, pa.Schema]`` from a schema mapping or ``ArrowSchemaRegistry``.

    :param object obj: candidate object exported by a schema module
    :param str source_label: human-readable label for error messages
    :param str | None schema_key: optional single key filter within ``obj``
    :return dict[str, pa.Schema]: mapping of unqualified table names to PyArrow schemas
    :raises TypeError: if ``obj`` is not a mapping or contains a non-schema value
    :raises ValueError: if ``obj`` is a single ``pa.Schema``, empty, has invalid keys, or misses ``schema_key``
    """
    if isinstance(obj, pa.Schema):
        msg = f"{source_label} is a single pyarrow.Schema without table keys; pass --table '<namespace>.<table>' instead of --namespace"
        raise TypeError(msg)

    mapping = extract_schema_mapping(obj)
    if mapping is None:
        msg = f"{source_label} must be an ArrowSchemaRegistry or Mapping[str, pyarrow.Schema], got {type(obj).__name__}"
        raise TypeError(msg)

    if not mapping:
        msg = f"{source_label} contains no schemas"
        raise ValueError(msg)

    if schema_key is not None:
        return {schema_key: _select_schema_from_object(obj, source_label, schema_key=schema_key)}

    return validate_schema_mapping(mapping, source_label=source_label, key_label=f"Table key in {source_label}")


def load_pyarrow_schemas(schema_source: str, *, schema_key: str | None = None) -> dict[str, pa.Schema]:
    """Load one or more keyed ``pa.Schema`` definitions from a Python module or file spec.

    :param str schema_source: module path or Python file path (with ``:ATTR`` suffix if needed)
    :param str | None schema_key: optional single key filter within the loaded schema mapping
    :return dict[str, pa.Schema]: mapping of unqualified table names to PyArrow schemas
    :raises ValueError: if ``schema_source`` defines a single schema or no schema mapping
    """
    target, attr_name = split_module_attr_spec(schema_source)
    target_path = Path(target)
    if attr_name is None and target_path.suffix.lower() == ".json":
        msg = f"JSON Schema file {target} defines a single schema without table keys; pass --table '<namespace>.<table>' instead of --namespace"
        raise ValueError(msg)

    module = load_python_module(target)
    if attr_name is not None:
        if not hasattr(module, attr_name):
            msg = f"Module {target!r} has no attribute {attr_name!r}"
            raise ValueError(msg)
        return _select_schemas_from_object(getattr(module, attr_name), f"{target}:{attr_name}", schema_key=schema_key)

    found = _find_default_schema_mapping(module)
    if found is not None:
        candidate, attr_val = found
        return _select_schemas_from_object(attr_val, f"{target}:{candidate}", schema_key=schema_key)

    if hasattr(module, "SCHEMA"):
        msg = f"Module {target!r} defines single 'SCHEMA' without table keys; pass --table '<namespace>.<table>' instead of --namespace"
        raise ValueError(msg)

    msg = f"Module {target!r} defines neither 'OUTPUT_SCHEMAS' nor 'SCHEMAS'"
    raise ValueError(msg)
