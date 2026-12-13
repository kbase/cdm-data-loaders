"""JSON Schema input guards and shared reader configuration validators."""

from typing import Any, Final

from cdm_data_loaders.converters.core.errors import ConversionError

FORBIDDEN_RECURSIVE_LOGICAL_TYPES: Final[frozenset[str]] = frozenset(
    {
        "date",
        "timestamp-with-tz",
        "timestamp-without-tz",
        "time",
        "decimal",
        "binary",
    }
)


def require_object_root(schema: dict[str, Any], error: type[ConversionError], target: str) -> None:
    """Reject a schema whose declared root type isn't 'object' or absent.

    Facade converters call this guard before invoking
    ``sources.json_schema.permissive.JsonSchemaReader``, which accepts a
    list-form root type (such as ``["object", "null"]``) when used on its own.

    :param dict[str, Any] schema: the input JSON Schema document
    :param type[ConversionError] error: the direction-specific error class to raise
    :param str target: what the root maps to in the error message (e.g. 'a dlt table')
    :raises ConversionError: If the root ``type`` is declared and is not ``object``; ``error`` selects the concrete class.
    """
    if schema.get("type") not in (None, "object"):
        err_msg = f"Root schema must be of type 'object' to map to {target}, got: {schema.get('type')!r}"
        raise error(err_msg)


def reject_unresolved_references(
    schema: dict[str, Any],
    error: type[ConversionError],
    *,
    converter_name: str = "Converter",
    dereference_function: str = "dereference_schema",
) -> None:
    """Guard against un-dereferenced schemas reaching the type-dispatch logic.

    ``$ref`` (including references into external JSON Schema documents) and
    ``allOf`` resolution are performed beforehand via ``dereference_schema()``.

    :param dict[str, Any] schema: the schema fragment to check for unresolved '$ref'/'allOf'
    :param type[ConversionError] error: the direction-specific error class to raise
    :param str converter_name: converter name used in the diagnostic
    :param str dereference_function: qualified dereferencing function name
    :raises ConversionError: If the schema contains ``$ref`` or ``allOf``; ``error`` selects the concrete class.
    """
    if "$ref" in schema:
        err_msg = (
            f"Encountered an unresolved $ref {schema['$ref']!r}. {converter_name} requires a fully "
            "dereferenced schema -- this includes references to external JSON Schema documents. Use "
            f"`{dereference_function}()` to resolve all $refs before "
            "calling `convert()`."
        )
        raise error(err_msg)
    if "allOf" in schema:
        err_msg = (
            f"Encountered an unmerged 'allOf'. {converter_name} requires a fully dereferenced schema "
            f"with 'allOf' already merged. Use `{dereference_function}()` "
            "before calling `convert()`."
        )
        raise error(err_msg)
