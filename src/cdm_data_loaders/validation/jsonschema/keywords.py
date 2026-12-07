"""Canonical JSON Schema keyword classifications and subschema traversal helpers."""

from collections.abc import Iterator, Mapping
from typing import Any, Final

JSONSCHEMA_PRIMITIVE_TYPES: Final[frozenset[str]] = frozenset(
    {"object", "array", "string", "integer", "number", "boolean", "null"}
)

DECLARATION_ONLY_KEYWORDS: Final[frozenset[str]] = frozenset({"$defs"})
LOCAL_DEFS_PREFIX: Final[str] = "#/$defs/"

REF_TARGET_IDENTITY_KEYWORDS: Final[frozenset[str]] = frozenset(
    {"$anchor", "$dynamicAnchor", "$id", "$schema", "$vocabulary"}
)

REFERENCE_KEYWORDS: Final[frozenset[str]] = frozenset({"$ref", "$dynamicRef"})

REF_AND_IDENTITY_KEYWORDS: Final[frozenset[str]] = (
    DECLARATION_ONLY_KEYWORDS | REF_TARGET_IDENTITY_KEYWORDS | REFERENCE_KEYWORDS
)

ANNOTATION_ONLY_KEYWORDS: Final[frozenset[str]] = frozenset(
    {"$comment", "title", "description", "default", "examples", "readOnly", "writeOnly", "deprecated"}
)

CONTENT_KEYWORDS: Final[frozenset[str]] = frozenset({"contentEncoding", "contentMediaType", "contentSchema"})

ANNOTATIONS: Final[frozenset[str]] = REF_TARGET_IDENTITY_KEYWORDS | ANNOTATION_ONLY_KEYWORDS

DICT_OF_SCHEMAS_KEYWORDS: Final[frozenset[str]] = frozenset({"properties", "patternProperties", "dependentSchemas"})

LIST_OF_SCHEMAS_KEYWORDS: Final[frozenset[str]] = frozenset({"anyOf", "oneOf", "prefixItems"})

SINGLE_SCHEMA_KEYWORDS: Final[frozenset[str]] = frozenset(
    {
        "additionalProperties",
        "contains",
        "propertyNames",
        "contentSchema",
        "not",
        "if",
        "then",
        "else",
        "unevaluatedItems",
        "unevaluatedProperties",
    }
)

XSV_CONFIG_KEYWORD: Final[str] = "x-xsv-config"

SCHEMA_KEYS: Final[frozenset[str]] = SINGLE_SCHEMA_KEYWORDS - {"additionalProperties"}

SCHEMA_MAPS: Final[frozenset[str]] = DECLARATION_ONLY_KEYWORDS | {"dependentSchemas"}

STRUCTURAL_OR_COMPOSITIONAL_KEYWORDS: Final[frozenset[str]] = (
    DICT_OF_SCHEMAS_KEYWORDS
    | LIST_OF_SCHEMAS_KEYWORDS
    | SINGLE_SCHEMA_KEYWORDS
    | {"allOf", "dependentRequired", "items", "required", "type"}
)

STRUCTURE: Final[frozenset[str]] = (
    (STRUCTURAL_OR_COMPOSITIONAL_KEYWORDS - {"dependentRequired"}) | DECLARATION_ONLY_KEYWORDS | {"$ref"}
)


def extract_local_def_name(ref: object) -> str | None:
    """Return the flat definition name when ``ref`` is a local ``#/$defs/<name>`` pointer.

    :param ref: Candidate JSON Schema ``$ref`` string or arbitrary value.
    :type ref: object
    :return: Non-empty flat definition name without slashes, or ``None`` otherwise.
    :rtype: str | None
    """
    if not isinstance(ref, str) or not ref.startswith(LOCAL_DEFS_PREFIX):
        return None
    def_name = ref[len(LOCAL_DEFS_PREFIX) :]
    if not def_name or "/" in def_name:
        return None
    return def_name


def strip_ref_target_identity(target: Mapping[str, Any]) -> dict[str, Any]:
    """Return a shallow copy of ``target`` without resource identity or dialect keywords.

    :param target: Resolved ``$ref`` target schema mapping.
    :type target: Mapping[str, Any]
    :return: Dictionary with ``REF_TARGET_IDENTITY_KEYWORDS`` omitted.
    :rtype: dict[str, Any]
    """
    return {k: v for k, v in target.items() if k not in REF_TARGET_IDENTITY_KEYWORDS}


def iter_child_subschemas(node: Mapping[str, Any]) -> Iterator[object]:
    """Yield direct schema-valued children of ``node``, skipping literal payloads and ``$defs``.

    Skips ``$defs``, literal values (``const``, ``enum``, ``default``,
    ``examples``, ``dependentRequired``), and ``x-*`` extensions.

    :param node: JSON Schema mapping node to inspect.
    :type node: Mapping[str, Any]
    :return: Iterator yielding child schema objects or booleans.
    :rtype: Iterator[object]
    """
    for key, value in node.items():
        if key in DECLARATION_ONLY_KEYWORDS:
            continue
        if key in DICT_OF_SCHEMAS_KEYWORDS and isinstance(value, Mapping):
            yield from value.values()
        elif (key in LIST_OF_SCHEMAS_KEYWORDS or key == "allOf") and isinstance(value, list):
            yield from value
        elif (key in {"items", XSV_CONFIG_KEYWORD} or key in SINGLE_SCHEMA_KEYWORDS) and isinstance(
            value, (Mapping, bool)
        ):
            yield value
