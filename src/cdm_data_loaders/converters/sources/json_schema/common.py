"""Shared JSON Schema extension and constraint facet extractors."""

from collections.abc import Mapping
from typing import Any

from cdm_data_loaders.converters.core.extensions import ExtensionRegistry, Extensions
from cdm_data_loaders.validation.jsonschema.keywords import ANNOTATIONS, STRUCTURE


def extract_extensions(schema: Mapping[str, Any], registry: ExtensionRegistry) -> Extensions:
    """Extract and validate ``x-*`` vendor extensions from a JSON Schema mapping.

    :param Mapping[str, Any] schema: JSON Schema node mapping.
    :param ExtensionRegistry registry: Extension registry used for validation.
    :return Extensions: Validated ``Extensions`` container.
    """
    return Extensions(
        payload={key: value for key, value in schema.items() if key.startswith("x-")},
        registry=registry,
    )


def extract_constraints(schema: Mapping[str, Any]) -> dict[str, Any]:
    """Extract non-structural, non-annotation, non-extension constraint keywords from ``schema``.

    :param Mapping[str, Any] schema: JSON Schema node mapping.
    :return dict[str, Any]: Dictionary of constraint keywords and values.
    """
    return {
        key: value
        for key, value in schema.items()
        if key not in STRUCTURE and key not in ANNOTATIONS and not key.startswith("x-")
    }
