"""Schema input parsing, file writing, and extra metadata keyword coercion."""

import json
from logging import Logger
from pathlib import Path
from typing import Annotated, Any

import yaml
from pydantic import BeforeValidator


def _require_mapping(document: object, source: str) -> dict[str, Any]:
    """Reject a parsed document that is not a top-level object.

    :param object document: Parsed JSON or YAML value.
    :param str source: Diagnostic source label.
    :return dict[str, Any]: Validated top-level mapping.
    :raises TypeError: If ``document`` is not a ``dict``.
    """
    if not isinstance(document, dict):
        msg = f"Parsed schema {source} must be a JSON/YAML object, got {type(document).__name__}"
        raise TypeError(msg)
    return document


def load_schema_text(text: str | bytes, *, allow_yaml: bool = False) -> dict[str, Any]:
    """Parse JSON text, falling back to YAML when ``allow_yaml`` is enabled.

    :param str | bytes text: Raw JSON or YAML string or bytes.
    :param bool allow_yaml: Whether to fall back to ``yaml.safe_load`` on invalid JSON.
    :return dict[str, Any]: Parsed top-level schema mapping.
    :raises <bare>: if the handled exception cannot be processed
    """
    try:
        document = json.loads(text)
    except json.JSONDecodeError:
        if not allow_yaml:
            raise
        document = yaml.safe_load(text)
    return _require_mapping(document, "text")


def load_schema_file(path: str | Path) -> dict[str, Any]:
    """Load a JSON or YAML schema from a file, choosing by the ``.json`` extension.

    :param str | Path path: path to the schema file
    :return dict[str, Any]: the parsed schema document
    """
    path = Path(path)
    loader = json.loads if path.name.endswith(".json") else yaml.safe_load
    return _require_mapping(loader(path.read_bytes()), f"from {path}")


def write_schema_text(text: str, out_file: Path, log: Logger) -> None:
    """Write serialized schema text to disk, warning before replacing an existing file.

    :param str text: serialized schema text to write
    :param Path out_file: destination file path
    :param Logger log: logger instance
    """
    if out_file.exists():
        log.warning("Overwriting existing schema file %s", out_file)
    out_file.write_text(text, encoding="utf-8")
    log.info("Wrote schema to %s", out_file)


def write_output_text(output: str | Path, text: str) -> Path:
    """Create parent directories and write UTF-8 text to ``output``.

    :param str | Path output: Destination file path.
    :param str text: Text payload to write.
    :return Path: Resolved ``Path`` object written on disk.
    """
    out_path = Path(output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(text, encoding="utf-8")
    return out_path


def coerce_extra_metadata_keywords(value: object) -> object:
    """Normalize supported metadata keyword collections into a frozenset.

    :param object value: candidate keyword collection or raw input value
    :return object: normalized ``frozenset`` when ``value`` is a ``set``, ``list``, or ``tuple``, else ``value`` unchanged
    """
    return frozenset(value) if isinstance(value, (set, list, tuple)) else value


ExtraMetadataKeywords = Annotated[frozenset[str], BeforeValidator(coerce_extra_metadata_keywords)]
