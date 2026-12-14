"""Shared Hypothesis JSON Schema strategies and XSV serialization helpers for GTDB tests."""

from __future__ import annotations

import copy
import csv
import io
import math
from typing import TYPE_CHECKING, Any, Final

from hypothesis import strategies as st
from hypothesis_jsonschema import from_schema

from cdm_data_loaders.datasets.gtdb.hooks import ENTITY_SCHEMAS
from cdm_data_loaders.validation.jsonschema.models import ValidatedXsvSchema

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from pathlib import Path

    from hypothesis.strategies import SearchStrategy

MAX_SAFE_INT: Final[int] = 10**9
MAX_SAFE_FLOAT: Final[float] = 1e9
TAXONOMY_ID_MIN_LEN: Final[int] = 18
TAXONOMY_ID_MAX_LEN: Final[int] = 19


def load_gtdb_validated_schema(table_name: str) -> ValidatedXsvSchema:
    """Load the validated XSV JSON Schema for a GTDB table.

    :param str table_name: Target GTDB table name in ``ENTITY_SCHEMAS``.
    :return ValidatedXsvSchema: Loaded and dereferenced XSV JSON Schema.
    """
    return ValidatedXsvSchema.from_file(ENTITY_SCHEMAS[table_name])


def _normalize_pattern(pattern: str, *, min_length: int | None = None, max_length: int | None = None) -> str:
    """Normalize schema regex syntax so Python and Rust regex engines match printable ASCII."""
    normalized = pattern.replace(r"[\d]", "[0-9]").replace(r"\d", "[0-9]")
    normalized = normalized.replace(r"\S", "[!-~]").replace("$$", "$")
    normalized = normalized.replace(".*?", "[A-Za-z0-9_ -]*").replace(".+", "[A-Za-z0-9_ -]*[A-Za-z0-9_-]")
    if (
        normalized == r"^(GB_GCA|RS_GCF)_[0-9]+\.[0-9]+$"
        and min_length == TAXONOMY_ID_MIN_LEN
        and max_length == TAXONOMY_ID_MAX_LEN
    ):
        return r"^(GB_GCA|RS_GCF)_[0-9]{9}\.[0-9]{1,2}$"
    return normalized


def _ascii_string_pattern(min_length: int, max_length: int | None) -> str:
    """Build a bounded ASCII printable pattern with non-whitespace first/last characters."""
    first_char = "[A-Za-z0-9_.-]"
    end_char = "[A-Za-z0-9_.-]"
    if min_length <= 1 and (max_length is None or max_length >= 1):
        inner_max = max(0, (max_length or 30) - 2)
        return rf"^{first_char}([A-Za-z0-9_ .-]{{0,{inner_max}}}{end_char})?$"
    body_min = max(0, min_length - 2)
    body_max = max(body_min, (max_length or max(min_length + 12, 24)) - 2)
    return rf"^{first_char}[A-Za-z0-9_ .-]{{{body_min},{body_max}}}{end_char}$"


def qsv_compatible_schema(schema: Mapping[str, Any]) -> dict[str, Any]:
    """Return a deep copy of ``schema`` constrained to values preserved across XSV/Excel and ``qsv``.

    :param Mapping[str, Any] schema: Dereferenced JSON Schema dictionary.
    :return dict[str, Any]: Sanitized JSON Schema copy compatible with ``hypothesis_jsonschema`` and ``qsv``.
    """
    sanitized = copy.deepcopy(dict(schema))
    for prop in sanitized.get("properties", {}).values():
        if not isinstance(prop, dict):
            continue
        raw_types = prop.get("type", [])
        types = [raw_types] if isinstance(raw_types, str) else list(raw_types)
        if "integer" in types:
            prop["minimum"] = max(int(prop.get("minimum", -MAX_SAFE_INT)), -MAX_SAFE_INT)
            prop["maximum"] = min(int(prop.get("maximum", MAX_SAFE_INT)), MAX_SAFE_INT)
        if "number" in types:
            prop["minimum"] = max(float(prop.get("minimum", -MAX_SAFE_FLOAT)), -MAX_SAFE_FLOAT)
            prop["maximum"] = min(float(prop.get("maximum", MAX_SAFE_FLOAT)), MAX_SAFE_FLOAT)
        if "string" in types:
            if prop.get("format") == "date":
                prop.pop("pattern", None)
            elif "pattern" in prop:
                min_len = int(prop["minLength"]) if "minLength" in prop else None
                max_len = int(prop["maxLength"]) if "maxLength" in prop else None
                prop["pattern"] = _normalize_pattern(prop["pattern"], min_length=min_len, max_length=max_len)
            elif "enum" not in prop:
                min_len = int(prop.get("minLength", 1))
                max_len = int(prop["maxLength"]) if "maxLength" in prop else None
                prop["pattern"] = _ascii_string_pattern(min_len, max_len)
    return sanitized


def valid_row_strategy(
    table_name: str,
    *,
    validated_schema: ValidatedXsvSchema | None = None,
) -> SearchStrategy[dict[str, Any]]:
    """Build a Hypothesis strategy generating valid row dicts for ``table_name``.

    :param str table_name: Target GTDB table name.
    :param ValidatedXsvSchema | None validated_schema: Optional preloaded XSV JSON Schema.
    :return SearchStrategy[dict[str, Any]]: Hypothesis strategy yielding valid GTDB rows.
    """
    validated = validated_schema or load_gtdb_validated_schema(table_name)
    return from_schema(qsv_compatible_schema(validated.qsv_schema))


def _numeric_invalid_subschemas(
    prop_schema: Mapping[str, Any],
    types: list[str],
    *,
    allow_float_in_int: bool,
) -> list[tuple[str, dict[str, Any]]]:
    """Build invalid subschemas for integer and numeric JSON Schema constraints."""
    candidates: list[tuple[str, dict[str, Any]]] = []
    if "integer" in types:
        candidates.append(("non_numeric", {"type": "string", "pattern": "^[A-Za-z]{3,8}$"}))
        if allow_float_in_int:
            candidates.append(("float_in_int", {"type": "string", "pattern": r"^[1-9][0-9]?\.[1-9]$"}))
        if "minimum" in prop_schema:
            min_val = int(prop_schema["minimum"])
            candidates.append(("below_min", {"type": "integer", "minimum": -10000, "maximum": min_val - 1}))

    if "number" in types:
        candidates.append(("non_numeric", {"type": "string", "pattern": "^[A-Za-z]{3,8}$"}))
        if "minimum" in prop_schema:
            min_num = float(prop_schema["minimum"])
            candidates.append(("below_min", {"type": "number", "minimum": min_num - 100.0, "maximum": min_num - 0.1}))
        if "maximum" in prop_schema:
            max_num = float(prop_schema["maximum"])
            candidates.append(("above_max", {"type": "number", "minimum": max_num + 0.1, "maximum": max_num + 100.0}))
    return candidates


def _string_invalid_subschemas(prop_schema: Mapping[str, Any], types: list[str]) -> list[tuple[str, dict[str, Any]]]:
    """Build invalid subschemas for enum, date format, pattern, and length constraints."""
    candidates: list[tuple[str, dict[str, Any]]] = []
    if "enum" in prop_schema:
        valid_vals = [v for v in prop_schema["enum"] if v is not None]
        candidates.append(
            ("invalid_enum", {"type": "string", "pattern": "^INVALID_[A-Z]{3,6}$", "not": {"enum": valid_vals}})
        )

    if prop_schema.get("format") == "date":
        candidates.append(("invalid_date", {"type": "string", "enum": ["2024-02-30", "2024-13-01", "not-a-date"]}))
    elif "pattern" in prop_schema:
        norm_pat = _normalize_pattern(prop_schema["pattern"])
        candidates.append(
            ("pattern_mismatch", {"type": "string", "pattern": "^BAD_[a-z]{3,8}$", "not": {"pattern": norm_pat}})
        )

    if "enum" not in prop_schema and "string" in types:
        min_len = int(prop_schema.get("minLength", 0))
        if min_len > 1:
            candidates.append(
                (
                    "below_min_length",
                    {"type": "string", "minLength": 1, "maxLength": min_len - 1, "pattern": "^[A-Za-z]+$"},
                )
            )
        if "maxLength" in prop_schema:
            max_len = int(prop_schema["maxLength"])
            candidates.append(
                (
                    "above_max_length",
                    {"type": "string", "minLength": max_len + 1, "maxLength": max_len + 5, "pattern": "^[A-Za-z]+$"},
                )
            )
    return candidates


def invalid_value_subschemas(
    prop_schema: Mapping[str, Any],
    *,
    is_null_col: bool = False,
    allow_float_in_int: bool = True,
) -> list[tuple[str, dict[str, Any]]]:
    """Derive invalid JSON Schema fragments targeting constraints on one property.

    :param Mapping[str, Any] prop_schema: Column JSON Schema definition.
    :param bool is_null_col: Whether empty/``none`` sentinel maps to ``null`` for this column.
    :param bool allow_float_in_int: Include fractional decimal strings for ``integer`` columns.
    :return list[tuple[str, dict[str, Any]]]: Pairs of ``(violation_label, invalid_subschema)``.
    """
    raw_types = prop_schema.get("type", [])
    types = [raw_types] if isinstance(raw_types, str) else list(raw_types)
    candidates = [
        *_numeric_invalid_subschemas(prop_schema, types, allow_float_in_int=allow_float_in_int),
        *_string_invalid_subschemas(prop_schema, types),
    ]

    if "null" not in types:
        candidates.append(("empty_required", {"const": ""}))
        if not is_null_col and (
            any(k in prop_schema for k in ("enum", "pattern")) or any(t in types for t in ("integer", "number"))
        ):
            candidates.append(("unexpected_none_sentinel", {"const": "none"}))

    return candidates


def invalid_row_strategy(
    table_name: str,
    *,
    validated_schema: ValidatedXsvSchema | None = None,
    target_columns: Sequence[str] | None = None,
    allow_float_in_int: bool = True,
) -> SearchStrategy[tuple[str, dict[str, Any]]]:
    """Build a Hypothesis strategy yielding ``(violation_label, invalid_row)`` pairs.

    :param str table_name: Target GTDB table name.
    :param ValidatedXsvSchema | None validated_schema: Optional preloaded XSV JSON Schema.
    :param Sequence[str] | None target_columns: Optional subset of columns allowed to carry mutations.
    :param bool allow_float_in_int: Whether integer columns may receive decimal strings.
    :return SearchStrategy[tuple[str, dict[str, Any]]]: Hypothesis strategy yielding labeled invalid rows.
    """
    validated = validated_schema or load_gtdb_validated_schema(table_name)
    props = validated.qsv_schema.get("properties", {})
    null_cols = set(validated.xsv_config.null_cols or ())
    columns = list(target_columns) if target_columns is not None else list(props)

    mutations: list[tuple[str, str, SearchStrategy[Any]]] = []
    for col in columns:
        if col not in props:
            continue
        for label, subschema in invalid_value_subschemas(
            props[col],
            is_null_col=col in null_cols,
            allow_float_in_int=allow_float_in_int,
        ):
            mutations.append((col, label, from_schema(subschema)))

    base_strategy = valid_row_strategy(table_name, validated_schema=validated)

    @st.composite
    def _build(draw: st.DrawFn) -> tuple[str, dict[str, Any]]:
        row = dict(draw(base_strategy))
        col, label, bad_strat = draw(st.sampled_from(mutations))
        row[col] = draw(bad_strat)
        return (f"{col}:{label}", row)

    return _build()


def format_xsv_cell(value: object, *, use_none_sentinel: bool = False) -> str:
    """Format a Python cell value as an XSV text field compatible with ``qsv validate``.

    :param object value: Generated cell value.
    :param bool use_none_sentinel: Render ``None`` as ``"none"`` when exercising ``qsv replace``.
    :return str: String cell representation.
    """
    if value is None:
        return "none" if use_none_sentinel else ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        if math.isfinite(value):
            return f"{value:.6f}".rstrip("0").rstrip(".") if "." in f"{value:.6f}" else f"{value:.6f}"
        return str(value)
    return str(value)


def serialize_rows_to_xsv(
    rows: Sequence[Mapping[str, Any]],
    validated_schema: ValidatedXsvSchema,
    *,
    use_none_sentinel: bool = False,
    extra_raw_lines: Sequence[str] = (),
) -> str:
    """Serialize row dicts into native XSV text for ``validated_schema`` plus optional raw lines.

    :param Sequence[Mapping[str, Any]] rows: Row dictionaries to format.
    :param ValidatedXsvSchema validated_schema: Target schema supplying delimiter, quote, and header config.
    :param bool use_none_sentinel: Render ``None`` as ``"none"`` on ``x-null-cols`` columns.
    :param Sequence[str] extra_raw_lines: Optional trailing raw lines appended verbatim (e.g. ragged rows).
    :return str: Serialized XSV document ending with a newline.
    """
    xsv_cfg = validated_schema.xsv_config
    null_cols = set(xsv_cfg.null_cols or ())
    buf = io.StringIO()
    writer = csv.writer(
        buf,
        delimiter=xsv_cfg.delimiter,
        quotechar=xsv_cfg.quote,
        doublequote=True,
        lineterminator="\n",
    )
    if xsv_cfg.has_header_line:
        writer.writerow(validated_schema.headers)
    for row in rows:
        writer.writerow(
            [
                format_xsv_cell(row.get(col), use_none_sentinel=use_none_sentinel and col in null_cols)
                for col in validated_schema.headers
            ]
        )
    text = buf.getvalue()
    if extra_raw_lines:
        text += "\n".join(extra_raw_lines) + "\n"
    return text


def read_validated_csv_rows(csv_path: Path) -> list[dict[str, str]]:
    """Read comma-delimited post-``qsv`` CSV rows into dictionaries.

    :param Path csv_path: Validated CSV output path.
    :return list[dict[str, str]]: Parsed data rows.
    """
    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh, delimiter=",", quotechar='"', doublequote=True))
