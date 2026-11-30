"""Characterisation tests profiling JSON Schema Draft 2020-12 support in ``qsv validate``.

``qsv validate`` evaluates each CSV/TSV row as a JSON object via the Rust ``jsonschema`` crate
(Draft 2020-12), using a custom ``CsvJson`` adapter that maps header names to object keys and casts
cell text according to the ``type`` declared under top-level ``properties``.

Every test invokes ``qsv validate`` with the CLI flags, environment, and output-file conventions
used by ``cdm_data_loaders.validation.jsonschema.xsv.qsv.run_qsv_validate`` (``--delimiter``,
``--quote``, ``--escape``, ``--no-quoting``, ``--split-ragged``, ``--trim``, ``--valid``,
``--invalid``, ``--valid-output``, and ``build_qsv_env``), asserting on the resulting
``--valid-output``, ``.valid<ext>``, ``.invalid<ext>``, and ``.validation-errors.tsv`` artifacts.

These tests pin both what ``qsv validate`` supports and where its CSV-to-JSON adapter diverges from
general Draft 2020-12 semantics (such as requiring a top-level ``properties`` key, typing cells from
top-level ``properties`` or local JSON Pointer ``$ref`` definitions under ``properties`` rather than
``#anchor``, ``$dynamicRef``, property combinators, or object-level keywords, treating empty cells as
``null``, and never parsing cells as arrays or nested objects). They also pin first-pass
(``--no-format-validation``) line-filtering, trimming, and ``--quote``/``--escape``/``--no-quoting`` behavior.
"""

import asyncio
import csv
import io
import json
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

import pytest

from cdm_data_loaders.validation.jsonschema.metaschema import DRAFT_2020_12_SCHEMA_URI
from cdm_data_loaders.validation.jsonschema.xsv.models import (
    FIRST_STAGE_SUFFIX,
    NORMALISED_VALIDATED_SUFFIX,
    VALID_SUFFIX,
    VALIDATION_ERRORS,
    build_qsv_env,
)
from tests.helpers.fixtures_xsv import build_xsv_content

DELIMITER_TO_EXT: Final[dict[str, str]] = {"\t": ".tsv", ",": ".csv", ";": ".ssv"}

DRAFT_2020_12: Final[str] = DRAFT_2020_12_SCHEMA_URI
USAGE_EXIT_CODE: Final[int] = 2
FIRST_PASS_HEADERS: Final[list[str]] = ["id", "val"]
FIRST_PASS_SCHEMA: Final[dict[str, Any]] = {
    "$schema": DRAFT_2020_12,
    "type": "object",
    "required": FIRST_PASS_HEADERS,
    "properties": {
        "id": {"type": ["string", "null"]},
        "val": {"type": ["string", "null"]},
    },
}
FIRST_PASS_UNREQUIRED_SCHEMA: Final[dict[str, Any]] = {
    "$schema": DRAFT_2020_12,
    "type": "object",
    "properties": {
        "id": {"type": ["string", "null"]},
        "val": {"type": ["string", "null"]},
    },
}


@dataclass(frozen=True, slots=True)
class QsvValidateResult:
    """Captured outcome, raw output text, and parsed rows of a single ``qsv validate`` invocation."""

    returncode: int
    stdout: str
    stderr: str
    valid_output_text: str | None
    valid_text: str | None
    invalid_text: str | None
    valid_output_rows: list[list[str]] | None
    valid_rows: list[list[str]] | None
    invalid_rows: list[list[str]] | None
    error_report: str | None


@pytest.fixture(scope="module")
def qsv_bin(qsv_cmd: str) -> str:
    """Return the validated ``qsv`` binary path resolved once per test session.

    :param qsv_cmd: Session-scoped ``qsv`` executable path fixture.
    :type qsv_cmd: str
    :return: Path to the ``qsv`` executable.
    :rtype: str
    """
    return qsv_cmd


def read_optional_text(path: Path) -> str | None:
    """Read UTF-8 text from ``path`` when it exists.

    :param path: Candidate file path.
    :type path: Path
    :return: File contents when present, else ``None``.
    :rtype: str | None
    """
    return path.read_text(encoding="utf-8") if path.is_file() else None


def parse_xsv_text(text: str | None, delimiter: str) -> list[list[str]] | None:
    """Parse RFC 4180 delimited ``text`` into rows when present.

    :param text: Raw delimited text or ``None``.
    :type text: str | None
    :param delimiter: Field delimiter character.
    :type delimiter: str
    :return: Parsed rows including header when present, else ``None``.
    :rtype: list[list[str]] | None
    """
    if text is None:
        return None
    return list(csv.reader(io.StringIO(text), delimiter=delimiter))


async def exec_qsv(cmd: Sequence[str], env: dict[str, str]) -> tuple[int, str, str]:
    """Execute a ``qsv`` command without a shell and capture its exit status and streams.

    :param cmd: Argument vector starting with the ``qsv`` executable path.
    :type cmd: Sequence[str]
    :param env: Subprocess environment mapping.
    :type env: dict[str, str]
    :return: Tuple of ``(returncode, stdout, stderr)``.
    :rtype: tuple[int, str, str]
    """
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout_bytes, stderr_bytes = await proc.communicate()
    return (
        proc.returncode if proc.returncode is not None else 1,
        stdout_bytes.decode("utf-8", errors="replace"),
        stderr_bytes.decode("utf-8", errors="replace"),
    )


def run_qsv_validate_raw(
    qsv_bin: str,
    tmp_path: Path,
    schema: dict[str, Any],
    raw_content: str,
    *,
    delimiter: str = "\t",
    quote: str | None = None,
    escape: str | None = None,
    no_quoting: bool = False,
    comment_char: str | None = None,
    first_pass: bool = False,
    index_first: bool = False,
    extra_args: Sequence[str] = (),
) -> QsvValidateResult:
    """Write a schema and raw delimited text under ``tmp_path`` and run ``qsv validate``.

    Mimics ``cdm_data_loaders.validation.jsonschema.xsv.qsv.run_qsv_validate`` by passing
    ``--delimiter``, ``--quote``/``--escape``/``--no-quoting``, optional ``--no-format-validation``,
    ``--split-ragged``, ``--trim``, ``--valid``, ``--invalid``, and ``--valid-output``, using
    ``build_qsv_env``, and reading all emitted output files.

    :param qsv_bin: Path to the ``qsv`` executable.
    :type qsv_bin: str
    :param tmp_path: Temporary directory for test inputs and outputs.
    :type tmp_path: Path
    :param schema: JSON Schema Draft 2020-12 mapping.
    :type schema: dict[str, Any]
    :param raw_content: Raw delimited input text written verbatim to the input file.
    :type raw_content: str
    :param delimiter: Field delimiter character, defaults to a tab character.
    :type delimiter: str
    :param quote: Optional quote character passed via ``--quote``.
    :type quote: str | None
    :param escape: Optional escape character passed via ``--escape``.
    :type escape: str | None
    :param no_quoting: When ``True``, pass ``--no-quoting`` instead of ``--quote``/``--escape``.
    :type no_quoting: bool
    :param comment_char: Optional comment prefix passed via ``build_qsv_env``.
    :type comment_char: str | None
    :param first_pass: When ``True``, pass ``--no-format-validation`` and use ``FIRST_STAGE_SUFFIX``.
    :type first_pass: bool
    :param index_first: When ``True``, run ``qsv index`` on the input file before ``qsv validate``.
    :type index_first: bool
    :param extra_args: Additional CLI flags passed to ``qsv validate``.
    :type extra_args: Sequence[str]
    :return: Captured process status, streams, raw text, parsed output rows, and error-report text.
    :rtype: QsvValidateResult
    """
    ext = DELIMITER_TO_EXT.get(delimiter, ".tsv")
    valid_suffix = f"valid{ext}"
    invalid_suffix = f"invalid{ext}"
    data_path = tmp_path / f"input{ext}"
    pass_suffix = FIRST_STAGE_SUFFIX if first_pass else NORMALISED_VALIDATED_SUFFIX
    stem = f"input{pass_suffix}"
    schema_path = tmp_path / f"{stem}.jsonschema.json"
    valid_output_path = tmp_path / f"{stem}{VALID_SUFFIX}{ext}"
    valid_lines_path = tmp_path / f"{data_path.name}.{valid_suffix}"
    invalid_lines_path = tmp_path / f"{data_path.name}.{invalid_suffix}"
    errors_path = tmp_path / f"{data_path.name}{VALIDATION_ERRORS}"

    data_path.write_text(raw_content, encoding="utf-8")
    schema_path.write_text(json.dumps(schema), encoding="utf-8")

    # point QSV_CACHE_DIR inside tmp_path so sandboxed runs do not touch ~/.qsv-cache
    env = {**build_qsv_env(comment_char), "QSV_CACHE_DIR": str(tmp_path / ".qsv-cache")}
    if index_first:
        idx_code, _, idx_err = asyncio.run(exec_qsv([qsv_bin, "index", str(data_path)], env))
        assert idx_code == 0, f"qsv index failed: {idx_err}"
        assert (tmp_path / f"{data_path.name}.idx").is_file()

    quoting_flags: list[str] = []
    if no_quoting:
        quoting_flags.append("--no-quoting")
    elif first_pass or quote is not None or escape is not None:
        quoting_flags.extend(["--quote", quote if quote is not None else '"'])
        if escape is not None:
            quoting_flags.extend(["--escape", escape])

    pass_flags = ("--no-format-validation",) if first_pass else ()
    cmd = [
        qsv_bin,
        "validate",
        "--delimiter",
        delimiter,
        *quoting_flags,
        *pass_flags,
        *extra_args,
        "--split-ragged",
        "--trim",
        "--valid",
        valid_suffix,
        "--invalid",
        invalid_suffix,
        "--valid-output",
        str(valid_output_path),
        str(data_path),
        str(schema_path),
    ]
    returncode, stdout, stderr = asyncio.run(exec_qsv(cmd, env))
    valid_output_text = read_optional_text(valid_output_path)
    valid_text = read_optional_text(valid_lines_path)
    invalid_text = read_optional_text(invalid_lines_path)
    error_report = read_optional_text(errors_path)
    return QsvValidateResult(
        returncode=returncode,
        stdout=stdout,
        stderr=stderr,
        valid_output_text=valid_output_text,
        valid_text=valid_text,
        invalid_text=invalid_text,
        valid_output_rows=parse_xsv_text(valid_output_text, delimiter),
        valid_rows=parse_xsv_text(valid_text, delimiter),
        invalid_rows=parse_xsv_text(invalid_text, delimiter),
        error_report=error_report,
    )


def run_qsv_validate_case(
    qsv_bin: str,
    tmp_path: Path,
    schema: dict[str, Any],
    header: Sequence[str],
    rows: Sequence[Sequence[str]],
    *,
    delimiter: str = "\t",
    quote: str | None = None,
    escape: str | None = None,
    no_quoting: bool = False,
    comment_char: str | None = None,
    first_pass: bool = False,
    extra_args: Sequence[str] = (),
) -> QsvValidateResult:
    """Write a schema and structured rows under ``tmp_path`` and run ``qsv validate``.

    :param qsv_bin: Path to the ``qsv`` executable.
    :type qsv_bin: str
    :param tmp_path: Temporary directory for test inputs and outputs.
    :type tmp_path: Path
    :param schema: JSON Schema Draft 2020-12 mapping.
    :type schema: dict[str, Any]
    :param header: Column header names.
    :type header: Sequence[str]
    :param rows: Data rows matching ``header``.
    :type rows: Sequence[Sequence[str]]
    :param delimiter: Field delimiter character, defaults to a tab character.
    :type delimiter: str
    :param quote: Optional quote character passed via ``--quote``.
    :type quote: str | None
    :param escape: Optional escape character passed via ``--escape``.
    :type escape: str | None
    :param no_quoting: When ``True``, pass ``--no-quoting``.
    :type no_quoting: bool
    :param comment_char: Optional comment prefix passed via ``build_qsv_env``.
    :type comment_char: str | None
    :param first_pass: When ``True``, pass ``--no-format-validation`` and use ``FIRST_STAGE_SUFFIX``.
    :type first_pass: bool
    :param extra_args: Additional CLI flags passed to ``qsv validate``.
    :type extra_args: Sequence[str]
    :return: Captured process status, streams, raw text, parsed output rows, and error-report text.
    :rtype: QsvValidateResult
    """
    raw_content = build_xsv_content(rows, delimiter=delimiter, header=header)
    return run_qsv_validate_raw(
        qsv_bin,
        tmp_path,
        schema,
        raw_content,
        delimiter=delimiter,
        quote=quote,
        escape=escape,
        no_quoting=no_quoting,
        comment_char=comment_char,
        first_pass=first_pass,
        extra_args=extra_args,
    )


def assert_qsv_validate_outputs(
    result: QsvValidateResult,
    header: Sequence[str],
    *,
    expected_valid: Sequence[Sequence[str]] | None,
    expected_invalid: Sequence[Sequence[str]] | None,
) -> None:
    """Assert that ``qsv validate`` produced the expected valid, invalid, and error-report outputs.

    With ``--valid-output``, ``qsv validate`` exits with code ``1`` both when all rows pass
    (writing ``--valid-output`` alone and the valid count on stderr) and when any row fails
    (writing ``.valid<ext>``, ``.invalid<ext>``, and ``.validation-errors.tsv``).

    :param result: Captured ``qsv validate`` execution result.
    :type result: QsvValidateResult
    :param header: Expected header row columns.
    :type header: Sequence[str]
    :param expected_valid: Expected valid rows, or ``None`` when no rows are valid.
    :type expected_valid: Sequence[Sequence[str]] | None
    :param expected_invalid: Expected invalid rows, or ``None`` when all rows are valid.
    :type expected_invalid: Sequence[Sequence[str]] | None
    """
    assert result.returncode == 1, f"stderr={result.stderr!r}, report={result.error_report!r}"
    header_list = list(header)
    if expected_invalid is None:
        assert expected_valid is not None
        assert result.stderr.strip() == str(len(expected_valid))
        assert result.valid_output_rows == [header_list, *[list(r) for r in expected_valid]]
        assert result.valid_rows is None
        assert result.invalid_rows is None
        assert result.error_report is None
        return

    valid_list = [list(r) for r in (expected_valid or ())]
    invalid_list = [list(r) for r in expected_invalid]
    total_count = len(valid_list) + len(invalid_list)
    assert f"{len(invalid_list)} out of {total_count} records invalid." in result.stderr
    assert result.valid_output_rows is None
    assert result.valid_rows == [header_list, *valid_list]
    assert result.invalid_rows == [header_list, *invalid_list]
    assert result.error_report is not None


@pytest.mark.parametrize(
    "schema",
    [
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "patternProperties": {"^col_": {"type": "string"}},
            },
            id="patternProperties-only",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "additionalProperties": {"type": "string"},
            },
            id="additionalProperties-only",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "allOf": [{"properties": {"col_a": {"type": "string"}}}],
            },
            id="allOf-only",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "$defs": {"Row": {"type": "object", "properties": {"col_a": {"type": "string"}}}},
                "$ref": "#/$defs/Row",
            },
            id="root-ref-only",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "required": ["col_a"],
            },
            id="required-only",
        ),
    ],
)
def test_qsv_validate_fail_schema_missing_top_level_properties(
    qsv_bin: str,
    tmp_path: Path,
    schema: dict[str, Any],
) -> None:
    """Verify qsv rejects Draft 2020-12 schemas that omit a top-level properties object."""
    result = run_qsv_validate_case(qsv_bin, tmp_path, schema, ["col_a"], [["hello"]])

    assert result.returncode != 0
    assert "JSON Schema missing 'properties' object" in result.stderr
    assert result.valid_output_rows is None
    assert result.valid_rows is None
    assert result.invalid_rows is None
    assert result.error_report is None


@pytest.mark.parametrize(
    ("schema", "header", "valid_rows", "invalid_rows"),
    [
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"name": {"type": "string", "minLength": 2}},
            },
            ["name"],
            [["alice"]],
            [["a"]],
            id="properties-string",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {},
                "patternProperties": {"^tag_": {"type": "string", "pattern": "^[a-z]+$"}},
            },
            ["tag_a", "other"],
            [["alpha", "123"]],
            [["INVALID", "123"]],
            id="patternProperties-string",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"id": {"type": "string"}},
                "additionalProperties": False,
            },
            ["id"],
            [["row1"]],
            None,
            id="additionalProperties-false-valid",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"id": {"type": "string"}},
                "additionalProperties": False,
            },
            ["id", "extra"],
            None,
            [["row1", "boom"]],
            id="additionalProperties-false-rejects-extra-column",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"id": {"type": "string"}},
                "additionalProperties": {"type": "string", "pattern": "^[0-9]+$"},
            },
            ["id", "extra"],
            [["row1", "42"]],
            [["row1", "abc"]],
            id="additionalProperties-schema-string",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"id": {"type": "string"}},
                "allOf": [{"properties": {"note": {"type": "string"}}}],
                "unevaluatedProperties": False,
            },
            ["id", "note"],
            [["row1", "ok"]],
            None,
            id="unevaluatedProperties-false-allows-allOf-column",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"id": {"type": "string"}},
                "allOf": [{"properties": {"note": {"type": "string"}}}],
                "unevaluatedProperties": False,
            },
            ["id", "note", "stray"],
            None,
            [["row1", "ok", "nope"]],
            id="unevaluatedProperties-false-rejects-unevaluated-column",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"id": {"type": "string"}},
                "unevaluatedProperties": {"type": "string", "minLength": 3},
            },
            ["id", "extra"],
            [["row1", "abc"]],
            [["row1", "a"]],
            id="unevaluatedProperties-schema-string",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {},
                "propertyNames": {"pattern": "^[a-z_]+$"},
            },
            ["good_col", "also_good"],
            [["a", "b"]],
            None,
            id="propertyNames-pattern-valid",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {},
                "propertyNames": {"pattern": "^[a-z_]+$"},
            },
            ["good_col", "BadCol"],
            None,
            [["a", "b"]],
            id="propertyNames-pattern-invalid",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"a": {"type": "string"}, "b": {"type": "string"}},
                "required": ["a", "b"],
            },
            ["a"],
            None,
            [["only_a"]],
            id="required-missing-column",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {},
                "minProperties": 2,
                "maxProperties": 2,
            },
            ["a", "b"],
            [["1", "2"]],
            None,
            id="min-max-properties-exact-match",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {},
                "minProperties": 2,
            },
            ["a"],
            None,
            [["1"]],
            id="minProperties-too-few-columns",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {},
                "maxProperties": 2,
            },
            ["a", "b", "c"],
            None,
            [["1", "2", "3"]],
            id="maxProperties-too-many-columns",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"a": {"type": "string"}, "b": {"type": "string"}},
                "dependentRequired": {"a": ["b"]},
            },
            ["a", "b"],
            [["x", "y"]],
            None,
            id="dependentRequired-satisfied",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"a": {"type": "string"}, "b": {"type": "string"}},
                "dependentRequired": {"a": ["b"]},
            },
            ["a"],
            None,
            [["x"]],
            id="dependentRequired-missing-dependent-column",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"a": {"type": "string"}, "b": {"type": "string"}},
                "dependentSchemas": {"a": {"properties": {"b": {"type": "string", "minLength": 3}}}},
            },
            ["a", "b"],
            [["x", "long"]],
            [["x", "no"]],
            id="dependentSchemas-triggered",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"kind": {"type": "string"}, "val": {"type": "string"}},
                "if": {"properties": {"kind": {"const": "digits"}}},
                "then": {"properties": {"val": {"pattern": "^[0-9]+$"}}},
                "else": {"properties": {"val": {"pattern": "^[a-z]+$"}}},
            },
            ["kind", "val"],
            [["digits", "123"], ["letters", "abc"]],
            [["digits", "abc"], ["letters", "123"]],
            id="if-then-else",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"code": {"type": "string"}},
                "allOf": [
                    {"properties": {"code": {"minLength": 3}}},
                    {"properties": {"code": {"pattern": "^[A-Z]+$"}}},
                ],
            },
            ["code"],
            [["ABC"]],
            [["AB"], ["abc"]],
            id="allOf-object-level",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"val": {"type": "string"}},
                "anyOf": [
                    {"properties": {"val": {"pattern": "^[0-9]+$"}}},
                    {"properties": {"val": {"pattern": "^[a-z]+$"}}},
                ],
            },
            ["val"],
            [["123"], ["abc"]],
            [["abc123"]],
            id="anyOf-object-level",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"val": {"type": "string"}},
                "oneOf": [
                    {"properties": {"val": {"pattern": "^a"}}},
                    {"properties": {"val": {"pattern": "z$"}}},
                ],
            },
            ["val"],
            [["abc"], ["xyz"]],
            [["az"], ["bbb"]],
            id="oneOf-object-level",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"status": {"type": "string"}},
                "not": {"properties": {"status": {"const": "banned"}}},
            },
            ["status"],
            [["active"]],
            [["banned"]],
            id="not-object-level",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"a": {"type": "string"}, "b": {"type": "string"}},
                "const": {"a": "x", "b": "y"},
            },
            ["a", "b"],
            [["x", "y"]],
            [["x", "z"]],
            id="const-object-level",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"a": {"type": "string"}, "b": {"type": ["string", "null"]}},
                "required": ["a", "b"],
            },
            ["a", "b"],
            [["present", ""]],
            None,
            id="required-satisfied-by-empty-nullable-cell",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"num_a": {"type": "integer"}},
                "patternProperties": {"^num_": {"minimum": 10}},
            },
            ["num_a"],
            [["10"], ["42"]],
            [["5"]],
            id="patternProperties-numeric-constraint-when-typed-in-properties",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"a": {"type": "string"}, "n": {"type": "integer"}},
                "const": {"a": "x", "n": 1},
            },
            ["a", "n"],
            [["x", "1"]],
            [["x", "2"]],
            id="const-object-level-with-typed-integer",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"a": {"type": "string"}, "b": {"type": "string"}},
                "enum": [{"a": "x", "b": "1"}, {"a": "y", "b": "2"}],
            },
            ["a", "b"],
            [["x", "1"], ["y", "2"]],
            [["x", "2"]],
            id="enum-object-level",
        ),
    ],
)
def test_qsv_validate_object_attribute_keywords(
    qsv_bin: str,
    tmp_path: Path,
    schema: dict[str, Any],
    header: list[str],
    valid_rows: list[list[str]] | None,
    invalid_rows: list[list[str]] | None,
) -> None:
    """Verify qsv enforces Draft 2020-12 object-level keywords and splits valid and invalid rows."""
    rows = [*(valid_rows or ()), *(invalid_rows or ())]
    res = run_qsv_validate_case(qsv_bin, tmp_path, schema, header, rows)
    assert_qsv_validate_outputs(res, header, expected_valid=valid_rows, expected_invalid=invalid_rows)


@pytest.mark.parametrize(
    ("schema", "header", "rows", "expected_error"),
    [
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {},
                "patternProperties": {"^num_": {"type": "integer"}},
            },
            ["num_a"],
            [["42"]],
            'is not of type "integer"',
            id="patternProperties-integer",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"id": {"type": "string"}},
                "additionalProperties": {"type": "integer"},
            },
            ["id", "count"],
            [["row1", "42"]],
            'is not of type "integer"',
            id="additionalProperties-integer",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"id": {"type": "string"}},
                "unevaluatedProperties": {"type": "integer"},
            },
            ["id", "count"],
            [["row1", "42"]],
            "Unevaluated properties are not allowed ('count' was unexpected)",
            id="unevaluatedProperties-integer",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"count": {"allOf": [{"type": "integer"}, {"minimum": 0}]}},
            },
            ["count"],
            [["42"]],
            'is not of type "integer"',
            id="property-allOf-integer",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"count": {"anyOf": [{"type": "integer"}, {"type": "null"}]}},
            },
            ["count"],
            [["42"]],
            "is not valid under any of the schemas listed in the 'anyOf' keyword",
            id="property-anyOf-integer",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {},
                "allOf": [{"properties": {"count": {"type": "integer"}}}],
            },
            ["count"],
            [["42"]],
            'is not of type "integer"',
            id="object-allOf-integer",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "properties": {"a": {"type": "string"}},
                "dependentSchemas": {"a": {"properties": {"count": {"type": "integer"}}}},
            },
            ["a", "count"],
            [["ok", "42"]],
            'is not of type "integer"',
            id="dependentSchemas-integer",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "$defs": {"PosInt": {"$anchor": "pos_int", "type": "integer", "minimum": 1}},
                "type": "object",
                "properties": {"count": {"$ref": "#pos_int"}},
            },
            ["count"],
            [["5"]],
            'is not of type "integer"',
            id="property-local-anchor-ref-integer",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "$defs": {"PosInt": {"$dynamicAnchor": "pos_int", "type": "integer", "minimum": 1}},
                "type": "object",
                "properties": {"count": {"$dynamicRef": "#pos_int"}},
            },
            ["count"],
            [["5"]],
            'is not of type "integer"',
            id="property-dynamicRef-integer",
        ),
    ],
)
def test_qsv_validate_fail_non_string_types_outside_top_level_properties(
    qsv_bin: str,
    tmp_path: Path,
    schema: dict[str, Any],
    header: list[str],
    rows: list[list[str]],
    expected_error: str,
) -> None:
    """Verify qsv reads columns as strings when non-string types sit outside direct properties or JSON Pointer $ref."""
    result = run_qsv_validate_case(qsv_bin, tmp_path, schema, header, rows)

    assert_qsv_validate_outputs(result, header, expected_valid=None, expected_invalid=rows)
    assert result.error_report is not None
    assert expected_error in result.error_report


@pytest.mark.parametrize(
    ("schema", "header", "valid_rows", "invalid_rows"),
    [
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "$defs": {"NonEmpty": {"type": "string", "minLength": 2}},
                "type": "object",
                "properties": {"name": {"$ref": "#/$defs/NonEmpty"}},
            },
            ["name"],
            [["alice"]],
            [["a"]],
            id="local-defs-ref-string",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "$defs": {"PosInt": {"type": "integer", "minimum": 1}},
                "type": "object",
                "properties": {"count": {"$ref": "#/$defs/PosInt"}},
            },
            ["count"],
            [["5"]],
            [["0"], ["abc"]],
            id="local-defs-ref-integer",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "$defs": {"Label": {"$anchor": "label_anchor", "type": "string", "pattern": "^[a-z]+$"}},
                "type": "object",
                "properties": {"label": {"$ref": "#label_anchor"}},
            },
            ["label"],
            [["hello"]],
            [["123"]],
            id="local-anchor-ref-string",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "$defs": {"DynStr": {"$dynamicAnchor": "dyn", "type": "string", "minLength": 3}},
                "type": "object",
                "properties": {"val": {"$dynamicRef": "#dyn"}},
            },
            ["val"],
            [["abc"]],
            [["ab"]],
            id="dynamicRef-string",
        ),
    ],
)
def test_qsv_validate_reference_keywords(
    qsv_bin: str,
    tmp_path: Path,
    schema: dict[str, Any],
    header: list[str],
    valid_rows: list[list[str]],
    invalid_rows: list[list[str]],
) -> None:
    """Verify how qsv handles Draft 2020-12 $defs/$ref, $anchor, and $dynamicRef keywords."""
    result = run_qsv_validate_case(qsv_bin, tmp_path, schema, header, [*valid_rows, *invalid_rows])
    assert_qsv_validate_outputs(result, header, expected_valid=valid_rows, expected_invalid=invalid_rows)


@pytest.mark.parametrize(
    ("prop_schema", "valid_cells", "invalid_cells"),
    [
        pytest.param({"type": "string"}, ["hello"], [""], id="string-rejects-empty-as-null"),
        pytest.param({"type": ["string", "null"]}, ["hello", ""], None, id="nullable-string-accepts-empty"),
        pytest.param(
            {"type": "integer", "minimum": 0, "maximum": 10},
            ["0", "5", "10"],
            ["-1", "11", "3.5", "abc"],
            id="integer-bounds",
        ),
        pytest.param(
            {"type": "number", "exclusiveMinimum": 0, "exclusiveMaximum": 10, "multipleOf": 0.5},
            ["0.5", "5", "9.5"],
            ["0", "10", "1.3", "abc"],
            id="number-exclusive-and-multipleOf",
        ),
        pytest.param(
            {"type": "boolean"}, ["true", "false", "1", "0"], ["TRUE", "False", "yes", "2"], id="boolean-spellings"
        ),
        pytest.param(
            {"type": "string", "minLength": 2, "maxLength": 4, "pattern": "^[a-z]+$"},
            ["ab", "abcd"],
            ["a", "abcde", "AB"],
            id="string-length-and-pattern",
        ),
        pytest.param(
            {"type": "string", "enum": ["red", "green", "blue"]}, ["red", "blue"], ["yellow"], id="enum-string"
        ),
        pytest.param({"type": "integer", "const": 7}, ["7"], ["8", "seven"], id="const-integer"),
    ],
)
def test_qsv_validate_scalar_types_and_constraints(
    qsv_bin: str,
    tmp_path: Path,
    prop_schema: dict[str, Any],
    valid_cells: list[str],
    invalid_cells: list[str] | None,
) -> None:
    """Verify qsv scalar type casting, empty-cell null semantics, and value constraints."""
    # include an anchor column so rows with an empty target cell are not skipped as blank lines
    schema = {
        "$schema": DRAFT_2020_12,
        "type": "object",
        "properties": {"id": {"type": "string"}, "col": prop_schema},
    }
    header = ["id", "col"]
    valid_rows = [[f"v{i}", cell] for i, cell in enumerate(valid_cells)]
    invalid_rows = [[f"x{i}", cell] for i, cell in enumerate(invalid_cells)] if invalid_cells is not None else None

    result = run_qsv_validate_case(qsv_bin, tmp_path, schema, header, [*valid_rows, *(invalid_rows or ())])
    assert_qsv_validate_outputs(result, header, expected_valid=valid_rows, expected_invalid=invalid_rows)


@pytest.mark.parametrize(
    ("prop_schema", "cell"),
    [
        pytest.param({"type": "array", "items": {"type": "integer"}}, "[1, 2, 3]", id="array-cell"),
        pytest.param({"type": "object", "properties": {"k": {"type": "string"}}}, '{"k": "v"}', id="object-cell"),
    ],
)
def test_qsv_validate_fail_nested_array_and_object_cells(
    qsv_bin: str,
    tmp_path: Path,
    prop_schema: dict[str, Any],
    cell: str,
) -> None:
    """Verify qsv never parses CSV/TSV cells as JSON arrays or nested objects."""
    schema = {"$schema": DRAFT_2020_12, "type": "object", "properties": {"col": prop_schema}}
    result = run_qsv_validate_case(qsv_bin, tmp_path, schema, ["col"], [[cell]])

    assert_qsv_validate_outputs(result, ["col"], expected_valid=None, expected_invalid=[[cell]])
    assert result.error_report is not None
    assert "is not of type" in result.error_report


@pytest.mark.parametrize(
    ("fmt", "valid_val", "invalid_val"),
    [
        pytest.param("date", "2024-02-29", "2024-02-30", id="format-date"),
        pytest.param("date-time", "2024-02-29T12:34:56Z", "not-a-datetime", id="format-date-time"),
        pytest.param("time", "12:34:56Z", "25:00:00Z", id="format-time"),
        pytest.param("duration", "P3Y6M4DT12H30M5S", "3 days", id="format-duration"),
        pytest.param("email", "user@example.com", "not-an-email", id="format-email"),
        pytest.param("uuid", "550e8400-e29b-41d4-a716-446655440000", "not-a-uuid", id="format-uuid"),
        pytest.param("uri", "https://example.org/path?x=1", "not a uri", id="format-uri"),
        pytest.param("ipv4", "192.0.2.1", "999.0.0.1", id="format-ipv4"),
        pytest.param("ipv6", "2001:db8::1", "not-ipv6", id="format-ipv6"),
        pytest.param("hostname", "example.org", "bad host!", id="format-hostname"),
        pytest.param("json-pointer", "/foo/bar/0", "no-leading-slash", id="format-json-pointer"),
        pytest.param("regex", "^[a-z]+$", "[unclosed", id="format-regex"),
    ],
)
def test_qsv_validate_draft_2020_12_formats(
    qsv_bin: str,
    tmp_path: Path,
    fmt: str,
    valid_val: str,
    invalid_val: str,
) -> None:
    """Verify qsv enforces standard Draft 2020-12 format assertions and splits valid and invalid rows."""
    schema = {"$schema": DRAFT_2020_12, "type": "object", "properties": {"col": {"type": "string", "format": fmt}}}
    result = run_qsv_validate_case(qsv_bin, tmp_path, schema, ["col"], [[valid_val], [invalid_val]])
    assert_qsv_validate_outputs(result, ["col"], expected_valid=[[valid_val]], expected_invalid=[[invalid_val]])


@pytest.mark.parametrize(
    ("fmt", "valid_val", "invalid_val"),
    [
        pytest.param("date", "2024-02-29", "2024-02-30", id="format-date"),
        pytest.param("email", "user@example.com", "not-an-email", id="format-email"),
        pytest.param("uuid", "550e8400-e29b-41d4-a716-446655440000", "not-a-uuid", id="format-uuid"),
    ],
)
def test_qsv_validate_no_format_validation_flag(
    qsv_bin: str,
    tmp_path: Path,
    fmt: str,
    valid_val: str,
    invalid_val: str,
) -> None:
    """Verify --no-format-validation bypasses format assertions as in first-pass validation."""
    schema = {"$schema": DRAFT_2020_12, "type": "object", "properties": {"col": {"type": "string", "format": fmt}}}
    rows = [[valid_val], [invalid_val]]
    result = run_qsv_validate_case(
        qsv_bin,
        tmp_path,
        schema,
        ["col"],
        rows,
        first_pass=True,
    )
    assert_qsv_validate_outputs(result, ["col"], expected_valid=rows, expected_invalid=None)


@pytest.mark.parametrize(
    ("rows", "expected_valid", "expected_invalid"),
    [
        pytest.param(
            [["r1", "10"], ["r2"], ["r3", "20", "extra"]],
            [["r1", "10"]],
            [["r2"], ["r3", "20", "extra"]],
            id="split-ragged",
        ),
        pytest.param(
            [["  r1  ", "  10  "], ["  r2  ", "  -5  "]],
            [["  r1  ", "  10  "]],
            [["  r2  ", "  -5  "]],
            id="trim-whitespace",
        ),
    ],
)
def test_qsv_validate_split_ragged_and_trim_flags(
    qsv_bin: str,
    tmp_path: Path,
    rows: list[list[str]],
    expected_valid: list[list[str]],
    expected_invalid: list[list[str]],
) -> None:
    """Verify --split-ragged quarantines ragged rows and --trim validates trimmed cells while keeping raw output."""
    schema = {
        "$schema": DRAFT_2020_12,
        "type": "object",
        "required": ["id", "score"],
        "properties": {"id": {"type": "string", "minLength": 2}, "score": {"type": "integer", "minimum": 0}},
        "additionalProperties": False,
    }
    result = run_qsv_validate_case(qsv_bin, tmp_path, schema, ["id", "score"], rows)
    assert_qsv_validate_outputs(
        result, ["id", "score"], expected_valid=expected_valid, expected_invalid=expected_invalid
    )


@pytest.mark.parametrize("delimiter", [",", "\t", ";"], ids=["csv", "tsv", "ssv"])
@pytest.mark.parametrize(
    ("valid_rows", "invalid_rows"),
    [
        pytest.param([["r1", "10"]], None, id="all-valid"),
        pytest.param([["r1", "10"]], [["r2", "-5"]], id="mixed-valid-and-invalid"),
    ],
)
def test_qsv_validate_delimiters(
    qsv_bin: str,
    tmp_path: Path,
    delimiter: str,
    valid_rows: list[list[str]],
    invalid_rows: list[list[str]] | None,
) -> None:
    """Verify qsv validates CSV, TSV, and SSV inputs and emits matching valid and invalid outputs."""
    schema = {
        "$schema": DRAFT_2020_12,
        "type": "object",
        "required": ["id", "score"],
        "properties": {"id": {"type": "string"}, "score": {"type": "integer", "minimum": 0}},
        "additionalProperties": False,
    }
    result = run_qsv_validate_case(
        qsv_bin,
        tmp_path,
        schema,
        ["id", "score"],
        [*valid_rows, *(invalid_rows or ())],
        delimiter=delimiter,
    )
    assert_qsv_validate_outputs(result, ["id", "score"], expected_valid=valid_rows, expected_invalid=invalid_rows)


@pytest.mark.parametrize(
    (
        "raw_content",
        "comment_char",
        "expected_header",
        "expected_valid",
        "expected_invalid",
        "expected_error_substring",
    ),
    [
        pytest.param(
            "\nid\tval\n\nr1\ta\n\nr2\tb\n\n",
            None,
            ["id", "val"],
            [["r1", "a"], ["r2", "b"]],
            None,
            None,
            id="blank-lines-dropped-all-valid",
        ),
        pytest.param(
            "\nid\tval\n\nr1\ta\n\nr_bad\n\nr2\tb\n\n",
            None,
            ["id", "val"],
            [["r1", "a"], ["r2", "b"]],
            [["r_bad"]],
            "found 1 fields, but expected 2",
            id="blank-lines-dropped-mixed-valid-and-ragged",
        ),
        pytest.param(
            "id\tval\n   \nr1\ta\n",
            None,
            ["id", "val"],
            [["r1", "a"]],
            [["   "]],
            "found 1 fields, but expected 2",
            id="whitespace-only-line-routed-to-invalid-as-ragged",
        ),
        pytest.param(
            "id\tval\n\t\nr1\ta\n",
            None,
            ["id", "val"],
            [["", ""], ["r1", "a"]],
            None,
            None,
            id="delimiter-empty-cells-preserved-as-valid-null-row",
        ),
        pytest.param(
            "# pre\nid\tval\n# post\nr1\ta\n# mid\nr2\tb\n# end\n",
            "#",
            ["id", "val"],
            [["r1", "a"], ["r2", "b"]],
            None,
            None,
            id="comments-dropped-with-qsv-comment-char-all-valid",
        ),
        pytest.param(
            "# pre\nid\tval\n# post\nr1\ta\n# mid\nr_ragged\nr2\tb\n# end\n",
            "#",
            ["id", "val"],
            [["r1", "a"], ["r2", "b"]],
            [["r_ragged"]],
            "found 1 fields, but expected 2",
            id="comments-dropped-with-qsv-comment-char-mixed",
        ),
        pytest.param(
            "# pre\nid\tval\nr1\ta\n",
            None,
            ["# pre"],
            None,
            [["id", "val"], ["r1", "a"]],
            "found 2 fields, but expected 1",
            id="comments-parsed-as-header-and-rows-without-qsv-comment-char",
        ),
        pytest.param(
            "# pre\nid\tval\n\n# post\n",
            "#",
            ["id", "val"],
            [],
            None,
            None,
            id="header-with-blanks-and-comments-preserved-in-valid-output",
        ),
        pytest.param(
            "id\tval\nr_bad1\nr_bad2\n",
            None,
            ["id", "val"],
            None,
            [["r_bad1"], ["r_bad2"]],
            "found 1 fields, but expected 2",
            id="header-preserved-in-both-split-files-when-all-rows-invalid",
        ),
        pytest.param(
            "id\tval\nr1\ta\nid\tval\n",
            None,
            ["id", "val"],
            [["r1", "a"], ["id", "val"]],
            None,
            None,
            id="embedded-duplicate-header-row-preserved-as-data-row",
        ),
    ],
)
def test_qsv_validate_first_pass_blank_comment_and_header_lines(
    qsv_bin: str,
    tmp_path: Path,
    raw_content: str,
    comment_char: str | None,
    expected_header: list[str],
    expected_valid: list[list[str]] | None,
    expected_invalid: list[list[str]] | None,
    expected_error_substring: str | None,
) -> None:
    """Verify first-pass handling of blank, comment, and header lines across emitted output files."""
    result = run_qsv_validate_raw(
        qsv_bin,
        tmp_path,
        FIRST_PASS_SCHEMA,
        raw_content,
        comment_char=comment_char,
        first_pass=True,
    )
    assert_qsv_validate_outputs(
        result,
        expected_header,
        expected_valid=expected_valid,
        expected_invalid=expected_invalid,
    )
    emitted_texts = [t for t in (result.valid_output_text, result.valid_text, result.invalid_text) if t is not None]
    for text in emitted_texts:
        assert "\n\n" not in text
        if comment_char is not None:
            assert not any(line.startswith(comment_char) for line in text.splitlines())
    if expected_error_substring is not None:
        assert result.error_report is not None
        assert expected_error_substring in result.error_report


@pytest.mark.parametrize(
    ("schema", "raw_content", "expected_header", "expected_valid", "expected_invalid", "expected_error_substring"),
    [
        pytest.param(
            FIRST_PASS_SCHEMA,
            " id \t val \nr1\ta\n",
            [" id ", " val "],
            None,
            [["r1", "a"]],
            '"id" is a required property',
            id="padded-headers-not-trimmed-fail-required",
        ),
        pytest.param(
            FIRST_PASS_UNREQUIRED_SCHEMA,
            " id \t val \nr1\ta\n",
            [" id ", " val "],
            [["r1", "a"]],
            None,
            None,
            id="padded-headers-not-trimmed-preserved-in-valid-output-when-unrequired",
        ),
        pytest.param(
            FIRST_PASS_UNREQUIRED_SCHEMA,
            " id \t val \nr1\ta\nr_ragged\n",
            [" id ", " val "],
            [["r1", "a"]],
            [["r_ragged"]],
            "found 1 fields, but expected 2",
            id="padded-headers-not-trimmed-preserved-in-split-outputs-when-unrequired",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "required": ["id", "val"],
                "properties": {
                    "id": {"type": "string", "minLength": 2},
                    "val": {"type": "string", "pattern": "^[a-z]+$"},
                },
            },
            "id\tval\n  r1  \t  abc  \n",
            ["id", "val"],
            [["  r1  ", "  abc  "]],
            None,
            None,
            id="padded-fields-trimmed-for-validation-untrimmed-in-valid-output",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "required": ["id", "val"],
                "properties": {
                    "id": {"type": "string", "minLength": 2},
                    "val": {"type": "string", "pattern": "^[a-z]+$"},
                },
            },
            "id\tval\n  r1  \t  abc  \n  x  \t  123  \n",
            ["id", "val"],
            [["  r1  ", "  abc  "]],
            [["  x  ", "  123  "]],
            '"x" is shorter than 2 characters',
            id="padded-fields-trimmed-for-validation-untrimmed-in-split-outputs",
        ),
        pytest.param(
            FIRST_PASS_SCHEMA,
            "id\tval\nr1\t   \n",
            ["id", "val"],
            [["r1", "   "]],
            None,
            None,
            id="whitespace-cell-trimmed-to-null-accepted-when-nullable",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "required": ["id", "val"],
                "properties": {"id": {"type": "string"}, "val": {"type": "string"}},
            },
            "id\tval\nr1\t   \n",
            ["id", "val"],
            None,
            [["r1", "   "]],
            'null is not of type "string"',
            id="whitespace-cell-trimmed-to-null-rejected-when-non-nullable",
        ),
    ],
)
def test_qsv_validate_first_pass_header_and_field_trimming(
    qsv_bin: str,
    tmp_path: Path,
    schema: dict[str, Any],
    raw_content: str,
    expected_header: list[str],
    expected_valid: list[list[str]] | None,
    expected_invalid: list[list[str]] | None,
    expected_error_substring: str | None,
) -> None:
    """Verify first-pass trimming of headers and cell values during validation and in emitted files."""
    result = run_qsv_validate_raw(qsv_bin, tmp_path, schema, raw_content, first_pass=True)
    assert_qsv_validate_outputs(
        result,
        expected_header,
        expected_valid=expected_valid,
        expected_invalid=expected_invalid,
    )
    if expected_error_substring is not None:
        assert result.error_report is not None
        assert expected_error_substring in result.error_report


@pytest.mark.parametrize(
    ("raw_content", "expected_valid", "expected_invalid", "expected_error_substring"),
    [
        pytest.param(
            'id\tval\nr1\t"a\tb"\nr2\t"say ""hi"""\nr3\t"line1\nline2"\n',
            [["r1", "a\tb"], ["r2", 'say "hi"'], ["r3", "line1\nline2"]],
            None,
            None,
            id="rfc4180-double-quotes-and-doubled-quote-escapes-all-valid",
        ),
        pytest.param(
            'id\tval\nr1\t"a\tb"\nr2\t"say ""hi"""\nr_ragged\n',
            [["r1", "a\tb"], ["r2", 'say "hi"']],
            [["r_ragged"]],
            "found 1 fields, but expected 2",
            id="rfc4180-double-quotes-and-doubled-quote-escapes-mixed",
        ),
        pytest.param(
            "id\tval\nr1\t'a\tb'\nr2\tok\n",
            [["r2", "ok"]],
            [["r1", "'a", "b'"]],
            "found 3 fields, but expected 2",
            id="custom-single-quotes-not-respected-embedded-tab-splits-row",
        ),
        pytest.param(
            'id\tval\nr1\t"a\\"\tb"\nr2\tok\n',
            [["r2", "ok"]],
            [["r1", "a\\", 'b"']],
            "found 3 fields, but expected 2",
            id="backslash-escape-not-respected-closes-quote-before-tab",
        ),
        pytest.param(
            'id\tval\nr1\t"say \\"hi\\""\n',
            [["r1", 'say \\hi\\""']],
            None,
            None,
            id="backslash-escape-not-unescaped-without-delimiter",
        ),
    ],
)
def test_qsv_validate_first_pass_quote_and_escape_handling(
    qsv_bin: str,
    tmp_path: Path,
    raw_content: str,
    expected_valid: list[list[str]] | None,
    expected_invalid: list[list[str]] | None,
    expected_error_substring: str | None,
) -> None:
    """Verify first-pass handling under default RFC 4180 double-quote and doubled-quote settings."""
    result = run_qsv_validate_raw(qsv_bin, tmp_path, FIRST_PASS_SCHEMA, raw_content, first_pass=True)
    assert_qsv_validate_outputs(
        result,
        FIRST_PASS_HEADERS,
        expected_valid=expected_valid,
        expected_invalid=expected_invalid,
    )
    if expected_error_substring is not None:
        assert result.error_report is not None
        assert expected_error_substring in result.error_report


@pytest.mark.parametrize(
    (
        "schema",
        "raw_content",
        "quote",
        "expected_header",
        "expected_valid",
        "expected_invalid",
        "expected_valid_output_text",
        "expected_valid_text",
        "expected_invalid_text",
        "expected_error_substring",
    ),
    [
        pytest.param(
            FIRST_PASS_SCHEMA,
            "id\tval\nr1\t'a\tb'\nr2\t'say ''hi'''\nr3\t'line1\nline2'\nr4\tplain\n",
            "'",
            FIRST_PASS_HEADERS,
            [["r1", "a\tb"], ["r2", "say 'hi'"], ["r3", "line1\nline2"], ["r4", "plain"]],
            None,
            'id\tval\nr1\t"a\tb"\nr2\tsay \'hi\'\nr3\t"line1\nline2"\nr4\tplain\n',
            None,
            None,
            None,
            id="single-quote-all-valid-rewrites-to-standard-double-quotes",
        ),
        pytest.param(
            FIRST_PASS_SCHEMA,
            "id\tval\nr1\t@a\tb@\nr2\t@say @@hi@@@\nr3\tplain\n",
            "@",
            FIRST_PASS_HEADERS,
            [["r1", "a\tb"], ["r2", "say @hi@"], ["r3", "plain"]],
            None,
            'id\tval\nr1\t"a\tb"\nr2\tsay @hi@\nr3\tplain\n',
            None,
            None,
            None,
            id="at-quote-all-valid-rewrites-to-standard-double-quotes",
        ),
        pytest.param(
            FIRST_PASS_SCHEMA,
            "id\tval\nr1\t'a\tb'\nr_bad\n",
            "'",
            FIRST_PASS_HEADERS,
            [["r1", "a\tb"]],
            [["r_bad"]],
            None,
            'id\tval\nr1\t"a\tb"\n',
            "id\tval\nr_bad\n",
            "found 1 fields, but expected 2",
            id="single-quote-mixed-valid-and-ragged",
        ),
        pytest.param(
            FIRST_PASS_SCHEMA,
            'id\tval\nr1\t"a\tb"\nr2\t"hello"\n',
            "'",
            FIRST_PASS_HEADERS,
            [["r2", '"hello"']],
            [["r1", '"a', 'b"']],
            None,
            'id\tval\nr2\t"""hello"""\n',
            'id\tval\nr1\t"""a"\t"b"""\n',
            "found 3 fields, but expected 2",
            id="single-quote-treats-double-quotes-as-ordinary-text",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "required": ["id", "val"],
                "properties": {"id": {"type": "string"}, "val": {"type": "integer", "minimum": 10}},
            },
            "'id'\t'val'\nr1\t'  42  '\nr2\t'  5  '\n",
            "'",
            FIRST_PASS_HEADERS,
            [["r1", "  42  "]],
            [["r2", "  5  "]],
            None,
            "id\tval\nr1\t  42  \n",
            "id\tval\nr2\t  5  \n",
            "5 is less than the minimum of 10",
            id="single-quote-quoted-headers-and-trimmed-integer-casting",
        ),
    ],
)
def test_qsv_validate_quote_flag(
    qsv_bin: str,
    tmp_path: Path,
    schema: dict[str, Any],
    raw_content: str,
    quote: str,
    expected_header: list[str],
    expected_valid: list[list[str]] | None,
    expected_invalid: list[list[str]] | None,
    expected_valid_output_text: str | None,
    expected_valid_text: str | None,
    expected_invalid_text: str | None,
    expected_error_substring: str | None,
) -> None:
    """Verify --quote parses custom-quoted headers/cells and writes outputs with standard double quotes."""
    result = run_qsv_validate_raw(qsv_bin, tmp_path, schema, raw_content, quote=quote)
    assert_qsv_validate_outputs(
        result,
        expected_header,
        expected_valid=expected_valid,
        expected_invalid=expected_invalid,
    )
    assert result.valid_output_text == expected_valid_output_text
    assert result.valid_text == expected_valid_text
    assert result.invalid_text == expected_invalid_text
    if expected_error_substring is not None:
        assert result.error_report is not None
        assert expected_error_substring in result.error_report


@pytest.mark.parametrize(
    (
        "schema",
        "raw_content",
        "quote",
        "escape",
        "expected_valid",
        "expected_invalid",
        "expected_valid_output_text",
        "expected_error_substring",
    ),
    [
        pytest.param(
            FIRST_PASS_SCHEMA,
            'id\tval\nr1\t"say \\"hi\\""\nr2\t"a\\"\tb"\nr3\t"p\\\\q"\nr4\t"d""q"\n',
            None,
            "\\",
            [["r1", 'say "hi"'], ["r2", 'a"\tb'], ["r3", "p\\q"], ["r4", 'd"q']],
            None,
            'id\tval\nr1\t"say ""hi"""\nr2\t"a""\tb"\nr3\tp\\q\nr4\t"d""q"\n',
            None,
            id="backslash-escape-unescapes-escaped-quotes-backslashes-and-doubled-quotes",
        ),
        pytest.param(
            FIRST_PASS_SCHEMA,
            "id\tval\nr1\t'say \\'hi\\'\ta'\nr2\t'line1\nline2'\n",
            "'",
            "\\",
            [["r1", "say 'hi'\ta"], ["r2", "line1\nline2"]],
            None,
            'id\tval\nr1\t"say \'hi\'\ta"\nr2\t"line1\nline2"\n',
            None,
            id="single-quote-and-backslash-escape-combined",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "required": ["id", "val"],
                "properties": {"id": {"type": "string"}, "val": {"type": "string", "minLength": 4}},
            },
            'id\tval\nr1\t"a\\"\tb"\nr2\t"\\"a\\""\nr3\n',
            None,
            "\\",
            [["r1", 'a"\tb']],
            [["r2", '"a"'], ["r3"]],
            None,
            "found 1 fields, but expected 2",
            id="backslash-escape-mixed-valid-schema-invalid-and-ragged",
        ),
    ],
)
def test_qsv_validate_escape_flag(
    qsv_bin: str,
    tmp_path: Path,
    schema: dict[str, Any],
    raw_content: str,
    quote: str | None,
    escape: str,
    expected_valid: list[list[str]] | None,
    expected_invalid: list[list[str]] | None,
    expected_valid_output_text: str | None,
    expected_error_substring: str | None,
) -> None:
    """Verify --escape handles escaped quotes alongside --quote and writes doubled-quote outputs."""
    result = run_qsv_validate_raw(qsv_bin, tmp_path, schema, raw_content, quote=quote, escape=escape)
    assert_qsv_validate_outputs(
        result,
        FIRST_PASS_HEADERS,
        expected_valid=expected_valid,
        expected_invalid=expected_invalid,
    )
    assert result.valid_output_text == expected_valid_output_text
    if expected_error_substring is not None:
        assert result.error_report is not None
        assert expected_error_substring in result.error_report


@pytest.mark.parametrize(
    (
        "schema",
        "raw_content",
        "extra_args",
        "expected_valid",
        "expected_invalid",
        "expected_valid_output_text",
        "expected_error_substring",
    ),
    [
        pytest.param(
            FIRST_PASS_SCHEMA,
            'id\tval\nr1\t"unclosed\nr2\ta"b\n',
            (),
            [["r1", '"unclosed'], ["r2", 'a"b']],
            None,
            'id\tval\nr1\t"""unclosed"\nr2\t"a""b"\n',
            None,
            id="stray-and-unclosed-quotes-treated-as-ordinary-data",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "required": ["id", "val"],
                "properties": {"id": {"type": "string"}, "val": {"type": "integer"}},
            },
            'id\tval\nr1\t42\nr2\t"42"\n',
            (),
            [["r1", "42"]],
            [["r2", '"42"']],
            None,
            '"\\"42\\"" is not of type "integer"',
            id="surrounding-quotes-not-stripped-for-integer-type",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12,
                "type": "object",
                "required": ["id", "val"],
                "properties": {"id": {"type": "string"}, "val": {"type": "string", "maxLength": 2}},
            },
            'id\tval\nr1\tok\nr2\t"ab"\n',
            (),
            [["r1", "ok"]],
            [["r2", '"ab"']],
            None,
            '"\\"ab\\"" is longer than 2 characters',
            id="surrounding-quotes-count-toward-string-maxLength",
        ),
        pytest.param(
            FIRST_PASS_SCHEMA,
            'id\tval\nr1\t"a\tb"\nr2\tok\n',
            (),
            [["r2", "ok"]],
            [["r1", '"a', 'b"']],
            None,
            "found 3 fields, but expected 2",
            id="embedded-delimiter-inside-quotes-splits-row-as-ragged",
        ),
        pytest.param(
            FIRST_PASS_SCHEMA,
            "id\tval\nr1\t\"a\\\nr2\ta\\\\b\nr3\t'x'\n",
            ("--quote", "'", "--escape", "\\"),
            [["r1", '"a\\'], ["r2", "a\\\\b"], ["r3", "'x'"]],
            None,
            'id\tval\nr1\t"""a\\"\nr2\ta\\\\b\nr3\t\'x\'\n',
            None,
            id="no-quoting-overrides-custom-quote-and-escape-flags",
        ),
    ],
)
def test_qsv_validate_no_quoting_flag(
    qsv_bin: str,
    tmp_path: Path,
    schema: dict[str, Any],
    raw_content: str,
    extra_args: tuple[str, ...],
    expected_valid: list[list[str]] | None,
    expected_invalid: list[list[str]] | None,
    expected_valid_output_text: str | None,
    expected_error_substring: str | None,
) -> None:
    """Verify --no-quoting treats quote and escape characters as literal data and overrides --quote/--escape."""
    result = run_qsv_validate_raw(
        qsv_bin,
        tmp_path,
        schema,
        raw_content,
        no_quoting=True,
        extra_args=extra_args,
    )
    assert_qsv_validate_outputs(
        result,
        FIRST_PASS_HEADERS,
        expected_valid=expected_valid,
        expected_invalid=expected_invalid,
    )
    assert result.valid_output_text == expected_valid_output_text
    if expected_error_substring is not None:
        assert result.error_report is not None
        assert expected_error_substring in result.error_report


@pytest.mark.parametrize(
    ("raw_content", "quote", "no_quoting", "expected_valid", "expected_invalid"),
    [
        pytest.param(
            "id,val\n'p,1\nq',2\n'r',not_int\n's',4\n",
            "'",
            False,
            [["p,1\nq", "2"], ["s", "4"]],
            [["r", "not_int"]],
            id="custom-quote-ignores-default-index",
        ),
        pytest.param(
            'id,val\n"a\n1",2\n3,4\n',
            None,
            True,
            [['1"', "2"], ["3", "4"]],
            [['"a']],
            id="no-quoting-ignores-default-index",
        ),
    ],
)
def test_qsv_validate_non_default_quoting_ignores_csv_index(
    qsv_bin: str,
    tmp_path: Path,
    raw_content: str,
    quote: str | None,
    no_quoting: bool,
    expected_valid: list[list[str]],
    expected_invalid: list[list[str]],
) -> None:
    """Verify qsv validate ignores a default-quoting .idx index when --quote or --no-quoting is active."""
    schema = {
        "$schema": DRAFT_2020_12,
        "type": "object",
        "properties": {"id": {"type": "string"}, "val": {"type": "integer"}},
    }
    result = run_qsv_validate_raw(
        qsv_bin,
        tmp_path,
        schema,
        raw_content,
        delimiter=",",
        quote=quote,
        no_quoting=no_quoting,
        index_first=True,
    )
    assert_qsv_validate_outputs(
        result, FIRST_PASS_HEADERS, expected_valid=expected_valid, expected_invalid=expected_invalid
    )


@pytest.mark.parametrize("flag", ["--quote", "--escape"], ids=["quote", "escape"])
@pytest.mark.parametrize("bad_value", ["", "ab", "é"], ids=["empty", "multi-char", "non-ascii"])
def test_qsv_validate_fail_invalid_quote_and_escape_values(
    qsv_bin: str,
    tmp_path: Path,
    flag: str,
    bad_value: str,
) -> None:
    """Verify qsv validate rejects non-single-ASCII --quote and --escape values with usage exit code 2."""
    kwargs: dict[str, Any] = {"quote": bad_value} if flag == "--quote" else {"escape": bad_value}
    result = run_qsv_validate_raw(
        qsv_bin,
        tmp_path,
        FIRST_PASS_SCHEMA,
        "id\tval\nr1\ta\n",
        first_pass=True,
        **kwargs,
    )
    assert result.returncode == USAGE_EXIT_CODE
    assert "Could not convert" in result.stderr
    assert result.valid_output_rows is None
    assert result.valid_rows is None
    assert result.invalid_rows is None
    assert result.error_report is None
