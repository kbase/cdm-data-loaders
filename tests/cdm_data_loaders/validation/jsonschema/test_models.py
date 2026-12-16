"""Unit tests for ``cdm_data_loaders.validation.jsonschema.models``."""

import csv
import json
import logging
import re
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any, Final

import jsonschema
import jsonschema.exceptions
import jsonschema.validators
import pytest
from pydantic import ValidationError

import cdm_data_loaders.validation.jsonschema.mixins as jsonschema_mixins
import cdm_data_loaders.validation.jsonschema.models as jsonschema_models
from cdm_data_loaders.validation.jsonschema.dereference import DereferencingError
from cdm_data_loaders.validation.jsonschema.metaschema import (
    CUSTOM_META_SCHEMA_URI,
    DRAFT_2020_12_SCHEMA_URI,
    SUPPORTED_JSONSCHEMA_DRAFT_URIS,
    get_xsv_meta_schema,
    register_xsv_validator,
)
from cdm_data_loaders.validation.jsonschema.models import (
    DereferencedSchema,
    LocalDefsSchema,
    RefCheckedSchema,
    ValidatedSchema,
    ValidatedSubschema,
    ValidatedXsvSchema,
    get_xsv_config_subschema,
)
from cdm_data_loaders.validation.jsonschema.xsv_config import (
    QSV_DEFAULTS,
    HeaderDialect,
    XsvConfig,
    serialize_header_line,
)
from tests.helpers.fixtures_xsv import COLUMNS

DELIMITERS: Final[list[str]] = ["\t", ",", ";", "|"]
VALID_SCHEMA_URI: Final[str] = DRAFT_2020_12_SCHEMA_URI
SCHEMA_KEY_VALUE: Final[dict[str, str]] = {"$schema": DRAFT_2020_12_SCHEMA_URI}


@pytest.fixture(scope="session")
def qsv_schema_dir(test_data_dir: Path) -> Path:
    """Directory containing qsv schemas."""
    return test_data_dir / "qsv" / "schemas"


@pytest.fixture(scope="session")
def first_pass_schema_path(qsv_schema_dir: Path) -> Path:
    """Path to the first-pass JSON Schema fixture."""
    return qsv_schema_dir / "first_pass_schema.json"


@pytest.fixture(scope="session")
def post_norm_schema_path(qsv_schema_dir: Path) -> Path:
    """Path to the post-normalisation JSON Schema fixture."""
    return qsv_schema_dir / "post_norm_schema.json"


@pytest.fixture(scope="session")
def derived_first_pass_schema_path(qsv_schema_dir: Path) -> Path:
    """Path to the derived first-pass JSON Schema fixture."""
    return qsv_schema_dir / "derived_first_pass_schema.json"


@pytest.fixture
def make_schema_file(tmp_path: Path) -> Callable[..., Path]:
    """Write a JSON-serializable schema payload to a temporary file."""

    def _make(schema: object, file_name: str = "schema.json") -> Path:
        path = tmp_path / file_name
        path.write_text(json.dumps(schema), encoding="utf-8")
        return path

    return _make


INVALID_TOP_LEVEL_SCHEMA_LIST: Final[tuple[Any, ...]] = (
    pytest.param(["a", "b"], id="schema-is-a-list"),
    pytest.param([], id="schema-is-an-empty-list"),
    pytest.param("just a string", id="schema-is-string"),
    pytest.param("", id="schema-is-empty-string"),
    pytest.param(42, id="schema-is-a-number"),
    pytest.param(0, id="schema-is-zero"),
    pytest.param(-1, id="schema-is-negative"),
    pytest.param(None, id="schema-is-null"),
    pytest.param(True, id="schema-is-bool"),
)
MISSING_EMPTY_REQUIRED_LIST: Final[list[pytest.ParameterSet]] = [
    pytest.param({}, id="missing-required-key"),
    pytest.param({"required": []}, id="empty-required-list"),
]
INVALID_REQUIRED_LIST: Final[list[pytest.ParameterSet]] = [
    pytest.param({"required": "not-a-list"}, id="required-is-a-string"),
    pytest.param({"required": None}, id="required-is-null"),
    pytest.param({"required": {"a": 1}}, id="required-is-a-dict"),
]


@pytest.fixture
def valid_schema() -> ValidatedXsvSchema:
    """Minimal ValidatedXsvSchema object."""
    return ValidatedXsvSchema(
        jsonschema={
            "$schema": VALID_SCHEMA_URI,
            "required": COLUMNS,
            "properties": {col: {"type": "string"} for col in COLUMNS},
            "x-xsv-config": {"x-has-header-line": True, "x-headers": COLUMNS},
        },
    )  # pyright: ignore[reportCallIssue]


"""validate_jsonschema"""


def test_validate_jsonschema_pass_valid_schema(make_schema_file: Callable[..., Path]) -> None:
    """A well-formed schema, complete with $schema keyword, is returned unchanged."""
    schema = {
        "$schema": VALID_SCHEMA_URI,
        "type": "object",
        "required": ["a"],
        "properties": {"a": {"type": "string"}},
        "x-xsv-config": {"x-has-header-line": True, "x-headers": ["a"]},
    }
    schema_path = make_schema_file(schema)

    result = ValidatedXsvSchema.from_file(schema_path)
    assert isinstance(result, ValidatedXsvSchema)
    assert {**result.jsonschema} == schema


def test_validate_jsonschema_fail_missing_file(tmp_path: Path) -> None:
    """A schema_path that doesn't exist on disk raises FileNotFoundError when read."""
    with pytest.raises(FileNotFoundError, match="No such file or directory"):
        ValidatedXsvSchema.from_file(tmp_path / "does-not-exist.json")


def test_validate_jsonschema_fail_invalid_json_content(tmp_path: Path) -> None:
    """A file that isn't valid JSON raises a JSONDecodeError."""
    bad_json_path = tmp_path / "not-json.json"
    bad_json_path.write_text("{this is not: valid json,,,")

    with pytest.raises(json.JSONDecodeError):
        ValidatedXsvSchema.from_file(bad_json_path)


@pytest.mark.parametrize("schema", INVALID_TOP_LEVEL_SCHEMA_LIST)
def test_validate_jsonschema_fail_non_dict_schema_or_invalid_schema_raises_error(
    make_schema_file: Callable[..., Path], schema: list | str | int | None
) -> None:
    """A schema whose top-level JSON value isn't a dict raises TypeError."""
    schema_path = make_schema_file(schema)

    with pytest.raises(ValidationError, match="Input should be a valid dictionary"):
        ValidatedXsvSchema.from_file(schema_path)


@pytest.mark.parametrize("schema", INVALID_REQUIRED_LIST + MISSING_EMPTY_REQUIRED_LIST)
def test_validate_jsonschema_fail_no_schema_keyword_missing_or_empty_required_raises_value_error(
    make_schema_file: Callable[..., Path], schema: dict[str, Any]
) -> None:
    """A schema with no `$schema` keyword raises a ValueError."""
    schema_path = make_schema_file(schema)

    with pytest.raises(ValueError, match=r"JSON Schema is missing the \$schema keyword"):
        ValidatedXsvSchema.from_file(schema_path)


@pytest.mark.parametrize("schema", INVALID_REQUIRED_LIST)
def test_validate_jsonschema_fail_invalid_required_format_error(
    make_schema_file: Callable[..., Path], schema: dict[str, Any]
) -> None:
    """A schema whose required field isn't a list of strings raises SchemaError."""
    schema_path = make_schema_file({**SCHEMA_KEY_VALUE, **schema})

    with pytest.raises(jsonschema.exceptions.SchemaError, match="is not of type 'array'"):
        ValidatedXsvSchema.from_file(schema_path)


@pytest.mark.parametrize(
    ("schema_body", "match"),
    [
        pytest.param({}, r"Schema is missing required 'x-xsv-config' section", id="missing-xsv-config"),
        pytest.param({"x-xsv-config": {"x-has-header-line": True}}, "x-headers", id="missing-x-headers"),
        pytest.param({"x-xsv-config": {"x-has-header-line": True, "x-headers": []}}, "x-headers", id="empty-x-headers"),
    ],
)
def test_validate_jsonschema_fail_missing_or_empty_x_headers(
    make_schema_file: Callable[..., Path], schema_body: dict[str, Any], match: str
) -> None:
    """A schema whose x-xsv-config or x-headers is missing or empty raises ValidationError."""
    schema_path = make_schema_file({**SCHEMA_KEY_VALUE, **schema_body})
    with pytest.raises(ValidationError, match=match):
        ValidatedXsvSchema.from_file(schema_path)


@pytest.mark.parametrize(
    "schema_uri",
    [
        pytest.param("https://not-a-real-schema.uri", id="unrecognised-uri"),
        pytest.param("not-a-real-schema-uri", id="invalid-uri"),
    ],
)
def test_validate_jsonschema_fail_unsupported_schema_uri(
    make_schema_file: Callable[..., Path],
    schema_uri: str,
) -> None:
    """A `$schema` value that does not correspond to a supported JSON Schema draft raises ValidationError."""
    schema = {"$schema": schema_uri, "required": ["a"]}
    schema_path = make_schema_file(schema)
    with pytest.raises(ValidationError, match=f"Unsupported JSON Schema draft: {re.escape(schema_uri)}"):
        ValidatedXsvSchema.from_file(schema_path)


def test_validate_jsonschema_fail_invalid_schema_content_logs_and_raises_schema_error(
    make_schema_file: Callable[..., Path], caplog: pytest.LogCaptureFixture
) -> None:
    """A schema with other invalid fields raises a SchemaError."""
    schema = {"$schema": VALID_SCHEMA_URI, "type": "not-a-real-type", "required": ["a"]}
    schema_path = make_schema_file(schema)

    with pytest.raises(
        jsonschema.exceptions.SchemaError, match="'not-a-real-type' is not valid under any of the given schemas"
    ):
        ValidatedXsvSchema.from_file(schema_path)

    assert len(caplog.records) == 1
    assert caplog.records[0].getMessage().startswith("Error validating JSON Schema")


@pytest.mark.parametrize(
    "fixture_name", ["first_pass_schema_path", "post_norm_schema_path", "derived_first_pass_schema_path"]
)
def test_validate_jsonschema_fixtures_are_valid_schemas(fixture_name: str, request: pytest.FixtureRequest) -> None:
    """Ensure that all the JSON Schemas used as fixtures are valid."""
    schema = request.getfixturevalue(fixture_name)
    ValidatedXsvSchema.from_file(schema)


"""XsvConfig and QSV_DEFAULTS"""


def test_xsv_config_pass_defaults_and_frozen() -> None:
    """XsvConfig populates omitted parser options from QSV_DEFAULTS and is frozen."""
    cfg = XsvConfig.model_validate({"x-headers": ["a", "b"], "x-has-header-line": True})

    assert cfg.headers == ["a", "b"]
    assert cfg.has_header_line is True
    assert cfg.delimiter == QSV_DEFAULTS["delimiter"] == ","
    assert cfg.comment_char == QSV_DEFAULTS["comment"] is None
    assert cfg.quote == QSV_DEFAULTS["quote"] == '"'
    assert cfg.escape is QSV_DEFAULTS["escape"] is None
    assert cfg.no_quoting is QSV_DEFAULTS["no_quoting"] is False
    assert cfg.null_regex is None
    assert cfg.null_cols is None

    with pytest.raises(ValidationError):
        cfg.delimiter = "\t"  # type: ignore[misc]


def test_xsv_config_pass_populates_by_field_name_and_alias() -> None:
    """XsvConfig accepts both field names and x-* aliases."""
    cfg = XsvConfig(
        headers=["a"],
        has_header_line=False,
        delimiter="\t",
        comment_char="#",
        quote="'",
        escape="\\",
        no_quoting=True,
        null_regex="^NA$",
        null_cols=["a"],
    )

    assert cfg.headers == ["a"]
    assert cfg.has_header_line is False
    assert cfg.delimiter == "\t"
    assert cfg.comment_char == "#"
    assert cfg.quote == "'"
    assert cfg.escape == "\\"
    assert cfg.no_quoting is True
    assert cfg.null_regex == "^NA$"
    assert cfg.null_cols == ["a"]
    assert (
        XsvConfig.model_validate({"x-headers": ["a"], "x-has-header-line": True, "x-no-quoting": True}).no_quoting
        is True
    )


@pytest.mark.parametrize(
    ("payload", "match"),
    [
        pytest.param({"x-has-header-line": True}, "x-headers", id="missing-headers"),
        pytest.param({"x-headers": [], "x-has-header-line": True}, "x-headers", id="empty-headers"),
        pytest.param({"x-headers": ["a"]}, "x-has-header-line", id="missing-has-header-line"),
        pytest.param(
            {"x-headers": ["a"], "x-has-header-line": True, "x-delimiter": "::"},
            "x-delimiter",
            id="invalid-delimiter-length",
        ),
        pytest.param(
            {"x-headers": ["a"], "x-has-header-line": True, "x-no-quoting": "not-a-bool"},
            "x-no-quoting",
            id="invalid-no-quoting-type",
        ),
        pytest.param(
            {"x-headers": ["a"], "x-has-header-line": True, "x-extra": "bad"},
            "Extra inputs are not permitted",
            id="extra-field-forbidden",
        ),
    ],
)
def test_xsv_config_fail_invalid_inputs(payload: dict[str, Any], match: str) -> None:
    """XsvConfig rejects missing required fields, bad lengths, and unknown keys."""
    with pytest.raises(ValidationError, match=match):
        XsvConfig.model_validate(payload)


def test_validated_xsv_schema_fail_no_xsv_config_key() -> None:
    """A schema with no x-xsv-config key raises ValidationError."""
    with pytest.raises(ValidationError, match="Schema is missing required 'x-xsv-config' section"):
        ValidatedXsvSchema(
            jsonschema={
                "$schema": VALID_SCHEMA_URI,
                "required": ["a"],
                "properties": {"a": {"type": "string"}},
            },
        )  # pyright: ignore[reportCallIssue]


def test_validated_xsv_schema_fail_empty_xsv_config() -> None:
    """A schema with an empty x-xsv-config object raises ValidationError."""
    with pytest.raises(ValidationError, match="x-headers"):
        ValidatedXsvSchema(
            jsonschema={
                "$schema": VALID_SCHEMA_URI,
                "required": ["a"],
                "properties": {"a": {"type": "string"}},
                "x-xsv-config": {},
            },
        )  # pyright: ignore[reportCallIssue]


"""register_xsv_validator"""


def test_register_xsv_validator_pass_registers_validator_for_custom_uri() -> None:
    """After registration, `validator_for` returns a validator class using the custom meta-schema."""
    register_xsv_validator()

    validator_cls = jsonschema.validators.validator_for({"$schema": CUSTOM_META_SCHEMA_URI})

    assert get_xsv_meta_schema() == validator_cls.META_SCHEMA


def test_register_xsv_validator_pass_idempotent() -> None:
    """Calling register_xsv_validator multiple times does not raise and stays consistent."""
    register_xsv_validator()
    register_xsv_validator()

    validator_cls = jsonschema.validators.validator_for({"$schema": CUSTOM_META_SCHEMA_URI})
    assert get_xsv_meta_schema() == validator_cls.META_SCHEMA


@pytest.mark.parametrize(
    "x_xsv_config",
    [
        pytest.param(
            {
                "x-headers": ["a", "b"],
                "x-has-header-line": True,
                "x-delimiter": ",",
                "x-quote": '"',
                "x-escape": "\\",
                "x-no-quoting": True,
            },
            id="full-parser-config",
        ),
        pytest.param(
            {"x-headers": ["a", "b"], "x-has-header-line": True, "x-null-cols": ["a", "b"]}, id="null-cols-multi"
        ),
        pytest.param({"x-headers": ["a", "b"], "x-has-header-line": True, "x-null-cols": ["a"]}, id="null-cols-single"),
    ],
)
def test_custom_xsv_metaschema_pass_accepts_valid_config(
    make_schema_file: Callable[..., Path],
    x_xsv_config: dict[str, Any],
) -> None:
    """A schema with a well-formed x-xsv-config block passes both check_schema and validate_jsonschema."""
    register_xsv_validator()
    validator_cls = jsonschema.validators.validator_for({"$schema": CUSTOM_META_SCHEMA_URI})
    schema = {
        "$schema": CUSTOM_META_SCHEMA_URI,
        "required": ["a", "b"],
        "properties": {"a": {"type": "string"}, "b": {"type": "string"}},
        "x-xsv-config": x_xsv_config,
    }

    validator_cls.check_schema(schema)
    result = ValidatedXsvSchema.from_file(make_schema_file(schema))

    assert isinstance(result, ValidatedXsvSchema)
    assert result.has_xsv_metaschema
    assert result.headers == ["a", "b"]
    assert result.xsv_config.headers == ["a", "b"]
    assert result.jsonschema == schema


@pytest.mark.parametrize(
    "via_file",
    [
        pytest.param(False, id="validator-check-schema"),
        pytest.param(True, id="validate-xsv-jsonschema"),
    ],
)
@pytest.mark.parametrize(
    ("x_xsv_config", "error_match"),
    [
        pytest.param(
            {"x-headers": ["a"], "x-has-header-line": True, "x-not-a-real-option": True},
            "Additional properties are not allowed",
            id="additional-property-not-allowed",
        ),
        pytest.param(
            {"x-headers": ["a"], "x-has-header-line": True, "x-delimiter": ",;"},
            "is too long",
            id="field-exceeds-max-length",
        ),
        pytest.param(
            {"x-headers": ["a"], "x-has-header-line": True, "x-null-cols": "col_a"},
            "is not of type 'array'",
            id="null-cols-wrong-type",
        ),
        pytest.param(
            {"x-headers": ["a"], "x-has-header-line": True, "x-null-cols": ["col_a", 42]},
            "is not of type 'string'",
            id="null-cols-non-string-items",
        ),
        pytest.param(
            {"x-headers": ["a"], "x-has-header-line": True, "x-null-cols": []},
            "should be non-empty",
            id="null-cols-empty-array",
        ),
        pytest.param(
            {"x-headers": ["a"], "x-has-header-line": "yes"},
            "is not of type 'boolean'",
            id="has-header-line-wrong-type",
        ),
        pytest.param(
            {"x-headers": ["a"], "x-has-header-line": True, "x-no-quoting": "yes"},
            "is not of type 'boolean'",
            id="no-quoting-wrong-type",
        ),
        pytest.param(
            {"x-headers": [], "x-has-header-line": True},
            "should be non-empty",
            id="headers-empty-array",
        ),
    ],
)
def test_custom_xsv_metaschema_fail_rejects_invalid_config(
    make_schema_file: Callable[..., Path],
    x_xsv_config: dict[str, Any],
    error_match: str,
    via_file: bool,
) -> None:
    """A schema whose x-xsv-config block violates the custom metaschema raises SchemaError."""
    register_xsv_validator()
    schema = {
        "$schema": CUSTOM_META_SCHEMA_URI,
        "required": ["a"],
        "x-xsv-config": x_xsv_config,
    }

    if via_file:
        schema_path = make_schema_file(schema)
        check_fn: Callable[[], object] = partial(ValidatedXsvSchema.from_file, schema_path)
    else:
        validator_cls = jsonschema.validators.validator_for({"$schema": CUSTOM_META_SCHEMA_URI})
        check_fn = partial(validator_cls.check_schema, schema)

    with pytest.raises(jsonschema.exceptions.SchemaError, match=error_match):
        check_fn()


"""serialize_header_line and HeaderDialect"""


def test_header_dialect_from_xsv_config_pass_default_and_override_delimiter() -> None:
    """HeaderDialect.from_xsv_config preserves schema dialect options and accepts a delimiter override."""
    schema = ValidatedXsvSchema(
        jsonschema={
            "$schema": VALID_SCHEMA_URI,
            "type": "object",
            "x-xsv-config": {
                "x-has-header-line": False,
                "x-headers": ["#col;1", 'col"2', "col\n3"],
                "x-delimiter": ";",
                "x-quote": "'",
                "x-escape": "\\",
                "x-comment-char": "#",
            },
        }
    )  # pyright: ignore[reportCallIssue]
    default_dialect = HeaderDialect.from_xsv_config(schema.xsv_config)
    assert default_dialect.no_quoting is False
    assert serialize_header_line(schema.headers, default_dialect) == b"'#col;1';col\"2;'col\n3'\n"

    tab_dialect = HeaderDialect.from_xsv_config(schema.xsv_config, delimiter="\t")
    assert tab_dialect.delimiter == "\t"
    assert serialize_header_line(schema.headers, tab_dialect) == b"'#col;1'\tcol\"2\t'col\n3'\n"

    no_quote_schema = ValidatedXsvSchema(
        jsonschema={
            "$schema": VALID_SCHEMA_URI,
            "type": "object",
            "x-xsv-config": {
                "x-has-header-line": False,
                "x-headers": ["#col1", 'col"2'],
                "x-delimiter": "\t",
                "x-quote": "'",
                "x-escape": "\\",
                "x-comment-char": "#",
                "x-no-quoting": True,
            },
        }
    )  # pyright: ignore[reportCallIssue]
    no_quote_dialect = HeaderDialect.from_xsv_config(no_quote_schema.xsv_config)
    assert no_quote_dialect.no_quoting is True
    assert serialize_header_line(no_quote_schema.headers, no_quote_dialect) == b'#col1\tcol"2\n'


@pytest.mark.parametrize(
    ("headers", "dialect", "expected"),
    [
        pytest.param(["a", "b"], None, b"a,b\n", id="default-csv"),
        pytest.param(
            ["a;1", 'b"2'],
            HeaderDialect(delimiter=";", quote="'", escape="\\"),
            b"'a;1';b\"2\n",
            id="semicolon-with-single-quote",
        ),
        pytest.param(
            ["#id", "val"],
            HeaderDialect(delimiter="\t", comment_char="#"),
            b'"#id"\tval\n',
            id="comment-prefix-forces-quote-on-first-cell",
        ),
        pytest.param(
            ["#id"],
            HeaderDialect(delimiter="\t", comment_char="#"),
            b'"#id"\n',
            id="single-column-comment-prefix-quoted",
        ),
        pytest.param(
            ['"a"', "b"],
            HeaderDialect(delimiter="\t", no_quoting=True),
            b'"a"\tb\n',
            id="no-quoting-verbatim",
        ),
        pytest.param(
            ["#id", "val"],
            HeaderDialect(delimiter="\t", comment_char="#", no_quoting=True),
            b"#id\tval\n",
            id="no-quoting-skips-comment-prefix-quote",
        ),
        pytest.param(
            ["'x'", 'y"z'],
            HeaderDialect(delimiter=",", quote="'", escape="\\", no_quoting=True),
            b"'x',y\"z\n",
            id="no-quoting-ignores-custom-quote-and-escape",
        ),
    ],
)
def test_serialize_header_line_pass_variants(
    headers: list[str],
    dialect: HeaderDialect | None,
    expected: bytes,
) -> None:
    """serialize_header_line formats headers per dialect, comment_char, and no_quoting."""
    assert serialize_header_line(headers, dialect) == expected


@pytest.mark.parametrize(
    ("headers", "dialect"),
    [
        pytest.param(
            ["a\tb", "c"],
            HeaderDialect(delimiter="\t", no_quoting=True),
            id="embedded-delimiter",
        ),
        pytest.param(
            ["a\nb", "c"],
            HeaderDialect(delimiter="\t", no_quoting=True),
            id="embedded-newline",
        ),
        pytest.param(
            ["a\rb", "c"],
            HeaderDialect(delimiter="\t", no_quoting=True),
            id="embedded-carriage-return",
        ),
    ],
)
def test_serialize_header_line_fail_no_quoting_unrepresentable_headers(
    headers: list[str],
    dialect: HeaderDialect,
) -> None:
    """serialize_header_line raises csv.Error when no_quoting=True encounters delimiters or line breaks."""
    with pytest.raises(csv.Error, match="need to escape, but no escapechar set"):
        serialize_header_line(headers, dialect)


def test_serialize_header_line_fail_empty_headers() -> None:
    """Empty header lists raise ValueError."""
    with pytest.raises(ValueError, match="headers must not be empty"):
        serialize_header_line([])


@pytest.mark.parametrize(
    "draft_uri",
    [pytest.param(uri, id=uri) for uri in SUPPORTED_JSONSCHEMA_DRAFT_URIS],
)
def test_validated_schema_pass_supported_drafts(draft_uri: str) -> None:
    """Accept minimal schemas across every supported JSON Schema draft and compute ``has_xsv_metaschema``."""
    schema: dict[str, Any] = {"$schema": draft_uri}
    expected_is_xsv = draft_uri == CUSTOM_META_SCHEMA_URI

    result = ValidatedSchema(jsonschema=schema)

    assert result.jsonschema == schema
    assert result.has_xsv_metaschema is expected_is_xsv
    assert result.model_dump() == {
        "jsonschema": schema,
        "has_xsv_metaschema": expected_is_xsv,
    }


@pytest.mark.parametrize(
    ("schema", "expected_is_xsv"),
    [
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "type": "object"},
            False,
            id="missing-required-and-properties",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "required": [], "properties": {}},
            False,
            id="empty-required-and-empty-properties",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "required": ["a"]},
            False,
            id="required-without-properties",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "properties": {"a": {"type": "string"}}},
            False,
            id="properties-without-required",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12_SCHEMA_URI,
                "required": ["a"],
                "properties": {"b": {"type": "string"}},
            },
            False,
            id="mismatched-required-and-properties",
        ),
        pytest.param(
            {
                "$schema": CUSTOM_META_SCHEMA_URI,
                "type": "object",
                "x-xsv-config": {"x-delimiter": "\t", "x-has-header-line": False, "x-headers": ["id"]},
            },
            True,
            id="custom-metaschema-with-valid-xsv-config-without-required",
        ),
    ],
)
def test_validated_schema_pass_optional_and_mismatched_xsv_fields(
    schema: dict[str, Any],
    expected_is_xsv: bool,
) -> None:
    """Allow schemas that omit or mismatch ``required`` and ``properties`` when validated as ``ValidatedSchema``."""
    result = ValidatedSchema(jsonschema=schema)

    assert result.jsonschema == schema
    assert result.has_xsv_metaschema is expected_is_xsv
    assert result.model_dump() == {
        "jsonschema": schema,
        "has_xsv_metaschema": expected_is_xsv,
    }


def test_validated_schema_fail_missing_jsonschema_field() -> None:
    """Raise ``ValidationError`` when ``ValidatedSchema`` is instantiated without ``jsonschema``."""
    with pytest.raises(ValidationError, match="Field required"):
        ValidatedSchema()  # type: ignore[call-arg]


@pytest.mark.parametrize("bad_input", INVALID_TOP_LEVEL_SCHEMA_LIST)
def test_validated_schema_fail_non_dict_jsonschema(bad_input: object) -> None:
    """Raise ``ValidationError`` when ``ValidatedSchema`` receives a non-dict ``jsonschema`` value."""
    with pytest.raises(ValidationError, match="Input should be a valid dictionary"):
        ValidatedSchema(jsonschema=bad_input)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("schema", "match"),
    [
        pytest.param({}, r"JSON Schema is missing the \$schema keyword", id="empty-dict"),
        pytest.param({"type": "object"}, r"JSON Schema is missing the \$schema keyword", id="missing-schema-key"),
        pytest.param({"$schema": None}, r"JSON Schema is missing the \$schema keyword", id="none-schema-uri"),
        pytest.param({"$schema": 0}, r"JSON Schema is missing the \$schema keyword", id="zero-schema-uri"),
        pytest.param({"$schema": -1}, r"JSON Schema is missing the \$schema keyword", id="negative-schema-uri"),
        pytest.param({"$schema": True}, r"JSON Schema is missing the \$schema keyword", id="bool-schema-uri"),
        pytest.param({"$schema": []}, r"JSON Schema is missing the \$schema keyword", id="list-schema-uri"),
        pytest.param({"$schema": {}}, r"JSON Schema is missing the \$schema keyword", id="dict-schema-uri"),
        pytest.param({"$schema": ""}, "Unsupported JSON Schema draft: ", id="empty-string-schema-uri"),
        pytest.param({"$schema": "   "}, "Unsupported JSON Schema draft:    ", id="whitespace-schema-uri"),
        pytest.param(
            {"$schema": "https://example.org/unknown-draft/schema"},
            r"Unsupported JSON Schema draft: https://example\.org/unknown-draft/schema",
            id="unknown-schema-uri",
        ),
    ],
)
def test_validated_schema_fail_invalid_schema_uri(schema: dict[str, Any], match: str) -> None:
    """Raise ``ValidationError`` for missing, non-string, empty, or unsupported ``$schema`` URIs."""
    with pytest.raises(ValidationError, match=match):
        ValidatedSchema(jsonschema=schema)


@pytest.mark.parametrize(
    ("schema", "match"),
    [
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "type": "not-a-type"},
            "not-a-type",
            id="invalid-type-keyword",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "required": "col_a"},
            "is not of type 'array'",
            id="non-list-required",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "required": ["a", "a"]},
            "has non-unique elements",
            id="duplicate-required-entries",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "required": [1]},
            "is not of type 'string'",
            id="non-string-required-item",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "properties": ["a"]},
            "is not of type 'object'",
            id="non-dict-properties",
        ),
        pytest.param(
            {"$schema": CUSTOM_META_SCHEMA_URI, "x-xsv-config": {"x-delimiter": "::"}},
            " is not valid under any of the given schemas",
            id="invalid-custom-xsv-config",
        ),
        pytest.param(
            {"$schema": CUSTOM_META_SCHEMA_URI, "x-xsv-config": {}},
            "is not valid under any of the given schemas",
            id="empty-custom-xsv-config",
        ),
    ],
)
def test_validated_schema_fail_metaschema_error_logs_and_raises(
    schema: dict[str, Any],
    match: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Log an error and raise ``SchemaError`` when ``ValidatedSchema`` fails metaschema validation."""
    with pytest.raises(jsonschema.exceptions.SchemaError, match=match):
        ValidatedSchema(jsonschema=schema)

    error_records = [record for record in caplog.records if record.levelno == logging.ERROR]
    assert len(error_records) == 1
    assert error_records[0].getMessage() == "Error validating JSON Schema"


@pytest.mark.parametrize(
    "draft_uri",
    [pytest.param(uri, id=uri) for uri in SUPPORTED_JSONSCHEMA_DRAFT_URIS],
)
def test_validated_xsv_schema_pass_supported_drafts(draft_uri: str) -> None:
    """Accept valid XSV schemas across every supported draft and populate all computed fields."""
    schema: dict[str, Any] = {
        "$schema": draft_uri,
        "required": ["id"],
        "properties": {"id": {"type": "string"}},
        "x-xsv-config": {"x-has-header-line": True, "x-headers": ["id"]},
    }
    expected_is_xsv = draft_uri == CUSTOM_META_SCHEMA_URI

    result = ValidatedXsvSchema(jsonschema=schema)  # pyright: ignore[reportCallIssue]

    assert isinstance(result, ValidatedSchema)
    assert result.jsonschema == schema
    assert result.has_xsv_metaschema is expected_is_xsv
    assert result.headers == ["id"]
    assert result.xsv_config.headers == ["id"]
    assert result.xsv_config.has_header_line is True
    assert result.model_dump() == {
        "jsonschema": schema,
        "has_xsv_metaschema": expected_is_xsv,
        "headers": ["id"],
    }


@pytest.mark.parametrize(
    ("schema", "expected_is_xsv", "expected_cols"),
    [
        pytest.param(
            {
                "$schema": DRAFT_2020_12_SCHEMA_URI,
                "required": ["a"],
                "properties": {"a": {}},
                "x-xsv-config": {"x-has-header-line": True, "x-headers": ["a"]},
            },
            False,
            ["a"],
            id="single-column-empty-property-subschema",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12_SCHEMA_URI,
                "required": ["col_c", "col_a", "col_b"],
                "properties": {
                    "col_a": {"type": "string"},
                    "col_b": {"type": "integer"},
                    "col_c": {"type": "boolean"},
                },
                "x-xsv-config": {"x-has-header-line": True, "x-headers": ["col_c", "col_a", "col_b"]},
            },
            False,
            ["col_c", "col_a", "col_b"],
            id="headers-order-preserved-independent-of-properties-order",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12_SCHEMA_URI,
                "required": ["a"],
                "properties": {"a": {"type": "string"}},
                "x-xsv-config": {"x-delimiter": ",", "x-has-header-line": True, "x-headers": ["a"]},
            },
            False,
            ["a"],
            id="standard-draft-with-xsv-config",
        ),
        pytest.param(
            {
                "$schema": CUSTOM_META_SCHEMA_URI,
                "required": ["a", "b"],
                "properties": {"a": {"type": "string"}, "b": {"type": "integer"}},
                "x-xsv-config": {"x-delimiter": "\t", "x-has-header-line": True, "x-headers": ["a", "b"]},
            },
            True,
            ["a", "b"],
            id="custom-metaschema-with-xsv-config",
        ),
    ],
)
def test_validated_xsv_schema_pass_properties_and_config_variants(
    schema: dict[str, Any],
    expected_is_xsv: bool,
    expected_cols: list[str],
) -> None:
    """Compute ``has_xsv_metaschema`` and ``headers`` accurately and populate ``xsv_config``."""
    result = ValidatedXsvSchema(jsonschema=schema)  # pyright: ignore[reportCallIssue]

    assert result.jsonschema == schema
    assert result.has_xsv_metaschema is expected_is_xsv
    assert result.headers == expected_cols
    assert result.xsv_config.headers == expected_cols
    assert result.model_dump() == {
        "jsonschema": schema,
        "has_xsv_metaschema": expected_is_xsv,
        "headers": expected_cols,
    }


def test_validated_xsv_schema_fail_missing_jsonschema_field() -> None:
    """Raise ``ValidationError`` when ``ValidatedXsvSchema`` is instantiated without ``jsonschema``."""
    with pytest.raises(ValidationError, match="Field required"):
        ValidatedXsvSchema()  # type: ignore[call-arg]


@pytest.mark.parametrize("bad_input", INVALID_TOP_LEVEL_SCHEMA_LIST)
def test_validated_xsv_schema_fail_non_dict_jsonschema(bad_input: object) -> None:
    """Raise ``ValidationError`` when ``ValidatedXsvSchema`` receives a non-dict ``jsonschema`` value."""
    with pytest.raises(ValidationError, match="Input should be a valid dictionary"):
        ValidatedXsvSchema(jsonschema=bad_input)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("schema", "match"),
    [
        pytest.param(
            {"required": ["a"], "properties": {"a": {"type": "string"}}},
            r"JSON Schema is missing the \$schema keyword",
            id="missing-schema-uri",
        ),
        pytest.param(
            {"$schema": None, "required": ["a"], "properties": {"a": {"type": "string"}}},
            r"JSON Schema is missing the \$schema keyword",
            id="none-schema-uri",
        ),
        pytest.param(
            {"$schema": 0, "required": ["a"], "properties": {"a": {"type": "string"}}},
            r"JSON Schema is missing the \$schema keyword",
            id="zero-schema-uri",
        ),
        pytest.param(
            {"$schema": "", "required": ["a"], "properties": {"a": {"type": "string"}}},
            "Unsupported JSON Schema draft: ",
            id="empty-string-schema-uri",
        ),
        pytest.param(
            {"$schema": "https://example.org/unsupported", "required": ["a"], "properties": {"a": {"type": "string"}}},
            r"Unsupported JSON Schema draft: https://example\.org/unsupported",
            id="unsupported-schema-uri",
        ),
    ],
)
def test_validated_xsv_schema_fail_invalid_schema_uri(schema: dict[str, Any], match: str) -> None:
    """Raise ``ValidationError`` when ``ValidatedXsvSchema`` has a missing or unsupported ``$schema``."""
    with pytest.raises(ValidationError, match=match):
        ValidatedXsvSchema(jsonschema=schema)  # pyright: ignore[reportCallIssue]


@pytest.mark.parametrize(
    ("schema", "exc_type", "match"),
    [
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI},
            ValidationError,
            r"Schema is missing required 'x-xsv-config' section",
            id="missing-xsv-config",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "x-xsv-config": ["a"]},
            TypeError,
            r"'x-xsv-config' must be a mapping",
            id="non-mapping-xsv-config",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "x-xsv-config": {"x-has-header-line": True}},
            ValidationError,
            "x-headers",
            id="missing-x-headers",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "x-xsv-config": {"x-has-header-line": True, "x-headers": []}},
            ValidationError,
            "x-headers",
            id="empty-x-headers",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "x-xsv-config": {"x-headers": ["a"]}},
            ValidationError,
            "x-has-header-line",
            id="missing-x-has-header-line",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12_SCHEMA_URI,
                "x-xsv-config": {"x-headers": ["a"], "x-has-header-line": True, "x-unknown": 1},
            },
            ValidationError,
            "Extra inputs are not permitted",
            id="unknown-xsv-config-key",
        ),
        pytest.param(
            {"$schema": CUSTOM_META_SCHEMA_URI, "properties": {"a": {"type": "string"}}},
            ValidationError,
            r"Schema is missing required 'x-xsv-config' section",
            id="custom-metaschema-missing-xsv-config",
        ),
    ],
)
def test_validated_xsv_schema_fail_invalid_or_missing_xsv_config(
    schema: dict[str, Any],
    exc_type: type[Exception],
    match: str,
) -> None:
    """Raise ``ValidationError`` or ``TypeError`` when ``x-xsv-config`` is missing, malformed, or omits required fields."""
    with pytest.raises(exc_type, match=match):
        ValidatedXsvSchema(jsonschema=schema)  # pyright: ignore[reportCallIssue]


@pytest.mark.parametrize(
    ("schema", "expected_cols"),
    [
        pytest.param(
            {
                "$schema": DRAFT_2020_12_SCHEMA_URI,
                "x-xsv-config": {"x-has-header-line": True, "x-headers": ["a"]},
            },
            ["a"],
            id="missing-properties",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12_SCHEMA_URI,
                "properties": {},
                "x-xsv-config": {"x-has-header-line": True, "x-headers": ["a"]},
            },
            ["a"],
            id="empty-properties",
        ),
        pytest.param(
            {
                "$schema": CUSTOM_META_SCHEMA_URI,
                "x-xsv-config": {"x-has-header-line": True, "x-headers": ["a"]},
            },
            ["a"],
            id="custom-metaschema-missing-properties",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12_SCHEMA_URI,
                "properties": {"a": {"type": "string"}},
                "x-xsv-config": {"x-has-header-line": True, "x-headers": ["a", "b"]},
            },
            ["a", "b"],
            id="headers-has-extra-column",
        ),
        pytest.param(
            {
                "$schema": DRAFT_2020_12_SCHEMA_URI,
                "properties": {"a": {"type": "string"}, "b": {"type": "string"}},
                "x-xsv-config": {"x-has-header-line": True, "x-headers": ["a"]},
            },
            ["a"],
            id="properties-has-extra-column",
        ),
    ],
)
def test_validated_xsv_schema_pass_headers_without_matching_properties(
    schema: dict[str, Any],
    expected_cols: list[str],
) -> None:
    """Accept ``ValidatedXsvSchema`` whenever ``x-headers`` has length >= 1, even if properties differ or are absent."""
    result = ValidatedXsvSchema(jsonschema=schema)  # pyright: ignore[reportCallIssue]
    assert result.headers == expected_cols


@pytest.mark.parametrize(
    "legacy_uri",
    [
        pytest.param("https://json-schema.org/draft/2019-09/schema", id="draft-2019-09"),
        pytest.param("http://json-schema.org/draft-07/schema#", id="draft-07"),
        pytest.param("http://json-schema.org/draft-06/schema#", id="draft-06"),
        pytest.param("http://json-schema.org/draft-04/schema#", id="draft-04"),
    ],
)
def test_validated_schema_fail_rejects_pre_2020_12_drafts(legacy_uri: str) -> None:
    """Reject pre-2020-12 JSON Schema drafts globally in ``ValidatedSchema``."""
    with pytest.raises(ValidationError, match="Unsupported JSON Schema draft"):
        ValidatedSchema(jsonschema={"$schema": legacy_uri, "type": "object"})


def test_ref_checked_schema_pass_preserves_recursive_defs_and_builds_validator() -> None:
    """RefCheckedSchema checks refs offline without flattening recursion and wires ref_registry into validator."""
    schema = {
        "$schema": DRAFT_2020_12_SCHEMA_URI,
        "type": "object",
        "properties": {
            "node": {"$ref": "#/$defs/Node"},
            "tag": {"$ref": "https://example.org/common.json#/$defs/Tag"},
        },
        "$defs": {
            "Node": {
                "type": "object",
                "properties": {"next": {"$ref": "#/$defs/Node"}},
            }
        },
    }
    resources = {
        "https://example.org/common.json": {
            "$schema": DRAFT_2020_12_SCHEMA_URI,
            "$defs": {"Tag": {"type": "string"}},
        }
    }
    checked = RefCheckedSchema(jsonschema=schema, additional_resources=resources)  # pyright: ignore[reportCallIssue]
    validator = checked.build_validator()
    assert list(validator.iter_errors({"node": {"next": {}}, "tag": "ok"})) == []
    assert len(list(validator.iter_errors({"tag": 123}))) == 1


def test_ref_checked_schema_fail_unresolvable_ref() -> None:
    """RefCheckedSchema rejects an unresolvable remote $ref offline."""
    schema = {
        "$schema": DRAFT_2020_12_SCHEMA_URI,
        "type": "object",
        "properties": {"x": {"$ref": "https://example.org/missing.json"}},
    }
    with pytest.raises(ValidationError, match="Unable to resolve"):
        RefCheckedSchema(jsonschema=schema)  # pyright: ignore[reportCallIssue]


def test_dereferenced_schema_pass_flattens_refs_and_from_validated() -> None:
    """DereferencedSchema inlines refs and allOf and can upgrade from ValidatedSchema."""
    schema = {
        "$schema": DRAFT_2020_12_SCHEMA_URI,
        "type": "object",
        "properties": {"a": {"$ref": "#/$defs/Str"}},
        "$defs": {"Str": {"type": "string"}},
    }
    validated = ValidatedSchema(jsonschema=schema)
    deref = DereferencedSchema.from_validated(validated)
    assert deref.jsonschema == {
        "$schema": DRAFT_2020_12_SCHEMA_URI,
        "type": "object",
        "properties": {"a": {"type": "string"}},
    }
    assert DereferencedSchema.from_validated(deref) is deref


def test_local_defs_schema_pass_preserves_recursive_defs_and_inlines_external() -> None:
    """LocalDefsSchema preserves flat #/$defs/<name> cycles while inlining external refs."""
    schema = {
        "$schema": DRAFT_2020_12_SCHEMA_URI,
        "type": "object",
        "properties": {
            "node": {"$ref": "#/$defs/Node"},
            "tag": {"$ref": "https://example.org/common.json#/$defs/Tag"},
        },
        "$defs": {
            "Node": {
                "type": "object",
                "properties": {"next": {"$ref": "#/$defs/Node"}},
            }
        },
    }
    resources = {
        "https://example.org/common.json": {
            "$schema": DRAFT_2020_12_SCHEMA_URI,
            "$defs": {"Tag": {"type": "string"}},
        }
    }
    local = LocalDefsSchema(jsonschema=schema, additional_resources=resources)  # pyright: ignore[reportCallIssue]
    assert local.jsonschema["properties"]["node"] == {"$ref": "#/$defs/Node"}
    assert local.jsonschema["properties"]["tag"] == {"type": "string"}


def test_validated_subschema_pass_and_from_validated_parent() -> None:
    """ValidatedSubschema validates standalone fragments and trusts subschemas from validated parents."""
    sub = ValidatedSubschema(jsonschema={"type": "string", "minLength": 1})
    assert sub.jsonschema == {"type": "string", "minLength": 1}
    assert ValidatedSubschema(jsonschema=True).jsonschema is True

    xsv_sub = get_xsv_config_subschema()
    assert isinstance(xsv_sub, ValidatedSubschema)
    assert xsv_sub.jsonschema["type"] == "object"

    parent = ValidatedSchema(
        jsonschema={
            "$schema": DRAFT_2020_12_SCHEMA_URI,
            "$defs": {"X": {"type": "string"}},
            "properties": {"a": {"$ref": "#/$defs/X"}},
        }
    )
    with pytest.raises(DereferencingError, match="orphaned local \\$ref"):
        ValidatedSubschema.from_validated_parent(parent, parent.jsonschema["properties"]["a"])


@pytest.mark.parametrize(
    ("schema", "match"),
    [
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "required": "a", "properties": {"a": {"type": "string"}}},
            "is not of type 'array'",
            id="required-is-string",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "required": None, "properties": {"a": {"type": "string"}}},
            "is not of type 'array'",
            id="required-is-none",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "required": 0, "properties": {"a": {"type": "string"}}},
            "is not of type 'array'",
            id="required-is-zero",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "required": ["a", "a"], "properties": {"a": {"type": "string"}}},
            "has non-unique elements",
            id="duplicate-required-column",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "required": [123], "properties": {"a": {"type": "string"}}},
            "is not of type 'string'",
            id="non-string-required-column",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "required": ["a"], "properties": ["a"]},
            "is not of type 'object'",
            id="properties-is-list",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "required": ["a"], "properties": "a"},
            "is not of type 'object'",
            id="properties-is-string",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "required": ["a"], "properties": None},
            "is not of type 'object'",
            id="properties-is-none",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "required": ["a"], "properties": 0},
            "is not of type 'object'",
            id="properties-is-zero",
        ),
        pytest.param(
            {"$schema": DRAFT_2020_12_SCHEMA_URI, "required": ["a"], "properties": {"a": {"type": "not-a-type"}}},
            "not-a-type",
            id="invalid-property-subschema",
        ),
        pytest.param(
            {
                "$schema": CUSTOM_META_SCHEMA_URI,
                "required": ["a"],
                "properties": {"a": {"type": "string"}},
                "x-xsv-config": {"x-delimiter": "::"},
            },
            " is not valid under any of the given schemas",
            id="invalid-xsv-config-under-custom-metaschema",
        ),
        pytest.param(
            {
                "$schema": CUSTOM_META_SCHEMA_URI,
                "required": ["a"],
                "properties": {"a": {"type": "string"}},
                "x-xsv-config": {},
            },
            "is not valid under any of the given schemas",
            id="empty-xsv-config-under-custom-metaschema",
        ),
    ],
)
def test_validated_xsv_schema_fail_metaschema_error_logs_and_raises(
    schema: dict[str, Any],
    match: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Log an error and raise ``SchemaError`` when ``ValidatedXsvSchema`` fails metaschema validation."""
    with pytest.raises(jsonschema.exceptions.SchemaError, match=match):
        ValidatedXsvSchema(jsonschema=schema)  # pyright: ignore[reportCallIssue]

    error_records = [record for record in caplog.records if record.levelno == logging.ERROR]
    assert len(error_records) == 1
    assert error_records[0].getMessage() == "Error validating JSON Schema"


def test_generate_first_pass_schema_pass_happy_path(
    post_norm_schema_path: Path,
    derived_first_pass_schema_path: Path,
) -> None:
    """A first pass schema can be generated from an existing ValidatedXsvSchema."""
    xsv_schema = ValidatedXsvSchema.from_file(post_norm_schema_path)
    derived_first_pass_schema = json.loads(derived_first_pass_schema_path.read_bytes())

    validated_schema = xsv_schema.generate_first_pass_schema()
    assert validated_schema.jsonschema == derived_first_pass_schema


def test_generate_first_pass_schema_pass_bare_minimum() -> None:
    """Generate a first-pass schema from a minimal Draft 2020-12 XSV JSON Schema."""
    xsv_cfg = {"x-has-header-line": True, "x-headers": ["this", "that"]}
    bare_minimum = {
        "$schema": DRAFT_2020_12_SCHEMA_URI,
        "required": ["this", "that"],
        "properties": {"this": {}, "that": {}},
        "x-xsv-config": xsv_cfg,
    }
    type_dict = {"type": ["string", "null"]}
    xsv_schema = ValidatedXsvSchema(jsonschema=bare_minimum)  # pyright: ignore[reportCallIssue]

    validated_schema = xsv_schema.generate_first_pass_schema()
    assert validated_schema.jsonschema == {
        "$schema": DRAFT_2020_12_SCHEMA_URI,
        "required": ["this", "that"],
        "x-xsv-config": xsv_cfg,
        "type": "object",
        "properties": {"this": type_dict, "that": type_dict},
    }


def test_generate_first_pass_schema_pass_custom_xsv_metaschema_uri() -> None:
    """A schema using the custom XSV metaschema URI preserves `$schema` in the first-pass schema."""
    xsv_cfg = {"x-delimiter": ",", "x-has-header-line": True, "x-headers": ["a"]}
    schema = {
        "$schema": CUSTOM_META_SCHEMA_URI,
        "required": ["a"],
        "properties": {"a": {"type": "string"}},
        "x-xsv-config": xsv_cfg,
    }
    xsv_schema = ValidatedXsvSchema(jsonschema=schema)  # pyright: ignore[reportCallIssue]

    validated_schema = xsv_schema.generate_first_pass_schema()
    assert validated_schema.jsonschema == {
        "$schema": CUSTOM_META_SCHEMA_URI,
        "required": ["a"],
        "x-xsv-config": xsv_cfg,
        "type": "object",
        "properties": {
            "a": {"type": ["string", "null"]},
        },
    }


def test_generate_first_pass_schema_pass_retains_only_allowed_top_level_keys() -> None:
    """Copy $schema, $id, title, required, additionalProperties, and x-xsv-config into the first-pass schema."""
    xsv_cfg = {"x-has-header-line": True, "x-headers": ["a", "b"]}
    schema = {
        "$schema": DRAFT_2020_12_SCHEMA_URI,
        "$id": "https://example.com/schemas/my-schema.json",
        "title": "My Schema",
        "description": "This should not appear in the first-pass schema",
        "type": "object",
        "additionalProperties": False,
        "required": ["a", "b"],
        "properties": {
            "a": {"type": "string"},
            "b": {"type": "integer"},
        },
        "x-xsv-config": xsv_cfg,
    }
    xsv_schema = ValidatedXsvSchema(jsonschema=schema)  # pyright: ignore[reportCallIssue]

    validated_schema = xsv_schema.generate_first_pass_schema()
    assert validated_schema.jsonschema == {
        "$schema": DRAFT_2020_12_SCHEMA_URI,
        "$id": "https://example.com/schemas/my-schema.json",
        "title": "My Schema",
        "type": "object",
        "additionalProperties": False,
        "required": ["a", "b"],
        "x-xsv-config": xsv_cfg,
        "properties": {
            "a": {"type": ["string", "null"]},
            "b": {"type": ["string", "null"]},
        },
    }


def test_validated_xsv_schema_first_pass_and_qsv_schema_are_lazily_cached_and_skip_revalidation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """first_pass_schema and qsv_schema are cached lazily, excluded from model_dump, and skip re-validation."""
    xsv_schema = ValidatedXsvSchema(
        jsonschema={
            "$schema": CUSTOM_META_SCHEMA_URI,
            "type": "object",
            "required": ["a"],
            "properties": {"a": {"type": "integer"}},
            "x-xsv-config": {"x-has-header-line": True, "x-headers": ["a"]},
        }
    )  # pyright: ignore[reportCallIssue]

    assert "first_pass_schema" not in xsv_schema.model_dump()
    assert "qsv_schema" not in xsv_schema.model_dump()

    def _fail_revalidation(*_args: object, **_kwargs: object) -> object:
        msg = "Redundant schema validation or dereferencing should be skipped"
        raise AssertionError(msg)

    monkeypatch.setattr(jsonschema_models, "check_jsonschema_document", _fail_revalidation)
    monkeypatch.setattr(jsonschema_mixins, "dereference_schema", _fail_revalidation)

    first_pass = xsv_schema.first_pass_schema
    assert xsv_schema.first_pass_schema is first_pass
    assert first_pass.xsv_config is xsv_schema.xsv_config

    qsv_dict = xsv_schema.qsv_schema
    assert xsv_schema.qsv_schema is qsv_dict
    assert qsv_dict["$schema"] == DRAFT_2020_12_SCHEMA_URI
    assert first_pass.qsv_schema["$schema"] == DRAFT_2020_12_SCHEMA_URI


@pytest.mark.parametrize(
    ("dialect", "expected"),
    [
        pytest.param(
            HeaderDialect(),
            {
                "delimiter": QSV_DEFAULTS["delimiter"],
                "quotechar": '"',
                "escapechar": None,
                "doublequote": True,
                "quoting": csv.QUOTE_MINIMAL,
            },
            id="default-quoted",
        ),
        pytest.param(
            HeaderDialect(delimiter=",", quote="'", escape="\\"),
            {
                "delimiter": ",",
                "quotechar": "'",
                "escapechar": "\\",
                "doublequote": False,
                "quoting": csv.QUOTE_MINIMAL,
            },
            id="custom-escape-quoted",
        ),
        pytest.param(
            HeaderDialect(delimiter=",", quote="'", escape="\\", no_quoting=True),
            {"delimiter": ",", "quotechar": None, "quoting": csv.QUOTE_NONE},
            id="no-quoting",
        ),
    ],
)
def test_header_dialect_csv_kwargs(dialect: HeaderDialect, expected: dict[str, Any]) -> None:
    """HeaderDialect.csv_kwargs emits expected csv dialect options for quoted and unquoted parsing."""
    assert dialect.csv_kwargs() == expected


class _XsvStructureOnlySchema(jsonschema_mixins.XsvStructureMixin, ValidatedSchema):
    """Concrete XsvStructureMixin subclass without full-document dereferencing."""

    max_ref_depth: int = 50


def test_xsv_structure_mixin_pass_resolves_xsv_config_ref_with_root_id(tmp_path: Path) -> None:
    """XsvStructureMixin resolves a relative x-xsv-config $ref when the root schema declares an https $id."""
    defs_path = tmp_path / "defs.schema.json"
    defs_path.write_text(
        json.dumps(
            {
                "$schema": DRAFT_2020_12_SCHEMA_URI,
                "$id": "https://kbase.github.io/cdm-data-loaders/schemas/pkg/defs.schema.json",
                "$defs": {"x-xsv-config": {"x-has-header-line": True, "x-delimiter": "\t"}},
            }
        ),
        encoding="utf-8",
    )
    schema = {
        "$schema": CUSTOM_META_SCHEMA_URI,
        "$id": "https://kbase.github.io/cdm-data-loaders/schemas/pkg/table.schema.json",
        "type": "object",
        "properties": {"id": {"type": "string"}},
        "x-xsv-config": {
            "$ref": "defs.schema.json#/$defs/x-xsv-config",
            "x-headers": ["id"],
        },
    }

    validated = _XsvStructureOnlySchema(jsonschema=schema, base_dir=tmp_path)  # pyright: ignore[reportCallIssue]

    assert validated.headers == ["id"]
    assert validated.xsv_config.delimiter == "\t"
    assert validated.xsv_config.has_header_line is True
