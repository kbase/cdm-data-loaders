"""Unit tests for jsonschema_to_pyarrow."""

import functools
from collections.abc import Callable
from pathlib import Path
from typing import Any, ClassVar

import pyarrow as pa
import pytest
from pydantic import ValidationError

from cdm_data_loaders.converters.core.extensions import DEFAULT_EXTENSIONS
from cdm_data_loaders.converters.emitters.pyarrow import PyArrowEmitter
from cdm_data_loaders.converters.emitters.pyarrow_codegen.options import PythonModuleOptions
from cdm_data_loaders.converters.exceptions.facades.jsonschema_to_pyarrow import (
    ERROR_BY_CODE,
    JSONSchemaToPyArrowError,
    UnsupportedRefError,
)
from cdm_data_loaders.converters.facades._base import JsonSchemaConverterBase
from cdm_data_loaders.converters.facades.jsonschema_to_pyarrow import (
    JSONSchemaToPyArrow,
    generate_pyarrow_schema,
    resolve_scalar_type,
)
from cdm_data_loaders.converters.facades.pydantic_to_pyarrow import PydanticToPyArrow
from cdm_data_loaders.converters.facades.xsd_to_pyarrow import XsdToPyArrow
from cdm_data_loaders.converters.sources.json_schema.strict_combinators import classify_node_kind
from cdm_data_loaders.converters.sources.json_schema.strict_reader import StrictJsonSchemaReader
from cdm_data_loaders.converters.sources.json_schema.strict_refs import (
    get_inherited_description,
    has_null_possibility,
)
from cdm_data_loaders.validation.jsonschema.dereference import dereference_schema
from cdm_data_loaders.validation.jsonschema.models import DereferencedSchema, ValidatedSchema
from tests.cdm_data_loaders.converters._helpers import base_object_schema


def test_convert_fail_root_resolves_to_map(jsonschema_to_pyarrow_converter: JSONSchemaToPyArrow) -> None:
    """convert() rejects a root schema that has no 'properties' and resolves to a map."""
    schema = base_object_schema(patternProperties={"^x-": {"type": "string"}})
    del schema["properties"]
    with pytest.raises(JSONSchemaToPyArrowError, match="did not resolve to a struct"):
        jsonschema_to_pyarrow_converter.convert(schema)


def test_convert_fail_strict_unknown_type_is_wrapped() -> None:
    """Incompatible multi-type unions raise JSONSchemaToPyArrowError."""
    schema = base_object_schema(properties={"value": {"type": ["string", "object"]}})
    with pytest.raises(JSONSchemaToPyArrowError, match="multi-type union"):
        JSONSchemaToPyArrow(treat_unknown_as_string=False).convert(schema)


def test_convert_pass_simple_object(jsonschema_to_pyarrow_converter: JSONSchemaToPyArrow) -> None:
    """convert() produces a schema with correct nullability and jsonschema_type metadata for a flat object."""
    schema = base_object_schema(properties={"name": {"type": "string"}, "age": {"type": "integer"}}, required=["name"])
    assert jsonschema_to_pyarrow_converter.convert(schema) == pa.schema(
        [
            pa.field("name", pa.string(), nullable=False, metadata={"jsonschema_type": "string"}),
            pa.field("age", pa.int64(), metadata={"jsonschema_type": "integer"}),
        ]
    )


def test_convert_pass_root_without_type_infers_object(jsonschema_to_pyarrow_converter: JSONSchemaToPyArrow) -> None:
    """convert() accepts a root that omits 'type' but declares 'properties'."""
    schema = {"$schema": "https://json-schema.org/draft/2020-12/schema", "properties": {"a": {"type": "string"}}}
    assert jsonschema_to_pyarrow_converter.convert(schema) == pa.schema(
        [pa.field("a", pa.string(), metadata={"jsonschema_type": "string"})]
    )


def test_convert_pass_nested_schema() -> None:
    """Nested objects, arrays, dynamic maps, formats and numbers convert together."""
    schema = base_object_schema(
        properties={
            "id": {"type": "integer", "minimum": 0, "maximum": 10, "title": "Identifier"},
            "created": {"type": "string", "format": "date-time"},
            "price": {"type": "number", "multipleOf": 0.01},
            "tags": {"type": "array", "items": {"type": "string"}},
            "labels": {"type": "object", "additionalProperties": {"type": "string"}},
            "owner": {
                "type": "object",
                "properties": {"name": {"type": "string"}, "active": {"type": "boolean"}},
                "required": ["name"],
            },
        },
        required=["id"],
    )
    schema_out = JSONSchemaToPyArrow().convert(schema)
    assert schema_out == pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False, metadata={"jsonschema_type": "integer"}),
            pa.field("created", pa.string(), metadata={"jsonschema_type": "string (date-time)"}),
            pa.field("price", pa.float64(), metadata={"jsonschema_type": "number"}),
            pa.field(
                "tags",
                pa.list_(pa.field("item", pa.string(), nullable=False, metadata={"jsonschema_type": "string"})),
            ),
            pa.field(
                "labels",
                pa.map_(
                    pa.string(),
                    pa.field("value", pa.string(), nullable=False, metadata={"jsonschema_type": "string"}),
                ),
            ),
            pa.field(
                "owner",
                pa.struct(
                    [
                        pa.field("name", pa.string(), nullable=False, metadata={"jsonschema_type": "string"}),
                        pa.field("active", pa.bool_(), metadata={"jsonschema_type": "boolean"}),
                    ]
                ),
            ),
        ]
    )
    assert schema_out.field("id").metadata == {b"jsonschema_type": b"integer"}


def test_convert_pass_dereferenced_schema() -> None:
    """A dereferenced $ref schema converts using the referenced definition."""
    schema = base_object_schema(
        properties={"owner": {"$ref": "#/$defs/Person"}},
        **{"$defs": {"Person": {"type": "object", "properties": {"name": {"type": "string"}}}}},
    )
    result = JSONSchemaToPyArrow().convert(dereference_schema(schema))
    assert result == pa.schema(
        [pa.field("owner", pa.struct([pa.field("name", pa.string(), metadata={"jsonschema_type": "string"})]))]
    )


def test_convert_to_table_pass_empty_table(jsonschema_to_pyarrow_converter: JSONSchemaToPyArrow) -> None:
    """convert_to_table() returns a zero-row table with the converted schema."""
    schema = base_object_schema(
        properties={"id": {"type": "integer"}, "tags": {"type": "array", "items": {"type": "string"}}},
        required=["id"],
    )
    table = jsonschema_to_pyarrow_converter.convert_to_table(schema)
    assert table.num_rows == 0
    assert table.schema == jsonschema_to_pyarrow_converter.convert(schema)
    assert table.schema.field("id").nullable is False
    assert table.append_column("extra", pa.array([], pa.string())).column_names == ["id", "tags", "extra"]


def test_convert_to_table_pass_accepts_rows(jsonschema_to_pyarrow_converter: JSONSchemaToPyArrow) -> None:
    """The emitted schema can build a populated table with the matching nested values."""
    schema = base_object_schema(
        properties={"id": {"type": "integer"}, "tags": {"type": "array", "items": {"type": "string"}}},
    )
    arrow_schema = jsonschema_to_pyarrow_converter.convert(schema)
    table = pa.Table.from_pylist([{"id": 1, "tags": ["a", "b"]}, {"id": 2, "tags": None}], schema=arrow_schema)
    assert table.to_pylist() == [{"id": 1, "tags": ["a", "b"]}, {"id": 2, "tags": None}]


def test_jsonschema_to_pyarrow_pass_options_reach_emitter() -> None:
    """Format overrides, metadata keywords, union metadata and nesting limits configure the emitter."""
    converter = JSONSchemaToPyArrow(
        format_map={"date-time": pa.string()},
        extra_metadata_keywords=["pattern"],
        emit_unions_as_json=True,
        max_nesting=1,
    )
    schema = base_object_schema(
        properties={
            "when": {"type": "string", "format": "date-time", "pattern": "^2"},
            "either": {"type": ["string", "integer"]},
            "nested": {"type": "object", "properties": {"x": {"type": "integer"}}},
        }
    )
    result = converter.convert(schema)
    assert converter.extra_metadata_keywords == frozenset({"pattern"})
    assert result.field("when").type == pa.string()
    assert result.field("when").metadata == {
        b"jsonschema_type": b"string (date-time)",
        b"jsonschema": b'{"pattern": "^2"}',
    }
    assert result.field("either").metadata == {
        b"jsonschema_type": b"string | integer",
        b"original_union": b'["string", "integer"]',
    }
    assert result.field("nested").type == pa.string()


@pytest.mark.parametrize(
    "constructor",
    [
        pytest.param(StrictJsonSchemaReader, id="strict-reader"),
        pytest.param(JSONSchemaToPyArrow, id="jsonschema-to-pyarrow"),
        pytest.param(PydanticToPyArrow, id="pydantic-to-pyarrow"),
        pytest.param(functools.partial(XsdToPyArrow, xml_tag="entry"), id="xsd-to-pyarrow"),
    ],
)
@pytest.mark.parametrize(
    "bad_depth",
    [
        pytest.param(0, id="zero"),
        pytest.param(-1, id="negative"),
        pytest.param(True, id="bool-true"),
        pytest.param(False, id="bool-false"),
    ],
)
def test_converters_and_strict_reader_fail_invalid_max_recursion_depth(
    constructor: Callable[..., object],
    *,
    bad_depth: int,
) -> None:
    """Reject non-positive or boolean max_recursion_depth across StrictJsonSchemaReader and converter facades."""
    with pytest.raises(ValidationError, match="max_recursion_depth"):
        constructor(max_recursion_depth=bad_depth)


@pytest.mark.parametrize(
    "helper",
    [
        pytest.param(
            functools.partial(classify_node_kind, extension_registry=DEFAULT_EXTENSIONS),
            id="classify-node-kind",
        ),
        pytest.param(has_null_possibility, id="has-null-possibility"),
        pytest.param(get_inherited_description, id="get-inherited-description"),
    ],
)
def test_strict_ref_helpers_fail_direct_alias_cycle(
    helper: Callable[..., object],
) -> None:
    """Raise UnsupportedRefError (E9) when following a direct $ref alias cycle."""
    defs = {"A": {"$ref": "#/$defs/B"}, "B": {"$ref": "#/$defs/A"}}
    ref_node = {"$ref": "#/$defs/A"}
    with pytest.raises(UnsupportedRefError, match=r"Circular \$ref"):
        helper(
            ref_node,
            defs,
            error_type=JSONSchemaToPyArrowError,
            error_by_code=ERROR_BY_CODE,
        )


@pytest.mark.parametrize(
    ("node", "expected"),
    [
        pytest.param({"type": "integer"}, (pa.int64(), "integer"), id="integer"),
        pytest.param({"type": "string", "format": "date-time"}, (pa.string(), "string (date-time)"), id="date-time"),
        pytest.param({"enum": ["a", "b"]}, (pa.string(), "string"), id="string-enum"),
    ],
)
def test_resolve_scalar_type_pass(node: dict[str, Any], expected: tuple[pa.DataType, str]) -> None:
    """resolve_scalar_type maps scalar JSON Schema nodes to PyArrow types and labels."""
    assert resolve_scalar_type(node) == expected


def test_resolve_scalar_type_fail_non_scalar() -> None:
    """resolve_scalar_type rejects non-scalar JSON Schema nodes."""
    with pytest.raises(JSONSchemaToPyArrowError):
        resolve_scalar_type({"type": "object", "properties": {"a": {"type": "string"}}})


def test_generate_pyarrow_schema_pass() -> None:
    """generate_pyarrow_schema converts a JSON Schema object into a PyArrow schema."""
    schema = base_object_schema(properties={"x": {"type": "boolean"}})
    assert generate_pyarrow_schema(schema) == pa.schema(
        [pa.field("x", pa.bool_(), metadata={"jsonschema_type": "boolean"})]
    )


class CustomJsonConverter(JsonSchemaConverterBase[pa.Schema]):
    """Minimal JsonSchemaConverterBase subclass for testing reader configuration and schema coercion."""

    _error_cls: ClassVar[type[JSONSchemaToPyArrowError]] = JSONSchemaToPyArrowError
    _invalid_schema_error_cls: ClassVar[type[JSONSchemaToPyArrowError]] = JSONSchemaToPyArrowError
    _converter_name: ClassVar[str] = ""

    def _emitter(self) -> PyArrowEmitter:
        """Return a PyArrowEmitter instance.

        :return PyArrowEmitter: Configured emitter.
        """
        return PyArrowEmitter()


class CustomValidatedOnlyConverter(CustomJsonConverter):
    """Subclass using ValidatedSchema wrapper to surface JsonSchemaReader converter_name diagnostics."""

    _schema_wrapper_cls: ClassVar[type[ValidatedSchema]] = ValidatedSchema
    _dereference_function: ClassVar[str] = "custom.deref.fn"


class CustomUnwrappedCheckConverter(CustomJsonConverter):
    """Subclass validating dereference_function propagation in unresolved-ref errors."""

    _dereference_function: ClassVar[str] = "custom.deref.fn"


@pytest.mark.parametrize(
    ("method_name", "use_mapping", "with_options", "expected_snippets"),
    [
        pytest.param("convert_to_python", False, False, ("Single doc.", "uv run cmd1"), id="single-to-python"),
        pytest.param(
            "convert_to_python_source",
            False,
            False,
            ("Single doc.", "uv run cmd1"),
            id="single-to-python-source",
        ),
        pytest.param(
            "convert_mapping_to_python",
            True,
            True,
            ("Map doc.", "uv run cmd2", "from pathlib import Path", "ALPHA_TABLE: Final[str]"),
            id="mapping-to-python",
        ),
        pytest.param(
            "convert_mapping_to_python_source",
            True,
            True,
            ("Map doc.", "uv run cmd2", "from pathlib import Path", "ALPHA_TABLE: Final[str]"),
            id="mapping-to-python-source",
        ),
    ],
)
def test_jsonschema_to_pyarrow_text_codegen_methods_pass(
    method_name: str,
    *,
    use_mapping: bool,
    with_options: bool,
    expected_snippets: tuple[str, ...],
) -> None:
    """Single-schema and mapping text codegen methods forward docstring, generation_command, and options."""
    converter = JSONSchemaToPyArrow()
    schema = base_object_schema(properties={"x": {"type": "integer"}})
    if not use_mapping:
        result = getattr(converter, method_name)(schema, docstring="Single doc.", generation_command="uv run cmd1")
    else:
        options = PythonModuleOptions(
            module_imports=("from pathlib import Path",),
            module_constants='ALPHA_TABLE: Final[str] = "alpha"\nSCHEMA_PATH: Final[Path] = Path(__file__)',
            table_constants=True,
        )
        kwargs: dict[str, Any] = {"docstring": "Map doc.", "generation_command": "uv run cmd2"}
        if with_options:
            kwargs["options"] = options
        result = getattr(converter, method_name)({"alpha": schema}, **kwargs)
    for snippet in expected_snippets:
        assert snippet in result


@pytest.mark.parametrize(
    ("method_name", "use_mapping", "with_options", "filename", "expected_snippets"),
    [
        pytest.param(
            "convert_to_python_file",
            False,
            False,
            "single.py",
            ("Single doc.", "uv run cmd1"),
            id="single-to-python-file",
        ),
        pytest.param(
            "convert_mapping_to_python_file",
            True,
            False,
            "map_default.py",
            ("Default opts.", "uv run cmd_default"),
            id="mapping-to-python-file-default-options",
        ),
        pytest.param(
            "convert_mapping_to_python_file",
            True,
            True,
            "map_custom.py",
            ("Map doc.", "uv run cmd2", "from pathlib import Path", "ALPHA_TABLE: Final[str]"),
            id="mapping-to-python-file-custom-options",
        ),
    ],
)
def test_jsonschema_to_pyarrow_file_codegen_methods_pass(
    tmp_path: Path,
    method_name: str,
    *,
    use_mapping: bool,
    with_options: bool,
    filename: str,
    expected_snippets: tuple[str, ...],
) -> None:
    """File codegen methods write formatted modules and return resolved output paths."""
    converter = JSONSchemaToPyArrow()
    schema = base_object_schema(properties={"x": {"type": "integer"}})
    out_file = tmp_path / filename
    if not use_mapping:
        written = getattr(converter, method_name)(
            schema,
            out_file,
            docstring="Single doc.",
            generation_command="uv run cmd1",
        )
    else:
        kwargs: dict[str, Any] = {
            "docstring": "Map doc." if with_options else "Default opts.",
            "generation_command": "uv run cmd2" if with_options else "uv run cmd_default",
        }
        if with_options:
            kwargs["options"] = PythonModuleOptions(
                module_imports=("from pathlib import Path",),
                module_constants='ALPHA_TABLE: Final[str] = "alpha"\nSCHEMA_PATH: Final[Path] = Path(__file__)',
                table_constants=True,
            )
        written = getattr(converter, method_name)({"alpha": schema}, out_file, **kwargs)
    assert written == out_file.resolve()
    content = out_file.read_text(encoding="utf-8")
    for snippet in expected_snippets:
        assert snippet in content


def test_json_schema_converter_base_pass_coerces_validated_schema() -> None:
    """Base converter coerces ValidatedSchema inputs and falls back to class name."""
    custom = CustomJsonConverter()
    raw = base_object_schema(
        properties={"owner": {"$ref": "#/$defs/Person"}}, **{"$defs": {"Person": {"type": "string"}}}
    )
    emitted = custom.convert(ValidatedSchema(jsonschema=raw))
    assert emitted == pa.schema([pa.field("owner", pa.string(), metadata={"jsonschema_type": "string"})])


@pytest.mark.parametrize(
    ("converter_cls", "payload", "match"),
    [
        pytest.param(
            CustomJsonConverter,
            123,
            r"^Input JSON Schema must be a mapping or .*, got int$",
            id="non-mapping-input",
        ),
        pytest.param(
            CustomValidatedOnlyConverter,
            base_object_schema(properties={"x": {"type": "string"}}),
            r"^CustomValidatedOnlyConverter requires a DereferencedSchema input, got ValidatedSchema$",
            id="wrapper-mismatch-strips-cause",
        ),
        pytest.param(
            CustomUnwrappedCheckConverter,
            DereferencedSchema.model_construct(
                jsonschema={
                    "$schema": "https://json-schema.org/draft/2020-12/schema",
                    "type": "object",
                    "properties": {"a": {"$ref": "#/$defs/Missing"}},
                }
            ),
            r"custom\.deref\.fn",
            id="unresolved-ref-propagates-dereference-function",
        ),
    ],
)
def test_json_schema_converter_base_fail_invalid_inputs(
    converter_cls: type[CustomJsonConverter],
    payload: object,
    match: str,
) -> None:
    """Reject non-mappings, wrapper mismatches, and unresolved $refs with stripped causal chains."""
    with pytest.raises(JSONSchemaToPyArrowError, match=match) as exc_info:
        converter_cls().convert(payload)  # type: ignore[arg-type]
    assert exc_info.value.__cause__ is None
