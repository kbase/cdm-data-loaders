"""Unit tests for PyArrow Python schema code generation and struct component assembly."""

import subprocess
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Final

import pyarrow as pa
import pytest
import xmlschema
from pyiceberg import types as iceberg_types
from pyiceberg.schema import Schema

from cdm_data_loaders.cli.xsd_to_pyarrow import (
    PUBMED_SCHEMA_CONFIG,
    UNIPROT_SCHEMA_CONFIG,
    UNIREF_SCHEMA_CONFIG,
    SchemaCodegenConfig,
    render_schema_module,
)
from cdm_data_loaders.converters.core.field_definitions import (
    apply_field_definitions,
    apply_field_definitions_to_documents,
    load_field_definitions,
)
from cdm_data_loaders.converters.core.ir import Field, SchemaDocument, TypedNode
from cdm_data_loaders.converters.emitters.pyarrow import PyArrowEmitter
from cdm_data_loaders.converters.emitters.pyarrow_codegen.collector import IRComponentCollector
from cdm_data_loaders.converters.emitters.pyarrow_codegen.expressions import (
    CallExpr,
    ComponentExpr,
    DictExpr,
    RawExpr,
    TypeExpr,
)
from cdm_data_loaders.converters.emitters.pyarrow_codegen.formatting import (
    build_field_call,
    build_type_expr,
    format_python_source,
    format_python_sources,
    format_schema_exports,
    format_struct_assignment,
    render_expr,
    render_scalar_type_expr,
)
from cdm_data_loaders.converters.emitters.pyarrow_codegen.naming import (
    RenderedFieldSpec,
    to_upper_snake,
)
from cdm_data_loaders.converters.emitters.pyarrow_codegen.options import (
    PythonModuleOptions,
    PythonSchemaFileRequest,
)
from cdm_data_loaders.converters.emitters.pyarrow_codegen.renderer import (
    render_python_schema_module,
    render_python_schema_source,
    write_python_schema_file,
)
from cdm_data_loaders.converters.exceptions.facades.xsd_to_pyarrow import NonStructXmlTagError
from cdm_data_loaders.converters.facades.xsd_to_pyarrow import (
    generate_pyarrow_schemas_at_level,
    generate_pyarrow_struct,
)
from cdm_data_loaders.converters.sources.dlt import DltReader
from cdm_data_loaders.converters.sources.iceberg import IcebergReader
from cdm_data_loaders.converters.sources.xsd import XsdReader
from cdm_data_loaders.schemas.pubmed.schema import (
    DELETE_CITATION_STRUCT,
    MEDLINE_CITATION_STRUCT,
    PMID_STRUCT,
    PUBMED_ARTICLE_STRUCT,
    PUBMED_BOOK_ARTICLE_STRUCT,
    PUBMED_BOOK_DATA_STRUCT,
    PUBMED_DATA_STRUCT,
)
from cdm_data_loaders.schemas.pubmed.schema import (
    SCHEMAS as PUBMED_SCHEMAS,
)
from cdm_data_loaders.schemas.uniprot.schema import (
    ENTRY_STRUCT as UNIPROT_ENTRY_STRUCT,
)
from cdm_data_loaders.schemas.uniprot.schema import (
    EVIDENCED_STRING_STRUCT,
    PROTEIN_STRUCT,
)
from cdm_data_loaders.schemas.uniprot.schema import (
    SCHEMAS as UNIPROT_SCHEMAS,
)
from cdm_data_loaders.schemas.uniref.schema import (
    DB_REFERENCE_STRUCT,
    ENTRY_STRUCT,
    MEMBER_STRUCT,
    PROPERTY_STRUCT,
    SEQUENCE_STRUCT,
)
from cdm_data_loaders.schemas.uniref.schema import (
    SCHEMAS as UNIREF_SCHEMAS,
)
from cdm_data_loaders.utils.arrow_schema import assemble_pyarrow_schema
from tests.helpers.paths_and_constants import BASE_DIR
from tests.helpers.pyarrow_spec import load_module

XSD_DATA_DIR: Final[Path] = (BASE_DIR / "specs" / "schema_converters" / "xsd_to_pyarrow").resolve()
UNIPROT_XSD_SCHEMA: Final[xmlschema.XMLSchema] = xmlschema.XMLSchema(
    XSD_DATA_DIR / "examples" / "uniprot" / "uniprot.xsd"
)
EMPTY_MARKER_CHILD_SCHEMA: Final[xmlschema.XMLSchema] = xmlschema.XMLSchema(
    """<?xml version="1.0" encoding="UTF-8"?>
    <xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
      <xs:element name="root">
        <xs:complexType>
          <xs:sequence>
            <xs:element name="flag"><xs:complexType/></xs:element>
          </xs:sequence>
        </xs:complexType>
      </xs:element>
    </xs:schema>
    """
)
LONG_COMMENT_TEXT: Final[str] = "A" * 110
LONG_COMMENT_FIELD_SPEC: Final[RenderedFieldSpec] = RenderedFieldSpec(
    name="longCommentStruct",
    type_expr=RawExpr("SHARED_ITEM_STRUCT"),
    nullable=True,
    metadata={"comment": LONG_COMMENT_TEXT},
)
MEDIUM_FIELD_SPEC: Final[RenderedFieldSpec] = RenderedFieldSpec(
    name="mediumField",
    type_expr=RawExpr("pa.string()"),
    nullable=False,
    metadata={"xsd_type": "xs:string"},
)


def test_render_python_schema_module_pass_iceberg_single_document(tmp_path: Path) -> None:
    """render_python_schema_module emits an executable Python module for a single Iceberg document."""
    iceberg_schema = Schema(
        iceberg_types.NestedField(1, "id", iceberg_types.LongType(), required=True),
        iceberg_types.NestedField(2, "price", iceberg_types.DecimalType(10, 2)),
        iceberg_types.NestedField(3, "hash", iceberg_types.FixedType(16)),
        iceberg_types.NestedField(4, "at", iceberg_types.TimeType()),
        iceberg_types.NestedField(
            5,
            "inner",
            iceberg_types.StructType(iceberg_types.NestedField(6, "x", iceberg_types.IntegerType(), required=True)),
        ),
    )
    iceberg_doc = IcebergReader().read(iceberg_schema)
    emitter = PyArrowEmitter()
    expected_schema = emitter.emit(iceberg_doc)

    source = render_python_schema_module(
        emitter,
        {"iceberg_record": iceberg_doc},
        generation_command="uv run example_schema_codegen --bundled",
    )
    assert source.splitlines()[2:4] == [
        "Autogenerated from the source schema(s) by running `uv run example_schema_codegen --bundled`.",
        "Edit the source schema file(s); edits to this file will not be preserved.",
    ]
    iceberg_out = tmp_path / "iceberg_schema.py"
    iceberg_out.write_text(source, encoding="utf-8")
    iceberg_mod = load_module(iceberg_out)
    assert iceberg_mod.SCHEMA.equals(expected_schema, check_metadata=True)
    assert iceberg_mod.ICEBERG_RECORD_SCHEMA.equals(expected_schema, check_metadata=True)


def test_write_python_schema_file_pass_dlt_multiple_documents(tmp_path: Path) -> None:
    """write_python_schema_file writes an executable multi-schema Python module from dlt documents."""
    dlt_docs = DltReader().read(
        {
            "orders": {
                "columns": {
                    "id": {"data_type": "bigint", "precision": 16, "nullable": False},
                    "balance": {"data_type": "wei"},
                    "seen": {"data_type": "timestamp", "precision": 3},
                }
            },
            "items": {
                "columns": {
                    "sku": {"data_type": "text", "nullable": False},
                    "raw": {"data_type": "binary"},
                }
            },
        }
    )
    out_file = tmp_path / "dlt_schemas.py"
    written_path = write_python_schema_file(
        PythonSchemaFileRequest(emitter=PyArrowEmitter(), document=dlt_docs, output=out_file)
    )
    assert written_path == out_file.resolve()

    dlt_mod = load_module(out_file)
    expected_orders = pa.schema(
        [
            pa.field("id", pa.int16(), nullable=False),
            pa.field("balance", pa.decimal256(76, 0)),
            pa.field("seen", pa.timestamp("ms", tz="UTC")),
        ]
    )
    expected_items = pa.schema(
        [
            pa.field("sku", pa.string(), nullable=False),
            pa.field("raw", pa.binary()),
        ]
    )
    assert set(dlt_mod.SCHEMAS) == {"orders", "items"}
    assert dlt_mod.SCHEMAS["orders"].equals(expected_orders, check_metadata=True)
    assert dlt_mod.SCHEMAS["items"].equals(expected_items, check_metadata=True)


@pytest.mark.parametrize(
    ("data_type", "expected_expr"),
    [
        pytest.param(pa.string(), "pa.string()", id="string"),
        pytest.param(pa.large_string(), "pa.large_string()", id="large-string"),
        pytest.param(pa.binary(16), "pa.binary(16)", id="fixed-binary"),
        pytest.param(pa.decimal128(10, 2), "pa.decimal128(10, 2)", id="decimal128"),
        pytest.param(pa.decimal256(76, 0), "pa.decimal256(76, 0)", id="decimal256"),
        pytest.param(pa.timestamp("us", tz="UTC"), "pa.timestamp('us', tz='UTC')", id="timestamp-utc"),
        pytest.param(pa.timestamp("ms"), "pa.timestamp('ms')", id="timestamp-naive"),
        pytest.param(pa.time32("ms"), "pa.time32('ms')", id="time32"),
        pytest.param(pa.time64("us"), "pa.time64('us')", id="time64"),
        pytest.param(
            pa.dictionary(pa.int16(), pa.string()),
            "pa.dictionary(pa.int16(), pa.string())",
            id="dictionary-unordered",
        ),
        pytest.param(
            pa.dictionary(pa.int8(), pa.large_string(), ordered=True),
            "pa.dictionary(pa.int8(), pa.large_string(), ordered=True)",
            id="dictionary-ordered",
        ),
    ],
)
def test_render_scalar_type_expr_pass_types(data_type: pa.DataType, expected_expr: str) -> None:
    """render_scalar_type_expr formats PyArrow scalar types as Python constructor calls."""
    assert render_scalar_type_expr(data_type) == expected_expr


def test_render_scalar_type_expr_fail_unsupported_type() -> None:
    """render_scalar_type_expr raises KeyError with the unsupported Arrow DataType."""
    unsupported = pa.duration("s")
    with pytest.raises(KeyError) as exc_info:
        render_scalar_type_expr(unsupported)
    assert exc_info.value.args == (unsupported,)


@pytest.mark.parametrize(
    ("data_type", "expected_expr"),
    [
        pytest.param(
            pa.list_(pa.field("item", pa.int32(), nullable=False)),
            "pa.list_(pa.field('item', pa.int32(), nullable=False))",
            id="list-type",
        ),
        pytest.param(
            pa.map_(pa.string(), pa.field("entries", pa.int64(), nullable=True)),
            "pa.map_(pa.string(), pa.field('entries', pa.int64(), nullable=True))",
            id="map-type",
        ),
        pytest.param(
            pa.struct([pa.field("a", pa.string(), nullable=False, metadata={"k": "v"})]),
            "pa.struct([pa.field('a', pa.string(), nullable=False, metadata={'k': 'v'})])",
            id="struct-type",
        ),
    ],
)
def test_build_type_expr_pass_containers(data_type: pa.DataType, expected_expr: str) -> None:
    """build_type_expr constructs structured expressions for list, map, and struct types."""
    assert render_expr(build_type_expr(data_type)) == expected_expr


@pytest.mark.parametrize(
    ("raw_name", "strip_suffix", "expected"),
    [
        pytest.param("PubmedArticleType", True, "PUBMED_ARTICLE", id="strip-type-suffix"),
        pytest.param("PubmedArticleType", False, "PUBMED_ARTICLE_TYPE", id="keep-type-suffix"),
        pytest.param("Type", True, "TYPE", id="bare-type-word"),
        pytest.param("123_tag", False, "F_123_TAG", id="leading-digit"),
        pytest.param("---", False, "FIELD", id="non-alnum"),
        pytest.param("xValueX", False, "X_VALUE_X", id="preserve-boundary-x"),
    ],
)
def test_to_upper_snake_pass_identifiers(raw_name: str, strip_suffix: bool, expected: str) -> None:
    """to_upper_snake normalizes identifiers to valid UPPER_SNAKE_CASE constants."""
    assert to_upper_snake(raw_name, strip_type_suffix=strip_suffix) == expected


@pytest.mark.parametrize(
    ("xml_tag", "expected_struct"),
    [
        pytest.param("property", PROPERTY_STRUCT, id="uniref-property"),
        pytest.param("entry", ENTRY_STRUCT, id="uniref-entry"),
    ],
)
def test_generate_pyarrow_struct_pass_components(
    xml_tag: str,
    expected_struct: pa.StructType,
) -> None:
    """generate_pyarrow_struct builds reusable pa.StructType components for XSD elements."""
    uniref_xsd = xmlschema.XMLSchema(XSD_DATA_DIR / "examples" / "uniref" / "uniref.xsd")
    document = XsdReader(xml_tag=xml_tag).read(uniref_xsd)
    if xml_tag == "entry":
        document = apply_field_definitions(
            document,
            load_field_definitions(UNIREF_SCHEMA_CONFIG.definitions_file),
        )
    assert PyArrowEmitter(max_nesting=100).emit_node(document.root) == expected_struct


def test_assemble_pyarrow_schema_pass_uniref_entry_components() -> None:
    """assemble_pyarrow_schema assembles exported struct components into the table schema."""
    assert DB_REFERENCE_STRUCT.field("property").type.value_type == PROPERTY_STRUCT
    assert MEMBER_STRUCT.field("dbReference").type == DB_REFERENCE_STRUCT
    assert MEMBER_STRUCT.field("sequence").type == SEQUENCE_STRUCT
    assert PUBMED_ARTICLE_STRUCT.field("MedlineCitation").type == MEDLINE_CITATION_STRUCT
    assert PUBMED_ARTICLE_STRUCT.field("PubmedData").type == PUBMED_DATA_STRUCT
    assert PUBMED_BOOK_ARTICLE_STRUCT.field("PubmedBookData").type == PUBMED_BOOK_DATA_STRUCT
    assert DELETE_CITATION_STRUCT.field("PMID").type.value_type == PMID_STRUCT
    assert UNIPROT_ENTRY_STRUCT.field("protein").type == PROTEIN_STRUCT
    assert PROTEIN_STRUCT.field("allergenName").type == EVIDENCED_STRING_STRUCT
    assert assemble_pyarrow_schema(ENTRY_STRUCT).equals(UNIREF_SCHEMAS["entry"], check_metadata=True)


@pytest.mark.parametrize(
    ("xsd_rel_path", "root_tag", "expected_schemas", "definitions_file"),
    [
        pytest.param(
            Path("examples/pubmed_article/pubmed.xsd"),
            "PubmedArticleSet",
            PUBMED_SCHEMAS,
            PUBMED_SCHEMA_CONFIG.definitions_file,
            id="pubmed",
        ),
        pytest.param(
            Path("examples/uniprot/uniprot.xsd"),
            None,
            UNIPROT_SCHEMAS,
            UNIPROT_SCHEMA_CONFIG.definitions_file,
            id="uniprot",
        ),
    ],
)
def test_generate_pyarrow_schemas_at_level_pass_bundled_xsds(
    xsd_rel_path: Path,
    root_tag: str | None,
    expected_schemas: dict[str, pa.Schema],
    definitions_file: Path,
) -> None:
    """Level-1 schemas with bundled field definitions match the committed PubMed and UniProt schemas."""
    xsd_schema = xmlschema.XMLSchema(XSD_DATA_DIR / xsd_rel_path)
    documents = apply_field_definitions_to_documents(
        XsdReader().read_at_level(xsd_schema, 1, root_tag=root_tag),
        load_field_definitions(definitions_file),
    )
    level_schemas = {tag: PyArrowEmitter(max_nesting=100).emit(doc) for tag, doc in documents.items()}
    assert set(level_schemas.keys()) == set(expected_schemas.keys())
    for tag, expected_schema in expected_schemas.items():
        assert level_schemas[tag].equals(expected_schema, check_metadata=True)


@pytest.mark.parametrize(
    ("call", "error_type", "match"),
    [
        pytest.param(
            partial(assemble_pyarrow_schema, []),
            ValueError,
            "Cannot assemble a PyArrow schema from an empty component",
            id="empty-component-list",
        ),
        pytest.param(
            partial(generate_pyarrow_struct, UNIPROT_XSD_SCHEMA, "copyright"),
            NonStructXmlTagError,
            "must have a complex type with attributes or child elements",
            id="scalar-leaf-xml-tag",
        ),
        pytest.param(
            partial(generate_pyarrow_schemas_at_level, EMPTY_MARKER_CHILD_SCHEMA, 1),
            NonStructXmlTagError,
            "empty complex type",
            id="empty-marker-at-level",
        ),
    ],
)
def test_component_schema_helpers_fail_non_struct_or_empty_inputs(
    call: Callable[[], object],
    error_type: type[Exception],
    match: str,
) -> None:
    """assemble_pyarrow_schema, generate_pyarrow_struct, and generate_pyarrow_schemas_at_level reject invalid inputs."""
    with pytest.raises(error_type, match=match):
        call()


def test_build_field_call_pass_repr_escapes_field_and_metadata_strings() -> None:
    """Rendered field calls use repr for field names, metadata keys, and metadata values."""
    spec = RenderedFieldSpec(
        name='field "one"\\path\n',
        type_expr=RawExpr("pa.string()"),
        nullable=True,
        metadata={'key "one"\\path\n': 'value "one"\\path\n'},
    )
    assert render_expr(build_field_call(spec)) == (
        "pa.field('field \"one\"\\\\path\\n', pa.string(), nullable=True, "
        "metadata={'key \"one\"\\\\path\\n': 'value \"one\"\\\\path\\n'})"
    )


def test_render_expr_pass_repr_escapes_dictionary_keys() -> None:
    """render_expr uses repr for structured dictionary keys."""
    expr = DictExpr((('key "one"\\path\n', RawExpr("pa.string()")),))
    assert render_expr(expr) == "{'key \"one\"\\\\path\\n': pa.string()}"


def test_format_python_source_pass_wraps_long_struct_assignment() -> None:
    """format_python_source delegates line wrapping of long struct assignments to Ruff."""
    assignment = format_struct_assignment("SHORT_STRUCT", [LONG_COMMENT_FIELD_SPEC])
    formatted = format_python_source(f"{assignment}\n")
    assert "pa.struct(\n" in formatted
    assert "metadata={\n" in formatted
    assert f'"comment": "{LONG_COMMENT_TEXT}"\n' in formatted


def test_format_python_source_pass_applies_import_fixes() -> None:
    """format_python_source applies Ruff import fixes after formatting."""
    source = (
        '"""Schema."""\n\nimport pyarrow as pa\nfrom typing import Final\n\nVALUE: Final[pa.DataType] = pa.string()\n'
    )
    formatted = format_python_source(source)
    assert formatted.index("from typing import Final") < formatted.index("import pyarrow as pa")


def test_format_python_sources_pass_batches_ruff_and_fixes_imports(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """format_python_sources runs each Ruff command once for the complete file set."""
    commands: list[list[str]] = []
    real_run = subprocess.run

    def record_run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        commands.append(command)
        assert kwargs["text"] is True
        assert kwargs["capture_output"] is True
        assert kwargs["check"] is True
        return real_run(command, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr("cdm_data_loaders.converters.emitters.pyarrow_codegen.formatting.subprocess.run", record_run)
    sources = {
        tmp_path
        / "first.py": '"""First."""\n\nimport pyarrow as pa\nfrom typing import Final\n\nA: Final[pa.DataType] = pa.string()\n',
        tmp_path
        / "second.py": '"""Second."""\n\nimport pyarrow as pa\nfrom typing import Final\n\nB: Final[pa.DataType] = pa.int64()\n',
    }
    formatted = format_python_sources(sources)
    assert set(formatted) == set(sources)
    assert all("from typing import Final\n\nimport pyarrow as pa" in source for source in formatted.values())
    assert [command[1] for command in commands] == ["format", "check"]
    assert commands[0][-1] == commands[1][-1]
    assert Path(commands[0][-1]).name.startswith("pyarrow-schema-codegen-")


def test_format_python_sources_pass_empty_input() -> None:
    """format_python_sources returns an empty mapping without invoking Ruff."""
    assert format_python_sources({}) == {}


@pytest.mark.parametrize(
    "caller",
    [
        pytest.param(partial(format_python_source, "VALUE = 1\n"), id="single-source"),
        pytest.param(partial(format_python_sources, {Path("a.py"): "VALUE = 1\n"}), id="batch-sources"),
    ],
)
def test_format_python_source_and_sources_fail_missing_ruff(
    monkeypatch: pytest.MonkeyPatch,
    caller: Callable[[], object],
) -> None:
    """Raise RuntimeError with exact message when ruff binary is missing."""
    seen_tools: list[str] = []

    def fake_which(name: str) -> None:
        seen_tools.append(name)

    monkeypatch.setattr("cdm_data_loaders.converters.emitters.pyarrow_codegen.formatting.shutil.which", fake_which)
    with pytest.raises(RuntimeError, match=r"^Ruff is required to format generated Python schema modules$"):
        caller()
    assert seen_tools == ["ruff"]


@pytest.mark.parametrize(
    ("check_returncode", "check_stdout"),
    [
        pytest.param(0, "clean\n", id="exit-zero-with-stdout"),
        pytest.param(1, "fixed\n", id="exit-one-with-fixed-stdout"),
    ],
)
def test_format_python_source_pass_ruff_subprocess_contract(
    monkeypatch: pytest.MonkeyPatch,
    check_returncode: int,
    check_stdout: str,
) -> None:
    """Verify format_python_source passes exact Ruff flags and accepts exit codes 0 and 1 with stdout."""
    calls: list[tuple[list[str], dict[str, object]]] = []

    def fake_which(name: str) -> str:
        assert name == "ruff"
        return "/usr/bin/ruff"

    def fake_run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        calls.append((command, kwargs))
        if command[1] == "format":
            return subprocess.CompletedProcess(command, 0, stdout="formatted\n", stderr="")
        return subprocess.CompletedProcess(command, check_returncode, stdout=check_stdout, stderr="")

    monkeypatch.setattr("cdm_data_loaders.converters.emitters.pyarrow_codegen.formatting.shutil.which", fake_which)
    monkeypatch.setattr("cdm_data_loaders.converters.emitters.pyarrow_codegen.formatting.subprocess.run", fake_run)
    assert format_python_source("raw\n") == check_stdout
    assert calls[0][0] == ["/usr/bin/ruff", "format", "--stdin-filename", "schema.py", "-"]
    assert calls[0][1]["check"] is True
    assert calls[1][0] == ["/usr/bin/ruff", "check", "--fix", "--stdin-filename", "schema.py", "-"]
    assert calls[1][1]["check"] is False


@pytest.mark.parametrize(
    ("returncode", "stdout", "stderr"),
    [
        pytest.param(0, "", "warn", id="empty-stdout-on-zero"),
        pytest.param(2, "out", "err", id="fatal-exit-code-two"),
    ],
)
def test_format_python_source_fail_ruff_check_errors(
    monkeypatch: pytest.MonkeyPatch,
    returncode: int,
    stdout: str,
    stderr: str,
) -> None:
    """Raise CalledProcessError preserving fields when ruff check returns empty output or code > 1."""

    def fake_which(name: str) -> str:
        assert name == "ruff"
        return "/usr/bin/ruff"

    def fake_run(command: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        if command[1] == "format":
            return subprocess.CompletedProcess(command, 0, stdout="formatted\n", stderr="")
        return subprocess.CompletedProcess(command, returncode, stdout=stdout, stderr=stderr)

    monkeypatch.setattr("cdm_data_loaders.converters.emitters.pyarrow_codegen.formatting.shutil.which", fake_which)
    monkeypatch.setattr("cdm_data_loaders.converters.emitters.pyarrow_codegen.formatting.subprocess.run", fake_run)
    with pytest.raises(subprocess.CalledProcessError) as exc_info:
        format_python_source("raw\n")
    assert exc_info.value.returncode == returncode
    assert exc_info.value.cmd == [
        exc_info.value.cmd[0],
        "check",
        "--fix",
        "--stdin-filename",
        "schema.py",
        "-",
    ]
    assert exc_info.value.output == stdout
    assert exc_info.value.stderr == stderr


def test_format_struct_assignment_pass_unwrapped_expression() -> None:
    """format_struct_assignment emits an unwrapped expression for Ruff to format."""
    rendered = format_struct_assignment("MEDIUM_STRUCT", [MEDIUM_FIELD_SPEC])
    assert rendered == (
        "MEDIUM_STRUCT: Final[pa.StructType] = pa.struct([pa.field('mediumField', pa.string(), "
        "nullable=False, metadata={'xsd_type': 'xs:string'})])"
    )


def test_format_schema_exports_pass_repr_escapes_table_name() -> None:
    """format_schema_exports uses repr for table names in SCHEMAS."""
    table_name = 'table "one"\\path\n'
    exports = format_schema_exports(
        {table_name: RenderedFieldSpec(name="#text", type_expr=RawExpr("pa.string()"), nullable=True, metadata=None)},
        {},
    )
    assert exports[-2] == ("SCHEMAS: Final[dict[str, pa.Schema]] = {'table \"one\"\\\\path\\n': TABLE_ONE_PATH_SCHEMA}")


@pytest.mark.parametrize(
    ("expr", "expected"),
    [
        pytest.param(ComponentExpr((7, False)), "CHILD_STRUCT", id="component-expr"),
        pytest.param(DictExpr((("k", ComponentExpr((1, False))),)), "{'k': FOO_STRUCT}", id="dict-expr"),
        pytest.param(
            CallExpr("fn", (), (("kw", ComponentExpr((1, False))),)), "fn(kw=FOO_STRUCT)", id="call-kwarg-expr"
        ),
    ],
)
def test_render_expr_pass_resolves_nested_component_reference(expr: TypeExpr, expected: str) -> None:
    """render_expr resolves component references inside component, dict, and call expressions."""
    names = {(7, False): "CHILD_STRUCT", (1, False): "FOO_STRUCT"}
    assert render_expr(expr, names) == expected


def test_render_expr_fail_unresolved_component_reference() -> None:
    """render_expr rejects a component reference without an assigned name."""
    with pytest.raises(ValueError, match="Component name is unavailable"):
        render_expr(ComponentExpr((7, False)))


@pytest.mark.parametrize(
    ("type_expr", "names", "expected_line"),
    [
        pytest.param(
            RawExpr("pa.string()"),
            {},
            "S_SCHEMA: Final[pa.Schema] = assemble_pyarrow_schema([pa.field('#text', pa.string(), nullable=True)])",
            id="raw-scalar-expr",
        ),
        pytest.param(
            ComponentExpr((1, False)),
            {(1, False): "FOO_STRUCT"},
            "S_SCHEMA: Final[pa.Schema] = assemble_pyarrow_schema([pa.field('#text', FOO_STRUCT, nullable=True)])",
            id="component-scalar-expr",
        ),
    ],
)
def test_format_schema_exports_pass_short_scalar_schema(
    type_expr: TypeExpr,
    names: dict[tuple[int, bool], str],
    expected_line: str,
) -> None:
    """format_schema_exports emits inline assemble_pyarrow_schema calls and resolves scalar component refs."""
    exports = format_schema_exports(
        {"s": RenderedFieldSpec(name="#text", type_expr=type_expr, nullable=True, metadata=None)},
        names,
    )
    assert expected_line in exports


@pytest.mark.parametrize(
    ("doc_name", "use_mapping", "expected_docstring", "expected_snippets"),
    [
        pytest.param(
            None,
            False,
            '"""PyArrow schema and reusable struct components."""',
            ("ROOT_SCHEMA: Final[pa.Schema] = assemble_pyarrow_schema(ROOT_STRUCT)", "'root': ROOT_SCHEMA"),
            id="unnamed-single-document",
        ),
        pytest.param(
            "book",
            False,
            '"""PyArrow schema and reusable struct components for book."""',
            ("BOOK_SCHEMA: Final[pa.Schema] = assemble_pyarrow_schema(BOOK_STRUCT)",),
            id="named-single-document",
        ),
        pytest.param(
            "book",
            True,
            '"""PyArrow schemas and reusable struct components."""',
            ("ORDERS_SCHEMA: Final[pa.Schema] = assemble_pyarrow_schema(ORDERS_STRUCT)",),
            id="document-mapping",
        ),
    ],
)
def test_render_python_schema_source_pass_defaults(
    doc_name: str | None,
    *,
    use_mapping: bool,
    expected_docstring: str,
    expected_snippets: tuple[str, ...],
) -> None:
    """render_python_schema_source selects default docstrings and root names across single and mapping inputs."""
    emitter = PyArrowEmitter()
    doc = SchemaDocument(name=doc_name, root=TypedNode("object", properties=(Field("x", TypedNode("integer")),)))
    target: SchemaDocument | dict[str, SchemaDocument] = {"orders": doc} if use_mapping else doc
    source = render_python_schema_source(emitter, target)
    assert source.splitlines()[0] == expected_docstring
    for snippet in expected_snippets:
        assert snippet in source


def test_render_python_schema_source_fail_empty_mapping() -> None:
    """render_python_schema_source rejects an empty SchemaDocument mapping."""
    with pytest.raises(ValueError, match=r"^Cannot emit a Python schema module from an empty SchemaDocument mapping$"):
        render_python_schema_source(PyArrowEmitter(), {})


def test_write_python_schema_file_pass_custom_module_options(tmp_path: Path) -> None:
    """write_python_schema_file writes formatted code with custom imports, constants, and table_constants."""
    named_doc = SchemaDocument(name="book", root=TypedNode("object", properties=(Field("x", TypedNode("integer")),)))
    out_path = tmp_path / "custom_written.py"
    write_python_schema_file(
        PythonSchemaFileRequest(
            emitter=PyArrowEmitter(),
            document={"orders": named_doc},
            output=out_path,
            generation_command="uv run gen_cmd",
            options=PythonModuleOptions(
                module_imports=("from pathlib import Path",),
                module_constants='ORDERS_TABLE: Final[str] = "orders"\nSCHEMA_PATH: Final[Path] = Path(__file__)',
                table_constants=True,
            ),
        )
    )
    written = out_path.read_text(encoding="utf-8")
    assert "from pathlib import Path" in written
    assert 'ORDERS_TABLE: Final[str] = "orders"' in written
    assert "uv run gen_cmd" in written
    assert "SCHEMAS: Final[dict[str, pa.Schema]] = {ORDERS_TABLE: ORDERS_SCHEMA}" in written


def test_render_schema_module_pass_codegen_rules_and_collisions(tmp_path: Path) -> None:
    """render_schema_module resolves naming collisions, nillable variants, and long scalar docstrings."""
    xsd_path = tmp_path / "codegen_edge_cases.xsd"
    long_doc = "Documentation text that exceeds one hundred and twenty characters on a single line " * 2
    xsd_path.write_text(
        f"""<?xml version="1.0" encoding="UTF-8"?>
        <xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
          <xs:complexType name="sharedItemType">
            <xs:sequence>
              <xs:element name="code" type="xs:string"/>
            </xs:sequence>
          </xs:complexType>
          <xs:complexType name="recNodeType">
            <xs:sequence>
              <xs:element name="descriptiveLabelWithLongName" type="xs:string" minOccurs="0"/>
              <xs:element name="secondaryDescriptiveAttribute" type="xs:string" minOccurs="0"/>
              <xs:element name="nextNode" type="recNodeType" minOccurs="0"/>
            </xs:sequence>
          </xs:complexType>
          <xs:element name="root">
            <xs:complexType>
              <xs:sequence>
                <xs:element name="primaryRecord" type="sharedItemType"/>
                <xs:element name="secondaryRecord" type="sharedItemType"/>
                <xs:element name="nillableRecord" type="sharedItemType" nillable="true"/>
                <xs:element name="container">
                  <xs:complexType>
                    <xs:sequence>
                      <xs:element name="reqItem" type="sharedItemType"/>
                      <xs:element name="nilItem" type="sharedItemType" nillable="true"/>
                      <xs:element name="tree" type="recNodeType" minOccurs="0"/>
                      <xs:element name="sharedItem">
                        <xs:complexType>
                          <xs:attribute name="attrOnly" type="xs:string"/>
                        </xs:complexType>
                      </xs:element>
                      <xs:element name="branchA">
                        <xs:complexType>
                          <xs:sequence>
                            <xs:element name="dup">
                              <xs:complexType>
                                <xs:sequence><xs:element name="x" type="xs:int"/></xs:sequence>
                              </xs:complexType>
                            </xs:element>
                          </xs:sequence>
                        </xs:complexType>
                      </xs:element>
                      <xs:element name="branchB">
                        <xs:complexType>
                          <xs:sequence>
                            <xs:element name="dup">
                              <xs:complexType>
                                <xs:sequence><xs:element name="y" type="xs:string"/></xs:sequence>
                              </xs:complexType>
                            </xs:element>
                          </xs:sequence>
                        </xs:complexType>
                      </xs:element>
                    </xs:sequence>
                  </xs:complexType>
                </xs:element>
                <xs:element name="branchA_dup">
                  <xs:complexType>
                    <xs:attribute name="flag" type="xs:boolean"/>
                  </xs:complexType>
                </xs:element>
                <xs:element name="scalarBanner" type="xs:string">
                  <xs:annotation><xs:documentation>{long_doc}</xs:documentation></xs:annotation>
                </xs:element>
              </xs:sequence>
            </xs:complexType>
          </xs:element>
        </xs:schema>
        """,
        encoding="utf-8",
    )

    edge_out = tmp_path / "edge_schema.py"
    source = render_schema_module(
        SchemaCodegenConfig(
            xsd_file=xsd_path,
            output=edge_out,
            docstring="Edge-case schema module.",
            xml_level=1,
            max_recursion_depth=2,
        )
    )
    assert "SHARED_ITEM_STRUCT: Final[pa.StructType]" in source
    assert "SHARED_ITEM_NILLABLE_STRUCT: Final[pa.StructType]" in source
    assert "CONTAINER_SHARED_ITEM_STRUCT: Final[pa.StructType]" in source
    assert "BRANCH_A_DUP_STRUCT: Final[pa.StructType]" in source
    assert "BRANCH_B_DUP_STRUCT: Final[pa.StructType]" in source
    assert "BRANCH_A_DUP_2_STRUCT: Final[pa.StructType]" in source
    assert "SCALAR_BANNER_SCHEMA: Final[pa.Schema] = assemble_pyarrow_schema(\n" in source
    assert "SCHEMAS: Final[dict[str, pa.Schema]] = {\n" in source

    edge_out.write_text(source, encoding="utf-8")
    edge_mod = load_module(edge_out)
    schemas_map = edge_mod.SCHEMAS
    assert isinstance(schemas_map, dict)
    expected_level_schemas = generate_pyarrow_schemas_at_level(xmlschema.XMLSchema(xsd_path), 1, max_recursion_depth=2)
    for table_name, expected_schema in expected_level_schemas.items():
        assert schemas_map[table_name].equals(expected_schema, check_metadata=True)


@pytest.mark.parametrize(
    ("xml_level", "xml_tag", "match"),
    [
        pytest.param(1, None, "empty complex type", id="empty-marker-at-level"),
        pytest.param(None, "mixedLeaf", "resolves to a struct", id="mixed-leaf-tag"),
    ],
)
def test_render_schema_module_fail_empty_marker_at_level(
    tmp_path: Path,
    xml_level: int | None,
    xml_tag: str | None,
    match: str,
) -> None:
    """render_schema_module raises NonStructXmlTagError for empty markers at level or mixed/simpleContent xml_tag."""
    xsd_path = tmp_path / "empty_marker_level.xsd"
    xsd_path.write_text(
        """<?xml version="1.0" encoding="UTF-8"?>
        <xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
          <xs:element name="root">
            <xs:complexType>
              <xs:sequence>
                <xs:element name="emptyMarker"><xs:complexType/></xs:element>
                <xs:element name="mixedLeaf">
                  <xs:complexType mixed="true">
                    <xs:sequence><xs:element name="b" type="xs:string" minOccurs="0"/></xs:sequence>
                  </xs:complexType>
                </xs:element>
              </xs:sequence>
            </xs:complexType>
          </xs:element>
        </xs:schema>
        """,
        encoding="utf-8",
    )
    with pytest.raises(NonStructXmlTagError, match=match):
        render_schema_module(
            SchemaCodegenConfig(
                xsd_file=xsd_path,
                output=tmp_path / "out.py",
                docstring="Empty marker or mixed leaf test.",
                xml_level=xml_level,
                xml_tag=xml_tag,
            )
        )


@pytest.mark.parametrize(
    ("mode", "expected_field_names"),
    [
        pytest.param("untyped_attribute", ["_id"], id="untyped-attribute"),
        pytest.param("simple_content_non_xsd_type", ["_id", "#text"], id="simple-content-non-xsd-type"),
        pytest.param("missing_model_group", ["_id"], id="missing-model-group"),
    ],
)
def test_struct_field_specs_pass_defensive_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    expected_field_names: list[str],
) -> None:
    """IRComponentCollector and generate_pyarrow_struct handle defensive XSD fallbacks."""
    schema = xmlschema.XMLSchema(
        """<?xml version="1.0" encoding="UTF-8"?>
        <xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
          <xs:element name="record">
            <xs:complexType>
              <xs:attribute name="id" type="xs:int" use="required"/>
            </xs:complexType>
          </xs:element>
        </xs:schema>
        """
    )
    record_el = schema.elements["record"]
    complex_type = record_el.type
    assert isinstance(complex_type, xmlschema.validators.XsdComplexType)

    if mode == "untyped_attribute":
        monkeypatch.setattr(complex_type.attributes["id"], "type", None)
    elif mode == "simple_content_non_xsd_type":
        monkeypatch.setattr(complex_type, "has_simple_content", lambda: True)
        monkeypatch.setattr(complex_type, "content", None)
    else:
        monkeypatch.setattr(complex_type, "has_simple_content", lambda: False)
        monkeypatch.setattr(complex_type, "content", None)

    doc = XsdReader(xml_tag="record", max_recursion_depth=2).read(schema, "record")
    pa_schema = PyArrowEmitter(max_nesting=100).emit(doc)
    collector = IRComponentCollector()
    key = collector.collect_document("record", doc, pa_schema)
    assert isinstance(key, tuple)
    specs = collector.components[key].fields
    assert [spec.name for spec in specs] == expected_field_names
    assert specs[-1].type_expr == RawExpr("pa.string()" if mode != "missing_model_group" else "pa.int32()")
    assert specs[-1].metadata == {"xsd_type": "xs:string" if mode != "missing_model_group" else "xs:int"}

    struct_type = generate_pyarrow_struct(schema, "record")
    assert [field.name for field in struct_type] == expected_field_names
    expected_pa_type = pa.string() if mode != "missing_model_group" else pa.int32()
    assert struct_type[expected_field_names[-1]].type == expected_pa_type
