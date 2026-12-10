"""Unit tests for the ``xsd_to_pyarrow`` CLI and bundled schema module synchronization."""

import re
from collections.abc import Callable
from pathlib import Path
from typing import Final

import pytest
from pydantic import ValidationError

import cdm_data_loaders.cli.xsd_to_pyarrow as xsd_to_pyarrow_cli_module
from cdm_data_loaders.cli.xsd_to_pyarrow import (
    CONFIGS as SCHEMA_CODEGEN_CONFIGS,
)
from cdm_data_loaders.cli.xsd_to_pyarrow import (
    SchemaCodegenConfig,
    XsdToPyArrowCliSettings,
    generate_python_schema,
    render_schema_module,
    render_schema_source,
    run_bundled_codegen,
)
from cdm_data_loaders.cli.xsd_to_pyarrow import (
    cli as xsd_to_pyarrow_cli,
)
from tests.helpers.paths_and_constants import BASE_DIR

XSD_DATA_DIR: Final[Path] = (BASE_DIR / "specs" / "schema_converters" / "xsd_to_pyarrow").resolve()
UNIREF_XSD: Final[Path] = XSD_DATA_DIR / "examples" / "uniref" / "uniref.xsd"
PUBMED_XSD: Final[Path] = XSD_DATA_DIR / "examples" / "pubmed_article" / "pubmed.xsd"
RECURSIVE_XSD: Final[str] = """<?xml version="1.0" encoding="UTF-8"?>
<xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema">
  <xs:complexType name="NodeType">
    <xs:sequence>
      <xs:element name="val" type="xs:string"/>
      <xs:element name="next" type="NodeType" minOccurs="0"/>
    </xs:sequence>
  </xs:complexType>
  <xs:element name="root">
    <xs:complexType>
      <xs:sequence>
        <xs:element name="head" type="NodeType" minOccurs="0"/>
      </xs:sequence>
    </xs:complexType>
  </xs:element>
</xs:schema>
"""


@pytest.mark.parametrize(
    "config",
    SCHEMA_CODEGEN_CONFIGS,
    ids=[c.output.parent.name for c in SCHEMA_CODEGEN_CONFIGS],
)
def test_precomputed_schema_modules_pass_match_generator_output(config: SchemaCodegenConfig) -> None:
    """Committed uniref, uniprot, and pubmed schema.py modules match xsd_to_pyarrow codegen output."""
    assert config.output.read_text(encoding="utf-8") == render_schema_module(config)


@pytest.mark.parametrize(
    "renderer",
    [
        pytest.param(render_schema_module, id="formatted-module"),
        pytest.param(render_schema_source, id="unformatted-source"),
    ],
)
@pytest.mark.parametrize(
    (
        "schema_source",
        "docstring",
        "xml_level",
        "xml_tag",
        "root_tag",
        "max_recursion_depth",
        "expected_snippets",
        "expected_next_kind",
    ),
    [
        pytest.param(
            "uniref",
            "Property tag doc.",
            None,
            "property",
            None,
            2,
            ("Property tag doc.", "uv run xsd_to_pyarrow --bundled", "PROPERTY_SCHEMA"),
            None,
            id="xml-tag-mode",
        ),
        pytest.param(
            "uniref",
            "Level fallback doc.",
            None,
            None,
            None,
            2,
            ("SCHEMA: Final[pa.Schema] = assemble_pyarrow_schema(ENTRY_STRUCT)",),
            None,
            id="xml-level-none-defaults-to-one",
        ),
        pytest.param(
            "pubmed",
            "Level two doc.",
            2,
            None,
            "PubmedArticleSet",
            1,
            ("MEDLINE_CITATION_SCHEMA",),
            None,
            id="xml-level-two-with-root-tag",
        ),
        pytest.param(
            "recursive",
            "Rec.",
            None,
            "root",
            None,
            1,
            (),
            "string",
            id="recursive-xsd-depth-one",
        ),
        pytest.param(
            "recursive",
            "Rec.",
            None,
            "root",
            None,
            2,
            (),
            "struct",
            id="recursive-xsd-depth-two",
        ),
    ],
)
def test_render_schema_helpers_pass_configs(
    tmp_path: Path,
    renderer: Callable[[SchemaCodegenConfig], str],
    schema_source: str,
    docstring: str,
    xml_level: int | None,
    xml_tag: str | None,
    root_tag: str | None,
    max_recursion_depth: int,
    expected_snippets: tuple[str, ...],
    expected_next_kind: str | None,
) -> None:
    """render_schema_module and render_schema_source honor xml_tag, xml_level fallback, root_tag, and recursion depth."""
    if schema_source == "uniref":
        xsd_file = UNIREF_XSD
    elif schema_source == "pubmed":
        xsd_file = PUBMED_XSD
    else:
        xsd_file = tmp_path / "recursive.xsd"
        xsd_file.write_text(RECURSIVE_XSD, encoding="utf-8")

    cfg = SchemaCodegenConfig(
        xsd_file=xsd_file,
        output=tmp_path / "out.py",
        docstring=docstring,
        xml_level=xml_level,
        xml_tag=xml_tag,
        root_tag=root_tag,
        max_recursion_depth=max_recursion_depth,
    )
    rendered = renderer(cfg)
    for snippet in expected_snippets:
        assert snippet in rendered
    if expected_next_kind == "string":
        assert re.search(r"pa\.field\((['\"])next\1, pa\.string\(\)", rendered) is not None
        assert re.search(r"pa\.field\(\s*(['\"])next\1,\s*pa\.struct\(", rendered) is None
    elif expected_next_kind == "struct":
        assert re.search(r"pa\.field\(\s*(['\"])next\1,\s*pa\.struct\(", rendered) is not None


@pytest.mark.parametrize(
    ("mode", "expected_code", "expected_stderr"),
    [
        pytest.param("committed-check", 0, "", id="committed-check-clean"),
        pytest.param("stale-check", 1, "stale: sub/prop_schema.py", id="stale-check-returns-one"),
        pytest.param("default-write", 0, "", id="default-write-creates-file"),
    ],
)
def test_run_bundled_codegen_pass_modes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    mode: str,
    expected_code: int,
    expected_stderr: str,
) -> None:
    """run_bundled_codegen verifies committed modules, reports stale files, and defaults to write mode."""
    target = tmp_path / "sub" / "prop_schema.py"
    if mode != "committed-check":
        tag_cfg = SchemaCodegenConfig(
            xsd_file=UNIREF_XSD,
            output=target,
            docstring="Property tag doc.",
            xml_tag="property",
            xml_level=None,
        )
        monkeypatch.setattr(xsd_to_pyarrow_cli_module, "CONFIGS", (tag_cfg,))
        monkeypatch.setattr(xsd_to_pyarrow_cli_module, "REPO_ROOT", tmp_path)

    exit_code = run_bundled_codegen() if mode == "default-write" else run_bundled_codegen(check=True)
    assert exit_code == expected_code
    if expected_stderr:
        assert expected_stderr in capsys.readouterr().err
    if mode == "default-write":
        assert target.is_file()


@pytest.mark.parametrize(
    (
        "mode",
        "extra_args",
        "output_rel",
        "expected_snippets",
        "excluded_snippets",
    ),
    [
        pytest.param("bundled-check", ("--bundled", "--check"), None, (), (), id="bundled-check-committed"),
        pytest.param("bundled-write", ("--bundled",), "configured_schema.py", (), (), id="bundled-write"),
        pytest.param(
            "uniref",
            (),
            "uniref_level.py",
            ("ENTRY_STRUCT: Final[pa.StructType]", "generated from uniref.xsd."),
            (),
            id="custom-xsd-level",
        ),
        pytest.param(
            "uniref",
            ("--xml-tag", "property"),
            "uniref_tag.py",
            ("PROPERTY_SCHEMA: Final[pa.Schema]", "SCHEMA: Final[pa.Schema] = PROPERTY_SCHEMA"),
            (),
            id="custom-xsd-xml-tag",
        ),
        pytest.param(
            "uniref-with-defs",
            (),
            "defined_schema.py",
            ('"comment": "External cluster name"',),
            (),
            id="definitions-file",
        ),
        pytest.param(
            "pubmed",
            ("--xml-level", "2", "--root-tag", "PubmedArticleSet", "--max-recursion-depth", "1"),
            "nested/dir/pubmed_level2.py",
            ("MEDLINE_CITATION_SCHEMA", "BOOK_DOCUMENT_SCHEMA"),
            ("BOOK_SCHEMA",),
            id="nested-output-level-two-root-tag",
        ),
        pytest.param(
            "recursive",
            ("--xml-tag", "root", "--max-recursion-depth", "1"),
            "rec_cli_depth1.py",
            ('pa.field("next", pa.string()',),
            ('pa.field(\n            "next",\n            pa.struct(',),
            id="recursive-xsd-depth-one",
        ),
        pytest.param(
            "recursive",
            ("--xml-tag", "root"),
            "rec_cli_default.py",
            ('pa.field(\n            "next",\n            pa.struct(',),
            (),
            id="recursive-xsd-default-depth",
        ),
        pytest.param(
            "clean-check",
            ("--xml-tag", "property", "--check"),
            "clean_prop.py",
            (),
            (),
            id="single-file-check-clean",
        ),
    ],
)
def test_xsd_to_pyarrow_cli_pass_invocations(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    extra_args: tuple[str, ...],
    output_rel: str | None,
    expected_snippets: tuple[str, ...],
    excluded_snippets: tuple[str, ...],
) -> None:
    """xsd_to_pyarrow CLI executes bundled and single-file generation, options, and clean checks."""
    if mode == "bundled-check":
        assert xsd_to_pyarrow_cli.run(cli_args=list(extra_args)) is None
        return

    assert output_rel is not None
    output_file = tmp_path / output_rel
    if mode == "bundled-write":
        temp_cfg = SchemaCodegenConfig(
            xsd_file=UNIREF_XSD,
            output=output_file,
            docstring="Temporary configured schema.",
            xml_level=1,
        )
        monkeypatch.setattr(xsd_to_pyarrow_cli_module, "CONFIGS", (temp_cfg,))
        monkeypatch.setattr(xsd_to_pyarrow_cli_module, "REPO_ROOT", tmp_path)
        assert xsd_to_pyarrow_cli.run(cli_args=list(extra_args)) is None
        assert output_file.is_file()
        return

    definitions_args: list[str] = []
    if mode == "pubmed":
        xsd_path = PUBMED_XSD
    elif mode == "recursive":
        xsd_path = tmp_path / "rec_cli.xsd"
        xsd_path.write_text(RECURSIVE_XSD, encoding="utf-8")
    else:
        xsd_path = UNIREF_XSD
        if mode == "uniref-with-defs":
            definitions = tmp_path / "definitions.json"
            definitions.write_text('{"name": "External cluster name"}', encoding="utf-8")
            definitions_args = ["--definitions-file", str(definitions)]

    if mode == "clean-check":
        monkeypatch.setattr(xsd_to_pyarrow_cli_module, "REPO_ROOT", tmp_path)
        clean_cfg = SchemaCodegenConfig(
            xsd_file=xsd_path,
            output=output_file,
            docstring=f"PyArrow schemas and reusable struct components generated from {xsd_path.name}.",
            xml_level=None,
            xml_tag="property",
        )
        output_file.write_text(render_schema_module(clean_cfg), encoding="utf-8")

    cli_args = ["--xsd-file", str(xsd_path), "--output", str(output_file), *definitions_args, *extra_args]
    assert xsd_to_pyarrow_cli.run(cli_args=cli_args) is None
    if mode == "clean-check":
        return

    generated = output_file.read_text(encoding="utf-8")
    for snippet in expected_snippets:
        assert snippet in generated
    for excluded in excluded_snippets:
        assert excluded not in generated


def test_xsd_to_pyarrow_cli_fail_missing_output() -> None:
    """xsd_to_pyarrow CLI raises ValidationError when --xsd-file is given without --output."""
    with pytest.raises(ValidationError, match="--output"):
        xsd_to_pyarrow_cli.run(cli_args=["--xsd-file", str(UNIREF_XSD)])


@pytest.mark.parametrize(
    ("bundled", "output_rel", "expected_stale"),
    [
        pytest.param(True, "configured_schema.py", "stale: configured_schema.py", id="bundled-check-stale"),
        pytest.param(
            False,
            "nested/dir/pubmed_level2.py",
            "stale: nested/dir/pubmed_level2.py",
            id="single-file-check-stale",
        ),
    ],
)
def test_xsd_to_pyarrow_cli_fail_stale_check(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    *,
    bundled: bool,
    output_rel: str,
    expected_stale: str,
) -> None:
    """xsd_to_pyarrow CLI --check exits with code 1 and reports stale relative paths."""
    monkeypatch.setattr(xsd_to_pyarrow_cli_module, "REPO_ROOT", tmp_path)
    target = tmp_path / output_rel
    if bundled:
        temp_cfg = SchemaCodegenConfig(
            xsd_file=UNIREF_XSD,
            output=target,
            docstring="Temporary configured schema.",
            xml_level=1,
        )
        monkeypatch.setattr(xsd_to_pyarrow_cli_module, "CONFIGS", (temp_cfg,))
        cli_args = ["--bundled", "--check"]
    else:
        cli_args = [
            "--xsd-file",
            str(PUBMED_XSD),
            "--output",
            str(target),
            "--xml-level",
            "2",
            "--root-tag",
            "PubmedArticleSet",
            "--max-recursion-depth",
            "1",
            "--check",
        ]

    with pytest.raises(SystemExit) as exc_info:
        xsd_to_pyarrow_cli.run(cli_args=cli_args)
    assert exc_info.value.code == 1
    assert not target.exists()
    assert expected_stale in capsys.readouterr().err


@pytest.mark.parametrize(
    ("xsd_file", "output_name"),
    [
        pytest.param(None, "out.py", id="missing-xsd-file"),
        pytest.param(UNIREF_XSD, None, id="missing-output"),
    ],
)
def test_generate_python_schema_fail_missing_single_file_targets(
    tmp_path: Path,
    xsd_file: Path | None,
    output_name: str | None,
) -> None:
    """generate_python_schema raises ValueError if xsd_file or output is None when bundled is False."""
    settings = XsdToPyArrowCliSettings.model_construct(
        bundled=False,
        check=False,
        xsd_file=xsd_file,
        output=tmp_path / output_name if output_name is not None else None,
        xml_level=1,
        xml_tag=None,
        root_tag=None,
        max_recursion_depth=2,
        definitions_file=None,
    )
    with pytest.raises(ValueError, match=r"^xsd_file and output must be set when bundled is False$"):
        generate_python_schema(settings)
