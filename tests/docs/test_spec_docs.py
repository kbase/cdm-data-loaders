"""Tests for converter and pipeline specification documentation rendering and live reference tables."""

from pathlib import Path

import pyarrow as pa
import pytest

from cdm_data_loaders.pipelines.xsv.settings import XsvIngestSettings
from docs_macros.formatting import pyarrow_to_python_type_label
from docs_macros.render import (
    render_converter_spec,
    render_pipeline_spec,
    render_reference_table,
)
from docs_macros.specs.discovery import discover_converter_specs, discover_pipeline_specs
from docs_macros.specs.hierarchy import introspect_preset_overrides
from docs_macros.specs.models import PipelineSpecConfig
from docs_macros.sync import build_generated_docs_plan
from specs._loader.converter_spec import load_cases, load_rules
from specs._loader.pipeline_spec import load_pipeline_cases

pytestmark = pytest.mark.docs


def test_converter_and_pipeline_spec_error_registries_cover_all_specs() -> None:
    """Every converter specification and schema-backed pipeline specification exposes non-empty error classes."""
    converter_specs = discover_converter_specs()
    assert converter_specs
    assert all(cfg.error_classes for cfg in converter_specs.values())

    pipeline_specs = discover_pipeline_specs()
    assert pipeline_specs
    assert all(
        cfg.converter_config.error_classes for cfg in pipeline_specs.values() if cfg.converter_config is not None
    )


@pytest.mark.parametrize("spec_name", sorted(discover_converter_specs()), ids=str)
def test_converter_specification_document_pass_up_to_date(spec_name: str) -> None:
    """Each converter specification stub invokes render_converter_spec and renders all rules, cases, and errors."""
    spec_cfg = discover_converter_specs()[spec_name]
    stub_text = build_generated_docs_plan()[Path(spec_cfg.output.name)]
    assert "render_macros: true" in stub_text
    assert f'render_converter_spec("{spec_name}")' in stub_text

    rules = load_rules(spec_cfg.data_dir / "rules.yaml")
    cases = [case for suite in spec_cfg.suites for case in load_cases(spec_cfg.data_dir / suite)]

    rendered = render_converter_spec(spec_cfg)
    assert f"# {rules.title}" in rendered
    for rule_id in rules.rules:
        assert f"**{rule_id}**" in rendered
        assert f'<a id="{rule_id.lower()}"></a>' in rendered
    for case in cases:
        assert f'<a id="{case.anchor}"></a>' in rendered
    for err_cls in spec_cfg.error_classes:
        assert f"**{err_cls.code}**" in rendered
        assert f"`{err_cls.__name__}`" in rendered


@pytest.mark.parametrize("family_name", sorted(discover_pipeline_specs()), ids=str)
def test_pipeline_specification_document_pass_up_to_date(family_name: str) -> None:
    """Each pipeline specification stub invokes render_pipeline_spec and renders all rules, cases, and errors."""
    spec = discover_pipeline_specs()[family_name]
    stub_text = build_generated_docs_plan()[Path(spec.output_path.name)]
    assert "render_macros: true" in stub_text
    assert f'render_pipeline_spec("{spec.name}")' in stub_text

    catalogue = load_rules(spec.data_dir / "rules.yaml")
    pipeline_cases = load_pipeline_cases(spec.data_dir)
    converter_cases = load_cases(spec.data_dir / "spec") if spec.converter_config is not None else []
    error_classes = spec.converter_config.error_classes if spec.converter_config is not None else ()

    rendered = render_pipeline_spec(spec)
    assert f"# {catalogue.title}" in rendered
    for rule_id in catalogue.rules:
        assert f"**{rule_id}**" in rendered
        assert f'<a id="{rule_id.lower()}"></a>' in rendered
    for pipeline_case in pipeline_cases:
        assert f'<a id="{pipeline_case.anchor}"></a>' in rendered
    for converter_case in converter_cases:
        assert f'<a id="{converter_case.anchor}"></a>' in rendered
    for err_cls in error_classes:
        assert f"**{err_cls.code}**" in rendered
        assert f"`{err_cls.__name__}`" in rendered


def test_render_pipeline_spec_pass_custom_config() -> None:
    """render_pipeline_spec renders a custom PipelineSpecConfig instance."""
    xml_spec = discover_pipeline_specs()["xmltopyarrow"]
    custom_spec = PipelineSpecConfig(
        name="xmltopyarrow",
        data_dir=xml_spec.data_dir,
        output_path=xml_spec.output_path,
        presets=xml_spec.presets,
    )
    rendered = render_pipeline_spec(custom_spec)
    assert "# XML to PyArrow Pipeline Specification" in rendered


@pytest.mark.parametrize(
    ("table_id", "expected_fragments"),
    [
        pytest.param(
            "xsv_config_table",
            ("| `x-delimiter` |", "| `x-has-header-line` |"),
            id="xsv_config_table",
        ),
        pytest.param(
            "column_type_table",
            (
                "| `BIGINT` | `False` | `pa.int64()` | `False` |",
                "| `VARCHAR` | `True` | `pa.string()` | `False` |",
                "| `VARCHAR` | `False` | `pa.string()` | `True` |",
            ),
            id="column_type_table",
        ),
        pytest.param(
            "pyarrow_to_jsonschema_scalar_table",
            (
                "| `pa.int64()` |",
                "| `pa.decimal128(10, 2)` |",
                '| `pa.timestamp("us", tz="UTC")` |',
            ),
            id="pyarrow_to_jsonschema_scalar_table",
        ),
        pytest.param(
            "pyarrow_to_linkml_scalar_table",
            (
                "| `pa.uint8()` | `int` | `integer` | `0` .. `255` |",
                "| `pa.decimal128(10, 2)` | `str` (fixed-point decimal) | `decimal` | — |",
                '| `pa.timestamp("us", tz="UTC")` |',
            ),
            id="pyarrow_to_linkml_scalar_table",
        ),
        pytest.param(
            "presets_table",
            (
                "| `pubmed` | `PubMedXmlToPyArrowSettings` |",
                "| `validate_md5_sidecar` |",
            ),
            id="presets_table",
        ),
    ],
)
def test_render_reference_table_expected_rows(table_id: str, expected_fragments: tuple[str, ...]) -> None:
    """Reference table templates derive expected converter and DuckDB rows live from source mappings."""
    rendered = render_reference_table(table_id)
    for fragment in expected_fragments:
        assert fragment in rendered


@pytest.mark.parametrize(
    ("pipeline_name", "expected_snippets"),
    [
        pytest.param(
            "xmltopyarrow",
            (
                "`PRECOMPUTED_SCHEMAS`",
                "`DEFAULT_FILE_PREPROCESSORS`",
                "`(validate_md5_sidecar,)`",
            ),
            id="xmltopyarrow",
        ),
        pytest.param(
            "xsv",
            (
                "### Preset Pipeline: `uniprot_idmapping` (`UniProtIdMappingSettings`)",
                "| `dataset_name` | Locked `ClassVar` (CLI flag removed) |",
                "| `file_glob` | Overridden field default |",
            ),
            id="xsv",
        ),
    ],
)
def test_render_pipeline_spec_preset_overrides_pass(
    pipeline_name: str,
    expected_snippets: tuple[str, ...],
) -> None:
    """Preset hierarchy tables render public preset bindings, locked ClassVars, and overridden defaults."""
    rendered = render_pipeline_spec(pipeline_name)
    for snippet in expected_snippets:
        assert snippet in rendered


def test_introspect_preset_overrides_pass_added_preset_field() -> None:
    """introspect_preset_overrides emits an 'Added preset field' row for new fields on a preset subclass."""

    class _ExtendedXsvSettings(XsvIngestSettings):
        extra_limit: int = 42

    added_rows = [
        row
        for row in introspect_preset_overrides(XsvIngestSettings, _ExtendedXsvSettings)
        if row.kind == "Added preset field"
    ]
    assert len(added_rows) == 1
    assert added_rows[0].attr_name == "extra_limit"
    assert added_rows[0].preset_val == "`42`"


@pytest.mark.parametrize(
    ("data_type", "expected_label"),
    [
        pytest.param(pa.bool_(), "`bool`", id="bool"),
        pytest.param(pa.int32(), "`int`", id="int32"),
        pytest.param(pa.uint64(), "`int`", id="uint64"),
        pytest.param(pa.float64(), "`float`", id="float64"),
        pytest.param(pa.decimal128(10, 2), "`decimal.Decimal`", id="decimal128"),
        pytest.param(pa.date32(), "`datetime.date`", id="date32"),
        pytest.param(pa.time64("us"), "`datetime.time`", id="time64"),
        pytest.param(pa.timestamp("us", tz="UTC"), "`datetime.datetime` (UTC)", id="timestamp-utc"),
        pytest.param(pa.timestamp("us"), "`datetime.datetime` (naive)", id="timestamp-naive"),
        pytest.param(pa.binary(), "`bytes`", id="binary"),
        pytest.param(pa.string(), "`str`", id="string"),
        pytest.param(pa.list_(pa.string()), "`list[str]`", id="list-str"),
        pytest.param(pa.null(), "`null`", id="fallback-null"),
    ],
)
def test_pyarrow_to_python_type_label_pass_scalar_list_and_fallback_types(
    data_type: pa.DataType,
    expected_label: str,
) -> None:
    """pyarrow_to_python_type_label maps scalar, list, and fallback Arrow DataTypes to Python type labels."""
    assert pyarrow_to_python_type_label(data_type) == expected_label
