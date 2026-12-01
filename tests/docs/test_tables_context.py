"""Tests for ``docs_macros.tables.registry`` and Markdown table rendering."""

from typing import Final

import markdown
import pytest

from cdm_data_loaders.core.pipeline_catalog import discover_pipeline_targets, resolve_pipeline
from cdm_data_loaders.pipelines.xmltopyarrow.pipeline import run_xmltopyarrow_pipeline
from cdm_data_loaders.pipelines.xmltopyarrow.settings import XmlToPyArrowSettings
from docs_macros.render import render_reference_table
from docs_macros.tables.pipeline_tables import XMLTOPYARROW_SETTINGS_CLASSES
from docs_macros.tables.registry import TABLE_TEMPLATE_REGISTRY

pytestmark = pytest.mark.docs

MIN_MARKDOWN_TABLE_LINES: Final[int] = 3


@pytest.mark.parametrize("table_id", sorted(TABLE_TEMPLATE_REGISTRY), ids=str)
def test_render_reference_table_all_registered_tables_pass(table_id: str) -> None:
    """Verify every registered reference table in TABLE_TEMPLATE_REGISTRY renders an HTML Markdown table."""
    rendered = render_reference_table(table_id)
    lines = rendered.splitlines()
    assert len(lines) >= MIN_MARKDOWN_TABLE_LINES
    assert lines[0].startswith("| ")
    assert lines[1].startswith("| ")
    assert "||" not in lines[1]
    assert "<table>" in markdown.markdown(rendered, extensions=["tables"])


def test_xmltopyarrow_settings_classes_matches_registered_presets() -> None:
    """Verify XMLTOPYARROW_SETTINGS_CLASSES includes XmlToPyArrowSettings and every registered preset."""
    expected_classes = {
        XmlToPyArrowSettings,
        *(
            resolved.settings_cls
            for cli_name in discover_pipeline_targets()
            if (resolved := resolve_pipeline(cli_name)).pipeline_fn is run_xmltopyarrow_pipeline
            and resolved.settings_cls is not None
        ),
    }
    assert len(XMLTOPYARROW_SETTINGS_CLASSES) == len(set(XMLTOPYARROW_SETTINGS_CLASSES))
    assert set(XMLTOPYARROW_SETTINGS_CLASSES) == expected_classes
