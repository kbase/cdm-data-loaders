"""Unit tests for ``cdm_data_loaders.core.schema_loading``."""

import json
from pathlib import Path
from typing import Final

import pyarrow as pa
import pytest

from cdm_data_loaders.core.schema_loading import load_pyarrow_schema, load_pyarrow_schemas
from cdm_data_loaders.schemas.uniprot.idmapping.schema import ID_MAPPING_SCHEMA
from tests.helpers.iceberg_catalog import CUSTOM_FILE_SCHEMA, SAMPLE_JSON_ARROW_SCHEMA

BLANK_DESC_JSON_ARROW_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field(
            "id",
            pa.string(),
            nullable=True,
            metadata={"jsonschema_type": "string"},
        )
    ],
)


def write_schema_source_fixtures(tmp_path: Path) -> dict[str, Path]:
    """Write temporary Python and JSON schema source files for ``load_pyarrow_schema`` tests."""
    py_file = tmp_path / "custom_schemas.py"
    py_file.write_text(
        "import pyarrow as pa\n"
        "SCHEMA = pa.schema([pa.field('id', pa.int64(), metadata={'comment': 'File ID'})], metadata={'comment': 'File table'})\n"
        "SCHEMAS = {'alpha': SCHEMA}\n"
        "BAD_MAP = {'alpha': 123}\n"
        "NOT_A_SCHEMA = 42\n",
        encoding="utf-8",
    )
    json_file = tmp_path / "sample.schema.json"
    json_file.write_text(
        json.dumps(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "description": "JSON Schema table description",
                "properties": {
                    "gene_id": {"type": "string", "description": "Gene identifier"},
                },
                "required": ["gene_id"],
            }
        ),
        encoding="utf-8",
    )
    blank_desc_json = tmp_path / "blank_desc.json"
    blank_desc_json.write_text(
        json.dumps(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "description": "   ",
                "properties": {"id": {"type": "string"}},
            }
        ),
        encoding="utf-8",
    )
    bad_json = tmp_path / "list_root.json"
    bad_json.write_text("[1, 2, 3]", encoding="utf-8")
    empty_mod = tmp_path / "empty_mod.py"
    empty_mod.write_text("X = 1\n", encoding="utf-8")
    return {
        "py_file": py_file,
        "json_file": json_file,
        "blank_desc_json": blank_desc_json,
        "bad_json": bad_json,
        "empty_mod": empty_mod,
    }


@pytest.mark.parametrize(
    ("source_kind", "schema_key", "expected_schema"),
    [
        pytest.param("dotted_attr", None, ID_MAPPING_SCHEMA, id="dotted-module-attr"),
        pytest.param("dotted_registry", "id_mapping", ID_MAPPING_SCHEMA, id="dotted-module-registry"),
        pytest.param("py_file", None, CUSTOM_FILE_SCHEMA, id="py-file-default-schema"),
        pytest.param("py_file", "alpha", CUSTOM_FILE_SCHEMA, id="py-file-keyed-mapping"),
        pytest.param("json_file", None, SAMPLE_JSON_ARROW_SCHEMA, id="json-schema-file"),
        pytest.param("blank_desc_json", None, BLANK_DESC_JSON_ARROW_SCHEMA, id="json-schema-blank-description"),
    ],
)
def test_load_pyarrow_schema_pass_sources(
    tmp_path: Path,
    source_kind: str,
    schema_key: str | None,
    expected_schema: pa.Schema,
) -> None:
    """Load dotted modules, registries, local ``.py`` files, and JSON Schemas."""
    fixtures = write_schema_source_fixtures(tmp_path)
    source_map = {
        "dotted_attr": "cdm_data_loaders.schemas.uniprot.idmapping.schema:ID_MAPPING_SCHEMA",
        "dotted_registry": "cdm_data_loaders.datasets.uniprot.idmapping:UNIPROT_IDMAPPING_OUTPUT_SCHEMAS",
        "py_file": str(fixtures["py_file"]),
        "json_file": str(fixtures["json_file"]),
        "blank_desc_json": str(fixtures["blank_desc_json"]),
    }
    loaded = load_pyarrow_schema(source_map[source_kind], schema_key=schema_key)
    assert loaded.equals(expected_schema, check_metadata=True)


@pytest.mark.parametrize(
    ("source_template", "schema_key", "error_type", "match"),
    [
        pytest.param("{py_file}:MISSING_ATTR", None, ValueError, "has no attribute", id="missing-module-attr"),
        pytest.param(
            "{py_file}:SCHEMA",
            "alpha",
            ValueError,
            r"already a single pyarrow\.Schema",
            id="schema-key-on-single-schema",
        ),
        pytest.param(
            "{py_file}:NOT_A_SCHEMA",
            None,
            TypeError,
            r"must be a pyarrow\.Schema",
            id="non-schema-attribute",
        ),
        pytest.param("{py_file}:SCHEMAS", None, ValueError, "pass schema_key", id="mapping-missing-schema-key"),
        pytest.param("{py_file}:SCHEMAS", "missing", ValueError, "not found", id="mapping-unknown-schema-key"),
        pytest.param(
            "{py_file}:BAD_MAP",
            "alpha",
            TypeError,
            r"must be a pyarrow\.Schema",
            id="mapping-non-schema-value",
        ),
        pytest.param(
            "{empty_mod}",
            "alpha",
            ValueError,
            "neither 'OUTPUT_SCHEMAS' nor 'SCHEMAS'",
            id="module-missing-schema-mappings",
        ),
        pytest.param("{empty_mod}", None, ValueError, "no default 'SCHEMA'", id="module-missing-default-schema"),
        pytest.param(
            "{json_file}",
            "alpha",
            ValueError,
            "not supported when loading JSON Schema",
            id="json-schema-with-schema-key",
        ),
        pytest.param("{bad_json}", None, TypeError, "JSON object at root", id="json-schema-list-root"),
        pytest.param(
            r"C:\nonexistent\windows_schema.py",
            None,
            FileNotFoundError,
            r"windows_schema\.py",
            id="nonexistent-windows-path",
        ),
    ],
)
def test_load_pyarrow_schema_fail_invalid_sources(
    tmp_path: Path,
    source_template: str,
    schema_key: str | None,
    error_type: type[Exception],
    match: str,
) -> None:
    """Reject missing attributes, invalid schema objects, and malformed files."""
    fixtures = write_schema_source_fixtures(tmp_path)
    schema_source = source_template.format(**fixtures)
    with pytest.raises(error_type, match=match):
        load_pyarrow_schema(schema_source, schema_key=schema_key)


@pytest.mark.parametrize(
    ("source_kind", "schema_key", "expected_keys"),
    [
        pytest.param("uniprot_registry", None, ["raw_id_mapping", "id_mapping"], id="explicit-registry"),
        pytest.param(
            "gtdb_module",
            None,
            ["gtdb_metadata", "gtdb_taxonomy", "gtdb_vs_ncbi", "ncbi_vs_gtdb"],
            id="module-output-schemas",
        ),
        pytest.param("gtdb_module", "gtdb_taxonomy", ["gtdb_taxonomy"], id="module-filtered-key"),
        pytest.param("py_file", None, ["alpha"], id="py-file-schemas"),
    ],
)
def test_load_pyarrow_schemas_pass(
    tmp_path: Path,
    source_kind: str,
    schema_key: str | None,
    expected_keys: list[str],
) -> None:
    """Load ArrowSchemaRegistry and mapping attributes with optional ``schema_key`` filtering."""
    fixtures = write_schema_source_fixtures(tmp_path)
    source_map = {
        "uniprot_registry": "cdm_data_loaders.datasets.uniprot.idmapping:UNIPROT_IDMAPPING_OUTPUT_SCHEMAS",
        "gtdb_module": "cdm_data_loaders.datasets.gtdb.hooks",
        "py_file": str(fixtures["py_file"]),
    }
    loaded = load_pyarrow_schemas(source_map[source_kind], schema_key=schema_key)
    assert list(loaded) == expected_keys
    assert all(isinstance(val, pa.Schema) for val in loaded.values())


@pytest.mark.parametrize(
    ("source_kind", "error_type", "match"),
    [
        pytest.param("json_file", ValueError, "pass --table", id="json-file-rejected"),
        pytest.param("single_attr", TypeError, "single pyarrow.Schema", id="single-schema-attr-rejected"),
        pytest.param("single_module", ValueError, "single 'SCHEMA'", id="single-schema-module-rejected"),
        pytest.param("empty_mod", ValueError, "neither 'OUTPUT_SCHEMAS' nor 'SCHEMAS'", id="empty-module-rejected"),
        pytest.param("non_mapping", TypeError, "must be an ArrowSchemaRegistry or Mapping", id="non-mapping-attr"),
        pytest.param("empty_map", ValueError, "contains no schemas", id="empty-mapping"),
        pytest.param("dotted_key", ValueError, "without '.'", id="dotted-key-rejected"),
        pytest.param("bad_map", TypeError, r"must be a pyarrow\.Schema", id="non-schema-mapping-value"),
    ],
)
def test_load_pyarrow_schemas_fail(
    tmp_path: Path,
    source_kind: str,
    error_type: type[Exception],
    match: str,
) -> None:
    """Reject single schemas, JSON Schemas, empty mappings, and invalid entries."""
    fixtures = write_schema_source_fixtures(tmp_path)
    extra_file = tmp_path / "extra_schemas.py"
    extra_file.write_text(
        "import pyarrow as pa\n"
        "SCHEMA = pa.schema([pa.field('id', pa.int64())])\n"
        "EMPTY_MAP = {}\n"
        "DOTTED_MAP = {'ns.tbl': SCHEMA}\n",
        encoding="utf-8",
    )
    single_mod = tmp_path / "single_only.py"
    single_mod.write_text(
        "import pyarrow as pa\nSCHEMA = pa.schema([pa.field('id', pa.int64())])\n",
        encoding="utf-8",
    )
    source_map = {
        "json_file": str(fixtures["json_file"]),
        "single_attr": f"{fixtures['py_file']}:SCHEMA",
        "single_module": str(single_mod),
        "empty_mod": str(fixtures["empty_mod"]),
        "non_mapping": f"{fixtures['py_file']}:NOT_A_SCHEMA",
        "empty_map": f"{extra_file}:EMPTY_MAP",
        "dotted_key": f"{extra_file}:DOTTED_MAP",
        "bad_map": f"{fixtures['py_file']}:BAD_MAP",
    }
    with pytest.raises(error_type, match=match):
        load_pyarrow_schemas(source_map[source_kind])
