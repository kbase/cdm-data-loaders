"""Unit and integration tests for cdm_data_loaders.cli.polaris_schema_definitions."""

import json
import logging
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Final
from unittest.mock import patch

import dlt
import pyarrow as pa
import pyiceberg.catalog as pyiceberg_catalog
import pytest
from pydantic import ValidationError
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType
from pyiceberg.utils.config import Config

from cdm_data_loaders.cli.polaris_schema_definitions import (
    PolarisSchemaDefinitionsSettings,
    load_pyarrow_schema,
    load_pyarrow_schemas,
    run_from_settings,
)
from cdm_data_loaders.cli.polaris_schema_definitions import (
    main as cli_main,
)
from cdm_data_loaders.core.registry import ArrowSchemaRegistry
from cdm_data_loaders.datasets.gtdb.hooks import OUTPUT_SCHEMAS as GTDB_OUTPUT_SCHEMAS
from cdm_data_loaders.schemas.uniprot.idmapping.schema import ID_MAPPING_SCHEMA
from cdm_data_loaders.utils.iceberg.catalog import PolarisCatalogConfig, connect_polaris_catalog
from cdm_data_loaders.utils.iceberg.cleanup import install_iceberg_catalog_cleanup
from cdm_data_loaders.utils.iceberg.schema_sync import (
    DefinitionSyncOptions,
    SchemaDefinitionsReport,
    apply_namespace_schema_definitions,
    apply_schema_definitions,
    apply_schema_definitions_to_table,
    extract_metadata_definition,
    plan_schema_definitions,
    prepare_arrow_schema_for_iceberg,
)
from tests.helpers.dlt_isolation import isolated_dlt_config

CATALOG_NAME: Final[str] = "polaristest"
NAMESPACE: Final[str] = "bio_ns"


class _IcebergDocCollector:
    """Collect ``{canonical_column_path: doc}`` across all ``NestedField`` nodes in an Iceberg ``Schema``."""

    def __init__(self, schema: Schema) -> None:
        self._schema = schema
        self.docs: dict[str, str | None] = {}

    def collect(self) -> dict[str, str | None]:
        for field_id in sorted(self._schema.field_ids):
            col_name = self._schema.find_column_name(field_id)
            field = self._schema.find_field(field_id)
            if col_name is not None and field.doc is not None:
                self.docs[col_name] = field.doc
        return self.docs


def collect_iceberg_docs(schema: Schema) -> dict[str, str | None]:
    """Return all non-None ``NestedField.doc`` entries keyed by canonical Iceberg column path."""
    return _IcebergDocCollector(schema).collect()


@pytest.fixture
def polaris_like_catalog(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Generator[Catalog]:
    """Provide an isolated PyIceberg catalog with namespace ``bio_ns`` configured via PyIceberg env vars."""
    db_path = tmp_path / "polaris_meta.db"
    warehouse_dir = tmp_path / "warehouse"
    warehouse_dir.mkdir()
    monkeypatch.setenv(f"PYICEBERG_CATALOG__{CATALOG_NAME.upper()}__TYPE", "sql")
    monkeypatch.setenv(f"PYICEBERG_CATALOG__{CATALOG_NAME.upper()}__URI", f"sqlite:///{db_path.as_posix()}")
    monkeypatch.setenv(f"PYICEBERG_CATALOG__{CATALOG_NAME.upper()}__WAREHOUSE", f"file://{warehouse_dir.as_posix()}")
    monkeypatch.setattr(pyiceberg_catalog, "_ENV_CONFIG", Config())

    with load_catalog(CATALOG_NAME) as catalog:
        catalog.create_namespace(NAMESPACE)
        yield catalog


DEEP_ARROW_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field("recordId", pa.int64(), nullable=False, metadata={"comment": "Primary record ID"}),
        pa.field(
            "status_code",
            pa.dictionary(pa.int8(), pa.string()),
            nullable=True,
            metadata={"description": "Dictionary-encoded status"},
        ),
        pa.field(
            "organism",
            pa.struct(
                [
                    pa.field("taxonId", pa.int64(), nullable=False, metadata={"comment": "NCBI taxonomy ID"}),
                    pa.field(
                        "lineage",
                        pa.struct(
                            [
                                pa.field("kingdom", pa.string(), metadata={"doc": "Taxonomic kingdom"}),
                                pa.field(
                                    "ranks",
                                    pa.list_(pa.field("item", pa.string(), metadata={"comment": "Rank item slot"})),
                                    metadata={"comment": "Ordered rank names"},
                                ),
                            ]
                        ),
                        metadata={"comment": "Lineage details"},
                    ),
                ]
            ),
            nullable=False,
            metadata={"comment": "Source organism"},
        ),
        pa.field(
            "features",
            pa.list_(
                pa.field(
                    "item",
                    pa.struct(
                        [
                            pa.field("kind", pa.string(), nullable=False, metadata={"comment": "Feature type"}),
                            pa.field(
                                "qualifiers",
                                pa.map_(
                                    pa.field("key", pa.string(), nullable=False, metadata={"comment": "Qualifier key"}),
                                    pa.field(
                                        "value",
                                        pa.struct(
                                            [
                                                pa.field(
                                                    "score",
                                                    pa.float64(),
                                                    metadata={"comment": "Qualifier confidence"},
                                                ),
                                            ]
                                        ),
                                        metadata={"comment": "Qualifier value slot"},
                                    ),
                                ),
                                metadata={"comment": "Qualifier map"},
                            ),
                        ]
                    ),
                    metadata={"comment": "Feature element slot"},
                )
            ),
            metadata={"comment": "Sequence features"},
        ),
        pa.field(
            "matrix",
            pa.large_list(
                pa.field(
                    "outer_item",
                    pa.list_(
                        pa.field(
                            "inner_item",
                            pa.struct([pa.field("cell", pa.int64(), metadata={"comment": "Matrix cell value"})]),
                            metadata={"comment": "Inner list slot"},
                        )
                    ),
                    metadata={"comment": "Outer list slot"},
                )
            ),
            metadata={"comment": "2D struct matrix"},
        ),
    ],
    metadata={"comment": "Curated biological entries"},
)


@pytest.mark.parametrize(
    ("metadata", "keys", "expected"),
    [
        (None, ("doc", "comment"), None),
        ({}, ("doc", "comment"), None),
        ({b"xsd_type": b"xs:string"}, ("doc", "comment"), None),
        ({b"doc": b"   ", b"comment": b"Fallback comment"}, ("doc", "comment"), "Fallback comment"),
        ({b"comment": b"From comment", b"doc": b"From doc"}, ("doc", "comment"), "From doc"),
        ({b"comment": b"From comment", b"doc": b"From doc"}, (b"comment", b"doc"), "From comment"),
        ({b"description": b"From description"}, ("doc", "comment", "description"), "From description"),
    ],
    ids=[
        "none_meta",
        "empty_meta",
        "other_key_only",
        "blank_skipped",
        "doc_priority",
        "comment_priority",
        "description_fallback",
    ],
)
def test_extract_metadata_definition_cases(
    metadata: dict[bytes, bytes] | None,
    keys: tuple[bytes | str, ...],
    expected: str | None,
) -> None:
    """extract_metadata_definition respects key priority and skips missing or whitespace-only entries."""
    assert extract_metadata_definition(metadata, keys) == expected


@pytest.mark.parametrize(
    ("invalid_keys", "match"),
    [
        ((), "at least one key"),
        (("   ",), "must not be empty"),
        ("doc", "Input should be a valid tuple"),
    ],
    ids=["empty_sequence", "blank_key", "bare_string"],
)
def test_definition_sync_options_invalid_metadata_keys_raise(invalid_keys: object, match: str) -> None:
    """DefinitionSyncOptions rejects empty, blank, or non-sequence metadata_keys."""
    with pytest.raises(ValidationError, match=match):
        DefinitionSyncOptions.model_validate({"metadata_keys": invalid_keys})


@pytest.mark.parametrize(
    ("config", "expected_kwargs"),
    [
        (
            PolarisCatalogConfig(catalog="polaris"),
            {},
        ),
        (
            PolarisCatalogConfig(
                catalog="polaris",
                uri="http://polaris:8181/api/catalog",
                warehouse="tenant_refdata",
                credential="cid:secret",
                scope="PRINCIPAL_ROLE:ALL",
                properties={"header.X-Iceberg-Access-Delegation": "vended-credentials"},
            ),
            {
                "header.X-Iceberg-Access-Delegation": "vended-credentials",
                "uri": "http://polaris:8181/api/catalog",
                "warehouse": "tenant_refdata",
                "credential": "cid:secret",
                "scope": "PRINCIPAL_ROLE:ALL",
                "type": "rest",
            },
        ),
        (
            PolarisCatalogConfig.model_validate(
                {
                    "catalog": "custom",
                    "uri": "https://polaris.example.org/api/catalog",
                    "token": "tok-123",
                    "properties": {"type": "rest"},
                }
            ),
            {
                "type": "rest",
                "uri": "https://polaris.example.org/api/catalog",
                "token": "tok-123",
            },
        ),
    ],
    ids=["yaml_defaults_only", "http_rest_with_oauth", "https_with_bearer_token"],
)
def test_polaris_catalog_config_to_load_catalog_kwargs(
    config: PolarisCatalogConfig,
    expected_kwargs: dict[str, str],
) -> None:
    """PolarisCatalogConfig builds PyIceberg load_catalog overrides and infers type='rest' for HTTP(S) URIs."""
    assert config.to_load_catalog_kwargs() == expected_kwargs


def test_apply_schema_definitions_recursive_and_idempotent_on_dlt_loaded_table(
    tmp_path: Path,
    polaris_like_catalog: Catalog,
) -> None:
    """apply_schema_definitions populates table comment and nested docs after dlt Iceberg load, and is idempotent on re-run."""
    warehouse_dir = tmp_path / "warehouse"
    db_path = tmp_path / "polaris_meta.db"
    dlt_cfg: dict[str, Any] = {
        "destination": {"filesystem": {"bucket_url": warehouse_dir.as_posix()}},
        "iceberg_catalog": {
            "iceberg_catalog_name": CATALOG_NAME,
            "iceberg_catalog_type": "sql",
            "iceberg_catalog_config": {
                "type": "sql",
                "uri": f"sqlite:///{db_path.as_posix()}",
                "warehouse": f"file://{warehouse_dir.as_posix()}",
            },
        },
    }
    rows = [
        {
            "recordId": 1,
            "status_code": "active",
            "organism": {"taxonId": 9606, "lineage": {"kingdom": "Metazoa", "ranks": ["Eukaryota", "Chordata"]}},
            "features": [{"kind": "domain", "qualifiers": [("pfam", {"score": 0.99})]}],
            "matrix": [[{"cell": 42}]],
        }
    ]
    arrow_input = pa.Table.from_pylist(rows, schema=DEEP_ARROW_SCHEMA)

    install_iceberg_catalog_cleanup()
    with isolated_dlt_config(config=dlt_cfg):
        pipeline = dlt.pipeline(
            pipeline_name="polaris_defs_pipe",
            destination="filesystem",
            dataset_name=NAMESPACE,
            pipelines_dir=(tmp_path / "pipelines").as_posix(),
        )
        load_info = pipeline.run(
            dlt.resource(arrow_input, name="entries"),
            loader_file_format="parquet",
            table_format="iceberg",
        )
        assert not load_info.has_failed_jobs

    table_id = (NAMESPACE, "entries")
    before_table = polaris_like_catalog.load_table(table_id)
    # dlt drops pa.Schema.metadata and b"comment" field metadata when creating the Iceberg table
    assert "comment" not in before_table.properties
    # Only the single b"doc" field survived initial table creation
    assert collect_iceberg_docs(before_table.schema()) == {"organism.lineage.kingdom": "Taxonomic kingdom"}

    # Dry run computes full diff without mutating the catalog
    dry_report = apply_schema_definitions(
        polaris_like_catalog,
        table_id,
        DEEP_ARROW_SCHEMA,
        options=DefinitionSyncOptions(dry_run=True),
    )
    assert dry_report.dry_run is True
    assert dry_report.table_comment_applied == "Curated biological entries"
    assert dry_report.unchanged_fields == ("organism.lineage.kingdom",)
    assert "comment" not in polaris_like_catalog.load_table(table_id).properties

    # Real run commits table comment and all nested struct field docs (matching snake_case root record_id)
    report = apply_schema_definitions(polaris_like_catalog, table_id, DEEP_ARROW_SCHEMA)
    expected_updated = {
        "record_id": "Primary record ID",
        "status_code": "Dictionary-encoded status",
        "organism": "Source organism",
        "organism.taxonId": "NCBI taxonomy ID",
        "organism.lineage": "Lineage details",
        "organism.lineage.ranks": "Ordered rank names",
        "features": "Sequence features",
        "features.element.kind": "Feature type",
        "features.element.qualifiers": "Qualifier map",
        "features.element.qualifiers.value.score": "Qualifier confidence",
        "matrix": "2D struct matrix",
        "matrix.element.element.cell": "Matrix cell value",
    }
    assert report == SchemaDefinitionsReport(
        table_identifier=table_id,
        dry_run=False,
        table_comment_applied="Curated biological entries",
        table_comment_unchanged=False,
        updated_fields=expected_updated,
        unchanged_fields=("organism.lineage.kingdom",),
        unmatched_arrow_fields=(),
        skipped_non_struct_fields={
            "organism.lineage.ranks.item": "Rank item slot",
            "features.item": "Feature element slot",
            "features.item.qualifiers.key": "Qualifier key",
            "features.item.qualifiers.value": "Qualifier value slot",
            "matrix.outer_item": "Outer list slot",
            "matrix.outer_item.inner_item": "Inner list slot",
        },
    )

    refreshed = polaris_like_catalog.load_table(table_id)
    assert refreshed.properties["comment"] == "Curated biological entries"
    assert collect_iceberg_docs(refreshed.schema()) == {
        **expected_updated,
        "organism.lineage.kingdom": "Taxonomic kingdom",
    }

    # Re-running with identical definitions makes no further changes
    second_report = apply_schema_definitions(polaris_like_catalog, table_id, DEEP_ARROW_SCHEMA)
    assert second_report.table_comment_applied is None
    assert second_report.table_comment_unchanged is True
    assert second_report.updated_fields == {}
    assert set(second_report.unchanged_fields) == set(expected_updated) | {"organism.lineage.kingdom"}


MISMATCHED_UNMATCHED_FIELDS: Final[tuple[str, ...]] = (
    "fooBar",
    "FooBar",
    "payload_struct.inner_a",
    "payload_list.item.inner_item.inner_b",
    "payload_map.value.value.inner_c",
    "extra_col",
)
CUSTOM_FILE_SCHEMA: Final[pa.Schema] = pa.schema(
    [pa.field("id", pa.int64(), metadata={"comment": "File ID"})],
    metadata={"comment": "File table"},
)
SAMPLE_JSON_ARROW_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field(
            "gene_id",
            pa.string(),
            nullable=False,
            metadata={"comment": "Gene identifier", "jsonschema_type": "string"},
        )
    ],
    metadata={"comment": "JSON Schema table description"},
)


def build_mismatched_schemas() -> tuple[Schema, pa.Schema]:
    """Build paired Iceberg and PyArrow schemas with unmatched fields and flattened containers."""
    iceberg_schema = Schema(
        NestedField(1, "foo_bar", StringType(), required=False),
        NestedField(2, "payload_struct", StringType(), required=False),
        NestedField(3, "payload_list", StringType(), required=False),
        NestedField(4, "payload_map", StringType(), required=False),
    )
    arrow_schema = pa.schema(
        [
            # two distinct Arrow columns that both snake_case-normalize to 'foo_bar' are ambiguous
            pa.field("fooBar", pa.string(), metadata={"comment": "Camel foo bar"}),
            pa.field("FooBar", pa.string(), metadata={"comment": "Pascal foo bar"}),
            # container columns flattened to StringType in Iceberg
            pa.field(
                "payload_struct",
                pa.struct([pa.field("inner_a", pa.int64(), metadata={"comment": "Inner A"})]),
                metadata={"comment": "JSON serialized struct"},
            ),
            pa.field(
                "payload_list",
                pa.list_(
                    pa.field(
                        "item",
                        pa.list_(pa.field("inner_item", pa.struct([pa.field("inner_b", pa.int64())]))),
                    )
                ),
                metadata={"comment": "JSON serialized list"},
            ),
            pa.field(
                "payload_map",
                pa.map_(
                    pa.field(
                        "key",
                        pa.struct(
                            [
                                pa.field("k_id", pa.string(), metadata={"comment": "Key struct id"}),
                                pa.field(
                                    "k_tags",
                                    pa.list_(pa.field("item", pa.string(), metadata={"comment": "Key tag item"})),
                                ),
                                pa.field(
                                    "k_attrs",
                                    pa.map_(
                                        pa.field(
                                            "key", pa.string(), nullable=False, metadata={"comment": "Nested key"}
                                        ),
                                        pa.field("value", pa.string(), metadata={"comment": "Nested val"}),
                                    ),
                                ),
                            ]
                        ),
                        nullable=False,
                    ),
                    pa.field(
                        "value",
                        pa.map_(
                            pa.field("key", pa.string(), nullable=False),
                            pa.field("value", pa.struct([pa.field("inner_c", pa.int64())])),
                        ),
                    ),
                ),
                metadata={"comment": "JSON serialized map"},
            ),
            pa.field("extra_col", pa.int64(), metadata={"comment": "Not in Iceberg"}),
        ]
    )
    return iceberg_schema, arrow_schema


def test_plan_schema_definitions_pass_unmatched_fields_and_container_mismatches() -> None:
    """plan_schema_definitions reports unmatched fields, ambiguous roots, and non-struct map key slots."""
    iceberg_schema, arrow_schema = build_mismatched_schemas()
    plan = plan_schema_definitions(
        arrow_schema,
        iceberg_schema,
        DefinitionSyncOptions(table_description="Explicit table override"),
    )
    assert plan.table_comment == "Explicit table override"
    assert plan.skipped_non_struct_fields == {
        "payload_map.key.k_id": "Key struct id",
        "payload_map.key.k_tags.item": "Key tag item",
        "payload_map.key.k_attrs.key": "Nested key",
        "payload_map.key.k_attrs.value": "Nested val",
    }
    assert plan.unmatched_arrow_fields == MISMATCHED_UNMATCHED_FIELDS


def test_apply_schema_definitions_to_table_fail_strict_unmatched_fields(
    polaris_like_catalog: Catalog,
) -> None:
    """apply_schema_definitions_to_table raises ValueError in strict mode when PyArrow fields are unmatched."""
    iceberg_schema, arrow_schema = build_mismatched_schemas()
    table = polaris_like_catalog.create_table((NAMESPACE, "mismatched"), schema=iceberg_schema)
    with pytest.raises(ValueError, match="Unmatched PyArrow field"):
        apply_schema_definitions_to_table(table, arrow_schema, DefinitionSyncOptions(strict=True))


def test_apply_schema_definitions_to_table_pass_non_strict_unmatched_fields(
    polaris_like_catalog: Catalog,
) -> None:
    """apply_schema_definitions_to_table applies matched container docs and reports unmatched fields in non-strict mode."""
    iceberg_schema, arrow_schema = build_mismatched_schemas()
    table = polaris_like_catalog.create_table((NAMESPACE, "mismatched"), schema=iceberg_schema)
    non_strict_report = apply_schema_definitions_to_table(
        table,
        arrow_schema,
        DefinitionSyncOptions(table_description="Explicit table override", strict=False),
    )
    assert non_strict_report.table_comment_applied == "Explicit table override"
    assert non_strict_report.updated_fields == {
        "payload_struct": "JSON serialized struct",
        "payload_list": "JSON serialized list",
        "payload_map": "JSON serialized map",
    }
    assert non_strict_report.unmatched_arrow_fields == MISMATCHED_UNMATCHED_FIELDS


def test_normalize_root_names_disabled_skips_snake_case_fallback() -> None:
    """Disabling normalize_root_names requires exact root column name matches."""
    iceberg_schema = Schema(NestedField(1, "record_id", LongType(), required=True))
    arrow_schema = pa.schema([pa.field("recordId", pa.int64(), nullable=False, metadata={"comment": "ID"})])

    plan = plan_schema_definitions(arrow_schema, iceberg_schema, DefinitionSyncOptions(normalize_root_names=False))
    assert plan.field_docs == {}
    assert plan.unmatched_arrow_fields == ("recordId",)


def write_schema_source_fixtures(tmp_path: Path) -> dict[str, Path]:
    """Write temporary Python and JSON schema source files for load_pyarrow_schema tests."""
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
    bad_json = tmp_path / "list_root.json"
    bad_json.write_text("[1, 2, 3]", encoding="utf-8")
    empty_mod = tmp_path / "empty_mod.py"
    empty_mod.write_text("X = 1\n", encoding="utf-8")
    return {"py_file": py_file, "json_file": json_file, "bad_json": bad_json, "empty_mod": empty_mod}


@pytest.mark.parametrize(
    ("source_kind", "schema_key", "expected_schema"),
    [
        pytest.param("dotted_attr", None, ID_MAPPING_SCHEMA, id="dotted-module-attr"),
        pytest.param("dotted_registry", "id_mapping", ID_MAPPING_SCHEMA, id="dotted-module-registry"),
        pytest.param("py_file", None, CUSTOM_FILE_SCHEMA, id="py-file-default-schema"),
        pytest.param("py_file", "alpha", CUSTOM_FILE_SCHEMA, id="py-file-keyed-mapping"),
        pytest.param("json_file", None, SAMPLE_JSON_ARROW_SCHEMA, id="json-schema-file"),
    ],
)
def test_load_pyarrow_schema_pass_sources(
    tmp_path: Path,
    source_kind: str,
    schema_key: str | None,
    expected_schema: pa.Schema,
) -> None:
    """load_pyarrow_schema loads dotted modules, registries, local .py files, and JSON Schemas."""
    fixtures = write_schema_source_fixtures(tmp_path)
    source_map = {
        "dotted_attr": "cdm_data_loaders.schemas.uniprot.idmapping.schema:ID_MAPPING_SCHEMA",
        "dotted_registry": "cdm_data_loaders.datasets.uniprot.idmapping:UNIPROT_IDMAPPING_OUTPUT_SCHEMAS",
        "py_file": str(fixtures["py_file"]),
        "json_file": str(fixtures["json_file"]),
    }
    loaded = load_pyarrow_schema(source_map[source_kind], schema_key=schema_key)
    assert loaded.equals(expected_schema, check_metadata=True)


@pytest.mark.parametrize(
    ("source_kind", "field_name", "expected_definition"),
    [
        pytest.param("dotted_attr", None, "Standardised mapping data from UniProt", id="dotted-module-table"),
        pytest.param("py_file", None, "File table", id="py-file-table"),
        pytest.param("json_file", None, "JSON Schema table description", id="json-schema-table"),
        pytest.param("json_file", "gene_id", "Gene identifier", id="json-schema-field"),
    ],
)
def test_extract_metadata_definition_pass(
    tmp_path: Path,
    source_kind: str,
    field_name: str | None,
    expected_definition: str,
) -> None:
    """extract_metadata_definition extracts table and field definitions from loaded PyArrow schemas."""
    fixtures = write_schema_source_fixtures(tmp_path)
    source_map = {
        "dotted_attr": "cdm_data_loaders.schemas.uniprot.idmapping.schema:ID_MAPPING_SCHEMA",
        "py_file": str(fixtures["py_file"]),
        "json_file": str(fixtures["json_file"]),
    }
    loaded = load_pyarrow_schema(source_map[source_kind])
    target_metadata = loaded.field(field_name).metadata if field_name is not None else loaded.metadata
    assert extract_metadata_definition(target_metadata) == expected_definition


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
    """load_pyarrow_schema rejects missing attributes, invalid schema objects, and malformed files."""
    fixtures = write_schema_source_fixtures(tmp_path)
    schema_source = source_template.format(**fixtures)
    with pytest.raises(error_type, match=match):
        load_pyarrow_schema(schema_source, schema_key=schema_key)


@pytest.mark.parametrize(
    "dry_run",
    [
        pytest.param(False, id="apply"),
        pytest.param(True, id="dry-run"),
    ],
)
def test_cli_main_applies_definitions_and_prints_json_report(
    polaris_like_catalog: Catalog,
    capsys: pytest.CaptureFixture[str],
    *,
    dry_run: bool,
) -> None:
    """CLI main() connects via connect_polaris_catalog, applies or plans definitions, and prints the JSON report."""
    polaris_like_catalog.create_table(
        (NAMESPACE, "id_mapping"),
        schema=Schema(
            NestedField(1, "uniprot_id", StringType(), required=True),
            NestedField(2, "db_reference", StringType(), required=True),
            NestedField(3, "source", StringType(), required=True),
        ),
    )

    argv = [
        "--catalog",
        CATALOG_NAME,
        "--table",
        f"{NAMESPACE}.id_mapping",
        "--schema-source",
        "cdm_data_loaders.datasets.uniprot.idmapping:UNIPROT_IDMAPPING_OUTPUT_SCHEMAS",
        "--schema-key",
        "id_mapping",
    ]
    if dry_run:
        argv.append("--dry-run")

    exit_code = cli_main(argv)
    assert exit_code == 0

    captured = capsys.readouterr()
    parsed_stdout = json.loads(captured.out[captured.out.index("{\n") :])
    assert parsed_stdout["dry_run"] is dry_run
    assert parsed_stdout["table_comment_applied"] == "Standardised mapping data from UniProt"
    assert parsed_stdout["updated_fields"] == {
        "uniprot_id": "Standardised identifier for the protein in the UniProt database",
        "db_reference": "Database cross reference for the mapped entity",
        "source": "Mapping source",
    }

    with connect_polaris_catalog(PolarisCatalogConfig(catalog=CATALOG_NAME)) as verify_cat:
        updated_tbl = verify_cat.load_table((NAMESPACE, "id_mapping"))
        if dry_run:
            assert "comment" not in updated_tbl.properties
            assert collect_iceberg_docs(updated_tbl.schema()) == {}
        else:
            assert updated_tbl.properties["comment"] == "Standardised mapping data from UniProt"
            assert collect_iceberg_docs(updated_tbl.schema()) == parsed_stdout["updated_fields"]


def test_load_pyarrow_schema_blank_description_returns_none(tmp_path: Path) -> None:
    """load_pyarrow_schema produces no metadata definition for whitespace-only descriptions."""
    json_path = tmp_path / "blank_desc.json"
    json_path.write_text(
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
    loaded = load_pyarrow_schema(str(json_path))
    assert extract_metadata_definition(loaded.metadata) is None


@pytest.mark.parametrize(
    ("dry_run", "expected_verb"),
    [
        pytest.param(True, "Planned", id="dry-run"),
        pytest.param(False, "Applied", id="apply"),
    ],
)
def test_run_from_settings_forwards_all_options_and_logs(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    *,
    dry_run: bool,
    expected_verb: str,
) -> None:
    """run_from_settings forwards catalog and sync options and logs Planned or Applied."""
    json_path = tmp_path / "schema.json"
    json_path.write_text(
        json.dumps(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": {"id": {"type": "string"}},
            }
        ),
        encoding="utf-8",
    )

    captured_cfg: list[PolarisCatalogConfig] = []
    captured_opts: list[DefinitionSyncOptions] = []

    @contextmanager
    def fake_connect(cfg: PolarisCatalogConfig) -> Generator[object]:
        captured_cfg.append(cfg)
        yield object()

    def fake_apply(
        _cat: object,
        _table: str,
        _schema: pa.Schema,
        *,
        options: DefinitionSyncOptions,
    ) -> SchemaDefinitionsReport:
        captured_opts.append(options)
        return SchemaDefinitionsReport(
            table_identifier=("ns", "tbl"),
            dry_run=options.dry_run,
            table_comment_applied="desc",
            updated_fields={"a": "b"},
            unchanged_fields=["c"],
        )

    bearer_val = "tok"
    settings = PolarisSchemaDefinitionsSettings(
        catalog="mycat",
        table="ns.tbl",
        schema_source=str(json_path),
        table_description="override desc",
        uri="http://polaris:8181/api/catalog",
        warehouse="wh",
        credential="cid:csec",
        token=bearer_val,
        scope="ROLE:ALL",
        metadata_keys=("doc",),
        normalize_root_names=False,
        strict=True,
        dry_run=dry_run,
    )
    with (
        patch("cdm_data_loaders.cli.polaris_schema_definitions.connect_polaris_catalog", fake_connect),
        patch("cdm_data_loaders.cli.polaris_schema_definitions.apply_schema_definitions", fake_apply),
        caplog.at_level(logging.INFO, logger="cdm_data_loaders.cli.polaris_schema_definitions"),
    ):
        report = run_from_settings(settings)

    assert report.dry_run is dry_run
    assert captured_cfg == [
        PolarisCatalogConfig(
            catalog="mycat",
            uri="http://polaris:8181/api/catalog",
            warehouse="wh",
            credential="cid:csec",
            token=bearer_val,
            scope="ROLE:ALL",
        )
    ]
    assert captured_opts == [
        DefinitionSyncOptions(
            table_description="override desc",
            metadata_keys=("doc",),
            normalize_root_names=False,
            strict=True,
            dry_run=dry_run,
        )
    ]
    assert f"{expected_verb} definitions on ns.tbl" in caplog.text


@pytest.mark.parametrize(
    ("normalize_root_names", "expected_names", "expected_record_id_name"),
    [
        pytest.param(
            True, ["record_id", "nested", "time_col", "big_dec", "tags", "kv_map"], "record_id", id="normalized"
        ),
        pytest.param(False, ["recordId", "nested", "timeCol", "bigDec", "tags", "kvMap"], "recordId", id="raw-names"),
    ],
)
def test_prepare_arrow_schema_for_iceberg_pass(
    *,
    normalize_root_names: bool,
    expected_names: list[str],
    expected_record_id_name: str,
) -> None:
    """prepare_arrow_schema_for_iceberg normalizes root names when enabled and casts unsupported Arrow types."""
    schema = pa.schema(
        [
            pa.field("recordId", pa.dictionary(pa.int8(), pa.int64()), nullable=False, metadata={"comment": "ID"}),
            pa.field(
                "nested",
                pa.struct(
                    [
                        pa.field(
                            "childDict",
                            pa.dictionary(pa.int8(), pa.string()),
                            nullable=False,
                            metadata={"doc": "Child"},
                        ),
                        pa.field("fixedVals", pa.list_(pa.field("item", pa.decimal256(38, 6)), 2)),
                    ]
                ),
            ),
            pa.field("timeCol", pa.time32("s")),
            pa.field("bigDec", pa.decimal256(20, 4)),
            pa.field("tags", pa.list_view(pa.field("tag_item", pa.large_list(pa.field("inner", pa.string()))))),
            pa.field(
                "kvMap",
                pa.map_(
                    pa.field("key", pa.string(), nullable=False),
                    pa.field("value", pa.large_list_view(pa.field("el", pa.time32("ms")))),
                    keys_sorted=True,
                ),
            ),
        ],
        metadata={"comment": "Prepared table"},
    )
    prepared = prepare_arrow_schema_for_iceberg(schema, normalize_root_names=normalize_root_names)
    assert prepared.names == expected_names
    assert prepared.metadata == {b"comment": b"Prepared table"}
    assert prepared.field(expected_record_id_name).type == pa.int64()
    assert prepared.field(expected_record_id_name).nullable is False
    assert prepared.field(expected_record_id_name).metadata == {b"comment": b"ID"}

    nested_type = prepared.field("nested").type
    assert isinstance(nested_type, pa.StructType)
    assert nested_type.field("childDict").type == pa.string()
    assert nested_type.field("childDict").metadata == {b"doc": b"Child"}
    assert nested_type.field("fixedVals").type == pa.list_(pa.field("item", pa.string()))

    time_field = prepared.field("time_col" if normalize_root_names else "timeCol")
    dec_field = prepared.field("big_dec" if normalize_root_names else "bigDec")
    map_field = prepared.field("kv_map" if normalize_root_names else "kvMap")
    assert time_field.type == pa.time64("us")
    assert dec_field.type == pa.string()
    assert prepared.field("tags").type == pa.list_(pa.field("tag_item", pa.list_(pa.field("inner", pa.string()))))
    assert isinstance(map_field.type, pa.MapType)
    assert map_field.type.keys_sorted is True
    assert map_field.type.item_field.type == pa.list_(pa.field("el", pa.time64("us")))


@pytest.mark.parametrize(
    ("schema", "normalize_root_names", "match"),
    [
        pytest.param(pa.schema([]), True, "empty PyArrow schema", id="empty-schema"),
        pytest.param(
            pa.schema([pa.field("fooBar", pa.string()), pa.field("FooBar", pa.string())]),
            True,
            "Colliding root column names",
            id="snake-case-collision",
        ),
        pytest.param(
            pa.schema([pa.field("dup", pa.string()), pa.field("dup", pa.int64())]),
            False,
            "Colliding root column names",
            id="raw-duplicate-collision",
        ),
    ],
)
def test_prepare_arrow_schema_for_iceberg_fail(
    schema: pa.Schema,
    *,
    normalize_root_names: bool,
    match: str,
) -> None:
    """prepare_arrow_schema_for_iceberg rejects empty schemas and colliding root column names."""
    with pytest.raises(ValueError, match=match):
        prepare_arrow_schema_for_iceberg(schema, normalize_root_names=normalize_root_names)


def test_apply_schema_definitions_fail_missing_table_without_create_flag(
    polaris_like_catalog: Catalog,
) -> None:
    """apply_schema_definitions raises NoSuchTableError when target table is absent and create_if_missing is False."""
    with pytest.raises(NoSuchTableError):
        apply_schema_definitions(polaris_like_catalog, (NAMESPACE, "missing_tbl"), ID_MAPPING_SCHEMA)


@pytest.mark.parametrize(
    "dry_run",
    [
        pytest.param(True, id="dry-run"),
        pytest.param(False, id="create-and-load"),
    ],
)
def test_apply_schema_definitions_create_if_missing_and_dlt_roundtrip(
    tmp_path: Path,
    polaris_like_catalog: Catalog,
    *,
    dry_run: bool,
) -> None:
    """apply_schema_definitions creates hierarchical namespaces and tables, keeps dry runs read-only, and survives dlt load."""
    table_id = ("org", "new_ns", "entries")
    report = apply_schema_definitions(
        polaris_like_catalog,
        table_id,
        DEEP_ARROW_SCHEMA,
        options=DefinitionSyncOptions(create_if_missing=True, dry_run=dry_run, strict=True),
    )

    assert report.table_identifier == table_id
    assert report.dry_run is dry_run
    assert report.table_created is True
    assert report.table_comment_applied == "Curated biological entries"
    assert report.unmatched_arrow_fields == ()
    expected_all_docs = {
        "record_id": "Primary record ID",
        "status_code": "Dictionary-encoded status",
        "organism": "Source organism",
        "organism.taxonId": "NCBI taxonomy ID",
        "organism.lineage": "Lineage details",
        "organism.lineage.kingdom": "Taxonomic kingdom",
        "organism.lineage.ranks": "Ordered rank names",
        "features": "Sequence features",
        "features.element.kind": "Feature type",
        "features.element.qualifiers": "Qualifier map",
        "features.element.qualifiers.value.score": "Qualifier confidence",
        "matrix": "2D struct matrix",
        "matrix.element.element.cell": "Matrix cell value",
    }

    if dry_run:
        assert not polaris_like_catalog.namespace_exists(("org",))
        assert not polaris_like_catalog.table_exists(table_id)
        assert {**report.updated_fields, "organism.lineage.kingdom": "Taxonomic kingdom"} == expected_all_docs
        assert report.unchanged_fields == ("organism.lineage.kingdom",)
        return

    # Table creation via PyIceberg preserves b"doc" on organism.lineage.kingdom before definition sync
    assert report.unchanged_fields == ("organism.lineage.kingdom",)
    created_tbl = polaris_like_catalog.load_table(table_id)
    assert created_tbl.properties["comment"] == "Curated biological entries"
    assert collect_iceberg_docs(created_tbl.schema()) == expected_all_docs

    warehouse_dir = tmp_path / "warehouse"
    dlt_bucket = tmp_path / "dlt_bucket"
    dlt_bucket.mkdir()
    db_path = tmp_path / "polaris_meta.db"
    dlt_cfg: dict[str, Any] = {
        "destination": {
            "enable_dataset_name_normalization": False,
            "filesystem": {"bucket_url": dlt_bucket.as_posix()},
        },
        "iceberg_catalog": {
            "iceberg_catalog_name": CATALOG_NAME,
            "iceberg_catalog_type": "sql",
            "iceberg_catalog_config": {
                "type": "sql",
                "uri": f"sqlite:///{db_path.as_posix()}",
                "warehouse": f"file://{warehouse_dir.as_posix()}",
            },
        },
    }
    rows = [
        {
            "recordId": 7,
            "status_code": "ready",
            "organism": {"taxonId": 9606, "lineage": {"kingdom": "Metazoa", "ranks": ["Chordata"]}},
            "features": [{"kind": "domain", "qualifiers": [("pfam", {"score": 0.95})]}],
            "matrix": [[{"cell": 9}]],
        }
    ]
    arrow_input = pa.Table.from_pylist(rows, schema=DEEP_ARROW_SCHEMA)
    install_iceberg_catalog_cleanup()
    with isolated_dlt_config(config=dlt_cfg):
        pipeline = dlt.pipeline(
            pipeline_name="precreated_polaris_pipe",
            destination="filesystem",
            dataset_name="org.new_ns",
            pipelines_dir=(tmp_path / "pipelines").as_posix(),
        )
        load_info = pipeline.run(
            dlt.resource(arrow_input, name="entries"),
            loader_file_format="parquet",
            table_format="iceberg",
        )
        assert not load_info.has_failed_jobs

    after_load = polaris_like_catalog.load_table(table_id)
    assert after_load.properties["comment"] == "Curated biological entries"
    assert collect_iceberg_docs(after_load.schema()) == expected_all_docs
    loaded_rows = after_load.scan().to_arrow().to_pylist()
    assert loaded_rows == [
        {
            "record_id": 7,
            "status_code": "ready",
            "organism": {"taxonId": 9606, "lineage": {"kingdom": "Metazoa", "ranks": ["Chordata"]}},
            "features": [{"kind": "domain", "qualifiers": [("pfam", {"score": 0.95})]}],
            "matrix": [[{"cell": 9}]],
        }
    ]


@pytest.mark.parametrize(
    "table_identifier",
    [
        pytest.param("orphan_table", id="missing-namespace"),
        pytest.param(".tbl", id="empty-namespace"),
        pytest.param("ns.", id="empty-table"),
    ],
)
def test_apply_schema_definitions_create_if_missing_fail_invalid_identifier(
    polaris_like_catalog: Catalog,
    table_identifier: str,
) -> None:
    """apply_schema_definitions rejects invalid table identifiers when create_if_missing is True."""
    with pytest.raises(ValueError, match="non-empty namespace and table name"):
        apply_schema_definitions(
            polaris_like_catalog,
            table_identifier,
            ID_MAPPING_SCHEMA,
            options=DefinitionSyncOptions(create_if_missing=True),
        )


def test_apply_namespace_schema_definitions_pass(polaris_like_catalog: Catalog) -> None:
    """apply_namespace_schema_definitions syncs existing tables and creates missing tables from a registry."""
    polaris_like_catalog.create_table(
        (NAMESPACE, "alpha"),
        schema=Schema(NestedField(1, "id", LongType(), required=True)),
    )
    registry = ArrowSchemaRegistry(
        registry={
            "alpha": pa.schema(
                [pa.field("id", pa.int64(), nullable=False, metadata={"comment": "Alpha ID"})],
                metadata={"comment": "Alpha table"},
            ),
            "beta": pa.schema(
                [pa.field("itemCode", pa.string(), nullable=False, metadata={"description": "Beta code"})],
                metadata={"comment": "Beta table"},
            ),
        }
    )

    reports = apply_namespace_schema_definitions(
        polaris_like_catalog,
        NAMESPACE,
        registry,
        options=DefinitionSyncOptions(create_if_missing=True, strict=True),
    )
    assert [(r.table_identifier, r.table_created, r.table_comment_applied, r.updated_fields) for r in reports] == [
        ((NAMESPACE, "alpha"), False, "Alpha table", {"id": "Alpha ID"}),
        ((NAMESPACE, "beta"), True, "Beta table", {"item_code": "Beta code"}),
    ]

    beta_tbl = polaris_like_catalog.load_table((NAMESPACE, "beta"))
    assert beta_tbl.properties["comment"] == "Beta table"
    assert collect_iceberg_docs(beta_tbl.schema()) == {"item_code": "Beta code"}


@pytest.mark.parametrize(
    ("namespace", "schemas", "options", "error_type", "match"),
    [
        pytest.param("", {"t": ID_MAPPING_SCHEMA}, None, ValueError, "Invalid namespace", id="empty-namespace"),
        pytest.param("a..b", {"t": ID_MAPPING_SCHEMA}, None, ValueError, "Invalid namespace", id="blank-segment"),
        pytest.param(NAMESPACE, {}, None, ValueError, "at least one table schema", id="empty-schemas"),
        pytest.param(
            NAMESPACE,
            {"a": ID_MAPPING_SCHEMA, "b": CUSTOM_FILE_SCHEMA},
            DefinitionSyncOptions(table_description="Single override"),
            ValueError,
            "table_description override",
            id="table-description-with-multiple-tables",
        ),
        pytest.param(
            NAMESPACE, {"bad.name": ID_MAPPING_SCHEMA}, None, ValueError, "without '.'", id="dotted-table-key"
        ),
        pytest.param(
            NAMESPACE, {"t": "not-a-schema"}, None, TypeError, r"must be a pyarrow\.Schema", id="non-schema-value"
        ),
    ],
)
def test_apply_namespace_schema_definitions_fail(
    polaris_like_catalog: Catalog,
    namespace: str,
    schemas: dict[str, Any],
    options: DefinitionSyncOptions | None,
    error_type: type[Exception],
    match: str,
) -> None:
    """apply_namespace_schema_definitions validates namespace, mapping keys/values, and overrides."""
    with pytest.raises(error_type, match=match):
        apply_namespace_schema_definitions(polaris_like_catalog, namespace, schemas, options=options)


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"catalog": "polaris", "schema_source": "x:Y"}, id="missing-both"),
        pytest.param({"catalog": "polaris", "table": "ns.t", "namespace": "ns", "schema_source": "x:Y"}, id="both-set"),
    ],
)
def test_polaris_schema_definitions_settings_fail_target_validation(kwargs: dict[str, str]) -> None:
    """PolarisSchemaDefinitionsSettings requires either table or namespace, never both or neither."""
    with pytest.raises(ValidationError, match=r"Specify either 'table'.*or 'namespace'"):
        PolarisSchemaDefinitionsSettings.model_validate(kwargs)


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
    """load_pyarrow_schemas loads ArrowSchemaRegistry and mapping attributes with optional schema_key filtering."""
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
    """load_pyarrow_schemas rejects single schemas, JSON Schemas, empty mappings, and invalid entries."""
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


@pytest.mark.parametrize(
    "dry_run",
    [
        pytest.param(False, id="apply"),
        pytest.param(True, id="dry-run"),
    ],
)
def test_cli_main_namespace_create_if_missing_prints_json_array(
    polaris_like_catalog: Catalog,
    capsys: pytest.CaptureFixture[str],
    *,
    dry_run: bool,
) -> None:
    """CLI main() with --namespace and --create-if-missing creates or plans all GTDB registry tables."""
    assert polaris_like_catalog.namespace_exists(NAMESPACE)
    target_ns = "new_gtdb"
    argv = [
        "--catalog",
        CATALOG_NAME,
        "--namespace",
        target_ns,
        "--schema-source",
        "cdm_data_loaders.datasets.gtdb.hooks",
        "--create-if-missing",
    ]
    if dry_run:
        argv.append("--dry-run")

    exit_code = cli_main(argv)
    assert exit_code == 0

    captured = capsys.readouterr()
    parsed_stdout = json.loads(captured.out[captured.out.index("[\n") :])
    assert len(parsed_stdout) == len(GTDB_OUTPUT_SCHEMAS)
    assert [item["table_identifier"] for item in parsed_stdout] == [
        [target_ns, table_name] for table_name in GTDB_OUTPUT_SCHEMAS
    ]
    assert all(item["dry_run"] is dry_run for item in parsed_stdout)
    assert all(item["table_created"] is True for item in parsed_stdout)

    with connect_polaris_catalog(PolarisCatalogConfig(catalog=CATALOG_NAME)) as verify_cat:
        if dry_run:
            assert not verify_cat.namespace_exists(target_ns)
        else:
            assert verify_cat.namespace_exists(target_ns)
            for table_name, raw_schema in GTDB_OUTPUT_SCHEMAS.items():
                tbl = verify_cat.load_table((target_ns, table_name))
                expected_table_comment = extract_metadata_definition(raw_schema.metadata)
                assert tbl.properties.get("comment") == expected_table_comment
                docs = collect_iceberg_docs(tbl.schema())
                assert len(docs) > 0
