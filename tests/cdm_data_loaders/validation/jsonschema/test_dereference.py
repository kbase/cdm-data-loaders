"""Unit tests for ``cdm_data_loaders.validation.jsonschema.dereference``."""

import json
from pathlib import Path
from typing import Any

import pytest
from frozendict import frozendict
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012

from cdm_data_loaders.validation.jsonschema.dereference import (
    DereferenceContext,
    DereferencingError,
    _dereference,
    _extract_base_uri_dir,
    _merge_all_of,
    check_refs_resolvable,
    dereference_schema,
    inline_external_and_non_defs_refs,
    merge_schema_pair,
)
from cdm_data_loaders.validation.jsonschema.keywords import extract_local_def_name


def _make_ctx(
    schema: dict[str, Any],
    max_ref_depth: int = 50,
    additional_resources: dict[str, dict[str, Any]] | None = None,
) -> DereferenceContext:
    """Build a DereferenceContext wired up with a Draft 2020-12 resolver rooted at `schema`."""
    root_resource = Resource.from_contents(schema, default_specification=DRAFT202012)
    resources = [
        (uri, Resource.from_contents(doc, default_specification=DRAFT202012))
        for uri, doc in (additional_resources or {}).items()
    ]
    registry = Registry().with_resources(resources)
    resolver = registry.resolver_with_root(root_resource)
    return DereferenceContext(resolver=resolver, max_ref_depth=max_ref_depth)


def test_dereference_schema_pass_resolves_local_ref() -> None:
    """dereference_schema() inlines a local $ref pointing into '$defs'."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"addr": {"$ref": "#/$defs/Address"}},
        "$defs": {"Address": {"type": "string"}},
    }
    result = dereference_schema(schema)
    assert result["properties"]["addr"] == {"type": "string"}
    assert "$ref" not in str(result)


def test_dereference_schema_pass_resolves_external_ref() -> None:
    """dereference_schema() resolves a $ref into a document supplied via additional_resources."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"addr": {"$ref": "https://example.com/common.json#/Address"}},
    }
    resources = {"https://example.com/common.json": {"Address": {"type": "string"}}}
    result = dereference_schema(schema, additional_resources=resources)
    assert result["properties"]["addr"] == {"type": "string"}


def test_dereference_schema_pass_merges_all_of() -> None:
    """dereference_schema() merges 'allOf' branches' properties/required into a single schema."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "allOf": [
            {"properties": {"a": {"type": "string"}}, "required": ["a"]},
            {"properties": {"b": {"type": "integer"}}, "required": ["b"]},
        ],
    }
    result = dereference_schema(schema)
    assert "allOf" not in result
    assert set(result["properties"]) == {"a", "b"}
    assert set(result["required"]) == {"a", "b"}


def test_dereference_schema_pass_removes_definition_containers() -> None:
    """dereference_schema() strips out now-unreachable '$defs'/'definitions' containers."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"x": {"$ref": "#/$defs/X"}},
        "$defs": {"X": {"type": "string"}},
    }
    result = dereference_schema(schema)
    assert "$defs" not in result


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        pytest.param(["properties", "a"], {"type": "string"}, id="nested-in-properties"),
        pytest.param(["items"], {"type": "string"}, id="nested-in-items"),
    ],
)
def test_dereference_schema_pass_resolves_refs_in_nested_positions(path: list[str], expected: dict[str, Any]) -> None:
    """dereference_schema() recursively resolves $refs nested inside properties/items."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"a": {"$ref": "#/$defs/S"}},
        "items": {"$ref": "#/$defs/S"},
        "$defs": {"S": {"type": "string"}},
    }
    result = dereference_schema(schema)
    node: Any = result
    for key in path:
        node = node[key]
    assert node == expected


def test_dereference_schema_pass_ref_siblings_applied_2020_12() -> None:
    """dereference_schema() applies sibling keywords next to $ref under Draft 2020-12."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"a": {"$ref": "#/$defs/S", "description": "kept"}},
        "$defs": {"S": {"type": "string"}},
    }
    result = dereference_schema(schema)
    assert result["properties"]["a"]["description"] == "kept"


@pytest.mark.parametrize(
    "keyword",
    [
        "additionalProperties",
        "contains",
        "propertyNames",
        "contentSchema",
        "not",
        "if",
        "then",
        "else",
        "unevaluatedItems",
        "unevaluatedProperties",
    ],
)
def test_dereference_schema_pass_resolves_ref_within_each_single_schema_keyword(keyword: str) -> None:
    """dereference_schema() recursively resolves $refs nested inside each single-schema keyword."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        keyword: {"$ref": "#/$defs/S"},
        "$defs": {"S": {"type": "string"}},
    }
    result = dereference_schema(schema)
    assert result[keyword] == {"type": "string"}


@pytest.mark.parametrize("value", [True, False], ids=["true", "false"])
def test_dereference_schema_pass_boolean_valued_single_schema_keyword_passthrough(value: bool) -> None:
    """dereference_schema() passes a boolean (true/false) value of a single-schema keyword through unchanged."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "additionalProperties": value,
    }
    result = dereference_schema(schema)
    assert result["additionalProperties"] is value


def test_dereference_schema_pass_resolves_ref_within_dependent_schemas() -> None:
    """dereference_schema() recursively resolves $refs nested inside 'dependentSchemas' values."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "dependentSchemas": {"a": {"$ref": "#/$defs/S"}},
        "$defs": {"S": {"type": "string"}},
    }
    result = dereference_schema(schema)
    assert result["dependentSchemas"]["a"] == {"type": "string"}


def test_dereference_schema_pass_non_schema_keywords_pass_through_unchanged() -> None:
    """dereference_schema() leaves non-schema-valued keywords (annotations, assertions, dependentRequired) untouched."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "title": "My Schema",
        "pattern": "^a",
        "minLength": 1,
        "dependentRequired": {"a": ["b"]},
    }
    result = dereference_schema(schema)
    assert result["title"] == "My Schema"
    assert result["pattern"] == "^a"
    assert result["minLength"] == 1
    assert result["dependentRequired"] == {"a": ["b"]}


def test_dereference_schema_pass_unreferenced_defs_entry_dropped_without_resolution_even_if_broken() -> None:
    """dereference_schema() drops an unreferenced $defs entry entirely without erroring, even if it's internally broken."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"a": {"type": "string"}},
        "$defs": {"Unused": {"$ref": "#/$defs/DoesNotExist"}},
    }
    result = dereference_schema(schema)  # must not raise
    assert "$defs" not in result


def test_dereference_schema_pass_all_of_branch_is_a_ref() -> None:
    """dereference_schema() resolves a $ref used as one of allOf's branches ('extends a base schema' pattern)."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "allOf": [
            {"$ref": "#/$defs/Base"},
            {"properties": {"extra": {"type": "string"}}},
        ],
        "$defs": {"Base": {"properties": {"id": {"type": "integer"}}, "required": ["id"]}},
    }
    result = dereference_schema(schema)
    assert set(result["properties"]) == {"id", "extra"}
    assert result["required"] == ["id"]


def test_dereference_schema_pass_nested_all_of_branches_merge_recursively() -> None:
    """dereference_schema() flattens an allOf branch that itself contains a nested allOf."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "allOf": [
            {"allOf": [{"properties": {"a": {"type": "string"}}}]},
            {"properties": {"b": {"type": "integer"}}},
        ],
    }
    result = dereference_schema(schema)
    assert "allOf" not in result
    assert set(result["properties"]) == {"a", "b"}


def test_merge_all_of_pass_later_branch_scalar_keyword_wins_over_earlier_branch() -> None:
    """_merge_all_of() lets a later allOf branch's scalar keyword value win over an earlier branch's."""
    schema = {"allOf": [{"title": "from first branch"}, {"title": "from second branch"}]}
    ctx = _make_ctx(schema)
    result = _merge_all_of(schema, ctx)
    assert result["title"] == "from second branch"


def test_dereference_schema_pass_empty_all_of_list_removes_keyword_with_no_merged_content() -> None:
    """dereference_schema() removes an empty 'allOf' list, leaving the rest of the schema untouched."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "allOf": [],
        "title": "Empty AllOf",
    }
    result = dereference_schema(schema)
    assert "allOf" not in result
    assert result["title"] == "Empty AllOf"


def test_dereference_schema_pass_repeated_sibling_ref_is_not_treated_as_circular() -> None:
    """dereference_schema() allows the same $ref to be used by multiple sibling properties without a false circular-ref error."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {
            "a": {"$ref": "#/$defs/S"},
            "b": {"$ref": "#/$defs/S"},
        },
        "$defs": {"S": {"type": "string"}},
    }
    result = dereference_schema(schema)
    assert result["properties"]["a"] == {"type": "string"}
    assert result["properties"]["b"] == {"type": "string"}


def test_dereference_schema_pass_ref_chain_exactly_at_max_depth_succeeds() -> None:
    """dereference_schema() succeeds when a $ref chain's length is exactly max_ref_depth."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"a": {"$ref": "#/$defs/A"}},
        "$defs": {"A": {"$ref": "#/$defs/B"}, "B": {"type": "string"}},
    }
    result = dereference_schema(schema, max_ref_depth=2)
    assert result["properties"]["a"] == {"type": "string"}


def test_dereference_schema_pass_multi_hop_external_ref_chain() -> None:
    """dereference_schema() follows a $ref chain that hops from the root into one external resource, then into another."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"a": {"$ref": "https://example.com/first.json"}},
    }
    resources = {
        "https://example.com/first.json": {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$ref": "https://example.com/second.json",
        },
        "https://example.com/second.json": {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "string",
        },
    }
    result = dereference_schema(schema, additional_resources=resources)
    assert result["properties"]["a"] == {"type": "string"}


def test_dereference_schema_pass_resolver_context_does_not_leak_between_sibling_external_refs() -> None:
    """dereference_schema() correctly restores resolver context between sibling properties referencing different external resources, and does not leak either resource's own '$schema' into the merged output."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {
            "a": {"$ref": "https://example.com/a.json"},
            "b": {"$ref": "https://example.com/b.json"},
        },
    }
    resources = {
        "https://example.com/a.json": {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "string"},
        "https://example.com/b.json": {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "integer"},
    }
    result = dereference_schema(schema, additional_resources=resources)
    assert result["properties"]["a"] == {"type": "string"}
    assert result["properties"]["b"] == {"type": "integer"}


def test_dereference_schema_pass_root_schema_keyword_preserved_after_identity_stripping_fix() -> None:
    """dereference_schema() still preserves the root document's own top-level '$schema' keyword."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"a": {"$ref": "#/$defs/S"}},
        "$defs": {"S": {"type": "string"}},
    }
    result = dereference_schema(schema)
    assert result["$schema"] == "https://json-schema.org/draft/2020-12/schema"


def test_dereference_schema_pass_whole_document_ref_does_not_leak_target_schema_keyword() -> None:
    """dereference_schema() strips the target document's own '$schema' when a $ref points at an external document's root."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"customer": {"$ref": "https://example.com/customer.json"}},
    }
    resources = {
        "https://example.com/customer.json": {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "properties": {"name": {"type": "string"}},
        }
    }
    result = dereference_schema(schema, additional_resources=resources)
    assert "$schema" not in result["properties"]["customer"]


def test_dereference_schema_fail_circular_ref_through_all_of_branch() -> None:
    """dereference_schema() detects a circular $ref even when the cycle passes through an allOf branch."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"node": {"$ref": "#/$defs/Node"}},
        "$defs": {"Node": {"allOf": [{"$ref": "#/$defs/Node"}]}},
    }
    with pytest.raises(DereferencingError, match="Circular \\$ref"):
        dereference_schema(schema)


def test_dereference_schema_fail_circular_reference() -> None:
    """dereference_schema() raises DereferencingError for a self-referencing $ref chain."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"child": {"$ref": "#/$defs/Node"}},
        "$defs": {"Node": {"$ref": "#/$defs/Node"}},
    }
    with pytest.raises(DereferencingError, match="Circular \\$ref"):
        dereference_schema(schema)


def test_dereference_schema_fail_ref_to_boolean_schema() -> None:
    """dereference_schema() raises a clear DereferencingError (not a raw TypeError) when a $ref resolves to a boolean schema."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"anything": {"$ref": "#/$defs/Anything"}},
        "$defs": {"Anything": True},
    }
    with pytest.raises(DereferencingError, match="boolean schema"):
        dereference_schema(schema)


def test_dereference_schema_fail_max_ref_depth_exceeded() -> None:
    """dereference_schema() raises DereferencingError when a $ref chain exceeds max_ref_depth."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"a": {"$ref": "#/$defs/A"}},
        "$defs": {
            "A": {"$ref": "#/$defs/B"},
            "B": {"$ref": "#/$defs/C"},
            "C": {"type": "string"},
        },
    }
    with pytest.raises(DereferencingError, match="exceeded max depth"):
        dereference_schema(schema, max_ref_depth=1)


def test_dereference_schema_fail_unresolvable_ref() -> None:
    """dereference_schema() raises DereferencingError for a $ref pointing nowhere resolvable."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"a": {"$ref": "#/$defs/DoesNotExist"}},
    }
    with pytest.raises(DereferencingError, match="Unable to resolve"):
        dereference_schema(schema)


def test_dereference_schema_pass_missing_schema_keyword_defaults_to_draft_2020_12_behavior() -> None:
    """dereference_schema() defaults to Draft 2020-12 semantics (e.g. ref-siblings applied) when '$schema' is absent."""
    schema = {
        "type": "object",
        "properties": {"a": {"$ref": "#/$defs/S", "description": "kept"}},
        "$defs": {"S": {"type": "string"}},
    }
    result = dereference_schema(schema)
    assert result["properties"]["a"]["description"] == "kept"


def test_dereference_schema_pass_resolver_dgaf_about_invalid_root_specification() -> None:
    """dereference_schema() soldiers on regardless if the root schema's dialect can't be determined."""
    schema = frozendict({"$schema": "not-a-real-dialect-uri", "type": "object"})
    deref_schema = dereference_schema({**schema})
    assert deref_schema == schema


def test_dereference_schema_pass_resolver_dgaf_about_additional_resource_specification() -> None:
    """dereference_schema() doesn't care if an external resource's dialect can't be determined."""
    schema = frozendict(
        {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
        }
    )
    resources = frozendict({"https://example.com/bad.json": {"$schema": "not-a-real-dialect-uri"}})
    deref_schema = dereference_schema({**schema}, additional_resources={**resources})
    assert deref_schema == schema


def test_merge_all_of_pass_merges_properties_required_and_pattern_properties() -> None:
    """_merge_all_of() unions 'properties'/'patternProperties' and de-duplicates 'required' across branches."""
    schema = {
        "allOf": [
            {"properties": {"a": {"type": "string"}}, "required": ["a"], "patternProperties": {"^x-": {}}},
            {"properties": {"b": {"type": "integer"}}, "required": ["a", "b"]},
        ]
    }
    ctx = _make_ctx(schema)
    result = _merge_all_of(schema, ctx)
    assert set(result["properties"]) == {"a", "b"}
    assert result["required"] == ["a", "b"]
    assert "^x-" in result["patternProperties"]


def test_merge_all_of_pass_sibling_keywords_take_final_precedence() -> None:
    """_merge_all_of() lets keywords declared alongside 'allOf' itself win over branch values."""
    schema = {
        "allOf": [{"title": "from branch"}],
        "title": "from sibling",
    }
    ctx = _make_ctx(schema)
    result = _merge_all_of(schema, ctx)
    assert result["title"] == "from sibling"


def test_merge_all_of_pass_sibling_properties_union_with_allof_branches() -> None:
    """_merge_all_of() unions sibling 'properties'/'required'/'patternProperties' with allOf branches, not replaces them."""
    schema = {
        "allOf": [{"properties": {"base": {"type": "string"}}, "required": ["base"]}],
        "properties": {"extra": {"type": "integer"}},
        "required": ["extra"],
        "patternProperties": {"^x-": {}},
    }
    ctx = _make_ctx(schema)
    result = _merge_all_of(schema, ctx)
    assert set(result["properties"]) == {"base", "extra"}
    assert result["required"] == ["base", "extra"]
    assert "^x-" in result["patternProperties"]


@pytest.mark.parametrize("bool_schema", [True, False], ids=["true", "false"])
def test_dereference_pass_boolean_schema_passthrough(bool_schema: bool) -> None:
    """_dereference() passes boolean schemas (true/false) through unchanged."""
    ctx = _make_ctx({})
    assert _dereference(bool_schema, ctx) == bool_schema


def test_dereference_pass_resolves_ref_within_list_of_schemas_keyword() -> None:
    """_dereference() resolves $refs nested inside list-of-schemas keywords like 'anyOf'."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "anyOf": [{"$ref": "#/$defs/S"}],
        "$defs": {"S": {"type": "string"}},
    }
    ctx = _make_ctx(schema)
    result: dict[str, Any] = _dereference(schema, ctx)  # pyright: ignore[reportAssignmentType]
    assert result["anyOf"] == [{"type": "string"}]


@pytest.mark.parametrize(
    ("schema", "resources"),
    [
        pytest.param(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": {"root": {"$ref": "#/$defs/Node"}},
                "$defs": {
                    "Node": {
                        "type": "object",
                        "properties": {"next": {"$ref": "#/$defs/Node"}},
                    }
                },
            },
            None,
            id="cycle-through-properties",
        ),
        pytest.param(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": {"items_col": {"$ref": "#/$defs/ListNode"}},
                "$defs": {
                    "ListNode": {
                        "type": "array",
                        "items": {"$ref": "#/$defs/ListNode"},
                    }
                },
            },
            None,
            id="cycle-through-items",
        ),
        pytest.param(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": {"choice": {"$ref": "#/$defs/ChoiceNode"}},
                "$defs": {
                    "ChoiceNode": {
                        "anyOf": [{"type": "string"}, {"$ref": "#/$defs/ChoiceNode"}],
                    }
                },
            },
            None,
            id="cycle-through-anyof",
        ),
        pytest.param(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": {"ext": {"$ref": "https://example.org/a.json"}},
            },
            {
                "https://example.org/a.json": {
                    "$schema": "https://json-schema.org/draft/2020-12/schema",
                    "type": "object",
                    "properties": {"b": {"$ref": "https://example.org/b.json"}},
                },
                "https://example.org/b.json": {
                    "$schema": "https://json-schema.org/draft/2020-12/schema",
                    "type": "object",
                    "properties": {"a": {"$ref": "https://example.org/a.json"}},
                },
            },
            id="cycle-across-external-resources",
        ),
        pytest.param(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": {"node": {"$ref": "#/$defs/Anchored"}},
                "$defs": {
                    "Anchored": {
                        "$anchor": "anchored_node",
                        "type": "object",
                        "properties": {"again": {"$ref": "#anchored_node"}},
                    }
                },
            },
            None,
            id="cycle-via-alternate-anchor-to-same-target",
        ),
    ],
)
def test_dereference_schema_fail_structural_ref_cycles(
    schema: dict[str, Any],
    resources: dict[str, dict[str, Any]] | None,
) -> None:
    """Detect circular $ref cycles across child properties, items, anyOf, external resources, and anchors."""
    with pytest.raises(DereferencingError, match="Circular \\$ref"):
        dereference_schema(schema, additional_resources=resources)


def test_dereference_schema_pass_nested_local_ref_in_external_resource_and_caller_sibling_ref() -> None:
    """Resolve local $defs inside external resources under the target resolver and caller siblings under the caller resolver."""
    schema: dict[str, Any] = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "$defs": {
            "CallerExtra": {"type": "integer"},
        },
        "properties": {
            "ext_obj": {
                "$ref": "https://example.org/common.json#/$defs/Outer",
                "properties": {
                    "caller_field": {"$ref": "#/$defs/CallerExtra"},
                },
            },
        },
    }
    resources: dict[str, dict[str, Any]] = {
        "https://example.org/common.json": {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$defs": {
                "Inner": {"type": "string", "minLength": 2},
                "Outer": {
                    "type": "object",
                    "required": ["inner_val"],
                    "properties": {
                        "inner_val": {"$ref": "#/$defs/Inner"},
                    },
                },
            },
        }
    }
    result = dereference_schema(schema, additional_resources=resources)
    assert result["properties"]["ext_obj"] == {
        "type": "object",
        "required": ["inner_val"],
        "properties": {
            "inner_val": {"type": "string", "minLength": 2},
            "caller_field": {"type": "integer"},
        },
    }


def test_dereference_schema_pass_deep_merges_overlapping_allof_and_ref_siblings() -> None:
    """Deep-merge overlapping properties, patternProperties, dependentSchemas, and required across allOf and $ref siblings."""
    schema: dict[str, Any] = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "$defs": {
            "Base": {
                "type": "object",
                "required": ["score"],
                "properties": {"score": {"type": "integer", "minimum": 0}},
                "patternProperties": {"^m_": {"type": "number", "minimum": 0}},
                "dependentSchemas": {"score": {"required": ["unit"]}},
            }
        },
        "allOf": [
            True,
            {
                "$ref": "#/$defs/Base",
                "required": ["score", "unit"],
                "properties": {
                    "score": {"maximum": 100},
                    "unit": {"type": "string"},
                },
                "patternProperties": {"^m_": {"maximum": 1}},
                "dependentSchemas": {"score": {"properties": {"unit": {"minLength": 1}}}},
            },
        ],
    }
    result = dereference_schema(schema)
    assert result["required"] == ["score", "unit"]
    assert result["properties"]["score"] == {"type": "integer", "minimum": 0, "maximum": 100}
    assert result["properties"]["unit"] == {"type": "string"}
    assert result["patternProperties"]["^m_"] == {"type": "number", "minimum": 0, "maximum": 1}
    assert result["dependentSchemas"]["score"] == {
        "required": ["unit"],
        "properties": {"unit": {"minLength": 1}},
    }


@pytest.mark.parametrize(
    ("schema", "match"),
    [
        pytest.param(
            {"$schema": "https://json-schema.org/draft/2020-12/schema", "allOf": [False]},
            "boolean schema False",
            id="allof-false-branch",
        ),
        pytest.param(
            {"$schema": "https://json-schema.org/draft/2020-12/schema", "allOf": ["invalid"]},
            "must be a schema object or boolean",
            id="allof-non-dict-branch",
        ),
        pytest.param(
            {"$schema": "https://json-schema.org/draft/2020-12/schema", "$ref": 123},
            "Invalid non-string \\$ref",
            id="non-string-ref",
        ),
        pytest.param(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "properties": {"x": {"$ref": "#/$defs/BadTarget"}},
                "$defs": {"BadTarget": ["not", "a", "mapping"]},
            },
            "non-object schema",
            id="ref-to-non-mapping",
        ),
    ],
)
def test_dereference_schema_fail_invalid_allof_or_ref_targets(schema: dict[str, Any], match: str) -> None:
    """Raise DereferencingError for false/non-object allOf branches and non-string or non-mapping $ref targets."""
    with pytest.raises(DereferencingError, match=match):
        dereference_schema(schema)


@pytest.mark.parametrize(
    ("bad_depth", "exc_cls"),
    [
        pytest.param(0, ValueError, id="zero"),
        pytest.param(-2, ValueError, id="negative"),
        pytest.param(True, TypeError, id="bool-true"),
        pytest.param(False, TypeError, id="bool-false"),
    ],
)
def test_dereference_schema_fail_invalid_max_ref_depth(bad_depth: int, exc_cls: type[Exception]) -> None:
    """Reject non-positive or boolean max_ref_depth values."""
    with pytest.raises(exc_cls, match="max_ref_depth"):
        dereference_schema({"type": "object"}, max_ref_depth=bad_depth)


def _build_ref_chain_schema(hops: int) -> dict[str, Any]:
    """Build a Draft 2020-12 schema with a linear $ref chain of `hops` hops."""
    defs: dict[str, Any] = {f"D{i}": {"$ref": f"#/$defs/D{i + 1}"} for i in range(hops - 1)}
    defs[f"D{hops - 1}"] = {"type": "string"}
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$ref": "#/$defs/D0",
        "$defs": defs,
    }


def test_dereference_schema_pass_default_max_ref_depth_allows_fifty_hops() -> None:
    """Default max_ref_depth allows a 50-hop $ref chain."""
    assert dereference_schema(_build_ref_chain_schema(50)) == {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "string",
    }


def test_dereference_schema_fail_default_max_ref_depth_rejects_fifty_one_hops() -> None:
    """Default max_ref_depth rejects a 51-hop $ref chain."""
    with pytest.raises(DereferencingError, match=r"exceeded max depth \(50\)"):
        dereference_schema(_build_ref_chain_schema(51))


def test_merge_all_of_fail_non_list_all_of() -> None:
    """_merge_all_of raises DereferencingError when allOf is not a list."""
    ctx = _make_ctx({})
    with pytest.raises(DereferencingError, match=r"'allOf' must be a list of schemas, got \{'type': 'string'\}\."):
        _merge_all_of({"allOf": {"type": "string"}}, ctx)


def test_merge_schema_pair_pass_concatenates_all_of_lists() -> None:
    """merge_schema_pair concatenates allOf lists from both schemas."""
    merged = merge_schema_pair({"allOf": [{"type": "string"}]}, {"allOf": [{"minLength": 2}]})
    assert merged == {"allOf": [{"type": "string"}, {"minLength": 2}]}


@pytest.mark.parametrize(
    ("ref", "expected"),
    [
        pytest.param("#/$defs/Widget", "Widget", id="valid-local-def"),
        pytest.param("#/$defs/Nested/Item", None, id="nested-pointer"),
        pytest.param("#/$defs/", None, id="empty-def-name"),
        pytest.param("https://example.com/common.json#/$defs/Widget", None, id="external-uri"),
        pytest.param(123, None, id="non-string"),
    ],
)
def test_extract_local_def_name_cases(ref: object, expected: str | None) -> None:
    """extract_local_def_name returns flat $defs names and rejects invalid pointers."""
    assert extract_local_def_name(ref) == expected


def test_check_refs_resolvable_pass_handles_recursive_and_external_refs() -> None:
    """check_refs_resolvable accepts recursive local $defs and external refs backed by additional_resources."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {
            "node": {"$ref": "#/$defs/Node"},
            "ext": {"$ref": "https://example.com/common.json#/$defs/Label"},
        },
        "$defs": {
            "Node": {
                "type": "object",
                "properties": {"next": {"$ref": "#/$defs/Node"}},
            }
        },
    }
    resources = {
        "https://example.com/common.json": {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$defs": {"Label": {"type": "string"}},
        }
    }
    registry = check_refs_resolvable(schema, additional_resources=resources)
    assert isinstance(registry, Registry)


def test_check_refs_resolvable_fail_unresolvable_remote_ref() -> None:
    """check_refs_resolvable raises DereferencingError for an unresolvable remote $ref."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"ext": {"$ref": "https://example.com/missing.json"}},
    }
    with pytest.raises(DereferencingError, match="Unable to resolve"):
        check_refs_resolvable(schema)


def test_inline_external_and_non_defs_refs_pass_preserves_recursive_defs_and_inlines_external() -> None:
    """inline_external_and_non_defs_refs preserves local #/$defs/<name> and allOf while inlining external refs."""
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {
            "tree": {"$ref": "#/$defs/Node"},
            "ext": {"$ref": "https://example.com/common.json#/$defs/Label", "description": "lbl"},
            "nested": {"$ref": "#/$defs/Node/properties/value"},
        },
        "$defs": {
            "Node": {
                "type": "object",
                "properties": {
                    "value": {"type": "string"},
                    "child": {"$ref": "#/$defs/Node"},
                },
            }
        },
    }
    resources = {
        "https://example.com/common.json": {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$defs": {"Label": {"type": "string"}},
        }
    }
    result = inline_external_and_non_defs_refs(schema, additional_resources=resources)
    assert result["properties"]["tree"] == {"$ref": "#/$defs/Node"}
    assert result["$defs"]["Node"]["properties"]["child"] == {"$ref": "#/$defs/Node"}
    assert result["properties"]["ext"] == {"type": "string", "description": "lbl"}
    assert result["properties"]["nested"] == {"type": "string"}


def test_dereference_schema_resolves_relative_file_ref_with_base_dir(tmp_path: Path) -> None:
    """dereference_schema resolves relative local file $refs when base_dir is supplied."""
    defs_file = tmp_path / "defs.schema.json"
    defs_file.write_text(
        json.dumps(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$defs": {
                    "rank": {"type": "string", "enum": ["phylum", "species"]},
                    "count": {"type": "integer", "minimum": 0},
                },
            }
        ),
        encoding="utf-8",
    )
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {
            "rank": {"$ref": "defs.schema.json#/$defs/rank"},
            "count": {"$ref": "defs.schema.json#/$defs/count"},
        },
    }

    result = dereference_schema(schema, base_dir=tmp_path)

    assert result["properties"]["rank"] == {"type": "string", "enum": ["phylum", "species"]}
    assert result["properties"]["count"] == {"type": "integer", "minimum": 0}


def test_dereference_schema_resolves_nested_relative_file_refs(tmp_path: Path) -> None:
    """dereference_schema resolves chained relative $refs across subdirectories under base_dir."""
    sub = tmp_path / "shared"
    sub.mkdir()
    (sub / "leaf.json").write_text(
        json.dumps({"$schema": "https://json-schema.org/draft/2020-12/schema", "$defs": {"tag": {"type": "string"}}}),
        encoding="utf-8",
    )
    (sub / "mid.json").write_text(
        json.dumps(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$defs": {"label": {"$ref": "leaf.json#/$defs/tag"}},
            }
        ),
        encoding="utf-8",
    )
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"label": {"$ref": "shared/mid.json#/$defs/label"}},
    }

    result = dereference_schema(schema, base_dir=tmp_path)

    assert result["properties"]["label"] == {"type": "string"}


def test_dereference_schema_additional_resources_override_base_dir_file(tmp_path: Path) -> None:
    """Explicit additional_resources entries take precedence over files in base_dir."""
    (tmp_path / "defs.json").write_text(
        json.dumps({"$schema": "https://json-schema.org/draft/2020-12/schema", "$defs": {"val": {"type": "string"}}}),
        encoding="utf-8",
    )
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"val": {"$ref": "defs.json#/$defs/val"}},
    }
    override = {
        "defs.json": {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$defs": {"val": {"type": "integer"}},
        }
    }

    result = dereference_schema(schema, additional_resources=override, base_dir=tmp_path)

    assert result["properties"]["val"] == {"type": "integer"}


@pytest.mark.parametrize(
    "ref",
    [
        pytest.param("missing.json#/$defs/x", id="missing-file"),
        pytest.param("../outside.json#/$defs/x", id="parent-traversal"),
        pytest.param("https://example.com/remote.json#/$defs/x", id="remote-scheme"),
        pytest.param("invalid.json#/$defs/x", id="malformed-json"),
    ],
)
def test_dereference_schema_base_dir_rejects_unresolvable_or_unsafe_refs(tmp_path: Path, ref: str) -> None:
    """dereference_schema raises DereferencingError for missing, malformed, remote, or parent-escaping refs."""
    base_dir = tmp_path / "schemas"
    base_dir.mkdir()
    (tmp_path / "outside.json").write_text(
        json.dumps({"$schema": "https://json-schema.org/draft/2020-12/schema", "$defs": {"x": {"type": "string"}}}),
        encoding="utf-8",
    )
    (base_dir / "invalid.json").write_text("{not valid json", encoding="utf-8")
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"x": {"$ref": ref}},
    }

    with pytest.raises(DereferencingError, match="Unable to resolve"):
        dereference_schema(schema, base_dir=base_dir)


@pytest.mark.parametrize(
    ("schema_id", "expected"),
    [
        pytest.param(
            "https://kbase.github.io/cdm-data-loaders/schemas/gtdb/gtdb_vs_ncbi.schema.json",
            "https://kbase.github.io/cdm-data-loaders/schemas/gtdb/",
            id="https-nested-path",
        ),
        pytest.param("https://example.com", "https://example.com/", id="https-host-only"),
        pytest.param("file:///tmp/schemas/root.json", "file:///tmp/schemas/", id="file-uri"),
        pytest.param("a/b/c.json", "a/b/", id="schemeless-relative-dir"),
        pytest.param("urn:jsonschema:foo", None, id="opaque-urn"),
        pytest.param("root.json", None, id="bare-filename"),
        pytest.param("", None, id="empty-string"),
        pytest.param(123, None, id="non-string"),
    ],
)
def test_extract_base_uri_dir_cases(schema_id: object, expected: str | None) -> None:
    """_extract_base_uri_dir returns directory-terminated prefixes and None for opaque or bare identifiers."""
    assert _extract_base_uri_dir(schema_id) == expected


def test_dereference_schema_pass_relative_file_refs_with_root_and_nested_ids(tmp_path: Path) -> None:
    """dereference_schema resolves sibling, subdirectory, and parent refs when schemas declare https $id URIs."""
    base_url = "https://kbase.github.io/cdm-data-loaders/schemas/pkg"
    sub = tmp_path / "sub"
    sub.mkdir()
    (tmp_path / "shared.json").write_text(
        json.dumps(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$id": f"{base_url}/shared.json",
                "$defs": {"flag": {"type": "boolean"}},
            }
        ),
        encoding="utf-8",
    )
    (sub / "leaf.json").write_text(
        json.dumps(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$id": f"{base_url}/sub/leaf.json",
                "$defs": {"tag": {"type": "string"}, "flag": {"$ref": "../shared.json#/$defs/flag"}},
            }
        ),
        encoding="utf-8",
    )
    (sub / "mid.json").write_text(
        json.dumps(
            {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$id": f"{base_url}/sub/mid.json",
                "$defs": {
                    "label": {"$ref": "leaf.json#/$defs/tag"},
                    "flag": {"$ref": "leaf.json#/$defs/flag"},
                },
            }
        ),
        encoding="utf-8",
    )
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": f"{base_url}/root.json",
        "type": "object",
        "properties": {
            "direct": {"$ref": "shared.json#/$defs/flag"},
            "label": {"$ref": "sub/mid.json#/$defs/label"},
            "nested_flag": {"$ref": "sub/mid.json#/$defs/flag"},
        },
    }

    result = dereference_schema(schema, base_dir=tmp_path)

    assert result["properties"]["direct"] == {"type": "boolean"}
    assert result["properties"]["label"] == {"type": "string"}
    assert result["properties"]["nested_flag"] == {"type": "boolean"}


def test_dereference_schema_pass_relative_additional_resources_override_with_root_id(tmp_path: Path) -> None:
    """Relative keys in additional_resources override base_dir files even when the root schema declares $id."""
    (tmp_path / "defs.json").write_text(
        json.dumps({"$schema": "https://json-schema.org/draft/2020-12/schema", "$defs": {"val": {"type": "string"}}}),
        encoding="utf-8",
    )
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://kbase.github.io/cdm-data-loaders/schemas/pkg/root.json",
        "type": "object",
        "properties": {"val": {"$ref": "defs.json#/$defs/val"}},
    }
    override = {
        "defs.json": {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$defs": {"val": {"type": "integer"}},
        }
    }

    result = dereference_schema(schema, additional_resources=override, base_dir=tmp_path)

    assert result["properties"]["val"] == {"type": "integer"}


@pytest.mark.parametrize(
    "ref",
    [
        pytest.param("../outside.json#/$defs/x", id="parent-traversal-with-id"),
        pytest.param("https://other.example.com/remote.json#/$defs/x", id="different-remote-origin"),
        pytest.param("defs.json?v=1#/$defs/x", id="query-in-resource-uri"),
        pytest.param("/etc/passwd#/$defs/x", id="absolute-path"),
    ],
)
def test_dereference_schema_fail_root_id_rejects_unsafe_or_remote_refs(tmp_path: Path, ref: str) -> None:
    """dereference_schema rejects parent escapes, foreign origins, queries, and absolute paths when root has $id."""
    base_dir = tmp_path / "schemas"
    base_dir.mkdir()
    (tmp_path / "outside.json").write_text(
        json.dumps({"$schema": "https://json-schema.org/draft/2020-12/schema", "$defs": {"x": {"type": "string"}}}),
        encoding="utf-8",
    )
    (base_dir / "defs.json").write_text(
        json.dumps({"$schema": "https://json-schema.org/draft/2020-12/schema", "$defs": {"x": {"type": "string"}}}),
        encoding="utf-8",
    )
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://kbase.github.io/cdm-data-loaders/schemas/pkg/root.json",
        "type": "object",
        "properties": {"x": {"$ref": ref}},
    }

    with pytest.raises(DereferencingError, match="Unable to resolve"):
        dereference_schema(schema, base_dir=base_dir)
