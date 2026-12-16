"""Unit tests for cdm_data_loaders.converters.emitters.pyarrow_codegen.collector."""

from typing import Final

import pyarrow as pa
import pytest

from cdm_data_loaders.converters.core.ir import Field, Provenance, SchemaDocument, TypedNode
from cdm_data_loaders.converters.emitters.pyarrow_codegen.collector import (
    IRComponentCollector,
    extract_component_meta,
    unwrap_array_element_node,
    unwrap_map_value_node,
    unwrap_object_node,
)
from cdm_data_loaders.converters.emitters.pyarrow_codegen.expressions import CallExpr, ComponentExpr
from cdm_data_loaders.converters.emitters.pyarrow_codegen.naming import RenderedFieldSpec

PLAIN_OBJECT_NODE: Final[TypedNode] = TypedNode("object")
ELEM_STRING_NODE: Final[TypedNode] = TypedNode("string")
MAP_VALUE_INT_NODE: Final[TypedNode] = TypedNode("integer")
BAD_NAME_OBJECT_NODE: Final[TypedNode] = TypedNode("object", provenance=Provenance("xsd", (), {"type_name": 123}))


@pytest.mark.parametrize(
    ("node", "expected"),
    [
        pytest.param(
            PLAIN_OBJECT_NODE,
            ((id(PLAIN_OBJECT_NODE), False), None, False),
            id="plain-object-falls-back-to-node-id",
        ),
        pytest.param(
            TypedNode(
                "object",
                provenance=Provenance(
                    "xsd",
                    (),
                    {"component_id": 7, "nillable": True, "type_name": "ItemType", "inline_struct": True},
                ),
            ),
            ((7, True), "ItemType", True),
            id="provenance-metadata-present",
        ),
        pytest.param(
            BAD_NAME_OBJECT_NODE,
            ((id(BAD_NAME_OBJECT_NODE), False), None, False),
            id="non-string-type-name-ignored",
        ),
    ],
)
def test_extract_component_meta_variants(
    node: TypedNode,
    expected: tuple[tuple[int, bool], str | None, bool],
) -> None:
    """Verify extract_component_meta extracts component key, type name, and inline flag."""
    assert extract_component_meta(node) == expected


@pytest.mark.parametrize(
    ("node", "expected"),
    [
        pytest.param(None, None, id="none"),
        pytest.param(TypedNode("string"), None, id="scalar"),
        pytest.param(PLAIN_OBJECT_NODE, PLAIN_OBJECT_NODE, id="direct-object"),
        pytest.param(TypedNode("any", one_of=(PLAIN_OBJECT_NODE,)), PLAIN_OBJECT_NODE, id="one-of-object"),
        pytest.param(TypedNode("any", any_of=(PLAIN_OBJECT_NODE,)), PLAIN_OBJECT_NODE, id="any-of-object"),
    ],
)
def test_unwrap_object_node_variants(node: TypedNode | None, expected: TypedNode | None) -> None:
    """Verify unwrap_object_node unwraps direct and combinator-wrapped object nodes."""
    assert unwrap_object_node(node) is expected


@pytest.mark.parametrize(
    ("node", "expected"),
    [
        pytest.param(None, None, id="none"),
        pytest.param(TypedNode("array", prefix_items=(ELEM_STRING_NODE,)), ELEM_STRING_NODE, id="prefix-items"),
        pytest.param(TypedNode("array", items=(ELEM_STRING_NODE,)), ELEM_STRING_NODE, id="items-tuple"),
        pytest.param(TypedNode("array", items=()), None, id="empty-items-tuple"),
        pytest.param(TypedNode("array", items=ELEM_STRING_NODE), ELEM_STRING_NODE, id="single-items-node"),
    ],
)
def test_unwrap_array_element_node_variants(node: TypedNode | None, expected: TypedNode | None) -> None:
    """Verify unwrap_array_element_node extracts the element node from array variants."""
    assert unwrap_array_element_node(node) is expected


@pytest.mark.parametrize(
    ("node", "expected"),
    [
        pytest.param(None, None, id="none"),
        pytest.param(TypedNode("map", value_type=MAP_VALUE_INT_NODE), MAP_VALUE_INT_NODE, id="map-value-type"),
        pytest.param(
            TypedNode("object", pattern_properties={"^k": MAP_VALUE_INT_NODE}),
            MAP_VALUE_INT_NODE,
            id="pattern-properties",
        ),
        pytest.param(
            TypedNode("object", additional_properties=MAP_VALUE_INT_NODE),
            MAP_VALUE_INT_NODE,
            id="additional-properties",
        ),
        pytest.param(
            TypedNode("object", additional_properties=TypedNode("any")),
            None,
            id="additional-properties-any",
        ),
        pytest.param(
            TypedNode("object", additional_properties=TypedNode("never")),
            None,
            id="additional-properties-never",
        ),
    ],
)
def test_unwrap_map_value_node_variants(node: TypedNode | None, expected: TypedNode | None) -> None:
    """Verify unwrap_map_value_node extracts value nodes for maps and map-like objects."""
    assert unwrap_map_value_node(node) is expected


def test_ir_component_collector_collect_document_scalar_leaf_table() -> None:
    """Verify collect_document returns a RenderedFieldSpec directly for scalar leaf tables."""
    collector = IRComponentCollector()
    scalar_doc = SchemaDocument(root=TypedNode("object", provenance=Provenance("xsd", (), {"scalar_leaf_table": True})))

    scalar_spec = collector.collect_document("note", scalar_doc, pa.schema([pa.field("__text", pa.string())]))

    assert isinstance(scalar_spec, RenderedFieldSpec)
    assert scalar_spec.name == "__text"


def test_ir_component_collector_scan_collect_and_assign_names() -> None:
    """Verify IRComponentCollector handles truncated IDs, maps, nested lists, collisions, and inline fallback."""
    collector = IRComponentCollector()

    trunc_node = TypedNode("string", provenance=Provenance("xsd", (), {"truncated_component_id": 99}))
    leaf_obj = TypedNode(
        "object",
        properties=(Field("v", TypedNode("integer")),),
        provenance=Provenance("json-schema", (), {"component_id": 10}),
    )
    leaf_obj_same_key_diff_struct = TypedNode(
        "object",
        properties=(Field("v", TypedNode("string")),),
        provenance=Provenance("json-schema", (), {"component_id": 10}),
    )
    cyclic_obj = TypedNode(
        "object",
        properties=(Field("name", TypedNode("string")),),
        provenance=Provenance("xsd", (), {"component_id": 20}),
    )
    # self-referential properties via another node sharing component_id=20
    cyclic_holder = TypedNode(
        "object",
        properties=(
            Field("self_ref", cyclic_obj),
            Field("trunc", trunc_node),
            Field("nested_map", TypedNode("map", value_type=leaf_obj)),
            Field("nested_list", TypedNode("array", items=TypedNode("array", items=leaf_obj_same_key_diff_struct))),
            Field("empty_obj", TypedNode("object")),
        ),
        provenance=Provenance("xsd", (), {"component_id": 20}),
    )
    doc = SchemaDocument(root=cyclic_holder)
    pa_leaf_int = pa.struct([pa.field("v", pa.int64())])
    pa_leaf_str = pa.struct([pa.field("v", pa.string())])
    pa_schema = pa.schema(
        [
            pa.field("self_ref", pa.struct([pa.field("name", pa.string())])),
            pa.field("trunc", pa.string()),
            pa.field("nested_map", pa.map_(pa.string(), pa_leaf_int)),
            pa.field("nested_list", pa.list_(pa.list_(pa_leaf_str))),
            pa.field("empty_obj", pa.struct([])),
        ]
    )
    root_key = collector.collect_document("root", doc, pa_schema)
    assert root_key == (20, False)
    trunc_id = 99
    assert trunc_id in collector.el_name_types["trunc"]
    assert "empty_obj" not in collector.el_name_types

    # nillable=True on component_id=10 triggers _NILLABLE suffix
    nillable_leaf = TypedNode(
        "object",
        properties=(Field("v", TypedNode("integer")),),
        provenance=Provenance("xsd", (), {"component_id": 10, "nillable": True}),
    )
    collector.collect_document("nested_map", SchemaDocument(root=nillable_leaf), pa.schema([pa.field("v", pa.int64())]))

    # duplicate root name without parent triggers _2_STRUCT suffix
    dup_root = TypedNode(
        "object",
        properties=(Field("v", TypedNode("integer")),),
        provenance=Provenance("xsd", (), {"component_id": 30}),
    )
    collector.collect_document("nested_map", SchemaDocument(root=dup_root), pa.schema([pa.field("v", pa.int64())]))

    names = collector.assign_component_names()
    assert names[(10, True)] == "NESTED_MAP_NILLABLE_STRUCT"
    assert names[(30, False)] == "NESTED_MAP_2_STRUCT"
    nested_map_expr = next(f.type_expr for f in collector.components[(20, False)].fields if f.name == "nested_map")
    assert isinstance(nested_map_expr, CallExpr)
    assert nested_map_expr.args[1].args[1] == ComponentExpr((10, False))
    nested_list_expr = next(f.type_expr for f in collector.components[(20, False)].fields if f.name == "nested_list")
    assert isinstance(nested_list_expr, CallExpr)
    nested_list_item_expr = nested_list_expr.args[0].args[1]
    assert isinstance(nested_list_item_expr, CallExpr)
    nested_item_expr = nested_list_item_expr.args[0].args[1]
    assert isinstance(nested_item_expr, CallExpr)
    assert nested_item_expr.function == "pa.struct"


def test_ir_component_collector_deduplicates_non_xsd_structs_checking_metadata() -> None:
    """Identical non-XSD inline structs deduplicate while distinct metadata and XSD structs stay separate."""
    collector = IRComponentCollector()
    struct_a = TypedNode(
        "object",
        properties=(Field("begin", TypedNode("string")),),
        provenance=Provenance("json-schema", ()),
    )
    struct_b_same = TypedNode(
        "object",
        properties=(Field("begin", TypedNode("string")),),
        provenance=Provenance("json-schema", ()),
    )
    struct_c_diff_meta = TypedNode(
        "object",
        properties=(Field("begin", TypedNode("string")),),
        provenance=Provenance("json-schema", ()),
    )
    root_doc = SchemaDocument(
        root=TypedNode(
            "object",
            properties=(
                Field(
                    "first_holder",
                    TypedNode("object", properties=(Field("tag_a", TypedNode("string")), Field("range", struct_a))),
                ),
                Field(
                    "second_holder",
                    TypedNode(
                        "object", properties=(Field("tag_b", TypedNode("string")), Field("range", struct_b_same))
                    ),
                ),
                Field(
                    "meta_holder",
                    TypedNode(
                        "object", properties=(Field("tag_c", TypedNode("string")), Field("range", struct_c_diff_meta))
                    ),
                ),
            ),
            provenance=Provenance("json-schema", (), {"component_id": 1}),
        )
    )
    pa_same = pa.struct([pa.field("begin", pa.string(), metadata={"k": "v1"})])
    pa_diff_meta = pa.struct([pa.field("begin", pa.string(), metadata={"k": "v2"})])
    pa_schema = pa.schema(
        [
            pa.field("first_holder", pa.struct([pa.field("tag_a", pa.string()), pa.field("range", pa_same)])),
            pa.field("second_holder", pa.struct([pa.field("tag_b", pa.string()), pa.field("range", pa_same)])),
            pa.field("meta_holder", pa.struct([pa.field("tag_c", pa.string()), pa.field("range", pa_diff_meta)])),
        ]
    )

    collector.collect_document("report", root_doc, pa_schema)
    names = collector.assign_component_names()

    range_names = [name for key, name in names.items() if collector.components[key].el_name == "range"]
    assert len(range_names) == len(["same", "diff_meta"])
    assert not any("RANGE_RANGE" in name for name in range_names)
    first_expr = next(
        f.type_expr
        for f in collector.components[(id(root_doc.root.properties[0].node), False)].fields
        if f.name == "range"
    )
    second_expr = next(
        f.type_expr
        for f in collector.components[(id(root_doc.root.properties[1].node), False)].fields
        if f.name == "range"
    )
    assert first_expr == second_expr


def test_ir_component_collector_xsd_distinct_component_ids_stay_separate() -> None:
    """XSD components with distinct component_id keep separate keys even with equal Arrow structs."""
    xsd_collector = IRComponentCollector()
    xsd_a = TypedNode(
        "object", properties=(Field("v", TypedNode("string")),), provenance=Provenance("xsd", (), {"component_id": 100})
    )
    xsd_b = TypedNode(
        "object", properties=(Field("v", TypedNode("string")),), provenance=Provenance("xsd", (), {"component_id": 200})
    )
    xsd_pa = pa.schema([pa.field("v", pa.string())])
    key_a = xsd_collector.collect_document("first", SchemaDocument(root=xsd_a), xsd_pa)
    key_b = xsd_collector.collect_document("second", SchemaDocument(root=xsd_b), xsd_pa)
    assert key_a != key_b


def test_ir_component_collector_deduplicates_non_xsd_roots_without_provenance() -> None:
    """Handle root provenance=None and deduplicate identical non-XSD roots."""
    collector = IRComponentCollector()
    pa_schema = pa.schema([pa.field("x", pa.int64())])
    doc_a = SchemaDocument(root=TypedNode("object", properties=(Field("x", TypedNode("integer")),)))
    doc_b = SchemaDocument(root=TypedNode("object", properties=(Field("x", TypedNode("integer")),)))
    assert collector.collect_document("plain", doc_a, pa_schema) == collector.collect_document(
        "plain_dup", doc_b, pa_schema
    )
    assert len(collector.components) == 1


def test_ir_component_collector_increments_root_collision_suffixes() -> None:
    """Increment numeric component name suffixes beyond _2_STRUCT for repeated root collisions."""
    pa_schema = pa.schema([pa.field("x", pa.int64())])
    xsd_collector = IRComponentCollector()
    keys = [
        xsd_collector.collect_document(
            "same_root",
            SchemaDocument(
                root=TypedNode(
                    "object",
                    properties=(Field("x", TypedNode("integer")),),
                    provenance=Provenance("xsd", (), {"component_id": comp_id}),
                )
            ),
            pa_schema,
        )
        for comp_id in (101, 102, 103)
    ]
    names = xsd_collector.assign_component_names()
    assert [names[k] for k in keys] == ["SAME_ROOT_STRUCT", "SAME_ROOT_2_STRUCT", "SAME_ROOT_3_STRUCT"]


def test_ir_component_collector_parent_disambiguation_across_containers_and_unions() -> None:
    """Disambiguate child struct names inside lists, inline structs, nested lists, maps, and union wrappers."""
    collector = IRComponentCollector()
    pa_leaf_a = pa.struct([pa.field("a", pa.string())])
    pa_leaf_b = pa.struct([pa.field("b", pa.string())])

    def obj_node(comp_id: int, field_name: str) -> TypedNode:
        """Create an XSD object node with one string field and component_id metadata.

        :param int comp_id: Component identifier.
        :param str field_name: Child field name.
        :return TypedNode: Object IR node.
        """
        return TypedNode(
            "object",
            properties=(Field(field_name, TypedNode("string")),),
            provenance=Provenance("xsd", (), {"component_id": comp_id}),
        )

    root_node = TypedNode(
        "object",
        properties=(
            Field(
                "holder_list_a",
                TypedNode(
                    "object",
                    properties=(Field("item_a", TypedNode("array", items=obj_node(1, "a"))),),
                    provenance=Provenance("xsd", (), {"component_id": 10}),
                ),
            ),
            Field(
                "holder_list_b",
                TypedNode(
                    "object",
                    properties=(Field("item_a", TypedNode("array", items=obj_node(2, "b"))),),
                    provenance=Provenance("xsd", (), {"component_id": 11}),
                ),
            ),
            Field(
                "holder_inline_a",
                TypedNode(
                    "object",
                    properties=(Field("inline_child", obj_node(3, "a")),),
                    provenance=Provenance("xsd", (), {"component_id": 12, "inline_struct": True}),
                ),
            ),
            Field(
                "holder_inline_b",
                TypedNode(
                    "object",
                    properties=(Field("inline_child", obj_node(4, "b")),),
                    provenance=Provenance("xsd", (), {"component_id": 13, "inline_struct": True}),
                ),
            ),
            Field(
                "holder_nested_list_a",
                TypedNode(
                    "object",
                    properties=(Field("deep", TypedNode("array", items=TypedNode("array", items=obj_node(5, "a")))),),
                    provenance=Provenance("xsd", (), {"component_id": 14}),
                ),
            ),
            Field(
                "holder_nested_list_b",
                TypedNode(
                    "object",
                    properties=(Field("deep", TypedNode("array", items=TypedNode("array", items=obj_node(6, "b")))),),
                    provenance=Provenance("xsd", (), {"component_id": 15}),
                ),
            ),
            Field(
                "holder_map_a",
                TypedNode(
                    "object",
                    properties=(Field("mapped", TypedNode("map", value_type=obj_node(7, "a"))),),
                    provenance=Provenance("xsd", (), {"component_id": 16}),
                ),
            ),
            Field(
                "holder_map_b",
                TypedNode(
                    "object",
                    properties=(Field("mapped", TypedNode("map", value_type=obj_node(8, "b"))),),
                    provenance=Provenance("xsd", (), {"component_id": 17}),
                ),
            ),
            Field("union_wrap", TypedNode("any", one_of=(obj_node(18, "a"),))),
            Field("union_wrap_b", TypedNode("any", one_of=(obj_node(19, "b"),))),
            Field("collapsed_union", TypedNode("any", one_of=(obj_node(18, "a"),))),
            Field("extra_unmatched_ir", TypedNode("object")),
        ),
        provenance=Provenance("xsd", (), {"component_id": 99}),
    )
    pa_schema = pa.schema(
        [
            pa.field("holder_list_a", pa.struct([pa.field("item_a", pa.list_(pa_leaf_a))])),
            pa.field("holder_list_b", pa.struct([pa.field("item_a", pa.list_(pa_leaf_b))])),
            pa.field("holder_inline_a", pa.struct([pa.field("inline_child", pa_leaf_a)])),
            pa.field("holder_inline_b", pa.struct([pa.field("inline_child", pa_leaf_b)])),
            pa.field("holder_nested_list_a", pa.struct([pa.field("deep", pa.list_(pa.list_(pa_leaf_a)))])),
            pa.field("holder_nested_list_b", pa.struct([pa.field("deep", pa.list_(pa.list_(pa_leaf_b)))])),
            pa.field("holder_map_a", pa.struct([pa.field("mapped", pa.map_(pa.string(), pa_leaf_a))])),
            pa.field("holder_map_b", pa.struct([pa.field("mapped", pa.map_(pa.string(), pa_leaf_b))])),
            pa.field("union_wrap", pa_leaf_a),
            pa.field("union_wrap_b", pa_leaf_b),
            pa.field("collapsed_union", pa.string()),
        ]
    )
    collector.collect_document("root", SchemaDocument(root=root_node), pa_schema)
    names = collector.assign_component_names()
    assert names[(1, False)] == "HOLDER_LIST_A_ITEM_A_STRUCT"
    assert names[(2, False)] == "HOLDER_LIST_B_ITEM_A_STRUCT"
    assert names[(3, False)] == "HOLDER_INLINE_A_INLINE_CHILD_STRUCT"
    assert names[(4, False)] == "HOLDER_INLINE_B_INLINE_CHILD_STRUCT"
    assert names[(5, False)] == "HOLDER_NESTED_LIST_A_DEEP_STRUCT"
    assert names[(6, False)] == "HOLDER_NESTED_LIST_B_DEEP_STRUCT"
    assert names[(7, False)] == "HOLDER_MAP_A_MAPPED_STRUCT"
    assert names[(8, False)] == "HOLDER_MAP_B_MAPPED_STRUCT"
    union_comp_id = 18
    assert union_comp_id in collector.el_name_types["union_wrap"]
    assert union_comp_id in collector.el_name_types["collapsed_union"]


def test_ir_component_collector_falls_back_when_pa_struct_exceeds_ir_properties() -> None:
    """Fall back when emitted PyArrow struct has more fields than obj_node.properties."""
    empty_ir_collector = IRComponentCollector()
    empty_ir_doc = SchemaDocument(
        root=TypedNode("object", properties=(), provenance=Provenance("xsd", (), {"component_id": 500}))
    )
    empty_ir_collector.collect_document("fallback", empty_ir_doc, pa.schema([pa.field("extra", pa.string())]))
    assert empty_ir_collector.components[(500, False)].fields[0].name == "extra"
