"""IR and PyArrow component traversal and struct deduplication for Python schema codegen."""

from collections import Counter

import pyarrow as pa

from cdm_data_loaders.converters.core.ir import SchemaDocument, TypedNode
from cdm_data_loaders.converters.emitters.pyarrow_codegen.expressions import (
    CallExpr,
    ComponentExpr,
    TypeExpr,
)
from cdm_data_loaders.converters.emitters.pyarrow_codegen.formatting import (
    build_field_call,
    build_struct_expr,
    build_type_expr,
    field_spec_from_pa,
)
from cdm_data_loaders.converters.emitters.pyarrow_codegen.naming import (
    ComponentKey,
    RenderedFieldSpec,
    StructComponentSpec,
    to_upper_snake,
)


def extract_component_meta(node: TypedNode) -> tuple[ComponentKey, str | None, bool]:
    """Extract component identity, local type name, and inline flag from ``node.provenance``.

    :param TypedNode node: Object IR node representing a struct component.
    :return tuple[ComponentKey, str | None, bool]: Tuple of ``((component_id, nillable), type_name, is_inline)``.
    """
    meta = node.provenance.metadata if node.provenance is not None else {}
    comp_id = int(meta.get("component_id", id(node)))
    nillable = bool(meta.get("nillable", False))
    type_name = str(meta["type_name"]) if isinstance(meta.get("type_name"), str) else None
    is_inline = bool(meta.get("inline_struct", False))
    return (comp_id, nillable), type_name, is_inline


def unwrap_object_node(node: TypedNode | None) -> TypedNode | None:
    """Resolve ``node`` (or its first union branch) to an object ``TypedNode`` when applicable.

    :param TypedNode | None node: Candidate IR node.
    :return TypedNode | None: Resolved object ``TypedNode`` or ``None``.
    """
    if node is None:
        return None
    if node.type == "object":
        return node
    for branches in (node.one_of, node.any_of):
        if branches:
            return unwrap_object_node(branches[0])
    return None


def unwrap_array_element_node(node: TypedNode | None) -> TypedNode | None:
    """Resolve the homogeneous element ``TypedNode`` of an array ``TypedNode``.

    :param TypedNode | None node: Candidate array IR node.
    :return TypedNode | None: Element ``TypedNode`` or ``None``.
    """
    if node is None:
        return None
    if node.prefix_items:
        return node.prefix_items[0]
    if isinstance(node.items, tuple):
        return node.items[0] if node.items else None
    return node.items


def unwrap_map_value_node(node: TypedNode | None) -> TypedNode | None:
    """Resolve the value ``TypedNode`` of a map or dynamic-property object ``TypedNode``.

    :param TypedNode | None node: Candidate map or object IR node.
    :return TypedNode | None: Value ``TypedNode`` or ``None``.
    """
    if node is None:
        return None
    if node.value_type is not None:
        return node.value_type
    if node.pattern_properties:
        return next(iter(node.pattern_properties.values()))
    if node.additional_properties is not None and node.additional_properties.type not in {"any", "never"}:
        return node.additional_properties
    return None


class IRComponentCollector:
    """Traverse IR ``SchemaDocument`` trees alongside emitted PyArrow types to collect reusable struct components."""

    def __init__(self) -> None:
        """Initialize the IR component collector."""
        self.components: dict[ComponentKey, StructComponentSpec] = {}
        self.order: list[ComponentKey] = []
        self.el_name_types: dict[str, set[int]] = {}
        self._non_xsd_struct_keys: dict[int, list[tuple[pa.StructType, ComponentKey]]] = {}

    def _resolve_non_xsd_key(self, pa_struct: pa.StructType, candidate_key: ComponentKey) -> ComponentKey:
        """Deduplicate structurally identical non-XSD ``pa.StructType`` definitions including field metadata.

        :param pa.StructType pa_struct: Emitted struct type to compare with previously collected structs.
        :param ComponentKey candidate_key: Proposed component identity for ``pa_struct``.
        :return ComponentKey: Existing key for an equivalent struct, or ``candidate_key`` when no equivalent struct exists.
        """
        bucket = self._non_xsd_struct_keys.setdefault(hash(pa_struct), [])
        for existing_struct, existing_key in bucket:
            if existing_struct.equals(pa_struct, check_metadata=True):
                return existing_key
        bucket.append((pa_struct, candidate_key))
        return candidate_key

    def _record_component_name(self, node: TypedNode | None, el_name: str) -> None:
        """Record a component ID that affects disambiguation of ``el_name``.

        :param TypedNode | None node: IR node associated with the field name.
        :param str el_name: Element or field name.
        """
        if node is None:
            return
        metadata = node.provenance.metadata if node.provenance is not None else {}
        if "truncated_component_id" in metadata:
            self.el_name_types.setdefault(el_name, set()).add(int(metadata["truncated_component_id"]))
            return
        obj_node = unwrap_object_node(node)
        if obj_node is None:
            return
        obj_metadata = obj_node.provenance.metadata if obj_node.provenance is not None else {}
        if "component_id" in obj_metadata:
            self.el_name_types.setdefault(el_name, set()).add(int(obj_metadata["component_id"]))

    def assign_component_names(self) -> dict[ComponentKey, str]:
        """Assign unique ``*_STRUCT`` constant names to all collected components in post-order.

        :return dict[ComponentKey, str]: Mapping from ``ComponentKey`` to Python constant name.
        """
        names: dict[ComponentKey, str] = {}
        used: set[str] = set()
        type_id_nillables: Counter[int] = Counter(tid for tid, _ in self.order)

        for key in self.order:
            tid, nillable = key
            spec = self.components[key]
            if spec.type_local_name is not None:
                base = to_upper_snake(spec.type_local_name, strip_type_suffix=True)
            elif len(self.el_name_types.get(spec.el_name, ())) > 1 and spec.parent_el_name:
                base = f"{to_upper_snake(spec.parent_el_name)}_{to_upper_snake(spec.el_name)}"
            else:
                base = to_upper_snake(spec.el_name)

            if nillable and type_id_nillables[tid] > 1:
                base = f"{base}_NILLABLE"

            candidate = f"{base}_STRUCT"
            if candidate in used and spec.parent_el_name:
                candidate = f"{to_upper_snake(spec.parent_el_name)}_{candidate}"
            suffix = 2
            orig_candidate = candidate
            while candidate in used:
                candidate = f"{orig_candidate[:-7]}_{suffix}_STRUCT"
                suffix += 1

            used.add(candidate)
            names[key] = candidate

        return names

    def collect_document(
        self,
        tag_name: str,
        doc: SchemaDocument,
        pa_schema: pa.Schema,
    ) -> ComponentKey | RenderedFieldSpec:
        """Collect components for ``doc`` and return its root ``ComponentKey`` or scalar ``__text`` field spec.

        :param str tag_name: Table or root element name.
        :param SchemaDocument doc: IR schema document.
        :param pa.Schema pa_schema: Emitted PyArrow schema for ``doc``.
        :return ComponentKey | RenderedFieldSpec: ``ComponentKey`` for struct roots, or ``RenderedFieldSpec`` for scalar leaf tables.
        """
        root_meta = doc.root.provenance.metadata if doc.root.provenance is not None else {}
        if root_meta.get("scalar_leaf_table"):
            f0 = pa_schema.field(0)
            return field_spec_from_pa(f0, build_type_expr(f0.type))

        source = doc.root.provenance.source if doc.root.provenance is not None else None
        key, type_name, _ = extract_component_meta(doc.root)
        pa_struct = pa.struct(list(pa_schema))
        resolved_key = self._resolve_non_xsd_key(pa_struct, key) if source != "xsd" else key
        if resolved_key not in self.components:
            fields = self._build_struct_fields(doc.root, pa_struct, parent_el_name=tag_name)
            self.components[resolved_key] = StructComponentSpec(
                key=resolved_key,
                el_name=tag_name,
                parent_el_name=None,
                type_local_name=type_name,
                fields=tuple(fields),
                pa_struct=pa_struct,
            )
            self.order.append(resolved_key)
        return resolved_key

    def _build_struct_fields(
        self,
        obj_node: TypedNode,
        pa_struct: pa.StructType,
        *,
        parent_el_name: str,
    ) -> list[RenderedFieldSpec]:
        """Build field rendering specifications for ``obj_node`` and ``pa_struct``.

        :param TypedNode obj_node: Object IR node corresponding to ``pa_struct``.
        :param pa.StructType pa_struct: Emitted PyArrow struct type.
        :param str parent_el_name: Name of the enclosing element or field.
        :return list[RenderedFieldSpec]: List of rendered field specifications.
        """
        specs: list[RenderedFieldSpec] = []
        ir_props = obj_node.properties
        for idx, pa_field in enumerate(pa_struct):
            ir_field = ir_props[idx] if idx < len(ir_props) else None
            ir_child_node = ir_field.node if ir_field is not None else None
            field_name = pa_field.name
            self._record_component_name(ir_child_node, field_name)

            if isinstance(pa_field.type, pa.StructType):
                child_obj = unwrap_object_node(ir_child_node)
                struct_expr = self._collect_struct_node(
                    child_obj,
                    pa_field.type,
                    el_name=field_name,
                    parent_el_name=parent_el_name,
                )
                specs.append(field_spec_from_pa(pa_field, struct_expr))
            elif isinstance(pa_field.type, pa.ListType) and isinstance(pa_field.type.value_field.type, pa.StructType):
                item_pa_field = pa_field.type.value_field
                elem_ir = unwrap_array_element_node(ir_child_node)
                child_obj = unwrap_object_node(elem_ir)
                struct_expr = self._collect_struct_node(
                    child_obj,
                    item_pa_field.type,
                    el_name=field_name,
                    parent_el_name=parent_el_name,
                )
                item_spec = field_spec_from_pa(item_pa_field, struct_expr)
                specs.append(field_spec_from_pa(pa_field, CallExpr("pa.list_", (build_field_call(item_spec),))))
            else:
                type_expr = self._build_nested_type_expr(
                    ir_child_node,
                    pa_field.type,
                    el_name=field_name,
                    parent_el_name=parent_el_name,
                )
                specs.append(field_spec_from_pa(pa_field, type_expr))
        return specs

    def _collect_struct_node(
        self,
        child_obj: TypedNode | None,
        pa_struct: pa.StructType,
        *,
        el_name: str,
        parent_el_name: str,
    ) -> TypeExpr:
        """Collect a child struct component or build an inline expression for recursive or metadata-distinct structs.

        :param TypedNode | None child_obj: Child object IR node, if available.
        :param pa.StructType pa_struct: Emitted PyArrow struct type.
        :param str el_name: Element or field name for the struct.
        :param str parent_el_name: Name of the enclosing element or field.
        :return TypeExpr: Structured component reference or inline struct expression.
        """
        if child_obj is None or len(pa_struct) == 0:
            return build_type_expr(pa_struct)

        source = child_obj.provenance.source if child_obj.provenance is not None else None
        cache_key, type_name, is_inline = extract_component_meta(child_obj)

        if (
            not is_inline
            and cache_key in self.components
            and not self.components[cache_key].pa_struct.equals(pa_struct, check_metadata=True)
        ):
            is_inline = True

        if not is_inline:
            resolved_key = self._resolve_non_xsd_key(pa_struct, cache_key) if source != "xsd" else cache_key
            self.el_name_types.setdefault(el_name, set()).add(resolved_key[0])
            if resolved_key not in self.components:
                child_fields = self._build_struct_fields(
                    child_obj,
                    pa_struct,
                    parent_el_name=el_name,
                )
                self.components[resolved_key] = StructComponentSpec(
                    key=resolved_key,
                    el_name=el_name,
                    parent_el_name=parent_el_name,
                    type_local_name=type_name,
                    fields=tuple(child_fields),
                    pa_struct=pa_struct,
                )
                self.order.append(resolved_key)
            return ComponentExpr(resolved_key)

        inline_fields = self._build_struct_fields(
            child_obj,
            pa_struct,
            parent_el_name=el_name,
        )
        return build_struct_expr(inline_fields)

    def _build_nested_type_expr(
        self,
        ir_node: TypedNode | None,
        dtype: pa.DataType,
        *,
        el_name: str,
        parent_el_name: str,
    ) -> TypeExpr:
        """Build a scalar, list, or map expression, registering any nested struct components.

        :param TypedNode | None ir_node: Corresponding IR node, if available.
        :param pa.DataType dtype: Emitted PyArrow data type.
        :param str el_name: Element or field name.
        :param str parent_el_name: Name of the enclosing element or field.
        :return TypeExpr: Structured Python constructor expression.
        """
        if isinstance(dtype, pa.StructType):
            child_obj = unwrap_object_node(ir_node)
            return self._collect_struct_node(
                child_obj,
                dtype,
                el_name=el_name,
                parent_el_name=parent_el_name,
            )
        if isinstance(dtype, pa.ListType):
            item_field = dtype.value_field
            elem_ir = unwrap_array_element_node(ir_node)
            item_type_expr = self._build_nested_type_expr(
                elem_ir,
                item_field.type,
                el_name=el_name,
                parent_el_name=parent_el_name,
            )
            item_spec = field_spec_from_pa(item_field, item_type_expr)
            return CallExpr("pa.list_", (build_field_call(item_spec),))
        if isinstance(dtype, pa.MapType):
            key_expr = build_type_expr(dtype.key_field.type)
            val_field = dtype.item_field
            val_ir = unwrap_map_value_node(ir_node)
            val_type_expr = self._build_nested_type_expr(
                val_ir,
                val_field.type,
                el_name=el_name,
                parent_el_name=parent_el_name,
            )
            val_spec = field_spec_from_pa(val_field, val_type_expr)
            return CallExpr("pa.map_", (key_expr, build_field_call(val_spec)))
        return build_type_expr(dtype)
