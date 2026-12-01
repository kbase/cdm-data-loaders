"""Read strict Draft 2020-12 JSON Schema documents with ``$defs`` recursion into the IR."""

from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from frozendict import frozendict
from pydantic import BaseModel, ConfigDict, InstanceOf
from pydantic import Field as PydanticField
from pydantic.json_schema import SkipJsonSchema

from cdm_data_loaders.converters.core.errors import ConversionError, ErrorCodeMap, raise_spec_error
from cdm_data_loaders.converters.core.extensions import ExtensionRegistry, default_extension_registry
from cdm_data_loaders.converters.core.guards import require_object_root
from cdm_data_loaders.converters.core.inference import unify_scalar_specs
from cdm_data_loaders.converters.core.ir import (
    Field,
    NodeHints,
    NodeType,
    Provenance,
    SchemaDocument,
    TypedNode,
)
from cdm_data_loaders.converters.sources.json_schema.common import extract_constraints, extract_extensions
from cdm_data_loaders.converters.sources.json_schema.strict_combinators import (
    classify_node_kind,
    extract_object_parts_with_refs,
    merge_property_definitions,
    merge_ref_target_and_siblings,
)
from cdm_data_loaders.converters.sources.json_schema.strict_refs import (
    DEFAULT_FORBIDDEN_RECURSIVE_FORMATS,
    StrictBuildContext,
    StrictNodeMeta,
    check_no_forbidden_types_in_recursive_cycle,
    get_inherited_description,
    has_null_possibility,
    is_null_branch,
    resolve_ref,
    validate_node,
)
from cdm_data_loaders.converters.sources.json_schema.strict_scalars import resolve_scalar
from cdm_data_loaders.utils.recursion import DEFAULT_MAX_RECURSION_DEPTH, StrictPositiveRecursionDepth
from cdm_data_loaders.validation.jsonschema.keywords import strip_ref_target_identity
from cdm_data_loaders.validation.jsonschema.models import LocalDefsSchema


class StrictJsonSchemaReader(BaseModel):
    """Read Draft 2020-12 JSON Schema documents under the strict tabular conversion specification."""

    model_config = ConfigDict(arbitrary_types_allowed=True, extra="forbid", frozen=True)

    extension_registry: InstanceOf[ExtensionRegistry] = PydanticField(default_factory=default_extension_registry)
    error_type: SkipJsonSchema[type[ConversionError]] = ConversionError
    converter_name: str = "StrictJsonSchemaReader"
    max_recursion_depth: StrictPositiveRecursionDepth = DEFAULT_MAX_RECURSION_DEPTH
    error_by_code: ErrorCodeMap = PydanticField(default_factory=frozendict)
    forbidden_recursive_formats: frozenset[str] = DEFAULT_FORBIDDEN_RECURSIVE_FORMATS

    def read(self, source: LocalDefsSchema) -> SchemaDocument:
        """Read and lower a validated Draft 2020-12 JSON Schema under the strict specification.

        :param source: Validated ``LocalDefsSchema`` wrapper.
        :type source: LocalDefsSchema
        :return: Lowered ``SchemaDocument``.
        :rtype: SchemaDocument
        """
        if not isinstance(source, LocalDefsSchema):
            msg = f"{self.converter_name} requires a LocalDefsSchema input, got {type(source).__name__}"
            raise_spec_error("E1", msg, error_type=self.error_type, error_by_code=self.error_by_code)
        schema = dict(source.jsonschema)
        validator_cls = source.validator_cls
        require_object_root(
            schema,
            self.error_by_code.get("E2", self.error_type),
            target="a struct schema",
        )

        defs = schema.get("$defs", {})
        if not isinstance(defs, Mapping):
            msg = "$defs must be a mapping of definition names to schema objects"
            raise self.error_type(msg)

        root_dict = validate_node(
            schema,
            extension_registry=self.extension_registry,
            error_type=self.error_type,
            error_by_code=self.error_by_code,
        )
        root_kind = classify_node_kind(
            root_dict,
            defs,
            extension_registry=self.extension_registry,
            error_type=self.error_type,
            error_by_code=self.error_by_code,
        )
        if root_kind == "map":
            msg = "Top-level root schema cannot be a dynamic map without fixed properties; root JSON Schema did not resolve to a struct"
            raise_spec_error("E2", msg, error_type=self.error_type, error_by_code=self.error_by_code)
        if root_kind != "object":
            msg = f"Top-level root schema must resolve to a fixed-property object, got {root_kind!r}"
            raise_spec_error("E2", msg, error_type=self.error_type, error_by_code=self.error_by_code)

        ctx = StrictBuildContext(
            defs=defs,
            ref_counts={},
            max_recursion_depth=self.max_recursion_depth,
            extension_registry=self.extension_registry,
            error_type=self.error_type,
            error_by_code=self.error_by_code,
            forbidden_recursive_formats=self.forbidden_recursive_formats,
        )
        root_meta = self._build_node_meta(root_dict, defs, (), nullable=False, facet_source=schema)
        node = self._build_merged_object(root_dict, ctx, root_meta)
        return SchemaDocument(
            root=node,
            dialect=schema["$schema"],
            identifier=schema.get("$id"),
            annotations=node.annotations,
            extensions=node.extensions,
            provenance=Provenance(source="json-schema"),
            jsonschema_validator_cls=validator_cls,
        )

    def read_node(self, source: object) -> TypedNode:
        """Read a standalone schema fragment under strict rules without root-object guards.

        :param source: JSON Schema fragment mapping or boolean schema.
        :type source: object
        :return: Lowered ``TypedNode``.
        :rtype: TypedNode
        """
        ctx = StrictBuildContext(
            defs={},
            ref_counts={},
            max_recursion_depth=self.max_recursion_depth,
            extension_registry=self.extension_registry,
            error_type=self.error_type,
            error_by_code=self.error_by_code,
            forbidden_recursive_formats=self.forbidden_recursive_formats,
        )
        return self._build_field_node(source, ctx, (), required_in_parent=True)

    def _build_node_meta(
        self,
        node: Mapping[str, Any],
        defs: Mapping[str, Any],
        path: tuple[str | int, ...],
        *,
        nullable: bool,
        facet_source: Mapping[str, Any] | None = None,
    ) -> StrictNodeMeta:
        """Build a ``StrictNodeMeta`` with inherited description, extensions, and constraints.

        :param node: Validated JSON Schema node used for description inheritance.
        :type node: Mapping[str, Any]
        :param defs: Root ``$defs`` mapping.
        :type defs: Mapping[str, Any]
        :param path: JSON pointer path tuple.
        :type path: tuple[str | int, ...]
        :param nullable: Whether the node is nullable.
        :type nullable: bool
        :param facet_source: Optional mapping from which to extract extensions and constraints.
        :type facet_source: Mapping[str, Any] | None
        :return: Populated ``StrictNodeMeta``.
        :rtype: StrictNodeMeta
        """
        source = facet_source if facet_source is not None else node
        desc = get_inherited_description(node, defs, error_type=self.error_type, error_by_code=self.error_by_code)
        return StrictNodeMeta(
            path=path,
            nullable=nullable,
            annotations={"description": desc} if desc else {},
            extensions=extract_extensions(source, self.extension_registry),
            constraints=extract_constraints(source),
        )

    def _resolve_and_unify_scalar_branches(
        self,
        scalar_branches: list[dict[str, Any]],
        ctx: StrictBuildContext,
        path: tuple[str | int, ...],
    ) -> tuple[NodeType, NodeHints, str]:
        """Build each scalar branch node and unify their scalar types and labels.

        :param scalar_branches: List of scalar branch schema dictionaries.
        :type scalar_branches: list[dict[str, Any]]
        :param ctx: Active strict build context.
        :type ctx: StrictBuildContext
        :param path: Provenance path for scalar branch evaluation.
        :type path: tuple[str | int, ...]
        :return: Unified ``(NodeType, NodeHints, jsonschema_type)`` tuple.
        :rtype: tuple[NodeType, NodeHints, str]
        """
        resolved_scalars: list[tuple[NodeType, NodeHints, str]] = []
        branch_meta = StrictNodeMeta(path=path)
        for scalar_branch in scalar_branches:
            s_node = self._build_type(scalar_branch, ctx, branch_meta)
            s_label = s_node.provenance.metadata.get("jsonschema_type") if s_node.provenance else None
            if not isinstance(s_label, str):
                msg = f"Expected scalar branch with jsonschema_type label, got {scalar_branch!r}"
                raise self.error_type(msg)
            resolved_scalars.append((s_node.type, s_node.hints, s_label))
        return unify_scalar_specs(resolved_scalars)

    def _build_merged_object(
        self,
        node: dict[str, Any],
        ctx: StrictBuildContext,
        meta: StrictNodeMeta,
        *,
        force_all_nullable: bool = False,
        scalar_branches: list[dict[str, Any]] | None = None,
    ) -> TypedNode:
        """Build an object ``TypedNode`` from an object schema and its combinator branches.

        :param node: Object JSON Schema node dictionary.
        :type node: dict[str, Any]
        :param ctx: Active strict build context.
        :type ctx: StrictBuildContext
        :param meta: Node metadata payload.
        :type meta: StrictNodeMeta
        :param force_all_nullable: Whether to force all properties to be nullable.
        :type force_all_nullable: bool
        :param scalar_branches: Optional scalar union branches to synthesize into ``_value``.
        :type scalar_branches: list[dict[str, Any]] | None
        :return: Object ``TypedNode``.
        :rtype: TypedNode
        """
        props_by_name, required, extracted_scalars = extract_object_parts_with_refs(node, ctx)
        all_scalars = list(scalar_branches or [])
        for scalar_node in extracted_scalars:
            if scalar_node not in all_scalars:
                all_scalars.append(scalar_node)

        if all_scalars:
            force_all_nullable = True
            if "_value" in props_by_name:
                msg = "Property name '_value' in object branch collides with synthesized '_value' field in scalar+object union"
                raise_spec_error("E12", msg, error_type=self.error_type, error_by_code=self.error_by_code)

        fields: list[Field] = []
        for prop_name, (merged_prop, prop_ctx) in props_by_name.items():
            is_req = (prop_name in required) and not force_all_nullable
            prop_node = self._build_field_node(
                merged_prop, prop_ctx, (*meta.path, "properties", prop_name), required_in_parent=is_req
            )
            fields.append(
                Field(
                    name=prop_name,
                    node=prop_node,
                    required=not bool(prop_node.nullable),
                    provenance=prop_node.provenance,
                )
            )

        if all_scalars:
            val_path = (*meta.path, "_value")
            val_type, val_hints, val_label = self._resolve_and_unify_scalar_branches(all_scalars, ctx, val_path)
            val_prov = Provenance(source="json-schema", path=val_path, metadata={"jsonschema_type": val_label})
            val_node = TypedNode(type=val_type, nullable=True, hints=val_hints, provenance=val_prov)
            fields.append(Field(name="_value", node=val_node, required=False, provenance=val_prov))

        if not fields:
            msg = "Empty object schema with no properties cannot be converted to a PyArrow struct"
            raise_spec_error("E3", msg, error_type=self.error_type, error_by_code=self.error_by_code)
        return TypedNode(
            type="object",
            nullable=meta.nullable,
            hints=NodeHints(logical_type="struct"),
            properties=tuple(fields),
            required_names=tuple(f.name for f in fields if f.required),
            additional_properties=TypedNode(type="never", nullable=False),
            annotations=meta.annotations,
            extensions=meta.extensions,
            constraints=meta.constraints,
            provenance=Provenance(source="json-schema", path=meta.path),
        )

    def _build_map(
        self,
        node: dict[str, Any],
        ctx: StrictBuildContext,
        meta: StrictNodeMeta,
    ) -> TypedNode:
        """Build a map ``TypedNode`` from a dynamic map object schema.

        :param node: Map JSON Schema node dictionary.
        :type node: dict[str, Any]
        :param ctx: Active strict build context.
        :type ctx: StrictBuildContext
        :param meta: Node metadata payload.
        :type meta: StrictNodeMeta
        :return: Map ``TypedNode``.
        :rtype: TypedNode
        """
        val_schemas: list[dict[str, Any]] = []
        if isinstance(node.get("additionalProperties"), dict):
            val_schemas.append(
                validate_node(
                    node["additionalProperties"],
                    extension_registry=self.extension_registry,
                    error_type=self.error_type,
                    error_by_code=self.error_by_code,
                )
            )
        val_schemas.extend(
            validate_node(
                pat_schema,
                extension_registry=self.extension_registry,
                error_type=self.error_type,
                error_by_code=self.error_by_code,
            )
            for pat_schema in node.get("patternProperties", {}).values()
        )
        val_schema = merge_property_definitions(val_schemas)
        val_node = self._build_field_node(
            val_schema, ctx, (*meta.path, "additionalProperties"), required_in_parent=True
        )
        key_node = TypedNode(
            type="string",
            nullable=False,
            hints=NodeHints(logical_type="string"),
            provenance=Provenance(source="json-schema", path=meta.path, metadata={"jsonschema_type": "string"}),
        )
        return TypedNode(
            type="map",
            nullable=meta.nullable,
            hints=NodeHints(logical_type="map"),
            key_type=key_node,
            value_type=val_node,
            annotations=meta.annotations,
            extensions=meta.extensions,
            constraints=meta.constraints,
            provenance=Provenance(source="json-schema", path=meta.path),
        )

    def _build_array(
        self,
        node: dict[str, Any],
        ctx: StrictBuildContext,
        meta: StrictNodeMeta,
    ) -> TypedNode:
        """Build a list ``TypedNode`` or closed tuple-struct ``TypedNode`` (``prefixItems``).

        :param node: Array JSON Schema node dictionary.
        :type node: dict[str, Any]
        :param ctx: Active strict build context.
        :type ctx: StrictBuildContext
        :param meta: Node metadata payload.
        :type meta: StrictNodeMeta
        :return: Array or tuple-struct ``TypedNode``.
        :rtype: TypedNode
        """
        if "prefixItems" in node:
            if node.get("items") not in (False, None):
                msg = "Open tuple combining prefixItems with schema-valued items is not supported"
                raise_spec_error("E5", msg, error_type=self.error_type, error_by_code=self.error_by_code)
            min_items = node.get("minItems", 0)
            fields: list[Field] = []
            for idx, item_schema in enumerate(node["prefixItems"]):
                item_node = self._build_field_node(
                    item_schema, ctx, (*meta.path, "prefixItems", idx), required_in_parent=idx < min_items
                )
                fields.append(
                    Field(
                        name=f"item_{idx}",
                        node=item_node,
                        required=not bool(item_node.nullable),
                        provenance=item_node.provenance,
                    )
                )
            if not fields:
                msg = "Empty prefixItems tuple cannot be converted to a PyArrow struct"
                raise_spec_error("E3", msg, error_type=self.error_type, error_by_code=self.error_by_code)
            return TypedNode(
                type="object",
                nullable=meta.nullable,
                hints=NodeHints(logical_type="struct"),
                properties=tuple(fields),
                required_names=tuple(f.name for f in fields if f.required),
                additional_properties=TypedNode(type="never", nullable=False),
                annotations=meta.annotations,
                extensions=meta.extensions,
                constraints=meta.constraints,
                provenance=Provenance(source="json-schema", path=meta.path),
            )

        validated_items = validate_node(
            node.get("items"),
            extension_registry=self.extension_registry,
            error_type=self.error_type,
            error_by_code=self.error_by_code,
        )
        item_node = self._build_field_node(validated_items, ctx, (*meta.path, "items"), required_in_parent=True)
        return TypedNode(
            type="array",
            nullable=meta.nullable,
            hints=NodeHints(logical_type="list"),
            items=item_node,
            annotations=meta.annotations,
            extensions=meta.extensions,
            constraints=meta.constraints,
            provenance=Provenance(source="json-schema", path=meta.path),
        )

    def _build_union_type(
        self,
        node: dict[str, Any],
        ctx: StrictBuildContext,
        meta: StrictNodeMeta,
    ) -> TypedNode:
        """Resolve an ``anyOf`` or ``oneOf`` combinator node into a ``TypedNode``.

        :param node: Union JSON Schema node dictionary.
        :type node: dict[str, Any]
        :param ctx: Active strict build context.
        :type ctx: StrictBuildContext
        :param meta: Node metadata payload.
        :type meta: StrictNodeMeta
        :return: Unified ``TypedNode``.
        :rtype: TypedNode
        """
        kw = "anyOf" if "anyOf" in node else "oneOf"
        non_null = [
            validate_node(
                b,
                extension_registry=self.extension_registry,
                error_type=self.error_type,
                error_by_code=self.error_by_code,
            )
            for b in node[kw]
            if not (isinstance(b, Mapping) and is_null_branch(b))
        ]
        if not non_null:
            msg = f"Standalone null-only {kw} combinator cannot be converted to a PyArrow field"
            raise_spec_error("E11", msg, error_type=self.error_type, error_by_code=self.error_by_code)
        if len(non_null) == 1:
            return self._build_type(non_null[0], ctx, meta)

        obj_branches: list[dict[str, Any]] = []
        scalar_branches: list[dict[str, Any]] = []
        for branch in non_null:
            kind = classify_node_kind(
                branch,
                ctx.defs,
                extension_registry=self.extension_registry,
                error_type=self.error_type,
                error_by_code=self.error_by_code,
            )
            if kind == "object":
                obj_branches.append(branch)
            elif kind == "scalar":
                scalar_branches.append(branch)
            else:
                msg = f"Incompatible branch shape {kind!r} in {kw} combinator"
                raise_spec_error("E8", msg, error_type=self.error_type, error_by_code=self.error_by_code)

        if scalar_branches and not obj_branches:
            u_type, u_hints, u_label = self._resolve_and_unify_scalar_branches(scalar_branches, ctx, meta.path)
            return TypedNode(
                type=u_type,
                nullable=meta.nullable,
                hints=u_hints,
                annotations=meta.annotations,
                extensions=meta.extensions,
                constraints=meta.constraints,
                provenance=Provenance(source="json-schema", path=meta.path, metadata={"jsonschema_type": u_label}),
            )

        if obj_branches and not scalar_branches:
            return self._build_merged_object(node, ctx, meta)

        return self._build_merged_object(
            node,
            ctx,
            meta,
            force_all_nullable=True,
            scalar_branches=scalar_branches,
        )

    def _build_ref_type(
        self,
        validated: dict[str, Any],
        ctx: StrictBuildContext,
        meta: StrictNodeMeta,
    ) -> TypedNode:
        """Resolve and build a ``$ref`` schema node with recursion depth tracking.

        :param validated: Validated schema dictionary containing ``$ref``.
        :type validated: dict[str, Any]
        :param ctx: Active strict build context.
        :type ctx: StrictBuildContext
        :param meta: Node metadata payload.
        :type meta: StrictNodeMeta
        :return: Resolved ``TypedNode``.
        :rtype: TypedNode
        """
        ref_name, target = resolve_ref(
            validated["$ref"], ctx.defs, error_type=self.error_type, error_by_code=self.error_by_code
        )
        kind = classify_node_kind(
            validated,
            ctx.defs,
            extension_registry=self.extension_registry,
            error_type=self.error_type,
            error_by_code=self.error_by_code,
        )
        count = ctx.ref_counts.get(ref_name, 0)
        if count >= 1:
            check_no_forbidden_types_in_recursive_cycle(ref_name, target, ctx)
        if count >= ctx.max_recursion_depth:
            return TypedNode(
                type="string",
                nullable=meta.nullable,
                hints=NodeHints(logical_type="string"),
                annotations=meta.annotations,
                extensions=meta.extensions,
                constraints=meta.constraints,
                provenance=Provenance(source="json-schema", path=meta.path),
            )
        sibling_keys = {k: v for k, v in validated.items() if k not in {"$ref", "description"}}
        if not sibling_keys:
            next_ctx = ctx.with_ref(ref_name)
            result = self._build_type(strip_ref_target_identity(target), next_ctx, meta)
            if result.type == "object":
                prov_meta = dict(result.provenance.metadata) if result.provenance is not None else {}
                prov_meta.setdefault("component_id", hash(("jsonschema_ref", ref_name)))
                prov_meta.setdefault("type_name", ref_name)
                if count >= 1:
                    prov_meta["inline_struct"] = True
                return replace(
                    result,
                    provenance=Provenance(
                        result.provenance.source if result.provenance is not None else "json-schema",
                        result.provenance.path if result.provenance is not None else meta.path,
                        prov_meta,
                    ),
                )
            return result
        if kind == "object":
            return self._build_merged_object(validated, ctx, meta)
        next_ctx = ctx.with_ref(ref_name)
        merged = merge_ref_target_and_siblings(
            target,
            validated,
            exclude_keys=frozenset({"$ref", "description"}),
        )
        merged_meta = replace(meta, constraints=extract_constraints(merged))
        return self._build_type(merged, next_ctx, merged_meta)

    def _build_type(
        self,
        node: object,
        ctx: StrictBuildContext,
        meta: StrictNodeMeta,
    ) -> TypedNode:
        """Convert any JSON Schema node into a strict ``TypedNode``.

        :param node: Raw JSON Schema node.
        :type node: object
        :param ctx: Active strict build context.
        :type ctx: StrictBuildContext
        :param meta: Node metadata payload.
        :type meta: StrictNodeMeta
        :return: Lowered ``TypedNode``.
        :rtype: TypedNode
        """
        validated = validate_node(
            node,
            extension_registry=self.extension_registry,
            error_type=self.error_type,
            error_by_code=self.error_by_code,
        )
        if is_null_branch(validated):
            msg = "Standalone null-only schema cannot be converted to a PyArrow field"
            raise_spec_error("E11", msg, error_type=self.error_type, error_by_code=self.error_by_code)

        if "$ref" in validated:
            return self._build_ref_type(validated, ctx, meta)

        if (
            ("anyOf" in validated or "oneOf" in validated)
            and "properties" not in validated
            and "allOf" not in validated
        ):
            return self._build_union_type(validated, ctx, meta)

        kind = classify_node_kind(
            validated,
            ctx.defs,
            extension_registry=self.extension_registry,
            error_type=self.error_type,
            error_by_code=self.error_by_code,
        )
        if kind == "object":
            return self._build_merged_object(validated, ctx, meta)
        if kind == "map":
            return self._build_map(validated, ctx, meta)
        if kind == "array":
            return self._build_array(validated, ctx, meta)
        s_type, s_hints, s_label = resolve_scalar(
            validated, error_type=self.error_type, error_by_code=self.error_by_code
        )
        raw_decl = validated.get("type")
        declared_type: str | tuple[str, ...] | None = (
            tuple(str(t) for t in raw_decl)
            if isinstance(raw_decl, list)
            else (raw_decl if isinstance(raw_decl, str) else None)
        )
        return TypedNode(
            type=s_type,
            declared_type=declared_type,
            nullable=meta.nullable,
            hints=s_hints,
            annotations=meta.annotations,
            extensions=meta.extensions,
            constraints=meta.constraints,
            provenance=Provenance(source="json-schema", path=meta.path, metadata={"jsonschema_type": s_label}),
        )

    def _build_field_node(
        self,
        node: object,
        ctx: StrictBuildContext,
        path: tuple[str | int, ...],
        *,
        required_in_parent: bool,
    ) -> TypedNode:
        """Build a ``TypedNode`` with nullability, description, extensions, and constraints for a field or item.

        :param node: Raw field or item JSON Schema node.
        :type node: object
        :param ctx: Active strict build context.
        :type ctx: StrictBuildContext
        :param path: JSON pointer path tuple.
        :type path: tuple[str | int, ...]
        :param required_in_parent: Whether the field is required in its parent object.
        :type required_in_parent: bool
        :return: Lowered ``TypedNode``.
        :rtype: TypedNode
        """
        validated = validate_node(
            node,
            extension_registry=self.extension_registry,
            error_type=self.error_type,
            error_by_code=self.error_by_code,
        )
        nullable = (not required_in_parent) or has_null_possibility(
            validated, ctx.defs, error_type=self.error_type, error_by_code=self.error_by_code
        )
        meta = self._build_node_meta(validated, ctx.defs, path, nullable=nullable)
        return self._build_type(validated, ctx, meta)
