"""Draft 2020-12 JSON Schema offline reference registry, checking, and dereferencing utilities."""

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from pathlib import Path
from typing import Any, cast
from urllib.parse import unquote, urlsplit, urlunsplit

from referencing import Registry, Resource
from referencing._core import Resolved, Resolver
from referencing.exceptions import NoSuchResource, Unresolvable
from referencing.jsonschema import DRAFT202012

from cdm_data_loaders.utils.recursion import validate_positive_int_param
from cdm_data_loaders.validation.jsonschema.keywords import (
    DECLARATION_ONLY_KEYWORDS,
    DICT_OF_SCHEMAS_KEYWORDS,
    LIST_OF_SCHEMAS_KEYWORDS,
    SINGLE_SCHEMA_KEYWORDS,
    XSV_CONFIG_KEYWORD,
    extract_local_def_name,
    strip_ref_target_identity,
)


class DereferencingError(ValueError):
    """Raised when a JSON Schema document cannot be dereferenced or has unresolvable references."""


@dataclass
class DereferenceContext:
    """Mutable state for a single ``dereference_schema()`` or ``inline_external_and_non_defs_refs()`` call."""

    resolver: Resolver[Any]
    max_ref_depth: int
    root_defs: Mapping[str, Any] = dataclass_field(default_factory=dict)
    preserve_local_defs: bool = False
    merge_all_of: bool = True
    active_refs: set[str] = dataclass_field(default_factory=set)
    active_target_ids: set[int] = dataclass_field(default_factory=set)


def _extract_base_uri_dir(schema_id: object) -> str | None:
    """Return the base directory URI prefix for a schema ``$id``, or ``None`` when unsuited for prefix mapping.

    :param schema_id: Candidate ``$id`` keyword value from a JSON Schema mapping.
    :type schema_id: object
    :return: Directory-terminated URI prefix string, or ``None`` for non-strings, empty strings, opaque URNs,
        and bare filenames without directory segments.
    :rtype: str | None
    """
    if not isinstance(schema_id, str) or not schema_id:
        return None
    parsed = urlsplit(schema_id)
    if not parsed.netloc and "/" not in parsed.path:
        return None
    dir_path = f"{parsed.path.rsplit('/', 1)[0]}/" if "/" in parsed.path else "/"
    return urlunsplit((parsed.scheme, parsed.netloc, dir_path, "", ""))


def _resolve_uri_to_local_target(
    uri: str,
    resolved_base: Path,
    uri_dir_map: Mapping[str, Path],
) -> Path | None:
    """Resolve a relative or ``$id``-prefixed URI to an existing file inside ``resolved_base``.

    :param uri: Target resource URI passed to the ``referencing`` retriever.
    :type uri: str
    :param resolved_base: Resolved root directory restricting local file access.
    :type resolved_base: Path
    :param uri_dir_map: Mapping of known base URI directory prefixes to resolved local directories.
    :type uri_dir_map: Mapping[str, Path]
    :return: Resolved local file path inside ``resolved_base``, or ``None`` when invalid or outside ``resolved_base``.
    :rtype: Path | None
    """
    parsed = urlsplit(uri)
    if parsed.query or parsed.fragment:
        return None
    matched_prefix = max((prefix for prefix in uri_dir_map if uri.startswith(prefix)), key=len, default=None)
    if matched_prefix is not None:
        target_dir = uri_dir_map[matched_prefix]
        rel_path = unquote(uri[len(matched_prefix) :])
    elif not parsed.scheme and not parsed.netloc:
        target_dir = resolved_base
        rel_path = unquote(parsed.path)
    else:
        return None
    if not rel_path or Path(rel_path).is_absolute():
        return None
    candidate = (target_dir / rel_path).resolve()
    if not candidate.is_relative_to(resolved_base) or not candidate.is_file():
        return None
    return candidate


def _make_local_file_retriever(base_dir: Path, *, root_id: object = None) -> Callable[[str], Resource[Any]]:
    """Build a ``referencing`` retrieve callback that loads relative JSON Schema files under ``base_dir``.

    :param base_dir: Base directory used to resolve relative ``$ref`` file paths.
    :type base_dir: Path
    :param root_id: Optional root schema ``$id`` used to map base-URI-resolved references back to ``base_dir``.
    :type root_id: object
    :return: Retrieve callback returning a ``referencing.Resource`` for a relative or ``$id``-prefixed URI.
    :rtype: Callable[[str], Resource[Any]]
    """
    resolved_base = base_dir.resolve()
    uri_dir_map: dict[str, Path] = {}
    if (root_prefix := _extract_base_uri_dir(root_id)) is not None:
        uri_dir_map[root_prefix] = resolved_base

    def _retrieve(uri: str) -> Resource[Any]:
        candidate = _resolve_uri_to_local_target(uri, resolved_base, uri_dir_map)
        if candidate is None:
            raise NoSuchResource(ref=uri)
        try:
            doc = json.loads(candidate.read_bytes())
        except (OSError, json.JSONDecodeError) as exc:
            raise NoSuchResource(ref=uri) from exc
        if not isinstance(doc, Mapping):
            raise NoSuchResource(ref=uri)
        return DRAFT202012.create_resource(dict(doc))

    return _retrieve


def build_ref_registry(
    schema: Mapping[str, Any],
    additional_resources: Mapping[str, Mapping[str, Any]] | None = None,
    *,
    base_dir: Path | None = None,
) -> tuple[Registry[Any], Resolver[Any]]:
    """Build an offline Draft 2020-12 ``referencing.Registry`` and root ``Resolver`` for ``schema``.

    :param schema: Root JSON Schema document mapping.
    :type schema: Mapping[str, Any]
    :param additional_resources: Mapping of URI to schema mapping for external ``$ref`` targets.
    :type additional_resources: Mapping[str, Mapping[str, Any]] | None
    :param base_dir: Optional directory for resolving relative local file ``$ref`` targets at runtime.
    :type base_dir: Path | None
    :return: Tuple of ``(registry, root_resolver)``.
    :rtype: tuple[Registry[Any], Resolver[Any]]
    """
    additional_resources = additional_resources or {}
    root_dict = dict(schema)

    root_resource = DRAFT202012.create_resource(root_dict)
    resources = [(uri, DRAFT202012.create_resource(dict(doc))) for uri, doc in additional_resources.items()]

    root_id = root_dict.get("$id")
    if (root_prefix := _extract_base_uri_dir(root_id)) is not None:
        extra_resources: list[tuple[str, Resource[Any]]] = []
        for uri, res in resources:
            parsed = urlsplit(uri)
            if not parsed.scheme and not parsed.netloc and not Path(uri).is_absolute():
                resolved_uri = f"{root_prefix}{uri}"
                if resolved_uri not in additional_resources:
                    extra_resources.append((resolved_uri, res))
        resources.extend(extra_resources)

    base_registry: Registry[Any] = (
        Registry(retrieve=_make_local_file_retriever(base_dir, root_id=root_id)) if base_dir is not None else Registry()
    )
    registry: Registry[Any] = base_registry.with_resources(resources)
    resolver: Resolver[Any] = registry.resolver_with_root(root_resource)
    return registry, resolver


def _verify_ref_target(
    ref: object,
    resolver: Resolver[Any],
    visited: set[tuple[int, str]],
) -> None:
    """Resolve ``ref`` against ``resolver`` and recursively check its target if unvisited.

    :param ref: Raw ``$ref`` keyword value.
    :type ref: object
    :param resolver: Active ``referencing.Resolver``.
    :type resolver: Resolver[Any]
    :param visited: Visited ``(id(contents), ref)`` pairs.
    :type visited: set[tuple[int, str]]
    :raises DereferencingError: If ``ref`` is non-string or unresolvable.
    """
    if not isinstance(ref, str):
        err_msg = f"Invalid non-string $ref {ref!r}."
        raise DereferencingError(err_msg)
    try:
        resolved = resolver.lookup(ref)
    except Unresolvable as exc:
        err_msg = f"Unable to resolve $ref {ref!r}: {exc}"
        raise DereferencingError(err_msg) from exc
    except (AttributeError, TypeError) as exc:
        err_msg = f"$ref {ref!r} resolves to a non-object schema: {exc}"
        raise DereferencingError(err_msg) from exc

    visit_key = (id(resolved.contents), ref)
    if visit_key not in visited:
        visited.add(visit_key)
        _walk_and_check_refs(resolved.contents, resolved.resolver, visited)


def _walk_and_check_refs(
    node: object,
    resolver: Resolver[Any],
    visited: set[tuple[int, str]],
) -> None:
    """Recursively verify that every ``$ref`` reachable from ``node`` resolves offline.

    :param node: Current JSON Schema node or boolean.
    :type node: object
    :param resolver: Active ``referencing.Resolver`` for ``node``'s document scope.
    :type resolver: Resolver[Any]
    :param visited: Set of ``(id(target_contents), ref)`` pairs already verified to prevent cycles.
    :type visited: set[tuple[int, str]]
    :raises DereferencingError: If any ``$ref`` is non-string or unresolvable.
    """
    if isinstance(node, bool) or not isinstance(node, Mapping):
        return

    if "$ref" in node:
        _verify_ref_target(node["$ref"], resolver, visited)

    for key, value in node.items():
        if key == "$ref":
            continue
        if (key in DICT_OF_SCHEMAS_KEYWORDS or key in DECLARATION_ONLY_KEYWORDS) and isinstance(value, Mapping):
            for child in value.values():
                _walk_and_check_refs(child, resolver, visited)
        elif (key in LIST_OF_SCHEMAS_KEYWORDS or key == "allOf") and isinstance(value, list):
            for child in value:
                _walk_and_check_refs(child, resolver, visited)
        elif (key in SINGLE_SCHEMA_KEYWORDS or key in {"items", XSV_CONFIG_KEYWORD}) and isinstance(
            value, (Mapping, bool)
        ):
            _walk_and_check_refs(value, resolver, visited)


def check_refs_resolvable(
    schema: Mapping[str, Any],
    additional_resources: Mapping[str, Mapping[str, Any]] | None = None,
    *,
    base_dir: Path | None = None,
) -> Registry[Any]:
    """Verify every ``$ref`` in ``schema`` resolves offline and return the populated ``Registry``.

    Preserves recursive ``$ref``s and ``allOf`` without modifying ``schema``.

    :param schema: JSON Schema document to inspect.
    :type schema: Mapping[str, Any]
    :param additional_resources: Mapping of URI to schema mapping for external ``$ref`` targets.
    :type additional_resources: Mapping[str, Mapping[str, Any]] | None
    :param base_dir: Optional directory for resolving relative local file ``$ref`` targets.
    :type base_dir: Path | None
    :return: Populated offline ``referencing.Registry``.
    :rtype: Registry[Any]
    :raises DereferencingError: If any ``$ref`` is unresolvable or invalid.
    """
    registry, resolver = build_ref_registry(schema, additional_resources, base_dir=base_dir)
    _walk_and_check_refs(schema, resolver, visited=set())
    return registry


def dereference_schema(
    schema: dict[str, Any],
    additional_resources: Mapping[str, dict[str, Any]] | None = None,
    *,
    max_ref_depth: int = 50,
    base_dir: Path | None = None,
) -> dict[str, Any]:
    """Resolve every ``$ref`` and merge ``allOf`` branches in a Draft 2020-12 ``schema``.

    :param schema: JSON Schema document to dereference.
    :type schema: dict[str, Any]
    :param additional_resources: Mapping of URI to schema dict for external ``$ref`` targets.
    :type additional_resources: Mapping[str, dict[str, Any]] | None
    :param max_ref_depth: Maximum depth of a ``$ref`` chain before raising ``DereferencingError``.
    :type max_ref_depth: int
    :param base_dir: Optional directory for resolving relative local file ``$ref`` targets.
    :type base_dir: Path | None
    :return: ``$ref``-free and ``allOf``-free JSON Schema document.
    :rtype: dict[str, Any]
    :raises TypeError: If ``max_ref_depth`` is a boolean or not an integer.
    :raises ValueError: If ``max_ref_depth`` is less than ``1``.
    :raises DereferencingError: If a ``$ref`` is unresolvable, circular, or exceeds ``max_ref_depth``.
    """
    validate_positive_int_param(max_ref_depth, "max_ref_depth")
    _, resolver = build_ref_registry(schema, additional_resources, base_dir=base_dir)

    ctx = DereferenceContext(
        resolver=resolver,
        max_ref_depth=max_ref_depth,
    )
    return cast("dict[str, Any]", _dereference(schema, ctx))


def inline_external_and_non_defs_refs(
    schema: Mapping[str, Any],
    additional_resources: Mapping[str, Mapping[str, Any]] | None = None,
    *,
    max_ref_depth: int = 50,
    base_dir: Path | None = None,
) -> dict[str, Any]:
    """Inline external and non-``#/$defs/<name>`` references while preserving local ``$defs`` and ``allOf``.

    Flat root references of the form ``#/$defs/<name>`` (including recursive cycles) are kept intact for
    consumers such as ``StrictJsonSchemaReader`` that handle bounded recursion natively.

    :param schema: Draft 2020-12 JSON Schema document to normalize.
    :type schema: Mapping[str, Any]
    :param additional_resources: Mapping of URI to schema mapping for external ``$ref`` targets.
    :type additional_resources: Mapping[str, Mapping[str, Any]] | None
    :param max_ref_depth: Maximum depth of an inlined ``$ref`` chain before raising ``DereferencingError``.
    :type max_ref_depth: int
    :param base_dir: Optional directory for resolving relative local file ``$ref`` targets.
    :type base_dir: Path | None
    :return: Normalized JSON Schema dictionary with only local ``#/$defs/<name>`` references remaining.
    :rtype: dict[str, Any]
    :raises TypeError: If ``max_ref_depth`` is a boolean or not an integer.
    :raises ValueError: If ``max_ref_depth`` is less than ``1``.
    :raises DereferencingError: If any reference is unresolvable, circular (for inlined refs), boolean,
        or exceeds ``max_ref_depth``.
    """
    validate_positive_int_param(max_ref_depth, "max_ref_depth")
    schema_dict = dict(schema)
    _, resolver = build_ref_registry(schema_dict, additional_resources, base_dir=base_dir)
    raw_defs = schema_dict.get("$defs")
    root_defs: Mapping[str, Any] = raw_defs if isinstance(raw_defs, Mapping) else {}

    ctx = DereferenceContext(
        resolver=resolver,
        max_ref_depth=max_ref_depth,
        root_defs=root_defs,
        preserve_local_defs=True,
        merge_all_of=False,
    )
    return cast("dict[str, Any]", _dereference(schema_dict, ctx, in_root=True))


def merge_schema_pair(
    base: Mapping[str, Any],
    overlay: Mapping[str, Any],
    *,
    pair_subschema_merger: Callable[[list[dict[str, Any]]], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Deep-merge ``overlay`` onto ``base`` while preserving nested schema maps and ``required`` sets.

    :param base: Base schema dictionary.
    :type base: Mapping[str, Any]
    :param overlay: Overlay schema dictionary taking scalar precedence over ``base``.
    :type overlay: Mapping[str, Any]
    :param pair_subschema_merger: Optional combiner for colliding sub-mappings under schema map keywords.
    :type pair_subschema_merger: Callable[[list[dict[str, Any]]], dict[str, Any]] | None
    :return: Merged schema dictionary.
    :rtype: dict[str, Any]
    """
    merged: dict[str, Any] = dict(base)
    for key, value in overlay.items():
        if key in DICT_OF_SCHEMAS_KEYWORDS and isinstance(merged.get(key), Mapping) and isinstance(value, Mapping):
            sub_map: dict[str, Any] = dict(merged[key])
            for sub_key, sub_val in value.items():
                existing = sub_map.get(sub_key)
                if isinstance(existing, Mapping) and isinstance(sub_val, Mapping):
                    if pair_subschema_merger is not None:
                        sub_map[sub_key] = pair_subschema_merger([dict(existing), dict(sub_val)])
                    else:
                        sub_map[sub_key] = merge_schema_pair(existing, sub_val)
                else:
                    sub_map[sub_key] = sub_val
            merged[key] = sub_map
        elif key == "required" and isinstance(value, list):
            prior_req = merged["required"] if isinstance(merged.get("required"), list) else []
            merged["required"] = list(dict.fromkeys([*prior_req, *value]))
        elif key == "allOf" and isinstance(merged.get("allOf"), list) and isinstance(value, list):
            merged["allOf"] = [*merged["allOf"], *value]
        else:
            merged[key] = value
    return merged


def _lookup_ref_target(ref: object, ctx: DereferenceContext) -> tuple[str, Resolved[Any], int]:
    """Validate and look up ``ref`` against ``ctx.resolver`` while checking cycle and depth limits.

    :param ref: Raw ``$ref`` keyword value.
    :type ref: object
    :param ctx: Active dereference context.
    :type ctx: DereferenceContext
    :return: Tuple of ``(ref_str, resolved_lookup, target_object_id)``.
    :rtype: tuple[str, Resolved[Any], int]
    :raises DereferencingError: If ``ref`` is non-string, circular, too deep, unresolvable, or non-object.
    """
    if not isinstance(ref, str):
        err_msg = f"Invalid non-string $ref {ref!r}."
        raise DereferencingError(err_msg)

    if ref in ctx.active_refs:
        err_msg = (
            f"Circular $ref detected at {ref!r}. JSON Schemas with self-referential "
            "structures (e.g. recursive tree/linked-list) cannot be dereferenced."
        )
        raise DereferencingError(err_msg)

    if len(ctx.active_refs) >= ctx.max_ref_depth:
        msg = f"$ref chain exceeded max depth ({ctx.max_ref_depth}) near {ref!r}."
        raise DereferencingError(msg)

    try:
        resolved = ctx.resolver.lookup(ref)
    except Unresolvable as exc:
        err_msg = f"Unable to resolve $ref {ref!r}: {exc}"
        raise DereferencingError(err_msg) from exc
    except (AttributeError, TypeError) as exc:
        err_msg = f"$ref {ref!r} resolves to a non-object schema: {exc}"
        raise DereferencingError(err_msg) from exc

    if isinstance(resolved.contents, bool):
        err_msg = (
            f"$ref {ref!r} resolves to a boolean schema ({resolved.contents!r}). Boolean schemas "
            "reached via $ref are not supported by the dereferencer; inline the boolean "
            "schema at the reference site instead."
        )
        raise DereferencingError(err_msg)

    if not isinstance(resolved.contents, Mapping):
        err_msg = f"$ref {ref!r} resolves to a non-object schema ({resolved.contents!r})."
        raise DereferencingError(err_msg)

    target_id = id(resolved.contents)
    if target_id in ctx.active_target_ids:
        err_msg = (
            f"Circular $ref detected at {ref!r}. JSON Schemas with self-referential "
            "structures (e.g. recursive tree/linked-list) cannot be dereferenced."
        )
        raise DereferencingError(err_msg)

    return ref, resolved, target_id


def _merge_all_of(schema: dict[str, Any], ctx: DereferenceContext) -> dict[str, Any]:
    """Merge an ``allOf`` keyword's branches into a single flattened schema.

    :param schema: Schema fragment containing ``allOf``.
    :type schema: dict[str, Any]
    :param ctx: Active dereference context.
    :type ctx: DereferenceContext
    :return: Schema with ``allOf`` merged and nested ``$ref``/``allOf`` resolved.
    :rtype: dict[str, Any]
    :raises DereferencingError: If any ``allOf`` branch is ``False``, non-mapping, or fails dereferencing.
    """
    branches = schema["allOf"]
    if not isinstance(branches, list):
        err_msg = f"'allOf' must be a list of schemas, got {branches!r}."
        raise DereferencingError(err_msg)

    merged: dict[str, Any] = {}
    for sub_schema in branches:
        if isinstance(sub_schema, bool):
            if sub_schema:
                continue
            err_msg = (
                "allOf branch is boolean schema False, which makes the combined schema unsatisfiable "
                "and cannot be flattened into an object/scalar schema."
            )
            raise DereferencingError(err_msg)
        if not isinstance(sub_schema, dict):
            err_msg = f"allOf branch must be a schema object or boolean True, got {sub_schema!r}."
            raise DereferencingError(err_msg)
        deref_sub = cast("dict[str, Any]", _dereference(sub_schema, ctx))
        merged = merge_schema_pair(merged, deref_sub)

    sibling_schema = {k: v for k, v in schema.items() if k != "allOf"}
    if sibling_schema:
        deref_siblings = cast("dict[str, Any]", _dereference(sibling_schema, ctx))
        merged = merge_schema_pair(merged, deref_siblings)
    return merged


def _dereference_ref_node(schema: dict[str, Any], ctx: DereferenceContext, *, in_root: bool = False) -> dict[str, Any]:
    """Resolve or preserve a ``$ref`` node while keeping cycle state and target resolver scope active.

    :param schema: Schema mapping containing ``$ref``.
    :type schema: dict[str, Any]
    :param ctx: Active dereference context.
    :type ctx: DereferenceContext
    :param in_root: Whether traversal is currently in the root document scope.
    :type in_root: bool
    :return: Dereferenced or preserved-ref schema dictionary.
    :rtype: dict[str, Any]
    """
    raw_ref = schema["$ref"]
    sibling_keys = {k: v for k, v in schema.items() if k != "$ref"}
    if ctx.preserve_local_defs and _is_preserved_local_def_ref(raw_ref, ctx, in_root=in_root):
        result: dict[str, Any] = {"$ref": raw_ref}
        if sibling_keys:
            normalized_siblings = cast("dict[str, Any]", _dereference(sibling_keys, ctx, in_root=in_root))
            result.update(normalized_siblings)
        return result

    ref, resolved, target_id = _lookup_ref_target(raw_ref, ctx)
    target_in_root = in_root and ref.startswith("#")
    caller_resolver = ctx.resolver
    ctx.active_refs.add(ref)
    ctx.active_target_ids.add(target_id)
    try:
        ctx.resolver = resolved.resolver
        deref_target = cast(
            "dict[str, Any]",
            _dereference(strip_ref_target_identity(resolved.contents), ctx, in_root=target_in_root),
        )
        ctx.resolver = caller_resolver
        if sibling_keys:
            deref_siblings = cast("dict[str, Any]", _dereference(sibling_keys, ctx, in_root=in_root))
            return merge_schema_pair(deref_target, deref_siblings)
        return deref_target
    finally:
        ctx.active_refs.discard(ref)
        ctx.active_target_ids.discard(target_id)
        ctx.resolver = caller_resolver


def _dereference(schema: object, ctx: DereferenceContext, *, in_root: bool = False) -> object:
    """Resolve ``$ref`` (and optionally ``allOf``) across every nested level of ``schema``.

    :param schema: Schema fragment or boolean schema to traverse.
    :type schema: object
    :param ctx: Active dereference context.
    :type ctx: DereferenceContext
    :param in_root: Whether traversal is currently in the root document scope.
    :type in_root: bool
    :return: Normalized schema fragment.
    :rtype: object
    :raises DereferencingError: If any nested ``$ref`` is unresolvable, circular, or exceeds ``ctx.max_ref_depth``.
    """
    if isinstance(schema, bool) or not isinstance(schema, dict):
        return schema

    if "$ref" in schema:
        return _dereference_ref_node(schema, ctx, in_root=in_root)

    if ctx.merge_all_of and "allOf" in schema:
        return _merge_all_of(schema, ctx)

    result: dict[str, Any] = {}
    for key, value in schema.items():
        if key in DECLARATION_ONLY_KEYWORDS:
            if ctx.preserve_local_defs and in_root and isinstance(value, dict):
                result[key] = {k: _dereference(v, ctx, in_root=True) for k, v in value.items()}
            continue
        if key in DICT_OF_SCHEMAS_KEYWORDS and isinstance(value, dict):
            result[key] = {k: _dereference(v, ctx, in_root=in_root) for k, v in value.items()}
        elif (key in LIST_OF_SCHEMAS_KEYWORDS or (not ctx.merge_all_of and key == "allOf")) and isinstance(value, list):
            result[key] = [_dereference(v, ctx, in_root=in_root) for v in value]
        elif (key in SINGLE_SCHEMA_KEYWORDS or key in {"items", XSV_CONFIG_KEYWORD}) and isinstance(
            value, (dict, bool)
        ):
            result[key] = _dereference(value, ctx, in_root=in_root)
        else:
            result[key] = value
    return result


def _is_preserved_local_def_ref(ref: object, ctx: DereferenceContext, *, in_root: bool) -> bool:
    """Return whether ``ref`` is a flat root ``#/$defs/<name>`` reference that should be preserved.

    :param ref: Raw ``$ref`` value.
    :type ref: object
    :param ctx: Active dereference context carrying ``root_defs``.
    :type ctx: DereferenceContext
    :param in_root: Whether traversal is currently within the root document scope.
    :type in_root: bool
    :return: ``True`` if ``ref`` is a valid flat local ``#/$defs/<name>`` pointer.
    :rtype: bool
    :raises DereferencingError: If ``ref`` is a flat ``#/$defs/<name>`` whose target is missing.
    """
    if not in_root:
        return False
    def_name = extract_local_def_name(ref)
    if def_name is None:
        return False
    if def_name not in ctx.root_defs:
        err_msg = f"Unable to resolve $ref {ref!r}: definition {def_name!r} does not exist in $defs"
        raise DereferencingError(err_msg)
    return True
