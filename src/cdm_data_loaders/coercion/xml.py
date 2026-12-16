"""Convert lxml XML elements into typed Python dictionaries according to an XSD schema."""

import base64
import datetime as dt
import functools
import json
from collections.abc import Callable
from typing import Any, Final

import xmlschema
from lxml.etree import Element
from xmlschema.validators import XsdComplexType, XsdElement, XsdType

from cdm_data_loaders.converters.exceptions.facades.xsd_to_pyarrow import (
    ERROR_BY_CODE,
    XsdToPyArrowError,
)
from cdm_data_loaders.utils.recursion import DEFAULT_MAX_RECURSION_DEPTH, validate_positive_int_param
from cdm_data_loaders.utils.xml_utils import TEXT_FIELD_NAME, local_name
from cdm_data_loaders.validation.xsd.particles import resolve_child_cardinality
from cdm_data_loaders.validation.xsd.scalars import (
    BUILTIN_LIST_ITEM_TYPES,
    INTEGER_SCALAR_KINDS,
    XsdScalarKind,
    builtin_xsd_name,
    resolve_xsd_scalar_kind,
    unwrap_item_type,
)
from cdm_data_loaders.validation.xsd.traversal import (
    TraversalContext,
    check_no_forbidden_types_under_recursion,
    classify_leaf_element_type,
    collect_attributes,
    collect_unique_children,
    prepare_target_traversal,
    require_complex_type,
    resolve_elements_at_level,
    validate_complex_subtree,
    validate_target_struct_element,
)

XSI_NAMESPACE: Final[str] = "{http://www.w3.org/2001/XMLSchema-instance}"
XSI_NIL: Final[str] = f"{XSI_NAMESPACE}nil"


def _is_ignored_attr(attr_name: str) -> bool:
    """Return True if an XML attribute is an ``xmlns`` or ``xsi:*`` attribute that should be stripped.

    :param str attr_name: Attribute name (local or Clark notation).
    :return bool: ``True`` if the attribute should be ignored.
    """
    return attr_name.startswith((XSI_NAMESPACE, "xsi:", "xmlns", "{http://www.w3.org/2000/xmlns/}"))


def _is_xsi_nil(element: Element) -> bool:
    """Return True if ``element`` carries ``xsi:nil='true'`` or ``xsi:nil='1'``.

    :param Element element: XML element to inspect.
    :return bool: ``True`` if the element is marked nil.
    """
    val = element.attrib.get(XSI_NIL) or element.attrib.get("xsi:nil")
    return val is not None and val.strip() in {"true", "1"}


def _escape_xml_text(text: str) -> str:
    """Escape XML character entities ``&``, ``<``, and ``>`` in mixed-content text.

    :param str text: Raw XML text content.
    :return str: XML-escaped text string.
    """
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _escape_xml_attr(value: str) -> str:
    """Escape XML character entities and double quotes in mixed-content attribute values.

    :param str value: Raw XML attribute value.
    :return str: XML-escaped attribute string.
    """
    return _escape_xml_text(value).replace('"', "&quot;")


def _serialize_mixed_node(node: Element) -> str:
    """Serialize an inline child element inside a ``mixed='true'`` element without namespace declarations.

    :param Element node: Inline XML child element.
    :return str: Serialized XML string without namespace declarations.
    """
    local = local_name(node.tag)
    attrs = "".join(
        f' {local_name(k)}="{_escape_xml_attr(v)}"' for k, v in node.attrib.items() if not _is_ignored_attr(k)
    )
    inner = _serialize_inner_xml(node)
    if not inner and len(node) == 0 and node.text is None:
        return f"<{local}{attrs}/>"
    return f"<{local}{attrs}>{inner}</{local}>"


def _serialize_inner_xml(element: Element) -> str:
    """Serialize the raw inner XML (text and inline child elements) of a ``mixed='true'`` element.

    :param Element element: XML element with mixed content.
    :return str: Serialized inner XML fragment.
    """
    parts: list[str] = []
    if element.text:
        parts.append(_escape_xml_text(element.text))
    for child in element:
        if isinstance(child.tag, str):
            parts.append(_serialize_mixed_node(child))
        if child.tail:
            parts.append(_escape_xml_text(child.tail))
    return "".join(parts)


def _coerce_resolved_scalar(
    stripped: str,
    scalar_kind: XsdScalarKind,
    xsd_name: str,
) -> bool | int | float | dt.date | bytes | str:
    """Coerce a stripped lexical string using its resolved ``scalar_kind`` and ``xsd_name``.

    :param str stripped: Whitespace-stripped lexical XML string.
    :param XsdScalarKind scalar_kind: Resolved XSD scalar kind.
    :param str xsd_name: Resolved XSD built-in type name.
    :return bool | int | float | dt.date | bytes | str: Coerced Python scalar value.
    """
    if scalar_kind == "boolean":
        return stripped in {"true", "1"}
    if scalar_kind in INTEGER_SCALAR_KINDS:
        return int(stripped)
    if scalar_kind == "float64":
        return float(stripped)
    if scalar_kind == "date":
        return dt.date.fromisoformat(stripped[:10])
    if scalar_kind == "binary":
        return bytes.fromhex(stripped) if xsd_name == "xs:hexBinary" else base64.b64decode(stripped)
    return stripped


def _coerce_scalar_text(raw_text: str, simple_type: XsdType | None) -> object:
    """Coerce a non-empty lexical XML string according to its XSD ``simple_type``.

    :param str raw_text: Raw lexical XML string.
    :param XsdType | None simple_type: XSD simple type or ``None``.
    :return object: Coerced scalar or list of scalars.
    """
    if simple_type is None:
        return raw_text

    builtin_name = builtin_xsd_name(simple_type)
    if builtin_name in BUILTIN_LIST_ITEM_TYPES:
        return raw_text.split()

    if simple_type.is_list():
        item_type = unwrap_item_type(simple_type)
        return [_coerce_scalar_text(token, item_type) for token in raw_text.split()]

    scalar_kind, xsd_name = resolve_xsd_scalar_kind(simple_type)
    return _coerce_resolved_scalar(raw_text.strip(), scalar_kind, xsd_name)


def _extract_struct_attributes(
    ctx: TraversalContext,
    element: Element,
    complex_type: XsdComplexType,
) -> tuple[dict[str, Any], set[str]]:
    """Extract and coerce declared XML attributes from ``element`` into ``_<name>`` dictionary entries.

    :param TraversalContext ctx: Active XSD traversal context.
    :param Element element: XML element to inspect.
    :param XsdComplexType complex_type: XSD complex type declaring the element's attributes.
    :return tuple[dict[str, Any], set[str]]: Tuple of ``(coerced_attr_dict, declared_attr_field_names)``.
    """
    attrs = collect_attributes(complex_type, error_type=ctx.error_type, error_by_code=ctx.error_by_code)
    declared_attrs = {attr.local_name: attr for attr in attrs if attr.local_name}
    raw_attrs = {local_name(k): v for k, v in element.attrib.items() if not _is_ignored_attr(k)}
    coerced = {
        f"_{attr_name}": _coerce_scalar_text(raw_attrs[attr_name], attr_decl.type)
        for attr_name, attr_decl in declared_attrs.items()
        if attr_name in raw_attrs
    }
    return coerced, {f"_{attr_name}" for attr_name in declared_attrs}


def _group_child_elements_by_name(element: Element) -> dict[str, list[Element]]:
    """Group direct XML child elements by their local tag name in document order.

    :param Element element: Parent XML element.
    :return dict[str, list[Element]]: Mapping from local tag name to ordered list of child elements.
    """
    children_by_name: dict[str, list[Element]] = {}
    for child_el in element:
        if isinstance(child_el.tag, str):
            children_by_name.setdefault(local_name(child_el.tag), []).append(child_el)
    return children_by_name


def _convert_complex_struct(
    ctx: TraversalContext,
    element: Element,
    complex_type: XsdComplexType,
) -> dict[str, Any] | None:
    """Convert an XML ``element`` with a struct-mapped ``complex_type`` into a sparse dictionary.

    :param TraversalContext ctx: Active XSD traversal context.
    :param Element element: XML element to convert.
    :param XsdComplexType complex_type: XSD complex type of ``element``.
    :return dict[str, Any] | None: Sparse dictionary of coerced fields, or ``None`` if empty.
    """
    result, attr_field_names = _extract_struct_attributes(ctx, element, complex_type)

    if _is_xsi_nil(element):
        return result or None

    if complex_type.has_simple_content():
        text_val = (element.text or "").strip()
        if text_val:
            content_type = complex_type.content if isinstance(complex_type.content, XsdType) else None
            result[TEXT_FIELD_NAME] = _coerce_scalar_text(text_val, content_type)
        return result or None

    if complex_type.mixed:
        inner_xml = _serialize_inner_xml(element).strip()
        if inner_xml:
            result[TEXT_FIELD_NAME] = inner_xml
        return result or None

    model_group = complex_type.model_group
    if model_group is None:
        return result or None

    children_by_name = _group_child_elements_by_name(element)

    for child_decl in collect_unique_children(
        ctx.schema,
        complex_type,
        attr_field_names=attr_field_names,
        error_type=ctx.error_type,
        error_by_code=ctx.error_by_code,
    ):
        child_name = child_decl.local_name or ""
        matching_elements = children_by_name.get(child_name)
        if not matching_elements:
            continue

        is_list, nullable = resolve_child_cardinality(model_group, child_decl)

        if is_list:
            result[child_name] = [
                _convert_child_occurrence(ctx, el, child_decl, nullable=True) for el in matching_elements
            ]
        else:
            val = _convert_child_occurrence(ctx, matching_elements[0], child_decl, nullable=nullable)
            if val is not None:
                result[child_name] = val

    return result or None


def _convert_text_or_empty_leaf(
    element: Element,
    *,
    is_mixed: bool,
    simple_type: XsdType | None,
    nullable: bool,
) -> object:
    """Convert an XML element that maps to a scalar or mixed-text leaf field.

    :param Element element: XML element to convert.
    :param bool is_mixed: Whether the element type is mixed content without attributes.
    :param XsdType | None simple_type: XSD simple type for non-mixed leaf elements.
    :param bool nullable: Whether the field is nullable in the parent schema.
    :return object: Coerced scalar value, empty string, or ``None``.
    """
    if _is_xsi_nil(element):
        return None
    raw_val = _serialize_inner_xml(element).strip() if is_mixed else (element.text or "").strip()
    if not raw_val:
        return "" if not nullable else None
    return raw_val if is_mixed else _coerce_scalar_text(raw_val, simple_type)


def _convert_child_occurrence(
    ctx: TraversalContext,
    element: Element,
    xsd_element: XsdElement,
    *,
    nullable: bool,
) -> object:
    """Convert a single XML element occurrence according to ``xsd_element``.

    :param TraversalContext ctx: Active XSD traversal context.
    :param Element element: XML element occurrence to convert.
    :param XsdElement xsd_element: XSD element declaration.
    :param bool nullable: Whether the occurrence is nullable.
    :return object: Coerced scalar, nested dictionary, JSON string (at recursion cutoff), or ``None``.
    """
    elem_type = xsd_element.type
    leaf_info = classify_leaf_element_type(
        elem_type,
        error_type=ctx.error_type,
        error_by_code=ctx.error_by_code,
    )
    if leaf_info is not None:
        kind, simple_type = leaf_info
        if kind == "empty_marker":
            return None if _is_xsi_nil(element) else ""
        return _convert_text_or_empty_leaf(
            element,
            is_mixed=(kind == "mixed"),
            simple_type=simple_type,
            nullable=nullable,
        )

    elem_type = require_complex_type(
        elem_type,
        xsd_element.local_name or "",
        error_type=ctx.error_type,
        error_by_code=ctx.error_by_code,
    )
    type_id = id(elem_type)
    if type_id in ctx.type_counts:
        check_no_forbidden_types_under_recursion(elem_type, ctx)
    next_count = ctx.type_counts.get(type_id, 0) + 1
    if ctx.max_recursion_depth is not None and next_count > ctx.max_recursion_depth:
        nested = _convert_complex_struct(ctx.unbounded(), element, elem_type)
        return json.dumps(nested) if nested is not None else None

    return _convert_complex_struct(ctx.with_type(type_id), element, elem_type)


def _convert_leaf_element_to_dict(
    element: Element,
    *,
    ctx: TraversalContext,
    target_elem: XsdElement,
) -> dict[str, Any]:
    """Convert a scalar or mixed-text XML element into a single-key ``__text`` dictionary.

    :param Element element: XML element to convert.
    :param TraversalContext ctx: Traversal context.
    :param XsdElement target_elem: Resolved XSD element declaration.
    :return dict[str, Any]: Dictionary with ``__text`` key if non-null, otherwise empty dictionary.
    """
    val = _convert_child_occurrence(ctx, element, target_elem, nullable=True)
    return {TEXT_FIELD_NAME: val} if val is not None else {}


def _convert_struct_element_to_dict(
    element: Element,
    *,
    ctx: TraversalContext,
    elem_type: XsdComplexType,
) -> dict[str, Any]:
    """Convert a complex struct XML element into a sparse dictionary.

    :param Element element: XML element to convert.
    :param TraversalContext ctx: Traversal context.
    :param XsdComplexType elem_type: Validated XSD complex type.
    :return dict[str, Any]: Sparse dictionary of coerced field values.
    """
    return _convert_complex_struct(ctx, element, elem_type) or {}


def _make_resolved_element_converter(
    schema: xmlschema.XMLSchema,
    target_elem: XsdElement,
    tag_name: str,
    *,
    max_recursion_depth: int,
) -> Callable[[Element], dict[str, Any]]:
    """Build a converter function for a pre-resolved ``target_elem`` (struct or ``__text`` leaf).

    :param xmlschema.XMLSchema schema: Loaded XMLSchema instance.
    :param XsdElement target_elem: Resolved XSD element declaration.
    :param str tag_name: Element local tag name.
    :param int max_recursion_depth: Maximum structural recursion depth.
    :return Callable[[Element], dict[str, Any]]: Function converting an lxml Element into a dictionary.
    """
    validate_positive_int_param(max_recursion_depth)
    leaf_info = classify_leaf_element_type(
        target_elem.type,
        error_type=XsdToPyArrowError,
        error_by_code=ERROR_BY_CODE,
    )
    if leaf_info is not None:
        leaf_ctx = TraversalContext(
            schema=schema,
            type_counts={},
            max_recursion_depth=max_recursion_depth,
            error_type=XsdToPyArrowError,
            error_by_code=ERROR_BY_CODE,
        )
        return functools.partial(_convert_leaf_element_to_dict, ctx=leaf_ctx, target_elem=target_elem)

    elem_type = require_complex_type(
        target_elem.type,
        tag_name,
        error_type=XsdToPyArrowError,
        error_by_code=ERROR_BY_CODE,
    )
    ctx = TraversalContext(
        schema=schema,
        type_counts={id(elem_type): 1},
        max_recursion_depth=max_recursion_depth,
        error_type=XsdToPyArrowError,
        error_by_code=ERROR_BY_CODE,
    )
    validate_complex_subtree(elem_type, ctx)
    return functools.partial(_convert_struct_element_to_dict, ctx=ctx, elem_type=elem_type)


def make_xml_element_converter(
    schema: xmlschema.XMLSchema,
    xml_tag: str,
    *,
    max_recursion_depth: int = DEFAULT_MAX_RECURSION_DEPTH,
) -> Callable[[Element], dict[str, Any]]:
    """Build a reusable element converter for ``xml_tag`` that resolves the XSD target once.

    :param xmlschema.XMLSchema schema: Loaded XMLSchema instance.
    :param str xml_tag: Target XML element name (local name or Clark-notation ``{ns}local``).
    :param int max_recursion_depth: Maximum structural recursion depth before JSON serialization.
    :return Callable[[Element], dict[str, Any]]: Function converting an lxml Element into a sparse dictionary.
    """
    _, elem_type, ctx = prepare_target_traversal(
        schema,
        xml_tag,
        max_recursion_depth=max_recursion_depth,
        error_type=XsdToPyArrowError,
        error_by_code=ERROR_BY_CODE,
    )
    validate_target_struct_element(elem_type, xml_tag, ctx)
    return functools.partial(_convert_struct_element_to_dict, ctx=ctx, elem_type=elem_type)


def make_xml_level_converters(
    schema: xmlschema.XMLSchema,
    level: int,
    *,
    root_tag: str | None = None,
    max_recursion_depth: int = DEFAULT_MAX_RECURSION_DEPTH,
) -> dict[str, Callable[[Element], dict[str, Any]]]:
    """Build reusable element converters for all XML element types at depth ``level`` in an XSD schema.

    :param xmlschema.XMLSchema schema: Loaded XMLSchema instance.
    :param int level: Non-negative depth relative to the root element(s).
    :param str | None root_tag: Optional explicit root element name to anchor the traversal.
    :param int max_recursion_depth: Maximum structural recursion depth before JSON serialization.
    :return dict[str, Callable[[Element], dict[str, Any]]]: Mapping of element local tag name to its element-to-dict converter function.
    """
    validate_positive_int_param(max_recursion_depth)
    elements_at_level = resolve_elements_at_level(
        schema,
        level,
        root_tag=root_tag,
        error_type=XsdToPyArrowError,
        error_by_code=ERROR_BY_CODE,
    )
    return {
        tag_name: _make_resolved_element_converter(
            schema,
            target_elem,
            tag_name,
            max_recursion_depth=max_recursion_depth,
        )
        for tag_name, target_elem in elements_at_level.items()
    }
