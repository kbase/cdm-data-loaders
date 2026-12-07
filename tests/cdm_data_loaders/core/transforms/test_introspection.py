"""Tests for `cdm_data_loaders.core.transforms.introspection`."""

import functools
import operator
from typing import Annotated, Any, Union

import pyarrow as pa
import pytest

from cdm_data_loaders.core.registry import TableTransformFn, TransformContext
from cdm_data_loaders.core.transforms.introspection import (
    _annotation_capabilities,
    _annotation_is_transform_context,
    _safe_type_hints,
    _unwrap_partial_target,
    accepts_pyarrow_table,
    accepts_record_dict,
    inspect_transform_signature,
)
from cdm_data_loaders.core.transforms.routing import compose_transforms, emit_raw_table
from tests.helpers.transforms import identity_items_transform


def _unannotated_transform(record: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    """Route a record whose runtime annotations have been cleared to items.

    :param record: input record dictionary
    :type record: dict[str, Any]
    :return: routed mapping targeting ``items``
    :rtype: dict[str, list[dict[str, Any]]]
    """
    return {"items": [record]}


_unannotated_transform.__annotations__.clear()


def _arrow_only_transform(table: pa.Table, ctx: TransformContext) -> dict[str, pa.Table]:
    """Attach a ``source`` basename column to an Arrow table batch.

    :param table: input PyArrow table batch
    :type table: pa.Table
    :param ctx: transform context carrying ``file_name``
    :type ctx: TransformContext
    :return: routed mapping targeting ``items``
    :rtype: dict[str, pa.Table]
    """
    src_col = pa.repeat(pa.scalar(ctx.file_name or "", type=pa.string()), table.num_rows)
    return {"items": table.append_column("source", src_col)}


def _annotated_arrow_transform(table: Annotated[pa.Table, "batch"]) -> dict[str, pa.Table]:
    """Route an ``Annotated`` ``pyarrow.Table`` batch to ``items``.

    :param table: input annotated PyArrow table batch
    :type table: Annotated[pa.Table, "batch"]
    :return: routed mapping targeting ``items``
    :rtype: dict[str, pa.Table]
    """
    return {"items": table}


type PolymorphicBatch = pa.Table | dict[str, Any]


def _polymorphic_alias_transform(
    data: PolymorphicBatch, ctx: TransformContext
) -> dict[str, pa.Table | list[dict[str, Any]]]:
    """Route either an Arrow table or a record dict using a ``TypeAliasType`` union.

    :param data: input PyArrow table batch or record dictionary
    :type data: PolymorphicBatch
    :param ctx: transform context for the input table
    :type ctx: TransformContext
    :return: routed raw table mapping
    :rtype: dict[str, pa.Table | list[dict[str, Any]]]
    """
    return emit_raw_table(data, ctx)


@pytest.mark.parametrize(
    ("fn", "expected_arrow", "expected_dict"),
    [
        pytest.param(None, False, True, id="none_transform"),
        pytest.param(_unannotated_transform, False, True, id="unannotated_fn"),
        pytest.param(identity_items_transform, False, True, id="dict_only_fn"),
        pytest.param(_arrow_only_transform, True, False, id="arrow_table_only_fn"),
        pytest.param(_annotated_arrow_transform, True, False, id="annotated_arrow_table_fn"),
        pytest.param(emit_raw_table, True, True, id="polymorphic_emit_raw_table"),
        pytest.param(_polymorphic_alias_transform, True, True, id="type_alias_polymorphic_fn"),
        pytest.param(
            functools.partial(emit_raw_table, prefix="orig_"),
            True,
            True,
            id="partial_polymorphic_fn",
        ),
        pytest.param(
            compose_transforms((emit_raw_table, _arrow_only_transform)),
            True,
            True,
            id="composed_all_arrow_capable",
        ),
        pytest.param(
            compose_transforms((emit_raw_table, identity_items_transform)),
            False,
            True,
            id="composed_mixed_arrow_and_dict",
        ),
    ],
)
def test_accepts_pyarrow_table_and_record_dict(
    fn: TableTransformFn | None,
    expected_arrow: bool,
    expected_dict: bool,
) -> None:
    """accepts_pyarrow_table and accepts_record_dict inspect annotations, partials, aliases, and compositions."""
    assert accepts_pyarrow_table(fn) is expected_arrow
    assert accepts_record_dict(fn) is expected_dict


type _CtxAlias = TransformContext


def test_unwrap_partial_target_unwraps_nested_partials() -> None:
    """_unwrap_partial_target unwraps arbitrarily nested functools.partial wrappers."""

    def base_fn(table: pa.Table, *, _flag: bool = False) -> dict[str, Any]:
        del table, _flag
        return {}

    nested = functools.partial(functools.partial(base_fn, _flag=True))
    assert _unwrap_partial_target(nested) is base_fn


@pytest.mark.parametrize(
    "case",
    [
        pytest.param("nested_partial", id="nested-partial"),
        pytest.param("callable_object", id="callable-object"),
        pytest.param("callable_object_with_attrs", id="callable-object-with-attrs"),
        pytest.param("unresolvable_annotation", id="unresolvable-annotation"),
    ],
)
def test_safe_type_hints_handles_callables_and_errors(case: str) -> None:
    """_safe_type_hints resolves hints on partials and callable objects and returns empty dict on errors."""
    if case == "nested_partial":

        def base_fn(table: pa.Table, *, _flag: bool = False) -> dict[str, Any]:
            del table, _flag
            return {}

        target: object = functools.partial(functools.partial(base_fn, _flag=True))
        assert _safe_type_hints(target)["table"] is pa.Table  # type: ignore[arg-type]
    elif case == "callable_object":

        class _CallableObj:
            def __call__(self, table: pa.Table, ctx: TransformContext | None = None) -> dict[str, Any]:
                del table, ctx
                return {}

        assert _safe_type_hints(_CallableObj())["table"] is pa.Table
    elif case == "callable_object_with_attrs":

        class _CallableWithAttrs:
            label: str = "x"

            def __call__(self, table: pa.Table, ctx: TransformContext | None = None) -> dict[str, Any]:
                del table, ctx
                return {}

        assert _safe_type_hints(_CallableWithAttrs())["table"] is pa.Table
    else:

        def bad_hint_fn(_x: object) -> dict[str, Any]:
            return {}

        bad_hint_fn.__annotations__["_x"] = "MissingLocalType"
        assert _safe_type_hints(bad_hint_fn) == {}


@pytest.mark.parametrize(
    ("ann", "expected_caps"),
    [
        pytest.param(pa.Table, (True, False), id="pa_table"),
        pytest.param("pa.Table", (True, False), id="str_table"),
        pytest.param("pa.Table | dict[str, Any]", (True, True), id="str_table_or_dict"),
        pytest.param("pa.Table | Mapping[str, Any]", (True, True), id="str_table_or_mapping"),
        pytest.param("dict[str, Any]", (False, True), id="str_dict"),
        pytest.param(pa.Table | None, (True, False), id="optional_pa_table"),
        pytest.param(Annotated[pa.Table, "meta"], (True, False), id="annotated_pa_table"),
        pytest.param(int, (False, True), id="fallback_int"),
    ],
)
def test_annotation_capabilities_classifies_types(ann: object, expected_caps: tuple[bool, bool]) -> None:
    """_annotation_capabilities classifies table, dict, union, annotated, and string annotations."""
    assert _annotation_capabilities(ann) == expected_caps


@pytest.mark.parametrize(
    ("ann", "expected"),
    [
        pytest.param(TransformContext, True, id="direct"),
        pytest.param(_CtxAlias, True, id="type_alias"),
        pytest.param(Annotated[TransformContext, "meta"], True, id="annotated"),
        pytest.param(Annotated[int, "meta"], False, id="annotated_non_ctx"),
        pytest.param(Annotated[int, TransformContext], False, id="annotated_ctx_in_metadata_only"),
        pytest.param(TransformContext | None, True, id="union"),
        pytest.param(int | None, False, id="union_non_ctx"),
        pytest.param(operator.getitem(Union, (TransformContext, None)), True, id="typing_union_ctx"),
        pytest.param(operator.getitem(Union, (int, str)), False, id="typing_union_non_ctx"),
        pytest.param("TransformContext | None", True, id="str_ctx"),
        pytest.param("dict[str, Any]", False, id="str_non_ctx"),
        pytest.param(int, False, id="non_ctx"),
    ],
)
def test_annotation_is_transform_context_detects_variants(ann: object, expected: bool) -> None:
    """_annotation_is_transform_context detects TransformContext across aliases, unions, Annotated, and strings."""
    assert _annotation_is_transform_context(ann) is expected


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        pytest.param("kwonly_only", (False, True, False), id="kwonly-only"),
        pytest.param("posonly_arrow", (True, False, True), id="posonly-arrow-and-annotated-ctx"),
        pytest.param("optional_non_ctx", (False, True, False), id="optional-non-ctx"),
        pytest.param("required_second_param", (False, True, True), id="required-second-param"),
        pytest.param("str_annotated", (True, False, True), id="string-annotations"),
        pytest.param("flagged_attr", (True, True, True), id="accepts-pyarrow-attr"),
    ],
)
def test_inspect_transform_signature_handles_parameter_variants(
    case: str,
    expected: tuple[bool, bool, bool],
) -> None:
    """inspect_transform_signature classifies kwonly, posonly, optional, string, and flagged callables."""
    if case == "kwonly_only":

        def fn(*, _flag: bool = False) -> dict[str, Any]:
            return {}

    elif case == "posonly_arrow":

        def fn(_table: pa.Table, _info: Annotated[TransformContext, "m"] | None = None, /) -> dict[str, Any]:  # type: ignore[misc]
            return {}

    elif case == "optional_non_ctx":

        def fn(_row: dict[str, Any], _limit: int = 10) -> dict[str, Any]:  # type: ignore[misc]
            return {}

    elif case == "required_second_param":

        def fn(_row: dict[str, Any], _extra: int) -> dict[str, Any]:  # type: ignore[misc]
            return {}

    elif case == "str_annotated":

        def fn(_data: "pa.Table", _info: "TransformContext | None" = None) -> dict[str, Any]:  # type: ignore[misc]
            return {}

    else:

        def fn(_x: object) -> dict[str, Any]:  # type: ignore[misc]
            return {}

        fn.accepts_pyarrow = True  # type: ignore[attr-defined]

    assert inspect_transform_signature(fn) == expected
