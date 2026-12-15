"""Unit tests for ``cdm_data_loaders.utils.pydantic_utils``."""

from types import SimpleNamespace
from typing import TYPE_CHECKING, Annotated

import pytest
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError, computed_field
from pydantic.dataclasses import dataclass as pydantic_dataclass

from cdm_data_loaders.utils.pydantic_utils import (
    STDLIB_IP_CLASSES,
    CharStr,
    MappingInstance,
    NonBlankStr,
    NonEmptyStr,
    StrippedNonEmptyStr,
    instance_pydantic_schema,
    iter_active_computed_fields,
    iter_active_model_fields,
)

if TYPE_CHECKING:
    from collections.abc import Mapping


def test_string_constraint_aliases_validate_expected_inputs() -> None:
    """NonEmptyStr, StrippedNonEmptyStr, CharStr, and NonBlankStr enforce length and whitespace rules."""
    assert TypeAdapter(NonEmptyStr).validate_python("a") == "a"
    assert TypeAdapter(NonEmptyStr).validate_python(" x ") == " x "
    assert TypeAdapter(StrippedNonEmptyStr).validate_python("  abc  ") == "abc"
    assert TypeAdapter(CharStr).validate_python(",") == ","
    assert TypeAdapter(NonBlankStr).validate_python(" x ") == " x "

    with pytest.raises(ValidationError):
        TypeAdapter(NonEmptyStr).validate_python("")
    with pytest.raises(ValidationError):
        TypeAdapter(StrippedNonEmptyStr).validate_python("")
    with pytest.raises(ValidationError):
        TypeAdapter(StrippedNonEmptyStr).validate_python("   ")
    with pytest.raises(ValidationError):
        TypeAdapter(CharStr).validate_python("ab")
    with pytest.raises(ValidationError):
        TypeAdapter(NonBlankStr).validate_python("   ")


def test_instance_pydantic_schema_and_mapping_instance_accept_instances_and_preserve_refs() -> None:
    """instance_pydantic_schema and MappingInstance validate by isinstance without copying."""

    @pydantic_dataclass(frozen=True, config=ConfigDict(arbitrary_types_allowed=True))
    class _Holder:
        cache: Annotated[dict[str, int], instance_pydantic_schema(dict)]
        mapping: MappingInstance[str, object]

    raw_dict: dict[str, int] = {"a": 1}
    raw_map: Mapping[str, object] = {"k": "v"}
    holder = _Holder(cache=raw_dict, mapping=raw_map)
    assert holder.cache is raw_dict
    assert holder.mapping is raw_map

    with pytest.raises(ValidationError):
        _Holder(cache=["bad"], mapping=raw_map)  # type: ignore[arg-type]


def test_stdlib_ip_classes_contains_six_address_types() -> None:
    """STDLIB_IP_CLASSES exposes all six ipaddress v4/v6 address, interface, and network types."""
    names = {cls.__name__ for cls in STDLIB_IP_CLASSES}
    assert names == {
        "IPv4Address",
        "IPv6Address",
        "IPv4Interface",
        "IPv6Interface",
        "IPv4Network",
        "IPv6Network",
    }


def test_iter_active_fields_and_computed_fields_filter_excluded_and_resolve_aliases() -> None:
    """iter_active_model_fields and iter_active_computed_fields skip excluded entries and resolve aliases."""

    class _Sample(BaseModel):
        visible: int = Field(default=1, alias="vis_alias", serialization_alias="vis_ser")
        aliased: int = Field(default=2, alias="alias_only")
        hidden: int = Field(default=3, exclude=True)

        @computed_field(alias="comp_alias")
        @property
        def total(self) -> int:
            return self.visible + self.aliased

        @computed_field
        @property
        def hidden_comp(self) -> int:
            return 99

    _Sample.model_computed_fields["hidden_comp"] = SimpleNamespace(  # type: ignore[assignment]
        repr=False,
        exclude=True,
        alias=None,
    )

    model_rows = [(fname, oname) for fname, oname, _ in iter_active_model_fields(_Sample, by_alias=True)]
    assert model_rows == [("visible", "vis_ser"), ("aliased", "alias_only")]
    assert [(fname, oname) for fname, oname, _ in iter_active_model_fields(_Sample, by_alias=False)] == [
        ("visible", "visible"),
        ("aliased", "aliased"),
    ]

    comp_rows = [(cname, oname) for cname, oname, _ in iter_active_computed_fields(_Sample, by_alias=True)]
    assert comp_rows == [("total", "comp_alias")]
    assert [(cname, oname) for cname, oname, _ in iter_active_computed_fields(_Sample, by_alias=False)] == [
        ("total", "total")
    ]
