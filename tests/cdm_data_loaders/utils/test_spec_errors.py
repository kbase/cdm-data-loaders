"""Unit tests for ``cdm_data_loaders.utils.spec_errors``."""

from dataclasses import field
from typing import ClassVar

import pytest
from frozendict import frozendict
from pydantic import BaseModel, ValidationError, field_validator
from pydantic.dataclasses import dataclass as pydantic_dataclass

from cdm_data_loaders.utils.spec_errors import (
    SpecError,
    build_error_by_code,
    find_validation_cause,
    raise_spec_error,
    unwrap_validation_causes,
)


class _SampleSpecError(SpecError):
    """Concrete ``SpecError`` subclass for unit tests."""

    code: ClassVar[str] = "E1"
    title: ClassVar[str] = "Sample spec error"


class _MappedError(SpecError, ValueError):
    """Mapped specification error inheriting from ``ValueError``."""

    code: ClassVar[str] = "E2"
    title: ClassVar[str] = "Mapped value error"


class _FallbackError(SpecError, ValueError):
    """Fallback specification error class."""


class _TargetDomainError(ValueError):
    """Target inner error used for ``find_validation_cause`` tests."""


def _make_validation_error(raised: BaseException | None) -> ValidationError:
    """Build a Pydantic ``ValidationError`` wrapping ``raised`` inside a validator."""

    class _Probe(BaseModel):
        value: int

        @field_validator("value")
        @classmethod
        def _fail(cls, value: int) -> int:
            if raised is not None:
                raise raised
            return value

    with pytest.raises(ValidationError) as exc_info:
        _Probe(value="not-an-int" if raised is None else 1)  # type: ignore[arg-type]
    return exc_info.value


def test_spec_error_exposes_code_and_title() -> None:
    """SpecError subclasses expose their code, title, and message while base attributes default to empty strings."""
    err = _SampleSpecError("invalid input")
    assert err.code == "E1"
    assert err.title == "Sample spec error"
    assert str(err) == "invalid input"
    assert SpecError.code == ""
    assert SpecError.title == ""


def test_build_error_by_code_returns_frozendict() -> None:
    """build_error_by_code builds an immutable code-to-class mapping."""
    assert build_error_by_code(()) == frozendict()
    assert build_error_by_code((_SampleSpecError, _MappedError)) == frozendict(
        {"E1": _SampleSpecError, "E2": _MappedError}
    )


def test_raise_spec_error_dispatches_and_chains_cause() -> None:
    """raise_spec_error selects mapped classes, falls back to error_type, and preserves __cause__."""
    cause = KeyError("missing")
    with pytest.raises(_MappedError, match="bad mapping") as mapped_info:
        raise_spec_error(
            "E2",
            "bad mapping",
            error_type=_FallbackError,
            error_by_code={"E2": _MappedError},
            cause=cause,
        )
    assert mapped_info.value.__cause__ is cause

    with pytest.raises(_FallbackError, match="unmapped"):
        raise_spec_error("E9", "unmapped", error_type=_FallbackError, error_by_code={"E2": _MappedError})


def test_find_validation_cause_inspects_validation_errors_before_value_error_match() -> None:
    """find_validation_cause checks nested ValidationError causes before matching ValueError directly."""
    inner_target = _TargetDomainError("root cause")
    wrapped_target = _make_validation_error(inner_target)
    wrapped_plain_value_error = _make_validation_error(ValueError("other value error"))
    plain_validation_error = _make_validation_error(None)

    assert find_validation_cause(inner_target, _TargetDomainError) is inner_target
    assert find_validation_cause(wrapped_target, _TargetDomainError) is inner_target
    # ValidationError is itself a ValueError, so looking for ValueError must inspect inner ctx errors first
    assert find_validation_cause(wrapped_target, ValueError) is inner_target
    assert find_validation_cause(plain_validation_error, ValueError) is None
    assert find_validation_cause(wrapped_plain_value_error, _TargetDomainError) is None

    outer = RuntimeError("outer")
    outer.__cause__ = inner_target
    assert find_validation_cause(outer, _TargetDomainError) is inner_target


def test_unwrap_validation_causes_unwraps_only_domain_errors() -> None:
    """unwrap_validation_causes re-raises sole domain errors and preserves ValidationError otherwise."""

    @unwrap_validation_causes(_TargetDomainError)
    @pydantic_dataclass(frozen=True)
    class _Model:
        flag: bool = field(default=True)

        def __post_init__(self) -> None:
            if not self.flag:
                msg = "domain failure"
                raise _TargetDomainError(msg)

    assert _Model(flag=True).flag is True
    with pytest.raises(_TargetDomainError, match="domain failure"):
        _Model(flag=False)
    with pytest.raises(ValidationError):
        _Model(flag="bad")  # type: ignore[arg-type]
