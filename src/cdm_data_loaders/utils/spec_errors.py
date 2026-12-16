"""Shared specification exception metadata, code dispatch, and validation cause helpers."""

from collections.abc import Callable, Mapping
from functools import wraps
from typing import ClassVar, NoReturn

from frozendict import frozendict
from pydantic import ValidationError
from pydantic.dataclasses import rebuild_dataclass


class SpecError(Exception):
    """Base exception carrying specification ``code`` and ``title`` metadata."""

    code: ClassVar[str] = ""
    title: ClassVar[str] = ""


def build_error_by_code[E: SpecError](errors: tuple[type[E], ...]) -> frozendict[str, type[E]]:
    """Build an immutable mapping from specification ``code`` to exception class.

    :param tuple[type[E], ...] errors: Ordered tuple of numbered ``SpecError`` subclasses.
    :return frozendict[str, type[E]]: Read-only mapping from ``cls.code`` to ``cls``.
    """
    return frozendict({cls.code: cls for cls in errors})


def raise_spec_error(
    code: str,
    msg: str,
    *,
    error_type: type[Exception] = ValueError,
    error_by_code: Mapping[str, type[Exception]] = frozendict(),
    cause: BaseException | None = None,
) -> NoReturn:
    """Raise the configured exception class for ``code`` or fall back to ``error_type``.

    :param str code: Specification error code (e.g. ``E1``..``E12``).
    :param str msg: Diagnostic error message.
    :param type[Exception] error_type: Fallback exception class when ``code`` is not in ``error_by_code``.
    :param Mapping[str, type[Exception]] error_by_code: Mapping from specification error code to exception class.
    :param BaseException | None cause: Optional underlying exception to chain via ``raise ... from cause``.
    :raises Exception: Always raised using the class resolved from ``error_by_code`` or ``error_type``.
    """
    cls = error_by_code.get(code, error_type)
    if cause is not None:
        raise cls(msg) from cause
    raise cls(msg)


def find_validation_cause[E: BaseException](exc: BaseException, error_type: type[E]) -> E | None:
    """Find the first nested or chained ``error_type`` cause inside ``exc``.

    Checks ``ValidationError`` entry contexts before ``isinstance(current, error_type)``
    because Pydantic ``ValidationError`` inherits from ``ValueError``.

    :param BaseException exc: Exception or ``ValidationError`` to inspect.
    :param type[E] error_type: Target exception class to locate.
    :return E | None: First matching cause instance, or ``None`` if absent.
    """
    visited: set[int] = set()

    def _walk(current: BaseException | None) -> E | None:
        if current is None or id(current) in visited:
            return None
        visited.add(id(current))
        if isinstance(current, ValidationError):
            for err in current.errors():
                cause = err.get("ctx", {}).get("error")
                if isinstance(cause, BaseException):
                    found = _walk(cause)
                    if found is not None:
                        return found
        elif isinstance(current, error_type):
            return current
        for chained in (current.__cause__, current.__context__):
            found = _walk(chained)
            if found is not None:
                return found
        return None

    return _walk(exc)


def unwrap_validation_causes[ModelT](error_type: type[BaseException]) -> Callable[[type[ModelT]], type[ModelT]]:
    """Create a class decorator re-raising sole ``error_type`` causes from Pydantic ``ValidationError``.

    Pydantic dataclasses wrap ``ValueError`` subclasses raised inside validators
    into ``ValidationError``. Rebuilding the dataclass schema and wrapping ``__init__``
    preserves domain exception contracts while keeping ``ValidationError`` for
    standard type and constraint failures.

    :param type[BaseException] error_type: Domain exception base class to unwrap from ``ValidationError``.
    :return Callable[[type[ModelT]], type[ModelT]]: Class decorator patching ``__init__`` on the decorated Pydantic dataclass.
    """

    def _decorator(cls: type[ModelT]) -> type[ModelT]:
        rebuild_dataclass(cls)
        generated_init = cls.__init__

        @wraps(generated_init)
        def _init(self: ModelT, *args: object, **kwargs: object) -> None:
            try:
                generated_init(self, *args, **kwargs)
            except ValidationError as error:
                causes = [item.get("ctx", {}).get("error") for item in error.errors()]
                if causes and all(isinstance(cause, error_type) for cause in causes):
                    raise causes[0] from None
                raise

        cls.__init__ = _init  # pyright: ignore[reportAttributeAccessIssue]
        return cls

    return _decorator
