"""Structured Python expressions used by PyArrow schema code generation."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class RawExpr:
    """A Python expression that contains no component references."""

    source: str


@dataclass(frozen=True, slots=True)
class ComponentExpr:
    """A reference to a reusable struct component."""

    key: tuple[int, bool]


@dataclass(frozen=True, slots=True)
class CallExpr:
    """A Python function call with positional and keyword arguments."""

    function: str
    args: tuple["TypeExpr", ...] = ()
    kwargs: tuple[tuple[str, "TypeExpr"], ...] = ()


@dataclass(frozen=True, slots=True)
class ListExpr:
    """A Python list literal."""

    items: tuple["TypeExpr", ...]


@dataclass(frozen=True, slots=True)
class DictExpr:
    """A Python dictionary literal with string keys."""

    items: tuple[tuple[str, "TypeExpr"], ...]


type TypeExpr = RawExpr | ComponentExpr | CallExpr | ListExpr | DictExpr
