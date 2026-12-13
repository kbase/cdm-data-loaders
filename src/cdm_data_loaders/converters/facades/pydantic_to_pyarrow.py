"""Convert Pydantic v2 BaseModel schemas to PyArrow schemas."""

from typing import Final

import pyarrow as pa
from pydantic import BaseModel, Field

from cdm_data_loaders.converters.core.ir import SchemaDocument
from cdm_data_loaders.converters.emitters.pyarrow import PyArrowEmitter
from cdm_data_loaders.converters.exceptions.facades.pydantic_to_pyarrow import (
    ERROR_BY_CODE,
    PydanticToPyArrowError,
)
from cdm_data_loaders.converters.facades._base import PyArrowCodegenMixin
from cdm_data_loaders.converters.sources.pydantic.reader import PydanticReader
from cdm_data_loaders.utils.recursion import DEFAULT_MAX_RECURSION_DEPTH, StrictPositiveRecursionDepth

DEFAULT_EMITTER: Final[PyArrowEmitter] = PyArrowEmitter(max_nesting=100)


def resolve_scalar_type(annotation: object) -> tuple[pa.DataType, str]:
    """Map a scalar Python / Pydantic type annotation to its PyArrow DataType and ``pydantic_type`` label.

    :param object annotation: scalar type annotation (e.g. ``int``, ``AwareDatetime``, ``Annotated[Decimal, Field(...)]``)
    :return tuple[pa.DataType, str]: ``(pa.DataType, pydantic_type)``
    :raises PydanticToPyArrowError: if ``annotation`` is not a supported scalar type
    """
    node = PydanticReader(
        error_type=PydanticToPyArrowError,
        error_by_code=ERROR_BY_CODE,
    ).read_scalar_annotation(annotation)
    dtype = DEFAULT_EMITTER.emit_node(node)
    pyd_type = str(node.provenance.metadata["pydantic_type"]) if node.provenance else ""
    return dtype, pyd_type


def generate_pyarrow_schema(
    model: type[BaseModel],
    *,
    max_recursion_depth: int = DEFAULT_MAX_RECURSION_DEPTH,
    by_alias: bool = False,
) -> pa.Schema:
    """Generate a deterministic PyArrow Schema from a Pydantic v2 ``BaseModel`` subclass.

    :param type[BaseModel] model: concrete Pydantic ``BaseModel`` subclass
    :param int max_recursion_depth: maximum expansion depth for recursive ``BaseModel`` references
    :param bool by_alias: when ``True``, use ``serialization_alias`` or ``alias`` for field names
    :return pa.Schema: PyArrow schema with top-level fields corresponding to model fields
    :raises PydanticToPyArrowError: if ``model`` is invalid or uses an unsupported construct
    """
    doc = PydanticReader(
        max_recursion_depth=max_recursion_depth,
        by_alias=by_alias,
        error_type=PydanticToPyArrowError,
        error_by_code=ERROR_BY_CODE,
    ).read(model)
    return DEFAULT_EMITTER.emit(doc)


class PydanticToPyArrow(PyArrowCodegenMixin[type[BaseModel]]):
    """Facade converting Pydantic v2 ``BaseModel`` classes to PyArrow schemas and empty tables."""

    max_recursion_depth: StrictPositiveRecursionDepth = Field(default=DEFAULT_MAX_RECURSION_DEPTH)
    by_alias: bool = False

    def _emitter(self) -> PyArrowEmitter:
        """Return the configured ``PyArrowEmitter`` instance."""
        return DEFAULT_EMITTER

    def _read(self, model: type[BaseModel]) -> SchemaDocument:
        """Read ``model`` into a converter IR ``SchemaDocument``.

        :param type[BaseModel] model: Concrete Pydantic ``BaseModel`` subclass.
        :return SchemaDocument: Parsed ``SchemaDocument``.
        """
        return PydanticReader(
            max_recursion_depth=self.max_recursion_depth,
            by_alias=self.by_alias,
            error_type=PydanticToPyArrowError,
            error_by_code=ERROR_BY_CODE,
        ).read(model)

    def convert(self, model: type[BaseModel]) -> pa.Schema:
        """Convert a Pydantic ``BaseModel`` subclass to a ``pa.Schema``.

        :param type[BaseModel] model: concrete Pydantic ``BaseModel`` subclass
        :return pa.Schema: converted PyArrow schema
        """
        return DEFAULT_EMITTER.emit(self._read(model))
