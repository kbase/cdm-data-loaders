"""Options for customizing generated Python schema modules."""

from collections.abc import Mapping
from pathlib import Path
from typing import Protocol, runtime_checkable

import pyarrow as pa
from pydantic import BaseModel, ConfigDict, InstanceOf

from cdm_data_loaders.converters.core.ir import SchemaDocument


@runtime_checkable
class PyArrowSchemaEmitter(Protocol):
    """Emitter interface required by Python schema file generation."""

    def emit(self, document: SchemaDocument) -> pa.Schema:
        """Emit a PyArrow schema from ``document``.

        :param SchemaDocument document: Converter IR document.
        :return pa.Schema: Emitted PyArrow schema.
        """
        ...


class PythonModuleOptions(BaseModel):
    """Additional imports, module statements, and table-key rendering options."""

    model_config = ConfigDict(frozen=True)

    module_imports: tuple[str, ...] = ()
    module_constants: str = ""
    table_constants: bool = False


class PythonSchemaFileRequest(BaseModel):
    """Input and rendering options for writing a Python schema module."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    emitter: InstanceOf[PyArrowSchemaEmitter]
    document: SchemaDocument | Mapping[str, SchemaDocument]
    output: Path
    docstring: str | None = None
    generation_command: str | None = None
    options: PythonModuleOptions = PythonModuleOptions()
