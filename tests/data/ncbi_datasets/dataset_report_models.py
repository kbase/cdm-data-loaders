"""Entity registry for the NCBI assembly-report reference dataset."""

from typing import Final

from pydantic import BaseModel

from tests.data.ncbi_datasets.openapi_pydantic import V2reportsAssemblyDataReport

ENTITY_MODELS: Final[dict[str, type[BaseModel]]] = {"dataset": V2reportsAssemblyDataReport}
