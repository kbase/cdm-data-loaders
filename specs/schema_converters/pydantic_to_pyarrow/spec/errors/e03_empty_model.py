"""E3 fixture: BaseModel with zero fields."""

from typing import Final

from pydantic import BaseModel


class EmptyRecord(BaseModel):
    pass


MODEL: Final = EmptyRecord
