"""E1 fixture: input is not a Pydantic BaseModel subclass."""

from dataclasses import dataclass
from typing import Final


@dataclass
class NotAPydanticModel:
    id: str


MODEL: Final = NotAPydanticModel
