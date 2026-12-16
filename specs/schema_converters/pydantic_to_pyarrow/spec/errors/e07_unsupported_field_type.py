"""E7 fixture: Field using an unsupported Python runtime type (Callable)."""

from collections.abc import Callable
from typing import Final

from pydantic import BaseModel


class CallbackRecord(BaseModel):
    id: str
    handler: Callable[[int], str]


MODEL: Final = CallbackRecord
