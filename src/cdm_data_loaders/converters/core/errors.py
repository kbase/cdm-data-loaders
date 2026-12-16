"""Shared error types and aliases for the converter packages."""

from collections.abc import Mapping
from typing import Annotated

from pydantic import AfterValidator

from cdm_data_loaders.utils.mappings import freeze_dict
from cdm_data_loaders.utils.spec_errors import SpecError


class ConversionError(SpecError, ValueError):
    """Base class for all converter errors; direction-specific errors subclass this."""


type ErrorCodeMap = Annotated[Mapping[str, type[ConversionError]], AfterValidator(freeze_dict)]
