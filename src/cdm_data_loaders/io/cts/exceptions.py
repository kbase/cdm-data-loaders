"""Exceptions for KBase CDM Task Service (CTS) REST client operations."""

from types import MappingProxyType
from typing import Final


class CtsApiError(RuntimeError):
    """Base exception raised when a CTS HTTP request fails or returns an error payload."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        appcode: int | None = None,
        detail: object = None,
    ) -> None:
        """Initialize a CTS API error with HTTP status, appcode, and optional detail.

        :param str message: human-readable error description
        :param int | None status_code: HTTP status code returned by CTS, if available
        :param int | None appcode: CTS application error code, if available
        :param object detail: optional structured error detail (for example, ``request_validation_detail``)
        """
        super().__init__(message)
        self.status_code = status_code
        self.appcode = appcode
        self.detail = detail


class CtsAuthError(CtsApiError):
    """Raised when CTS rejects the authentication token or denies access."""


class CtsSubmissionError(CtsApiError):
    """Raised when CTS rejects a job submission payload or referenced inputs."""


class CtsJobNotFoundError(CtsApiError):
    """Raised when CTS reports that the requested job ID does not exist."""


class CtsJobLogsNotFoundError(CtsApiError):
    """Raised when CTS reports that no logs exist for a job or container."""


class CtsJobFlowError(CtsApiError):
    """Raised when the target CTS compute site or job flow is unavailable."""


CTS_APPCODE_ERRORS: Final[MappingProxyType[int, type[CtsApiError]]] = MappingProxyType(
    {
        10020: CtsAuthError,
        20000: CtsAuthError,
        20010: CtsSubmissionError,
        20020: CtsSubmissionError,
        30001: CtsSubmissionError,
        30010: CtsSubmissionError,
        30040: CtsSubmissionError,
        40010: CtsSubmissionError,
        40030: CtsSubmissionError,
        40040: CtsJobNotFoundError,
        40070: CtsJobLogsNotFoundError,
        60000: CtsJobFlowError,
        60010: CtsJobFlowError,
        60020: CtsJobFlowError,
    }
)
