"""Shared retry, response validation, and streaming checksum logic for HTTP downloaders."""

from collections.abc import AsyncIterable, Callable, Generator, Iterable
from contextlib import contextmanager
from http import HTTPStatus
from logging import WARNING, Logger, getLogger
from pathlib import Path
from typing import Any, Final, TypedDict

import httpx
from frozendict import frozendict
from tenacity import (
    before_sleep_log,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from cdm_data_loaders.utils.checksums import (
    Hasher,
    open_hashing_writer,
    validate_checksum_fn,
    verify_hasher_digest,
)

logger: Logger = getLogger(__name__)

DEFAULT_CHECKSUM_FN: Final[str] = "sha256"
DEFAULT_CHUNK_SIZE: Final[int] = 8192


class DownloadError(Exception):
    """Retryable download error."""


class NonRetryableDownloadError(Exception):
    """Non-retryable client or validation error."""


class ChecksumMismatchError(NonRetryableDownloadError):
    """Checksum validation failed."""


class DownloaderOptions(TypedDict, total=False):
    """Optional retry and streaming parameters for HTTP file downloaders."""

    max_attempts: int
    min_backoff: int
    max_backoff: int
    chunk_size: int


class AsyncDownloaderOptions(DownloaderOptions, total=False):
    """Optional retry, streaming, and concurrency parameters for :class:`AsyncFileDownloader`."""

    max_concurrency: int | None


HTTP_CLIENT_DEFAULTS: Final[frozendict[str, Any]] = frozendict(
    {
        "timeout": httpx.Timeout(30.0),
        "limits": httpx.Limits(
            max_connections=20,
            max_keepalive_connections=10,
        ),
        "follow_redirects": True,
    }
)


RETRY_DEFAULTS: Final[frozendict[str, int]] = frozendict(
    {
        "max_attempts": 5,
        "min_backoff": 1,
        "max_backoff": 30,
    }
)


class DownloadCore:
    """HTTP file downloader helpers for retries, status checks, and streaming checksums."""

    RETRYABLE_EXCEPTIONS: Final[tuple[type[BaseException], ...]] = (
        httpx.TimeoutException,
        httpx.TransportError,
        DownloadError,
    )

    @staticmethod
    def retry_kwargs(
        max_attempts: int,
        min_backoff: float,
        max_backoff: float,
        log: Logger,
        *,
        retry_exceptions: tuple[type[BaseException], ...] = RETRYABLE_EXCEPTIONS,
    ) -> dict[str, Any]:
        """Build tenacity retry configuration shared by sync and async downloaders.

        :param int max_attempts: maximum attempts before re-raising
        :param float min_backoff: minimum exponential backoff in seconds
        :param float max_backoff: maximum exponential backoff in seconds
        :param Logger log: logger used for pre-sleep retry warnings
        :param tuple[type[BaseException], ...] retry_exceptions: exception types eligible for retry
        :return dict[str, Any]: dictionary of keyword arguments for ``tenacity.retry``, ``Retrying``, or ``AsyncRetrying``
        """
        return {
            "retry": retry_if_exception_type(retry_exceptions),
            "stop": stop_after_attempt(max_attempts),
            "wait": wait_exponential(min=min_backoff, max=max_backoff),
            "reraise": True,
            "before_sleep": before_sleep_log(log, WARNING),
        }

    @staticmethod
    @contextmanager
    def capture_download_errors(url: str, log: Logger) -> Generator[None]:
        """Translate transport and HTTP errors into logged :class:`DownloadError` or :class:`NonRetryableDownloadError`.

        :param str url: target URL
        :param Logger log: logger instance
        :yield Generator[None]: ``None``
        :raises NonRetryableDownloadError: when a non-retryable client or checksum error occurs
        :raises DownloadError: when a retryable transport, timeout, or server error occurs
        :raises <bare>: if the handled exception cannot be processed
        """
        try:
            yield
        except NonRetryableDownloadError as exc:
            detail = exc.args[0] if exc.args else str(exc)
            log.exception("%s: %s; retry not possible", url, detail, extra={"url": url})
            raise
        except Exception as exc:
            detail = exc.args[0] if exc.args else str(exc)
            log.exception("%s: %s; retry possible", url, detail, extra={"url": url})
            raise DownloadError(str(exc)) from exc

    @staticmethod
    def validate_args(
        destination: str | Path,
        checksum_fn: str | None = None,
        extra_headers: dict[str, Any] | None = None,
    ) -> tuple[Path, str, dict[str, Any]]:
        """Validate download arguments, apply defaults, and ensure parent directories exist.

        :param str | Path destination: location to save the downloaded file
        :param str | None checksum_fn: checksum algorithm name (defaults to ``"sha256"`` when omitted)
        :param dict[str, Any] | None extra_headers: optional extra HTTP request headers
        :return tuple[Path, str, dict[str, Any]]: tuple of ``(destination_path, validated_checksum_fn, extra_headers)``
        """
        validated_checksum_fn = validate_checksum_fn(checksum_fn or DEFAULT_CHECKSUM_FN, include_extras=False)
        destination_path = Path(destination)
        destination_path.parent.mkdir(parents=True, exist_ok=True)
        return (destination_path, validated_checksum_fn, extra_headers or {})

    @staticmethod
    def validate_response(response: httpx.Response) -> bool:
        """Validate an HTTP response status code.

        :param httpx.Response response: HTTP response from the server
        :return bool: ``True`` on 2xx, ``False`` on 304 Not Modified
        :raises NonRetryableDownloadError: on 4xx client errors
        :raises DownloadError: on unexpected 3xx or 5xx responses
        """
        status = response.status_code

        if status == HTTPStatus.NOT_MODIFIED:
            return False

        if HTTPStatus.OK <= status < HTTPStatus.MULTIPLE_CHOICES:
            return True

        if HTTPStatus.BAD_REQUEST <= status < HTTPStatus.INTERNAL_SERVER_ERROR:
            msg = f"Client error: {status} {response.reason_phrase}"
            raise NonRetryableDownloadError(msg)

        msg = f"Server error: {status} {response.reason_phrase}"
        raise DownloadError(msg)

    @staticmethod
    def check_should_download(response: httpx.Response, url: str, log: Logger) -> bool:
        """Validate ``response`` and log when the resource is unmodified (HTTP 304).

        :param httpx.Response response: HTTP response from the server
        :param str url: download URL
        :param Logger log: logger instance
        :return bool: ``True`` if the response body should be downloaded, ``False`` on HTTP 304
        """
        if not DownloadCore.validate_response(response):
            log.info("%s: resource has not been modified", url, extra={"url": url})
            return False
        return True

    @staticmethod
    def log_download_success(url: str, destination: Path, log: Logger) -> Path:
        """Log a completed download and return ``destination``.

        :param str url: download URL
        :param Path destination: saved file path
        :param Logger log: logger instance
        :return Path: ``destination``
        """
        log.info("%s: download successful", url, extra={"path": str(destination)})
        return destination

    @staticmethod
    def check_hash(
        url: str,
        expected_checksum: str,
        checksum_fn: str,
        hash_obj: Hasher | None,
    ) -> None:
        """Compare the computed digest against ``expected_checksum``.

        :param str url: download URL
        :param str expected_checksum: expected hexadecimal digest
        :param str checksum_fn: checksum algorithm name
        :param Hasher | None hash_obj: populated hasher instance, or ``None`` when hashing was skipped
        :raises ChecksumMismatchError: if the digest does not match ``expected_checksum``
        """
        if hash_obj is not None:
            verify_hasher_digest(
                hash_obj,
                checksum_fn,
                expected_checksum,
                source_file=url,
                error_cls=ChecksumMismatchError,
            )
            logger.info("%s: %s checksum matches", url, checksum_fn)

    @staticmethod
    @contextmanager
    def open_hash_writer(
        url: str,
        destination: Path,
        expected_checksum: str | None,
        checksum_fn: str,
    ) -> Generator[Callable[[bytes], None]]:
        """Open ``destination`` for binary writing, update an optional hasher per chunk, and verify on exit.

        :param str url: download URL
        :param Path destination: file path to write to
        :param str | None expected_checksum: expected checksum (if known)
        :param str checksum_fn: checksum algorithm name
        :yield Generator[Callable[[bytes], None]]: callback accepting a ``bytes`` chunk to write and hash
        """
        with open_hashing_writer(
            destination,
            checksum_fn if expected_checksum else None,
            include_extras=False,
        ) as (write_chunk, hash_obj):
            yield write_chunk

        if hash_obj is not None and expected_checksum:
            DownloadCore.check_hash(url, expected_checksum, checksum_fn, hash_obj)

    @staticmethod
    def write_and_hash(
        url: str,
        destination: Path,
        chunks: Iterable[bytes],
        expected_checksum: str | None,
        checksum_fn: str,
    ) -> None:
        """Write downloaded byte chunks to ``destination`` and verify ``expected_checksum`` if supplied.

        :param str url: URL to download from
        :param Path destination: file path to save to
        :param Iterable[bytes] chunks: iterable chunks of downloaded data
        :param str | None expected_checksum: expected checksum if known
        :param str checksum_fn: checksum algorithm name
        :raises ChecksumMismatchError: if the computed checksum does not match ``expected_checksum``
        """
        with DownloadCore.open_hash_writer(url, destination, expected_checksum, checksum_fn) as write_chunk:
            for chunk in chunks:
                write_chunk(chunk)

    @staticmethod
    async def write_and_hash_async(
        url: str,
        destination: Path,
        chunks: AsyncIterable[bytes],
        expected_checksum: str | None,
        checksum_fn: str,
    ) -> None:
        """Write async byte chunks to ``destination`` and verify ``expected_checksum`` if supplied.

        :param str url: URL to download from
        :param Path destination: file path to save to
        :param AsyncIterable[bytes] chunks: async iterable chunks of downloaded data
        :param str | None expected_checksum: expected checksum if known
        :param str checksum_fn: checksum algorithm name
        :raises ChecksumMismatchError: if the computed checksum does not match ``expected_checksum``
        """
        with DownloadCore.open_hash_writer(url, destination, expected_checksum, checksum_fn) as write_chunk:
            async for chunk in chunks:
                write_chunk(chunk)


class BaseFileDownloader[ClientT: (httpx.Client, httpx.AsyncClient)]:
    """Shared base class for synchronous and asynchronous HTTP file downloaders."""

    RETRYABLE_EXCEPTIONS = DownloadCore.RETRYABLE_EXCEPTIONS

    def __init__(self, client: ClientT, *, chunk_size: int = DEFAULT_CHUNK_SIZE) -> None:
        """Initialize shared HTTP client and chunk size attributes.

        :param ClientT client: configured sync or async httpx client
        :param int chunk_size: download stream chunk size in bytes
        """
        self.client = client
        self.chunk_size = chunk_size

    @staticmethod
    def _build_retry_kwargs(options: DownloaderOptions, log: Logger) -> dict[str, Any]:
        """Extract retry configuration from ``options`` with defaults from ``RETRY_DEFAULTS``.

        :param DownloaderOptions options: downloader option mapping
        :param Logger log: logger used for pre-sleep retry warnings
        :return dict[str, Any]: keyword arguments for ``tenacity.retry`` or ``AsyncRetrying``
        """
        return DownloadCore.retry_kwargs(
            options.get("max_attempts", RETRY_DEFAULTS["max_attempts"]),
            options.get("min_backoff", RETRY_DEFAULTS["min_backoff"]),
            options.get("max_backoff", RETRY_DEFAULTS["max_backoff"]),
            log,
        )
