"""Thin ``httpx`` REST client for the KBase CDM Task Service (CTS)."""

from collections.abc import Generator, Iterator, Mapping
from contextlib import contextmanager
from datetime import datetime
from http import HTTPStatus
from logging import Logger, getLogger
from types import TracebackType
from typing import Any, Final, NoReturn, Self

import httpx
from pydantic import (
    AnyHttpUrl,
    ConfigDict,
    NonNegativeInt,
    PositiveFloat,
    PositiveInt,
    validate_call,
)
from tenacity import Retrying

from cdm_data_loaders.io.core import HTTP_CLIENT_DEFAULTS, RETRY_DEFAULTS, DownloadCore
from cdm_data_loaders.io.cts.exceptions import CTS_APPCODE_ERRORS, CtsApiError
from cdm_data_loaders.io.cts.models import (
    CTS_SERVICE_NAME,
    DEFAULT_CTS_HTTP_URL,
    MAX_LIST_JOBS_LIMIT,
    MIN_UTC_DATETIME,
    CtsJobFilter,
    CtsJobRecord,
    CtsJobState,
    CtsJobSubmission,
)
from cdm_data_loaders.utils.pydantic_utils import StrippedNonEmptyStr

logger: Logger = getLogger(__name__)

DEFAULT_TIMEOUT_SECONDS: Final[float] = float(HTTP_CLIENT_DEFAULTS["timeout"].read)
DEFAULT_MAX_RETRIES: Final[int] = 3
DEFAULT_BACKOFF_SECONDS: Final[float] = 0.5
DEFAULT_MAX_BACKOFF_SECONDS: Final[float] = float(RETRY_DEFAULTS["max_backoff"])
LOG_STREAM_CHUNK_BYTES: Final[int] = 1 << 20
VALIDATE_CALL_CONFIG: Final[ConfigDict] = ConfigDict(arbitrary_types_allowed=True)


class _RetryableCtsServerError(CtsApiError):
    """Internal marker for transient 5xx CTS responses eligible for ``GET`` retry."""


def _raise_for_error_response(response: httpx.Response) -> NoReturn:
    """Translate a non-2xx CTS HTTP response into a typed :class:`CtsApiError`."""
    status = response.status_code
    if HTTPStatus.BAD_REQUEST <= status < HTTPStatus.INTERNAL_SERVER_ERROR:
        try:
            payload = response.json()
        except ValueError as exc:
            msg = f"Unparseable CTS error response ({status})"
            raise CtsApiError(msg, status_code=status) from exc

        if not isinstance(payload, dict) or not isinstance(payload.get("error"), dict):
            msg = f"Unexpected CTS error structure ({status})"
            raise CtsApiError(msg, status_code=status, detail=payload)

        err = payload["error"]
        appcode = err.get("appcode")
        err_msg = str(err.get("message") or f"CTS request failed ({status})")
        detail = err.get("request_validation_detail")
        exc_cls = CTS_APPCODE_ERRORS.get(appcode, CtsApiError) if isinstance(appcode, int) else CtsApiError
        raise exc_cls(err_msg, status_code=status, appcode=appcode, detail=detail)

    msg = f"CTS returned unexpected HTTP status {status}"
    raise CtsApiError(msg, status_code=status)


class CtsClient:
    """Synchronous HTTP client for submitting, querying, and streaming logs from CTS."""

    @validate_call(config=VALIDATE_CALL_CONFIG)
    def __init__(
        self,
        token: StrippedNonEmptyStr,
        *,
        base_url: AnyHttpUrl = DEFAULT_CTS_HTTP_URL,
        timeout: PositiveFloat = DEFAULT_TIMEOUT_SECONDS,
        max_retries: PositiveInt = DEFAULT_MAX_RETRIES,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        """Initialize a CTS client authenticated with a KBase bearer token.

        :param StrippedNonEmptyStr token: KBase authentication bearer token
        :param AnyHttpUrl base_url: CTS service HTTP/HTTPS base URL
        :param PositiveFloat timeout: per-request HTTP timeout in seconds
        :param PositiveInt max_retries: maximum attempts on idempotent ``GET`` transport/5xx errors
        :param httpx.BaseTransport | None transport: optional custom ``httpx`` transport for testing
        :raises ValidationError: if any configuration argument fails Pydantic validation
        """
        normalized_url = str(base_url).rstrip("/")
        self._base_url = normalized_url
        self._max_retries = max_retries
        self._backoff_seconds = DEFAULT_BACKOFF_SECONDS
        self._http = httpx.Client(
            base_url=normalized_url,
            headers={"Authorization": f"Bearer {token}"},
            timeout=timeout,
            limits=HTTP_CLIENT_DEFAULTS["limits"],
            transport=transport,
        )

    def __repr__(self) -> str:
        """Return a safe representation without exposing the bearer token."""
        return f"CtsClient(base_url={self._base_url!r}, max_retries={self._max_retries})"

    def __enter__(self) -> Self:
        """Enter the client context manager."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close the underlying HTTP connection pool on context exit."""
        self.close()

    def close(self) -> None:
        """Close the underlying ``httpx.Client``."""
        self._http.close()

    def _send_get_with_retries(
        self,
        path: str,
        *,
        params: Mapping[str, str | int] | None = None,
        stream: bool = False,
    ) -> httpx.Response:
        """Execute an idempotent ``GET`` request using shared tenacity backoff on 5xx/transport errors."""
        request = self._http.build_request("GET", path, params=params)
        retrying = Retrying(
            **DownloadCore.retry_kwargs(
                self._max_retries,
                self._backoff_seconds,
                DEFAULT_MAX_BACKOFF_SECONDS,
                logger,
                retry_exceptions=(httpx.TransportError, _RetryableCtsServerError),
            )
        )

        def _attempt() -> httpx.Response:
            response = self._http.send(request, stream=stream)
            if response.status_code >= HTTPStatus.INTERNAL_SERVER_ERROR:
                status = response.status_code
                response.close()
                msg = f"CTS returned HTTP {status} for GET {path}"
                raise _RetryableCtsServerError(msg, status_code=status)
            return response

        try:
            return retrying(_attempt)
        except httpx.TransportError as exc:
            msg = f"CTS GET {path} transport error after {self._max_retries} attempts: {exc}"
            raise CtsApiError(msg) from exc

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        json_body: dict[str, Any] | None = None,
        params: Mapping[str, str | int] | None = None,
    ) -> dict[str, Any]:
        """Send an HTTP request and parse the JSON response mapping."""
        if method == "GET":
            response = self._send_get_with_retries(path, params=params)
        else:
            try:
                response = self._http.request(method, path, json=json_body, params=params)
            except httpx.TransportError as exc:
                msg = f"CTS {method} {path} transport error: {exc}"
                raise CtsApiError(msg) from exc

        if not (HTTPStatus.OK <= response.status_code < HTTPStatus.MULTIPLE_CHOICES):
            _raise_for_error_response(response)

        try:
            payload = response.json()
        except ValueError as exc:
            msg = f"Unparseable CTS JSON response ({response.status_code}) for {method} {path}"
            raise CtsApiError(msg, status_code=response.status_code) from exc

        if not isinstance(payload, dict):
            msg = f"Expected JSON object from CTS for {method} {path}, got {type(payload).__name__}"
            raise CtsApiError(msg, status_code=response.status_code)
        return payload

    def check_connection(self) -> str:
        """Verify the CTS service identity and token, returning the authenticated username.

        :return str: authenticated KBase username from ``GET /whoami``
        :raises CtsApiError: if the target URL does not identify as ``CDM Task Service`` or ``whoami`` omits ``user``
        """
        root_info = self._request_json("GET", "/")
        if root_info.get("service_name") != CTS_SERVICE_NAME:
            msg = f"URL {self._base_url!r} did not identify as {CTS_SERVICE_NAME!r}"
            raise CtsApiError(msg, detail=root_info)
        user_info = self.whoami()
        user = user_info.get("user")
        if not isinstance(user, str) or not user.strip():
            msg = "CTS GET /whoami response did not include a valid 'user'"
            raise CtsApiError(msg, detail=user_info)
        return user.strip()

    def whoami(self) -> dict[str, Any]:
        """Return authenticated user identity and S3 path permissions from ``GET /whoami``.

        :return dict[str, Any]: CTS ``whoami`` payload
        """
        return self._request_json("GET", "/whoami")

    @validate_call(config=VALIDATE_CALL_CONFIG)
    def submit_job(self, submission: CtsJobSubmission) -> str:
        """Submit a job to CTS via ``POST /jobs`` and return the created ``job_id``.

        Entries in ``input_files`` may omit ``crc64nvme`` (passed either as bare
        ``<bucket>/<key>`` strings or ``CtsS3File(file=...)``); CTS verifies and populates
        ``ChecksumCRC64NVME`` from S3 metadata server-side when omitted.

        :param CtsJobSubmission submission: validated job submission payload
        :return str: CTS job identifier
        :raises ValidationError: if ``submission`` fails Pydantic validation
        :raises CtsApiError: if CTS returns an error or omits ``job_id``
        """
        response = self._request_json("POST", "/jobs", json_body=submission.model_dump(mode="json", exclude_none=True))
        job_id = response.get("job_id")
        if not isinstance(job_id, str) or not job_id.strip():
            msg = "CTS POST /jobs response did not include a valid 'job_id'"
            raise CtsApiError(msg, detail=response)
        return job_id

    def _fetch_job_page(
        self,
        job_filter: CtsJobFilter,
        *,
        state: CtsJobState | None,
        before: datetime | None,
        page_limit: int,
    ) -> list[CtsJobRecord]:
        """Fetch a single ``GET /jobs`` page for the specified filter and cursor.

        :param CtsJobFilter job_filter: filter specification
        :param CtsJobState | None state: optional single state sent to CTS
        :param datetime | None before: exclusive upper timestamp cursor
        :param int page_limit: server page limit (``1..1000``)
        :return list[CtsJobRecord]: parsed job preview records
        :raises CtsApiError: if the response lacks a ``jobs`` list
        """
        params: dict[str, str | int] = {"limit": page_limit}
        if job_filter.cluster is not None:
            params["cluster"] = job_filter.cluster
        if state is not None:
            params["state"] = state.value
        if job_filter.after is not None:
            params["after"] = job_filter.after.isoformat().replace("+00:00", "Z")
        if before is not None:
            params["before"] = before.isoformat().replace("+00:00", "Z")

        raw = self._request_json("GET", "/jobs", params=params)
        jobs = raw.get("jobs")
        if not isinstance(jobs, list):
            msg = "CTS GET /jobs response is missing 'jobs' list"
            raise CtsApiError(msg, detail=raw)
        return [CtsJobRecord.model_validate(item) for item in jobs]

    def _list_jobs_for_state(self, job_filter: CtsJobFilter, state: CtsJobState | None) -> list[CtsJobRecord]:
        """Paginate backwards over ``GET /jobs`` for zero or one state and apply argument filters.

        :param CtsJobFilter job_filter: filter specification
        :param CtsJobState | None state: single state or ``None`` for all states
        :return list[CtsJobRecord]: matching records ordered newest-first
        """
        target_limit = job_filter.limit
        page_limit = (
            MAX_LIST_JOBS_LIMIT
            if (job_filter.has_arg_filters or target_limit is None or target_limit > MAX_LIST_JOBS_LIMIT)
            else target_limit
        )
        current_before = job_filter.before
        seen_ids: set[str] = set()
        matched: list[CtsJobRecord] = []

        while True:
            page = self._fetch_job_page(job_filter, state=state, before=current_before, page_limit=page_limit)
            new_in_page = 0
            for record in page:
                if record.id in seen_ids:
                    continue
                seen_ids.add(record.id)
                new_in_page += 1
                if job_filter.matches_args(record):
                    matched.append(record)
                    if target_limit is not None and len(matched) >= target_limit:
                        return matched

            if len(page) < page_limit or new_in_page == 0:
                return matched

            oldest_time = page[-1].last_update_time
            if oldest_time is None:
                return matched
            if current_before is not None and oldest_time >= current_before:
                return matched
            if job_filter.after is not None and oldest_time <= job_filter.after:
                return matched
            current_before = oldest_time

    @validate_call(config=VALIDATE_CALL_CONFIG)
    def list_jobs(self, job_filter: CtsJobFilter | None = None) -> list[CtsJobRecord]:
        """List CTS jobs filtered by date/time, completion status, cluster, and job arguments.

        Server-side query parameters handle ``cluster``, a single ``state``, ``after``
        (inclusive on last state transition time), and ``before`` (exclusive). Client-side
        filtering evaluates ``pipeline``, ``required_args``, and ``arg_values`` against each
        job's ``job_input.params['args']``. When client-side argument filters are active or
        ``limit`` exceeds 1000 (or is ``None``), this method paginates backwards by advancing
        the exclusive ``before`` cursor to the oldest returned job timestamp; if more than
        1000 jobs share the exact same microsecond at a page boundary, those boundary jobs are
        not reachable beyond the cursor.

        When multiple ``states`` are provided, each state is queried separately, deduplicated
        by job ID, and merged in newest-first order before applying ``limit``.

        :param CtsJobFilter | None job_filter: filter specification or mapping coercible to it (defaults to latest 1000 jobs)
        :return list[CtsJobRecord]: matching CTS job preview records ordered newest-first
        :raises ValidationError: if ``job_filter`` fails Pydantic validation
        """
        effective_filter = job_filter or CtsJobFilter()
        states = effective_filter.states
        if not states:
            return self._list_jobs_for_state(effective_filter, None)
        if len(states) == 1:
            return self._list_jobs_for_state(effective_filter, states[0])

        by_id: dict[str, CtsJobRecord] = {}
        for state in states:
            for record in self._list_jobs_for_state(effective_filter, state):
                by_id.setdefault(record.id, record)

        merged = sorted(
            by_id.values(),
            key=lambda record: record.last_update_time or MIN_UTC_DATETIME,
            reverse=True,
        )
        if effective_filter.limit is not None:
            return merged[: effective_filter.limit]
        return merged

    @validate_call(config=VALIDATE_CALL_CONFIG)
    def get_job(self, job_id: StrippedNonEmptyStr) -> tuple[CtsJobRecord, dict[str, Any]]:
        """Fetch full job details from ``GET /jobs/{job_id}`` as both a typed model and raw dict.

        :param StrippedNonEmptyStr job_id: CTS job identifier
        :return tuple[CtsJobRecord, dict[str, Any]]: ``(typed_record, raw_json_dict)``
        :raises ValidationError: if ``job_id`` fails Pydantic validation
        """
        raw = self._request_json("GET", f"/jobs/{job_id}")
        return CtsJobRecord.model_validate(raw), raw

    @validate_call(config=VALIDATE_CALL_CONFIG)
    def get_job_status(self, job_id: StrippedNonEmptyStr) -> dict[str, Any]:
        """Fetch minimal job status from ``GET /jobs/{job_id}/status``.

        :param StrippedNonEmptyStr job_id: CTS job identifier
        :return dict[str, Any]: CTS job status payload
        :raises ValidationError: if ``job_id`` fails Pydantic validation
        """
        return self._request_json("GET", f"/jobs/{job_id}/status")

    @validate_call(config=VALIDATE_CALL_CONFIG)
    def get_exit_codes(self, job_id: StrippedNonEmptyStr) -> list[int | None]:
        """Fetch per-container exit codes from ``GET /jobs/{job_id}/exit_codes``.

        :param StrippedNonEmptyStr job_id: CTS job identifier
        :return list[int | None]: exit codes ordered by container index (``None`` if not finished)
        :raises ValidationError: if ``job_id`` fails Pydantic validation
        :raises CtsApiError: if the response lacks an ``exit_codes`` list
        """
        raw = self._request_json("GET", f"/jobs/{job_id}/exit_codes")
        exit_codes = raw.get("exit_codes")
        if not isinstance(exit_codes, list):
            msg = f"CTS GET /jobs/{job_id}/exit_codes response is missing 'exit_codes' list"
            raise CtsApiError(msg, detail=raw)
        return list(exit_codes)

    @contextmanager
    @validate_call(config=VALIDATE_CALL_CONFIG)
    def stream_container_log(
        self,
        job_id: StrippedNonEmptyStr,
        container_num: NonNegativeInt = 0,
        *,
        stderr: bool = False,
        chunk_size: PositiveInt = LOG_STREAM_CHUNK_BYTES,
    ) -> Generator[Iterator[bytes]]:
        """Stream raw ``stdout`` or ``stderr`` log bytes for ``container_num`` of ``job_id``.

        :param StrippedNonEmptyStr job_id: CTS job identifier
        :param NonNegativeInt container_num: zero-based container index
        :param bool stderr: stream ``stderr`` when ``True``, otherwise ``stdout``
        :param PositiveInt chunk_size: byte chunk size yielded from the HTTP stream
        :yield Generator[Iterator[bytes]]: iterator of raw byte chunks
        :raises ValidationError: if ``job_id``, ``container_num``, or ``chunk_size`` fails Pydantic validation
        """
        stream_name = "stderr" if stderr else "stdout"
        path = f"/jobs/{job_id}/log/{container_num}/{stream_name}"
        response = self._send_get_with_retries(path, stream=True)
        try:
            if not (HTTPStatus.OK <= response.status_code < HTTPStatus.MULTIPLE_CHOICES):
                response.read()
                _raise_for_error_response(response)
            yield response.iter_bytes(chunk_size=chunk_size)
        except httpx.TransportError as exc:
            msg = f"CTS GET {path} transport error: {exc}"
            raise CtsApiError(msg) from exc
        finally:
            response.close()

    def get_container_log(
        self,
        job_id: StrippedNonEmptyStr,
        container_num: NonNegativeInt = 0,
        *,
        stderr: bool = False,
    ) -> bytes:
        """Download complete ``stdout`` or ``stderr`` log bytes for ``container_num`` of ``job_id``.

        :param StrippedNonEmptyStr job_id: CTS job identifier
        :param NonNegativeInt container_num: zero-based container index
        :param bool stderr: download ``stderr`` when ``True``, otherwise ``stdout``
        :return bytes: raw container log bytes
        :raises ValidationError: if ``job_id`` or ``container_num`` fails Pydantic validation
        """
        with self.stream_container_log(job_id, container_num, stderr=stderr) as chunks:
            return b"".join(chunks)
