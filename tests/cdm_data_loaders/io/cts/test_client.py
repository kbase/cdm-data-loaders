"""Unit tests for ``cdm_data_loaders.io.cts.client`` using ``httpx.MockTransport``."""

import json
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta, timezone
from functools import partial
from typing import Any, Final

import httpx
import pytest
from pydantic import ValidationError

from cdm_data_loaders.io.cts.client import DEFAULT_MAX_RETRIES, DEFAULT_TIMEOUT_SECONDS, CtsClient
from cdm_data_loaders.io.cts.exceptions import (
    CTS_APPCODE_ERRORS,
    CtsApiError,
    CtsJobLogsNotFoundError,
)
from cdm_data_loaders.io.cts.models import (
    CTS_SERVICE_NAME,
    MAX_LIST_JOBS_LIMIT,
    CtsJobFilter,
    CtsJobState,
    CtsJobSubmission,
    CtsS3File,
)
from tests.helpers.fixtures_cts import (
    TEST_CTS_BASE_URL as TEST_BASE_URL,
)
from tests.helpers.fixtures_cts import (
    TEST_CTS_BEARER_VAL as TEST_BEARER_HEADER_VAL,
)
from tests.helpers.fixtures_cts import (
    build_cts_job_payload,
)

VALID_CRC: Final[str] = "4ekt2WB1KO4="
EXPECTED_RETRY_CALLS: Final[int] = 2
EXPECTED_EXHAUSTED_CALLS: Final[int] = 3
LIST_CUSTOM_LIMIT: Final[int] = 25
MULTI_STATE_LIMIT: Final[int] = 2
PLUS_TWO_TZ: Final[timezone] = timezone(timedelta(hours=2))
COERCED_TIMEOUT_SECONDS: Final[float] = 12.0
COERCED_MAX_RETRIES: Final[int] = 4


def _sample_submission() -> CtsJobSubmission:
    """Build a valid CtsJobSubmission for client tests."""
    return CtsJobSubmission(
        cluster="kbase",
        image="ghcr.io/kbase/cdm-data-loaders:0.1.13",
        input_files=[CtsS3File(file="cts/in/batch.xml.gz", crc64nvme=VALID_CRC)],
        output_dir="cts/out/run1/",
    )


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        pytest.param({"token": ""}, "at least 1 character", id="empty-token"),
        pytest.param({"token": "   "}, "at least 1 character", id="blank-token"),
        pytest.param({"token": TEST_BEARER_HEADER_VAL, "base_url": "   "}, "valid URL", id="blank-url"),
        pytest.param(
            {"token": TEST_BEARER_HEADER_VAL, "base_url": "not-a-url"},
            "valid URL",
            id="non-url-base-url",
        ),
        pytest.param(
            {"token": TEST_BEARER_HEADER_VAL, "base_url": "s3://cts/bucket"},
            "URL scheme",
            id="s3-scheme-base-url",
        ),
        pytest.param({"token": TEST_BEARER_HEADER_VAL, "timeout": 0}, "greater than 0", id="zero-timeout"),
        pytest.param({"token": TEST_BEARER_HEADER_VAL, "timeout": -1.5}, "greater than 0", id="negative-timeout"),
        pytest.param({"token": TEST_BEARER_HEADER_VAL, "max_retries": 0}, "greater than 0", id="zero-retries"),
        pytest.param({"token": TEST_BEARER_HEADER_VAL, "max_retries": -1}, "greater than 0", id="negative-retries"),
        pytest.param(
            {"token": TEST_BEARER_HEADER_VAL, "transport": "not-a-transport"},
            "BaseTransport",
            id="invalid-transport",
        ),
    ],
)
def test_cts_client_init_validation(kwargs: dict[str, Any], match: str) -> None:
    """Reject empty token, invalid base_url, non-positive timeout/max_retries, or bad transport via ValidationError."""
    with pytest.raises(ValidationError, match=match):
        CtsClient(**kwargs)


@pytest.mark.parametrize(
    ("token_arg", "init_kwargs", "expected_max_retries", "expected_timeout"),
    [
        pytest.param(
            TEST_BEARER_HEADER_VAL,
            {"base_url": f"{TEST_BASE_URL}/"},
            DEFAULT_MAX_RETRIES,
            DEFAULT_TIMEOUT_SECONDS,
            id="defaults-masked-repr",
        ),
        pytest.param(
            f"  {TEST_BEARER_HEADER_VAL}  ",
            {
                "base_url": f"  {TEST_BASE_URL}/  ",
                "timeout": "12",
                "max_retries": "4",
            },
            COERCED_MAX_RETRIES,
            COERCED_TIMEOUT_SECONDS,
            id="coerced-whitespace-and-numeric-strings",
        ),
    ],
)
def test_cts_client_init_coerces_args_masks_token_and_sends_bearer_header(
    token_arg: str,
    init_kwargs: dict[str, Any],
    expected_max_retries: int,
    expected_timeout: float,
) -> None:
    """Strip whitespace, coerce numeric strings, omit token from repr, and send Bearer header."""
    seen_headers: list[str | None] = []
    seen_timeouts: list[object] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_headers.append(request.headers.get("Authorization"))
        seen_timeouts.append(request.extensions.get("timeout"))
        return httpx.Response(200, json={"user": "alice"})

    with CtsClient(token_arg, transport=httpx.MockTransport(handler), **init_kwargs) as client:
        assert repr(client) == f"CtsClient(base_url={TEST_BASE_URL!r}, max_retries={expected_max_retries})"
        assert TEST_BEARER_HEADER_VAL not in repr(client)
        assert client.whoami() == {"user": "alice"}

    assert seen_headers == [f"Bearer {TEST_BEARER_HEADER_VAL}"]
    assert seen_timeouts == [
        {
            "connect": expected_timeout,
            "read": expected_timeout,
            "write": expected_timeout,
            "pool": expected_timeout,
        }
    ]


def test_check_connection_verifies_service_and_returns_user() -> None:
    """Verify root service_name and return authenticated user from whoami."""

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/whoami"):
            return httpx.Response(200, json={"user": "bob"})
        return httpx.Response(200, json={"service_name": CTS_SERVICE_NAME})

    with CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=httpx.MockTransport(handler)) as client:
        assert client.check_connection() == "bob"


@pytest.mark.parametrize(
    ("root_payload", "whoami_payload", "match"),
    [
        pytest.param({"service_name": "Other Service"}, {"user": "bob"}, "did not identify", id="wrong-service-name"),
        pytest.param(
            {"service_name": CTS_SERVICE_NAME},
            {"roles": []},
            "did not include a valid 'user'",
            id="missing-whoami-user",
        ),
        pytest.param(
            {"service_name": CTS_SERVICE_NAME},
            {"user": "   "},
            "did not include a valid 'user'",
            id="blank-whoami-user",
        ),
    ],
)
def test_check_connection_rejects_invalid_responses(
    root_payload: dict[str, Any],
    whoami_payload: dict[str, Any],
    match: str,
) -> None:
    """Raise CtsApiError when GET / is not CDM Task Service or GET /whoami lacks a valid user."""

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/whoami"):
            return httpx.Response(200, json=whoami_payload)
        return httpx.Response(200, json=root_payload)

    with (
        CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=httpx.MockTransport(handler)) as client,
        pytest.raises(CtsApiError, match=match),
    ):
        client.check_connection()


def test_submit_get_job_status_and_exit_codes() -> None:
    """Exercise submit_job, get_job, get_job_status, and get_exit_codes end to end."""
    captured_post: list[dict[str, Any]] = []
    raw_job_payload = {
        "id": "job-42",
        "state": "complete",
        "user": "alice",
        "error": None,
        "output_file_count": 1,
        "outputs": [{"file": "cts/out/run1/report.txt", "crc64nvme": VALID_CRC}],
        "job_input": {"cluster": "kbase", "num_containers": 1, "output_dir": "cts/out/run1/"},
    }

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/jobs"):
            captured_post.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"job_id": "job-42"})
        if request.url.path.endswith("/jobs/job-42/status"):
            return httpx.Response(200, json={"id": "job-42", "state": "complete"})
        if request.url.path.endswith("/jobs/job-42/exit_codes"):
            return httpx.Response(200, json={"exit_codes": [0, None, 2]})
        if request.url.path.endswith("/jobs/job-42"):
            return httpx.Response(200, json=raw_job_payload)
        return httpx.Response(404, json={"error": {"appcode": 40040, "message": "not found"}})

    with CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=httpx.MockTransport(handler)) as client:
        sub = _sample_submission()
        assert client.submit_job(sub) == "job-42"
        assert captured_post[0] == sub.model_dump(mode="json", exclude_none=True)

        record, raw = client.get_job("job-42")
        assert record.id == "job-42"
        assert record.state == "complete"
        assert raw == raw_job_payload

        assert client.get_job_status("job-42") == {"id": "job-42", "state": "complete"}
        assert client.get_exit_codes("job-42") == [0, None, 2]


@pytest.mark.parametrize(
    ("mode", "container_num", "stderr", "expected_suffix", "payload"),
    [
        pytest.param("get", 0, False, "/log/0/stdout", b"line1\n\xff\xfe", id="get-stdout-binary"),
        pytest.param("stream", 1, True, "/log/1/stderr", b"err-output\n", id="stream-stderr-chunked"),
    ],
)
def test_container_log_reads_binary_bytes(
    mode: str,
    container_num: int,
    *,
    stderr: bool,
    expected_suffix: str,
    payload: bytes,
) -> None:
    """Read or stream raw stdout/stderr log bytes for a requested container."""

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith(expected_suffix)
        return httpx.Response(200, content=payload)

    with CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=httpx.MockTransport(handler)) as client:
        if mode == "get":
            assert client.get_container_log("job-1", container_num, stderr=stderr) == payload
        else:
            with client.stream_container_log("job-1", container_num, stderr=stderr, chunk_size=4) as chunks:
                assert b"".join(chunks) == payload


def test_get_container_log_raises_not_found_on_404() -> None:
    """Map CTS 404 appcode 40070 responses to CtsJobLogsNotFoundError."""
    transport = httpx.MockTransport(
        lambda _req: httpx.Response(404, json={"error": {"appcode": 40070, "message": "no logs"}})
    )
    with (
        CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=transport) as client,
        pytest.raises(CtsJobLogsNotFoundError, match="no logs"),
    ):
        client.get_container_log("job-1", 2, stderr=True)


@pytest.mark.parametrize(
    ("appcode", "expected_cls"),
    [pytest.param(code, cls, id=f"appcode-{code}") for code, cls in sorted(CTS_APPCODE_ERRORS.items())],
)
def test_client_maps_cts_appcodes_to_typed_exceptions(
    appcode: int,
    expected_cls: type[CtsApiError],
) -> None:
    """Map every documented CTS error appcode to its specific CtsApiError subclass."""
    detail = [{"loc": ["body", "image"], "msg": "bad"}]
    transport = httpx.MockTransport(
        lambda _req: httpx.Response(
            400,
            json={"error": {"appcode": appcode, "message": f"err-{appcode}", "request_validation_detail": detail}},
        )
    )
    with (
        CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=transport) as client,
        pytest.raises(expected_cls, match=f"err-{appcode}") as exc_info,
    ):
        client.whoami()
    assert exc_info.value.appcode == appcode
    assert exc_info.value.detail == detail


@pytest.mark.parametrize(
    ("response", "match"),
    [
        pytest.param(
            httpx.Response(400, json={"error": {"appcode": 99999, "message": "unknown code"}}),
            "unknown code",
            id="unknown-appcode",
        ),
        pytest.param(
            httpx.Response(400, content=b"not-json"),
            "Unparseable CTS error response",
            id="non-json-4xx",
        ),
        pytest.param(
            httpx.Response(422, json={"detail": "missing error wrapper"}),
            "Unexpected CTS error structure",
            id="missing-error-key",
        ),
        pytest.param(
            httpx.Response(200, content=b"not-json"),
            "Unparseable CTS JSON response",
            id="non-json-200",
        ),
        pytest.param(
            httpx.Response(200, json=["not-an-object"]),
            "Expected JSON object",
            id="non-dict-200",
        ),
        pytest.param(
            httpx.Response(302),
            "unexpected HTTP status 302",
            id="unexpected-3xx",
        ),
    ],
)
def test_client_handles_malformed_or_unexpected_responses(
    response: httpx.Response,
    match: str,
) -> None:
    """Raise CtsApiError when CTS returns malformed JSON, missing keys, or unexpected status codes."""
    transport = httpx.MockTransport(lambda _req: response)
    with (
        CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=transport) as client,
        pytest.raises(CtsApiError, match=match),
    ):
        client.whoami()


@pytest.mark.parametrize(
    ("invoker", "match"),
    [
        pytest.param(lambda c: c.get_exit_codes("job-1"), "missing 'exit_codes'", id="get-exit-codes"),
        pytest.param(lambda c: c.submit_job(_sample_submission()), "did not include a valid 'job_id'", id="submit-job"),
        pytest.param(lambda c: c.list_jobs(), "missing 'jobs' list", id="list-jobs"),
    ],
)
def test_client_missing_response_fields_raise_cts_api_error(
    invoker: Callable[[CtsClient], object],
    match: str,
) -> None:
    """Raise CtsApiError when CTS omits required keys from 200 JSON responses."""
    transport = httpx.MockTransport(lambda _req: httpx.Response(200, json={"status": "ok"}))
    with (
        CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=transport) as client,
        pytest.raises(CtsApiError, match=match),
    ):
        invoker(client)


@pytest.mark.parametrize(
    "succeed_on_third",
    [
        pytest.param(True, id="recovers-after-connect-and-502"),
        pytest.param(False, id="exhausts-retries-on-503"),
    ],
)
def test_client_get_retry_outcomes(
    monkeypatch: pytest.MonkeyPatch,
    *,
    succeed_on_third: bool,
) -> None:
    """Retry GET requests on ConnectError and 5xx with backoff, either recovering or raising CtsApiError."""
    sleep_delays: list[float] = []
    monkeypatch.setattr(time, "sleep", sleep_delays.append)
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            err_msg = "transient"
            raise httpx.ConnectError(err_msg, request=request)
        if calls == EXPECTED_RETRY_CALLS:
            return httpx.Response(502, text="bad gateway")
        if succeed_on_third:
            return httpx.Response(200, json={"user": "recovered"})
        return httpx.Response(503, text="unavailable")

    with CtsClient(
        TEST_BEARER_HEADER_VAL,
        base_url=TEST_BASE_URL,
        max_retries=EXPECTED_EXHAUSTED_CALLS,
        transport=httpx.MockTransport(handler),
    ) as client:
        if succeed_on_third:
            assert client.whoami() == {"user": "recovered"}
        else:
            with pytest.raises(CtsApiError, match="HTTP 503"):
                client.whoami()

    assert calls == EXPECTED_EXHAUSTED_CALLS
    assert len(sleep_delays) == EXPECTED_RETRY_CALLS


def test_client_never_retries_post() -> None:
    """Fail immediately without retrying when POST /jobs returns 500."""
    post_calls = 0

    def failing_post(_request: httpx.Request) -> httpx.Response:
        nonlocal post_calls
        post_calls += 1
        return httpx.Response(500, text="server error")

    with (
        CtsClient(
            TEST_BEARER_HEADER_VAL,
            base_url=TEST_BASE_URL,
            max_retries=EXPECTED_EXHAUSTED_CALLS,
            transport=httpx.MockTransport(failing_post),
        ) as client,
        pytest.raises(CtsApiError, match="HTTP status 500"),
    ):
        client.submit_job(_sample_submission())
    assert post_calls == 1


def test_stream_container_log_wraps_transport_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Wrap httpx.TransportError during initial and mid-stream log streaming as CtsApiError."""
    monkeypatch.setattr(time, "sleep", lambda _delay: None)

    def failing_stream(request: httpx.Request) -> httpx.Response:
        err_msg = "timeout"
        raise httpx.ReadTimeout(err_msg, request=request)

    with (
        CtsClient(
            TEST_BEARER_HEADER_VAL,
            base_url=TEST_BASE_URL,
            transport=httpx.MockTransport(failing_stream),
        ) as client,
        pytest.raises(CtsApiError, match="transport error"),
    ):
        client.get_container_log("job-1", 0)


def test_stream_container_log_retries_transient_errors_and_closes_failed_responses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retry transient ConnectError/5xx on stream_container_log and close both failed and complete streams."""
    monkeypatch.setattr(time, "sleep", lambda _delay: None)
    closed_statuses: list[int] = []

    class TrackedStream(httpx.SyncByteStream):
        def __init__(self, status: int, data: bytes) -> None:
            self._status = status
            self._data = data

        def __iter__(self) -> Iterator[bytes]:
            if self._data:
                yield self._data

        def close(self) -> None:
            closed_statuses.append(self._status)

    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            err_msg = "transient connect error"
            raise httpx.ConnectError(err_msg, request=request)
        if attempts == EXPECTED_RETRY_CALLS:
            return httpx.Response(503, stream=TrackedStream(503, b"retry"))
        return httpx.Response(200, stream=TrackedStream(200, b"log-line-1\n"))

    with CtsClient(
        TEST_BEARER_HEADER_VAL,
        base_url=TEST_BASE_URL,
        max_retries=EXPECTED_EXHAUSTED_CALLS,
        transport=httpx.MockTransport(handler),
    ) as client:
        data = client.get_container_log("job-1", 0)

    assert data == b"log-line-1\n"
    assert attempts == EXPECTED_EXHAUSTED_CALLS
    assert closed_statuses == [503, 200]


_job_preview_payload = partial(build_cts_job_payload, output_file_count=1)


@pytest.mark.parametrize(
    ("job_filter", "expected_query"),
    [
        pytest.param(None, {"limit": str(MAX_LIST_JOBS_LIMIT)}, id="default-filter"),
        pytest.param(
            CtsJobFilter(
                cluster="perlmutter-jaws",
                states=CtsJobState.COMPLETE,
                after=datetime(2026, 6, 1, 2, 0, tzinfo=PLUS_TWO_TZ),
                before=datetime(2026, 6, 2, 2, 0, tzinfo=PLUS_TWO_TZ),
                limit=LIST_CUSTOM_LIMIT,
            ),
            {
                "limit": str(LIST_CUSTOM_LIMIT),
                "cluster": "perlmutter-jaws",
                "state": "complete",
                "after": "2026-06-01T00:00:00Z",
                "before": "2026-06-02T00:00:00Z",
            },
            id="server-side-filters",
        ),
    ],
)
def test_list_jobs_default_and_server_side_query_params(
    job_filter: CtsJobFilter | None,
    expected_query: dict[str, str],
) -> None:
    """Send exact CTS query parameters for default and server-filtered list_jobs calls."""
    seen_queries: list[dict[str, str]] = []
    sample = _job_preview_payload(
        "job-101",
        args=["pipeline", "uniprot", "--dataset-name", "uniprot"],
        updated_at="2026-06-01T12:00:00Z",
    )

    def handler(request: httpx.Request) -> httpx.Response:
        seen_queries.append(dict(request.url.params))
        return httpx.Response(200, json={"jobs": [sample]})

    with CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=httpx.MockTransport(handler)) as client:
        jobs = client.list_jobs(job_filter)

    assert [j.id for j in jobs] == ["job-101"]
    assert jobs[0].pipeline_name == "uniprot"
    assert seen_queries == [expected_query]


def test_list_jobs_filters_by_pipeline_and_arguments_client_side() -> None:
    """Request full server pages and filter returned jobs client-side by pipeline and arguments."""
    seen_queries: list[dict[str, str]] = []
    jobs = [
        _job_preview_payload(
            "job-uniprot-match",
            args=["pipeline", "uniprot", "--dataset-name", "uniprot_main", "--dry-run"],
            updated_at="2026-06-01T15:00:00Z",
        ),
        _job_preview_payload(
            "job-uniprot-other-ds",
            args=["pipeline", "uniprot", "--dataset-name=uniprot_test", "--dry-run"],
            updated_at="2026-06-01T14:00:00Z",
        ),
        _job_preview_payload(
            "job-gtdb",
            args=["pipeline", "gtdb_release", "--dataset-name", "gtdb"],
            updated_at="2026-06-01T13:00:00Z",
        ),
        _job_preview_payload(
            "job-xml-split",
            args=["xml_split", "--input-dir", "/input_dir"],
            updated_at="2026-06-01T12:00:00Z",
        ),
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        seen_queries.append(dict(request.url.params))
        return httpx.Response(200, json={"jobs": jobs})

    with CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=httpx.MockTransport(handler)) as client:
        result = client.list_jobs(
            CtsJobFilter(
                pipeline="uniprot",
                required_args=("--dry-run",),
                arg_values={"--dataset-name": "uniprot_main"},
                limit=LIST_CUSTOM_LIMIT,
            )
        )

    assert [j.id for j in result] == ["job-uniprot-match"]
    assert seen_queries == [{"limit": str(MAX_LIST_JOBS_LIMIT)}]


def test_list_jobs_paginates_backwards_until_limit_satisfied(monkeypatch: pytest.MonkeyPatch) -> None:
    """Advance the exclusive before cursor across pages until client-side limit is satisfied."""
    monkeypatch.setattr("cdm_data_loaders.io.cts.client.MAX_LIST_JOBS_LIMIT", 2)
    monkeypatch.setattr("cdm_data_loaders.io.cts.models.MAX_LIST_JOBS_LIMIT", 2)
    seen_before: list[str | None] = []
    pages = [
        [
            _job_preview_payload("j1", args=["pipeline", "gtdb"], updated_at="2026-06-01T15:00:00Z"),
            _job_preview_payload("j2", args=["pipeline", "uniprot"], updated_at="2026-06-01T14:00:00Z"),
        ],
        [
            _job_preview_payload("j3", args=["pipeline", "uniprot"], updated_at="2026-06-01T13:00:00Z"),
            _job_preview_payload("j4", args=["pipeline", "gtdb"], updated_at="2026-06-01T12:00:00Z"),
        ],
        [
            _job_preview_payload("j5", args=["pipeline", "uniprot"], updated_at="2026-06-01T11:00:00Z"),
        ],
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        seen_before.append(request.url.params.get("before"))
        idx = len(seen_before) - 1
        return httpx.Response(200, json={"jobs": pages[idx]})

    with CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=httpx.MockTransport(handler)) as client:
        result = client.list_jobs(CtsJobFilter(pipeline="uniprot", limit=2))

    assert [j.id for j in result] == ["j2", "j3"]
    assert seen_before == [None, "2026-06-01T14:00:00Z"]


@pytest.mark.parametrize(
    ("pages", "after_dt"),
    [
        pytest.param(
            [
                [
                    _job_preview_payload("j1", args=["pipeline", "gtdb"], updated_at=None),
                    _job_preview_payload("j2", args=["pipeline", "uniprot"], updated_at=None),
                ],
                [],
            ],
            None,
            id="missing-transition-time",
        ),
        pytest.param(
            [
                [
                    _job_preview_payload("j1", args=["pipeline", "uniprot"], updated_at="2026-06-01T14:00:00Z"),
                    _job_preview_payload("j2", args=["pipeline", "gtdb"], updated_at="2026-06-01T13:00:00Z"),
                ]
            ],
            None,
            id="all-seen-duplicate-page",
        ),
        pytest.param(
            [
                [
                    _job_preview_payload("j1", args=["pipeline", "uniprot"], updated_at="2026-06-01T14:00:00Z"),
                    _job_preview_payload("j2", args=["pipeline", "gtdb"], updated_at="2026-06-01T14:00:00Z"),
                ],
                [
                    _job_preview_payload("j3", args=["pipeline", "gtdb"], updated_at="2026-06-01T14:00:00Z"),
                    _job_preview_payload("j4", args=["pipeline", "gtdb"], updated_at="2026-06-01T14:00:00Z"),
                ],
            ],
            None,
            id="stalled-cursor",
        ),
        pytest.param(
            [
                [
                    _job_preview_payload("j1", args=["pipeline", "uniprot"], updated_at="2026-06-01T14:00:00Z"),
                    _job_preview_payload("j2", args=["pipeline", "gtdb"], updated_at="2026-06-01T12:00:00Z"),
                ]
            ],
            datetime(2026, 6, 1, 12, 0, tzinfo=UTC),
            id="reached-after-bound",
        ),
    ],
)
def test_list_jobs_pagination_stop_guards(
    monkeypatch: pytest.MonkeyPatch,
    pages: list[list[dict[str, Any]]],
    after_dt: datetime | None,
) -> None:
    """Terminate pagination cleanly when cursor lacks timestamps, stalls, repeats, or hits after bound."""
    monkeypatch.setattr("cdm_data_loaders.io.cts.client.MAX_LIST_JOBS_LIMIT", 2)
    monkeypatch.setattr("cdm_data_loaders.io.cts.models.MAX_LIST_JOBS_LIMIT", 2)
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        page = pages[min(calls - 1, len(pages) - 1)]
        return httpx.Response(200, json={"jobs": page})

    with CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=httpx.MockTransport(handler)) as client:
        results = client.list_jobs(CtsJobFilter(pipeline="uniprot", after=after_dt, limit=None))

    assert len(results) == 1
    assert results[0].pipeline_name == "uniprot"


@pytest.mark.parametrize(
    ("limit", "expected_ids"),
    [
        pytest.param(MULTI_STATE_LIMIT, ["job-new-error", "job-dup"], id="limited"),
        pytest.param(None, ["job-new-error", "job-dup", "job-old-complete"], id="unbounded"),
    ],
)
def test_list_jobs_merges_multiple_states_sorted_and_deduplicated(
    limit: int | None,
    expected_ids: list[str],
) -> None:
    """Query each requested state separately, deduplicate by job ID, sort newest-first, and apply limit."""
    seen_states: list[str | None] = []
    complete_jobs = [
        _job_preview_payload("job-old-complete", state="complete", updated_at="2026-06-01T10:00:00Z"),
        _job_preview_payload("job-dup", state="complete", updated_at="2026-06-01T13:00:00Z"),
    ]
    error_jobs = [
        _job_preview_payload("job-new-error", state="error", updated_at="2026-06-01T15:00:00Z"),
        _job_preview_payload("job-dup", state="error", updated_at="2026-06-01T13:00:00Z"),
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        state_param = request.url.params.get("state")
        seen_states.append(state_param)
        if state_param == "complete":
            return httpx.Response(200, json={"jobs": complete_jobs})
        if state_param == "error":
            return httpx.Response(200, json={"jobs": error_jobs})
        return httpx.Response(200, json={"jobs": []})

    with CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=httpx.MockTransport(handler)) as client:
        merged = client.list_jobs(CtsJobFilter(states=(CtsJobState.COMPLETE, CtsJobState.ERROR), limit=limit))

    assert seen_states == ["complete", "error"]
    assert [j.id for j in merged] == expected_ids


def test_list_jobs_retries_transient_5xx(monkeypatch: pytest.MonkeyPatch) -> None:
    """Retry GET /jobs on transient 503 responses and return empty list on recovery."""
    monkeypatch.setattr(time, "sleep", lambda _delay: None)
    attempts = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(503, text="unavailable")
        return httpx.Response(200, json={"jobs": []})

    with CtsClient(
        TEST_BEARER_HEADER_VAL,
        base_url=TEST_BASE_URL,
        max_retries=EXPECTED_RETRY_CALLS,
        transport=httpx.MockTransport(handler),
    ) as client:
        assert client.list_jobs() == []
    assert attempts == EXPECTED_RETRY_CALLS


def test_cts_client_submit_job_and_list_jobs_coerce_dict_payloads() -> None:
    """Coerce dict and bare string payloads into CtsJobSubmission and CtsJobFilter."""
    captured_posts: list[dict[str, Any]] = []
    captured_queries: list[dict[str, str]] = []
    sample_job = _job_preview_payload(
        "job-dict-1",
        args=["pipeline", "uniprot"],
        updated_at="2026-06-01T12:00:00Z",
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            captured_posts.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"job_id": "job-dict-1"})
        captured_queries.append(dict(request.url.params))
        return httpx.Response(200, json={"jobs": [sample_job]})

    submission_dict: dict[str, Any] = {
        "cluster": "kbase",
        "image": "ghcr.io/kbase/cdm-data-loaders:0.1.13",
        "input_files": ["cts/in/batch.xml.gz"],
        "output_dir": "cts/out/run1/",
    }
    filter_dict: dict[str, Any] = {
        "states": "complete",
        "pipeline": "uniprot",
        "after": "2026-06-01T00:00:00Z",
        "limit": "10",
    }

    with CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=httpx.MockTransport(handler)) as client:
        assert client.submit_job(submission_dict) == "job-dict-1"
        assert captured_posts[0]["input_files"] == ["cts/in/batch.xml.gz"]

        jobs = client.list_jobs(filter_dict)  # type: ignore[arg-type]
        assert [j.id for j in jobs] == ["job-dict-1"]
        assert captured_queries == [
            {"limit": str(MAX_LIST_JOBS_LIMIT), "state": "complete", "after": "2026-06-01T00:00:00Z"}
        ]


@pytest.mark.parametrize(
    ("submission_payload", "expected_input_files"),
    [
        pytest.param(
            CtsJobSubmission(
                cluster="kbase",
                image="ghcr.io/kbase/cdm-data-loaders:0.1.13",
                input_files=["cts/in/a.xml.gz", "cts/in/b.xml.gz"],
                output_dir="cts/out/run1/",
            ),
            ["cts/in/a.xml.gz", "cts/in/b.xml.gz"],
            id="submission-bare-strings",
        ),
        pytest.param(
            CtsJobSubmission(
                cluster="kbase",
                image="ghcr.io/kbase/cdm-data-loaders:0.1.13",
                input_files=[CtsS3File(file="cts/in/a.xml.gz")],
                output_dir="cts/out/run1/",
            ),
            ["cts/in/a.xml.gz"],
            id="submission-checksumless-s3-file",
        ),
        pytest.param(
            CtsJobSubmission(
                cluster="kbase",
                image="ghcr.io/kbase/cdm-data-loaders:0.1.13",
                input_files=[
                    CtsS3File(file="cts/in/a.xml.gz", crc64nvme=VALID_CRC),
                    "cts/in/b.xml.gz",
                ],
                output_dir="cts/out/run1/",
            ),
            [
                {"file": "cts/in/a.xml.gz", "crc64nvme": VALID_CRC},
                "cts/in/b.xml.gz",
            ],
            id="submission-mixed",
        ),
        pytest.param(
            {
                "cluster": "kbase",
                "image": "ghcr.io/kbase/cdm-data-loaders:0.1.13",
                "input_files": [{"file": "cts/in/a.xml.gz"}],
                "output_dir": "cts/out/run1/",
            },
            ["cts/in/a.xml.gz"],
            id="dict-checksumless-s3-file",
        ),
    ],
)
def test_submit_job_without_checksums(
    submission_payload: CtsJobSubmission | dict[str, Any],
    expected_input_files: list[str | dict[str, str]],
) -> None:
    """Submit jobs with bare S3 paths or checksum-less CtsS3File entries without sending crc64nvme."""
    captured_posts: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured_posts.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"job_id": "job-no-crc-1"})

    with CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=httpx.MockTransport(handler)) as client:
        assert client.submit_job(submission_payload) == "job-no-crc-1"

    assert len(captured_posts) == 1
    assert captured_posts[0]["input_files"] == expected_input_files


def _stream_coerced_log(client: CtsClient) -> bytes:
    """Invoke ``stream_container_log`` with whitespace-padded and string-typed arguments."""
    with client.stream_container_log("  job-99 ", "2", stderr="true", chunk_size="8") as chunks:  # type: ignore[arg-type]
        return b"".join(chunks)


@pytest.mark.parametrize(
    ("invoker", "expected_path", "expected_result"),
    [
        pytest.param(
            lambda c: c.get_job("  job-99  ")[0].id, "/services/cts/jobs/job-99", "job-99", id="get-job-strips-id"
        ),
        pytest.param(
            lambda c: c.get_job_status("  job-99  "),
            "/services/cts/jobs/job-99/status",
            {"id": "job-99", "state": "complete"},
            id="get-job-status-strips-id",
        ),
        pytest.param(
            lambda c: c.get_exit_codes("  job-99  "),
            "/services/cts/jobs/job-99/exit_codes",
            [0],
            id="get-exit-codes-strips-id",
        ),
        pytest.param(
            _stream_coerced_log,
            "/services/cts/jobs/job-99/log/2/stderr",
            b"log-bytes",
            id="stream-log-coerces-args",
        ),
        pytest.param(
            lambda c: c.get_container_log(" job-99 ", "2", stderr=1),  # type: ignore[arg-type]
            "/services/cts/jobs/job-99/log/2/stderr",
            b"log-bytes",
            id="get-log-coerces-args",
        ),
    ],
)
def test_cts_client_job_methods_coerce_valid_args(
    invoker: Callable[[CtsClient], object],
    expected_path: str,
    expected_result: object,
) -> None:
    """Strip job_id whitespace and coerce string/int log arguments across job query methods."""
    seen_paths: list[str] = []
    raw_job = _job_preview_payload("job-99", updated_at="2026-06-01T12:00:00Z")

    def handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.path)
        if request.url.path.endswith("/jobs/job-99/status"):
            return httpx.Response(200, json={"id": "job-99", "state": "complete"})
        if request.url.path.endswith("/jobs/job-99/exit_codes"):
            return httpx.Response(200, json={"exit_codes": [0]})
        if request.url.path.endswith("/log/2/stderr"):
            return httpx.Response(200, content=b"log-bytes")
        return httpx.Response(200, json=raw_job)

    with CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=httpx.MockTransport(handler)) as client:
        assert invoker(client) == expected_result

    assert seen_paths == [expected_path]


@pytest.mark.parametrize(
    ("invoker", "match"),
    [
        pytest.param(lambda c: c.submit_job({"cluster": "kbase"}), "Field required", id="invalid-submission-dict"),
        pytest.param(lambda c: c.submit_job(123), "valid dictionary", id="non-mapping-submission"),  # type: ignore[arg-type]
        pytest.param(
            lambda c: c.list_jobs({"after": "2026-06-01T00:00:00"}), "timezone info", id="invalid-filter-dict"
        ),  # type: ignore[arg-type]
        pytest.param(lambda c: c.get_job(""), "at least 1 character", id="get-job-empty"),
        pytest.param(lambda c: c.get_job("   "), "at least 1 character", id="get-job-blank"),
        pytest.param(lambda c: c.get_job_status(""), "at least 1 character", id="get-status-empty"),
        pytest.param(lambda c: c.get_job_status("   "), "at least 1 character", id="get-status-blank"),
        pytest.param(lambda c: c.get_exit_codes(""), "at least 1 character", id="get-exit-codes-empty"),
        pytest.param(lambda c: c.get_exit_codes("   "), "at least 1 character", id="get-exit-codes-blank"),
        pytest.param(lambda c: c.get_container_log(""), "at least 1 character", id="get-log-empty"),
        pytest.param(lambda c: c.get_container_log("   "), "at least 1 character", id="get-log-blank"),
        pytest.param(lambda c: c.stream_container_log("   "), "at least 1 character", id="stream-log-blank"),
        pytest.param(lambda c: c.get_container_log("job-99", -1), "greater than or equal to 0", id="neg-container"),
        pytest.param(lambda c: c.stream_container_log("job-99", 0, chunk_size=0), "greater than 0", id="zero-chunk"),
    ],
)
def test_cts_client_public_methods_reject_invalid_args(
    invoker: Callable[[CtsClient], object],
    match: str,
) -> None:
    """Reject malformed submissions/filters, blank job_id, negative container_num, and non-positive chunk_size."""
    transport = httpx.MockTransport(lambda _req: httpx.Response(200, json={}))
    with (
        CtsClient(TEST_BEARER_HEADER_VAL, base_url=TEST_BASE_URL, transport=transport) as client,
        pytest.raises(ValidationError, match=match),
    ):
        invoker(client)
