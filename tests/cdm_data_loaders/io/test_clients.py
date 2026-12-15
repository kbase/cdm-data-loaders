"""Tests for the FileDownloader and AsyncFileDownloader modules."""

import hashlib
import logging
from collections.abc import Callable
from pathlib import Path
from typing import BinaryIO, Final, Self
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from tenacity import Retrying

from cdm_data_loaders.io.core import (
    ChecksumMismatchError,
    DownloadCore,
    DownloadError,
    NonRetryableDownloadError,
)
from cdm_data_loaders.io.sync_client import FileDownloader, fetch_json
from tests.cdm_data_loaders.io._helpers import DownloaderAdapter

DOWNLOAD_URL: Final = "https://example.com/file.txt"


@pytest.fixture
def sample_content() -> bytes:
    """Generate some extremely interesting sample content."""
    return b"Hello world!"


@pytest.fixture
def sample_checksum(sample_content: bytes) -> str:
    """Generate a checksum for the sample content."""
    return hashlib.sha256(sample_content).hexdigest()


@pytest.mark.parametrize("save_loc", [Path("file.txt"), Path("path") / "to" / "file.txt"])
@pytest.mark.asyncio
async def test_download_to_file_system_success(
    save_loc: Path, tmp_path: Path, sample_content: bytes, sample_checksum: str, downloader_adapter: DownloaderAdapter
) -> None:
    """Simple happy path test of a successful download."""

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        return httpx.Response(
            200,
            content=sample_content,
        )

    downloader = downloader_adapter.make_downloader(handler)
    destination = tmp_path / save_loc

    result = await downloader_adapter.download(
        downloader,
        DOWNLOAD_URL,
        destination,
        expected_checksum=sample_checksum,
    )
    assert result == destination
    assert destination.is_file()
    assert destination.read_bytes() == sample_content


@pytest.mark.asyncio
async def test_chunked_streaming(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, downloader_adapter: DownloaderAdapter
) -> None:
    """Ensure that chunked downloads respect the configured chunk size."""
    content = b"a" * 10_000
    chunk_size = 1024
    written_sizes: list[int] = []
    real_open = Path.open

    class TrackingWriter:
        def __init__(self, fh: BinaryIO) -> None:
            self._fh = fh

        def write(self, data: bytes) -> int:
            written_sizes.append(len(data))
            return self._fh.write(data)

        def __enter__(self) -> Self:
            self._fh.__enter__()
            return self

        def __exit__(self, *args: object) -> None:
            self._fh.__exit__(*args)

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        return httpx.Response(200, content=content)

    downloader = downloader_adapter.make_downloader(handler, chunk_size=chunk_size)
    destination = tmp_path / "file.txt"

    def tracking_open(self: Path, mode: str = "r", *args: object, **kwargs: object) -> object:
        fh = real_open(self, mode, *args, **kwargs)  # type: ignore[call-overload]
        if self == destination and mode == "wb":
            return TrackingWriter(fh)
        return fh

    monkeypatch.setattr(Path, "open", tracking_open)
    await downloader_adapter.download(downloader, DOWNLOAD_URL, destination)

    assert destination.read_bytes() == content
    assert written_sizes == [chunk_size] * 9 + [len(content) - chunk_size * 9]


@pytest.mark.parametrize(
    ("status", "status_text", "error", "msg"),
    [
        (200, None, None, None),
        (302, "Found", DownloadError, "Server"),
        (304, None, None, None),
        (404, "Not Found", NonRetryableDownloadError, "Client"),
        (400, "Bad Request", NonRetryableDownloadError, "Client"),
        (503, "Service Unavailable", DownloadError, "Server"),
    ],
)
@pytest.mark.asyncio
async def test_download_validate_response(
    status: int,
    status_text: str | None,
    error: type[Exception] | None,
    msg: str | None,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    downloader_adapter: DownloaderAdapter,
) -> None:
    """Check that responses of various types emit the correct errors."""

    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(status)

    downloader = downloader_adapter.make_downloader(handler, max_attempts=1)
    destination = tmp_path / "file.txt"

    if error:
        with pytest.raises(error, match=f"{msg} error: {status} {status_text}"):
            await downloader_adapter.download(downloader, DOWNLOAD_URL, destination)

        last_log_msg = caplog.records[-1]
        assert last_log_msg.levelno == logging.ERROR
        assert (
            last_log_msg.getMessage()
            == f"{DOWNLOAD_URL}: {msg} error: {status} {status_text}; retry{' not ' if msg == 'Client' else ' '}possible"
        )
        return

    result = await downloader_adapter.download(
        downloader,
        DOWNLOAD_URL,
        destination,
    )
    last_log_msg = caplog.records[-1]
    assert last_log_msg.levelno == logging.INFO

    if status == 304:  # noqa: PLR2004
        assert result is None
        assert last_log_msg.getMessage().startswith(f"{DOWNLOAD_URL}: resource has not been modified")
    else:
        assert result == destination
        assert last_log_msg.getMessage() == f"{DOWNLOAD_URL}: download successful"


@pytest.mark.asyncio
async def test_extra_headers(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, downloader_adapter: DownloaderAdapter
) -> None:
    """Test that appropriate headers are added to a request.

    Also tests the 304 response, where a resource is not downloaded as it has not been modified.
    """
    extra_headers = {
        "If-Modified-Since": "Wed, 21 Oct 2015 07:28:00 GMT",
        "X-Sender": "my-user-name",
        "Some-Other-Header": "some value",
    }

    def handler(request: httpx.Request) -> httpx.Response:
        for header, val in extra_headers.items():
            assert request.headers[header] == val
        return httpx.Response(304)

    downloader = downloader_adapter.make_downloader(handler)

    result = await downloader_adapter.download(
        downloader,
        DOWNLOAD_URL,
        tmp_path / "file.txt",
        extra_headers=extra_headers,
    )

    assert result is None
    last_log_msg = caplog.records[-1]
    assert last_log_msg.levelno == logging.INFO
    assert last_log_msg.getMessage().startswith(f"{DOWNLOAD_URL}: resource has not been modified")


@pytest.mark.parametrize("checksum_fn", [None, *hashlib.algorithms_available, "crc64nvme"])
@pytest.mark.parametrize("content", [b"Hello, world!", b"a" * 256])
@pytest.mark.asyncio
async def test_checksum_success(
    tmp_path: Path,
    content: bytes,
    checksum_fn: str | None,
    caplog: pytest.LogCaptureFixture,
    downloader_adapter: DownloaderAdapter,
) -> None:
    """Test that a correct checksum does not throw an error."""
    checksum_fn_used = checksum_fn or "sha256"
    if checksum_fn_used.startswith("shake") or checksum_fn_used == "crc64nvme":
        pytest.skip("shake and crc64nvme algorithms not supported")

    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=content)

    downloader = downloader_adapter.make_downloader(handler, chunk_size=16)
    destination = tmp_path / "file.txt"

    hl = hashlib.new(checksum_fn_used)
    hl.update(content)
    expected_checksum = hl.hexdigest()

    result = await downloader_adapter.download(
        downloader, DOWNLOAD_URL, destination, expected_checksum=expected_checksum, checksum_fn=checksum_fn
    )
    assert result == destination
    assert destination.read_bytes() == content
    assert f"{DOWNLOAD_URL}: {checksum_fn_used} checksum matches" in [m.getMessage() for m in caplog.records]


@pytest.mark.parametrize("checksum_fn", ["shake128", " shake256", "shake-n-vac", "CRC64NVME", "crc64nvme"])
@pytest.mark.asyncio
async def test_checksum_invalid_downloader(
    checksum_fn: str, tmp_path: Path, downloader_adapter: DownloaderAdapter
) -> None:
    """Ensure that invalid checksums throw an error."""
    downloader = downloader_adapter.make_downloader(lambda _: httpx.Response(200))
    with pytest.raises(ValueError, match=f"Hashing algorithm {checksum_fn.lower()} not supported"):
        await downloader_adapter.download(downloader, DOWNLOAD_URL, tmp_path, checksum_fn=checksum_fn)


@pytest.mark.asyncio
async def test_checksum_mismatch(tmp_path: Path, sample_content: bytes, downloader_adapter: DownloaderAdapter) -> None:
    """Test checksum mismatch raises ChecksumMismatchError."""

    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=sample_content)

    downloader = downloader_adapter.make_downloader(handler)
    destination = tmp_path / "file.txt"

    with pytest.raises(ChecksumMismatchError, match=r"SHA256 mismatch for .*: expected some_checksum_or_other, got "):
        await downloader_adapter.download(
            downloader,
            DOWNLOAD_URL,
            destination,
            expected_checksum="some_checksum_or_other",
        )
    # N.b. file still exists, even though checksum validation failed.
    assert destination.read_bytes() == sample_content


@patch("tenacity.nap.time.sleep", MagicMock())
@patch("asyncio.sleep", AsyncMock())
@pytest.mark.parametrize("max_attempts", range(1, 5))
@pytest.mark.parametrize("response_type", ["error", "timeout"])
@pytest.mark.asyncio
async def test_timeout_and_server_error_retries(
    tmp_path: Path,
    sample_content: bytes,
    max_attempts: int,
    response_type: str,
    caplog: pytest.LogCaptureFixture,
    downloader_adapter: DownloaderAdapter,
) -> None:
    """Test retry functionality with different numbers of retries. Server errors are retried."""
    calls = {"n": 0}
    # the attempt where the download will succeed
    successful_attempt = 3

    def handler_503(_: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] < successful_attempt:
            return httpx.Response(503)
        return httpx.Response(200, content=sample_content)

    def handler_timeout(_: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] < successful_attempt:
            msg = "Connection has timed out"
            raise httpx.ConnectTimeout(msg)
        return httpx.Response(200, content=sample_content)

    downloader = downloader_adapter.make_downloader(
        handler_503 if response_type == "error" else handler_timeout, max_attempts=max_attempts
    )
    destination = tmp_path / "file.txt"

    if max_attempts < successful_attempt:
        expected_match = (
            "Server error: 503 Service Unavailable" if response_type == "error" else "Connection has timed out"
        )
        with pytest.raises(DownloadError, match=expected_match):
            await downloader_adapter.download(
                downloader,
                DOWNLOAD_URL,
                tmp_path / "file.txt",
            )
        assert calls["n"] == max_attempts
    else:
        # successful download
        result = await downloader_adapter.download(downloader, DOWNLOAD_URL, destination)
        assert result == destination
        assert calls["n"] == successful_attempt

    # check the logs: we should have messages for each error/timeout until the successful download
    retry_possible_msgs = [r for r in caplog.records if r.getMessage().endswith("retry possible")]
    before_sleep_msgs = [
        r for r in caplog.records if r.levelno == logging.WARNING and r.getMessage().startswith("Retrying ")
    ]
    if max_attempts < successful_attempt:
        assert len(retry_possible_msgs) == max_attempts
        assert len(before_sleep_msgs) == max_attempts - 1
    else:
        assert len(retry_possible_msgs) == successful_attempt - 1
        assert len(before_sleep_msgs) == successful_attempt - 1


@patch("tenacity.nap.time.sleep", MagicMock())
@patch("asyncio.sleep", AsyncMock())
@pytest.mark.parametrize("max_attempts", range(1, 5))
@pytest.mark.asyncio
async def test_client_error_retries(
    tmp_path: Path, sample_content: bytes, max_attempts: int, downloader_adapter: DownloaderAdapter
) -> None:
    """Test retry functionality with different numbers of retries. Client errors are not retried."""
    calls = {"n": 0}
    # the attempt where the download will succeed
    successful_attempt = 3

    def handler(_: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] < successful_attempt:
            return httpx.Response(404)
        return httpx.Response(200, content=sample_content)

    downloader = downloader_adapter.make_downloader(handler, max_attempts=max_attempts)

    with pytest.raises(NonRetryableDownloadError, match="Client error: 404 Not Found"):
        await downloader_adapter.download(
            downloader,
            DOWNLOAD_URL,
            tmp_path / "file.txt",
        )
    # there will only ever be one retry
    assert calls["n"] == 1


@patch("tenacity.nap.time.sleep", MagicMock())
@pytest.mark.parametrize(
    "failure_kind",
    [
        pytest.param("503", id="server-503"),
        pytest.param("timeout", id="connect-timeout"),
    ],
)
def test_file_downloader_fetch_json_retries_transient_errors(failure_kind: str) -> None:
    """Retry transient 5xx and timeout failures in FileDownloader.fetch_json and return decoded JSON."""
    attempts = 0
    expected_calls = 2

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        assert request.headers["accept"] == "application/json"
        if attempts == 1:
            if failure_kind == "503":
                return httpx.Response(503)
            err = "timeout"
            raise httpx.ConnectTimeout(err)
        return httpx.Response(200, json={"data": {"id": "r6gcp"}})

    downloader = FileDownloader(httpx.Client(transport=httpx.MockTransport(handler)), max_attempts=3)
    payload = downloader.fetch_json(DOWNLOAD_URL, extra_headers={"accept": "application/json"})
    assert payload == {"data": {"id": "r6gcp"}}
    assert attempts == expected_calls


def test_file_downloader_fetch_json_fails_fast_on_404() -> None:
    """Raise NonRetryableDownloadError on 404 without retrying."""
    attempts = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(404)

    downloader = FileDownloader(httpx.Client(transport=httpx.MockTransport(handler)), max_attempts=3)
    with pytest.raises(NonRetryableDownloadError, match="Client error: 404 Not Found"):
        downloader.fetch_json(DOWNLOAD_URL)
    assert attempts == 1


def test_module_fetch_json_applies_timeout_and_headers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Construct a managed httpx.Client with custom timeout and return the JSON payload."""
    captured_timeout: list[httpx.Timeout] = []

    class FakeClient(httpx.Client):
        def __init__(self, **kwargs: object) -> None:
            timeout = kwargs.get("timeout")
            if isinstance(timeout, httpx.Timeout):
                captured_timeout.append(timeout)
            super().__init__(
                transport=httpx.MockTransport(
                    lambda req: httpx.Response(200, json={"accept": req.headers.get("accept")})
                )
            )

    monkeypatch.setattr("cdm_data_loaders.io.sync_client.httpx.Client", FakeClient)
    custom_timeout = 12.5
    result = fetch_json(DOWNLOAD_URL, timeout=custom_timeout, extra_headers={"accept": "application/json"})
    assert result == {"accept": "application/json"}
    assert captured_timeout == [httpx.Timeout(custom_timeout)]


@pytest.mark.parametrize(
    ("exc_factory", "should_retry"),
    [
        pytest.param(lambda: ValueError("transient"), True, id="retries-listed-exception"),
        pytest.param(lambda: RuntimeError("fatal"), False, id="fails-fast-on-unlisted-exception"),
    ],
)
def test_download_core_retry_kwargs_honors_custom_retry_exceptions(
    exc_factory: Callable[[], BaseException],
    *,
    should_retry: bool,
) -> None:
    """Retry only exceptions specified in retry_exceptions when building tenacity kwargs."""
    max_attempts = 3
    expected_retried_calls = 2
    retrying = Retrying(
        **DownloadCore.retry_kwargs(
            max_attempts,
            0.0,
            0.0,
            logging.getLogger(__name__),
            retry_exceptions=(ValueError,),
        )
    )
    calls = 0

    def flaky() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise exc_factory()
        return "ok"

    if should_retry:
        assert retrying(flaky) == "ok"
        assert calls == expected_retried_calls
    else:
        with pytest.raises(RuntimeError, match="fatal"):
            retrying(flaky)
        assert calls == 1
