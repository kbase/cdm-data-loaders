"""Utilities for s3 interaction."""

import io
import itertools
import shutil
from collections.abc import Buffer, Callable, Generator
from contextlib import contextmanager
from http import HTTPStatus
from logging import Logger, getLogger
from pathlib import Path
from typing import IO, Any, Final, TypedDict, Unpack

from botocore.exceptions import ClientError
from frozendict import frozendict

from cdm_data_loaders.io.s3 import client
from cdm_data_loaders.io.s3.transfer_config import build_transfer_config
from cdm_data_loaders.utils.progress import SynchronizedCallback, make_progress_bar
from cdm_data_loaders.utils.urls import split_s3_path

DEFAULT_EXTRA_ARGS: Final[frozendict[str, str]] = frozendict({"ChecksumAlgorithm": "CRC64NVME"})

SUCCESS_RESPONSE: Final[int] = 200

S3_MAX_COPY_OBJECT_SIZE: Final[int] = 5 * 1024**3

NOT_FOUND_ERROR_CODES: Final[frozenset[str]] = frozenset({"404", "NoSuchKey", "NotFound", "NoSuchBucket"})

logger: Logger = getLogger(__name__)


class UploadFileobjOptions(TypedDict, total=False):
    """Keyword options for ``upload_fileobj``."""

    file_path: Path | None
    file_size: int | None
    user_metadata: dict[str, str] | None
    transfer_config_kwargs: dict[str, Any] | None
    skip_if_exists: bool
    show_progress: bool


class UploadFileOptions(TypedDict, total=False):
    """Keyword options for ``upload_file``."""

    user_metadata: dict[str, str] | None
    transfer_config_kwargs: dict[str, Any] | None
    skip_if_exists: bool
    show_progress: bool


class UploadDirOptions(TypedDict, total=False):
    """Keyword options for ``upload_dir_files``."""

    show_progress: bool
    delete_source: bool
    upload_fn: Callable[..., bool] | None


def _s3_client_and_key(s3_path: str, *, allow_bucket_only: bool = False) -> tuple[Any, str, str]:
    """Return ``(s3_client, bucket, key)`` for ``s3_path``.

    :param str s3_path: S3 path string including bucket name.
    :param bool allow_bucket_only: Whether a bucket-only path is permitted.
    :return tuple[Any, str, str]: Tuple of ``(s3_client, bucket, key)``.
    """
    bucket, key = split_s3_path(s3_path, allow_bucket_only=allow_bucket_only)
    return client.get_s3_client(), bucket, key


def is_not_found_client_error(exc: ClientError) -> bool:
    """Return ``True`` when ``exc`` represents an S3 object-or-bucket not-found error.

    :param ClientError exc: botocore ``ClientError`` raised by an S3 operation
    :return bool: ``True`` if the error code is in ``NOT_FOUND_ERROR_CODES`` or HTTP status is 404
    """
    error_code = exc.response.get("Error", {}).get("Code")
    status_code = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return error_code in NOT_FOUND_ERROR_CODES or status_code == HTTPStatus.NOT_FOUND


@contextmanager
def _suppress_not_found(s3_path: str, error_prefix: str) -> Generator[None]:
    """Suppress S3 not-found ``ClientError``s and log all other exceptions before re-raising.

    :param str s3_path: S3 path string for diagnostic logging.
    :param str error_prefix: Prefix message included in exception logs.
    :raises <bare>: if the handled exception cannot be processed
    """
    try:
        yield
    except ClientError as exc:
        if not is_not_found_client_error(exc):
            logger.exception("%s: %s", error_prefix, s3_path)
            raise
    except Exception:
        logger.exception("%s: %s", error_prefix, s3_path)
        raise


def list_objects(
    s3_path: str,
    *,
    max_keys: int = 1000,
    allow_bucket_only: bool = False,
) -> list[dict[str, Any]]:
    """List the remote paths that start with ``s3_path``.

    Note: since s3 paths are basically cosmetic, this function returns all paths that start with
    ``s3_path`` minus the bucket name.

    Retrieves all objects under the given prefix; collects all pages of results if there are more than
    1000 files (the max retrievable per `list_objects_v2` query) present.

    :param str s3_path: directory to be listed, including the bucket name
    :param int max_keys: maximum number of keys to return. boto3 defaults to 1000 records max.
    :param bool allow_bucket_only: allow listing an entire bucket when ``s3_path`` has no key prefix
    :return list[dict[str, Any]]: list of object metadata dicts in the directory
    """
    s3, bucket, key = _s3_client_and_key(s3_path, allow_bucket_only=allow_bucket_only)
    paginator = s3.get_paginator("list_objects_v2")
    page_iterator = paginator.paginate(Bucket=bucket, Prefix=key or "", MaxKeys=max_keys)

    contents = []
    for page in page_iterator:
        contents.extend(page.get("Contents", []))

    return contents


def head_object(s3_path: str) -> dict[str, Any]:
    """Check whether an object exists on s3.

    :param str s3_path: path to the object on s3, including the bucket name
    :return dict[str, Any]: response from the head_object request
    """
    s3, bucket, key = _s3_client_and_key(s3_path)
    return s3.head_object(Bucket=bucket, Key=key, ChecksumMode="ENABLED")  # type: ignore[call-arg]


def get_existing_object_info(s3_path: str) -> dict[str, Any] | None:
    """Fetch metadata for an object in S3 if it exists.

    :param str s3_path: path to the object on S3, including the bucket name
    :raises ClientError: for any S3 error other than object/bucket not found
    :return dict[str, Any] | None: metadata for the object, or ``None`` if no object exists at ``s3_path``
    """
    with _suppress_not_found(s3_path, "Error checking for existing object"):
        return head_object(s3_path)
    return None


def object_exists(s3_path: str) -> bool:
    """Check whether an object exists on s3.

    :param str s3_path: path to the object on s3, including the bucket name
    :return bool: True if the object exists, False otherwise
    """
    return get_existing_object_info(s3_path) is not None


def get_object_bytes(s3_path: str) -> bytes:
    """Fetch an S3 object and return its raw byte payload.

    :param str s3_path: path to the object on S3, including the bucket name
    :return bytes: object payload bytes
    """
    s3 = client.get_s3_client()
    bucket, key = split_s3_path(s3_path)
    resp = s3.get_object(Bucket=bucket, Key=key, ChecksumMode="ENABLED")  # type: ignore[call-arg]
    return resp["Body"].read()


def get_object_bytes_if_exists(s3_path: str) -> bytes | None:
    """Fetch an S3 object's byte payload, returning ``None`` when the object is absent.

    :param str s3_path: path to the object on S3, including the bucket name
    :raises ClientError: for any S3 error other than object/bucket not found
    :return bytes | None: object payload bytes, or ``None`` if not found
    """
    with _suppress_not_found(s3_path, "Error reading object"):
        return get_object_bytes(s3_path)
    return None


def get_object_crc64nvme(s3_path: str) -> str | None:
    """Return the ``ChecksumCRC64NVME`` digest of ``s3_path`` or ``None`` if absent.

    :param str s3_path: S3 path including the bucket name
    :return str | None: base64-encoded CRC64NVME digest, or ``None`` when the object or checksum is absent
    """
    info = get_existing_object_info(s3_path)
    if info is None:
        return None
    checksum = info.get("ChecksumCRC64NVME")
    return str(checksum) if checksum else None


def copy_and_verify_object(
    source_s3_path: str,
    dest_s3_path: str,
    *,
    expected_crc64nvme: str | None = None,
) -> str:
    """Server-side copy ``source_s3_path`` to ``dest_s3_path`` and verify ``ChecksumCRC64NVME``.

    :param str source_s3_path: source S3 path including the bucket name
    :param str dest_s3_path: destination S3 path including the bucket name
    :param str | None expected_crc64nvme: optional expected CRC64NVME digest; defaults to source object's checksum
    :return str: verified destination ``ChecksumCRC64NVME`` digest
    :raises RuntimeError: if S3 copy fails or the copied object lacks ``ChecksumCRC64NVME``
    :raises ValueError: if the destination checksum differs from ``expected``
    """
    expected = expected_crc64nvme if expected_crc64nvme is not None else get_object_crc64nvme(source_s3_path)
    copy_object(source_s3_path, dest_s3_path)
    dest_crc = get_object_crc64nvme(dest_s3_path)
    if dest_crc is None:
        msg = f"Copied object {dest_s3_path} is missing ChecksumCRC64NVME"
        raise RuntimeError(msg)
    if expected is not None and dest_crc != expected:
        msg = f"CRC64NVME mismatch copying {source_s3_path} to {dest_s3_path}: expected {expected}, got {dest_crc}"
        raise ValueError(msg)
    return dest_crc


def copy_and_verify_object_if_changed(
    source_s3_path: str,
    dest_s3_path: str,
    *,
    expected_crc64nvme: str | None = None,
) -> tuple[str, bool]:
    """Copy ``source_s3_path`` to ``dest_s3_path`` unless destination already has matching ``CRC64NVME``.

    :param str source_s3_path: source S3 path including the bucket name
    :param str dest_s3_path: destination S3 path including the bucket name
    :param str | None expected_crc64nvme: optional expected CRC64NVME digest; defaults to source object's checksum
    :return tuple[str, bool]: ``(verified_crc64nvme, copied)`` where ``copied`` is ``False`` when skipped
    """
    expected = expected_crc64nvme if expected_crc64nvme is not None else get_object_crc64nvme(source_s3_path)
    if expected is not None and get_object_crc64nvme(dest_s3_path) == expected:
        return expected, False
    return copy_and_verify_object(source_s3_path, dest_s3_path, expected_crc64nvme=expected), True


def read_object_range(s3_path: str, start: int, end_inclusive: int) -> bytes:
    """Read an inclusive byte range ``[start, end_inclusive]`` from ``s3_path``.

    :param str s3_path: S3 path including the bucket name
    :param int start: zero-based inclusive start byte offset
    :param int end_inclusive: zero-based inclusive end byte offset
    :return bytes: requested byte slice
    :raises ValueError: if ``start < 0`` or ``end_inclusive < start``
    """
    if start < 0 or end_inclusive < start:
        msg = f"Invalid byte range [{start}, {end_inclusive}] for {s3_path}"
        raise ValueError(msg)
    s3, bucket, key = _s3_client_and_key(s3_path)
    resp = s3.get_object(Bucket=bucket, Key=key, Range=f"bytes={start}-{end_inclusive}")
    return resp["Body"].read()


class S3RangeReader(io.RawIOBase):
    """Seekable binary reader over an S3 object using HTTP byte-range GET requests."""

    def __init__(self, s3_path: str, object_size: int | None = None) -> None:
        """Initialize a range reader for ``s3_path``, resolving object size via ``head_object`` when omitted.

        :param str s3_path: S3 path including the bucket name
        :param int | None object_size: optional known object size in bytes
        :raises ValueError: if the resolved object size is negative
        """
        resolved_size = object_size if object_size is not None else int(head_object(s3_path)["ContentLength"])
        if resolved_size < 0:
            msg = f"object_size must be non-negative, got {resolved_size}"
            raise ValueError(msg)
        self._s3_path = s3_path
        self._size = resolved_size
        self._pos = 0

    def readable(self) -> bool:
        """Return ``True`` because this stream supports reading."""
        return True

    def seekable(self) -> bool:
        """Return ``True`` because this stream supports seeking."""
        return True

    def tell(self) -> int:
        """Return the current byte offset within the S3 object."""
        return self._pos

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        """Move the stream position according to ``offset`` and ``whence``.

        :param int offset: relative or absolute byte offset
        :param int whence: ``SEEK_SET``, ``SEEK_CUR``, or ``SEEK_END``
        :return int: updated non-negative byte offset
        :raises ValueError: if ``whence`` is invalid or resulting position is negative
        """
        if whence == io.SEEK_SET:
            target = offset
        elif whence == io.SEEK_CUR:
            target = self._pos + offset
        elif whence == io.SEEK_END:
            target = self._size + offset
        else:
            msg = f"Unsupported whence value: {whence}"
            raise ValueError(msg)
        if target < 0:
            msg = f"Negative seek position: {target}"
            raise ValueError(msg)
        self._pos = target
        return self._pos

    def readinto(self, buffer: Buffer) -> int:
        """Read up to ``len(buffer)`` bytes from the current position via S3 range GET.

        :param Buffer buffer: writable buffer object
        :return int: number of bytes read
        """
        view = memoryview(buffer)
        if self._pos >= self._size or len(view) == 0:
            return 0
        end_inclusive = min(self._pos + len(view), self._size) - 1
        chunk = read_object_range(self._s3_path, self._pos, end_inclusive)
        count = len(chunk)
        view[:count] = chunk
        self._pos += count
        return count


def put_object_bytes(
    data: bytes,
    s3_path: str,
    *,
    content_type: str | None = None,
    user_metadata: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Upload an in-memory byte payload to S3 with default CRC64NVME checksum settings.

    :param bytes data: payload bytes to upload
    :param str s3_path: destination S3 path including the bucket name
    :param str | None content_type: optional MIME content type (for example, ``"application/json"``)
    :param dict[str, str] | None user_metadata: optional S3 user metadata dictionary
    :return dict[str, Any]: S3 ``put_object`` response dictionary
    """
    s3 = client.get_s3_client()
    bucket, key = split_s3_path(s3_path)
    put_kwargs: dict[str, Any] = {
        "Bucket": bucket,
        "Key": key,
        "Body": data,
        **DEFAULT_EXTRA_ARGS,
    }
    if content_type is not None:
        put_kwargs["ContentType"] = content_type
    if user_metadata is not None:
        put_kwargs["Metadata"] = user_metadata
    return s3.put_object(**put_kwargs)


def upload_fileobj(
    fileobj: IO[bytes],
    s3_path: str,
    **options: Unpack[UploadFileobjOptions],
) -> bool:
    """Upload data from a binary file-like object to S3.

    Can be used for file uploads via the :func:`upload_file` interface
    or directly for binary data, e.g. data streamed via FTP/HTTP.

    :param IO[bytes] fileobj: a binary-mode file-like object supporting ``read()``
    :param str s3_path: s3 destination path, including the bucket name
    :param options: optional keyword settings (``file_path``, ``file_size``, ``user_metadata``,
    :param Unpack[UploadFileobjOptions] options: optional keyword settings (``file_path``, ``file_size``, ``user_metadata``,
    :return bool: True if the upload succeeded, else False
    """
    file_path = options.get("file_path")
    file_size = options.get("file_size", 0)
    user_metadata = options.get("user_metadata")
    transfer_config_kwargs = options.get("transfer_config_kwargs")
    skip_if_exists = options.get("skip_if_exists", False)
    show_progress = options.get("show_progress", True)
    s3, bucket, key = _s3_client_and_key(s3_path)

    if skip_if_exists:
        logger.debug("To be implemented")

    transfer_config = build_transfer_config(file_size or 0, **(transfer_config_kwargs or {}))
    extra_args: dict[str, Any] = {**DEFAULT_EXTRA_ARGS}
    if file_size is None or file_size >= transfer_config.multipart_threshold:
        extra_args["ChecksumType"] = "FULL_OBJECT"
    if user_metadata is not None:
        extra_args["Metadata"] = user_metadata

    upload_args = {
        "Fileobj": fileobj,
        "Bucket": bucket,
        "Key": key,
        "ExtraArgs": extra_args,
        "Config": transfer_config,
    }

    if file_path:
        logger.debug("uploading %s to %s", str(file_path), s3_path)
    else:
        logger.debug("uploading fileobj to %s", s3_path)
    try:
        with make_progress_bar(total=file_size, desc=s3_path, disable=not show_progress) as pbar:
            s3.upload_fileobj(
                **upload_args,
                Callback=SynchronizedCallback(pbar.update),
            )
    except Exception:
        logger.exception("Error uploading to s3")
        return False
    return True


def upload_file(
    local_file_path: Path | str,
    destination_dir: str,
    object_name: str | None = None,
    **options: Unpack[UploadFileOptions],
) -> bool:
    """Upload a local file to an S3 bucket.

    Internally opens the file and delegates to :func:`upload_fileobj`.

    :param Path | str local_file_path: File to upload
    :param str destination_dir: path to the destination directory on s3, including the bucket name and EXCLUDING the file name
    :param str | None object_name: S3 object name. If not specified, the name of the file from local_file_path is used.
    :param options: optional keyword settings (``user_metadata``, ``transfer_config_kwargs``,
    :param Unpack[UploadFileOptions] options: optional keyword settings (``user_metadata``, ``transfer_config_kwargs``,
    :return bool: True if file was uploaded, else False
    :raises ValueError: if not destination_dir
    """
    if not local_file_path:
        err_msg = "No local file path specified"
        raise ValueError(err_msg)

    if isinstance(local_file_path, str):
        local_file_path = Path(local_file_path)

    if not object_name:
        object_name = local_file_path.name
    if not object_name:
        msg = "No object_name supplied for the upload"
        raise ValueError(msg)

    if not destination_dir:
        msg = "No destination directory supplied for the file"
        raise ValueError(msg)

    s3_path = f"{destination_dir.removesuffix('/')}/{object_name}"

    with local_file_path.open(mode="rb") as fh:
        return upload_fileobj(
            fh,
            s3_path,
            file_path=local_file_path,
            file_size=local_file_path.stat().st_size,
            user_metadata=options.get("user_metadata"),
            transfer_config_kwargs=options.get("transfer_config_kwargs"),
            skip_if_exists=options.get("skip_if_exists", False),
            show_progress=options.get("show_progress", True),
        )


def upload_dir_files(
    local_dir: Path | str,
    destination_dir: str,
    file_glob: str | None = None,
    **options: Unpack[UploadDirOptions],
) -> tuple[int, bool]:
    """Upload files under ``local_dir`` to ``destination_dir`` and return ``(uploaded_count, all_successful)``.

    :param Path | str local_dir: local directory to upload
    :param str destination_dir: remote directory to upload to, including the bucket name
    :param str | None file_glob: glob for selecting files to upload (defaults to ``"**/*"``)
    :param Unpack[UploadDirOptions] options: optional keyword settings (``show_progress``, ``delete_source``, ``upload_fn``)
    :return tuple[int, bool]: tuple of ``(uploaded_count, all_successful)``
    :raises ValueError: if not destination_dir
    """
    show_progress = options.get("show_progress", True)
    delete_source = options.get("delete_source", False)
    upload_fn = options.get("upload_fn")
    if not local_dir:
        msg = "No source directory supplied for the upload"
        raise ValueError(msg)

    if not destination_dir:
        msg = "No destination directory supplied for the upload"
        raise ValueError(msg)

    if not file_glob:
        file_glob = "**/*"

    if isinstance(local_dir, str):
        local_dir = Path(local_dir)

    uploader = upload_fn or upload_file
    uploaded_count = 0
    all_successful = True
    for path in sorted(local_dir.glob(file_glob)):
        if path.is_dir():
            continue
        object_name = str(path.relative_to(local_dir))
        success = uploader(path, destination_dir, object_name=object_name, show_progress=show_progress)
        if success:
            uploaded_count += 1
        else:
            all_successful = False
            logger.warning("Failed to upload %s to %s/%s", path, destination_dir, object_name)
        if delete_source:
            path.unlink()

    if delete_source:
        shutil.rmtree(local_dir, ignore_errors=True)

    return uploaded_count, all_successful


def upload_dir(
    local_dir: Path | str,
    destination_dir: str,
    file_glob: str | None = None,
    *,
    show_progress: bool = True,
    delete_source: bool = False,
) -> bool:
    """Upload a directory to an s3 bucket.

        If file_glob is not set, it will default to "**/*", i.e. any path with at least
        one segment (recursive listing of all paths from the current directory).

        Wildcards:
        ** (entire segment)
            Matches any number of file or directory segments, including zero.
            "assets/**" matches any path starting with "assets/", including "assets/"

        * (entire segment)
            Matches one file or directory segment.
            "assets/*" matches any file or directory under "assets/" but none of the children

        **/* (two segments)
            Matches any path with at least one segment
            "assets/**/*" matches any file or directory under "assets/" but not "assets/" itself

        * (part of a segment)
            Matches any number of non-separator characters, including zero.
            "file*.txt" would match "file.txt", "file_type.txt", "file12345.txt", but not "file/b.txt"

        ? (part of a segment)
            Matches one non-separator character.
            "file?.txt" would match "filea.txt" or "file1.txt"

    [seq]
        Matches one character in seq, where seq is a sequence of characters. Range expressions are supported; for example, [a-z] matches any lowercase ASCII letter. Multiple ranges can be combined: [a-zA-Z0-9_] matches any ASCII letter, digit, or underscore.

    [!seq]
        Matches one character not in seq, where seq follows the same rules as above.

    For a literal match, wrap the meta-characters in brackets. For example, "[?]" matches the character "?".

    :param Path | str local_dir: local directory to upload
    :param str destination_dir: remote directory to upload to, including the bucket name
    :param str | None file_glob: glob for selecting files to upload
    :param bool show_progress: whether to display a tqdm progress bar during each upload
    :param bool delete_source: whether to delete each file after uploading and remove ``local_dir`` on completion
    :return bool: True or False, depending on the result of the uploads
    """
    _, all_successful = upload_dir_files(
        local_dir,
        destination_dir,
        file_glob=file_glob,
        show_progress=show_progress,
        delete_source=delete_source,
    )
    return all_successful


def download_file(
    s3_path: str,
    local_file_path: str | Path,
    transfer_config_kwargs: dict[str, Any] | None = None,
    *,
    show_progress: bool = True,
) -> None:
    """Download an object from s3.

    WARNING: will overwrite existing files but will not overwrite a file whilst trying to make a directory

    Will attempt to create the local directory if it does not exist.

    :param str s3_path: path to the file on s3, including the bucket name
    :param str | Path local_file_path: local path (including file name) to save the downloaded file to
    :param dict[str, Any] | None transfer_config_kwargs: keyword arguments for configuring the S3 transfer
    :param bool, optional show_progress: whether to display a tqdm progress bar during upload, defaults to True
    :raises FileNotFoundError: if existing is None
    :raises <bare>: if the handled exception cannot be processed
    """
    local_file_path = Path(local_file_path)
    # check whether the parent directory exists
    parent_dir = local_file_path.parent
    if not parent_dir.is_dir():
        try:
            parent_dir.mkdir(parents=True, exist_ok=False)
        except Exception:
            logger.exception("Could not save s3 file to %s", local_file_path)
            raise

    s3, bucket, key = _s3_client_and_key(s3_path)

    download_args = {
        "Filename": str(local_file_path),
        "Bucket": bucket,
        "Key": key,
        "ExtraArgs": {"ChecksumMode": "ENABLED"},
    }

    # Get the object size
    existing = get_existing_object_info(s3_path)
    if existing is None:
        msg = f"File not found: {s3_path}"
        raise FileNotFoundError(msg)
    object_size = existing.get("ContentLength", 0)
    download_args["Config"] = build_transfer_config(object_size, **(transfer_config_kwargs or {}))

    with make_progress_bar(total=object_size, desc=str(local_file_path), disable=not show_progress) as pbar:
        s3.download_file(
            **download_args,
            Callback=SynchronizedCallback(pbar.update),
        )


def copy_object(
    current_s3_path: str,
    new_s3_path: str,
) -> None:
    """Copy an object from one place to another, inheriting the source user metadata.

    Objects up to ``S3_MAX_COPY_OBJECT_SIZE`` (5 GiB) use a single server-side ``CopyObject``
    call, which computes the ``CRC64NVME`` checksum on the server. Multipart copies
    (``UploadPartCopy``) are never used: the client cannot supply per-part checksums for
    copied parts, and S3-compatible stores such as MinIO reject them with
    ``InvalidArgument (checksum missing, want "CRC64NVME", got "")``.

    Larger objects are streamed from the source and re-uploaded with ``upload_fileobj``,
    which computes ``CRC64NVME`` client-side (``ChecksumType="FULL_OBJECT"``) and carries
    over the source user metadata and ``ContentType``.

    Server-side copies set ``MetadataDirective="COPY"`` (matching ``aws s3 cp --copy-props metadata-directive``)
    so user metadata is preserved on S3-compatible stores such as MinIO without invoking tagging APIs.

    Errors (e.g, buckets or keys not existing, wrong credentials, etc.) are passed
    directly to the user without being caught.

    :param str current_s3_path: path to the file on s3, including the bucket name
    :param str new_s3_path: the desired new file path on s3, including the bucket name
    :return None: returns None on successful copy
    """
    s3, current_s3_bucket, current_s3_key = _s3_client_and_key(current_s3_path)
    (new_s3_bucket, new_s3_key) = split_s3_path(new_s3_path)

    object_size = int(head_object(current_s3_path)["ContentLength"])

    if object_size <= S3_MAX_COPY_OBJECT_SIZE:
        s3.copy_object(
            CopySource={"Bucket": current_s3_bucket, "Key": current_s3_key},
            Bucket=new_s3_bucket,
            Key=new_s3_key,
            MetadataDirective="COPY",
            **DEFAULT_EXTRA_ARGS,
        )
        return

    source = s3.get_object(Bucket=current_s3_bucket, Key=current_s3_key)
    extra_args: dict[str, Any] = {
        **DEFAULT_EXTRA_ARGS,
        "ChecksumType": "FULL_OBJECT",
        "Metadata": source.get("Metadata", {}),
    }
    if source.get("ContentType"):
        extra_args["ContentType"] = source["ContentType"]
    with source["Body"] as body:
        s3.upload_fileobj(
            Fileobj=body,
            Bucket=new_s3_bucket,
            Key=new_s3_key,
            ExtraArgs=extra_args,
            Config=build_transfer_config(object_size),
        )


def copy_directory(current_s3_path: str, new_s3_path: str) -> tuple[dict[str, str], dict[str, Any]]:
    """Copy all objects under a given S3 prefix to a new prefix.

    Preserves the relative key structure under the source prefix. For example,
    copying s3://my-bucket/foo/ to s3://my-bucket/bar/ will copy
    s3://my-bucket/foo/a/b.txt -> s3://my-bucket/bar/a/b.txt

    If the source bucket does not exist, a NoSuchBucket error will be thrown.

    :param str current_s3_path: path to the directory on s3, including the bucket name
    :param str new_s3_path: the desired new directory path on s3, including the bucket name
    :return tuple[dict[str, str], dict[str, Any]]: a tuple of (successes, errors) where:
             - successes maps "bucket/source_key" -> "bucket/dest_key" for each
               successfully copied object
             - errors maps "bucket/source_key" -> the exception raised during copying
    """
    (current_s3_bucket, current_s3_prefix) = split_s3_path(current_s3_path)
    (new_s3_bucket, new_s3_prefix) = split_s3_path(new_s3_path)

    if current_s3_prefix and not current_s3_prefix.endswith("/"):
        current_s3_prefix += "/"
    if new_s3_prefix and not new_s3_prefix.endswith("/"):
        new_s3_prefix += "/"

    successes: dict[str, str] = {}
    errors: dict[str, Any] = {}

    for obj in list_objects(f"{current_s3_bucket}/{current_s3_prefix}"):
        current_key = obj["Key"]
        relative_key = current_key[len(current_s3_prefix) :]
        new_key = new_s3_prefix + relative_key

        source_path = f"{current_s3_bucket}/{current_key}"
        dest_path = f"{new_s3_bucket}/{new_key}"

        try:
            copy_object(source_path, dest_path)
            successes[source_path] = dest_path
        except Exception as e:
            logger.exception("Failed to copy %s to %s", source_path, dest_path)
            errors[source_path] = e

    return successes, errors


def delete_object(s3_path: str) -> dict[str, Any]:
    """Delete an object from s3.

    A successful deletion will return a response where
    ``resp["ResponseMetadata"]["HTTPStatusCode"] == 204``.

    Errors (e.g, buckets or keys not existing, wrong credentials, etc.) are passed
    directly to the user without being caught.

    :param str s3_path: path to the file on s3, including the bucket name
    :return dict[str, Any]: dictionary containing response
    """
    s3, bucket, key = _s3_client_and_key(s3_path)
    return s3.delete_object(Bucket=bucket, Key=key)


def delete_objects(bucket: str, keys: list[str]) -> list[dict[str, Any]]:
    """Delete multiple objects from an S3 bucket in a single API call.

    Splits into batches of 1000 (the S3 API maximum per request).

    :param str bucket: S3 bucket name (no protocol prefix)
    :param list[str] keys: list of S3 keys to delete
    :return list[dict[str, Any]]: list of per-key error dicts returned by S3 (empty if all succeeded)
    """
    if not keys:
        return []

    s3 = client.get_s3_client()
    errors: list[dict[str, Any]] = []
    for batch in itertools.batched(keys, 1000, strict=False):
        resp = s3.delete_objects(
            Bucket=bucket,
            Delete={"Objects": [{"Key": k} for k in batch], "Quiet": False},
        )
        errors.extend(resp.get("Errors", []))
    return errors
