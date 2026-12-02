"""Utilities for s3 interaction."""

import itertools
import shutil
from collections.abc import Callable, Iterator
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

DEFAULT_EXTRA_ARGS: frozendict[str, str] = frozendict({"ChecksumAlgorithm": "CRC64NVME"})

SUCCESS_RESPONSE: Final[int] = 200

NOT_FOUND_ERROR_CODES: frozenset[str] = frozenset({"404", "NoSuchKey", "NotFound", "NoSuchBucket"})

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


def _s3_client_and_key(s3_path: str, *, allow_bucket_only: bool = False) -> tuple[Any, str, str | None]:
    """Return ``(s3_client, bucket, key)`` for ``s3_path``.

    :param s3_path: S3 path string including bucket name.
    :type s3_path: str
    :param allow_bucket_only: Whether a bucket-only path is permitted.
    :type allow_bucket_only: bool
    :return: Tuple of ``(s3_client, bucket, key)``.
    :rtype: tuple[Any, str, str | None]
    """
    bucket, key = split_s3_path(s3_path, allow_bucket_only=allow_bucket_only)
    return client.get_s3_client(), bucket, key


@contextmanager
def _suppress_not_found(s3_path: str, error_prefix: str) -> Iterator[None]:
    """Suppress S3 not-found ``ClientError``s and log all other exceptions before re-raising.

    :param s3_path: S3 path string for diagnostic logging.
    :type s3_path: str
    :param error_prefix: Prefix message included in exception logs.
    :type error_prefix: str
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

    :param s3_path: directory to be listed, including the bucket name
    :type s3_path: str
    :param max_keys: maximum number of keys to return. boto3 defaults to 1000 records max.
    :type max_keys: int
    :param allow_bucket_only: allow listing an entire bucket when ``s3_path`` has no key prefix
    :type allow_bucket_only: bool
    :return: list of object metadata dicts in the directory
    :rtype: list[dict[str, Any]]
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

    :param s3_path: path to the object on s3, including the bucket name
    :type s3_path: str
    :return: response from the head_object request
    :rtype: dict[str, Any]
    """
    s3, bucket, key = _s3_client_and_key(s3_path)
    return s3.head_object(Bucket=bucket, Key=key, ChecksumMode="ENABLED")  # type: ignore[call-arg]


def is_not_found_client_error(exc: ClientError) -> bool:
    """Return ``True`` when ``exc`` represents an S3 object-or-bucket not-found error.

    :param exc: botocore ``ClientError`` raised by an S3 operation
    :type exc: ClientError
    :return: ``True`` if the error code is in ``NOT_FOUND_ERROR_CODES`` or HTTP status is 404
    :rtype: bool
    """
    error_code = exc.response.get("Error", {}).get("Code")
    status_code = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return error_code in NOT_FOUND_ERROR_CODES or status_code == HTTPStatus.NOT_FOUND


def get_existing_object_info(s3_path: str) -> dict[str, Any] | None:
    """Fetch metadata for an object in S3 if it exists.

    :param s3_path: path to the object on S3, including the bucket name
    :type s3_path: str
    :raises ClientError: for any S3 error other than object/bucket not found
    :return: metadata for the object, or ``None`` if no object exists at ``s3_path``
    :rtype: dict[str, Any] | None
    """
    with _suppress_not_found(s3_path, "Error checking for existing object"):
        return head_object(s3_path)
    return None


def object_exists(s3_path: str) -> bool:
    """Check whether an object exists on s3.

    :param s3_path: path to the object on s3, including the bucket name
    :type s3_path: str
    :return: True if the object exists, False otherwise
    :rtype: bool
    """
    return get_existing_object_info(s3_path) is not None


def get_object_bytes(s3_path: str) -> bytes:
    """Fetch an S3 object and return its raw byte payload.

    :param s3_path: path to the object on S3, including the bucket name
    :type s3_path: str
    :return: object payload bytes
    :rtype: bytes
    """
    s3 = client.get_s3_client()
    bucket, key = split_s3_path(s3_path)
    resp = s3.get_object(Bucket=bucket, Key=key, ChecksumMode="ENABLED")  # type: ignore[call-arg]
    return resp["Body"].read()


def get_object_bytes_if_exists(s3_path: str) -> bytes | None:
    """Fetch an S3 object's byte payload, returning ``None`` when the object is absent.

    :param s3_path: path to the object on S3, including the bucket name
    :type s3_path: str
    :raises ClientError: for any S3 error other than object/bucket not found
    :return: object payload bytes, or ``None`` if not found
    :rtype: bytes | None
    """
    with _suppress_not_found(s3_path, "Error reading object"):
        return get_object_bytes(s3_path)
    return None


def put_object_bytes(
    data: bytes,
    s3_path: str,
    *,
    content_type: str | None = None,
    user_metadata: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Upload an in-memory byte payload to S3 with default CRC64NVME checksum settings.

    :param data: payload bytes to upload
    :type data: bytes
    :param s3_path: destination S3 path including the bucket name
    :type s3_path: str
    :param content_type: optional MIME content type (for example, ``"application/json"``)
    :type content_type: str | None
    :param user_metadata: optional S3 user metadata dictionary
    :type user_metadata: dict[str, str] | None
    :return: S3 ``put_object`` response dictionary
    :rtype: dict[str, Any]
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

    :param fileobj: a binary-mode file-like object supporting ``read()``
    :type fileobj: IO[bytes]
    :param s3_path: s3 destination path, including the bucket name
    :type s3_path: str
    :param options: optional keyword settings (``file_path``, ``file_size``, ``user_metadata``,
        ``transfer_config_kwargs``, ``skip_if_exists``, ``show_progress``)
    :type options: Unpack[UploadFileobjOptions]
    :return: True if the upload succeeded, else False
    :rtype: bool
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

    upload_args = {
        "Fileobj": fileobj,
        "Bucket": bucket,
        "Key": key,
        "ExtraArgs": {
            **DEFAULT_EXTRA_ARGS,
            **(({"Metadata": user_metadata}) if user_metadata is not None else {}),
        },
        "Config": build_transfer_config(file_size or 0, **(transfer_config_kwargs or {})),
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

    :param local_file_path: File to upload
    :type local_file_path: Path | str
    :param destination_dir: path to the destination directory on s3, including the bucket name and EXCLUDING the file name
    :type destination_dir: str
    :param object_name: S3 object name. If not specified, the name of the file from local_file_path is used.
    :type object_name: str | None
    :param options: optional keyword settings (``user_metadata``, ``transfer_config_kwargs``,
        ``skip_if_exists``, ``show_progress``)
    :type options: Unpack[UploadFileOptions]
    :return: True if file was uploaded, else False
    :rtype: bool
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

    :param local_dir: local directory to upload
    :type local_dir: Path | str
    :param destination_dir: remote directory to upload to, including the bucket name
    :type destination_dir: str
    :param file_glob: glob for selecting files to upload (defaults to ``"**/*"``)
    :type file_glob: str | None
    :param options: optional keyword settings (``show_progress``, ``delete_source``, ``upload_fn``)
    :type options: Unpack[UploadDirOptions]
    :return: tuple of ``(uploaded_count, all_successful)``
    :rtype: tuple[int, bool]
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

    :param local_dir: local directory to upload
    :type local_dir: Path | str
    :param destination_dir: remote directory to upload to, including the bucket name
    :type destination_dir: str
    :param file_glob: glob for selecting files to upload
    :type file_glob: str | None
    :param show_progress: whether to display a tqdm progress bar during each upload
    :type show_progress: bool
    :param delete_source: whether to delete each file after uploading and remove ``local_dir`` on completion
    :type delete_source: bool
    :return: True or False, depending on the result of the uploads
    :rtype: bool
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

    :param s3_path: path to the file on s3, including the bucket name
    :type s3_path: str
    :param local_file_path: local path (including file name) to save the downloaded file to
    :type local_file_path: str | Path
    :param transfer_config_kwargs: keyword arguments for configuring the S3 transfer
    :type transfer_config_kwargs: dict[str, Any] | None
    :param show_progress: whether to display a tqdm progress bar during upload, defaults to True
    :type show_progress: bool, optional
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
) -> dict[str, Any]:
    """Copy an object from one place to another, inheriting the source user metadata.

    Source user metadata (e.g. ``md5``) is preserved on the destination because
    ``MetadataDirective`` is omitted, which defaults to ``COPY``.

    A successful copy operation will return a response where
    ``resp["ResponseMetadata"]["HTTPStatusCode"] == 200``.

    Errors (e.g, buckets or keys not existing, wrong credentials, etc.) are passed
    directly to the user without being caught.

    :param current_s3_path: path to the file on s3, including the bucket name
    :type current_s3_path: str
    :param new_s3_path: the desired new file path on s3, including the bucket name
    :type new_s3_path: str
    :return: dictionary containing response from the copy operation
    :rtype: dict[str, Any]
    """
    s3, current_s3_bucket, current_s3_key = _s3_client_and_key(current_s3_path)
    (new_s3_bucket, new_s3_key) = split_s3_path(new_s3_path)

    return s3.copy_object(
        CopySource={"Bucket": current_s3_bucket, "Key": current_s3_key},
        Bucket=new_s3_bucket,
        Key=new_s3_key,
        **DEFAULT_EXTRA_ARGS,
    )


def copy_directory(current_s3_path: str, new_s3_path: str) -> tuple[dict[str, str], dict[str, Any]]:
    """Copy all objects under a given S3 prefix to a new prefix.

    Preserves the relative key structure under the source prefix. For example,
    copying s3://my-bucket/foo/ to s3://my-bucket/bar/ will copy
    s3://my-bucket/foo/a/b.txt -> s3://my-bucket/bar/a/b.txt

    If the source bucket does not exist, a NoSuchBucket error will be thrown.

    :param current_s3_path: path to the directory on s3, including the bucket name
    :type current_s3_path: str
    :param new_s3_path: the desired new directory path on s3, including the bucket name
    :type new_s3_path: str
    :return: a tuple of (successes, errors) where:
             - successes maps "bucket/source_key" -> "bucket/dest_key" for each
               successfully copied object
             - errors maps "bucket/source_key" -> the exception or response object
               for each failed copy
    :rtype: tuple[dict[str, str], dict[str, Any]]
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
            resp = copy_object(source_path, dest_path)
            if resp["ResponseMetadata"]["HTTPStatusCode"] == SUCCESS_RESPONSE:
                successes[source_path] = dest_path
            else:
                errors[source_path] = resp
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

    :param s3_path: path to the file on s3, including the bucket name
    :type s3_path: str
    :return: dictionary containing response
    :rtype: dict[str, Any]
    """
    s3, bucket, key = _s3_client_and_key(s3_path)
    return s3.delete_object(Bucket=bucket, Key=key)


def delete_objects(bucket: str, keys: list[str]) -> list[dict[str, Any]]:
    """Delete multiple objects from an S3 bucket in a single API call.

    Splits into batches of 1000 (the S3 API maximum per request).

    :param bucket: S3 bucket name (no protocol prefix)
    :type bucket: str
    :param keys: list of S3 keys to delete
    :type keys: list[str]
    :return: list of per-key error dicts returned by S3 (empty if all succeeded)
    :rtype: list[dict[str, Any]]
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
