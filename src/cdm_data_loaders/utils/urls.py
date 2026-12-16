"""URL protocol inspection, path joining, and S3 bucket/key parsing helpers."""

from typing import Final

from fsspec.core import split_protocol

FILE_PROTOCOL: Final[str] = "file"
S3_URI_SCHEMES: Final[frozenset[str]] = frozenset({"s3", "s3a", "s3n"})


def is_s3_uri(uri: str) -> bool:
    """Return whether ``uri`` uses an S3-compatible scheme (``s3``, ``s3a``, or ``s3n``).

    :param str uri: candidate URI or filesystem path
    :return bool: ``True`` if the URI scheme is an S3 scheme
    """
    return url_protocol(uri) in S3_URI_SCHEMES


def url_protocol(url: str) -> str:
    """Return the canonical protocol of a path or URL, treating plain paths as ``'file'``.

    :param str url: path or URL
    :return str: lowercase protocol name
    """
    protocol, _ = split_protocol(url)
    return (protocol or FILE_PROTOCOL).lower()


def format_protocol_url(protocol: str | None, path: str, *, strip_file_protocol: bool = False) -> str:
    """Format ``protocol`` and ``path`` with ``:`` for ``data`` URLs or ``://`` for other protocols.

    :param str | None protocol: URL protocol name or ``None``
    :param str path: URL path component
    :param bool strip_file_protocol: return plain ``path`` when ``protocol`` is ``'file'``
    :return str: formatted URL or plain path
    """
    if not protocol or (strip_file_protocol and protocol.lower() == FILE_PROTOCOL):
        return path
    sep = ":" if protocol == "data" else "://"
    return f"{protocol}{sep}{path}"


def is_local_url(url: str) -> bool:
    """Return whether a path or URL uses the local ``'file'`` protocol.

    :param str url: path or URL
    :return bool: ``True`` if ``url`` uses the local filesystem protocol, else ``False``
    """
    return url_protocol(url) == FILE_PROTOCOL


def split_s3_path(
    s3_path: str,
    *,
    allow_bucket_only: bool = False,
    allow_scheme: bool = True,
) -> tuple[str, str]:
    """Split an S3 path (``s3://bucket/key`` or ``bucket/key``) into ``(bucket, key)``.

    :param str s3_path: S3 path including the bucket name
    :param bool allow_bucket_only: whether to permit a bucket-only path with no object key
    :param bool allow_scheme: whether to accept and strip a URI scheme prefix (such as ``s3://``)
    :return tuple[str, str]: tuple of ``(bucket, key)``
    :raises ValueError: if ``s3_path`` is empty, has a disallowed scheme, starts with ``/``, has a blank bucket, or lacks a required key
    """
    if "://" in s3_path:
        if not allow_scheme:
            err_msg = f"Invalid path: '{s3_path}'\nURI scheme is not allowed"
            raise ValueError(err_msg)
        _, unprefixed_path = s3_path.split("://", 1)
    else:
        unprefixed_path = s3_path

    if not unprefixed_path or not unprefixed_path.strip():
        err_msg = f"Invalid path: '{s3_path}\nNo path found"
        raise ValueError(err_msg)

    if unprefixed_path.startswith("/"):
        err_msg = f"Invalid path: '{s3_path}'\ns3 paths must start with the bucket name"
        raise ValueError(err_msg)

    bucket, _, key = unprefixed_path.partition("/")
    if not bucket.strip():
        err_msg = f"Invalid path: '{s3_path}'\ns3 paths must start with a non-empty bucket name"
        raise ValueError(err_msg)

    if not key:
        if allow_bucket_only:
            return (bucket, "")
        err_msg = f"Invalid path: '{s3_path}'\nCould not parse out bucket and key"
        raise ValueError(err_msg)

    return (bucket, key)


def normalize_s3_prefix(prefix: str) -> str:
    """Return ``prefix`` ending with a single slash, or empty string when blank.

    :param str prefix: raw S3 key prefix
    :return str: normalized prefix with trailing slash, or ``""``
    """
    stripped = prefix.strip("/")
    return f"{stripped}/" if stripped else ""


def join_s3_path(bucket: str, prefix: str, *segments: str) -> str:
    """Build a scheme-free ``<bucket>/<key>`` path from a bucket, prefix, and path segments.

    :param str bucket: S3 bucket name
    :param str prefix: optional base key prefix (empty string for bucket root)
    :param str segments: additional path segments to append
    :return str: bare ``<bucket>/<key>`` path without leading or trailing slashes
    """
    parts = [part for part in [prefix.strip("/"), *(segment.strip("/") for segment in segments)] if part]
    if not parts:
        return bucket
    return f"{bucket}/{'/'.join(parts)}"


def s3_prefix_listing_uri(s3_uri: str) -> tuple[str, str, str]:
    """Parse an S3 bucket-or-prefix URI into ``(bucket, base_prefix, listing_uri)``.

    :param str s3_uri: S3 URI or ``<bucket>/<prefix>`` path
    :return tuple[str, str, str]: ``(bucket, normalized_prefix, s3_listing_uri)``
    """
    bucket, raw_prefix = split_s3_path(s3_uri, allow_bucket_only=True)
    base_prefix = normalize_s3_prefix(raw_prefix)
    listing_uri = f"s3://{bucket}/{base_prefix}" if base_prefix else f"s3://{bucket}"
    return bucket, base_prefix, listing_uri


def validate_relative_posix_str(rel_path: str) -> str:
    """Validate that ``rel_path`` is a non-empty relative POSIX path without ``.`` or ``..`` segments.

    :param str rel_path: candidate relative POSIX path string
    :return str: validated relative POSIX path string
    :raises ValueError: if ``rel_path`` is empty, absolute, or contains empty, ``'.'``, or ``'..'`` segments
    """
    if not rel_path or rel_path.startswith("/") or any(segment in {"", ".", ".."} for segment in rel_path.split("/")):
        msg = f"Expected non-empty relative POSIX path without '.' or '..' segments, got {rel_path!r}"
        raise ValueError(msg)
    return rel_path
