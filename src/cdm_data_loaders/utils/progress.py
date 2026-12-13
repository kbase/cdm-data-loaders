"""Progress bar helpers built on tqdm, usable across download and upload paths."""

import threading
from collections.abc import Callable
from typing import Any, Final, TypedDict, Unpack

from tqdm import tqdm

DEFAULT_UNIT: Final[str] = "B"
DEFAULT_UNIT_DIVISOR: Final[int] = 1024


class ProgressBarOptions(TypedDict, total=False):
    """Optional tqdm display configuration forwarded by ``make_progress_bar``."""

    disable: bool
    unit: str
    unit_scale: bool
    unit_divisor: int


class SynchronizedCallback:
    """Wraps a callable so it can be safely invoked from multiple threads.

    boto3's `Callback` parameter (used by `upload_fileobj`/`download_fileobj`)
    may be invoked concurrently from multiple transfer threads during
    multipart transfers. tqdm's `update()` is not guaranteed to be
    thread-safe, so any callback driving a tqdm bar should be wrapped with this.
    """

    def __init__(self, callback: Callable[[int], Any]) -> None:
        """Initialise a thread-safe wrapper around a single-argument callback.

        :param callback: callable that accepts the number of bytes
        :param Callable[[int], Any] callback: callable that accepts the number of bytes
        """
        self._callback = callback
        self._lock = threading.Lock()

    def __call__(self, bytes_amount: int) -> None:
        """Invoke the wrapped callback under a lock.

        :param int bytes_amount: number of bytes transferred since the previous call
        """
        with self._lock:
            self._callback(bytes_amount)


def make_progress_bar(
    *,
    total: int | None,
    desc: str,
    **options: Unpack[ProgressBarOptions],
) -> tqdm:
    """Create a tqdm progress bar, always returning a usable instance.

    When `disable` is True, a real tqdm instance is still returned (with all
    output suppressed) rather than None, so callers don't need branching
    logic to support the "no progress bar" case — it can always be used as
    a context manager and always be updated via `Callback`/`.update()`.

    :param total: total number of bytes expected, or None if unknown (e.g.
    :param int | None total: total number of bytes expected, or None if unknown (e.g.
    :param str desc: label shown alongside the progress bar
    :param Unpack[ProgressBarOptions] options: optional ``disable``, ``unit``, ``unit_scale``, and ``unit_divisor`` settings
    :return tqdm: a tqdm progress bar instance; intended to be used as a context manager
    """
    return tqdm(
        total=total,
        desc=desc,
        disable=options.get("disable", False),
        unit=options.get("unit", DEFAULT_UNIT),
        unit_scale=options.get("unit_scale", True),
        unit_divisor=options.get("unit_divisor", DEFAULT_UNIT_DIVISOR),
    )
