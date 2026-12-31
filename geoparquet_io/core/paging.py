"""The one pager for services that are read by offset and count (ArcGIS, WFS)."""

from __future__ import annotations

from array import array
from collections import deque
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

from geoparquet_io.core.exceptions import BatchTooLargeError, GeoParquetError
from geoparquet_io.core.logging_config import warn


class MissingRowsError(GeoParquetError):
    """The service sent a different number of rows than it counted.

    ``way_through`` is the option that accepts the rows, for a service whose count is wrong.
    """

    def __init__(self, received: int, expected: int, way_through: str | None = None) -> None:
        self.received = received
        self.expected = expected
        self.finding = (
            f"Incomplete download: the server counted {expected:,} features but sent {received:,}."
        )
        message = f"{self.finding} Run it again."
        if received:
            way_through = way_through or f"--limit {received} (Python: limit={received})"
            message += f" If the server's count is wrong, {way_through} accepts what it sends."
        super().__init__(message)


class RepeatedRowsError(GeoParquetError):
    """The service sent rows it had already sent, so others are missing."""

    def __init__(self, detail: str) -> None:
        super().__init__(
            f"Incomplete download: {detail}, so others are probably missing. The server may "
            "ignore the page offset, or change the order of its rows between requests."
        )


class RepeatedPageError(RepeatedRowsError):
    """A page holds the rows of the page before it: the service ignores the offset."""

    def __init__(self, offset: int) -> None:
        self.received = offset
        super().__init__(f"the page at offset {offset:,} repeats the page before it")


@dataclass(frozen=True)
class Page:
    """One answer of the service: its rows in any form, and one key per row."""

    content: Any
    keys: Sequence[object]
    #: The keys are unique in the layer. If not, equal keys can be equal rows of the source.
    unique_keys: bool = True


def warn_of_equal_rows(repeated: int) -> None:
    warn(
        f"{repeated:,} downloaded rows equal another row, and no usable feature ids tell "
        "them apart. If the layer has no such duplicates, the server changed the order of "
        "its rows between pages and others are missing."
    )


class _SeenRows:
    """The keys of the rows received so far, to find a row that came twice.

    Holds a 64-bit hash per row (8 bytes), split so that the final check needs a set of 1/256th.
    """

    def __init__(self) -> None:
        self._buckets = [array("q") for _ in range(256)]
        self._previous: Sequence[object] = ()
        self._unique_keys = True

    def add(self, page: Page, offset: int) -> None:
        common = min(len(page.keys), len(self._previous))
        head = list(page.keys[:common])
        # Without unique keys, one equal row can be a duplicate in the source.
        telling = page.unique_keys or len(set(head)) > 1
        if common and telling and head == list(self._previous[:common]):
            raise RepeatedPageError(offset)
        self._previous = page.keys
        self._unique_keys = self._unique_keys and page.unique_keys
        for key in page.keys:
            # Of the text: hash(-1) == hash(-2).
            value = hash(str(key))
            self._buckets[value & 255].append(value)

    def finish(self) -> None:
        repeated = sum(len(bucket) - len(set(bucket)) for bucket in self._buckets)
        if not repeated:
            return
        if self._unique_keys:
            raise RepeatedRowsError(f"the server sent {repeated:,} features more than once")
        warn_of_equal_rows(repeated)


def check_row_count(received: int, total: int, recount: Callable[[], int | None]) -> None:
    """Raise unless ``received`` is ``total``, or what the server counts now."""
    if received == total:
        return
    actual = recount()
    if received != actual:
        raise MissingRowsError(received, total if actual is None else actual)
    warn(f"The server first counted {total:,} features and now {actual:,}, which is what it sent.")


def fetch_pages(
    fetch: Callable[[int, int], Page],
    *,
    total: int,
    page_size: int,
    workers: int = 1,
    on_refused: Callable[[BatchTooLargeError, int, int], int] | None = None,
) -> Iterator[Page]:
    """Yield pages until ``total`` rows or an empty page, and raise if a row came twice.

    ``on_refused(error, offset, count)`` returns a smaller page size, or raises.
    """
    # The caller passes the number of rows to check_row_count.
    size = page_size
    offset = 0
    ahead = 0
    seen = _SeenRows()
    # A future is None with one worker: that request then runs in this thread, so Ctrl-C stops it.
    pending: deque[tuple[int, int, Future[Page] | None]] = deque()

    with ThreadPoolExecutor(max_workers=workers) as executor:

        def discard_pending() -> None:
            for _, _, future in pending:
                if future is not None:
                    future.cancel()
            pending.clear()

        try:
            while offset < total:
                while len(pending) < workers and ahead < total:
                    count = min(size, total - ahead)
                    future = executor.submit(fetch, ahead, count) if workers > 1 else None
                    pending.append((ahead, count, future))
                    ahead += count

                start, count, future = pending.popleft()
                try:
                    page = future.result() if future is not None else fetch(start, count)
                except BatchTooLargeError as error:
                    if on_refused is None:
                        raise
                    size = on_refused(error, start, count)
                    discard_pending()
                    ahead = offset
                    continue

                rows = len(page.keys)
                if rows == 0:
                    break
                seen.add(page, start)
                yield page
                offset = start + rows
                if rows != count:
                    # The requests ahead assumed a full page. Move towards the size the server
                    # sends, but only halfway, because one short page can be an exception.
                    if workers > 1:
                        size = min(size, max(rows, (count + 1) // 2))
                    discard_pending()
                    ahead = offset
        finally:
            discard_pending()
    seen.finish()
