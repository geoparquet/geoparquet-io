"""The one pager for services that are read by offset and count (ArcGIS, WFS)."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

from geoparquet_io.core.exceptions import BatchTooLargeError


@dataclass(frozen=True)
class Page:
    """One answer of the service: its rows in any form, and how many there are."""

    content: Any
    rows: int


def fetch_pages(
    fetch: Callable[[int, int], Page],
    *,
    total: int,
    page_size: int,
    workers: int = 1,
    on_refused: Callable[[BatchTooLargeError, int, int], int] | None = None,
) -> Iterator[Page]:
    """Yield the pages of ``total`` rows in order, up to ``workers`` requests at a time.

    ``on_refused(error, offset, count)`` returns a smaller page size, or raises.
    """
    size = page_size
    offset = 0
    ahead = 0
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

                if page.rows == 0:
                    return
                yield page
                offset = start + page.rows
                if page.rows != count:
                    # The requests ahead assumed a full page. Move towards the size the server
                    # sends, but only halfway, because one short page can be an exception.
                    if workers > 1:
                        size = min(size, max(page.rows, (count + 1) // 2))
                    discard_pending()
                    ahead = offset
        finally:
            discard_pending()
