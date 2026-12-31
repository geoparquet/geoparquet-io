"""The shared offset pager against a model server, as a property."""

from __future__ import annotations

import threading

from hypothesis import given, settings
from hypothesis import strategies as st

from geoparquet_io.core.exceptions import BatchTooLargeError
from geoparquet_io.core.paging import Page, fetch_pages


@settings(max_examples=300, deadline=None)
@given(data=st.data())
def test_every_row_arrives_exactly_once_and_in_order(data):
    """For any total, page size, worker count, refusal limit and cap that changes per request."""
    total = data.draw(st.integers(0, 80), label="total")
    page_size = data.draw(st.integers(1, 40), label="page_size")
    workers = data.draw(st.integers(1, 4), label="workers")
    refuses_above = data.draw(st.integers(1, 40), label="refuses_above")
    caps = data.draw(st.lists(st.integers(1, 40), min_size=1, max_size=5), label="caps")
    lock, answered = threading.Lock(), []

    def fetch(offset, count):
        if count > refuses_above:
            raise BatchTooLargeError("http://model", count, "too heavy")
        with lock:
            cap = caps[len(answered) % len(caps)]
            answered.append((offset, count))
        rows = list(range(offset, min(total, offset + min(count, cap))))
        return Page(rows, len(rows))

    pages = fetch_pages(
        fetch,
        total=total,
        page_size=page_size,
        workers=workers,
        on_refused=lambda _error, _offset, count: count - 1,
    )

    assert [row for page in pages for row in page.content] == list(range(total))
