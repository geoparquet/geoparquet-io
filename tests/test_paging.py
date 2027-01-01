"""The shared offset pager against a model server, as a property."""

from __future__ import annotations

import threading
from random import Random

from hypothesis import given, settings
from hypothesis import strategies as st

from geoparquet_io.core.exceptions import BatchTooLargeError
from geoparquet_io.core.paging import (
    MissingRowsError,
    Page,
    RepeatedRowsError,
    check_row_count,
    fetch_pages,
)


@settings(max_examples=400, deadline=None)
@given(data=st.data())
def test_every_row_arrives_exactly_once_or_the_download_fails(data):
    """A server that counts, caps and orders its rows as it likes; only a sound one must succeed."""
    counted = data.draw(st.integers(0, 60), label="counted")
    held = data.draw(st.one_of(st.just(counted), st.integers(0, counted)), label="held")
    recounted = data.draw(st.sampled_from([None, counted, held]), label="recounted")
    order = data.draw(st.sampled_from(["stable", "stable", "changing", "no offset"]), label="order")
    respects_count = data.draw(st.booleans(), label="respects_count")
    refuses_above = data.draw(st.integers(1, 40), label="refuses_above")
    caps = data.draw(st.lists(st.integers(1, 40), min_size=1, max_size=5), label="caps")
    seed = data.draw(st.integers(0, 1000), label="seed")
    lock, answered = threading.Lock(), []

    def fetch(offset, count):
        if count > refuses_above:
            raise BatchTooLargeError("http://model", count, "too heavy")
        with lock:
            answered.append(offset)
            cap = caps[len(answered) % len(caps)]
            rows = list(range(held))
            if order == "changing":
                Random(seed + len(answered)).shuffle(rows)
        start = 0 if order == "no offset" else offset
        rows = rows[start : start + (min(count, cap) if respects_count else cap)]
        return Page(rows, rows)

    pages = fetch_pages(
        fetch,
        total=counted,
        page_size=data.draw(st.integers(1, 40), label="page_size"),
        workers=data.draw(st.integers(1, 4), label="workers"),
        on_refused=lambda _error, _offset, count: count - 1,
    )
    try:
        received = [row for page in pages for row in page.content]
        check_row_count(len(received), counted, lambda: recounted)
    except (MissingRowsError, RepeatedRowsError):
        assert order != "stable" or held != counted
        return
    assert sorted(received) == list(range(held))
    assert len(received) in (counted, recounted)
