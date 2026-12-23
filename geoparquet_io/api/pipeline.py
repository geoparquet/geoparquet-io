"""The ``pipe()`` helper, which composes GeoParquet operations into one function."""

from __future__ import annotations

from collections.abc import Callable
from functools import reduce
from typing import TYPE_CHECKING, TypeVar

if TYPE_CHECKING:
    import pyarrow as pa

    from geoparquet_io.api.table import Table

T = TypeVar("T", "pa.Table", "Table")


def pipe(*operations: Callable[[T], T]) -> Callable[[T], T]:
    """Compose multiple table operations into a single pipeline, applied left to right.
    Each operation should accept and return the same type (Table or pa.Table).

    Args:
        *operations: Functions that transform a table

    Returns:
        A function that applies all operations in sequence
    """
    if not operations:
        return lambda x: x

    def apply_pipeline(table: T) -> T:
        return reduce(lambda t, op: op(t), operations, table)

    return apply_pipeline
