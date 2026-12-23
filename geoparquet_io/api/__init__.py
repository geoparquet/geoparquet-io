"""Python API for GeoParquet: the fluent ``Table`` from ``gpio.read`` and ``gpio.convert``.
``geoparquet_io.api.ops`` holds the same operations as functions on a PyArrow Table.
"""

from geoparquet_io.api import ops

# `read_bigquery` is the deprecated spelling of `from_bigquery`: it warns once per process and
# goes away in the next minor release.
from geoparquet_io.api.ops import from_bigquery, read_bigquery
from geoparquet_io.api.pipeline import pipe
from geoparquet_io.api.table import Table, convert, extract_arcgis, read, read_partition
from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.layers import list_layers

__all__ = [
    "InvalidParameterError",
    "Table",
    "read",
    "read_partition",
    "from_bigquery",
    "read_bigquery",
    "convert",
    "extract_arcgis",
    "list_layers",
    "pipe",
    "ops",
]
