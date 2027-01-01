"""geoparquet-io: GeoParquet I/O with a CLI, a Python API, and an embeddable core.
Public names resolve lazily (PEP 562), so importing the package loads no click, DuckDB or AWS stack.
"""

from typing import TYPE_CHECKING

# Eager on purpose: ``core`` installs the geoarrow srid shim on import, and without it
# ``pq.read_table`` segfaults on a ``srid:N`` CRS.
import geoparquet_io.core  # noqa: F401

# A type checker resolves names served by ``__getattr__`` to ``Any``, so they are imported here
# for typing only. Keep the list the same as ``_LAZY_EXPORTS``.
if TYPE_CHECKING:
    from geoparquet_io.api import (
        InvalidParameterError,
        Table,
        convert,
        extract_arcgis,
        from_bigquery,
        list_layers,
        ops,
        pipe,
        read,
        read_bigquery,
        read_partition,
    )
    from geoparquet_io.api.check import (
        CheckResult,
        check_all,
        check_bbox,
        check_bloom_filters,
        check_compression,
        check_optimization,
        check_row_groups,
        check_spatial,
        check_spatial_pushdown,
        validate,
    )
    from geoparquet_io.api.stac import generate_stac, validate_stac
    from geoparquet_io.core.check_options import CheckOptions
    from geoparquet_io.core.exceptions import GeoParquetError
    from geoparquet_io.core.parquet_writer import WriteOptions
    from geoparquet_io.core.remote import RemoteOptions

#: name -> "module:attribute" it is imported from, on first access.
_LAZY_EXPORTS = {
    "InvalidParameterError": "geoparquet_io.api:InvalidParameterError",
    "Table": "geoparquet_io.api:Table",
    "convert": "geoparquet_io.api:convert",
    "extract_arcgis": "geoparquet_io.api:extract_arcgis",
    "from_bigquery": "geoparquet_io.api:from_bigquery",
    "list_layers": "geoparquet_io.api:list_layers",
    "ops": "geoparquet_io.api:ops",
    "pipe": "geoparquet_io.api:pipe",
    "read": "geoparquet_io.api:read",
    "read_bigquery": "geoparquet_io.api:read_bigquery",
    "read_partition": "geoparquet_io.api:read_partition",
    "CheckOptions": "geoparquet_io.core.check_options:CheckOptions",
    "CheckResult": "geoparquet_io.api.check:CheckResult",
    "check_all": "geoparquet_io.api.check:check_all",
    "check_bbox": "geoparquet_io.api.check:check_bbox",
    "check_bloom_filters": "geoparquet_io.api.check:check_bloom_filters",
    "check_compression": "geoparquet_io.api.check:check_compression",
    "check_optimization": "geoparquet_io.api.check:check_optimization",
    "check_row_groups": "geoparquet_io.api.check:check_row_groups",
    "check_spatial": "geoparquet_io.api.check:check_spatial",
    "check_spatial_pushdown": "geoparquet_io.api.check:check_spatial_pushdown",
    "validate": "geoparquet_io.api.check:validate",
    "generate_stac": "geoparquet_io.api.stac:generate_stac",
    "validate_stac": "geoparquet_io.api.stac:validate_stac",
    "GeoParquetError": "geoparquet_io.core.exceptions:GeoParquetError",
    "RemoteOptions": "geoparquet_io.core.remote:RemoteOptions",
    "WriteOptions": "geoparquet_io.core.parquet_writer:WriteOptions",
}

__all__ = [
    "cli",
    "read",
    "read_partition",
    "from_bigquery",
    # The deprecated spelling of `from_bigquery`, importable until the next minor release.
    "read_bigquery",
    "convert",
    "extract_arcgis",
    "list_layers",
    "Table",
    "RemoteOptions",
    "WriteOptions",
    "pipe",
    "ops",
    "CheckOptions",
    "CheckResult",
    "check_all",
    "check_bbox",
    "check_bloom_filters",
    "check_compression",
    "check_optimization",
    "check_row_groups",
    "check_spatial",
    "check_spatial_pushdown",
    "validate",
    "generate_stac",
    "validate_stac",
    "GeoParquetError",
    "InvalidParameterError",
]


def __getattr__(name: str):
    from importlib import import_module

    if name in {"api", "cli"}:
        return import_module(f"{__name__}.{name}")
    try:
        target = _LAZY_EXPORTS[name]
    except KeyError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None
    module_name, attribute = target.split(":")
    value = getattr(import_module(module_name), attribute)
    globals()[name] = value  # cache: the hook runs once per name
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
