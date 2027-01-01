"""Base classes and types for write strategy implementations."""

from __future__ import annotations

import json
import os
import re
from abc import ABC, abstractmethod
from collections.abc import Mapping
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING

from geoparquet_io.core.crs_utils import (
    PARQUET_UNKNOWN_CRS,
    entry_crs_is_unknown,
    is_default_crs,
    is_unknown_type_crs,
)
from geoparquet_io.core.duckdb_utils import (
    _get_query_column_type,
    describe_query,
    duckdb_type_is_geometry,
    quote_identifier,
    sql_literal,
)
from geoparquet_io.core.geo_metadata import (
    GEOARROW_ENCODINGS,
    GEOPARQUET_VERSIONS,
    NATIVE_GEOMETRY_VERSIONS,
    geoarrow_geometry_types,
    geoarrow_primary_encoding,
    read_raw_geo,
    sanitized_carried_geo,
)
from geoparquet_io.core.geoarrow_encoding import WKB_EXTENSION_NAMES, arrow_extension_name
from geoparquet_io.core.geometry_detection import GeometryRead
from geoparquet_io.core.parquet_writer import carried_geoparquet_version

if TYPE_CHECKING:
    import duckdb
    import pyarrow as pa


def resolve_geometry_columns(
    geometry_column: str,
    geometry_info: dict | None = None,
    geo_meta: dict | None = None,
) -> set[str]:
    """Every column the write must treat as geometry, not only the primary.
    Take secondary names from `geometry_info`: `parquet-geo-only` writes no geo metadata.
    """
    columns = {geometry_column}
    if geometry_info:
        columns.update(geometry_info.get("secondary") or ())
        columns.update(geometry_info.get("metadata") or {})
    if geo_meta:
        columns.update(geo_meta.get("columns") or {})
    columns.discard(None)
    return columns


def native_geometry_crs(
    geoparquet_version: str,
    geo_meta: dict | None,
    geometry_column: str,
    geometry_info: dict | None = None,
) -> dict[str, dict | None]:
    """Every geometry column needing a native Parquet GEOMETRY type, with its CRS; empty below 2.0.
    ``geo_meta`` must be the *output's* block, never the source's, so type and block agree.
    """
    if geoparquet_version not in NATIVE_GEOMETRY_VERSIONS:
        return {}

    column_metadata = (geo_meta or {}).get("columns") or {}
    return {
        column: type_crs_for(column_metadata.get(column))
        for column in resolve_geometry_columns(geometry_column, geometry_info, geo_meta)
    }


def type_crs_for(col_meta: dict | None) -> dict | str | None:
    """The type CRS for one column's block entry: ``srid:0`` for an unknown (null or empty) CRS.
    A type with no CRS means OGC:CRS84, so unknown must be spelled out.
    """
    if entry_crs_is_unknown(col_meta):
        return PARQUET_UNKNOWN_CRS
    return (col_meta or {}).get("crs")


def secondary_type_crs(geo_columns: dict | None, primary: str | None) -> dict[str, dict | str]:
    """The type CRS each secondary needs set: unknown or a named non-default CRS."""
    wanted = {}
    for name, col_meta in (geo_columns or {}).items():
        if name == primary or not isinstance(col_meta, dict):
            continue
        crs = type_crs_for(col_meta)
        if is_unknown_type_crs(crs) or (crs and not is_default_crs(crs)):
            wanted[name] = crs
    return wanted


def has_unknown_secondary(geo_columns: dict | None, primary: str | None) -> bool:
    """Whether a secondary's CRS is unknown, so it is typed ``srid:0``."""
    return any(is_unknown_type_crs(c) for c in secondary_type_crs(geo_columns, primary).values())


def wrap_query_with_secondary_crs(
    con, query: str, geo_columns: dict | None, primary: str | None, geoparquet_version: str | None
) -> str:
    """Type each secondary GEOMETRY column with its own CRS in a 2.0 or parquet-geo-only output.
    DuckDB reads no secondary CRS from ``geo``. Only GEOMETRY columns, as ``ST_SetCRS`` requires.
    """
    if geoparquet_version not in NATIVE_GEOMETRY_VERSIONS:
        return query
    wanted = secondary_type_crs(geo_columns, primary)
    if not wanted:
        return query
    native = {name for name, type_ in describe_query(con, query) if duckdb_type_is_geometry(type_)}
    replacements = []
    for name in sorted(set(wanted) & native):
        crs = wanted[name]
        literal = crs if isinstance(crs, str) else json.dumps(crs)
        ident = quote_identifier(name)
        replacements.append(f"ST_SetCRS({ident}, {sql_literal(literal)}) AS {ident}")
    if not replacements:
        return query
    return f"SELECT * REPLACE ({', '.join(replacements)}) FROM ({query})"


def wkb_export_query(con, query: str, geometry_column: str | None) -> str:
    """``query`` with ``geometry_column`` exported as WKB, unless it has none to export.
    A GeoArrow coordinate struct crosses as itself: ``ST_AsWKB`` on one is a binder error.
    """
    from geoparquet_io.core.duckdb_utils import _wrap_query_with_wkb_conversion

    if not geometry_column:
        return query
    col_type = dict(describe_query(con, query)).get(geometry_column)
    if GeometryRead.for_type(geometry_column, col_type).kind == "geoarrow":
        return query
    return _wrap_query_with_wkb_conversion(query, geometry_column)


def query_geoarrow_encoding(
    con,
    query: str,
    geometry_column: str | None,
    *,
    metadata: Mapping | None = None,
    geometry_info: dict | None = None,
) -> str | None:
    """The native GeoArrow encoding the query's geometry column holds, else None.
    The type shows it is a struct; only the input's declaration tells multipoint from linestring.
    """
    if not geometry_column:
        return None
    col_type = _get_query_column_type(con, query, geometry_column)
    read = GeometryRead.for_type(geometry_column, col_type)
    if read.kind != "geoarrow":
        return None
    declared = (((geometry_info or {}).get("metadata") or {}).get(geometry_column) or {}).get(
        "encoding"
    )
    if declared and declared.lower() in GEOARROW_ENCODINGS:
        return declared.lower()
    return geoarrow_primary_encoding(sanitized_carried_geo(metadata)) or read.geoarrow_encoding


def geoarrow_encoding_of(
    schema: pa.Schema, geometry_column: str | None, carried_geo: dict | None
) -> str | None:
    """The native GeoArrow encoding ``geometry_column`` holds in ``schema``, else None.
    Read ``carried_geo`` before ``geo`` is dropped; a stale one over WKB bytes does not count.
    """
    if not geometry_column or geometry_column not in schema.names:
        return None
    field = schema.field(geometry_column)
    declared = geoarrow_primary_encoding(carried_geo) or ""
    name = arrow_extension_name(field) or ""
    if name.startswith("geoarrow.") and name not in WKB_EXTENSION_NAMES:
        declared = declared or name.removeprefix("geoarrow.")
    return declared if geoarrow_geometry_types(declared, field.type) else None


def with_declared_primary_encoding(
    geometry_info: dict | None, geometry_column: str | None, encoding: str | None
) -> dict | None:
    """``geometry_info`` naming ``encoding`` as the primary column's, for the composer.
    Without it a 1.1-geoarrow block would say ``WKB`` over a coordinate struct.
    """
    if not encoding or not geometry_column:
        return geometry_info
    info = geometry_info or {"secondary": [], "metadata": {}}
    declared = (info.get("metadata") or {}).get(geometry_column) or {}
    metadata = {
        **(info.get("metadata") or {}),
        geometry_column: {**declared, "encoding": encoding},
    }
    return {**info, "primary": geometry_column, "metadata": metadata}


def written_block_encoding(geoparquet_version: str) -> str | None:
    """The primary's encoding a DuckDB-written file has, for the composer: WKB.
    None at 1.1-geoarrow, where the input's native encoding is kept.
    """
    return None if geoparquet_version == "1.1-geoarrow" else "WKB"


class WriteStrategy(str, Enum):  # noqa: UP042 - Preserve str(member) in public messages.
    """Available write strategies for GeoParquet metadata writes."""

    ARROW_MEMORY = "in-memory"
    ARROW_STREAMING = "streaming"
    DUCKDB_KV = "duckdb-kv"
    DISK_REWRITE = "disk-rewrite"


#: The :meth:`BaseWriteStrategy.write_from_table` arguments a query write takes
#: unchanged.
_TABLE_WRITE_FORWARDED = (
    "output_path",
    "geometry_column",
    "compression",
    "compression_level",
    "row_group_size_mb",
    "row_group_rows",
    "input_crs",
    "verbose",
    "custom_metadata",
    "extra_kv_metadata",
    "memory_limit",
)


class BaseWriteStrategy(ABC):
    """Base class for write strategies, over DuckDB query results and Arrow tables."""

    name: str
    description: str
    supports_streaming: bool
    supports_remote: bool

    @abstractmethod
    def write_from_query(
        self,
        con: duckdb.DuckDBPyConnection,
        query: str,
        output_path: str,
        geometry_column: str,
        original_metadata: dict | None,
        geoparquet_version: str,
        compression: str,
        compression_level: int,
        row_group_size_mb: int | None,
        row_group_rows: int | None,
        input_crs: dict | None,
        verbose: bool,
        custom_metadata: dict | None = None,
        geometry_info: dict | None = None,
        extra_kv_metadata: dict[str, str] | None = None,
        memory_limit: str | None = None,
    ) -> None:
        """Write query results to GeoParquet file.
        ``memory_limit`` caps every statement run on ``con``; None applies gpio's default.
        """
        ...

    @abstractmethod
    def write_from_table(
        self,
        table: pa.Table,
        output_path: str,
        geometry_column: str,
        geoparquet_version: str,
        compression: str,
        compression_level: int,
        row_group_size_mb: int | None,
        row_group_rows: int | None,
        verbose: bool,
        input_crs: dict | None = None,
        custom_metadata: dict | None = None,
        extra_kv_metadata: dict[str, str] | None = None,
        original_metadata: dict | None = None,
        memory_limit: str | None = None,
    ) -> None:
        """Write Arrow table to GeoParquet file.
        ``extra_kv_metadata`` must carry the input's non-geo keys, or sidecar payloads are lost.
        """
        ...

    def _write_table_query(
        self, con, query: str, table_args: dict, *, geoparquet_version: str, geometry_info
    ) -> None:
        """:meth:`write_from_query` over a query on a registered table."""
        forwarded = {name: table_args[name] for name in _TABLE_WRITE_FORWARDED}
        self.write_from_query(
            con=con,
            query=query,
            original_metadata=table_args.get("original_metadata"),
            geoparquet_version=geoparquet_version,
            geometry_info=geometry_info,
            **forwarded,
        )

    def _validate_output_path(self, output_path: str) -> None:
        """Validate output path against traversal, symlinks and SQL injection; raises ValueError."""
        # Check for dangerous characters that could break SQL or cause issues
        if re.search(r"[;\x00]", output_path):
            raise ValueError(f"Invalid characters in output path: {output_path}")

        # Check for directory traversal in the original path (before resolution)
        normalized_input = os.path.normpath(output_path)
        if ".." in normalized_input.split(os.sep):
            raise ValueError(f"Invalid output path (directory traversal detected): {output_path}")

        # Resolve symlinks and normalize for robust path handling
        try:
            Path(output_path).resolve()
        except (OSError, ValueError) as e:
            raise ValueError(f"Invalid output path: {output_path}") from e


def needs_metadata_rewrite(
    geoparquet_version: str,
    original_metadata: dict | None,
    operation: str = "default",
) -> bool:
    """Determine if metadata rewrite is needed for this operation."""

    version_config = GEOPARQUET_VERSIONS[geoparquet_version]

    if geoparquet_version == "parquet-geo-only":
        # For parquet-geo-only, we need to strip any existing geo metadata
        # Check if input has geo metadata that needs to be stripped
        return read_raw_geo(original_metadata).present

    if geoparquet_version == "2.0":
        if operation in ("columns_only", "sort"):
            return False
        # A carried block needs the rewrite unless it already vouches for a 2.x version. An
        # undecodable or non-object one reads as `{}`, so it cannot vouch.
        if carried_geoparquet_version(original_metadata) == "2.0":
            return False
        return read_raw_geo(original_metadata).present

    return version_config["rewrite_metadata"]
