"""WFS (Web Feature Service) to GeoParquet conversion.

Supports WFS 1.0.0, 1.1.0 and 2.0.0.
"""

from __future__ import annotations

import json
import os
import re
import time
import xml.etree.ElementTree as ET  # nosec B405 - the one parse here (_is_empty_gml_collection) refuses any body declaring a DTD, so no entity expansion is possible; stdlib ET never resolves external entities regardless
from contextlib import ExitStack
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Any, Final, cast
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse

import duckdb
import pyarrow as pa
import pyarrow.compute as pc

from geoparquet_io.core.duckdb_utils import as_wkb_sql, geom_from_wkb_sql
from geoparquet_io.core.exceptions import clean_error_text
from geoparquet_io.core.geometry_detection import BUILT_GEOMETRY_COLUMN, primary_geometry_column
from geoparquet_io.core.sizing import BYTES_PER_MIB, bytes_to_mb
from geoparquet_io.core.wfs_defaults import DEFAULT_WFS_PAGE_SIZE

# Public API
__all__ = [
    "DEFAULT_WFS_PAGE_SIZE",
    "EmptyLayerError",
    "LayerNotFoundError",
    "WFSAuthenticationError",
    "WFSError",
    "WFSLayerInfo",
    "WFS_VERSIONS",
    "convert_wfs_to_geoparquet",
    "get_layer_info",
    "get_wfs_capabilities",
    "list_available_layers",
    "negotiate_wfs_version",
    "wfs_to_table",
]

from geoparquet_io.core.arrow_types import _cast_table_to_schema, _compute_unified_schema
from geoparquet_io.core.bbox_parse import BBox, parse_bbox, refuse_wrap
from geoparquet_io.core.column_selection import fold, unique_name
from geoparquet_io.core.crs_utils import (
    UnresolvableCRSError,
    crs_equal,
    epsg_code_of_label,
    is_geographic,
    load_crs,
    projjson_for_label,
)
from geoparquet_io.core.duckdb_utils import (
    describe_query,
    fetch_one,
    get_duckdb_connection,
    parse_duckdb_geo_type,
    quote_identifier,
    sql_literal,
    sql_path,
)
from geoparquet_io.core.exceptions import (
    FailureKind,
    GeoParquetError,
    RemoteAccessError,
    classify_failure,
    fatal_status_message,
    is_auth_status,
)
from geoparquet_io.core.file_utils import handle_output_overwrite, scratch_dir
from geoparquet_io.core.geo_metadata import (
    GeoBlockOptions,
    SchemaSource,
    bounds_of,
    compose_geo_block,
    with_geo_block,
)
from geoparquet_io.core.geometry_repair import repair_arrow_table_geometry
from geoparquet_io.core.http_retry import (
    DEFAULT_MAX_RETRIES,
    DEFAULT_RETRY_DELAY,
    RetryExhaustedError,
    final_request_error,
    get_shared_http_client,
    make_request_with_retry,
    run_with_retry,
    status_error,
)
from geoparquet_io.core.logging_config import (
    configure_verbose,
    debug,
    info,
    progress,
    success,
    warn,
)
from geoparquet_io.core.paging import (
    MissingRowsError,
    Page,
    RepeatedPageError,
    RepeatedRowsError,
    check_row_count,
    fetch_pages,
    warn_of_equal_rows,
)
from geoparquet_io.core.reproject import reproject_table
from geoparquet_io.core.write_funnels import write_geoparquet_table

# Bounds for DuckDB's ``maximum_object_size``. A FeatureCollection is one object, so the limit
# must reach the payload size, but DuckDB allocates a multiple of it per active reader.
_MIN_JSON_OBJECT_SIZE = 16 * BYTES_PER_MIB
_MAX_JSON_OBJECT_SIZE = 1073741824


def _json_object_size_for(path: str) -> int:
    """``maximum_object_size`` for the downloaded response at ``path``."""
    size = os.path.getsize(path)
    return min(_MAX_JSON_OBJECT_SIZE, max(_MIN_JSON_OBJECT_SIZE, size))


class WFSError(GeoParquetError):
    """Exception raised for WFS-related errors."""

    pass


class EmptyLayerError(WFSError):
    """Raised when a WFS layer has 0 features."""

    def __init__(self, typename: str) -> None:
        self.typename = typename
        super().__init__(
            f"No features returned from WFS service for layer '{typename}'.\n"
            "Check that the layer exists and is not empty."
        )


class _OffsetIgnoredError(WFSError):
    """Every page starts at the first row, so paging got only the first ``received`` rows."""

    def __init__(self, message: str, received: int) -> None:
        self.received = received
        super().__init__(message)


class LayerNotFoundError(WFSError):
    """Raised when a WFS layer does not exist in the service."""

    def __init__(self, typename: str, available: list[str] | None = None) -> None:
        self.typename = typename
        self.available = available or []
        hint = (
            f"\nAvailable layers (first 10): {', '.join(self.available[:10])}"
            if self.available
            else ""
        )
        super().__init__(f"Layer '{typename}' not found in WFS service.{hint}")


class WFSAuthenticationError(WFSError):
    """Raised when WFS service requires authentication or access is denied."""

    def __init__(self, url: str, status_code: int, message: str) -> None:
        self.url = url
        self.status_code = status_code
        super().__init__(message)


# What gpio requests when a service advertises no output formats at all.
DEFAULT_OUTPUT_FORMAT: Final[str] = "application/json"

# GeoJSON output format identifiers (in preference order)
GEOJSON_FORMATS = [
    "application/json",
    "json",
    "geojson",
    "application/geo+json",
    "application/vnd.geo+json",
]

# GML outputFormat fallbacks, in preference order. Servers vary the whitespace, case and
# version suffix, so _detect_best_output_format matches a normalized form.
GML_FORMATS = [
    "gml3",
    "text/xml; subtype=gml/3.1.1",
    "application/gml+xml; version=3.1",
    "gml32",
    "text/xml; subtype=gml/3.2",
    "application/gml+xml; version=3.2",
    "application/gml+xml",
    "gml2",
    "text/xml; subtype=gml/2.1.2",
]

# Schema-metadata key carrying the CRS the server declared in its response. It says which CRS
# the server honored, so it outranks any guess from a bbox.
_SERVER_CRS_METADATA_KEY = b"_wfs_server_crs"


@dataclass
class WFSLayerInfo:
    """WFS layer/feature type metadata."""

    typename: str
    title: str | None
    crs_list: list[str]
    default_crs: str | None
    bbox: tuple[float, float, float, float] | None
    available_formats: list[str]
    sortable_attribute: str | None = None
    #: The XSD type of each attribute, as DescribeFeatureType gives it.
    declared_types: dict[str, str] = field(default_factory=dict)


# Pass both timeouts per request: the shared client keeps the timeout of whichever caller
# built it, and a GetFeature page can take minutes.
_PAGE_TIMEOUT = 600.0
#: What a 401/403 tells the user to fix: WFS has no credential flags, the key rides in the URL.
WFS_CREDENTIALS_HINT = "Check the credentials in the URL."
_PROBE_TIMEOUT = 30.0


def _clean_service_url(url: str) -> str:
    """Clean a WFS service URL by removing GetCapabilities parameters."""
    parsed = urlparse(url)
    params = parse_qs(parsed.query, keep_blank_values=True)

    # WFS KVP keys are case-insensitive, so strip control params in any casing; a leftover
    # ``typeName`` conflicts with ``typeNames``. Everything else (apikeys, tokens) stays.
    wfs_control_keys = {
        "service",
        "request",
        "version",
        "typename",
        "typenames",
        "outputformat",
        "srsname",
        "count",
        "maxfeatures",
        "startindex",
        "resulttype",
    }
    params = {k: v for k, v in params.items() if k.lower() not in wfs_control_keys}

    # Rebuild URL
    new_query = urlencode(params, doseq=True) if params else ""
    return urlunparse(
        (
            parsed.scheme,
            parsed.netloc,
            parsed.path,
            parsed.params,
            new_query,
            "",
        )
    )


def _merge_query_params(url: str, params: dict) -> str:
    """Merge query params into a URL that may already have a query string.

    New params win over same-named ones, and the rest (such as an ``apikey``) are kept.
    """
    parsed = urlparse(url)
    existing_params = parse_qs(parsed.query, keep_blank_values=True)
    # dict values from parse_qs are lists; flatten before merging with new
    # scalar values so urlencode doesn't emit e.g. "apikey=['mykey']".
    merged = {k: v[0] if len(v) == 1 else v for k, v in existing_params.items()}
    merged.update(params)

    new_query = urlencode(merged, doseq=True)
    return urlunparse(
        (
            parsed.scheme,
            parsed.netloc,
            parsed.path,
            parsed.params,
            new_query,
            "",
        )
    )


def get_wfs_capabilities(service_url: str, version: str = "1.1.0"):
    """Get WFS capabilities as an OWSLib WebFeatureService object."""
    try:
        from owslib.wfs import WebFeatureService
    except ImportError as e:
        raise WFSError(
            "owslib is required for WFS extraction. Install with: pip install owslib"
        ) from e

    clean_url = _clean_service_url(service_url)

    try:
        wfs = WebFeatureService(url=clean_url, version=version)
        return wfs
    except Exception as e:
        # Classify by exception type and status, never by message: OWSLib's text embeds the
        # request URL, so a layer name or filter could decide the verdict.
        verdict = classify_failure(e)
        if verdict.kind in (FailureKind.UNREACHABLE, FailureKind.TIMEOUT):
            raise WFSError(f"Could not connect to WFS service: {clean_url}\nError: {e}") from e
        if verdict.kind is FailureKind.MALFORMED_RESPONSE:
            raise WFSError(
                f"Invalid WFS response from: {clean_url}\n"
                f"The server may not be a valid WFS service. Error: {e}"
            ) from e
        if is_auth_status(verdict.status):
            raise WFSAuthenticationError(
                clean_url,
                verdict.status,
                fatal_status_message(
                    verdict.status,
                    subject="the WFS service",
                    credentials=WFS_CREDENTIALS_HINT,
                )
                or "",
            ) from e
        raise WFSError(f"Failed to get WFS capabilities: {e}") from e


# WFS versions in preference order (newest first)
WFS_VERSIONS = ["2.0.0", "1.1.0", "1.0.0"]


def negotiate_wfs_version(service_url: str, preferred_version: str = "auto"):
    """Return ``(negotiated_version, wfs_capabilities_object)`` for the server.

    Raises WFSError if no supported version works.
    """
    if preferred_version != "auto":
        # User specified version, use it directly
        wfs = get_wfs_capabilities(service_url, preferred_version)
        return preferred_version, wfs

    # Auto-negotiate: try versions in preference order
    errors = []
    for version in WFS_VERSIONS:
        try:
            debug(f"Trying WFS version {version}...")
            wfs = get_wfs_capabilities(service_url, version)
            info(f"Using WFS version {version}")
            return version, wfs
        except WFSError as e:
            errors.append(f"  {version}: {e}")
            continue

    # All versions failed
    error_details = "\n".join(errors)
    raise WFSError(
        f"Could not connect to WFS service with any supported version.\n"
        f"Tried: {', '.join(WFS_VERSIONS)}\n"
        f"Errors:\n{error_details}"
    )


def _normalize_crs(crs: str) -> str:
    """Normalize a CRS string to the short ``EPSG:<code>`` form, or return it as-is.

    CRS84 becomes EPSG:4326, whose short form is read lon/lat in practice.
    """
    code = epsg_code_of_label(crs)
    if code:
        return f"EPSG:{code}"

    # CRS84 is equivalent to EPSG:4326 (axis order differs but we handle that)
    if crs_equal(crs, "OGC:CRS84"):
        return "EPSG:4326"

    # Return as-is if no pattern matches
    return crs


def _with_server_crs(table: pa.Table, server_crs: str | None) -> pa.Table:
    """Attach the server-declared CRS to a table's schema metadata; no-op when it is None."""
    if not server_crs:
        return table
    metadata = dict(table.schema.metadata or {})
    metadata[_SERVER_CRS_METADATA_KEY] = server_crs.encode()
    return table.replace_schema_metadata(metadata)


def _read_server_crs(table: pa.Table) -> str | None:
    """Read the server-declared CRS that _with_server_crs attached."""
    metadata = table.schema.metadata or {}
    value = metadata.get(_SERVER_CRS_METADATA_KEY)
    return value.decode() if value else None


def _estimate_crs_from_bbox(
    bbox: tuple[float, float, float, float],
) -> str | None:
    """Estimate the EPSG code from coordinate ranges (rough heuristic), or None."""
    xmin, ymin, xmax, ymax = bbox

    # WGS84 / EPSG:4326: lon in [-180, 180], lat in [-90, 90]
    if -180 <= xmin <= 180 and -180 <= xmax <= 180 and -90 <= ymin <= 90 and -90 <= ymax <= 90:
        return "EPSG:4326"

    # ETRS89-LAEA / EPSG:3035: European extent roughly 2M-7M x 1M-5.5M
    # Check this BEFORE Web Mercator since it's more specific
    if 2_000_000 < xmin < 7_500_000 and 2_000_000 < xmax < 7_500_000:
        if 1_000_000 < ymin < 5_500_000 and 1_000_000 < ymax < 5_500_000:
            return "EPSG:3035"

    # Web Mercator / EPSG:3857: typically ±20M meters, centered at 0,0
    # Uses wider ranges than EPSG:3035
    if abs(xmin) > 1_000_000 or abs(xmax) > 1_000_000:
        if abs(xmin) < 21_000_000 and abs(xmax) < 21_000_000:
            if abs(ymin) < 21_000_000 and abs(ymax) < 21_000_000:
                return "EPSG:3857"

    return None


def _validate_crs_coordinates(
    table: pa.Table,
    requested_crs: str,
    strict: bool = False,
) -> tuple[bool, str | None]:
    """Return ``(is_valid, detected_crs_if_mismatch)`` for coordinates against the requested CRS.

    ``strict`` raises on a mismatch instead of warning.
    """
    if table.num_rows == 0:
        return True, None

    try:
        # The fetched geometry is WKB; the bounds owner measures it on the Arrow path.
        measured = bounds_of(table, BUILT_GEOMETRY_COLUMN)
        if measured is None:
            return True, None
        bbox = (measured[0], measured[1], measured[2], measured[3])

        # Validate coordinates match requested CRS
        normalized_crs = _normalize_crs(requested_crs)
        xmin, ymin, xmax, ymax = bbox
        detected = _estimate_crs_from_bbox(bbox)

        # Check for mismatch between requested and detected CRS
        mismatch = False
        if crs_equal(normalized_crs, "EPSG:4326"):
            # WGS84 coordinates should be in valid range
            if abs(xmin) > 180 or abs(xmax) > 180 or abs(ymin) > 90 or abs(ymax) > 90:
                mismatch = True
        elif crs_equal(normalized_crs, "EPSG:3857"):
            # Web Mercator should have large meter values, not small degree values
            if abs(xmin) < 1000 and abs(xmax) < 1000 and abs(ymin) < 1000 and abs(ymax) < 1000:
                mismatch = True
        elif crs_equal(normalized_crs, "EPSG:3035"):
            # LAEA Europe should be in specific range
            if not (2_000_000 < xmin < 7_500_000 and 1_000_000 < ymin < 5_500_000):
                mismatch = True
        elif detected and detected != normalized_crs:
            # The heuristic separates degrees from projected meters, but NOT one projected CRS from
            # another. Relabel only on a category mismatch, or later reprojection corrupts data.
            requested_geographic = is_geographic(normalized_crs)
            detected_geographic = crs_equal(detected, "EPSG:4326")
            if requested_geographic != detected_geographic:
                mismatch = True

        if mismatch:
            msg = (
                f"Coordinate mismatch: requested {requested_crs} but got bbox "
                f"[{xmin:.2f}, {ymin:.2f}, {xmax:.2f}, {ymax:.2f}]. "
            )
            if detected:
                msg += f"Coordinates look like {detected}. Server may have ignored srsName."
            else:
                msg += "Server may have returned data in a different CRS."

            if strict:
                raise WFSError(msg)
            else:
                warn(msg)
                return False, detected

        return True, None

    except WFSError:
        raise
    except Exception as e:
        debug(f"CRS validation skipped due to error: {e}")
        return True, None


def _reconcile_source_crs(
    *,
    source_crs: str,
    requested_crs: str,
    output_crs: str | None,
    strict_crs: bool,
    origin: str,
) -> str:
    """The CRS the data is actually in; a mismatch with the request warns, or raises if strict."""
    if crs_equal(source_crs, requested_crs):
        return requested_crs

    lead = "Server declared" if origin == "server" else "Coordinates look like"
    base_msg = (
        f"{lead} {source_crs} but {requested_crs} was requested; server may have ignored srsName."
    )

    if strict_crs:
        raise WFSError(base_msg)

    if output_crs:
        info(base_msg)
    else:
        warn(f"{base_msg} Labeling output with {source_crs}.")
    return source_crs


def _crs_of_response(
    table: pa.Table, requested_crs: str, output_crs: str | None, strict_crs: bool
) -> str:
    """The CRS the fetched coordinates are in.

    The CRS the server declared is authoritative. Guess from coordinates only when it has none.
    """
    server_crs = _read_server_crs(table)
    if server_crs:
        debug(f"Server declared CRS {server_crs} in its response")
        return _reconcile_source_crs(
            source_crs=server_crs,
            requested_crs=requested_crs,
            output_crs=output_crs,
            strict_crs=strict_crs,
            origin="server",
        )

    debug(
        f"Server declared no CRS in its response; inferring from "
        f"coordinates and trusting the requested {requested_crs} unless they clearly disagree."
    )
    crs_valid, detected_crs = _validate_crs_coordinates(table, requested_crs, strict=strict_crs)
    if (
        not detected_crs
        and output_crs
        and not crs_equal(requested_crs, output_crs)
        and is_geographic(requested_crs)
        # Degrees can pass 180 by rounding, or run to 360.
        and max(map(abs, bounds_of(table, BUILT_GEOMETRY_COLUMN) or [0])) > 361
    ):
        raise WFSError(
            f"The coordinates are not in {requested_crs} and the server does not say which CRS they "
            f"are in, so gpio cannot reproject them to {output_crs}."
        )
    if crs_valid or not detected_crs:
        return requested_crs
    # Under strict_crs a real mismatch already raised in _validate_crs_coordinates, so only
    # non-strict mode gets here.
    return _reconcile_source_crs(
        source_crs=detected_crs,
        requested_crs=requested_crs,
        output_crs=output_crs,
        strict_crs=False,
        origin="detected",
    )


def _resolve_crs_for_output(
    table: pa.Table,
    requested_crs: str,
    output_crs: str | None,
    strict_crs: bool,
) -> tuple[pa.Table, str]:
    """Return ``(table, crs)`` for the output, reprojected to ``output_crs`` unless already in it."""
    source_crs = _crs_of_response(table, requested_crs, output_crs, strict_crs)
    if not output_crs or crs_equal(source_crs, output_crs):
        return table, source_crs

    info(f"Reprojecting from {source_crs} to {output_crs}.")
    try:
        table = reproject_table(
            table, target_crs=_normalize_crs(output_crs), source_crs=_normalize_crs(source_crs)
        )
    except Exception as e:
        raise WFSError(f"Failed to reproject from {source_crs} to {output_crs}: {e}") from e
    return table, output_crs


def _describe_schema(wfs, typename: str) -> dict | None:
    """Fetch one layer's DescribeFeatureType schema, or None when the server describes nothing.

    OWSLib sends only the 1.x ``typeName``; a 2.0.0 server may ignore it and describe every layer.
    """
    version = str(getattr(wfs, "version", "") or "")
    if not version.startswith("2."):
        schema = wfs.get_schema(typename)
    else:
        from owslib.feature.schema import get_schema

        # OWSLib adds service/request/version only when the URL lacks them, so state them here to
        # override a leftover request=GetCapabilities or a stale version.
        url = _merge_query_params(
            str(wfs.url),
            {
                "service": "WFS",
                "request": "DescribeFeatureType",
                "version": version,
                "typeNames": typename,
            },
        )
        schema = get_schema(url, typename, version, auth=getattr(wfs, "auth", None))
    return schema if isinstance(schema, dict) else None


def _layer_schema(wfs, typename: str) -> dict:
    """``_describe_schema``, or {} when it fails: the download works without a schema."""
    try:
        return _describe_schema(wfs, typename) or {}
    except Exception as e:
        debug(f"No DescribeFeatureType schema for '{typename}': {e}")
        return {}


def _detect_sortable_attribute(schema: dict) -> str | None:
    """Return the first non-geometry attribute of a DescribeFeatureType schema, or None.

    GeoServer needs a sortBy for stable pagination on layers without a primary key.
    """
    geometry_col = schema.get("geometry_column") or BUILT_GEOMETRY_COLUMN
    for prop_name, prop_type in (schema.get("properties") or {}).items():
        # Skip geometry columns
        if prop_name == geometry_col:
            continue
        prop_type_str = str(prop_type).lower()
        if any(
            geom in prop_type_str
            for geom in ["geometry", "point", "line", "polygon", "multi", "curve"]
        ):
            continue
        # Found a non-geometry attribute
        return str(prop_name)
    return None


def _lookup_parameter_ci(parameters: dict, name: str) -> list | None:
    """Read an operation parameter's allowed values, ignoring capitalization.

    The spec writes ``outputFormat``, but NextGIS and deegree publish ``OutputFormat``.
    """
    if not parameters:
        return None
    wanted = name.lower()
    for key, value in parameters.items():
        if str(key).lower() != wanted:
            continue
        if isinstance(value, dict) and value.get("values"):
            return list(value["values"])
    return None


def get_layer_info(service_url: str, typename: str, version: str = "1.1.0") -> WFSLayerInfo:
    """Get metadata for one WFS layer; ``typename`` may omit the namespace prefix."""
    wfs = get_wfs_capabilities(service_url, version)

    # Find the layer (handle namespace variations)
    layer = None
    matched_typename = typename

    if typename in wfs.contents:
        layer = wfs.contents[typename]
    else:
        # Try without namespace prefix
        short_name = typename.split(":")[-1] if ":" in typename else typename
        for key in wfs.contents:
            if key.endswith(f":{short_name}") or key == short_name:
                layer = wfs.contents[key]
                matched_typename = key
                break

    if layer is None:
        available = list(wfs.contents.keys())[:10]
        raise LayerNotFoundError(typename, available)

    # Extract CRS list
    crs_list = []
    default_crs = None

    if hasattr(layer, "crsOptions") and layer.crsOptions:
        # The server's own spelling. str() is OWSLib's URN form, which some servers reject.
        crs_list = [str(getattr(crs, "id", crs)).strip() for crs in layer.crsOptions]
        default_crs = crs_list[0] if crs_list else None

    # Extract bounding box
    bbox = None
    if hasattr(layer, "boundingBoxWGS84") and layer.boundingBoxWGS84:
        bbox = tuple(layer.boundingBoxWGS84)

    # Get available output formats
    available_formats = []

    # Method 1: WFS 1.1.0+ - Check operations metadata parameters
    if hasattr(wfs, "operations"):
        for op in wfs.operations:
            if op.name == "GetFeature" and hasattr(op, "parameters"):
                values = _lookup_parameter_ci(op.parameters, "outputFormat")
                if values:
                    available_formats = list(values)
                    break

    # Method 2: Legacy attribute (some OWSLib versions)
    if not available_formats and hasattr(wfs, "getfeature_output_formats"):
        available_formats = list(wfs.getfeature_output_formats)

    # Method 3: Fall back to capabilities XML parsing (WFS 1.0.0 style)
    if not available_formats and hasattr(wfs, "capabilities") and wfs.capabilities:
        try:
            from owslib.util import nspath_eval

            ns = wfs.namespaces
            getfeature = wfs.capabilities.find(
                nspath_eval("wfs:Capability/wfs:Request/wfs:GetFeature", ns)
            )
            if getfeature is not None:
                for fmt in getfeature.findall(nspath_eval("wfs:ResultFormat/*", ns)):
                    available_formats.append(fmt.tag.split("}")[-1])
        except Exception:
            pass

    schema = _layer_schema(wfs, matched_typename)

    return WFSLayerInfo(
        typename=matched_typename,
        title=getattr(layer, "title", None),
        crs_list=crs_list,
        default_crs=default_crs,
        bbox=bbox,
        available_formats=available_formats,
        sortable_attribute=_detect_sortable_attribute(schema),
        declared_types={
            # OWSLib keeps a prefix it does not know, e.g. xs:string.
            name: str(xsd_type).split(":")[-1]
            for name, xsd_type in (schema.get("properties") or {}).items()
        },
    )


def list_available_layers(service_url: str, version: str = "1.1.0") -> list[dict]:
    """List available layers as dicts of name, typename, title, abstract and bbox."""
    wfs = get_wfs_capabilities(service_url, version)

    layers = []
    for typename, layer in wfs.contents.items():
        layers.append(
            {
                "name": typename,  # Alias for consistency with CLI
                "typename": typename,
                "title": getattr(layer, "title", None),
                "abstract": getattr(layer, "abstract", None),
                "bbox": tuple(layer.boundingBoxWGS84)
                if hasattr(layer, "boundingBoxWGS84") and layer.boundingBoxWGS84
                else None,
            }
        )

    return layers


def _normalize_output_format(fmt: str) -> str:
    """Fold an outputFormat string to a comparable form: lowercase, without whitespace."""
    return re.sub(r"\s+", "", fmt).lower()


def _first_matching_format(
    available: list[str], available_norm: list[str], preferred: list[str]
) -> str | None:
    """Return the caller's spelling of the most preferred format on offer.

    Only a parameter after ``;`` may differ: ``application/json-seq`` is not ``application/json``.
    """
    for want in preferred:
        want_norm = _normalize_output_format(want)
        for i, got in enumerate(available_norm):
            if got == want_norm:
                return available[i]
    for want in preferred:
        want_norm = _normalize_output_format(want)
        for i, got in enumerate(available_norm):
            if got.startswith(want_norm) and got[len(want_norm) :].startswith(";"):
                return available[i]
    return None


# C0 controls and DEL. h11 refuses to put any of these in a header value, and
# a WFS outputFormat is a media type or a bare token -- never a control byte.
_CONTROL_CHARACTERS: Final = re.compile(r"[\x00-\x1f\x7f]")


def _sanitize_output_format(fmt: str) -> str:
    """Drop control characters from a format string the server advertised.

    The value goes back in both the Accept header and the ``outputFormat=`` query parameter.
    """
    return _CONTROL_CHARACTERS.sub("", fmt)


def _detect_best_output_format(available_formats: list[str]) -> str | None:
    """Pick the best advertised format gpio can read (GeoJSON first, then GML), or None.

    None omits ``outputFormat``: never request one the server lacks. No list at all means JSON.
    """
    if not available_formats:
        return DEFAULT_OUTPUT_FORMAT

    available_norm = [_normalize_output_format(f) for f in available_formats]

    # GeoJSON is preferred - faster to parse - then GML.
    matched = _first_matching_format(
        available_formats, available_norm, GEOJSON_FORMATS
    ) or _first_matching_format(available_formats, available_norm, GML_FORMATS)
    return _sanitize_output_format(matched) if matched is not None else None


def _negotiate_crs(layer_info: WFSLayerInfo, output_crs: str | None = None) -> str:
    """Pick the CRS to request: a supported ``output_crs``, then EPSG:4326, then the default."""
    crs_list = layer_info.crs_list

    # If user specified CRS, check if supported
    if output_crs:
        for crs in crs_list:
            if crs_equal(crs, output_crs):
                debug(f"Using requested CRS: {crs}")
                return crs
        info(f"The layer does not offer {output_crs}, so gpio reprojects to it after the download.")

    # Try EPSG:4326 variants
    for crs in crs_list:
        if crs_equal(crs, "EPSG:4326"):
            debug(f"Using WGS84: {crs}")
            return crs

    # Fall back to default
    if layer_info.default_crs:
        debug(f"Using server default CRS: {layer_info.default_crs}")
        return layer_info.default_crs

    # Last resort
    if crs_list:
        debug(f"Using first available CRS: {crs_list[0]}")
        return crs_list[0]

    return "EPSG:4326"


def _determine_bbox_strategy(
    bbox_mode: str,
    layer_info: WFSLayerInfo,
) -> bool:
    """Whether to filter the bbox server-side; "auto" does, as WFS rarely exposes row counts."""
    # layer_info reserved for future use (e.g., checking server capabilities)
    _ = layer_info

    if bbox_mode == "server":
        debug("Using server-side bbox filter (forced by --bbox-mode server)")
        return True
    if bbox_mode == "local":
        debug("Using local bbox filter (forced by --bbox-mode local)")
        return False

    # Auto mode: default to server-side for WFS
    # WFS servers typically handle spatial filtering efficiently
    debug("Using server-side bbox filter (auto mode for WFS)")
    return True


# The lon/lat CRS label every WFS server reads in x,y order (see _build_bbox_param).
_CRS84_URN: Final = "urn:ogc:def:crs:OGC:1.3:CRS84"
# The OGC URN form, which WFS 1.1.0 and 2.0.0 servers read in the authority's
# own axis order.
_EPSG_URN_PREFIX: Final = "urn:ogc:def:crs:EPSG::"


@dataclass(frozen=True)
class _BboxAxes:
    """What the request CRS says about the order of a bbox's numbers."""

    north_first: bool
    """The authority lists northing or latitude first (EPSG:4326, 4258, 3006)."""
    wgs84_lon_lat: bool
    """The CRS is WGS84 lon/lat up to axis order, so CRS84 names it in x,y."""
    x_axis: str = "easting"
    """The axis gpio holds first in x,y, "easting" or "westing" (Krovak)."""


_NORTH_FIRST_AXIS_NAMES: Final = ("northing", "southing", "latitude")
_EAST_FIRST_AXIS_NAMES: Final = ("easting", "westing", "longitude")


def _first_axis_is_north(axis_info) -> bool:
    """The authority lists northing or latitude first; the axis name decides.

    Direction alone is not enough: both axes of a polar stereographic CRS point north or south.
    """
    name = axis_info[0].name.lower()
    if any(word in name for word in _NORTH_FIRST_AXIS_NAMES):
        return True
    if any(word in name for word in _EAST_FIRST_AXIS_NAMES):
        return False
    return (
        len(axis_info) > 1
        and axis_info[0].direction.lower() in ("north", "south")
        and axis_info[1].direction.lower() in ("east", "west")
    )


@lru_cache(maxsize=64)
def _bbox_axes(crs: str) -> _BboxAxes | None:
    """The axis facts of the request CRS, from pyproj, or None when unknown."""
    target = load_crs(crs)
    if target is None or not target.axis_info:
        return None
    north_first = _first_axis_is_north(target.axis_info)
    return _BboxAxes(
        north_first=north_first,
        wgs84_lon_lat=is_geographic(target) and crs_equal(target, "OGC:CRS84"),
        x_axis=_x_axis_word(target.axis_info, north_first),
    )


def _x_axis_word(axis_info, north_first: bool) -> str:
    """The axis gpio holds first in x,y (east or west), by its name, then its direction.

    For a north-first CRS that is the second axis. Krovak (EPSG:5513) holds westing first.
    """
    axis = axis_info[1] if north_first and len(axis_info) > 1 else axis_info[0]
    name = axis.name.lower()
    if "westing" in name or ("easting" not in name and axis.direction.lower() == "west"):
        return "westing"
    return "easting"


def _build_bbox_param(
    bbox: tuple[float, float, float, float],
    crs: str,
    version: str = "1.1.0",
    axis_order: str = "auto",
) -> str:
    """Build the WFS bbox parameter from an x,y-order ``bbox`` in the request CRS.

    Servers disagree on short ``EPSG:<code>`` labels for north-first CRSs, so those get a URN.
    """
    xmin, ymin, xmax, ymax = bbox
    xy = f"{xmin},{ymin},{xmax},{ymax}"
    if version == "1.0.0":
        return xy
    axes = _bbox_axes(crs)
    code = epsg_code_of_label(crs)
    # "latlon" is for ArcGIS, which reads every EPSG:4326 bbox as lat,lon whatever its label.
    swap = axis_order == "latlon" or (axis_order == "auto" and not (axes and axes.wgs84_lon_lat))
    if axes and axes.north_first and code and swap:
        return f"{ymin},{xmin},{ymax},{xmax},{_EPSG_URN_PREFIX}{code}"
    if axes and axes.wgs84_lon_lat:
        return f"{xy},{_CRS84_URN}"
    return f"{xy},{_normalize_crs(crs)}"


def _warn_if_axis_order_ignored(version: str, axis_order: str) -> None:
    """Warn that ``--axis-order latlon`` does nothing on WFS 1.0.0, which is always read x,y."""
    if version == "1.0.0" and axis_order == "latlon":
        warn(
            "--axis-order latlon is ignored on WFS 1.0.0, which always reads the "
            "bbox as x,y. The bbox is sent x,y."
        )


def _boxes_overlap(
    a: tuple[float, float, float, float], b: tuple[float, float, float, float]
) -> bool:
    return a[0] <= b[2] and b[0] <= a[2] and a[1] <= b[3] and b[1] <= a[3]


def _bbox_looks_lon_lat_on_projected(
    bbox: tuple[float, float, float, float],
    crs: str,
    layer_bbox: tuple[float, float, float, float] | None = None,
) -> bool:
    """The bbox looks like lon/lat degrees but the request CRS is projected.

    A box that overlaps the layer extent only in the CRS is real small coordinates, not degrees.
    """
    if is_geographic(crs) or not crs_equal(_estimate_crs_from_bbox(bbox), "EPSG:4326"):
        return False
    native = _layer_extent_in_crs(crs, layer_bbox)
    if native is None or layer_bbox is None:
        return True
    return _boxes_overlap(bbox, layer_bbox) or not _boxes_overlap(bbox, native)


def _warn_if_bbox_looks_lon_lat(
    bbox: tuple[float, float, float, float],
    crs: str,
    layer_bbox: tuple[float, float, float, float] | None = None,
) -> bool:
    """Warn when a bbox for a projected request CRS looks like lon/lat degrees.

    Returns True when it warned, so the caller does not print the hint again.
    """
    if not _bbox_looks_lon_lat_on_projected(bbox, crs, layer_bbox):
        return False
    lines = [f"--bbox {_format_bbox(bbox)} looks like lon/lat. {_bbox_crs_line(crs)}"]
    lines += _bbox_hint_lines(bbox, crs, layer_bbox)
    warn("\n".join(lines))
    return True


def _warn_no_features_in_bbox(
    typename: str,
    bbox: tuple[float, float, float, float],
    crs: str,
    layer_bbox: tuple[float, float, float, float] | None,
    hint_shown: bool = False,
) -> None:
    """Warn that a bbox matched nothing, and say which CRS it was read in.

    ``hint_shown`` is True when the lon/lat warning already gave the extent and the hint.
    """
    lines = [
        f"No features found in bbox for layer '{typename}'. Writing empty file.",
        _bbox_crs_line(crs),
    ]
    if not hint_shown:
        if _bbox_looks_lon_lat_on_projected(bbox, crs, layer_bbox):
            lines += _bbox_hint_lines(bbox, crs, layer_bbox)
        else:
            lines += _bbox_extent_lines(crs, layer_bbox)
    warn("\n".join(lines))


def _bbox_crs_line(crs: str) -> str:
    """One line that says --bbox is read in the layer CRS, with its name."""
    label = _normalize_crs(crs)
    target = load_crs(crs)
    if target is not None and target.name:
        label = f"{label} ({target.name})"
    if is_geographic(crs):
        order = "lon,lat"
    else:
        axes = _bbox_axes(crs)
        order = f"{axes.x_axis if axes else 'easting'} first"
    return f"--bbox is read in the layer CRS {label}, x,y ({order})."


def _bbox_hint_lines(
    bbox: tuple[float, float, float, float],
    crs: str,
    layer_bbox: tuple[float, float, float, float] | None,
) -> list[str]:
    """The layer extent and the lon/lat box reprojected into ``crs``."""
    lines = _bbox_extent_lines(crs, layer_bbox)
    hint = _try_lon_lat_bbox_in_crs(bbox, crs)
    if hint is not None:
        lines.append(
            f"If your box is lon/lat, try --bbox {_format_bbox(hint, outward=True)} "
            f"(reprojected to {_normalize_crs(crs)}, not applied)."
        )
    return lines


def _bbox_extent_lines(crs: str, layer_bbox: tuple[float, float, float, float] | None) -> list[str]:
    """The layer extent from capabilities, in lon/lat and in ``crs``."""
    if not layer_bbox or BBox(*layer_bbox).crosses_antimeridian(geographic=True):
        return []
    line = f"Layer extent is {_format_bbox(layer_bbox)} in lon/lat"
    native = _layer_extent_in_crs(crs, layer_bbox)
    if native is not None:
        line += f" and {_format_bbox(native, outward=True)} in {_normalize_crs(crs)}"
    return [line + "."]


def _layer_extent_in_crs(
    crs: str, layer_bbox: tuple[float, float, float, float] | None
) -> tuple[float, float, float, float] | None:
    """The lon/lat layer extent reprojected into a projected ``crs``, or None."""
    if (
        not layer_bbox
        or BBox(*layer_bbox).crosses_antimeridian(geographic=True)
        or is_geographic(crs)
    ):
        return None
    clipped = _clip_to_area_of_use_or_none(layer_bbox, crs)
    return _try_lon_lat_bbox_in_crs(clipped, crs) if clipped else None


def _clip_to_area_of_use_or_none(
    lon_lat: tuple[float, float, float, float], crs: str
) -> tuple[float, float, float, float] | None:
    try:
        return _clip_to_area_of_use(lon_lat, _normalize_crs(crs))
    except Exception:
        return None


def _try_lon_lat_bbox_in_crs(
    lon_lat: tuple[float, float, float, float], crs: str
) -> tuple[float, float, float, float] | None:
    """``_lon_lat_bbox_in_crs``, or None when pyproj cannot give a finite box."""
    import math

    try:
        out = _lon_lat_bbox_in_crs(lon_lat, crs)
    except Exception as e:
        debug(f"Could not reproject {lon_lat} into {crs}: {e}")
        return None
    return out if all(math.isfinite(v) for v in out) else None


def _format_bbox(bbox: tuple[float, float, float, float], outward: bool = False) -> str:
    """A bbox as ``xmin,ymin,xmax,ymax``, rounded outward to whole units if asked."""
    import math

    if outward:
        xmin, ymin, xmax, ymax = bbox
        rounded = (math.floor(xmin), math.floor(ymin), math.ceil(xmax), math.ceil(ymax))
        return ",".join(str(v) for v in rounded)
    return ",".join(f"{v:g}" for v in bbox)


def _validate_identifier(name: str) -> str:
    """Return a column name unchanged, or raise WFSError if it has invalid characters."""
    # Only allow alphanumeric, underscore, and standard identifier characters
    if not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]*$", name):
        # Check for dangerous patterns
        if '"' in name or "'" in name or ";" in name or "--" in name:
            raise WFSError(f"Invalid geometry column name '{name}': contains unsafe characters")
        # Allow dots for qualified names but escape them
        if not re.match(r"^[a-zA-Z_][a-zA-Z0-9_\.]*$", name):
            raise WFSError(f"Invalid geometry column name '{name}': must be a valid identifier")
    return name


def _build_local_bbox_filter(
    bbox: tuple[float, float, float, float],
    geometry_column: str,
) -> str:
    """Build the DuckDB ST_Intersects condition for local bbox filtering.

    Raises WFSError if the geometry column name is invalid.
    """
    # Validate column name to prevent SQL injection
    safe_column = _validate_identifier(geometry_column)

    xmin, ymin, xmax, ymax = bbox
    wkt = f"POLYGON(({xmin} {ymin}, {xmax} {ymin}, {xmax} {ymax}, {xmin} {ymax}, {xmin} {ymin}))"
    # Geometry is WKB (BLOB) here and ST_Intersects has no BLOB overload, so decode it. Quote
    # even a validated name, so safety does not rest on a distant allowlist.
    return f"ST_Intersects({geom_from_wkb_sql(quote_identifier(safe_column))}, ST_GeomFromText('{wkt}'))"


def _reproject_bbox_for_local_filter(
    bbox: tuple[float, float, float, float], source_crs: str, target_crs: str
) -> tuple[float, float, float, float]:
    """Reproject a filter bbox into the CRS the geometries are in, or valid rows are dropped.

    On failure it returns the original bbox instead of raising.
    """
    try:
        from pyproj import Transformer

        transformer = Transformer.from_crs(
            _normalize_crs(source_crs), _normalize_crs(target_crs), always_xy=True
        )
        xmin, ymin, xmax, ymax = transformer.transform_bounds(*bbox)
        return (xmin, ymin, xmax, ymax)
    except Exception as e:
        warn(f"Could not reproject bbox from {source_crs} to {target_crs} for local filter: {e}")
        return bbox


def _get_feature_count(
    service_url: str,
    typename: str,
    version: str = "1.1.0",
    bbox: tuple[float, float, float, float] | None = None,
    crs: str | None = None,
    axis_order: str = "auto",
    warn_on_failure: bool = True,
) -> int | None:
    """Get the feature count via resultType=hits, or None if unreported or the probe failed.

    None disables auto-tiling and pagination, so use ``warn_on_failure=False`` only with a fallback.
    """
    if version == "1.0.0":
        return None  # resultType=hits not supported in WFS 1.0.0

    import httpx

    clean_url = _clean_service_url(service_url)
    params = {
        "service": "WFS",
        "version": version,
        "request": "GetFeature",
        "typeNames" if version == "2.0.0" else "typeName": typename,
        "resultType": "hits",
    }

    if bbox and crs:
        # The srsName GetFeature sends. QGIS Server reads the bbox in srsName,
        # or in the layer CRS without one, whatever the bbox label says.
        params["srsName"] = crs
        params["bbox"] = _build_bbox_param(bbox, crs, version, axis_order)

    # Merge into the URL, never pass params=: httpx *replaces* the URL's existing query, which
    # would drop an apikey and silently disable pagination and auto-tiling.
    url = _merge_query_params(clean_url, params)

    try:
        # The one HTTP owner: gzip, shared client, retry policy and the
        # 401/403/404 wording all live in `http_retry`.
        content = cast(
            bytes,
            make_request_with_retry("GET", url, parse_json=False, credentials=WFS_CREDENTIALS_HINT),
        )
    except (WFSError, RemoteAccessError, httpx.HTTPError, OSError) as e:
        # Expected transport failures degrade to "count unknown", but say so: that disables
        # auto-tiling and pagination, which can truncate results. Programming errors must surface.
        detail = f"{type(e).__name__}: {e}"
        if not warn_on_failure:
            debug(
                f"Speculative feature count probe failed for '{typename}' "
                f"at WFS {version}: {detail}"
            )
            return None
        warn(
            f"Feature count probe (resultType=hits) failed for '{typename}' "
            f"at WFS {version}: {detail}. Continuing without a "
            "server feature count — auto-tiling and pagination cannot engage, "
            "so results from a server that caps responses may be incomplete."
        )
        return None

    # Parse XML response to find numberOfFeatures
    match = re.search(rb'numberOfFeatures="(\d+)"', content)
    if match:
        return int(match.group(1))

    # Try alternative attribute name
    match = re.search(rb'numberMatched="(\d+)"', content)
    if match:
        return int(match.group(1))

    # Server answered but reported no count — a normal outcome, not a failure.
    debug(f"WFS {version} hits response for '{typename}' carried no feature count")
    return None


_XSD_TEXT = {"string", "normalizedString", "token", "anyURI"}
_XSD_NUMBER = {
    *("decimal", "integer", "int", "long", "short", "byte"),
    *("nonNegativeInteger", "positiveInteger", "nonPositiveInteger", "negativeInteger"),
    *("unsignedLong", "unsignedInt", "unsignedShort", "unsignedByte"),
}

_IS_TIMESTAMP = (
    r"bool_and(regexp_full_match(c, '\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(\.\d{1,6})?"
    r"(Z|[+-]\d\d(:?\d\d)?)?') AND TRY_CAST(c AS TIMESTAMP) IS NOT NULL)"
)
#: With an offset in the column, the instant is kept, in UTC, and a value without one is UTC.
_TIMESTAMP_CASTS = (
    (f"{_IS_TIMESTAMP} AND NOT bool_or(regexp_matches(c, ':.*[-+Z]'))", "CAST(c AS TIMESTAMP)"),
    (
        _IS_TIMESTAMP,
        "CAST(CASE WHEN regexp_matches(c, ':.*[-+Z]') THEN c ELSE c || 'Z' END AS TIMESTAMPTZ)",
    ),
)

#: (aggregate condition, cast) per type, for a text column ``c`` without a declared type. Each
#: formats back to the text, so "01" stays text, except a timestamp, which is stored in UTC.
_LOSSLESS_CASTS = (
    (
        "bool_and(CAST(TRY_CAST(c AS BIGINT) AS VARCHAR) IS NOT DISTINCT FROM c)",
        "CAST(c AS BIGINT)",
    ),
    (
        # 12.0 is written "12.0" by some servers and "12" by others, but not both in one column.
        "bool_and(coalesce(isfinite(TRY_CAST(c AS DOUBLE)), false) AND c IN ("
        "CAST(TRY_CAST(c AS DOUBLE) AS VARCHAR),"
        " CAST(TRY_CAST(TRY_CAST(c AS DOUBLE) AS BIGINT) AS VARCHAR)) IS TRUE)"
        " AND NOT (bool_or(c NOT LIKE '%.%') AND bool_or(c LIKE '%.0'))",
        "CAST(c AS DOUBLE)",
    ),
    (
        "bool_and(c IN ('true', 'false')) OR bool_and(c IN ('True', 'False'))"
        " OR bool_and(c IN ('TRUE', 'FALSE'))",
        "CAST(c AS BOOLEAN)",
    ),
    ("bool_and(CAST(TRY_CAST(c AS DATE) AS VARCHAR) IS NOT DISTINCT FROM c)", "CAST(c AS DATE)"),
    ("bool_and(CAST(TRY_CAST(c AS TIME) AS VARCHAR) IS NOT DISTINCT FROM c)", "CAST(c AS TIME)"),
    *_TIMESTAMP_CASTS,
)

#: The same for a declared number: any spelling is fine, but an integer may not lose digits.
_NUMBER_CASTS = (
    (
        r"bool_and(regexp_full_match(trim(c), '[+-]?\d+') AND TRY_CAST(c AS BIGINT) IS NOT NULL)",
        "CAST(c AS BIGINT)",
    ),
    (
        r"bool_and(CASE WHEN regexp_full_match(trim(c), '[+-]?\d+')"
        r" THEN TRY_CAST(TRY_CAST(c AS DOUBLE) AS HUGEINT) = TRY_CAST(c AS HUGEINT) IS TRUE"
        r" ELSE regexp_full_match(trim(c), '[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?|-?INF|NaN')"
        r" AND TRY_CAST(c AS DOUBLE) IS NOT NULL END)",
        "CAST(c AS DOUBLE)",
    ),
)

#: XML dates and times can end in a zone. A date keeps its day; a time keeps a "Z" clock time.
_DATE_CASTS = (
    (
        r"bool_and(regexp_full_match(c, '\d{4}-\d\d-\d\d(Z|[+-]\d\d:\d\d)?')"
        " AND TRY_CAST(left(c, 10) AS DATE) IS NOT NULL)",
        "CAST(left(c, 10) AS DATE)",
    ),
)
_TIME_CASTS = (
    (
        r"bool_and(regexp_full_match(c, '\d\d:\d\d:\d\d(\.\d{1,6})?Z?')"
        " AND TRY_CAST(rtrim(c, 'Z') AS TIME) IS NOT NULL)",
        "CAST(rtrim(c, 'Z') AS TIME)",
    ),
)

_BOOLEAN_CASTS = (
    ("bool_and(lower(c) IN ('true', 'false', '1', '0'))", "lower(c) IN ('true', '1')"),
)


_DECLARED_CASTS: dict[str | None, tuple[tuple[str, str], ...]] = {
    "float": _NUMBER_CASTS[1:],
    "double": _NUMBER_CASTS[1:],
    "date": _DATE_CASTS + _LOSSLESS_CASTS,
    # Digits after the microseconds are cut: .NET servers send seven.
    "dateTime": (
        *((fits.replace("{1,6}", "+"), cast) for fits, cast in _TIMESTAMP_CASTS),
        *_LOSSLESS_CASTS,
    ),
    "time": _TIME_CASTS + _LOSSLESS_CASTS,
    "boolean": _BOOLEAN_CASTS,
}


def _casts_for(xsd_type: str | None) -> tuple[tuple[str, str], ...]:
    """The casts to try, in order, on a text column that the schema declares as ``xsd_type``."""
    if xsd_type in _XSD_TEXT:
        return ()
    if xsd_type in _XSD_NUMBER:
        return _NUMBER_CASTS
    return _DECLARED_CASTS.get(xsd_type, _LOSSLESS_CASTS)


def _is_list(column: pa.ChunkedArray) -> bool:
    return bool(pa.types.is_list(column.type) or pa.types.is_large_list(column.type))


def _infer_column_types(table: pa.Table, declared_types: dict[str, str]) -> pa.Table:
    """Give text columns the type the layer schema declares, or one that loses nothing.

    WFS servers often serialize every value as a quoted JSON string, and GML is all text.
    """
    columns = {}
    con = get_duckdb_connection()
    try:
        for name, column in zip(table.column_names, table.columns, strict=True):
            columns[name] = column
            declared = declared_types.get(name.removeprefix(_ATTRIBUTE_MARK))
            casts = _casts_for(declared)
            # A repeated GML element is a list. GDAL made lists of numbers, never of dates.
            is_list = declared in _XSD_NUMBER | {"float", "double", "boolean"} and _is_list(column)
            value_type = column.type.value_type if is_list else column.type
            is_text = value_type in (pa.string(), pa.large_string())
            if not casts or not is_text or column.null_count == len(column):
                continue
            values = "(SELECT unnest(c) AS c FROM _wfs_column)" if is_list else "_wfs_column"
            con.register("_wfs_column", pa.table({"c": column}))
            conditions = ", ".join(condition for condition, _ in casts)
            fits = fetch_one(con.execute(f"SELECT {conditions} FROM {values} WHERE c IS NOT NULL"))
            for fit, (_, cast_sql) in zip(fits, casts, strict=True):
                if fit:
                    if is_list:
                        cast_sql = f"list_transform(c, lambda c: {cast_sql})"
                    typed = con.sql(f"SELECT {cast_sql} FROM _wfs_column").arrow().read_all()
                    columns[name] = typed.column(0)
                    break
            con.unregister("_wfs_column")
        return pa.table(columns, metadata=table.schema.metadata)
    finally:
        con.close()


#: The types that the JSON reader cannot have guessed from text. Types are decided for the whole
#: column in _infer_column_types, so a page keeps the text.
_NOT_TEXT = ("BIGINT", "UBIGINT", "HUGEINT", "DOUBLE", "BOOLEAN", "MAP(")


def _type_with_text(sql_type: Any) -> str:
    """The SQL type, with text in place of each type that the JSON reader guessed from text."""
    if sql_type.id == "list":
        return f"{_type_with_text(sql_type.children[0][1])}[]"
    if sql_type.id == "struct":
        fields = (f"{quote_identifier(n)} {_type_with_text(t)}" for n, t in sql_type.children)
        return f"STRUCT({', '.join(fields)})"
    return str(sql_type) if str(sql_type).startswith(_NOT_TEXT) else "VARCHAR"


def _probe_properties(
    con: duckdb.DuckDBPyConnection, response_path: str, max_object_size: int
) -> list[tuple[str, str]] | None:
    """The attributes in feature.properties with the types to read; ``response_path`` is RAW.

    None unless it is a STRUCT: ``{}`` reads as MAP, null as JSON, and a missing key raises.
    """
    try:
        (properties,) = con.sql(
            f"""
            SELECT feature.properties
            FROM (
                SELECT unnest(features) AS feature
                FROM read_json_auto({sql_path(response_path)}, maximum_object_size={max_object_size})
            )
        """
        ).types
    except duckdb.BinderException as e:
        # Missing 'properties' key (malformed per RFC 7946). Match DuckDB's exact phrase, not any
        # binder error whose SQL excerpt happens to quote `.properties`.
        if 'Could not find key "properties" in struct' in str(e):
            return None
        raise
    except duckdb.NotImplementedException as e:
        if "Duplicate name" not in str(e):
            raise
        return _probe_colliding_properties(con, response_path, max_object_size)
    if properties.id != "struct":
        return None
    return [(name, _type_with_text(sql_type)) for name, sql_type in properties.children]


def _probe_colliding_properties(
    con: duckdb.DuckDBPyConnection, response_path: str, max_object_size: int
) -> list[tuple[str, str]]:
    """:func:`_probe_properties` for names that differ only in case, which no STRUCT can hold.

    shortcut: arrays and objects stay JSON text, so a page that types them fails the download.
    """
    columns = "{'features': 'STRUCT(properties JSON)[]'}"
    (structure,) = fetch_one(
        con.execute(f"""
            SELECT json_group_structure(feature.properties)
            FROM (
                SELECT unnest(features) AS feature
                FROM read_json(
                    {sql_path(response_path)}, columns={columns}, records=true,
                    maximum_object_size={max_object_size}
                )
            )
        """)
    )
    types = {"UBIGINT": "BIGINT", "BIGINT": "BIGINT", "DOUBLE": "DOUBLE", "BOOLEAN": "BOOLEAN"}
    return [
        (name, types.get(found, "VARCHAR") if isinstance(found, str) else "VARCHAR")
        for name, found in json.loads(structure).items()
    ]


#: An empty id, as text or JSON, or the one GeoTools makes up for a feature of a table without a
#: key: another one per request.
_UNUSABLE_FID = r'^"?"?$|fid-[-0-9a-f]+_[-0-9a-f]+_[-0-9a-f]+"?$'


def _fid_sql(expression: str) -> str:
    """The feature id in ``expression``, or NULL when it does not identify a feature."""
    return f"CASE WHEN NOT regexp_matches({expression}, '{_UNUSABLE_FID}') THEN {expression} END"


def _build_wfs_feature_query(
    response_path: str,
    extract_fid: bool,
    properties: list[tuple[str, str]] | None,
    max_object_size: int,
) -> str:
    """Build the SQL that extracts features from the GeoJSON at ``response_path`` (RAW).

    Without ``properties`` the query returns geometry only.
    """
    feature_type = "id JSON, geometry JSON"
    selected = f"{as_wkb_sql('ST_GeomFromGeoJSON(feature.geometry)')} AS {quote_identifier(BUILT_GEOMETRY_COLUMN)}"
    if extract_fid:
        # JSON text keeps 7 and "7" apart.
        selected = f"{_fid_sql('CAST(feature.id AS VARCHAR)')} AS _wfs_fid, {selected}"
    if properties and len({fold(name) for name, _ in properties}) < len(properties):
        feature_type += ", properties JSON"
        for name, sql_type in properties:
            pointer = sql_literal("/" + name.replace("~", "~0").replace("/", "~1"))
            value = f"json_extract_string(feature.properties, {pointer})"
            selected += f", CAST({value} AS {sql_type}) AS {quote_identifier(name)}"
    elif properties:
        attributes = ", ".join(
            f"{quote_identifier(name)} {sql_type}" for name, sql_type in properties
        )
        feature_type += f", properties STRUCT({attributes})"
        selected += ", unnest(feature.properties)"
    columns = f"{{'features': {sql_literal(f'STRUCT({feature_type})[]')}}}"
    return f"""
        SELECT {selected}
        FROM (
            SELECT unnest(features) AS feature
            FROM read_json(
                {sql_path(response_path)}, columns={columns}, records=true,
                maximum_object_size={max_object_size}
            )
        )
    """


def _read_count_and_server_crs(
    con: duckdb.DuckDBPyConnection, response_path: str
) -> tuple[int, str | None]:
    """Read the feature count and the server-declared CRS (None if absent) in a single pass.

    DuckDB cannot UNNEST an empty array, so callers must branch on the count.
    """
    row = fetch_one(
        con.execute(f"""
        SELECT
            json_array_length(content, '$.features') AS cnt,
            json_extract_string(content, '$.crs.properties.name') AS crs_name
        FROM read_text({sql_path(response_path)})
    """)
    )
    if not row:
        return 0, None
    feature_count = row[0] or 0
    server_crs = _normalize_crs(str(row[1])) if row[1] else None
    return feature_count, server_crs


# Content types that may carry GML, whatever outputFormat was requested. An
# ows:ExceptionReport uses the same types, so the GML parser must tell them apart.
_GML_CONTENT_TYPE_MARKERS: Final[tuple[str, ...]] = ("gml", "xml")

# Content types that are never a feature response: HTML and plain-text error
# pages returned with 200 OK.
_ERROR_PAGE_CONTENT_TYPE_MARKERS: Final[tuple[str, ...]] = ("html", "text/plain")

# GDAL reports a GML layer's CRS in the DuckDB column type, e.g. GEOMETRY('EPSG:4326').
# That is the server's own statement, like the GeoJSON `crs` member.


def _classify_wfs_content_type(content_type: str) -> str:
    """Classify a WFS response as ``"json"``, ``"gml"`` or ``"error"`` from its Content-Type.

    Unrecognized types count as JSON: some servers send GeoJSON as ``application/octet-stream``.
    """
    if not content_type:
        return "json"
    if "json" in content_type or "javascript" in content_type:
        return "json"
    if any(marker in content_type for marker in _ERROR_PAGE_CONTENT_TYPE_MARKERS):
        return "error"
    if any(marker in content_type for marker in _GML_CONTENT_TYPE_MARKERS):
        return "gml"
    return "json"


def _error_page_error(content_type: str, preview: str) -> WFSError:
    """Build the "server returned an error page" failure with a body preview.

    Keep the wording format-neutral: the GML path raises it too.
    """
    return WFSError(
        f"Expected a feature collection (GeoJSON or GML) but got {content_type}. "
        f"Server may have returned an error page:\n{preview}"
    )


def _read_body_preview(path: str) -> str:
    """Read the first 500 characters of a downloaded response body."""
    try:
        with open(path, encoding="utf-8", errors="replace") as handle:
            return handle.read(500)
    except OSError:  # pragma: no cover - the file was just written
        return ""


# An empty FeatureCollection is a few hundred bytes of markup; a body larger
# than this holds features and can skip the extra XML parse.
_EMPTY_GML_SNIFF_MAX_BYTES: Final = BYTES_PER_MIB

# FeatureCollection children that carry no features: bounds, metadata, or a
# featureMembers wrapper with nothing inside (GeoServer's GML 3.1 empty shape).
_EMPTY_GML_METADATA_CHILDREN: Final = frozenset({"boundedBy", "metadata"})


def _local_name(tag: str) -> str:
    """Strip the ``{namespace}`` prefix ElementTree puts on a qualified tag."""
    return tag.rpartition("}")[2]


# Every entity-expansion attack (billion laughs, quadratic blowup) needs one of
# these; a WFS FeatureCollection needs neither.
_DTD_MARKERS: Final = (b"<!doctype", b"<!entity")


def _declares_a_dtd(body: bytes) -> bool:
    """True when ``body`` declares a doctype or an entity, in any casing.

    Holds only for ASCII-compatible encodings, so reject UTF-16 and UTF-32 bodies separately.
    """
    lowered = body.lower()
    return any(marker in lowered for marker in _DTD_MARKERS)


# UTF-16/UTF-32 byte-order marks (the UTF-32 BE mark starts with NUL bytes and
# is also caught by the prolog NUL scan; it is listed for completeness).
_UTF16_UTF32_BOMS: Final = (b"\xff\xfe", b"\xfe\xff", b"\x00\x00\xfe\xff")

# How far to look for NUL bytes, which pad every ASCII character of a UTF-16 or UTF-32
# body. The prolog and root open tag of a real response fit well inside.
_XML_PROLOG_SNIFF_BYTES: Final = 256


def _xml_body_must_be_refused(body: bytes) -> bool:
    """True when an XML body may not be parsed, or handed to GDAL, at all.

    Refuses a DTD (entity-expansion attacks need one) and UTF-16/32, which hides one from the scan.
    """
    if body.startswith(_UTF16_UTF32_BOMS) or b"\x00" in body[:_XML_PROLOG_SNIFF_BYTES]:
        return True
    return _declares_a_dtd(body)


def _is_empty_gml_collection(body: bytes) -> bool:
    """True when ``body`` is a GML FeatureCollection holding zero features.

    Must run before GDAL sees the body: on Linux builds ``ST_Read`` *segfaults* on an empty one.
    """
    if len(body) > _EMPTY_GML_SNIFF_MAX_BYTES or _xml_body_must_be_refused(body):
        return False
    try:
        # Safe with stdlib ET: the checks above ruled out a DTD and non-ASCII-compatible encodings,
        # ET never resolves external entities, and the body is capped at 1MB.
        root = ET.fromstring(body)  # nosec B314
    except ET.ParseError:
        return False
    if _local_name(root.tag) != "FeatureCollection":
        return False
    for child in root:
        name = _local_name(child.tag)
        if name in _EMPTY_GML_METADATA_CHILDREN:
            continue
        if name == "featureMembers" and len(child) == 0:
            continue
        return False
    return True


def _gml_geometry_column(
    con: duckdb.DuckDBPyConnection, tmp_path: str, content_type: str
) -> tuple[str, dict[str, str], str | None] | None:
    """Return (geometry column, types of the others, CRS) of a GML file, or None if it has no layers.

    A body GDAL cannot open, such as an ``ows:ExceptionReport``, raises the error-page WFSError.
    """
    # At the next open GDAL reads the schema file it writes here, and prefers it to any other.
    source = f"ST_Read({sql_path(tmp_path)}, open_options := ['WRITE_GFS=YES'])"
    try:
        described = describe_query(con, f"SELECT * FROM {source}")
    except duckdb.IOException as e:
        if "contains no layers" in str(e):
            return None
        raise _error_page_error(content_type, _read_body_preview(tmp_path)) from e

    geometry_column: str | None = None
    server_crs: str | None = None
    other_columns: dict[str, str] = {}
    for name, column_type in described:
        parsed = parse_duckdb_geo_type(column_type)
        if geometry_column is None and parsed is not None and parsed[0] == "GEOMETRY":
            geometry_column = name
            server_crs = _normalize_crs(parsed[1]) if parsed[1] else None
        else:
            other_columns[name] = column_type

    if geometry_column is None:
        raise _error_page_error(content_type, _read_body_preview(tmp_path))

    return geometry_column, other_columns, server_crs


def _have_gml_fields_read_as_text(tmp_path: str) -> None:
    """Take the types out of the schema file that GDAL wrote beside the body: it reads "01" as 1."""
    # Not with GML_FIELDTYPES: GDAL on Windows does not see what Python puts in the environment,
    # and GDAL ignores it for a response that names its schema.
    path = Path(tmp_path).with_suffix(".gfs")
    # A date is asked for as a list: if it repeats, GDAL in DuckDB 2.0 keeps one value.
    date = rb"<Type>String(?=</Type>\s*<Subtype>(?:Date|Time|DateTime)<)"
    schema = re.sub(date, rb"<Type>StringList", path.read_bytes())
    schema = re.sub(rb"<Type>(?:Integer|Real)(List)?</Type>", rb"<Type>String\1</Type>", schema)
    path.write_bytes(re.sub(rb"<Subtype>\w+</Subtype>", b"", schema))


def _unwrap_single_values(table: pa.Table, names: list[str]) -> pa.Table:
    """Undo the lists of :func:`_have_gml_fields_read_as_text` for fields that never repeat."""
    # By position: an attribute can have the name of the geometry column.
    for i, (name, column) in enumerate(zip(table.column_names, table.columns, strict=True)):
        if name not in names or not _is_list(column):
            continue
        if (pc.max(pc.list_value_length(column)).as_py() or 0) <= 1:
            table = table.set_column(i, name, pc.list_element(column, 0))
    return table


def _parse_gml_response(
    con: duckdb.DuckDBPyConnection,
    tmp_path: str,
    extract_fid: bool,
    content_type: str,
    keep_gml_id: bool = False,
) -> pa.Table:
    """Parse a GML FeatureCollection into the same shape the GeoJSON path returns.

    Geometry lands in a WKB column named ``geometry``, and every server attribute is kept.
    """
    # No legitimate response has a DTD or is UTF-16/32. Do not fall through to GDAL: Linux
    # ST_Read segfaults on an empty FeatureCollection that has a DOCTYPE.
    body = Path(tmp_path).read_bytes()
    if _xml_body_must_be_refused(body):
        raise _error_page_error(content_type, _read_body_preview(tmp_path))

    # Decide from the bytes, before ST_Read: Linux GDAL segfaults on a zero-layer dataset.
    # Return geometry only, like the JSON path, so pagination sees an empty page.
    if _is_empty_gml_collection(body):
        debug("Empty GML response, returning empty table")
        return pa.table({BUILT_GEOMETRY_COLUMN: pa.array([], type=pa.binary())})

    return _read_gml_features(con, tmp_path, extract_fid, content_type, keep_gml_id)


def _read_gml_features(
    con: duckdb.DuckDBPyConnection,
    tmp_path: str,
    extract_fid: bool,
    content_type: str,
    keep_gml_id: bool,
) -> pa.Table:
    """Read a non-empty GML FeatureCollection through GDAL."""
    described = _gml_geometry_column(con, tmp_path, content_type)
    if described is None:
        debug("Empty GML response, returning empty table")
        return pa.table({BUILT_GEOMETRY_COLUMN: pa.array([], type=pa.binary())})
    geometry_column, other_columns, server_crs = described
    _have_gml_fields_read_as_text(tmp_path)

    # OGC_FID is synthesized by GDAL as a per-file row number, not server data.
    # Keeping it would give every page of a paginated fetch the same ids.
    excluded = [geometry_column]
    if "OGC_FID" in other_columns:
        excluded.append("OGC_FID")

    select_parts = [
        f"{as_wkb_sql(quote_identifier(geometry_column))} AS {quote_identifier(BUILT_GEOMETRY_COLUMN)}"
    ]
    # gml:id tells a row that came twice from an equal feature. GDAL writes '' (not NULL) when it
    # is missing, and a shared '' must not count as an id.
    if extract_fid and "gml_id" in other_columns:
        fid = _fid_sql("NULLIF(gml_id, '')")
        select_parts.append(f"{fid} AS _wfs_fid")
        if not keep_gml_id:
            excluded.append("gml_id")
    exclude_list = ", ".join(quote_identifier(c) for c in excluded)
    select_parts.append(f"* EXCLUDE({exclude_list})")

    query = f"SELECT {', '.join(select_parts)} FROM ST_Read({sql_path(tmp_path)})"
    table = con.sql(query).arrow().read_all()
    dates = [
        name for name, sql_type in other_columns.items() if sql_type.startswith(("DATE", "TIME"))
    ]
    return _with_server_crs(_unwrap_single_values(table, dates), server_crs)


def _accept_header_for(output_format: str | None) -> str:
    """Choose the Accept header for a requested outputFormat.

    Values like ``GML2`` are not media types, and None must not name one: both risk a 406.
    """
    if not output_format:
        return "*/*"
    return output_format if "/" in output_format else "*/*"


@dataclass
class _WfsDownload:
    """One downloaded GetFeature page: where it landed and how to parse it."""

    tmp_path: str
    content_type: str
    body_kind: str
    total_bytes: int
    started: float = 0.0


def _download_wfs_page(url: str, accept: str, tmp_dir: str) -> _WfsDownload:
    """One attempt at streaming a GetFeature response into ``tmp_dir``.

    ``httpx`` errors go to ``run_with_retry``; ``WFSError`` means retrying cannot help.
    """
    total_bytes = 0
    client = get_shared_http_client(timeout=_PAGE_TIMEOUT)

    # Per-request timeout: the shared client was usually built by the 60s feature-count
    # probe, and keeps that timeout.
    with client.stream(
        "GET",
        url,
        headers={"Accept": accept, "Accept-Encoding": "gzip, deflate"},
        timeout=_PAGE_TIMEOUT,
    ) as response:
        # Check HTTP status
        if response.status_code == 400:
            body = response.read().decode("utf-8", errors="replace")
            if "startindex" in body.lower():
                raise WFSError(
                    f"Server rejected paginated request (startIndex limit): {body.strip()}"
                )
            raise WFSError(
                status_error(url, response, WFS_CREDENTIALS_HINT, detail=body[:500]).message
            )
        response.raise_for_status()

        # HTML and text/plain are error pages sent with 200 OK. XML/GML may be a collection or
        # an ows:ExceptionReport, which the GML parser tells apart.
        content_type = response.headers.get("content-type", "").lower()
        body_kind = _classify_wfs_content_type(content_type)
        if body_kind == "error":
            preview = response.read().decode("utf-8", errors="replace")[:500]
            raise _error_page_error(content_type, preview)

        suffix = ".gml" if body_kind == "gml" else ".json"
        tmp_path = str(Path(tmp_dir) / f"response{suffix}")
        with open(tmp_path, "wb") as tmp_file:
            for chunk in response.iter_bytes(chunk_size=65536):
                tmp_file.write(chunk)
                total_bytes += len(chunk)

    return _WfsDownload(tmp_path, content_type, body_kind, total_bytes)


#: Marks an attribute named like the geometry column until :func:`_name_geometry`.
_ATTRIBUTE_MARK: Final = "_wfs_attribute_"


def _renamed(table: pa.Table, names: list[str]) -> pa.Table:
    """``table`` with new column names. ``rename_columns`` alone drops the server's CRS."""
    return table.rename_columns(names).replace_schema_metadata(table.schema.metadata)


def _mark_geometry_attributes(table: pa.Table, geometry: int | None = None) -> pa.Table:
    """Tell attributes called ``geometry``, in any case, apart from the column at ``geometry``."""
    if geometry is None:
        geometry = table.column_names.index(BUILT_GEOMETRY_COLUMN)
    return _renamed(
        table,
        [
            _ATTRIBUTE_MARK + name
            if i != geometry and fold(name) == BUILT_GEOMETRY_COLUMN
            else name
            for i, name in enumerate(table.column_names)
        ],
    )


def _suffix_case_collisions(table: pa.Table) -> pa.Table:
    """Rename ``Name`` beside ``name`` to ``Name_1``: DuckDB cannot tell them apart."""
    bare = [name.removeprefix(_ATTRIBUTE_MARK) for name in table.column_names]
    geometry = table.column_names.index(BUILT_GEOMETRY_COLUMN)
    del bare[geometry]
    names: list[str] = []
    for name in bare:
        free = unique_name(name, names) == name
        names.append(name if free else unique_name(name, [*names, *bare]))
        if not free:
            warn(f"Column '{name}' is now '{names[-1]}': another name differs only in case.")
    names.insert(geometry, BUILT_GEOMETRY_COLUMN)
    return _mark_geometry_attributes(_renamed(table, names), geometry)


def _name_geometry(table: pa.Table) -> tuple[pa.Table, str]:
    """``(table, geometry column)``: attributes keep their names, and the geometry gets a free one."""
    names = [name.removeprefix(_ATTRIBUTE_MARK) for name in table.column_names]
    index = table.column_names.index(BUILT_GEOMETRY_COLUMN)
    names[index] = unique_name(BUILT_GEOMETRY_COLUMN, names[:index] + names[index + 1 :])
    if names[index] != BUILT_GEOMETRY_COLUMN:
        warn(f"The layer has an attribute named 'geometry'; the geometry is '{names[index]}'.")
    return _renamed(table, names), names[index]


def _fetch_wfs_page(
    url: str,
    extract_fid: bool = False,
    max_retries: int = DEFAULT_MAX_RETRIES,
    retry_delay: float = DEFAULT_RETRY_DELAY,
    output_format: str | None = None,
    keep_gml_id: bool = False,
) -> pa.Table:
    """Fetch a WFS page via httpx, with retries, and parse it with DuckDB locally.

    The *response* Content-Type picks the parser: some servers ignore the requested outputFormat.
    """
    import httpx

    with ExitStack() as stack:
        accept = _accept_header_for(output_format)
        attempts_made = 0

        def attempt() -> _WfsDownload:
            nonlocal attempts_made
            start_time = time.time()
            if attempts_made > 0:
                debug(f"Retry {attempts_made}/{max_retries - 1}: {url[:80]}...")
            else:
                debug(f"Fetching: {url[:100]}...")
            attempts_made += 1

            # Use a temp *directory*, not a temp file: GDAL writes a .gfs sidecar next to a
            # schema-less GML body, and only a directory cleanup removes it too.
            with ExitStack() as attempt_stack:
                tmp_dir = attempt_stack.enter_context(scratch_dir(prefix="gpio-wfs-"))
                download = _download_wfs_page(url, accept, tmp_dir)
                stack.enter_context(attempt_stack.pop_all())
            download.started = start_time
            download_time = time.time() - start_time
            size_mb = bytes_to_mb(download.total_bytes)
            debug(f"Downloaded {size_mb:.1f} MB in {download_time:.1f}s")
            return download

        try:
            download = run_with_retry(attempt, max_retries=max_retries, retry_delay=retry_delay)
        except (httpx.HTTPStatusError, RetryExhaustedError) as e:
            error, cause = final_request_error(
                url, e, max_retries=max_retries, credentials=WFS_CREDENTIALS_HINT
            )
            raise WFSError(error.message) from cause

        tmp_path = download.tmp_path
        content_type, body_kind = download.content_type, download.body_kind
        start_time = download.started

        con = None
        try:
            con = get_duckdb_connection(load_spatial=True, load_httpfs=False)

            if body_kind == "gml":
                parse_start = time.time()
                table = _parse_gml_response(con, tmp_path, extract_fid, content_type, keep_gml_id)
                debug(
                    f"Parsed {table.num_rows:,} GML rows in {time.time() - parse_start:.1f}s "
                    f"(total: {time.time() - start_time:.1f}s)"
                )
                return _mark_geometry_attributes(table)

            # One scan reads both the count (DuckDB can't UNNEST empty JSON arrays) and the
            # authoritative CRS the server reported, if any.
            feature_count, server_crs = _read_count_and_server_crs(con, tmp_path)

            if feature_count == 0:
                debug("Empty response, returning empty table")
                empty = pa.table({BUILT_GEOMETRY_COLUMN: pa.array([], type=pa.binary())})
                return _with_server_crs(empty, server_crs)

            properties = _probe_properties(con, tmp_path, _json_object_size_for(tmp_path))
            if properties is None:
                debug("The features have no attributes, returning a geometry-only table")

            parse_start = time.time()
            query = _build_wfs_feature_query(
                tmp_path, extract_fid, properties, _json_object_size_for(tmp_path)
            )

            result = con.sql(query)
            table = result.arrow().read_all()

            parse_time = time.time() - parse_start
            total_time = time.time() - start_time
            debug(f"Parsed {table.num_rows:,} rows in {parse_time:.1f}s (total: {total_time:.1f}s)")
            return _with_server_crs(_mark_geometry_attributes(table), server_crs)
        except WFSError:
            raise
        except Exception as e:
            raise WFSError(f"Failed to parse WFS response: {e}") from e
        finally:
            if con:
                con.close()


def _generate_tile_grid(
    bbox: tuple[float, float, float, float],
    num_tiles: int,
) -> list[tuple[float, float, float, float]]:
    """Generate a grid of roughly square tile bboxes covering the given bbox."""
    import math

    if num_tiles <= 1:
        return [bbox]

    xmin, ymin, xmax, ymax = bbox
    width = xmax - xmin
    height = ymax - ymin

    if width <= 0 or height <= 0:
        return [bbox]

    aspect = width / height
    cols = max(1, round(math.sqrt(num_tiles * aspect)))
    rows = max(1, math.ceil(num_tiles / cols))

    dx = width / cols
    dy = height / rows

    tiles = []
    for r in range(rows):
        for c in range(cols):
            tiles.append(
                (
                    xmin + c * dx,
                    ymin + r * dy,
                    xmin + (c + 1) * dx,
                    ymin + (r + 1) * dy,
                )
            )

    return tiles


def _refine_tiles_adaptive(
    tiles: list[tuple[float, float, float, float]],
    service_url: str,
    typename: str,
    version: str,
    crs: str,
    axis_order: str,
    max_per_tile: int,
    max_depth: int = 8,
) -> list[tuple[float, float, float, float]]:
    """Recursively split tiles over ``max_per_tile`` features into 4 quadrants.

    Probes the server's feature count for each tile.
    """

    def _count(bbox: tuple[float, float, float, float], depth: int) -> int | None:
        if depth >= max_depth:
            return None
        return _get_feature_count(
            service_url,
            typename,
            version,
            bbox=bbox,
            crs=crs,
            axis_order=axis_order,
        )

    def _subdivide(
        bbox: tuple[float, float, float, float], count: int | None, depth: int
    ) -> list[tuple[float, float, float, float]]:
        if count == 0:
            return []

        if count is None or count <= max_per_tile:
            return [bbox]

        xmin, ymin, xmax, ymax = bbox
        mx = (xmin + xmax) / 2
        my = (ymin + ymax) / 2

        quadrants = [
            (xmin, ymin, mx, my),
            (mx, ymin, xmax, my),
            (xmin, my, mx, ymax),
            (mx, my, xmax, ymax),
        ]

        counts = [_count(q, depth + 1) for q in quadrants]
        # Splitting divides nothing: the server may ignore the bbox. Its count can move meanwhile.
        if all(c is not None and c > max_per_tile and c >= 0.9 * count for c in counts):
            return [bbox]

        result = []
        for q, q_count in zip(quadrants, counts, strict=True):
            result.extend(_subdivide(q, q_count, depth + 1))
        return result

    refined = []
    for tile in tiles:
        refined.extend(_subdivide(tile, _count(tile, 0), 0))
    return refined


def _deduplicate_tiles(tiles: list[pa.Table]) -> pa.Table:
    """Combine same-schema tiles, keep each feature once, and drop the _wfs_fid column.

    Matches by content: features can share a point, and some servers number ids per response.
    """
    # Equal rows inside one tile are separate features, so each tile's repeats are numbered.
    # Columns go by position, because DuckDB cannot tell "Name" from "name".
    names = [name for name in tiles[0].column_names if name != "_wfs_fid"]
    positions = [f"c{i}" for i in range(len(names))]
    if "_wfs_fid" not in tiles[0].column_names:
        tiles = [t.append_column("_wfs_fid", pa.nulls(t.num_rows, pa.string())) for t in tiles]
    table = pa.concat_tables(
        t.select([*names, "_wfs_fid"])
        .rename_columns([*positions, "_wfs_fid"])
        .append_column("tile", pa.repeat(i, t.num_rows))
        for i, t in enumerate(tiles)
    )
    columns = ", ".join(positions)

    con = get_duckdb_connection(load_spatial=False, load_httpfs=False)

    try:
        con.register("tile_data", table)
        return (
            con.sql(f"""
                SELECT {columns}
                FROM (
                    SELECT DISTINCT {columns}, repeat_number
                    FROM (
                        SELECT {columns}, ROW_NUMBER() OVER (
                            PARTITION BY tile, {columns}
                        ) AS repeat_number
                        FROM (
                            -- A row with the same id came twice, in two pages of the tile.
                            FROM tile_data
                            QUALIFY _wfs_fid IS NULL OR ROW_NUMBER() OVER (
                                PARTITION BY tile, _wfs_fid, {columns}
                            ) = 1
                        )
                    )
                )
            """)
            .arrow()
            .read_all()
            .rename_columns(names)
        )
    finally:
        con.close()


def _warn_if_tiles_differ(held: int, expected: int) -> None:
    """Warn when the tiles do not hold the features that the server's count promises."""
    if held != expected:
        reason = (
            "Features without a geometry, or outside the extent the layer advertises, are in no tile."
            if held < expected
            else "The layer may have changed during the download."
        )
        warn(
            f"By the server's count this download has {expected:,} features, and the tiles hold "
            f"{held:,}. {reason}"
        )


def _shared_schema(tables: list[pa.Table]) -> pa.Schema:
    """The schema that holds every table. A column without values, read as text, has no say."""
    voting = [
        pa.schema(
            field.with_type(pa.null()) if column.null_count == len(column) else field
            for field, column in zip(table.schema, table.columns, strict=True)
        )
        for table in tables
    ]
    as_read = _compute_unified_schema([table.schema for table in tables])
    return pa.schema(
        as_read.field(field.name) if pa.types.is_null(field.type) else field
        for field in _compute_unified_schema(voting)
    )


def _merge_tiles(tables: list[pa.Table]) -> pa.Table:
    """The distinct features of the tiles, in one schema."""
    # Tiles can differ in types (e.g., int64 vs decimal128).
    if len(tables) > 1:
        unified_schema = _shared_schema(tables)
        tables = [
            _cast_table_to_schema(t, unified_schema, page_info=f"tile {i + 1}")
            for i, t in enumerate(tables)
        ]
    before_dedup = sum(t.num_rows for t in tables)
    combined = _deduplicate_tiles(tables)
    if before_dedup != combined.num_rows:
        debug(f"Deduplicated: {before_dedup:,} → {combined.num_rows:,}")
    return combined


def _fetch_with_spatial_tiles(
    service_url: str,
    typename: str,
    version: str,
    total_count: int,
    startindex_limit: int,
    layer_bbox: tuple[float, float, float, float],
    crs: str,
    max_workers: int = 1,
    page_size: int = DEFAULT_WFS_PAGE_SIZE,
    axis_order: str = "auto",
    max_features: int | None = None,
    sort_by: str | None = None,
    output_format: str | None = None,
) -> pa.Table:
    """Fetch a large WFS dataset by spatial tiles, deduplicating features on tile boundaries.

    For servers that cap startIndex, which makes full pagination impossible.
    """
    import math

    max_per_tile = startindex_limit
    num_tiles = max(2, math.ceil(total_count / (max_per_tile * 0.8)))

    progress(f"Auto-tiling: splitting {total_count:,} features into ~{num_tiles} spatial tiles...")

    tiles = _generate_tile_grid(layer_bbox, num_tiles)

    progress(f"Refining {len(tiles)} tiles (checking feature counts per tile)...")
    tiles = _refine_tiles_adaptive(
        tiles,
        service_url,
        typename,
        version,
        crs=crs,
        axis_order=axis_order,
        max_per_tile=max_per_tile,
    )

    progress(f"Fetching {len(tiles)} tiles...")

    all_tables = []
    for i, tile_bbox in enumerate(tiles):
        debug(f"Tile {i + 1}/{len(tiles)}: bbox={tile_bbox}")
        tile_table = fetch_all_features_duckdb(
            service_url,
            typename,
            version,
            max_features=max_features,
            bbox=tile_bbox,
            crs=crs,
            max_workers=max_workers,
            page_size=page_size,
            axis_order=axis_order,
            extract_fid=True,
            sort_by=sort_by,
            output_format=output_format,
            accept_partial=True,
        )
        if tile_table.num_rows > 0:
            all_tables.append(tile_table)
        progress(f"Tile {i + 1}/{len(tiles)}: {tile_table.num_rows:,} features")
        if (
            max_features
            and sum(t.num_rows for t in all_tables) >= max_features
            and _merge_tiles(all_tables).num_rows >= max_features
        ):
            break

    if not all_tables:
        _warn_if_tiles_differ(0, total_count)
        raise EmptyLayerError(typename)

    # All tiles share one server CRS; capture before schema unification drops it.
    server_crs = _read_server_crs(all_tables[0])

    combined = _merge_tiles(all_tables).slice(0, max_features)
    _warn_if_tiles_differ(combined.num_rows, total_count)
    return _with_server_crs(combined, server_crs)


def _rows_reachable(startindex_limit: int, page_size: int) -> int:
    """How many rows pages that start at multiples of ``page_size`` can reach."""
    return startindex_limit // page_size * page_size + page_size


def _startindex_error(startindex_limit: int, reachable: int, total: int) -> WFSError:
    return WFSError(
        f"Server limits startIndex to {startindex_limit:,}, so only "
        f"{reachable:,} of {total:,} features are reachable via pagination.\n\n"
        f"Options:\n"
        f"  1. Use --auto-tile to subdivide into spatial tiles, with a --page-size that the "
        f"server sends in full\n"
        f"  2. Use --limit {reachable}, and no --bbox-mode local, to fetch only what's reachable\n"
        f"  3. Use --bbox with --bbox-mode server to filter to a smaller region\n"
        f"  4. Download the dataset directly from the provider's bulk download service"
    )


def _probe_startindex_limit(
    service_url: str,
    typename: str,
    version: str,
    crs: str | None = None,
    axis_order: str = "auto",
    output_format: str | None = None,
) -> int | None:
    """Return the server's startIndex limit, or None if none was found *or* the probe failed.

    A failed probe warns, because paginating past an unknown cap can silently truncate results.
    """
    import httpx

    probe_offset = 50001
    url = _build_wfs_url(
        service_url,
        typename,
        version,
        max_features=1,
        start_index=probe_offset,
        crs=crs,
        axis_order=axis_order,
        output_format=output_format,
    )

    try:
        client = get_shared_http_client(timeout=_PROBE_TIMEOUT)
        # Per-request timeout, so this probe neither inherits nor pins the
        # shared client's timeout.
        response = client.get(
            url, headers={"Accept-Encoding": "gzip, deflate"}, timeout=_PROBE_TIMEOUT
        )
        if response.status_code == 400:
            body = response.text.lower()
            if "startindex" in body:
                import re as _re

                match = _re.search(r"startindex.*?(\d[\d.,]+)", body)
                if match:
                    limit_str = match.group(1).replace(",", "").replace(".", "")
                    try:
                        return int(limit_str)
                    except ValueError:
                        pass
                return 50000
        return None
    except (WFSError, httpx.HTTPError, OSError) as e:
        # Expected transport failures degrade to "no limit known", but say so: that re-enables
        # unbounded pagination. Programming errors still surface.
        warn(
            f"startIndex limit probe failed for '{typename}' at WFS {version}: "
            f"{type(e).__name__}: {e}. Continuing without a known startIndex "
            "cap — pagination past a server's limit may return truncated or "
            "rejected pages."
        )
        return None


def _build_wfs_url(
    service_url: str,
    typename: str,
    version: str = "1.1.0",
    max_features: int | None = None,
    start_index: int | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    crs: str | None = None,
    axis_order: str = "auto",
    sort_by: str | None = None,
    output_format: str | None = None,
) -> str:
    """Build a WFS GetFeature URL with pagination support.

    ``output_format`` None omits ``outputFormat``, so the server replies in its own default.
    """
    clean_url = _clean_service_url(service_url)

    params = {
        "service": "WFS",
        "version": version,
        "request": "GetFeature",
        "typeNames" if version == "2.0.0" else "typeName": typename,
    }

    if output_format:
        params["outputFormat"] = output_format

    if max_features is not None:
        # WFS 2.0 uses count, WFS 1.x uses maxFeatures
        if version == "2.0.0":
            params["count"] = str(max_features)
        else:
            params["maxFeatures"] = str(max_features)

    if start_index is not None and start_index > 0 and version != "1.0.0":
        params["startIndex"] = str(start_index)

    # srsName sets the CRS of the returned data, independent of bbox. WFS 1.0.0 has no
    # srsName parameter.
    if crs and version != "1.0.0":
        params["srsName"] = crs

    if bbox and crs:
        params["bbox"] = _build_bbox_param(bbox, crs, version, axis_order)

    # sortBy is required for stable pagination on PK-less layers
    if sort_by and version != "1.0.0":
        params["sortBy"] = sort_by

    return _merge_query_params(clean_url, params)


def _single_fetch_mode(
    service_url: str,
    typename: str,
    version: str,
    max_features: int | None,
    bbox: tuple[float, float, float, float] | None,
    crs: str | None,
    axis_order: str,
    extract_fid: bool,
    output_format: str | None = None,
) -> pa.Table:
    """
    Fetch all features in a single request.

    Used when the dataset is small enough to fit in one request.
    """
    url = _build_wfs_url(
        service_url,
        typename,
        version,
        max_features=max_features,
        bbox=bbox,
        crs=crs,
        axis_order=axis_order,
        output_format=output_format,
    )
    return _fetch_wfs_page(url, extract_fid=extract_fid, output_format=output_format)


def _row_keys(table: pa.Table) -> tuple[list, bool]:
    """A hash per row of a page, id included, and whether each row has an id of its own.

    An id alone does not name a feature: some servers number the features of each response.
    """
    # A made-up gml_id differs between two answers with the same row.
    rows = table.select([name for name in table.column_names if name != "gml_id"])
    cells = []
    for position, column in enumerate(rows.schema):
        # Two pages can read one value as other types, or leave out a column without values.
        cell = f"c{position}"
        if pa.types.is_integer(column.type) or pa.types.is_floating(column.type):
            cell = f"CAST({cell} AS DOUBLE)"
        elif pa.types.is_nested(column.type):
            cell = f"CAST({cell} AS VARCHAR)"
        name = sql_literal(column.name)
        cells.append(f"CASE WHEN {cell} IS NOT NULL THEN {name} || hash({cell}) END")
    con = get_duckdb_connection(load_spatial=False, load_httpfs=False)
    try:
        con.register("_wfs_page", rows.rename_columns([f"c{i}" for i in range(len(cells))]))
        query = f"SELECT hash(concat_ws(' ', {', '.join(cells)})) AS key FROM _wfs_page"
        keys = con.sql(query).arrow().read_all()["key"].to_pylist()
    finally:
        con.close()
    ids = table["_wfs_fid"] if "_wfs_fid" in table.column_names else None
    return keys, ids is not None and pc.count_distinct(ids, mode="only_valid").as_py() == len(ids)


def _warn_if_ids_hide_repeats(pages: list[pa.Table]) -> None:
    """Warn about equal rows when ids are numbered per response, and so differ for one feature."""
    if not pages:
        return
    ids = pa.concat_tables(
        page.select(["_wfs_fid"]).cast(pa.schema([("_wfs_fid", pa.large_string())]))
        for page in pages
    )["_wfs_fid"]
    if pc.count_distinct(ids).as_py() == len(ids):
        return
    keys = [key for page in pages for key in _row_keys(page.drop(["_wfs_fid"]))[0]]
    if repeated := len(keys) - len(set(keys)):
        warn_of_equal_rows(repeated)


def _without_ids(pages: list[pa.Table]) -> list[pa.Table]:
    return [p.drop(["_wfs_fid"]) if "_wfs_fid" in p.column_names else p for p in pages]


def fetch_all_features_duckdb(
    service_url: str,
    typename: str,
    version: str = "1.1.0",
    max_features: int | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    crs: str | None = None,
    max_workers: int = 1,
    page_size: int = DEFAULT_WFS_PAGE_SIZE,
    axis_order: str = "auto",
    extract_fid: bool = False,
    sort_by: str | None = None,
    total_count: int | None = None,
    output_format: str | None = None,
    accept_partial: bool = False,
    count_version: str | None = None,  # of total_count, when it is not ``version``
) -> pa.Table:
    """Fetch WFS features as an Arrow table, paginating and parallelizing by ``max_workers``.

    Raises MissingRowsError when the server sends fewer than it counts; ``accept_partial`` warns.
    """

    def _recount(at_version: str = count_version or version) -> int | None:
        count = _get_feature_count(
            service_url,
            typename,
            at_version,
            bbox=bbox,
            crs=crs,
            axis_order=axis_order,
        )
        return min(count, max_features) if count is not None and max_features else count

    def _check(received: int) -> None:
        if total_count is None or received > total_count:
            if received != max_features:
                warn(
                    f"The server gives no usable feature count for '{typename}', so gpio cannot "
                    "check that the download is complete. A server that caps its responses may "
                    "have left features out."
                )
            return
        try:
            check_row_count(received, total_count, _recount)
        except MissingRowsError as e:
            if accept_partial:
                warn(e.finding)
            elif count_version not in (None, version) and _recount(version) == received:
                # Either count can be the wrong one, and a complete download must not fail.
                warn(
                    f"The server counts {e.expected:,} features in WFS {count_version}, but "
                    f"{received:,} in WFS {version}, which is what it sent."
                )
            else:
                way_through = "--no-auto-tile (Python: auto_tile=False)"
                raise MissingRowsError(received, e.expected, way_through) from e

    # Use provided count or query at this version
    if total_count is None:
        total_count = _recount()
    elif max_features:
        total_count = min(total_count, max_features)

    # Single request for small datasets or when count is unknown
    needs_pagination = (
        bool(total_count) and version != "1.0.0" and (max_features or total_count or 0) > page_size
    )

    if not needs_pagination:
        if total_count:
            progress(f"Fetching {total_count:,} features...")
        else:
            progress("Fetching features...")

        table = _single_fetch_mode(
            service_url,
            typename,
            version,
            max_features,
            bbox,
            crs,
            axis_order,
            extract_fid,
            output_format=output_format,
        )
        # total_count is already capped at max_features. A --limit above what
        # the layer holds is not a shortfall to page for.
        expected = total_count or max_features
        if total_count == 0 and table.num_rows == 0:
            return table
        if max_features:
            table = table.slice(0, max_features)
        if expected and table.num_rows < expected and version != "1.0.0":
            # Server returned fewer than expected — likely has a maxFeatures cap.
            # Fall through to adaptive pagination to fetch the rest.
            needs_pagination = True
            page_size = table.num_rows or page_size
        else:
            _check(table.num_rows)
            return table

    # Paginated mode — sequential (max_workers=1) or parallel
    effective_total = max_features if max_features else total_count

    # Guard: pagination requires a known count
    if effective_total is None:
        warn("Cannot determine feature count; falling back to single request mode.")
        return _single_fetch_mode(
            service_url,
            typename,
            version,
            max_features,
            bbox,
            crs,
            axis_order,
            extract_fid,
            output_format=output_format,
        )

    # Probe for server-side startIndex limit (skip for tile fetches)
    startindex_limit = None
    if not extract_fid:
        startindex_limit = _probe_startindex_limit(
            service_url,
            typename,
            version,
            crs=crs,
            axis_order=axis_order,
            output_format=output_format,
        )
        if startindex_limit is not None:
            # A --limit can be above what the layer holds, so it is not compared.
            max_reachable = _rows_reachable(startindex_limit, page_size)
            if total_count and total_count > max_reachable:
                raise _startindex_error(startindex_limit, max_reachable, total_count)

    num_pages = (effective_total + page_size - 1) // page_size
    actual_workers = min(max_workers, num_pages)

    progress(
        f"Fetching {effective_total:,} features in {num_pages} pages "
        f"using {actual_workers} {'worker' if actual_workers == 1 else 'workers'}..."
    )

    def _fetch(offset: int, count: int) -> Page:
        if startindex_limit is not None and offset > startindex_limit:
            if total_count and offset < total_count:
                raise _startindex_error(startindex_limit, offset, total_count)
            return Page(None, [])
        url = _build_wfs_url(
            service_url,
            typename,
            version,
            max_features=count,
            start_index=offset,
            bbox=bbox,
            crs=crs,
            axis_order=axis_order,
            sort_by=sort_by,
            output_format=output_format,
        )
        try:
            table = _fetch_wfs_page(
                url, extract_fid=True, output_format=output_format, keep_gml_id=not extract_fid
            )
        except Exception as e:
            raise WFSError(f"Failed to fetch {count:,} features at offset {offset:,}: {e}") from e
        if max_features:
            # A server that ignores the count can send rows past the user's limit.
            table = table.slice(0, effective_total - offset)
        debug(f"Offset {offset:,}: {table.num_rows:,} of {count:,} features")
        keys, unique = _row_keys(table)
        return Page(table, keys, unique)

    tables = []
    unique_ids = []
    try:
        for page in fetch_pages(
            _fetch, total=effective_total, page_size=page_size, workers=actual_workers
        ):
            tables.append(page.content)
            unique_ids.append(page.unique_keys)
    except RepeatedRowsError as e:
        rows_before = e.received if isinstance(e, RepeatedPageError) else None
        message = f"{e} Naming a unique attribute with --sort-by (Python: sort_by) can help."
        if rows_before and max_features:
            message = f"{e} Without --limit, gpio can download the layer in spatial tiles."
        if rows_before and rows_before == total_count:
            debug("The server repeats its rows after the last one.")
        elif accept_partial:
            warn(message)
        else:
            message += " --no-auto-tile (Python: auto_tile=False) accepts what the server sends."
            if rows_before:
                raise _OffsetIgnoredError(message, rows_before) from e
            raise WFSError(message) from e
    else:
        # Without unique ids in a page, fetch_pages warns about the equal rows that it finds.
        _warn_if_ids_hide_repeats(tables if all(unique_ids) else [])
    if not extract_fid:
        tables = _without_ids(tables)
    _check(sum(table.num_rows for table in tables))
    if not tables:
        raise EmptyLayerError(typename)

    # All pages come from the same layer/request, so they share one server CRS.
    # Capture it before schema unification, which drops metadata.
    server_crs = _read_server_crs(tables[0])

    # Unify schemas to handle type mismatches across pages (e.g., int64 vs decimal128)
    if len(tables) > 1:
        unified_schema = _shared_schema(tables)
        tables = [
            _cast_table_to_schema(t, unified_schema, page_info=f"page {i + 1}")
            for i, t in enumerate(tables)
        ]

    combined = pa.concat_tables(tables)
    debug(f"Combined {len(tables)} pages: {combined.num_rows:,} total features")

    return _with_server_crs(combined, server_crs)


def _looks_like_server_cap(count: int) -> bool:
    """Check if a feature count looks like a server-imposed cap (a round number).

    Allows 0.1% tolerance, since parallel workers may drift slightly past the exact cap.
    """
    if count <= 0:
        return False
    # Check for common cap values with ±0.1% tolerance for parallel-worker drift
    common_caps = {1000000, 500000, 100000, 50000, 10000}
    for cap in common_caps:
        if abs(count - cap) <= cap * 0.001:
            return True
    # Check if it's a round number (divisible by 10000 with at least 5 digits)
    if count >= 10000 and count % 10000 == 0:
        return True
    return False


def _is_capped(received: int, expected: int, shortfall: Exception | None) -> bool:
    """Whether the server held back features that smaller requests can get."""
    ignores_offset = isinstance(shortfall, _OffsetIgnoredError)
    return received < expected and (ignores_offset or _looks_like_server_cap(received))


def _get_tiling_bbox(
    user_bbox: tuple[float, float, float, float] | None,
    use_server_bbox: bool,
    layer_info: WFSLayerInfo,
    crs: str = "EPSG:4326",
) -> tuple[float, float, float, float] | None:
    """Get the bbox to tile, in the request CRS and x,y order, or None if there is none usable.

    A layer bbox that crosses the antimeridian gives None: a midpoint split cannot tile it.
    """
    if user_bbox and use_server_bbox:
        # wfs_to_table has refused a wrapped user bbox already (refuse_wrap).
        return user_bbox
    if not layer_info.bbox:
        return None
    if BBox(*layer_info.bbox).crosses_antimeridian(geographic=True):
        warn("The layer bbox crosses the antimeridian, so auto-tiling is off.")
        return None
    if crs_equal(crs, "EPSG:4326"):
        return layer_info.bbox
    try:
        lon_lat = _clip_to_area_of_use(layer_info.bbox, _normalize_crs(crs))
        if lon_lat is None:
            warn(
                f"The layer bbox lies outside the area {crs} is defined for, so auto-tiling is off."
            )
            return None
        return _lon_lat_bbox_in_crs(lon_lat, crs)
    except Exception as e:
        warn(f"Could not reproject the layer bbox into {crs}, so auto-tiling is off: {e}")
        return None


def _lon_lat_bbox_in_crs(
    lon_lat: tuple[float, float, float, float], crs: str
) -> tuple[float, float, float, float]:
    """Reproject a lon/lat bbox into ``crs``, in x,y order. Raises when pyproj cannot.

    Do not use ``always_xy``: PROJ leaves EPSG:5513 (Krovak) as is, so it would be swapped twice.
    """
    from pyproj import Transformer

    transformer = Transformer.from_crs("OGC:CRS84", _normalize_crs(crs), always_xy=False)
    a0_min, a1_min, a0_max, a1_max = transformer.transform_bounds(*lon_lat)
    axes = _bbox_axes(crs)
    if axes and axes.north_first:
        return (a1_min, a0_min, a1_max, a0_max)
    return (a0_min, a1_min, a0_max, a1_max)


def _clip_to_area_of_use(
    lon_lat: tuple[float, float, float, float], crs: str
) -> tuple[float, float, float, float] | None:
    """Clip a lon/lat bbox to the area of use of ``crs``, or None if they miss.

    Longitude is left alone when the area of use crosses the antimeridian (EPSG:4269).
    """
    target = load_crs(crs)
    if target is None:
        raise ValueError(
            clean_error_text(f"pyproj cannot read the CRS {clean_error_text(crs)[:200]!r}")
        )
    area = target.area_of_use
    xmin, ymin, xmax, ymax = lon_lat
    if area is None:
        return lon_lat
    ymin, ymax = max(ymin, area.south), min(ymax, area.north)
    if area.west <= area.east:
        xmin, xmax = max(xmin, area.west), min(xmax, area.east)
    if xmin >= xmax or ymin >= ymax:
        return None
    return (xmin, ymin, xmax, ymax)


def _output_crs_projjson(crs: str) -> dict:
    """PROJJSON for the CRS the output is labelled with, or a refusal.

    Must refuse an unresolved label: omitting ``crs`` would declare the data OGC:CRS84.
    """
    try:
        return projjson_for_label(crs)
    except UnresolvableCRSError as e:
        debug(f"pyproj could not read CRS {crs[:200]!r}: {e}")
        raise WFSError(
            f"gpio could not resolve the CRS {crs[:200]!r}, so it cannot label the "
            "coordinates. Writing the file without a CRS would mark them as lon/lat "
            "(OGC:CRS84). Ask the service for an EPSG CRS it offers with --output-crs."
        ) from e


def _label_timestamps_as_utc(table: pa.Table) -> pa.Table:
    """DuckDB labels the timestamps that it returns with the zone of this machine."""
    fields = [
        field.with_type(pa.timestamp(field.type.unit, tz="UTC"))
        if pa.types.is_timestamp(field.type) and field.type.tz
        else field
        for field in table.schema
    ]
    return table.cast(pa.schema(fields, metadata=table.schema.metadata))


def _filter_locally(table: pa.Table, bbox: tuple[float, float, float, float], crs: str) -> pa.Table:
    """Keep the features that intersect ``bbox``, which is in ``crs``."""
    debug("Applying local bbox filter...")
    # The DuckDB roundtrip below drops Arrow schema metadata, including the server-declared
    # CRS. Capture it first and re-attach afterwards.
    server_crs = _read_server_crs(table)
    # The bbox is in the requested CRS, but the geometries are in the CRS the server returned.
    # Align them so the filter doesn't drop valid rows.
    filter_bbox: tuple[float, float, float, float] = bbox
    if server_crs and not crs_equal(server_crs, crs):
        filter_bbox = _reproject_bbox_for_local_filter(bbox, crs, server_crs)
    filter_sql = _build_local_bbox_filter(filter_bbox, BUILT_GEOMETRY_COLUMN)
    con = get_duckdb_connection(load_spatial=True, load_httpfs=False)
    try:
        con.register("features", table)
        filtered = con.sql(f"SELECT * FROM features WHERE {filter_sql}").arrow()
        table = _with_server_crs(filtered.read_all(), server_crs)
        debug(f"After local filter: {table.num_rows:,} features")
    finally:
        con.close()
    return table


def _expected_count(
    service_url: str, typename: str, version: str, count_filter: dict[str, Any]
) -> tuple[int | None, str]:
    """The server's feature count, and the WFS version that gave it."""
    # Try the WFS 2.0.0 count first (higher limits). A 1.1.0-only server may reject it, so
    # stay quiet there; only the fallback's failure costs auto-tiling, and it warns.
    count = _get_feature_count(
        service_url, typename, "2.0.0", warn_on_failure=False, **count_filter
    )
    if count:
        version = "2.0.0"
    else:
        count = _get_feature_count(service_url, typename, version, **count_filter)
    if count:
        debug(f"Server reports {count:,} features")
    return count, version


def wfs_to_table(
    service_url: str,
    typename: str,
    version: str = "1.1.0",
    bbox: tuple[float, float, float, float] | None = None,
    bbox_mode: str = "auto",
    output_crs: str | None = None,
    limit: int | None = None,
    max_workers: int = 1,
    page_size: int = DEFAULT_WFS_PAGE_SIZE,
    axis_order: str = "auto",
    strict_crs: bool = False,
    verbose: bool = False,
    auto_tile: bool = True,
    sort_by: str | None = None,
    repair_geometry: bool = True,
) -> pa.Table:
    """Fetch a WFS layer as a PyArrow Table; ``bbox`` is in the request CRS.

    The CRS the server declares wins. On a mismatch, reproject, relabel or, if strict, raise.
    """
    configure_verbose(verbose)
    # The one bbox verdict (bbox_parse), before any request. A WFS BBOX has no
    # wrapped form (and a midpoint split cannot tile one), so it is refused by name.
    if bbox is not None:
        bbox = refuse_wrap(parse_bbox(bbox), "WFS")
    if output_crs is not None:
        _output_crs_projjson(output_crs)

    # Handle auto version negotiation
    if version == "auto":
        version, _ = negotiate_wfs_version(service_url)

    # Get layer info
    info("Connecting to WFS service...")
    layer_info = get_layer_info(service_url, typename, version)

    debug(f"Layer: {layer_info.typename}")
    debug(f"Title: {layer_info.title}")
    debug(f"Available CRS: {len(layer_info.crs_list)} options")
    debug(f"Available formats: {layer_info.available_formats}")

    # Negotiate CRS
    crs = _negotiate_crs(layer_info, output_crs)
    # Fail before any feature is requested when the CRS cannot label the output, not after
    # the whole layer is downloaded.
    _output_crs_projjson(crs)

    # None means the server advertises nothing we recognize, so omit outputFormat and take
    # whatever it sends. GML-only services depend on this.
    output_format = _detect_best_output_format(layer_info.available_formats)
    debug(f"Using output format: {output_format or 'server default (none requested)'}")

    # GeoServer requires sortBy for pagination on layers without a primary key.
    effective_sort_by = sort_by
    if effective_sort_by is None and version != "1.0.0":
        effective_sort_by = layer_info.sortable_attribute
        if effective_sort_by:
            debug(f"Auto-detected sort attribute: {effective_sort_by}")

    # Determine bbox strategy
    use_server_bbox = True
    local_limit = limit
    bbox_hint_shown = False
    if bbox:
        use_server_bbox = _determine_bbox_strategy(bbox_mode, layer_info)
        if not use_server_bbox:
            # The filter runs after the download, so the limit has to wait for it.
            limit = None
        bbox_hint_shown = _warn_if_bbox_looks_lon_lat(bbox, crs, layer_info.bbox)
        _warn_if_axis_order_ignored(version, axis_order)

    expected_count = count_version = None
    # Count a server-side bbox with that bbox: against the whole layer's count, a small
    # filtered page looks like a server cap.
    count_filter: dict[str, Any] = (
        {"bbox": bbox, "crs": crs, "axis_order": axis_order} if bbox and use_server_bbox else {}
    )
    if version != "1.0.0":
        expected_count, count_version = _expected_count(
            service_url, layer_info.typename, version, count_filter
        )

    # Check for startIndex limit (proactive tiling for pagination limits)
    use_tiling = False
    tiling_bbox: tuple[float, float, float, float] | None = None
    tiling_total = 0
    tiling_limit = 0
    if auto_tile and version != "1.0.0" and expected_count:
        startindex_limit = _probe_startindex_limit(
            service_url,
            layer_info.typename,
            version,
            crs=crs,
            axis_order=axis_order,
            output_format=output_format,
        )
        if startindex_limit:
            effective = min(limit, expected_count) if limit else expected_count
            if effective > _rows_reachable(startindex_limit, page_size):
                tiling_bbox = _get_tiling_bbox(bbox, use_server_bbox, layer_info, crs)
                if tiling_bbox:
                    use_tiling = True
                    tiling_total = effective
                    tiling_limit = startindex_limit
                    warn(
                        f"Server has startIndex limit of {startindex_limit:,}. "
                        f"Auto-tiling {effective:,} features..."
                    )

    if use_tiling and tiling_bbox is not None:
        table = _fetch_with_spatial_tiles(
            service_url=service_url,
            typename=layer_info.typename,
            version=version,
            total_count=tiling_total,
            startindex_limit=tiling_limit,
            layer_bbox=tiling_bbox,
            crs=crs,
            max_workers=max_workers,
            page_size=page_size,
            axis_order=axis_order,
            max_features=limit,
            sort_by=effective_sort_by,
            output_format=output_format,
        )
    else:
        shortfall: MissingRowsError | _OffsetIgnoredError | None = None
        # Pass expected_count so we don't re-query at this version: some servers return
        # different counts by WFS version.
        try:
            table = fetch_all_features_duckdb(
                service_url=service_url,
                typename=layer_info.typename,
                version=version,
                max_features=limit,
                bbox=bbox if use_server_bbox else None,
                crs=crs,
                max_workers=max_workers,
                page_size=page_size,
                axis_order=axis_order,
                sort_by=effective_sort_by,
                total_count=expected_count,
                output_format=output_format,
                accept_partial=not auto_tile,
                count_version=count_version,
            )
            received = table.num_rows
        except (MissingRowsError, _OffsetIgnoredError) as e:
            shortfall, received = e, e.received

        # Fewer features than expected and a count that looks like a server cap: retry with
        # spatial tiling to bypass the cap.
        if (
            auto_tile
            and version != "1.0.0"
            and expected_count
            and _is_capped(received, expected_count, shortfall)
            and not limit  # Don't retry if user specified a limit
        ):
            tiling_bbox = _get_tiling_bbox(bbox, use_server_bbox, layer_info, crs)
            if tiling_bbox:
                warn(
                    f"Server capped response at {received:,} features "
                    f"(expected {expected_count:,}). Auto-tiling to fetch all..."
                )
                # Use a synthetic "startindex_limit" equal to the cap for tile sizing
                table = _fetch_with_spatial_tiles(
                    service_url=service_url,
                    typename=layer_info.typename,
                    version=version,
                    total_count=expected_count,
                    startindex_limit=received,  # Use the cap as the limit
                    layer_bbox=tiling_bbox,
                    crs=crs,
                    max_workers=max_workers,
                    page_size=page_size,
                    axis_order=axis_order,
                    max_features=limit,
                    sort_by=effective_sort_by,
                    output_format=output_format,
                )
                # A server that ignores the bbox too sends the same first rows for each tile.
                if table.num_rows > received or isinstance(shortfall, MissingRowsError):
                    shortfall = None
        if shortfall is not None:
            raise shortfall

    if table.num_rows == 0:
        if bbox:
            # Empty results with bbox filter is valid - just no features in that area
            _warn_no_features_in_bbox(
                typename, bbox, crs, layer_info.bbox, hint_shown=bbox_hint_shown
            )
        else:
            # Empty results without bbox likely indicates a problem
            raise EmptyLayerError(typename)

    # On the whole download, so that no page or tile decides a type of its own.
    table = _suffix_case_collisions(_infer_column_types(table, layer_info.declared_types))

    # Apply local bbox filter if needed
    if bbox and not use_server_bbox:
        table = _filter_locally(table, bbox, crs).slice(0, local_limit)

    # Repair before CRS resolution, so the rest of the pipeline sees valid geometry. The
    # helper restores the table's schema metadata, including the server-CRS marker.
    if table.num_rows > 0:
        table, _ = repair_arrow_table_geometry(table, BUILT_GEOMETRY_COLUMN, repair=repair_geometry)

    # Resolve the CRS to label/reproject to. Trust the server's declared CRS
    # when it gave one; otherwise fall back to a coordinate-range guess.
    table, crs = _resolve_crs_for_output(table, crs, output_crs, strict_crs)
    table = _label_timestamps_as_utc(table)
    table, geometry_column = _name_geometry(table)

    # Drop the internal server-CRS marker unconditionally so it never leaks into
    # the output file, regardless of whether geo metadata is written below.
    existing_meta = dict(table.schema.metadata or {})
    existing_meta.pop(_SERVER_CRS_METADATA_KEY, None)

    # Refuse a CRS that does not resolve, never omit it: an absent crs key means OGC:CRS84.
    geo_meta = compose_geo_block(
        SchemaSource(table.schema),
        GeoBlockOptions(
            geometry_column=geometry_column,
            version="1.0",
            covering=None,
            crs=_output_crs_projjson(crs),
        ),
    )
    table = with_geo_block(table.replace_schema_metadata(existing_meta), geo_meta)

    success(f"Fetched {table.num_rows:,} features from WFS")
    return table


def convert_wfs_to_geoparquet(
    service_url: str,
    typename: str,
    output_file: str,
    version: str = "1.1.0",
    bbox: tuple[float, float, float, float] | None = None,
    bbox_mode: str = "auto",
    output_crs: str | None = None,
    limit: int | None = None,
    max_workers: int = 1,
    page_size: int = DEFAULT_WFS_PAGE_SIZE,
    axis_order: str = "auto",
    strict_crs: bool = False,
    skip_hilbert: bool = False,
    skip_bbox: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    row_group_rows: int | None = None,
    geoparquet_version: str | None = None,
    overwrite: bool = False,
    verbose: bool = False,
    auto_tile: bool = True,
    sort_by: str | None = None,
    repair_geometry: bool = True,
) -> None:
    """Extract a WFS layer and save it as optimized GeoParquet.

    Disabling ``auto_tile`` accepts truncated results, with a warning.
    """
    configure_verbose(verbose)

    handle_output_overwrite(output_file, overwrite)

    # Fetch data
    table = wfs_to_table(
        service_url,
        typename,
        version=version,
        bbox=bbox,
        bbox_mode=bbox_mode,
        output_crs=output_crs,
        limit=limit,
        max_workers=max_workers,
        page_size=page_size,
        axis_order=axis_order,
        strict_crs=strict_crs,
        verbose=verbose,
        auto_tile=auto_tile,
        sort_by=sort_by,
        repair_geometry=repair_geometry,
    )

    geometry_column = primary_geometry_column(table)

    # Apply Hilbert ordering (unless skipped)
    if not skip_hilbert and table.num_rows > 0:
        progress("Applying Hilbert curve ordering...")
        from geoparquet_io.core.hilbert_order import hilbert_order_table

        table = hilbert_order_table(table, geometry_column=geometry_column)
        debug("Hilbert sort complete")

    # Add bbox column (unless skipped)
    if not skip_bbox and table.num_rows > 0:
        progress("Adding bbox column...")
        from geoparquet_io.core.add.bbox import add_bbox_table

        table = add_bbox_table(table, geometry_column=geometry_column)
        debug("Bbox column added")

    # Write output
    progress(f"Writing to {output_file}...")
    write_geoparquet_table(
        table,
        output_file,
        compression=compression,
        compression_level=compression_level,
        row_group_size_mb=row_group_size_mb,
        row_group_rows=row_group_rows,
        geoparquet_version=geoparquet_version,
    )

    success(f"Wrote {table.num_rows:,} features to {output_file}")


def _extract_single_layer(
    service_url: str,
    typename: str,
    output_dir: Path,
    layer_index: int,
    total_layers: int,
    **kwargs,
) -> tuple[str, Path, int | None, str | None]:
    """Extract one WFS layer to a file in output_dir.

    Returns (typename, output_path, row_count, error_message); error_message is None on success.
    """
    # Sanitize typename for filename (replace : and / with _)
    safe_name = typename.replace(":", "_").replace("/", "_")
    output_path = output_dir / f"{safe_name}.parquet"

    try:
        progress(f"[{layer_index + 1}/{total_layers}] Starting {typename}...")
        convert_wfs_to_geoparquet(
            service_url=service_url,
            typename=typename,
            output_file=str(output_path),
            **kwargs,
        )
        # Read back row count for summary
        import pyarrow.parquet as pq

        meta = pq.read_metadata(output_path)
        row_count = meta.num_rows
        return (typename, output_path, row_count, None)
    except Exception as e:
        return (typename, output_path, None, str(e))


def convert_wfs_layers_to_directory(
    service_url: str,
    typenames: list[str],
    output_dir: str | Path,
    parallel_layers: int = 1,
    max_workers: int = 1,
    page_size: int = DEFAULT_WFS_PAGE_SIZE,
    version: str = "1.1.0",
    bbox: tuple[float, float, float, float] | None = None,
    bbox_mode: str = "auto",
    output_crs: str | None = None,
    limit: int | None = None,
    axis_order: str = "auto",
    strict_crs: bool = False,
    skip_hilbert: bool = False,
    skip_bbox: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    row_group_rows: int | None = None,
    geoparquet_version: str | None = None,
    overwrite: bool = False,
    verbose: bool = False,
    auto_tile: bool = True,
    sort_by: str | None = None,
    repair_geometry: bool = True,
) -> dict[str, Path]:
    """Extract WFS layers to a directory; returns typename -> path for the successful ones.

    Raises WFSError if output_dir exists and is not a directory, or if all extractions fail.
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed

    configure_verbose(verbose)
    if bbox is not None:
        bbox = refuse_wrap(parse_bbox(bbox), "WFS")

    output_path = Path(output_dir)

    # Create output directory if needed
    if output_path.exists():
        if not output_path.is_dir():
            raise WFSError(f"Output path exists but is not a directory: {output_dir}")
    else:
        output_path.mkdir(parents=True)

    # Every layer's output is checked before the first layer is fetched
    for typename in typenames:
        safe_name = typename.replace(":", "_").replace("/", "_")
        handle_output_overwrite(str(output_path / f"{safe_name}.parquet"), overwrite)

    progress(
        f"Extracting {len(typenames)} layers to {output_dir} "
        f"(parallel_layers={parallel_layers}, workers={max_workers})..."
    )

    # Build kwargs for each layer extraction
    kwargs = {
        "version": version,
        "bbox": bbox,
        "bbox_mode": bbox_mode,
        "output_crs": output_crs,
        "limit": limit,
        "max_workers": max_workers,
        "page_size": page_size,
        "axis_order": axis_order,
        "strict_crs": strict_crs,
        "skip_hilbert": skip_hilbert,
        "skip_bbox": skip_bbox,
        "compression": compression,
        "compression_level": compression_level,
        "row_group_size_mb": row_group_size_mb,
        "row_group_rows": row_group_rows,
        "geoparquet_version": geoparquet_version,
        "overwrite": overwrite,
        "verbose": verbose,
        "auto_tile": auto_tile,
        "sort_by": sort_by,
        "repair_geometry": repair_geometry,
    }

    results: dict[str, Path] = {}
    errors: list[tuple[str, str]] = []
    total_rows = 0

    actual_parallel = min(parallel_layers, len(typenames))

    if actual_parallel == 1:
        # Sequential mode
        for i, typename in enumerate(typenames):
            result_typename, path, rows, error = _extract_single_layer(
                service_url, typename, output_path, i, len(typenames), **kwargs
            )
            if error:
                errors.append((result_typename, error))
                warn(f"Failed to extract {result_typename}: {error}")
            else:
                results[result_typename] = path
                total_rows += rows or 0
    else:
        # Parallel mode
        with ThreadPoolExecutor(max_workers=actual_parallel) as executor:
            futures = {
                executor.submit(
                    _extract_single_layer,
                    service_url,
                    typename,
                    output_path,
                    i,
                    len(typenames),
                    **kwargs,
                ): typename
                for i, typename in enumerate(typenames)
            }

            for future in as_completed(futures):
                result_typename, path, rows, error = future.result()
                if error:
                    errors.append((result_typename, error))
                    warn(f"Failed to extract {result_typename}: {error}")
                else:
                    results[result_typename] = path
                    total_rows += rows or 0

    # Summary
    if errors:
        warn(f"Completed with {len(errors)} failures:")
        for typename, error in errors:
            warn(f"  {typename}: {error}")

    if not results:
        raise WFSError(f"All {len(typenames)} layer extractions failed")

    success(
        f"Extracted {len(results)}/{len(typenames)} layers ({total_rows:,} total features) to {output_dir}"
    )
    return results
