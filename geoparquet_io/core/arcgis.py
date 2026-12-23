"""ArcGIS Feature Service to GeoParquet conversion."""

from __future__ import annotations

import json
import os
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import cast

import pyarrow as pa
import pyarrow.parquet as pq

from geoparquet_io.core.arrow_types import _cast_table_to_schema
from geoparquet_io.core.bbox_parse import parse_bbox, refuse_wrap
from geoparquet_io.core.column_selection import (
    exclude_columns,
    resolve_columns_against_schema,
    same_column,
    split_column_list,
)
from geoparquet_io.core.crs_utils import (
    UnresolvableCRSError,
    _extract_crs_identifier,
    authority_of,
    canonical_crs_code,
    projjson_for_label,
    projjson_from_wkt,
)
from geoparquet_io.core.duckdb_utils import (
    as_wkb_sql,
    get_duckdb_connection,
    quote_identifier,
    sql_path,
    uses_aws_profile,
)
from geoparquet_io.core.exceptions import (
    BatchTooLargeError,
    GeoParquetError,
    InvalidParameterError,
    RemoteAccessError,
    clean_error_text,
)
from geoparquet_io.core.file_utils import (
    handle_output_overwrite,
    scratch_path,
    unlink_released_file,
)
from geoparquet_io.core.geo_metadata import (
    GeoBlockOptions,
    SchemaSource,
    compose_geo_block,
    geometry_types_of,
    prune_geo_metadata_to_columns,
    with_geo_block,
)
from geoparquet_io.core.geometry_detection import BUILT_GEOMETRY_COLUMN
from geoparquet_io.core.geometry_repair import repair_arrow_table_geometry
from geoparquet_io.core.http_retry import (
    DEFAULT_TIMEOUT,
    make_request_with_retry,
)
from geoparquet_io.core.logging_config import configure_verbose, debug, progress, success, warn
from geoparquet_io.core.parquet_writer import version_to_describe
from geoparquet_io.core.write_funnels import write_geoparquet_table

# What a 401/403 tells the user to fix: the options that carry an ArcGIS credential.
ARCGIS_CREDENTIALS_HINT = "Use --token or --username/--password."

# ArcGIS Online token endpoint
ARCGIS_ONLINE_TOKEN_URL = "https://www.arcgis.com/sharing/rest/generateToken"

# Default page size for feature downloads (ArcGIS typical max is 2000)
DEFAULT_PAGE_SIZE = 2000


@dataclass
class ArcGISAuth:
    """Authentication configuration for ArcGIS services."""

    token: str | None = None
    token_file: str | None = None
    username: str | None = None
    password: str | None = None
    portal_url: str | None = None


@dataclass
class ArcGISLayerInfo:
    """Metadata about an ArcGIS layer."""

    name: str
    geometry_type: str
    spatial_reference: dict
    fields: list[dict]
    max_record_count: int
    total_count: int


# Adaptive batch size fallback sequence
BATCH_SIZE_FALLBACKS = [1000, 500, 100, 50, 10, 1]

# ArcGIS error messages for a page too heavy to serialize. Compared lower-cased, with
# whitespace collapsed and the trailing period dropped. Any other code 500 is fatal.
_PAGE_PRESSURE_CODE = 500
_PAGE_PRESSURE_MESSAGES = frozenset(
    {
        "error performing query operation",
        "unable to complete operation",
        "unable to perform query operation",
    }
)


def _error_envelope(data: dict) -> dict:
    """The ``error`` object of an ArcGIS response; a bare string becomes its message."""
    error = data["error"]
    return error if isinstance(error, dict) else {"message": str(error)}


def _error_details(error: dict) -> list:
    """The ``details`` of an ArcGIS error envelope as a list (a bare string is one detail)."""
    details = error.get("details")
    if details is None or details == "":
        return []
    return details if isinstance(details, list) else [details]


def _is_generic_query_failure(text: object) -> bool:
    if not isinstance(text, str):
        return False
    return " ".join(text.lower().split()).rstrip(".") in _PAGE_PRESSURE_MESSAGES


def _is_page_pressure_error(error: dict) -> bool:
    """Whether an ArcGIS JSON ``error`` envelope is the generic "query failed".

    Only code 500 with a known message and no other ``details``; any other error is not page size.
    """
    if error.get("code") != _PAGE_PRESSURE_CODE:
        return False
    if not _is_generic_query_failure(error.get("message")):
        return False
    return all(_is_generic_query_failure(detail) for detail in _error_details(error))


@contextmanager
def _gdal_geojson_size_limit_lifted():
    """Lift GDAL's 200 MB per-feature GeoJSON limit (``OGR_GEOJSON_MAX_OBJ_SIZE``) around ST_Read.

    Scoped because the environment variable is process-global.
    """
    previous = os.environ.get("OGR_GEOJSON_MAX_OBJ_SIZE")
    os.environ["OGR_GEOJSON_MAX_OBJ_SIZE"] = "0"
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop("OGR_GEOJSON_MAX_OBJ_SIZE", None)
        else:
            os.environ["OGR_GEOJSON_MAX_OBJ_SIZE"] = previous


def _warn_batch_reduced(
    failed_batch: int, offset: int, new_batch: int, reason: str, restart_from: int
) -> None:
    """Warn that the batch size was reduced.

    ``restart_from`` is the refused offset, or the window start on the parallel path.
    """
    warn(
        f"Server returned an error for batch_size={failed_batch} at offset {offset} "
        f"({reason}). Reducing to {new_batch} and retrying from offset {restart_from}; "
        f"later pages keep this size."
    )


def _batch_ladder_exhausted(offset: int, reason: str) -> GeoParquetError:
    """The terminal error once batch_size=1 has failed too: the facts, then the levers."""
    return GeoParquetError(
        f"Server refused even a page of batch_size=1 at offset {offset} ({reason}); "
        "the batch-size ladder is exhausted. Either this layer's geometries are too "
        "large to serialize one at a time - try --max-allowable-offset to generalize "
        "them server-side, or --timeout for a slow server - or the service itself is "
        "failing; retry later."
    )


# What a layer's metadata means when it says nothing about its page size.
ABSENT_MAX_RECORD_COUNT = 1000


def _server_int(value: object) -> int | None:
    """A whole number a server sent as an int, an integral float or a digit string.

    None for anything else, booleans included.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError:
            return None
    return None


def _checked_max_record_count(data: dict) -> int:
    """The layer's ``maxRecordCount``, or a safe page size when it is unusable."""
    if "maxRecordCount" not in data:
        return ABSENT_MAX_RECORD_COUNT
    raw = data["maxRecordCount"]
    value = _server_int(raw)
    if value is None or value <= 0:
        warn(
            f"Layer advertises an unusable maxRecordCount ({raw!r}), "
            f"using a page size of {DEFAULT_PAGE_SIZE}"
        )
        return DEFAULT_PAGE_SIZE
    return value


def _checked_feature_count(data: dict, query_url: str) -> int:
    """The ``count`` of a returnCountOnly reply, refused when it is not a count."""
    if "count" not in data:
        return 0
    raw = data["count"]
    value = _server_int(raw)
    if value is None or value < 0:
        raise RemoteAccessError(
            query_url, f"Server returned an invalid feature count: count={raw!r}"
        )
    return value


def _get_reduced_batch_size(current_batch: int) -> int | None:
    """Return the next smaller fallback batch size, or None when already at 1."""
    if current_batch <= 1:
        return None

    # Find the first fallback smaller than current batch
    for fallback in BATCH_SIZE_FALLBACKS:
        if fallback < current_batch:
            return fallback

    # current_batch is very small but > 1, try 1
    return 1


def _handle_arcgis_response(data: dict, context: str, hint: str = "") -> dict:
    """Return an ArcGIS REST response, raising if it is an error envelope.

    ``hint`` is appended to a non-auth error, to name an option the user can change.
    """
    if "error" in data:
        error = _error_envelope(data)
        code = error.get("code", "Unknown")
        message = str(error.get("message", "Unknown error")).rstrip(".")

        if code in (498, 499):
            raise GeoParquetError(f"{context}: Invalid or expired token. Please re-authenticate.")
        detail_str = "; ".join(str(detail) for detail in _error_details(error))
        text = f"{context}: Error {code} - {message}. {detail_str}".rstrip()
        raise GeoParquetError(f"{text} {hint}".rstrip())

    return data


def generate_token(
    username: str,
    password: str,
    portal_url: str | None = None,
    verbose: bool = False,
    timeout: float = DEFAULT_TIMEOUT,
) -> str:
    """Generate an authentication token via the ArcGIS REST API.

    ``portal_url`` defaults to ArcGIS Online. Raises GeoParquetError on failure.
    """
    token_url = portal_url or ARCGIS_ONLINE_TOKEN_URL

    if verbose:
        debug(f"Generating token from {token_url}")

    data = {
        "username": username,
        "password": password,
        "referer": "geoparquet-io",
        "f": "json",
        "expiration": 60,  # 60 minutes
    }

    result = cast(
        "dict",
        make_request_with_retry(
            "POST", token_url, data=data, timeout=timeout, credentials=ARCGIS_CREDENTIALS_HINT
        ),
    )
    result = _handle_arcgis_response(result, "Token generation")

    if "token" not in result:
        raise GeoParquetError("Token generation failed: no token in response")

    if verbose:
        debug("Token generated successfully")

    return result["token"]


def resolve_token(
    auth: ArcGISAuth,
    service_url: str,
    verbose: bool = False,
    timeout: float = DEFAULT_TIMEOUT,
) -> str | None:
    """Resolve a token from the token parameter, then the token file, then username/password.

    Returns None if no auth is provided. ``service_url`` is read to detect an enterprise portal.
    """
    # Priority 1: Direct token
    if auth.token:
        if verbose:
            debug("Using direct token")
        return auth.token

    # Priority 2: Token file
    if auth.token_file:
        if verbose:
            debug(f"Reading token from file: {auth.token_file}")
        try:
            from geoparquet_io.core.remote import open_url

            with open_url(auth.token_file, mode="rt") as f:
                return f.read().strip()
        except OSError as e:
            raise GeoParquetError(f"Failed to read token file: {e}") from e

    # Priority 3: Username/password
    if auth.username and auth.password:
        # Try to detect enterprise portal from service URL
        portal_url = auth.portal_url
        if not portal_url and "/arcgis/" in service_url.lower():
            # Enterprise server pattern: https://server.example.com/arcgis/rest/services/...
            # Token URL: https://server.example.com/arcgis/tokens/generateToken
            import re

            match = re.match(r"(https?://[^/]+/arcgis)", service_url, re.IGNORECASE)
            if match:
                portal_url = f"{match.group(1)}/tokens/generateToken"
                if verbose:
                    debug(f"Detected enterprise portal: {portal_url}")

        return generate_token(auth.username, auth.password, portal_url, verbose, timeout=timeout)

    return None


def _add_token_to_params(params: dict, token: str | None) -> dict:
    """Add authentication token to request parameters."""
    if token:
        return {**params, "token": token}
    return params


def validate_arcgis_url(url: str) -> tuple[str, int | None]:
    """Parse a FeatureServer/MapServer URL into ``(base_url, layer_id)``.

    ``layer_id`` may be None. Raises InvalidParameterError if the URL is invalid.
    """
    import re

    url = url.rstrip("/")

    # Check for ImageServer (raster - not supported)
    if "/ImageServer" in url:
        raise InvalidParameterError(
            "url",
            "ImageServer (raster) services are not supported. "
            "This command only supports vector services (FeatureServer or MapServer). "
            "ImageServer provides raster/imagery data which cannot be converted to GeoParquet.",
        )

    # Check for FeatureServer or MapServer
    if "/FeatureServer" not in url and "/MapServer" not in url:
        raise InvalidParameterError(
            "url",
            "Invalid ArcGIS URL. Expected format: https://services.arcgis.com/.../FeatureServer/0. "
            "The URL must point to a vector layer in a FeatureServer or MapServer. "
            "Make sure the URL includes /FeatureServer/ or /MapServer/ and a layer ID (e.g., /0).",
        )

    # Extract layer ID
    match = re.search(r"/(FeatureServer|MapServer)/(\d+)$", url)
    if match:
        return url, int(match.group(2))

    # URL ends with FeatureServer or MapServer without layer ID
    raise InvalidParameterError(
        "url",
        f"Missing layer ID. You must specify which layer to download by adding the layer ID "
        f"(e.g., {url}/0). To see available layers, open {url}?f=json in a browser.",
    )


def get_layer_info(
    service_url: str,
    token: str | None = None,
    where: str = "1=1",
    bbox: tuple[float, float, float, float] | None = None,
    verbose: bool = False,
    timeout: float = DEFAULT_TIMEOUT,
) -> ArcGISLayerInfo:
    """Fetch layer metadata, and the feature count for ``where`` and a WGS84 ``bbox``."""
    if verbose:
        debug(f"Fetching layer info from {service_url}")

    params = _add_token_to_params({"f": "json"}, token)
    data = cast(
        "dict",
        make_request_with_retry(
            "GET", service_url, params=params, timeout=timeout, credentials=ARCGIS_CREDENTIALS_HINT
        ),
    )
    data = _handle_arcgis_response(data, "Layer info")

    # Get feature count (using the WHERE and bbox filters)
    count = get_feature_count(
        service_url, where=where, bbox=bbox, token=token, verbose=verbose, timeout=timeout
    )

    # Servers advertise the layer SR in different places. An empty dict, not a 4326
    # default, marks "no advertised SR" so --output-crs native can refuse.
    spatial_reference = (
        data.get("spatialReference")
        or data.get("extent", {}).get("spatialReference")
        or data.get("sourceSpatialReference")
        or {}
    )

    return ArcGISLayerInfo(
        name=data.get("name", "Unknown"),
        geometry_type=data.get("geometryType", "esriGeometryPoint"),
        spatial_reference=spatial_reference,
        fields=data.get("fields", []),
        max_record_count=_checked_max_record_count(data),
        total_count=count,
    )


def get_feature_count(
    service_url: str,
    where: str = "1=1",
    bbox: tuple[float, float, float, float] | None = None,
    token: str | None = None,
    verbose: bool = False,
    timeout: float = DEFAULT_TIMEOUT,
) -> int:
    """Get the number of features matching ``where`` and a WGS84 ``bbox``."""
    query_url = f"{service_url}/query"
    params = {
        "where": where,
        "returnCountOnly": "true",
        "f": "json",
    }

    # Add bbox filter if provided
    if bbox:
        xmin, ymin, xmax, ymax = bbox
        params["geometry"] = f"{xmin},{ymin},{xmax},{ymax}"
        params["geometryType"] = "esriGeometryEnvelope"
        params["spatialRel"] = "esriSpatialRelIntersects"
        params["inSR"] = "4326"

    params = _add_token_to_params(params, token)

    data = cast(
        "dict",
        make_request_with_retry(
            "GET", query_url, params=params, timeout=timeout, credentials=ARCGIS_CREDENTIALS_HINT
        ),
    )
    data = _handle_arcgis_response(data, "Feature count")

    count = _checked_feature_count(data, query_url)
    if verbose:
        debug(f"Total feature count: {count}")

    return count


def fetch_features_page(
    service_url: str,
    offset: int,
    limit: int,
    where: str = "1=1",
    bbox: tuple[float, float, float, float] | None = None,
    out_fields: str = "*",
    token: str | None = None,
    output_wkid: int | None = None,
    max_allowable_offset: float | None = None,
    verbose: bool = False,
    timeout: float = DEFAULT_TIMEOUT,
) -> dict:
    """Fetch one page of features as GeoJSON, or as EsriJSON when ``output_wkid`` is set.

    ``max_allowable_offset`` is in output CRS units: degrees on the default WGS84 path.
    """
    query_url = f"{service_url}/query"
    params = {
        "where": where,
        "outFields": out_fields,
        "returnGeometry": "true",
        "f": "geojson",
        "resultOffset": str(offset),
        "resultRecordCount": str(limit),
    }

    # ArcGIS measures the tolerance in outSR units, or the layer's own units when outSR is
    # unset, so set outSR here. The output_wkid branch below overrides it.
    if max_allowable_offset is not None:
        params["maxAllowableOffset"] = str(max_allowable_offset)
        params.setdefault("outSR", "4326")

    # Add bbox filter if provided (spatial query)
    if bbox:
        xmin, ymin, xmax, ymax = bbox
        params["geometry"] = f"{xmin},{ymin},{xmax},{ymax}"
        params["geometryType"] = "esriGeometryEnvelope"
        params["spatialRel"] = "esriSpatialRelIntersects"
        params["inSR"] = "4326"  # WGS84

    # Native-CRS path: ArcGIS honors outSR only for EsriJSON (f=json), not GeoJSON.
    if output_wkid is not None:
        params["f"] = "json"
        params["outSR"] = str(output_wkid)

    params = _add_token_to_params(params, token)

    data = cast(
        "dict",
        make_request_with_retry(
            "GET",
            query_url,
            params=params,
            timeout=timeout,
            credentials=ARCGIS_CREDENTIALS_HINT,
            batch_size=limit,
        ),
    )

    # ArcGIS reports a page it could not serialize as HTTP 200 with a JSON error envelope
    # (code 500). It must reach the batch-size ladder just like an HTML error page.
    if "error" in data:
        error = _error_envelope(data)
        if _is_page_pressure_error(error):
            raise BatchTooLargeError(
                url=query_url,
                batch_size=limit,
                reason=f"ArcGIS error {error['code']}: {str(error['message']).rstrip('.')}",
            )
        _handle_arcgis_response(
            data,
            "Feature query",
            hint=(
                f"If this page of {limit} features is too heavy for the server, "
                f"retry with a smaller --batch-size."
                if str(error.get("code")) == str(_PAGE_PRESSURE_CODE)
                else ""
            ),
        )

    return data


def fetch_all_features(
    service_url: str,
    layer_info: ArcGISLayerInfo,
    where: str = "1=1",
    bbox: tuple[float, float, float, float] | None = None,
    out_fields: str = "*",
    max_features: int | None = None,
    token: str | None = None,
    batch_size: int | None = None,
    max_workers: int = 1,
    output_wkid: int | None = None,
    max_allowable_offset: float | None = None,
    verbose: bool = False,
    timeout: float = DEFAULT_TIMEOUT,
) -> Generator[dict, None, None]:
    """Yield pages of features as GeoJSON FeatureCollection dicts.

    ``batch_size`` defaults to the server's maxRecordCount; ``max_workers`` of 1 is sequential.
    """
    # Validate max_workers
    if max_workers < 1:
        raise ValueError("max_workers must be at least 1")
    if max_workers > 10:
        warn(
            f"max_workers={max_workers} may trigger rate limits. "
            f"Recommended range: 1-10 (2-3 for best balance)"
        )

    # Sanitize and validate batch_size
    sanitized_batch = batch_size if batch_size and batch_size > 0 else DEFAULT_PAGE_SIZE

    # Determine batch size (respect server limit)
    max_batch = min(
        sanitized_batch,
        layer_info.max_record_count or DEFAULT_PAGE_SIZE,
    )

    # Apply user limit to total
    total = layer_info.total_count
    if max_features is not None:
        total = min(total, max_features)

    if max_workers == 1:
        # Sequential fetching with adaptive batch size
        offset = 0
        fetched = 0
        effective_batch = max_batch  # May be reduced on BatchTooLargeError

        while offset < total:
            # Adjust batch size for last page if limit applies
            remaining = total - offset
            current_batch = min(effective_batch, remaining)

            end = min(offset + current_batch, total)
            progress(f"Fetching features {offset + 1}-{end} of {total}...")

            try:
                page = fetch_features_page(
                    service_url,
                    offset,
                    current_batch,
                    where,
                    bbox=bbox,
                    out_fields=out_fields,
                    token=token,
                    output_wkid=output_wkid,
                    max_allowable_offset=max_allowable_offset,
                    verbose=verbose,
                    timeout=timeout,
                )
            except BatchTooLargeError as e:
                # Server couldn't handle batch size - reduce and retry
                new_batch = _get_reduced_batch_size(current_batch)
                if new_batch is None:
                    # Already at minimum batch size, can't reduce further
                    raise _batch_ladder_exhausted(offset, e.reason) from e

                _warn_batch_reduced(current_batch, offset, new_batch, e.reason, restart_from=offset)
                effective_batch = new_batch
                # Don't increment offset - retry same position with smaller batch
                continue

            features = page.get("features", [])
            if not features:
                break

            yield page

            fetched += len(features)
            offset += current_batch

            # Safety check: if server returned fewer than expected, adjust
            if len(features) < current_batch and offset < total:
                offset = fetched

            # Stop if we've hit the user limit
            if max_features is not None and fetched >= max_features:
                break

        if verbose:
            debug(f"Fetched {fetched} features total")

    else:
        # Parallel fetching with ThreadPoolExecutor
        from concurrent.futures import ThreadPoolExecutor

        fetched = 0
        batch_start = 0
        effective_batch = max_batch  # May be reduced on BatchTooLargeError

        # Reuse a single thread pool for all batches (more efficient)
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            while batch_start < total:
                # Submit max_workers requests in parallel
                futures = []

                for i in range(max_workers):
                    offset = batch_start + (i * effective_batch)
                    if offset >= total:
                        break

                    remaining = total - offset
                    current_batch = min(effective_batch, remaining)
                    end = min(offset + current_batch, total)

                    # Print progress message synchronously (avoid race condition)
                    progress(f"Fetching features {offset + 1}-{end} of {total}...")

                    future = executor.submit(
                        fetch_features_page,
                        service_url,
                        offset,
                        current_batch,
                        where,
                        bbox=bbox,
                        out_fields=out_fields,
                        token=token,
                        output_wkid=output_wkid,
                        max_allowable_offset=max_allowable_offset,
                        verbose=False,  # Disable per-request verbose to avoid race conditions
                        timeout=timeout,
                    )
                    futures.append((offset, current_batch, future))

                # Collect results in order
                results = []
                batch_too_large: BatchTooLargeError | None = None
                failed_batch_size = 0
                failed_offset = 0
                failed_at_index = 0

                for idx, (offset, req_batch_size, future) in enumerate(futures):
                    try:
                        page = future.result()
                        results.append((offset, page))
                    except BatchTooLargeError as e:
                        # Mark for retry with smaller batch
                        batch_too_large = e
                        failed_batch_size = req_batch_size
                        failed_offset = offset
                        failed_at_index = idx
                        break
                    except Exception as e:
                        # If one request fails, propagate the error (fail-fast)
                        raise RemoteAccessError(
                            service_url, f"Failed to fetch features at offset {offset}: {e}"
                        ) from e

                if batch_too_large is not None:
                    # Cancel/drain remaining futures to avoid duplicate requests
                    from concurrent.futures import CancelledError

                    for remaining_idx in range(failed_at_index + 1, len(futures)):
                        _, _, remaining_future = futures[remaining_idx]
                        remaining_future.cancel()
                        # Drain any that couldn't be cancelled
                        try:
                            remaining_future.result(timeout=0.1)
                        except (CancelledError, BatchTooLargeError, Exception):
                            pass  # Expected - just draining

                    # Clear for retry
                    futures.clear()
                    results.clear()

                    # Reduce batch size and restart the whole window from batch_start
                    new_batch = _get_reduced_batch_size(failed_batch_size)
                    if new_batch is None:
                        raise _batch_ladder_exhausted(
                            failed_offset, batch_too_large.reason
                        ) from batch_too_large
                    _warn_batch_reduced(
                        failed_batch_size,
                        failed_offset,
                        new_batch,
                        batch_too_large.reason,
                        restart_from=batch_start,
                    )
                    effective_batch = new_batch
                    # Don't increment batch_start - retry from same position
                    continue

                # Sort by offset to maintain order
                results.sort(key=lambda x: x[0])

                # Yield pages in sequential order
                for _offset, page in results:
                    features = page.get("features", [])
                    if not features:
                        continue

                    # Check limit before yielding
                    if max_features is not None and fetched >= max_features:
                        break

                    yield page
                    fetched += len(features)

                # Move to next batch
                batch_start += max_workers * effective_batch

                # Stop if we've hit the user limit
                if max_features is not None and fetched >= max_features:
                    break

        if verbose:
            debug(f"Fetched {fetched} features total using {max_workers} workers")


def _parse_crs_to_wkid(value: str) -> int:
    """Parse a CRS string to an integer WKID.

    Accepts 'EPSG:25830' (any case), URN forms, or a bare '25830'.
    """
    cleaned = value.strip()
    if cleaned.isdigit():
        return int(cleaned)
    identifier = _extract_crs_identifier(cleaned)
    if identifier is None:
        raise ValueError(
            clean_error_text(f"Cannot parse CRS '{value}'. Use 'EPSG:<code>' or a numeric code.")
        )
    authority, code = identifier
    if authority != "EPSG":
        raise ValueError(
            clean_error_text(
                f"Unsupported CRS authority '{authority}' in '{value}'. Use EPSG codes."
            )
        )
    if not isinstance(code, int):
        raise ValueError(
            clean_error_text(f"Cannot parse CRS '{value}'. Use 'EPSG:<code>' or a numeric code.")
        )
    return code


def _projjson_from_wkid(wkid: int) -> dict | None:
    """PROJJSON for an ArcGIS WKID under the EPSG then the ESRI authority, or None.

    Esri-authority codes such as 102039 are not EPSG codes and must not be tagged as such.
    """
    code = canonical_crs_code(wkid)
    for authority in ("EPSG", "ESRI"):
        try:
            return projjson_for_label(f"{authority}:{code}")
        except UnresolvableCRSError:
            continue
    return None


def _coerce_wkid(raw: object) -> int | None:
    """An integer code out of what a service sent, or None.

    Accepts quoted codes and floats; rejects ``bool``, which is an ``int`` subclass.
    """
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, float) and not raw.is_integer():
        return None
    try:
        return int(raw)  # type: ignore[call-overload]
    except (TypeError, ValueError):
        return None


def _wkid_candidates(spatial_ref: dict) -> list[int]:
    """Every WKID a spatial reference offers: ``latestWkid`` first, normalized, deduplicated."""
    candidates: list[int] = []
    for key in ("latestWkid", "wkid"):
        code = _coerce_wkid(spatial_ref.get(key))
        if code is None:
            continue
        code = canonical_crs_code(code)
        if code not in candidates:
            candidates.append(code)
    return candidates


def _extract_crs_from_spatial_reference(spatial_ref: dict) -> dict | None:
    """Resolve an ArcGIS spatial reference to PROJJSON, or None if gpio cannot write it down.

    Callers must refuse on None: GeoParquet reads an absent ``crs`` as OGC:CRS84.
    """
    if not spatial_ref:
        # ArcGIS's own default when a service says nothing is WGS84.
        return projjson_for_label("EPSG:4326")
    for wkid in _wkid_candidates(spatial_ref):
        projjson = _projjson_from_wkid(wkid)
        if projjson is not None:
            return projjson
    for key in ("wkt2", "wkt"):
        projjson = projjson_from_wkt(spatial_ref.get(key))
        if projjson is not None:
            return projjson
    return None


def _resolve_native_wkid(spatial_ref: dict) -> int:
    """The code to send as ``outSR`` for ``--output-crs native``.

    Raises unless the SR resolves to an authority code; a WKT-only one is matched through pyproj.
    """
    if not spatial_ref:
        raise GeoParquetError(
            "--output-crs native requested but the layer advertises no spatial reference."
        )
    projjson = _extract_crs_from_spatial_reference(spatial_ref)
    if projjson is None:
        raise GeoParquetError(f"--output-crs native: {_unresolvable_crs_message(spatial_ref)}")
    code = _coerce_wkid((projjson.get("id") or {}).get("code"))
    if code is not None:
        return code

    authority = authority_of(projjson)
    if authority is None or not authority[1].isdigit():
        raise GeoParquetError(
            "--output-crs native could not match the layer's WKT spatial reference to an "
            "EPSG or ESRI code to request. Pass an explicit --output-crs EPSG:<code> instead."
        )
    return int(authority[1])


def _describe(value: object) -> str:
    """A server-sent value, safe to print: an int as is, anything else repr'd and capped."""
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    return repr(value)[:64]


def _unresolvable_crs_message(spatial_ref: dict) -> str:
    """Why a spatial reference cannot be written down, and what to do instead."""
    codes = " / ".join(
        f"{key}={_describe(spatial_ref[key])}"
        for key in ("latestWkid", "wkid")
        if spatial_ref.get(key) is not None
    )
    has_wkt = bool(spatial_ref.get("wkt") or spatial_ref.get("wkt2"))
    wkt_note = "the WKT beside it does not parse" if has_wkt else "no WKT accompanies it"
    return (
        f"{codes or 'the spatial reference'} resolves under neither the EPSG nor the ESRI "
        f"authority and {wkt_note}, so the output cannot be tagged with a CRS. A GeoParquet "
        "file with no `crs` key means OGC:CRS84, which would label projected coordinates as "
        "longitude/latitude. Pass --output-crs EPSG:<code> with a code that resolves, or "
        "omit --output-crs to fetch WGS84 lon/lat from the service."
    )


def _tag_output_crs(
    table: pa.Table,
    detected_sr: dict | None,
    output_wkid: int | None,
    geometry_type: str,
    verbose: bool,
) -> pa.Table:
    """Attach the ``geo`` block: CRS84 on the GeoJSON path, the server's SR on the outSR path."""
    if BUILT_GEOMETRY_COLUMN not in table.column_names:
        # --exclude-cols dropped the geometry: an attribute table has no CRS to resolve
        # and no geo block to attach, so any carried block is pruned.
        warn(
            "The geometry column was excluded, so the result is an attribute "
            "table with no geo metadata."
        )
        existing = dict(table.schema.metadata or {})
        return table.replace_schema_metadata(
            prune_geo_metadata_to_columns(existing, table.column_names) or None
        )
    if output_wkid is None:
        # f=geojson is WGS84 per RFC 7946, whatever the layer advertises.
        crs = projjson_for_label("OGC:CRS84")
    else:
        # A server that omitted spatialReference on every page is taken at its
        # word for the WKID it was asked for; it cannot be checked.
        returned_sr = detected_sr or {"wkid": output_wkid}
        candidates = _wkid_candidates(returned_sr)
        if candidates and output_wkid not in candidates:
            warn(
                f"Requested output CRS WKID {output_wkid} but server returned "
                f"WKID {candidates[0]}. Tagging output with the returned CRS "
                f"(coordinates were not reprojected)."
            )
        crs = _extract_crs_from_spatial_reference(returned_sr)
        if crs is None:
            # Never write a geo block with no `crs` key: that spells OGC:CRS84.
            raise GeoParquetError(
                "The service returned a spatial reference gpio cannot describe: "
                + _unresolvable_crs_message(returned_sr)
            )

    geo_metadata = compose_geo_block(
        SchemaSource(table.schema),
        GeoBlockOptions(
            geometry_column=BUILT_GEOMETRY_COLUMN,
            version=version_to_describe(table.schema),
            describe=True,
            covering=None,
            crs=crs,
            stats={
                BUILT_GEOMETRY_COLUMN: {
                    "geometry_types": _resolve_geometry_types(table, geometry_type, verbose)
                }
            },
        ),
    )
    return with_geo_block(table, geo_metadata)


def _resolve_field_selection(
    layer_info: ArcGISLayerInfo,
    include_list: list[str] | None,
    exclude_list: list[str] | None,
) -> tuple[list[str] | None, list[str] | None]:
    """Check the requested names against the layer's fields; return them in its spelling.

    ``exclude_list`` may also name ``geometry``. ``*`` means every field and passes through.
    """
    field_names = [str(field["name"]) for field in layer_info.fields]
    if include_list != ["*"]:
        include_list = resolve_columns_against_schema(include_list, field_names, "--include-cols")
    exclude_list = resolve_columns_against_schema(
        exclude_list, [BUILT_GEOMETRY_COLUMN, *field_names], "--exclude-cols"
    )
    return include_list, exclude_list


def _build_schema_from_layer_info(layer_info: ArcGISLayerInfo) -> pa.Schema:
    """Build a fixed PyArrow schema, geometry plus fields, from ArcGIS layer metadata.

    Fixed so that batches cannot infer different types for the same field.
    """
    # Map esriFieldType to PyArrow types
    # Reference: https://developers.arcgis.com/rest/services-reference/enterprise/fields/
    TYPE_MAPPING = {
        "esriFieldTypeSmallInteger": pa.int16(),
        "esriFieldTypeInteger": pa.int32(),
        "esriFieldTypeBigInteger": pa.int64(),
        "esriFieldTypeSingle": pa.float32(),
        "esriFieldTypeDouble": pa.float64(),
        "esriFieldTypeString": pa.string(),
        "esriFieldTypeDate": pa.timestamp("ms"),
        "esriFieldTypeDateOnly": pa.date32(),
        "esriFieldTypeTimeOnly": pa.time32("ms"),
        "esriFieldTypeOID": pa.int64(),
        "esriFieldTypeGeometry": pa.binary(),  # Shouldn't appear in fields, but handle defensively
        "esriFieldTypeBlob": pa.binary(),
        "esriFieldTypeGUID": pa.string(),
        "esriFieldTypeGlobalID": pa.string(),
        "esriFieldTypeXML": pa.string(),
    }

    fields = []

    # Geometry column always comes first (WKB binary)
    # Some features may have null geometries (attributes without spatial data)
    fields.append(pa.field(BUILT_GEOMETRY_COLUMN, pa.binary(), nullable=True))

    # Add attribute fields based on layer metadata
    for field_info in layer_info.fields:
        field_name = field_info["name"]
        field_type = field_info["type"]
        nullable = field_info.get("nullable", True)

        # Map esriFieldType to PyArrow type
        if field_type in TYPE_MAPPING:
            pa_type = TYPE_MAPPING[field_type]
        else:
            # Unknown type - fallback to string with warning
            warn(
                f"Unknown ArcGIS field type '{field_type}' for field '{field_name}'. "
                f"Falling back to string type."
            )
            pa_type = pa.string()

        fields.append(pa.field(field_name, pa_type, nullable=nullable))

    return pa.schema(fields)


def _target_schema(layer_info: ArcGISLayerInfo, out_fields: str) -> pa.Schema:
    """The downloaded table's schema: ``geometry`` plus the ``outFields`` requested.

    ``out_fields`` is ``*`` or a comma-separated list, matched case-insensitively as servers do.
    """
    schema = _build_schema_from_layer_info(layer_info)
    if out_fields == "*":
        return schema
    requested = [f.strip() for f in out_fields.split(",")]
    return pa.schema(
        [
            field
            for field in schema
            if field.name == BUILT_GEOMETRY_COLUMN
            or any(same_column(field.name, name) for name in requested)
        ]
    )


def _exclude_columns(table: pa.Table, exclude_list: list[str] | None) -> pa.Table:
    """Drop the ``--exclude-cols`` names from a fetched table (client-side)."""
    if not exclude_list:
        return table
    keep = exclude_columns(table.column_names, exclude_list, strict=False)
    debug(f"Excluded columns: {exclude_list}")
    return table.select(keep)


def _json_doc_to_table(doc: dict, exclude: str, suffix: str, con=None) -> pa.Table:
    """Convert a GeoJSON or EsriJSON document to a WKB table via a temp file and ST_Read.

    ``suffix`` controls GDAL driver detection. ``con`` is reused when given, else opened and closed.
    """
    owns_con = con is None
    if owns_con:
        con = get_duckdb_connection(load_spatial=True, load_httpfs=False)
    temp_file = scratch_path(suffix, prefix="arcgis_page_")

    try:
        with open(temp_file, "w") as f:
            json.dump(doc, f)

        query = f"""
            SELECT
                {as_wkb_sql("geom")} as {quote_identifier(BUILT_GEOMETRY_COLUMN)},
                * EXCLUDE ({exclude})
            FROM ST_Read({sql_path(temp_file)})
        """

        # Must be in effect while ST_Read reads the temp file.
        with _gdal_geojson_size_limit_lifted():
            return con.sql(query).arrow().read_all()

    finally:
        if owns_con:
            con.close()
        unlink_released_file(temp_file)


def _geojson_page_to_table(features: list[dict], con=None) -> pa.Table | None:
    """Convert one page of GeoJSON features to a WKB table, or None if there are no features."""
    if not features:
        return None

    # DuckDB ST_Read adds OGC_FID for GeoJSON, which we exclude
    return _json_doc_to_table(
        {"type": "FeatureCollection", "features": features},
        exclude="geom, OGC_FID",
        suffix=".geojson",
        con=con,
    )


def _prepare_esrijson_for_gdal(page: dict) -> dict:
    """Return a shallow copy of an EsriJSON page with `geometryType` first and `features` last.

    GDAL picks its driver from the start of the file; a large `features` array hides the marker.
    """
    prepared = {"geometryType": page["geometryType"]} if "geometryType" in page else {}
    prepared.update(page)
    if "features" in prepared:
        prepared["features"] = prepared.pop("features")
    return prepared


def _esrijson_page_to_table(page: dict, con=None) -> pa.Table | None:
    """Convert a page of EsriJSON features to a WKB table, or None if there are no features.

    GDAL's driver needs the whole response object. Extra columns such as OGC_FID may remain.
    """
    if not page.get("features"):
        return None

    return _json_doc_to_table(
        _prepare_esrijson_for_gdal(page), exclude="geom", suffix=".json", con=con
    )


def _stream_features_to_parquet(
    service_url: str,
    layer_info: ArcGISLayerInfo,
    output_path: str,
    where: str = "1=1",
    bbox: tuple[float, float, float, float] | None = None,
    out_fields: str = "*",
    max_features: int | None = None,
    token: str | None = None,
    batch_size: int | None = None,
    max_workers: int = 1,
    output_wkid: int | None = None,
    max_allowable_offset: float | None = None,
    verbose: bool = False,
    timeout: float = DEFAULT_TIMEOUT,
) -> tuple[int, dict | None]:
    """Stream features to a raw Parquet file, holding one page in memory at a time.

    Returns the feature count and the server's spatialReference (None without ``output_wkid``).
    """
    # A fixed schema from layer metadata prevents type mismatches between batches.
    target_schema = _target_schema(layer_info, out_fields)

    debug(f"Built schema from layer metadata: {len(target_schema)} fields")

    writer = None
    total_rows = 0
    page_count = 0
    detected_sr: dict | None = None

    # One DuckDB connection for all page conversions (a fresh connection per
    # page would re-load the spatial extension thousands of times)
    con = get_duckdb_connection(load_spatial=True, load_httpfs=False)

    try:
        for page in fetch_all_features(
            service_url,
            layer_info,
            where,
            bbox=bbox,
            out_fields=out_fields,
            max_features=max_features,
            token=token,
            batch_size=batch_size,
            max_workers=max_workers,
            output_wkid=output_wkid,
            max_allowable_offset=max_allowable_offset,
            verbose=verbose,
            timeout=timeout,
        ):
            features = page.get("features", [])
            if not features:
                continue

            # Stop at the first page if the returned spatial reference is one gpio cannot
            # write down: the rest of the download would be thrown away.
            if output_wkid is not None and detected_sr is None:
                detected_sr = page.get("spatialReference")
                if detected_sr and _extract_crs_from_spatial_reference(detected_sr) is None:
                    raise GeoParquetError(
                        "The service returned a spatial reference gpio cannot describe; "
                        "stopped after the first page: " + _unresolvable_crs_message(detected_sr)
                    )

            # Convert this page to Arrow table
            if output_wkid is not None:
                page_table = _esrijson_page_to_table(page, con=con)
            else:
                page_table = _geojson_page_to_table(features, con=con)
            if page_table is None:
                continue

            page_count += 1

            # The layer metadata schema is authoritative: columns are cast to it (DuckDB's int64
            # inference is narrowed to a declared int32), never promoted.
            try:
                page_table = _cast_table_to_schema(
                    page_table, target_schema, page_info=f"batch {page_count}"
                )
            except ValueError as e:
                # Cast failure (e.g. a value that overflows a declared narrower type)
                raise GeoParquetError(
                    f"Failed to cast batch {page_count} to target schema. "
                    f"The page's values could not be reconciled with the "
                    f"layer's declared field types. {e}"
                ) from e

            # Seed the writer from the reconciled table, whose columns are all nullable;
            # the metadata schema would cause a nullability mismatch.
            if writer is None:
                writer = pq.ParquetWriter(output_path, page_table.schema)

            # Write this page
            writer.write_table(page_table)
            total_rows += page_table.num_rows

            # Free memory from this page
            del page_table

        debug(f"Streamed {total_rows} features in {page_count} pages to temp file")
        return total_rows, detected_sr

    finally:
        con.close()
        if writer is not None:
            writer.close()


def _resolve_geometry_types(table: pa.Table, esri_geometry_type: str, verbose: bool) -> list[str]:
    """Geometry types for the geo block, read from the fetched WKB; ``[]`` when unknown.

    Never the layer's ``geometryType``, which is coarser than the data and says nothing of Z/M.
    """
    # Only reached with a geometry column: without one there is no geo block.
    geometry = table.column(BUILT_GEOMETRY_COLUMN)
    if len(geometry) == 0:
        # An empty layer or filter result: already reported, nothing to describe.
        return []
    if geometry.null_count == len(geometry):
        warn("Fetched data holds no geometries; declaring geometry_types as [] (types not known).")
        return []

    computed = geometry_types_of(table, BUILT_GEOMETRY_COLUMN, verbose=verbose)
    if not computed:
        warn(
            "Fetched geometry could not be read, so geometry_types is declared as [] "
            f"rather than guessed from the layer's {esri_geometry_type}."
        )
    return computed


def arcgis_to_table(
    service_url: str,
    auth: ArcGISAuth | None = None,
    where: str = "1=1",
    bbox: tuple[float, float, float, float] | None = None,
    include_cols: str | None = None,
    exclude_cols: str | None = None,
    limit: int | None = None,
    batch_size: int | None = None,
    max_workers: int = 1,
    output_crs: str | None = None,
    max_allowable_offset: float | None = None,
    verbose: bool = False,
    repair_geometry: bool = True,
    timeout: float = DEFAULT_TIMEOUT,
) -> pa.Table:
    """Convert an ArcGIS Feature Service layer to a WKB table, via a temp Parquet file.

    ``exclude_cols`` is applied after download; ``output_crs`` of None fetches WGS84 GeoJSON.
    """
    configure_verbose(verbose)
    # The one bbox verdict (bbox_parse), before any request. An Esri envelope
    # has no wrapped form, so an antimeridian-crossing bbox is refused by name.
    if bbox is not None:
        bbox = refuse_wrap(parse_bbox(bbox), "ArcGIS")

    # Validate the output CRS before any network work. "native" needs the layer
    # metadata and is resolved after get_layer_info below.
    output_wkid: int | None = None
    if output_crs is not None and output_crs != "native":
        try:
            output_wkid = canonical_crs_code(_parse_crs_to_wkid(output_crs))
        except ValueError as e:
            raise InvalidParameterError("output_crs", str(e)) from e
        # Parseable is not resolvable, so check before spending a download.
        if _projjson_from_wkid(output_wkid) is None:
            raise InvalidParameterError(
                "output_crs", _unresolvable_crs_message({"wkid": output_wkid})
            )

    # A generalization tolerance must be positive; reject bad values before any
    # network work so the failure is fast and clean.
    if max_allowable_offset is not None and max_allowable_offset <= 0:
        raise InvalidParameterError(
            "max_allowable_offset", "must be a positive number (units of the output CRS)."
        )

    # The CLI's IntRange(1, 5000) never runs for the Python API, so refuse here,
    # before any request.
    if batch_size is not None and (
        isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size < 1
    ):
        raise InvalidParameterError("batch_size", "must be a positive integer (features per page).")

    # Rejects a blank entry before any network work: the Python API never goes
    # through the Click callback.
    include_list = split_column_list(include_cols, "--include-cols")
    exclude_list = split_column_list(exclude_cols, "--exclude-cols")

    # Validate URL
    service_url, _ = validate_arcgis_url(service_url)

    # Resolve authentication
    token = resolve_token(auth, service_url, verbose, timeout=timeout) if auth else None

    # Get layer info (with WHERE and bbox filters applied to count)
    layer_info = get_layer_info(
        service_url, token=token, where=where, bbox=bbox, verbose=verbose, timeout=timeout
    )
    debug(f"Layer: {layer_info.name}")
    debug(f"Geometry type: {layer_info.geometry_type}")
    debug(f"Total features matching filter: {layer_info.total_count}")

    # Check names against the layer metadata, so a typo fails here rather than
    # reaching the server or silently excluding nothing.
    include_list, exclude_list = _resolve_field_selection(layer_info, include_list, exclude_list)

    # Resolve "native" to the layer's advertised SR
    if output_crs == "native":
        output_wkid = _resolve_native_wkid(layer_info.spatial_reference)

    # Determine outFields for server-side column selection
    out_fields = ",".join(include_list) if include_list else "*"

    # The layer's advertised fields are enough to see an --exclude-cols that
    # would leave nothing, so say so before a single feature is downloaded.
    exclude_columns(_target_schema(layer_info, out_fields).names, exclude_list, strict=False)

    if layer_info.total_count == 0:
        filters_applied = where != "1=1" or bbox is not None
        if filters_applied:
            filter_desc = []
            if where != "1=1":
                filter_desc.append(f"where='{where}'")
            if bbox:
                filter_desc.append(f"bbox={bbox}")
            warn(f"No features match filter: {', '.join(filter_desc)}")
        else:
            warn("Layer has no features")
        # An empty result keeps the schema and geo block of a non-empty fetch.
        # from_pydict, not from_batches([]): each column keeps one (empty) chunk.
        schema = _target_schema(layer_info, out_fields)
        empty = pa.Table.from_pydict({name: [] for name in schema.names}, schema=schema)
        return _tag_output_crs(
            _exclude_columns(empty, exclude_list),
            None,
            output_wkid,
            layer_info.geometry_type,
            verbose,
        )

    if include_list:
        debug(f"Requesting fields: {out_fields}")

    # Pass 1: Stream features to temp parquet file (memory-efficient)
    temp_parquet = scratch_path(prefix="arcgis_stream_")

    try:
        progress("Streaming features to temp file...")
        total_rows, detected_sr = _stream_features_to_parquet(
            service_url=service_url,
            layer_info=layer_info,
            output_path=temp_parquet,
            where=where,
            bbox=bbox,
            out_fields=out_fields,
            max_features=limit,
            token=token,
            batch_size=batch_size,
            max_workers=max_workers,
            output_wkid=output_wkid,
            max_allowable_offset=max_allowable_offset,
            verbose=verbose,
            timeout=timeout,
        )

        if total_rows == 0:
            raise GeoParquetError("No features returned from service")

        # Pass 2: Read temp parquet file back as Arrow table
        progress("Reading temp file...")
        table = pq.read_table(temp_parquet)

        # Apply client-side column exclusion if specified
        table = _exclude_columns(table, exclude_list)

        # Repair before building the geo block: ST_MakeValid can change a geometry's
        # type (a bowtie Polygon becomes a MultiPolygon).
        if table.num_rows > 0:
            table, _ = repair_arrow_table_geometry(
                table, BUILT_GEOMETRY_COLUMN, repair=repair_geometry
            )

        table = _tag_output_crs(table, detected_sr, output_wkid, layer_info.geometry_type, verbose)

        success(f"Converted {table.num_rows} features")
        return table

    finally:
        # Best-effort: on Windows pyarrow may still hold the file handle after
        # read_table; the owner retries, then gives up quietly.
        unlink_released_file(temp_parquet)


@uses_aws_profile
def convert_arcgis_to_geoparquet(
    service_url: str,
    output_file: str,
    token: str | None = None,
    token_file: str | None = None,
    username: str | None = None,
    password: str | None = None,
    portal_url: str | None = None,
    where: str = "1=1",
    bbox: tuple[float, float, float, float] | None = None,
    include_cols: str | None = None,
    exclude_cols: str | None = None,
    limit: int | None = None,
    output_crs: str | None = None,
    max_allowable_offset: float | None = None,
    skip_hilbert: bool = False,
    skip_bbox: bool = False,
    max_workers: int = 1,
    batch_size: int | None = None,
    compression: str | None = None,
    compression_level: int | None = None,
    verbose: bool = False,
    geoparquet_version: str | None = None,
    profile: str | None = None,
    row_group_size_mb: int | None = None,
    row_group_rows: int | None = None,
    overwrite: bool = False,
    repair_geometry: bool = True,
    timeout: float = DEFAULT_TIMEOUT,
) -> None:
    """Convert an ArcGIS Feature Service layer to a GeoParquet file.

    ``max_allowable_offset`` is in output CRS units; ``timeout`` is per request, in seconds.
    """
    configure_verbose(verbose)

    handle_output_overwrite(output_file, overwrite)

    # Build auth config
    auth = None
    if any([token, token_file, username, password]):
        auth = ArcGISAuth(
            token=token,
            token_file=token_file,
            username=username,
            password=password,
            portal_url=portal_url,
        )

    # Convert to Arrow table with server-side filtering
    table = arcgis_to_table(
        service_url=service_url,
        auth=auth,
        where=where,
        bbox=bbox,
        include_cols=include_cols,
        exclude_cols=exclude_cols,
        limit=limit,
        batch_size=batch_size,
        max_workers=max_workers,
        output_crs=output_crs,
        max_allowable_offset=max_allowable_offset,
        verbose=verbose,
        repair_geometry=repair_geometry,
        timeout=timeout,
    )

    # Without geometry there is nothing to Hilbert-sort or bbox: write plain Parquet.
    has_geometry = BUILT_GEOMETRY_COLUMN in table.column_names

    # Apply Hilbert ordering if not skipped
    if not skip_hilbert and table.num_rows > 0 and has_geometry:
        progress("Applying Hilbert spatial ordering...")
        from geoparquet_io.core.hilbert_order import hilbert_order_table

        table = hilbert_order_table(table)

    # Add bbox column for spatial query optimization
    if not skip_bbox and table.num_rows > 0 and has_geometry:
        progress("Adding bbox column for spatial query optimization...")
        from geoparquet_io.core.add.bbox import add_bbox_table

        table = add_bbox_table(
            table, bbox_column_name="bbox", geometry_column=BUILT_GEOMETRY_COLUMN
        )

    # Write to GeoParquet
    progress(f"Writing to {output_file}...")
    write_geoparquet_table(
        table,
        output_file,
        geometry_column=BUILT_GEOMETRY_COLUMN,
        compression=compression,
        compression_level=compression_level,
        row_group_size_mb=row_group_size_mb,
        row_group_rows=row_group_rows,
        geoparquet_version=geoparquet_version,
        verbose=verbose,
        profile=profile,
    )

    success(f"Converted {table.num_rows} features to {output_file}")
