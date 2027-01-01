"""What kind of geo-bearing Parquet file is this, and is a bbox column wanted?"""

from typing import Any

from geoparquet_io.core.duckdb_metadata import (
    detect_geometry_columns,
    detect_native_geometry_columns,
)
from geoparquet_io.core.file_utils import _get_file_cache_key
from geoparquet_io.core.geo_metadata import declared_version, raw_geo_of_file
from geoparquet_io.core.logging_config import debug

# LRU cache for detect_geoparquet_file_type results
# Using a simple dict cache with manual mtime tracking for invalidation
_file_type_cache: dict[str, tuple[float, dict]] = {}
_FILE_TYPE_CACHE_MAX_SIZE = 100


def _check_file_type_cache(parquet_file: str) -> dict | None:
    """Check cache for file type detection result."""
    cache_key, mtime = _get_file_cache_key(parquet_file)
    if cache_key in _file_type_cache:
        cached_mtime, result = _file_type_cache[cache_key]
        # A remote file has mtime 0 and always uses the cache, so a replaced object reads stale
        # until restart. Key on the ETag if that matters.
        if mtime == 0 or cached_mtime == mtime:
            return result
    return None


def _update_file_type_cache(parquet_file: str, result: dict) -> None:
    """Update cache with file type detection result."""
    global _file_type_cache
    cache_key, mtime = _get_file_cache_key(parquet_file)

    # Simple LRU: if cache is full, clear half of it
    if len(_file_type_cache) >= _FILE_TYPE_CACHE_MAX_SIZE:
        # Remove oldest half
        keys_to_remove = list(_file_type_cache.keys())[: _FILE_TYPE_CACHE_MAX_SIZE // 2]
        for k in keys_to_remove:
            del _file_type_cache[k]

    _file_type_cache[cache_key] = (mtime, result)


def detect_geoparquet_file_type(parquet_file, verbose=False, con=None):
    """Return ``file_type``, "geoparquet_v1", "geoparquet_v2", "parquet_geo_only" or "unknown".

    Also ``geo_version`` (or None), ``has_native_geo_types`` and ``bbox_recommended``. Cached.
    """
    # Check cache first (skip if connection provided - caller wants fresh read)
    if con is None:
        cached_result = _check_file_type_cache(parquet_file)
        if cached_result is not None:
            if verbose:
                debug(f"File type detection (cached): {cached_result}")
            return cached_result.copy()  # Return copy to prevent mutation

    result: dict[str, Any] = {
        "has_geo_metadata": False,
        "geo_version": None,
        "has_native_geo_types": False,
        "file_type": "unknown",
        "bbox_recommended": True,  # Default for v1.x
    }

    # Check for geo metadata (uses PyArrow for local files, DuckDB for remote)
    geo_meta = raw_geo_of_file(parquet_file, con=con).value
    if geo_meta:
        result["has_geo_metadata"] = True
        if isinstance(geo_meta, dict) and "version" in geo_meta:
            # A version that is not a string reads as None, which every consumer handles.
            result["geo_version"] = declared_version(
                geo_meta, default=None, source=str(parquet_file)
            )

    # A GeoArrow struct column counts here (its stats prune like native ones), but only a
    # true Parquet GEOMETRY/GEOGRAPHY column makes a file parquet_geo_only.
    if detect_geometry_columns(parquet_file, con=con):
        result["has_native_geo_types"] = True

    # Determine file type
    if result["has_geo_metadata"]:
        version = result["geo_version"]
        if version and version.startswith("2."):
            result["file_type"] = "geoparquet_v2"
            result["bbox_recommended"] = False  # V2 uses native geo row group stats
        else:
            result["file_type"] = "geoparquet_v1"
            result["bbox_recommended"] = True  # V1.x needs bbox for spatial filtering
    elif result["has_native_geo_types"] and detect_native_geometry_columns(parquet_file, con=con):
        result["file_type"] = "parquet_geo_only"
        result["bbox_recommended"] = False  # Native geo types provide row group stats
    # else: remains "unknown"

    # Cache only a positive answer, and only without a connection: an "unknown"
    # is a refusal (not GeoParquet), and a refusal must not outlive a fixed file.
    if con is None and result["file_type"] != "unknown":
        _update_file_type_cache(parquet_file, result)

    if verbose:
        debug(f"File type detection: {result}")

    return result


def detect_geoparquet_file_type_cache_clear():
    """Clear the file type detection cache."""
    global _file_type_cache
    _file_type_cache = {}


# Add cache_clear method to the function for compatibility
detect_geoparquet_file_type.cache_clear = detect_geoparquet_file_type_cache_clear  # type: ignore[attr-defined]
