#!/usr/bin/env python3
"""Check row groups, compression, and bbox columns."""

from enum import Enum

from geoparquet_io.core.bbox_structure import check_bbox_structure
from geoparquet_io.core.check_verdict import (
    COULD_NOT_RUN_KEY,
    ERROR_KEY,
    ISSUE_SEVERITY_KEY,
    SEVERITY_KEY,
    combine_results,
    severity,
)
from geoparquet_io.core.duckdb_metadata import get_compression_info as duckdb_get_compression_info
from geoparquet_io.core.duckdb_metadata import get_row_group_stats_summary
from geoparquet_io.core.file_type import detect_geoparquet_file_type
from geoparquet_io.core.geo_metadata import (
    BBOX_REWRITE_HINT,
    bboxless_covering_columns,
    covering_supported,
    declared_version,
    raw_geo_of_file,
)
from geoparquet_io.core.geometry_detection import primary_geometry_column
from geoparquet_io.core.logging_config import debug, error, info, progress, success, warn
from geoparquet_io.core.metadata_utils import has_parquet_geo_row_group_stats
from geoparquet_io.core.parquet_writer import DEFAULT_ROW_GROUP_ROWS
from geoparquet_io.core.sizing import bytes_to_mb, format_size

#: Shared with ``check_optimization`` so both checks word it the same way.
_NO_COMPRESSION_INFO = "No compression information available (file has no row groups)"

#: The band ``check row-group`` passes or fails a file on. Deliberately wide: it must
#: accept mainstream writers' defaults, such as DuckDB's 122,880 rows per group.
GENERAL_ROW_COUNT_RANGE = (10_000, 200_000)

#: The narrower band, in requested rows, that makes *spatial* filters prune: advice, not a
#: verdict. ``align_to_writer_vector`` keeps its own copy of the top; the two must agree.
SPATIAL_ROW_COUNT_RANGE = (10_000, 50_000)


class CheckProfile(str, Enum):  # noqa: UP042 - Preserve str(member) in public messages.
    """Use cases to judge a file against; ``web`` means queried directly from the browser."""

    web = "web"


def get_row_group_stats(parquet_file):
    """Get row group counts, row totals and average group size (in bytes) from a parquet file."""

    return get_row_group_stats_summary(parquet_file)


def assess_row_group_size(
    avg_group_size_bytes, total_size_bytes, profile: CheckProfile | None = None
):
    """Return ``(status, message, color)``; status is "optimal", "suboptimal" or "poor"."""
    avg_group_size_mb = bytes_to_mb(avg_group_size_bytes)
    total_size_mb = bytes_to_mb(total_size_bytes)

    if total_size_mb < 64:
        return "optimal", "Row group size is appropriate for small file", "green"

    if profile == CheckProfile.web:
        if avg_group_size_mb < 1.5:
            return (
                "suboptimal",
                "Row group size may be excessively small for queries directly from a web frontend",
                "yellow",
            )
        elif avg_group_size_mb > 128 and avg_group_size_mb <= 256:
            return (
                "suboptimal",
                "Row group size may be excessively large for queries directly from a web frontend",
                "yellow",
            )
        elif avg_group_size_mb > 256:
            return (
                "poor",
                "Row group size is too large for queries directly from a web frontend",
                "red",
            )
        else:
            return (
                "optimal",
                "Row group size could be appropriate for queries directly from a web frontend",
                "green",
            )

    if 64 <= avg_group_size_mb <= 256:
        return "optimal", "Row group size is optimal (64-256 MB)", "green"
    elif 32 <= avg_group_size_mb < 64 or 256 < avg_group_size_mb <= 512:
        return (
            "suboptimal",
            "Row group size is suboptimal. Recommended size is 64-256 MB",
            "yellow",
        )
    else:
        return (
            "poor",
            "Row group size is outside recommended range. Target 64-256 MB for best performance",
            "red",
        )


def _is_small_single_group(total_size_bytes=None, num_groups=None) -> bool:
    """A sub-64 MB file already written as one row group.

    No rewrite can improve it, so both the verdict and the ``--fix`` trigger exempt it.
    """
    if total_size_bytes is None or num_groups is None:
        return False
    return bytes_to_mb(total_size_bytes) < 64 and num_groups == 1


def row_count_fix_available(avg_rows, total_size_bytes=None, num_groups=None) -> bool:
    """Whether a rewrite would move the file into ``SPATIAL_ROW_COUNT_RANGE``.

    Not the same as a non-optimal verdict, which uses the wider ``GENERAL_ROW_COUNT_RANGE``.
    """
    if _is_small_single_group(total_size_bytes, num_groups):
        return False
    spatial_low, spatial_high = SPATIAL_ROW_COUNT_RANGE
    return not (spatial_low <= avg_rows <= spatial_high)


def assess_row_count(avg_rows, total_size_bytes=None, num_groups=None):
    """Return ``(status, message, color)`` for the average row count per group.

    The verdict is ``GENERAL_ROW_COUNT_RANGE``; ``SPATIAL_ROW_COUNT_RANGE`` is only advice.
    """
    general_low, general_high = GENERAL_ROW_COUNT_RANGE
    spatial_low, spatial_high = SPATIAL_ROW_COUNT_RANGE
    general_band = f"{general_low:,}-{general_high:,}"
    spatial_band = f"{spatial_low:,}-{spatial_high:,}"

    # For small files with a single row group, any row count is fine
    if _is_small_single_group(total_size_bytes, num_groups):
        return "optimal", "Row count is appropriate for small file", "green"

    if avg_rows < 2000:
        return (
            "poor",
            f"Row count per group is very low. Target {general_band} rows per group",
            "red",
        )
    elif avg_rows > 1000000:
        return (
            "poor",
            f"Row count per group is very high. Target {general_band} rows per group",
            "red",
        )
    elif general_low <= avg_rows <= general_high:
        if avg_rows > spatial_high:
            return (
                "optimal",
                f"Row count per group is optimal for general use ({general_band}); "
                f"spatial queries prune more with {spatial_band} rows per group",
                "green",
            )
        return "optimal", "Row count per group is optimal", "green"
    else:
        return (
            "suboptimal",
            f"Row count per group is outside recommended range ({general_band})",
            "yellow",
        )


def get_compression_info(parquet_file, column_name=None):
    """Return a mapping of column names to their compression algorithms."""

    return duckdb_get_compression_info(parquet_file, column_name)


def check_row_groups(
    parquet_file,
    verbose=False,
    return_results=False,
    quiet=False,
    profile: CheckProfile | None = None,
):
    """Check row group optimization and print results, unless ``quiet``.

    Returns a dict of results only when ``return_results`` is True.
    """
    stats = get_row_group_stats(parquet_file)

    size_status, size_message, size_color = assess_row_group_size(
        stats["avg_group_size"], stats["total_size"], profile=profile
    )
    row_status, row_message, row_color = assess_row_count(
        stats["avg_rows_per_group"], stats["total_size"], stats["num_groups"]
    )

    # Build results dict
    # Pass if row count is optimal (size guidelines are secondary)
    passed = row_status == "optimal"
    issues = []
    recommendations = []

    # Only report size issues if row count is also problematic
    # (Row count is what we optimize for; size is just a guideline)
    if size_status != "optimal" and row_status != "optimal":
        issues.append(size_message)
        recommendations.append("Rewrite with optimal row group size (64-256 MB)")

    if row_status != "optimal":
        issues.append(row_message)
        recommendations.append(
            f"Target {GENERAL_ROW_COUNT_RANGE[0]:,}-{GENERAL_ROW_COUNT_RANGE[1]:,} rows per group"
        )

    # --fix writes DEFAULT_ROW_GROUP_ROWS, so its trigger is the spatial band, not the
    # verdict's general one.
    fix_available = row_count_fix_available(
        stats["avg_rows_per_group"], stats["total_size"], stats["num_groups"]
    )
    spatial_band = f"{SPATIAL_ROW_COUNT_RANGE[0]:,}-{SPATIAL_ROW_COUNT_RANGE[1]:,}"
    # A file inside the general band but outside the spatial one passes and still has a
    # fix waiting. Say so, rather than report "optimal" and then rewrite the file.
    fix_but_optimal = fix_available and row_status == "optimal"
    if fix_but_optimal:
        recommendations.append(
            f"Rewrite with {spatial_band} rows per group so spatial filters prune "
            f"(gpio check row-group --fix writes {DEFAULT_ROW_GROUP_ROWS:,})"
        )

    results = {
        "passed": passed,
        "stats": stats,
        "size_status": size_status,
        "row_status": row_status,
        "issues": issues,
        "recommendations": recommendations,
        "fix_available": fix_available,
    }

    # Print results (skip if quiet mode)
    if not quiet:
        progress("\nRow Group Analysis:")
        progress(f"Number of row groups: {stats['num_groups']}")

        # Color-based output for size
        size_msg = f"Average group size: {format_size(stats['avg_group_size'])}"
        if size_color == "green":
            success(size_msg)
            success(size_message)
        elif size_color == "yellow":
            warn(size_msg)
            warn(size_message)
        else:
            error(size_msg)
            error(size_message)

        # Color-based output for rows
        row_msg = f"Average rows per group: {stats['avg_rows_per_group']:,.0f}"
        if row_color == "green":
            success(row_msg)
            success(row_message)
        elif row_color == "yellow":
            warn(row_msg)
            warn(row_message)
        else:
            error(row_msg)
            error(row_message)

        if fix_but_optimal:
            warn(
                f"Row groups are larger than the spatial band ({spatial_band}); "
                f"--fix rewrites at {DEFAULT_ROW_GROUP_ROWS:,} rows per group"
            )

        progress(f"\nTotal file size: {format_size(stats['total_size'])}")

        if size_status != "optimal" or row_status != "optimal" or fix_but_optimal:
            general_low, general_high = GENERAL_ROW_COUNT_RANGE
            spatial_low, spatial_high = SPATIAL_ROW_COUNT_RANGE
            progress("\nRow Group Guidelines:")
            progress("- Optimal size: 64-256 MB per row group")
            progress(
                f"- Optimal rows: {general_low:,}-{general_high:,} rows per group (general use)"
            )
            progress("- Small files (<64 MB): single row group is fine")
            progress(
                f"- Spatial queries: {spatial_low:,}-{spatial_high:,} rows per group with "
                "Hilbert sorting and GeoParquet v2.0 enables optimal row group skipping "
                f"(gpio writes {DEFAULT_ROW_GROUP_ROWS:,} by default)"
            )

    if return_results:
        return results


def _check_parquet_geo_only(parquet_file, file_type_info, verbose, return_results, quiet=False):
    """Check parquet-geo-only file (no geo metadata is expected)."""
    bbox_info = check_bbox_structure(parquet_file, verbose)
    stats_info = has_parquet_geo_row_group_stats(parquet_file)

    issues = []
    recommendations = []

    # For parquet-geo-only, bbox column is NOT recommended
    if bbox_info["has_bbox_column"]:
        issues.append(
            f"Bbox column '{bbox_info['bbox_column_name']}' found "
            "(not needed for native Parquet geo types)"
        )
        recommendations.append(
            "Remove bbox column with --fix (native geo types provide row group stats)"
        )

    passed = not bbox_info["has_bbox_column"]

    # Print results (skip if quiet mode)
    if not quiet:
        progress("\nParquet Geo Analysis:")
        success("✓ File uses native Parquet GEOMETRY/GEOGRAPHY types")
        # Information, not a finding: parquet-geo-only is a valid layout.
        info("ℹ️  No GeoParquet metadata (file uses parquet-geo-only format)")
        info("   Use 'gpio convert --geoparquet-version 2.0' to add GeoParquet 2.0 metadata")

        if bbox_info["has_bbox_column"]:
            warn(
                f"⚠️  Bbox column '{bbox_info['bbox_column_name']}' found "
                "(unnecessary - native geo types have row group stats)"
            )
            info("   Use --fix to remove the bbox column")
        else:
            success("✓ No bbox column (correct for native Parquet geo types)")

        if stats_info["has_stats"]:
            success("✓ Row group statistics available for spatial filtering")

    if return_results:
        return {
            "passed": passed,
            "file_type": "parquet_geo_only",
            "has_geo_metadata": False,
            "has_native_geo_types": True,
            "has_bbox_column": bbox_info["has_bbox_column"],
            "bbox_column_name": bbox_info.get("bbox_column_name"),
            "has_row_group_stats": stats_info["has_stats"],
            "needs_bbox_removal": bbox_info["has_bbox_column"],
            "issues": issues,
            "recommendations": recommendations,
            "fix_available": bbox_info["has_bbox_column"],
        }


def _check_geoparquet_v2(parquet_file, file_type_info, verbose, return_results, quiet=False):
    """Check GeoParquet 2.0 file (a bbox column is optional, but must be declared)."""
    bbox_info = check_bbox_structure(parquet_file, verbose)
    stats_info = has_parquet_geo_row_group_stats(parquet_file)

    issues = []
    recommendations = []

    # 2.0 has no `covering`, but its readers must tolerate unknown fields, so a declared bbox
    # column is fine. An *undeclared* one costs bytes and no reader can use it.
    undeclared_bbox = bbox_info["has_bbox_column"] and not bbox_info["has_bbox_metadata"]
    if undeclared_bbox:
        issues.append(
            f"Bbox column '{bbox_info['bbox_column_name']}' is not declared in the "
            "'covering' metadata, so no reader can use it"
        )
        recommendations.append(
            "Declare it with 'gpio add bbox-metadata', or remove the column with --fix"
        )

    passed = not undeclared_bbox

    # Print results (skip if quiet mode)
    if not quiet:
        progress("\nGeoParquet 2.0 Metadata:")
        success(f"✓ Version {file_type_info['geo_version']}")
        success("✓ Uses native Parquet GEOMETRY/GEOGRAPHY types")

        if undeclared_bbox:
            warn(
                f"⚠️  Bbox column '{bbox_info['bbox_column_name']}' found but not declared "
                "in 'covering' metadata"
            )
            info("   As written, it costs file size and no reader can use it.")
            info("   Declare it with 'gpio add bbox-metadata', or use --fix to remove it.")
        elif bbox_info["has_bbox_column"]:
            success(
                f"✓ Bbox covering column '{bbox_info['bbox_column_name']}' declared "
                "(optional in 2.0; enables page-level pruning)"
            )
        else:
            success("✓ No bbox column (native geo statistics are enough for most files)")

        if stats_info["has_stats"]:
            success("✓ Row group statistics available for spatial filtering")

    if return_results:
        return {
            "passed": passed,
            "file_type": "geoparquet_v2",
            "has_geo_metadata": True,
            "version": file_type_info["geo_version"],
            "has_native_geo_types": True,
            "has_bbox_column": bbox_info["has_bbox_column"],
            "bbox_column_name": bbox_info.get("bbox_column_name"),
            "has_row_group_stats": stats_info["has_stats"],
            # Only an *undeclared* bbox column is removable: --fix must not
            # delete a covering the file legitimately declares.
            "needs_bbox_removal": undeclared_bbox,
            "issues": issues,
            "recommendations": recommendations,
            "fix_available": undeclared_bbox,
        }


def _geo_block(parquet_file, geo_meta):
    """The file's ``geo`` block: the caller's when already read, else read here.

    None can mean "not supplied", because a file with no ``geo`` key also reads as None.
    """
    return raw_geo_of_file(parquet_file).block if geo_meta is None else geo_meta


def _check_geoparquet_v1(
    parquet_file, file_type_info, verbose, return_results, quiet=False, geo_meta=None
):
    """Check GeoParquet 1.x file (existing logic, bbox IS recommended)."""

    geo_meta = _geo_block(parquet_file, geo_meta)
    # Report, do not sanitize: a block that is not an object, or a version that is not a string,
    # reads as "0.0.0". The comparison below needs a string.
    version = declared_version(geo_meta, default="0.0.0", source=str(parquet_file))
    bbox_info = check_bbox_structure(parquet_file, verbose)

    # Build results
    issues = []
    recommendations = []

    if version < "1.1.0":
        issues.append(f"GeoParquet version {version} is outdated")
        recommendations.append("Upgrade to version 1.1.0+")

    needs_bbox_column = not bbox_info["has_bbox_column"]
    # 'covering' is 1.1-only, so a 1.0 file with a bbox column is not missing one. A struct
    # that cannot legally carry one needs a schema rewrite: `gpio add bbox --force`.
    covering_problem = bbox_info.get("covering_problem") if bbox_info["has_bbox_column"] else None
    cannot_declare_covering = bool(covering_problem)
    needs_bbox_metadata = (
        covering_supported(version)
        and bbox_info["has_bbox_column"]
        and not bbox_info["has_bbox_metadata"]
        and not cannot_declare_covering
    )

    if needs_bbox_column:
        issues.append("No bbox column found")
        recommendations.append("Add bbox column for better query performance")

    if needs_bbox_metadata:
        issues.append("Bbox column exists but missing metadata covering")
        recommendations.append("Add bbox covering to metadata")

    if cannot_declare_covering:
        declared = bbox_info["has_bbox_metadata"] and covering_supported(version)
        issues.append(
            ("Covering declared over a " if declared else "Cannot declare a covering: ")
            + str(covering_problem)
            + (" -- gpio check spec rejects it" if declared else "")
        )
        recommendations.append(BBOX_REWRITE_HINT)

    # The inverse mismatch: a pre-1.1 file that carries the 1.1-only key anyway.
    # 'gpio check spec' rejects such a file, so don't affirm it here.
    has_illegal_covering = bbox_info["has_bbox_metadata"] and not covering_supported(version)
    if has_illegal_covering:
        issues.append(f"Metadata covering present but version {version} predates 'covering' (1.1)")
        recommendations.append("Upgrade to version 1.1.0+ to keep the bbox covering")

    passed = (
        version >= "1.1.0"
        and not needs_bbox_column
        and not needs_bbox_metadata
        and not cannot_declare_covering
    )
    # Everything above is advice except a covering the file *declares* and the spec rejects.
    declares_rejected_covering = has_illegal_covering or (
        cannot_declare_covering and bbox_info["has_bbox_metadata"] and covering_supported(version)
    )

    # Always suggest v2.0 upgrade for v1.x files
    recommendations.append(
        "Consider upgrading to GeoParquet 2.0 for native spatial stats "
        "and filter pushdown. Run: gpio convert geoparquet input.parquet "
        "output.parquet --geoparquet-version 2.0"
    )

    # Print results (skip if quiet mode)
    if not quiet:
        progress("\nGeoParquet Metadata:")
        if version >= "1.1.0":
            success(f"✓ Version {version}")
        else:
            warn(f"⚠️ Version {version} (upgrade to 1.1.0+ recommended)")

        if bbox_info["has_bbox_column"]:
            if has_illegal_covering:
                error(
                    f"✗ Found bbox column '{bbox_info['bbox_column_name']}' with covering "
                    f"metadata, but 'covering' requires GeoParquet 1.1+ (this file is {version}) "
                    "— run 'gpio check spec' for details"
                )
            elif cannot_declare_covering and declares_rejected_covering:
                error(f"✗ {issues[-1]}. {BBOX_REWRITE_HINT}")
            elif cannot_declare_covering:
                warn(
                    f"⚠️  {issues[-2] if has_illegal_covering else issues[-1]}. {BBOX_REWRITE_HINT}"
                )
            elif bbox_info["has_bbox_metadata"]:
                success(
                    f"✓ Found bbox column '{bbox_info['bbox_column_name']}' "
                    "with proper metadata covering"
                )
            elif needs_bbox_metadata:
                warn(
                    f"⚠️  Found bbox column '{bbox_info['bbox_column_name']}' but missing "
                    "bbox covering metadata (add to metadata to help inform clients)"
                )
            else:
                info(
                    f"ℹ️  Found bbox column '{bbox_info['bbox_column_name']}'; the 'covering' "
                    f"key that advertises it needs GeoParquet 1.1+ (this file is {version})"
                )
        else:
            warn("⚠️  No bbox column found (recommended for better performance)")

        info(
            "ℹ️  GeoParquet 2.0 is available, with native spatial stats and filter pushdown. "
            "Run: gpio convert geoparquet input.parquet output.parquet --geoparquet-version 2.0"
        )

    if return_results:
        return {
            "passed": passed,
            SEVERITY_KEY: severity(passed, failure=declares_rejected_covering),
            "file_type": "geoparquet_v1",
            "has_geo_metadata": True,
            "version": version,
            "has_bbox_column": bbox_info["has_bbox_column"],
            "has_bbox_metadata": bbox_info["has_bbox_metadata"],
            "bbox_column_name": bbox_info.get("bbox_column_name"),
            "needs_bbox_column": needs_bbox_column,
            "needs_bbox_metadata": needs_bbox_metadata,
            # A real problem that `--fix` does not touch: the repair is a schema rewrite.
            "cannot_declare_covering": cannot_declare_covering,
            "covering_problem": covering_problem,
            "issues": issues,
            "recommendations": recommendations,
            "fix_available": needs_bbox_column or needs_bbox_metadata,
        }


def check_metadata_and_bbox(
    parquet_file, verbose=False, return_results=False, quiet=False, geo_meta=None
):
    """Check GeoParquet metadata version and bbox structure; a dict when ``return_results``.

    A bbox column is recommended for 1.x, but not for native geo types, which have statistics.
    """
    # Detect file type first
    file_type_info = detect_geoparquet_file_type(parquet_file, verbose)

    # Handle parquet-geo-only case (no geo metadata is intentional)
    if file_type_info["file_type"] == "parquet_geo_only":
        return _check_parquet_geo_only(parquet_file, file_type_info, verbose, return_results, quiet)

    # Handle GeoParquet 2.0 case
    if file_type_info["file_type"] == "geoparquet_v2":
        return _check_geoparquet_v2(parquet_file, file_type_info, verbose, return_results, quiet)

    # Handle GeoParquet 1.x case
    if file_type_info["file_type"] == "geoparquet_v1":
        return _check_geoparquet_v1(
            parquet_file, file_type_info, verbose, return_results, quiet, geo_meta=geo_meta
        )

    # Unknown file type - no geo indicators found
    if not quiet:
        error("\n✗ No GeoParquet metadata found")
    if return_results:
        return {
            "passed": False,
            SEVERITY_KEY: severity(False, failure=True),
            "file_type": "unknown",
            "has_geo_metadata": False,
            "issues": ["No GeoParquet metadata or native Parquet geo types found"],
            "recommendations": [],
            "fix_available": False,
        }


def check_cover_encoding(
    parquet_file, verbose=False, return_results=False, quiet=False, geo_meta=None
):
    """A declared ``covering`` must carry the ``bbox`` encoding, the only one defined.

    Applies at any version, even without a bbox column; ``fix_bboxless_cover`` is the repair.
    """
    columns = bboxless_covering_columns(_geo_block(parquet_file, geo_meta))

    issues = []
    recommendations = []
    if columns:
        named = ", ".join(f"'{column}'" for column in columns)
        issues.append(
            f"Covering on {named} has no 'bbox' member, the only encoding the spec defines"
        )
        recommendations.append("Drop the unusable covering: gpio check all --fix")
        if not quiet:
            error(
                f"\n✗ Covering on {named} declares no 'bbox' — readers that use the covering "
                "(geopandas among them) cannot open this file at all"
            )
    elif verbose and not quiet:
        debug("Covering encoding: nothing declared that a reader cannot use")

    if return_results:
        return {
            "passed": not columns,
            # A reader cannot open the file at all: a failure, not advice.
            SEVERITY_KEY: severity(not columns, failure=True),
            "issues": issues,
            "recommendations": recommendations,
            "bboxless_covering_columns": columns,
            "fix_available": bool(columns),
        }


def check_bbox(
    parquet_file, verbose=False, return_results=False, quiet=False, verify_rows=0, all_rows=False
):
    """``gpio check bbox``: the bbox column and metadata, a usable covering, and the values.

    Comparing values (``verify_rows`` or ``all_rows``) scans data, and ``--fix`` cannot repair it.
    """
    geo_meta = raw_geo_of_file(parquet_file).block
    bbox = check_metadata_and_bbox(
        parquet_file, verbose, return_results=True, quiet=quiet, geo_meta=geo_meta
    )
    covering = check_cover_encoding(
        parquet_file, verbose, return_results=True, quiet=quiet, geo_meta=geo_meta
    )
    values = None
    if bbox is not None:
        from geoparquet_io.core.check_bbox_values import check_bbox_covers_geometry

        values = check_bbox_covers_geometry(
            parquet_file,
            sample_rows=verify_rows,
            all_rows=all_rows,
            verbose=verbose,
            quiet=quiet,
            bbox_column=bbox.get("bbox_column_name"),
            geo_meta=geo_meta,
        )
    if not return_results:
        return None
    checks = [bbox, covering] if values is None else [bbox, covering, values]
    combined = combine_results(checks)
    result = {
        **bbox,
        "passed": all(check["passed"] for check in checks),
        SEVERITY_KEY: combined[SEVERITY_KEY],
        "issues": combined["issues"],
        ISSUE_SEVERITY_KEY: combined[ISSUE_SEVERITY_KEY],
        # The values' repair first, so ``--fix`` names it when it declines.
        "recommendations": [
            *(values["recommendations"] if values else []),
            *bbox.get("recommendations", []),
            *covering["recommendations"],
        ],
        "bboxless_covering_columns": covering["bboxless_covering_columns"],
    }
    if values is not None:
        result["bbox_values"] = values
        if combined[COULD_NOT_RUN_KEY]:
            result[COULD_NOT_RUN_KEY] = combined[COULD_NOT_RUN_KEY]
            result[ERROR_KEY] = values.get(ERROR_KEY)
    return result


def check_compression(parquet_file, verbose=False, return_results=False, quiet=False):
    """Check the geometry column's compression; returns a dict when ``return_results``."""
    primary_col = primary_geometry_column(parquet_file, verbose=verbose)
    if not primary_col:
        if not quiet:
            error("\n✗ No geometry column found")
        if return_results:
            return {
                "passed": False,
                SEVERITY_KEY: severity(False, failure=True),
                "current_compression": None,
                "geometry_column": None,
                "issues": ["No geometry column found"],
                "recommendations": [],
                "fix_available": False,
            }
        return

    compression = get_compression_info(parquet_file, primary_col).get(primary_col)
    if compression is None:
        # A file with no row groups has no column chunks, so parquet_metadata() reports no
        # codec. There is nothing to re-compress, so this passes.
        if not quiet:
            progress("\nCompression Analysis:")
            info(f"ℹ️  {_NO_COMPRESSION_INFO}")
        if return_results:
            return {
                "passed": True,
                "current_compression": None,
                "geometry_column": primary_col,
                "issues": [],
                "recommendations": [],
                "fix_available": False,
            }
        return

    passed = compression == "ZSTD"

    issues = []
    recommendations = []
    if not passed:
        issues.append(f"{compression} compression instead of ZSTD")
        recommendations.append("Re-compress with ZSTD for better performance")

    results = {
        "passed": passed,
        "current_compression": compression,
        "geometry_column": primary_col,
        "issues": issues,
        "recommendations": recommendations,
        "fix_available": not passed,
    }

    # Print results (skip if quiet mode)
    if not quiet:
        progress("\nCompression Analysis:")
        if compression == "ZSTD":
            success(f"✓ ZSTD compression on geometry column '{primary_col}'")
        else:
            warn(
                f"⚠️  {compression} compression on geometry column '{primary_col}' (ZSTD recommended)"
            )

    if return_results:
        return results


def check_bloom_filters(parquet_file, verbose=False, return_results=False, quiet=False):
    """Report which columns have bloom filters; a dict when ``return_results``.

    Informational only: ``passed`` is always True.
    """
    from geoparquet_io.core.duckdb_metadata import get_bloom_filter_info

    bloom_info = get_bloom_filter_info(parquet_file)

    columns_with = [
        entry["column_name"] for entry in bloom_info if entry["row_groups_with_bloom_filter"] > 0
    ]
    columns_without = [
        entry["column_name"] for entry in bloom_info if entry["row_groups_with_bloom_filter"] == 0
    ]
    has_bloom = len(columns_with) > 0

    total_bloom_bytes = sum(entry["total_bloom_filter_bytes"] for entry in bloom_info)

    results = {
        "passed": True,
        "has_bloom_filters": has_bloom,
        "columns_with_bloom_filters": columns_with,
        "columns_without_bloom_filters": columns_without,
        "bloom_filter_details": bloom_info,
        "total_bloom_filter_bytes": total_bloom_bytes,
    }

    if not quiet:
        progress("\nBloom Filter Analysis:")
        if has_bloom:
            success(
                f"Bloom filters found on {len(columns_with)} column(s): {', '.join(columns_with)}"
            )
            info(f"Total bloom filter size: {format_size(total_bloom_bytes)}")
            if verbose:
                for entry in bloom_info:
                    if entry["row_groups_with_bloom_filter"] > 0:
                        info(
                            f"  {entry['column_name']}: "
                            f"{entry['bloom_filter_coverage_pct']}% coverage, "
                            f"{format_size(entry['total_bloom_filter_bytes'])}"
                        )
        else:
            info("No bloom filters detected")
            if verbose:
                info(
                    "Bloom filters speed up point lookups on low-cardinality columns "
                    "(e.g., city names, categories)"
                )

    if return_results:
        return results


def check_all(
    parquet_file,
    verbose=False,
    return_results=False,
    quiet=False,
    profile: CheckProfile | None = None,
):
    """Run all structure checks; returns an aggregated dict when ``return_results``."""
    row_groups_result = check_row_groups(
        parquet_file, verbose, return_results=True, quiet=quiet, profile=profile
    )
    # Read once for both checks below. Never cache raw_geo_of_file by path: --fix rewrites
    # files in place, and the cache would answer from before the repair.
    geo_meta = raw_geo_of_file(parquet_file).block
    bbox_result = check_metadata_and_bbox(
        parquet_file, verbose, return_results=True, quiet=quiet, geo_meta=geo_meta
    )
    covering_result = check_cover_encoding(
        parquet_file, verbose, return_results=True, quiet=quiet, geo_meta=geo_meta
    )
    compression_result = check_compression(parquet_file, verbose, return_results=True, quiet=quiet)
    bloom_filter_result = check_bloom_filters(
        parquet_file, verbose, return_results=True, quiet=quiet
    )

    if return_results:
        return {
            "row_groups": row_groups_result,
            "bbox": bbox_result,
            "covering": covering_result,
            "compression": compression_result,
            "bloom_filters": bloom_filter_result,
        }


if __name__ == "__main__":
    check_all()
