#!/usr/bin/env python3
"""Apply the fixes that ``gpio check --fix`` offers."""

import contextlib
import functools
import os
import shutil

from geoparquet_io.core.add.bbox import add_bbox_column
from geoparquet_io.core.add.bbox_metadata import add_bbox_metadata
from geoparquet_io.core.bbox_structure import bbox_covering_column_for, resolve_bbox_name
from geoparquet_io.core.common import get_parquet_metadata
from geoparquet_io.core.duckdb_metadata import (
    get_file_metadata,
    get_usable_column_names,
    resolve_rewrite_url,
)
from geoparquet_io.core.duckdb_utils import (
    computed_column_query,
    file_relation,
    file_schema,
    get_duckdb_connection,
    quote_identifier,
    uses_aws_profile,
)
from geoparquet_io.core.exceptions import GeoParquetError
from geoparquet_io.core.file_utils import (
    atomic_write,
    copy_file,
    is_same_file_path,
    resolve_file_url,
    scratch_file,
)
from geoparquet_io.core.geo_metadata import (
    GeoBlockOptions,
    SchemaSource,
    bbox_struct_sql,
    bboxless_covering_columns,
    bounds_of,
    build_bbox_covering,
    compose_geo_block,
    covering_lacks_bbox,
    geo_key_value,
    sanitized_carried_geo,
)
from geoparquet_io.core.geometry_detection import (
    primary_geometry_column,
    require_geometry_column,
    resolve_geometry_read,
)
from geoparquet_io.core.geometry_repair import warn_planar_math_for_file
from geoparquet_io.core.hilbert_order import hilbert_order, hilbert_order_query
from geoparquet_io.core.logging_config import debug, info, progress
from geoparquet_io.core.parquet_footer import patch_or_rewrite
from geoparquet_io.core.parquet_writer import (
    DEFAULT_ROW_GROUP_ROWS,
    WriteOptions,
    resolve_output_geoparquet_version,
    resolve_row_group_rows_for_rewrite,
)
from geoparquet_io.core.remote import RemoteOptions, is_remote_url, needs_httpfs
from geoparquet_io.core.write_funnels import (
    rewrite_file_through_funnel,
    rewrite_footer_kv,
    write_parquet_with_metadata,
)

# Fixes write DEFAULT_ROW_GROUP_ROWS so `check optimization` passes. Give the write facade the
# file whose rows it reads, plus its metadata, or a native-geo input loses its CRS or covering.


@uses_aws_profile
def fix_compression(
    parquet_file, output_file, verbose=False, profile=None, geoparquet_version=None
):
    """Re-compress file with ZSTD compression, returning a fix summary dict."""
    if verbose:
        debug("Applying ZSTD compression...")

    raw_url = resolve_rewrite_url(parquet_file, verbose)

    # The `geo` block carries a 2.0 input's `covering`; the file itself is what the write
    # facade resolves version and CRS from.
    original_metadata, _ = get_parquet_metadata(parquet_file, verbose)

    # Preserve row order from input file (important after Hilbert sorting)
    rewrite_file_through_funnel(
        parquet_file,
        output_file,
        f"SELECT * FROM {file_relation(raw_url)}",
        verbose=verbose,
        profile=profile,
        geoparquet_version=geoparquet_version,
        original_metadata=original_metadata,
        row_group_rows=DEFAULT_ROW_GROUP_ROWS,
    )

    return {"fix_applied": "Re-compressed with ZSTD", "success": True}


def _repaired_cover_block(parquet_file, original_metadata, geo_meta, verbose):
    """The block a bbox-less covering repair writes, and the bbox column it declared.
    A declarable bbox column supplies the missing member, and index entries beside it are kept.
    """
    schema = file_schema(resolve_file_url(parquet_file))
    primary = require_geometry_column(
        primary_geometry_column(schema, geo=geo_meta, verbose=verbose), parquet_file
    )
    block = compose_geo_block(
        SchemaSource(schema, original_metadata),
        GeoBlockOptions(
            geometry_column=primary,
            version=resolve_output_geoparquet_version(
                None, original_metadata=original_metadata, preserve_input=True
            ),
            verbose=verbose,
        ),
    )
    lacked = covering_lacks_bbox((geo_meta.get("columns") or {}).get(primary))
    return block, (bbox_covering_column_for(block, primary) if lacked else None)


@uses_aws_profile
def fix_bboxless_cover(parquet_file, output_file, verbose=False, profile=None):
    """Repair a ``covering`` with no ``bbox`` member, which makes geopandas fail to open the file.
    ``fix_applied`` is None, and nothing is written, when the file has no such covering.
    """
    original_metadata, _ = get_parquet_metadata(parquet_file, verbose)
    geo_meta = sanitized_carried_geo(original_metadata, source=parquet_file)
    columns = bboxless_covering_columns(geo_meta)
    if geo_meta is None or not columns:
        if verbose:
            debug("No covering without a bbox member; nothing to drop.")
        return {"fix_applied": None, "success": True}

    repaired, declared = _repaired_cover_block(parquet_file, original_metadata, geo_meta, verbose)
    if declared:
        info(
            f"Declaring bbox column '{declared}' in the covering that had none "
            "(the entries beside it are kept)"
        )
        fix_applied = f"Added the missing bbox member to covering (column '{declared}')"
    else:
        info(
            "Dropping 'covering' with no bbox member from "
            + ", ".join(f"column '{column}'" for column in columns)
        )
        fix_applied = "Dropped covering with no bbox member"

    patch_or_rewrite(
        parquet_file,
        {"geo": geo_key_value(repaired)},
        output_file=output_file,
        rewrite=functools.partial(
            rewrite_footer_kv,
            write=WriteOptions(remote=RemoteOptions(profile=profile)),
            verbose=verbose,
        ),
        verbose=verbose,
    )

    return {"fix_applied": fix_applied, "success": True}


@uses_aws_profile
def fix_bbox_column(parquet_file, output_file, verbose=False, profile=None):
    """Add missing bbox column, returning a fix summary dict."""
    if verbose:
        debug("Adding bbox column...")

    with atomic_write(
        output_file,
        mode_from=parquet_file,
    ) as destination:
        add_bbox_column(
            input_parquet=parquet_file,
            output_parquet=destination,
            bbox_column_name="bbox",
            dry_run=False,
            verbose=verbose,
            compression=None,
            compression_level=None,
            row_group_rows=DEFAULT_ROW_GROUP_ROWS,
            profile=profile,
            report=False,  # The check caller reports after publishing its final destination.
            overwrite=True,  # check --fix manages file lifecycle
        )

    return {"fix_applied": "Added bbox column", "success": True}


def fix_bbox_metadata(parquet_file, output_file, verbose=False, profile=None):
    """Add missing bbox covering metadata, returning a fix summary dict."""
    if verbose:
        debug("Adding bbox covering metadata...")

    # The input is only read: the rewrite goes straight to output_file in one pass.
    add_bbox_metadata(parquet_file, verbose=verbose, output_file=output_file)

    return {"fix_applied": "Added bbox covering metadata", "success": True}


@uses_aws_profile
def fix_bbox_removal(parquet_file, output_file, bbox_column_name, verbose=False, profile=None):
    """Remove the bbox column from a file whose native geo types give row group statistics."""
    # Always inform user when removing bbox column
    info(f"Removing bbox column '{bbox_column_name}' (not needed for native geo types)")

    raw_url = resolve_rewrite_url(parquet_file, verbose)

    # A repair keeps the file's own version (2.0, or no geo key for a
    # native-geo-only file): the facade's preserve policy.
    gp_version = resolve_output_geoparquet_version(
        None, input_file=parquet_file, preserve_input=True, verbose=verbose
    )

    # The column name comes from the file, so it must be quoted as an identifier. The funnel prunes
    # the dropped column's covering. A native-geo-only input's CRS survives only via `input_file`.
    original_metadata, _ = get_parquet_metadata(parquet_file, verbose)
    rewrite_file_through_funnel(
        parquet_file,
        output_file,
        f"SELECT * EXCLUDE ({quote_identifier(bbox_column_name)}) FROM {file_relation(raw_url)}",
        verbose=verbose,
        profile=profile,
        geoparquet_version=gp_version,
        original_metadata=original_metadata,
        row_group_rows=DEFAULT_ROW_GROUP_ROWS,
    )

    return {"fix_applied": f"Removed bbox column '{bbox_column_name}'", "success": True}


@uses_aws_profile
def fix_bbox_all(
    parquet_file, output_file, needs_column, needs_metadata, verbose=False, profile=None
):
    """Fix both bbox column and metadata issues; the input is only ever read.
    ``fix_applied`` in the returned summary is None when there was nothing to do.
    """
    if not needs_column and not needs_metadata:
        return {"fix_applied": None, "success": True}

    with atomic_write(
        output_file,
        mode_from=parquet_file,
    ) as destination:
        if needs_column:
            # add_bbox_column writes the covering with the column, so a
            # separate metadata pass here would only re-read what it just wrote.
            fix_bbox_column(parquet_file, destination, verbose, profile)
        else:
            fix_bbox_metadata(parquet_file, destination, verbose, profile)

    return {"fix_applied": "Fixed bbox issues", "success": True}


@uses_aws_profile
def fix_spatial_ordering(
    parquet_file,
    output_file,
    verbose=False,
    profile=None,
    geoparquet_version=None,
    relayout=False,
):
    """Apply Hilbert spatial ordering, returning a fix summary dict.
    ``relayout`` fixes the row groups in the same write.
    """
    if verbose:
        debug("Applying Hilbert spatial ordering (this may take a while)...")

    # hilbert_order() refuses an output that is its own input, so a local in-place fix is staged.
    # Keep at least as many row groups as the input, or the spatial check cannot judge the result.
    row_group_rows = DEFAULT_ROW_GROUP_ROWS
    if not relayout:
        file_meta = get_file_metadata(parquet_file)
        row_group_rows = resolve_row_group_rows_for_rewrite(
            file_meta.get("num_rows", 0), file_meta.get("num_row_groups", 0)
        )
    with atomic_write(
        output_file,
        mode_from=parquet_file,
    ) as destination:
        hilbert_order(
            input_parquet=parquet_file,
            output_parquet=destination,
            add_bbox_flag=False,  # bbox should already be added if needed
            verbose=verbose,
            compression=None,
            compression_level=None,
            row_group_rows=row_group_rows,
            profile=profile,
            geoparquet_version=geoparquet_version,
            report=False,  # The check caller reports after final publication.
            overwrite=True,  # check --fix manages file lifecycle
        )

    return {"fix_applied": "Applied Hilbert spatial ordering", "success": True}


@uses_aws_profile
def fix_row_groups(parquet_file, output_file, verbose=False, profile=None, geoparquet_version=None):
    """Rewrite with optimal row group size, returning a fix summary dict."""
    if verbose:
        debug("Optimizing row groups...")

    raw_url = resolve_rewrite_url(parquet_file, verbose)

    # Both halves of what the input has to say about itself, at every version --
    # see fix_compression above.
    original_metadata, _ = get_parquet_metadata(parquet_file, verbose)

    # Read and rewrite with optimal row groups
    rewrite_file_through_funnel(
        parquet_file,
        output_file,
        f"SELECT * FROM {file_relation(raw_url)}",
        verbose=verbose,
        profile=profile,
        geoparquet_version=geoparquet_version,
        original_metadata=original_metadata,
        row_group_rows=DEFAULT_ROW_GROUP_ROWS,
    )

    return {"fix_applied": "Optimized row groups", "success": True}


def _apply_cover_fix(check_results, current_file, scratch, verbose, profile, directory=None):
    """Repair a covering with no bbox member, before any other step reads the block.
    Returns (new_current_file, fixes_applied_list).
    """
    if not (check_results.get("covering") or {}).get("fix_available", False):
        return current_file, []

    temp_file = scratch.enter_context(scratch_file(directory=directory))
    summary = fix_bboxless_cover(current_file, temp_file, verbose, profile)
    if summary["fix_applied"] is None:
        # The check and the repair disagree about this file; keep the input.
        return current_file, []
    return temp_file, [summary["fix_applied"]]


def _apply_bbox_column_fix(bbox_result, current_file, scratch, verbose, profile, directory=None):
    """Handle bbox column addition or removal; returns (new_current_file, fixes_applied_list)."""
    fixes = []

    # Remove bbox column if needed (v2/parquet-geo-only)
    if bbox_result.get("needs_bbox_removal", False):
        temp_file = scratch.enter_context(scratch_file(directory=directory))
        bbox_column_name = bbox_result.get("bbox_column_name")
        fix_bbox_removal(current_file, temp_file, bbox_column_name, verbose, profile)
        fixes.append(f"Removed bbox column '{bbox_column_name}'")
        return temp_file, fixes

    # Add bbox column if needed (v1.x)
    if bbox_result.get("needs_bbox_column", False):
        temp_file = scratch.enter_context(scratch_file(directory=directory))
        if verbose:
            progress("\n[1/4] Adding bbox column...")
        fix_bbox_column(current_file, temp_file, verbose, profile)
        fixes.append("Added bbox column")
        return temp_file, fixes

    return current_file, fixes


def _apply_bbox_metadata_fix(
    bbox_result, current_file, parquet_file, scratch, verbose, profile, directory=None
):
    """Handle bbox metadata addition; returns (new_current_file, fixes_applied_list)."""
    # Skip for v2/parquet-geo-only files
    if bbox_result.get("needs_bbox_removal", False):
        return current_file, []

    needs_metadata = bbox_result.get("needs_bbox_metadata", False)
    added_column_needs_metadata = bbox_result.get(
        "needs_bbox_column", False
    ) and not bbox_result.get("has_bbox_metadata", False)

    if not needs_metadata and not added_column_needs_metadata:
        return current_file, []

    if verbose:
        progress("\n[2/4] Adding bbox covering metadata...")

    if is_same_file_path(current_file, parquet_file):
        # The user's file is only read: the covering goes onto a scratch
        # written in one pass, and current_file leaves the user's path here.
        temp_file = scratch.enter_context(scratch_file(directory=directory))
        fix_bbox_metadata(current_file, temp_file, verbose, profile)
        return temp_file, ["Added bbox covering metadata"]

    fix_bbox_metadata(current_file, current_file, verbose, profile)
    return current_file, ["Added bbox covering metadata"]


def _apply_spatial_ordering_fix(
    check_results,
    current_file,
    scratch,
    verbose,
    profile,
    directory=None,
    geoparquet_version=None,
    relayout=False,
):
    """Handle Hilbert spatial ordering; returns (new_current_file, fixes_applied_list)."""
    spatial_result = check_results.get("spatial", {})
    if not spatial_result or not spatial_result.get("fix_available", False):
        return current_file, []
    if not _batch_sort_wanted(spatial_result):
        return current_file, []

    # A path, not a file: hilbert_order refuses an existing output.
    temp_file = scratch.enter_context(scratch_file(directory=directory))

    if verbose:
        progress("\n[3/4] Applying Hilbert spatial ordering...")
        progress("(This operation may take several minutes on large files)")

    fix_spatial_ordering(current_file, temp_file, verbose, profile, geoparquet_version, relayout)
    return temp_file, ["Applied Hilbert spatial ordering"]


def _batch_sort_wanted(spatial_result: dict) -> bool:
    """Whether ``check all --fix`` should Hilbert-sort this file: only on a judged failure.
    A withheld verdict is not a failure, so small sorted files are not re-sorted on every run.
    """
    return spatial_result.get("judged", True)


@uses_aws_profile
def _fix_bbox_and_spatial_ordering(parquet_file, output_file, verbose, profile, geoparquet_version):
    """Compose the bbox projection and Hilbert sort before their single write."""
    warn_planar_math_for_file("add_bbox", parquet_file)
    metadata, _ = get_parquet_metadata(parquet_file, verbose)
    raw_url = resolve_rewrite_url(parquet_file, verbose)
    primary = require_geometry_column(primary_geometry_column(parquet_file), parquet_file)
    with contextlib.closing(
        get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(raw_url))
    ) as con:
        read = resolve_geometry_read(con, raw_url, primary)
        bbox_name = resolve_bbox_name(get_usable_column_names(raw_url, con), None, requested="bbox")
        source = file_relation(raw_url)
        ordered = hilbert_order_query(
            source,
            read.expr,
            bounds_of(parquet_file, primary),
        )
        query = computed_column_query(
            f"({ordered})", bbox_name, bbox_struct_sql(read.shape_expr, primary, read)
        )
        with atomic_write(output_file, mode_from=parquet_file) as destination:
            write_parquet_with_metadata(
                con,
                query,
                destination,
                input_file=parquet_file,
                original_metadata=metadata,
                custom_metadata={"covering": {"bbox": build_bbox_covering(bbox_name)}},
                row_group_rows=DEFAULT_ROW_GROUP_ROWS,
                verbose=verbose,
                profile=profile,
                geoparquet_version=geoparquet_version,
            )


def _place_result(result_file: str, output_file: str) -> None:
    """Copy the finished file to *output_file*, never move it.
    *result_file* may be the user's own input when no earlier step rewrote anything.
    """
    if is_same_file_path(result_file, output_file):
        return
    with atomic_write(output_file) as destination:
        if is_remote_url(result_file):
            copy_file(result_file, destination)
        else:
            shutil.copy2(result_file, destination)


def _apply_compression_fix(
    check_results, current_file, output_file, gp_version, verbose, profile, *, rewritten=False
):
    """Handle compression and row group optimization; returns the list of fixes applied."""
    compression_result = check_results.get("compression", {})
    row_groups_result = check_results.get("row_groups", {})

    needs_compression = compression_result.get("fix_available", False)
    needs_row_groups = row_groups_result.get("fix_available", False)

    if not needs_compression and not needs_row_groups:
        # No compression/row group fixes needed; whatever the earlier steps
        # produced is the answer, so put it at the output path.
        _place_result(current_file, output_file)
        return []

    if verbose:
        progress("\n[4/4] Optimizing compression and row groups...")

    if rewritten:
        _place_result(current_file, output_file)
    else:
        fix_compression(current_file, output_file, verbose, profile, gp_version)

    fixes = []
    if needs_compression:
        fixes.append("Optimized compression (ZSTD)")
    if needs_row_groups:
        fixes.append(f"Optimized row groups ({DEFAULT_ROW_GROUP_ROWS:,} rows/group)")
    return fixes


def _run_fix_chain(
    check_results, parquet_file, output_file, geoparquet_version, scratch, verbose, profile
):
    """The fix steps in order, each reading the last one's result.

    *scratch* is the ``ExitStack`` that owns every intermediate copy.
    """
    directory = None
    if not is_remote_url(output_file):
        directory = os.path.dirname(os.path.realpath(output_file))
    current_file = parquet_file
    fixes_applied = []
    bbox_result = check_results.get("bbox", {})

    # Step 0: Drop a covering the spec does not allow
    current_file, fixes = _apply_cover_fix(
        check_results, current_file, scratch, verbose, profile, directory
    )
    fixes_applied.extend(fixes)

    spatial_result = check_results.get("spatial") or {}
    combined = (
        bbox_result.get("needs_bbox_column", False)
        and not bbox_result.get("needs_bbox_removal", False)
        and spatial_result.get("fix_available", False)
        and _batch_sort_wanted(spatial_result)
    )
    # Compression or row groups need fixing too: the sort writes that layout itself.
    relayout = any(
        (check_results.get(key) or {}).get("fix_available", False)
        for key in ("compression", "row_groups")
    )
    final_version = geoparquet_version if relayout else None
    if combined:
        if verbose:
            progress("\n[1-3/4] Adding bbox covering and applying Hilbert ordering...")
        destination = scratch.enter_context(scratch_file(directory=directory))
        _fix_bbox_and_spatial_ordering(current_file, destination, verbose, profile, final_version)
        current_file = destination
        fixes_applied.append("Added bbox column")
        if not bbox_result.get("has_bbox_metadata", False) or bbox_result.get(
            "needs_bbox_metadata", False
        ):
            fixes_applied.append("Added bbox covering metadata")
        fixes_applied.append("Applied Hilbert spatial ordering")
        rewritten = True
    else:
        # Step 1: Handle bbox column (add or remove)
        current_file, fixes = _apply_bbox_column_fix(
            bbox_result, current_file, scratch, verbose, profile, directory
        )
        fixes_applied.extend(fixes)
        # Adding a bbox moves a 1.0 file to 1.1, so only step 4 can put its version back.
        rewritten = bool(fixes) and geoparquet_version != "1.0"

        # Step 2: Handle bbox metadata
        current_file, fixes = _apply_bbox_metadata_fix(
            bbox_result, current_file, parquet_file, scratch, verbose, profile, directory
        )
        fixes_applied.extend(fixes)

        # Step 3: Apply Hilbert sorting
        current_file, fixes = _apply_spatial_ordering_fix(
            check_results,
            current_file,
            scratch,
            verbose,
            profile,
            directory,
            final_version,
            relayout,
        )
        fixes_applied.extend(fixes)
        rewritten = rewritten or bool(fixes)

    # Step 4: Fix compression + row groups
    fixes = _apply_compression_fix(
        check_results,
        current_file,
        output_file,
        geoparquet_version,
        verbose,
        profile,
        rewritten=rewritten,
    )
    fixes_applied.extend(fixes)

    if verbose:
        progress("\n" + "=" * 60)
        progress("Fix process completed successfully")
        progress("=" * 60)

    return {
        "fixes_applied": fixes_applied,
        "output_file": output_file,
        "success": True,
    }


@uses_aws_profile
def apply_all_fixes(parquet_file, output_file, check_results, verbose=False, profile=None):
    """Orchestrate all fixes based on check results, returning a summary dict."""
    if verbose:
        progress("\n" + "=" * 60)
        progress("Starting fix process...")
        progress("=" * 60)

    # A repair keeps the input's own version (the facade's preserve policy),
    # read off the bbox check, which already detected the file type.
    bbox_result = check_results.get("bbox", {})
    geoparquet_version = resolve_output_geoparquet_version(
        None,
        file_type={
            "file_type": bbox_result.get("file_type"),
            "geo_version": bbox_result.get("version"),
        },
        preserve_input=True,
    )
    if verbose and geoparquet_version:
        debug(f"Preserving GeoParquet version: {geoparquet_version}")

    try:
        with contextlib.ExitStack() as scratch:
            return _run_fix_chain(
                check_results,
                parquet_file,
                output_file,
                geoparquet_version,
                scratch,
                verbose,
                profile,
            )
    except BaseException as e:
        if not isinstance(e, Exception):  # Ctrl-C: cleaned up, then stop as asked
            raise
        raise GeoParquetError(f"Failed to apply fixes: {str(e)}") from e
