#!/usr/bin/env python3

from __future__ import annotations

import pyarrow as pa

from geoparquet_io.core.bbox_structure import (
    bbox_shaped_struct_columns,
    check_bbox_structure,
    resolve_bbox_name,
)
from geoparquet_io.core.column_selection import find_column
from geoparquet_io.core.common import add_computed_column
from geoparquet_io.core.duckdb_metadata import get_schema_info, get_usable_column_names
from geoparquet_io.core.duckdb_utils import (
    describe_query,
    get_duckdb_connection,
    query_schema,
    quote_identifier,
)
from geoparquet_io.core.file_type import detect_geoparquet_file_type
from geoparquet_io.core.file_utils import copy_file, handle_output_overwrite
from geoparquet_io.core.geo_metadata import (
    GEOPARQUET_VERSIONS,
    ArrowTableSource,
    GeoBlockOptions,
    _bbox_claimed_by_another_column,
    _with_rebuilt_bbox_covering,
    bbox_column_to_declare,
    bbox_struct_array,
    bbox_struct_sql,
    bbox_struct_type,
    build_bbox_covering,
    compose_geo_block,
    covering_supported,
    declared_version,
    is_bbox_struct_field,
    sanitized_carried_geo,
    sanitized_carried_geo_of_file,
    with_geo_block,
)
from geoparquet_io.core.geometry_detection import (
    primary_geometry_column,
    require_geometry_column,
    resolve_geometry_column,
    resolve_geometry_read,
)
from geoparquet_io.core.geometry_repair import warn_planar_math, warn_planar_math_for_file
from geoparquet_io.core.logging_config import debug, progress, success, warn
from geoparquet_io.core.parquet_writer import (
    WriteOptions,
    resolve_output_geoparquet_version,
    version_to_describe,
)
from geoparquet_io.core.partition.reader import require_single_file
from geoparquet_io.core.remote import needs_httpfs
from geoparquet_io.core.stream_io import open_input, write_output
from geoparquet_io.core.streaming import (
    is_stdin,
    should_stream_output,
)


def _bbox_metadata_advice(parquet_file: str, declare_by_name: str | None = None) -> str:
    """Advice for a file that has a bbox column but no covering metadata.

    ``declare_by_name`` is a column ``add bbox-metadata`` finds only when given ``--bbox-name``.
    """

    version = declared_version(sanitized_carried_geo_of_file(parquet_file))
    if covering_supported(version):
        if check_bbox_structure(parquet_file).get("covering_problem"):
            return "The existing column cannot carry a 'covering'; use --force to rewrite it."
        flag = f" --bbox-name {declare_by_name}" if declare_by_name else ""
        return f"Run 'gpio add bbox-metadata{flag}' to add metadata, or use --force to replace."
    return (
        f"'covering' requires GeoParquet 1.1+ (this file is {version}). Use --force to "
        "rewrite the bbox column at 1.1 with covering, or convert first: "
        "gpio convert geoparquet IN.parquet OUT.parquet --geoparquet-version 1.1"
    )


def _explicitly_named_bbox_struct(input_parquet: str, bbox_column_name: str) -> bool:
    """Whether ``--bbox-name`` names an existing bbox struct this run may reuse.

    False for a struct that a non-primary geometry column declares as its own covering.
    """
    if bbox_column_name not in bbox_shaped_struct_columns(get_schema_info(input_parquet)):
        return False
    return not _bbox_claimed_by_another_column(
        sanitized_carried_geo_of_file(input_parquet), bbox_column_name
    )


def _note_bbox_structs_computed_beside(
    input_parquet: str, bbox_column_name: str, verbose: bool
) -> None:
    """Name the bbox-shaped structs this run is about to compute a column next to.

    Informational only: a name alone does not prove which geometry a column bounds.
    """
    for name in bbox_shaped_struct_columns(get_schema_info(input_parquet)):
        if name == bbox_column_name:
            continue
        warn(
            f"Note: '{name}' looks like a bbox struct but nothing declares it as this "
            f"file's covering; computing '{bbox_column_name}' beside it."
        )
        if verbose:
            debug(f"'{name}' is carried through as ordinary data, undeclared")


def _has_bbox_struct_column(con, source: str, bbox_column_name: str) -> bool:
    """Whether ``source`` already has a usable bbox struct under ``bbox_column_name``.

    Reads the Arrow schema, not DuckDB's type string: child names are matched case-sensitively.
    """
    schema = query_schema(con, f"SELECT * FROM {source}")
    found = find_column(bbox_column_name, schema.names, option_name="bbox_column_name")
    return found is not None and is_bbox_struct_field(schema.field(found))


def add_bbox_table(
    table: pa.Table,
    bbox_column_name: str = "bbox",
    geometry_column: str | None = None,
) -> pa.Table:
    """Add a bbox struct column to an Arrow Table; the geometry column is detected if None."""
    # Find geometry column
    geom_col = resolve_geometry_column(table, geometry_column, where="the table")

    table, bbox_column_name = _prepare_table_bbox_column(table, bbox_column_name)

    # Computed from the geometry column alone, so every other column keeps its
    # exact bytes, Arrow type and position.
    warn_planar_math("add_bbox", table, geom_col)
    bbox_column = bbox_struct_array(table, geom_col, bbox_struct_type())
    result = table.append_column(bbox_column_name, bbox_column)
    # Another geometry may have declared the column this one replaced.
    metadata = _with_rebuilt_bbox_covering(result.schema.metadata, geom_col, bbox_column_name)
    result = result.replace_schema_metadata(metadata)
    return _declare_computed_bbox(result, geom_col, bbox_column_name)


def _prepare_table_bbox_column(table: pa.Table, bbox_column_name: str) -> tuple[pa.Table, str]:
    """``(table, name)``: drop the bbox struct being replaced, or pick a free name.

    A same-named column that is not a bbox struct is user data and stays. Names match in any case.
    """
    found = find_column(bbox_column_name, table.column_names, option_name="bbox_column_name")
    if found is not None and is_bbox_struct_field(table.schema.field(found)):
        return table.remove_column(table.column_names.index(found)), bbox_column_name
    return table, resolve_bbox_name(table.column_names, None, requested=bbox_column_name)


def _declare_computed_bbox(table: pa.Table, geometry_column: str, bbox_column_name: str):
    """``table`` whose geo block declares ``bbox_column_name`` as ``geometry_column``'s bbox.

    Unchanged when there is no geo block or no entry for the column. A 1.0 block becomes 1.1.
    """
    geo = sanitized_carried_geo(table.schema.metadata)
    if not isinstance((geo.get("columns") or {}).get(geometry_column), dict):
        return table
    block = compose_geo_block(
        ArrowTableSource(table),
        GeoBlockOptions(
            geometry_column=geometry_column,
            version=version_to_describe(table.schema),
            covering=bbox_column_name,
        ),
    )
    return with_geo_block(table, block)


def _version_a_copy_would_miss(input_parquet: str) -> str | None:
    """The facade's version for this input, when a verbatim copy would declare another.

    None when a copy already matches. A 1.0 input writes 1.1; a native-geo-only one writes 2.0.
    """
    target = resolve_output_geoparquet_version(None, input_file=input_parquet)
    declared = declared_version(sanitized_carried_geo_of_file(input_parquet), default=None)
    if GEOPARQUET_VERSIONS[target]["metadata_version"] == declared:
        return None
    return target


def add_bbox_column(
    input_parquet: str,
    output_parquet: str | None = None,
    bbox_column_name: str = "bbox",
    dry_run: bool = False,
    verbose: bool = False,
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_size_mb: float | None = None,
    row_group_rows: int | None = None,
    profile: str | None = None,
    force: bool = False,
    geoparquet_version: str | None = None,
    overwrite: bool = False,
    memory_limit: str | None = None,
    *,
    report: bool = True,
) -> None:
    """Add a bbox struct column to a GeoParquet file or Arrow IPC stream (``"-"``).

    An existing bbox is copied through unless ``force`` or a write option asks for a rewrite.
    """
    # Built before anything is defaulted: None means "the caller did not ask",
    # which is what decides whether a copy of the input could satisfy the call.
    write = WriteOptions.pick(locals())
    write_options_requested = write.sets_output_layout()

    warn_planar_math_for_file("add_bbox", input_parquet)

    # Check for streaming mode (stdin input or stdout output)
    is_streaming = is_stdin(input_parquet) or should_stream_output(output_parquet)

    if is_streaming and not dry_run:
        _add_bbox_streaming(
            input_parquet,
            output_parquet,
            bbox_column_name,
            verbose,
            write,
            force,
        )
        return

    # File-based mode
    _add_bbox_file_based(
        input_parquet,
        output_parquet,
        bbox_column_name,
        dry_run,
        verbose,
        write,
        force,
        overwrite,
        write_options_requested=write_options_requested,
        report=report,
    )


def _add_bbox_streaming(
    input_path: str,
    output_path: str | None,
    bbox_column_name: str,
    verbose: bool,
    write: WriteOptions,
    force: bool,
) -> None:
    """Handle streaming input/output for add_bbox."""
    # Suppress verbose when streaming to stdout
    if should_stream_output(output_path):
        verbose = False

    # Drive open_input/write_output directly: the pass-through decision needs the source
    # open and also decides the metadata, which execute_transform fixes too early.
    stream_output = should_stream_output(output_path)
    with open_input(input_path, verbose=verbose, stream_output=stream_output) as opened:
        source, metadata, _is_stream, con = opened
        query, passed_through, bbox_column_name, custom_metadata = prepare_streaming_bbox(
            source,
            con,
            bbox_column_name,
            force=force,
            geoparquet_version=write.geoparquet_version,
            metadata=metadata,
        )

        if passed_through:
            progress(
                f"Input already has bbox column '{bbox_column_name}'; "
                "passed it through unchanged - the existing bbox column was not recomputed."
            )
            progress("Use --force to recompute and replace the existing bbox column.")
        else:
            # As in add_bbox_table: only the primary may declare the column computed here.
            primary = primary_geometry_column(
                describe_query(con, f"SELECT * FROM {source}"), geo=sanitized_carried_geo(metadata)
            )
            metadata = _with_rebuilt_bbox_covering(metadata, primary, bbox_column_name)

        write_output(
            con,
            query,
            output_path,
            original_metadata=metadata,
            verbose=verbose,
            custom_metadata=custom_metadata,
            **write.funnel_kwargs(),
        )

    if should_stream_output(output_path):
        return

    if passed_through:
        success(
            f"Wrote: {output_path} - the existing bbox column "
            f"'{bbox_column_name}' was carried over unchanged."
        )
    else:
        success(f"Successfully added bbox column '{bbox_column_name}' to: {output_path}")


def prepare_streaming_bbox(
    source: str,
    con,
    bbox_column_name: str,
    force: bool,
    geoparquet_version: str | None = None,
    metadata: dict | None = None,
    geometry_column: str | None = None,
    *,
    reuse_existing: bool = False,
) -> tuple[str, bool, str, dict | None]:
    """Build ``(query, passed_through, bbox_column_name, custom_metadata)`` for a stream.

    When ``passed_through``, gpio did not compute the column, so the caller must not declare it.
    """
    if reuse_existing and not force:
        declared = bbox_column_to_declare(
            query_schema(con, f"SELECT * FROM {source}"), sanitized_carried_geo(metadata)
        )
        if declared:
            bbox_column_name = declared

    # As on the file path, a source that already has a bbox struct passes through untouched
    # rather than gaining a second column named 'bbox_1'.
    has_bbox_struct = _has_bbox_struct_column(con, source, bbox_column_name)
    if not force and has_bbox_struct:
        return f"SELECT * FROM {source}", True, bbox_column_name, None

    # Get column names from query result (works with both table names and read_parquet)
    described = describe_query(con, f"SELECT * FROM {source}")
    col_names = [name for name, _ in described]
    # Resolved over the typed columns and the stream's carried geo block.
    geom_col = require_geometry_column(
        geometry_column or primary_geometry_column(described, geo=sanitized_carried_geo(metadata)),
        "the input stream",
    )

    # --force over a real bbox struct replaces it in place; anything else of that
    # name is the user's own column and the computed one moves aside instead.
    if not has_bbox_struct:
        bbox_column_name = resolve_bbox_name(
            col_names, geoparquet_version, requested=bbox_column_name
        )
    read = resolve_geometry_read(con, source, geom_col, relation=True)
    bbox_expr = bbox_struct_sql(read.shape_expr, geom_col, read)
    quoted_bbox = quote_identifier(bbox_column_name)
    select = f"* EXCLUDE ({quoted_bbox})" if has_bbox_struct else "*"
    query = f"SELECT {select}, {bbox_expr} AS {quoted_bbox} FROM {source}"
    return (
        query,
        False,
        bbox_column_name,
        {"covering": {"bbox": build_bbox_covering(bbox_column_name)}},
    )


def _add_bbox_file_based(
    input_parquet: str,
    output_parquet: str | None,
    bbox_column_name: str,
    dry_run: bool,
    verbose: bool,
    write: WriteOptions,
    force: bool,
    overwrite: bool,
    write_options_requested: bool = False,
    report: bool = True,
) -> None:
    """Handle file-based add_bbox operation."""
    handle_output_overwrite(output_parquet, overwrite, input_parquet)

    # Check for partition input (not supported)
    require_single_file(input_parquet, "add bbox")

    # Check for parquet-geo-only input and warn user (skip in dry-run mode)
    if not dry_run:
        file_type_info = detect_geoparquet_file_type(input_parquet, verbose)
        if file_type_info["file_type"] == "parquet_geo_only":
            warn(
                "Note: Input file uses native Parquet geometry types without GeoParquet metadata. "
                "Bbox column is not required for spatial statistics as native geo types provide "
                "row group statistics. Proceeding with bbox addition anyway."
            )

    # Dry-run takes the same decision, so the preview describes what the real run would do.
    done, replace_column = _handle_existing_bbox(
        check_bbox_structure(input_parquet, verbose),
        bbox_column_name,
        input_parquet,
        output_parquet,
        force,
        verbose,
        # A copy cannot carry a write setting the input does not already have,
        # and with no OUTPUT_FILE there is nothing to write it to either.
        write_options_requested=write_options_requested and output_parquet is not None,
        # A copy cannot change the declared version, and a 1.0 input writes 1.1.
        version_upgrade=(
            _version_a_copy_would_miss(input_parquet)
            if output_parquet is not None and not write_options_requested
            else None
        ),
        dry_run=dry_run,
    )
    if done:
        return

    # A same-named column that `check_bbox_structure` rejected is user data, so the
    # computed column takes a free name.
    if replace_column is None:
        bbox_column_name = resolve_bbox_name(
            get_usable_column_names(input_parquet),
            write.geoparquet_version,
            requested=bbox_column_name,
        )

    # A column is being computed. Say which bbox-shaped structs it will sit
    # beside, undeclared, so the duplication is visible rather than silent.
    _note_bbox_structs_computed_beside(input_parquet, bbox_column_name, verbose)

    # Get geometry column for the SQL expression
    geom_col = require_geometry_column(
        primary_geometry_column(input_parquet, verbose=verbose), input_parquet
    )

    # Define the SQL expression (the only unique part)
    con = get_duckdb_connection(load_httpfs=needs_httpfs(input_parquet))
    try:
        read = resolve_geometry_read(con, input_parquet, geom_col)
    finally:
        con.close()
    sql_expression = bbox_struct_sql(read.shape_expr, geom_col, read)

    # Build covering metadata for the bbox column (GeoParquet 1.1+ spec)
    covering_metadata = {"covering": {"bbox": build_bbox_covering(bbox_column_name)}}

    # Use the generic helper for all boilerplate
    add_computed_column(
        input_parquet=input_parquet,
        output_parquet=output_parquet,
        column_name=bbox_column_name,
        sql_expression=sql_expression,
        extensions=None,
        dry_run=dry_run,
        verbose=verbose,
        dry_run_description="Bounding box struct (xmin, ymin, xmax, ymax)",
        replace_column=replace_column,
        custom_metadata=covering_metadata,
        **write.funnel_kwargs(),
    )

    if report and not dry_run:
        success(f"Successfully added bbox column '{bbox_column_name}' to: {output_parquet}")


def _handle_existing_bbox(
    bbox_info: dict,
    bbox_column_name: str,
    input_parquet: str,
    output_parquet: str | None,
    force: bool,
    verbose: bool,
    write_options_requested: bool = False,
    dry_run: bool = False,
    version_upgrade: str | None = None,
) -> tuple[bool, str | None]:
    """Return ``(done, replace_column)`` for a bbox column the input already has.

    ``done`` means the output is written; else compute the column, excluding ``replace_column``.
    """
    # An explicit --bbox-name over an unclaimed bbox struct counts as an existing bbox
    # column. `declare_by_name` makes the advice name the flag that can declare it.
    declare_by_name = None
    if bbox_info["status"] not in ("optimal", "suboptimal"):
        if not _explicitly_named_bbox_struct(input_parquet, bbox_column_name):
            return False, None
        declare_by_name = bbox_column_name
        bbox_info = {"status": "suboptimal", "bbox_column_name": bbox_column_name}

    existing_bbox_col = bbox_info.get("bbox_column_name")

    if bbox_column_name != existing_bbox_col:
        # The requested column does not exist yet: compute it and leave the existing one.
        # A copy of the input would not carry the requested column.
        warn(
            f"Warning: Adding '{bbox_column_name}' alongside existing "
            f"'{existing_bbox_col}'. File will have 2 bbox columns."
        )
        return False, None

    if force:
        progress(f"Replacing existing bbox column '{existing_bbox_col}'...")
        return False, existing_bbox_col

    if write_options_requested:
        # A verbatim copy keeps the input's compression, row groups and version, so it
        # cannot answer a request for different ones. Rewrite and replace the column.
        progress(
            f"File already has bbox column '{existing_bbox_col}', but the requested "
            "output settings need a rewrite, so it is recomputed rather than copied."
        )
        return False, existing_bbox_col

    if version_upgrade:
        # A verbatim copy keeps the version the input declares, and auto mode
        # writes a different one (1.0 -> 1.1), so the copy cannot answer either.
        progress(
            f"File already has bbox column '{existing_bbox_col}', but the output is "
            f"written at GeoParquet {version_upgrade}, a version the input does not "
            "declare, so it is recomputed rather than copied."
        )
        return False, existing_bbox_col

    _report_bbox_copy(
        bbox_info,
        existing_bbox_col,
        input_parquet,
        output_parquet,
        verbose,
        dry_run,
        declare_by_name,
    )
    return True, None


def _report_bbox_copy(
    bbox_info: dict,
    existing_bbox_col: str,
    input_parquet: str,
    output_parquet: str | None,
    verbose: bool,
    dry_run: bool,
    declare_by_name: str | None = None,
) -> None:
    """Announce -- and, outside dry-run, perform -- the copy that answers this run."""
    if bbox_info["status"] == "optimal":
        headline = f"File already has bbox column '{existing_bbox_col}' with covering metadata."
        advice = "Use --force to recompute and replace the existing bbox column."
    else:
        headline = f"File has bbox column '{existing_bbox_col}' but lacks covering metadata."
        advice = _bbox_metadata_advice(input_parquet, declare_by_name)

    progress(headline)
    if dry_run:
        _preview_copy_instead_of_recomputing(input_parquet, output_parquet, existing_bbox_col)
    else:
        _copy_instead_of_recomputing(input_parquet, output_parquet, verbose)
    progress(advice)


def _preview_copy_instead_of_recomputing(
    input_parquet: str, output_parquet: str | None, existing_bbox_col: str
) -> None:
    """Describe the copy a real run would make, instead of SQL it would not run."""
    if not output_parquet:
        return

    warn("\n=== DRY RUN MODE - no SQL would be executed ===\n")
    progress(
        f'Would copy "{input_parquet}" to "{output_parquet}" unchanged '
        f"(existing bbox column '{existing_bbox_col}')."
    )


def _copy_instead_of_recomputing(
    input_parquet: str, output_parquet: str | None, verbose: bool
) -> None:
    """Write OUTPUT_FILE as a verbatim copy of an input that already has a bbox.

    With no OUTPUT_FILE (the report-only form) there is nothing to write.
    """
    if not output_parquet:
        return

    copy_file(input_parquet, output_parquet, verbose)
    progress(
        f'Copied "{input_parquet}" to "{output_parquet}" unchanged - '
        "the existing bbox column was not recomputed."
    )


if __name__ == "__main__":
    add_bbox_column()
