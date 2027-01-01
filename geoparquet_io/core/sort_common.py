"""Shared dispatch, staging and writing for all four sorts."""

from contextlib import ExitStack, contextmanager, nullcontext

import duckdb

from geoparquet_io.core.add.bbox import prepare_streaming_bbox
from geoparquet_io.core.bbox_structure import get_bbox_advice
from geoparquet_io.core.common import get_parquet_metadata
from geoparquet_io.core.duckdb_metadata import resolve_rewrite_url
from geoparquet_io.core.duckdb_utils import (
    describe_query,
    file_relation,
    get_duckdb_connection,
    reraise_interrupt,
    uses_aws_profile,
)
from geoparquet_io.core.exceptions import RemoteAccessError
from geoparquet_io.core.file_utils import (
    atomic_write,
    handle_output_overwrite,
    is_partition_path,
    unlink_released_file,
)
from geoparquet_io.core.geo_metadata import sanitized_carried_geo
from geoparquet_io.core.geometry_detection import (
    primary_geometry_column,
    resolve_geometry_column,
)
from geoparquet_io.core.logging_config import debug, info, success, warn
from geoparquet_io.core.parquet_writer import resolve_output_geoparquet_version
from geoparquet_io.core.partition.reader import (
    build_read_parquet_expr,
    raise_for_schema_mismatch,
    require_single_file,
)
from geoparquet_io.core.remote import (
    get_remote_error_hint,
    is_remote_url,
    needs_httpfs,
    show_remote_read_message,
    validate_profile_for_urls,
)
from geoparquet_io.core.stream_io import open_input, write_output
from geoparquet_io.core.streaming import is_stdin, should_stream_output
from geoparquet_io.core.write_funnels import read_stdin_to_temp_file


@uses_aws_profile
def advised_output_version(
    input_parquet: str,
    geoparquet_version: str | None,
    verbose: bool,
    profile: str | None = None,
) -> str | None:
    """The GeoParquet version this run will actually write, or None if unknowable.

    On None callers must stay silent: a failed read is no evidence of the default version.
    """
    if geoparquet_version:
        return geoparquet_version
    if is_stdin(input_parquet):
        return None

    try:
        metadata, _ = get_parquet_metadata(input_parquet, verbose)
    except Exception as e:  # noqa: BLE001 - any read failure means "stay quiet"
        reraise_interrupt(e)
        debug(f"Could not read {input_parquet} to resolve output version: {e}")
        return None
    return resolve_output_geoparquet_version(
        None,
        input_file=input_parquet,
        original_metadata=metadata,
        verbose=verbose,
    )


@contextmanager
def _file_source(input_path, verbose, allow_schema_diff, *, advise):
    if allow_schema_diff is None and advise:
        advice = get_bbox_advice(input_path, "bounds_calculation", verbose)
        if advice["needs_warning"]:
            warn(f"\nWarning: {advice['message']}")
            for suggestion in advice["suggestions"]:
                info(f"Tip: {suggestion}")
    show_remote_read_message(input_path, verbose)
    url = resolve_rewrite_url(input_path, verbose)
    source = (
        file_relation(url)
        if allow_schema_diff is None
        else build_read_parquet_expr(
            input_path, allow_schema_diff=allow_schema_diff, verbose=verbose
        )
    )
    metadata, _ = get_parquet_metadata(input_path, verbose)
    con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(input_path))
    try:
        yield source, metadata, con, input_path
    finally:
        con.close()


@uses_aws_profile
def run_sort(
    input_path,
    output_path,
    *,
    command,
    label,
    effective_version,
    build_query,
    geometry_column,
    add_bbox_flag,
    verbose,
    write,
    overwrite,
    build_key=None,
    prepare_input=None,
    allow_schema_diff=None,
    success_message=None,
    report=True,
    bbox_column_name="bbox",
):
    """Validate before dispatch, then build and write one ordering query.

    ``build_query`` returns ``(query, reordered)``. ``allow_schema_diff=None`` requires one file.
    """
    if effective_version == "1.1":
        warn(
            f"{label.split()[0]} sorting to GeoParquet v1.1 provides no spatial filter pushdown benefit. "
            "Consider using --geoparquet-version 2.0 to enable native geo_bbox row group statistics."
        )
    stream_output = should_stream_output(output_path)
    streaming = is_stdin(input_path) or stream_output
    if not stream_output:
        handle_output_overwrite(output_path, overwrite, input_path)
    validate_profile_for_urls(write.remote_access().profile, input_path, output_path)
    if not stream_output and not is_stdin(input_path) and allow_schema_diff is None:
        require_single_file(input_path, command)
    if stream_output:
        verbose = False
    try:
        publication = nullcontext(output_path) if stream_output else atomic_write(output_path)
        with publication as staged:
            with ExitStack() as stack:
                working_input = input_path
                if prepare_input is not None:
                    if is_stdin(working_input):
                        working_input = read_stdin_to_temp_file(verbose)
                        stack.callback(unlink_released_file, working_input)
                    working_input, temp_file = prepare_input(working_input, verbose)
                    stack.callback(unlink_released_file, temp_file)
                file_source = not streaming
                context = (
                    open_input(
                        working_input,
                        verbose=verbose,
                        stream_output=stream_output,
                        preserve_wkb=True,
                        allow_schema_diff=bool(allow_schema_diff),
                    )
                    if not file_source
                    else _file_source(
                        working_input,
                        verbose,
                        allow_schema_diff,
                        advise=not add_bbox_flag and command != "sort hilbert",
                    )
                )
                opened = stack.enter_context(context)
                if not file_source:
                    source, metadata, _, con = opened
                    working = None
                else:
                    source, metadata, con, working = opened
                described = describe_query(con, f"SELECT * FROM {source}")
                primary = (
                    primary_geometry_column(described, geo=sanitized_carried_geo(metadata))
                    or geometry_column
                )
                custom_metadata = None
                if add_bbox_flag:
                    bbox_query, _, _, custom_metadata = prepare_streaming_bbox(
                        source,
                        con,
                        bbox_column_name,
                        force=False,
                        reuse_existing=True,
                        geoparquet_version=write.geoparquet_version,
                        metadata=metadata,
                        # Added bbox follows the primary, independently of the sort key.
                        geometry_column=primary,
                    )
                    source = f"({bbox_query})"
                key = (
                    build_key(con, source, metadata, working)
                    if build_key is not None
                    else resolve_geometry_column(
                        working or described,
                        geometry_column,
                        geo=sanitized_carried_geo(metadata),
                        where=input_path,
                        verbose=verbose,
                    )
                )
                query, reordered = build_query(con, source, key, verbose, working)
                write_output(
                    con,
                    query,
                    staged,
                    original_metadata=metadata,
                    geometry_column=primary,
                    preserve_wkb=True,
                    verbose=verbose,
                    custom_metadata=custom_metadata,
                    input_file=working_input if not is_stdin(working_input) else None,
                    invalidate_derived_stats=is_partition_path(input_path),
                    **write.funnel_kwargs(),
                )
        if not stream_output and report:
            if success_message is not None:
                success(f"{success_message} to: {output_path}")
            elif reordered:
                success(f"Successfully reordered data using {label} to: {output_path}")
            else:
                success(f"Wrote data without {label} ordering to: {output_path}")
    except duckdb.IOException as exc:
        if is_remote_url(input_path):
            hints = get_remote_error_hint(exc, input_path)
            raise RemoteAccessError(input_path, f"{hints}\n\nOriginal error: {exc}") from exc
        raise
    except Exception as exc:
        raise_for_schema_mismatch(exc, input_path)
        raise
