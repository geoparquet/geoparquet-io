#!/usr/bin/env python3
"""Add bbox covering metadata to local GeoParquet files."""

import functools
from typing import TYPE_CHECKING

from geoparquet_io.core.arrow_geo_metadata import _detect_bbox_column_from_table
from geoparquet_io.core.bbox_structure import bbox_covering_column_for, check_bbox_structure
from geoparquet_io.core.column_selection import find_column
from geoparquet_io.core.common import get_parquet_metadata
from geoparquet_io.core.exceptions import GeoParquetError
from geoparquet_io.core.file_utils import resolve_file_url
from geoparquet_io.core.geo_metadata import (
    GeoBlockOptions,
    SchemaSource,
    _bbox_claimed_by_another_column,
    _footer_stats,
    arrow_bbox_covering_problem,
    compose_geo_block,
    covering_supported,
    declared_version,
    geo_key_value,
    geometry_stats_of,
    geometry_types_of,
    sanitized_carried_geo,
    with_geo_key,
)
from geoparquet_io.core.geometry_detection import (
    primary_geometry_column,
    require_geometry_column,
    resolve_geometry_column,
)
from geoparquet_io.core.logging_config import debug, success
from geoparquet_io.core.parquet_footer import patch_or_rewrite
from geoparquet_io.core.parquet_writer import resolve_output_geoparquet_version
from geoparquet_io.core.remote import is_remote_url
from geoparquet_io.core.write_funnels import rewrite_footer_kv

if TYPE_CHECKING:
    import pyarrow as pa


def require_geo_metadata_for_cover(geo_meta: object, source: str | None = None) -> dict:
    """Refuse metadata with no usable `geo` object, since a covering alone is not valid GeoParquet.
    `source` names the file in the error; None says "this table".
    """
    if isinstance(geo_meta, dict) and geo_meta:
        return geo_meta

    subject = source if source else "this table"
    target = source if source else "input.parquet"
    raise GeoParquetError(
        f"Cannot add bbox covering metadata: {subject} has no GeoParquet "
        "metadata, so there is nothing to describe the geometry column "
        "(encoding, geometry types) that the 'covering' key attaches to.\n"
        f"Convert it first: gpio convert geoparquet {target} out.parquet"
    )


def _cannot_declare_message(problem: str, source: str | None) -> str:
    """The refusal: declaring the covering is this command's whole job, so it fails loudly."""
    rewrite = (
        f"Rewrite it in the spec's order: gpio add bbox --force {source} out.parquet"
        if source
        else "Rewrite it in the spec's order: gpio.read(...).add_bbox()"
    )
    return f"Cannot add bbox covering metadata: {problem}. {rewrite}"


def add_bbox_metadata_table(
    table: "pa.Table",
    bbox_column: str | None = None,
    geometry_column: str | None = None,
) -> "pa.Table":
    """Add bbox covering metadata to an in-memory Arrow table, refusing what the CLI refuses.
    None for `bbox_column` detects it; GeoParquet 1.0 or a missing column raises ValueError.
    """

    geom_col = resolve_geometry_column(table, geometry_column, where="the table")

    if bbox_column is None:
        # Only the primary has a conventional ``bbox`` fallback; any other
        # column is bounded by nothing but its own declared covering.
        primary = resolve_geometry_column(table, None, where="the table")
        bbox_column = (
            _detect_bbox_column_from_table(table)
            if geom_col == primary
            else bbox_covering_column_for(
                sanitized_carried_geo(table.schema.metadata), str(geom_col)
            )
        )
        if bbox_column is None:
            raise ValueError(
                "No valid bbox column found. Use add_bbox() first, or name an existing "
                "struct column with bbox_column=."
            )

    found = find_column(bbox_column, table.column_names, option_name="bbox_column")
    if found is None:
        raise ValueError(f"Bbox column '{bbox_column}' not found. Use add_bbox() first.")
    bbox_column = found

    problem = arrow_bbox_covering_problem(bbox_column, table.schema.field(bbox_column))
    if problem is not None:
        raise ValueError(_cannot_declare_message(problem, None))

    # Another column's covering bounds that column's geometry, not this one.
    carried = sanitized_carried_geo(table.schema.metadata)
    owner = next(
        (
            name
            for name in carried.get("columns", {})
            if name != geom_col and bbox_covering_column_for(carried, name) == bbox_column
        ),
        None,
    )
    if owner is not None:
        raise ValueError(
            f"Cannot add bbox covering metadata: '{bbox_column}' is the covering of "
            f"'{owner}', so its values bound that column's geometry, not '{geom_col}'. "
            f"Compute '{geom_col}''s own bbox column first."
        )

    schema_metadata = dict(table.schema.metadata) if table.schema.metadata else {}

    # This block is re-serialized onto the returned table, so malformed parts must be dropped first.
    geo_meta: object = sanitized_carried_geo(schema_metadata)

    # A table with no usable `geo` block has nothing describing the geometry column.
    geo_meta = require_geo_metadata_for_cover(geo_meta)

    # 'covering' needs GeoParquet 1.1, and this path exists only to write that key, so a 1.0
    # table gets an error rather than a table without the metadata it asked for.
    table_version = declared_version(geo_meta)
    if not covering_supported(table_version):
        raise ValueError(
            f"Cannot add bbox covering metadata: this table declares GeoParquet "
            f"{table_version}, and the 'covering' key requires GeoParquet 1.1 or later. "
            f"Write the table at 1.1 first (e.g. write(..., geoparquet_version='1.1'))."
        )

    geo_meta = compose_geo_block(
        SchemaSource(table.schema, with_geo_key(None, geo_meta)),
        GeoBlockOptions(geometry_column=str(geom_col), covering=bbox_column),
    )

    # Metadata-only change, not a cast
    return table.replace_schema_metadata(with_geo_key(schema_metadata, geo_meta))


def _validate_requested_bbox_column(
    parquet_file: str, bbox_column: str, schema, geo_meta: object
) -> None:
    """Gate an explicit ``--bbox-name``, which vouches for the column's values but not its shape.
    Refuses a missing column, a struct the spec forbids, and another geometry's covering.
    """
    found = find_column(bbox_column, schema.names, option_name="bbox_column")
    if found is None:
        raise GeoParquetError(
            f"Bbox column '{bbox_column}' not found in {parquet_file}.\n"
            f"Add one: gpio add bbox --bbox-name {bbox_column} {parquet_file}"
        )
    bbox_column = found

    problem = arrow_bbox_covering_problem(bbox_column, schema.field(bbox_column))
    if problem is not None:
        raise GeoParquetError(_cannot_declare_message(problem, parquet_file))

    if _bbox_claimed_by_another_column(geo_meta, bbox_column):
        raise GeoParquetError(
            f"Cannot add bbox covering metadata: another geometry column's 'covering' "
            f"already declares '{bbox_column}', so those values bound that column's "
            f"geometry, not the primary's.\n"
            f"Compute the primary's own bbox column instead: gpio add bbox {parquet_file}"
        )


def add_bbox_metadata(
    parquet_file: str,
    verbose: bool = False,
    *,
    output_file: str | None = None,
    bbox_column: str | None = None,
) -> None:
    """Declare a bbox covering in a local file's footer, copying the data pages verbatim.
    In place unless `output_file` is set; an unreadable footer falls back to a full rewrite.
    """
    output_file = output_file or parquet_file
    # Reject remote URLs - the rewrite below needs a local filesystem
    for path in {parquet_file, output_file}:
        if is_remote_url(path):
            raise GeoParquetError(
                f"Remote URLs are not supported for in-place metadata modification: {path}\n"
                "Use a local --fix-output path; download the input locally, modify it, then upload."
            )

    # Pass the RAW path throughout: the metadata helpers each escape their own argument.
    resolve_file_url(parquet_file, verbose)

    # The schema is read before the detection gates below, because an explicit
    # ``bbox_column`` is checked against it instead of against detection.
    metadata, schema = get_parquet_metadata(parquet_file)
    # The file is rewritten from this block, so malformed parts must be dropped first.
    geo_meta = sanitized_carried_geo(metadata, source=parquet_file)

    # Check current bbox structure
    bbox_info = check_bbox_structure(parquet_file, verbose)
    declared_column = bbox_info["bbox_column_name"] if bbox_info["has_bbox_metadata"] else None
    target_column = bbox_column or bbox_info["bbox_column_name"]

    # An existing covering settles it only when it already names the requested column.
    if declared_column is not None and declared_column == target_column:
        success(f"Bbox covering metadata already exists for column '{declared_column}'")
        return

    if bbox_column is not None:
        _validate_requested_bbox_column(parquet_file, bbox_column, schema, geo_meta)
    else:
        # Fail rather than exit 0: there is no covering to write without a bbox column.
        if not bbox_info["has_bbox_column"]:
            raise GeoParquetError(
                "No valid bbox column found in the file. Please add a bbox column first.\n"
                f"Add one: gpio add bbox {parquet_file}\n"
                "Or declare an existing struct column deliberately: "
                f"gpio add bbox-metadata --bbox-name <column> {parquet_file}"
            )

        if bbox_info.get("covering_problem"):
            raise GeoParquetError(
                _cannot_declare_message(bbox_info["covering_problem"], parquet_file)
            )

    geo_meta = require_geo_metadata_for_cover(geo_meta, parquet_file)

    # 'covering' needs GeoParquet 1.1. Write paths omit it as a side effect, but this command
    # exists only to write that key, so a 1.0 file gets an error rather than a silent no-op.
    file_version = declared_version(geo_meta)
    if not covering_supported(file_version):
        raise GeoParquetError(
            f"Cannot add bbox covering metadata: this file declares GeoParquet "
            f"{file_version}, and the 'covering' key requires GeoParquet 1.1 or later.\n"
            f"Convert the file first: gpio convert geoparquet {parquet_file} out.parquet "
            f"--geoparquet-version 1.1"
        )

    # Find primary geometry column
    primary_col = require_geometry_column(
        primary_geometry_column(parquet_file, verbose=verbose), parquet_file
    )

    measured = _footer_stats(parquet_file, primary_col, target_column, need_bbox=True)
    if measured is None:
        measured = geometry_stats_of(parquet_file, primary_col, verbose=verbose)
        geometry_types = measured.geometry_types
    else:
        geometry_types = geometry_types_of(parquet_file, primary_col, verbose=verbose)

    # The composer creates a missing or non-object ``columns`` entry and runs every covering gate.
    geo_meta = compose_geo_block(
        SchemaSource(schema, with_geo_key(None, geo_meta)),
        GeoBlockOptions(
            geometry_column=primary_col,
            stats={
                primary_col: {
                    "bbox": measured.bbox,
                    "geometry_types": geometry_types,
                }
            },
            covering=target_column,
            version=resolve_output_geoparquet_version(
                None, original_metadata=metadata, preserve_input=True
            ),
            verbose=verbose,
        ),
    )

    if verbose:
        debug("\nUpdated geo metadata:")
        debug(geo_key_value(geo_meta))

    # Patching the footer keeps the compression level, encodings, bloom filters, page index and
    # row groups. An unreadable footer falls back to a rewrite; a concurrent change never does.
    patch_or_rewrite(
        parquet_file,
        {"geo": geo_key_value(geo_meta)},
        output_file=output_file,
        rewrite=functools.partial(rewrite_footer_kv, verbose=verbose),
        verbose=verbose,
    )

    success(f"Added bbox covering metadata for column '{target_column}'")
