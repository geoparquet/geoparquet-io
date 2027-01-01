"""Preview which row groups a bbox-filtered read would touch, before reading.

This module must import without pulling in duckdb: keep such imports inside functions.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

from geoparquet_io.core.bbox_parse import BBox, parse_bbox

#: The one reason a preview carries no estimate.
NO_STATS_REASON = (
    "no usable per-row-group spatial statistics: the file has neither native "
    "Parquet geo statistics nor a bbox covering column with statistics"
)


@dataclass(frozen=True)
class RowGroupEstimate:
    """One row group a bbox-filtered read would touch, and what touching it costs."""

    row_group_id: int
    num_rows: int
    #: Compressed bytes of every column chunk in the group: what a full-width
    #: read of the group downloads.
    compressed_bytes: int


@dataclass(frozen=True)
class BboxFilterPreview:
    """What a bbox-filtered read of one file would touch, estimated from its footer.

    Check ``has_estimate`` first: when False, the estimates are empty/None and ``reason`` says why.
    """

    has_estimate: bool
    #: Why there is no estimate; None when there is one.
    reason: str | None
    #: Which statistics backed the estimate; None when there is no estimate.
    stats_source: Literal["native", "bbox_struct"] | None
    #: The row groups the read would touch, ordered by row_group_id.
    row_groups: tuple[RowGroupEstimate, ...]
    #: Upper-bound row count of the touched groups; 0 is a real "nothing matches".
    est_rows: int | None
    #: Compressed bytes of the touched groups.
    est_bytes: int | None
    total_row_groups: int
    total_rows: int
    total_bytes: int


def preview_bbox_filter(
    parquet_file: str,
    bbox: Sequence[float],
    geometry_column: str | None = None,
) -> BboxFilterPreview:
    """Preview the row groups a read of ONE file (a glob's first) would touch for ``bbox``.

    ``bbox`` is in the file's CRS; InvalidParameterError if it or ``geometry_column`` is bad.
    """
    query_bbox = parse_bbox(bbox)

    from geoparquet_io.core.duckdb_metadata import (
        _get_connection_for_file,
        _materialize_row_group_metadata,
        get_row_group_sizes,
    )

    con, _ = _get_connection_for_file(parquet_file)
    try:
        # A cursor owns its TEMP tables. Materialize this footer only for this
        # preview, so repeated statistics queries cannot fetch it again.
        _materialize_row_group_metadata(parquet_file, con, "_gpio_preview_metadata")
        sizes = get_row_group_sizes(parquet_file, con=con, metadata_table="_gpio_preview_metadata")
        totals = {
            "total_row_groups": len(sizes),
            "total_rows": sum(size["num_rows"] for size in sizes),
            "total_bytes": sum(size["compressed_bytes"] for size in sizes),
        }

        stats, source = _row_group_spatial_stats(
            parquet_file, geometry_column, con=con, metadata_table="_gpio_preview_metadata"
        )
        if not stats:
            return BboxFilterPreview(
                has_estimate=False,
                reason=NO_STATS_REASON,
                stats_source=None,
                row_groups=(),
                est_rows=None,
                est_bytes=None,
                **totals,
            )

        matched = _matching_row_groups(stats, sizes, query_bbox)
        return BboxFilterPreview(
            has_estimate=True,
            reason=None,
            stats_source=source,
            row_groups=matched,
            est_rows=sum(group.num_rows for group in matched),
            est_bytes=sum(group.compressed_bytes for group in matched),
            **totals,
        )

    finally:
        con.close()


def _row_group_spatial_stats(
    parquet_file: str, geometry_column: str | None, con, *, metadata_table: str
) -> tuple[list[dict], Literal["native", "bbox_struct"] | None]:
    """Resolve the geometry and covering once, using this preview's footer rows."""
    from geoparquet_io.core.bbox_structure import (
        bbox_covering_column_for,
        bbox_structure_from_metadata,
    )
    from geoparquet_io.core.duckdb_metadata import (
        get_per_row_group_native_geo_stats,
        get_row_group_bbox_stats,
        get_schema_info,
    )
    from geoparquet_io.core.geo_metadata import raw_geo_of_file
    from geoparquet_io.core.geometry_detection import primary_geometry_column
    from geoparquet_io.core.parquet_schema import root_schema_columns

    schema = get_schema_info(parquet_file, con=con)
    raw_geo = raw_geo_of_file(parquet_file, con=con)
    geo = raw_geo.block
    columns = [(col["name"], col.get("logical_type")) for col in root_schema_columns(schema)]
    primary = primary_geometry_column(columns, geo=raw_geo.value)
    selected = geometry_column or primary

    def native():
        if not selected:
            return []
        return get_per_row_group_native_geo_stats(
            parquet_file,
            selected,
            con=con,
            strict=geometry_column is not None,
            metadata_table=metadata_table,
        )

    def bbox_column():
        if geometry_column is None or geometry_column == primary:
            return bbox_structure_from_metadata(schema, geo).get("bbox_column_name")
        return bbox_covering_column_for(geo, geometry_column)

    return get_row_group_bbox_stats(
        parquet_file,
        native=native,
        bbox_column=bbox_column,
        con=con,
        metadata_table=metadata_table,
    )


def _matching_row_groups(
    stats: list[dict],
    sizes: list[dict],
    bbox: tuple[float, float, float, float],
) -> tuple[RowGroupEstimate, ...]:
    """The row groups the read touches: bbox-intersecting ones, plus those with no statistics.

    A group without statistics cannot be pruned, so the preview stays an upper bound.
    """
    bboxes_by_group = {stat["row_group_id"]: stat for stat in stats}
    return tuple(
        RowGroupEstimate(
            row_group_id=size["row_group_id"],
            num_rows=size["num_rows"],
            compressed_bytes=size["compressed_bytes"],
        )
        for size in sizes
        if (stat := bboxes_by_group.get(size["row_group_id"])) is None or _intersects(stat, bbox)
    )


def _intersects(stat: dict, bbox: tuple[float, float, float, float]) -> bool:
    """Whether a row group's bbox statistics intersect the query bbox (edges count).

    Either box may wrap the antimeridian (xmin > xmax), so compare lobes: pruning would drop rows.
    """
    group = BBox(stat["xmin"], stat["ymin"], stat["xmax"], stat["ymax"])
    return any(_boxes_meet(g, q) for g in group.pieces() for q in BBox(*bbox).pieces())


def _boxes_meet(a: BBox, b: BBox) -> bool:
    """Whether two non-wrapping boxes intersect (edges count)."""
    return not (a.xmax < b.xmin or a.xmin > b.xmax or a.ymax < b.ymin or a.ymin > b.ymax)
