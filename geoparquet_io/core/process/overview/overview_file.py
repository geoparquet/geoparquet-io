"""Assemble a level ladder into one overview GeoParquet (tylertoo's OVERVIEWS_SPEC).
Not yet met: the 1.1 bbox covering (4.4) and a spatial order within a level (5.1).
"""

from __future__ import annotations

import json
import math
import os
from collections.abc import Callable, Iterator
from dataclasses import dataclass

import pyarrow as pa
import pyarrow.parquet as pq

from geoparquet_io.core.arrow_geo_metadata import _apply_geoparquet_metadata
from geoparquet_io.core.column_selection import matching_columns
from geoparquet_io.core.compression import resolve_codec
from geoparquet_io.core.crs_utils import crs_of
from geoparquet_io.core.file_utils import atomic_write
from geoparquet_io.core.geo_metadata import (
    OVERVIEW_LEVEL_COLUMN,
    OVERVIEWS_KEY,
    sanitized_carried_geo,
)
from geoparquet_io.core.geometry_detection import primary_geometry_column
from geoparquet_io.core.logging_config import debug
from geoparquet_io.core.parquet_writer import (
    apply_output_kv_metadata,
    resolve_output_geoparquet_version,
    resolve_row_group_rows,
)
from geoparquet_io.core.write_funnels import extract_preserved_kv_metadata, open_parquet_writer

__all__ = [
    "OVERVIEWS_KEY",
    "OVERVIEWS_VERSION",
    "DEFAULT_CELL_DETAIL",
    "LevelInput",
    "gsd_for_zoom",
    "zoom_for_gsd",
    "write_overview_file",
]

#: Version of OVERVIEWS_SPEC the emitted footer conforms to.
OVERVIEWS_VERSION = "0.2.0"

#: Web Mercator equatorial circumference, metres (OVERVIEWS_SPEC 5.2).
EARTH_CIRCUMFERENCE_M = 40075016.69

#: The spec's GSD formula divides a zoom's extent by 1024, ~4x a 256px tile, so sub-pixel
#: features drop (OVERVIEWS_SPEC 5.2). ``gsd`` is authoritative over ``zoom``.
GSD_BASE = 1024.0

#: How many GSD units wide a cell is at the level that serves it. Larger means a smaller
#: GSD, so a level is served at a finer zoom.
DEFAULT_CELL_DETAIL = 4.0

#: Metres per degree for a geographic CRS: flat, per OVERVIEWS_SPEC 7.1, which
#: overstates east-west cell widths away from the equator by 1/cos(lat).
METERS_PER_DEGREE = 111320.0


@dataclass(frozen=True)
class LevelInput:
    """One level of the ladder, coarse first. ``gsd`` is absolute metres."""

    path: str
    gsd: float


def gsd_for_zoom(zoom: int) -> float:
    """Ground sample distance in metres for a Web Mercator zoom (OVERVIEWS_SPEC 5.2)."""
    return EARTH_CIRCUMFERENCE_M / (GSD_BASE * 2.0**zoom)


def zoom_for_gsd(gsd: float) -> int:
    """Invert :func:`gsd_for_zoom`. ``gsd`` must be positive and finite."""
    if not (gsd > 0 and math.isfinite(gsd)):
        raise ValueError(f"gsd must be positive metres, got {gsd}")
    return max(0, round(math.log2(EARTH_CIRCUMFERENCE_M / GSD_BASE / gsd)))


def _zoom_ladder(gsds: list[float]) -> list[int] | None:
    """Zooms for a GSD ladder, or ``None`` when two levels round to one zoom.
    ``zoom`` is optional but must be strictly increasing (OVERVIEWS_SPEC 3.3); never nudge a tie.
    """
    zooms = [zoom_for_gsd(g) for g in gsds]
    if any(zooms[i] <= zooms[i - 1] for i in range(1, len(zooms))):
        return None
    return zooms


def _validate(levels: list[LevelInput], output_path: str) -> None:
    if not levels:
        raise ValueError("an overview file needs at least one level; got an empty ladder")
    gsds = [lv.gsd for lv in levels]
    if any(not (g > 0 and math.isfinite(g)) for g in gsds):
        raise ValueError(f"gsd must be positive metres, got {gsds}")
    if any(gsds[i] >= gsds[i - 1] for i in range(1, len(gsds))):
        raise ValueError(
            f"gsd must be strictly decreasing coarse->fine (OVERVIEWS_SPEC 3.3), got {gsds}"
        )
    for lv in levels:
        if os.path.exists(output_path) and os.path.samefile(lv.path, output_path):
            raise ValueError(f"the output {output_path} is also a level of the ladder")


def _check_level_schemas(files: list[pq.ParquetFile], levels: list[LevelInput]) -> None:
    """Every level non-empty (7.3) and free of a column named ``level`` (4.1), in any case.
    SQL engines fold case, so a collision would win in a reader's ``WHERE level = k``.
    """
    for pf, lv in zip(files, levels, strict=True):
        if pf.metadata.num_rows == 0:
            raise ValueError(
                f"{lv.path} has no rows; an overview file must not carry an empty level "
                "(OVERVIEWS_SPEC 7.3)"
            )
        collisions = matching_columns(OVERVIEW_LEVEL_COLUMN, pf.schema_arrow.names)
        if collisions:
            raise ValueError(
                f"{lv.path} already has a column named {collisions[0]!r}; an overview file's "
                f"`{OVERVIEW_LEVEL_COLUMN}` column would shadow it in reader predicates "
                "(OVERVIEWS_SPEC 4.1). Rename the source column first."
            )


def _empty(schema: pa.Schema) -> pa.Table:
    """A zero-row table with one (empty) chunk per column: geoarrow aborts the
    process on a chunked array with no chunks, which ``from_batches([])`` makes."""
    return pa.Table.from_pydict({name: [] for name in schema.names}, schema=schema)


def _cast_plan(files: list[pq.ParquetFile], levels: list[LevelInput]) -> pa.Schema:
    """The one schema every level is cast to: the coarsest level's columns.
    Proven on an empty slice of each level, so a mismatch is reported before anything is written.
    """
    target = pa.schema([files[0].schema_arrow.field(n) for n in files[0].schema_arrow.names])
    for pf, lv in zip(files, levels, strict=True):
        missing = set(target.names) - set(pf.schema_arrow.names)
        if missing:
            raise ValueError(
                f"{lv.path} lacks column(s) {sorted(missing)} present in the coarsest level"
            )
        try:
            _empty(pf.schema_arrow).select(target.names).cast(target)
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as exc:
            raise ValueError(
                f"{lv.path}: columns cannot be cast to the coarsest level's types: {exc}"
            ) from exc
    return target


def _union_geo(
    files: list[pq.ParquetFile], geometry_column: str
) -> tuple[list[float] | None, list[str]]:
    """The bbox and geometry types over every level, from each level's own ``geo``.
    Level 0's block is not enough: H3 children can poke outside their parent.
    """
    bbox: list[float] | None = None
    types: set[str] = set()
    for pf in files:
        col = (
            sanitized_carried_geo(pf.schema_arrow.metadata)
            .get("columns", {})
            .get(geometry_column, {})
        )
        types.update(col.get("geometry_types") or [])
        b = col.get("bbox")
        if isinstance(b, list) and len(b) == 4 and all(isinstance(v, int | float) for v in b):
            bbox = (
                [float(v) for v in b]
                if bbox is None
                else [
                    min(bbox[0], b[0]),
                    min(bbox[1], b[1]),
                    max(bbox[2], b[2]),
                    max(bbox[3], b[3]),
                ]
            )
    return bbox, sorted(types)


def _row_group_ends(counts: list[int], rows_per_group: int) -> list[int]:
    ends, end = [], -1
    for n in counts:
        end += math.ceil(n / rows_per_group)
        ends.append(end)
    return ends


def _footer(levels: list[LevelInput], ends: list[int]) -> dict:
    zooms = _zoom_ladder([lv.gsd for lv in levels])
    entries = [
        {"row_group_end": end, "gsd": lv.gsd, **({"zoom": zooms[i]} if zooms else {})}
        for i, (lv, end) in enumerate(zip(levels, ends, strict=True))
    ]
    return {
        "version": OVERVIEWS_VERSION,
        "levels": entries,
        "mode": "duplicating",
        # 3.4: duplicating MUST name the finest level canonical. No `cogp` key
        # is emitted -- 3.1 says writers SHOULD omit it in this mode.
        "canonical_level": len(levels) - 1,
    }


def _output_schema(
    files: list[pq.ParquetFile],
    base_path: str,
    data_schema: pa.Schema,
    footer: dict,
    geoparquet_version: str | None,
    verbose: bool,
) -> pa.Schema:
    """The written schema: ``level`` appended, the ``geo`` block and footer decided by the facade.
    CRS and sidecar keys come from the base (finest) level, the user's file.
    """
    base = files[-1]
    base_meta = base.schema_arrow.metadata or {}
    version = resolve_output_geoparquet_version(
        geoparquet_version, input_file=base_path, verbose=verbose
    )
    level_field = pa.field(OVERVIEW_LEVEL_COLUMN, pa.int32(), nullable=False)
    empty = _empty(data_schema.append(level_field))

    geo_meta = sanitized_carried_geo(base_meta, source=str(base_path))
    geometry_column = primary_geometry_column(data_schema, geo=geo_meta)
    if geometry_column is not None:
        bbox, types = _union_geo(files, geometry_column)
        empty = _apply_geoparquet_metadata(
            empty,
            geometry_column=geometry_column,
            geoparquet_version=version,
            original_metadata=base_meta,
            input_crs=crs_of(base_path, geometry_column=geometry_column, quiet=True),
            verbose=verbose,
            geo_bbox=bbox,
            geo_types=types or None,
        )
    else:
        empty = empty.replace_schema_metadata(base_meta)

    extras = extract_preserved_kv_metadata(base_meta)
    extras[OVERVIEWS_KEY] = json.dumps(footer)
    return apply_output_kv_metadata(empty, version, extra_kv_metadata=extras).schema


def _slices(pf: pq.ParquetFile, rows: int) -> Iterator[pa.Table]:
    """The file in batches of at most ``rows``, one row group each on write.
    Every batch but the last is full, so the count is ``ceil(n / rows)``, as the footer declares.
    """
    for batch in pf.iter_batches(batch_size=rows):
        yield pa.Table.from_batches([batch])


def _write_levels(
    write_table: Callable[..., None],
    files: list[pq.ParquetFile],
    data_schema: pa.Schema,
    schema: pa.Schema,
    rows_per_group: int,
) -> None:
    level_field = schema.field(OVERVIEW_LEVEL_COLUMN)
    for ordinal, pf in enumerate(files):
        groups = 0
        for piece in _slices(pf, rows_per_group):
            piece = piece.select(data_schema.names).cast(data_schema)
            level = pa.repeat(pa.scalar(ordinal, pa.int32()), piece.num_rows)
            piece = piece.append_column(level_field, level).replace_schema_metadata(schema.metadata)
            write_table(piece, row_group_size=rows_per_group)
            groups += 1
        debug(f"level {ordinal}: {pf.metadata.num_rows} rows, {groups} row group(s)")


def write_overview_file(
    levels: list[LevelInput],
    output_path: str,
    *,
    geoparquet_version: str | None = None,
    compression: str | None = None,
    compression_level: int | None = None,
    verbose: bool = False,
) -> str:
    """Write ``levels`` (coarse first) as one overview GeoParquet; returns the output path.
    Each level ends on a row-group boundary (OVERVIEWS_SPEC 4.2). A failure leaves no output.
    """
    codec = resolve_codec(compression, compression_level, context="process")
    _validate(levels, output_path)
    files = [pq.ParquetFile(lv.path) for lv in levels]
    try:
        _check_level_schemas(files, levels)
        data_schema = _cast_plan(files, levels)
        rows_per_group = resolve_row_group_rows(None, None)
        ends = _row_group_ends([pf.metadata.num_rows for pf in files], rows_per_group)
        schema = _output_schema(
            files, levels[-1].path, data_schema, _footer(levels, ends), geoparquet_version, verbose
        )
        data_schema = pa.schema(
            [schema.field(n) for n in data_schema.names]
        )  # the facade may have retyped the geometry for the output version

        geometry_column = primary_geometry_column(schema)
        # Staged beside the output and moved into place (file_utils.atomic_write).
        with atomic_write(output_path) as staged:
            # Do not call ensure_located_row_groups here: the footer declares a row-group range per
            # level, and a fold would falsify it. No dictionary on geometry (OVERVIEWS_SPEC 4.5).
            with open_parquet_writer(
                staged,
                schema,
                codec.pyarrow_kwargs(),
                geometry_columns=[geometry_column] if geometry_column else (),
            ) as writer:
                _write_levels(writer.write_table, files, data_schema, schema, rows_per_group)
            written = pq.read_metadata(staged).num_row_groups
            if written != ends[-1] + 1:
                raise RuntimeError(
                    f"wrote {written} row groups but the footer describes {ends[-1] + 1}; "
                    "the level boundaries would be wrong, so nothing was kept"
                )
    finally:
        for pf in files:
            pf.close()
    return output_path
