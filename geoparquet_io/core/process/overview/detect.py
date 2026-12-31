#!/usr/bin/env python3
"""Detect the shape of a `gpio process aggregate` output for overview rollups."""

from __future__ import annotations

import gc
import re
from contextlib import contextmanager
from dataclasses import dataclass

import pyarrow as pa

from geoparquet_io.core.column_selection import find_column, fold
from geoparquet_io.core.duckdb_metadata import get_column_names
from geoparquet_io.core.duckdb_utils import (
    describe_query,
    duckdb_type_is_integer,
    fetch_one,
    fetch_row,
    query_schema,
    quote_identifier,
    sql_path,
)
from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.file_utils import resolve_file_url
from geoparquet_io.core.geo_metadata import bbox_column_to_declare
from geoparquet_io.core.geometry_detection import BUILT_GEOMETRY_COLUMN
from geoparquet_io.core.index_ops import get_index_spec, load_index
from geoparquet_io.core.logging_config import warn
from geoparquet_io.core.memory_limits import open_bounded_connection
from geoparquet_io.core.process.aggregate.by_a5 import A5_SCHEME
from geoparquet_io.core.process.aggregate.by_h3 import H3_SCHEME
from geoparquet_io.core.process.aggregate.common import (
    PCT_CELL_FUNC,
    PCT_CELL_PREFIX,
    VALID_METRIC_FUNCS,
    geometry_to_geom_expr,
)
from geoparquet_io.core.process.aggregate.grid_common import GridScheme

ADMIN_SCHEME = "admin"
# The grid schemes, keyed by index name: the one list the aggregate engine's
# GridScheme descriptors define, in the order the CLI offers them.
GRID_SCHEMES: dict[str, GridScheme] = {s.spec.name: s for s in (A5_SCHEME, H3_SCHEME)}
VALID_SCHEMES = (*GRID_SCHEMES, ADMIN_SCHEME)
# Default cell column per scheme, single-sourced from the GridScheme
# descriptors so the two stay in lockstep.
DEFAULT_CELL_COLUMNS = {
    **{name: scheme.default_column for name, scheme in GRID_SCHEMES.items()},
    ADMIN_SCHEME: "admin_code",
}


@dataclass(frozen=True)
class RollupColumn:
    """How one attribute column rolls up to a parent cell."""

    name: str
    func: str  # "sum" | "avg" | "min" | "max" | "pct_cell"
    cast_to_bigint: bool = False  # SUM(BIGINT) widens to HUGEINT; cast back
    # For "pct_cell": the sum column the parent's percentage is recomputed from, because a
    # percentage is not an average of its children's.
    source_column: str | None = None


@dataclass(frozen=True)
class AggregateInfo:
    """Everything overview building needs to know about an aggregate input."""

    scheme: str  # "a5" | "h3" | "admin"
    cell_column: str
    base_level: int | str  # grid resolution, or "region" for admin
    rollup_columns: tuple[RollupColumn, ...]
    out_geometry: str  # "polygon" | "centroid" | "both" | "none"
    dropped_columns: tuple[str, ...] = ()
    bbox_field: pa.Field | None = None  # rebuilt over each parent cell, so not dropped

    @property
    def num_attributes(self) -> int:
        """Numeric attribute columns per cell (count + rollups), for sizing."""
        return 1 + len(self.rollup_columns)


def ensure_grid_extension(con, scheme: str) -> None:
    """Install/load the community extension backing a grid scheme."""
    load_index(con, get_index_spec(scheme), feature=f"{scheme} overviews")


def _describe_columns(con, relation: str) -> list[tuple[str, str]]:
    return [
        (name, type_.upper()) for name, type_ in describe_query(con, f"SELECT * FROM {relation}")
    ]


def _detect_scheme(
    con,
    relation: str,
    columns: dict[str, str],
    cell_column: str | None,
    scheme: str | None = None,
):
    """Return (cell_column, scheme)."""
    if scheme is not None and scheme not in VALID_SCHEMES:
        raise InvalidParameterError(
            "scheme", f"invalid scheme '{scheme}'. Valid: {', '.join(VALID_SCHEMES)}"
        )
    requested = (cell_column or DEFAULT_CELL_COLUMNS[scheme]) if scheme else cell_column
    if requested is not None:
        found = find_column(requested, columns, option_name="cell_column")
        if found is None:
            raise InvalidParameterError(
                "cell_column", f"column '{requested}' not found in the input"
            )
        return found, scheme or _scheme_for_column(con, relation, found, columns[found])
    for name, grid in GRID_SCHEMES.items():
        found = find_column(grid.default_column, columns)
        if found is not None and _stores_cells(grid.spec, columns[found]):
            return found, name
    admin_column = DEFAULT_CELL_COLUMNS[ADMIN_SCHEME]
    found = find_column(admin_column, columns)
    if found is not None:
        return found, ADMIN_SCHEME
    expected = ", ".join([*(g.default_column for g in GRID_SCHEMES.values()), admin_column])
    expected = expected.replace(", " + admin_column, ", or " + admin_column)
    raise InvalidParameterError(
        "input",
        f"no aggregate cell column found (expected {expected}). "
        "Is this a `gpio process aggregate` output? Pass --cell-column to override.",
    )


def _stores_cells(spec, dtype: str) -> bool:
    """Whether a column of ``dtype`` can hold this grid index's cell ids."""
    return duckdb_type_is_integer(dtype) if spec.cell_integer else dtype == "VARCHAR"


def _scheme_for_column(con, relation: str, name: str, dtype: str) -> str:
    """Infer the scheme for an explicitly named cell column."""
    if duckdb_type_is_integer(dtype):
        for scheme_name, grid in GRID_SCHEMES.items():
            if grid.spec.cell_integer and scheme_name in fold(name):
                return scheme_name
        # a5 ids and packed H3 ids are both integers; guessing a5 here would
        # silently roll H3 data up the wrong hierarchy.
        flags = " or ".join(f"--scheme {n}" for n in GRID_SCHEMES)
        raise InvalidParameterError(
            "cell_column",
            f"cannot infer a grid scheme for integer column '{name}' "
            "(a5 and packed H3 ids are both stored as integers). "
            f"Pass {flags} to disambiguate.",
        )
    qcol = quote_identifier(name)
    row = fetch_row(con, f"SELECT {qcol} FROM {relation} WHERE {qcol} IS NOT NULL LIMIT 1")
    if row and isinstance(row[0], str):
        for scheme_name, grid in GRID_SCHEMES.items():
            if grid.spec.cell_pattern and re.match(grid.spec.cell_pattern, row[0]):
                return scheme_name
    return ADMIN_SCHEME


def _classify_columns(columns: list[tuple[str, str]], cell_column: str, scheme: str):
    """Split attribute columns into rollup roles; return (rollups, dropped)."""
    special = {cell_column, "count", BUILT_GEOMETRY_COLUMN, "centroid"}
    if scheme == ADMIN_SCHEME:
        special.add("admin_name")
    # Taken from the aggregate engine's metric functions, so a new one is not dropped here.
    # --breakdown-metric pivots are named <func>_<col>_<value> to match the same prefixes.
    prefix_to_func = {f"{func}_": func for func in sorted(VALID_METRIC_FUNCS)}
    prefix_to_func["count_"] = "sum"
    # A `pct_<col>` column (--metric pct_cell:<col>) is recomputed at the parent
    # resolution from `sum_<col>`, which the aggregate emits alongside it.
    prefix_to_func[PCT_CELL_PREFIX] = PCT_CELL_FUNC

    names = {name for name, _ in columns}
    rollups: list[RollupColumn] = []
    dropped: list[str] = []
    for name, dtype in columns:
        if name in special:
            continue
        func = next((f for p, f in prefix_to_func.items() if name.startswith(p)), None)
        if func is None:
            dropped.append(name)
            continue
        if func == PCT_CELL_FUNC:
            source = _pct_cell_source(name, names, scheme)
            if source is None:
                dropped.append(name)
                continue
            rollups.append(RollupColumn(name, func, source_column=source))
            continue
        rollups.append(
            RollupColumn(
                name,
                func,
                # HUGEINT sums must retain their width rather than narrow to BIGINT.
                cast_to_bigint=(
                    func == "sum" and duckdb_type_is_integer(dtype) and "HUGE" not in dtype
                ),
            )
        )
    return tuple(rollups), tuple(dropped)


def _pct_cell_source(name: str, names: set[str], scheme: str) -> str | None:
    """The ``sum_<col>`` a ``pct_<col>`` column is recomputed from, or None.

    None (no matching sum, or an admin rollup) means the column is dropped, never averaged.
    """
    if scheme == ADMIN_SCHEME:
        return None
    source = f"sum_{name[len(PCT_CELL_PREFIX) :]}"
    return source if source in names else None


def _infer_out_geometry(con, relation: str, columns: dict[str, str]) -> str:
    if BUILT_GEOMETRY_COLUMN not in columns:
        return "none"
    if "centroid" in columns:
        return "both"
    geom_expr = geometry_to_geom_expr(con, relation, BUILT_GEOMETRY_COLUMN)
    row = fetch_one(
        con.execute(
            f"SELECT ST_GeometryType({geom_expr}) FROM {relation} WHERE geometry IS NOT NULL LIMIT 1"
        )
    )
    if row and str(row[0]).upper() == "POINT":
        return "centroid"
    return "polygon"


def _detect_grid_base_level(con, relation: str, scheme: str, cell_column: str) -> int:
    ensure_grid_extension(con, scheme)
    qcol = quote_identifier(cell_column)
    res_func = get_index_spec(scheme).resolution_function
    rows = con.execute(
        f"SELECT DISTINCT {res_func}({qcol}) FROM {relation} WHERE {qcol} IS NOT NULL"
    ).fetchall()
    resolutions = sorted(row[0] for row in rows)
    if not resolutions:
        raise InvalidParameterError("input", f"no non-NULL {cell_column} values to roll up")
    if len(resolutions) > 1:
        raise InvalidParameterError(
            "input",
            f"mixed {scheme} resolutions in {cell_column}: {resolutions}. "
            "Overviews require a single base resolution.",
        )
    return int(resolutions[0])


def _detect_admin_base_level(con, relation: str, cell_column: str) -> str:
    qcol = quote_identifier(cell_column)
    row = fetch_one(
        con.execute(
            f"SELECT COUNT(*), COUNT(*) FILTER (WHERE {qcol} LIKE '%-%') FROM {relation} "
            f"WHERE {qcol} IS NOT NULL AND {qcol} != 'unassigned'"
        )
    )
    total, regions = row if row else (0, 0)
    if total == 0:
        raise InvalidParameterError(
            "input",
            f"no admin codes to roll up: {cell_column} has no rows besides NULL/'unassigned'.",
        )
    if regions == 0:
        raise InvalidParameterError(
            "input",
            "admin aggregate is already at country level (no region codes like "
            "'US-CA' found); there is no coarser admin level to roll up to. "
            "If this column does not hold admin codes, pass --scheme/--cell-column.",
        )
    return "region"


def detect_aggregate_info(
    con,
    relation: str,
    cell_column: str | None = None,
    scheme: str | None = None,
    geo: dict | None = None,
) -> AggregateInfo:
    """Detect scheme, base level, column roles, and output geometry.

    ``con`` needs spatial loaded. ``scheme`` skips inference; ``geo`` may name a bbox column.
    """
    ordered = _describe_columns(con, relation)
    columns = dict(ordered)

    cell_col, scheme = _detect_scheme(con, relation, columns, cell_column, scheme)
    if "count" not in columns:
        raise InvalidParameterError(
            "input",
            "aggregate input must have a count column; re-run gpio process aggregate",
        )
    out_geometry = _infer_out_geometry(con, relation, columns)
    bbox_field = None
    if out_geometry != "none":
        schema = query_schema(con, f"SELECT * FROM {relation}")
        bbox = bbox_column_to_declare(schema, geo)
        if bbox:
            bbox_field = schema.field(bbox)
            ordered = [column for column in ordered if column[0] != bbox]
    rollups, dropped = _classify_columns(ordered, cell_col, scheme)
    if dropped:
        warn(f"Ignoring columns that cannot be rolled up: {', '.join(dropped)}")

    if scheme == ADMIN_SCHEME:
        base_level: int | str = _detect_admin_base_level(con, relation, cell_col)
    else:
        base_level = _detect_grid_base_level(con, relation, scheme, cell_col)

    return AggregateInfo(
        scheme=scheme,
        cell_column=cell_col,
        base_level=base_level,
        rollup_columns=rollups,
        out_geometry=out_geometry,
        dropped_columns=dropped,
        bbox_field=bbox_field,
    )


def refuse_case_twins(names: list[str]) -> None:
    """Raise on two names that differ only in case.
    DuckDB renames the second one, so check a file's or table's own names, not a query's.
    """
    if len({fold(name) for name in names}) < len(names):
        for name in names:
            find_column(name, names, option_name="input")


@contextmanager
def aggregate_connection(
    input_parquet: str, verbose: bool = False, memory_limit: str | None = None
):
    """Yield ``(con, relation)`` for reading an aggregate file.

    The memory limit is on the connection: a rollup has no COPY to scope it to.
    """
    url = resolve_file_url(input_parquet, verbose)
    con = open_bounded_connection(
        load_spatial=True, load_httpfs=True, memory_limit=memory_limit, verbose=verbose
    )
    try:
        con.execute("SET geometry_always_xy = true")
        refuse_case_twins(get_column_names(url, con))
        yield (
            con,
            f"read_parquet({sql_path(url)}, hive_partitioning=false, union_by_name=true)",
        )
    finally:
        con.close()
        # Release GDAL/spatial native handles before the next spatial connection opens:
        # leaked native state can segfault.
        gc.collect()
