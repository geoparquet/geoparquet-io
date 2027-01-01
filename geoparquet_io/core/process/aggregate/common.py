#!/usr/bin/env python3
"""Shared aggregation spec parsing and SQL builders for `gpio process aggregate`."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass

from geoparquet_io.core.column_selection import find_column, fold, unique_name
from geoparquet_io.core.duckdb_utils import (
    describe_query,
    duckdb_type_is_numeric,
    fetch_rows,
    quote_identifier,
    sql_literal,
    sql_path,
)
from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.geometry_detection import resolve_geometry_read
from geoparquet_io.core.logging_config import warn

# Plain SQL aggregates, output as `<func>_<column>`: `_classify_columns` in
# `overview/detect` rolls a column up by that name.
VALID_METRIC_FUNCS = {"sum", "avg", "min", "max"}

# Percent of the bucket's own area covered by a per-feature area column: not a SQL
# aggregate, but `100 * SUM(column) / <cell area>`. Its output column is `pct_<column>`.
PCT_CELL_FUNC = "pct_cell"
PCT_CELL_PREFIX = "pct_"

# Everything `--metric` accepts.
VALID_METRIC_SPECS = VALID_METRIC_FUNCS | {PCT_CELL_FUNC}

VALID_OUT_GEOMETRY = {"polygon", "centroid", "both", "none"}

# Strict SQL-safe numeric literal: ASCII digits only (float() also accepts
# Unicode digits, underscores, inf/Infinity -- none of which are valid SQL).
_NUMERIC_TOKEN_RE = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$", re.ASCII)
_NAN_TOKEN_RE = re.compile(r"^[+-]?nan$", re.IGNORECASE | re.ASCII)


def aggregate_source_relation(input_url: str) -> str:
    """``read_parquet`` expression for the input scan; ``input_url`` is RAW and escaped here.

    Leave hive partitioning on auto-detect, so ``--where`` can filter on a partition column.
    """
    return f"read_parquet({sql_path(input_url)}, union_by_name=true)"


def geometry_to_geom_expr(con, relation: str, geom_col: str) -> str:
    """Return a SQL expression yielding a GEOMETRY for ``geom_col``, decoding WKB if needed.

    ``relation`` must be usable in a FROM clause, and ``con`` must have spatial loaded.
    """
    # The owner's read: a malformed WKB value is NULL (-> unassigned bucket)
    # instead of aborting the whole aggregation.
    return resolve_geometry_read(con, relation, geom_col, relation=True).shape_expr


@dataclass(frozen=True)
class MetricSpec:
    """A single numeric rollup: ``func`` over ``column`` -> ``output_name``."""

    func: str
    column: str
    output_name: str


def parse_metrics(metric_str: str | None, param: str = "metric") -> list[MetricSpec]:
    """Parse comma-separated ``func:column`` pairs; a bare ``column`` means ``sum``.

    ``param`` names the flag in error messages.
    """
    if not metric_str:
        return []
    specs: list[MetricSpec] = []
    for raw in metric_str.split(","):
        entry = raw.strip()
        if not entry:
            continue
        if ":" in entry:
            func, _, column = entry.partition(":")
            func = func.strip().lower()
            column = column.strip()
        else:
            func = "sum"
            column = entry
        if func not in VALID_METRIC_SPECS:
            raise InvalidParameterError(
                param,
                f"Unknown metric function '{func}'. "
                f"Valid functions: {', '.join(sorted(VALID_METRIC_SPECS))}",
            )
        if not column:
            raise InvalidParameterError(param, f"Metric '{entry}' is missing a column name")
        specs.append(
            MetricSpec(func=func, column=column, output_name=metric_output_name(func, column))
        )
    return specs


def metric_output_name(func: str, column: str) -> str:
    """The column one metric writes: ``<func>_<column>``, or ``pct_<column>`` for pct_cell."""
    if func == PCT_CELL_FUNC:
        return f"{PCT_CELL_PREFIX}{column}"
    return f"{func}_{column}"


def expand_pct_cell_metrics(metrics: list[MetricSpec]) -> list[MetricSpec]:
    """Add the ``sum_<column>`` every ``pct_cell:<column>`` needs, just before it.

    A percentage cannot roll up to a coarser level without its total over the parent's area.
    """
    out: list[MetricSpec] = []
    have = {(fold(m.column), m.func) for m in metrics}
    for spec in metrics:
        if spec.func == PCT_CELL_FUNC and (fold(spec.column), "sum") not in have:
            out.append(
                MetricSpec(
                    func="sum",
                    column=spec.column,
                    output_name=metric_output_name("sum", spec.column),
                )
            )
            have.add((fold(spec.column), "sum"))
        out.append(spec)
    return out


def parse_breakdown_metric(spec_str: str | None) -> MetricSpec | None:
    """Parse --breakdown-metric; None, empty or ``count`` returns None, for a count pivot.

    ``avg`` is refused: it cannot roll up without the category's own count.
    """
    if spec_str is None or not spec_str.strip() or spec_str.strip().lower() == "count":
        return None
    if spec_str.strip().lower().startswith(f"{PCT_CELL_FUNC}:"):
        raise InvalidParameterError(
            "breakdown-metric",
            "'pct_cell' cannot be a breakdown metric: a per-category percentage "
            "of the cell has no per-category total to roll up from in overviews. "
            "Use --metric pct_cell:<column> for a per-cell percentage, or sum, min "
            "or max as the breakdown metric.",
        )
    specs = parse_metrics(spec_str, param="breakdown-metric")
    if len(specs) != 1:
        raise InvalidParameterError(
            "breakdown-metric",
            f"'{spec_str.strip()}' names more than one metric. A breakdown carries "
            'exactly one aggregate, e.g. "sum:peak".',
        )
    spec = specs[0]
    if spec.func == "avg":
        raise InvalidParameterError(
            "breakdown-metric",
            "'avg' cannot be a breakdown metric: a per-category mean has no "
            "per-category count to roll up by in overviews. Use sum, min or max, or "
            "--metric avg:<column> for a per-cell mean.",
        )
    return spec


def validate_breakdown_metric(breakdown: str | None, spec: MetricSpec | None) -> None:
    """A breakdown metric needs a breakdown to pivot. Cheap; run before any setup."""
    if spec is not None and not breakdown:
        raise InvalidParameterError(
            "breakdown-metric",
            "A breakdown metric needs a breakdown to pivot: pass --breakdown <column> "
            "as well, or drop the breakdown metric and use --metric for a per-cell "
            "rollup.",
        )


def breakdown_prefix(spec: MetricSpec | None) -> str:
    """Name prefix every pivot column of a breakdown shares, such as ``count`` or ``sum_peak``.

    It must start with a ``VALID_METRIC_FUNCS`` name or ``count``, or overviews drop the column.
    """
    return spec.output_name if spec is not None else "count"


def parse_metric_nodata(nodata_str: str | None) -> list[str]:
    """Parse --metric-nodata into validated numeric literals, or the token ``nan``.

    The strict ASCII pattern is a safety check: ``float()`` accepts text unsafe to put in SQL.
    """
    if nodata_str is None:
        return []
    values: list[str] = []
    for raw in nodata_str.split(","):
        token = raw.strip()
        if not token:
            continue
        if _NAN_TOKEN_RE.match(token):
            values.append("nan")
            continue
        if not _NUMERIC_TOKEN_RE.match(token) or not math.isfinite(float(token)):
            raise InvalidParameterError(
                "metric-nodata",
                f"NoData sentinel '{token}' is not a finite number. "
                'Pass comma-separated numeric values (e.g. "-999" or "-999,-9999"); '
                '"nan" is also accepted for NaN sentinels.',
            )
        values.append(token)
    if not values:
        raise InvalidParameterError(
            "metric-nodata",
            "No NoData sentinel values given. "
            'Pass comma-separated numeric values, e.g. "-999" or "-999,-9999".',
        )
    return values


def validate_metric_nodata(
    metric: str | None,
    metric_nodata: str | None,
    breakdown_metric: MetricSpec | None = None,
) -> tuple[list[MetricSpec], list[str]]:
    """Validate metrics and sentinels together; returns ``(metrics, nodata_values)``.

    Both engines must take their metrics from here: it adds the ``sum`` behind each ``pct_cell``.
    """
    metrics = expand_pct_cell_metrics(parse_metrics(metric))
    nodata_values = parse_metric_nodata(metric_nodata)
    if nodata_values and not metrics and breakdown_metric is None:
        raise InvalidParameterError(
            "metric-nodata",
            "NoData sentinels require at least one metric (they only affect metric columns)",
        )
    return metrics, nodata_values


def resolve_metric_column_types(con, select_sql: str, metrics: list[MetricSpec]) -> dict[str, str]:
    """Return ``{column: TYPE}`` (uppercase), keyed by the metric's *own* spelling of the name.

    A failed bind returns empty info, so the real query reports the error.
    """
    if not metrics:
        return {}
    columns = sorted({m.column for m in metrics})
    col_list = ", ".join(quote_identifier(c) for c in columns)
    try:
        rows = describe_query(con, f"SELECT {col_list} FROM ({select_sql})")
    except Exception:  # noqa: BLE001 - typing is best-effort; real query reports errors
        return {}
    # One DESCRIBE row per selected column, in SELECT order.
    return {c: str(col_type).upper() for c, (_, col_type) in zip(columns, rows, strict=True)}


def _nodata_literal(token: str, col_type: str | None) -> str:
    """Render one validated sentinel token as a SQL literal matched to ``col_type``.

    A REAL column needs a REAL literal: a DOUBLE one never equals the widened float32 value.
    """
    is_real = col_type in ("FLOAT", "REAL")
    if token == "nan":
        return f"CAST('nan' AS {'REAL' if is_real else 'DOUBLE'})"
    if is_real:
        return f"CAST({token} AS REAL)"
    return token


def _nodata_wrapped_column(
    column: str, nodata_values: list[str], col_type: str | None = None
) -> str:
    """SQL expression mapping sentinel values of ``column`` to NULL."""
    qcol = quote_identifier(column)
    literals = [_nodata_literal(tok, col_type) for tok in nodata_values]
    if len(literals) == 1:
        return f"NULLIF({qcol}, {literals[0]})"
    in_list = ", ".join(literals)
    return f"CASE WHEN {qcol} IN ({in_list}) THEN NULL ELSE {qcol} END"


def _aggregated_column_expr(
    column: str,
    nodata_values: list[str] | None,
    column_types: dict[str, str] | None,
) -> str:
    """The expression an aggregate reads ``column`` through, with sentinel values mapped to NULL."""
    if not nodata_values:
        return quote_identifier(column)
    col_type = (column_types or {}).get(column)
    if col_type is not None and not duckdb_type_is_numeric(col_type):
        raise InvalidParameterError(
            "metric-nodata",
            f"NoData sentinels apply only to numeric metric columns; "
            f"column '{column}' has type {col_type}",
        )
    return _nodata_wrapped_column(column, nodata_values, col_type)


_PCT_CELL_NO_AREA = (
    "'{func}:{column}' needs a cell area to be a percentage of, which only a "
    "grid bucketing has. Use it with a5 or h3 aggregation (a5 cells are "
    "equal-area per resolution, h3 cells are measured individually); for admin "
    "regions, aggregate the area with 'sum:{column}' and divide by the region's "
    "own area downstream."
)


def reject_pct_cell_metrics(metrics: list[MetricSpec]) -> None:
    """Refuse ``pct_cell`` for a bucketing with no cell area, before any setup."""
    for m in metrics:
        if m.func == PCT_CELL_FUNC:
            raise InvalidParameterError(
                "metric", _PCT_CELL_NO_AREA.format(func=PCT_CELL_FUNC, column=m.column)
            )


def _pct_cell_expr(
    m: MetricSpec,
    col_expr: str,
    cell_area_expr: str | None,
    column_types: dict[str, str] | None,
) -> str:
    """``100 * SUM(column) / <cell area>``, with the column and area both in square metres.

    ``cell_area_expr`` of None means the bucketing has no cell area, which is refused.
    """
    if cell_area_expr is None:
        reject_pct_cell_metrics([m])
    col_type = (column_types or {}).get(m.column)
    if col_type is not None and not duckdb_type_is_numeric(col_type):
        raise InvalidParameterError(
            "metric",
            f"'{PCT_CELL_FUNC}:{m.column}' needs a numeric per-feature area column; "
            f"column '{m.column}' has type {col_type}",
        )
    return f"100.0 * SUM({col_expr}) / NULLIF({cell_area_expr}, 0)"


def build_metric_select(
    metrics: list[MetricSpec],
    nodata_values: list[str] | None = None,
    column_types: dict[str, str] | None = None,
    cell_area_expr: str | None = None,
) -> str:
    """Build the comma-joined aggregate expressions for the SELECT (no leading comma).

    Without ``cell_area_expr``, ``pct_cell`` is refused; sentinels need a numeric column.
    """
    parts = []
    for m in metrics:
        col_expr = _aggregated_column_expr(m.column, nodata_values, column_types)
        if m.func == PCT_CELL_FUNC:
            expr = _pct_cell_expr(m, col_expr, cell_area_expr, column_types)
        else:
            expr = f"{m.func.upper()}({col_expr})"
        parts.append(f"{expr} AS {quote_identifier(m.output_name)}")
    return ", ".join(parts)


def _format_available(available: set[str]) -> str:
    """Render the column list for an error message, without the internal ``__`` aliases."""
    names = sorted(c for c in available if not c.startswith("__"))
    return ", ".join(names) if names else "(none)"


def validate_agg_columns(
    available: set[str],
    metrics: list[MetricSpec],
    breakdown: str | None,
    breakdown_metric: MetricSpec | None = None,
) -> None:
    """Raise InvalidParameterError if a requested metric or breakdown column is missing.

    Names match case-insensitively, as DuckDB matches them.
    """
    for m in metrics:
        if find_column(m.column, available, option_name="metric") is not None:
            continue
        if fold(m.column) == "count":
            raise InvalidParameterError(
                "metric",
                "'count' does not need to be requested: every output row "
                "automatically includes a count column (COUNT(*) of features per "
                "bucket). Use --metric for numeric rollups of existing columns "
                '(e.g. "sum:area"), or --breakdown <column> for per-category counts.',
            )
        raise InvalidParameterError(
            "metric",
            f"Metric column '{m.column}' not found in input. "
            f"Available columns: {_format_available(available)}",
        )
    if breakdown and find_column(breakdown, available, option_name="breakdown") is None:
        raise InvalidParameterError(
            "breakdown",
            f"Breakdown column '{breakdown}' not found in input. "
            f"Available columns: {_format_available(available)}",
        )
    if (
        breakdown_metric is not None
        and find_column(breakdown_metric.column, available, option_name="breakdown-metric") is None
    ):
        raise InvalidParameterError(
            "breakdown-metric",
            f"Breakdown metric column '{breakdown_metric.column}' not found in input. "
            f"Available columns: {_format_available(available)}",
        )


_UNSAFE_CHARS = re.compile(r"[^0-9a-zA-Z]+")


def sanitize_value_for_column(value: object) -> str:
    """Turn a data value into a safe column-name fragment."""
    if value is None:
        return "null"
    cleaned = _UNSAFE_CHARS.sub("_", str(value).strip().lower()).strip("_")
    # Bounded: a 100 KB category value must not become a 100 KB column name in
    # the Parquet schema. The collision loop below keeps truncated names unique.
    return cleaned[:_MAX_VALUE_FRAGMENT] or "value"


_MAX_VALUE_FRAGMENT = 64


def build_breakdown_column_names(
    values: list, reserved: set[str] | None = None, prefix: str = "count"
) -> list[tuple[object, str]]:
    """Map each raw value to a unique ``<prefix>_<sanitized>`` column name.

    Collisions, with ``reserved`` and the remainder column too, get a suffix and never merge.
    """
    used = set(reserved or set()) | {f"{prefix}_other"}
    mapping: list[tuple[object, str]] = []
    for value in values:
        base = f"{prefix}_{sanitize_value_for_column(value)}"
        name = unique_name(base, used, start=2)
        used.add(name)
        if name != base and base in (reserved or set()):
            warn(
                f"Breakdown column {base!r} for value {value!r} is written as {name!r}: "
                f"{base!r} is already a --metric output column"
            )
        mapping.append((value, name))
    return mapping


def breakdown_other_name(colmap: list[tuple[object, str]], reserved: set[str], prefix: str) -> str:
    """The remainder bucket's column name, clear of the pivots and the metric names."""
    return unique_name(f"{prefix}_other", set(reserved) | {name for _, name in colmap}, start=2)


def resolve_breakdown_values(con, source_sql: str, column: str, limit: int) -> tuple[list, bool]:
    """Return ``(top_values, has_other)`` for the most frequent values of ``column``; NULL counts.

    A BLOB or nested column is refused: with no SQL literal its pivots would match no rows.
    """
    if limit < 1:
        raise InvalidParameterError("breakdown-limit", f"must be at least 1, got {limit}")
    qcol = quote_identifier(column)
    (_, col_type), *_ = describe_query(con, f"SELECT {qcol} FROM ({source_sql})")
    if not _is_scalar_sql_type(str(col_type)):
        raise InvalidParameterError(
            "breakdown",
            f"column '{column}' has type {col_type}; a breakdown needs a column of "
            "strings, numbers, booleans or dates",
        )
    # fetch_rows reads a TIMESTAMPTZ column as UTC and makes it aware with
    # zoneinfo. fetchall() would need pytz for it.
    rows = fetch_rows(
        con,
        f"SELECT {qcol} AS v, COUNT(*) AS n FROM ({source_sql}) "
        f"GROUP BY 1 ORDER BY n DESC, v LIMIT {limit + 1}",
    )
    top = [r[0] for r in rows[:limit]]
    has_other = len(rows) > limit
    return top, has_other


def _is_scalar_sql_type(col_type: str) -> bool:
    upper = col_type.upper()
    return not (
        upper.startswith(("BLOB", "STRUCT", "MAP", "UNION", "BIT"))
        or upper.endswith("[]")
        or "[" in upper
    )


def build_breakdown_pivot(
    con,
    source_sql: str,
    breakdown: str,
    limit: int,
    *,
    aggregate_sql: str,
    key_expression: str,
    key_column: str,
    metrics: list[MetricSpec],
    spec: MetricSpec | None,
    nodata_values: list[str] | None,
    column_types: dict[str, str] | None,
) -> str:
    """Attach a category pivot to the grid/admin aggregates at their group key.

    The typed lookup keeps NULL and non-string categories distinct; only the end uses names.
    """
    reserved = {m.output_name for m in metrics} | {key_column, "count"}
    prefix = breakdown_prefix(spec)
    top_values, has_other = resolve_breakdown_values(con, source_sql, breakdown, limit)
    colmap = build_breakdown_column_names(top_values, reserved, prefix)
    if not colmap:
        return aggregate_sql
    other = breakdown_other_name(colmap, reserved, prefix)
    buckets = [name for _, name in colmap] + ([other] if has_other else [])
    (_, category_type), *_ = describe_query(
        con, f"SELECT {quote_identifier(breakdown)} FROM ({source_sql})"
    )
    # Cast before VALUES finds a common type: HUGEINT + UHUGEINT would become DOUBLE.
    lookup = ", ".join(
        f"(CAST({sql_literal(value) if value is not None else 'NULL'} AS {category_type}), {i})"
        for i, (value, _) in enumerate(colmap)
    )
    value_expr = _aggregated_column_expr(spec.column, nodata_values, column_types) if spec else "1"
    agg = f"{spec.func.upper()}(__value)" if spec else "COUNT(*)"
    pivot_values = ", ".join(str(i) for i in range(len(buckets)))
    columns = []
    for i, name in enumerate(buckets):
        value = f"p.{quote_identifier(str(i))}"
        # A missing category counts zero, but a missing metric stays NULL.
        if spec is None:
            value = f"COALESCE({value}, 0)"
        columns.append(f"{value} AS {quote_identifier(name)}")
    qkey = quote_identifier(key_column)
    return (
        f"WITH __bd_source AS (SELECT {key_expression} AS __group, "
        f"{quote_identifier(breakdown)} AS __category, {value_expr} AS __value "
        f"FROM ({source_sql})), "
        f"__bd_buckets AS (SELECT s.__group, COALESCE(m.__bucket, {len(colmap)}) AS __bucket, "
        f"s.__value FROM __bd_source s "
        f"LEFT JOIN (VALUES {lookup}) m(__category, __bucket) "
        f"ON s.__category IS NOT DISTINCT FROM m.__category), "
        f"__bd_pivot AS (PIVOT __bd_buckets ON __bucket IN ({pivot_values}) "
        f"USING {agg} GROUP BY __group) "
        f"SELECT a.*, {', '.join(columns)} FROM ({aggregate_sql}) a "
        f"LEFT JOIN __bd_pivot p ON a.{qkey} IS NOT DISTINCT FROM p.__group"
    )
