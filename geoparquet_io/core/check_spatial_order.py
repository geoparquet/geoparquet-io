#!/usr/bin/env python3
"""Check how well a file's rows and row groups are ordered in space."""

from math import ceil, isfinite, sqrt
from statistics import mean

import duckdb

from geoparquet_io.core.bbox_structure import check_bbox_structure
from geoparquet_io.core.check_verdict import (
    ISSUE_SEVERITY_KEY,
    SEVERITY_KEY,
    Verdict,
    could_not_run,
    is_could_not_run,
    result_verdict,
    worst,
)
from geoparquet_io.core.crs_utils import column_is_geographic
from geoparquet_io.core.duckdb_metadata import (
    get_file_metadata,
    get_per_row_group_bbox_stats,
    get_per_row_group_native_geo_stats,
    get_row_group_bbox_stats,
    get_row_group_sizes,
)
from geoparquet_io.core.duckdb_utils import (
    disable_geoparquet_conversion,
    fetch_one,
    get_duckdb_connection,
    is_interrupt,
    reraise_interrupt,
    sql_path,
)
from geoparquet_io.core.file_utils import resolve_file_url
from geoparquet_io.core.geometry_detection import (
    GeometryColumnNotFoundError,
    primary_geometry_column,
    resolve_geometry_read,
)
from geoparquet_io.core.logging_config import debug, progress, warn
from geoparquet_io.core.optional_deps import load_module
from geoparquet_io.core.remote import needs_httpfs

# The Portolan spec fixes both thresholds, so the CLI and API must not override them.
SPATIAL_ORDER_MIN_EFFICIENCY = 0.65
#: The spec's footer check needs at least this many row groups. Below it the spec applies its
#: row check, which gpio does not run, so gpio withholds its verdict.
SPATIAL_ORDER_MIN_ROW_GROUPS = 8

_SKIP_RATE_THRESHOLD = 0.5
_DEFAULT_QUERY_FRACTION = 0.1
#: The windows the verdict reports the read share for (spatial-order.md, Reporting).
_REPORT_FRACTIONS = (0.01, _DEFAULT_QUERY_FRACTION, 0.25)
#: Accumulated float dust on an exact 0 or 1; also the "reference skips
#: nothing" cutoff under which the efficiency is undefined.
_ZERO_SKIP_TOLERANCE = 1e-9

#: The check's name in a "could not run" line.
SPATIAL_ORDER_CHECK = "Spatial order check"


def _bboxes_overlap(bbox1: dict, bbox2: dict) -> bool:
    """Check if two bounding boxes share interior area; touching edges or corners do not count."""
    x_overlap = bbox1["xmax"] > bbox2["xmin"] and bbox2["xmax"] > bbox1["xmin"]
    y_overlap = bbox1["ymax"] > bbox2["ymin"] and bbox2["ymax"] > bbox1["ymin"]
    return x_overlap and y_overlap


def _calculate_consecutive_avg(con, raw_url, read, row_limit, verbose):
    """Calculate average distance between consecutive features.
    Rows holding no geometry (NULL or zero-length) are left out before the pairing.
    """
    query = f"""
    WITH numbered AS (
        SELECT ROW_NUMBER() OVER () as id, {read.expr} as geom
        FROM (SELECT * FROM {sql_path(raw_url)} {row_limit})
        WHERE {read.present_sql}
    )
    SELECT AVG(ST_Distance(a.geom, b.geom)) as avg_dist
    FROM numbered a JOIN numbered b ON b.id = a.id + 1;
    """
    if verbose:
        progress("Calculating average distance between consecutive features...")
    result = fetch_one(con.execute(query))
    avg = result[0] if result else None
    if verbose:
        debug(f"Average distance between consecutive features: {avg}")
    return avg


def _calculate_random_avg(con, raw_url, read, row_limit, random_sample_size, verbose):
    """Calculate average distance between random pairs of features."""
    query = f"""
    WITH sample AS (
        SELECT {read.expr} as geom
        FROM (SELECT * FROM {sql_path(raw_url)} {row_limit})
        WHERE {read.present_sql}
    ),
    random_pairs AS (
        SELECT a.geom as geom1, b.geom as geom2
        FROM (SELECT geom FROM sample ORDER BY random() LIMIT {random_sample_size}) a,
             (SELECT geom FROM sample ORDER BY random() LIMIT {random_sample_size}) b
        WHERE a.geom != b.geom
    )
    SELECT AVG(ST_Distance(geom1, geom2)) as avg_dist FROM random_pairs;
    """
    if verbose:
        progress(f"Calculating average distance between {random_sample_size} random pairs...")
    result = fetch_one(con.execute(query))
    avg = result[0] if result else None
    if verbose:
        debug(f"Average distance between random features: {avg}")
    return avg


def _errored_results(reason: str) -> dict:
    """The verdict for a sampling check that could not read the geometry.
    A failure, not a fixable ordering problem; ``error`` carries the reason.
    """
    return could_not_run(
        SPATIAL_ORDER_CHECK,
        reason,
        ratio=None,
        consecutive_avg=None,
        random_avg=None,
        method="sampling",
    )


def _build_results_dict(ratio, consecutive_avg, random_avg):
    """Build the sampling method's results: statistics, never a verdict (``judged`` is False).
    ``fix_available`` stays True so an explicit ``check spatial --fix`` still sorts.
    """
    return {
        "passed": True,
        "ratio": ratio,
        "consecutive_avg": consecutive_avg,
        "random_avg": random_avg,
        "method": "sampling",
        "issues": [],
        "recommendations": [],
        "warnings": [_NO_STATISTICS_WARNING],
        "judged": False,
        "fix_available": True,
    }


def _get_row_limit_clause(con, raw_url, limit_rows, verbose):
    """Determine row limit clause based on total rows."""
    total_rows = fetch_one(con.execute(f"SELECT COUNT(*) FROM {sql_path(raw_url)}"))[0]
    if verbose:
        debug(f"Total rows in file: {total_rows:,}")

    if total_rows > limit_rows:
        if verbose:
            debug(f"Limiting analysis to first {limit_rows:,} rows")
        return f"LIMIT {limit_rows}"
    return ""


def _print_standalone_results(ratio, consecutive_avg, random_avg):
    """Print results when running as standalone command (not from check_all)."""
    progress("\nResults:")
    debug(f"Average distance between consecutive features: {consecutive_avg}")
    debug(f"Average distance between random features: {random_avg}")
    progress(f"Ratio (consecutive / random): {ratio}")
    progress(f"=> {_NO_STATISTICS_WARNING}.")


def _print_bbox_stats_results(ratio, overlap_count, total_pairs, passed, judged, metrics):
    """Print bbox-stats results when running as standalone command."""
    progress("\nResults:")
    debug(f"Row group pairs analyzed: {total_pairs}")
    debug(f"Overlapping pairs: {overlap_count}")
    progress(f"Overlap ratio: {ratio:.2f}")
    if metrics:
        progress(_locality_summary(metrics))

    # `passed` is the final verdict, so the printed message cannot contradict
    # the structured result -- and a withheld verdict is not a pass.
    if not judged:
        progress("=> Spatial ordering not judged.")
    elif passed:
        progress("=> Data appears well spatially ordered.")
    else:
        progress("=> Data may benefit from spatial ordering (queries prune few row groups).")


def _locality_summary(metrics: dict) -> str:
    """One line with every number the verdict rests on, the absolute cost first."""
    efficiency = metrics["skip_rate_efficiency"]
    efficiency_text = "undefined" if efficiency is None else f"{efficiency:.2f}"
    area_sum = metrics["bbox_area_sum"]
    area_text = "" if area_sum is None else f", area sum={area_sum:.2f}"
    profile = metrics.get("read_profile") or ()
    profile_text = ""
    if len(profile) == len(_REPORT_FRACTIONS):
        profile_text = f"; windows at 1% and 25% read {profile[0]:.0%} and {profile[2]:.0%}"
    return (
        f"A typical query reads {1.0 - metrics['estimated_skip_rate']:.0%} of the bytes, "
        f"against {1.0 - metrics['ideal_skip_rate']:.0%} for an ideal tiling "
        f"(efficiency {efficiency_text}){area_text}{profile_text}"
    )


def spatial_verdict_withheld(result: dict) -> bool:
    """Whether a spatial-order result reached no verdict at all.
    ``passed`` only means "no failure found", so ask this before printing a check mark.
    """
    return not result.get("judged", True)


#: Why gpio withholds where the spec's row check applies.
_ROW_CHECK_NOTE = (
    "gpio checks spatial order from row-group statistics only from "
    f"{SPATIAL_ORDER_MIN_ROW_GROUPS} row groups; a conformance validator such as "
    "rashid judges smaller files by their rows"
)

#: The withheld verdict for a file without row-group statistics.
_NO_STATISTICS_WARNING = (
    "Spatial ordering not judged: no row-group statistics. gpio checks spatial "
    "order from row-group statistics only; a conformance validator such as "
    "rashid judges this file by its rows"
)


def _row_group_hint(total_rows: float | None) -> str:
    """The lever that makes a file judgeable here, when the file has the rows for it."""
    from geoparquet_io.core.parquet_writer import WRITER_VECTOR_ROWS

    if total_rows is None or total_rows < SPATIAL_ORDER_MIN_ROW_GROUPS * WRITER_VECTOR_ROWS:
        return ""
    return (
        f". Smaller row groups (--row-group-size, {WRITER_VECTOR_ROWS:,} minimum) "
        "would let gpio judge it"
    )


def _spatial_order_verdict(
    num_row_groups: int, efficiency: float | None, total_rows: float | None = None
) -> tuple[bool, bool, list[str]]:
    """The spec's footer check: ``(passed, judged, warnings)``.
    Withheld below eight row groups, without statistics, or when the efficiency is undefined.
    """
    if num_row_groups == 0:
        return True, False, [_NO_STATISTICS_WARNING]
    if num_row_groups < SPATIAL_ORDER_MIN_ROW_GROUPS:
        return (
            True,
            False,
            [
                f"Spatial ordering not judged: this file has {num_row_groups} row "
                f"group{'s' if num_row_groups != 1 else ''}. "
                f"{_ROW_CHECK_NOTE}{_row_group_hint(total_rows)}"
            ],
        )
    if efficiency is None:
        return (
            True,
            False,
            [
                "Spatial ordering not judged: the efficiency is undefined "
                "for an extent no query can miss, so the spec applies its row check, "
                "which a conformance validator such as rashid runs"
            ],
        )
    return efficiency >= SPATIAL_ORDER_MIN_EFFICIENCY, True, []


def _check_spatial_order_from_row_group_bboxes(
    row_group_bboxes: list[dict],
    parquet_file: str,
    verbose: bool = False,
    return_results: bool = False,
    quiet: bool = False,
    method: str = "native_geo_bbox",
) -> float | dict:
    """Check spatial ordering from row group bboxes.
    Returns the ratio, or a results dict if return_results is True.
    """
    if len(row_group_bboxes) <= 1:
        if verbose:
            debug("Only one or zero row groups - assuming well ordered")
        ratio = 0.0
        overlap_count = 0
        total_pairs = 0
    else:
        overlap_count = 0
        for i in range(len(row_group_bboxes) - 1):
            bbox1 = row_group_bboxes[i]
            bbox2 = row_group_bboxes[i + 1]
            if _bboxes_overlap(bbox1, bbox2):
                overlap_count += 1
                if verbose:
                    debug(f"Row groups {bbox1['row_group_id']} and {bbox2['row_group_id']} overlap")

        total_pairs = len(row_group_bboxes) - 1
        ratio = overlap_count / total_pairs if total_pairs > 0 else 0.0

        if verbose:
            debug(f"Overlapping pairs: {overlap_count}/{total_pairs}")

    # The verdict is the byte skip rate relative to what this row-group count allows, not the
    # overlap ratio above. Missing or non-finite statistics withhold the verdict.
    finite_bboxes = _finite_bboxes(row_group_bboxes)
    weights = _row_group_weights(parquet_file, finite_bboxes)
    total_groups = weights["total_groups"]
    covered = bool(finite_bboxes) and len(finite_bboxes) == len(row_group_bboxes)
    complete = covered and total_groups in (None, len(finite_bboxes))
    metrics: dict = {}
    if complete:
        metrics = _spatial_locality_metrics(
            finite_bboxes,
            rows=weights["rows"],
            sizes=weights["bytes"],
            geographic=column_is_geographic(parquet_file),
        )
    efficiency: float | None = metrics.get("skip_rate_efficiency")

    passed, judged, warnings = _spatial_order_verdict(
        len(finite_bboxes) if metrics else 0, efficiency, weights["total_rows"]
    )
    if covered and not complete:
        warnings = [
            f"Spatial ordering not judged: row-group statistics cover "
            f"{len(finite_bboxes)} of {total_groups} row groups"
        ]

    avg_area_ratio: float | None = metrics.get("avg_bbox_area_ratio")
    avg_skip_rate: float | None = metrics.get("estimated_skip_rate")
    ideal_skip_rate: float | None = metrics.get("ideal_skip_rate")

    if verbose and metrics:
        debug(_locality_summary(metrics) + f", consecutive overlap={ratio:.2f}")

    issues = []
    recommendations = []
    if not passed:
        issues.append(
            f"Poor spatial ordering: a typical query reads {1.0 - avg_skip_rate:.0%} of the "
            f"file's bytes, against {1.0 - ideal_skip_rate:.0%} achievable with "
            f"{len(finite_bboxes)} row groups"
        )
        largest = metrics.get("largest_row_groups") or []
        if largest:
            named = ", ".join(str(i) for i in largest)
            issues.append(f"The largest row-group boxes against the extent: {named}")
        recommendations.append("Apply Hilbert spatial ordering for better query performance")

    if not quiet and not return_results and not verbose:
        _print_bbox_stats_results(ratio, overlap_count, total_pairs, passed, judged, metrics)

    if return_results:
        return {
            "passed": passed,
            "ratio": ratio,
            "overlap_count": overlap_count,
            "total_pairs": total_pairs,
            "method": method,
            "issues": issues,
            "recommendations": recommendations,
            "warnings": warnings,
            "judged": judged,
            "num_row_groups": len(finite_bboxes),
            # Only a judged pass says the file is already ordered; a withheld
            # verdict leaves the ordering unknown, so a requested fix sorts.
            "fix_available": not (judged and passed),
            "estimated_skip_rate": avg_skip_rate,
            "ideal_skip_rate": ideal_skip_rate,
            "skip_rate_efficiency": efficiency,
            "avg_bbox_area_ratio": avg_area_ratio,
            "bbox_area_sum": metrics.get("bbox_area_sum"),
            "read_profile": metrics.get("read_profile"),
            "largest_row_groups": metrics.get("largest_row_groups"),
        }

    return ratio


def _finite_bboxes(row_group_bboxes: list[dict]) -> list[dict]:
    """The bboxes whose four corners are finite numbers.
    A NaN or infinite statistic would propagate through every min/max and score 1.00.
    """
    return [
        b
        for b in row_group_bboxes
        if all(isfinite(float(b[k])) for k in ("xmin", "ymin", "xmax", "ymax"))
    ]


def _row_group_weights(parquet_file: str, bboxes: list[dict]) -> dict:
    """Rows and compressed bytes aligned with ``bboxes``, plus totals over every row group.
    A footer that cannot be read leaves uniform weights and no totals.
    """
    try:
        groups = get_row_group_sizes(parquet_file)
    except Exception as e:
        reraise_interrupt(e)
        groups = []
    if not groups:
        uniform = [1.0] * len(bboxes)
        return {
            "rows": uniform,
            "bytes": list(uniform),
            "file_bytes": None,
            "total_rows": None,
            "total_groups": None,
        }
    per_group = {group["row_group_id"]: group for group in groups}
    rows = [
        max(float(per_group.get(b["row_group_id"], {}).get("num_rows", 0)), 1.0) for b in bboxes
    ]
    sizes = [
        max(float(per_group.get(b["row_group_id"], {}).get("compressed_bytes", 0)), 1.0)
        for b in bboxes
    ]
    return {
        "rows": rows,
        "bytes": sizes,
        "file_bytes": float(sum(group["compressed_bytes"] for group in groups)),
        "total_rows": float(sum(group["num_rows"] for group in groups)),
        "total_groups": len(groups),
    }


def check_spatial_order(
    parquet_file: str,
    random_sample_size: int,
    limit_rows: int,
    verbose: bool,
    return_results: bool = False,
    quiet: bool = False,
) -> float | dict | None:
    """Check if a file is spatially ordered, by bbox stats or else by sampling rows.
    Returns the ratio, or a results dict if return_results is True.
    """

    raw_url = resolve_file_url(parquet_file, verbose)

    # Row-group statistics first (no data read), from the one reader: native
    # geo_bbox stats, then the bbox column's chunk statistics.
    bbox_names: list[str | None] = []

    def bbox_column():
        bbox_names.append(check_bbox_structure(parquet_file, verbose).get("bbox_column_name"))
        return bbox_names[-1]

    row_group_bboxes, source = get_row_group_bbox_stats(
        parquet_file,
        native=lambda: get_per_row_group_native_geo_stats(
            parquet_file, primary_geometry_column(parquet_file, verbose=verbose)
        ),
        bbox_column=bbox_column,
    )
    if row_group_bboxes:
        method = "bbox_stats" if source == "bbox_struct" else "native_geo_bbox"
        if verbose:
            if source == "bbox_struct":
                debug(f"Using bbox-stats method (bbox column: {bbox_names[-1]})")
            else:
                debug(f"Using native geo_bbox stats ({len(row_group_bboxes)} row groups)")
        try:
            return _check_spatial_order_from_row_group_bboxes(
                row_group_bboxes, parquet_file, verbose, return_results, quiet, method=method
            )
        except (ValueError, KeyError, IndexError) as e:
            if verbose:
                warn(f"Row-group stats method failed: {e}, falling back to sampling")
            # Fall through to sampling method

    # Fall back to sampling method
    if verbose or not quiet:
        warn(
            "No bbox column or native geo_bbox stats found - using slower sampling method, "
            "which compares consecutive-feature distances and does not measure row-group "
            "pruning, so it gives no verdict. Add a bbox column with 'gpio add bbox' so the "
            "footer-based check can run."
        )

    geometry_column = primary_geometry_column(parquet_file, verbose=verbose)
    if geometry_column is None:
        # Not a crash: the check could not run, and says why (the owner's words).
        averages: tuple | str = str(GeometryColumnNotFoundError(parquet_file))
    else:
        averages = _sample_file(
            parquet_file, raw_url, geometry_column, limit_rows, random_sample_size, verbose
        )

    if isinstance(averages, str):
        # A caller asking for results presents the verdict itself.
        if return_results:
            return _errored_results(averages)
        warn(f"Cannot check spatial order of {parquet_file}, {averages}")
        return None

    consecutive_avg, random_avg = averages
    ratio = consecutive_avg / random_avg if consecutive_avg and random_avg else None

    if not verbose and not quiet:
        _print_standalone_results(ratio, consecutive_avg, random_avg)

    if return_results:
        return _build_results_dict(ratio, consecutive_avg, random_avg)

    return ratio


def _sample_file(parquet_file, raw_url, geometry_column, limit_rows, random_sample_size, verbose):
    """:func:`_sample_distances` on its own connection; a read error becomes the reason."""
    if verbose:
        debug(f"Using geometry column: {geometry_column}")
        debug("Using sampling method")
    con = get_duckdb_connection(load_spatial=True, load_httpfs=needs_httpfs(parquet_file))
    try:
        disable_geoparquet_conversion(con)
        return _sample_distances(
            con, raw_url, geometry_column, limit_rows, random_sample_size, verbose
        )
    except BaseException as e:
        if is_interrupt(e):
            # Python's SIGINT exception can leave DuckDB workers running at close().
            con.interrupt()
            raise
        if isinstance(e, duckdb.Error):
            return f"could not read geometry column {geometry_column!r} ({e})"
        raise
    finally:
        con.close()


def _sample_distances(con, raw_url, geometry_column, limit_rows, random_sample_size, verbose):
    """(consecutive avg, random avg), or a sentence saying why the column cannot be read."""
    read = resolve_geometry_read(con, raw_url, geometry_column)
    if not read.readable:
        return read.problem
    row_limit = _get_row_limit_clause(con, raw_url, limit_rows, verbose)
    consecutive_avg = _calculate_consecutive_avg(con, raw_url, read, row_limit, verbose)
    random_avg = _calculate_random_avg(con, raw_url, read, row_limit, random_sample_size, verbose)
    return consecutive_avg, random_avg


def _compute_data_extent(row_group_bboxes: list[dict], *, geographic: bool = False) -> dict:
    """Compute the total spatial extent across all row group bboxes.
    ``geographic`` decides how X folds; raises ValueError if row_group_bboxes is empty.
    """
    from geoparquet_io.core.geo_metadata import bbox_xy, row_group_geometry_stats

    if not row_group_bboxes:
        raise ValueError("No row group bboxes provided")
    bbox = row_group_geometry_stats(row_group_bboxes, geographic=geographic).bbox
    return dict(zip(("xmin", "ymin", "xmax", "ymax"), bbox_xy(bbox), strict=True))


def _axis_overlap_share(a0: float, a1: float, g0: float, g1: float, half: float) -> float:
    """Chance a centre drawn uniformly on ``[a0, a1]`` lands in ``[g0, g1]`` grown by ``half``.
    A zero-width span puts all its probability on ``a0``.
    """
    g0, g1 = g0 - half, g1 + half
    if a1 <= a0:
        return 1.0 if g0 <= a0 <= g1 else 0.0
    return min(1.0, max(0.0, (min(a1, g1) - max(a0, g0)) / (a1 - a0)))


def _weighted_skip_rate(
    boxes: list[dict],
    rows: list[float] | None = None,
    sizes: list[float] | None = None,
    query_fraction: float = _DEFAULT_QUERY_FRACTION,
) -> float:
    """Expected share of the file's bytes a query window skips, from the footer only.
    The window is centred where the rows are and sized as a fraction of the box it lands in.
    """
    return _weighted_skip_rates(boxes, rows, sizes, (query_fraction,))[0]


def _weighted_skip_rates(
    boxes: list[dict],
    rows: list[float] | None = None,
    sizes: list[float] | None = None,
    fractions: tuple[float, ...] = (_DEFAULT_QUERY_FRACTION,),
) -> list[float]:
    """:func:`_weighted_skip_rate` at several window fractions in one pass.
    Vectorized in source blocks, so memory stays bounded for any number of row groups.
    """
    if not boxes:
        return [0.0] * len(fractions)
    np = load_module("numpy")
    x0, y0, x1, y1 = (
        np.array([box[key] for box in boxes], dtype=float)
        for key in ("xmin", "ymin", "xmax", "ymax")
    )
    n = len(boxes)
    row_weights = np.ones(n) if rows is None else np.asarray(rows, dtype=float)
    size_weights = row_weights if sizes is None else np.asarray(sizes, dtype=float)
    centre = row_weights / row_weights.sum()
    byte_share = size_weights / size_weights.sum()
    span_x, span_y = x1 - x0, y1 - y0
    reads = [0.0] * len(fractions)
    block = max(1, (1 << 22) // n)
    for start in range(0, n, block):
        rows_slice = slice(start, start + block)
        sx0, sx1 = x0[rows_slice, None], x1[rows_slice, None]
        sy0, sy1 = y0[rows_slice, None], y1[rows_slice, None]
        spx, spy = span_x[rows_slice, None], span_y[rows_slice, None]
        flat_x, flat_y = spx <= 0, spy <= 0
        for k, fraction in enumerate(fractions):
            half_w, half_h = fraction * spx / 2.0, fraction * spy / 2.0
            gx0, gx1 = x0[None, :] - half_w, x1[None, :] + half_w
            gy0, gy1 = y0[None, :] - half_h, y1[None, :] + half_h
            with np.errstate(divide="ignore", invalid="ignore"):
                fx = np.clip((np.minimum(sx1, gx1) - np.maximum(sx0, gx0)) / spx, 0.0, 1.0)
                fy = np.clip((np.minimum(sy1, gy1) - np.maximum(sy0, gy0)) / spy, 0.0, 1.0)
            fx = np.where(flat_x, ((gx0 <= sx0) & (sx0 <= gx1)).astype(float), fx)
            fy = np.where(flat_y, ((gy0 <= sy0) & (sy0 <= gy1)).astype(float), fy)
            reads[k] += float(centre[rows_slice] @ (fx * fy) @ byte_share)
    rates = []
    for read in reads:
        rate = 1.0 - read
        # Accumulated float dust on an exact 0 or 1 stays an exact 0 or 1.
        rates.append(0.0 if abs(rate) <= _ZERO_SKIP_TOLERANCE else min(1.0, max(0.0, rate)))
    return rates


def _full_tiling_bboxes(extent: dict, num_row_groups: int) -> list[dict]:
    """The spec's near-square reference grid: every cell filled, last row stretched to fit."""
    if num_row_groups <= 0:
        return []
    cols = ceil(sqrt(num_row_groups))
    rows = ceil(num_row_groups / cols)
    height = (extent["ymax"] - extent["ymin"]) / rows
    cells: list[dict] = []
    for row in range(rows):
        in_row = cols if row < rows - 1 else num_row_groups - cols * (rows - 1)
        width = (extent["xmax"] - extent["xmin"]) / in_row
        for col in range(in_row):
            cells.append(
                {
                    "xmin": extent["xmin"] + col * width,
                    "ymin": extent["ymin"] + row * height,
                    "xmax": extent["xmin"] + (col + 1) * width,
                    "ymax": extent["ymin"] + (row + 1) * height,
                }
            )
    return cells


def _spatial_locality_metrics(
    row_group_bboxes: list[dict],
    rows: list[float] | None = None,
    sizes: list[float] | None = None,
    query_fraction: float = _DEFAULT_QUERY_FRACTION,
    *,
    geographic: bool = False,
) -> dict:
    """The pruning-efficiency numbers for a row-group layout, from the footer only.
    ``skip_rate_efficiency`` and ``bbox_area_sum`` are None when undefined, never zero.
    """
    extent = _compute_data_extent(row_group_bboxes, geographic=geographic)
    rates = _weighted_skip_rates(
        row_group_bboxes, rows, sizes, (query_fraction, *_REPORT_FRACTIONS)
    )
    estimated = rates[0]
    ideal_boxes = _full_tiling_bboxes(extent, len(row_group_bboxes))
    ideal = _weighted_skip_rate(ideal_boxes, query_fraction=query_fraction)
    # A reference that skips nothing leaves nothing to fall short of: undefined, not zero.
    # The tolerance absorbs floating-point error when a box equals the extent.
    efficiency = min(estimated / ideal, 1.0) if ideal > _ZERO_SKIP_TOLERANCE else None
    avg_area_ratio = _compute_avg_bbox_area_ratio(row_group_bboxes, extent)
    extent_area = (extent["xmax"] - extent["xmin"]) * (extent["ymax"] - extent["ymin"])

    def _area(box: dict) -> float:
        return (box["xmax"] - box["xmin"]) * (box["ymax"] - box["ymin"])

    ranked = sorted(row_group_bboxes, key=_area, reverse=True)[:3]
    return {
        "avg_bbox_area_ratio": avg_area_ratio,
        # 0/0 on an extent with no area: undefined, never "vanishingly tight".
        "bbox_area_sum": avg_area_ratio * len(row_group_bboxes) if extent_area > 0 else None,
        "estimated_skip_rate": estimated,
        "ideal_skip_rate": ideal,
        "skip_rate_efficiency": efficiency,
        "read_profile": tuple(1.0 - rate for rate in rates[1:]),
        "largest_row_groups": [box.get("row_group_id") for box in ranked],
    }


def _compute_avg_bbox_area_ratio(row_group_bboxes: list[dict], extent: dict) -> float:
    """Compute the average ratio of row group bbox area to extent area; lower is tighter.
    Returns 0.0 if the extent area is zero.
    """
    extent_area = (extent["xmax"] - extent["xmin"]) * (extent["ymax"] - extent["ymin"])
    if extent_area <= 0 or not row_group_bboxes:
        return 0.0
    ratios = [
        (rg["xmax"] - rg["xmin"]) * (rg["ymax"] - rg["ymin"]) / extent_area
        for rg in row_group_bboxes
    ]
    return mean(ratios)


def check_spatial_pushdown_readiness(
    parquet_file: str,
    verbose: bool = False,
    query_fraction: float = _DEFAULT_QUERY_FRACTION,
) -> dict:
    """Estimate how much of the file a regional query skips from per-row-group bbox statistics.
    ``query_fraction`` is per dimension; ``passed`` means an estimated skip rate of at least 0.5.
    """

    bbox_col_name = check_bbox_structure(parquet_file, verbose).get("bbox_column_name")
    row_group_bboxes: list[dict] = []
    if bbox_col_name:
        if verbose:
            debug(f"Using bbox column: {bbox_col_name}")
        row_group_bboxes = get_per_row_group_bbox_stats(parquet_file, bbox_col_name)
    if not row_group_bboxes:
        geometry_column = primary_geometry_column(parquet_file, verbose=verbose)
        row_group_bboxes = (
            get_per_row_group_native_geo_stats(parquet_file, geometry_column) or []
            if geometry_column is not None
            else []
        )
    row_group_bboxes = _finite_bboxes(row_group_bboxes)

    if not row_group_bboxes:
        if verbose:
            debug("No geo_bbox column found, pushdown not possible")
        return {
            "has_geo_bbox": False,
            "num_row_groups": 0,
            "estimated_skip_rate": 0.0,
            "avg_bbox_area_ratio": 0.0,
            "passed": False,
            "issues": [
                "File has no geo_bbox column. "
                "Spatial filter pushdown requires per-row-group bbox stats (GeoParquet 2.0+)."
            ],
            "recommendations": [
                "Add bbox column with 'gpio add bbox' and upgrade to GeoParquet 2.0"
            ],
        }

    num_rgs = get_file_metadata(parquet_file)["num_row_groups"]
    if verbose:
        debug(f"Found {len(row_group_bboxes)} row groups with bbox stats out of {num_rgs}")
    metrics: dict = {}
    if len(row_group_bboxes) > 1:
        weights = _row_group_weights(parquet_file, row_group_bboxes)
        metrics = _spatial_locality_metrics(
            row_group_bboxes,
            rows=weights["rows"],
            sizes=weights["bytes"],
            query_fraction=query_fraction,
            geographic=column_is_geographic(parquet_file),
        )
        if num_rgs > len(row_group_bboxes):
            # A row group without statistics counts as skipping nothing, so the rate scales by the
            # covered groups' row and byte shares, or by group count when the footer has no sizes.
            file_bytes = weights["file_bytes"]
            total_rows = weights["total_rows"]
            if file_bytes and total_rows:
                scale = (sum(weights["rows"]) / total_rows) * (sum(weights["bytes"]) / file_bytes)
            else:
                scale = len(row_group_bboxes) / num_rgs
            metrics = {**metrics, "estimated_skip_rate": metrics["estimated_skip_rate"] * scale}
    return pushdown_readiness_from_locality(len(row_group_bboxes), metrics)


def pushdown_readiness_from_locality(num_row_groups: int, metrics: dict) -> dict:
    """The pushdown-readiness verdict from locality numbers already computed.
    ``metrics`` is a ``_spatial_locality_metrics`` result, or any dict carrying its keys.
    """
    if num_row_groups <= 1:
        return {
            "has_geo_bbox": True,
            "num_row_groups": num_row_groups,
            "estimated_skip_rate": 0.0,
            "avg_bbox_area_ratio": 0.0,
            "passed": False,  # Can't skip any row groups with only 0-1 row groups
            "issues": ["Single row group provides no pushdown benefit"],
            "recommendations": ["Consider using smaller row groups for spatial queries"],
        }

    avg_area_ratio = metrics["avg_bbox_area_ratio"]
    avg_skip_rate = metrics["estimated_skip_rate"]
    issues: list[str] = []
    recommendations: list[str] = []

    # Absolute, unlike the ordering verdict: see _SKIP_RATE_THRESHOLD.
    passed = avg_skip_rate >= _SKIP_RATE_THRESHOLD

    if not passed:
        issues.append(
            f"Low spatial filter pushdown efficiency (estimated skip rate: {avg_skip_rate:.0%})"
        )
        recommendations.append(
            "Apply Hilbert spatial ordering with 'gpio sort hilbert' to improve pushdown"
        )

    if avg_area_ratio > 0.5:
        issues.append(
            f"Row group bboxes are large relative to data extent (avg ratio: {avg_area_ratio:.2f})"
        )
        recommendations.append(
            "Spatially sorting and re-partitioning may produce tighter row group bboxes"
        )

    return {
        "has_geo_bbox": True,
        "num_row_groups": num_row_groups,
        "estimated_skip_rate": avg_skip_rate,
        "ideal_skip_rate": metrics["ideal_skip_rate"],
        "skip_rate_efficiency": metrics["skip_rate_efficiency"],
        "avg_bbox_area_ratio": avg_area_ratio,
        "bbox_area_sum": metrics["bbox_area_sum"],
        "passed": passed,
        "issues": issues,
        "recommendations": recommendations,
    }


_NATIVE_GEO_FILE_TYPES = ("geoparquet_v2", "parquet_geo_only")


def pushdown_verdict(pushdown: dict, *, native_geo: bool) -> Verdict:
    """How much :func:`check_spatial_pushdown_readiness`'s finding matters.
    Native geo types or a single row group ``PASS``; any other miss is a ``WARNING``.
    """
    if not pushdown.get("has_geo_bbox"):
        return Verdict.PASS if native_geo else Verdict.WARNING
    if pushdown.get("num_row_groups", 0) <= 1 or pushdown.get("passed"):
        return Verdict.PASS
    return Verdict.WARNING


def judged_pushdown(parquet_file: str, verbose: bool = False) -> dict:
    """:func:`check_spatial_pushdown_readiness` with :func:`pushdown_verdict`'s severity.

    The pushdown block ``gpio check spatial`` judges; raises when it cannot be measured.
    """
    from geoparquet_io.core.file_type import detect_geoparquet_file_type

    pushdown = check_spatial_pushdown_readiness(parquet_file, verbose=verbose)
    file_type = detect_geoparquet_file_type(parquet_file)["file_type"]
    verdict = pushdown_verdict(pushdown, native_geo=file_type in _NATIVE_GEO_FILE_TYPES)
    return {**pushdown, SEVERITY_KEY: verdict.label}


def with_pushdown(parquet_file: str, spatial: dict, verbose: bool = False) -> dict:
    """Return ``spatial`` with pushdown readiness under ``"pushdown"``, and its warnings joined in.
    A failed spatial check comes back unchanged; an unmeasurable pushdown is ``None``.
    """
    if is_could_not_run(spatial):
        return spatial
    try:
        pushdown = judged_pushdown(parquet_file, verbose=verbose)
    except Exception as e:
        reraise_interrupt(e)
        debug(f"Pushdown readiness could not be measured: {e}")
        return {**spatial, "pushdown": None}
    verdict = result_verdict(pushdown)
    merged = {**spatial, "pushdown": pushdown}
    if verdict is Verdict.PASS:
        return merged
    issues = list(pushdown.get("issues", []))
    merged["issues"] = [*spatial.get("issues", []), *issues]
    merged[ISSUE_SEVERITY_KEY] = {
        **(spatial.get(ISSUE_SEVERITY_KEY) or {}),
        **dict.fromkeys(issues, verdict.label),
    }
    merged["recommendations"] = [
        *spatial.get("recommendations", []),
        *pushdown.get("recommendations", []),
    ]
    merged[SEVERITY_KEY] = worst([result_verdict(spatial), verdict]).label
    return merged
