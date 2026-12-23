"""The ``edges`` field: one owner for its vocabulary, version gate and readers."""

from __future__ import annotations

import re
from collections.abc import Collection, Mapping, MutableMapping
from typing import TypeGuard

from geoparquet_io.core.exceptions import GeoParquetError, InvalidParameterError
from geoparquet_io.core.logging_config import warn

PLANAR = "planar"
SPHERICAL = "spherical"
#: The one ``orientation`` value the spec defines (the winding a spherical
#: edges declaration implies). Its owner, so no module spells it again.
COUNTERCLOCKWISE = "counterclockwise"
VINCENTY = "vincenty"
THOMAS = "thomas"
ANDOYER = "andoyer"
KARNEY = "karney"

#: The ellipsoidal algorithms, in parquet.thrift's order.
ELLIPSOIDAL_ALGORITHMS = (VINCENTY, THOMAS, ANDOYER, KARNEY)

#: The non-planar edge algorithms a Parquet GEOGRAPHY can name, in the enum order of
#: parquet.thrift's ``EdgeInterpolationAlgorithm`` (the position is the enum value).
GEOGRAPHY_EDGE_ALGORITHMS = (SPHERICAL, *ELLIPSOIDAL_ALGORITHMS)

#: What a GeoParquet 1.x ``edges`` may say.
GEOPARQUET_1X_EDGES = (PLANAR, SPHERICAL)

#: Every ``edges`` value gpio knows.
EDGES = (PLANAR, *GEOGRAPHY_EDGE_ALGORITHMS)

_KEY = "edges"


class EdgesConflictError(GeoParquetError):
    """The files of one input declare different edges for the same column."""


def is_nonplanar(edges: object) -> TypeGuard[str]:
    """Whether ``edges`` is a GeoParquet non-planar algorithm (a typo is not)."""
    return isinstance(edges, str) and edges in GEOGRAPHY_EDGE_ALGORITHMS


def is_ellipsoidal(edges: object) -> bool:
    """Whether ``edges`` names one of the four ellipsoidal algorithms."""
    return isinstance(edges, str) and edges in ELLIPSOIDAL_ALGORITHMS


def is_geodesic(edges: object) -> bool:
    """Whether ``edges`` says anything but planar (absent, ``None`` and ``""`` are planar).

    Wider than :func:`is_nonplanar`: an unknown value counts.
    """
    return declared_edges({_KEY: edges}) != PLANAR


def requests_planar(edges: object) -> bool:
    """Whether an ``edges=`` request is an explicit ``planar`` (``None`` asks
    for nothing): a planar request also clears a native GEOGRAPHY type."""
    return edges == PLANAR


def implied_orientation(edges: object) -> str | None:
    """The ``orientation`` an ``edges=`` request implies: ``counterclockwise`` for spherical.

    Pass the request, not the degraded value, so an ellipsoidal algorithm gains no orientation.
    """
    return COUNTERCLOCKWISE if edges == SPHERICAL else None


def normalized_edges(edges: object) -> object:
    """``edges`` in the vocabulary's case: a string lowercased, anything else as is."""
    return edges.lower() if isinstance(edges, str) else edges


def requested_edges(edges: str | None) -> str | None:
    """An explicit ``edges=`` request, validated once: a known value or ``None``.

    Raises :class:`InvalidParameterError` naming the accepted values.
    """
    if edges is None or edges in EDGES:
        return edges
    raise InvalidParameterError(
        "edges", f"Unknown edges {edges!r}; expected one of: {', '.join(EDGES)}."
    )


def edges_allowed(geoparquet_1x: bool) -> tuple[str, ...]:
    """The edges values a block may state: the 1.x pair, or all of :data:`EDGES`."""
    return GEOPARQUET_1X_EDGES if geoparquet_1x else EDGES


def edges_for_version(edges: str, geoparquet_1x: bool) -> str:
    """Map an edges value to one the output's spec version can say; an unknown value raises.

    1.x allows only ``planar`` and ``spherical``, so an ellipsoidal algorithm degrades and warns.
    """
    requested_edges(edges)
    if edges in edges_allowed(geoparquet_1x):
        return edges
    warn(f"edges algorithm '{edges}' is not representable in GeoParquet 1.x; writing 'spherical'")
    return SPHERICAL


#: A Parquet GEOGRAPHY logical type's edge-algorithm parameter, in any case.
_ALGORITHM_PARAM_RE = re.compile(rf"algorithm=({'|'.join(EDGES)})", re.IGNORECASE)


def logical_type_algorithm(params: str) -> str | None:
    """The edge algorithm a GEOGRAPHY logical type's parameter text names, lowercase, or None.

    Reads the full parquet.thrift vocabulary, not just the 1.x pair.
    """
    match = _ALGORITHM_PARAM_RE.search(params)
    return match.group(1).lower() if match else None


def logical_type_edges(parsed: Mapping | None) -> str:
    """The edges a parsed Parquet GEOGRAPHY logical type declares.

    Defaults to ``spherical``, the Parquet default, when the type names no algorithm.
    """
    return (parsed or {}).get("algorithm") or SPHERICAL


def geoarrow_type_edges(arrow_type, extension_metadata: Mapping | None = None) -> str | None:
    """The edges a GeoArrow column declares, lowercase, or None if it is not GeoArrow.

    Without ``geoarrow.pyarrow`` imported it reads the extension's JSON, where planar is None.
    """
    name = getattr(getattr(arrow_type, "edge_type", None), "name", "")
    if name:
        return name.lower()
    edges = normalized_edges(edges_of(extension_metadata))
    return edges if isinstance(edges, str) else None


def geoarrow_edge_type(edges: object):
    """The ``geoarrow.pyarrow.EdgeType`` for an edges value.

    Planar, ``None`` and a value outside the vocabulary are all ``PLANAR``.
    """
    import geoarrow.pyarrow as ga

    edges = normalized_edges(edges)
    return ga.EdgeType[edges.upper()] if is_nonplanar(edges) else ga.EdgeType.PLANAR


def edges_of(entry: object) -> object:
    """The ``edges`` value ``entry`` states, as written; ``None`` when it states none."""
    return entry.get(_KEY) if isinstance(entry, Mapping) else None


def declared_edges(entry: object) -> object:
    """What ``entry`` states, ``planar`` when it states nothing (absent, null, empty).

    A value outside the vocabulary is returned as written.
    """
    return edges_of(entry) or PLANAR


def declares_edges(entry: object) -> bool:
    """Whether ``entry`` has an ``edges`` key at all (absent means planar)."""
    return isinstance(entry, Mapping) and _KEY in entry


def set_edges(entry: MutableMapping, edges: object) -> None:
    """Set ``entry``'s ``edges`` to ``edges``; ``None`` or ``planar`` removes the key."""
    if edges is None or edges == PLANAR:
        entry.pop(_KEY, None)
    else:
        entry[_KEY] = edges


def state_edges(report: MutableMapping, edges: object) -> None:
    """Put ``edges`` on a report (an inspect or check result), as given.

    Always writes the key, ``None`` and ``planar`` included, unlike :func:`set_edges`.
    """
    report[_KEY] = edges


def without_edges(entry: Mapping) -> dict:
    """A copy of ``entry`` without its ``edges`` key."""
    return {key: value for key, value in entry.items() if key != _KEY}


def block_edges(geo: Mapping | None) -> dict[str, object]:
    """``{column: edges}`` for every column a sanitized ``geo`` block gives ``edges``.

    A column whose entry has no key is left out.
    """
    columns = (geo or {}).get("columns") or {}
    return {name: edges_of(entry) for name, entry in columns.items() if declares_edges(entry)}


def strip_edges(geo: dict, columns: Collection[str] | None = None) -> dict:
    """Remove every non-planar ``edges`` from the decoded block ``geo``, in place; return ``geo``.

    For a rewrite that invalidates the edges, such as reprojecting. ``columns`` limits the strip.
    """
    for name, entry in (geo.get("columns") or {}).items():
        if columns is not None and name not in columns:
            continue
        if declares_edges(entry) and edges_of(entry) != PLANAR:
            del entry[_KEY]
    return geo


def carry_edges(
    geo: Mapping | None, edges_by_col: Mapping[str, object] | None = None
) -> Mapping | None:
    """Rewrite the decoded block ``geo``'s ``edges`` as a writer says them, in place.

    Planar and unknown values are dropped. ``edges_by_col`` must already fit the block's version.
    """
    columns = (geo or {}).get("columns") or {}
    edges_by_col = edges_by_col or {}
    for name, entry in columns.items():
        if not isinstance(entry, dict):
            continue
        if name in edges_by_col:
            set_edges(entry, edges_by_col[name])
        elif declares_edges(entry):
            carried = edges_of(entry)
            set_edges(entry, carried if is_nonplanar(carried) else None)
    return geo


def detect_edges(
    native: Mapping[str, object] | None = None,
    block: Mapping[str, object] | None = None,
    explicit: str | None = None,
    primary: str | None = None,
) -> dict[str, str]:
    """``{column: edges}`` for every column with non-planar edges; planar columns are left out.

    Precedence, lowest first: ``native`` type, carried ``block`` (unknowns ignored), ``explicit``.
    """
    edges_by_col: dict[str, str] = {
        name: edges for name, edges in (native or {}).items() if is_nonplanar(edges)
    }
    for name, declared in (block or {}).items():
        if declared == PLANAR:
            edges_by_col.pop(name, None)
        elif is_nonplanar(declared):
            edges_by_col[name] = declared
    explicit = requested_edges(explicit or None)
    if explicit is not None and primary is not None:
        if explicit == PLANAR:
            edges_by_col.pop(primary, None)
        else:
            edges_by_col[primary] = explicit
    return edges_by_col


def agree_across_files(per_file: Mapping[str, Mapping[str, str]]) -> dict[str, str]:
    """The one ``{column: edges}`` the files of a dataset declare.

    A glob reads as one column per name, so a mismatch raises :class:`EdgesConflictError`.
    """
    answers = list(per_file.items())
    if not answers:
        return {}
    columns = {name for _, edges_by_col in answers for name in edges_by_col}
    for name in sorted(columns):
        seen: dict[str, str] = {}
        for path, edges_by_col in answers:
            seen.setdefault(edges_by_col.get(name, PLANAR), path)
        if len(seen) > 1:
            listed = "; ".join(f"{edges} in {path}" for edges, path in seen.items())
            raise EdgesConflictError(
                f"The input files disagree on the edges of column '{name}' ({listed}). "
                "One column cannot be both; convert the files separately, or rewrite "
                "them to one edges declaration first."
            )
    return dict(answers[0][1])


#: The planar-only export targets whose command offers ``--no-repair-geometry``. The
#: refusal tells their users that skipping the repair does not make the export safe.
_REPAIR_OPT_OUT_TARGETS = frozenset({"GeoJSON"})


def require_planar_export(target: str, column: str, edges: object) -> None:
    """Refuse an export to the planar-only format ``target`` for a non-planar column.

    The format would read each segment as straight, silently changing the shape even without repair.
    """
    if not is_nonplanar(edges):
        return
    repair = (
        " Disabling geometry repair does not make this conversion safe."
        if target in _REPAIR_OPT_OUT_TARGETS
        else ""
    )
    raise GeoParquetError(
        f"{target} export does not support non-planar edges. Column {column!r} "
        f"declares {edges!r} edges, and {target} gives its segments straight "
        "Cartesian interpretation. Keep the data in GeoParquet, or use a "
        "geodesic-aware tool to densify and cut the shapes into a planar "
        f"representation before exporting.{repair}"
    )


def _unit_vector_sql(point: str) -> str:
    lon, lat = f"radians(ST_X({point}))", f"radians(ST_Y({point}))"
    return f"[cos({lat}) * cos({lon}), cos({lat}) * sin({lon}), sin({lat})]"


def _weighted_midpoints_sql() -> str:
    """Each segment of the vertex-vector list ``v`` as its normalised midpoint
    scaled by its arc length (the angle between its ends)."""
    chord = "sqrt(list_sum(list_transform(range(1, 4), lambda k: pow(v[i][k] - v[i + 1][k], 2))))"
    angle = f"2 * asin(least(1.0, {chord} / 2))"
    norm = "greatest(sqrt(list_sum(list_transform(s, lambda y: y * y))), 1e-300)"
    mid = "list_transform(range(1, 4), lambda k: v[i][k] + v[i + 1][k])"
    return (
        f"list_transform(range(1, len(v)), lambda i: list_transform([{mid}], "
        f"lambda s: list_transform(s, lambda x: x * {angle} / {norm}))[1])"
    )


def representative_point_sql(geom: str, edges: object) -> str:
    """The SQL point a planar-only operation (a cell key) takes for a lon/lat GEOMETRY ``geom``.

    Planar edges use ``ST_Centroid``, others a point on the sphere. Empty geometry gives NULL.
    """
    if not is_nonplanar(edges):
        return f"ST_Centroid({geom})"
    vertices = f"list_transform(ST_Dump(ST_Points(c)), lambda d: {_unit_vector_sql('d.geom')})"
    segments = f"list_transform([{vertices}], lambda v: {_weighted_midpoints_sql()})[1]"
    lines = (
        "CASE ST_Dimension(g) WHEN 2 THEN list_transform(ST_Dump(g), lambda c: "
        "ST_ExteriorRing(c.geom)) ELSE list_transform(ST_Dump(g), lambda c: c.geom) END"
    )
    points = f"list_transform(ST_Dump(ST_Points(g)), lambda d: {_unit_vector_sql('d.geom')})"
    vectors = (
        f"CASE WHEN ST_Dimension(g) = 0 THEN {points} "
        f"ELSE flatten(list_transform({lines}, lambda c: {segments})) END"
    )
    total = f"list_transform(range(1, 4), lambda k: list_sum(list_transform({vectors}, lambda w: w[k])))"
    point = (
        f"list_transform([{total}], lambda s: ST_Point(degrees(atan2(s[2], s[1])), "
        "degrees(atan2(s[3], sqrt(s[1] * s[1] + s[2] * s[2])))))[1]"
    )
    return f"list_transform([{geom}], lambda g: {point})[1]"
