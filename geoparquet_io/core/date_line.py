"""Lon/lat output at the date line: the one owner of the +/-180 sign and cut rules.
A projection continuous there gives -180 and +180 one point, so transforming back tears rings.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from functools import lru_cache
from math import dist, isclose, isfinite, radians

import duckdb

from geoparquet_io.core.crs_utils import (
    is_geographic,
    is_projected,
    load_crs,
)
from geoparquet_io.core.duckdb_utils import (
    as_wkb_sql,
    geom_from_wkb_sql,
    map_wkb_sql,
    sql_literal,
)
from geoparquet_io.core.exceptions import GeometryError

#: A vertex within about 1 cm of the meridian is on it (the cosine is held above 1e-4 at a pole).
#: Projected coordinates are often rounded to the centimetre, and a cut there would leave slivers.
_ON_SEAM = "180 - abs({x}) < 1e-7 / greatest(cos(radians({y})), 1e-4)"

#: How near a pole, in the units of the projected CRS, a polygon touches it.
_ON_POLE = 0.01

# RFC 7946 3.1.9: cut polygon ``g``, which runs past +180; ``west`` is ``g`` moved 360 degrees west.
# ST_CollectionExtract(..., 3) drops the line/point pieces of a ring that only grazes the seam.
CUT_AT_ANTIMERIDIAN = (
    "ST_CollectionExtract(ST_Union("
    "ST_Intersection({g}, ST_MakeEnvelope(-180.0, -90.0, 180.0, 90.0)), "
    "ST_Intersection({west}, ST_MakeEnvelope(-180.0, -90.0, 180.0, 90.0))"
    "), 3)"
)

REFUSED = (
    "Cannot write a polygon in lon/lat: its ring goes around the world but not around a pole, or "
    "more than once. Keep the data in its projected CRS, or cut the polygon first."
)

#: A ring over this wide is the world's, whose sides may be rounded to a few metres beyond it.
_WORLD = (359.99, 360.001)

_WINDOW = "ST_MakeEnvelope(-180.0, -90.0, 180.0, 90.0)"

# Each step below adds fields to one struct: ``pc`` is a part, ``rg`` a line or ring. They are not
# nested lambdas, which DuckDB plans in time exponential to their depth.

# Never read ``pc`` or ``rg`` inside a vertex or hole lambda, except for one vertex or number: bind it outside
# with ``_let``. Taking a ring out there, as in ``pc['r'][1]``, copies it once for each vertex.

# Fields are read as ``c['x']``, because ``c.x`` is column ``x`` in a file named ``c.parquet``.


@contextmanager
def naming_the_refusal() -> Iterator[None]:
    """Turn the ``error()`` of :func:`reproject_sql` into a GeometryError."""
    try:
        yield
    except (duckdb.Error, OSError) as e:
        if REFUSED in str(e):
            # The line of the message: after it, DuckDB may quote the query.
            raise GeometryError(str(e)[str(e).index(REFUSED) :].splitlines()[0]) from e
        raise


def _let(name: str, value: str, body: str) -> str:
    """``body`` with ``name`` bound to ``value``, evaluated once."""
    return f"list_transform([{value}], lambda {name}: {body})[1]"


def _struct(**fields: str) -> str:
    return "{" + ", ".join(f"'{name}': {value}" for name, value in fields.items()) + "}"


def _chain(name: str, state: str, *steps: dict[str, str]) -> str:
    """The struct ``state`` with the fields of each step added. The steps read it as ``name``."""
    for step in steps:
        added = ", ".join(f"{field} := {value}" for field, value in step.items())
        state = _let(name, state, f"struct_insert({name}, {added})")
    return state


def _vertices(source: str, lonlat: str) -> str:
    """``{s, p}``: the vertices of a path before and after the transform; not led along a pole."""

    def points(geom: str, x: str) -> str:
        return (
            f"list_transform(ST_Dump(ST_Points({geom})), lambda d: {{'x': {x}, "
            "'y': ST_Y(d['geom']), 'z': ST_Z(d['geom']), 'm': ST_M(d['geom'])})"
        )

    lon = "ST_X(d['geom'])"
    on_seam = _ON_SEAM.format(x=lon, y="ST_Y(d['geom'])")
    snapped = f"CASE WHEN {on_seam} THEN 180 * sign({lon}) ELSE {lon} END"
    return _struct(
        s=points(source, lon), p=points(lonlat, snapped), d="[]::INTEGER[]", pole="NULL::INTEGER"
    )


def _unrolled(path: str, source_crs: str, target_crs: str) -> str:
    """``path`` with ``v``: its ``p``, each with ``k``, the turns that make its longitude continuous.
    A step over 90 degrees is followed at its quarters: one through a pole can be a bit under 180.
    """
    along = "rg['s'][i - 1]['{o}'] + t * (rg['s'][i]['{o}'] - rg['s'][i - 1]['{o}']) / 4"
    quarters = (
        f"list_transform([1, 2, 3], lambda t: ST_X(TRY(ST_Transform("
        f"ST_Point({along.format(o='x')}, {along.format(o='y')}), "
        f"{sql_literal(source_crs)}, {sql_literal(target_crs)}))))"
    )
    step = _let(
        "m",
        f"list_concat([rg['p'][i - 1]['x']], {quarters}, [rg['p'][i]['x']])",
        "CASE WHEN list_bool_and(list_transform(m, lambda x: coalesce(isfinite(x), false))) "
        "THEN list_sum(list_transform([1, 2, 3, 4], lambda n: -round((m[n + 1] - m[n]) / 360))) "
        "ELSE -round((m[5] - m[1]) / 360) END",
    )
    led = "if(rg['d'][i] * (rg['p'][i]['x'] - rg['p'][i - 1]['x']) < 0, rg['d'][i], 0)"
    tears = (
        "list_filter(list_transform(list_filter(range(2, len(rg['p']) + 1), "
        "lambda i: abs(rg['p'][i]['x'] - rg['p'][i - 1]['x']) > 90 OR rg['d'][i] <> 0), "
        f"lambda i: {{'i': i, 'k': CASE WHEN rg['d'][i] <> 0 THEN {led} ELSE {step} END}}), "
        "lambda t: t['k'] <> 0)"
    )
    # shortcut: costs vertices times tears; keep a running sum if paths with 10,000s of tears show up.
    vertices = (
        "list_transform(rg['p'], lambda c, i: struct_insert(c, k := coalesce(list_sum("
        "list_transform(list_filter(rg['tears'], lambda t: t['i'] <= i), lambda t: t['k'])), 0)))"
    )
    lons = "list_transform(rg['v'], lambda c: c['x'] + 360 * c['k'])"
    return _chain(
        "rg",
        path,
        {"tears": tears},
        {"v": vertices},
        {
            "lo": f"list_min({lons})",
            "hi": f"list_max({lons})",
            "torn": "rg['pole'] IS NOT NULL OR len(rg['tears']) > 0",
            "turns": "rg['v'][-1]['k']",
        },
    )


def _ccw_sql() -> str:
    """1 if the ring ``rg`` runs counterclockwise in the source CRS, so has its inside on the left."""
    a, b = ("rg['s'][i]", "rg['s'][i + 1]")
    o = "rg['s'][1]"
    area = (
        f"({a}['x'] - {o}['x']) * ({b}['y'] - {o}['y']) - "
        f"({b}['x'] - {o}['x']) * ({a}['y'] - {o}['y'])"
    )
    return f"sign(list_sum(list_transform(range(1, len(rg['s'])), lambda i: {area})))"


def _led_along_poles(path: str, ring: str, poles: tuple, source_crs: str, target_crs: str) -> str:
    """``path`` of the line ``ring``, led along each pole it touches: a pole has no longitude, so
    it becomes two vertices at those of its neighbors. ``d`` is the way between them: 1 is east."""
    if not poles:
        return path
    known = ", ".join(f"{{'x': {x!r}, 'y': {y!r}, 'lat': {lat}}}" for x, y, lat, _ in poles)
    reach = max(pole[3] for pole in poles)
    within = f"ST_DWithin({{}}, ST_Point(o['x'], o['y']), {reach!r})"
    # A ring up to twice as wide might be left without a vertex, so it is not led.
    size = f"greatest(ST_XMax({ring}) - ST_XMin({ring}), ST_YMax({ring}) - ST_YMin({ring}))"
    near = f"list_filter([{known}], lambda o: {within.format(ring)} AND {size} > {2 * reach!r})"

    def pole(geom: str) -> str:
        return f"list_filter(rg['near'], lambda o: {within.format(geom)})[1]"

    at = "ST_Point(rg['s'][{i}]['x'], rg['s'][{i}]['y'])"
    size = "(len(rg['s']) - 1)"
    hit = f"list_transform(range(1, {size} + 1), lambda i: {pole(at.format(i='i'))})"
    kept = (
        f"list_filter(range(1, {size} + 1), lambda i: rg['hit'][i] IS NULL OR "
        f"rg['hit'][(i - 2 + {size}) % {size} + 1]['lat'] IS DISTINCT FROM rg['hit'][i]['lat'])"
    )
    before, after = (
        "rg['i'][(n - 2 + len(rg['i'])) % len(rg['i']) + 1]",
        "rg['i'][n % len(rg['i']) + 1]",
    )
    edge = f"ST_MakeLine({at.format(i='i')}, {at.format(i=after)})"

    def vertex(o: str, lon: str, way: str = "0") -> str:
        x = f"rg['p'][{lon}]['x']"
        if len(poles) == 2:
            # Beside the other pole, which has no longitude either, it is that of the edge between.
            middle = f"ST_Centroid(ST_MakeLine({at.format(i='i')}, {at.format(i=lon)}))"
            moved = f"ST_Transform({middle}, {sql_literal(source_crs)}, {sql_literal(target_crs)})"
            x = f"CASE WHEN rg['hit'][{lon}] IS NULL THEN {x} ELSE coalesce(ST_X(TRY({moved})), {x}) END"
        place = f"struct_update(rg['p'][i], x := {x}, y := {o}['lat']::DOUBLE)"
        return _struct(s="rg['s'][i]", p=place, d=f"({way})::INTEGER")

    def along(o: str, lon: str) -> str:
        way = f"-rg['ccw'] * {o}['lat'] / 90"
        return f"{vertex(o, lon)}, {vertex(o, after, way)}"

    here = _struct(s="rg['s'][i]", p="rg['p'][i]", d="0")
    passed = f"CASE WHEN rg['hit'][{after}] IS NULL THEN {pole(edge)} END"
    through = f"CASE WHEN o IS NULL THEN [{here}] ELSE [{here}, {along('o', 'i')}] END"
    at_pole = _let("o", "rg['hit'][i]", f"[{along('o', before)}]")
    led = (
        f"flatten(list_transform(rg['i'], lambda i, n: CASE WHEN rg['hit'][i] IS NOT NULL "
        f"THEN {at_pole} ELSE {_let('o', passed, through)} END))"
    )
    led = _chain("rg", "rg", {"ccw": _ccw_sql()}, {"hit": hit}, {"i": kept}, {"led": led})
    led = f"{led}['led']"
    fields = {
        o: f"CASE WHEN len(rg['near']) > 0 THEN list_transform(list_append(rg['led'], rg['led'][1]), "
        f"lambda c: c['{o}']) ELSE rg['{o}'] END"
        for o in "spd"
    }
    path = _chain("rg", path, {"near": near})
    path = _chain("rg", path, {"led": f"CASE WHEN len(rg['near']) > 0 THEN {led} END"})
    return _let("rg", path, _struct(**fields, pole="rg['near'][1]['lat']"))


def _closed_along_pole(path: str, poles: tuple) -> str:
    """The unrolled ``path``, closed by an edge along the pole if it goes around one."""
    # Opened at its vertex nearest the pole, a ring has nothing in the way of that edge.
    lats = "list_transform(rg['v'][:-2], lambda c: c['y'] * rg['sign'])"
    north = "list_max(list_transform(rg['v'], lambda c: c['y']))"
    south = "list_min(list_transform(rg['v'], lambda c: c['y']))"
    if len(poles) == 1:
        sign = f"{poles[0][2]} / 90"
    elif poles:
        # East around a pole, with the inside on the left, is around the north one.
        sign = f"rg['turns'] * {_ccw_sql()}"
    else:
        sign = f"CASE WHEN {north} > -({south}) THEN 1 ELSE -1 END"
    near = "true" if poles else f"list_max({lats}) > 89"
    turned = (
        "list_concat(rg['v'][rg['start']:-2], list_transform(rg['v'][:rg['start']], "
        "lambda c: struct_update(c, k := c['k'] + rg['turns'])))"
    )
    vertex = "struct_update(c, y := rg['sign'] * 90)"
    closing = f"list_transform([rg['open'][-1], rg['open'][1]], lambda c: {vertex})"
    lons = "list_transform(rg['v'], lambda c: c['x'] + 360 * c['k'])"
    path = _chain(
        "rg",
        path,
        {"sign": f"CASE WHEN abs(rg['turns']) = 1 THEN ({sign})::DOUBLE END"},
        {
            "start": f"CASE WHEN rg['sign'] IS NOT NULL AND {near} THEN list_position({lats}, list_max({lats})) END"
        },
        {"open": f"CASE WHEN rg['start'] IS NOT NULL THEN {turned} END"},
    )
    path = _let(
        "rg",
        path,
        _struct(
            v=f"CASE WHEN rg['start'] IS NULL THEN rg['v'] "
            f"ELSE list_concat(rg['open'], {closing}, [rg['open'][1]]) END",
            turns="CASE WHEN rg['start'] IS NULL THEN rg['turns'] ELSE 0 END",
            pole="rg['pole'] IS NOT NULL OR rg['start'] IS NOT NULL",
            torn="rg['torn']",
        ),
    )
    return _chain("rg", path, {"lo": f"list_min({lons})", "hi": f"list_max({lons})"})


def _shift_sql(lo: str, base: str = "-180") -> str:
    """The turns to move a path that starts at ``lo`` west, into the turn that begins at ``base``."""
    return f"floor(({lo} - ({base})) / 360)"


def _placed(path: str) -> tuple[dict[str, str], dict[str, str]]:
    """The steps ``shift``, the turns to move ``path`` west to begin in -180 to 180; and before it
    ``slack``, how far beyond that a rounded world-wide path may reach, to be moved back onto it.
    """
    width = f"{path}['hi'] - {path}['lo']"
    slack = f"CASE WHEN {width} BETWEEN {_WORLD[0]} AND {_WORLD[1]} THEN 1e-4 ELSE 0 END"
    return {"slack": slack}, {"shift": _shift_sql(f"{path}['lo']", "-180 - pc['slack']")}


def _wkb_sql(kind: int, body: str) -> str:
    """The geometry of WKB type ``kind`` with the hex ``body`` and the dimensions of the part.
    WKB, because no SQL constructor takes Z or M, and WKT has no NaN.
    """
    dims = " + ".join(
        f"CASE WHEN ST_Has{o}(pc['g']) THEN {flag} ELSE 0 END"
        for o, flag in (("Z", 128), ("M", 64))
    )
    return geom_from_wkb_sql(f"unhex('01{kind:02X}0000' || printf('%02X', {dims}) || {body})")


def _counted_sql(items: str) -> str:
    """The list ``items`` of hex strings as WKB has it, after their number."""
    size = ", ".join(f"(len(u) // {256**i}) % 256" for i in range(4))
    return _let("u", items, f"printf('%02X%02X%02X%02X', {size}) || array_to_string(u, '')")


def _coords_sql(vertices: str, shift: str, clamp: bool = False) -> str:
    """The WKB hex of ``vertices`` moved ``shift`` turns west, and then kept within +/-180."""
    x = "c['x'] + 360 * (c['k'] - moves)"
    if clamp:
        x = f"least(180, greatest(-180, {x}))"

    def point(a: str, b: str) -> str:
        return f"hex({as_wkb_sql(f'ST_Point({a}, {b})')})"

    # The first 5 bytes of the WKB of a point only say that it is one.
    ordinates = (
        point(x, "c['y']")
        + "[11:]"
        + "".join(f" || coalesce({point(o, '0')}[11:26], '')" for o in ("c['z']", "c['m']"))
    )
    return _let("moves", shift, _counted_sql(f"list_transform({vertices}, lambda c: {ordinates})"))


def _valid_sql(geom: str) -> str:
    return _let("w", geom, "CASE WHEN ST_IsValid(w) THEN w ELSE ST_MakeValid(w) END")


def _pieces_sql(cut: str) -> str:
    # GEOS winds a shell clockwise; RFC 7946 and a carried `orientation` want the reverse.
    return f"list_transform(ST_Dump(ST_Reverse({cut})), lambda d: d['geom'])"


def _cut_rings_sql() -> str:
    """The pieces of a polygon that is not at a pole: whole, or cut at the meridian."""

    def moved(extra: int, clamp: bool = False) -> str:
        # A hole goes where its middle is nearest to that of its shell, whose sides may bulge.
        turns = "base + round((q['lo'] + q['hi'] - middle) / 720)"
        ring = _coords_sql("q['v']", f"({turns} + {extra})", clamp)
        rings = f"list_transform(pc['r'], lambda q: {ring})"
        rings = _let("middle", "pc['r'][1]['lo'] + pc['r'][1]['hi']", rings)
        return _wkb_sql(3, _counted_sql(_let("base", "pc['shift']", rings)))

    cut = CUT_AT_ANTIMERIDIAN.format(g=_valid_sql(moved(0)), west=_valid_sql(moved(1)))
    return (
        "CASE WHEN pc['r'][1]['hi'] - 360 * pc['shift'] <= 180 + pc['slack'] "
        f"THEN [{moved(0, clamp=True)}] ELSE {_pieces_sql(cut)} END"
    )


def _laid_rings_sql() -> str:
    """The pieces of a polygon at a pole, or wider than the world. Its rings may span over a turn, so
    each is laid over the world by itself, turn by turn, and then the holes are taken out.
    """
    first, last = _shift_sql("q['lo']"), _shift_sql("q['hi']")
    coords = _coords_sql("q['v']", f"({first} + turn)")
    ring = _valid_sql(_wkb_sql(3, _counted_sql(f"[{coords}]")))
    laid = (
        f"list_reduce(list_transform(range(0, ({last} - {first})::BIGINT + 1), lambda turn: "
        f"ST_CollectionExtract(ST_Intersection({ring}, {_WINDOW}), 3)), "
        "lambda a, b: ST_Union(a, b))"
    )
    holes = _valid_sql("ST_CollectionExtract(ST_Collect(laid[2:]), 3)")
    left = _let(
        "laid",
        f"list_transform(pc['r'], lambda q: {laid})",
        f"CASE WHEN len(laid) = 1 THEN laid[1] ELSE ST_Difference(laid[1], {holes}) END",
    )
    return _pieces_sql(f"ST_CollectionExtract({left}, 3)")


def _polygon_sql(source_crs: str, target_crs: str, refused: str) -> str:
    """The pieces of the polygon ``pc``, whose rings are the paths ``r`` (the shell first)."""
    rings = "list_transform(ST_Dump(ST_Boundary(pc['{g}'])), lambda d: d['geom'])"
    poles = pole_points(source_crs)
    path = _vertices("pc['fr'][j]", "pc['gr'][j]")
    path = _led_along_poles(path, "pc['fr'][j]", poles, source_crs, target_crs)
    path = _closed_along_pole(_unrolled(path, source_crs, target_crs), poles)
    part = _chain(
        "pc",
        "pc",
        {"fr": rings.format(g="f"), "gr": rings.format(g="g")},
        {"r": f"list_transform(range(1, len(pc['gr']) + 1), lambda j: {path})"},
        *_placed("pc['r'][1]"),
    )

    def some(test: str) -> str:
        return f"list_bool_or(list_transform(pc['r'], lambda q: {test}))"

    torn, around = some("q['torn']"), some("q['turns'] <> 0")
    at_pole = some("q['pole']")
    wide = some(f"q['hi'] - q['lo'] > {_WORLD[1]}")
    return _let(
        "pc",
        part,
        f"CASE WHEN NOT {torn} THEN [pc['g']] WHEN {around} THEN [{refused}] "
        f"WHEN {at_pole} OR {wide} THEN {_laid_rings_sql()} ELSE {_cut_rings_sql()} END",
    )


def _line_sql(source_crs: str, target_crs: str) -> str:
    """The pieces of the line ``pc``, whose path is ``q``. Cut by vertex: GEOS would reverse a line
    and split it where it meets itself."""
    a, b = (f"({c}['x'] + 360 * ({c}['k'] - pc['shift']))" for c in ("pc['q']['v'][i - 1]", "c"))
    # The odd multiple of 180 inside the edge that ends at vertex ``i``, if there is one.
    seam = f"(360 * ceil((greatest({a}, {b}) - 180) / 360) - 180)"
    crossing = f"i > 1 AND {seam} > least({a}, {b})"
    share = f"({seam} - {a}) / ({b} - {a})"
    before = "pc['q']['v'][i - 1]"
    between = ", ".join(
        f"'{o}': {before}['{o}'] + {share} * (c['{o}'] - {before}['{o}'])" for o in "yzm"
    )
    # ``e``: the vertices with one more at each crossing, so every edge lies in one turn.
    vertex = f"struct_insert(c, w := {b})"
    edges = (
        f"flatten(list_transform(pc['q']['v'], lambda c, i: CASE WHEN {crossing} THEN "
        f"[{{'x': {seam}, {between}, 'k': pc['shift'], 'w': {seam}}}, {vertex}] "
        f"ELSE [{vertex}] END))"
    )
    turn = "floor((pc['e'][{i}]['w'] + pc['e'][{i} + 1]['w'] + 360) / 720)"
    starts = (
        f"list_filter(range(1, len(pc['e'])), lambda i: i = 1 OR "
        f"{turn.format(i='i')} <> {turn.format(i='(i - 1)')})"
    )
    at = "pc['b'][n]"
    piece = _coords_sql(
        f"pc['e'][{at}:coalesce(pc['b'][n + 1], len(pc['e']))]",
        f"(pc['shift'] + {turn.format(i=at)})",
    )
    pieces = f"list_transform(range(1, len(pc['b']) + 1), lambda n: {_wkb_sql(2, piece)})"
    whole = _wkb_sql(2, _coords_sql("pc['q']['v']", "pc['shift']", clamp=True))
    path = _unrolled(_vertices("pc['f']", "pc['g']"), source_crs, target_crs)
    part = _chain("pc", "pc", {"q": path}, *_placed("pc['q']"), {"e": edges}, {"b": starts})
    return _let(
        "pc",
        part,
        "CASE WHEN NOT pc['q']['torn'] THEN [pc['g']] "
        f"WHEN pc['q']['hi'] - 360 * pc['shift'] <= 180 + pc['slack'] THEN [{whole}] "
        f"ELSE {pieces} END",
    )


@lru_cache(maxsize=64)
def pole_points(source_crs: str) -> tuple[tuple[float, float, int, float], ...]:
    """``(x, y, latitude, reach)`` of the poles that are one point in ``source_crs``, as in a polar one.
    In a cylindrical CRS a pole is a line, whose vertices have real longitudes, or is nowhere."""
    from pyproj import Transformer

    crs = load_crs(source_crs)
    # Its own lon/lat, not that of the Earth, and in its own unit: some count in grads.
    lonlat = crs.geodetic_crs
    degree = radians(1) / lonlat.axis_info[0].unit_conversion_factor
    metre = crs.axis_info[0].unit_conversion_factor
    move = Transformer.from_crs(lonlat, crs, always_xy=True).transform
    found = []
    for pole in (-90, 90):
        at, also = move(0, pole * degree), move(120 * degree, pole * degree)
        # PROJ scatters the pole of an oblique equal-area CRS by up to about 2 m.
        if isfinite(sum(at)) and dist(at, also) * metre < 10:
            found.append((*at, pole, _ON_POLE if dist(at, also) < _ON_POLE else 3 / metre))
    return tuple(found)


def _suspect_sql(lonlat: str) -> str:
    """Whether ``lonlat`` may need mending: it is over 90 degrees wide, or within 11 m of a pole.
    Not when it is infinite, which the caller reports.
    """
    width = f"ST_XMax({lonlat}) - ST_XMin({lonlat})"
    return (
        f"(isfinite({width}) AND ({width} > 90 OR ST_YMax({lonlat}) > 89.9999 "
        f"OR ST_YMin({lonlat}) < -89.9999))"
    )


def _mend_sql(
    source: str, lonlat: str, source_crs: str, target_crs: str, refused: str, flat: str
) -> str:
    """``lonlat`` (``source`` transformed) with torn rings and lines given one sign, or cut."""
    # A polygon without an area leaves nothing to cut. NULL is a refusal.
    kept = (
        "CASE WHEN list_count(cut) = len(cut) AND coalesce(ST_IsEmpty(ST_Collect(cut)), true) "
        f"THEN [{flat}] ELSE cut END"
    )
    mended = (
        "CASE WHEN ST_IsEmpty(pc['g']) OR ST_Dimension(pc['g']) = 0 THEN [pc['g']] "
        f"WHEN ST_Dimension(pc['g']) = 1 THEN {_line_sql(source_crs, target_crs)} "
        f"ELSE {_let('cut', _polygon_sql(source_crs, target_crs, refused), kept)} END"
    )
    single = "ST_GeometryType(io['g'])::VARCHAR IN ('POINT', 'POLYGON', 'LINESTRING')"
    # The source is bound outside every lambda. A list would give both geometries the CRS of one.
    whole = _chain(
        "io",
        _struct(f=source, g=lonlat),
        {"fs": "ST_Dump(io['f'])", "gs": "ST_Dump(io['g'])"},
        {
            "parts": "list_transform(range(1, len(io['gs']) + 1), "
            "lambda n: {'f': io['fs'][n]['geom'], 'g': io['gs'][n]['geom']})"
        },
        {"new": f"flatten(list_transform(io['parts'], lambda pc: {mended}))"},
    )
    return _let(
        "io",
        whole,
        "CASE WHEN list_count(io['new']) < len(io['new']) THEN NULL "
        "WHEN io['new'] = list_transform(io['parts'], lambda pc: pc['g']) THEN io['g'] "
        f"WHEN len(io['new']) = 1 AND {single} THEN io['new'][1] ELSE ST_Collect(io['new']) END",
    )


def reproject_sql(geom: str, source_crs: str, target_crs: str, refused: str = "") -> str:
    """``geom`` moved between two CRSs, whole at the date line when a projection becomes lon/lat.
    For planar edges only. ``refused`` is the SQL for a polygon that has no area or cannot be drawn there."""
    crs = f"{sql_literal(source_crs)}, {sql_literal(target_crs)}"
    moved = f"ST_Transform({geom}, {crs})"
    if not (is_projected(source_crs) and is_geographic(target_crs)):
        return moved
    unit = load_crs(target_crs).axis_info[0].unit_conversion_factor
    if not isclose(unit, radians(1), rel_tol=1e-6):  # a .prj may say "Degree", and round it
        return moved  # In grads the date line is at 200, and such a CRS is far from it.
    flat = refused or "pc['g']"  # as it is, unless the caller has something better
    if not refused:
        where = " || ', ' || ".join(f"ST_{o}(pc['f'])" for o in ("XMin", "YMin", "XMax", "YMax"))
        told = sql_literal(f"{REFUSED} Its bounds in that CRS (xmin, ymin, xmax, ymax): ")
        refused = f"error({told} || {where})::GEOMETRY"
    mended = _mend_sql("g", f"ST_Transform(g, {crs})", source_crs, target_crs, refused, flat)
    shape = geom_from_wkb_sql("from_hex(unnest(string_split($1::VARCHAR, ' ')))")
    # Apart, because its plan takes 0.1 to over 1 second, and few files have a suspect shape.
    repair = f"SELECT {as_wkb_sql(mended)} FROM (SELECT {shape} AS g)"
    whole = _let("io", moved, f"CASE WHEN {_suspect_sql('io')} THEN NULL ELSE io END")
    repaired = geom_from_wkb_sql(map_wkb_sql(as_wkb_sql(geom), repair))
    return f"coalesce({whole}, CASE WHEN {geom} IS NOT NULL THEN {repaired} END)"
