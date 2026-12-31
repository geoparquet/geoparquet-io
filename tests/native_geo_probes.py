"""Readers and fixture builders for native-geo-only GeoParquet files.
The ``geo`` block and the Parquet logical type are read separately, so a disagreement shows.
"""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

#: Authority identifiers the fixtures below declare, as PROJJSON ``id`` objects.
EPSG_5070 = {"authority": "EPSG", "code": 5070}
EPSG_3857 = {"authority": "EPSG", "code": 3857}

#: What a CRS reader returns instead of ``None`` when its carrier says nothing, so a missing
#: ``crs`` key cannot be mistaken for a deliberate ``crs: null``.
NO_GEO_KEY = "<no geo key>"
COLUMN_NOT_DESCRIBED = "<column not described>"
NO_NATIVE_GEO_TYPE = "<no native geo type>"
NO_CRS_KEY = "<no crs key -- resolves as OGC:CRS84>"
NO_NATIVE_CRS = "<no crs -- resolves as OGC:CRS84>"
CRS_NULL = "<crs: null -- unknown>"

#: The markers meaning *this carrier is silent*, and *silent means CRS84*.
SILENT_CRS = frozenset({NO_GEO_KEY, COLUMN_NOT_DESCRIBED, NO_NATIVE_GEO_TYPE})
DEFAULTED_CRS = frozenset({NO_CRS_KEY, NO_NATIVE_CRS})


def geo_block(path) -> dict | None:
    """The file-level ``geo`` key, or None when there is none."""
    with pq.ParquetFile(str(path)) as reader:
        metadata = reader.metadata.metadata or {}
    if b"geo" not in metadata:
        return None
    return json.loads(metadata[b"geo"].decode("utf-8"))


def geo_version(path) -> str | None:
    return (geo_block(path) or {}).get("version")


def geo_block_crs_id(path, column: str = "geometry"):
    """One column's CRS as the ``geo`` block states it, and nothing else.
    Returns the PROJJSON ``id`` object, or a marker string (never ``None``) naming why it is absent.
    """
    block = geo_block(path)
    if block is None:
        return NO_GEO_KEY
    col_meta = (block.get("columns") or {}).get(column)
    if col_meta is None:
        return COLUMN_NOT_DESCRIBED
    if "crs" not in col_meta:
        # GeoParquet's default: an absent `crs` means OGC:CRS84.
        return NO_CRS_KEY
    if col_meta["crs"] is None:
        return CRS_NULL
    crs = col_meta["crs"]
    # A text crs is not PROJJSON, so it is its own id.
    return crs if isinstance(crs, str) else crs.get("id")


def logical_geo_types(path) -> dict[str, tuple[str, dict | None]]:
    """``{column: (GEOMETRY|GEOGRAPHY, crs id)}`` from the Parquet schema, not the ``geo`` block."""
    with pq.ParquetFile(str(path)) as reader:
        schema = reader.schema
    native: dict[str, tuple[str, dict | None]] = {}
    for index in range(len(schema)):
        column = schema.column(index)
        described = json.loads(column.logical_type.to_json())
        if described.get("Type") not in ("Geometry", "Geography"):
            continue
        raw_crs = described.get("crs")
        # An unknown CRS is the bare string ``srid:0``, not PROJJSON; it is its own id.
        crs_id = json.loads(raw_crs).get("id") if (raw_crs or "").startswith("{") else raw_crs
        native[column.name] = (described["Type"], crs_id or None)
    return native


def native_geo_edges(path, column: str = "geometry") -> tuple[str | None, str | None]:
    """``(GEOMETRY|GEOGRAPHY, edge type)`` for one column: Parquet logical type, then Arrow field.
    The edge type reads ``None`` unless ``geoarrow.pyarrow`` was imported in this process.
    """
    described = logical_geo_types(path).get(column)
    field = pq.read_schema(str(path)).field(column)
    edges = getattr(field.type, "edge_type", None)
    return (described[0] if described else None, None if edges is None else str(edges))


def logical_crs_id(path, column: str = "geometry"):
    """The CRS inside one column's Parquet logical type, or a reason there is none."""
    described = logical_geo_types(path).get(column)
    if described is None:
        return NO_NATIVE_GEO_TYPE
    return described[1] if described[1] is not None else NO_NATIVE_CRS


def spec_failures(path) -> dict[str, str]:
    """``{check name: message and details}`` for every FAILED check, straight from the validator.
    Uses the defaults of ``gpio check spec``; :func:`spec_problems` goes through the CLI instead.
    """
    from geoparquet_io.core.validate import CheckStatus, validate_geoparquet

    result = validate_geoparquet(str(path))
    return {
        check.name: f"{check.message}: {check.details}"
        for check in result.checks
        if check.status == CheckStatus.FAILED
    }


def spec_report(path) -> dict:
    """``gpio check spec --json`` on one file."""
    from click.testing import CliRunner

    from geoparquet_io.cli.main import cli

    result = CliRunner().invoke(cli, ["check", "spec", "--json", str(path)])
    # `check spec` exits non-zero when the file fails, so only a missing report is an error here.
    # Log lines ahead of the report may contain `{`, so take the first `{` that decodes.
    decoder = json.JSONDecoder()
    for start, char in enumerate(result.output):
        if char != "{":
            continue
        try:
            return decoder.raw_decode(result.output, start)[0]
        except json.JSONDecodeError:
            continue
    raise AssertionError(
        f"`check spec --json` emitted no JSON report for {path} "
        f"(exit {result.exit_code}): {result.output or result.exception!r}"
    )


def spec_problems(path, status: str = "failed") -> list[str]:
    """The messages of every ``check spec`` check with ``status``."""
    return [
        f"{check['name']}: {check['message']}"
        for check in spec_report(path)["checks"]
        if check["status"] == status
    ]


#: 200 small polygons on a grid across the lower 48, as lon/lat degrees. They sit inside
#: EPSG:5070's valid range, so a clean file has zero `check spec` failures.
_CONUS_GRID = """
    SELECT i, -122.0 + (i % 20) * 2.6 AS lon, 26.0 + (i // 20) * 2.1 AS lat
    FROM range(200) t(i)
"""


def conus_wkb(*projections: str) -> list[tuple]:
    """``id``, ``grp`` and one WKB column per projection, over the same 200 cells.
    ``projections`` are SQL expressions over a ``cell`` GEOMETRY in lon/lat.
    """
    from geoparquet_io.core.duckdb_utils import get_duckdb_connection

    con = get_duckdb_connection(load_spatial=True)
    try:
        selected = ", ".join(f"ST_AsWKB({expr})::BLOB" for expr in projections)
        return con.execute(
            f"""
            SELECT i AS id, 'g' || (i % 3) AS grp, {selected}
            FROM (
                SELECT i, ST_MakeEnvelope(lon, lat, lon + 0.4, lat + 0.3) AS cell
                FROM ({_CONUS_GRID})
            )
            ORDER BY i
            """
        ).fetchall()
    finally:
        con.close()


def write_native_geo_only(path, rows, columns, compression="zstd", **write_options) -> Path:
    """Write a native-geo-only file: ``geo`` metadata absent, and the columns' types carrying the CRS.
    ``columns`` maps a name to ``(row index, geoarrow type)``; a type without a CRS gets OGC:CRS84.
    """
    arrays = {
        "id": pa.array([row[0] for row in rows], type=pa.int64()),
        "grp": pa.array([row[1] for row in rows]),
    }
    for name, (index, geo_type) in columns.items():
        if geo_type.crs is None:
            geo_type = geo_type.with_crs("OGC:CRS84")
        arrays[name] = pa.ExtensionArray.from_storage(
            geo_type, pa.array([bytes(row[index]) for row in rows], type=pa.binary())
        )
    pq.write_table(pa.table(arrays), str(path), compression=compression, **write_options)
    return path


def projjson(epsg: int) -> str:
    """Full PROJJSON for an EPSG code; a bare ``{"id": ...}`` stub would fail ``check spec``."""
    from pyproj import CRS

    return json.dumps(CRS.from_epsg(epsg).to_json_dict())
