"""A 2.0 write names the primary the input declared, not DuckDB's first column.
DuckDB's V2 writer picks the FIRST geometry column, so gpio patches the footer after the COPY.
"""

import itertools
import json

import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core.derive_geo_from_file import derive_v2_geo_metadata
from geoparquet_io.core.duckdb_utils import get_duckdb_connection, sql_literal, sql_path

_ROWS = 5

_SELECT = f"""
    SELECT i AS id,
      ST_Point(i + 0.5, i + 0.5) AS centroid,
      ST_MakeEnvelope(i, i, i + 1, i + 1) AS geometry
    FROM range({_ROWS}) t(i)
"""


def _geo_entries(path) -> list[dict]:
    """Every ``geo`` entry in the footer, repeats included."""
    con = get_duckdb_connection(load_spatial=False)
    try:
        rows = con.execute(
            f"SELECT key, value FROM parquet_kv_metadata({sql_path(str(path))})"
        ).fetchall()
    finally:
        con.close()
    return [json.loads(bytes(v)) for k, v in rows if bytes(k) == b"geo"]


def _geo(path) -> dict:
    entries = _geo_entries(path)
    assert len(entries) == 1, entries
    return entries[0]


def _declared_block(version: str, encoding: str) -> dict:
    return {
        "version": version,
        "primary_column": "geometry",
        "columns": {
            "geometry": {"encoding": encoding, "geometry_types": ["Polygon"]},
            "centroid": {"encoding": encoding, "geometry_types": ["Point"]},
        },
    }


def _copy(path, select: str, duckdb_version: str, geo: dict) -> None:
    con = get_duckdb_connection(load_spatial=True)
    try:
        con.execute(f"""
            COPY ({select}) TO {sql_path(str(path))} (
              FORMAT PARQUET, GEOPARQUET_VERSION '{duckdb_version}',
              KV_METADATA {{geo: '{json.dumps(geo)}'}}
            )
        """)
    finally:
        con.close()


@pytest.fixture
def v1_input(tmp_path):
    """1.1 WKB input, ``centroid`` before the declared primary ``geometry``."""
    path = tmp_path / "in11.parquet"
    select = (
        "SELECT id, ST_AsWKB(centroid) AS centroid, ST_AsWKB(geometry) AS geometry "
        f"FROM ({_SELECT})"
    )
    _copy(path, select, "NONE", _declared_block("1.1.0", "WKB"))
    assert _geo(path)["primary_column"] == "geometry"
    return path


@pytest.fixture
def v2_input(tmp_path):
    """Native 2.0 input, ``centroid`` before the declared primary ``geometry``."""
    path = tmp_path / "in20.parquet"
    _copy(path, _SELECT, "NONE", _declared_block("2.0.0", "WKB"))
    with pq.ParquetFile(str(path)) as pf:
        assert str(pf.schema.column(1).logical_type).startswith("Geometry")
    assert _geo(path)["primary_column"] == "geometry"
    return path


def _run(*args) -> None:
    result = CliRunner().invoke(cli, [str(a) for a in args])
    assert result.exit_code == 0, result.output


_COMMANDS = {
    "convert": lambda src, dst: ("convert", "geoparquet", src, dst),
    "extract": lambda src, dst: ("extract", "geoparquet", src, dst),
    "sort-column": lambda src, dst: ("sort", "column", src, dst, "id"),
    "sort-hilbert": lambda src, dst: ("sort", "hilbert", src, dst),
}


@pytest.mark.parametrize("command", sorted(_COMMANDS))
@pytest.mark.parametrize("source", ["v1_input", "v2_input"])
def test_a_2_0_write_keeps_the_declared_primary(command, source, request, tmp_path):
    src = request.getfixturevalue(source)
    out = tmp_path / "out.parquet"
    _run(*_COMMANDS[command](src, out), "--geoparquet-version", "2.0")

    geo = _geo(out)
    assert geo["primary_column"] == "geometry"
    # The rest of DuckDB's block survives the correction.
    assert set(geo["columns"]) == {"geometry", "centroid"}
    assert geo["columns"]["geometry"]["geometry_types"] == ["Polygon"]
    assert geo["columns"]["centroid"]["geometry_types"] == ["Point"]


@pytest.mark.parametrize("command", sorted(_COMMANDS))
def test_a_2_0_write_keeps_a_primary_with_an_unusual_name(command, tmp_path):
    """The declared primary wins over a column named ``geometry``, wherever each one stands."""
    src, out = tmp_path / "in.parquet", tmp_path / "out.parquet"
    declared = {**_declared_block("2.0.0", "WKB"), "primary_column": "centroid"}
    _copy(src, f"SELECT id, geometry, centroid FROM ({_SELECT})", "NONE", declared)
    _run(*_COMMANDS[command](src, out))
    assert _geo(out)["primary_column"] == "centroid"


@pytest.mark.parametrize("version", ["1.1", "2.0"])
def test_add_bbox_declares_the_covering_on_the_column_it_measured(version, tmp_path):
    src, out = tmp_path / "in.parquet", tmp_path / "out.parquet"
    declared = {**_declared_block("2.0.0", "WKB"), "primary_column": "centroid"}
    _copy(src, f"SELECT id, geometry, centroid FROM ({_SELECT})", "NONE", declared)
    _run("add", "bbox", src, out, "--geoparquet-version", version)
    columns = _geo(out)["columns"]
    assert [name for name, entry in columns.items() if "covering" in entry] == ["centroid"]
    box = pq.read_table(out).column("bbox")[0].as_py()
    assert box == pytest.approx({"xmin": 0.5, "ymin": 0.5, "xmax": 0.5, "ymax": 0.5})


def test_the_table_api_keeps_the_declared_primary(v2_input, tmp_path):
    import geoparquet_io as gpio

    out = tmp_path / "api.parquet"
    gpio.read(str(v2_input)).write(str(out), geoparquet_version="2.0")
    assert _geo(out)["primary_column"] == "geometry"


@pytest.mark.parametrize("first", ["", "Z", "M", "ZM"], ids=["xy", "z", "m", "zm"])
def test_every_column_is_described_whatever_its_dimensions(first, tmp_path):
    """DuckDB describes the columns without M and leaves out the rest."""
    from pyproj import CRS

    src, out = tmp_path / "in.parquet", tmp_path / "out.parquet"
    con = get_duckdb_connection(load_spatial=True)
    for second, code, g2_leads in itertools.product(["", "Z", "M", "ZM"], [5070, None], [0, 1]):
        case = f"{second or 'XY'}, {code}, {g2_leads}"
        crs = CRS.from_epsg(code).to_json() if code else "srid:0"
        geometry, g2 = (
            f"ST_GeomFromText('POINT {dims} ({' '.join('1234'[: 2 + len(dims)])})')"
            for dims in (first, second)
        )
        columns = [f"{geometry} AS geometry", f"ST_SetCRS({g2}, {sql_literal(crs)}) AS g2"]
        con.execute(
            f"COPY (SELECT {', '.join(columns[::-1] if g2_leads else columns)}) "
            f"TO {sql_path(str(src))} (FORMAT PARQUET, GEOPARQUET_VERSION 'NONE')"
        )
        _run("convert", "geoparquet", src, out, "--overwrite")

        geo = _geo(out)
        types = {name: entry["geometry_types"] for name, entry in geo["columns"].items()}
        expected = {"geometry": [f"Point {first}".strip()], "g2": [f"Point {second}".strip()]}
        assert types == expected, case
        assert geo["primary_column"] == "geometry", case
        assert "crs" not in geo["columns"]["geometry"], case
        declared = geo["columns"]["g2"]["crs"]
        assert (declared and declared["id"]["code"]) == code, case
        _run("check", "spec", out)


def test_a_geometry_inside_a_column_is_not_described(tmp_path):
    """DuckDB gives the inner field an entry of its own, which replaces a column's of that name."""
    from pyproj import CRS

    src, out = tmp_path / "in.parquet", tmp_path / "out.parquet"
    con = get_duckdb_connection(load_spatial=True)
    albers = f"ST_SetCRS(ST_Point(50, 60), {sql_literal(CRS.from_epsg(5070).to_json())})"
    line, point = {"geometry_types": ["LineString"]}, {"geometry_types": ["Point"]}
    expected = {
        "geometry": {"encoding": "WKB", **line, "bbox": [1, 2, 3, 4]},
        "centroid": {"encoding": "WKB", **point, "bbox": [2, 3, 2, 3]},
    }
    for inner in (
        "[ST_Point(50, 60)]",
        "{'s': ST_Point(50, 60)}",
        f"{{'geometry': {albers}}}",
        f"{{'centroid': {albers}}}",
        "{'g': ST_GeomFromText('POINT M (50 60 3)')}",
    ):
        con.execute(
            "COPY (SELECT ST_MakeLine(ST_Point(1, 2), ST_Point(3, 4)) AS geometry, "
            f"ST_Point(2, 3) AS centroid, {inner} AS s) "
            f"TO {sql_path(str(src))} (FORMAT PARQUET, GEOPARQUET_VERSION 'NONE')"
        )
        _run("convert", "geoparquet", src, out, "--overwrite")
        assert _geo(out)["columns"] == expected, inner
        _run("check", "spec", out)


@pytest.mark.parametrize("command", sorted(set(_COMMANDS) - {"convert"}))
def test_a_covering_stays_beside_a_geometry_inside_a_column(command, tmp_path):
    src, out = tmp_path / "in.parquet", tmp_path / "out.parquet"
    box = "{'xmin': x, 'ymin': x, 'xmax': x, 'ymax': x}"
    covering = {"bbox": {k: ["bbox", k] for k in ("xmin", "ymin", "xmax", "ymax")}}
    bounds = [0.5, 0.5, _ROWS - 0.5, _ROWS - 0.5]
    entry = {"encoding": "WKB", "geometry_types": ["Point"], "bbox": bounds, "covering": covering}
    declared = {"version": "2.0.0", "primary_column": "centroid", "columns": {"centroid": entry}}
    select = f"SELECT i AS id, (i + 0.5)::DOUBLE AS x, ST_Point(x, x) AS centroid, {box} AS bbox"
    _copy(src, f"{select}, [ST_Point(i, i)] AS s FROM range({_ROWS}) t(i)", "NONE", declared)
    _run(*_COMMANDS[command](src, out))
    columns = _geo(out)["columns"]
    assert columns == {"centroid": entry}


def test_an_output_with_only_a_nested_geometry_has_no_geo_block(tmp_path):
    src, out = tmp_path / "in.parquet", tmp_path / "out.parquet"
    declared = {**_declared_block("2.0.0", "WKB"), "primary_column": "geometry"}
    declared["columns"].pop("centroid", None)
    _copy(src, f"SELECT id, geometry, [centroid] AS s FROM ({_SELECT})", "NONE", declared)
    _run("extract", "geoparquet", src, out, "--exclude-cols", "geometry")
    assert pq.read_schema(out).names == ["id", "s"]
    assert b"geo" not in (pq.read_metadata(out).metadata or {})


class TestDeriveV2GeoMetadata:
    """The repair's read half: what, if anything, to patch into the footer."""

    @staticmethod
    def _duckdb_block(tmp_path):
        """A file carrying DuckDB's own V2 block, which names ``centroid``."""
        path = tmp_path / "duckdb.parquet"
        con = get_duckdb_connection(load_spatial=True)
        try:
            con.execute(
                f"COPY ({_SELECT}) TO {sql_path(str(path))} "
                "(FORMAT PARQUET, GEOPARQUET_VERSION 'V2')"
            )
        finally:
            con.close()
        # The defect this file exists for: DuckDB picks the first column.
        assert _geo(path)["primary_column"] == "centroid"
        return path

    def test_a_block_naming_another_primary_is_corrected(self, tmp_path):
        path = self._duckdb_block(tmp_path)
        written = _geo(path)

        repaired = derive_v2_geo_metadata(str(path), primary_column="geometry")

        assert repaired == {**written, "primary_column": "geometry"}

    def test_a_block_naming_the_right_primary_needs_nothing(self, tmp_path):
        path = self._duckdb_block(tmp_path)
        assert derive_v2_geo_metadata(str(path), primary_column="centroid") is None

    @pytest.mark.parametrize("primary", [None, "id", "missing"])
    def test_a_primary_the_block_does_not_describe_is_not_forced_in(self, tmp_path, primary):
        path = self._duckdb_block(tmp_path)
        assert derive_v2_geo_metadata(str(path), primary_column=primary) is None


@pytest.mark.parametrize(
    "raw",
    [
        b"not json",
        b"\xff\xfe",
        b"[]",
        json.dumps({"primary_column": "centroid", "columns": ["geometry"]}).encode(),
    ],
    ids=["not-json", "not-utf8", "not-an-object", "columns-not-an-object"],
)
def test_an_unreadable_block_is_left_alone(raw):
    import pyarrow as pa

    from geoparquet_io.core.derive_geo_from_file import _with_primary_column

    schema = pa.schema([("geometry", pa.binary()), ("centroid", pa.binary())])
    assert _with_primary_column(raw, "geometry", schema) is None


@pytest.mark.parametrize("verbose", [False, True], ids=["quiet", "verbose"])
def test_the_correction_is_a_footer_patch(tmp_path, v2_input, verbose):
    """The relabel goes in by ``_patch_footer_file``: no page below the footer moves."""
    from unittest.mock import patch

    from geoparquet_io.core import parquet_footer

    out = tmp_path / "out.parquet"
    with patch.object(
        parquet_footer, "_patch_footer_file", wraps=parquet_footer._patch_footer_file
    ) as patched:
        _run(
            "extract",
            "geoparquet",
            v2_input,
            out,
            "--geoparquet-version",
            "2.0",
            *(["--verbose"] if verbose else []),
        )

    (call,) = patched.call_args_list
    assert json.loads(call.args[1]["geo"])["primary_column"] == "geometry"
    assert _geo(out)["primary_column"] == "geometry"
