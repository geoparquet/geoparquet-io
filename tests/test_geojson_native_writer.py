"""DuckDB 2.0's native GeoJSON writer matches the hand-built one, feature by feature.
Options it cannot reproduce (``--pretty``, ``--id-field``, ``--write-bbox``, ...) fall back.
"""

import json
import math
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from geoparquet_io.core import geojson_stream
from geoparquet_io.core.duckdb_utils import duckdb_capabilities, get_duckdb_connection, sql_path
from geoparquet_io.core.exceptions import GeometryError
from geoparquet_io.core.geojson_stream import convert_to_geojson
from tests.test_duckdb_capabilities import pretend_duckdb_capabilities, pretend_duckdb_version

TEST_DATA_DIR = Path(__file__).parent / "data"
REPROJECT_PARQUET = TEST_DATA_DIR / "fields_pgo_5070_snappy.parquet"

NATIVE_AVAILABLE = duckdb_capabilities().native_geojson_writer

requires_native = pytest.mark.skipif(
    not NATIVE_AVAILABLE, reason="needs DuckDB 2.0's native GeoJSON writer"
)


def _write_parquet(path: Path, select_sql: str) -> None:
    """Write a GeoParquet fixture from a SELECT with a GEOMETRY column."""
    con = get_duckdb_connection(load_spatial=True, load_httpfs=False)
    try:
        con.execute(f"COPY ({select_sql}) TO {sql_path(str(path))} (FORMAT PARQUET)")
    finally:
        con.close()


# Fixture shapes: point and polygon geometries, NULL geometries, nested columns, a column named
# ``id`` (which the native writer promotes by default) and non-ASCII strings.
EQUIVALENCE_CASES = {
    "points_mixed_props": """
        SELECT * FROM (VALUES
            (1, 'café ☕', 10.5, true, ST_GeomFromText('POINT(1.23456789123 2.1)')),
            (2, NULL, NULL, NULL, ST_GeomFromText('POINT(-122.419415999 37.774928999)')),
            (3, 'null-geom', 3.0, false, NULL)
        ) AS t(id, name, val, flag, geometry)
    """,
    "polygons_and_lines": """
        SELECT * FROM (VALUES
            ('cw-ring', ST_GeomFromText('POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))')),
            ('multi', ST_GeomFromText(
                'MULTIPOLYGON(((0 0, 1 0, 1 1, 0 0)), ((2 2, 3 2, 3 3, 2 2)))')),
            ('line', ST_GeomFromText('LINESTRING(0 0, 1.123456789 2.987654321)'))
        ) AS t(name, geometry)
    """,
    "nested_list_struct": """
        SELECT * FROM (VALUES
            ([1, 2, 3], {'a': 1, 'b': 'x'}, ST_GeomFromText('POINT(1 2)')),
            (NULL, NULL, ST_GeomFromText('POINT(3 4)')),
            ([], {'a': 7, 'b': '日本'}, ST_GeomFromText('POINT(5 6)'))
        ) AS t(lst, st, geometry)
    """,
    "quoted_column_names": """
        SELECT * FROM (VALUES
            (1, 'x', ST_GeomFromText('POINT(1 2)'))
        ) AS t("qu""ote", "日本", geometry)
    """,
    "invalid_bowtie": """
        SELECT 'bowtie' AS name,
               ST_GeomFromText('POLYGON((0 0, 2 2, 2 0, 0 2, 0 0))') AS geometry
    """,
    "geometry_only": """
        SELECT ST_GeomFromText('POINT(9.99999999 -9.99999999)') AS geometry
    """,
}


def _convert_both(
    parquet: Path, tmp_path: Path, monkeypatch, **kwargs
) -> tuple[dict, dict, int, int]:
    """Convert through the native fast path and the hand-built writer."""
    native_out = tmp_path / "native.geojson"
    legacy_out = tmp_path / "legacy.geojson"

    native_count = convert_to_geojson(str(parquet), str(native_out), **kwargs)

    with pretend_duckdb_capabilities(native_geojson_writer=False):
        legacy_count = convert_to_geojson(str(parquet), str(legacy_out), **kwargs)

    native_fc = json.loads(native_out.read_text(encoding="utf-8"))
    legacy_fc = json.loads(legacy_out.read_text(encoding="utf-8"))
    return native_fc, legacy_fc, native_count, legacy_count


@pytest.fixture
def native_writer_on():
    """The owner reports the native writer present, whatever the installed DuckDB."""
    with pretend_duckdb_capabilities(native_geojson_writer=True):
        yield


def _strict_json(text):
    return json.loads(text, parse_constant=lambda token: pytest.fail(f"not JSON: {token}"))


def _finite(value):
    """What GeoJSON can say of ``value``: a number that is not finite is null."""
    if isinstance(value, dict):
        return {key: _finite(member) for key, member in value.items()}
    if isinstance(value, list):
        return [_finite(member) for member in value]
    return None if isinstance(value, float) and not math.isfinite(value) else value


_NUMBERS = st.none() | st.floats(width=64)
_WORDS = st.sampled_from(["NaN", 'a\\"NaN', "-Infinity", "\\", '"', "x"])


@settings(max_examples=40, deadline=None)
@given(
    rows=st.lists(
        st.fixed_dictionaries(
            {
                "id": _NUMBERS,
                "word": _WORDS,
                "items": st.lists(_NUMBERS, max_size=3),
                "nested": st.fixed_dictionaries({"NaN": _WORDS, "deep": st.lists(_NUMBERS)}),
            }
        ),
        min_size=1,
        max_size=4,
    )
)
@example(
    rows=[{"id": i, "word": "x", "items": [i], "nested": None} for i in (1.0, math.nan)]
)  # Parquet statistics skip the NaN, and DuckDB 2.0 trusted them
@example(rows=[{"id": math.nan, "word": '"NaN', "items": [-math.inf], "nested": None}])
def test_non_finite_numbers_are_null_and_nothing_else_changes(rows, tmp_path_factory):
    """At any depth and from both writers, with strings that spell a number left alone."""
    folder = tmp_path_factory.mktemp("finite")
    schema = pa.schema(
        {
            "id": pa.float64(),
            "word": pa.string(),
            "items": pa.list_(pa.float64()),
            "nested": pa.struct({"NaN": pa.string(), "deep": pa.list_(pa.float64())}),
            "geometry": pa.binary(),
        }
    )
    point = bytes.fromhex("0101000000000000000000F03F0000000000000040")
    table = pa.Table.from_pylist([{**row, "geometry": point} for row in rows], schema)
    pq.write_table(table, folder / "in.parquet")

    convert_to_geojson(str(folder / "in.parquet"), str(folder / "plain.geojson"))
    convert_to_geojson(str(folder / "in.parquet"), str(folder / "id.geojson"), id_field="id")

    expected = [_finite(row) for row in rows]
    for name in ("plain", "id"):
        text = (folder / f"{name}.geojson").read_text(encoding="utf-8")
        features = _strict_json(text)["features"]
        assert [feature["properties"] for feature in features] == expected
    ids = [feature["id"] for feature in features if "id" in feature]
    assert ids == [row["id"] for row in expected if row["id"] is not None]


def test_non_finite_coordinates_and_json_columns_still_give_json(tmp_path, capsys):
    """A NaN Z drops the Z; a coordinate with no place on the map leaves a null geometry."""
    parquet = tmp_path / "coordinates.parquet"
    _write_parquet(
        parquet,
        """
        SELECT * FROM (VALUES
            ('{"a": [NaN, nan, -NaN, inf, -INF, infinity, "NaN", "-inf"]}'::JSON,
             ST_MakeLine(ST_Point3D(1, 2, 'NaN')::GEOMETRY, ST_Point3D(3, 4, 5)::GEOMETRY)),
            ('{"a": -Infinity}'::JSON, ST_MakeLine(ST_Point(0, 0), ST_Point('Infinity', 1))),
            ('{"a": 1e999}'::JSON,  -- JSON, but infinite once Python reads it
             ST_MakeLine([ST_Point('NaN', 1), ST_Point(2, 3), ST_Point(4, 5)]))
        ) AS t(doc, geometry)
        """,
    )
    out = tmp_path / "out.geojson"
    infinite = tmp_path / "infinite.parquet"  # with no declared extent to vouch for the others
    _write_parquet(
        infinite, "SELECT ST_MakeLine(ST_Point(0, 0), ST_Point('Infinity', 1)) AS geometry"
    )
    with pytest.raises(GeometryError, match="infinite.*--keep-crs"):
        convert_to_geojson(str(infinite), str(out))
    options = {"keep_crs": True, "repair_geometry": False}
    convert_to_geojson(str(parquet), str(out), **options)
    convert_to_geojson(str(parquet), rs=False, seq=False, pretty=True, **options)
    pretty = _strict_json(capsys.readouterr().out)["features"]
    convert_to_geojson(str(parquet), rs=False, write_bbox=True, **options)
    streamed = [_strict_json(line) for line in capsys.readouterr().out.splitlines()]

    written = _strict_json(out.read_text(encoding="utf-8"))["features"]
    for first, second, third in (written, pretty, streamed):
        assert first["geometry"] == {"type": "LineString", "coordinates": [[1, 2], [3, 4]]}
        assert first["properties"] == {"doc": {"a": [None] * 6 + ["NaN", "-inf"]}}
        assert second["geometry"] is None
        assert second["properties"] == {"doc": {"a": None}}
        assert third["geometry"] is None
    assert written[2]["properties"] == pretty[2]["properties"] == {"doc": {"a": None}}
    assert [feature.get("bbox") for feature in streamed] == [[1, 2, 3, 4], None, None]


def test_repair_does_not_stop_on_a_coordinate_that_is_not_finite(tmp_path, capsys):
    """GEOS cannot repair these shapes, so they are null and the rows beside them stay."""
    ring = "ST_MakePolygon(ST_MakeLine([ST_Point(0, 0), ST_Point('NaN', 1), ST_Point(4, 5), ST_Point(0, 0)]))"
    bowtie = "ST_GeomFromText('POLYGON((0 0, 2 2, 2 0, 0 2, 0 0))')"
    shapes = [
        "ST_Point('NaN', 1)",
        "ST_Collect([ST_Point(1, 'NaN'), ST_Point(1, 1)])",
        ring,
        bowtie,
    ]
    parquet = tmp_path / "in.parquet"
    rows = " UNION ALL ".join(f"SELECT {i} AS id, {s} AS geometry" for i, s in enumerate(shapes))
    _write_parquet(parquet, rows)
    out = tmp_path / "out.geojson"
    convert_to_geojson(str(parquet), str(out))
    convert_to_geojson(str(parquet), rs=False, write_bbox=True)
    streamed = [_strict_json(line) for line in capsys.readouterr().out.splitlines()]

    for features in (_strict_json(out.read_text(encoding="utf-8"))["features"], streamed):
        types = [(feature["geometry"] or {}).get("type") for feature in features]
        assert types == [None, None, None, "MultiPolygon"]
    assert ["bbox" in feature for feature in streamed] == [False, False, False, True]


class TestVersionGate:
    """The fast path exists only where the COPY format does."""

    @pytest.mark.parametrize(
        ("version", "expected"),
        [
            ("1.5.6", False),
            ("2.0.0", True),
            ("2.1.0-dev123", True),
            ("10.0.0", True),
            ("unknown", False),
        ],
        ids=["v1", "v2", "v2dev", "v10", "unparsable"],
    )
    def test_gate_parses_major_version(self, version, expected):
        with pretend_duckdb_version(version) as caps:
            assert caps.native_geojson_writer is expected

    def test_gate_matches_installed_duckdb(self):
        assert duckdb_capabilities().native_geojson_writer is NATIVE_AVAILABLE

    def test_never_invoked_on_duckdb_1x(self, tmp_path, monkeypatch):
        """On DuckDB 1.x the conversion must run without touching the fast path."""
        if NATIVE_AVAILABLE:
            pytest.skip("gate-off behavior is exercised on the DuckDB 1.5 leg")
        parquet = tmp_path / "in.parquet"
        _write_parquet(parquet, EQUIVALENCE_CASES["points_mixed_props"])

        def _boom(*args, **kwargs):  # pragma: no cover - failure path
            raise AssertionError("native fast path must not run on DuckDB 1.x")

        monkeypatch.setattr(geojson_stream, "_native_feature_collection_to_file", _boom)
        out = tmp_path / "out.geojson"
        count = convert_to_geojson(str(parquet), str(out))
        assert count == 2
        assert json.loads(out.read_text(encoding="utf-8"))["type"] == "FeatureCollection"


@requires_native
class TestNativeEquivalence:
    """Both writers must produce the same parsed FeatureCollection."""

    @pytest.mark.parametrize("case", sorted(EQUIVALENCE_CASES), ids=sorted(EQUIVALENCE_CASES))
    def test_parsed_output_identical(self, tmp_path, monkeypatch, case):
        parquet = tmp_path / "in.parquet"
        _write_parquet(parquet, EQUIVALENCE_CASES[case])
        native_fc, legacy_fc, native_count, legacy_count = _convert_both(
            parquet, tmp_path, monkeypatch
        )
        assert native_count == legacy_count
        assert native_fc == legacy_fc
        assert native_fc["type"] == "FeatureCollection"
        assert len(native_fc["features"]) == native_count

    def test_null_geometry_rows_are_dropped(self, tmp_path, monkeypatch):
        """The fast path keeps the hand-built writer's NULL-geometry filter."""
        parquet = tmp_path / "in.parquet"
        _write_parquet(parquet, EQUIVALENCE_CASES["points_mixed_props"])
        native_fc, _, native_count, _ = _convert_both(parquet, tmp_path, monkeypatch)
        assert native_count == 2
        assert all(f["geometry"] is not None for f in native_fc["features"])

    def test_id_column_stays_in_properties(self, tmp_path, monkeypatch):
        """A column named ``id`` is a property, never promoted to feature id."""
        parquet = tmp_path / "in.parquet"
        _write_parquet(parquet, EQUIVALENCE_CASES["points_mixed_props"])
        native_fc, legacy_fc, _, _ = _convert_both(parquet, tmp_path, monkeypatch)
        for feature in native_fc["features"]:
            assert "id" not in feature
            assert feature["properties"]["id"] in (1, 2)
        assert native_fc == legacy_fc

    @pytest.mark.parametrize("precision", [3, 7], ids=["p3", "p7"])
    def test_precision_equivalence(self, tmp_path, monkeypatch, precision):
        parquet = tmp_path / "in.parquet"
        _write_parquet(parquet, EQUIVALENCE_CASES["geometry_only"])
        native_fc, legacy_fc, _, _ = _convert_both(
            parquet, tmp_path, monkeypatch, precision=precision
        )
        assert native_fc == legacy_fc
        coords = native_fc["features"][0]["geometry"]["coordinates"]
        assert coords == [round(9.99999999, precision), round(-9.99999999, precision)]

    def test_repair_disabled_equivalence(self, tmp_path, monkeypatch):
        parquet = tmp_path / "in.parquet"
        _write_parquet(parquet, EQUIVALENCE_CASES["polygons_and_lines"])
        native_fc, legacy_fc, _, _ = _convert_both(
            parquet, tmp_path, monkeypatch, repair_geometry=False
        )
        assert native_fc == legacy_fc

    def test_repair_disabled_invalid_geometry_errors_identically(self, tmp_path, monkeypatch):
        """Both writers fail the same way on an unrepaired bowtie, with a TopologyException."""
        parquet = tmp_path / "in.parquet"
        _write_parquet(parquet, EQUIVALENCE_CASES["invalid_bowtie"])
        with pytest.raises(duckdb.Error):
            convert_to_geojson(
                str(parquet), str(tmp_path / "native.geojson"), repair_geometry=False
            )
        with (
            pretend_duckdb_capabilities(native_geojson_writer=False),
            pytest.raises(duckdb.Error),
        ):
            convert_to_geojson(
                str(parquet), str(tmp_path / "legacy.geojson"), repair_geometry=False
            )

    def test_reprojection_equivalence(self, tmp_path, monkeypatch):
        """A projected input reprojects to WGS84 identically through both writers."""
        native_fc, legacy_fc, native_count, legacy_count = _convert_both(
            REPROJECT_PARQUET, tmp_path, monkeypatch
        )
        assert native_count == legacy_count > 0
        assert native_fc == legacy_fc
        lon, lat = _first_coordinate(native_fc["features"][0]["geometry"])
        assert -180 <= lon <= 180
        assert -90 <= lat <= 90

    def test_fast_path_is_used_when_eligible(self, tmp_path, monkeypatch):
        parquet = tmp_path / "in.parquet"
        _write_parquet(parquet, EQUIVALENCE_CASES["points_mixed_props"])
        calls = []
        real = geojson_stream._native_feature_collection_to_file

        def _recording(*args, **kwargs):
            calls.append(1)
            return real(*args, **kwargs)

        monkeypatch.setattr(geojson_stream, "_native_feature_collection_to_file", _recording)
        out = tmp_path / "out.geojson"
        convert_to_geojson(str(parquet), str(out))
        assert calls == [1]

    def test_stream_input_equivalence(self, tmp_path, monkeypatch):
        """The Arrow-IPC stdin path takes the same fast path for file output."""
        import pyarrow.parquet as pq

        from geoparquet_io.core import streaming

        parquet = tmp_path / "in.parquet"
        _write_parquet(parquet, EQUIVALENCE_CASES["points_mixed_props"])
        table = pq.read_table(parquet)
        monkeypatch.setattr(streaming, "read_arrow_stream", lambda: table.to_reader())

        native_fc, legacy_fc, native_count, legacy_count = _convert_both(
            Path("-"), tmp_path, monkeypatch
        )
        assert native_count == legacy_count == 2
        assert native_fc == legacy_fc

    def test_zero_feature_collection_equivalence(self, tmp_path, monkeypatch):
        """Every row filtered out still yields the same empty FeatureCollection."""
        import pyarrow.parquet as pq

        from geoparquet_io.core import streaming

        parquet = tmp_path / "in.parquet"
        _write_parquet(parquet, EQUIVALENCE_CASES["points_mixed_props"])
        # Keep only the NULL-geometry row; both writers must drop it.
        table = pq.read_table(parquet).slice(2, 1)
        monkeypatch.setattr(streaming, "read_arrow_stream", lambda: table.to_reader())

        native_fc, legacy_fc, native_count, legacy_count = _convert_both(
            Path("-"), tmp_path, monkeypatch
        )
        assert native_count == legacy_count == 0
        assert native_fc == legacy_fc == {"type": "FeatureCollection", "features": []}

    def test_cli_file_output_uses_fast_path(self, tmp_path, monkeypatch):
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli

        parquet = tmp_path / "in.parquet"
        _write_parquet(parquet, EQUIVALENCE_CASES["points_mixed_props"])
        calls = []
        real = geojson_stream._native_feature_collection_to_file

        def _recording(*args, **kwargs):
            calls.append(1)
            return real(*args, **kwargs)

        monkeypatch.setattr(geojson_stream, "_native_feature_collection_to_file", _recording)
        out = tmp_path / "out.geojson"
        result = CliRunner().invoke(cli, ["convert", "geojson", str(parquet), str(out)])
        assert result.exit_code == 0, result.output
        assert calls == [1]
        assert len(json.loads(out.read_text(encoding="utf-8"))["features"]) == 2


class TestFastPathPlumbing:
    """Version-independent pieces of the fast path, exercised on every DuckDB version."""

    @pytest.fixture
    def con(self):
        con = get_duckdb_connection(load_spatial=True, load_httpfs=False)
        con.execute(
            "CREATE TEMP TABLE t AS SELECT 1 AS id, 'x' AS name, "
            "ST_GeomFromText('POINT(1 2)') AS geometry, "
            "ST_GeomFromText('POINT(3 4)') AS geom2"
        )
        yield con
        con.close()

    @pytest.fixture
    def null_write_scope(self, monkeypatch):
        """Neutralize the write-memory scope so fake connections see only the COPY."""
        from contextlib import contextmanager

        @contextmanager
        def _null(con, memory_limit, verbose, **kwargs):
            yield

        monkeypatch.setattr(geojson_stream, "scoped_write_memory_limit", _null)

    def test_geometry_typed_property_columns(self, con):
        found = geojson_stream._geometry_typed_property_columns(con, "t", ["id", "name", "geom2"])
        assert found == ["geom2"]

    @pytest.mark.usefixtures("native_writer_on")
    def test_maybe_runs_native_writer_when_eligible(self, con, tmp_path, monkeypatch):
        recorded = {}

        def _fake_native(
            _con,
            source_ref,
            geometry_column,
            property_columns,
            output_path,
            precision,
            source_crs,
            repair_geometry,
            verbose=False,
        ):
            # Only a bare token sends the file to the hand-built writer.
            Path(output_path).write_text('{"name": "Infinity Pool"}', encoding="utf-8")
            recorded["args"] = (source_ref, geometry_column, property_columns, precision, verbose)
            return 42

        monkeypatch.setattr(geojson_stream, "_native_feature_collection_to_file", _fake_native)
        count = geojson_stream._maybe_native_feature_collection(
            con,
            "t",
            "geometry",
            ["id", "name"],
            output_path=str(tmp_path / "o.geojson"),
            precision="7",
            write_bbox=False,
            id_field=None,
            description=None,
            pretty=False,
            source_crs=None,
            repair_geometry=True,
            verbose=True,
        )
        assert count == 42
        # The free-form Python API precision is coerced before interpolation,
        # and the caller's verbose flag reaches the write scope.
        assert recorded["args"] == ("t", "geometry", ["id", "name"], 7, True)

    @pytest.mark.usefixtures("native_writer_on")
    def test_maybe_declines_geometry_typed_property(self, con, tmp_path, monkeypatch):
        count = geojson_stream._maybe_native_feature_collection(
            con,
            "t",
            "geometry",
            ["id", "name", "geom2"],
            output_path=str(tmp_path / "o.geojson"),
            precision=7,
            write_bbox=False,
            id_field=None,
            description=None,
            pretty=False,
            source_crs=None,
            repair_geometry=True,
        )
        assert count is None

    @pytest.mark.usefixtures("null_write_scope")
    def test_native_copy_statement_shape(self, tmp_path):
        """The COPY statement pins the semantics the equivalence tests prove."""
        executed = []

        class _Result:
            def fetchone(self):
                return (7,)

        class _Con:
            def execute(self, query):
                executed.append(query)
                return _Result()

        count = geojson_stream._native_feature_collection_to_file(
            _Con(),
            "read_parquet('in.parquet')",
            "geometry",
            ["id", "name"],
            str(tmp_path / "o'brien.geojson"),
            7,
            None,
            True,
        )
        assert count == 7
        (query,) = executed
        assert query.startswith("COPY (SELECT ")
        assert "FORMAT GEOJSON" in query
        # A column named `id` must stay a property, never the feature id.
        assert "ID_COLUMN ''" in query
        assert "GEOMETRY_COLUMN 'geometry'" in query
        # NULL-geometry rows are dropped, like the hand-built writer.
        assert 'WHERE "geometry" IS NOT NULL' in query
        # The shared repair/precision chain feeds the writer.
        assert "ST_ReducePrecision" in query
        # The output path is escaped exactly once, by sql_path.
        assert "o''brien.geojson" in query

    @pytest.mark.usefixtures("null_write_scope")
    def test_native_copy_statement_reprojects(self, tmp_path):
        executed = []

        class _Result:
            def fetchone(self):
                return None

        class _Con:
            def execute(self, query):
                executed.append(query)
                return _Result()

        count = geojson_stream._native_feature_collection_to_file(
            _Con(),
            "read_parquet('in.parquet')",
            "geometry",
            [],
            str(tmp_path / "o.geojson"),
            7,
            "EPSG:5070",
            True,
        )
        assert count == 0
        (query,) = executed
        assert "ST_Transform" in query
        assert "EPSG:5070" in query

    def test_native_copy_runs_inside_write_memory_scope(self, tmp_path, monkeypatch):
        """The COPY is a DuckDB write, so it runs inside scoped_write_memory_limit.
        Without it, DuckDB can raise instead of spilling on a cgroup-limited host.
        """
        from contextlib import contextmanager

        scopes = []
        state = {"active": False}

        @contextmanager
        def _recording(con, memory_limit, verbose, **kwargs):
            state["active"] = True
            try:
                yield
            finally:
                state["active"] = False
                scopes.append((memory_limit, verbose))

        monkeypatch.setattr(geojson_stream, "scoped_write_memory_limit", _recording)
        copies = []

        class _Result:
            def fetchone(self):
                return (1,)

        class _Con:
            def execute(self, query):
                assert state["active"], (
                    "the native GeoJSON COPY ran outside scoped_write_memory_limit"
                )
                copies.append(query)
                return _Result()

        count = geojson_stream._native_feature_collection_to_file(
            _Con(),
            "t",
            "geometry",
            [],
            str(tmp_path / "o.geojson"),
            7,
            None,
            True,
            verbose=True,
        )
        assert count == 1
        assert len(copies) == 1
        assert copies[0].startswith("COPY (")
        # No --write-memory reaches this path, so the ceiling-based default
        # applies, under the caller's verbose flag.
        assert scopes == [(None, True)]

    @pytest.mark.parametrize("exc_name", ["CatalogException", "BinderException"])
    @pytest.mark.usefixtures("null_write_scope")
    def test_unknown_format_refusal_returns_none(self, tmp_path, exc_name):
        """A bind-time refusal of FORMAT GEOJSON signals "not taken", not failure.
        A 2.x version does not prove that this build ships the copy format.
        """

        class _Con:
            def execute(self, query):
                raise getattr(duckdb, exc_name)("Copy Function with name geojson does not exist!")

        count = geojson_stream._native_feature_collection_to_file(
            _Con(),
            "t",
            "geometry",
            [],
            str(tmp_path / "o.geojson"),
            7,
            None,
            True,
        )
        assert count is None

    @pytest.mark.parametrize("exc_name", ["IOException", "InterruptException"])
    @pytest.mark.usefixtures("null_write_scope")
    def test_mid_write_errors_propagate(self, tmp_path, exc_name):
        """Only the unknown-format refusal falls back; a mid-write IO error or
        an interrupt must surface, never be masked by a silent rewrite."""
        # The two caught types must not swallow an interrupt by inheritance.
        assert not issubclass(
            duckdb.InterruptException, (duckdb.CatalogException, duckdb.BinderException)
        )
        exc_type = getattr(duckdb, exc_name)

        class _Con:
            def execute(self, query):
                raise exc_type("boom")

        with pytest.raises(exc_type):
            geojson_stream._native_feature_collection_to_file(
                _Con(),
                "t",
                "geometry",
                [],
                str(tmp_path / "o.geojson"),
                7,
                None,
                True,
            )

    def test_file_call_site_returns_native_count(self, tmp_path, monkeypatch):
        """convert_to_geojson returns the fast path's count from both entry points."""
        parquet = tmp_path / "in.parquet"
        _write_parquet(parquet, EQUIVALENCE_CASES["points_mixed_props"])
        out = tmp_path / "out.geojson"

        def _fake_maybe(*args, **kwargs):
            Path(kwargs["output_path"]).write_text(
                '{"type":"FeatureCollection","features":[]}', encoding="utf-8"
            )
            return 42

        monkeypatch.setattr(geojson_stream, "_maybe_native_feature_collection", _fake_maybe)
        assert convert_to_geojson(str(parquet), str(out)) == 42
        assert out.exists()

    def test_stream_call_site_returns_native_count(self, tmp_path, monkeypatch):
        import pyarrow.parquet as pq

        from geoparquet_io.core import streaming

        parquet = tmp_path / "in.parquet"
        _write_parquet(parquet, EQUIVALENCE_CASES["points_mixed_props"])
        monkeypatch.setattr(
            streaming, "read_arrow_stream", lambda: pq.read_table(parquet).to_reader()
        )

        def _fake_maybe(*args, **kwargs):
            Path(kwargs["output_path"]).write_text(
                '{"type":"FeatureCollection","features":[]}', encoding="utf-8"
            )
            return 42

        monkeypatch.setattr(geojson_stream, "_maybe_native_feature_collection", _fake_maybe)
        out = tmp_path / "out.geojson"
        assert convert_to_geojson("-", str(out)) == 42


class TestFallbacks:
    """Options the native writer cannot match stay on the hand-built writer."""

    @pytest.fixture
    def parquet(self, tmp_path):
        path = tmp_path / "in.parquet"
        _write_parquet(path, EQUIVALENCE_CASES["points_mixed_props"])
        return path

    @pytest.fixture
    def forbid_native(self, monkeypatch):
        def _boom(*args, **kwargs):  # pragma: no cover - failure path
            raise AssertionError("ineligible options must not take the native fast path")

        monkeypatch.setattr(geojson_stream, "_native_feature_collection_to_file", _boom)

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"pretty": True},
            {"description": "a note"},
            {"id_field": "id"},
            {"write_bbox": True},
        ],
        ids=["pretty", "description", "id_field", "write_bbox"],
    )
    @pytest.mark.usefixtures("forbid_native")
    def test_option_falls_back(self, parquet, tmp_path, kwargs):
        out = tmp_path / "out.geojson"
        count = convert_to_geojson(str(parquet), str(out), **kwargs)
        assert count == 2
        fc = json.loads(out.read_text(encoding="utf-8"))
        assert len(fc["features"]) == 2

    @pytest.mark.usefixtures("forbid_native")
    def test_id_field_keeps_hand_built_semantics(self, parquet, tmp_path):
        """``--id-field`` keeps the column in properties and omits NULL ids."""
        out = tmp_path / "out.geojson"
        convert_to_geojson(str(parquet), str(out), id_field="name")
        features = json.loads(out.read_text(encoding="utf-8"))["features"]
        assert features[0]["id"] == "café ☕"
        assert features[0]["properties"]["name"] == "café ☕"
        assert "id" not in features[1]

    @pytest.mark.usefixtures("forbid_native")
    def test_second_geometry_column_falls_back(self, tmp_path):
        """The writers disagree on geometry-typed properties (WKT vs nested JSON)."""
        parquet = tmp_path / "two_geoms.parquet"
        _write_parquet(
            parquet,
            "SELECT 1 AS k, ST_GeomFromText('POINT(1 2)') AS geometry, "
            "ST_GeomFromText('POINT(3 4)') AS geom2",
        )
        out = tmp_path / "out.geojson"
        count = convert_to_geojson(str(parquet), str(out))
        assert count == 1
        feature = json.loads(out.read_text(encoding="utf-8"))["features"][0]
        assert isinstance(feature["properties"]["geom2"], str)
        assert feature["properties"]["geom2"].startswith("POINT")

    @pytest.mark.usefixtures("native_writer_on")
    def test_missing_copy_format_falls_back_to_hand_built(self, parquet, tmp_path, monkeypatch):
        """A 2.x library whose engine lacks FORMAT GEOJSON converts via the hand-built writer."""
        real = geojson_stream._native_feature_collection_to_file

        class _CopyRefusingCon:
            """Delegate everything, but refuse the COPY the way a formatless engine does."""

            def __init__(self, con):
                self._con = con

            def execute(self, query, *args, **kwargs):
                if query.lstrip().upper().startswith("COPY"):
                    raise duckdb.CatalogException("Copy Function with name geojson does not exist!")
                return self._con.execute(query, *args, **kwargs)

            def __getattr__(self, name):
                return getattr(self._con, name)

        def _refusing(con, *args, **kwargs):
            return real(_CopyRefusingCon(con), *args, **kwargs)

        monkeypatch.setattr(geojson_stream, "_native_feature_collection_to_file", _refusing)
        out = tmp_path / "out.geojson"
        count = convert_to_geojson(str(parquet), str(out))
        assert count == 2
        fc = json.loads(out.read_text(encoding="utf-8"))
        assert fc["type"] == "FeatureCollection"
        assert len(fc["features"]) == 2

    @pytest.mark.usefixtures("forbid_native")
    def test_stdout_streaming_never_uses_native_writer(self, parquet, capsys):
        """The tippecanoe RS stream stays on the hand-built writer."""
        count = convert_to_geojson(str(parquet), None, rs=True)
        assert count == 2
        captured = capsys.readouterr()
        assert captured.out.count(geojson_stream.RS) == 2


def _first_coordinate(geometry: dict) -> tuple[float, float]:
    coords = geometry["coordinates"]
    while isinstance(coords[0], list):
        coords = coords[0]
    return coords[0], coords[1]
