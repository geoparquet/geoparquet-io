"""Tests for gpio process simplify (core/process/simplify.py).

Tests that exercise coarsen skip where the ``simplify`` extra is not installed.
"""

import json
from importlib.util import find_spec
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.process.simplify import (
    simplify_file,
    simplify_table,
)

requires_coarsen = pytest.mark.skipif(
    find_spec("coarsen") is None, reason="requires the simplify extra (coarsen)"
)

TEST_DATA = Path(__file__).parent / "data"


def _shapely():
    return pytest.importorskip("shapely")


def _geo_block(crs=None, **column_extras):
    column = {"encoding": "WKB", "geometry_types": ["Polygon"], **column_extras}
    if crs is not None:
        column["crs"] = crs
    return {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {"geometry": column},
    }


def _wkb_table(geometries, names=None):
    shapely = _shapely()
    wkb = [None if g is None else shapely.to_wkb(g) for g in geometries]
    names = names or [f"f{i}" for i in range(len(geometries))]
    table = pa.table({"name": names, "geometry": pa.array(wkb, type=pa.binary())})
    return table.replace_schema_metadata({b"geo": json.dumps(_geo_block()).encode("utf-8")})


def _strip(geo: dict) -> dict:
    """What simplify strips: the simplified column's stats, through the owner."""
    from geoparquet_io.core.geo_metadata import strip_derived_stats

    return strip_derived_stats({"geo": geo}, columns=["geometry"], recomputed_columns=["geometry"])[
        "geo"
    ]


class TestStripStaleGeometryStats:
    """Simplify strips its column's stats with ``geo_metadata.strip_derived_stats``."""

    def test_drops_geometry_types_and_bbox_keeps_rest(self):
        geo = _geo_block(crs={"id": {"authority": "EPSG", "code": 4326}})
        geo["columns"]["geometry"]["bbox"] = [0, 0, 1, 1]
        geo["columns"]["geometry"]["edges"] = "planar"
        stripped = _strip(geo)
        col = stripped["columns"]["geometry"]
        assert "geometry_types" not in col
        assert "bbox" not in col
        assert col["crs"] == {"id": {"authority": "EPSG", "code": 4326}}
        assert col["edges"] == "planar"
        assert stripped["primary_column"] == "geometry"

    def test_tolerates_malformed_columns(self):
        assert _strip({"columns": None}) == {"columns": None}
        assert _strip({}) == {}

    def test_only_the_named_column_is_stripped(self):
        geo = {
            "columns": {
                "geometry": {"encoding": "WKB", "geometry_types": ["Polygon"]},
                "geom2": {"encoding": "WKB", "geometry_types": ["Point"], "bbox": [0, 0, 1, 1]},
            }
        }
        stripped = _strip(geo)
        assert "geometry_types" not in stripped["columns"]["geometry"]
        assert stripped["columns"]["geom2"]["geometry_types"] == ["Point"]
        assert stripped["columns"]["geom2"]["bbox"] == [0, 0, 1, 1]


class TestValidation:
    """These must fail before coarsen is imported: they run without it."""

    def test_negative_tolerance_raises(self):
        table = pa.table({"geometry": pa.array([b""], type=pa.binary())})
        with pytest.raises(InvalidParameterError, match="tolerance"):
            simplify_table(table, -0.5)

    def test_missing_geometry_column_raises(self):
        table = pa.table({"foo": [1]})
        with pytest.raises(InvalidParameterError, match="geometry"):
            simplify_table(table, 0.1, geometry_column="nope")


@requires_coarsen
class TestSimplifyTable:
    def test_reduces_vertices_and_preserves_attributes(self):
        shapely = _shapely()
        circle = shapely.Point(0, 0).buffer(1, quad_segs=64)  # 257 vertices
        table = _wkb_table([circle], names=["a"])
        result = simplify_table(table, 0.1)
        assert result.num_rows == 1
        assert result.column("name").to_pylist() == ["a"]
        out = shapely.from_wkb(result.column("geometry")[0].as_py())
        assert out.is_valid and not out.is_empty
        assert shapely.get_num_coordinates(out) < shapely.get_num_coordinates(circle)

    def test_zero_tolerance_is_identity(self):
        shapely = _shapely()
        circle = shapely.Point(2, 3).buffer(1, quad_segs=8)
        result = simplify_table(_wkb_table([circle]), 0.0)
        out = shapely.from_wkb(result.column("geometry")[0].as_py())
        assert shapely.equals(out, circle)

    def test_vertex_count_monotone_in_tolerance(self):
        shapely = _shapely()
        circle = shapely.Point(0, 0).buffer(1, quad_segs=64)
        counts = []
        for tol in (0.001, 0.01, 0.1, 0.5):
            result = simplify_table(_wkb_table([circle]), tol)
            out = shapely.from_wkb(result.column("geometry")[0].as_py())
            counts.append(shapely.get_num_coordinates(out))
        assert counts == sorted(counts, reverse=True)

    def test_nulls_preserved(self):
        shapely = _shapely()
        square = shapely.box(0, 0, 1, 1)
        result = simplify_table(_wkb_table([square, None]), 0.1)
        assert result.column("geometry")[1].as_py() is None
        assert result.num_rows == 2

    def test_preserve_topology_keeps_validity(self):
        shapely = _shapely()
        geoms = [shapely.Point(i, 0).buffer(0.6, quad_segs=32) for i in range(5)]
        result = simplify_table(_wkb_table(geoms), 0.5, preserve_topology=True)
        for value in result.column("geometry").to_pylist():
            out = shapely.from_wkb(value)
            assert out.is_valid and not out.is_empty

    def test_strips_stale_stats_from_carried_geo(self):
        shapely = _shapely()
        circle = shapely.Point(0, 0).buffer(1, quad_segs=64)
        table = _wkb_table([circle])
        geo = json.loads(table.schema.metadata[b"geo"])
        geo["columns"]["geometry"]["bbox"] = [-1, -1, 1, 1]
        table = table.replace_schema_metadata({b"geo": json.dumps(geo).encode()})
        result = simplify_table(table, 0.1)
        out_geo = json.loads(result.schema.metadata[b"geo"])
        col = out_geo["columns"]["geometry"]
        assert "bbox" not in col
        assert "geometry_types" not in col


@requires_coarsen
class TestCoverageMode:
    def _jittered_grid(self, n=3):
        """Adjacent unit squares whose shared edges carry extra vertices."""
        shapely = _shapely()
        squares = []
        for i in range(n):
            for j in range(n):
                base = shapely.box(i, j, i + 1, j + 1)
                squares.append(shapely.segmentize(base, 0.25))
        return squares

    def test_preserves_union_and_avoids_overlaps(self):
        shapely = _shapely()
        squares = self._jittered_grid()
        result = simplify_table(_wkb_table(squares), 0.2, coverage=True)
        outs = [shapely.from_wkb(v) for v in result.column("geometry").to_pylist()]
        assert len(outs) == len(squares)
        union = shapely.unary_union(outs)
        assert union.area == pytest.approx(9.0, rel=1e-6)
        for i in range(len(outs)):
            for j in range(i + 1, len(outs)):
                assert outs[i].intersection(outs[j]).area == pytest.approx(0.0, abs=1e-9)


@requires_coarsen
class TestSimplifyFile:
    def test_roundtrip_recomputes_file_stats(self, tmp_path):
        shapely = _shapely()
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        circle = shapely.Point(10, 20).buffer(1, quad_segs=64)
        src = tmp_path / "src.parquet"
        out = tmp_path / "out.parquet"
        write_geoparquet_table(_wkb_table([circle]), str(src))

        simplify_file(str(src), str(out), tolerance=0.1)

        f = pq.ParquetFile(str(out))
        geo = json.loads(f.schema_arrow.metadata[b"geo"])
        col = geo["columns"]["geometry"]
        written = shapely.from_wkb(f.read().column("geometry")[0].as_py())
        assert col["bbox"] == pytest.approx(list(written.bounds))
        assert col["geometry_types"] == ["Polygon"]
        assert shapely.get_num_coordinates(written) < shapely.get_num_coordinates(circle)

    def test_partial_covering_is_not_treated_as_declared(self, tmp_path):
        """Simplify does not rewrite the column of a covering missing ymin/xmax/ymax.

        Such a covering is a dangling reference, not a declaration.
        """
        shapely = _shapely()

        bbox_rows = [{"xmin": -1.0, "ymin": -1.0, "xmax": -1.0, "ymax": -1.0}]
        bbox_type = pa.struct([(n, pa.float64()) for n in ("xmin", "ymin", "xmax", "ymax")])
        geo = _geo_block()
        geo["columns"]["geometry"]["covering"] = {"bbox": {"xmin": ["geometry_bbox", "xmin"]}}
        table = pa.table(
            {
                "geometry": pa.array([shapely.to_wkb(shapely.box(0, 0, 4, 4))], pa.binary()),
                "geometry_bbox": pa.array(bbox_rows, type=bbox_type),
            }
        ).replace_schema_metadata({b"geo": json.dumps(geo).encode("utf-8")})

        result = simplify_table(table, 0.1)
        assert result.column("geometry_bbox").to_pylist() == bbox_rows

    def test_bbox_covering_column_recomputed(self, tmp_path):
        shapely = _shapely()
        src = TEST_DATA / "austria_bbox_covering.parquet"
        out = tmp_path / "out.parquet"
        simplify_file(str(src), str(out), tolerance=50.0)

        result = pq.read_table(str(out))
        geo = json.loads(result.schema.metadata[b"geo"])
        covering = geo["columns"]["geometry"]["covering"]["bbox"]
        assert covering["xmin"] == ["geometry_bbox", "xmin"]
        bboxes = result.column("geometry_bbox").to_pylist()
        geoms = [shapely.from_wkb(v) for v in result.column("geometry").to_pylist()]
        for row, geom in zip(bboxes, geoms, strict=True):
            xmin, ymin, xmax, ymax = geom.bounds
            # The stored box must CONTAIN the geometry (float32 rounds outward)
            # and still sit tight against it.
            assert row["xmin"] <= xmin and row["ymin"] <= ymin
            assert row["xmax"] >= xmax and row["ymax"] >= ymax
            assert row["xmin"] == pytest.approx(xmin, abs=0.1)
            assert row["ymin"] == pytest.approx(ymin, abs=0.1)
            assert row["xmax"] == pytest.approx(xmax, abs=0.1)
            assert row["ymax"] == pytest.approx(ymax, abs=0.1)


class TestCliSimplify:
    """CLI surface: option validation is dependency-free."""

    def _invoke(self, args):
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli

        return CliRunner().invoke(cli, ["process", "simplify", *args])

    def test_requires_tolerance(self, tmp_path):
        result = self._invoke(
            [str(TEST_DATA / "buildings_test.parquet"), str(tmp_path / "o.parquet")]
        )
        assert result.exit_code != 0
        assert "tolerance" in result.output.lower()

    def test_coverage_rejects_preserve_topology_flags(self, tmp_path):
        result = self._invoke(
            [
                str(TEST_DATA / "buildings_test.parquet"),
                str(tmp_path / "o.parquet"),
                "--tolerance",
                "0.1",
                "--coverage",
                "--no-preserve-topology",
            ]
        )
        assert result.exit_code != 0
        assert "preserve-topology" in result.output
        assert "coverage" in result.output

    def test_simplify_boundary_requires_coverage(self, tmp_path):
        result = self._invoke(
            [
                str(TEST_DATA / "buildings_test.parquet"),
                str(tmp_path / "o.parquet"),
                "--tolerance",
                "0.1",
                "--no-simplify-boundary",
            ]
        )
        assert result.exit_code != 0
        assert "simplify-boundary" in result.output
        assert "coverage" in result.output

    def test_missing_coarsen_gives_install_hint(self, tmp_path, monkeypatch):
        import sys as _sys

        monkeypatch.setitem(_sys.modules, "coarsen", None)
        result = self._invoke(
            [
                str(TEST_DATA / "buildings_test.parquet"),
                str(tmp_path / "o.parquet"),
                "--tolerance",
                "0.1",
            ]
        )
        assert result.exit_code != 0
        assert "pip install 'geoparquet-io[simplify]'" in result.output
        assert "Traceback" not in result.output

    @requires_coarsen
    def test_roundtrip(self, tmp_path):
        out = tmp_path / "o.parquet"
        result = self._invoke(
            [
                str(TEST_DATA / "buildings_test.parquet"),
                str(out),
                "--tolerance",
                "0.00001",
            ]
        )
        assert result.exit_code == 0, result.output
        assert pq.ParquetFile(str(out)).metadata.num_rows > 0


@requires_coarsen
class TestSimplifyFileCrs:
    def test_crs_preserved(self, tmp_path):
        src = TEST_DATA / "austria_bbox_covering.parquet"
        in_geo = json.loads(pq.ParquetFile(str(src)).schema_arrow.metadata[b"geo"])
        out = tmp_path / "out.parquet"
        simplify_file(str(src), str(out), tolerance=50.0)
        out_geo = json.loads(pq.ParquetFile(str(out)).schema_arrow.metadata[b"geo"])
        in_crs = in_geo["columns"]["geometry"].get("crs")
        out_crs = out_geo["columns"]["geometry"].get("crs")
        assert out_crs == in_crs
        assert pq.ParquetFile(str(out)).metadata.num_rows == 30


@requires_coarsen
class TestPythonApi:
    def test_ops_simplify(self):
        shapely = _shapely()
        from geoparquet_io.api import ops

        circle = shapely.Point(0, 0).buffer(1, quad_segs=64)
        result = ops.simplify(_wkb_table([circle]), 0.1)
        assert isinstance(result, pa.Table)
        out = shapely.from_wkb(result.column("geometry")[0].as_py())
        assert shapely.get_num_coordinates(out) < shapely.get_num_coordinates(circle)

    def test_table_simplify_chains(self):
        shapely = _shapely()
        from geoparquet_io.api.table import Table

        circle = shapely.Point(0, 0).buffer(1, quad_segs=64)
        result = Table(_wkb_table([circle])).simplify(0.1)
        assert isinstance(result, Table)
        out = shapely.from_wkb(result.to_arrow().column("geometry")[0].as_py())
        assert out.is_valid


@requires_coarsen
class TestMultiGeometryColumns:
    """Simplify must strip/recompute only the simplified column's stats."""

    def _two_geom_file(self, tmp_path):
        shapely = _shapely()
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        g1 = shapely.Point(0, 0).buffer(1, quad_segs=32)
        g2 = shapely.Point(5, 5).buffer(1, quad_segs=32)
        geo = {
            "version": "1.1.0",
            "primary_column": "geometry",
            "columns": {
                "geometry": {"encoding": "WKB"},
                "geom2": {
                    "encoding": "WKB",
                    "geometry_types": ["Polygon"],
                    "bbox": [4.0, 4.0, 6.0, 6.0],
                },
            },
        }
        table = pa.table(
            {
                "geometry": pa.array([shapely.to_wkb(g1)], pa.binary()),
                "geom2": pa.array([shapely.to_wkb(g2)], pa.binary()),
            }
        ).replace_schema_metadata({b"geo": json.dumps(geo).encode()})
        src = tmp_path / "two.parquet"
        write_geoparquet_table(table, str(src))
        return src

    def _geo_of(self, path):
        return json.loads(pq.ParquetFile(str(path)).schema_arrow.metadata[b"geo"])

    def test_secondary_stats_survive_simplifying_primary(self, tmp_path):
        src = self._two_geom_file(tmp_path)
        in_geo = self._geo_of(src)
        out = tmp_path / "out.parquet"
        simplify_file(str(src), str(out), tolerance=0.1)
        out_geo = self._geo_of(out)
        assert (
            out_geo["columns"]["geom2"]["geometry_types"]
            == (in_geo["columns"]["geom2"]["geometry_types"])
        )
        assert out_geo["columns"]["geom2"]["bbox"] == in_geo["columns"]["geom2"]["bbox"]
        assert "geometry_types" in out_geo["columns"]["geometry"]

    def test_simplifying_secondary_keeps_primary_stats(self, tmp_path):
        shapely = _shapely()
        src = self._two_geom_file(tmp_path)
        in_geo = self._geo_of(src)
        out = tmp_path / "out.parquet"
        simplify_file(str(src), str(out), tolerance=0.1, geometry_column="geom2")
        out_geo = self._geo_of(out)
        assert out_geo["primary_column"] == "geometry"
        assert out_geo["columns"]["geometry"]["bbox"] == (in_geo["columns"]["geometry"]["bbox"])
        # the simplified secondary's stats were recomputed, and from fewer vertices
        assert "geometry_types" in out_geo["columns"]["geom2"]
        result = pq.read_table(str(out))
        geom2 = shapely.from_wkb(result.column("geom2")[0].as_py())
        assert shapely.get_num_coordinates(geom2) < 33


class TestCleanErrors:
    """The commonest user errors must not print tracebacks."""

    def test_missing_input_file_cli(self, tmp_path):
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli

        result = CliRunner().invoke(
            cli,
            [
                "process",
                "simplify",
                str(tmp_path / "nope.parquet"),
                str(tmp_path / "o.parquet"),
                "--tolerance",
                "1",
            ],
        )
        assert result.exit_code != 0
        assert "not found" in result.output.lower() or "nope.parquet" in result.output
        assert "Traceback" not in result.output

    @requires_coarsen
    def test_corrupt_wkb_is_a_clean_error(self):
        from geoparquet_io.core.exceptions import GeoParquetError

        table = pa.table({"geometry": pa.array([b"\x00\x00not wkb"], pa.binary())})
        with pytest.raises(GeoParquetError, match="WKB"):
            simplify_table(table, 0.1)


@requires_coarsen
class TestStreamingPlainMode:
    """Plain mode streams: memory is bounded by a row group, not the file.

    Coverage mode needs the whole column (shared edges), so it stays in memory.
    """

    def _many_group_file(self, tmp_path, groups=5, rows_per=200, name="src.parquet"):
        shapely = _shapely()
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        geoms, names = [], []
        for i in range(groups * rows_per):
            geoms.append(shapely.Point(i % 360 - 180, (i * 7) % 140 - 70).buffer(0.4, quad_segs=48))
            names.append(f"f{i}")
        table = _wkb_table(geoms, names=names)
        src = tmp_path / name
        write_geoparquet_table(table, str(src), row_group_rows=rows_per)
        assert pq.ParquetFile(str(src)).metadata.num_row_groups == groups
        return src

    def test_streaming_honours_row_group_size_mb(self, tmp_path, monkeypatch):
        """--row-group-size-mb streams (bounded memory) and sizes the groups by
        the facade's byte resolver on the simplified rows, as in memory."""
        import geoparquet_io.core.process.simplify as simp
        from geoparquet_io.core.parquet_writer import WriteOptions

        src = self._many_group_file(tmp_path, groups=4, rows_per=4096)
        streaming_runs = []
        real_streaming = simp._simplify_file_streaming

        def spy(*args, **kwargs):
            streaming_runs.append(True)
            return real_streaming(*args, **kwargs)

        monkeypatch.setattr(simp, "_simplify_file_streaming", spy)
        out = tmp_path / "out.parquet"
        simplify_file(str(src), str(out), tolerance=0.05, row_group_size_mb=1)
        assert streaming_runs, "--row-group-size-mb fell back to the in-memory path"
        # The same --row-group-size-mb gives the in-memory path's rows per group:
        # both measure the simplified rows through the facade.
        reference = tmp_path / "reference.parquet"
        simp._simplify_file_in_memory(
            str(src),
            str(reference),
            0.05,
            WriteOptions(row_group_size_mb=1),
            coverage=False,
            preserve_topology=True,
            simplify_boundary=True,
            threads=None,
            geometry_column=None,
            drop_empty=False,
            simplify_crs=None,
            verbose=False,
        )
        meta, ref = pq.ParquetFile(str(out)).metadata, pq.ParquetFile(str(reference)).metadata
        assert meta.num_row_groups > 1
        assert [meta.row_group(i).num_rows for i in range(meta.num_row_groups)] == [
            ref.row_group(i).num_rows for i in range(ref.num_row_groups)
        ]

    @pytest.mark.parametrize("tagged", [False, True], ids=["plain", "geopandas"])
    def test_streaming_matches_in_memory_reference(self, tagged, tmp_path, monkeypatch):
        """The streamed file equals simplify_table plus the write funnel, in data and geo metadata.

        A spy confirms the streaming writer ran, since the fallback would pass too.
        """
        import geoparquet_io.core.process.simplify as simp
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        src = self._many_group_file(tmp_path)
        if tagged:  # GeoPandas names the extension type in the Arrow schema of a plain WKB column
            table = pq.read_table(src)
            tag = {"ARROW:extension:name": "geoarrow.wkb", "ARROW:extension:metadata": "{}"}
            fields = [f.with_metadata(tag) if f.name == "geometry" else f for f in table.schema]
            pq.write_table(table.cast(pa.schema(fields, table.schema.metadata)), src)
        streamed = tmp_path / "streamed.parquet"
        streaming_runs = []
        real_streaming = simp._simplify_file_streaming

        def spy(*args, **kwargs):
            streaming_runs.append(True)
            return real_streaming(*args, **kwargs)

        monkeypatch.setattr(simp, "_simplify_file_streaming", spy)
        simplify_file(str(src), str(streamed), tolerance=0.05, row_group_rows=200)
        assert streaming_runs, "expected the streaming writer, got the in-memory fallback"

        reference = tmp_path / "reference.parquet"
        ref_table = simplify_table(pq.read_table(str(src)), 0.05)
        write_geoparquet_table(ref_table, str(reference), row_group_rows=200)

        out_a, out_b = pq.read_table(str(streamed)), pq.read_table(str(reference))
        assert out_a.column("geometry").to_pylist() == out_b.column("geometry").to_pylist()
        assert out_a.column("name").to_pylist() == out_b.column("name").to_pylist()
        geo_a = json.loads(out_a.schema.metadata[b"geo"])
        geo_b = json.loads(out_b.schema.metadata[b"geo"])
        assert geo_a == geo_b
        assert pq.ParquetFile(str(streamed)).metadata.num_row_groups == 5

    def test_covering_column_refreshed_while_streaming(self, tmp_path):
        shapely = _shapely()
        src = TEST_DATA / "austria_bbox_covering.parquet"
        out = tmp_path / "out.parquet"
        simplify_file(str(src), str(out), tolerance=50.0)
        result = pq.read_table(str(out))
        geoms = [shapely.from_wkb(v) for v in result.column("geometry").to_pylist()]
        for row, geom in zip(result.column("geometry_bbox").to_pylist(), geoms, strict=True):
            xmin, ymin, xmax, ymax = geom.bounds
            assert row["xmin"] <= xmin and row["ymax"] >= ymax

    @pytest.mark.parametrize("coverage", [False, True], ids=["streamed", "in-memory"])
    def test_covering_of_a_typed_column_is_refreshed(self, coverage, tmp_path):
        """Moving the type's CRS to the block drops a covering in this field order."""
        import geoarrow.pyarrow as ga

        plain = _wkb_table([_shapely().Point(5.0, 6.0).buffer(1.0)])
        wkb = plain.column("geometry").combine_chunks()
        stale = pa.array([{"xmin": 0.0, "xmax": 0.0, "ymin": 0.0, "ymax": 0.0}])
        table = pa.table(
            {"geometry": ga.wkb().with_crs("EPSG:3857").wrap_array(wkb), "bbox": stale}
        )
        geo = _geo_block()
        geo["columns"]["geometry"]["covering"] = {
            "bbox": {k: ["bbox", k] for k in ("xmin", "ymin", "xmax", "ymax")}
        }
        src, out = str(tmp_path / "in.parquet"), str(tmp_path / "out.parquet")
        pq.write_table(table.replace_schema_metadata({"geo": json.dumps(geo)}), src)
        simplify_file(src, out, 0.0, coverage=coverage, geoparquet_version="1.1")
        box = pq.read_table(out).column("bbox")[0].as_py()
        assert (box["xmin"], box["ymax"]) == pytest.approx((4.0, 7.0), abs=1e-3)

    def test_memory_bounded_by_a_row_group(self, tmp_path):
        """Memory growth while simplifying a 10-group file stays under half the file.

        Measured in a subprocess, because pa.total_allocated_bytes is process-wide.
        """
        import subprocess
        import sys as _sys

        src = self._many_group_file(tmp_path, groups=10, rows_per=400)
        out = tmp_path / "out.parquet"
        probe = f"""
import json
import pyarrow as pa
import pyarrow.parquet as pq
from unittest.mock import patch
import geoparquet_io.core.process.simplify as simp

peaks = []
real = simp._simplify_batch_values if hasattr(simp, "_simplify_batch_values") else None
orig_write = pq.ParquetWriter.write_table
def spy(self, table, **kw):
    peaks.append(pa.total_allocated_bytes())
    return orig_write(self, table, **kw)
pq.ParquetWriter.write_table = spy
baseline = pa.total_allocated_bytes()
simp.simplify_file({str(src)!r}, {str(out)!r}, tolerance=0.05, row_group_rows=400)
growth = max(peaks) - baseline if peaks else -1
one_group = pq.ParquetFile({str(src)!r}).metadata.row_group(0).total_byte_size
print(json.dumps({{"writes": len(peaks), "growth": growth, "one_group": one_group}}))
"""
        measured = subprocess.run(
            [_sys.executable, "-c", probe], capture_output=True, text=True, check=True
        )
        result = json.loads(measured.stdout.strip().splitlines()[-1])
        assert result["writes"] >= 10, "the streaming path never wrote per batch"
        file_bytes = sum(
            pq.ParquetFile(str(src)).metadata.row_group(g).total_byte_size for g in range(10)
        )
        assert result["growth"] < file_bytes // 2, (
            f"growth {result['growth']:,} suggests the whole file was materialized "
            f"(file holds {file_bytes:,} bytes uncompressed)"
        )

    def test_all_empty_geometries_footer_omits_bbox(self, tmp_path):
        """No finite bounds means no bbox key.

        json.dumps would emit a bare Infinity, which strict JSON parsers reject.
        """
        shapely = _shapely()
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        src = tmp_path / "src.parquet"
        write_geoparquet_table(_wkb_table([shapely.Polygon(), shapely.Polygon()]), str(src))
        out = tmp_path / "out.parquet"
        simplify_file(str(src), str(out), tolerance=0.001)

        raw = pq.ParquetFile(str(out)).schema_arrow.metadata[b"geo"]

        def reject_non_finite(name):
            raise AssertionError(f"non-finite literal {name} in the geo footer")

        geo = json.loads(raw, parse_constant=reject_non_finite)
        col = geo["columns"]["geometry"]
        assert "bbox" not in col
        # An EMPTY geometry contributes its type even though it has no bbox.
        assert col["geometry_types"] == ["Polygon"]

    def test_mid_stream_failure_leaves_no_output_file(self, tmp_path, monkeypatch):
        """A failed run must not leave a truncated file or a temp sibling at the destination.

        pyarrow finalizes a readable file even when the loop raises.
        """
        shapely = _shapely()
        import geoparquet_io.core.process.simplify as simp
        from geoparquet_io.core.exceptions import GeoParquetError
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        src = tmp_path / "src.parquet"
        write_geoparquet_table(
            _wkb_table([shapely.box(i, 0, i + 1, 1) for i in range(6)]),
            str(src),
            row_group_rows=2,
        )
        real = simp._simplify_values
        calls = []

        def explode_on_second_batch(values, tolerance, **kwargs):
            calls.append(True)
            if len(calls) == 2:
                raise GeoParquetError("boom")
            return real(values, tolerance, **kwargs)

        monkeypatch.setattr(simp, "_simplify_values", explode_on_second_batch)
        out = tmp_path / "out.parquet"
        with pytest.raises(GeoParquetError, match="boom"):
            simplify_file(str(src), str(out), tolerance=0.1, row_group_rows=2)
        assert not out.exists()
        assert [p.name for p in tmp_path.iterdir() if p.name.startswith("out.parquet")] == []

    def test_output_wkb_parsed_once_per_batch(self, tmp_path, monkeypatch):
        """Footer stats and the covering refresh share one from_wkb per batch."""
        shapely = _shapely()

        import traceback

        src = TEST_DATA / "austria_bbox_covering.parquet"  # 30 rows, declared covering
        out = tmp_path / "out.parquet"
        calls = []
        real = shapely.from_wkb

        def counting(*args, **kwargs):
            caller = traceback.extract_stack()[-2]
            if "geoparquet_io" in caller.filename:  # coarsen parses internally too
                calls.append(caller.name)
            return real(*args, **kwargs)

        monkeypatch.setattr(shapely, "from_wkb", counting)
        simplify_file(str(src), str(out), tolerance=50.0, row_group_rows=10)
        assert calls == ["_simplify_values"] * 3  # one per 10-row batch

    def test_zero_row_file_streams(self, tmp_path):
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        empty = _wkb_table([]).slice(0, 0)
        src = tmp_path / "empty.parquet"
        write_geoparquet_table(empty, str(src))
        out = tmp_path / "out.parquet"
        simplify_file(str(src), str(out), tolerance=0.1)
        assert pq.ParquetFile(str(out)).metadata.num_rows == 0

    def test_native_2_0_input_falls_back_to_in_memory(self, tmp_path):
        """An explicit 2.0 output request takes the in-memory funnel path.

        The streaming writer does not produce native types.
        """
        shapely = _shapely()
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        circle = shapely.Point(1, 2).buffer(1, quad_segs=16)
        table = _wkb_table([circle])
        src = tmp_path / "v11.parquet"
        write_geoparquet_table(table, str(src))
        out = tmp_path / "out.parquet"
        simplify_file(str(src), str(out), tolerance=0.0, geoparquet_version="2.0")
        assert pq.ParquetFile(str(out)).metadata.num_rows == 1


@requires_coarsen
class TestDropEmpty:
    """--drop-empty drops rows whose geometry simplifies to empty; nulls are kept."""

    def _table_with_empty(self):
        shapely = _shapely()
        square = shapely.box(0, 0, 1, 1)
        empty = shapely.Polygon()
        return _wkb_table([square, empty, None], names=["a", "b", "c"])

    def test_default_keeps_empties(self):
        result = simplify_table(self._table_with_empty(), 0.1)
        assert result.num_rows == 3

    def test_drop_empty_removes_only_empties(self):
        shapely = _shapely()
        result = simplify_table(self._table_with_empty(), 0.1, drop_empty=True)
        assert result.column("name").to_pylist() == ["a", "c"]
        assert result.column("geometry")[1].as_py() is None  # null survives
        out = shapely.from_wkb(result.column("geometry")[0].as_py())
        assert not out.is_empty

    def test_streaming_file_honors_drop_empty(self, tmp_path):
        shapely = _shapely()
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        geoms = [shapely.box(i, 0, i + 1, 1) for i in range(6)]
        geoms[2] = shapely.Polygon()  # empty in batch 1
        geoms[5] = shapely.Polygon()  # empty in batch 2
        src = tmp_path / "src.parquet"
        write_geoparquet_table(_wkb_table(geoms), str(src), row_group_rows=3)
        out = tmp_path / "out.parquet"
        simplify_file(str(src), str(out), tolerance=0.1, drop_empty=True)
        assert pq.ParquetFile(str(out)).metadata.num_rows == 4

    def test_cli_flag(self, tmp_path):
        shapely = _shapely()
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        src = tmp_path / "src.parquet"
        write_geoparquet_table(_wkb_table([shapely.box(0, 0, 1, 1), shapely.Polygon()]), str(src))
        out = tmp_path / "out.parquet"
        result = CliRunner().invoke(
            cli,
            ["process", "simplify", str(src), str(out), "--tolerance", "0.1", "--drop-empty"],
        )
        assert result.exit_code == 0, result.output
        assert pq.ParquetFile(str(out)).metadata.num_rows == 1


@requires_coarsen
class TestNative20Input:
    """Simplify accepts native 2.0 inputs, read as geoarrow.wkb columns, and writes 2.0."""

    def _v2_file(self, tmp_path):
        shapely = _shapely()
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        circle = shapely.Point(10, 20).buffer(1, quad_segs=64)
        src = tmp_path / "v2.parquet"
        write_geoparquet_table(_wkb_table([circle]), str(src), geoparquet_version="2.0")
        return src, circle

    def test_simplify_table_accepts_extension_column(self, tmp_path):
        shapely = _shapely()
        src, circle = self._v2_file(tmp_path)
        table = pq.read_table(str(src))
        assert isinstance(table.schema.field("geometry").type, pa.ExtensionType)
        result = simplify_table(table, 0.1)
        out_field = result.schema.field("geometry")
        assert not isinstance(out_field.type, pa.ExtensionType)
        out = shapely.from_wkb(result.column("geometry")[0].as_py())
        assert out.is_valid
        assert shapely.get_num_coordinates(out) < shapely.get_num_coordinates(circle)

    @pytest.mark.parametrize("crs", ["EPSG:5070", "OGC:CRS84"])
    def test_registers_the_geometry_types_itself(self, crs, tmp_path):
        """A file from DuckDB has no Arrow schema, so an unregistered type loses its CRS."""
        import subprocess
        import sys

        import geoarrow.pyarrow as ga

        from geoparquet_io.core.crs_utils import crs_of

        src, out = str(tmp_path / "in.parquet"), str(tmp_path / "out.parquet")
        plain = _wkb_table([_shapely().Point(1.0, 1.0)]).column("geometry").combine_chunks()
        table = pa.table({"geometry": ga.wkb().with_crs(crs).wrap_array(plain)})
        pq.write_table(table, src, store_schema=False)
        code = "import sys; from geoparquet_io.core.process.simplify import simplify_file; "
        code += "simplify_file(*sys.argv[1:], 0)"
        subprocess.run([sys.executable, "-c", code, src, out], check=True)
        named = crs_of(out)
        assert (named["id"]["code"] if named else "default") == (
            5070 if "5070" in crs else "default"
        )
        assert "Geometry" in str(pq.ParquetFile(out).schema.column(0).logical_type)

    def test_file_roundtrip_stays_native_2_0(self, tmp_path):
        shapely = _shapely()
        src, circle = self._v2_file(tmp_path)
        out = tmp_path / "out.parquet"
        simplify_file(str(src), str(out), tolerance=0.1)
        back = pq.read_table(str(out))
        geo = json.loads(back.schema.metadata[b"geo"])
        assert geo["version"].startswith("2.")
        column = back.column("geometry")
        wkb = (
            column.chunk(0).storage[0].as_py()
            if isinstance(column.type, pa.ExtensionType)
            else column[0].as_py()
        )
        out_geom = shapely.from_wkb(wkb)
        assert shapely.get_num_coordinates(out_geom) < shapely.get_num_coordinates(circle)
        assert geo["columns"]["geometry"]["geometry_types"] == ["Polygon"]


class TestOgcWkbExtension:
    """ogc.wkb means WKB bytes exactly like geoarrow.wkb, so simplify must accept it too."""

    class _OgcWkbType(pa.ExtensionType):
        def __init__(self):
            super().__init__(pa.binary(), "ogc.wkb")

        def __arrow_ext_serialize__(self):
            return b""

        @classmethod
        def __arrow_ext_deserialize__(cls, storage_type, serialized):
            return cls()

    def test_registered_ogc_wkb_is_accepted_and_unwrapped(self):
        from geoparquet_io.core.process.simplify import _geometry_column_of, _with_wkb_storage

        ext = self._OgcWkbType()
        pa.register_extension_type(ext)
        try:
            storage = pa.array([b"\x01\x01\x00\x00\x00"], pa.binary())
            table = pa.table({"geometry": pa.ExtensionArray.from_storage(ext, storage)})
            assert _geometry_column_of(table, None) == "geometry"
            unwrapped = _with_wkb_storage(table, "geometry")
            assert unwrapped.schema.field("geometry").type == pa.binary()
            assert unwrapped.column("geometry").to_pylist() == [b"\x01\x01\x00\x00\x00"]
        finally:
            pa.unregister_extension_type("ogc.wkb")

    def test_metadata_only_wkb_carrier_passes_through(self):
        from geoparquet_io.core.process.simplify import _geometry_column_of, _with_wkb_storage

        field = pa.field("geometry", pa.binary(), metadata={b"ARROW:extension:name": b"ogc.wkb"})
        table = pa.table(
            {"geometry": pa.array([b"\x01\x01\x00\x00\x00"], pa.binary())},
            schema=pa.schema([field]),
        )
        assert _geometry_column_of(table, None) == "geometry"
        assert _with_wkb_storage(table, "geometry") is table


class TestUtmEpsg:
    """The auto-utm zone math, with no optional dependency."""

    def test_northern_zone(self):
        from geoparquet_io.core.process.simplify import _utm_epsg

        assert _utm_epsg(105.0, 15.0) == 32648  # Vietnam, zone 48N

    def test_southern_zone(self):
        from geoparquet_io.core.process.simplify import _utm_epsg

        assert _utm_epsg(-58.4, -34.6) == 32721  # Buenos Aires, zone 21S

    def test_edges_clamp(self):
        from geoparquet_io.core.process.simplify import _utm_epsg

        assert _utm_epsg(-180.0, 10.0) == 32601
        assert _utm_epsg(180.0, 10.0) == 32660


@requires_coarsen
class TestSimplifyCrs:
    """--simplify-crs simplifies in a metric CRS, in its units, and projects back."""

    def _degree_circle(self):
        shapely = _shapely()
        # ~1.1 km circle at lon 105 / lat 15 (UTM zone 48N), in degrees
        return shapely.Point(105.0, 15.0).buffer(0.01, quad_segs=64)

    def test_metric_tolerance_via_explicit_crs(self):
        shapely = _shapely()
        circle = self._degree_circle()
        result = simplify_table(_wkb_table([circle]), 50.0, simplify_crs="EPSG:32648")
        out = shapely.from_wkb(result.column("geometry")[0].as_py())
        assert out.is_valid and not out.is_empty
        # 50 m on a ~1.1 km circle: real reduction, but nowhere near collapse
        assert 4 < shapely.get_num_coordinates(out) < shapely.get_num_coordinates(circle)
        # ...and the output is still in degrees at the original location
        xmin, ymin, xmax, ymax = out.bounds
        assert 104.98 < xmin < 105.02 and 14.98 < ymin < 15.02

    def test_zero_tolerance_round_trip_is_noise_only(self):
        shapely = _shapely()
        circle = self._degree_circle()
        result = simplify_table(_wkb_table([circle]), 0.0, simplify_crs="EPSG:32648")
        out = shapely.from_wkb(result.column("geometry")[0].as_py())
        assert shapely.equals_exact(out, circle, tolerance=1e-8)

    def test_auto_utm_matches_explicit_zone(self):
        circle = self._degree_circle()
        explicit = simplify_table(_wkb_table([circle]), 50.0, simplify_crs="EPSG:32648")
        auto = simplify_table(_wkb_table([circle]), 50.0, simplify_crs="auto-utm")
        assert auto.column("geometry").to_pylist() == explicit.column("geometry").to_pylist()

    def test_the_source_crs_can_come_from_the_type_alone(self):
        import geoarrow.pyarrow as ga

        circle = _shapely().Point(500_000.0, 1_600_000.0).buffer(1000.0, quad_segs=48)
        plain = _wkb_table([circle])
        wkb = ga.wkb().with_crs("EPSG:32648").wrap_array(plain.column("geometry").combine_chunks())
        typed = pa.table({"geometry": wkb})
        same = simplify_table(typed, 50.0, simplify_crs="EPSG:32648")
        expected = simplify_table(plain, 50.0)
        assert same.column("geometry").to_pylist() == expected.column("geometry").to_pylist()

    def test_invalid_crs_is_a_clean_error(self):
        with pytest.raises(InvalidParameterError, match="simplify_crs"):
            simplify_table(_wkb_table([self._degree_circle()]), 1.0, simplify_crs="EPSG:999999")

    def test_streaming_file_with_simplify_crs(self, tmp_path):
        shapely = _shapely()
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        circles = [
            shapely.Point(105.0 + i * 0.05, 15.0).buffer(0.01, quad_segs=48) for i in range(6)
        ]
        src = tmp_path / "src.parquet"
        write_geoparquet_table(_wkb_table(circles), str(src), row_group_rows=3)
        out = tmp_path / "out.parquet"
        simplify_file(str(src), str(out), tolerance=50.0, simplify_crs="auto-utm")
        back = pq.read_table(str(out))
        assert back.num_rows == 6
        for i, wkb in enumerate(back.column("geometry").to_pylist()):
            geom = shapely.from_wkb(wkb)
            assert geom.is_valid
            assert shapely.get_num_coordinates(geom) < 49
            assert abs(geom.centroid.x - (105.0 + i * 0.05)) < 0.001

    def test_auto_utm_sample_scans_past_an_all_null_first_batch(self, tmp_path):
        """A first row group of nulls must not demote auto-utm to 'nothing to transform'.

        That would apply the metre tolerance in degrees to every later batch.
        """
        shapely = _shapely()
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        circle = self._degree_circle()
        src = tmp_path / "src.parquet"
        write_geoparquet_table(_wkb_table([None, None, circle, circle]), str(src), row_group_rows=2)
        out = tmp_path / "out.parquet"
        simplify_file(str(src), str(out), tolerance=50.0, simplify_crs="auto-utm")

        back = pq.read_table(str(out)).column("geometry").to_pylist()
        assert back[0] is None and back[1] is None
        for wkb in back[2:]:
            geom = shapely.from_wkb(wkb)
            # 50 m on a ~1.1 km circle: real reduction, nowhere near collapse.
            assert 4 < shapely.get_num_coordinates(geom) < shapely.get_num_coordinates(circle)

    def test_cli_flag(self, tmp_path):
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        src = tmp_path / "src.parquet"
        write_geoparquet_table(_wkb_table([self._degree_circle()]), str(src))
        out = tmp_path / "out.parquet"
        result = CliRunner().invoke(
            cli,
            [
                "process",
                "simplify",
                str(src),
                str(out),
                "--tolerance",
                "50",
                "--simplify-crs",
                "auto-utm",
            ],
        )
        assert result.exit_code == 0, result.output
        assert pq.ParquetFile(str(out)).metadata.num_rows == 1


@requires_coarsen
class TestRefreshMetrics:
    """--refresh-metrics recomputes vecorel metrics:area/perimeter from the simplified geometry."""

    def _file_with_metrics(self, tmp_path):
        shapely = _shapely()
        from geoparquet_io.core.add.geometry_metrics import add_geometry_metrics
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        # ~1 km-scale polygons in degrees near (105, 15)
        geoms = [shapely.Point(105.0 + i * 0.05, 15.0).buffer(0.01, quad_segs=48) for i in range(3)]
        plain = tmp_path / "plain.parquet"
        write_geoparquet_table(_wkb_table(geoms), str(plain))
        src = tmp_path / "with_metrics.parquet"
        add_geometry_metrics(str(plain), str(src))
        return src

    def test_without_flag_metrics_pass_through_stale(self, tmp_path):
        src = self._file_with_metrics(tmp_path)
        before = pq.read_table(str(src)).column("metrics:area").to_pylist()
        out = tmp_path / "out.parquet"
        simplify_file(str(src), str(out), tolerance=50.0, simplify_crs="auto-utm")
        after = pq.read_table(str(out)).column("metrics:area").to_pylist()
        assert after == before  # stale by design without the flag

    def test_refresh_recomputes_from_simplified_geometry(self, tmp_path):
        shapely = _shapely()
        from pyproj import Geod

        src = self._file_with_metrics(tmp_path)
        before = pq.read_table(str(src)).column("metrics:area").to_pylist()
        out = tmp_path / "out.parquet"
        simplify_file(
            str(src),
            str(out),
            tolerance=100.0,
            simplify_crs="auto-utm",
            refresh_metrics=True,
        )
        table = pq.read_table(str(out))
        after = table.column("metrics:area").to_pylist()
        assert after != before
        geod = Geod(ellps="WGS84")
        for area, wkb in zip(after, table.column("geometry").to_pylist(), strict=True):
            geom = shapely.from_wkb(wkb)
            reference = abs(geod.geometry_area_perimeter(geom)[0])
            assert area == pytest.approx(reference, rel=0.005)
        assert "metrics:perimeter" in table.column_names
        assert table.num_rows == 3

    def test_refresh_without_metric_columns_warns_and_succeeds(self, tmp_path):
        shapely = _shapely()
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        src = tmp_path / "src.parquet"
        write_geoparquet_table(_wkb_table([shapely.box(0, 0, 1, 1)]), str(src))
        out = tmp_path / "out.parquet"
        simplify_file(str(src), str(out), tolerance=0.1, refresh_metrics=True)
        table = pq.read_table(str(out))
        assert table.num_rows == 1
        assert "metrics:area" not in table.column_names  # refresh, not add

    def test_cli_flag(self, tmp_path):
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli

        src = self._file_with_metrics(tmp_path)
        out = tmp_path / "out.parquet"
        result = CliRunner().invoke(
            cli,
            [
                "process",
                "simplify",
                str(src),
                str(out),
                "--tolerance",
                "100",
                "--simplify-crs",
                "auto-utm",
                "--refresh-metrics",
            ],
        )
        assert result.exit_code == 0, result.output
        assert "metrics:area" in pq.read_table(str(out)).column_names


class TestGeometryColumnResolution:
    """Dependency-free: these must fail before coarsen is imported."""

    def test_non_binary_column_is_rejected(self):
        table = pa.table({"geometry": pa.array(["POINT (0 0)"])})
        with pytest.raises(InvalidParameterError, match="WKB binary"):
            simplify_table(table, 0.1)

    def test_malformed_covering_declaration_is_tolerated(self):
        from geoparquet_io.core.bbox_structure import bbox_covering_column_for

        assert bbox_covering_column_for({}, "geometry") is None
        assert bbox_covering_column_for({"columns": {"geometry": {}}}, "geometry") is None
        partial = {"columns": {"geometry": {"covering": {"bbox": {"ymin": ["b", "ymin"]}}}}}
        assert bbox_covering_column_for(partial, "geometry") is None
        not_a_list = {"columns": {"geometry": {"covering": {"bbox": {"xmin": "b.xmin"}}}}}
        assert bbox_covering_column_for(not_a_list, "geometry") is None

    def test_non_dict_column_metadata_is_tolerated(self):
        geo = {"columns": {"geometry": "not a dict"}}
        assert _strip(geo) == geo


def _covering_table(geometries, *, bbox_type=pa.float64(), bbox_column="bbox"):
    """A table declaring a bbox covering column, for the refresh path."""
    shapely = _shapely()
    wkb = [shapely.to_wkb(g) for g in geometries]
    bounds = [g.bounds for g in geometries]
    struct = pa.array(
        [dict(zip(("xmin", "ymin", "xmax", "ymax"), b, strict=True)) for b in bounds],
        type=pa.struct([(name, bbox_type) for name in ("xmin", "ymin", "xmax", "ymax")]),
    )
    table = pa.table({"geometry": pa.array(wkb, type=pa.binary()), bbox_column: struct})
    geo = _geo_block()
    geo["columns"]["geometry"]["covering"] = {
        "bbox": {name: [bbox_column, name] for name in ("xmin", "ymin", "xmax", "ymax")}
    }
    return table.replace_schema_metadata({b"geo": json.dumps(geo).encode("utf-8")})


@requires_coarsen
class TestSimplifyTableEdges:
    def test_all_null_geometry_column_passes_through(self):
        """No geometry to hand coarsen, and no carried geo block to strip."""
        table = pa.table({"geometry": pa.array([None, None], type=pa.binary())})
        result = simplify_table(table, 0.1)
        assert result.column("geometry").to_pylist() == [None, None]
        assert not result.schema.metadata

    def test_float64_covering_column_is_refreshed_exactly(self):
        """A float64 covering needs no outward rounding: the box is exact."""
        shapely = _shapely()
        circle = shapely.Point(10, 20).buffer(1, quad_segs=64)
        result = simplify_table(_covering_table([circle]), 0.2)
        geom = shapely.from_wkb(result.column("geometry")[0].as_py())
        row = result.column("bbox")[0].as_py()
        assert (row["xmin"], row["ymin"], row["xmax"], row["ymax"]) == pytest.approx(geom.bounds)

    def test_coverage_mode_warns_about_whole_column_memory(self, monkeypatch, caplog):
        import geoparquet_io.core.process.simplify as simplify_module

        shapely = _shapely()
        monkeypatch.setattr(simplify_module, "_COVERAGE_WARN_ROWS", 0)
        table = _wkb_table([shapely.box(0, 0, 1, 1), shapely.box(1, 0, 2, 1)])
        with caplog.at_level("WARNING"):
            result = simplify_table(table, 0.01, coverage=True)
        assert result.num_rows == 2
        assert "in memory at once" in caplog.text

    def test_collapsed_geometries_are_reported(self, caplog):
        shapely = _shapely()
        sliver = shapely.Polygon([(0, 0), (1, 0), (1, 0.001), (0, 0)])
        with caplog.at_level("WARNING"):
            result = simplify_table(_wkb_table([sliver]), 10.0, preserve_topology=False)
        assert shapely.from_wkb(result.column("geometry")[0].as_py()).is_empty
        assert "collapsed to empty" in caplog.text


@requires_coarsen
class TestStreamingFallbacks:
    """Which write path a file takes, and what the streamed footer says."""

    def _write_plain(self, path, table):
        pq.write_table(table, str(path))
        return str(path)

    def test_large_string_column_falls_back_to_in_memory(self, tmp_path):
        """The funnel normalizes large types; the streaming writer does not."""
        shapely = _shapely()
        table = pa.table(
            {
                "name": pa.array(["a"], type=pa.large_string()),
                "geometry": pa.array([shapely.to_wkb(shapely.box(0, 0, 1, 1))], pa.binary()),
            }
        ).replace_schema_metadata({b"geo": json.dumps(_geo_block()).encode("utf-8")})
        src = self._write_plain(tmp_path / "large.parquet", table)
        out = tmp_path / "out.parquet"
        simplify_file(src, str(out), tolerance=0.0)
        result = pq.read_table(str(out))
        assert result.num_rows == 1
        assert pa.types.is_string(result.schema.field("name").type)

    def test_row_group_size_mb_takes_the_in_memory_path(self, tmp_path):
        """A byte-sized row group target is only the funnel's to resolve."""
        shapely = _shapely()
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        src = tmp_path / "src.parquet"
        write_geoparquet_table(_wkb_table([shapely.Point(1, 2).buffer(1, quad_segs=64)]), str(src))
        out = tmp_path / "out.parquet"
        simplify_file(str(src), str(out), tolerance=0.1, row_group_size_mb=0.5)
        assert pq.ParquetFile(str(out)).metadata.num_rows == 1

    def test_input_without_a_geo_block_still_streams(self, tmp_path):
        """A plain Parquet file with a WKB 'geometry' column gets a geo block."""
        shapely = _shapely()
        table = pa.table(
            {"geometry": pa.array([shapely.to_wkb(shapely.box(0, 0, 2, 2))], pa.binary())}
        )
        src = self._write_plain(tmp_path / "plain.parquet", table)
        out = tmp_path / "out.parquet"
        simplify_file(src, str(out), tolerance=0.0)
        geo = json.loads(pq.ParquetFile(str(out)).schema_arrow.metadata[b"geo"])
        assert geo["primary_column"] == "geometry"
        assert geo["columns"]["geometry"]["geometry_types"] == ["Polygon"]
        assert geo["columns"]["geometry"]["bbox"] == [0.0, 0.0, 2.0, 2.0]

    def test_all_null_geometries_stream_without_stats(self, tmp_path):
        """Nothing valid to measure: the funnel's empty-table behavior stands."""
        table = pa.table({"geometry": pa.array([None, None], type=pa.binary())})
        src = self._write_plain(tmp_path / "nulls.parquet", table)
        out = tmp_path / "out.parquet"
        simplify_file(src, str(out), tolerance=0.1)
        result = pq.read_table(str(out))
        assert result.column("geometry").to_pylist() == [None, None]
        geo = json.loads(result.schema.metadata[b"geo"])
        assert "bbox" not in geo["columns"]["geometry"]

    def test_all_empty_geometries_stream_strict_json(self, tmp_path):
        """The streamed footer omits the bbox key when no bounds are finite."""
        shapely = _shapely()

        table = pa.table(
            {"geometry": pa.array([shapely.to_wkb(shapely.Polygon())], pa.binary())}
        ).replace_schema_metadata({b"geo": json.dumps(_geo_block()).encode("utf-8")})
        src = self._write_plain(tmp_path / "empty.parquet", table)
        out = tmp_path / "out.parquet"
        simplify_file(src, str(out), tolerance=0.1)

        def reject_constant(name):
            raise AssertionError(f"non-finite JSON literal in geo footer: {name}")

        raw = pq.ParquetFile(str(out)).schema_arrow.metadata[b"geo"]
        streamed = json.loads(raw.decode("utf-8"), parse_constant=reject_constant)
        assert "bbox" not in streamed["columns"]["geometry"]

    def test_collapsed_geometries_are_reported_while_streaming(self, tmp_path, caplog):
        shapely = _shapely()
        sliver = shapely.Polygon([(0, 0), (1, 0), (1, 0.001), (0, 0)])
        src = self._write_plain(tmp_path / "sliver.parquet", _wkb_table([sliver]))
        out = tmp_path / "out.parquet"
        with caplog.at_level("WARNING"):
            simplify_file(src, str(out), tolerance=10.0, preserve_topology=False)
        assert "collapsed to empty" in caplog.text


class TestCliSimplifyValueErrors:
    def test_unreadable_input_is_a_clean_message(self, tmp_path):
        """pyarrow raises ArrowInvalid (a ValueError) on a non-Parquet file."""
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli

        src = tmp_path / "not.parquet"
        src.write_bytes(b"this is not a parquet file")
        result = CliRunner().invoke(
            cli,
            [
                "process",
                "simplify",
                str(src),
                str(tmp_path / "o.parquet"),
                "--tolerance",
                "1",
            ],
        )
        assert result.exit_code != 0
        assert "Traceback" not in result.output
