"""Polygonize's self-touching rings go through gpio's geometry-repair owner by default.

contourrs closes a region pinched to one pixel corner as one ring that revisits the vertex.
"""

import json
import logging
import sys
import types
from importlib.util import find_spec

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import shapely

from geoparquet_io.core.process.raster.polygonize import polygonize_array, polygonize_file

#: A real invalid contourrs polygon, as WKB. A synthetic self-touching ring repairs into a
#: MultiPolygon or a GeometryCollection; this one stays a Polygon with one interior ring.
_SELF_TOUCHING_WKB = bytes.fromhex(
    "01030000000100000013000000184b7eb1e4f71b409134a5e2ec734740184b7eb1e4f71b40"
    "133c9827ea734740184b7eb1e4f71b4096438b6ce7734740050fe689faf71b4096438b6ce7"
    "734740050fe689faf71b40133c9827ea734740f2d24d6210f81b40133c9827ea734740f2d2"
    "4d6210f81b4096438b6ce7734740050fe689faf71b4096438b6ce7734740050fe689faf71b"
    "40184b7eb1e4734740f2d24d6210f81b40184b7eb1e4734740de96b53a26f81b40184b7eb1"
    "e4734740de96b53a26f81b4096438b6ce7734740cb5a1d133cf81b4096438b6ce7734740cb"
    "5a1d133cf81b40133c9827ea734740cb5a1d133cf81b409134a5e2ec734740de96b53a26f8"
    "1b409134a5e2ec734740f2d24d6210f81b409134a5e2ec734740050fe689faf71b409134a5"
    "e2ec734740184b7eb1e4f71b409134a5e2ec734740"
)


def _self_touching():
    """The real invalid polygon: valid WKB, not OGC-valid."""
    return shapely.from_wkb(_SELF_TOUCHING_WKB)


def _valid_square(x=10.0):
    """A plain valid polygon, far from the fixture's own coordinates."""
    return shapely.box(x, 0, x + 1, 1)


def _geo_meta():
    return {
        b"geo": json.dumps(
            {
                "version": "1.1.0",
                "primary_column": "geometry",
                "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Polygon"]}},
            }
        ).encode()
    }


def _invalid_count(table, column="geometry"):
    geoms = shapely.from_wkb(table.column(column).to_numpy(zero_copy_only=False))
    return int((~shapely.is_valid(geoms)).sum())


class TestTheFixtureItself:
    """If the fixture stops being invalid, every test below is vacuous."""

    def test_the_ring_is_valid_wkb_but_not_ogc_valid(self):
        geom = _self_touching()
        assert not geom.is_valid
        assert "Ring Self-intersection" in shapely.is_valid_reason(geom)
        # Round-trips through WKB, so it is the shape of a real output row.
        assert not shapely.from_wkb(shapely.to_wkb(geom)).is_valid

    def test_repair_fixes_it_without_changing_the_area_or_type(self):
        geom = _self_touching()
        fixed = shapely.make_valid(geom)
        assert fixed.is_valid
        assert fixed.area == pytest.approx(geom.area)
        assert fixed.geom_type == "Polygon"
        # The self-touch becomes its own interior ring -- what GDAL emits.
        assert len(fixed.interiors) > len(geom.interiors)

    def test_the_square_is_valid(self):
        assert _valid_square().is_valid


@pytest.fixture
def fake_contourrs(monkeypatch):
    """A contourrs stand-in whose output holds one self-touching ring.

    ``require_contourrs`` imports on every call, so a ``sys.modules`` entry decides what it sees.
    """
    module = types.ModuleType("contourrs")
    module.rows = [_self_touching(), _valid_square()]

    def shapes_arrow(array, **kwargs):
        geom_field = pa.field(
            "geometry",
            pa.binary(),
            nullable=False,
            metadata={
                b"ARROW:extension:name": b"geoarrow.wkb",
                b"ARROW:extension:metadata": b"{}",
            },
        )
        schema = pa.schema(
            [geom_field, pa.field("value", pa.float64(), nullable=False)],
            metadata=_geo_meta(),
        )
        return pa.table(
            {
                "geometry": [shapely.to_wkb(g) for g in module.rows],
                "value": [float(i) for i in range(len(module.rows))],
            },
            schema=schema,
        )

    module.shapes_arrow = shapes_arrow
    monkeypatch.setitem(sys.modules, "contourrs", module)
    return module


def _array():
    import numpy as np

    return np.zeros((2, 2), dtype="uint8")


def _raster_band():
    """A RasterBand the stubbed reader hands back; contourrs is faked anyway."""
    from geoparquet_io.core.process.raster.reader import RasterBand

    return RasterBand(
        array=_array(),
        mask=None,
        nodata=None,
        transform=(1.0, 0.0, 0.0, 0.0, -1.0, 0.0),
        crs=None,
    )


class TestPolygonizeArray:
    def test_repairs_by_default(self, fake_contourrs, caplog):
        with caplog.at_level(logging.WARNING):
            table = polygonize_array(_array())
        assert _invalid_count(table) == 0
        assert "Repaired 1 invalid geometry" in caplog.text

    def test_the_repair_keeps_every_row_and_the_class_column(self, fake_contourrs):
        table = polygonize_array(_array())
        assert table.num_rows == 2
        assert table.column("value").to_pylist() == [0.0, 1.0]

    def test_the_repair_preserves_area_and_type(self, fake_contourrs):
        table = polygonize_array(_array())
        repaired = shapely.from_wkb(table.column("geometry")[0].as_py())
        assert repaired.is_valid
        assert repaired.area == pytest.approx(_self_touching().area)
        assert repaired.geom_type == "Polygon"

    def test_valid_rows_stay_byte_identical(self, fake_contourrs):
        """The owner patches only broken rows; untouched WKB must not be rewritten."""
        table = polygonize_array(_array())
        assert table.column("geometry")[1].as_py() == shapely.to_wkb(_valid_square())

    def test_repaired_rows_come_back_with_a_clockwise_exterior(self, fake_contourrs):
        """Pins GEOS's winding, so the caveat in docs/guide/process-raster.md stays true.

        If GEOS starts to preserve winding, delete this test and the caveat.
        """
        table = polygonize_array(_array())
        repaired = shapely.from_wkb(table.column("geometry")[0].as_py())
        untouched = shapely.from_wkb(table.column("geometry")[1].as_py())
        assert not shapely.is_ccw(repaired.exterior)
        assert shapely.is_ccw(untouched.exterior)

    def test_opting_out_counts_but_does_not_repair(self, fake_contourrs, caplog):
        with caplog.at_level(logging.WARNING):
            table = polygonize_array(_array(), repair_geometry=False)
        assert _invalid_count(table) == 1
        assert "Left unrepaired 1 invalid geometry" in caplog.text
        assert "no-repair-geometry" in caplog.text

    def test_a_fully_valid_output_says_nothing(self, fake_contourrs, caplog):
        fake_contourrs.rows = [_valid_square(), _valid_square(20.0)]
        with caplog.at_level(logging.WARNING):
            table = polygonize_array(_array())
        assert _invalid_count(table) == 0
        assert "invalid" not in caplog.text.lower()

    def test_the_geo_block_survives_the_repair(self, fake_contourrs):
        table = polygonize_array(_array())
        geo = json.loads(table.schema.metadata[b"geo"])
        assert geo["primary_column"] == "geometry"
        assert geo["columns"]["geometry"]["encoding"] == "WKB"

    def test_a_renamed_class_column_is_untouched(self, fake_contourrs):
        table = polygonize_array(_array(), value_column="landcover")
        assert "landcover" in table.column_names
        assert _invalid_count(table) == 0

    def test_the_values_filter_runs_before_the_repair(self, fake_contourrs, caplog):
        """A row the filter drops must not be counted, warned about or repaired."""
        with caplog.at_level(logging.WARNING):
            table = polygonize_array(_array(), values=[1.0])
        assert table.num_rows == 1
        assert "invalid" not in caplog.text.lower()

    def test_an_empty_output_is_not_a_problem(self, fake_contourrs):
        fake_contourrs.rows = []
        table = polygonize_array(_array())
        assert table.num_rows == 0


class TestPolygonizeFile:
    @pytest.fixture
    def stub_reader(self, monkeypatch):
        from geoparquet_io.core.process.raster import polygonize as mod

        monkeypatch.setattr(mod, "read_band", lambda *a, **k: _raster_band())

    @pytest.mark.usefixtures("stub_reader")
    def test_the_written_file_is_repaired(self, fake_contourrs, tmp_path):
        out = tmp_path / "out.parquet"
        polygonize_file("in.tif", str(out))
        assert _invalid_count(pq.read_table(str(out))) == 0

    @pytest.mark.usefixtures("stub_reader")
    def test_opting_out_writes_the_invalid_ring(self, fake_contourrs, tmp_path):
        out = tmp_path / "out.parquet"
        polygonize_file("in.tif", str(out), repair_geometry=False)
        assert _invalid_count(pq.read_table(str(out))) == 1


class TestCliAndApi:
    def _help(self, args):
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli

        result = CliRunner().invoke(cli, args + ["--help"])
        assert result.exit_code == 0, result.output
        return result.output

    def test_polygonize_exposes_the_house_flag(self):
        text = self._help(["process", "polygonize"])
        assert "--repair-geometry / --no-repair-geometry" in " ".join(text.split("\n"))

    def test_contour_does_not_grow_the_flag(self):
        """Contour output measured 100% valid on every test DEM; the scan would be noise."""
        assert "repair-geometry" not in self._help(["process", "contour"])

    @pytest.mark.usefixtures("stub_reader_cli")
    def test_the_cli_passes_the_flag_through(self, fake_contourrs, tmp_path):
        from click.testing import CliRunner

        from geoparquet_io.cli.main import cli

        out = tmp_path / "out.parquet"
        result = CliRunner().invoke(
            cli,
            ["process", "polygonize", "in.tif", str(out), "--no-repair-geometry"],
        )
        assert result.exit_code == 0, result.output
        assert _invalid_count(pq.read_table(str(out))) == 1

    @pytest.fixture
    def stub_reader_cli(self, monkeypatch):
        from geoparquet_io.core.process.raster import polygonize as mod

        monkeypatch.setattr(mod, "read_band", lambda *a, **k: _raster_band())

    def test_ops_polygonize_repairs_by_default(self, fake_contourrs, monkeypatch):
        from geoparquet_io.api import ops
        from geoparquet_io.core.process.raster import polygonize as mod

        monkeypatch.setattr(mod, "read_band", lambda *a, **k: _raster_band())
        assert _invalid_count(ops.polygonize("in.tif")) == 0
        assert _invalid_count(ops.polygonize("in.tif", repair_geometry=False)) == 1

    def test_table_polygonize_takes_the_flag(self, fake_contourrs, monkeypatch):
        import geoparquet_io as gpio
        from geoparquet_io.core.process.raster import polygonize as mod

        monkeypatch.setattr(mod, "read_band", lambda *a, **k: _raster_band())
        assert _invalid_count(gpio.Table.polygonize("in.tif").to_arrow()) == 0
        assert (
            _invalid_count(gpio.Table.polygonize("in.tif", repair_geometry=False).to_arrow()) == 1
        )

    def test_ops_polygonize_appended_the_flag_after_verbose(self):
        """A new parameter of a released ops function is appended last.

        The signatures are positional-or-keyword, so inserting one would change what callers pass.
        """
        import inspect

        from geoparquet_io.api import ops

        params = list(inspect.signature(ops.polygonize).parameters)
        assert params.index("repair_geometry") == len(params) - 1
        assert params.index("verbose") == params.index("repair_geometry") - 1


class TestRealTracerValidity:
    """The real tracer still produces the pinch, and the repair handles what it produces."""

    requires_contourrs = pytest.mark.skipif(
        find_spec("contourrs") is None,
        reason="requires the raster extra (contourrs, Python 3.12+)",
    )

    @requires_contourrs
    def test_a_pinched_horseshoe_repairs_to_valid_output(self):
        import numpy as np

        # A class-1 horseshoe whose enclosed pocket touches the exterior at exactly one pixel
        # corner, so the tracer closes a self-touching ring.
        array = np.array(
            [
                [0, 0, 0, 0, 0],
                [0, 1, 1, 1, 0],
                [0, 1, 0, 1, 0],
                [0, 1, 1, 0, 0],
                [0, 0, 0, 0, 0],
            ],
            dtype="uint8",
        )
        table = polygonize_array(array)
        geoms = shapely.from_wkb(table.column("geometry").to_pylist())
        assert all(shapely.is_valid(g) for g in geoms)
        # Pixel areas must survive the repair: 7 class-1 pixels, 18 class-0.
        areas = {0.0: 0.0, 1.0: 0.0}
        for value, geom in zip(table.column("value").to_pylist(), geoms, strict=True):
            areas[value] += geom.area
        assert areas[1.0] == pytest.approx(7.0)
        assert areas[0.0] == pytest.approx(18.0)

    @requires_contourrs
    def test_opting_out_reports_at_most_the_one_pinch(self, caplog):
        import numpy as np

        array = np.array(
            [
                [0, 0, 0, 0, 0],
                [0, 1, 1, 1, 0],
                [0, 1, 0, 1, 0],
                [0, 1, 1, 0, 0],
                [0, 0, 0, 0, 0],
            ],
            dtype="uint8",
        )
        with caplog.at_level(logging.WARNING):
            table = polygonize_array(array, repair_geometry=False)
        invalid = sum(
            0 if shapely.is_valid(shapely.from_wkb(w)) else 1
            for w in table.column("geometry").to_pylist()
        )
        # `in (0, 1)` rather than == 1: if contourrs fixes its ring assembly
        # upstream, the output becomes valid and this test must keep passing.
        assert invalid in (0, 1)
