"""CSV/WKT and lat/lon rows with NULL geometry survive conversion.

`--skip-invalid` drops only rows whose WKT is present but unparsable.
"""

import re
import tempfile
from pathlib import Path

import duckdb
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner
from hypothesis import given, settings
from hypothesis import strategies as st

import geoparquet_io as gpio
from geoparquet_io.cli.main import cli


def _convert(source, output, *extra):
    return CliRunner().invoke(cli, ["convert", str(source), str(output), *extra])


def _rows(output):
    """(id, geometry_is_null) in stored order."""
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial;")
    try:
        return con.execute(f"SELECT id, geometry IS NULL FROM '{output}'").fetchall()
    finally:
        con.close()


def _write(path, text):
    path.write_text(text, encoding="utf-8")
    return path


class TestNullWktRows:
    def test_null_wkt_row_is_kept(self, tmp_path):
        source = _write(tmp_path / "wkt.csv", "id,geom\n1,POINT(1 1)\n2,\n3,POINT(5 5)\n")
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--wkt-column", "geom")

        assert result.exit_code == 0, result.output
        rows = _rows(output)
        assert sorted(i for i, _ in rows) == [1, 2, 3]
        assert [(i, is_null) for i, is_null in rows if is_null] == [(2, True)]

    def test_null_geometry_sorts_last(self, tmp_path):
        """Rows with NULL geometry sort last."""
        source = _write(
            tmp_path / "wkt.csv",
            "id,geom\n1,POINT(9 9)\n2,\n3,POINT(1 1)\n4,\n5,POINT(5 5)\n",
        )
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--wkt-column", "geom")

        assert result.exit_code == 0, result.output
        rows = _rows(output)
        assert len(rows) == 5
        nulls = [is_null for _, is_null in rows]
        assert nulls == sorted(nulls), f"NULL rows are not last: {rows}"
        assert [i for i, is_null in rows if not is_null] == [3, 5, 1]  # Hilbert order

    def test_all_null_wkt_converts(self, tmp_path):
        source = _write(tmp_path / "wkt.csv", "id,geom\n1,\n2,\n")
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--wkt-column", "geom")

        assert result.exit_code == 0, result.output
        assert len(_rows(output)) == 2

    def test_unparsable_wkt_still_errors_without_skip_invalid(self, tmp_path):
        source = _write(tmp_path / "wkt.csv", "id,geom\n1,POINT(1 1)\n2,NOT WKT\n")
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--wkt-column", "geom")

        assert result.exit_code != 0


class TestSkipInvalid:
    def test_skip_invalid_drops_unparsable_but_keeps_null(self, tmp_path):
        source = _write(
            tmp_path / "wkt.csv",
            "id,geom\n1,POINT(1 1)\n2,\n3,NOT WKT\n4,POINT(5 5)\n",
        )
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--wkt-column", "geom", "--skip-invalid")

        assert result.exit_code == 0, result.output
        rows = _rows(output)
        assert sorted(i for i, _ in rows) == [1, 2, 4]  # 3 dropped, 2 retained
        assert [(i, is_null) for i, is_null in rows if is_null] == [(2, True)]

    def test_skip_invalid_output_is_hilbert_ordered(self, tmp_path):
        """--skip-invalid must not silently disable Hilbert ordering."""
        source = _write(
            tmp_path / "wkt.csv",
            "id,geom\n1,POINT(9 9)\n2,NOT WKT\n3,POINT(1 1)\n4,\n5,POINT(5 5)\n",
        )
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--wkt-column", "geom", "--skip-invalid")

        assert result.exit_code == 0, result.output
        rows = _rows(output)
        assert sorted(i for i, _ in rows) == [1, 3, 4, 5]  # 2 dropped, NULL kept
        assert [i for i, is_null in rows if not is_null] == [3, 5, 1]  # Hilbert order
        nulls = [is_null for _, is_null in rows]
        assert nulls == sorted(nulls), f"NULL rows are not last: {rows}"

    def test_skip_invalid_builder_emits_hilbert_order_by(self):
        """The skip_invalid branch returns ORDER BY terms like every other path."""
        from geoparquet_io.core.convert import _build_csv_conversion_query

        geom_info = {"type": "wkt", "wkt_column": "geom", "csv_read": "read_csv_auto('x.csv')"}
        _, order_by = _build_csv_conversion_query(geom_info, False, (0.0, 0.0, 10.0, 10.0), True)
        assert order_by is not None
        assert "ST_Hilbert" in order_by

    def test_skip_invalid_with_skip_hilbert_emits_no_order_by(self):
        """--skip-hilbert still wins over the restored ordering."""
        from geoparquet_io.core.convert import _build_csv_conversion_query

        geom_info = {"type": "wkt", "wkt_column": "geom", "csv_read": "read_csv_auto('x.csv')"}
        _, order_by = _build_csv_conversion_query(geom_info, True, None, True)
        assert order_by is None


class TestSkipInvalidOrdering:
    """--skip-invalid output is ordered on the remaining CSV paths."""

    def test_a_wkt_column_named_geometry(self, tmp_path):
        """A WKT column named `geometry` does not make a duplicate EXCLUDE entry."""
        source = _write(
            tmp_path / "wkt.csv",
            "id,Geometry\n1,POINT(9 9)\n2,NOT WKT\n3,POINT(1 1)\n4,\n5,POINT(5 5)\n",
        )
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--skip-invalid")

        assert result.exit_code == 0, result.output
        rows = _rows(output)
        assert [i for i, is_null in rows if not is_null] == [3, 5, 1]
        assert [i for i, is_null in rows if is_null] == [4]

    def test_bounds_come_from_the_parsed_rows(self, tmp_path, monkeypatch):
        """The CSV is TRY-parsed once, into the temp table, not again for bounds."""
        from geoparquet_io.core import convert as convert_module

        def no_second_parse(*args, **kwargs):
            raise AssertionError("--skip-invalid WKT must not re-parse the CSV for bounds")

        monkeypatch.setattr(convert_module, "_calculate_csv_bounds", no_second_parse)
        source = _write(
            tmp_path / "wkt.csv",
            "id,geom\n1,POINT(9 9)\n2,NOT WKT\n3,POINT(1 1)\n5,POINT(5 5)\n",
        )
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--wkt-column", "geom", "--skip-invalid")

        assert result.exit_code == 0, result.output
        assert [i for i, _ in _rows(output)] == [3, 5, 1]

    def test_lat_lon_output_is_hilbert_ordered(self, tmp_path):
        """--skip-invalid keeps ordering on for lat/lon CSVs as well."""
        source = _write(
            tmp_path / "ll.csv",
            "id,lat,lon\n1,9,9\n2,1,1\n3,5,5\n4,,\n",
        )
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--skip-invalid")

        assert result.exit_code == 0, result.output
        rows = _rows(output)
        assert [i for i, is_null in rows if not is_null] == [2, 3, 1]
        assert rows[-1] == (4, True)


class TestNonFiniteBounds:
    """A non-finite coordinate never reaches ``ST_MakeEnvelope``.

    The bounds owner refuses it where it is measured; only "nothing to measure" goes unordered.
    """

    def test_finite_bounds_pass_through_silently(self, caplog):
        import logging

        from geoparquet_io.core.convert import _usable_bounds

        with caplog.at_level(logging.WARNING):
            assert _usable_bounds((1.0, 1.0, 5.0, 5.0)) == (1.0, 1.0, 5.0, 5.0)
        assert caplog.text == ""

    def test_wkt_inf_coordinate_is_refused_naming_the_geometry(self, tmp_path):
        """An infinite WKT coordinate gets one CLI refusal that names the column and the value."""
        source = _write(
            tmp_path / "wkt.csv",
            "id,geom\n1,POINT(1 1)\n2,POINT(1e400 1)\n3,POINT(5 5)\n",
        )
        result = _convert(source, tmp_path / "out.parquet")
        assert result.exit_code != 0
        assert "non-finite" in result.output
        assert re.search(r"POINT \((inf|Infinity) 1\)", result.output), result.output
        assert "UnsupportedOperationException" not in result.output


class TestNullLatLon:
    def test_null_lat_lon_row_is_kept(self, tmp_path):
        source = _write(tmp_path / "ll.csv", "id,lat,lon\n1,1,1\n2,,\n3,5,5\n")
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--lat-column", "lat", "--lon-column", "lon")

        assert result.exit_code == 0, result.output
        rows = _rows(output)
        assert sorted(i for i, _ in rows) == [1, 2, 3]
        assert [(i, is_null) for i, is_null in rows if is_null] == [(2, True)]

    def test_partially_missing_coordinate_is_kept_as_null(self, tmp_path):
        source = _write(tmp_path / "ll.csv", "id,lat,lon\n1,1,1\n2,5,\n")
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--lat-column", "lat", "--lon-column", "lon")

        assert result.exit_code == 0, result.output
        assert [(i, is_null) for i, is_null in _rows(output) if is_null] == [(2, True)]


class TestBoundsIgnoreNullRows:
    def test_bounds_come_from_real_geometry_only(self, tmp_path):
        """NULL rows must not widen or void the Hilbert envelope."""
        source = _write(tmp_path / "wkt.csv", "id,geom\n1,POINT(0 0)\n2,\n3,POINT(10 10)\n")
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--wkt-column", "geom")

        assert result.exit_code == 0, result.output
        con = duckdb.connect()
        con.execute("INSTALL spatial; LOAD spatial;")
        try:
            xmin, ymax = con.execute(
                f"SELECT MIN(ST_XMin(geometry)), MAX(ST_YMax(geometry)) FROM '{output}'"
            ).fetchall()[0]
        finally:
            con.close()
        assert (xmin, ymax) == pytest.approx((0.0, 10.0))


class TestWarningsMatchBehavior:
    """The NULL-row warnings must not promise a skip that does not happen."""

    def test_wkt_warning_does_not_claim_rows_are_skipped(self, tmp_path, caplog):
        import logging

        source = _write(tmp_path / "wkt.csv", "id,geom\n1,POINT(1 1)\n2,\n")
        output = tmp_path / "out.parquet"

        with caplog.at_level(logging.WARNING):
            result = _convert(source, output, "--wkt-column", "geom")

        assert result.exit_code == 0, result.output
        message = "\n".join(r.message for r in caplog.records)
        assert "1 row" in message and "NULL" in message
        assert "skipped" not in message

    def test_latlon_warning_does_not_claim_rows_are_skipped(self, tmp_path, caplog):
        import logging

        source = _write(tmp_path / "ll.csv", "id,lat,lon\n1,10,10\n2,,\n3,20,20\n")
        output = tmp_path / "out.parquet"

        with caplog.at_level(logging.WARNING):
            result = _convert(source, output, "--lat-column", "lat", "--lon-column", "lon")

        assert result.exit_code == 0, result.output
        assert len(_rows(output)) == 3
        message = "\n".join(r.message for r in caplog.records)
        assert "skipped" not in message


class TestAllNullLatLon:
    def test_all_null_lat_lon_converts(self, tmp_path):
        """All-NULL lat/lon converts, though range validation has nothing to compare."""
        source = _write(tmp_path / "ll.csv", "id,lat,lon\n1,,\n2,,\n")
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--lat-column", "lat", "--lon-column", "lon")

        assert result.exit_code == 0, result.output
        rows = _rows(output)
        assert len(rows) == 2
        assert all(is_null for _, is_null in rows)


class TestSentinelFreeSkipInvalid:
    def test_column_named_like_the_old_sentinel_converts(self, tmp_path):
        """A column with a name the query uses internally converts under skip_invalid."""
        source = _write(
            tmp_path / "wkt.csv",
            "id,geom,__gpio_wkt_missing,_gpio_parsed_geom\n1,POINT(1 1),x,8\n2,,y,9\n",
        )
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--wkt-column", "geom", "--skip-invalid")

        assert result.exit_code == 0, result.output
        assert _rows(output) == [(1, False), (2, True)]
        assert pq.read_table(output)["_gpio_parsed_geom"].to_pylist() == [8, 9]


class TestPerAxisRangeValidation:
    """One axis being entirely NULL must not silence the other's range check.

    `MIN`/`MAX` ignore NULLs, so an empty column gives None; each axis is guarded on its own.
    """

    def test_bad_lat_still_caught_when_lon_is_all_null(self, tmp_path):
        source = _write(tmp_path / "ll.csv", "id,lat,lon\n1,200,\n2,300,\n")
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--lat-column", "lat", "--lon-column", "lon")

        assert result.exit_code != 0
        assert "latitude" in result.output

    def test_bad_lon_still_caught_when_lat_is_all_null(self, tmp_path):
        source = _write(tmp_path / "ll.csv", "id,lat,lon\n1,,500\n2,,600\n")
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--lat-column", "lat", "--lon-column", "lon")

        assert result.exit_code != 0
        assert "longitude" in result.output

    def test_verbose_survives_a_wholly_null_axis(self, tmp_path):
        """The verbose range debug, which formats bounds with `:.6f`, survives a None axis."""
        source = _write(tmp_path / "ll.csv", "id,lat,lon\n1,10,\n2,20,\n")
        output = tmp_path / "out.parquet"

        result = _convert(source, output, "--lat-column", "lat", "--lon-column", "lon", "--verbose")

        assert result.exit_code == 0, result.output
        assert len(_rows(output)) == 2


class TestPythonApiKeepsTheSameRows:
    """``gpio.convert()`` runs the CLI's query, so it keeps and drops the same rows."""

    @settings(max_examples=25, deadline=None)
    @given(
        points=st.lists(
            st.tuples(st.none() | st.integers(-90, 90), st.none() | st.integers(-180, 180)),
            min_size=1,
            max_size=6,
        ),
        kind=st.sampled_from(["latlon.csv", "latlon.parquet", "wkt.csv", "wkt.parquet"]),
    )
    def test_every_row_survives_any_mix_of_missing_geometry(self, points, kind):
        missing = [lat is None or lon is None for lat, lon in points]
        if kind.startswith("latlon"):
            header, columns = "id,lat,lon", {"lat_column": "lat", "lon_column": "lon"}
            cells = [",".join("" if v is None else str(v) for v in point) for point in points]
        else:
            header, columns = "id,wkt", {"wkt_column": "wkt"}
            cells = [
                "" if gone else f"POINT({lon} {lat})"
                for gone, (lat, lon) in zip(missing, points, strict=True)
            ]
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "in.csv"
            _write(source, "\n".join([header, *(f"{i},{c}" for i, c in enumerate(cells)), ""]))
            if kind.endswith(".parquet"):
                options = pacsv.ConvertOptions(strings_can_be_null=True)
                table = pacsv.read_csv(source, convert_options=options)
                source = source.with_suffix(".parquet")
                pq.write_table(table, source)

            table = gpio.convert(source, **columns).to_arrow()

        assert table["id"].to_pylist() == list(range(len(points)))
        assert table["geometry"].is_null().to_pylist() == missing

    def test_skip_invalid_drops_unparsable_but_keeps_null_and_writes(self, tmp_path):
        source = _write(tmp_path / "wkt.csv", "id,wkt\n1,POINT(1 1)\n2,\n3,NOT WKT\n")
        output = tmp_path / "out.parquet"

        gpio.convert(source, skip_invalid=True).write(str(output))

        assert sorted(_rows(output)) == [(1, False), (2, True)]
