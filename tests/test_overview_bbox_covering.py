"""Every level of an overview file has a bbox covering and a spatial order."""

from __future__ import annotations

import json
import random
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import shapely
from click.testing import CliRunner
from hypothesis import given, settings
from hypothesis import strategies as st

import geoparquet_io as gpio
from geoparquet_io.cli.main import cli
from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.process.overview import overview_file
from geoparquet_io.core.process.overview.overview_file import LevelInput


def _gpio(*args):
    result = CliRunner().invoke(cli, [str(a) for a in args])
    assert result.exit_code == 0, result.output[-1500:]


def _covering(path):
    geo = json.loads(pq.read_schema(str(path)).metadata[b"geo"])
    return geo["columns"][geo["primary_column"]].get("covering")


def test_levelled_overview_keeps_the_bbox_column_and_declares_it(buildings_test_file, tmp_path):
    agg, boxed, out = tmp_path / "agg.parquet", tmp_path / "aggb.parquet", tmp_path / "lev.parquet"
    _gpio("process", "aggregate", "h3", buildings_test_file, agg, "--resolution", "9")
    _gpio("add", "bbox", agg, boxed)
    _gpio("process", "overview", boxed, "--levels", "7,8", "--overview-out", out)

    for path in (out, *sorted(tmp_path.glob("aggb_r*.parquet"))):
        table = pq.read_table(str(path))
        assert "bbox" in table.column_names, path.name
        assert table.schema.field("bbox").type == pq.read_schema(str(boxed)).field("bbox").type
        assert _covering(path) == {
            "bbox": {c: ["bbox", c] for c in ("xmin", "ymin", "xmax", "ymax")}
        }, path.name
        # Each row's box is its own geometry's envelope, not the base cell's.
        for geom, box in zip(
            table.column("geometry").to_pylist(), table.column("bbox").to_pylist(), strict=True
        ):
            xmin, ymin, xmax, ymax = shapely.from_wkb(geom).bounds
            assert (box["xmin"], box["ymin"], box["xmax"], box["ymax"]) == (xmin, ymin, xmax, ymax)


@pytest.mark.parametrize("taken", [False, True], ids=["plain", "bbox-name-taken"])
def test_an_overview_file_of_an_unboxed_aggregate_gains_a_covering(
    buildings_test_file, tmp_path, taken
):
    """OVERVIEWS_SPEC 4.4 requires one; the sibling files keep the aggregate's own columns."""
    agg, out = tmp_path / "agg.parquet", tmp_path / "lev.parquet"
    _gpio("process", "aggregate", "h3", buildings_test_file, agg, "--resolution", "9")
    if taken:
        table = pq.read_table(agg)
        pq.write_table(table.append_column("bbox", pa.array([1] * table.num_rows)), agg)
    _gpio("process", "overview", agg, "--levels", "8", "--overview-out", out)

    name = "bbox_1" if taken else "bbox"
    assert _covering(out)["bbox"]["xmin"] == [name, "xmin"]
    table = pq.read_table(out)
    assert [tuple(box.values()) for box in table[name].to_pylist()] == [
        shapely.from_wkb(geom).bounds for geom in table["geometry"].to_pylist()
    ]
    assert _covering(tmp_path / "agg_r8.parquet") is None


def test_a_named_bbox_column_covers_every_level_wherever_the_siblings_go(
    buildings_test_file, tmp_path
):
    agg, boxed, out = tmp_path / "a.parquet", tmp_path / "b.parquet", tmp_path / "lev.parquet"
    _gpio("process", "aggregate", "h3", buildings_test_file, agg, "--resolution", "9")
    _gpio("add", "bbox", agg, boxed, "--bbox-name", "cell_bounds")
    # DuckDB reads `region=west` in a path as a partition column unless told not to.
    siblings = ("--levels", "8", "--output-dir", tmp_path / "region=west")
    _gpio("process", "overview", boxed, *siblings, "--overview-out", out)
    assert pq.read_schema(out).names == [*pq.read_schema(boxed).names, "level"]
    assert _covering(out)["bbox"]["xmin"] == ["cell_bounds", "xmin"]


@pytest.mark.parametrize("version", ["1.0", "parquet-geo-only"])
def test_a_version_that_cannot_declare_a_covering_is_refused(
    buildings_test_file, tmp_path, version
):
    agg = tmp_path / "agg.parquet"
    _gpio("process", "aggregate", "h3", buildings_test_file, agg, "--resolution", "9")
    with pytest.raises(InvalidParameterError, match="cannot declare the bbox covering"):
        gpio.ops.create_overview_file(
            str(agg), str(tmp_path / "o.parquet"), levels="8", geoparquet_version=version
        )
    assert list(tmp_path.iterdir()) == [agg]


def _write_level(path, shapes, bbox=None):
    column = {"encoding": "WKB", "geometry_types": []} | ({"bbox": bbox} if bbox else {})
    geo = {"version": "1.1.0", "primary_column": "geometry", "columns": {"geometry": column}}
    table = pa.table(
        {
            "id": range(len(shapes)),
            "geometry": pa.array([shapely.to_wkb(s) for s in shapes], pa.binary()),
        }
    )
    pq.write_table(table.replace_schema_metadata({"geo": json.dumps(geo)}), path)
    return str(path)


def test_row_groups_of_a_level_are_spatially_compact(tmp_path, monkeypatch):
    monkeypatch.setattr(overview_file, "resolve_row_group_rows", lambda *a: 64)
    cells = [shapely.box(x, y, x + 1, y + 1) for x in range(32) for y in range(32)]
    random.Random(1).shuffle(cells)
    level = LevelInput(_write_level(tmp_path / "base.parquet", cells), 100.0)
    out = overview_file.write_overview_file([level], str(tmp_path / "o.parquet"))
    with pq.ParquetFile(out) as pf:
        areas = [
            shapely.box(
                *shapely.total_bounds(
                    shapely.from_wkb(pf.read_row_group(i)["geometry"].to_pylist())
                )
            ).area
            for i in range(pf.num_row_groups)
        ]
    assert len(areas) == 16
    assert sum(areas) / 16 < 0.15 * 32 * 32


def test_a_level_that_wraps_the_antimeridian_keeps_its_wrapped_extent(tmp_path):
    halves = shapely.union_all([shapely.box(170, 0, 180, 9), shapely.box(-180, 0, -170, 9)])
    levels = [
        LevelInput(_write_level(tmp_path / "a.parquet", [halves], [170, 0, -170, 9]), 900.0),
        LevelInput(
            _write_level(tmp_path / "b.parquet", [shapely.box(171, 0, 175, 5)], [171, 0, 175, 5]),
            90.0,
        ),
    ]
    out = overview_file.write_overview_file(levels, str(tmp_path / "o.parquet"))
    geo = json.loads(pq.read_schema(out).metadata[b"geo"])
    assert geo["columns"]["geometry"]["bbox"] == [170, 0, -170, 9]


_SHAPES = st.one_of(
    st.none(),
    st.just(shapely.Point()),
    st.builds(shapely.Point, st.integers(-180, 180), st.integers(-90, 90)),
)


@settings(max_examples=25, deadline=None)
@given(ladder=st.lists(st.lists(_SHAPES, min_size=1, max_size=9), min_size=1, max_size=3))
def test_every_level_keeps_exactly_its_own_rows(ladder):
    """Sorting and boxing a level moves rows inside it and changes none of them."""
    with tempfile.TemporaryDirectory() as tmp, pytest.MonkeyPatch.context() as patch:
        patch.setattr(overview_file, "resolve_row_group_rows", lambda *a: 4)
        levels = [
            LevelInput(_write_level(Path(tmp, f"{i}.parquet"), shapes), 900.0 / (i + 1))
            for i, shapes in enumerate(ladder)
        ]
        out = overview_file.write_overview_file(levels, str(Path(tmp, "o.parquet")))
        with pq.ParquetFile(out) as pf:
            groups = [pf.read_row_group(i).to_pylist() for i in range(pf.num_row_groups)]
            footer = json.loads(pf.schema_arrow.metadata[b"geo:overviews"])["levels"]
    start = 0
    for i, (shapes, entry) in enumerate(zip(ladder, footer, strict=True)):
        end = entry["row_group_end"] + 1
        rows = [row for group in groups[start:end] for row in group]
        start = end
        assert {row["level"] for row in rows} == {i}
        assert sorted((row["id"], row["geometry"]) for row in rows) == [
            (n, shapely.to_wkb(s)) for n, s in enumerate(shapes)
        ]
    assert start == len(groups)
