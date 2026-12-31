"""Spatial-index covering metadata survives alongside a bbox covering, declared or not."""

import json

import pyarrow.parquet as pq
import pytest

from geoparquet_io.core.add.a5 import add_a5_column
from geoparquet_io.core.add.h3 import add_h3_column
from geoparquet_io.core.add.quadkey import add_quadkey_column
from geoparquet_io.core.add.s2 import add_s2_column
from tests.native_geo_probes import logical_geo_types

# (index key, writer, kwargs, expected covering entry)
INDEX_COMMANDS = [
    ("h3", add_h3_column, {"h3_resolution": 8}, {"column": "h3_cell", "resolution": 8}),
    ("s2", add_s2_column, {"s2_level": 10}, {"column": "s2_cell", "level": 10}),
    ("a5", add_a5_column, {"a5_resolution": 8}, {"column": "a5_cell", "resolution": 8}),
    ("quadkey", add_quadkey_column, {"resolution": 12}, {"column": "quadkey", "resolution": 12}),
]


def _bbox_covering(column):
    """The covering entry a bbox struct column named ``column`` must produce."""
    return {
        "xmin": [column, "xmin"],
        "ymin": [column, "ymin"],
        "xmax": [column, "xmax"],
        "ymax": [column, "ymax"],
    }


def _covering(path):
    """Return the primary geometry column's ``covering`` dict from a written file."""
    kv = pq.ParquetFile(str(path)).metadata.metadata or {}
    assert b"geo" in kv, f"{path} was written without a 'geo' key; keys: {sorted(kv)}"
    geo = json.loads(kv[b"geo"].decode("utf-8"))
    return geo["columns"][geo["primary_column"]].get("covering", {})


@pytest.fixture
def places_named_covering_file(tmp_path):
    """A 1.1 input that declares a bbox covering over a column not named ``bbox``.

    The composer recognises only the literal name ``bbox``, so it cannot re-derive this covering.
    """
    from pathlib import Path

    from geoparquet_io.core.duckdb_utils import (
        _escape_sql_string,
        disable_geoparquet_conversion,
        get_duckdb_connection,
        sql_path,
    )

    source = Path(__file__).parent / "data" / "places_test.parquet"
    path = tmp_path / "places_named_covering.parquet"

    geo = json.loads(pq.read_metadata(str(source)).metadata[b"geo"].decode("utf-8"))
    geo["version"] = "1.1.0"
    geo["columns"][geo["primary_column"]]["covering"] = {"bbox": _bbox_covering("my_bounds")}

    con = get_duckdb_connection(load_spatial=False)
    disable_geoparquet_conversion(con)
    con.execute(f"""
        COPY (SELECT * EXCLUDE (bbox), bbox AS my_bounds FROM {sql_path(source)})
        TO {sql_path(path)}
        (FORMAT PARQUET, GEOPARQUET_VERSION 'NONE',
         KV_METADATA {{geo: '{_escape_sql_string(json.dumps(geo))}'}})
    """)
    con.close()

    # Non-vacuity: the input must really declare the covering under the odd name,
    # and must not carry a column named 'bbox' that could be re-derived instead.
    names = pq.ParquetFile(str(path)).schema_arrow.names
    assert "my_bounds" in names and "bbox" not in names, names
    assert _covering(path) == {"bbox": _bbox_covering("my_bounds")}
    assert logical_geo_types(path) == {}, "the 1.1 input has a 2.0-only native geometry type"
    return str(path)


@pytest.mark.parametrize(
    ("index_key", "writer", "kwargs", "entry"),
    INDEX_COMMANDS,
    ids=[c[0] for c in INDEX_COMMANDS],
)
class TestSpatialIndexCoveringWithBbox:
    def test_index_covering_survives_bbox_covering(
        self, places_v11_file, tmp_path, index_key, writer, kwargs, entry
    ):
        """Both the bbox covering and the spatial-index covering reach the file."""
        output = tmp_path / f"{index_key}.parquet"

        writer(places_v11_file, str(output), **kwargs)

        covering = _covering(output)
        assert index_key in covering, (
            f"{index_key} covering was dropped; got keys {sorted(covering)}"
        )
        assert "bbox" in covering, f"bbox covering was dropped; got keys {sorted(covering)}"
        assert covering[index_key] == entry
        assert covering["bbox"] == _bbox_covering("bbox")

    def test_declared_covering_over_non_bbox_column_survives(
        self, places_named_covering_file, tmp_path, index_key, writer, kwargs, entry
    ):
        """A declared covering survives when its columns are not named ``bbox``.

        Nothing can re-derive ``my_bounds``; only ``compose_geo_block``'s merge keeps it.
        """
        output = tmp_path / f"{index_key}.parquet"

        writer(places_named_covering_file, str(output), **kwargs)

        covering = _covering(output)
        assert index_key in covering, (
            f"{index_key} covering was dropped; got keys {sorted(covering)}"
        )
        assert "bbox" in covering, (
            f"declared bbox covering was dropped; got keys {sorted(covering)}"
        )
        assert covering[index_key] == entry
        assert covering["bbox"] == _bbox_covering("my_bounds")

    def test_no_covering_at_all_without_bbox_column(
        self, buildings_test_file, tmp_path, index_key, writer, kwargs, entry
    ):
        """No bbox column means no covering block, index entry included.

        The spec supports only 'bbox', and geopandas reads ``covering["bbox"]`` unguarded.
        """
        output = tmp_path / f"{index_key}.parquet"

        writer(buildings_test_file, str(output), **kwargs)

        covering = _covering(output)
        assert covering == {}, (
            f"a covering with no bbox member reached the file: {sorted(covering)}"
        )
        # Self-guard: if this fixture ever grew a bbox column this case would
        # silently become a duplicate of the bbox-bearing test.
        assert "bbox" not in pq.ParquetFile(str(output)).schema_arrow.names


def test_second_index_keeps_the_first(places_v11_file, tmp_path):
    """``add h3`` then ``add s2`` accumulates: bbox, h3 and s2 all survive."""
    first = tmp_path / "h3.parquet"
    second = tmp_path / "h3_s2.parquet"

    add_h3_column(places_v11_file, str(first), h3_resolution=8)
    add_s2_column(str(first), str(second), s2_level=10)

    covering = _covering(second)
    assert sorted(covering) == ["bbox", "h3", "s2"], sorted(covering)
    assert covering["h3"] == {"column": "h3_cell", "resolution": 8}
    assert covering["s2"] == {"column": "s2_cell", "level": 10}
    assert covering["bbox"] == _bbox_covering("bbox")
