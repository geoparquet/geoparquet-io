"""``core/column_selection``: one folding rule, one suffixer, one exclusion guard.

The cross-command tests pin the output column names, which are output bytes.
"""

from __future__ import annotations

import json

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core import column_selection as cs
from geoparquet_io.core.exceptions import InvalidParameterError

FOLD_CASES = [
    ("height", "height"),
    ("HEIGHT", "height"),
    ("Height", "height"),
    # DuckDB folds ASCII only: a non-ASCII capital is a different name.
    ("STRASSE", "strasse"),
    ("Straße", "straße"),
    ("É", "É"),
    ("", ""),
]


@pytest.mark.parametrize(("name", "folded"), FOLD_CASES)
def test_fold_table(name, folded):
    assert cs.fold(name) == folded


MATCH_CASES = [
    # (name, columns, matches)
    ("id", ["id", "name"], ["id"]),
    ("ID", ["id", "name"], ["id"]),  # a unique folded match
    ("id", ["id", "ID"], ["id", "ID"]),  # an exact spelling still has its case twin
    ("ID", ["id", "ID"], ["id", "ID"]),
    ("Id", ["id", "ID"], ["id", "ID"]),  # every candidate, schema order
    ("nope", ["id", "name"], []),
    ("É", ["é"], []),  # not an ASCII fold
    ("É", ["É"], ["É"]),
]


@pytest.mark.parametrize(("name", "columns", "matches"), MATCH_CASES)
def test_matching_columns_table(name, columns, matches):
    assert cs.matching_columns(name, columns) == matches
    assert cs.has_column(columns, name) is bool(matches)


def test_find_column_returns_the_schema_spelling():
    assert cs.find_column("HEIGHT", ["id", "Height"]) == "Height"
    assert cs.find_column("nope", ["id"]) is None


def test_find_column_raises_naming_the_candidates_when_ambiguous():
    with pytest.raises(InvalidParameterError, match=r"Id matches ID, id"):
        cs.find_column("Id", ["id", "ID"], option_name="--column")


@pytest.mark.parametrize("name", ["HEIGHT", "height", "Height"])
def test_find_column_does_not_let_an_exact_spelling_rescue_a_case_twin(name):
    # DuckDB binds "HEIGHT" to the first of ``height`` and ``HEIGHT``.
    with pytest.raises(InvalidParameterError, match=r"matches HEIGHT, height"):
        cs.find_column(name, ["height", "HEIGHT"], option_name="metric")


def test_same_column_is_the_fold_rule():
    assert cs.same_column("BBOX", "bbox")
    assert not cs.same_column("É", "é")


# The geometry resolver folds with the same rule, so the two cannot drift.
GEOMETRY_FOLD_CASES = [
    # (name, schema, answer)
    ("GEOM", ["id", "geom"], "geom"),
    ("É", ["é"], None),  # not an ASCII fold, here as in every other lookup
    ("É", ["É"], "É"),
]


@pytest.mark.parametrize(("name", "schema", "answer"), GEOMETRY_FOLD_CASES)
def test_geometry_resolver_folds_like_the_owner(name, schema, answer):
    from geoparquet_io.core.geometry_detection import _resolve_primary

    assert _resolve_primary(name, [], [(col, False) for col in schema]) == answer


def test_geometry_name_match_folds_like_the_owner():
    from geoparquet_io.core.geometry_detection import _name_match

    assert _name_match(["id", "GEOMETRY"]) == "GEOMETRY"
    assert _name_match(["É"], extra_names=["é"]) is None


UNIQUE_CASES = [
    # (base, taken, start, expected)
    ("bbox", ["id", "geometry"], 1, "bbox"),
    ("bbox", ["id", "bbox"], 1, "bbox_1"),
    ("bbox", ["id", "bbox", "bbox_1"], 1, "bbox_2"),
    ("bbox", ["BBOX"], 1, "bbox_1"),  # DuckDB binds case-insensitively
    ("bbox", ["bbox", "BBOX_1"], 1, "bbox_2"),
    ("count_a", ["count_a"], 2, "count_a_2"),  # aggregate's historic numbering
    ("count_a", ["count_a", "count_a_2"], 2, "count_a_3"),
    ("Id", ["id"], 1, "Id_1"),  # the base keeps its own spelling
    ("x", [], 1, "x"),
]


@pytest.mark.parametrize(("base", "taken", "start", "expected"), UNIQUE_CASES)
def test_unique_name_table(base, taken, start, expected):
    assert cs.unique_name(base, taken, start=start) == expected


SEQUENCE_CASES = [
    # Suffixing a list in turn, each result added to what is taken (convert's rule).
    (["id", "Id", "ID"], ["id", "Id_1", "ID_2"]),
    (["OGC_FID", "Id", "name", "geom"], ["OGC_FID", "Id", "name", "geom"]),
    (["id", "Id_1", "Id"], ["id", "Id_1", "Id_2"]),  # a suffix that collides is skipped
]


@pytest.mark.parametrize(("names", "expected"), SEQUENCE_CASES)
def test_unique_name_suffixes_a_sequence_in_turn(names, expected):
    unique: list[str] = []
    for name in names:
        unique.append(cs.unique_name(name, unique))
    assert unique == expected


def test_unique_name_does_not_change_taken():
    taken = {"a"}
    cs.unique_name("a", taken)
    assert taken == {"a"}


def test_unique_name_accepts_any_iterable_once():
    assert cs.unique_name("a", iter(["a"])) == "a_1"


COLS = ["id", "name", "geometry"]


def test_exclude_columns_keeps_schema_order():
    assert cs.exclude_columns(COLS, ["name"]) == ["id", "geometry"]


def test_exclude_columns_nothing_requested_keeps_everything():
    assert cs.exclude_columns(COLS, None) == COLS
    assert cs.exclude_columns(COLS, []) == COLS


def test_exclude_columns_resolves_a_case_slip():
    assert cs.exclude_columns(COLS, ["NAME"]) == ["id", "geometry"]


def test_exclude_columns_rejects_an_unknown_name():
    with pytest.raises(InvalidParameterError, match="not found"):
        cs.exclude_columns(COLS, ["nope"])


def test_exclude_columns_refuses_to_drop_everything_with_one_message():
    with pytest.raises(InvalidParameterError, match="would leave no columns at all") as exc:
        cs.exclude_columns(COLS, ["id", "name", "geometry"])
    assert "available: id, name, geometry" in str(exc.value)


def test_exclude_columns_protects_a_column_with_a_warning(caplog):
    with caplog.at_level("WARNING"):
        kept = cs.exclude_columns(COLS, ["geometry", "id"], protect="geometry")
    assert kept == ["name", "geometry"]
    assert "Cannot exclude 'geometry' column" in caplog.text


def test_exclude_columns_protected_alone_keeps_everything():
    assert cs.exclude_columns(COLS, ["geometry"], protect="geometry") == COLS


def test_exclude_columns_unprotected_may_drop_the_geometry():
    assert cs.exclude_columns(COLS, ["geometry"]) == ["id", "name"]


def _names(path):
    return pq.read_schema(str(path)).names


@pytest.fixture
def collision_file(tmp_path):
    """A GeoParquet file with BBOX, bbox_1 and a 'cat' column of colliding values."""
    raw = tmp_path / "raw.parquet"
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    con.execute(
        f"""COPY (SELECT i AS id, ST_Point(i, i) AS geometry,
            CASE WHEN i % 3 = 0 THEN 'a b' WHEN i % 3 = 1 THEN 'a_b' ELSE 'A-B' END AS cat,
            i AS "BBOX", 7 AS bbox_1 FROM range(6) t(i)) TO '{raw}'"""
    )
    out = tmp_path / "collide.parquet"
    result = CliRunner().invoke(cli, ["convert", "geoparquet", str(raw), str(out)])
    assert result.exit_code == 0, result.output
    return out


def test_add_bbox_names_the_computed_column_beside_every_collision(collision_file, tmp_path):
    out = tmp_path / "bbox.parquet"
    result = CliRunner().invoke(
        cli, ["add", "bbox", str(collision_file), str(out), "--bbox-name", "bbox"]
    )
    assert result.exit_code == 0, result.output
    # `convert geoparquet` already took bbox_2 for its own covering column.
    assert _names(out) == ["id", "geometry", "cat", "BBOX", "bbox_1", "bbox_2", "bbox_3"]


def test_aggregate_breakdown_numbers_colliding_values_from_two(collision_file, tmp_path):
    out = tmp_path / "agg.parquet"
    result = CliRunner().invoke(
        cli,
        ["process", "aggregate", "h3", str(collision_file), str(out), "--resolution", "3"]
        + ["--breakdown", "cat"],
    )
    assert result.exit_code == 0, result.output
    assert _names(out) == [
        "h3_cell",
        "count",
        "count_a_b",
        "count_a_b_2",
        "count_a_b_3",
        "geometry",
    ]


@pytest.fixture
def case_variant_file(tmp_path):
    """GeoParquet whose columns ``height`` and ``HEIGHT`` differ only in case (Parquet allows it)."""
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    wkb = [
        bytes(row[0])
        for row in con.execute(
            "SELECT ST_AsWKB(ST_Point(i, i)) FROM range(5) t(i) ORDER BY i"
        ).fetchall()
    ]
    geo = {
        "version": "1.0.0",
        "primary_column": "geometry",
        "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Point"]}},
    }
    table = pa.table(
        {
            "height": pa.array(range(5), pa.int64()),
            "HEIGHT": pa.array([i * 10.0 for i in range(5)]),
            "PT": pa.array(wkb, pa.binary()),
            "geometry": pa.array(wkb, pa.binary()),
        }
    ).replace_schema_metadata({b"geo": json.dumps(geo).encode()})
    out = tmp_path / "variants_geo.parquet"
    pq.write_table(table, out)
    return out


def _aggregate(source, out, *extra):
    return CliRunner().invoke(
        cli,
        ["process", "aggregate", "h3", str(source), str(out), "--resolution", "3", *extra],
    )


def test_1109_metric_that_two_columns_fold_to_is_refused_not_bound_silently(
    case_variant_file, tmp_path
):
    import geoparquet_io as gpio

    result = _aggregate(case_variant_file, tmp_path / "o.parquet", "--metric", "sum:HEIGHT")
    assert result.exit_code != 0
    assert "HEIGHT matches HEIGHT, height" in result.output

    where = _aggregate(case_variant_file, tmp_path / "o.parquet", "--where", "HEIGHT > 20")
    assert where.exit_code != 0
    assert "differ only in case" in where.output

    table = gpio.read(str(case_variant_file))
    for reads_height in ({"metric": "sum:HEIGHT"}, {"where": "HEIGHT > 20"}):
        with pytest.raises(InvalidParameterError, match="differ only in case"):
            table.aggregate_h3(resolution=3, **reads_height)

    # DuckDB calls the second twin ``height_1``, so the metric would sum that one instead.
    names = ["HEIGHT", "height", "height_1", "geometry"]
    numbered = gpio.Table(table.to_arrow().rename_columns(names), geometry_column="geometry")
    with pytest.raises(InvalidParameterError, match="differ only in case"):
        numbered.aggregate_h3(resolution=3, metric="sum:height_1")

    # A number at the end of a name is no reason to look at twins the metric does not read.
    names = ["HEIGHT", "height", "pop_2020", "geometry"]
    yearly = gpio.Table(table.to_arrow().rename_columns(names), geometry_column="geometry")
    assert yearly.aggregate_h3(resolution=3, metric="max:pop_2020").num_rows > 0


def test_1109_bucket_point_is_matched_like_a_metric(case_variant_file, tmp_path):
    # `--bucket-point pt` against a `PT` column: DuckDB binds it, so gpio accepts it.
    result = _aggregate(case_variant_file, tmp_path / "o.parquet", "--bucket-point", "pt")
    assert result.exit_code == 0, result.output


def test_1109_table_bbox_column_and_overview_cell_column_are_matched_like_a_metric(
    case_variant_file, tmp_path
):
    import geoparquet_io as gpio

    boxed = gpio.read(str(case_variant_file)).add_bbox()
    keyed = {"resolution": 3, "bucket_point": "bbox"}
    cells = boxed.aggregate_h3(**keyed, bbox_column="BBOX")
    exact = boxed.aggregate_h3(**keyed, bbox_column="bbox")
    assert sorted(cells.to_arrow()["h3_cell"].to_pylist()) == sorted(
        exact.to_arrow()["h3_cell"].to_pylist()
    )
    source = tmp_path / "cells.parquet"
    cells.write(str(source))
    upper = tmp_path / "upper.parquet"
    table = cells.to_arrow()
    pq.write_table(table.rename_columns({"h3_cell": "H3_CELL"}), upper)
    by_name = ["--cell-column", "H3_CELL"]
    for path, extra in (
        (source, by_name),
        (source, [*by_name, "--scheme", "h3"]),
        (upper, []),
    ):
        args = ["process", "overview", str(path), "--levels", "2", "--force", *extra]
        result = CliRunner().invoke(cli, args)
        assert result.exit_code == 0, result.output


def test_1109_overviews_refuse_an_aggregate_with_case_twins(case_variant_file, tmp_path):
    """DuckDB would rename one of the two, and the rollup could then read the wrong one."""
    import geoparquet_io as gpio

    cells = gpio.read(str(case_variant_file)).aggregate_h3(resolution=3)
    table = cells.to_arrow()
    table = table.append_column("H3_CELL", table["h3_cell"])
    source = tmp_path / "cells.parquet"
    pq.write_table(table, source)
    with pytest.raises(InvalidParameterError, match="differ only in case"):
        gpio.Table(table, geometry_column="geometry").create_overviews(2)
    result = CliRunner().invoke(cli, ["process", "overview", str(source), "--levels", "2"])
    assert "differ only in case" in result.output


def test_1109_reserved_internal_names_are_reserved_in_any_case(tmp_path):
    from geoparquet_io.core.process.aggregate.grid_common import build_exclude_clause

    con = duckdb.connect()
    con.execute('CREATE TABLE t AS SELECT 1 AS a, 2 AS "__PT"')
    assert build_exclude_clause(con, "t", ("__pt",)) == ' EXCLUDE ("__PT")'


# A column a query can name is a column, whether or not a file carries it.


@pytest.fixture
def hive_dataset(tmp_path):
    """Two files under ``yr=0/`` and ``yr=1/``: ``yr`` is in no file's schema."""
    root = tmp_path / "hive"
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial")
    con.execute(
        f"""COPY (SELECT i AS id, ST_AsWKB(ST_Point(i, i)) AS geometry, (i % 2)::INT AS yr
            FROM range(6) t(i)) TO '{root}'
            (FORMAT PARQUET, PARTITION_BY (yr), WRITE_PARTITION_COLUMNS false)"""
    )
    return f"{root}/*/*.parquet"


def test_963_partition_string_accepts_a_hive_column(hive_dataset, tmp_path):
    out = tmp_path / "out"
    result = CliRunner().invoke(
        cli, ["partition", "string", hive_dataset, str(out), "--column", "yr", "--skip-analysis"]
    )
    assert result.exit_code == 0, result.output
    assert sorted(p.name for p in out.rglob("*.parquet"))


def test_963_the_reader_names_a_hive_column(hive_dataset):
    from geoparquet_io.core.duckdb_metadata import get_column_names, get_usable_column_names

    assert "yr" not in get_column_names(hive_dataset)
    assert "yr" in get_usable_column_names(hive_dataset)


def test_breakdown_names_that_differ_only_in_case_from_a_metric_column_are_suffixed():
    """A breakdown name that differs from a metric column only in case is suffixed.

    DuckDB's binder reads ``sum_height_a`` and ``sum_Height_a`` as one name.
    """
    from geoparquet_io.core.process.aggregate.common import build_breakdown_column_names

    named = build_breakdown_column_names(["a"], reserved={"sum_Height_a"}, prefix="sum_height")
    assert named == [("a", "sum_height_a_2")]
    assert build_breakdown_column_names(["a"], reserved={"sum_x_a"}, prefix="sum_height") == [
        ("a", "sum_height_a")
    ]
