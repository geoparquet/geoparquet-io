"""`check spec` and `inspect meta` read the `geo:overviews` footer of a levelled overview file."""

import json
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import shapely
import tylertoo
from click.testing import CliRunner
from hypothesis import given, settings
from hypothesis import strategies as st

import geoparquet_io as gpio
from geoparquet_io.cli.main import cli
from geoparquet_io.core.validate import validate_geoparquet

_GEO = {
    "version": "1.1.0",
    "primary_column": "geometry",
    "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Point"]}},
}


def _footer(groups_per_level, mode="duplicating"):
    ends = [sum(groups_per_level[: i + 1]) - 1 for i in range(len(groups_per_level))]
    return {
        "version": "0.2.0",
        "levels": [
            {"row_group_end": end, "gsd": 1000.0 / 2**i, "zoom": 3 + i}
            for i, end in enumerate(ends)
        ],
        "mode": mode,
        "canonical_level": len(ends) - 1 if mode == "duplicating" else None,
    }


def _write(path, groups_per_level, footer, level_type=pa.int32(), nullable=False, geo=_GEO):
    """One two-row group per count in ``groups_per_level``, tagged with its level."""
    fields = [
        pa.field("geometry", pa.binary()),
        pa.field("level", level_type, nullable=nullable),
    ]
    value = footer if isinstance(footer, str) else json.dumps(footer)
    schema = pa.schema(fields, {"geo": json.dumps(geo), "geo:overviews": value})
    with pq.ParquetWriter(path, schema) as writer:
        for level, groups in enumerate(groups_per_level):
            rows = [[shapely.to_wkb(shapely.Point(1, 2))] * 2, [level] * 2]
            for _ in range(groups):
                writer.write_table(pa.table(rows, schema=schema))
    return str(path)


def _overview_checks(path, **kwargs):
    checks = validate_geoparquet(path, validate_data=False, **kwargs).checks
    return {c.name: c.status.value for c in checks if c.category == "overviews"}


def _set(key, value):
    return lambda footer: footer.update({key: value})


def _set_level(index, key, value):
    return lambda footer: footer["levels"][index].update({key: value})


#: Every way to break a footer that describes two or more levels, the first of two or more groups.
_MUTATIONS = {
    "no levels": _set("levels", []),
    "levels not objects": _set("levels", [3]),
    "ends one early": lambda f: f["levels"][-1].update(
        row_group_end=f["levels"][-1]["row_group_end"] - 1
    ),
    "ends past the file": _set_level(-1, "row_group_end", 99),
    "end not an index": _set_level(0, "row_group_end", -1),
    "end is a float": _set_level(0, "row_group_end", 0.5),
    "equal ends": lambda f: f["levels"][0].update(row_group_end=f["levels"][-1]["row_group_end"]),
    "boundary moved": lambda f: f["levels"][0].update(
        row_group_end=f["levels"][0]["row_group_end"] - 1
    ),
    "gsd rises": _set_level(-1, "gsd", 5000.0),
    "gsd zero": _set_level(-1, "gsd", 0),
    "gsd missing": lambda f: f["levels"][0].pop("gsd"),
    "zoom falls": _set_level(-1, "zoom", 0),
    "zoom not a whole number": _set_level(0, "zoom", 0.5),
    "canonical level": _set("canonical_level", 0),
    "canonical level a float": lambda f: f.update(canonical_level=len(f["levels"]) - 1.0),
    "mode swapped": lambda f: f.update(
        mode="partitioning" if f["mode"] == "duplicating" else "duplicating"
    ),
    "unknown mode": _set("mode", "both"),
    "bad version": _set("version", "zero"),
}
#: The check that names each problem, where it is not the one on ``levels``.
_CAUGHT_BY = {
    "boundary moved": "level_column",
    "canonical level": "canonical_level",
    "canonical level a float": "canonical_level",
    "mode swapped": "canonical_level",
    "unknown mode": "canonical_level",
    "bad version": "version",
}


@settings(max_examples=6, deadline=None)
@given(
    groups=st.lists(st.integers(1, 3), min_size=1, max_size=3).map(lambda rest: [2, *rest]),
    mode=st.sampled_from(["duplicating", "partitioning"]),
)
def test_a_footer_passes_only_when_it_describes_the_file(groups, mode):
    """Any valid ladder passes, any single mutation fails, and tylertoo agrees on both."""
    # tylertoo also asks for a bbox covering, which these small files lack.
    names = {"overviews_key_present", "overviews_version", "overviews_structure"}
    names |= {"mode_canonical", "level_footer_consistency"}
    for mutation in (None, *_MUTATIONS):
        footer = _footer(groups, mode)
        if mutation:
            _MUTATIONS[mutation](footer)
        with tempfile.TemporaryDirectory() as tmp:
            path = _write(Path(tmp, "o.parquet"), groups, footer)
            statuses = _overview_checks(path)
            reference = tylertoo.validate(path)["checks"]
        failed = [name for name, status in statuses.items() if status == "failed"]
        wanted = [f"overviews_{_CAUGHT_BY.get(mutation, 'levels')}"] if mutation else []
        assert statuses and failed == wanted, (mutation, statuses)
        broken = [c for c in reference if c["name"] in names and not c["passed"]]
        assert bool(broken) == bool(mutation), (mutation, broken)


@pytest.mark.parametrize(
    ("footer", "column", "expected"),
    [
        ("{not json", {}, {"overviews_parse": "failed"}),
        ("[" * 100_000, {}, {"overviews_parse": "failed"}),
        ({"version": "1.0.0-"}, {}, {"overviews_version": "failed"}),
        ({"version": "1.0.0", "levels": "new"}, {}, {"overviews_version": "skipped"}),
        (_footer([1, 2]), {"level_type": pa.int64()}, "failed"),
        (_footer([1, 2]), {"nullable": True}, "failed"),
        (_footer([1, 2]), {"geo": {"version": "1.1.0"}}, "passed"),
    ],
    ids=[
        "not-json",
        "too-deep",
        "bad-version-suffix",
        "newer-major",
        "int64-level",
        "nullable-level",
        "geo-duckdb-refuses",
    ],
)
def test_other_footers_and_level_columns(tmp_path, footer, column, expected):
    path = _write(tmp_path / "o.parquet", [1, 2], footer, **column)
    statuses = _overview_checks(path)
    if isinstance(expected, str):
        assert statuses.pop("overviews_level_column") == expected
        expected = dict.fromkeys(statuses, "passed")
    assert statuses == expected
    assert not _overview_checks(path, target_version="parquet-geo-only")
    # A footer that cannot be read must not stop `inspect meta`; a broken ``geo`` block does.
    assert "geo" in column or CliRunner().invoke(cli, ["inspect", "meta", path]).exit_code == 0


def test_inspect_meta_shows_the_footer_of_a_file_gpio_wrote(tmp_path):
    cells, out = str(tmp_path / "cells.parquet"), str(tmp_path / "o.parquet")
    source = Path(__file__).parent / "data" / "buildings_test.parquet"
    gpio.read(str(source)).aggregate_h3(9).write(cells)
    gpio.ops.create_overview_file(cells, out, levels="8,7")
    assert set(_overview_checks(out).values()) == {"passed"}

    footer = json.loads(pq.read_schema(out).metadata[b"geo:overviews"])
    shown = CliRunner().invoke(cli, ["inspect", "meta", out, "--json"])
    assert json.loads(shown.output)["overviews_metadata"] == footer
    text = CliRunner().invoke(cli, ["inspect", "meta", out]).output
    assert "Overviews Metadata" in text and "Mode: duplicating" in text

    plain = CliRunner().invoke(cli, ["inspect", "meta", cells, "--json"])
    assert json.loads(plain.output)["overviews_metadata"] is None
    assert "Overviews" not in CliRunner().invoke(cli, ["inspect", "meta", cells]).output
    assert not _overview_checks(cells)
