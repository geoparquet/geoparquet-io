"""``gpio add *`` must not downgrade -- or contradict -- the native-geo-only file it rewrites.
The ``geo`` block and the Parquet logical type are read separately, so a disagreement shows.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from tests.native_geo_probes import (
    EPSG_3857,
    EPSG_5070,
    conus_wkb,
    geo_block,
    geo_block_crs_id,
    geo_version,
    logical_geo_types,
    native_geo_edges,
    projjson,
    spec_problems,
    write_native_geo_only,
)


def _run_cli(*args) -> None:
    result = CliRunner().invoke(cli, [str(a) for a in args])
    assert result.exit_code == 0, result.output


def _run_cli_in_a_fresh_process(*args) -> None:
    """Run one gpio command in a subprocess, importing nothing this module did.
    In-process, the fixtures' ``geoarrow.pyarrow`` import would hide a lost logical type.
    """
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            "from geoparquet_io.cli.main import main; main()",
            *(str(a) for a in args),
        ],
        capture_output=True,
        text=True,
        # A wedge cap, not a performance budget: a cold start pays the full CLI import, which can
        # pass 30 s under `-n auto` with coverage on.
        timeout=300,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr


@pytest.fixture(scope="module")
def spherical_geography(tmp_path_factory) -> Path:
    """A native-geo-only file whose geometry column is a GEOGRAPHY, with spherical edges."""
    import geoarrow.pyarrow as ga
    import geoarrow.types as gt

    return write_native_geo_only(
        tmp_path_factory.mktemp("geography") / "pgo.parquet",
        conus_wkb("cell"),
        {"geometry": (2, ga.wkb().with_edge_type(gt.EdgeType.SPHERICAL))},
    )


@pytest.fixture(scope="module")
def two_native_geometry_columns(tmp_path_factory) -> Path:
    """``geometry`` in EPSG:5070 and ``centroid`` in EPSG:3857, both native.
    The CRSs differ, so a write that applies one to both, or drops one, is visible.
    """
    import geoarrow.pyarrow as ga

    rows = conus_wkb(
        "ST_Transform(cell, 'EPSG:4326', 'EPSG:5070', always_xy := true)",
        "ST_Transform(ST_Centroid(cell), 'EPSG:4326', 'EPSG:3857', always_xy := true)",
    )
    return write_native_geo_only(
        tmp_path_factory.mktemp("two_geo") / "pgo.parquet",
        rows,
        {
            "geometry": (2, ga.wkb().with_crs(projjson(5070))),
            "centroid": (3, ga.wkb().with_crs(projjson(3857))),
        },
    )


#: Excludes ``bbox-metadata``, which writes metadata only, and ``admin-divisions``, which needs
#: a boundary dataset.
ROW_REWRITING_ADD_COMMANDS = [
    "bbox",
    "quadkey",
    "h3",
    "s2",
    "a5",
    "kdtree",
    "geometry-metrics",
]


def test_the_fixture_is_a_clean_native_geo_only_epsg_5070_file(projected_conus):
    """The input passes ``check spec``, so a failure in an output comes from the command."""
    assert geo_block(projected_conus) is None
    assert logical_geo_types(projected_conus) == {"geometry": ("Geometry", EPSG_5070)}
    assert spec_problems(projected_conus) == []


@pytest.mark.parametrize("subcommand", ROW_REWRITING_ADD_COMMANDS)
def test_add_keeps_the_file_describing_itself_consistently(subcommand, projected_conus, tmp_path):
    """The output keeps its version, encoding and ``geo`` CRS, and passes ``check spec``."""
    out = tmp_path / f"{subcommand}.parquet"

    _run_cli("add", subcommand, projected_conus, out)

    assert (geo_version(out) or "").startswith("2.0")
    assert logical_geo_types(out)["geometry"] == ("Geometry", EPSG_5070)
    assert geo_block_crs_id(out) == EPSG_5070
    assert spec_problems(out) == []


@pytest.mark.parametrize("subcommand", ROW_REWRITING_ADD_COMMANDS)
def test_add_states_the_crs_even_when_asked_for_1_1(subcommand, projected_conus, tmp_path):
    """An explicit 1.1 wins and states the CRS, which 1.1 holds only in the ``geo`` block."""
    out = tmp_path / f"{subcommand}.parquet"

    _run_cli("add", subcommand, projected_conus, out, "--geoparquet-version", "1.1")

    assert (geo_version(out) or "").startswith("1.1")
    assert logical_geo_types(out) == {}, "1.1 forbids a native Parquet geo type"
    assert geo_block_crs_id(out) == EPSG_5070
    assert spec_problems(out) == []


def test_geometry_metrics_keeps_the_native_type_from_a_fresh_process(projected_conus, tmp_path):
    """``add geometry-metrics`` keeps the GEOMETRY logical type when run from a fresh interpreter.
    pyarrow re-emits that type only if ``geoarrow.pyarrow`` is registered in the same process.
    """
    out = tmp_path / "geometry-metrics.parquet"

    _run_cli_in_a_fresh_process("add", "geometry-metrics", projected_conus, out)

    assert (geo_version(out) or "").startswith("2.0")
    assert logical_geo_types(out)["geometry"] == ("Geometry", EPSG_5070)
    assert geo_block_crs_id(out) == EPSG_5070
    assert spec_problems(out) == []


def test_add_on_a_1_1_input_still_writes_1_1(tmp_path):
    """The control: auto mode preserves, it does not upgrade a 1.1 input to 2.0."""
    one_one = Path(__file__).parent / "data" / "austria_bbox_covering.parquet"
    assert (geo_version(one_one) or "").startswith("1."), "fixture is not a 1.x input"
    out = tmp_path / "bbox.parquet"

    _run_cli("add", "bbox", one_one, out)

    assert (geo_version(out) or "").startswith("1.1")
    assert logical_geo_types(out) == {}


def test_the_geography_fixture_really_is_spherical(spherical_geography):
    """Non-vacuity for the xfail below."""
    assert logical_geo_types(spherical_geography)["geometry"][0] == "Geography"
    assert spec_problems(spherical_geography) == []


def test_the_vecorel_rewrite_round_trips_a_geography_unchanged(spherical_geography, tmp_path):
    """``_fix_vecorel_schema`` keeps a GEOGRAPHY's family and spherical edges, types registered.
    Registration is not covered here, because this module's fixtures already import the extension.
    """
    from geoparquet_io.core.constants import _fix_vecorel_schema

    # A copy, because the rewrite replaces the file in place and the fixture is
    # module-scoped.
    subject = tmp_path / "geography.parquet"
    subject.write_bytes(Path(spherical_geography).read_bytes())

    before = native_geo_edges(subject)
    assert before == ("Geography", "EdgeType.SPHERICAL"), "fixture is not a spherical GEOGRAPHY"

    # ``id`` is nullable with no nulls, so `_fix_vecorel_schema` really rewrites the file instead of
    # returning early.
    _fix_vecorel_schema(str(subject), ["id"])

    assert native_geo_edges(subject) == before
    assert spec_problems(subject) == []


def test_add_keeps_a_geography_column_spherical(spherical_geography, tmp_path):
    """The output must not silently replan spherical edges as planar."""
    out = tmp_path / "bbox.parquet"

    _run_cli("add", "bbox", spherical_geography, out)

    assert logical_geo_types(out)["geometry"][0] == "Geography"
    assert spec_problems(out) == []
    assert spec_problems(out, status="warning") == []


def test_the_two_column_fixture_really_declares_two_crss(two_native_geometry_columns):
    """Non-vacuity for the two below."""
    assert logical_geo_types(two_native_geometry_columns) == {
        "geometry": ("Geometry", EPSG_5070),
        "centroid": ("Geometry", EPSG_3857),
    }
    assert spec_problems(two_native_geometry_columns) == []


def test_add_attaches_the_witness_crs_to_the_primary_column_only(
    two_native_geometry_columns, tmp_path
):
    """The input's CRS lands on the primary column only, never on a secondary in another CRS."""
    out = tmp_path / "bbox.parquet"

    _run_cli("add", "bbox", two_native_geometry_columns, out)

    assert geo_block_crs_id(out) == EPSG_5070
    assert logical_geo_types(out)["geometry"] == ("Geometry", EPSG_5070)
    assert logical_geo_types(out)["centroid"][1] != EPSG_5070


def test_add_describes_and_keeps_every_native_geometry_column(
    two_native_geometry_columns, tmp_path
):
    """Every native geometry column has a ``geo.columns`` entry with its own CRS, per 2.0."""
    out = tmp_path / "bbox.parquet"

    _run_cli("add", "bbox", two_native_geometry_columns, out)

    assert sorted((geo_block(out) or {}).get("columns", {})) == ["centroid", "geometry"]
    assert logical_geo_types(out)["centroid"] == ("Geometry", EPSG_3857)
    assert spec_problems(out) == []
