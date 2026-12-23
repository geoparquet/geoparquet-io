"""The facade alone decides the output version, and the input's CRS travels with it.
The ``geo`` block and the Parquet type are read separately, so a disagreement shows.
"""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core.crs_utils import source_crs_string
from geoparquet_io.core.duckdb_utils import get_duckdb_connection, sql_path
from tests.native_geo_probes import EPSG_5070, geo_block_crs_id, logical_crs_id, spec_problems

#: A native-geo-only input whose CRS is *not* the default, so a path that loses the CRS writes
#: a different file from one that keeps it.
PROJECTED_PGO = Path(__file__).parent / "data" / "fields_pgo_5070_snappy.parquet"

#: What ``PROJECTED_PGO`` declares, as gpio's own reader reports it.
PROJECTED_CRS = "EPSG:5070"


def _run_cli(*args) -> None:
    result = CliRunner().invoke(cli, [str(a) for a in args])
    assert result.exit_code == 0, result.output


def _run_cli_output(*args) -> str:
    result = CliRunner().invoke(cli, [str(a) for a in args])
    assert result.exit_code == 0, result.output
    return result.output


def _geo_version(path) -> str | None:
    metadata = pq.ParquetFile(str(path)).metadata.metadata or {}
    if b"geo" not in metadata:
        return None
    return json.loads(metadata[b"geo"].decode("utf-8")).get("version")


def _is_native_geometry(path, column: str = "geometry") -> bool:
    """True when ``column`` carries a Parquet GEOMETRY/GEOGRAPHY logical type."""
    con = get_duckdb_connection(load_spatial=False)
    try:
        rows = con.execute(
            f"SELECT name, logical_type FROM parquet_schema({sql_path(str(path))})"
        ).fetchall()
    finally:
        con.close()
    return any(name == column and logical and "Geometry" in str(logical) for name, logical in rows)


@pytest.fixture(scope="module")
def native_geo_only(tmp_path_factory):
    """A native-geo-only input with a low-cardinality column to partition on.
    Its coordinates bucket under quadkey/H3/S2, with rows enough for more than one part file.
    """
    path = tmp_path_factory.mktemp("version_owner") / "pgo.parquet"
    con = get_duckdb_connection(load_spatial=True)
    try:
        con.execute(
            f"""
            COPY (
                SELECT i AS id, 'g' || (i % 3) AS grp,
                       ST_Point(i % 170 - 85, i % 80 - 40) AS geometry
                FROM range(300) t(i)
            ) TO {sql_path(str(path))} (FORMAT PARQUET, GEOPARQUET_VERSION 'NONE')
            """
        )
    finally:
        con.close()

    assert b"geo" not in (pq.ParquetFile(str(path)).metadata.metadata or {})
    assert _is_native_geometry(path), "fixture did not get a native GEOMETRY type"
    return path


def test_the_fixture_really_declares_a_projected_crs():
    """Non-vacuity: without this, every CRS assertion below could pass empty."""
    assert source_crs_string(str(PROJECTED_PGO), False) == PROJECTED_CRS
    assert _geo_version(PROJECTED_PGO) is None
    assert _is_native_geometry(PROJECTED_PGO)


def test_the_sort_advisory_resolves_the_version_the_write_will_use(native_geo_only):
    """``_advised_output_version`` must answer what the facade answers."""
    from geoparquet_io.core.sort_common import advised_output_version

    assert advised_output_version(str(native_geo_only), None, verbose=False) == "2.0"


@pytest.mark.parametrize("command", ["hilbert", "str"])
def test_sort_does_not_advise_a_flag_that_would_change_nothing(command, native_geo_only, tmp_path):
    """Sort must not advise ``--geoparquet-version 2.0`` over a file being written as 2.0."""
    out = tmp_path / f"{command}.parquet"

    output = _run_cli_output("sort", command, native_geo_only, out)

    assert "no spatial filter pushdown benefit" not in output, output
    assert (_geo_version(out) or "").startswith("2.0")


def test_the_row_group_guidance_can_fire_for_a_native_geo_only_input(native_geo_only, tmp_path):
    """The "consider a smaller --row-group-size" note fires for a native-geo-only input.
    It is gated on the effective version being 2.0 or parquet-geo-only.
    """
    out = tmp_path / "big_groups.parquet"

    output = _run_cli_output("sort", "hilbert", native_geo_only, out, "--row-group-size", "100000")

    assert "For optimal spatial filter pushdown with Hilbert sorting" in output, output


#: The paths that read the user's file directly. Each writes native 2.0 *and*
#: keeps EPSG:5070.
DIRECT_READ_COMMANDS = [
    pytest.param(("sort", "hilbert"), (), id="sort-hilbert"),
    pytest.param(("sort", "column"), ("id",), id="sort-column"),
    pytest.param(("sort", "str"), (), id="sort-str"),
    pytest.param(("extract", "geoparquet"), (), id="extract-geoparquet"),
]


@pytest.mark.parametrize(("command", "extra_args"), DIRECT_READ_COMMANDS)
def test_auto_mode_keeps_the_input_crs_while_upgrading_to_native_2_0(command, extra_args, tmp_path):
    """Upgrading the version must not restate the CRS as the default one."""
    out = tmp_path / "out.parquet"

    _run_cli(*command, PROJECTED_PGO, out, *extra_args)

    assert (_geo_version(out) or "").startswith("2.0")
    assert _is_native_geometry(out)
    assert source_crs_string(str(out), False) == PROJECTED_CRS


def test_sort_quadkey_keeps_the_input_crs(tmp_path):
    """Same assertion as the four above, on the one path with an intermediate."""
    out = tmp_path / "quadkey.parquet"

    _run_cli("sort", "quadkey", PROJECTED_PGO, out)

    assert source_crs_string(str(out), False) == PROJECTED_CRS


def test_sort_quadkey_does_not_leave_the_two_crs_sources_disagreeing(projected_conus, tmp_path):
    """The ``geo`` block and the Parquet logical type name the same CRS.
    ``source_crs_string`` returns the first answer it finds, so it cannot see them disagree.
    """
    out = tmp_path / "quadkey.parquet"

    _run_cli("sort", "quadkey", projected_conus, out)

    assert geo_block_crs_id(out) == EPSG_5070
    assert logical_crs_id(out) == EPSG_5070
    assert spec_problems(out) == []


def _partition_versions(out_dir) -> set[tuple[str | None, bool]]:
    written = sorted(Path(out_dir).rglob("*.parquet"))
    assert written, "partition wrote no files"
    return {(_geo_version(part), _is_native_geometry(part)) for part in written}


def test_every_partition_write_options_gets_an_already_resolved_version():
    """Every ``PartitionWriteOptions`` site passes an already resolved version.
    The staging file has no ``geo`` key, so resolving from it calls every input native-geo-only.
    """
    import ast

    import geoparquet_io

    sites = []
    for source in sorted(Path(geoparquet_io.__file__).parent.rglob("*.py")):
        tree = ast.parse(source.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            if getattr(node.func, "id", None) != "PartitionWriteOptions":
                continue
            version = next(
                (kw.value for kw in node.keywords if kw.arg == "geoparquet_version"), None
            )
            resolved = (
                isinstance(version, ast.Call)
                and getattr(version.func, "id", None) == "resolve_output_geoparquet_version"
            )
            sites.append((f"{source}:{node.lineno}", resolved))

    assert sites, "found no PartitionWriteOptions construction to check"
    assert all(resolved for _, resolved in sites), [site for site, ok in sites if not ok]


def test_partition_string_delivers_native_2_0(native_geo_only, tmp_path):
    """The control: the one driver that hands the user's own file to the facade."""
    out_dir = tmp_path / "parts"

    _run_cli("partition", "string", native_geo_only, out_dir, "--column", "grp", "--force")

    assert _partition_versions(out_dir) == {("2.0.0", True)}


@pytest.mark.parametrize("driver", ["quadkey", "h3", "s2", "a5", "kdtree"])
def test_index_partition_drivers_deliver_native_2_0(driver, native_geo_only, tmp_path):
    """The five drivers that reach ``partition_by_column`` through a scratch file."""
    out_dir = tmp_path / driver
    extra = ["--auto"] if driver != "kdtree" else []

    _run_cli("partition", driver, native_geo_only, out_dir, "--force", *extra)

    assert _partition_versions(out_dir) == {("2.0.0", True)}


@pytest.mark.parametrize("driver", ["quadkey", "h3", "s2", "a5", "kdtree"])
def test_index_partition_drivers_keep_a_projected_crs_in_both_places(
    driver, projected_conus, tmp_path
):
    """Every part file names EPSG:5070 in both places and survives ``check spec``.
    A lon/lat fixture could not show a lost CRS, because absent already means OGC:CRS84.
    """
    out_dir = tmp_path / driver
    extra = ["--auto"] if driver != "kdtree" else []

    _run_cli("partition", driver, projected_conus, out_dir, "--force", *extra)

    parts = sorted(Path(out_dir).rglob("*.parquet"))
    assert parts, "partition wrote no files"
    assert [geo_block_crs_id(part) for part in parts] == [EPSG_5070] * len(parts)
    assert [logical_crs_id(part) for part in parts] == [EPSG_5070] * len(parts)
    assert [spec_problems(part) for part in parts] == [[]] * len(parts)


#: Both input shapes that reach the plain-COPY fast path with a non-default CRS: a
#: native-geo-only file, and a 2.0 file that also has a ``geo`` block.
PROJECTED_INPUTS = [
    pytest.param(PROJECTED_PGO, id="native-geo-only"),
    pytest.param(Path(__file__).parent / "data" / "fields_gpq2_5070_brotli.parquet", id="gpq2"),
]


@pytest.mark.parametrize("source", PROJECTED_INPUTS)
def test_a_projection_that_drops_the_geometry_column_still_writes(source, tmp_path):
    """The output declares no CRS because it has no geometry to declare one for."""
    out = tmp_path / "attributes.parquet"

    _run_cli("extract", "geoparquet", source, out, "--exclude-cols", "geometry")

    schema = pq.ParquetFile(str(out)).schema_arrow
    assert "geometry" not in schema.names
    assert "id" in schema.names
    assert pq.ParquetFile(str(out)).metadata.num_rows == 100


def test_the_facade_states_no_crs_for_an_output_with_no_geometry_column():
    """The facade states no CRS for a geometry-free output, even one named explicitly."""
    from geoparquet_io.core.parquet_writer import resolve_input_crs

    assert resolve_input_crs(None, input_file=str(PROJECTED_PGO), geometry_column=None) is None
    assert resolve_input_crs({"id": EPSG_5070}, geometry_column=None) is None
    assert (
        resolve_input_crs(None, input_file=str(PROJECTED_PGO), geometry_column="geometry")
        is not None
    )
