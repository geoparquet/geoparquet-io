"""Every write path makes the same decision about the ``geo`` key and the auto version.

Tests named ``_today`` pin what the code does, not what it should do.
"""

from __future__ import annotations

import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.api.table import Table
from geoparquet_io.cli.main import cli
from geoparquet_io.core.duckdb_utils import get_duckdb_connection, sql_path

WRITE_STRATEGIES = ["in-memory", "streaming", "disk-rewrite", "duckdb-kv"]

CARRIED_GEO = {
    "version": "1.1.0",
    "primary_column": "geometry",
    "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Point"]}},
}

#: An unrelated sidecar key, of the kind fiboa and STAC writers attach. It has
#: nothing to do with GeoParquet, so no version choice may drop it.
SIDECAR_KEY = b'{"schemas":["example"]}'


def _attributes_only_with_geo() -> pa.Table:
    """A table whose geometry column was projected away, still carrying ``geo``.

    The key's ``primary_column`` names a ``geometry`` column the table does not have.
    """
    return pa.table({"id": pa.array([1, 2])}).replace_schema_metadata(
        {b"geo": json.dumps(CARRIED_GEO).encode(), b"fiboa": SIDECAR_KEY}
    )


def _kv_keys(path) -> list[str]:
    """Key-value metadata keys of a written file, minus pyarrow's own ``ARROW:schema``."""
    metadata = pq.ParquetFile(str(path)).metadata.metadata or {}
    return sorted(k.decode() for k in metadata if k != b"ARROW:schema")


@pytest.mark.parametrize("strategy", WRITE_STRATEGIES)
def test_parquet_geo_only_drops_geo_and_keeps_sidecar(strategy, tmp_path):
    """Explicit parquet-geo-only writes no ``geo`` key and keeps unrelated keys."""
    out = tmp_path / f"{strategy}.parquet"

    Table(_attributes_only_with_geo()).write(
        out, geoparquet_version="parquet-geo-only", write_strategy=strategy
    )

    assert _kv_keys(out) == ["fiboa"]


@pytest.mark.parametrize("strategy", WRITE_STRATEGIES)
def test_auto_version_metadata_keys_today(strategy, tmp_path):
    """Auto mode keeps the carried ``geo`` key.

    This pins current behavior, not desired behavior, so a change to it has to be deliberate.
    """
    out = tmp_path / f"auto_{strategy}.parquet"

    Table(_attributes_only_with_geo()).write(out, geoparquet_version=None, write_strategy=strategy)

    expected = ["fiboa"] if strategy == "duckdb-kv" else ["fiboa", "geo"]
    assert _kv_keys(out) == expected


@pytest.fixture
def parquet_geo_only_file(tmp_path):
    """A native-geo-only input: Parquet GEOMETRY logical type, no ``geo`` key.

    ``grp`` is a low-cardinality string, so ``partition string`` has something to split on.
    """
    path = tmp_path / "pgo.parquet"
    con = get_duckdb_connection(load_spatial=True)
    try:
        con.execute(
            f"""
            COPY (
                SELECT i AS id, 'g' || (i % 3) AS grp, ST_Point(i, i) AS geometry
                FROM range(50) t(i)
            ) TO {sql_path(str(path))} (FORMAT PARQUET, GEOPARQUET_VERSION 'NONE')
            """
        )
    finally:
        con.close()

    # Non-vacuity: the fixture must really be native-geo-only, or every
    # assertion below is measuring the wrong thing.
    assert b"geo" not in (pq.ParquetFile(str(path)).metadata.metadata or {})
    assert _is_native_geometry(path), "fixture did not get a native GEOMETRY type"
    return path


def _is_native_geometry(path, column: str = "geometry") -> bool:
    """True when ``column`` carries a Parquet GEOMETRY/GEOGRAPHY logical type.

    Read without the spatial extension, so the answer is the file's own schema.
    """
    con = get_duckdb_connection(load_spatial=False)
    try:
        rows = con.execute(
            f"SELECT name, logical_type FROM parquet_schema({sql_path(str(path))})"
        ).fetchall()
    finally:
        con.close()
    return any(name == column and logical and "Geometry" in str(logical) for name, logical in rows)


def _geo_version(path) -> str | None:
    metadata = pq.ParquetFile(str(path)).metadata.metadata or {}
    if b"geo" not in metadata:
        return None
    return json.loads(metadata[b"geo"].decode("utf-8")).get("version")


def _assert_native_geo_preserved(path) -> None:
    """Auto mode upgrades native-geo-only to native 2.0.

    A 2.0 version over a WKB column, or a native column declared 1.1, violates the spec.
    """
    version = _geo_version(path)
    assert version is not None and version.startswith("2.0"), (
        f"expected a 2.0.x geo version, got {version!r}"
    )
    assert _is_native_geometry(path), (
        "geometry column lost its native Parquet GEOMETRY logical type"
    )


def _run_cli(*args) -> None:
    result = CliRunner().invoke(cli, [str(a) for a in args])
    assert result.exit_code == 0, result.output


def _downgrade_param(command: str, *args):
    return pytest.param(command, args, id=command.replace(" ", "-"))


@pytest.mark.parametrize(
    ("command", "extra_args"),
    [
        _downgrade_param("convert geoparquet"),
        _downgrade_param("sort hilbert"),
        _downgrade_param("sort column", "id"),
        _downgrade_param("sort quadkey"),
        _downgrade_param("extract geoparquet", "--limit", "10"),
    ],
)
def test_auto_mode_preserves_native_geo(command, extra_args, parquet_geo_only_file, tmp_path):
    """Auto mode does not silently rewrite a native-geo-only input as 1.1 WKB."""
    out = tmp_path / "out.parquet"

    _run_cli(*command.split(), parquet_geo_only_file, out, *extra_args)

    _assert_native_geo_preserved(out)


def test_partition_auto_mode_preserves_native_geo(parquet_geo_only_file, tmp_path):
    """A partition write keeps native geometry in auto mode.

    It sees only the staging file, so the driver resolves the version from the real input.
    """
    out_dir = tmp_path / "parts"

    _run_cli("partition", "string", parquet_geo_only_file, out_dir, "--column", "grp", "--force")

    written = sorted(out_dir.rglob("*.parquet"))
    assert written, "partition wrote no files"
    for part in written:
        _assert_native_geo_preserved(part)
