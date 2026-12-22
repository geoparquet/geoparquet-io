"""Writing a snapshot into an Iceberg table on a DuckDB connection the caller attached.

``write_iceberg_snapshot`` is the catalog half of #1507: the same type, CRS and
write-property rules as ``convert iceberg``, but through a REST catalog, so a
table gets a second snapshot. The catalog here is the vendored local stand-in
(``tests/fixtures/iceberg_rest_stand_in.py``), started once per module. Every
case runs on DuckDB 1.5.x and 2.0: a REST write needs no format-version COPY.
"""

from __future__ import annotations

import contextlib
import itertools
import json
import re
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest

from geoparquet_io.core import iceberg as iceberg_module
from geoparquet_io.core.duckdb_utils import fetch_one, get_duckdb_connection
from geoparquet_io.core.exceptions import GeoParquetError, InvalidParameterError
from geoparquet_io.core.geometry_detection import GeometryColumnNotFoundError
from geoparquet_io.core.iceberg import write_iceberg_snapshot
from geoparquet_io.core.sizing import mb_to_bytes

TEST_DATA_DIR = Path(__file__).parent / "data"
BUILDINGS = TEST_DATA_DIR / "buildings_test.parquet"
SRID_INPUT = TEST_DATA_DIR / "crs-srid.parquet"
PROJJSON_KEY_INPUT = TEST_DATA_DIR / "crs-projjson.parquet"
PROJECTED_5070 = TEST_DATA_DIR / "fields_pgo_5070_snappy.parquet"
STAND_IN = Path(__file__).parent / "fixtures" / "iceberg_rest_stand_in.py"

_UINT64_MAX = 2**64 - 1
_table_names = itertools.count()


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _wait_for_port(port: int, server: subprocess.Popen, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if server.poll() is not None:
            raise RuntimeError(f"the REST stand-in exited with code {server.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"the REST stand-in did not listen on port {port}")


@pytest.fixture(scope="module")
def stand_in(tmp_path_factory):
    """A local REST stand-in over a temporary warehouse: ``(warehouse, port)``."""
    warehouse = tmp_path_factory.mktemp("warehouse")
    port = _free_port()
    server = subprocess.Popen(
        [sys.executable, "-I", str(STAND_IN), "--warehouse", str(warehouse), "--port", str(port)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        _wait_for_port(port, server)
        yield warehouse, port
    finally:
        server.terminate()
        server.wait(timeout=10)


@pytest.fixture
def lake(stand_in):
    """A connection with the stand-in attached as ``lake`` and a namespace ``ns``.

    Its own database, not the shared root: the root's per-test cleanup drops new
    schemas with CASCADE, which an attached Iceberg catalog does not support.
    """
    warehouse, port = stand_in
    con = get_duckdb_connection(load_spatial=True, isolated=True)
    try:
        iceberg_module._load_iceberg_extension(con)
        con.execute(
            f"ATTACH '{warehouse.as_posix()}' AS lake (TYPE iceberg, "
            f"ENDPOINT 'http://127.0.0.1:{port}', AUTHORIZATION_TYPE 'none', "
            "ACCESS_DELEGATION_MODE 'none')"
        )
        con.execute('CREATE SCHEMA IF NOT EXISTS lake."ns"')
        yield con
    finally:
        with contextlib.suppress(Exception):
            con.execute("DETACH lake")
        con.close()


def _new_table() -> str:
    """A fresh table name; a hyphen makes each name need quoting."""
    return f"lake.ns.t-{next(_table_names)}"


def _sql(table: str) -> str:
    catalog, namespace, name = table.split(".")
    return f'{catalog}."{namespace}"."{name}"'


def _snapshots(con, table: str) -> list[int]:
    rows = con.execute(
        f"SELECT snapshot_id FROM iceberg_snapshots({_sql(table)}) ORDER BY sequence_number"
    ).fetchall()
    return [row[0] for row in rows]


def _count(con, table: str, snapshot: int | None = None) -> int:
    at = f" AT (VERSION => {snapshot})" if snapshot is not None else ""
    return fetch_one(con.execute(f"SELECT count(*) FROM {_sql(table)}{at}"))[0]


def _metadata(stand_in, table: str) -> dict:
    """The table's current metadata document, as the stand-in wrote it."""
    warehouse, _ = stand_in
    _, namespace, name = table.split(".")
    files = (warehouse / namespace / name / "metadata").glob("v*.metadata.json")
    newest = max(files, key=lambda path: int(path.name[1:].split(".")[0]))
    return json.loads(newest.read_text(encoding="utf-8"))


def _field_types(metadata: dict) -> dict[str, object]:
    schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
    return {field["name"]: field["type"] for field in schema["fields"]}


def _input_rows() -> int:
    con = get_duckdb_connection()
    try:
        return fetch_one(con.execute(f"SELECT count(*) FROM '{BUILDINGS.as_posix()}'"))[0]
    finally:
        con.close()


def test_create_writes_one_snapshot_with_gpio_write_properties(lake, stand_in):
    """A create commits the table and its rows as one snapshot, with ZSTD 9, not Snappy."""
    table = _new_table()

    written = write_iceberg_snapshot(lake, str(BUILDINGS), table, mode="create")

    assert written == _snapshots(lake, table)
    assert len(written) == 1
    assert _count(lake, table) == _input_rows()
    metadata = _metadata(stand_in, table)
    assert metadata["format-version"] == 3
    assert metadata["properties"]["write.parquet.compression-codec"] == "zstd"
    assert metadata["properties"]["write.parquet.compression-level"] == "9"
    assert _field_types(metadata)["geometry"] == "geometry(OGC:CRS84)"


def test_create_takes_the_codec_and_file_size_as_table_properties(lake, stand_in):
    """The options become the properties DuckDB's Iceberg writer reads, in bytes for a size."""
    table = _new_table()

    write_iceberg_snapshot(
        lake,
        str(BUILDINGS),
        table,
        mode="create",
        compression="snappy",
        target_file_size_mb=2,
    )

    properties = _metadata(stand_in, table)["properties"]
    assert properties["write.parquet.compression-codec"] == "snappy"
    assert "write.parquet.compression-level" not in properties
    assert properties["write.target-file-size-bytes"] == str(mb_to_bytes(2))
    assert "write.parquet.row-group-size-bytes" not in properties


def test_create_refuses_a_table_that_exists_and_adds_no_snapshot(lake):
    table = _new_table()
    write_iceberg_snapshot(lake, str(BUILDINGS), table, mode="create")
    before = _snapshots(lake, table)

    with pytest.raises(Exception, match=r"(?i)already exists"):
        write_iceberg_snapshot(lake, str(BUILDINGS), table, mode="create")

    assert _snapshots(lake, table) == before


def test_append_adds_one_snapshot_and_returns_only_its_id(lake):
    table = _new_table()
    first = write_iceberg_snapshot(lake, str(BUILDINGS), table, mode="create")

    appended = write_iceberg_snapshot(lake, str(BUILDINGS), table, mode="append")

    assert len(appended) == 1
    assert _snapshots(lake, table) == first + appended
    assert _count(lake, table) == 2 * _input_rows()


def test_replace_keeps_the_history_and_returns_the_delete_and_the_append(lake, stand_in):
    """A replace is a delete and an append in one commit; the old rows stay readable."""
    table = _new_table()
    first = write_iceberg_snapshot(lake, str(BUILDINGS), table, mode="create")
    write_iceberg_snapshot(lake, str(BUILDINGS), table, mode="append")

    replaced = write_iceberg_snapshot(lake, str(BUILDINGS), table, mode="replace")

    assert len(replaced) == 2
    assert _snapshots(lake, table)[-2:] == replaced
    operations = {
        s["snapshot-id"]: s["summary"]["operation"] for s in _metadata(stand_in, table)["snapshots"]
    }
    assert [operations[snapshot] for snapshot in replaced] == ["delete", "append"]
    assert _count(lake, table) == _input_rows()
    assert _count(lake, table, snapshot=first[0]) == _input_rows()


@pytest.mark.parametrize("mode", ["append", "replace"])
def test_append_and_replace_need_the_table(lake, mode):
    with pytest.raises(GeoParquetError, match=r"does not exist.*mode='create'"):
        write_iceberg_snapshot(lake, str(BUILDINGS), _new_table(), mode=mode)


@pytest.mark.parametrize(
    ("uint64_as", "iceberg_type"), [("decimal", "decimal(20, 0)"), ("string", "string")]
)
def test_a_uint64_column_is_written_exactly(lake, stand_in, tmp_path, uint64_as, iceberg_type):
    """The rule of ``convert iceberg``: Iceberg has no unsigned type."""
    input_path = tmp_path / "uint64.parquet"
    lake.execute(
        "COPY (SELECT * FROM (VALUES (0::UBIGINT, ST_Point(1, 1)), "
        f"({_UINT64_MAX}::UBIGINT, ST_Point(3, 3))) t(h3, geometry)) "
        f"TO '{input_path.as_posix()}' (FORMAT PARQUET)"
    )
    table = _new_table()

    write_iceberg_snapshot(lake, str(input_path), table, mode="create", uint64_as=uint64_as)
    write_iceberg_snapshot(lake, str(input_path), table, mode="append", uint64_as=uint64_as)

    assert _field_types(_metadata(stand_in, table))["h3"] == iceberg_type
    values = lake.execute(f"SELECT DISTINCT h3::VARCHAR FROM {_sql(table)} ORDER BY 1").fetchall()
    assert values == [("0",), (str(_UINT64_MAX),)]


def test_an_inline_projected_crs_is_carried(lake, stand_in):
    table = _new_table()

    write_iceberg_snapshot(lake, str(PROJECTED_5070), table, mode="create")

    assert _field_types(_metadata(stand_in, table))["geometry"] == "geometry(EPSG:5070)"


@pytest.mark.parametrize("input_path", [SRID_INPUT, PROJJSON_KEY_INPUT], ids=["srid", "projjson"])
def test_an_indirect_crs_is_refused_before_a_table_is_created(lake, input_path):
    """DuckDB reads ``srid:`` and ``projjson:`` as no CRS and would declare OGC:CRS84.

    A catalog commit cannot be taken back the way ``convert iceberg`` removes
    its directory, so the refusal comes before any statement reaches the catalog.
    """
    table = _new_table()

    with pytest.raises(GeoParquetError, match=r"(?s)EPSG:5070.*gpio convert geoparquet"):
        write_iceberg_snapshot(lake, str(input_path), table, mode="create")

    names = lake.execute(
        "SELECT table_name FROM duckdb_tables() WHERE database_name = 'lake'"
    ).fetchall()
    assert (table.split(".")[2],) not in names


def test_an_indirect_crs_is_refused_before_an_append(lake):
    table = _new_table()
    con = lake
    con.execute(
        f"CREATE TABLE {_sql(table)} (id VARCHAR, geometry GEOMETRY('EPSG:5070')) "
        "WITH ('format-version' = 3)"
    )

    with pytest.raises(GeoParquetError, match=r"gpio convert geoparquet"):
        write_iceberg_snapshot(con, str(SRID_INPUT), table, mode="append")

    assert _snapshots(con, table) == []


def test_an_append_in_another_crs_is_refused_by_duckdb_with_no_snapshot(lake):
    """Same columns, but the table is OGC:CRS84 and the input is EPSG:5070."""
    table = _new_table()
    columns = ", ".join(
        f'"{name}" ' + ("GEOMETRY('OGC:CRS84')" if name == "geometry" else kind)
        for name, kind, *_ in lake.execute(
            f"DESCRIBE SELECT * FROM '{PROJECTED_5070.as_posix()}'"
        ).fetchall()
    )
    lake.execute(f"CREATE TABLE {_sql(table)} ({columns}) WITH ('format-version' = 3)")
    before = _snapshots(lake, table)

    with pytest.raises(Exception, match=r"(?i)different CRS"):
        write_iceberg_snapshot(lake, str(PROJECTED_5070), table, mode="append")

    assert _snapshots(lake, table) == before


def test_an_input_with_no_geometry_is_refused(lake, tmp_path):
    input_path = tmp_path / "plain.parquet"
    lake.execute(f"COPY (SELECT 1 AS id) TO '{input_path.as_posix()}' (FORMAT PARQUET)")

    with pytest.raises(GeometryColumnNotFoundError):
        write_iceberg_snapshot(lake, str(input_path), _new_table(), mode="create")


def test_an_unknown_mode_is_refused(lake):
    with pytest.raises(InvalidParameterError, match="mode"):
        write_iceberg_snapshot(lake, str(BUILDINGS), _new_table(), mode="overwrite")
    with pytest.raises(InvalidParameterError, match="uint64_as"):
        write_iceberg_snapshot(lake, str(BUILDINGS), _new_table(), mode="create", uint64_as="long")


@pytest.mark.parametrize("table", ["ns.t", "lake.ns.t.x", "lake..t", "lake.ns."])
def test_a_table_name_that_is_not_catalog_namespace_table_is_refused(lake, table):
    with pytest.raises(InvalidParameterError, match="table"):
        write_iceberg_snapshot(lake, str(BUILDINGS), table, mode="create")


@pytest.mark.parametrize("mode", ["append", "replace"])
def test_write_options_are_refused_outside_create(lake, mode):
    """The table's own properties govern a later snapshot; an option would be ignored."""
    with pytest.raises(InvalidParameterError, match="create"):
        write_iceberg_snapshot(lake, str(BUILDINGS), _new_table(), mode=mode, compression="zstd")


class _FailingInsert:
    """``con`` with every INSERT failing, so a write fails after its CREATE or DELETE ran."""

    def __init__(self, con):
        self._con = con

    def execute(self, sql, *args):
        if sql.lstrip().upper().startswith("INSERT"):
            raise RuntimeError("injected INSERT failure")
        return self._con.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self._con, name)


def _committed(stand_in, table: str) -> bool:
    """Whether the catalog committed ``table``. The stand-in lists a staged create too."""
    warehouse, _ = stand_in
    _, namespace, name = table.split(".")
    return any((warehouse / namespace / name / "metadata").glob("v*.metadata.json"))


def test_a_failed_create_commits_no_table(lake, stand_in):
    table = _new_table()

    with pytest.raises(RuntimeError, match="injected"):
        write_iceberg_snapshot(_FailingInsert(lake), str(BUILDINGS), table, mode="create")

    assert not _committed(stand_in, table)


def test_a_failed_replace_keeps_the_rows_and_adds_no_snapshot(lake):
    table = _new_table()
    write_iceberg_snapshot(lake, str(BUILDINGS), table, mode="create")
    before = _snapshots(lake, table)

    with pytest.raises(RuntimeError, match="injected"):
        write_iceberg_snapshot(_FailingInsert(lake), str(BUILDINGS), table, mode="replace")

    assert _snapshots(lake, table) == before
    assert _count(lake, table) == _input_rows()


@pytest.mark.parametrize("mode", ["create", "append", "replace"])
def test_an_open_transaction_is_refused_and_keeps_the_callers_work(lake, mode):
    table = _new_table()
    if mode != "create":
        write_iceberg_snapshot(lake, str(BUILDINGS), table, mode="create")
    lake.execute("CREATE TABLE memory.main.caller_work (i INTEGER)")
    try:
        lake.execute("BEGIN TRANSACTION")
        lake.execute("INSERT INTO memory.main.caller_work VALUES (1)")

        with pytest.raises(GeoParquetError, match="open transaction"):
            write_iceberg_snapshot(lake, str(BUILDINGS), table, mode=mode)

        lake.execute("COMMIT")
        assert fetch_one(lake.execute("SELECT count(*) FROM memory.main.caller_work"))[0] == 1
    finally:
        lake.execute("DROP TABLE IF EXISTS memory.main.caller_work")


def test_a_glob_of_files_in_different_crs_is_refused(lake, stand_in, tmp_path):
    """DuckDB types the column from the first file, so only a check of every file sees this."""
    lake.execute(
        "COPY (SELECT wkt, ST_GeomFromText('POINT(1 1)') AS geometry "
        f"FROM '{SRID_INPUT.as_posix()}') TO '{(tmp_path / 'a.parquet').as_posix()}' "
        "(FORMAT PARQUET)"
    )
    (tmp_path / "b.parquet").write_bytes(SRID_INPUT.read_bytes())
    table = _new_table()

    with pytest.raises(GeoParquetError, match=r"(?s)b\.parquet.*EPSG:5070"):
        write_iceberg_snapshot(lake, f"{tmp_path.as_posix()}/*.parquet", table, mode="create")

    assert not _committed(stand_in, table)


def _write_columns(lake, path: Path, select: str) -> Path:
    lake.execute(
        f"COPY (SELECT {select}, geometry FROM '{BUILDINGS.as_posix()}') "
        f"TO '{path.as_posix()}' (FORMAT PARQUET)"
    )
    return path


@pytest.mark.parametrize(
    ("appended", "column"),
    [
        ("1.9::DOUBLE AS n", "n"),  # stored as 2
        ("'7' AS n", "n"),  # stored as 7
        ("1::INTEGER AS other", "n"),  # n filled with NULL
    ],
    ids=["double-into-integer", "string-into-integer", "missing-column"],
)
def test_an_append_that_does_not_match_the_table_is_refused(lake, tmp_path, appended, column):
    table = _new_table()
    created = _write_columns(lake, tmp_path / "created.parquet", "1::INTEGER AS n")
    write_iceberg_snapshot(lake, str(created), table, mode="create")
    before = _snapshots(lake, table)
    other = _write_columns(lake, tmp_path / "other.parquet", appended)

    with pytest.raises(GeoParquetError, match=rf"(?s){re.escape(table)}.*column {column}"):
        write_iceberg_snapshot(lake, str(other), table, mode="append")

    assert _snapshots(lake, table) == before


def test_an_append_of_the_create_input_passes_the_column_check(lake, tmp_path):
    source = _write_columns(
        lake,
        tmp_path / "typed.parquet",
        "1::INTEGER AS a, 2::BIGINT AS b, 1.5::FLOAT AS c, 2.5::DOUBLE AS d, "
        "2.25::DECIMAL(9, 2) AS e, TIMESTAMP '2026-01-01' AS f, DATE '2026-01-01' AS g, "
        "true AS h, [1, 2] AS i, {'x': 1} AS j",
    )
    table = _new_table()
    write_iceberg_snapshot(lake, str(source), table, mode="create")

    write_iceberg_snapshot(lake, str(source), table, mode="append")

    assert _count(lake, table) == 2 * _input_rows()


@pytest.mark.parametrize("narrow", ["TINYINT", "SMALLINT", "UTINYINT", "USMALLINT"])
def test_an_append_of_a_narrower_integer_is_kept_exactly(lake, tmp_path, narrow):
    """A widening cast loses nothing, so the check lets it through."""
    table = _new_table()
    created = _write_columns(lake, tmp_path / "created.parquet", "1::INTEGER AS n")
    write_iceberg_snapshot(lake, str(created), table, mode="create")
    narrower = _write_columns(lake, tmp_path / "narrow.parquet", f"100::{narrow} AS n")

    write_iceberg_snapshot(lake, str(narrower), table, mode="append")

    assert fetch_one(lake.execute(f"SELECT max(n) FROM {_sql(table)}"))[0] == 100


def test_the_catalog_name_matches_without_regard_to_case(lake):
    """DuckDB resolves ``LAKE`` to the catalog attached as ``lake``."""
    table = _new_table()
    write_iceberg_snapshot(lake, str(BUILDINGS), table, mode="create")

    appended = write_iceberg_snapshot(
        lake, str(BUILDINGS), table.replace("lake.", "LAKE.", 1), mode="append"
    )

    assert len(appended) == 1
